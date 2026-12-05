// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `MaterializedCteExec` and the `MaterializedCteScanExec`s that share its
//! buffer.

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::physical_plan::materialized_cte::{
    MaterializedCteExec, MaterializedCteScanExec,
};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect, displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::Result;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
use datafusion_proto::physical_plan::{
    DefaultPhysicalExtensionCodec, DefaultPhysicalProtoConverter,
    PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalPlanNode;
use prost::Message;
use std::sync::Arc;

/// The body returns 100 random values, so a query that compares the rows of
/// two scans returns 100 only if the body runs one time.
const BODY: &str = "SELECT value + random() AS r FROM generate_series(1, 100)";

fn context() -> SessionContext {
    // sqlparser only parses `MATERIALIZED` for the PostgreSQL dialect.
    SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(4)
            .set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
    )
}

/// The ids of the `MaterializedCteExec`s and of the scans in `plan`.
fn cte_ids(plan: &Arc<dyn ExecutionPlan>) -> Result<(Vec<u64>, Vec<u64>)> {
    let mut cte_ids = vec![];
    let mut scan_ids = vec![];
    plan.apply(|node| {
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>() {
            cte_ids.push(cte.buffer().id());
        } else if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() {
            assert!(scan.is_bound());
            scan_ids.push(scan.id());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok((cte_ids, scan_ids))
}

fn buffered_rows(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<usize>> {
    let mut rows = vec![];
    plan.apply(|node| {
        if node.is::<MaterializedCteExec>() {
            let metrics = node.metrics().unwrap();
            let buffered = metrics.sum_by_name("buffered_rows").unwrap();
            rows.push(buffered.as_usize());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(rows)
}

/// Plan `sql`, which has one materialized CTE and returns one count. Then do
/// a serde round trip, run the decoded plan and return it with the count.
async fn roundtrip_and_count(sql: &str) -> Result<(Arc<dyn ExecutionPlan>, i64)> {
    let ctx = context();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;

    // Decode in a new session, as another process does.
    let ctx = context();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_eq!(
        displayable(plan.as_ref()).indent(true).to_string(),
        displayable(decoded.as_ref()).indent(true).to_string()
    );

    // The decoded plan has new ids, and all its scans read the decoded CTE.
    let (cte_ids, scan_ids) = cte_ids(&decoded)?;
    assert_eq!(cte_ids.len(), 1);
    assert_ne!(cte_ids, self::cte_ids(&plan)?.0);
    assert!(scan_ids.iter().all(|id| *id == cte_ids[0]), "{scan_ids:?}");
    // A second decode of the same bytes gives a separate CTE.
    let again = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_ne!(cte_ids, self::cte_ids(&again)?.0);

    let batches = collect(Arc::clone(&decoded), ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    let count = batch.column(0).as_any().downcast_ref::<Int64Array>();
    let count = count.unwrap().value(0);
    // The body ran one time.
    assert_eq!(buffered_rows(&decoded)?, vec![100]);
    Ok((decoded, count))
}

#[tokio::test]
async fn roundtrip_materialized_cte_with_two_scans() -> Result<()> {
    let sql = format!(
        "WITH c AS MATERIALIZED ({BODY}) \
         SELECT count(*) FROM c AS a JOIN c AS b ON a.r = b.r"
    );
    let (decoded, count) = roundtrip_and_count(&sql).await?;
    assert_eq!(cte_ids(&decoded)?.1.len(), 2);
    assert_eq!(count, 100);
    Ok(())
}

/// The projections of the scans in `plan`.
fn scan_projections(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<Option<Vec<usize>>>> {
    let mut projections = vec![];
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() {
            projections.push(scan.projection().map(<[usize]>::to_vec));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(projections)
}

/// Each scan reads a different subset of the columns of the body.
#[tokio::test]
async fn roundtrip_materialized_cte_scans_with_projections() -> Result<()> {
    let sql = "WITH c AS MATERIALIZED (\
         SELECT value AS v, value + random() AS r, value * 2 AS d \
         FROM generate_series(1, 100)) \
         SELECT count(*) FROM c AS a JOIN c AS b ON a.v = b.v \
         WHERE a.r > 0 AND b.d > 0";
    let ctx = context();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let (decoded, count) = roundtrip_and_count(sql).await?;
    let projections = scan_projections(&decoded)?;
    assert_eq!(projections, scan_projections(&plan)?);
    assert!(projections.iter().all(Option::is_some), "{projections:?}");
    assert_ne!(projections[0], projections[1]);
    assert_eq!(count, 100);
    Ok(())
}

/// The scan in the scalar subquery is not below the `MaterializedCteExec`.
#[tokio::test]
async fn roundtrip_materialized_cte_scan_in_scalar_subquery() -> Result<()> {
    let sql = format!(
        "WITH c AS MATERIALIZED ({BODY}) \
         SELECT count(*) FROM c WHERE r <= (SELECT max(r) FROM c)"
    );
    let (decoded, count) = roundtrip_and_count(&sql).await?;
    let plan = displayable(decoded.as_ref()).indent(true).to_string();
    assert!(plan.starts_with("ScalarSubqueryExec"), "{plan}");
    assert_eq!(cte_ids(&decoded)?.1.len(), 2);
    assert_eq!(count, 100);
    Ok(())
}

/// A plan fragment that has a scan but not its `MaterializedCteExec` can be
/// decoded. It fails when the scan is executed.
#[tokio::test]
async fn materialized_cte_scan_without_its_cte_fails_at_execution() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Float64, true)]));
    let scan = Arc::new(MaterializedCteScanExec::new(7, "c", schema, 2));
    let bytes = physical_plan_to_bytes(scan)?;

    let ctx = SessionContext::new();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_eq!(decoded.output_partitioning().partition_count(), 2);
    let err = decoded.execute(0, ctx.task_ctx()).err().unwrap();
    assert_eq!(
        err.strip_backtrace(),
        "Execution error: The materialized CTE c has a MaterializedCteScanExec but no MaterializedCteExec in this plan. The body and the scans of a materialized CTE must be in one plan and run in one process"
    );
    Ok(())
}

/// The second decode with one decode context finds the body of the first
/// decode in the buffer of the same encoded id.
#[tokio::test]
async fn one_decode_context_rejects_a_second_materialized_cte_with_the_same_id()
-> Result<()> {
    let ctx = context();
    let sql = format!("WITH c AS MATERIALIZED ({BODY}) SELECT count(*) FROM c");
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let id = cte_ids(&plan)?.0[0];
    let bytes = physical_plan_to_bytes(plan)?;
    let node = PhysicalPlanNode::decode(bytes.as_ref()).unwrap();
    let codec = DefaultPhysicalExtensionCodec {};

    let task_ctx = ctx.task_ctx();
    let decode_ctx = PhysicalPlanDecodeContext::new(task_ctx.as_ref(), &codec);
    let converter = DefaultPhysicalProtoConverter {};
    converter.proto_to_execution_plan(&node, &decode_ctx)?;
    let err = converter
        .proto_to_execution_plan(&node, &decode_ctx)
        .unwrap_err();
    assert_eq!(
        err.strip_backtrace(),
        format!(
            "Error during planning: Two MaterializedCteExec nodes have the id {id} in one decode context. An encoded plan must have one MaterializedCteExec for each id, and each plan must be decoded with a new decode context"
        )
    );
    Ok(())
}
