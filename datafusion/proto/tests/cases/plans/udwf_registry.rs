// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stateful window UDFs decoded through a `ProtoDecoderRegistry` instead of a
//! `PhysicalExtensionCodec`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::physical_expr::window::StandardWindowExpr;
use datafusion::physical_plan::windows::{WindowAggExec, create_udwf_window_expr};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, internal_err};
use datafusion_execution::proto::WindowUdfFromProto;
use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion_expr::{
    PartitionEvaluator, Signature, UDFState, Volatility, WindowFrame, WindowUDF,
    WindowUDFImpl,
};
use datafusion_proto::bytes::{
    physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
    physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::physical_plan::{
    AsExecutionPlan, DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
};
use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto::protobuf::{PhysicalPlanNode, PhysicalWindowExprNode};

/// `row_times()` returns the row number times `factor`. One type, many SQL
/// names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RowTimes {
    name: String,
    factor: i64,
    signature: Signature,
}

impl RowTimes {
    fn new(name: &str, factor: i64) -> Self {
        Self {
            name: name.to_string(),
            factor,
            signature: Signature::exact(vec![], Volatility::Immutable),
        }
    }
}

impl WindowUDFImpl for RowTimes {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(RowTimesEvaluator {
            factor: self.factor,
        }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            field_args.name(),
            DataType::Int64,
            false,
        )))
    }

    fn try_encode_state(&self) -> Result<Option<UDFState>> {
        Ok(Some(UDFState {
            type_name: Self::NAME,
            payload: self.factor.to_le_bytes().to_vec(),
        }))
    }
}

impl WindowUdfFromProto for RowTimes {
    const NAME: &'static str = "datafusion.tests.RowTimes";

    fn try_from_proto(
        payload: &[u8],
        name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<WindowUDF>> {
        let factor = i64::from_le_bytes(payload.try_into().unwrap());
        Ok(Arc::new(WindowUDF::new_from_impl(RowTimes::new(
            name, factor,
        ))))
    }
}

#[derive(Debug)]
struct RowTimesEvaluator {
    factor: i64,
}

impl PartitionEvaluator for RowTimesEvaluator {
    fn evaluate_all(
        &mut self,
        _values: &[ArrayRef],
        num_rows: usize,
    ) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from_iter_values(
            (1..=num_rows as i64).map(|n| n * self.factor),
        )))
    }
}

/// An unrelated window decoder, so the registry is not empty.
struct OtherWindow;
impl WindowUdfFromProto for OtherWindow {
    const NAME: &'static str = "datafusion.tests.OtherWindow";
    fn try_from_proto(
        _payload: &[u8],
        _name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<WindowUDF>> {
        internal_err!("unused")
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]))
}

fn window(udwfs: Vec<WindowUDF>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![10, 20, 30]))],
    )?;
    let source = MemorySourceConfig::try_new_exec(&[vec![batch]], schema.clone(), None)?;
    let exprs = udwfs
        .into_iter()
        .map(|udwf| {
            let name = udwf.name().to_string();
            let expr =
                create_udwf_window_expr(&Arc::new(udwf), &[], &schema, name, false)?;
            Ok(Arc::new(StandardWindowExpr::new(
                expr,
                &[],
                &[],
                Arc::new(WindowFrame::new(None)),
            )) as _)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(WindowAggExec::try_new(exprs, source, false)?))
}

fn registry_session() -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    config.update_extension(RowTimes::register_proto)?;
    config.update_extension(OtherWindow::register_proto)?;
    Ok(SessionContext::new_with_config(config))
}

async fn run(
    plan: Arc<dyn ExecutionPlan>,
    ctx: &SessionContext,
) -> Result<Vec<Vec<i64>>> {
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(batches.len(), 1);
    Ok(batches[0]
        .columns()
        .iter()
        .map(|c| {
            let c = c.as_any().downcast_ref::<Int64Array>().unwrap();
            c.values().to_vec()
        })
        .collect())
}

/// The `PhysicalWindowExprNode`s of an encoded `WindowAggExec`.
fn window_nodes(
    plan: Arc<dyn ExecutionPlan>,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Vec<PhysicalWindowExprNode>> {
    let node = PhysicalPlanNode::try_from_physical_plan(plan, codec)?;
    let Some(PhysicalPlanType::Window(window)) = node.physical_plan_type else {
        panic!("expected WindowAggExecNode");
    };
    Ok(window.window_expr)
}

#[tokio::test]
async fn one_type_two_sql_names_round_trip_in_window_exec() -> Result<()> {
    let plan = window(vec![
        WindowUDF::new_from_impl(RowTimes::new("row_times_7", 7)),
        WindowUDF::new_from_impl(RowTimes::new("row_times_3", 3)),
    ])?;
    let nodes = window_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
    assert_eq!(
        nodes
            .iter()
            .map(|n| (n.fun_type_name.as_deref(), n.fun_definition.clone()))
            .collect::<Vec<_>>(),
        vec![
            (Some(RowTimes::NAME), Some(7i64.to_le_bytes().to_vec())),
            (Some(RowTimes::NAME), Some(3i64.to_le_bytes().to_vec())),
        ]
    );

    let bytes = physical_plan_to_bytes(plan)?;
    let ctx = registry_session()?;
    assert!(ctx.state().window_functions().get("row_times_7").is_none());
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(
        run(decoded, &ctx).await?,
        vec![vec![10, 20, 30], vec![7, 14, 21], vec![3, 6, 9]]
    );
    Ok(())
}

#[tokio::test]
async fn aliased_stateful_udwf_round_trips() -> Result<()> {
    let udwf =
        WindowUDF::new_from_impl(RowTimes::new("row_times_5", 5)).with_aliases(["rt5"]);
    let bytes = physical_plan_to_bytes(window(vec![udwf])?)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(
        run(decoded, &ctx).await?,
        vec![vec![10, 20, 30], vec![5, 10, 15]]
    );
    Ok(())
}

#[test]
fn unregistered_type_name_errors() -> Result<()> {
    let plan = window(vec![WindowUDF::new_from_impl(RowTimes::new(
        "row_times_7",
        7,
    ))])?;
    let bytes = physical_plan_to_bytes(plan)?;
    let mut config = SessionConfig::new();
    config.update_extension(OtherWindow::register_proto)?;
    let ctx = SessionContext::new_with_config(config);
    let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
    assert!(
        err.to_string().contains(
            "No decoder is registered for the window function type \
             'datafusion.tests.RowTimes' (function 'row_times_7'). Register it with \
             `WindowUdfFromProto::register_proto`"
        ),
        "{err}"
    );
    assert!(
        err.to_string()
            .contains("Registered window function types: datafusion.tests.OtherWindow"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn stateless_udwf_round_trips_by_name() -> Result<()> {
    let row_number = Arc::unwrap_or_clone(row_number_udwf());
    let plan = window(vec![row_number])?;
    let nodes = window_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
    assert_eq!(
        (
            nodes[0].fun_definition.clone(),
            nodes[0].fun_type_name.clone()
        ),
        (None, None)
    );

    let bytes = physical_plan_to_bytes(plan)?;
    let ctx = SessionContext::new();
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    let batches = collect(decoded, ctx.task_ctx()).await?;
    let row_number = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .unwrap();
    assert_eq!(row_number.values().to_vec(), vec![1, 2, 3]);
    Ok(())
}

/// A codec that writes `fun_definition` itself.
#[derive(Debug)]
struct FactorCodec;
impl PhysicalExtensionCodec for FactorCodec {
    fn try_decode(
        &self,
        _buf: &[u8],
        _inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn datafusion_proto::physical_plan::PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        internal_err!("unused")
    }

    fn try_encode(
        &self,
        _node: Arc<dyn ExecutionPlan>,
        _buf: &mut Vec<u8>,
        _proto_converter: &dyn datafusion_proto::physical_plan::PhysicalProtoConverterExtension,
    ) -> Result<()> {
        internal_err!("unused")
    }

    fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        if node.name() == "codec_rows" {
            buf.extend_from_slice(&11i64.to_le_bytes());
        }
        Ok(())
    }

    fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        let factor = i64::from_le_bytes(buf.try_into().unwrap());
        Ok(Arc::new(WindowUDF::new_from_impl(CodecRows(
            RowTimes::new(name, factor),
        ))))
    }
}

/// Like `RowTimes`, but with no `try_encode_state`: only the codec knows it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CodecRows(RowTimes);
impl WindowUDFImpl for CodecRows {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn signature(&self) -> &Signature {
        self.0.signature()
    }
    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        self.0.partition_evaluator(args)
    }
    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        self.0.field(field_args)
    }
}

#[tokio::test]
async fn codec_written_definition_still_uses_codec() -> Result<()> {
    let udwf = WindowUDF::new_from_impl(CodecRows(RowTimes::new("codec_rows", 11)));
    let plan = window(vec![udwf])?;
    let nodes = window_nodes(Arc::clone(&plan), &FactorCodec)?;
    assert_eq!(
        (
            nodes[0].fun_definition.clone(),
            nodes[0].fun_type_name.clone()
        ),
        (Some(11i64.to_le_bytes().to_vec()), None)
    );

    let bytes = physical_plan_to_bytes_with_extension_codec(plan, &FactorCodec)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        &FactorCodec,
    )?;
    assert_eq!(
        run(decoded, &ctx).await?,
        vec![vec![10, 20, 30], vec![11, 22, 33]]
    );
    Ok(())
}
