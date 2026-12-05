// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stateful aggregate UDFs decoded through a `ProtoDecoderRegistry` instead of
//! a `PhysicalExtensionCodec`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_plan::aggregates::{
    AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion::physical_plan::expressions::col;
use datafusion::physical_plan::windows::{PlainAggregateWindowExpr, WindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_execution::proto::AggregateUdfFromProto;
use datafusion_expr::function::AccumulatorArgs;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, UDFState, Volatility,
    WindowFrame,
};
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_proto::bytes::{
    physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
    physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::physical_plan::{
    AsExecutionPlan, DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
};
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto::protobuf::{PhysicalAggregateExprNode, PhysicalPlanNode};

/// `sum_scaled(x)` sums `x * factor`. One type, many SQL names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SumScaled {
    name: String,
    factor: i64,
    signature: Signature,
}

impl SumScaled {
    fn new(name: &str, factor: i64) -> Self {
        Self {
            name: name.to_string(),
            factor,
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SumScaled {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(SumScaledAcc {
            factor: self.factor,
            sum: 0,
        }))
    }

    fn try_encode_state(&self) -> Result<Option<UDFState>> {
        Ok(Some(UDFState {
            type_name: Self::NAME,
            payload: self.factor.to_le_bytes().to_vec(),
        }))
    }
}

impl AggregateUdfFromProto for SumScaled {
    const NAME: &'static str = "datafusion.tests.SumScaled";

    fn try_from_proto(
        payload: &[u8],
        name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<AggregateUDF>> {
        let factor = i64::from_le_bytes(payload.try_into().unwrap());
        Ok(Arc::new(AggregateUDF::new_from_impl(SumScaled::new(
            name, factor,
        ))))
    }
}

#[derive(Debug)]
struct SumScaledAcc {
    factor: i64,
    sum: i64,
}

impl Accumulator for SumScaledAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_any().downcast_ref::<Int64Array>().unwrap();
        self.sum += values.iter().flatten().sum::<i64>() * self.factor;
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let states = states[0].as_any().downcast_ref::<Int64Array>().unwrap();
        self.sum += states.iter().flatten().sum::<i64>();
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.sum)))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.sum))])
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}

/// An unrelated aggregate decoder, so the registry is not empty.
struct OtherAgg;
impl AggregateUdfFromProto for OtherAgg {
    const NAME: &'static str = "datafusion.tests.OtherAgg";
    fn try_from_proto(
        _payload: &[u8],
        _name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<AggregateUDF>> {
        internal_err!("unused")
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]))
}

fn source() -> Result<Arc<dyn ExecutionPlan>> {
    let schema = schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema,
        None,
    )?)
}

fn agg_expr(udaf: AggregateUDF) -> Result<Arc<AggregateFunctionExpr>> {
    let schema = schema();
    let alias = udaf.name().to_string();
    Ok(Arc::new(
        AggregateExprBuilder::new(Arc::new(udaf), vec![col("x", &schema)?])
            .schema(schema)
            .alias(alias)
            .build()?,
    ))
}

fn aggregate(udafs: Vec<AggregateUDF>) -> Result<Arc<dyn ExecutionPlan>> {
    let exprs = udafs
        .into_iter()
        .map(agg_expr)
        .collect::<Result<Vec<_>>>()?;
    let filters = vec![None; exprs.len()];
    Ok(Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new(vec![], vec![], vec![], false),
        exprs,
        filters,
        source()?,
        schema(),
    )?))
}

fn window(udaf: AggregateUDF) -> Result<Arc<dyn ExecutionPlan>> {
    let expr = Arc::new(PlainAggregateWindowExpr::new(
        agg_expr(udaf)?,
        &[],
        &[],
        Arc::new(WindowFrame::new(None)),
        None,
    ));
    Ok(Arc::new(WindowAggExec::try_new(
        vec![expr],
        source()?,
        false,
    )?))
}

fn registry_session() -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    config.update_extension(SumScaled::register_proto)?;
    config.update_extension(OtherAgg::register_proto)?;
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

/// The `PhysicalAggregateExprNode`s of an encoded `AggregateExec`.
fn aggregate_nodes(
    plan: Arc<dyn ExecutionPlan>,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Vec<PhysicalAggregateExprNode>> {
    let node = PhysicalPlanNode::try_from_physical_plan(plan, codec)?;
    let Some(PhysicalPlanType::Aggregate(agg)) = node.physical_plan_type else {
        panic!("expected AggregateExecNode");
    };
    Ok(agg
        .aggr_expr
        .into_iter()
        .map(|e| match e.expr_type {
            Some(ExprType::AggregateExpr(node)) => node,
            other => panic!("expected an aggregate expr, got {other:?}"),
        })
        .collect())
}

#[tokio::test]
async fn one_type_two_sql_names_round_trip_in_aggregate_exec() -> Result<()> {
    let plan = aggregate(vec![
        AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7)),
        AggregateUDF::new_from_impl(SumScaled::new("sum_by_3", 3)),
    ])?;
    let nodes = aggregate_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
    assert_eq!(
        nodes
            .iter()
            .map(|n| (n.fun_type_name.as_deref(), n.fun_definition.clone()))
            .collect::<Vec<_>>(),
        vec![
            (Some(SumScaled::NAME), Some(7i64.to_le_bytes().to_vec())),
            (Some(SumScaled::NAME), Some(3i64.to_le_bytes().to_vec())),
        ]
    );

    let bytes = physical_plan_to_bytes(plan)?;
    let ctx = registry_session()?;
    assert!(ctx.state().aggregate_functions().get("sum_by_7").is_none());
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(run(decoded, &ctx).await?, vec![vec![42], vec![18]]);
    Ok(())
}

/// `PhysicalWindowExprNode` carries an aggregate function too.
#[tokio::test]
async fn stateful_udaf_round_trips_in_window_exec() -> Result<()> {
    let plan = window(AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7)))?;
    let bytes = physical_plan_to_bytes(plan)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(
        run(decoded, &ctx).await?,
        vec![vec![1, 2, 3], vec![42, 42, 42]]
    );
    Ok(())
}

#[tokio::test]
async fn aliased_stateful_udaf_round_trips() -> Result<()> {
    let udaf =
        AggregateUDF::new_from_impl(SumScaled::new("sum_by_5", 5)).with_aliases(["sb5"]);
    let bytes = physical_plan_to_bytes(aggregate(vec![udaf])?)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(run(decoded, &ctx).await?, vec![vec![30]]);
    Ok(())
}

#[test]
fn unregistered_type_name_errors() -> Result<()> {
    let plan = aggregate(vec![AggregateUDF::new_from_impl(SumScaled::new(
        "sum_by_7", 7,
    ))])?;
    let bytes = physical_plan_to_bytes(plan)?;
    let mut config = SessionConfig::new();
    config.update_extension(OtherAgg::register_proto)?;
    let ctx = SessionContext::new_with_config(config);
    let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
    assert!(
        err.to_string().contains(
            "No decoder is registered for the aggregate function type \
             'datafusion.tests.SumScaled' (function 'sum_by_7'). Register it with \
             `AggregateUdfFromProto::register_proto`"
        ),
        "{err}"
    );
    assert!(
        err.to_string()
            .contains("Registered aggregate function types: datafusion.tests.OtherAgg"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn stateless_udaf_round_trips_by_name() -> Result<()> {
    let sum = Arc::unwrap_or_clone(sum_udaf());
    let plan = aggregate(vec![sum])?;
    let nodes = aggregate_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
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
    assert_eq!(run(decoded, &ctx).await?, vec![vec![6]]);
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

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        if node.name() == "codec_sum" {
            buf.extend_from_slice(&11i64.to_le_bytes());
        }
        Ok(())
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        let factor = i64::from_le_bytes(buf.try_into().unwrap());
        Ok(Arc::new(AggregateUDF::new_from_impl(CodecSum(
            SumScaled::new(name, factor),
        ))))
    }
}

/// Like `SumScaled`, but with no `try_encode_state`: only the codec knows it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CodecSum(SumScaled);
impl AggregateUDFImpl for CodecSum {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn signature(&self) -> &Signature {
        self.0.signature()
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        self.0.return_type(t)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.0.accumulator(args)
    }
}

#[tokio::test]
async fn codec_written_definition_still_uses_codec() -> Result<()> {
    let udaf = AggregateUDF::new_from_impl(CodecSum(SumScaled::new("codec_sum", 11)));
    let plan = aggregate(vec![udaf])?;
    let nodes = aggregate_nodes(Arc::clone(&plan), &FactorCodec)?;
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
    assert_eq!(run(decoded, &ctx).await?, vec![vec![66]]);
    Ok(())
}
