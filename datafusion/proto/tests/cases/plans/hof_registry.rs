// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stateful higher-order functions decoded through a `ProtoDecoderRegistry`
//! instead of a `PhysicalExtensionCodec`.

use std::any::Any;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, ListArray};
use arrow::datatypes::{DataType, FieldRef};
use datafusion::execution::TaskContext;
use datafusion::functions_nested::array_transform::ArrayTransform;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, internal_err};
use datafusion_execution::proto::HigherOrderUdfFromProto;
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs,
    HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress,
    UDFState, ValueOrLambda,
};
use datafusion_physical_expr::HigherOrderFunctionExpr;
use datafusion_proto::bytes::{
    physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
    physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
use datafusion_proto::physical_plan::{
    DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
};
use datafusion_proto::protobuf::PhysicalHigherOrderUdfNode;
use datafusion_proto::protobuf::physical_expr_node::ExprType;

/// `array_transform` under another SQL name, carrying a `tag` that only the
/// wire can restore. One type, many SQL names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TaggedTransform {
    name: String,
    tag: i64,
    inner: ArrayTransform,
}

impl TaggedTransform {
    fn new(name: &str, tag: i64) -> Self {
        Self {
            name: name.to_string(),
            tag,
            inner: ArrayTransform::new(),
        }
    }
}

impl HigherOrderUDFImpl for TaggedTransform {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &HigherOrderSignature {
        self.inner.signature()
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_value_types(arg_types)
    }

    fn lambda_parameters(
        &self,
        step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        self.inner.lambda_parameters(step, fields)
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn try_encode_state(&self) -> Result<Option<UDFState>> {
        Ok(Some(UDFState {
            type_name: Self::NAME,
            payload: self.tag.to_le_bytes().to_vec(),
        }))
    }
}

impl HigherOrderUdfFromProto for TaggedTransform {
    const NAME: &'static str = "datafusion.tests.TaggedTransform";

    fn try_from_proto(
        payload: &[u8],
        name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<HigherOrderUDF>> {
        let tag = i64::from_le_bytes(payload.try_into().unwrap());
        Ok(Arc::new(HigherOrderUDF::new_from_impl(
            TaggedTransform::new(name, tag),
        )))
    }
}

/// An unrelated decoder, so the registry is not empty.
struct OtherHof;
impl HigherOrderUdfFromProto for OtherHof {
    const NAME: &'static str = "datafusion.tests.OtherHof";
    fn try_from_proto(
        _payload: &[u8],
        _name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<HigherOrderUDF>> {
        internal_err!("unused")
    }
}

/// Plan `SELECT <name>(a, x -> x * 2)` over one row `[1, 2, 3]`, with `hof`
/// registered in the planning session only.
async fn plan(hof: HigherOrderUDF) -> Result<Arc<dyn ExecutionPlan>> {
    // The default dialect does not parse lambdas.
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().set_str("datafusion.sql_parser.dialect", "duckdb"),
    );
    let name = hof.name().to_string();
    ctx.register_higher_order_function(Arc::new(hof));
    ctx.sql(&format!(
        "SELECT {name}(a, x -> x * 2) AS y FROM (VALUES (make_array(1, 2, 3))) t(a)"
    ))
    .await?
    .create_physical_plan()
    .await
}

/// The one higher-order function call in `plan`.
fn hof_expr(
    plan: &Arc<dyn ExecutionPlan>,
) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
    let projection = plan
        .as_ref()
        .downcast_ref::<ProjectionExec>()
        .expect("expected ProjectionExec");
    let expr = Arc::clone(&projection.expr()[0].expr);
    assert!(
        expr.downcast_ref::<HigherOrderFunctionExpr>().is_some(),
        "{expr:?}"
    );
    expr
}

fn hof_node(
    plan: &Arc<dyn ExecutionPlan>,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<PhysicalHigherOrderUdfNode> {
    let node = serialize_physical_expr(&hof_expr(plan), codec)?;
    let Some(ExprType::HigherOrderUdf(node)) = node.expr_type else {
        panic!("expected PhysicalHigherOrderUdfNode");
    };
    Ok(node)
}

fn decoded_tag(plan: &Arc<dyn ExecutionPlan>) -> Option<i64> {
    let expr = hof_expr(plan);
    let hof = expr
        .as_ref()
        .downcast_ref::<HigherOrderFunctionExpr>()
        .unwrap()
        .fun();
    let inner: &dyn Any = hof.inner().as_ref();
    inner.downcast_ref::<TaggedTransform>().map(|t| t.tag)
}

fn registry_session() -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    config.update_extension(TaggedTransform::register_proto)?;
    config.update_extension(OtherHof::register_proto)?;
    Ok(SessionContext::new_with_config(config))
}

async fn run(plan: Arc<dyn ExecutionPlan>, ctx: &SessionContext) -> Result<Vec<i64>> {
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(batches.len(), 1);
    let list = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(list.len(), 1);
    let values = list.value(0);
    Ok(values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec())
}

#[tokio::test]
async fn stateful_hof_round_trips_in_projection() -> Result<()> {
    let plan = plan(HigherOrderUDF::new_from_impl(TaggedTransform::new(
        "tagged_7", 7,
    )))
    .await?;
    let node = hof_node(&plan, &DefaultPhysicalExtensionCodec {})?;
    assert_eq!(
        (node.fun_type_name.as_deref(), node.fun_definition),
        (
            Some(TaggedTransform::NAME),
            Some(7i64.to_le_bytes().to_vec())
        )
    );

    let bytes = physical_plan_to_bytes(plan)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(decoded_tag(&decoded), Some(7));
    assert_eq!(run(decoded, &ctx).await?, vec![2, 4, 6]);
    Ok(())
}

#[tokio::test]
async fn aliased_stateful_hof_round_trips() -> Result<()> {
    let hof = HigherOrderUDF::new_from_impl(TaggedTransform::new("tagged_5", 5))
        .with_aliases(["t5"]);
    let bytes = physical_plan_to_bytes(plan(hof).await?)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(decoded_tag(&decoded), Some(5));
    Ok(())
}

#[tokio::test]
async fn unregistered_type_name_errors() -> Result<()> {
    let plan = plan(HigherOrderUDF::new_from_impl(TaggedTransform::new(
        "tagged_7", 7,
    )))
    .await?;
    let bytes = physical_plan_to_bytes(plan)?;
    let mut config = SessionConfig::new();
    config.update_extension(OtherHof::register_proto)?;
    let ctx = SessionContext::new_with_config(config);
    let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
    assert!(
        err.to_string().contains(
            "No decoder is registered for the higher-order function type \
             'datafusion.tests.TaggedTransform' (function 'tagged_7'). Register it with \
             `HigherOrderUdfFromProto::register_proto`"
        ),
        "{err}"
    );
    assert!(
        err.to_string().contains(
            "Registered higher-order function types: datafusion.tests.OtherHof"
        ),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn stateless_hof_round_trips_by_name() -> Result<()> {
    let plan = plan(HigherOrderUDF::new_from_impl(ArrayTransform::new())).await?;
    let node = hof_node(&plan, &DefaultPhysicalExtensionCodec {})?;
    assert_eq!((node.fun_definition, node.fun_type_name), (None, None));

    let bytes = physical_plan_to_bytes(plan)?;
    let ctx = SessionContext::new();
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(run(decoded, &ctx).await?, vec![2, 4, 6]);
    Ok(())
}

/// A codec that writes `fun_definition` itself.
#[derive(Debug)]
struct TagCodec;
impl PhysicalExtensionCodec for TagCodec {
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

    fn try_encode_higher_order_function(
        &self,
        node: &HigherOrderUDF,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if node.name() == "codec_tagged" {
            buf.extend_from_slice(&11i64.to_le_bytes());
        }
        Ok(())
    }

    fn try_decode_higher_order_function(
        &self,
        name: &str,
        buf: &[u8],
    ) -> Result<Arc<HigherOrderUDF>> {
        let tag = i64::from_le_bytes(buf.try_into().unwrap());
        Ok(Arc::new(HigherOrderUDF::new_from_impl(CodecTagged(
            TaggedTransform::new(name, tag),
        ))))
    }
}

/// Like `TaggedTransform`, but with no `try_encode_state`: only the codec
/// knows it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CodecTagged(TaggedTransform);
impl HigherOrderUDFImpl for CodecTagged {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn signature(&self) -> &HigherOrderSignature {
        self.0.signature()
    }
    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.0.coerce_value_types(arg_types)
    }
    fn lambda_parameters(
        &self,
        step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        self.0.lambda_parameters(step, fields)
    }
    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> Result<FieldRef> {
        self.0.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}

#[tokio::test]
async fn codec_written_definition_still_uses_codec() -> Result<()> {
    let plan = plan(HigherOrderUDF::new_from_impl(CodecTagged(
        TaggedTransform::new("codec_tagged", 11),
    )))
    .await?;
    let node = hof_node(&plan, &TagCodec)?;
    assert_eq!(
        (node.fun_definition, node.fun_type_name),
        (Some(11i64.to_le_bytes().to_vec()), None)
    );

    let bytes = physical_plan_to_bytes_with_extension_codec(plan, &TagCodec)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        &TagCodec,
    )?;
    let expr = hof_expr(&decoded);
    let hof = expr
        .as_ref()
        .downcast_ref::<HigherOrderFunctionExpr>()
        .unwrap()
        .fun();
    let inner: &dyn Any = hof.inner().as_ref();
    assert_eq!(
        inner.downcast_ref::<CodecTagged>().map(|t| t.0.tag),
        Some(11)
    );
    assert_eq!(run(decoded, &ctx).await?, vec![2, 4, 6]);
    Ok(())
}
