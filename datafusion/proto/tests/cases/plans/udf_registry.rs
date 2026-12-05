// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stateful scalar UDFs decoded through a `ProtoDecoderRegistry` instead of a
//! `PhysicalExtensionCodec`.

use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::expressions::col;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_execution::proto::ScalarUdfFromProto;
use datafusion_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, UDFState,
    Volatility, create_udf,
};
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_proto::bytes::{
    physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
    physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
use datafusion_proto::physical_plan::{
    DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
};
use datafusion_proto::protobuf::physical_expr_node::ExprType;

/// `scale_by(x)` multiplies `x` by `factor`. One type, many SQL names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ScaleBy {
    name: String,
    factor: i64,
    signature: Signature,
}

impl ScaleBy {
    fn new(name: &str, factor: i64) -> Self {
        Self {
            name: name.to_string(),
            factor,
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ScaleBy {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Array(array) = &args.args[0] else {
            return exec_err!("expected an array");
        };
        let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
        let out: Int64Array = array.iter().map(|v| v.map(|v| v * self.factor)).collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }

    fn try_encode_state(&self) -> Result<Option<UDFState>> {
        Ok(Some(UDFState {
            type_name: Self::NAME,
            payload: self.factor.to_le_bytes().to_vec(),
        }))
    }
}

impl ScalarUdfFromProto for ScaleBy {
    const NAME: &'static str = "datafusion.tests.ScaleBy";

    fn try_from_proto(
        payload: &[u8],
        name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<ScalarUDF>> {
        let factor = i64::from_le_bytes(payload.try_into().unwrap());
        Ok(Arc::new(ScalarUDF::new_from_impl(ScaleBy::new(
            name, factor,
        ))))
    }
}

/// `ScaleBy` under the async wrapper. The decoder re-wraps.
#[async_trait::async_trait]
impl AsyncScalarUDFImpl for ScaleBy {
    async fn invoke_async_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<ColumnarValue> {
        self.invoke_with_args(args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AsyncScaleBy;
impl ScalarUdfFromProto for AsyncScaleBy {
    const NAME: &'static str = "datafusion.tests.AsyncScaleBy";
    fn try_from_proto(
        payload: &[u8],
        name: &str,
        _ctx: &TaskContext,
    ) -> Result<Arc<ScalarUDF>> {
        let factor = i64::from_le_bytes(payload.try_into().unwrap());
        Ok(Arc::new(
            AsyncScalarUDF::new(Arc::new(ScaleBy::new(name, factor))).into_scalar_udf(),
        ))
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]))
}

fn call(udf: ScalarUDF) -> Result<Arc<dyn PhysicalExpr>> {
    let schema = schema();
    Ok(Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(udf),
        vec![col("x", &schema)?],
        &schema,
        Arc::new(Default::default()),
    )?))
}

fn project(udfs: Vec<ScalarUDF>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )?;
    let source = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
    let exprs = udfs
        .into_iter()
        .map(|udf| {
            let name = udf.name().to_string();
            Ok((call(udf)?, name))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(exprs, source)?))
}

fn registry_session() -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    config.update_extension(ScaleBy::register_proto)?;
    config.update_extension(AsyncScaleBy::register_proto)?;
    Ok(SessionContext::new_with_config(config))
}

async fn run(
    plan: Arc<dyn ExecutionPlan>,
    ctx: &SessionContext,
) -> Result<Vec<Vec<i64>>> {
    let batches = collect(plan, ctx.task_ctx()).await?;
    let batch = &batches[0];
    Ok(batch
        .columns()
        .iter()
        .map(|c| {
            let c = c.as_any().downcast_ref::<Int64Array>().unwrap();
            c.values().to_vec()
        })
        .collect())
}

#[tokio::test]
async fn one_type_two_sql_names_round_trip() -> Result<()> {
    let plan = project(vec![
        ScalarUDF::new_from_impl(ScaleBy::new("scale_by_7", 7)),
        ScalarUDF::new_from_impl(ScaleBy::new("scale_by_3", 3)),
    ])?;
    let bytes = physical_plan_to_bytes(plan)?;

    let ctx = registry_session()?;
    assert!(ctx.state().scalar_functions().get("scale_by_7").is_none());
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(
        run(decoded, &ctx).await?,
        vec![vec![7, 14, 21], vec![3, 6, 9]]
    );
    Ok(())
}

#[test]
fn unregistered_type_name_errors() -> Result<()> {
    let plan = project(vec![ScalarUDF::new_from_impl(ScaleBy::new(
        "scale_by_7",
        7,
    ))])?;
    let bytes = physical_plan_to_bytes(plan)?;
    let mut config = SessionConfig::new();
    config.update_extension(AsyncScaleBy::register_proto)?;
    let ctx = SessionContext::new_with_config(config);
    let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
    assert!(
        err.to_string().contains(
            "No decoder is registered for the scalar function type \
             'datafusion.tests.ScaleBy' (function 'scale_by_7')"
        ),
        "{err}"
    );
    assert!(
        err.to_string()
            .contains("Registered scalar function types: datafusion.tests.AsyncScaleBy"),
        "{err}"
    );
    Ok(())
}

/// A decoder that ignores the SQL name it is given.
struct IgnoresName;
impl ScalarUdfFromProto for IgnoresName {
    const NAME: &'static str = ScaleBy::NAME;
    fn try_from_proto(
        payload: &[u8],
        _name: &str,
        ctx: &TaskContext,
    ) -> Result<Arc<ScalarUDF>> {
        ScaleBy::try_from_proto(payload, "other_name", ctx)
    }
}

#[test]
fn decoder_that_changes_the_sql_name_errors() -> Result<()> {
    let plan = project(vec![ScalarUDF::new_from_impl(ScaleBy::new(
        "scale_by_7",
        7,
    ))])?;
    let bytes = physical_plan_to_bytes(plan)?;
    let mut config = SessionConfig::new();
    config.update_extension(IgnoresName::register_proto)?;
    let ctx = SessionContext::new_with_config(config);
    let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
    assert!(
        err.to_string().contains(
            "Decoder for scalar function type 'datafusion.tests.ScaleBy' returned a \
             function named 'other_name', expected 'scale_by_7'"
        ),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn stateless_udf_round_trips_by_name() -> Result<()> {
    let udf = create_udf(
        "plus_one",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let ColumnarValue::Array(a) = &args[0] else {
                unreachable!()
            };
            let a = a.as_any().downcast_ref::<Int64Array>().unwrap();
            let out: Int64Array = a.iter().map(|v| v.map(|v| v + 1)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }),
    );
    let node =
        serialize_physical_expr(&call(udf.clone())?, &DefaultPhysicalExtensionCodec {})?;
    let Some(ExprType::ScalarUdf(node)) = node.expr_type else {
        panic!()
    };
    assert_eq!((node.fun_definition, node.fun_type_name), (None, None));

    let bytes = physical_plan_to_bytes(project(vec![udf.clone()])?)?;
    let ctx = SessionContext::new();
    ctx.register_udf(udf);
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(run(decoded, &ctx).await?, vec![vec![2, 3, 4]]);
    Ok(())
}

#[tokio::test]
async fn aliased_stateful_udf_round_trips() -> Result<()> {
    let udf =
        ScalarUDF::new_from_impl(ScaleBy::new("scale_by_5", 5)).with_aliases(["sb5"]);
    let bytes = physical_plan_to_bytes(project(vec![udf])?)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(run(decoded, &ctx).await?, vec![vec![5, 10, 15]]);
    Ok(())
}

/// The async wrapper must forward `try_encode_state`, or the payload is lost
/// and the decoder silently looks the function up by name.
#[test]
fn async_wrapped_stateful_udf_keeps_state() -> Result<()> {
    let udf =
        AsyncScalarUDF::new(Arc::new(ScaleBy::new("scale_by_4", 4))).into_scalar_udf();
    let node = serialize_physical_expr(&call(udf)?, &DefaultPhysicalExtensionCodec {})?;
    let Some(ExprType::ScalarUdf(node)) = node.expr_type else {
        panic!()
    };
    // `ScaleBy` writes its own NAME, not the async one: the wrapper forwards
    // the inner type's state, so the decoder must know to re-wrap.
    assert_eq!(node.fun_type_name.as_deref(), Some(ScaleBy::NAME));
    assert_eq!(node.fun_definition, Some(4i64.to_le_bytes().to_vec()));
    Ok(())
}

/// A codec that writes `fun_definition` itself, for a stateless UDF.
#[derive(Debug)]
struct NameCodec;
impl PhysicalExtensionCodec for NameCodec {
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

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        if node.name() == "codec_scale" {
            buf.extend_from_slice(&11i64.to_le_bytes());
        }
        Ok(())
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        let factor = i64::from_le_bytes(buf.try_into().unwrap());
        Ok(Arc::new(ScalarUDF::new_from_impl(CodecScale(
            ScaleBy::new(name, factor),
        ))))
    }
}

/// Like `ScaleBy`, but with no `try_encode_state`: only the codec knows it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CodecScale(ScaleBy);
impl ScalarUDFImpl for CodecScale {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn signature(&self) -> &Signature {
        self.0.signature()
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        self.0.return_type(t)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}

#[tokio::test]
async fn codec_written_definition_still_uses_codec() -> Result<()> {
    let udf = ScalarUDF::new_from_impl(CodecScale(ScaleBy::new("codec_scale", 11)));
    let node = serialize_physical_expr(&call(udf.clone())?, &NameCodec)?;
    let Some(ExprType::ScalarUdf(node)) = node.expr_type else {
        panic!()
    };
    assert_eq!(node.fun_type_name, None);

    let bytes =
        physical_plan_to_bytes_with_extension_codec(project(vec![udf])?, &NameCodec)?;
    let ctx = registry_session()?;
    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        &NameCodec,
    )?;
    assert_eq!(run(decoded, &ctx).await?, vec![vec![11, 22, 33]]);
    Ok(())
}
