// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::Schema;
use arrow::ipc::writer::StreamWriter;
use datafusion_common::{Result, internal_err};
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_physical_expr::{HigherOrderFunctionExpr, ScalarFunctionExpr};
use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;
use datafusion_physical_plan::proto::ExecutionPlanEncodeCtx;
use datafusion_physical_plan::udaf::AggregateFunctionExpr;
use datafusion_physical_plan::windows::encode_physical_window_expr;
use datafusion_physical_plan::{Partitioning, PhysicalExpr, WindowExpr};

use super::{
    ConverterPlanEncoder, DefaultPhysicalProtoConverter, PhysicalExtensionCodec,
    PhysicalProtoConverterExtension, encode_human_display_alias,
};
use crate::protobuf::{self, PhysicalSortExprNode, physical_aggregate_expr_node};

#[expect(clippy::needless_pass_by_value)]
pub fn serialize_physical_aggr_expr(
    aggr_expr: Arc<AggregateFunctionExpr>,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<protobuf::PhysicalExprNode> {
    let expressions =
        serialize_physical_exprs(&aggr_expr.expressions(), codec, proto_converter)?;
    let order_bys = serialize_physical_sort_exprs(
        aggr_expr.order_bys().iter().cloned(),
        codec,
        proto_converter,
    )?;

    let name = aggr_expr.fun().name().to_string();
    let (fun_definition, fun_type_name) = encode_aggregate_udf(aggr_expr.fun(), codec)?;
    let human_display = match (aggr_expr.human_display(), aggr_expr.human_display_alias())
    {
        (Some(display), Some(alias)) => encode_human_display_alias(display, alias),
        (Some(display), None) => display.to_string(),
        (None, _) => String::new(),
    };
    Ok(protobuf::PhysicalExprNode {
        expr_id: None,
        expr_type: Some(protobuf::physical_expr_node::ExprType::AggregateExpr(
            protobuf::PhysicalAggregateExprNode {
                aggregate_function: Some(physical_aggregate_expr_node::AggregateFunction::UserDefinedAggrFunction(name)),
                expr: expressions,
                ordering_req: order_bys,
                distinct: aggr_expr.is_distinct(),
                ignore_nulls: aggr_expr.ignore_nulls(),
                fun_definition,
                human_display,
                is_reversed: aggr_expr.is_reversed(),
                fun_type_name,
            },
        )),
    })
}

pub fn serialize_physical_window_expr(
    window_expr: &Arc<dyn WindowExpr>,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<protobuf::PhysicalWindowExprNode> {
    let encoder = ConverterPlanEncoder {
        codec,
        proto_converter,
    };
    encode_physical_window_expr(window_expr, &ExecutionPlanEncodeCtx::new(&encoder))
}

pub fn serialize_physical_sort_exprs<I>(
    sort_exprs: I,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Vec<PhysicalSortExprNode>>
where
    I: IntoIterator<Item = PhysicalSortExpr>,
{
    sort_exprs
        .into_iter()
        .map(|sort_expr| serialize_physical_sort_expr(sort_expr, codec, proto_converter))
        .collect()
}

pub fn serialize_physical_sort_expr(
    sort_expr: PhysicalSortExpr,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<PhysicalSortExprNode> {
    let PhysicalSortExpr { expr, options } = sort_expr;
    let expr = proto_converter.physical_expr_to_proto(&expr, codec)?;
    Ok(PhysicalSortExprNode {
        expr: Some(Box::new(expr)),
        asc: !options.descending,
        nulls_first: options.nulls_first,
    })
}

pub fn serialize_physical_exprs<'a, I>(
    values: I,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Vec<protobuf::PhysicalExprNode>>
where
    I: IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
{
    values
        .into_iter()
        .map(|value| proto_converter.physical_expr_to_proto(value, codec))
        .collect()
}

/// Serialize a `PhysicalExpr` to default protobuf representation.
///
/// If required, a [`PhysicalExtensionCodec`] can be provided which can handle
/// serialization of udfs requiring specialized serialization (see [`PhysicalExtensionCodec::try_encode_udf`])
pub fn serialize_physical_expr(
    value: &Arc<dyn PhysicalExpr>,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<protobuf::PhysicalExprNode> {
    serialize_physical_expr_with_converter(
        value,
        codec,
        &DefaultPhysicalProtoConverter {},
    )
}

/// Concrete [`PhysicalExprEncode`] driver used to back
/// [`PhysicalExprEncodeCtx`] when expressions invoke `PhysicalExpr::to_proto`.
///
/// Wraps the existing extension codec + converter pair so individual
/// expressions can recurse into children without depending on
/// `datafusion-proto` directly.
///
/// [`PhysicalExprEncode`]: datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncode
/// [`PhysicalExprEncodeCtx`]: datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx
struct ConverterEncoder<'a> {
    codec: &'a dyn PhysicalExtensionCodec,
    proto_converter: &'a dyn PhysicalProtoConverterExtension,
}

impl datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncode
    for ConverterEncoder<'_>
{
    fn encode(&self, expr: &Arc<dyn PhysicalExpr>) -> Result<protobuf::PhysicalExprNode> {
        self.proto_converter
            .physical_expr_to_proto(expr, self.codec)
    }
}

/// Serialize a `PhysicalExpr` to default protobuf representation.
///
/// If required, a [`PhysicalExtensionCodec`] can be provided which can handle
/// serialization of udfs requiring specialized serialization (see [`PhysicalExtensionCodec::try_encode_udf`]).
/// A [`PhysicalProtoConverterExtension`] can be provided to handle the
/// conversion process (see [`PhysicalProtoConverterExtension::physical_expr_to_proto`]).
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
pub fn serialize_physical_expr_with_converter(
    value: &Arc<dyn PhysicalExpr>,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<protobuf::PhysicalExprNode> {
    let expr = value.as_ref();
    let expr_id = value.expression_id();

    // Give the expression a chance to serialize itself first. Returning
    // `Ok(Some(node))` lets expressions with private state (e.g.
    // `DynamicFilterPhysicalExpr`) avoid exposing pub-for-proto accessors.
    // `Ok(None)` falls through to the downcast chain below — that's the
    // default for built-in expressions which haven't been migrated yet.
    let encoder = ConverterEncoder {
        codec,
        proto_converter,
    };
    let ctx = datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx::new(&encoder);
    if let Some(mut node) = expr.try_to_proto(&ctx)? {
        // Stamp the expression's identity here, at the common boundary, so
        // a hook that builds its node with a helper such as
        // `extension_expr_node` (which cannot see the id) keeps the same
        // dedup behaviour as the downcast path below. A hook that set its
        // own `expr_id` keeps it.
        if node.expr_id.is_none() {
            node.expr_id = expr_id;
        }
        return Ok(node);
    }

    if let Some(expr) = expr.downcast_ref::<ScalarFunctionExpr>() {
        let (fun_definition, fun_type_name) = encode_scalar_udf(expr.fun(), codec)?;
        let return_field = expr.return_field(&Schema::empty())?;
        Ok(protobuf::PhysicalExprNode {
            expr_id,
            expr_type: Some(protobuf::physical_expr_node::ExprType::ScalarUdf(
                protobuf::PhysicalScalarUdfNode {
                    name: expr.name().to_string(),
                    args: serialize_physical_exprs(expr.args(), codec, proto_converter)?,
                    fun_definition,
                    fun_type_name,
                    return_type: Some(return_field.data_type().try_into()?),
                    nullable: return_field.is_nullable(),
                    return_field_name: return_field.name().to_string(),
                    return_field_metadata: return_field.metadata().into(),
                },
            )),
        })
    } else if let Some(expr) = expr.downcast_ref::<HigherOrderFunctionExpr>() {
        let (fun_definition, fun_type_name) = encode_higher_order_udf(expr.fun(), codec)?;
        Ok(protobuf::PhysicalExprNode {
            expr_id,
            expr_type: Some(protobuf::physical_expr_node::ExprType::HigherOrderUdf(
                protobuf::PhysicalHigherOrderUdfNode {
                    name: expr.name().to_string(),
                    args: serialize_physical_exprs(expr.args(), codec, proto_converter)?,
                    fun_definition,
                    fun_type_name,
                },
            )),
        })
    } else {
        let mut buf: Vec<u8> = vec![];
        match codec.try_encode_expr(value, &mut buf, &ctx) {
            Ok(_) => {
                let inputs: Vec<protobuf::PhysicalExprNode> = value
                    .children()
                    .into_iter()
                    .map(|e| proto_converter.physical_expr_to_proto(e, codec))
                    .collect::<Result<_>>()?;
                Ok(protobuf::PhysicalExprNode {
                    expr_id,
                    expr_type: Some(protobuf::physical_expr_node::ExprType::Extension(
                        protobuf::PhysicalExtensionExprNode {
                            expr: buf,
                            inputs,
                            // The codec *is* the discriminator on this path,
                            // so no name is written. Expressions that want
                            // registry decoding write their own node from
                            // `try_to_proto`.
                            expr_name: None,
                        },
                    )),
                })
            }
            Err(e) => internal_err!(
                "Unsupported physical expr and extension codec failed with [{e}]. Expr: {value:?}"
            ),
        }
    }
}

pub fn serialize_partitioning(
    partitioning: &Partitioning,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<protobuf::Partitioning> {
    let encoder = ConverterEncoder {
        codec,
        proto_converter,
    };
    partitioning.try_to_proto(
        &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx::new(&encoder),
    )
}

pub fn serialize_file_scan_config(
    conf: &FileScanConfig,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<protobuf::FileScanExecConf> {
    let encoder = ConverterPlanEncoder {
        codec,
        proto_converter,
    };
    conf.try_to_proto(&ExecutionPlanEncodeCtx::new(&encoder))
}

pub fn serialize_maybe_filter(
    expr: Option<Arc<dyn PhysicalExpr>>,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<protobuf::MaybeFilter> {
    match expr {
        None => Ok(protobuf::MaybeFilter { expr: None }),
        Some(expr) => Ok(protobuf::MaybeFilter {
            expr: Some(proto_converter.physical_expr_to_proto(&expr, codec)?),
        }),
    }
}

#[deprecated(
    since = "55.0.0",
    note = "unused by DataFusion; `MemorySourceConfig` serializes its record batches itself via `DataSource::try_to_proto`"
)]
pub fn serialize_record_batches(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    if batches.is_empty() {
        return Ok(vec![]);
    }
    let schema = batches[0].schema();
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, &schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(buf)
}

/// Encode a scalar UDF's definition as `(fun_definition, fun_type_name)`.
///
/// The function's own [`ScalarUDFImpl::try_encode_state`] wins over the
/// codec, as the extension expression and plan registries do. Its payload is
/// kept even when empty, because `fun_type_name` says who wrote it. Codec
/// bytes keep the old wire semantics: empty means "by name".
///
/// [`ScalarUDFImpl::try_encode_state`]: datafusion_expr::ScalarUDFImpl::try_encode_state
pub(crate) fn encode_scalar_udf(
    fun: &datafusion_expr::ScalarUDF,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<(Option<Vec<u8>>, Option<String>)> {
    if let Some(state) = fun.try_encode_state()? {
        return Ok((Some(state.payload), Some(state.type_name.to_string())));
    }
    let mut buf = Vec::new();
    codec.try_encode_udf(fun, &mut buf)?;
    Ok(((!buf.is_empty()).then_some(buf), None))
}

/// Encode an aggregate UDF's definition as `(fun_definition, fun_type_name)`,
/// with the precedence of [`encode_scalar_udf`].
pub(crate) fn encode_aggregate_udf(
    fun: &datafusion_expr::AggregateUDF,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<(Option<Vec<u8>>, Option<String>)> {
    if let Some(state) = fun.try_encode_state()? {
        return Ok((Some(state.payload), Some(state.type_name.to_string())));
    }
    let mut buf = Vec::new();
    codec.try_encode_udaf(fun, &mut buf)?;
    Ok(((!buf.is_empty()).then_some(buf), None))
}

/// Encode a window UDF's definition as `(fun_definition, fun_type_name)`,
/// with the precedence of [`encode_scalar_udf`].
pub(crate) fn encode_window_udf(
    fun: &datafusion_expr::WindowUDF,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<(Option<Vec<u8>>, Option<String>)> {
    if let Some(state) = fun.try_encode_state()? {
        return Ok((Some(state.payload), Some(state.type_name.to_string())));
    }
    let mut buf = Vec::new();
    codec.try_encode_udwf(fun, &mut buf)?;
    Ok(((!buf.is_empty()).then_some(buf), None))
}

/// Encode a higher-order function's definition as
/// `(fun_definition, fun_type_name)`, with the precedence of
/// [`encode_scalar_udf`].
pub(crate) fn encode_higher_order_udf(
    fun: &datafusion_expr::HigherOrderUDF,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<(Option<Vec<u8>>, Option<String>)> {
    if let Some(state) = fun.try_encode_state()? {
        return Ok((Some(state.payload), Some(state.type_name.to_string())));
    }
    let mut buf = Vec::new();
    codec.try_encode_higher_order_function(fun, &mut buf)?;
    Ok(((!buf.is_empty()).then_some(buf), None))
}
