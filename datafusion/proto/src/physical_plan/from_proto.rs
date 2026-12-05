// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Serde code to convert from protocol buffers to Rust data structures.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::SortOptions;
use arrow::datatypes::{Field, Schema};
use arrow::ipc::reader::StreamReader;
use datafusion_common::{DataFusionError, Result, not_impl_err};
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_execution::proto::{
    aggregate_udf_names, decode_aggregate_udf, decode_higher_order_udf,
    decode_scalar_udf, decode_window_udf, higher_order_udf_names, scalar_udf_names,
    window_udf_names,
};
use datafusion_execution::{FunctionRegistry, TaskContext};
use datafusion_expr::{AggregateUDF, HigherOrderUDF, ScalarUDF, WindowUDF};
use datafusion_physical_expr::expressions::{LambdaExpr, LambdaVariable};
use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion_physical_expr::{
    HigherOrderFunctionExpr, PhysicalSortExpr, ScalarFunctionExpr,
};
use datafusion_physical_plan::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr,
    LikeExpr, Literal, NegativeExpr, NotExpr, SqlSimilarToPattern, TryCastExpr,
    UnKnownColumn,
};
use datafusion_physical_plan::joins::HashExpr;
use datafusion_physical_plan::proto::ExecutionPlanDecodeCtx;
use datafusion_physical_plan::proto::{
    ProtoDecoderRegistry, decode_physical_expr, physical_expr_names,
};
use datafusion_physical_plan::repartition::RangeExpr;
use datafusion_physical_plan::windows::decode_physical_window_expr;
use datafusion_physical_plan::{Partitioning, PhysicalExpr, WindowExpr};
use datafusion_proto_common::common::proto_error;

use super::{
    ConverterPlanDecoder, DefaultPhysicalProtoConverter, PhysicalExtensionCodec,
    PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use crate::protobuf::physical_expr_node::ExprType;
use crate::{convert_required, protobuf};
use datafusion_physical_expr::expressions::DynamicFilterPhysicalExpr;

/// Parses a physical sort expression from a protobuf.
///
/// # Arguments
///
/// * `proto` - Input proto with physical sort expression node
/// * `input_schema` - The Arrow schema for the input, used for determining expression data types
///   when performing type coercion.
/// * `ctx` - Decode context carrying the task context, extension codec, and
///   any scoped state needed during recursive deserialization.
/// * `proto_converter` - Converter hooks used for recursive physical plan and
///   expression deserialization.
pub fn parse_physical_sort_expr(
    proto: &protobuf::PhysicalSortExprNode,
    ctx: &PhysicalPlanDecodeContext<'_>,
    input_schema: &Schema,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<PhysicalSortExpr> {
    if let Some(expr) = &proto.expr {
        let expr =
            proto_converter.proto_to_physical_expr(expr.as_ref(), input_schema, ctx)?;
        let options = SortOptions {
            descending: !proto.asc,
            nulls_first: proto.nulls_first,
        };
        Ok(PhysicalSortExpr { expr, options })
    } else {
        Err(proto_error("Unexpected empty physical expression"))
    }
}

/// Parses a physical sort expressions from a protobuf.
///
/// # Arguments
///
/// * `proto` - Input proto with vector of physical sort expression node
/// * `input_schema` - The Arrow schema for the input, used for determining expression data types
///   when performing type coercion.
/// * `ctx` - Decode context carrying the task context, extension codec, and
///   any scoped state needed during recursive deserialization.
/// * `proto_converter` - Converter hooks used for recursive physical plan and
///   expression deserialization.
pub fn parse_physical_sort_exprs(
    proto: &[protobuf::PhysicalSortExprNode],
    ctx: &PhysicalPlanDecodeContext<'_>,
    input_schema: &Schema,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Vec<PhysicalSortExpr>> {
    proto
        .iter()
        .map(|sort_expr| {
            parse_physical_sort_expr(sort_expr, ctx, input_schema, proto_converter)
        })
        .collect()
}

/// Parses a physical window expr from a protobuf.
///
/// # Arguments
///
/// * `proto` - Input proto with physical window expression node.
/// * `name` - Name of the window expression.
/// * `input_schema` - The Arrow schema for the input, used for determining
///   expression data types when performing type coercion.
/// * `ctx` - Decode context carrying the task context, extension codec, and
///   any scoped state needed during recursive deserialization.
/// * `proto_converter` - Converter hooks used for recursive physical plan and
///   expression deserialization.
pub fn parse_physical_window_expr(
    proto: &protobuf::PhysicalWindowExprNode,
    ctx: &PhysicalPlanDecodeContext<'_>,
    input_schema: &Schema,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Arc<dyn WindowExpr>> {
    let decoder = ConverterPlanDecoder {
        ctx,
        proto_converter,
    };
    decode_physical_window_expr(
        proto,
        &ExecutionPlanDecodeCtx::new(&decoder),
        input_schema,
    )
}

pub fn parse_physical_exprs<'a, I>(
    protos: I,
    ctx: &PhysicalPlanDecodeContext<'_>,
    input_schema: &Schema,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Vec<Arc<dyn PhysicalExpr>>>
where
    I: IntoIterator<Item = &'a protobuf::PhysicalExprNode>,
{
    protos
        .into_iter()
        .map(|p| proto_converter.proto_to_physical_expr(p, input_schema, ctx))
        .collect::<Result<Vec<_>>>()
}

/// Parses a physical expression from a protobuf.
///
/// # Arguments
///
/// * `proto` - Input proto with physical expression node
/// * `ctx` - Task context used to resolve registered functions.
/// * `input_schema` - The Arrow schema for the input, used for determining
///   expression data types when performing type coercion.
/// * `codec` - Physical extension codec used to construct the root decode
///   context for deserialization.
pub fn parse_physical_expr(
    proto: &protobuf::PhysicalExprNode,
    ctx: &TaskContext,
    input_schema: &Schema,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Arc<dyn PhysicalExpr>> {
    let decode_ctx = PhysicalPlanDecodeContext::new(ctx, codec);
    parse_physical_expr_with_converter(
        proto,
        input_schema,
        &decode_ctx,
        &DefaultPhysicalProtoConverter {},
    )
}

/// Parses a physical expression from a protobuf.
///
/// # Arguments
///
/// * `proto` - Input proto with physical expression node
/// * `input_schema` - The Arrow schema for the input, used for determining
///   expression data types when performing type coercion.
/// * `ctx` - Decode context carrying the task context, extension codec, and
///   any scoped state needed during recursive deserialization.
/// * `proto_converter` - Converter hooks used for recursive physical plan and
///   expression deserialization.
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
pub fn parse_physical_expr_with_converter(
    proto: &protobuf::PhysicalExprNode,
    input_schema: &Schema,
    ctx: &PhysicalPlanDecodeContext<'_>,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Arc<dyn PhysicalExpr>> {
    let expr_type = proto
        .expr_type
        .as_ref()
        .ok_or_else(|| proto_error("Unexpected empty physical expression"))?;

    // Decoder context handed to per-expression `try_from_proto` constructors.
    // This is the new shape the codebase is migrating toward (see #21835);
    // the remaining `ExprType` variants stay matched inline until they migrate.
    let decoder = ConverterDecoder {
        ctx,
        proto_converter,
    };
    let decode_ctx =
        datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx::new(
            input_schema,
            &decoder,
        );

    let pexpr: Arc<dyn PhysicalExpr> = match expr_type {
        // Migrated expressions take the whole `PhysicalExprNode` and unwrap
        // their own `ExprType` variant — see #21835. This match only routes
        // to the right constructor.
        ExprType::Column(_) => Column::try_from_proto(proto, &decode_ctx)?,
        ExprType::UnknownColumn(_) => UnKnownColumn::try_from_proto(proto, &decode_ctx)?,
        ExprType::Literal(_) | ExprType::LiteralWithMetadata(_) => {
            Literal::try_from_proto(proto, &decode_ctx)?
        }
        ExprType::BinaryExpr(_) => BinaryExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::AggregateExpr(_) => {
            return not_impl_err!(
                "Cannot convert aggregate expr node to physical expression"
            );
        }
        ExprType::WindowExpr(_) => {
            return not_impl_err!(
                "Cannot convert window expr node to physical expression"
            );
        }
        ExprType::Sort(_) => {
            return not_impl_err!("Cannot convert sort expr node to physical expression");
        }
        ExprType::IsNullExpr(_) => IsNullExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::IsNotNullExpr(_) => IsNotNullExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::NotExpr(_) => NotExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::Negative(_) => NegativeExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::InList(_) => InListExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::Case(_) => CaseExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::Cast(_) => CastExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::TryCast(_) => TryCastExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::ScalarUdf(e) => {
            let protobuf::PhysicalScalarUdfNode {
                name,
                args,
                fun_definition,
                fun_type_name,
                return_type,
                nullable,
                return_field_name,
                return_field_metadata,
            } = e;
            let udf = match (fun_type_name, fun_definition) {
                (Some(type_name), payload) => decode_self_encoded_udf(
                    ctx.task_ctx(),
                    name,
                    type_name,
                    payload.as_deref().unwrap_or_default(),
                )?,
                (None, Some(buf)) => ctx.codec().try_decode_udf(name, buf)?,
                (None, None) => ctx
                    .task_ctx()
                    .udf(name.as_str())
                    .or_else(|_| ctx.codec().try_decode_udf(name, &[]))?,
            };
            let scalar_fun_def = Arc::clone(&udf);

            let args = parse_physical_exprs(args, ctx, input_schema, proto_converter)?;

            let config_options = Arc::clone(ctx.task_ctx().session_config().options());

            let return_field = Field::new(
                return_field_name,
                convert_required!(return_type)?,
                *nullable,
            )
            .with_metadata(return_field_metadata.clone());

            Arc::new(ScalarFunctionExpr::new(
                name.as_str(),
                scalar_fun_def,
                args,
                Arc::new(return_field),
                config_options,
            ))
        }
        ExprType::HigherOrderUdf(e) => {
            let func = match (&e.fun_type_name, &e.fun_definition) {
                (Some(type_name), payload) => decode_self_encoded_higher_order_udf(
                    ctx.task_ctx(),
                    &e.name,
                    type_name,
                    payload.as_deref().unwrap_or_default(),
                )?,
                (None, Some(buf)) => {
                    ctx.codec().try_decode_higher_order_function(&e.name, buf)?
                }
                (None, None) => ctx
                    .task_ctx()
                    .higher_order_function(e.name.as_str())
                    .or_else(|_| {
                        ctx.codec().try_decode_higher_order_function(&e.name, &[])
                    })?,
            };
            let func_def = Arc::clone(&func);

            let args = parse_physical_exprs(&e.args, ctx, input_schema, proto_converter)?;

            let config_options = Arc::clone(ctx.task_ctx().session_config().options());

            Arc::new(HigherOrderFunctionExpr::try_new_with_schema(
                func_def,
                args,
                input_schema,
                config_options,
            )?)
        }
        ExprType::LikeExpr(_) => LikeExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::HashExpr(_) => HashExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::RangeExpr(_) => RangeExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::ScalarSubquery(_) => {
            let results = ctx.scalar_subquery_results().ok_or_else(|| {
                proto_error(
                    "ScalarSubqueryExpr can only be deserialized as part \
                         of a surrounding ScalarSubqueryExec",
                )
            })?;
            ScalarSubqueryExpr::try_from_proto(proto, &decode_ctx, results)?
        }
        ExprType::DynamicFilter(_) => {
            DynamicFilterPhysicalExpr::try_from_proto(proto, &decode_ctx)?
        }
        ExprType::SqlSimilarToPattern(_) => {
            SqlSimilarToPattern::try_from_proto(proto, &decode_ctx)?
        }
        ExprType::Extension(extension) => {
            // Lookup-order policy, the same one extension plans use: an
            // expression that named itself on the wire and is registered on
            // this session decodes itself, no codec involved. Anything else —
            // no name, or a name this session has no decoder for — takes the
            // codec path, which is also every node written before `expr_name`
            // existed. `None` from the registry means no decoder claims the
            // name; a decode *failure* is returned as-is rather than falling
            // through to the codec.
            let registry = ctx
                .task_ctx()
                .session_config()
                .get_extension::<ProtoDecoderRegistry>();
            if let Some(registry) = registry.as_ref()
                && let Some(decoded) = decode_physical_expr(registry, proto, &decode_ctx)
            {
                return decoded;
            }

            let inputs: Vec<Arc<dyn PhysicalExpr>> = extension
                .inputs
                .iter()
                .map(|e| proto_converter.proto_to_physical_expr(e, input_schema, ctx))
                .collect::<Result<_>>()?;
            ctx.codec()
                .try_decode_expr(extension.expr.as_slice(), &inputs, &decode_ctx)
                .map_err(|e| match extension.expr_name.as_deref() {
                    // The writer named the expression but this session has no
                    // decoder for it: say so, rather than leaving only the
                    // codec's error to explain a missing registration.
                    Some(expr_name) => unregistered_extension_expr_context(
                        expr_name,
                        registry.as_deref(),
                        e,
                    ),
                    None => e,
                })?
        }
        ExprType::Lambda(_) => LambdaExpr::try_from_proto(proto, &decode_ctx)?,
        ExprType::LambdaVariable(_) => {
            LambdaVariable::try_from_proto(proto, &decode_ctx)?
        }
    };

    Ok(pexpr)
}

pub fn parse_protobuf_hash_partitioning(
    partitioning: Option<&protobuf::PhysicalHashRepartition>,
    ctx: &PhysicalPlanDecodeContext<'_>,
    input_schema: &Schema,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Option<Partitioning>> {
    // Delegate to the shared decoder rather than keep a second copy of the hash
    // wire format: a partition count that does not fit in `usize` (a 32-bit
    // target reading a plan written on a 64-bit one) is then an error here too
    // instead of a panic.
    let hash = partitioning.map(|hash_part| protobuf::Partitioning {
        partition_method: Some(protobuf::partitioning::PartitionMethod::Hash(
            hash_part.clone(),
        )),
    });
    parse_protobuf_partitioning(hash.as_ref(), ctx, input_schema, proto_converter)
}

pub fn parse_protobuf_partitioning(
    partitioning: Option<&protobuf::Partitioning>,
    ctx: &PhysicalPlanDecodeContext<'_>,
    input_schema: &Schema,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Option<Partitioning>> {
    let decoder = ConverterDecoder {
        ctx,
        proto_converter,
    };
    let decode_ctx =
        datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx::new(
            input_schema,
            &decoder,
        );
    partitioning
        .map(|partitioning| Partitioning::try_from_proto(partitioning, &decode_ctx))
        .transpose()
        .map(Option::flatten)
}
#[deprecated(
    since = "55.0.0",
    note = "unused by DataFusion; use `FileScanConfig::parse_table_schema_from_proto` to reconstruct the full table schema"
)]
pub fn parse_protobuf_file_scan_schema(
    proto: &protobuf::FileScanExecConf,
) -> Result<Arc<Schema>> {
    Ok(Arc::new(convert_required!(proto.schema)?))
}

/// Parses a TableSchema from protobuf, extracting the file schema and partition columns
pub fn parse_table_schema_from_proto(
    proto: &protobuf::FileScanExecConf,
) -> Result<TableSchema> {
    FileScanConfig::parse_table_schema_from_proto(proto)
}

pub fn parse_protobuf_file_scan_config(
    proto: &protobuf::FileScanExecConf,
    ctx: &PhysicalPlanDecodeContext<'_>,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    file_source: Arc<dyn FileSource>,
) -> Result<FileScanConfig> {
    let decoder = ConverterPlanDecoder {
        ctx,
        proto_converter,
    };
    FileScanConfig::try_from_proto(
        proto,
        &ExecutionPlanDecodeCtx::new(&decoder),
        file_source,
    )
}

#[deprecated(
    since = "55.0.0",
    note = "unused by DataFusion; `MemorySourceConfig` deserializes its record batches itself via `MemorySourceConfig::try_from_proto`"
)]
pub fn parse_record_batches(buf: &[u8]) -> Result<Vec<RecordBatch>> {
    if buf.is_empty() {
        return Ok(vec![]);
    }
    let reader = StreamReader::try_new(buf, None)?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

/// Concrete [`PhysicalExprDecode`] driver that backs
/// [`PhysicalExprDecodeCtx`] inside `parse_physical_expr_with_converter`.
///
/// Today this is a thin wrapper that re-enters the central match through
/// `proto_to_physical_expr`; once more expressions migrate, the central match
/// shrinks and a future builder-style decoder can take over.
///
/// [`PhysicalExprDecode`]: datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode
/// [`PhysicalExprDecodeCtx`]: datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx
struct ConverterDecoder<'a, 'b> {
    ctx: &'a PhysicalPlanDecodeContext<'b>,
    proto_converter: &'a dyn PhysicalProtoConverterExtension,
}

/// Error for a `PhysicalExtensionExprNode` that names its expression type but
/// finds no decoder registered for that name.
///
/// Lists what *is* registered, because the usual cause is a session configured
/// on the writing side but not on the reading one. The codec's own error is
/// kept as the cause rather than reworded: the codec may have failed for a
/// reason that has nothing to do with the missing registration, and a caller
/// matching on the error kind must still see the kind the codec chose.
fn unregistered_extension_expr_context(
    expr_name: &str,
    registry: Option<&ProtoDecoderRegistry>,
    codec_error: DataFusionError,
) -> DataFusionError {
    let mut registered: Vec<&str> = registry
        .map(|registry| physical_expr_names(registry).collect())
        .unwrap_or_default();
    registered.sort_unstable();
    let registered = if registered.is_empty() {
        "none".to_string()
    } else {
        registered.join(", ")
    };
    codec_error.context(format!(
        "No decoder is registered for the extension PhysicalExpr '{expr_name}'. Register \
         the expression in the ProtoDecoderRegistry attached to the decoding session's \
         SessionConfig, or supply a PhysicalExtensionCodec that handles it. Registered \
         extension expressions: {registered}"
    ))
}

impl datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode
    for ConverterDecoder<'_, '_>
{
    fn decode(
        &self,
        node: &protobuf::PhysicalExprNode,
        schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        self.proto_converter
            .proto_to_physical_expr(node, schema, self.ctx)
    }

    fn session(&self) -> Option<&dyn std::any::Any> {
        Some(self.ctx.task_ctx())
    }
}

/// Decode a scalar UDF that wrote its own state, with the registry decoder for
/// `type_name`. There is no codec fallback: `fun_type_name` says the codec did
/// not write the payload.
fn decode_self_encoded_udf(
    task_ctx: &TaskContext,
    name: &str,
    type_name: &str,
    payload: &[u8],
) -> Result<Arc<ScalarUDF>> {
    decode_self_encoded(
        task_ctx,
        SelfEncoded {
            kind: "scalar",
            trait_name: "ScalarUdfFromProto",
            name,
            type_name,
            payload,
        },
        decode_scalar_udf,
        |r| scalar_udf_names(r).collect(),
        |f| f.name(),
    )
}

/// Decode an aggregate UDF that wrote its own state. See
/// [`decode_self_encoded_udf`].
pub(crate) fn decode_self_encoded_udaf(
    task_ctx: &TaskContext,
    name: &str,
    type_name: &str,
    payload: &[u8],
) -> Result<Arc<AggregateUDF>> {
    decode_self_encoded(
        task_ctx,
        SelfEncoded {
            kind: "aggregate",
            trait_name: "AggregateUdfFromProto",
            name,
            type_name,
            payload,
        },
        decode_aggregate_udf,
        |r| aggregate_udf_names(r).collect(),
        |f| f.name(),
    )
}

/// Decode a window UDF that wrote its own state. See
/// [`decode_self_encoded_udf`].
pub(crate) fn decode_self_encoded_udwf(
    task_ctx: &TaskContext,
    name: &str,
    type_name: &str,
    payload: &[u8],
) -> Result<Arc<WindowUDF>> {
    decode_self_encoded(
        task_ctx,
        SelfEncoded {
            kind: "window",
            trait_name: "WindowUdfFromProto",
            name,
            type_name,
            payload,
        },
        decode_window_udf,
        |r| window_udf_names(r).collect(),
        |f| f.name(),
    )
}

/// Decode a higher-order function that wrote its own state. See
/// [`decode_self_encoded_udf`].
fn decode_self_encoded_higher_order_udf(
    task_ctx: &TaskContext,
    name: &str,
    type_name: &str,
    payload: &[u8],
) -> Result<Arc<HigherOrderUDF>> {
    decode_self_encoded(
        task_ctx,
        SelfEncoded {
            kind: "higher-order",
            trait_name: "HigherOrderUdfFromProto",
            name,
            type_name,
            payload,
        },
        decode_higher_order_udf,
        |r| higher_order_udf_names(r).collect(),
        |f| f.name(),
    )
}

/// What the wire says about one self-encoded function.
#[derive(Clone, Copy)]
struct SelfEncoded<'a> {
    /// The function kind, for error messages.
    kind: &'static str,
    /// The decoder trait to register, for error messages.
    trait_name: &'static str,
    name: &'a str,
    type_name: &'a str,
    payload: &'a [u8],
}

type RegistryDecodeFn<F> =
    fn(&ProtoDecoderRegistry, &str, &[u8], &str, &TaskContext) -> Option<Result<Arc<F>>>;

fn decode_self_encoded<F: ?Sized>(
    task_ctx: &TaskContext,
    wire: SelfEncoded<'_>,
    decode: RegistryDecodeFn<F>,
    names: impl for<'r> Fn(&'r ProtoDecoderRegistry) -> Vec<&'r str>,
    fun_name: impl Fn(&F) -> &str,
) -> Result<Arc<F>> {
    let SelfEncoded {
        kind,
        trait_name,
        name,
        type_name,
        payload,
    } = wire;
    let registry = task_ctx
        .session_config()
        .get_extension::<ProtoDecoderRegistry>();
    if let Some(decoded) = registry
        .as_deref()
        .and_then(|r| decode(r, type_name, payload, name, task_ctx))
    {
        let fun = decoded?;
        if fun_name(&fun) != name {
            return Err(proto_error(format!(
                "Decoder for {kind} function type '{type_name}' returned a function \
                 named '{}', expected '{name}'",
                fun_name(&fun)
            )));
        }
        return Ok(fun);
    }
    let mut registered: Vec<&str> = registry.as_deref().map(names).unwrap_or_default();
    registered.sort_unstable();
    let registered = if registered.is_empty() {
        "none".to_string()
    } else {
        registered.join(", ")
    };
    Err(proto_error(format!(
        "No decoder is registered for the {kind} function type '{type_name}' \
         (function '{name}'). Register it with `{trait_name}::register_proto` in the \
         ProtoDecoderRegistry attached to the decoding session's SessionConfig. \
         Registered {kind} function types: {registered}"
    )))
}
