// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! See `main.rs` for how to run it.
//!
//! This example shows how to write an extension crate whose extensions can be
//! serialized and sent across the network in a distributed system.
//!
//! The [`numbers_crate`] module stands in for that crate. It provides:
//!
//! 1. A custom `PhysicalExpr`: [`numbers_crate::ScaleExpr`]
//! 2. A custom `ExecutionPlan`: [`numbers_crate::RepeatExec`]
//! 3. A custom `FileSource`: [`numbers_crate::NumbersSource`]
//! 4. A scalar UDF: `numbers_square`
//! 5. One function, [`numbers_crate::register_all`], that registers all of
//!    the above in a session
//!
//! The coordinator builds this plan, serializes it, and sends the bytes to a
//! worker:
//!
//! ```text
//! RepeatExec: times=2                  <- custom ExecutionPlan
//!   ProjectionExec                     <- built-in plan
//!     ScaleExpr(value)                 <- custom PhysicalExpr
//!     numbers_square(value)            <- scalar UDF
//!     DataSourceExec, FileScanConfig   <- built-in, DataFusion serializes them
//!       NumbersSource                  <- custom FileSource
//! ```
//!
//! | Kind                                           | Encode                              | Decode                                        |
//! |------------------------------------------------|-------------------------------------|-----------------------------------------------|
//! | `PhysicalExpr`, `ExecutionPlan`, `FileSource`  | The type writes its name and state  | The decoder registered under that name        |
//! | Scalar UDF                                     | DataFusion writes the function name | The function registered under that name       |
//!
//! Only the decoding side registers anything, so the worker calls
//! `register_all` and the coordinator does not have to.
//!
//! This example covers physical plans. It does not cover logical plans, or
//! functions that carry state of their own beyond their name.

use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{Result, assert_batches_eq};
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::SessionContext;
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};

pub async fn extension_crate() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("data.numbers");
    std::fs::write(&path, "1\n2\n3\n")?;
    let file_size = std::fs::metadata(&path)?.len();

    // The bytes are the only thing that the coordinator and the worker share.
    let bytes = coordinator(path.to_str().unwrap(), file_size)?;
    let batches = worker(&bytes).await?;

    assert_batches_eq!(
        [
            "+--------+---------+",
            "| scaled | squared |",
            "+--------+---------+",
            "| 10     | 1       |",
            "| 20     | 4       |",
            "| 30     | 9       |",
            "| 10     | 1       |",
            "| 20     | 4       |",
            "| 30     | 9       |",
            "+--------+---------+",
        ],
        &batches
    );
    Ok(())
}

/// Builds a plan from the crate's types and serializes it.
///
/// Each type encodes itself through its own `try_to_proto*` method, so the
/// coordinator registers nothing.
fn coordinator(path: &str, file_size: u64) -> Result<Bytes> {
    let plan = numbers_crate::scaled_squared_and_repeated(path, file_size)?;
    let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;
    println!(
        "Serialized this plan to {} bytes:\n{}",
        bytes.len(),
        displayable(plan.as_ref()).indent(true)
    );
    Ok(bytes)
}

/// Decodes the plan and runs it.
///
/// `register_all` is the only thing that the worker has to know about the
/// crate.
async fn worker(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    numbers_crate::register_all(&ctx)?;

    let plan = physical_plan_from_bytes(bytes, ctx.task_ctx().as_ref())?;
    collect(plan, ctx.task_ctx()).await
}

fn numbers_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}

/// What a crate outside DataFusion would publish.
mod numbers_crate {
    use std::fmt::{self, Display, Formatter};
    use std::hash::{Hash, Hasher};

    use datafusion::arrow::compute::kernels::numeric::mul;
    use datafusion::common::config::ConfigOptions;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{exec_datafusion_err, internal_err};
    use datafusion::datasource::file::ExtensionFileSourceFromProto;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::datasource::physical_plan::{
        FileGroup, FileOpenFuture, FileOpener, FileScanConfig, FileScanConfigBuilder,
        FileSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::datasource::table_schema::TableSchema;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
    use datafusion::physical_expr::{
        EquivalenceProperties, PhysicalExpr, ScalarFunctionExpr,
    };
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::proto::{
        ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, ExtensionExprFromProto,
        ExtensionPlanFromProto, PhysicalExprDecodeCtx, PhysicalExprEncodeCtx,
        ProtoDecoderRegistry, extension_expr_node,
    };
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{
        ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlanProperties,
        PlanProperties, ReplaceChildrenOptions,
    };
    use datafusion_proto::protobuf::file_source_node::FileSourceType;
    use datafusion_proto::protobuf::physical_expr_node::ExprType;
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::{
        ExtensionFileSourceNode, FileSourceNode, PhysicalExprNode, PhysicalPlanNode,
    };
    use futures::{FutureExt, StreamExt};
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::*;

    /// Registers everything in this crate that a serialized plan can refer
    /// to. Call it on each session that decodes plans.
    ///
    /// It adds to what other crates registered, in any order.
    pub fn register_all(ctx: &SessionContext) -> Result<()> {
        // A scalar UDF is decoded by name from the session's functions.
        ctx.register_udf(square_udf());

        // The other types are decoded by name from the session's
        // `ProtoDecoderRegistry`. One registry holds every kind.
        ctx.state_ref().write().config_mut().update_extension(
            |registry: &mut ProtoDecoderRegistry| {
                ScaleExpr::register_proto(registry)?;
                RepeatExec::register_proto(registry)?;
                NumbersSource::register_proto(registry)
            },
        )
    }

    /// Scans a numbers file, computes `value * 10` and `value * value`, and
    /// emits the result twice.
    pub fn scaled_squared_and_repeated(
        path: &str,
        file_size: u64,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = numbers_schema();
        let source = Arc::new(NumbersSource::new(TableSchema::from(&schema)));
        let scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
                .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
                    path.to_string(),
                    file_size,
                )])])
                .build(),
        );
        let scaled: Arc<dyn PhysicalExpr> = Arc::new(ScaleExpr {
            child: col("value", &schema)?,
            factor: 10,
        });
        let squared: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(square_udf()),
            vec![col("value", &schema)?],
            &schema,
            Arc::new(ConfigOptions::default()),
        )?);
        let projection = ProjectionExec::try_new(
            vec![
                (scaled, "scaled".to_string()),
                (squared, "squared".to_string()),
            ],
            scan,
        )?;
        Ok(Arc::new(RepeatExec::new(Arc::new(projection), 2)))
    }

    // ---------------------------------------------------------------------
    // A scalar UDF
    // ---------------------------------------------------------------------

    /// `numbers_square(x)` returns `x * x`.
    ///
    /// It has no serialization code. DataFusion writes the function name, and
    /// the decoding session looks the name up.
    pub fn square_udf() -> ScalarUDF {
        create_udf(
            "numbers_square",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Immutable,
            Arc::new(|args: &[ColumnarValue]| {
                let values = ColumnarValue::values_to_arrays(args)?;
                Ok(ColumnarValue::Array(mul(&values[0], &values[0])?))
            }),
        )
    }

    // ---------------------------------------------------------------------
    // A custom PhysicalExpr
    // ---------------------------------------------------------------------

    /// Multiplies an `Int64` child by a constant.
    #[derive(Debug)]
    pub struct ScaleExpr {
        child: Arc<dyn PhysicalExpr>,
        factor: i64,
    }

    impl PartialEq for ScaleExpr {
        fn eq(&self, other: &Self) -> bool {
            self.factor == other.factor && self.child.eq(&other.child)
        }
    }

    impl Eq for ScaleExpr {}

    impl Hash for ScaleExpr {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.factor.hash(state);
            self.child.hash(state);
        }
    }

    impl Display for ScaleExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            write!(f, "ScaleExpr({}, {})", self.child, self.factor)
        }
    }

    impl PhysicalExpr for ScaleExpr {
        fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn nullable(&self, input_schema: &Schema) -> Result<bool> {
            self.child.nullable(input_schema)
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            let values = self.child.evaluate(batch)?.into_array(batch.num_rows())?;
            let scaled = mul(&values, &Int64Array::new_scalar(self.factor))?;
            Ok(ColumnarValue::Array(scaled))
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.child]
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Self {
                child: children.remove(0),
                factor: self.factor,
            }))
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
            Display::fmt(self, f)
        }

        /// The payload is the factor. `extension_expr_node` writes
        /// `Self::NAME` and encodes the child.
        fn try_to_proto(
            &self,
            ctx: &PhysicalExprEncodeCtx<'_>,
        ) -> Result<Option<PhysicalExprNode>> {
            Ok(Some(extension_expr_node::<Self>(
                ctx,
                self.factor.to_le_bytes().to_vec(),
                self.children(),
            )?))
        }
    }

    impl ExtensionExprFromProto for ScaleExpr {
        // Prefixed with the crate name, so that the same name in another
        // crate is an error at registration and not a wrong decode.
        const NAME: &'static str = "numbers_crate.ScaleExpr";

        fn try_from_proto(
            node: &PhysicalExprNode,
            ctx: &PhysicalExprDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            let Some(ExprType::Extension(extension)) = &node.expr_type else {
                return internal_err!("ScaleExpr expects an extension node");
            };
            let mut children = ctx.decode_children_expressions(&extension.inputs)?;
            if children.len() != 1 {
                return internal_err!("ScaleExpr expects exactly one child");
            }
            Ok(Arc::new(Self {
                child: children.remove(0),
                factor: i64::from_le_bytes(payload(&extension.expr)?),
            }))
        }
    }

    // ---------------------------------------------------------------------
    // A custom ExecutionPlan
    // ---------------------------------------------------------------------

    /// Emits every input batch `times` times.
    #[derive(Debug)]
    pub struct RepeatExec {
        input: Arc<dyn ExecutionPlan>,
        times: u32,
        properties: Arc<PlanProperties>,
    }

    impl RepeatExec {
        fn new(input: Arc<dyn ExecutionPlan>, times: u32) -> Self {
            // Repeating batches keeps the schema and the partitioning, but
            // not the ordering.
            let properties = PlanProperties::new(
                EquivalenceProperties::new(input.schema()),
                input.output_partitioning().clone(),
                input.pipeline_behavior(),
                input.boundedness(),
            );
            Self {
                input,
                times,
                properties: Arc::new(properties),
            }
        }
    }

    impl DisplayAs for RepeatExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
            write!(f, "RepeatExec: times={}", self.times)
        }
    }

    impl ExecutionPlan for RepeatExec {
        fn name(&self) -> &str {
            "RepeatExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        }

        fn replace_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if children.len() != 1 {
                return internal_err!("RepeatExec expects exactly one child");
            }
            Ok(Arc::new(Self::new(children.remove(0), self.times)))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let times = self.times;
            let repeated =
                self.input
                    .execute(partition, context)?
                    .flat_map(move |batch| {
                        let copies: Vec<Result<RecordBatch>> = match batch {
                            Ok(batch) => (0..times).map(|_| Ok(batch.clone())).collect(),
                            Err(e) => vec![Err(e)],
                        };
                        futures::stream::iter(copies)
                    });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                repeated,
            )))
        }

        /// The payload is the repeat count. `extension_node` writes
        /// `Self::NAME` and encodes the child plan.
        fn try_to_proto(
            &self,
            ctx: &ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<PhysicalPlanNode>> {
            Ok(Some(ctx.extension_node::<Self>(
                self.times.to_le_bytes().to_vec(),
                self.children(),
            )?))
        }
    }

    impl ExtensionPlanFromProto for RepeatExec {
        const NAME: &'static str = "numbers_crate.RepeatExec";

        fn try_from_proto(
            node: &PhysicalPlanNode,
            ctx: &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type
            else {
                return internal_err!("RepeatExec expects an extension node");
            };
            let mut children = ctx.decode_children(&extension.inputs)?;
            if children.len() != 1 {
                return internal_err!("RepeatExec expects exactly one child");
            }
            Ok(Arc::new(Self::new(
                children.remove(0),
                u32::from_le_bytes(payload(&extension.node)?),
            )))
        }
    }

    // ---------------------------------------------------------------------
    // A custom FileSource
    // ---------------------------------------------------------------------

    /// Reads a text file with one `Int64` per line.
    ///
    /// `FileScanConfig` owns the file list, the projection, the limit and the
    /// statistics, and DataFusion serializes them. This type serializes only
    /// its own state.
    #[derive(Debug, Clone)]
    pub struct NumbersSource {
        table_schema: TableSchema,
        batch_size: Option<usize>,
        metrics: ExecutionPlanMetricsSet,
    }

    impl NumbersSource {
        fn new(table_schema: TableSchema) -> Self {
            Self {
                table_schema,
                batch_size: None,
                metrics: ExecutionPlanMetricsSet::new(),
            }
        }
    }

    impl FileSource for NumbersSource {
        fn create_file_opener(
            &self,
            object_store: Arc<dyn ObjectStore>,
            _base_config: &FileScanConfig,
            _partition: usize,
        ) -> Result<Arc<dyn FileOpener>> {
            Ok(Arc::new(NumbersOpener {
                object_store,
                schema: Arc::clone(self.table_schema.file_schema()),
            }))
        }

        fn table_schema(&self) -> &TableSchema {
            &self.table_schema
        }

        fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
            Arc::new(Self {
                batch_size: Some(batch_size),
                ..self.clone()
            })
        }

        fn metrics(&self) -> &ExecutionPlanMetricsSet {
            &self.metrics
        }

        fn file_type(&self) -> &str {
            "numbers"
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        /// Returns the `extension` arm: this type's name and its own state.
        /// The payload is the batch size, or empty if none is set.
        fn try_to_proto_file_source(
            &self,
            _ctx: &ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<FileSourceNode>> {
            let payload = match self.batch_size {
                Some(batch_size) => (batch_size as u64).to_le_bytes().to_vec(),
                None => vec![],
            };
            Ok(Some(FileSourceNode {
                file_source_type: Some(FileSourceType::Extension(
                    ExtensionFileSourceNode {
                        name: Self::NAME.to_string(),
                        payload,
                    },
                )),
            }))
        }
    }

    impl ExtensionFileSourceFromProto for NumbersSource {
        const NAME: &'static str = "numbers_crate.NumbersSource";

        /// DataFusion decodes the `FileScanConfig` and passes its table
        /// schema. `payload` holds only what `try_to_proto_file_source` wrote.
        fn try_from_proto(
            bytes: &[u8],
            table_schema: &TableSchema,
            _ctx: &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn FileSource>> {
            let batch_size = if bytes.is_empty() {
                None
            } else {
                Some(u64::from_le_bytes(payload(bytes)?) as usize)
            };
            Ok(Arc::new(Self {
                batch_size,
                ..Self::new(table_schema.clone())
            }))
        }
    }

    struct NumbersOpener {
        object_store: Arc<dyn ObjectStore>,
        schema: SchemaRef,
    }

    impl FileOpener for NumbersOpener {
        fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
            let object_store = Arc::clone(&self.object_store);
            let schema = Arc::clone(&self.schema);
            Ok(async move {
                let bytes = object_store
                    .get(&file.object_meta.location)
                    .await?
                    .bytes()
                    .await?;
                let text = std::str::from_utf8(&bytes).map_err(|e| {
                    exec_datafusion_err!("numbers file is not UTF-8: {e}")
                })?;
                let values = text
                    .lines()
                    .map(|line| {
                        line.trim().parse::<i64>().map_err(|e| {
                            exec_datafusion_err!("invalid number '{line}': {e}")
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let batch = RecordBatch::try_new(
                    schema,
                    vec![Arc::new(Int64Array::from(values))],
                )?;
                Ok(futures::stream::iter([Ok(batch)]).boxed())
            }
            .boxed())
        }
    }

    /// Reads a fixed-width little-endian payload.
    fn payload<const N: usize>(bytes: &[u8]) -> Result<[u8; N]> {
        bytes.try_into().map_err(|_| {
            exec_datafusion_err!("expected a {N}-byte payload, got {}", bytes.len())
        })
    }
}
