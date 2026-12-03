// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! See `main.rs` for how to run it.
//!
//! How a crate outside DataFusion makes its physical plans serializable. The
//! [`numbers_crate`] module stands in for that crate. It ships one of each
//! kind of extension, and one function that registers all of them:
//!
//! ```text
//! RepeatExec: times=2                     <- custom ExecutionPlan
//!   ProjectionExec: [ScaleExpr(value)]    <- custom PhysicalExpr in a built-in plan
//!     DataSourceExec                      <- built-in, written by DataFusion
//!       FileScanConfig                    <- built-in, written by DataFusion
//!         NumbersSource                   <- custom FileSource
//! ```
//!
//! Each custom type does two things:
//!
//! | Step   | Where                        | What                                       |
//! |--------|------------------------------|--------------------------------------------|
//! | Encode | its `try_to_proto*` hook     | Writes its name and its own state          |
//! | Decode | its `Extension*FromProto`    | Rebuilds itself from that state            |
//!
//! An application that uses the crate calls `numbers_crate::register_all` on
//! each session that decodes plans. It needs no `PhysicalExtensionCodec`, and
//! it does not need to know which types the crate contains.

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{Result, assert_batches_eq};
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::bytes::{
    physical_plan_from_bytes_with_extension_codec,
    physical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;

pub async fn extension_crate() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("data.numbers");
    std::fs::write(&path, "1\n2\n3\n")?;
    let file_size = std::fs::metadata(&path)?.len();

    // The coordinator builds the plan and serializes it.
    // `DefaultPhysicalExtensionCodec` encodes and decodes nothing, so every
    // custom type below goes through its own hook.
    let codec = DefaultPhysicalExtensionCodec {};
    let plan = numbers_crate::scaled_and_repeated(path.to_str().unwrap(), file_size)?;
    let bytes = physical_plan_to_bytes_with_extension_codec(Arc::clone(&plan), &codec)?;
    println!(
        "Serialized this plan to {} bytes:\n{}",
        bytes.len(),
        plan_text(&plan)
    );

    // The worker registers the crate once, when it builds its session.
    let mut config = SessionConfig::new();
    numbers_crate::register_all(&mut config)?;
    let worker = SessionContext::new_with_config(config);

    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        worker.task_ctx().as_ref(),
        &codec,
    )?;
    assert_eq!(plan_text(&decoded), plan_text(&plan));

    let batches = collect(decoded, worker.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+--------+",
            "| scaled |",
            "+--------+",
            "| 10     |",
            "| 20     |",
            "| 30     |",
            "| 10     |",
            "| 20     |",
            "| 30     |",
            "+--------+",
        ],
        &batches
    );

    // The same function works on a session that already exists.
    let existing = SessionContext::new();
    numbers_crate::register_all(existing.state_ref().write().config_mut())?;
    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        existing.task_ctx().as_ref(),
        &codec,
    )?;
    assert_eq!(plan_text(&decoded), plan_text(&plan));

    // A session that did not register the crate reports the first type it
    // cannot decode, by name.
    let bare = SessionContext::new();
    let err = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        bare.task_ctx().as_ref(),
        &codec,
    )
    .expect_err("an unregistered type must not decode");
    assert!(err.to_string().contains("No decoder is registered"));

    Ok(())
}

fn plan_text(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref()).indent(true).to_string()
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
    use datafusion::logical_expr::ColumnarValue;
    use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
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

    /// Registers every type in this crate that can appear in a serialized
    /// plan. Call it on each session that decodes plans.
    ///
    /// It takes the [`SessionConfig`] because that is where the decoders live,
    /// and because every way to build a session has one. It adds to the
    /// decoders that other crates registered, in any order.
    pub fn register_all(config: &mut SessionConfig) -> Result<()> {
        config.update_extension(|registry: &mut ProtoDecoderRegistry| {
            ScaleExpr::register_proto(registry)?;
            RepeatExec::register_proto(registry)?;
            NumbersSource::register_proto(registry)
        })
    }

    /// Scans a numbers file, multiplies each value by 10, and emits the
    /// result twice.
    pub fn scaled_and_repeated(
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
        let projection =
            ProjectionExec::try_new(vec![(scaled, "scaled".to_string())], scan)?;
        Ok(Arc::new(RepeatExec::new(Arc::new(projection), 2)))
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
