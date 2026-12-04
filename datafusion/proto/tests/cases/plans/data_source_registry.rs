// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Public serialization APIs for custom sources, including execution after decoding.

use std::fmt::{self, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{
    FileGroup, FileOpener, FileScanConfig, FileScanConfigBuilder,
};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::proto::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, ExtensionPlanFromProto,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
    SendableRecordBatchStream, collect,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result, Statistics, internal_err};
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::{ExtensionFileSourceFromProto, FileSource};
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_datasource::source::{
    DataSource, DataSourceExec, ExtensionDataSourceFromProto,
};
use datafusion_proto::bytes::{
    physical_plan_from_bytes_with_extension_codec,
    physical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::physical_plan::{
    AsExecutionPlan, DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto::protobuf::{
    DataSourceNode, ExtensionDataSourceNode, ExtensionFileSourceNode, FileSourceNode,
    PhysicalPlanNode, data_source_node::SourceType, file_source_node::FileSourceType,
};
use datafusion_proto_models::ProtoDecoderRegistry;
use object_store::ObjectStore;
use prost::Message;

#[derive(Debug)]
struct ReaderState(i64);

// Share the DataSource boilerplate, as the extension-plan tests do for their
// execution plans. Each source's serialization behavior remains explicit.
macro_rules! memory_source {
    ($name:ident, $($hook:item)*) => {
        #[derive(Debug, Clone)]
        struct $name {
            value: i64,
            memory: MemorySourceConfig,
        }

        impl $name {
            fn new(value: i64, reader_state: Arc<ReaderState>) -> Result<Self> {
                let array: ArrayRef = Arc::new(Int64Array::from(vec![value + reader_state.0]));
                let batch = RecordBatch::try_from_iter([("a", array)])?;
                let memory = MemorySourceConfig::try_new(&[vec![batch.clone()]], batch.schema(), None)?;
                Ok(Self { value, memory })
            }
        }

        impl DataSource for $name {
            fn open(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
                self.memory.open(partition, ctx)
            }
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.value)
            }
            fn output_partitioning(&self) -> Partitioning { self.memory.output_partitioning() }
            fn eq_properties(&self) -> EquivalenceProperties { self.memory.eq_properties() }
            fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
                self.memory.partition_statistics(partition)
            }
            fn with_fetch(&self, _limit: Option<usize>) -> Option<Arc<dyn DataSource>> { None }
            fn fetch(&self) -> Option<usize> { None }
            fn try_swapping_with_projection(&self, _projection: &ProjectionExprs) -> Result<Option<Arc<dyn DataSource>>> { Ok(None) }
            fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
                self.memory.apply_expressions(f)
            }
            $($hook)*
        }
    };
}

macro_rules! extension_source {
    ($name:ident, $wire_name:expr) => {
        memory_source!(
            $name,
            fn try_to_proto_source(
                &self,
                _ctx: &ExecutionPlanEncodeCtx<'_>,
            ) -> Result<Option<DataSourceNode>> {
                Ok(Some(DataSourceNode {
                    source_type: Some(SourceType::Extension(ExtensionDataSourceNode {
                        name: <Self as ExtensionDataSourceFromProto>::NAME.to_string(),
                        payload: self.value.to_le_bytes().to_vec(),
                    })),
                }))
            }
        );

        impl ExtensionDataSourceFromProto for $name {
            const NAME: &'static str = $wire_name;

            fn try_from_proto(
                payload: &[u8],
                ctx: &ExecutionPlanDecodeCtx<'_>,
            ) -> Result<Arc<dyn DataSource>> {
                let value = read_value(payload)?;
                let state = ctx
                    .task_ctx()
                    .session_config()
                    .get_extension::<ReaderState>()
                    .unwrap_or_else(|| Arc::new(ReaderState(0)));
                Ok(Arc::new(Self::new(value, state)?))
            }
        }
    };
}

extension_source!(RegisteredSource, "test.RegisteredSource");
extension_source!(OtherSource, "other.OtherSource");

// No serialization hook: this source is owned by the legacy codec.
memory_source!(LegacySource,);

/// A custom file format whose only state is one tag byte.
#[derive(Debug, Clone)]
struct TaggedFileSource {
    table_schema: TableSchema,
    tag: u8,
    metrics: ExecutionPlanMetricsSet,
}

impl TaggedFileSource {
    fn new(table_schema: TableSchema, tag: u8) -> Self {
        Self {
            table_schema,
            tag,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl FileSource for TaggedFileSource {
    fn create_file_opener(
        &self,
        _object_store: Arc<dyn ObjectStore>,
        _base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        internal_err!("TaggedFileSource is only serialized")
    }
    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }
    fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(self.clone())
    }
    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }
    fn file_type(&self) -> &str {
        "tagged"
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn try_to_proto_file_source(
        &self,
        _ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<FileSourceNode>> {
        Ok(Some(FileSourceNode {
            file_source_type: Some(FileSourceType::Extension(ExtensionFileSourceNode {
                name: Self::NAME.to_string(),
                payload: vec![self.tag],
            })),
        }))
    }
}

impl ExtensionFileSourceFromProto for TaggedFileSource {
    const NAME: &'static str = "test.TaggedFileSource";

    fn try_from_proto(
        payload: &[u8],
        table_schema: &TableSchema,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn FileSource>> {
        let [tag] = payload else {
            return internal_err!("expected one tag byte");
        };
        Ok(Arc::new(Self::new(table_schema.clone(), *tag)))
    }
}

fn read_value(buf: &[u8]) -> Result<i64> {
    let Ok(bytes) = buf.try_into() else {
        return internal_err!("expected eight bytes");
    };
    Ok(i64::from_le_bytes(bytes))
}

fn source(value: i64) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(DataSourceExec::from_data_source(RegisteredSource::new(
        value,
        Arc::new(ReaderState(0)),
    )?))
}

fn tagged_scan(tag: u8) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let file_source = Arc::new(TaggedFileSource::new(TableSchema::from(&schema), tag));
    DataSourceExec::from_data_source(
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), file_source)
            .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new(
                "/f.tagged".to_string(),
                1024,
            )])])
            .build(),
    )
}

fn session(
    register: impl FnOnce(&mut ProtoDecoderRegistry) -> Result<()>,
) -> Result<SessionContext> {
    let mut registry = ProtoDecoderRegistry::new();
    register(&mut registry)?;
    let config = SessionConfig::new().with_extension(Arc::new(registry));
    Ok(SessionContext::new_with_config(config))
}

fn decoded_source<T: DataSource>(plan: &Arc<dyn ExecutionPlan>) -> &T {
    plan.downcast_ref::<DataSourceExec>()
        .unwrap()
        .data_source()
        .downcast_ref::<T>()
        .unwrap()
}

fn encode(plan: Arc<dyn ExecutionPlan>) -> Result<PhysicalPlanNode> {
    PhysicalPlanNode::try_from_physical_plan(plan, &DefaultPhysicalExtensionCodec {})
}

fn decode(
    node: &PhysicalPlanNode,
    ctx: &SessionContext,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Exercise the actual wire format.
    let node = PhysicalPlanNode::decode(node.encode_to_vec().as_slice()).unwrap();
    node.try_into_physical_plan(ctx.task_ctx().as_ref(), codec)
}

fn extension_of(node: &PhysicalPlanNode) -> &ExtensionDataSourceNode {
    let Some(PhysicalPlanType::DataSource(exec)) = &node.physical_plan_type else {
        panic!("expected a data source plan");
    };
    let Some(SourceType::Extension(extension)) =
        &exec.source.as_ref().unwrap().source_type
    else {
        panic!("expected an extension data source");
    };
    extension
}

fn extension_of_mut(node: &mut PhysicalPlanNode) -> &mut ExtensionDataSourceNode {
    let Some(PhysicalPlanType::DataSource(exec)) = &mut node.physical_plan_type else {
        panic!("expected a data source plan");
    };
    let Some(SourceType::Extension(extension)) =
        &mut exec.source.as_mut().unwrap().source_type
    else {
        panic!("expected an extension data source");
    };
    extension
}

fn first_value(batches: &[RecordBatch]) -> i64 {
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn source_registry_roundtrip_executes_without_codec() -> Result<()> {
    let reader = session(RegisteredSource::register_proto)?;
    let codec = DefaultPhysicalExtensionCodec {};
    let original = source(7)?;
    let node = encode(original.clone())?;
    assert_eq!(
        extension_of(&node),
        &ExtensionDataSourceNode {
            name: RegisteredSource::NAME.to_string(),
            payload: 7_i64.to_le_bytes().to_vec(),
        }
    );
    let bytes = physical_plan_to_bytes_with_extension_codec(original.clone(), &codec)?;
    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        reader.task_ctx().as_ref(),
        &codec,
    )?;
    assert_eq!(decoded_source::<RegisteredSource>(&decoded).value, 7);
    assert_eq!(original.schema(), decoded.schema());
    let batches = collect(decoded, reader.task_ctx()).await?;
    assert_eq!(first_value(&batches), 7);
    Ok(())
}

#[tokio::test]
async fn source_decode_reads_decoding_session() -> Result<()> {
    let mut registry = ProtoDecoderRegistry::new();
    RegisteredSource::register_proto(&mut registry)?;
    let config = SessionConfig::new()
        .with_extension(Arc::new(ReaderState(100)))
        .with_extension(Arc::new(registry));
    let reader = SessionContext::new_with_config(config);
    let decoded = decode(
        &encode(source(7)?)?,
        &reader,
        &DefaultPhysicalExtensionCodec {},
    )?;
    let batches = collect(decoded, reader.task_ctx()).await?;
    assert_eq!(first_value(&batches), 107);
    Ok(())
}

#[test]
fn independent_source_types_share_one_registry() -> Result<()> {
    let ctx = session(|r| {
        RegisteredSource::register_proto(r)?;
        OtherSource::register_proto(r)
    })?;
    let codec = DefaultPhysicalExtensionCodec {};
    let decoded = decode(&encode(source(11)?)?, &ctx, &codec)?;
    assert_eq!(decoded_source::<RegisteredSource>(&decoded).value, 11);

    let other =
        DataSourceExec::from_data_source(OtherSource::new(22, Arc::new(ReaderState(0)))?);
    let decoded = decode(&encode(other)?, &ctx, &codec)?;
    assert_eq!(decoded_source::<OtherSource>(&decoded).value, 22);
    Ok(())
}

/// Codec for sources that leave serialization to PhysicalExtensionCodec.
#[derive(Debug)]
struct LegacyCodec {}

impl PhysicalExtensionCodec for LegacyCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert!(inputs.is_empty());
        Ok(DataSourceExec::from_data_source(LegacySource::new(
            read_value(buf)?,
            Arc::new(ReaderState(0)),
        )?))
    }
    fn try_encode(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        buf.extend_from_slice(&decoded_source::<LegacySource>(&plan).value.to_le_bytes());
        Ok(())
    }
}

// This codec would accept any payload. It makes an accidental fallback to the
// plan codec observable.
#[derive(Debug)]
struct GreedyCodec {}

impl PhysicalExtensionCodec for GreedyCodec {
    fn try_decode(
        &self,
        _buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert!(inputs.is_empty());
        Ok(DataSourceExec::from_data_source(LegacySource::new(
            0,
            Arc::new(ReaderState(0)),
        )?))
    }
    fn try_encode(
        &self,
        _plan: Arc<dyn ExecutionPlan>,
        _buf: &mut Vec<u8>,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        internal_err!("GreedyCodec does not encode")
    }
}

#[test]
fn registered_source_does_not_call_plan_codec() -> Result<()> {
    let ctx = session(RegisteredSource::register_proto)?;
    let decoded = decode(&encode(source(9)?)?, &ctx, &GreedyCodec {})?;
    assert_eq!(decoded_source::<RegisteredSource>(&decoded).value, 9);
    Ok(())
}

#[test]
fn registered_decoder_failure_does_not_fall_back_to_codec() -> Result<()> {
    let ctx = session(RegisteredSource::register_proto)?;
    let mut node = encode(source(9)?)?;
    // The source's real decoder requires eight bytes for its i64 payload.
    extension_of_mut(&mut node).payload = vec![0];
    let err = decode(&node, &ctx, &GreedyCodec {})
        .expect_err("a registered decoder's failure must be fatal");
    assert!(err.to_string().contains("expected eight bytes"), "{err}");
    Ok(())
}

#[test]
fn unregistered_sources_do_not_fall_back_to_plan_codec() -> Result<()> {
    let node = encode(source(9)?)?;
    for ctx in [SessionContext::new(), session(OtherSource::register_proto)?] {
        // The greedy codec accepts any bytes, so falling back would silently
        // return the wrong plan instead of reporting the missing registration.
        let err = decode(&node, &ctx, &GreedyCodec {})
            .expect_err("an unregistered source must not reach the plan codec");
        assert!(matches!(err.find_root(), DataFusionError::Plan(_)));
        let message = err.to_string();
        assert!(message.contains("No decoder is registered"), "{message}");
        assert!(message.contains(RegisteredSource::NAME), "{message}");
    }
    Ok(())
}

#[test]
fn missing_source_registration_reports_registered_names() -> Result<()> {
    let node = encode(source(9)?)?;
    let ctx = session(|r| {
        OtherSource::register_proto(r)?;
        // Registered last so that the message order is the sorted order.
        TaggedFileSource::register_proto(r)?;
        r.register_decoder::<dyn DataSource, u8, u32>("aaa.FirstSource", 7)
    })?;
    let err = decode(&node, &ctx, &DefaultPhysicalExtensionCodec {}).unwrap_err();
    assert_eq!(
        err.strip_backtrace(),
        "Error during planning: No decoder is registered for the extension \
         DataSource 'test.RegisteredSource'. Register it in the \
         ProtoDecoderRegistry attached to the decoding session's SessionConfig. \
         Registered extension DataSource names: aaa.FirstSource, other.OtherSource"
    );
    let err = decode(
        &node,
        &SessionContext::new(),
        &DefaultPhysicalExtensionCodec {},
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .ends_with("Registered extension DataSource names: none"),
        "{err}"
    );
    Ok(())
}

#[test]
fn codec_owned_sources_keep_the_legacy_plan_wire_format() -> Result<()> {
    let ctx = session(RegisteredSource::register_proto)?;
    let codec = LegacyCodec {};
    let node = PhysicalPlanNode::try_from_physical_plan(
        DataSourceExec::from_data_source(LegacySource::new(
            33,
            Arc::new(ReaderState(0)),
        )?),
        &codec,
    )?;
    let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type else {
        panic!("expected legacy extension node")
    };
    assert_eq!(extension.plan_name, None);
    assert_eq!(
        decoded_source::<LegacySource>(&decode(&node, &ctx, &codec)?).value,
        33
    );
    Ok(())
}

/// A custom plan with the same wire name as RegisteredSource.
#[derive(Debug)]
struct NamedPlan(Arc<dyn ExecutionPlan>);

impl DisplayAs for NamedPlan {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "NamedPlan")
    }
}

impl ExecutionPlan for NamedPlan {
    fn name(&self) -> &str {
        "NamedPlan"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.0]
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
        Ok(Arc::new(Self(Arc::clone(&children[0]))))
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.0.execute(partition, ctx)
    }
    fn try_to_proto(
        &self,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<PhysicalPlanNode>> {
        Ok(Some(ctx.extension_node::<Self>(vec![], self.children())?))
    }
}

impl ExtensionPlanFromProto for NamedPlan {
    const NAME: &'static str = RegisteredSource::NAME;
    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type
        else {
            return internal_err!("expected plan extension");
        };
        if extension.inputs.len() != 1 {
            return internal_err!("expected one child");
        }
        Ok(Arc::new(Self(ctx.decode_child(&extension.inputs[0])?)))
    }
}

#[test]
fn plan_and_source_with_same_name_roundtrip_together() -> Result<()> {
    let ctx = session(|r| {
        NamedPlan::register_proto(r)?;
        RegisteredSource::register_proto(r)
    })?;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(NamedPlan(source(42)?));
    let decoded = decode(&encode(plan)?, &ctx, &DefaultPhysicalExtensionCodec {})?;
    let decoded = decoded.downcast_ref::<NamedPlan>().unwrap();
    assert_eq!(decoded_source::<RegisteredSource>(&decoded.0).value, 42);
    Ok(())
}

#[cfg(feature = "json")]
#[test]
fn source_registry_json_roundtrip() -> Result<()> {
    let ctx = session(RegisteredSource::register_proto)?;
    let node = encode(source(55)?)?;
    let json = serde_json::to_string(&node).unwrap();
    assert!(json.contains(RegisteredSource::NAME), "{json}");
    let node = serde_json::from_str(&json).unwrap();
    let decoded = decode(&node, &ctx, &DefaultPhysicalExtensionCodec {})?;
    assert_eq!(decoded_source::<RegisteredSource>(&decoded).value, 55);
    Ok(())
}

#[test]
fn file_source_registry_roundtrip_rebuilds_the_scan() -> Result<()> {
    let ctx = session(TaggedFileSource::register_proto)?;
    let original = tagged_scan(5);
    let node = encode(Arc::clone(&original))?;
    let Some(PhysicalPlanType::DataSource(exec)) = &node.physical_plan_type else {
        panic!("expected a data source plan");
    };
    let Some(SourceType::File(scan)) = &exec.source.as_ref().unwrap().source_type else {
        panic!("expected a file scan");
    };
    assert_eq!(
        scan.source,
        Some(FileSourceNode {
            file_source_type: Some(FileSourceType::Extension(ExtensionFileSourceNode {
                name: TaggedFileSource::NAME.to_string(),
                payload: vec![5],
            })),
        })
    );

    let decoded = decode(&node, &ctx, &DefaultPhysicalExtensionCodec {})?;
    let config = decoded_source::<FileScanConfig>(&decoded);
    let file_source = config
        .file_source()
        .downcast_ref::<TaggedFileSource>()
        .unwrap();
    assert_eq!(file_source.tag, 5);
    assert_eq!(file_source.table_schema.table_schema(), &original.schema());
    assert_eq!(config.file_groups.len(), 1);
    assert_eq!(
        config.file_groups[0].files()[0]
            .object_meta
            .location
            .as_ref(),
        "f.tagged"
    );
    assert_eq!(encode(decoded)?, node);
    Ok(())
}

#[test]
fn unregistered_file_source_reports_registered_names() -> Result<()> {
    let node = encode(tagged_scan(5))?;
    // A data source under the same name does not decode a file source.
    let ctx = session(|r| {
        r.register_decoder::<dyn DataSource, u8, u32>(TaggedFileSource::NAME, 7)
    })?;
    let err = decode(&node, &ctx, &GreedyCodec {}).unwrap_err();
    assert_eq!(
        err.strip_backtrace(),
        "Error during planning: No decoder is registered for the extension \
         FileSource 'test.TaggedFileSource'. Register it in the \
         ProtoDecoderRegistry attached to the decoding session's SessionConfig. \
         Registered extension FileSource names: none"
    );
    Ok(())
}

#[test]
fn file_source_decoder_failure_is_returned() -> Result<()> {
    let ctx = session(TaggedFileSource::register_proto)?;
    let mut node = encode(tagged_scan(5))?;
    let Some(PhysicalPlanType::DataSource(exec)) = &mut node.physical_plan_type else {
        panic!("expected a data source plan");
    };
    let Some(SourceType::File(scan)) = &mut exec.source.as_mut().unwrap().source_type
    else {
        panic!("expected a file scan");
    };
    scan.source = Some(FileSourceNode {
        file_source_type: Some(FileSourceType::Extension(ExtensionFileSourceNode {
            name: TaggedFileSource::NAME.to_string(),
            payload: vec![],
        })),
    });
    let err = decode(&node, &ctx, &GreedyCodec {}).unwrap_err();
    assert!(err.to_string().contains("expected one tag byte"), "{err}");
    Ok(())
}
