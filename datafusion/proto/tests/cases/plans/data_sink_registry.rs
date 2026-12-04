// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Public serialization APIs for custom sinks, including execution after decoding.

use std::fmt::{self, Formatter};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int64Array, UInt64Array};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexRequirement, PhysicalSortRequirement};
use datafusion::physical_plan::proto::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, ExtensionPlanFromProto,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream, collect,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_datasource::sink::{DataSink, DataSinkExec, ExtensionDataSinkFromProto};
use datafusion_datasource::source::DataSourceExec;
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
    DataSinkExecNode, DataSinkNode, ExtensionDataSinkNode, PhysicalPlanNode,
    data_sink_node::SinkType,
};
use datafusion_proto_models::ProtoDecoderRegistry;
use prost::Message;

#[derive(Debug, Default)]
struct WrittenValues(Mutex<Vec<i64>>);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
}

// Only the DataSink boilerplate is shared. Each decoder remains explicit.
macro_rules! test_sink {
    ($name:ident, $($hook:item)*) => {
        #[derive(Debug)]
        struct $name {
            value: i64,
            schema: SchemaRef,
            written: Arc<WrittenValues>,
        }

        impl $name {
            fn new(value: i64, written: Arc<WrittenValues>) -> Self {
                Self { value, schema: schema(), written }
            }
        }

        impl DisplayAs for $name {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.value)
            }
        }

        #[async_trait]
        impl DataSink for $name {
            fn schema(&self) -> &SchemaRef { &self.schema }

            async fn write_all(
                &self,
                data: SendableRecordBatchStream,
                _context: &Arc<TaskContext>,
            ) -> Result<u64> {
                let mut rows = 0;
                for batch in datafusion::physical_plan::common::collect(data).await? {
                    let values = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    self.written.0.lock().unwrap().extend(values.values().iter().map(|value| value + self.value));
                    rows += batch.num_rows() as u64;
                }
                Ok(rows)
            }
            $($hook)*
        }
    };
}

macro_rules! extension_sink {
    ($name:ident, $wire_name:expr) => {
        test_sink!(
            $name,
            fn try_to_proto_sink(
                &self,
                _ctx: &ExecutionPlanEncodeCtx<'_>,
            ) -> Result<Option<DataSinkNode>> {
                Ok(Some(DataSinkNode {
                    sink_type: Some(SinkType::Extension(ExtensionDataSinkNode {
                        name: <Self as ExtensionDataSinkFromProto>::NAME.to_string(),
                        payload: self.value.to_le_bytes().to_vec(),
                    })),
                }))
            }
        );

        impl ExtensionDataSinkFromProto for $name {
            const NAME: &'static str = $wire_name;

            fn try_from_proto(
                payload: &[u8],
                ctx: &ExecutionPlanDecodeCtx<'_>,
            ) -> Result<Arc<dyn DataSink>> {
                let written = ctx
                    .task_ctx()
                    .session_config()
                    .get_extension::<WrittenValues>()
                    .unwrap_or_default();
                Ok(Arc::new(Self::new(read_value(payload)?, written)))
            }
        }
    };
}

extension_sink!(RegisteredSink, "test.RegisteredSink");
extension_sink!(OtherSink, "other.OtherSink");

test_sink!(LegacySink,);

fn read_value(buf: &[u8]) -> Result<i64> {
    let Ok(bytes) = buf.try_into() else {
        return internal_err!("expected eight bytes");
    };
    Ok(i64::from_le_bytes(bytes))
}

fn input() -> Result<Arc<dyn ExecutionPlan>> {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![3, 5]));
    let batch = RecordBatch::try_new(schema(), vec![values])?;
    Ok(DataSourceExec::from_data_source(
        MemorySourceConfig::try_new(&[vec![batch]], schema(), None)?,
    ))
}

fn plan(
    value: i64,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(DataSinkExec::new(
        input()?,
        Arc::new(RegisteredSink::new(value, Arc::default())),
        sort_order,
    )))
}

fn session(
    register: impl FnOnce(&mut ProtoDecoderRegistry) -> Result<()>,
) -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    config.update_extension(register)?;
    Ok(SessionContext::new_with_config(config))
}

fn encode(plan: Arc<dyn ExecutionPlan>) -> Result<PhysicalPlanNode> {
    PhysicalPlanNode::try_from_physical_plan(plan, &DefaultPhysicalExtensionCodec {})
}

fn decode(
    node: &PhysicalPlanNode,
    ctx: &SessionContext,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Arc<dyn ExecutionPlan>> {
    let node = PhysicalPlanNode::decode(node.encode_to_vec().as_slice()).unwrap();
    node.try_into_physical_plan(ctx.task_ctx().as_ref(), codec)
}

fn sink_exec_of(node: &PhysicalPlanNode) -> &DataSinkExecNode {
    let Some(PhysicalPlanType::DataSink(exec)) = &node.physical_plan_type else {
        panic!("expected a data sink plan");
    };
    exec
}

fn extension_mut(node: &mut PhysicalPlanNode) -> &mut ExtensionDataSinkNode {
    let Some(PhysicalPlanType::DataSink(exec)) = &mut node.physical_plan_type else {
        panic!("expected a data sink plan");
    };
    let Some(SinkType::Extension(extension)) = &mut exec.sink.as_mut().unwrap().sink_type
    else {
        panic!("expected an extension sink");
    };
    extension
}

fn decoded_sink<T: DataSink>(plan: &Arc<dyn ExecutionPlan>) -> &T {
    plan.downcast_ref::<DataSinkExec>()
        .unwrap()
        .sink()
        .downcast_ref::<T>()
        .unwrap()
}

#[tokio::test]
async fn sink_registry_roundtrip_executes_with_receiving_session_state() -> Result<()> {
    let written = Arc::new(WrittenValues::default());
    let mut config = SessionConfig::new().with_extension(Arc::clone(&written));
    config.update_extension(RegisteredSink::register_proto)?;
    let reader = SessionContext::new_with_config(config);
    let codec = DefaultPhysicalExtensionCodec {};
    let original = plan(7, None)?;
    let node = encode(original.clone())?;
    let exec = sink_exec_of(&node);
    assert_eq!(
        exec.sink,
        Some(DataSinkNode {
            sink_type: Some(SinkType::Extension(ExtensionDataSinkNode {
                name: RegisteredSink::NAME.to_string(),
                payload: 7_i64.to_le_bytes().to_vec(),
            })),
        })
    );
    assert!(matches!(
        exec.input.as_deref().unwrap().physical_plan_type,
        Some(PhysicalPlanType::DataSource(_))
    ));
    assert_eq!(exec.sort_order, None);
    let bytes = physical_plan_to_bytes_with_extension_codec(original, &codec)?;
    let decoded = physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &reader.task_ctx(),
        &codec,
    )?;
    assert_eq!(decoded_sink::<RegisteredSink>(&decoded).value, 7);
    let batches = collect(decoded, reader.task_ctx()).await?;
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert_eq!(*written.0.lock().unwrap(), [10, 12]);
    Ok(())
}

#[test]
fn sink_input_and_sort_requirements_roundtrip() -> Result<()> {
    let order: LexRequirement = [PhysicalSortRequirement::new(
        Arc::new(Column::new("a", 0)),
        Some(SortOptions {
            descending: true,
            nulls_first: false,
        }),
    )]
    .into();
    let original = plan(7, Some(order.clone()))?;
    let reader = session(RegisteredSink::register_proto)?;
    let decoded = decode(
        &encode(original.clone())?,
        &reader,
        &DefaultPhysicalExtensionCodec {},
    )?;
    let decoded = decoded.downcast_ref::<DataSinkExec>().unwrap();
    let original = original.downcast_ref::<DataSinkExec>().unwrap();
    assert_eq!(decoded.sort_order(), &Some(order));
    assert_eq!(decoded.input().schema(), original.input().schema());
    assert_eq!(decoded.schema(), original.schema());
    Ok(())
}

// This codec would accept any payload. It makes an accidental fallback to the
// plan codec observable.
#[derive(Debug)]
struct GreedyCodec;

impl PhysicalExtensionCodec for GreedyCodec {
    fn try_decode(
        &self,
        _buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DataSinkExec::new(
            inputs.first().cloned().unwrap_or(input()?),
            Arc::new(LegacySink::new(0, Arc::default())),
            None,
        )))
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
fn registered_sink_does_not_call_plan_codec() -> Result<()> {
    let ctx = session(RegisteredSink::register_proto)?;
    let decoded = decode(&encode(plan(9, None)?)?, &ctx, &GreedyCodec)?;
    assert_eq!(decoded_sink::<RegisteredSink>(&decoded).value, 9);
    Ok(())
}

#[test]
fn registered_decoder_failure_does_not_fall_back_to_codec() -> Result<()> {
    let ctx = session(RegisteredSink::register_proto)?;
    let mut node = encode(plan(9, None)?)?;
    extension_mut(&mut node).payload = vec![0];
    let err = decode(&node, &ctx, &GreedyCodec)
        .expect_err("a registered decoder's failure must be fatal");
    assert!(err.to_string().contains("expected eight bytes"), "{err}");
    Ok(())
}

#[test]
fn unregistered_sinks_report_registered_names_without_codec_fallback() -> Result<()> {
    let node = encode(plan(9, None)?)?;
    let ctx = session(OtherSink::register_proto)?;
    let err = decode(&node, &ctx, &GreedyCodec)
        .expect_err("an unregistered sink must not reach the plan codec");
    assert!(matches!(err.find_root(), DataFusionError::Plan(_)));
    assert_eq!(
        err.strip_backtrace(),
        "Error during planning: No decoder is registered for the extension \
         DataSink 'test.RegisteredSink'. Register it in the ProtoDecoderRegistry \
         attached to the decoding session's SessionConfig. Registered extension \
         DataSink names: other.OtherSink"
    );
    let err = decode(&node, &SessionContext::new(), &GreedyCodec).unwrap_err();
    assert!(
        err.to_string()
            .ends_with("Registered extension DataSink names: none"),
        "{err}"
    );
    Ok(())
}

/// A custom plan with the same wire name as RegisteredSink.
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
    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        self.0.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.0]
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )
            -> Result<datafusion_common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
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
    const NAME: &'static str = RegisteredSink::NAME;
    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type
        else {
            return internal_err!("expected plan extension");
        };
        Ok(Arc::new(Self(ctx.decode_child(&extension.inputs[0])?)))
    }
}

#[test]
fn independent_sink_types_and_matching_plan_names_coexist() -> Result<()> {
    let ctx = session(|r| {
        NamedPlan::register_proto(r)?;
        RegisteredSink::register_proto(r)?;
        OtherSink::register_proto(r)
    })?;
    let codec = DefaultPhysicalExtensionCodec {};
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(NamedPlan(plan(42, None)?));
    let decoded = decode(&encode(wrapped)?, &ctx, &codec)?;
    let decoded = decoded.downcast_ref::<NamedPlan>().unwrap();
    assert_eq!(decoded_sink::<RegisteredSink>(&decoded.0).value, 42);

    let other: Arc<dyn ExecutionPlan> = Arc::new(DataSinkExec::new(
        input()?,
        Arc::new(OtherSink::new(22, Arc::default())),
        None,
    ));
    let decoded = decode(&encode(other)?, &ctx, &codec)?;
    assert_eq!(decoded_sink::<OtherSink>(&decoded).value, 22);
    Ok(())
}

/// Codec for sinks that leave serialization to PhysicalExtensionCodec.
#[derive(Debug)]
struct LegacyCodec;

impl PhysicalExtensionCodec for LegacyCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DataSinkExec::new(
            Arc::clone(&inputs[0]),
            Arc::new(LegacySink::new(read_value(buf)?, Arc::default())),
            None,
        )))
    }
    fn try_encode(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        buf.extend_from_slice(&decoded_sink::<LegacySink>(&plan).value.to_le_bytes());
        Ok(())
    }
}

#[test]
fn codec_owned_sinks_keep_the_legacy_wire_format() -> Result<()> {
    let ctx = session(RegisteredSink::register_proto)?;
    let codec = LegacyCodec;
    let original: Arc<dyn ExecutionPlan> = Arc::new(DataSinkExec::new(
        input()?,
        Arc::new(LegacySink::new(33, Arc::default())),
        None,
    ));
    let node = PhysicalPlanNode::try_from_physical_plan(original, &codec)?;
    let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type else {
        panic!("expected legacy extension node")
    };
    assert_eq!(extension.plan_name, None);
    assert_eq!(
        decoded_sink::<LegacySink>(&decode(&node, &ctx, &codec)?).value,
        33
    );
    Ok(())
}

#[cfg(feature = "json")]
#[test]
fn sink_registry_json_roundtrip() -> Result<()> {
    let ctx = session(RegisteredSink::register_proto)?;
    let node = encode(plan(55, None)?)?;
    let json = serde_json::to_string(&node).unwrap();
    assert!(json.contains(RegisteredSink::NAME), "{json}");
    let node = serde_json::from_str(&json).unwrap();
    let decoded = decode(&node, &ctx, &DefaultPhysicalExtensionCodec {})?;
    assert_eq!(decoded_sink::<RegisteredSink>(&decoded).value, 55);
    Ok(())
}
