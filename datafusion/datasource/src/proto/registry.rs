// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Name-keyed decoding for extension [`DataSource`]s, [`FileSource`]s and
//! [`DataSink`]s.
//!
//! A data source or file source that DataFusion does not define encodes the
//! `extension` arm of its node: a name and an opaque payload. The decoder
//! registered under that name rebuilds the source from the payload, and
//! DataFusion rebuilds the [`DataSourceExec`](crate::source::DataSourceExec)
//! and [`FileScanConfig`](crate::file_scan_config::FileScanConfig) wrappers.
//!
//! A sink that DataFusion does not define encodes the `extension` arm of its
//! `DataSinkNode` the same way. Its decoder rebuilds the sink, and DataFusion
//! rebuilds the [`DataSinkExec`](crate::sink::DataSinkExec) wrapper with its
//! input and sort order.
//!
//! The registry is the session's shared [`ProtoDecoderRegistry`]. Each kind
//! has its own name scope, so a plan, a data source, a file source and a sink
//! can use the same name.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_physical_plan::proto::ExecutionPlanDecodeCtx;
use datafusion_proto_models::ProtoDecoderRegistry;

use crate::file::FileSource;
use crate::sink::DataSink;
use crate::source::DataSource;
use crate::table_schema::TableSchema;

/// The wire name of an extension [`DataSource`], and the constructor that
/// rebuilds it.
///
/// [`DataSource::try_to_proto_source`] writes the `extension` arm of a
/// `DataSourceNode` with [`Self::NAME`] and the source's payload.
/// [`DataSourceExec`](crate::source::DataSourceExec) writes and rebuilds the
/// plan wrapper, so the source handles only its own state:
///
/// ```ignore
/// impl DataSource for MySource {
///     fn try_to_proto_source(
///         &self,
///         _ctx: &ExecutionPlanEncodeCtx<'_>,
///     ) -> Result<Option<DataSourceNode>> {
///         Ok(Some(DataSourceNode {
///             source_type: Some(SourceType::Extension(ExtensionDataSourceNode {
///                 name: Self::NAME.to_string(),
///                 payload: self.partition_id.to_le_bytes().to_vec(),
///             })),
///         }))
///     }
///     // ...
/// }
///
/// impl ExtensionDataSourceFromProto for MySource {
///     const NAME: &'static str = "my_crate.MySource";
///
///     fn try_from_proto(
///         payload: &[u8],
///         ctx: &ExecutionPlanDecodeCtx<'_>,
///     ) -> Result<Arc<dyn DataSource>> {
///         Ok(Arc::new(MySource::from_bytes(payload, ctx.task_ctx())?))
///     }
/// }
///
/// let mut config = SessionConfig::new();
/// config.update_extension(MySource::register_proto)?;
/// ```
pub trait ExtensionDataSourceFromProto: DataSource + Sized {
    /// The name this source type is written and registered under.
    ///
    /// Namespace it with the owning crate (`"my_crate.MySource"`), so that a
    /// collision between two independent crates is a registration error and
    /// not a wrong decode.
    const NAME: &'static str;

    /// Rebuild the source from the payload of its `extension` arm.
    ///
    /// `ctx` carries the decoding session. Rebuild runtime dependencies from
    /// that session instead of serializing them.
    fn try_from_proto(
        payload: &[u8],
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn DataSource>>;

    /// Register this source's decoder in `registry`, under [`Self::NAME`].
    ///
    /// Registering the same type twice is a no-op. A different type under a
    /// name that is already taken is an error, and so is an empty name. The
    /// name is scoped to `dyn DataSource`.
    ///
    /// Add it to the session's registry with
    /// `config.update_extension(MySource::register_proto)?`, which keeps the
    /// decoders that other libraries added.
    ///
    /// A built-in source does not implement this trait, so it cannot be
    /// registered:
    ///
    /// ```compile_fail
    /// use datafusion_datasource::memory::MemorySourceConfig;
    /// use datafusion_datasource::source::ExtensionDataSourceFromProto;
    /// use datafusion_proto_models::ProtoDecoderRegistry;
    ///
    /// let mut registry = ProtoDecoderRegistry::new();
    /// MemorySourceConfig::register_proto(&mut registry).unwrap();
    /// ```
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<dyn DataSource, Self, DataSourceDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

/// The wire name of an extension [`FileSource`], and the constructor that
/// rebuilds it.
///
/// [`FileSource::try_to_proto_file_source`] writes the `extension` arm of a
/// `FileSourceNode` with [`Self::NAME`] and the source's payload.
/// [`FileScanConfig`](crate::file_scan_config::FileScanConfig) writes and
/// rebuilds the format-agnostic part of the scan, so the file source handles
/// only its format-specific state:
///
/// ```ignore
/// impl ExtensionFileSourceFromProto for MyFormatSource {
///     const NAME: &'static str = "my_crate.MyFormatSource";
///
///     fn try_from_proto(
///         payload: &[u8],
///         table_schema: &TableSchema,
///         ctx: &ExecutionPlanDecodeCtx<'_>,
///     ) -> Result<Arc<dyn FileSource>> {
///         let options = MyOptions::from_bytes(payload)?;
///         Ok(Arc::new(MyFormatSource::new(table_schema.clone(), options)))
///     }
/// }
///
/// let mut config = SessionConfig::new();
/// config.update_extension(MyFormatSource::register_proto)?;
/// ```
///
/// See the [`extension_crate` example] for a complete crate that registers
/// its expressions, plans and file sources with one function.
///
/// [`extension_crate` example]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs
pub trait ExtensionFileSourceFromProto: FileSource + Sized {
    /// The name this file source type is written and registered under.
    ///
    /// Namespace it with the owning crate (`"my_crate.MyFormatSource"`), so
    /// that a collision between two independent crates is a registration
    /// error and not a wrong decode.
    const NAME: &'static str;

    /// Rebuild the file source from the payload of its `extension` arm.
    ///
    /// `table_schema` is the schema that the shared scan config carries.
    /// `ctx` carries the decoding session and decodes physical expressions,
    /// for example a predicate written against `table_schema`.
    fn try_from_proto(
        payload: &[u8],
        table_schema: &TableSchema,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn FileSource>>;

    /// Register this file source's decoder in `registry`, under [`Self::NAME`].
    ///
    /// Registering the same type twice is a no-op. A different type under a
    /// name that is already taken is an error, and so is an empty name. The
    /// name is scoped to `dyn FileSource`.
    ///
    /// Add it to the session's registry with
    /// `config.update_extension(MyFormatSource::register_proto)?`, which keeps
    /// the decoders that other libraries added.
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<dyn FileSource, Self, FileSourceDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

/// The wire name of an extension [`DataSink`], and the constructor that
/// rebuilds it.
///
/// [`DataSink::try_to_proto_sink`] writes the `extension` arm of a
/// `DataSinkNode` with [`Self::NAME`] and the sink's payload.
/// [`DataSinkExec`](crate::sink::DataSinkExec) writes and rebuilds its input
/// plan and sort order, so the sink handles only its own state:
///
/// ```ignore
/// impl DataSink for MySink {
///     fn try_to_proto_sink(
///         &self,
///         _ctx: &ExecutionPlanEncodeCtx<'_>,
///     ) -> Result<Option<DataSinkNode>> {
///         Ok(Some(DataSinkNode {
///             sink_type: Some(SinkType::Extension(ExtensionDataSinkNode {
///                 name: Self::NAME.to_string(),
///                 payload: self.table_id.to_le_bytes().to_vec(),
///             })),
///         }))
///     }
///     // ...
/// }
///
/// impl ExtensionDataSinkFromProto for MySink {
///     const NAME: &'static str = "my_crate.MySink";
///
///     fn try_from_proto(
///         payload: &[u8],
///         ctx: &ExecutionPlanDecodeCtx<'_>,
///     ) -> Result<Arc<dyn DataSink>> {
///         Ok(Arc::new(MySink::from_bytes(payload, ctx.task_ctx())?))
///     }
/// }
///
/// let mut config = SessionConfig::new();
/// config.update_extension(MySink::register_proto)?;
/// ```
pub trait ExtensionDataSinkFromProto: DataSink + Sized {
    /// The name this sink type is written and registered under.
    ///
    /// Namespace it with the owning crate (`"my_crate.MySink"`), so that a
    /// collision between two independent crates is a registration error and
    /// not a wrong decode.
    const NAME: &'static str;

    /// Rebuild the sink from the payload of its `extension` arm.
    ///
    /// `ctx` carries the decoding session. Rebuild runtime dependencies from
    /// that session instead of serializing them.
    fn try_from_proto(
        payload: &[u8],
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn DataSink>>;

    /// Register this sink's decoder in `registry`, under [`Self::NAME`].
    ///
    /// Registering the same type twice is a no-op. A different type under a
    /// name that is already taken is an error, and so is an empty name. The
    /// name is scoped to `dyn DataSink`.
    ///
    /// Add it to the session's registry with
    /// `config.update_extension(MySink::register_proto)?`, which keeps the
    /// decoders that other libraries added.
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<dyn DataSink, Self, DataSinkDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

// Private, so the stored decoder representation can change without a breaking
// change. `register_proto` and the hidden `decode_*` functions use the same type.
type DataSourceDecoder =
    fn(&[u8], &ExecutionPlanDecodeCtx<'_>) -> Result<Arc<dyn DataSource>>;

type DataSinkDecoder =
    fn(&[u8], &ExecutionPlanDecodeCtx<'_>) -> Result<Arc<dyn DataSink>>;

type FileSourceDecoder =
    fn(&[u8], &TableSchema, &ExecutionPlanDecodeCtx<'_>) -> Result<Arc<dyn FileSource>>;

/// Decode `payload` with the extension [`DataSource`] decoder registered
/// under `name`.
///
/// `None` means that no decoder is registered under `name`.
///
/// Not intended as public API: `datafusion-proto` is the only intended
/// caller. It is `pub` only because that call crosses a crate boundary.
#[doc(hidden)]
pub fn decode_extension_data_source(
    registry: &ProtoDecoderRegistry,
    name: &str,
    payload: &[u8],
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Option<Result<Arc<dyn DataSource>>> {
    let decoder = registry.decoder::<dyn DataSource, DataSourceDecoder>(name)?;
    Some(decoder(payload, ctx))
}

/// Decode `payload` with the extension [`FileSource`] decoder registered
/// under `name`.
///
/// `None` means that no decoder is registered under `name`.
///
/// Not intended as public API: `datafusion-proto` is the only intended
/// caller. It is `pub` only because that call crosses a crate boundary.
#[doc(hidden)]
pub fn decode_extension_file_source(
    registry: &ProtoDecoderRegistry,
    name: &str,
    payload: &[u8],
    table_schema: &TableSchema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Option<Result<Arc<dyn FileSource>>> {
    let decoder = registry.decoder::<dyn FileSource, FileSourceDecoder>(name)?;
    Some(decoder(payload, table_schema, ctx))
}

/// Decode `payload` with the extension [`DataSink`] decoder registered under
/// `name`.
///
/// `None` means that no decoder is registered under `name`.
///
/// Not intended as public API: `datafusion-proto` is the only intended
/// caller. It is `pub` only because that call crosses a crate boundary.
#[doc(hidden)]
pub fn decode_extension_data_sink(
    registry: &ProtoDecoderRegistry,
    name: &str,
    payload: &[u8],
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Option<Result<Arc<dyn DataSink>>> {
    let decoder = registry.decoder::<dyn DataSink, DataSinkDecoder>(name)?;
    Some(decoder(payload, ctx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::{self, Formatter};

    use datafusion_common::{Statistics, internal_err, tree_node::TreeNodeRecursion};
    use datafusion_execution::TaskContext;
    use datafusion_physical_expr::projection::ProjectionExprs;
    use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
    use datafusion_physical_plan::{DisplayFormatType, SendableRecordBatchStream};

    use crate::memory::MemorySourceConfig;
    use crate::test_util::MockSource;

    // Registration-only fixtures. The memory source supplies DataSource's
    // unrelated methods; these tests never invoke a decoder.
    macro_rules! registration_source {
        ($name:ident) => {
            #[derive(Debug)]
            struct $name(MemorySourceConfig);

            impl DataSource for $name {
                fn open(
                    &self,
                    partition: usize,
                    ctx: Arc<TaskContext>,
                ) -> Result<SendableRecordBatchStream> {
                    self.0.open(partition, ctx)
                }
                fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
                    self.0.fmt_as(t, f)
                }
                fn output_partitioning(&self) -> Partitioning {
                    self.0.output_partitioning()
                }
                fn eq_properties(&self) -> EquivalenceProperties {
                    self.0.eq_properties()
                }
                fn partition_statistics(
                    &self,
                    partition: Option<usize>,
                ) -> Result<Arc<Statistics>> {
                    self.0.partition_statistics(partition)
                }
                fn with_fetch(
                    &self,
                    limit: Option<usize>,
                ) -> Option<Arc<dyn DataSource>> {
                    self.0.with_fetch(limit)
                }
                fn fetch(&self) -> Option<usize> {
                    self.0.fetch()
                }
                fn try_swapping_with_projection(
                    &self,
                    projection: &ProjectionExprs,
                ) -> Result<Option<Arc<dyn DataSource>>> {
                    self.0.try_swapping_with_projection(projection)
                }
                fn apply_expressions(
                    &self,
                    f: &mut dyn FnMut(
                        &Arc<dyn PhysicalExpr>,
                    ) -> Result<TreeNodeRecursion>,
                ) -> Result<TreeNodeRecursion> {
                    self.0.apply_expressions(f)
                }
            }
        };
        ($name:ident, $wire_name:expr) => {
            registration_source!($name);

            impl ExtensionDataSourceFromProto for $name {
                const NAME: &'static str = $wire_name;

                fn try_from_proto(
                    _payload: &[u8],
                    _ctx: &ExecutionPlanDecodeCtx<'_>,
                ) -> Result<Arc<dyn DataSource>> {
                    internal_err!("registration-only test source")
                }
            }
        };
    }

    registration_source!(RegisteredSource, "test.RegisteredSource");
    registration_source!(CollidingSource, "test.RegisteredSource");
    registration_source!(OtherSource, "other.OtherSource");
    registration_source!(UnnamedSource, "");

    impl ExtensionFileSourceFromProto for MockSource {
        const NAME: &'static str = "test.RegisteredSource";

        fn try_from_proto(
            _payload: &[u8],
            _table_schema: &TableSchema,
            _ctx: &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn FileSource>> {
            internal_err!("registration-only test file source")
        }
    }

    fn data_source_names(registry: &ProtoDecoderRegistry) -> Vec<&str> {
        let mut names: Vec<_> = registry.names::<dyn DataSource>().collect();
        names.sort_unstable();
        names
    }

    #[test]
    fn register_is_idempotent_for_the_same_type() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredSource::register_proto(&mut registry)?;
        RegisteredSource::register_proto(&mut registry)?;
        assert_eq!(data_source_names(&registry), [RegisteredSource::NAME]);
        Ok(())
    }

    #[test]
    fn register_rejects_a_name_collision_between_types() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredSource::register_proto(&mut registry)?;
        let err = CollidingSource::register_proto(&mut registry)
            .expect_err("colliding registration must fail");
        let message = err.to_string();
        assert!(message.contains(RegisteredSource::NAME), "{message}");
        assert!(message.contains("already registered"), "{message}");
        assert_eq!(data_source_names(&registry), [RegisteredSource::NAME]);
        Ok(())
    }

    #[test]
    fn register_keeps_distinct_names_apart() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredSource::register_proto(&mut registry)?;
        OtherSource::register_proto(&mut registry)?;
        assert_eq!(
            data_source_names(&registry),
            [OtherSource::NAME, RegisteredSource::NAME]
        );
        Ok(())
    }

    #[test]
    fn register_rejects_an_empty_source_name() {
        let mut registry = ProtoDecoderRegistry::new();
        let err = UnnamedSource::register_proto(&mut registry)
            .expect_err("an empty NAME must fail");
        assert!(err.to_string().contains("empty name"), "{err}");
        assert!(data_source_names(&registry).is_empty());
    }

    #[test]
    fn a_name_registered_for_another_kind_is_not_a_data_source() -> Result<()> {
        trait OtherKind {}
        let mut registry = ProtoDecoderRegistry::new();
        registry.register_decoder::<dyn OtherKind, u8, u32>(RegisteredSource::NAME, 7)?;
        assert!(data_source_names(&registry).is_empty());
        RegisteredSource::register_proto(&mut registry)?;
        assert_eq!(data_source_names(&registry), [RegisteredSource::NAME]);
        Ok(())
    }

    #[test]
    fn data_source_and_file_source_names_are_scoped_apart() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredSource::register_proto(&mut registry)?;
        MockSource::register_proto(&mut registry)?;
        assert_eq!(data_source_names(&registry), [RegisteredSource::NAME]);
        assert_eq!(
            registry.names::<dyn FileSource>().collect::<Vec<_>>(),
            [MockSource::NAME]
        );
        Ok(())
    }

    #[derive(Debug)]
    struct RegisteredSink(arrow::datatypes::SchemaRef);

    impl datafusion_physical_plan::DisplayAs for RegisteredSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
            write!(f, "RegisteredSink")
        }
    }

    #[async_trait::async_trait]
    impl DataSink for RegisteredSink {
        fn schema(&self) -> &arrow::datatypes::SchemaRef {
            &self.0
        }
        async fn write_all(
            &self,
            _data: SendableRecordBatchStream,
            _context: &Arc<TaskContext>,
        ) -> Result<u64> {
            internal_err!("registration-only test sink")
        }
    }

    impl ExtensionDataSinkFromProto for RegisteredSink {
        const NAME: &'static str = "test.RegisteredSink";

        fn try_from_proto(
            _payload: &[u8],
            _ctx: &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn DataSink>> {
            internal_err!("registration-only test sink")
        }
    }

    #[test]
    fn sink_registration_is_idempotent_and_scoped_apart() -> Result<()> {
        trait OtherKind {}
        let mut registry = ProtoDecoderRegistry::new();
        registry.register_decoder::<dyn OtherKind, u8, u32>(RegisteredSink::NAME, 7)?;
        RegisteredSink::register_proto(&mut registry)?;
        RegisteredSink::register_proto(&mut registry)?;
        assert_eq!(
            registry.names::<dyn DataSink>().collect::<Vec<_>>(),
            [RegisteredSink::NAME]
        );
        assert_eq!(
            registry.names::<dyn OtherKind>().collect::<Vec<_>>(),
            [RegisteredSink::NAME]
        );
        Ok(())
    }
}
