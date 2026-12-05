// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ParquetFormat`]: Parquet [`FileFormat`] abstractions

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

// Re-export so the historical `file_format::*` paths still resolve.
#[expect(deprecated)]
pub use crate::schema_coercion::coerce_int96_to_resolution;
pub use crate::schema_coercion::{
    Int96Coercer, apply_file_schema_type_coercions, transform_binary_to_string,
    transform_schema_to_view,
};

pub use crate::sink::ParquetSink;

use arrow::datatypes::{DataType, FieldRef, Fields, Metadata, Schema, SchemaRef};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion_datasource::TableSchema;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_sink_config::FileSinkConfig;

use datafusion_datasource::file_format::{
    FileFormat, FileFormatFactory, ensure_unique_field_names,
};

use datafusion_common::Statistics;
use datafusion_common::config::{ConfigField, ConfigFileType, TableParquetOptions};
use datafusion_common::encryption::FileDecryptionProperties;
use datafusion_common::parquet_config::DFTimeUnit;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{
    DEFAULT_PARQUET_EXTENSION, DataFusionError, GetExt, Result, internal_datafusion_err,
    internal_err, not_impl_err,
};
use datafusion_common_runtime::SpawnedTask;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::sink::DataSinkExec;
use datafusion_datasource::write::get_writer_schema;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_expr::dml::InsertOp;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, LexRequirement};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_session::Session;

use crate::metadata::{DFParquetMetadata, lex_ordering_to_sorting_columns};
use crate::reader::CachedParquetFileReaderFactory;
use crate::schema_coercion::{demote_dictionary_columns, dictionary_reads_enabled};
use crate::source::ParquetSource;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion_datasource::source::DataSourceExec;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::async_reader::MetadataFetch;
use parquet::errors::ParquetError;

#[derive(Default)]
/// Factory struct used to create [ParquetFormat]
pub struct ParquetFormatFactory {
    /// inner options for parquet
    pub options: Option<TableParquetOptions>,
}

impl ParquetFormatFactory {
    /// Creates an instance of [ParquetFormatFactory]
    pub fn new() -> Self {
        Self { options: None }
    }

    /// Creates an instance of [ParquetFormatFactory] with customized default options
    pub fn new_with_options(options: TableParquetOptions) -> Self {
        Self {
            options: Some(options),
        }
    }
}

impl FileFormatFactory for ParquetFormatFactory {
    fn create(
        &self,
        state: &dyn Session,
        format_options: &HashMap<String, String>,
    ) -> Result<Arc<dyn FileFormat>> {
        let parquet_options = match &self.options {
            None => {
                let mut table_options = state.default_table_options();
                table_options.set_config_format(ConfigFileType::PARQUET);
                table_options.alter_with_string_hash_map(format_options)?;
                table_options.parquet
            }
            Some(parquet_options) => {
                let mut parquet_options = parquet_options.clone();
                for (k, v) in format_options {
                    parquet_options.set(k, v)?;
                }
                parquet_options
            }
        };

        Ok(Arc::new(
            ParquetFormat::default().with_options(parquet_options),
        ))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(ParquetFormat::default())
    }
}

impl GetExt for ParquetFormatFactory {
    fn get_ext(&self) -> String {
        // Removes the dot, i.e. ".parquet" -> "parquet"
        DEFAULT_PARQUET_EXTENSION[1..].to_string()
    }
}

impl Debug for ParquetFormatFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetFormatFactory")
            .field("ParquetFormatFactory", &self.options)
            .finish()
    }
}
/// The Apache Parquet `FileFormat` implementation
#[derive(Debug, Default)]
pub struct ParquetFormat {
    options: TableParquetOptions,
}

impl ParquetFormat {
    /// Construct a new Format with no local overrides
    pub fn new() -> Self {
        Self::default()
    }

    /// Set [`pruning`]
    ///
    /// [`pruning`]: datafusion_common::config::ParquetOptions::pruning
    pub fn with_enable_pruning(mut self, enable: bool) -> Self {
        self.options.global.pruning = enable;
        self
    }

    /// Get [`pruning`]
    ///
    /// [`pruning`]: datafusion_common::config::ParquetOptions::pruning
    pub fn enable_pruning(&self) -> bool {
        self.options.global.pruning
    }

    /// Set [`metadata_size_hint`]
    ///
    /// [`metadata_size_hint`]: datafusion_common::config::ParquetOptions::metadata_size_hint
    pub fn with_metadata_size_hint(mut self, size_hint: Option<usize>) -> Self {
        self.options.global.metadata_size_hint = size_hint;
        self
    }

    /// Get [`metadata_size_hint`]
    ///
    /// [`metadata_size_hint`]: datafusion_common::config::ParquetOptions::metadata_size_hint
    pub fn metadata_size_hint(&self) -> Option<usize> {
        self.options.global.metadata_size_hint
    }

    /// Set [`skip_metadata`]
    ///
    /// [`skip_metadata`]: datafusion_common::config::ParquetOptions::skip_metadata
    pub fn with_skip_metadata(mut self, skip_metadata: bool) -> Self {
        self.options.global.skip_metadata = skip_metadata;
        self
    }

    /// Get [`skip_metadata`]
    ///
    /// [`skip_metadata`]: datafusion_common::config::ParquetOptions::skip_metadata
    pub fn skip_metadata(&self) -> bool {
        self.options.global.skip_metadata
    }

    /// Set Parquet options for the ParquetFormat
    pub fn with_options(mut self, options: TableParquetOptions) -> Self {
        self.options = options;
        self
    }

    /// Parquet options
    pub fn options(&self) -> &TableParquetOptions {
        &self.options
    }

    /// Get [`schema_force_view_types`]
    ///
    /// [`schema_force_view_types`]: datafusion_common::config::ParquetOptions::schema_force_view_types
    pub fn force_view_types(&self) -> bool {
        self.options.global.schema_force_view_types
    }

    /// Set [`schema_force_view_types`]
    ///
    /// [`schema_force_view_types`]: datafusion_common::config::ParquetOptions::schema_force_view_types
    pub fn with_force_view_types(mut self, use_views: bool) -> Self {
        self.options.global.schema_force_view_types = use_views;
        self
    }

    /// Get [`binary_as_string`]
    ///
    /// [`binary_as_string`]: datafusion_common::config::ParquetOptions::binary_as_string
    pub fn binary_as_string(&self) -> bool {
        self.options.global.binary_as_string
    }

    /// Set [`binary_as_string`]
    ///
    /// [`binary_as_string`]: datafusion_common::config::ParquetOptions::binary_as_string
    pub fn with_binary_as_string(mut self, binary_as_string: bool) -> Self {
        self.options.global.binary_as_string = binary_as_string;
        self
    }

    /// Get [`coerce_int96`]
    ///
    /// [`coerce_int96`]: datafusion_common::config::ParquetOptions::coerce_int96
    pub fn coerce_int96(&self) -> Option<DFTimeUnit> {
        self.options.global.coerce_int96
    }

    /// Set [`coerce_int96`]
    ///
    /// [`coerce_int96`]: datafusion_common::config::ParquetOptions::coerce_int96
    pub fn with_coerce_int96(mut self, time_unit: Option<DFTimeUnit>) -> Self {
        self.options.global.coerce_int96 = time_unit;
        self
    }
}

/// Clears all metadata (Schema level and field level) on an iterator
/// of Schemas, except for the extension type of the fields, which is part
/// of the type of a field.
fn clear_metadata(
    schemas: impl IntoIterator<Item = Schema>,
) -> impl Iterator<Item = Schema> {
    schemas.into_iter().map(|schema| {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let metadata = field
                    .metadata()
                    .iter()
                    .filter(|(key, _)| {
                        key.as_str() == EXTENSION_TYPE_NAME_KEY
                            || key.as_str() == EXTENSION_TYPE_METADATA_KEY
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect::<Metadata>();
                field.as_ref().clone().with_metadata(metadata)
            })
            .collect::<Fields>();
        Schema::new(fields)
    })
}

/// Widen fields missing from some of their containing schemas. An absent parent
/// produces a null parent, not a null value for each required child, so children
/// are compared only across files in which their parent exists.
fn mark_partially_present_fields_nullable(schema: Schema, sources: &[Schema]) -> Schema {
    if sources.len() <= 1
        || sources[1..]
            .iter()
            .all(|source| source.fields() == sources[0].fields())
    {
        return schema;
    }
    let fields = widen_fields(
        schema.fields(),
        &sources.iter().map(Schema::fields).collect::<Vec<_>>(),
    );
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn widen_fields(fields: &Fields, sources: &[&Fields]) -> Fields {
    if !sources.is_empty()
        && fields == sources[0]
        && sources[1..].iter().all(|source| *source == sources[0])
    {
        return fields.clone();
    }

    let mut present: HashMap<&str, Vec<&FieldRef>> = HashMap::new();
    for source in sources {
        for field in *source {
            present.entry(field.name()).or_default().push(field);
        }
    }
    fields
        .iter()
        .map(|field| {
            let occurrences = present
                .get(field.name().as_str())
                .map(Vec::as_slice)
                .unwrap_or_default();
            let missing = occurrences.is_empty() || occurrences.len() < sources.len();
            widen_field(field, occurrences, missing)
        })
        .collect()
}

fn widen_field(field: &FieldRef, sources: &[&FieldRef], missing: bool) -> FieldRef {
    let source_types = sources.iter().map(|f| f.data_type()).collect::<Vec<_>>();
    let data_type = widen_nested_type(field.data_type(), &source_types);
    let nullable = field.is_nullable() || missing;
    if &data_type == field.data_type() && nullable == field.is_nullable() {
        Arc::clone(field)
    } else {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable),
        )
    }
}

fn widen_nested_type(data_type: &DataType, sources: &[&DataType]) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let sources = sources
                .iter()
                .filter_map(|t| match t {
                    DataType::Struct(fields) => Some(fields),
                    _ => None,
                })
                .collect::<Vec<_>>();
            DataType::Struct(widen_fields(fields, &sources))
        }
        DataType::List(field) | DataType::LargeList(field) => {
            let sources = sources
                .iter()
                .filter_map(|t| match t {
                    DataType::List(f) | DataType::LargeList(f) => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let field = widen_field(field, &sources, false);
            if matches!(data_type, DataType::List(_)) {
                DataType::List(field)
            } else {
                DataType::LargeList(field)
            }
        }
        // Parquet cannot represent unions. Arrow requires exact type equality
        // for ListView, LargeListView, FixedSizeList, Map, Dictionary, and
        // RunEndEncoded, so nested evolution in those types is rejected earlier.
        _ => data_type.clone(),
    }
}

#[cfg(feature = "parquet_encryption")]
async fn get_file_decryption_properties(
    state: &dyn Session,
    options: &TableParquetOptions,
    file_path: &Path,
) -> Result<Option<Arc<FileDecryptionProperties>>> {
    Ok(match &options.crypto.file_decryption {
        Some(cfd) => Some(Arc::new(FileDecryptionProperties::try_from(cfd.clone())?)),
        None => match &options.crypto.factory_id {
            Some(factory_id) => {
                let factory =
                    state.runtime_env().parquet_encryption_factory(factory_id)?;
                factory
                    .get_file_decryption_properties(
                        &options.crypto.factory_options,
                        file_path,
                    )
                    .await?
            }
            None => None,
        },
    })
}

#[cfg(not(feature = "parquet_encryption"))]
#[expect(clippy::unused_async)]
async fn get_file_decryption_properties(
    _state: &dyn Session,
    _options: &TableParquetOptions,
    _file_path: &Path,
) -> Result<Option<Arc<FileDecryptionProperties>>> {
    Ok(None)
}

/// Fetch the footer of `object` and compute its statistics and ordering for
/// [`ParquetFormat::infer_stats_and_ordering`].
async fn fetch_stats_and_ordering(
    store: &dyn ObjectStore,
    object: &ObjectMeta,
    metadata_size_hint: Option<usize>,
    file_decryption_properties: Option<Arc<FileDecryptionProperties>>,
    file_metadata_cache: Arc<FileMetadataCache>,
    table_schema: &SchemaRef,
    physical_column_indices: Option<&[usize]>,
) -> Result<datafusion_datasource::file_format::FileMeta> {
    let metadata = DFParquetMetadata::new(store, object)
        .with_metadata_size_hint(metadata_size_hint)
        .with_decryption_properties(file_decryption_properties)
        .with_file_metadata_cache(Some(file_metadata_cache))
        .fetch_metadata()
        .await?;
    let native_file_schema =
        DFParquetMetadata::native_schema_from_parquet_metadata(&metadata)?;
    let (statistics, physical_statistics) = match physical_column_indices {
        Some(column_indices) => {
            let (statistics, physical_statistics) =
                DFParquetMetadata::statistics_and_physical_from_parquet_metadata_with_schema(
                    &metadata,
                    table_schema,
                    &native_file_schema,
                    column_indices,
                )?;
            (statistics, Some(physical_statistics))
        }
        None => (
            DFParquetMetadata::statistics_from_parquet_metadata_with_schema(
                &metadata,
                table_schema,
                &native_file_schema,
            )?,
            None,
        ),
    };
    let ordering =
        crate::metadata::ordering_from_parquet_metadata(&metadata, table_schema)?;
    let file_meta = datafusion_datasource::file_format::FileMeta::new(statistics)
        .with_ordering(ordering);
    Ok(match physical_statistics {
        Some(physical_statistics) => {
            file_meta.with_physical_statistics(physical_statistics)
        }
        None => file_meta,
    })
}

async fn infer_stats_and_ordering_impl(
    format: &ParquetFormat,
    state: &dyn Session,
    store: &Arc<dyn ObjectStore>,
    table_schema: SchemaRef,
    object: &ObjectMeta,
    physical_column_indices: Option<Vec<usize>>,
) -> Result<datafusion_datasource::file_format::FileMeta> {
    let file_decryption_properties =
        get_file_decryption_properties(state, &format.options, &object.location).await?;
    let file_metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();
    let metadata_size_hint = format.metadata_size_hint();

    // Decoding the footer and converting its statistics is CPU bound and
    // grows with the number of columns. Callers such as `ListingTable` run
    // this for many files concurrently from a single planning task, so run
    // it in its own task to spread that work over the runtime's threads
    // instead of decoding every file on the thread polling the planner.
    // As in `spawn_buffered`, only spawn from a multi-thread tokio runtime.
    let store = Arc::clone(store);
    let object = object.clone();
    let fetch = async move {
        fetch_stats_and_ordering(
            store.as_ref(),
            &object,
            metadata_size_hint,
            file_decryption_properties,
            file_metadata_cache,
            &table_schema,
            physical_column_indices.as_deref(),
        )
        .await
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle)
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
        {
            SpawnedTask::spawn(fetch)
                .join_unwind()
                .await
                .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?
        }
        // Otherwise do the work on this task, where the caller polls it
        // together with the other files (for example in `ListingTable`'s
        // `buffer_unordered`).
        _ => fetch.await,
    }
}

#[async_trait]
impl FileFormat for ParquetFormat {
    fn get_ext(&self) -> String {
        ParquetFormatFactory::new().get_ext()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        let ext = self.get_ext();
        match file_compression_type.get_variant() {
            CompressionTypeVariant::UNCOMPRESSED => Ok(ext),
            _ => internal_err!("Parquet FileFormat does not support compression."),
        }
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        let coerce_int96 = self.coerce_int96().map(arrow::datatypes::TimeUnit::from);
        let coerce_int96_tz = self
            .options
            .global
            .coerce_int96_tz
            .as_ref()
            .map(|tz| Arc::<str>::from(tz.as_str()));
        let dictionary_read_max_distinct_values =
            self.options.global.dictionary_read_max_distinct_values;
        let dictionary_reads_are_enabled = dictionary_reads_enabled(
            self.options.global.enable_rle_to_dictionary,
            dictionary_read_max_distinct_values,
        );

        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();

        let mut schemas: Vec<_> = futures::stream::iter(objects)
            .map(|object| async {
                let file_decryption_properties = get_file_decryption_properties(
                    state,
                    &self.options,
                    &object.location,
                )
                .await?;
                let meta = DFParquetMetadata::new(store.as_ref(), object)
                    .with_metadata_size_hint(self.metadata_size_hint())
                    .with_decryption_properties(file_decryption_properties)
                    .with_file_metadata_cache(Some(Arc::clone(&file_metadata_cache)))
                    .with_coerce_int96(coerce_int96)
                    .with_coerce_int96_tz(coerce_int96_tz.clone())
                    .with_enable_rle_to_dictionary(
                        self.options.global.enable_rle_to_dictionary,
                    )
                    .with_dictionary_read_max_distinct_values(
                        dictionary_read_max_distinct_values,
                    );
                let result = meta.fetch_schema_with_location().await?;
                Ok::<_, DataFusionError>(result)
            })
            .boxed() // Workaround https://github.com/rust-lang/rust/issues/64552
            // fetch schemas concurrently, if requested
            .buffer_unordered(
                state
                    .config_options()
                    .execution
                    .meta_fetch_concurrency
                    .get(),
            )
            .try_collect()
            .await?;

        // Schema inference adds fields based the order they are seen
        // which depends on the order the files are processed. For some
        // object stores (like local file systems) the order returned from list
        // is not deterministic. Thus, to ensure deterministic schema inference
        // sort the files first.
        // https://github.com/apache/datafusion/pull/6629
        schemas
            .sort_unstable_by(|(location1, _), (location2, _)| location1.cmp(location2));

        let mut seen = HashSet::new();
        for (location, schema) in &schemas {
            ensure_unique_field_names(schema, &mut seen).map_err(|err| {
                DataFusionError::Context(
                    format!("Error when processing Parquet file {location}"),
                    Box::new(err),
                )
            })?;
        }
        drop(seen);

        // Normalize dict-promoted schemas before merging so mixed dict/plain files merge cleanly.
        let mut schemas: Vec<Schema> =
            schemas.into_iter().map(|(_, schema)| schema).collect();
        if dictionary_reads_are_enabled {
            if dictionary_read_max_distinct_values.is_some() {
                let (dictionary_columns, plain_columns) = schemas
                    .iter()
                    .flat_map(|schema| schema.fields())
                    .fold((HashSet::new(), HashSet::new()), |mut columns, field| {
                        match field.data_type() {
                            DataType::Dictionary(_, _) => &mut columns.0,
                            _ => &mut columns.1,
                        }
                        .insert(field.name().clone());
                        columns
                    });
                let mixed: HashSet<String> = dictionary_columns
                    .intersection(&plain_columns)
                    .cloned()
                    .collect();
                schemas = schemas
                    .into_iter()
                    .map(|schema| {
                        demote_dictionary_columns(&schema, &mixed).unwrap_or(schema)
                    })
                    .collect();
            }
            schemas = crate::schema_coercion::uniform_dict_schemas(schemas);
        }

        let source_schemas = schemas.clone();
        let schema = if self.skip_metadata() {
            Schema::try_merge(clear_metadata(schemas))
        } else {
            Schema::try_merge(schemas)
        }?;

        let schema = mark_partially_present_fields_nullable(schema, &source_schemas);

        let schema = if self.binary_as_string() {
            transform_binary_to_string(&schema)
        } else {
            schema
        };

        let schema = if self.force_view_types() {
            transform_schema_to_view(&schema)
        } else {
            schema
        };

        Ok(Arc::new(schema))
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Statistics> {
        let file_decryption_properties =
            get_file_decryption_properties(state, &self.options, &object.location)
                .await?;
        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();
        DFParquetMetadata::new(store, object)
            .with_metadata_size_hint(self.metadata_size_hint())
            .with_decryption_properties(file_decryption_properties)
            .with_file_metadata_cache(Some(file_metadata_cache))
            .fetch_statistics(&table_schema)
            .await
    }

    async fn infer_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Option<LexOrdering>> {
        let file_decryption_properties =
            get_file_decryption_properties(state, &self.options, &object.location)
                .await?;
        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();
        let metadata = DFParquetMetadata::new(store, object)
            .with_metadata_size_hint(self.metadata_size_hint())
            .with_decryption_properties(file_decryption_properties)
            .with_file_metadata_cache(Some(file_metadata_cache))
            .fetch_metadata()
            .await?;
        crate::metadata::ordering_from_parquet_metadata(&metadata, &table_schema)
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<datafusion_datasource::file_format::FileMeta> {
        infer_stats_and_ordering_impl(self, state, store, table_schema, object, None)
            .await
    }

    async fn infer_stats_and_ordering_with_physical_statistics(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
        physical_column_indices: &[usize],
    ) -> Result<datafusion_datasource::file_format::FileMeta> {
        infer_stats_and_ordering_impl(
            self,
            state,
            store,
            table_schema,
            object,
            Some(physical_column_indices.to_vec()),
        )
        .await
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut metadata_size_hint = None;

        if let Some(metadata) = self.metadata_size_hint() {
            metadata_size_hint = Some(metadata);
        }

        let mut source = conf
            .file_source()
            .downcast_ref::<ParquetSource>()
            .cloned()
            .ok_or_else(|| internal_datafusion_err!("Expected ParquetSource"))?;
        source = source.with_table_parquet_options(self.options.clone());

        // Use the CachedParquetFileReaderFactory
        let metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();
        let store = state
            .runtime_env()
            .object_store(conf.object_store_url.clone())?;
        let cached_parquet_read_factory =
            Arc::new(CachedParquetFileReaderFactory::new(store, metadata_cache));
        source = source.with_parquet_file_reader_factory(cached_parquet_read_factory);

        if let Some(metadata_size_hint) = metadata_size_hint {
            source = source.with_metadata_size_hint(metadata_size_hint);
        }

        source = self.set_source_encryption_factory(source, state)?;

        let conf = FileScanConfigBuilder::from(conf)
            .with_source(Arc::new(source))
            .build();
        Ok(DataSourceExec::from_data_source(conf))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        _state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if conf.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for Parquet");
        }

        // Convert ordering requirements to Parquet SortingColumns for file metadata
        let sorting_columns = if let Some(ref requirements) = order_requirements {
            let ordering: LexOrdering = requirements.clone().into();
            let writer_schema = get_writer_schema(&conf);
            // In cases like `COPY (... ORDER BY ...) TO ...` the ORDER BY clause
            // may not be compatible with Parquet sorting columns (e.g. ordering on `random()`).
            // So if we cannot create a Parquet sorting column from the ordering requirement,
            // we skip setting sorting columns on the Parquet sink.
            lex_ordering_to_sorting_columns(
                &ordering,
                conf.output_schema(),
                &writer_schema,
            )
            .ok()
            .filter(|columns| !columns.is_empty())
        } else {
            None
        };

        let sink = Arc::new(
            ParquetSink::new(conf, self.options.clone())
                .with_sorting_columns(sorting_columns)
                // Nothing on this path reads `ParquetSink::written`, and keeping
                // every file's metadata would grow memory with the number of
                // files a statement writes.
                .with_retain_written_metadata(false),
        );

        Ok(Arc::new(DataSinkExec::new(input, sink, order_requirements)) as _)
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(
            ParquetSource::new(table_schema)
                .with_table_parquet_options(self.options.clone()),
        )
    }
}

#[cfg(feature = "parquet_encryption")]
impl ParquetFormat {
    fn set_source_encryption_factory(
        &self,
        source: ParquetSource,
        state: &dyn Session,
    ) -> Result<ParquetSource> {
        if let Some(encryption_factory_id) = &self.options.crypto.factory_id {
            Ok(source.with_encryption_factory(
                state
                    .runtime_env()
                    .parquet_encryption_factory(encryption_factory_id)?,
            ))
        } else {
            Ok(source)
        }
    }
}

#[cfg(not(feature = "parquet_encryption"))]
impl ParquetFormat {
    fn set_source_encryption_factory(
        &self,
        source: ParquetSource,
        _state: &dyn Session,
    ) -> Result<ParquetSource> {
        if let Some(encryption_factory_id) = &self.options.crypto.factory_id {
            Err(DataFusionError::Configuration(format!(
                "Parquet encryption factory id is set to '{encryption_factory_id}' but the parquet_encryption feature is disabled"
            )))
        } else {
            Ok(source)
        }
    }
}

/// [`MetadataFetch`] adapter for reading bytes from an [`ObjectStore`]
pub struct ObjectStoreFetch<'a> {
    store: &'a dyn ObjectStore,
    meta: &'a ObjectMeta,
}

impl<'a> ObjectStoreFetch<'a> {
    pub fn new(store: &'a dyn ObjectStore, meta: &'a ObjectMeta) -> Self {
        Self { store, meta }
    }
}

impl MetadataFetch for ObjectStoreFetch<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        async {
            self.store
                .get_range(&self.meta.location, range)
                .await
                .map_err(ParquetError::from)
        }
        .boxed()
    }
}

#[cfg(feature = "proto")]
use datafusion_proto_models::protobuf::{self, parquet_column_options, parquet_options};

/// Encode a [`ParquetFormatFactory`]'s options as their protobuf form.
///
/// The reverse direction is `TryFrom<&protobuf::TableParquetOptions> for
/// TableParquetOptions` in `datafusion-proto-models`: `TableParquetOptions` is
/// a `datafusion-common` type, so that half cannot live here.
#[cfg(feature = "proto")]
impl From<&ParquetFormatFactory> for protobuf::TableParquetOptions {
    fn from(factory: &ParquetFormatFactory) -> Self {
        let global_options = if let Some(ref options) = factory.options {
            options.clone()
        } else {
            return protobuf::TableParquetOptions::default();
        };

        let column_specific_options = global_options.column_specific_options;
        protobuf::TableParquetOptions {
        global: Some(protobuf::ParquetOptions {
            enable_page_index: global_options.global.enable_page_index,
            pruning: global_options.global.pruning,
            skip_metadata: global_options.global.skip_metadata,
            metadata_size_hint_opt: global_options.global.metadata_size_hint.map(|size| {
                parquet_options::MetadataSizeHintOpt::MetadataSizeHint(size as u64)
            }),
            pushdown_filters: global_options.global.pushdown_filters,
            reorder_filters: global_options.global.reorder_filters,
            force_filter_selections: global_options.global.force_filter_selections,
            enable_exact_reverse_scan: global_options.global.enable_exact_reverse_scan,
            data_pagesize_limit: global_options.global.data_pagesize_limit as u64,
            write_batch_size: global_options.global.write_batch_size as u64,
            writer_version: global_options.global.writer_version.to_string(),
            compression_opt: global_options.global.compression.map(|compression| {
                parquet_options::CompressionOpt::Compression(compression.to_string())
            }),
            enable_rle_to_dictionary: global_options.global.enable_rle_to_dictionary,
            dictionary_read_max_distinct_values: global_options
                .global
                .dictionary_read_max_distinct_values
                .map(|max_distinct_values| max_distinct_values as u64),
            dictionary_enabled_opt: global_options.global.dictionary_enabled.map(|enabled| {
                parquet_options::DictionaryEnabledOpt::DictionaryEnabled(enabled)
            }),
            dictionary_page_size_limit: global_options.global.dictionary_page_size_limit as u64,
            statistics_enabled_opt: global_options.global.statistics_enabled.map(|enabled| {
                parquet_options::StatisticsEnabledOpt::StatisticsEnabled(enabled.to_string())
            }),
            max_row_group_size: global_options.global.max_row_group_size as u64,
            max_in_list_size: global_options.global.max_in_list_size as u64,
            row_group_range_assignment: global_options.global.row_group_range_assignment.to_string(),
            created_by: global_options.global.created_by.clone(),
            column_index_truncate_length_opt: global_options.global.column_index_truncate_length.map(|length| {
                parquet_options::ColumnIndexTruncateLengthOpt::ColumnIndexTruncateLength(length as u64)
            }),
            statistics_truncate_length_opt: global_options.global.statistics_truncate_length.map(|length| {
                parquet_options::StatisticsTruncateLengthOpt::StatisticsTruncateLength(length as u64)
            }),
            data_page_row_count_limit: global_options.global.data_page_row_count_limit as u64,
            encoding_opt: global_options.global.encoding.map(|encoding| {
                parquet_options::EncodingOpt::Encoding(encoding.to_string())
            }),
            bloom_filter_on_read: global_options.global.bloom_filter_on_read,
            bloom_filter_on_write: global_options.global.bloom_filter_on_write,
            bloom_filter_fpp_opt: global_options.global.bloom_filter_fpp.map(|fpp| {
                parquet_options::BloomFilterFppOpt::BloomFilterFpp(fpp)
            }),
            bloom_filter_ndv_opt: global_options.global.bloom_filter_ndv.map(|ndv| {
                parquet_options::BloomFilterNdvOpt::BloomFilterNdv(ndv)
            }),
            allow_single_file_parallelism: global_options.global.allow_single_file_parallelism,
            maximum_parallel_row_group_writers: global_options.global.maximum_parallel_row_group_writers as u64,
            maximum_buffered_record_batches_per_stream: global_options.global.maximum_buffered_record_batches_per_stream as u64,
            schema_force_view_types: global_options.global.schema_force_view_types,
            binary_as_string: global_options.global.binary_as_string,
            skip_arrow_metadata: global_options.global.skip_arrow_metadata,
            write_row_group_number_distinct_values: global_options
                .global
                .write_row_group_number_distinct_values,
            coerce_int96_opt: global_options.global.coerce_int96.map(|time_unit| {
                parquet_options::CoerceInt96Opt::CoerceInt96(time_unit.to_string())
            }),
            coerce_int96_tz_opt: global_options.global.coerce_int96_tz.map(|tz| {
                parquet_options::CoerceInt96TzOpt::CoerceInt96Tz(tz.to_string())
            }),
            max_predicate_cache_size_opt: global_options.global.max_predicate_cache_size.map(|size| {
                parquet_options::MaxPredicateCacheSizeOpt::MaxPredicateCacheSize(size as u64)
            }),
            max_row_group_bytes_opt: global_options.global.max_row_group_bytes.map(|size| {
                parquet_options::MaxRowGroupBytesOpt::MaxRowGroupBytes(size.get() as u64)
            }),
            content_defined_chunking: Some(protobuf::ParquetCdcOptions {
                enabled: global_options.global.content_defined_chunking.enabled,
                min_chunk_size: global_options.global.content_defined_chunking.min_chunk_size as u64,
                max_chunk_size: global_options.global.content_defined_chunking.max_chunk_size as u64,
                norm_level: global_options.global.content_defined_chunking.norm_level,
            }),
        }),
        column_specific_options: column_specific_options.into_iter().map(|(column_name, options)| {
            protobuf::ParquetColumnSpecificOptions {
                column_name,
                options: Some(protobuf::ParquetColumnOptions {
                    bloom_filter_enabled_opt: options.bloom_filter_enabled.map(|enabled| {
                        parquet_column_options::BloomFilterEnabledOpt::BloomFilterEnabled(enabled)
                    }),
                    encoding_opt: options.encoding.map(|encoding| {
                        parquet_column_options::EncodingOpt::Encoding(encoding)
                    }),
                    dictionary_enabled_opt: options.dictionary_enabled.map(|enabled| {
                        parquet_column_options::DictionaryEnabledOpt::DictionaryEnabled(enabled)
                    }),
                    compression_opt: options.compression.map(|compression| {
                        parquet_column_options::CompressionOpt::Compression(compression)
                    }),
                    statistics_enabled_opt: options.statistics_enabled.map(|enabled| {
                        parquet_column_options::StatisticsEnabledOpt::StatisticsEnabled(enabled)
                    }),
                    bloom_filter_fpp_opt: options.bloom_filter_fpp.map(|fpp| {
                        parquet_column_options::BloomFilterFppOpt::BloomFilterFpp(fpp)
                    }),
                    bloom_filter_ndv_opt: options.bloom_filter_ndv.map(|ndv| {
                        parquet_column_options::BloomFilterNdvOpt::BloomFilterNdv(ndv)
                    }),
                })
            }
        }).collect(),
        key_value_metadata: global_options.key_value_metadata
            .iter()
            .filter_map(|(key, value)| {
                value.as_ref().map(|v| (key.clone(), v.clone()))
            })
            .collect(),
    }
    }
}

#[cfg(test)]
mod schema_presence_tests {
    use super::*;
    use arrow::datatypes::Field;

    fn structure(include_y: bool) -> DataType {
        let mut fields = vec![Field::new("x", DataType::Int32, false)];
        if include_y {
            fields.push(
                Field::new("y", DataType::Int32, false)
                    .with_metadata(HashMap::from([("tag".into(), "retained".into())])),
            );
        }
        DataType::Struct(fields.into())
    }

    #[test]
    fn nested_presence_respects_parent_and_container_constraints() {
        for wrapper in ["struct", "list", "large_list"] {
            let make = |include_y| {
                let nested = structure(include_y);
                let item = Arc::new(Field::new("item", nested.clone(), false));
                let dt = match wrapper {
                    "struct" => nested,
                    "list" => DataType::List(item),
                    "large_list" => DataType::LargeList(item),
                    _ => unreachable!(),
                };
                Schema::new(vec![Field::new("s", dt, false)])
            };
            let sources = vec![make(true), make(false), Schema::empty()];
            let merged = Schema::try_merge(sources.clone())
                .unwrap()
                .with_metadata(HashMap::from([("schema".into(), "retained".into())]));
            let result = mark_partially_present_fields_nullable(merged, &sources);
            assert_eq!(result.metadata()["schema"], "retained");
            let parent = result.field(0);
            assert!(parent.is_nullable(), "{wrapper}");
            let nested = match parent.data_type() {
                DataType::Struct(_) => parent.data_type(),
                DataType::List(f) | DataType::LargeList(f) => {
                    assert!(!f.is_nullable());
                    f.data_type()
                }
                _ => panic!(),
            };
            let DataType::Struct(children) = nested else {
                panic!()
            };
            assert!(!children[0].is_nullable(), "{wrapper}");
            assert!(children[1].is_nullable(), "{wrapper}");
            assert_eq!(children[1].metadata()["tag"], "retained");
        }
    }

    #[test]
    fn nested_paths_are_independent() {
        let sources = [true, false].map(|include_y| {
            Schema::new(vec![
                Field::new(
                    "a",
                    DataType::Struct(
                        vec![Field::new("s", structure(include_y), false)].into(),
                    ),
                    false,
                ),
                Field::new("b", structure(true), false),
                Field::new("a.s.y", DataType::Int32, false),
            ])
        });
        let merged = Schema::try_merge(sources.clone()).unwrap();
        let result = mark_partially_present_fields_nullable(merged, &sources);
        let DataType::Struct(a) = result.field(0).data_type() else {
            panic!()
        };
        let DataType::Struct(children) = a[0].data_type() else {
            panic!()
        };
        assert!(children[1].is_nullable());
        let DataType::Struct(b) = result.field(1).data_type() else {
            panic!()
        };
        assert!(!b[1].is_nullable());
        assert!(!result.field(2).is_nullable());
    }

    #[test]
    fn absent_parent_does_not_widen_required_children() {
        let sources = vec![
            Schema::new(vec![Field::new("s", structure(true), false)]),
            Schema::empty(),
        ];
        let merged = Schema::try_merge(sources.clone()).unwrap();
        let result = mark_partially_present_fields_nullable(merged, &sources);
        assert!(result.field(0).is_nullable());
        let DataType::Struct(children) = result.field(0).data_type() else {
            panic!()
        };
        assert!(children.iter().all(|f| !f.is_nullable()));
    }

    #[test]
    fn missing_merged_field_is_defensively_nullable() {
        let fields = Fields::from(vec![Field::new("missing", DataType::Int32, false)]);
        let source = Fields::from(vec![Field::new("present", DataType::Int32, false)]);
        let result = widen_fields(&fields, &[&source]);

        assert!(result[0].is_nullable());
    }
}
