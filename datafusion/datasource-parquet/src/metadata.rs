// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DFParquetMetadata`] for fetching Parquet file metadata, statistics
//! and schema information.

use crate::file_format::ObjectStoreFetch;
use crate::leaf_resolver::LeafResolver;
use crate::schema_coercion::{dictionary_reads_enabled, promote_dictionary_columns};
use crate::{Int96Coercer, apply_file_schema_type_coercions};
use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::compute::kernels::cmp::eq;
use arrow::compute::{and, sum};
use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use datafusion_common::encryption::FileDecryptionProperties;
use datafusion_common::stats::Precision;
use datafusion_common::{
    ColumnStatistics, DataFusionError, HashMap, PhysicalColumnStatistics,
    PhysicalFileStatistics, Result, ScalarValue, Statistics, internal_datafusion_err,
};
use datafusion_execution::cache::cache_manager::{
    CachedFileMetadataEntry, FileMetadata, FileMetadataCache,
};
use datafusion_functions_aggregate_common::min_max::{MaxAccumulator, MinAccumulator};
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_physical_plan::Accumulator;
use log::debug;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::{ArrowSchemaConverter, parquet_column, parquet_to_arrow_schema};
use parquet::basic::{ColumnOrder, Encoding, SortOrder, Type as PhysicalType};
use parquet::file::metadata::{
    FileMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder,
    ParquetMetaDataReader, RowGroupMetaData, SortingColumn,
};
use parquet::file::statistics::Statistics as ParquetStatistics;
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};
use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

/// Minimum fraction of row groups that must report NDV statistics for the
/// merged result to be `Inexact` rather than `Absent`, as the estimate
/// would be too unreliable otherwise.
const PARTIAL_NDV_THRESHOLD: f64 = 0.75;

/// Return a conservative, row-group-summed NDV upper bound for top-level
/// columns whose nonempty row groups prove that every data page is dictionary
/// encoded. Missing NDV uses the non-null row count when available and the row
/// count otherwise, matching schema-promotion behavior.
fn strict_dictionary_ndv_upper_bound(
    metadata: &ParquetMetaData,
    col_idx: usize,
) -> Option<usize> {
    metadata
        .row_groups()
        .iter()
        .try_fold(0usize, |upper_bound, row_group| {
            let row_count = usize::try_from(row_group.num_rows()).ok()?;
            let column = row_group.column(col_idx);
            let all_dictionary_pages = column.dictionary_page_offset().is_some()
                && column.page_encoding_stats_mask().is_some_and(|mask| {
                    mask.is_only(Encoding::RLE_DICTIONARY)
                        || mask.is_only(Encoding::PLAIN_DICTIONARY)
                });
            if row_count > 0 && !all_dictionary_pages {
                return None;
            }
            let estimate = column
                .statistics()
                .and_then(|stats| {
                    stats
                        .distinct_count_opt()
                        .and_then(|count| usize::try_from(count).ok())
                        .or_else(|| {
                            stats
                                .null_count_opt()
                                .and_then(|nulls| usize::try_from(nulls).ok())
                                .and_then(|nulls| row_count.checked_sub(nulls))
                        })
                })
                .unwrap_or(row_count);
            upper_bound.checked_add(estimate)
        })
}

fn dictionary_promotion_candidates(
    metadata: &ParquetMetaData,
    schema_descr: &SchemaDescriptor,
    max_distinct_values: Option<usize>,
) -> HashSet<String> {
    (0..schema_descr.num_columns())
        .filter_map(|col_idx| {
            let column = schema_descr.column(col_idx);
            let parts = column.path().parts();
            if parts.len() != 1 {
                return None;
            }

            let row_groups = metadata.row_groups();
            let eligible = match max_distinct_values {
                None => row_groups
                    .iter()
                    .any(|rg| rg.column(col_idx).dictionary_page_offset().is_some()),
                Some(max) => strict_dictionary_ndv_upper_bound(metadata, col_idx)
                    .is_some_and(|upper_bound| upper_bound <= max),
            };
            eligible.then(|| parts[0].clone())
        })
        .collect()
}

/// Extract physical column statistics used by scan-aware optimizations.
///
/// Dictionary statistics are deliberately fail-closed. The NDV bound is
/// present only when every nonempty row group has a dictionary page and
/// page-level encoding statistics prove that every data page uses a dictionary
/// encoding. Older writers commonly omit one or both fields.
#[cfg(test)]
pub(crate) fn physical_file_statistics(
    metadata: &ParquetMetaData,
    logical_file_schema: &Schema,
) -> PhysicalFileStatistics {
    let column_indices: Vec<_> = (0..logical_file_schema.fields().len()).collect();
    let file_metadata = metadata.file_metadata();
    let native_file_schema = parquet_to_arrow_schema(
        file_metadata.schema_descr(),
        file_metadata.key_value_metadata(),
    )
    .unwrap_or_else(|_| Schema::empty());
    physical_file_statistics_for_columns(
        metadata,
        logical_file_schema,
        &native_file_schema,
        &column_indices,
    )
}

/// Extract physical statistics only for the requested logical column indices.
#[cfg(test)]
pub(crate) fn physical_file_statistics_for_columns(
    metadata: &ParquetMetaData,
    logical_file_schema: &Schema,
    native_file_schema: &Schema,
    column_indices: &[usize],
) -> PhysicalFileStatistics {
    let file_metadata = metadata.file_metadata();
    let leaf_resolver =
        LeafResolver::new(file_metadata.schema_descr(), native_file_schema);
    physical_file_statistics_for_columns_with_resolver(
        metadata,
        logical_file_schema,
        native_file_schema,
        column_indices,
        &leaf_resolver,
    )
}

fn physical_file_statistics_for_columns_with_resolver(
    metadata: &ParquetMetaData,
    logical_file_schema: &Schema,
    native_file_schema: &Schema,
    column_indices: &[usize],
    leaf_resolver: &LeafResolver<'_>,
) -> PhysicalFileStatistics {
    let mut column_statistics: Vec<_> = column_indices
        .iter()
        .filter_map(|&table_index| {
            let field = logical_file_schema.fields().get(table_index)?;
            if field.data_type() != &DataType::Utf8View {
                return Some((table_index, PhysicalColumnStatistics::default()));
            }

            let Some((native_index, column_index)) =
                leaf_resolver.unique_flat_root_and_leaf(field.name())
            else {
                return Some((table_index, PhysicalColumnStatistics::default()));
            };
            let native_field = native_file_schema
                .fields()
                .get(native_index)
                .filter(|native_field| native_field.name() == field.name())
                .map(|native_field| native_field.as_ref());
            let native_dictionary_value_type = native_field
                .map(|field| match field.data_type() {
                    DataType::Dictionary(_, value_type) => value_type.as_ref(),
                    data_type => data_type,
                })
                // The scan rewrite currently preserves only native Utf8
                // dictionaries. Fail before resolving Parquet columns or
                // walking row groups for physical types it cannot select.
                .filter(|data_type| **data_type == DataType::Utf8)
                .cloned();
            let Some(native_dictionary_value_type) = native_dictionary_value_type else {
                return Some((table_index, PhysicalColumnStatistics::default()));
            };

            let mut saw_nonempty_row_group = false;
            let mut min_value_bytes_per_row = Some(usize::MAX);
            let mut min_value_bytes_per_encoded_byte = Some(usize::MAX);
            for row_group in metadata.row_groups() {
                let Ok(row_count) = usize::try_from(row_group.num_rows()) else {
                    min_value_bytes_per_row = None;
                    min_value_bytes_per_encoded_byte = None;
                    continue;
                };
                if row_count == 0 {
                    continue;
                }
                saw_nonempty_row_group = true;
                let Some(column) = row_group.columns().get(column_index) else {
                    return Some((table_index, PhysicalColumnStatistics::default()));
                };
                let value_bytes = column
                    .unencoded_byte_array_data_bytes()
                    .and_then(|bytes| usize::try_from(bytes).ok());
                min_value_bytes_per_row = min_value_bytes_per_row
                    .and_then(|min| value_bytes.map(|bytes| min.min(bytes / row_count)));
                let encoded_bytes = usize::try_from(column.uncompressed_size())
                    .ok()
                    .filter(|bytes| *bytes != 0);
                min_value_bytes_per_encoded_byte = min_value_bytes_per_encoded_byte
                    .and_then(|min| {
                        value_bytes
                            .zip(encoded_bytes)
                            .map(|(value, encoded)| min.min(value / encoded))
                    });
            }

            Some((
                table_index,
                PhysicalColumnStatistics {
                    dictionary_distinct_count_upper_bound: saw_nonempty_row_group
                        .then(|| {
                            strict_dictionary_ndv_upper_bound(metadata, column_index)
                        })
                        .flatten(),
                    native_dictionary_value_type: Some(native_dictionary_value_type),
                    min_row_group_value_bytes_per_row: saw_nonempty_row_group
                        .then_some(min_value_bytes_per_row)
                        .flatten(),
                    min_row_group_value_bytes_per_encoded_byte: saw_nonempty_row_group
                        .then_some(min_value_bytes_per_encoded_byte)
                        .flatten(),
                },
            ))
        })
        .collect();
    column_statistics.sort_unstable_by_key(|(index, _)| *index);
    column_statistics.dedup_by_key(|(index, _)| *index);

    let num_rows = metadata
        .row_groups()
        .iter()
        .try_fold(0usize, |total, row_group| {
            let rows = usize::try_from(row_group.num_rows()).ok()?;
            total.checked_add(rows)
        });

    PhysicalFileStatistics {
        num_rows,
        column_statistics,
    }
}

fn requires_unsigned_byte_array_order(column: &ColumnDescriptor) -> bool {
    matches!(
        column.physical_type(),
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
    ) && column.sort_order() != SortOrder::SIGNED
}

/// Whether a row group statistics entry without a `null_count` means zero.
///
/// parquet-rs before 53.1.0 left out `null_count` when it was zero
/// (<https://github.com/apache/arrow-rs/pull/6490>), so for those writers a
/// missing count is zero. For any other writer, or an unparsable `created_by`,
/// it is unknown.
pub(crate) fn missing_null_counts_are_zero(file_metadata: &FileMetaData) -> bool {
    let Some((writer, version)) = file_metadata
        .created_by()
        .and_then(|created_by| created_by.split_once(" version "))
    else {
        return false;
    };
    let mut parts = version.split(['.', ' ', '-']).map(str::parse::<u64>);
    let (Some(Ok(major)), Some(Ok(minor))) = (parts.next(), parts.next()) else {
        return false;
    };
    match writer {
        "parquet-rs" => (major, minor) < (53, 1),
        // DataFusion 42.1.0 was the first release to require parquet >= 53.1.0.
        // A 42.0.x build may have resolved a newer parquet, but such a writer
        // never omits a count, so a missing count still means zero.
        "datafusion" => (major, minor) < (42, 1),
        _ => false,
    }
}

/// Whether a column's min/max bounds lack a comparison order matching Arrow's.
///
/// The deprecated Parquet `min`/`max` fields use signed comparison, unlike
/// Arrow's string and binary comparisons. Even the modern bounds cannot be
/// interpreted without the corresponding footer `column_orders` entry.
/// Signed logical types, such as decimals, retain their existing behavior.
/// Columns with undefined sort orders, such as `INT96`, never have usable
/// min/max bounds regardless of their physical type. The `INT96` check is
/// defensive because parquet-rs does not currently expose those bounds.
pub(crate) fn has_untrusted_min_max_order(
    parquet_schema: &SchemaDescriptor,
    column_orders: Option<&[ColumnOrder]>,
    parquet_column_index: usize,
) -> bool {
    let column = parquet_schema.column(parquet_column_index);
    // As of arrow 60, INT96 columns report `SortOrder::INT96_TIMESTAMP`
    // rather than `UNDEFINED`; keep treating their min/max as untrusted.
    // until <https://github.com/apache/datafusion/issues/25484>
    if matches!(
        column.sort_order(),
        SortOrder::UNDEFINED | SortOrder::INT96_TIMESTAMP
    ) {
        return true;
    }
    requires_unsigned_byte_array_order(&column)
        && (column.sort_order() != SortOrder::UNSIGNED
            || column_orders
                .and_then(|orders| orders.get(parquet_column_index))
                .copied()
                != Some(ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED)))
}

/// Whether any row group provides byte-array bounds in the deprecated signed
/// order, or the column's logical order is undefined.
pub(crate) fn has_untrusted_byte_array_stats<'a>(
    parquet_schema: &SchemaDescriptor,
    parquet_column_index: Option<usize>,
    row_groups: impl IntoIterator<Item = &'a RowGroupMetaData>,
) -> bool {
    parquet_column_index.is_some_and(|index| {
        let column = parquet_schema.column(index);
        requires_unsigned_byte_array_order(&column)
            && (column.sort_order() != SortOrder::UNSIGNED
                || row_groups.into_iter().any(|group| {
                    group.column(index).statistics().is_some_and(|stats| {
                        stats.is_min_max_deprecated()
                            && (stats.min_bytes_opt().is_some()
                                || stats.max_bytes_opt().is_some())
                    })
                }))
    })
}

/// Handles fetching Parquet file schema, metadata and statistics
/// from object store.
///
/// This component is exposed for low level integrations through
/// [`ParquetFileReaderFactory`].
///
/// [`ParquetFileReaderFactory`]: crate::ParquetFileReaderFactory
#[derive(Debug)]
pub struct DFParquetMetadata<'a> {
    /// Source of the Parquet file's bytes.
    store: &'a dyn ObjectStore,
    /// Location, size and last-modified time of the target Parquet file.
    object_meta: &'a ObjectMeta,
    /// Hint for the number of trailing bytes to prefetch before parsing the
    /// footer, mirroring [`ParquetMetaDataReader::with_prefetch_hint`].
    metadata_size_hint: Option<usize>,
    /// Decryption properties used to read files encrypted with Parquet
    /// Modular Encryption, mirroring
    /// [`ParquetMetaDataReader::with_decryption_properties`].
    decryption_properties: Option<Arc<FileDecryptionProperties>>,
    /// Optional cache of previously fetched [`ParquetMetaData`], keyed by
    /// file location.
    file_metadata_cache: Option<Arc<FileMetadataCache>>,
    /// Policy controlling whether the Parquet page index (column and offset
    /// indexes) is fetched, mirroring
    /// [`ParquetMetaDataReader::with_page_index_policy`].
    ///
    /// `None` means the effective policy is chosen automatically, see
    /// [`DFParquetMetadata::effective_page_index_policy`].
    page_index_policy: Option<PageIndexPolicy>,
    /// timeunit to coerce INT96 timestamps to
    pub coerce_int96: Option<TimeUnit>,
    /// Optional timezone applied to INT96-coerced timestamps.
    pub coerce_int96_tz: Option<Arc<str>>,
    /// If true, promote string/binary columns with dictionary pages to `Dictionary(Int32, ...)`.
    enable_rle_to_dictionary: bool,
    /// Optional upper estimate for dictionary column cardinality.
    dictionary_read_max_distinct_values: Option<usize>,
}

impl<'a> DFParquetMetadata<'a> {
    /// Create a new `DFParquetMetadata` for the given file.
    ///
    /// Use the `with_*` builder methods to customize behavior
    /// before calling [`Self::fetch_metadata`] or [`Self::fetch_schema`].
    pub fn new(store: &'a dyn ObjectStore, object_meta: &'a ObjectMeta) -> Self {
        Self {
            store,
            object_meta,
            metadata_size_hint: None,
            decryption_properties: None,
            file_metadata_cache: None,
            page_index_policy: None,
            coerce_int96: None,
            coerce_int96_tz: None,
            enable_rle_to_dictionary: false,
            dictionary_read_max_distinct_values: None,
        }
    }

    /// Promote string/binary columns with dictionary pages to `Dictionary(Int32, ...)`.
    pub fn with_enable_rle_to_dictionary(mut self, enable: bool) -> Self {
        self.enable_rle_to_dictionary = enable;
        self
    }

    /// Set the estimated dictionary cardinality cap; `None` preserves legacy behavior.
    pub fn with_dictionary_read_max_distinct_values(
        mut self,
        max_distinct_values: Option<usize>,
    ) -> Self {
        self.dictionary_read_max_distinct_values = max_distinct_values;
        self
    }

    /// Set a hint for the number of trailing bytes to prefetch from the end
    /// of the file, equivalent to
    /// [`ParquetMetaDataReader::with_prefetch_hint`].
    ///
    /// Providing a good estimate of the footer (and, if requested, page index)
    /// size can save an extra I/O round trip when fetching metadata from the
    /// store.
    pub fn with_metadata_size_hint(mut self, metadata_size_hint: Option<usize>) -> Self {
        self.metadata_size_hint = metadata_size_hint;
        self
    }

    /// Set the decryption properties used to read an encrypted Parquet file,
    /// equivalent to [`ParquetMetaDataReader::with_decryption_properties`].
    ///
    /// Only needed when the target file was written with Parquet Modular
    /// Encryption.
    pub fn with_decryption_properties(
        mut self,
        decryption_properties: Option<Arc<FileDecryptionProperties>>,
    ) -> Self {
        self.decryption_properties = decryption_properties;
        self
    }

    /// Set an optional [`FileMetadataCache`] used to avoid re-fetching
    /// [`ParquetMetaData`] for files that have already been read.
    pub fn with_file_metadata_cache(
        mut self,
        file_metadata_cache: Option<Arc<FileMetadataCache>>,
    ) -> Self {
        self.file_metadata_cache = file_metadata_cache;
        self
    }

    /// Sets the policy for loading parquet page index structures (column and
    /// offset indexes), equivalent to
    /// [`ParquetMetaDataReader::with_page_index_policy`].
    ///
    /// Passing `None` uses a default automatically, based on whether a metadata
    /// cache is configured.
    pub fn with_page_index_policy(
        mut self,
        page_index_policy: Option<PageIndexPolicy>,
    ) -> Self {
        self.page_index_policy = page_index_policy;
        self
    }

    /// Set the [`TimeUnit`] that INT96 timestamp columns should be coerced
    /// to when reading the schema.
    ///
    /// INT96 in Parquet has no defined unit or timezone, so leaving this
    /// `None` reads INT96 columns as nanosecond timestamps with no timezone
    /// — DataFusion's default behavior.
    pub fn with_coerce_int96(mut self, time_unit: Option<TimeUnit>) -> Self {
        self.coerce_int96 = time_unit;
        self
    }

    /// Set the optional timezone applied to INT96-coerced timestamps.
    ///
    /// Only used when [`Self::with_coerce_int96`] has also been set, and
    /// otherwise has no effect.
    pub fn with_coerce_int96_tz(mut self, timezone: Option<Arc<str>>) -> Self {
        self.coerce_int96_tz = timezone;
        self
    }

    /// Fetch the [`ParquetMetaData`] for this file.
    ///
    /// Consults the [`FileMetadataCache`] first when one is configured and
    /// falls back to reading from the object store via
    /// [`ParquetMetaDataPushDecoder`] on a cache miss.
    pub async fn fetch_metadata(&self) -> Result<Arc<ParquetMetaData>> {
        // fetch_metadata
        // │
        // ├─ cache_metadata = encryption check
        // ├─ page_index_policy = caller override OR default
        // │
        // ├─ CACHE HIT?
        // │   │
        // │   ├─ has index OR policy=Skip?  → return cache
        // │   │
        // │   └─ else (footer only, wants index)
        // │         → load_page_index (index bytes only)
        // │         → cache_metadata() if allowed
        // │         → return
        // │
        // └─ CACHE MISS
        //       → fetch_metadata_from_store(policy)
        //       → cache_metadata() if allowed
        //       → return
        let cache_metadata =
            !cfg!(feature = "parquet_encryption") || self.decryption_properties.is_none();
        let page_index_policy = self.effective_page_index_policy(cache_metadata);

        if cache_metadata
            && let Some(file_metadata_cache) = self.file_metadata_cache.as_ref()
            && let Some(cached) = file_metadata_cache.get(&self.object_meta.location)
            && cached.is_valid_for(self.object_meta)
            && let Some(cached_parquet) = cached
                .file_metadata
                .as_any()
                .downcast_ref::<CachedParquetMetaData>()
        {
            let cached_metadata = Arc::clone(cached_parquet.parquet_metadata());
            // Reuse the cache when it already has page index, or when the caller
            // asked to skip page index I/O (footer-only metadata is sufficient).
            if Self::metadata_has_page_index(cached_metadata.as_ref())
                || page_index_policy == PageIndexPolicy::Skip
            {
                return Ok(cached_metadata);
            }
            let metadata =
                Self::load_page_index(self.store, self.object_meta, cached_metadata)
                    .await?;
            if cache_metadata {
                self.cache_metadata(Arc::clone(&metadata))?;
            }
            return Ok(metadata);
        }

        let metadata = self.fetch_metadata_from_store(page_index_policy).await?;
        if cache_metadata {
            self.cache_metadata(Arc::clone(&metadata))?;
        }
        Ok(metadata)
    }

    /// Resolve the [`PageIndexPolicy`] to use for a fetch.
    fn effective_page_index_policy(&self, cache_metadata: bool) -> PageIndexPolicy {
        self.page_index_policy.unwrap_or_else(|| {
            // fetching the page index often requires a second IO (after the
            // main metadata), so it is not free.
            if cache_metadata && self.file_metadata_cache.is_some() {
                // When there is a cache available, retrieve the page index
                // heuristically on the assumption it will be used multiple
                // times
                PageIndexPolicy::Optional
            } else {
                PageIndexPolicy::Skip
            }
        })
    }

    /// Check whether `metadata` already has both the column index and the
    /// offset index populated (see [`ParquetMetaData::page_index`]).
    ///
    /// Used to decide whether page index I/O can be skipped.
    fn metadata_has_page_index(metadata: &ParquetMetaData) -> bool {
        metadata
            .page_index()
            .is_some_and(|page_index| page_index.is_complete())
    }

    /// Store `metadata` in the configured [`FileMetadataCache`], keyed by
    /// the file's location.
    ///
    /// This is a no-op unless a cache has been configured via
    /// [`Self::with_file_metadata_cache`].
    fn cache_metadata(&self, metadata: Arc<ParquetMetaData>) -> Result<()> {
        if let Some(file_metadata_cache) = &self.file_metadata_cache {
            file_metadata_cache.put(
                &self.object_meta.location,
                CachedFileMetadataEntry::new(
                    self.object_meta.clone(),
                    Arc::new(CachedParquetMetaData::new(metadata)),
                ),
            );
        }
        Ok(())
    }

    /// Fetch the full [`ParquetMetaData`] (including footer, and optional
    /// page index) from the object store.
    async fn fetch_metadata_from_store(
        &self,
        page_index_policy: PageIndexPolicy,
    ) -> Result<Arc<ParquetMetaData>> {
        let file_size = self.object_meta.size;
        let mut decoder = ParquetMetaDataPushDecoder::try_new(file_size)
            .map_err(DataFusionError::from)?;

        #[cfg(feature = "parquet_encryption")]
        if let Some(decryption_properties) = &self.decryption_properties {
            decoder = decoder
                .with_file_decryption_properties(Some(Arc::clone(decryption_properties)));
        }

        decoder = decoder.with_page_index_policy(page_index_policy);

        if let Some(hint) = self.metadata_size_hint {
            let prefetch_start = file_size.saturating_sub(hint as u64);
            let prefetch_range = prefetch_start..file_size;
            let data = self
                .store
                .get_ranges(
                    &self.object_meta.location,
                    std::slice::from_ref(&prefetch_range),
                )
                .await
                .map_err(DataFusionError::from)?;
            decoder
                .push_ranges(vec![prefetch_range], data)
                .map_err(DataFusionError::from)?;
        }

        let metadata = loop {
            match decoder.try_decode().map_err(DataFusionError::from)? {
                DecodeResult::Data(metadata) => break metadata,
                DecodeResult::NeedsData(ranges) => {
                    let buffers = self
                        .store
                        .get_ranges(&self.object_meta.location, &ranges)
                        .await
                        .map_err(DataFusionError::from)?;
                    decoder
                        .push_ranges(ranges, buffers)
                        .map_err(DataFusionError::from)?;
                }
                DecodeResult::Finished => {
                    return Err(DataFusionError::Internal(
                        "ParquetMetaDataPushDecoder finished without producing metadata"
                            .to_string(),
                    ));
                }
            }
        };

        Ok(Arc::new(metadata))
    }

    /// If `metadata` does not already have a page index, fetch and attach the
    /// column and offset indexes.
    async fn load_page_index(
        store: &dyn ObjectStore,
        object_meta: &ObjectMeta,
        metadata: Arc<ParquetMetaData>,
    ) -> Result<Arc<ParquetMetaData>> {
        if metadata
            .page_index()
            .is_some_and(|page_index| page_index.is_complete())
        {
            return Ok(metadata);
        }
        let metadata =
            Arc::try_unwrap(metadata).unwrap_or_else(|shared| (*shared).clone());
        let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
            .with_page_index_policy(PageIndexPolicy::Optional);
        let fetch = ObjectStoreFetch::new(store, object_meta);
        reader
            .load_page_index(fetch)
            .await
            .map_err(DataFusionError::from)?;
        Ok(Arc::new(reader.finish().map_err(DataFusionError::from)?))
    }

    /// Fetch this file's [`ParquetMetaData`] and convert its embedded Thrift
    /// schema into an Arrow [`Schema`].
    pub async fn fetch_schema(&self) -> Result<Schema> {
        let metadata = self.fetch_metadata().await?;

        let file_metadata = metadata.file_metadata();
        let schema = parquet_to_arrow_schema(
            file_metadata.schema_descr(),
            file_metadata.key_value_metadata(),
        )?;
        let schema = self
            .coerce_int96
            .as_ref()
            .and_then(|time_unit| {
                Int96Coercer::new(file_metadata.schema_descr(), &schema, time_unit)
                    .with_timezone(self.coerce_int96_tz.clone())
                    .coerce()
            })
            .unwrap_or(schema);

        let schema = if dictionary_reads_enabled(
            self.enable_rle_to_dictionary,
            self.dictionary_read_max_distinct_values,
        ) {
            let schema_descr = file_metadata.schema_descr();
            let dict_cols = dictionary_promotion_candidates(
                &metadata,
                schema_descr,
                self.dictionary_read_max_distinct_values,
            );
            promote_dictionary_columns(&schema, &dict_cols).unwrap_or(schema)
        } else {
            schema
        };

        Ok(schema)
    }

    /// Convenience wrapper around [`Self::fetch_schema`] that also returns
    /// the file's object store [`Path`].
    pub(crate) async fn fetch_schema_with_location(&self) -> Result<(Path, Schema)> {
        let loc_path = self.object_meta.location.clone();
        let schema = self.fetch_schema().await?;
        Ok((loc_path, schema))
    }

    /// Fetch the metadata from the Parquet file via [`Self::fetch_metadata`] and convert
    /// the statistics in the metadata using [`Self::statistics_from_parquet_metadata`]
    pub async fn fetch_statistics(&self, table_schema: &SchemaRef) -> Result<Statistics> {
        let metadata = self.fetch_metadata().await?;
        Self::statistics_from_parquet_metadata(&metadata, table_schema)
    }

    /// Convert statistics in [`ParquetMetaData`] into [`Statistics`] using [`StatisticsConverter`]
    ///
    /// The statistics are calculated for each column in the table schema
    /// using the row group statistics in the parquet metadata.
    ///
    /// # Key behaviors:
    ///
    /// 1. Extracts row counts and byte sizes from all row groups
    /// 2. Applies schema type coercions to align file schema with table schema
    /// 3. Collects and aggregates statistics across row groups when available
    ///
    /// # When there are no statistics:
    ///
    /// If the Parquet file doesn't contain any statistics (has_statistics is false), the function returns a Statistics object with:
    /// - Exact row count
    /// - Exact byte size
    /// - All column statistics marked as unknown via Statistics::unknown_column(&table_schema)
    /// - Column byte sizes are still calculated and recorded
    ///
    /// # When only some columns have statistics:
    ///
    /// For columns with statistics:
    /// - Min/max values are properly extracted and represented as Precision::Exact
    /// - Null counts are calculated by summing across row groups
    /// - Byte sizes are calculated and recorded
    ///
    /// For columns without statistics,
    /// - For min/max, there are two situations:
    ///     1. The column isn't in arrow schema, then min/max values are set to Precision::Absent
    ///     2. The column is in arrow schema, but not in parquet schema due to schema revolution, min/max values are set to Precision::Exact(null)
    /// - Null counts are set to Precision::Exact(num_rows) (conservatively assuming all values could be null)
    ///
    /// # Byte Size Calculation:
    ///
    /// - For primitive types with known fixed size, exact byte size is calculated as (byte width * number of rows)
    /// - For other types, uncompressed Parquet size is used as an estimate for in-memory size
    /// - If neither method is applicable, byte size is marked as Precision::Absent
    pub fn statistics_from_parquet_metadata(
        metadata: &ParquetMetaData,
        logical_file_schema: &SchemaRef,
    ) -> Result<Statistics> {
        let native_file_schema = Self::native_schema_from_parquet_metadata(metadata)?;
        Self::statistics_from_parquet_metadata_with_schema(
            metadata,
            logical_file_schema,
            &native_file_schema,
        )
    }

    pub(crate) fn native_schema_from_parquet_metadata(
        metadata: &ParquetMetaData,
    ) -> Result<Schema> {
        let file_metadata = metadata.file_metadata();
        parquet_to_arrow_schema(
            file_metadata.schema_descr(),
            file_metadata.key_value_metadata(),
        )
        .map_err(DataFusionError::from)
    }

    pub(crate) fn statistics_from_parquet_metadata_with_schema(
        metadata: &ParquetMetaData,
        logical_file_schema: &SchemaRef,
        native_file_schema: &Schema,
    ) -> Result<Statistics> {
        let (statistics, _) = Self::statistics_from_parquet_metadata_with_schema_impl(
            metadata,
            logical_file_schema,
            native_file_schema,
            None,
        )?;
        Ok(statistics)
    }

    pub(crate) fn statistics_and_physical_from_parquet_metadata_with_schema(
        metadata: &ParquetMetaData,
        logical_file_schema: &SchemaRef,
        native_file_schema: &Schema,
        physical_column_indices: &[usize],
    ) -> Result<(Statistics, PhysicalFileStatistics)> {
        let (statistics, physical_statistics) =
            Self::statistics_from_parquet_metadata_with_schema_impl(
                metadata,
                logical_file_schema,
                native_file_schema,
                Some(physical_column_indices),
            )?;
        Ok((
            statistics,
            physical_statistics.expect("physical column indices were provided"),
        ))
    }

    fn statistics_from_parquet_metadata_with_schema_impl(
        metadata: &ParquetMetaData,
        logical_file_schema: &SchemaRef,
        native_file_schema: &Schema,
        physical_column_indices: Option<&[usize]>,
    ) -> Result<(Statistics, Option<PhysicalFileStatistics>)> {
        let row_groups_metadata = metadata.row_groups();

        // Use Statistics::default() as opposed to Statistics::new_unknown()
        // because we are going to replace the column statistics below
        // and we don't want to initialize them twice.
        let mut statistics = Statistics::default();
        let mut has_statistics = false;
        let mut num_rows = 0_usize;
        for row_group_meta in row_groups_metadata {
            num_rows += row_group_meta.num_rows() as usize;

            if !has_statistics {
                has_statistics = row_group_meta
                    .columns()
                    .iter()
                    .any(|column| column.statistics().is_some());
            }
        }
        statistics.num_rows = Precision::Exact(num_rows);

        let file_metadata = metadata.file_metadata();
        let missing_null_counts_as_zero = missing_null_counts_are_zero(file_metadata);
        let coerced_file_schema =
            apply_file_schema_type_coercions(logical_file_schema, native_file_schema);
        let physical_file_schema =
            coerced_file_schema.as_ref().unwrap_or(native_file_schema);

        let leaf_resolver =
            LeafResolver::new(file_metadata.schema_descr(), physical_file_schema);

        statistics.column_statistics = if has_statistics {
            let (mut max_accs, mut min_accs) = create_max_min_accs(logical_file_schema);
            let mut null_counts_array =
                vec![Precision::Absent; logical_file_schema.fields().len()];
            let mut column_byte_sizes =
                vec![Precision::Absent; logical_file_schema.fields().len()];
            let mut is_max_value_exact =
                vec![Some(true); logical_file_schema.fields().len()];
            let mut is_min_value_exact =
                vec![Some(true); logical_file_schema.fields().len()];
            let mut distinct_counts_array =
                vec![Precision::Absent; logical_file_schema.fields().len()];
            logical_file_schema
                .fields()
                .iter()
                .enumerate()
                .for_each(|(idx, field)| {
                    match leaf_resolver.converter(field.name()) {
                        Ok(stats_converter) => {
                            // A missing count is zero only for writers that omitted
                            // zero counts; otherwise it stays unknown, so file
                            // statistics never report a guessed exact zero.
                            let stats_converter = stats_converter
                                .with_missing_null_counts_as_zero(
                                    missing_null_counts_as_zero,
                                );
                            let parquet_index = stats_converter.parquet_column_index();
                            if parquet_index.is_some_and(|index| {
                                has_untrusted_min_max_order(
                                    file_metadata.schema_descr(),
                                    file_metadata.column_orders().map(Vec::as_slice),
                                    index,
                                )
                            }) || has_untrusted_byte_array_stats(
                                file_metadata.schema_descr(),
                                parquet_index,
                                row_groups_metadata,
                            ) {
                                // The remaining row groups cannot establish bounds
                                // for the whole file. Keep unrelated statistics.
                                min_accs[idx] = None;
                                max_accs[idx] = None;
                            }
                            let mut accumulators = StatisticsAccumulators {
                                min_accs: &mut min_accs,
                                max_accs: &mut max_accs,
                                null_counts_array: &mut null_counts_array,
                                is_min_value_exact: &mut is_min_value_exact,
                                is_max_value_exact: &mut is_max_value_exact,
                                column_byte_sizes: &mut column_byte_sizes,
                                distinct_counts_array: &mut distinct_counts_array,
                            };
                            summarize_column_statistics(
                                logical_file_schema,
                                &mut accumulators,
                                idx,
                                &stats_converter,
                                row_groups_metadata,
                                num_rows,
                            )
                            .ok();
                        }
                        Err(e) => {
                            debug!("Failed to create statistics converter: {e}");
                            null_counts_array[idx] = Precision::Exact(num_rows);
                        }
                    }
                });

            let mut accumulators = StatisticsAccumulators {
                min_accs: &mut min_accs,
                max_accs: &mut max_accs,
                null_counts_array: &mut null_counts_array,
                is_min_value_exact: &mut is_min_value_exact,
                is_max_value_exact: &mut is_max_value_exact,
                column_byte_sizes: &mut column_byte_sizes,
                distinct_counts_array: &mut distinct_counts_array,
            };
            accumulators.build_column_statistics(logical_file_schema)
        } else {
            // Record column sizes
            logical_file_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(logical_file_schema_index, field)| {
                    let arrow_field =
                        logical_file_schema.field(logical_file_schema_index);
                    let parquet_idx = leaf_resolver.leaf_index(arrow_field.name());
                    let byte_size = compute_arrow_column_size(
                        field.data_type(),
                        row_groups_metadata,
                        parquet_idx,
                        num_rows,
                    );
                    ColumnStatistics::new_unknown().with_byte_size(byte_size)
                })
                .collect()
        };

        #[cfg(debug_assertions)]
        {
            // Check that the column statistics length matches the table schema fields length
            assert_eq!(
                statistics.column_statistics.len(),
                logical_file_schema.fields().len(),
                "Column statistics length does not match table schema fields length"
            );
        }

        let physical_statistics = physical_column_indices.map(|column_indices| {
            physical_file_statistics_for_columns_with_resolver(
                metadata,
                logical_file_schema,
                native_file_schema,
                column_indices,
                &leaf_resolver,
            )
        });
        Ok((statistics, physical_statistics))
    }
}

/// Min/max aggregation can take Dictionary encode input but always produces unpacked
/// (aka non Dictionary) output. We need to adjust the output data type to reflect this.
/// The reason min/max aggregate produces unpacked output because there is only one
/// min/max value per group; there is no needs to keep them Dictionary encoded
fn min_max_aggregate_data_type(input_type: &DataType) -> &DataType {
    if let DataType::Dictionary(_, value_type) = input_type {
        value_type.as_ref()
    } else {
        input_type
    }
}

fn create_max_min_accs(
    schema: &Schema,
) -> (Vec<Option<MaxAccumulator>>, Vec<Option<MinAccumulator>>) {
    let max_values: Vec<Option<MaxAccumulator>> = schema
        .fields()
        .iter()
        .map(|field| {
            MaxAccumulator::try_new(min_max_aggregate_data_type(field.data_type())).ok()
        })
        .collect();
    let min_values: Vec<Option<MinAccumulator>> = schema
        .fields()
        .iter()
        .map(|field| {
            MinAccumulator::try_new(min_max_aggregate_data_type(field.data_type())).ok()
        })
        .collect();
    (max_values, min_values)
}

/// Holds the accumulator state for collecting statistics from row groups
struct StatisticsAccumulators<'a> {
    min_accs: &'a mut [Option<MinAccumulator>],
    max_accs: &'a mut [Option<MaxAccumulator>],
    null_counts_array: &'a mut [Precision<usize>],
    is_min_value_exact: &'a mut [Option<bool>],
    is_max_value_exact: &'a mut [Option<bool>],
    column_byte_sizes: &'a mut [Precision<usize>],
    distinct_counts_array: &'a mut [Precision<usize>],
}

impl StatisticsAccumulators<'_> {
    /// Converts the accumulated statistics into a vector of `ColumnStatistics`
    fn build_column_statistics(&mut self, schema: &Schema) -> Vec<ColumnStatistics> {
        (0..schema.fields().len())
            .map(|i| {
                let max_value = match (
                    self.max_accs.get_mut(i).unwrap(),
                    self.is_max_value_exact.get(i).unwrap(),
                ) {
                    (Some(max_value), Some(true)) => {
                        max_value.evaluate().ok().map(Precision::Exact)
                    }
                    (Some(max_value), Some(false)) | (Some(max_value), None) => {
                        max_value.evaluate().ok().map(Precision::Inexact)
                    }
                    (None, _) => None,
                };
                let min_value = match (
                    self.min_accs.get_mut(i).unwrap(),
                    self.is_min_value_exact.get(i).unwrap(),
                ) {
                    (Some(min_value), Some(true)) => {
                        min_value.evaluate().ok().map(Precision::Exact)
                    }
                    (Some(min_value), Some(false)) | (Some(min_value), None) => {
                        min_value.evaluate().ok().map(Precision::Inexact)
                    }
                    (None, _) => None,
                };
                ColumnStatistics {
                    null_count: self.null_counts_array[i],
                    max_value: max_value.unwrap_or(Precision::Absent),
                    min_value: min_value.unwrap_or(Precision::Absent),
                    sum_value: Precision::Absent,
                    distinct_count: self.distinct_counts_array[i],
                    byte_size: self.column_byte_sizes[i],
                }
            })
            .collect()
    }
}

fn summarize_column_statistics(
    logical_file_schema: &Schema,
    accumulators: &mut StatisticsAccumulators,
    logical_schema_index: usize,
    stats_converter: &StatisticsConverter,
    row_groups_metadata: &[RowGroupMetaData],
    num_rows: usize,
) -> Result<()> {
    let parquet_index = stats_converter.parquet_column_index();

    if accumulators.max_accs[logical_schema_index].is_some() {
        accumulators.is_max_value_exact[logical_schema_index] = summarize_bound(
            &mut accumulators.max_accs[logical_schema_index],
            &stats_converter.row_group_maxes(row_groups_metadata)?,
            parquet_index,
            row_groups_metadata,
            ParquetStatistics::max_is_exact,
            || Ok(stats_converter.row_group_is_max_value_exact(row_groups_metadata)?),
        )?;
    }

    if accumulators.min_accs[logical_schema_index].is_some() {
        accumulators.is_min_value_exact[logical_schema_index] = summarize_bound(
            &mut accumulators.min_accs[logical_schema_index],
            &stats_converter.row_group_mins(row_groups_metadata)?,
            parquet_index,
            row_groups_metadata,
            ParquetStatistics::min_is_exact,
            || Ok(stats_converter.row_group_is_min_value_exact(row_groups_metadata)?),
        )?;
    }

    accumulators.null_counts_array[logical_schema_index] =
        summarize_null_counts(stats_converter, row_groups_metadata)?;

    accumulators.distinct_counts_array[logical_schema_index] =
        summarize_distinct_counts(stats_converter, row_groups_metadata)?;

    let arrow_field = logical_file_schema.field(logical_schema_index);
    accumulators.column_byte_sizes[logical_schema_index] = compute_arrow_column_size(
        arrow_field.data_type(),
        row_groups_metadata,
        parquet_index,
        num_rows,
    );

    Ok(())
}

/// Feed a column's per-row-group min or max `values` into `acc` and decide
/// whether the resulting bound is exact across all row groups.
///
/// `is_exact` reads the per-row-group exactness flag straight from the raw
/// parquet statistics. `row_group_exactness` rebuilds the exactness as a Boolean
/// array and is only called for the rare case where row groups disagree.
fn summarize_bound<A: Accumulator>(
    acc: &mut Option<A>,
    values: &ArrayRef,
    parquet_index: Option<usize>,
    row_groups_metadata: &[RowGroupMetaData],
    is_exact: impl Fn(&ParquetStatistics) -> bool,
    row_group_exactness: impl FnOnce() -> Result<BooleanArray>,
) -> Result<Option<bool>> {
    // A NULL converted bound can mean missing statistics, not just all-NULL
    // data. Ignoring it in MIN/MAX would let another row group's exact endpoint
    // incorrectly establish an exact bound for the whole file. Drop this bound
    // unless the row group is empty or is proven to contain only NULLs.
    if values.null_count() > 0
        && parquet_index.is_some_and(|column_index| {
            row_groups_metadata
                .iter()
                .enumerate()
                .any(|(index, group)| {
                    if values.is_valid(index) || group.num_rows() == 0 {
                        return false;
                    }
                    let column = group.column(column_index);
                    let all_null = column
                        .statistics()
                        .and_then(|stats| stats.null_count_opt())
                        .is_some_and(|nulls| nulls == column.num_values() as u64);
                    !all_null
                })
        })
    {
        *acc = None;
        return Ok(None);
    }
    let Some(acc) = acc.as_mut() else {
        return Ok(None);
    };
    acc.update_batch(&[Arc::clone(values)])?;

    Ok(
        match summarize_row_group_exactness(parquet_index, row_groups_metadata, is_exact)
        {
            ExactnessSummary::AllExact => Some(true),
            ExactnessSummary::NoneExact => Some(false),
            ExactnessSummary::Mixed => {
                let exactness = row_group_exactness()?;
                has_any_exact_match(&acc.evaluate()?, values, &exactness)
            }
        },
    )
}

fn summarize_null_counts(
    stats_converter: &StatisticsConverter,
    row_groups_metadata: &[RowGroupMetaData],
) -> Result<Precision<usize>> {
    if row_groups_metadata.is_empty() {
        return Ok(Precision::Exact(0));
    }

    let null_counts = stats_converter.row_group_null_counts(row_groups_metadata)?;

    match sum(&null_counts) {
        Some(count) => {
            // If any row group has an unknown null_count, either because column
            // statistics are absent or because the null_count field is omitted,
            // report the aggregate as inexact.
            if null_counts.null_count() > 0 {
                Ok(Precision::Inexact(count as usize))
            } else {
                Ok(Precision::Exact(count as usize))
            }
        }
        None => match null_counts.len() {
            // If sum() returned None we either have no rows or all values are null
            0 => Ok(Precision::Exact(0)),
            _ => Ok(Precision::Absent),
        },
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum ExactnessSummary {
    AllExact,
    NoneExact,
    Mixed,
}

fn summarize_row_group_exactness(
    parquet_idx: Option<usize>,
    row_groups_metadata: &[RowGroupMetaData],
    exactness: impl Fn(&ParquetStatistics) -> bool,
) -> ExactnessSummary {
    let Some(parquet_idx) = parquet_idx else {
        return ExactnessSummary::NoneExact;
    };

    summarize_exactness(row_groups_metadata.iter().map(|row_group| {
        row_group
            .columns()
            .get(parquet_idx)
            .and_then(|column| column.statistics())
            .map(&exactness)
    }))
}

fn summarize_exactness<I>(exactness: I) -> ExactnessSummary
where
    I: IntoIterator<Item = Option<bool>>,
{
    let mut has_true = false;
    let mut has_false_or_null = false;

    for exactness in exactness {
        match exactness {
            Some(true) => has_true = true,
            Some(false) | None => has_false_or_null = true,
        }

        if has_true && has_false_or_null {
            return ExactnessSummary::Mixed;
        }
    }

    if has_true {
        ExactnessSummary::AllExact
    } else {
        ExactnessSummary::NoneExact
    }
}

/// Extract distinct counts from row group column statistics.
fn summarize_distinct_counts(
    stats_converter: &StatisticsConverter,
    row_groups_metadata: &[RowGroupMetaData],
) -> Result<Precision<usize>> {
    if stats_converter.parquet_column_index().is_none() {
        return Ok(Precision::Absent);
    }

    let num_row_groups = row_groups_metadata.len();
    if num_row_groups == 0 {
        return Ok(Precision::Absent);
    }

    let required_count = (num_row_groups as f64 * PARTIAL_NDV_THRESHOLD).ceil() as usize;
    let distinct_counts =
        stats_converter.row_group_distinct_counts(row_groups_metadata)?;

    let mut ndv_count = 0;
    let mut max_distinct_count: Option<u64> = None;

    for (row_group_idx, value) in distinct_counts.iter().enumerate() {
        if let Some(distinct_count) = value {
            ndv_count += 1;
            max_distinct_count = Some(match max_distinct_count {
                Some(max) => max.max(distinct_count),
                None => distinct_count,
            });
        }

        // Return early if there's no chance to reach the required coverage.
        let remaining = num_row_groups - row_group_idx - 1;
        if ndv_count + remaining < required_count {
            return Ok(Precision::Absent);
        }
    }

    Ok(match max_distinct_count {
        Some(distinct_count) => Precision::Inexact(distinct_count as usize),
        None => Precision::Absent,
    })
}

/// Compute the Arrow in-memory size for a single column
fn compute_arrow_column_size(
    data_type: &DataType,
    row_groups_metadata: &[RowGroupMetaData],
    parquet_idx: Option<usize>,
    num_rows: usize,
) -> Precision<usize> {
    // For primitive types with known fixed size, compute exact size
    if let Some(byte_width) = data_type.primitive_width() {
        return Precision::Exact(byte_width * num_rows);
    }

    // Use the uncompressed Parquet size as an estimate for other types
    if let Some(parquet_idx) = parquet_idx {
        let uncompressed_bytes: i64 = row_groups_metadata
            .iter()
            .filter_map(|rg| rg.columns().get(parquet_idx))
            .map(|col| col.uncompressed_size())
            .sum();
        return Precision::Inexact(uncompressed_bytes as usize);
    }

    // Otherwise, we cannot determine the size
    Precision::Absent
}

/// Checks if any occurrence of `value` in `array` corresponds to a `true`
/// entry in the `exactness` array.
///
/// This is used to determine if a calculated statistic (e.g., min or max)
/// is exact, by checking if at least one of its source values was exact.
///
/// # Example
/// - `value`: `0`
/// - `array`: `[0, 1, 0, 3, 0, 5]`
/// - `exactness`: `[true, false, false, false, false, false]`
///
/// The value `0` appears at indices `[0, 2, 4]`. The corresponding exactness
/// values are `[true, false, false]`. Since at least one is `true`, the
/// function returns `Some(true)`.
fn has_any_exact_match(
    value: &ScalarValue,
    array: &ArrayRef,
    exactness: &BooleanArray,
) -> Option<bool> {
    if value.is_null() {
        return Some(false);
    }

    // Shortcut for single row group
    if array.len() == 1 {
        return Some(exactness.is_valid(0) && exactness.value(0));
    }

    let scalar_array = value.to_scalar().ok()?;
    let eq_mask = eq(&scalar_array, &array).ok()?;
    let combined_mask = and(&eq_mask, exactness).ok()?;
    Some(combined_mask.has_true())
}

/// Wrapper to implement [`FileMetadata`] for [`ParquetMetaData`].
pub struct CachedParquetMetaData(Arc<ParquetMetaData>);

impl CachedParquetMetaData {
    pub fn new(metadata: Arc<ParquetMetaData>) -> Self {
        Self(metadata)
    }

    pub fn parquet_metadata(&self) -> &Arc<ParquetMetaData> {
        &self.0
    }
}

impl FileMetadata for CachedParquetMetaData {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn memory_size(&self) -> usize {
        self.0.memory_size()
    }

    fn extra_info(&self) -> HashMap<String, String> {
        let page_index = self
            .0
            .page_index()
            .is_some_and(|page_index| page_index.is_complete());
        HashMap::from([("page_index".to_owned(), page_index.to_string())])
    }
}

/// Convert a [`PhysicalSortExpr`] to a Parquet [`SortingColumn`].
///
/// Returns `Ok(None)` if the referenced column is not in `writer_schema`, such as a
/// hive partition column that is removed before writing the Parquet file. Returns
/// `Err` if the expression is not a simple column reference, references a column
/// outside `input_schema`, or references a nested column.
pub(crate) fn sort_expr_to_sorting_column(
    sort_expr: &PhysicalSortExpr,
    input_schema: &Schema,
    writer_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
) -> Result<Option<SortingColumn>> {
    let column = sort_expr.expr.downcast_ref::<Column>().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Parquet sorting_columns only supports simple column references, \
                 but got expression: {}",
            sort_expr.expr
        ))
    })?;

    let input_field = input_schema.fields().get(column.index()).ok_or_else(|| {
        internal_datafusion_err!(
            "Parquet sorting column '{}' references index {} but the input schema has {} columns",
            column.name(),
            column.index(),
            input_schema.fields().len()
        )
    })?;
    if writer_schema.column_with_name(input_field.name()).is_none() {
        return Ok(None);
    }

    // `column_idx` is a Parquet leaf column index, which differs from the Arrow
    // field index when an earlier field is nested, such as a struct.
    let Some((leaf_index, _)) =
        parquet_column(parquet_schema, writer_schema, input_field.name())
    else {
        return Err(DataFusionError::Plan(format!(
            "Parquet sorting_columns only supports primitive columns, \
                 but got nested column: {}",
            input_field.name()
        )));
    };

    let column_idx: i32 = leaf_index.try_into().map_err(|_| {
        DataFusionError::Plan(format!(
            "Column index {leaf_index} is too large to be represented as i32"
        ))
    })?;

    Ok(Some(SortingColumn {
        column_idx,
        descending: sort_expr.options.descending,
        nulls_first: sort_expr.options.nulls_first,
    }))
}

/// Convert a [`LexOrdering`] to `Vec<SortingColumn>` for Parquet.
///
/// Columns that are not present in `writer_schema` are omitted from the resulting
/// metadata. Returns `Err` if any expression is not a simple column reference,
/// references a column outside `input_schema`, or references a nested column.
pub(crate) fn lex_ordering_to_sorting_columns(
    ordering: &LexOrdering,
    input_schema: &Schema,
    writer_schema: &Schema,
) -> Result<Vec<SortingColumn>> {
    let parquet_schema = ArrowSchemaConverter::new().convert(writer_schema)?;
    ordering
        .iter()
        .filter_map(|sort_expr| {
            sort_expr_to_sorting_column(
                sort_expr,
                input_schema,
                writer_schema,
                &parquet_schema,
            )
            .transpose()
        })
        .collect()
}

/// Extracts ordering information from Parquet metadata.
///
/// This function reads the sorting_columns from the first row group's metadata
/// and converts them into a [`LexOrdering`] that can be used by the query engine.
///
/// # Arguments
/// * `metadata` - The Parquet metadata containing sorting_columns information
/// * `schema` - The Arrow schema to use for column lookup
///
/// # Returns
/// * `Ok(Some(ordering))` if valid ordering information was found
/// * `Ok(None)` if no sorting columns were specified or they couldn't be resolved
pub fn ordering_from_parquet_metadata(
    metadata: &ParquetMetaData,
    schema: &SchemaRef,
) -> Result<Option<LexOrdering>> {
    // Get the sorting columns from the first row group metadata.
    // If no row groups exist or no sorting columns are specified, return None.
    let sorting_columns = metadata
        .row_groups()
        .first()
        .and_then(|rg| rg.sorting_columns())
        .filter(|cols| !cols.is_empty());

    let Some(sorting_columns) = sorting_columns else {
        return Ok(None);
    };

    let parquet_schema = metadata.file_metadata().schema_descr();

    let sort_exprs =
        sorting_columns_to_physical_exprs(sorting_columns, parquet_schema, schema);

    if sort_exprs.is_empty() {
        return Ok(None);
    }

    Ok(LexOrdering::new(sort_exprs))
}

/// Converts Parquet sorting columns to physical sort expressions.
fn sorting_columns_to_physical_exprs(
    sorting_columns: &[SortingColumn],
    parquet_schema: &SchemaDescriptor,
    arrow_schema: &SchemaRef,
) -> Vec<PhysicalSortExpr> {
    use arrow::compute::SortOptions;

    sorting_columns
        .iter()
        .filter_map(|sc| {
            let parquet_column = parquet_schema.column(sc.column_idx as usize);
            let name = parquet_column.name();

            // Find the column in the arrow schema
            let (index, _) = arrow_schema.column_with_name(name)?;

            let expr = Arc::new(Column::new(name, index));
            let options = SortOptions {
                descending: sc.descending,
                nulls_first: sc.nulls_first,
            };
            Some(PhysicalSortExpr::new(expr, options))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::compute::SortOptions;
    use arrow::datatypes::{Field, Fields};

    #[test]
    fn test_lex_ordering_to_sorting_columns_uses_writer_schema() -> Result<()> {
        let input_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("part", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let writer_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let ordering = LexOrdering::new(vec![
            PhysicalSortExpr::new(
                Arc::new(Column::new("part", 1)),
                SortOptions::default(),
            ),
            PhysicalSortExpr::new(Arc::new(Column::new("a", 0)), SortOptions::default()),
            PhysicalSortExpr::new(
                Arc::new(Column::new("b", 2)),
                SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            ),
        ])
        .unwrap();

        let sorting_columns =
            lex_ordering_to_sorting_columns(&ordering, &input_schema, &writer_schema)?;

        assert_eq!(
            sorting_columns,
            vec![
                SortingColumn {
                    column_idx: 0,
                    descending: false,
                    nulls_first: true,
                },
                SortingColumn {
                    column_idx: 1,
                    descending: true,
                    nulls_first: false,
                },
            ]
        );

        Ok(())
    }

    mod physical_statistics_tests {
        use super::*;
        use parquet::basic::{
            EncodingMask, LogicalType, Repetition, Type as PhysicalType,
        };
        use parquet::data_type::ByteArray;
        use parquet::file::metadata::{
            ColumnChunkMetaData, FileMetaData, RowGroupMetaData,
        };
        use parquet::schema::types::Type as SchemaType;

        fn schema_descriptor() -> Arc<SchemaDescriptor> {
            let field =
                SchemaType::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                    .with_logical_type(Some(LogicalType::String))
                    .build()
                    .unwrap();
            let schema = SchemaType::group_type_builder("schema")
                .with_fields(vec![Arc::new(field)])
                .build()
                .unwrap();
            Arc::new(SchemaDescriptor::new(Arc::new(schema)))
        }

        fn row_group(
            schema: &Arc<SchemaDescriptor>,
            encoding: Option<Encoding>,
            unencoded_value_bytes: Option<i64>,
        ) -> RowGroupMetaData {
            row_group_with_dictionary_metadata(
                schema,
                encoding.is_some(),
                encoding,
                unencoded_value_bytes,
            )
        }

        fn row_group_with_dictionary_metadata(
            schema: &Arc<SchemaDescriptor>,
            has_dictionary_page_offset: bool,
            encoding: Option<Encoding>,
            unencoded_value_bytes: Option<i64>,
        ) -> RowGroupMetaData {
            row_group_with_encodings(
                schema,
                has_dictionary_page_offset,
                encoding.as_slice(),
                unencoded_value_bytes,
            )
        }

        fn row_group_with_encodings(
            schema: &Arc<SchemaDescriptor>,
            has_dictionary_page_offset: bool,
            encodings: &[Encoding],
            unencoded_value_bytes: Option<i64>,
        ) -> RowGroupMetaData {
            let mut column = ColumnChunkMetaData::builder(schema.column(0))
                .set_num_values(10)
                .set_total_uncompressed_size(20)
                .set_unencoded_byte_array_data_bytes(unencoded_value_bytes);
            if has_dictionary_page_offset {
                column = column.set_dictionary_page_offset(Some(1));
            }
            if !encodings.is_empty() {
                column = column.set_page_encoding_stats_mask(
                    EncodingMask::new_from_encodings(encodings.iter()),
                );
            }
            RowGroupMetaData::builder(Arc::clone(schema))
                .set_num_rows(10)
                .set_total_byte_size(100)
                .set_column_metadata(vec![column.build().unwrap()])
                .build()
                .unwrap()
        }

        fn dictionary_row_group_with_ndv(
            schema: &Arc<SchemaDescriptor>,
            row_count: i64,
            distinct_count: u64,
        ) -> RowGroupMetaData {
            let statistics = ParquetStatistics::byte_array(
                Some(ByteArray::from("a")),
                Some(ByteArray::from("z")),
                Some(distinct_count),
                Some(0),
                false,
            );
            let column = ColumnChunkMetaData::builder(schema.column(0))
                .set_num_values(row_count)
                .set_total_uncompressed_size(20)
                .set_dictionary_page_offset(Some(1))
                .set_page_encoding_stats_mask(EncodingMask::new_from_encodings(
                    [Encoding::RLE_DICTIONARY].iter(),
                ))
                .set_statistics(statistics)
                .set_unencoded_byte_array_data_bytes(Some(row_count * 16))
                .build()
                .unwrap();
            RowGroupMetaData::builder(Arc::clone(schema))
                .set_num_rows(row_count)
                .set_total_byte_size(100)
                .set_column_metadata(vec![column])
                .build()
                .unwrap()
        }

        fn make_metadata(row_groups: Vec<RowGroupMetaData>) -> ParquetMetaData {
            let schema = schema_descriptor();
            let file_metadata = FileMetaData::new(
                1,
                row_groups.iter().map(RowGroupMetaData::num_rows).sum(),
                None,
                None,
                schema,
                None,
            );
            ParquetMetaData::new(file_metadata, row_groups)
        }

        #[test]
        fn projects_sparse_high_index_columns_and_fails_closed_on_unsupported_native_type()
         {
            let make_metadata_from_fields =
                |fields: Vec<Arc<SchemaType>>, value_bytes: Vec<i64>| {
                    let parquet_schema = Arc::new(SchemaDescriptor::new(Arc::new(
                        SchemaType::group_type_builder("schema")
                            .with_fields(fields)
                            .build()
                            .unwrap(),
                    )));
                    let columns = value_bytes
                        .into_iter()
                        .enumerate()
                        .map(|(index, value_bytes)| {
                            ColumnChunkMetaData::builder(parquet_schema.column(index))
                                .set_num_values(10)
                                .set_total_uncompressed_size(20)
                                .set_dictionary_page_offset(Some(1))
                                .set_page_encoding_stats_mask(
                                    EncodingMask::new_from_encodings(
                                        [Encoding::RLE_DICTIONARY].iter(),
                                    ),
                                )
                                .set_unencoded_byte_array_data_bytes(Some(value_bytes))
                                .build()
                                .unwrap()
                        })
                        .collect();
                    let row_group =
                        RowGroupMetaData::builder(Arc::clone(&parquet_schema))
                            .set_num_rows(10)
                            .set_total_byte_size(100)
                            .set_column_metadata(columns)
                            .build()
                            .unwrap();
                    let file_metadata = FileMetaData::new(
                        1,
                        10,
                        None,
                        None,
                        Arc::clone(&parquet_schema),
                        None,
                    );
                    ParquetMetaData::new(file_metadata, vec![row_group])
                };
            let make_metadata = |names: [&str; 3], value_bytes: [i64; 3]| {
                let fields = names
                    .into_iter()
                    .map(|name| {
                        Arc::new(
                            SchemaType::primitive_type_builder(
                                name,
                                PhysicalType::BYTE_ARRAY,
                            )
                            .with_logical_type(Some(LogicalType::String))
                            .build()
                            .unwrap(),
                        )
                    })
                    .collect();
                make_metadata_from_fields(fields, value_bytes.into())
            };
            let metadata =
                make_metadata(["value_0", "value_1", "value_2"], [160, 80, 320]);
            let logical_schema = Schema::new(
                (0..3)
                    .map(|index| {
                        Field::new(format!("value_{index}"), DataType::Utf8View, true)
                    })
                    .collect::<Vec<_>>(),
            );
            let native_schema = Schema::new(
                (0..3)
                    .map(|index| {
                        Field::new(format!("value_{index}"), DataType::Utf8, true)
                    })
                    .collect::<Vec<_>>(),
            );

            let statistics = physical_file_statistics_for_columns(
                &metadata,
                &logical_schema,
                &native_schema,
                &[2, 0, 2, 99],
            );
            assert_eq!(statistics.column_indices().collect::<Vec<_>>(), vec![0, 2]);
            assert_eq!(
                statistics
                    .column(0)
                    .unwrap()
                    .min_row_group_value_bytes_per_row,
                Some(16)
            );
            assert_eq!(
                statistics
                    .column(2)
                    .unwrap()
                    .min_row_group_value_bytes_per_row,
                Some(32)
            );
            assert!(statistics.column(1).is_none());

            let nested_field = Arc::new(
                SchemaType::group_type_builder("nested")
                    .with_repetition(Repetition::OPTIONAL)
                    .with_fields(
                        ["left", "right"]
                            .into_iter()
                            .map(|name| {
                                Arc::new(
                                    SchemaType::primitive_type_builder(
                                        name,
                                        PhysicalType::BYTE_ARRAY,
                                    )
                                    .with_logical_type(Some(LogicalType::String))
                                    .build()
                                    .unwrap(),
                                )
                            })
                            .collect(),
                    )
                    .build()
                    .unwrap(),
            );
            let target_field = Arc::new(
                SchemaType::primitive_type_builder("value_2", PhysicalType::BYTE_ARRAY)
                    .with_logical_type(Some(LogicalType::String))
                    .build()
                    .unwrap(),
            );
            let nested_metadata = make_metadata_from_fields(
                vec![nested_field, target_field],
                vec![10, 20, 320],
            );
            let nested_children = Fields::from(vec![
                Field::new("left", DataType::Utf8, true),
                Field::new("right", DataType::Utf8, true),
            ]);
            let nested_logical_schema = Schema::new(vec![
                Field::new("nested", DataType::Struct(nested_children.clone()), true),
                Field::new("value_2", DataType::Utf8View, true),
            ]);
            let nested_native_schema = Schema::new(vec![
                Field::new("nested", DataType::Struct(nested_children), true),
                Field::new("value_2", DataType::Utf8, true),
            ]);
            let statistics = physical_file_statistics_for_columns(
                &nested_metadata,
                &nested_logical_schema,
                &nested_native_schema,
                &[1],
            );
            assert_eq!(
                statistics
                    .column(1)
                    .unwrap()
                    .min_row_group_value_bytes_per_row,
                Some(32)
            );

            let reordered_metadata =
                make_metadata(["value_2", "value_0", "value_1"], [320, 160, 80]);
            let reordered_native_schema = Schema::new(vec![
                Field::new("value_2", DataType::Utf8, true),
                Field::new("value_0", DataType::Utf8, true),
                Field::new("value_1", DataType::Utf8, true),
            ]);
            let statistics = physical_file_statistics_for_columns(
                &reordered_metadata,
                &logical_schema,
                &reordered_native_schema,
                &[2],
            );
            assert_eq!(
                statistics
                    .column(2)
                    .unwrap()
                    .min_row_group_value_bytes_per_row,
                Some(32)
            );

            let reordered_unsupported_native_schema = Schema::new(vec![
                Field::new("value_2", DataType::Binary, true),
                Field::new("value_0", DataType::Utf8, true),
                Field::new("value_1", DataType::Utf8, true),
            ]);
            let statistics = physical_file_statistics_for_columns(
                &metadata,
                &logical_schema,
                &reordered_unsupported_native_schema,
                &[2],
            );
            assert_eq!(
                statistics.column(2),
                Some(&PhysicalColumnStatistics::default())
            );

            let duplicate_metadata =
                make_metadata(["value_0", "value_2", "value_2"], [160, 80, 320]);
            let duplicate_native_schema = Schema::new(vec![
                Field::new("value_0", DataType::Utf8, true),
                Field::new("value_2", DataType::Utf8, true),
                Field::new("value_2", DataType::Utf8, true),
            ]);
            let statistics = physical_file_statistics_for_columns(
                &duplicate_metadata,
                &logical_schema,
                &duplicate_native_schema,
                &[2],
            );
            assert_eq!(
                statistics.column(2),
                Some(&PhysicalColumnStatistics::default())
            );

            for native_type in [
                DataType::Utf8View,
                DataType::LargeUtf8,
                DataType::Binary,
                DataType::LargeBinary,
            ] {
                let unsupported_native_schema = Schema::new(
                    (0..3)
                        .map(|index| {
                            Field::new(
                                format!("value_{index}"),
                                native_type.clone(),
                                true,
                            )
                        })
                        .collect::<Vec<_>>(),
                );
                let statistics = physical_file_statistics_for_columns(
                    &metadata,
                    &logical_schema,
                    &unsupported_native_schema,
                    &[2],
                );
                assert_eq!(
                    statistics.column(2),
                    Some(&PhysicalColumnStatistics::default())
                );
            }
        }

        #[test]
        fn requires_every_data_page_to_be_dictionary_encoded() {
            let schema = schema_descriptor();
            let logical_schema =
                Schema::new(vec![Field::new("value", DataType::Utf8View, true)]);
            let metadata = make_metadata(vec![
                row_group(&schema, Some(Encoding::RLE_DICTIONARY), Some(160)),
                row_group(&schema, Some(Encoding::PLAIN_DICTIONARY), Some(240)),
            ]);

            assert_eq!(
                physical_file_statistics(&metadata, &logical_schema),
                PhysicalFileStatistics {
                    num_rows: Some(20),
                    column_statistics: vec![(
                        0,
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound: Some(20),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(16),
                            min_row_group_value_bytes_per_encoded_byte: Some(8),
                        }
                    )],
                }
            );

            let metadata = make_metadata(vec![
                row_group(&schema, Some(Encoding::RLE_DICTIONARY), Some(160)),
                row_group(&schema, Some(Encoding::PLAIN), Some(240)),
            ]);
            assert!(
                physical_file_statistics(&metadata, &logical_schema)
                    .column(0)
                    .unwrap()
                    .dictionary_distinct_count_upper_bound
                    .is_none()
            );

            let metadata = make_metadata(vec![row_group_with_encodings(
                &schema,
                true,
                &[Encoding::RLE_DICTIONARY, Encoding::PLAIN],
                Some(160),
            )]);
            assert!(
                physical_file_statistics(&metadata, &logical_schema)
                    .column(0)
                    .unwrap()
                    .dictionary_distinct_count_upper_bound
                    .is_none()
            );
        }

        #[test]
        fn sums_disjoint_row_group_dictionary_ndv() {
            let schema = schema_descriptor();
            let logical_schema =
                Schema::new(vec![Field::new("value", DataType::Utf8View, true)]);
            let metadata = make_metadata(vec![
                dictionary_row_group_with_ndv(&schema, 100, 10),
                dictionary_row_group_with_ndv(&schema, 100, 20),
            ]);

            assert_eq!(
                physical_file_statistics(&metadata, &logical_schema)
                    .column(0)
                    .unwrap()
                    .dictionary_distinct_count_upper_bound,
                Some(30)
            );
        }

        #[test]
        fn keeps_the_least_profitable_row_group() {
            let schema = schema_descriptor();
            let logical_schema =
                Schema::new(vec![Field::new("value", DataType::Utf8View, true)]);
            let metadata = make_metadata(vec![
                row_group(&schema, Some(Encoding::RLE_DICTIONARY), Some(240)),
                row_group(&schema, Some(Encoding::RLE_DICTIONARY), Some(30)),
            ]);

            let statistics = physical_file_statistics(&metadata, &logical_schema);
            let column = statistics.column(0).unwrap();
            assert_eq!(column.min_row_group_value_bytes_per_row, Some(3));
            assert_eq!(column.min_row_group_value_bytes_per_encoded_byte, Some(1));
        }

        #[test]
        fn missing_footer_fields_fail_closed() {
            let schema = schema_descriptor();
            let logical_schema =
                Schema::new(vec![Field::new("value", DataType::Utf8View, true)]);
            let metadata = make_metadata(vec![row_group(&schema, None, None)]);
            let statistics = physical_file_statistics(&metadata, &logical_schema);

            assert_eq!(
                statistics.column_statistics,
                vec![(
                    0,
                    PhysicalColumnStatistics {
                        dictionary_distinct_count_upper_bound: None,
                        native_dictionary_value_type: Some(DataType::Utf8),
                        min_row_group_value_bytes_per_row: None,
                        min_row_group_value_bytes_per_encoded_byte: None,
                    }
                )]
            );

            for row_group in [
                row_group_with_dictionary_metadata(&schema, true, None, Some(160)),
                row_group_with_dictionary_metadata(
                    &schema,
                    false,
                    Some(Encoding::RLE_DICTIONARY),
                    Some(160),
                ),
            ] {
                let metadata = make_metadata(vec![row_group]);
                assert!(
                    physical_file_statistics(&metadata, &logical_schema)
                        .column(0)
                        .unwrap()
                        .dictionary_distinct_count_upper_bound
                        .is_none()
                );
            }
        }
    }

    #[test]
    fn test_lex_ordering_to_sorting_columns_uses_leaf_index() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "st",
                DataType::Struct(Fields::from(vec![
                    Field::new("x", DataType::Int32, true),
                    Field::new("y", DataType::Int32, true),
                ])),
                true,
            ),
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);

        // The struct takes leaves 0 and 1, so `b` is leaf 3, not field 2
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("b", 2)),
            SortOptions::default(),
        )])
        .unwrap();
        let sorting_columns =
            lex_ordering_to_sorting_columns(&ordering, &schema, &schema)?;
        assert_eq!(
            sorting_columns,
            vec![SortingColumn {
                column_idx: 3,
                descending: false,
                nulls_first: true,
            }]
        );

        // A nested column can't be a Parquet sorting column
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("st", 0)),
            SortOptions::default(),
        )])
        .unwrap();
        assert!(lex_ordering_to_sorting_columns(&ordering, &schema, &schema).is_err());

        Ok(())
    }

    #[test]
    fn test_has_any_exact_match() {
        // Case 1: Mixed exact and inexact matches
        {
            let computed_min = ScalarValue::Int32(Some(0));
            let row_group_mins =
                Arc::new(Int32Array::from(vec![0, 1, 0, 3, 0, 5])) as ArrayRef;
            let exactness =
                BooleanArray::from(vec![true, false, false, false, false, false]);

            let result = has_any_exact_match(&computed_min, &row_group_mins, &exactness);
            assert_eq!(result, Some(true));
        }
        // Case 2: All inexact matches
        {
            let computed_min = ScalarValue::Int32(Some(0));
            let row_group_mins =
                Arc::new(Int32Array::from(vec![0, 1, 0, 3, 0, 5])) as ArrayRef;
            let exactness =
                BooleanArray::from(vec![false, false, false, false, false, false]);

            let result = has_any_exact_match(&computed_min, &row_group_mins, &exactness);
            assert_eq!(result, Some(false));
        }
        // Case 3: All exact matches
        {
            let computed_max = ScalarValue::Int32(Some(5));
            let row_group_maxes =
                Arc::new(Int32Array::from(vec![1, 5, 3, 5, 2, 5])) as ArrayRef;
            let exactness =
                BooleanArray::from(vec![false, true, true, true, false, true]);

            let result = has_any_exact_match(&computed_max, &row_group_maxes, &exactness);
            assert_eq!(result, Some(true));
        }
        // Case 4: All maxes are null values
        {
            let computed_max = ScalarValue::Int32(None);
            let row_group_maxes =
                Arc::new(Int32Array::from(vec![None, None, None, None])) as ArrayRef;
            let exactness = BooleanArray::from(vec![None, Some(true), None, Some(false)]);

            let result = has_any_exact_match(&computed_max, &row_group_maxes, &exactness);
            assert_eq!(result, Some(false));
        }
    }

    #[test]
    fn test_summarize_exactness() {
        assert_eq!(
            summarize_exactness([Some(true), Some(true)]),
            ExactnessSummary::AllExact
        );
        assert_eq!(
            summarize_exactness([Some(false), None]),
            ExactnessSummary::NoneExact
        );
        assert_eq!(
            summarize_exactness([Some(true), Some(false)]),
            ExactnessSummary::Mixed
        );
        assert_eq!(
            summarize_exactness([Some(true), None]),
            ExactnessSummary::Mixed
        );
        assert_eq!(
            summarize_exactness(std::iter::empty()),
            ExactnessSummary::NoneExact
        );
    }

    mod statistics_tests {
        use super::*;
        use arrow::datatypes::Field;
        use parquet::basic::Type as PhysicalType;
        use parquet::file::metadata::ColumnChunkMetaData;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::file::statistics::Statistics as ParquetStatistics;
        use parquet::schema::types::Type as SchemaType;
        use std::fs::File;
        use std::path::PathBuf;

        fn create_schema_descr(num_columns: usize) -> Arc<SchemaDescriptor> {
            let fields: Vec<Arc<SchemaType>> = (0..num_columns)
                .map(|i| {
                    Arc::new(
                        SchemaType::primitive_type_builder(
                            &format!("col_{i}"),
                            PhysicalType::INT32,
                        )
                        .build()
                        .unwrap(),
                    )
                })
                .collect();

            let schema = SchemaType::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap();

            Arc::new(SchemaDescriptor::new(Arc::new(schema)))
        }

        fn create_arrow_schema(num_columns: usize) -> SchemaRef {
            let fields: Vec<Field> = (0..num_columns)
                .map(|i| Field::new(format!("col_{i}"), DataType::Int32, true))
                .collect();
            Arc::new(Schema::new(fields))
        }

        fn create_row_group_with_stats(
            schema_descr: &Arc<SchemaDescriptor>,
            column_stats: Vec<Option<ParquetStatistics>>,
            num_rows: i64,
        ) -> RowGroupMetaData {
            create_row_group_with_stats_and_dictionary_page(
                schema_descr,
                column_stats,
                num_rows,
                None,
            )
        }

        fn create_row_group_with_stats_and_dictionary_page(
            schema_descr: &Arc<SchemaDescriptor>,
            column_stats: Vec<Option<ParquetStatistics>>,
            num_rows: i64,
            dictionary_page_offset: Option<i64>,
        ) -> RowGroupMetaData {
            let columns: Vec<ColumnChunkMetaData> = column_stats
                .into_iter()
                .enumerate()
                .map(|(i, stats)| {
                    let mut builder =
                        ColumnChunkMetaData::builder(schema_descr.column(i));
                    if let Some(s) = stats {
                        builder = builder.set_statistics(s);
                    }
                    if dictionary_page_offset.is_some() {
                        builder = builder.set_page_encoding_stats_mask(
                            parquet::basic::EncodingMask::new_from_encodings(
                                [Encoding::RLE_DICTIONARY].iter(),
                            ),
                        );
                    }
                    builder
                        .set_num_values(num_rows)
                        .set_dictionary_page_offset(dictionary_page_offset)
                        .build()
                        .unwrap()
                })
                .collect();

            RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(num_rows)
                .set_total_byte_size(1000)
                .set_column_metadata(columns)
                .build()
                .unwrap()
        }

        fn create_parquet_metadata(
            schema_descr: Arc<SchemaDescriptor>,
            row_groups: Vec<RowGroupMetaData>,
        ) -> ParquetMetaData {
            use parquet::file::metadata::FileMetaData;

            let num_rows: i64 = row_groups.iter().map(|rg| rg.num_rows()).sum();
            let file_meta = FileMetaData::new(
                1,            // version
                num_rows,     // num_rows
                None,         // created_by
                None,         // key_value_metadata
                schema_descr, // schema_descr
                None,         // column_orders
            );

            ParquetMetaData::new(file_meta, row_groups)
        }

        #[test]
        fn dictionary_promotion_uses_non_null_count_for_missing_ndv() {
            let schema_descr = create_schema_descr(1);
            let row_groups = vec![
                create_row_group_with_stats_and_dictionary_page(
                    &schema_descr,
                    vec![Some(ParquetStatistics::int32(
                        Some(1),
                        Some(2),
                        Some(2),
                        Some(0),
                        false,
                    ))],
                    2,
                    Some(0),
                ),
                create_row_group_with_stats_and_dictionary_page(
                    &schema_descr,
                    vec![Some(ParquetStatistics::int32(
                        None,
                        None,
                        None,
                        Some(2),
                        false,
                    ))],
                    2,
                    Some(0),
                ),
            ];
            let metadata = create_parquet_metadata(Arc::clone(&schema_descr), row_groups);

            assert_eq!(
                dictionary_promotion_candidates(&metadata, &schema_descr, Some(2)),
                HashSet::from(["col_0".to_string()])
            );
        }

        #[test]
        fn test_statistics_preserve_missing_null_counts() {
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);
            for (null_counts, expected) in [
                (vec![None], Precision::Absent),
                (vec![Some(0), None], Precision::Inexact(0)),
                (vec![Some(2), None], Precision::Inexact(2)),
                (vec![Some(0), Some(0)], Precision::Exact(0)),
            ] {
                let row_groups = null_counts
                    .into_iter()
                    .map(|null_count| {
                        create_row_group_with_stats(
                            &schema_descr,
                            vec![Some(ParquetStatistics::int32(
                                Some(1),
                                Some(10),
                                None,
                                null_count,
                                false,
                            ))],
                            10,
                        )
                    })
                    .collect();
                let metadata =
                    create_parquet_metadata(Arc::clone(&schema_descr), row_groups);
                let statistics = DFParquetMetadata::statistics_from_parquet_metadata(
                    &metadata,
                    &arrow_schema,
                )
                .unwrap();
                assert_eq!(statistics.column_statistics[0].null_count, expected);
            }
        }

        #[test]
        fn test_missing_null_counts_are_zero_by_writer() {
            for (created_by, expected) in [
                (Some("parquet-rs version 53.0.0"), true),
                (Some("parquet-rs version 52.2.0"), true),
                (Some("parquet-rs version 53.0.0-SNAPSHOT"), true),
                (Some("parquet-rs version 53.1.0"), false),
                (Some("parquet-rs version 54.0.0"), false),
                (Some("datafusion version 42.0.0"), true),
                (Some("datafusion version 42.1.0"), false),
                (Some("datafusion version 56.0.0"), false),
                (Some("parquet-mr version 1.13.1 (build abc)"), false),
                (Some("parquet-cpp-arrow version 53.0.0"), false),
                (Some("impala version 4.0.0"), false),
                (Some("parquet-rs 53.0.0"), false),
                (Some("parquet-rs version unknown"), false),
                (Some("parquet-rs version 53"), false),
                (Some("custom writer"), false),
                (Some(""), false),
                (None, false),
            ] {
                let file_metadata = FileMetaData::new(
                    1,
                    0,
                    created_by.map(str::to_owned),
                    None,
                    create_schema_descr(1),
                    None,
                );
                assert_eq!(
                    missing_null_counts_are_zero(&file_metadata),
                    expected,
                    "created_by: {created_by:?}"
                );
            }
        }

        #[test]
        fn test_summarize_null_counts() {
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(2);
            let stats_with_count =
                ParquetStatistics::int32(Some(1), Some(10), None, Some(2), false);
            let stats_without_count =
                ParquetStatistics::int32(Some(1), Some(10), None, None, false);

            let row_groups = vec![
                create_row_group_with_stats(
                    &schema_descr,
                    vec![Some(stats_with_count)],
                    10,
                ),
                create_row_group_with_stats(
                    &schema_descr,
                    vec![Some(stats_without_count.clone())],
                    10,
                ),
                create_row_group_with_stats(&schema_descr, vec![None], 10),
            ];
            let stats_converter =
                StatisticsConverter::try_new("col_0", &arrow_schema, &schema_descr)
                    .unwrap();
            let missing_column_converter =
                StatisticsConverter::try_new("col_1", &arrow_schema, &schema_descr)
                    .unwrap();

            assert_eq!(
                summarize_null_counts(&stats_converter, &row_groups).unwrap(),
                Precision::Inexact(2)
            );
            assert_eq!(
                summarize_null_counts(&missing_column_converter, &row_groups).unwrap(),
                Precision::Absent
            );
            assert_eq!(
                summarize_null_counts(&stats_converter, &[]).unwrap(),
                Precision::Exact(0)
            );
            assert_eq!(
                summarize_null_counts(&missing_column_converter, &[]).unwrap(),
                Precision::Exact(0)
            );

            let missing_counts_unknown_converter =
                StatisticsConverter::try_new("col_0", &arrow_schema, &schema_descr)
                    .unwrap()
                    .with_missing_null_counts_as_zero(false);
            assert_eq!(
                summarize_null_counts(&missing_counts_unknown_converter, &row_groups)
                    .unwrap(),
                Precision::Inexact(2)
            );

            let row_groups_without_count = vec![
                create_row_group_with_stats(
                    &schema_descr,
                    vec![Some(stats_without_count.clone())],
                    10,
                ),
                create_row_group_with_stats(
                    &schema_descr,
                    vec![Some(stats_without_count)],
                    10,
                ),
            ];
            assert_eq!(
                summarize_null_counts(&stats_converter, &row_groups_without_count)
                    .unwrap(),
                Precision::Exact(0)
            );

            let missing_counts_unknown_converter =
                stats_converter.with_missing_null_counts_as_zero(false);
            assert_eq!(
                summarize_null_counts(
                    &missing_counts_unknown_converter,
                    &row_groups_without_count,
                )
                .unwrap(),
                Precision::Absent
            );
        }

        #[test]
        fn test_distinct_count_single_row_group_with_ndv() {
            // Single row group with distinct count should return Inexact
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);

            // Create statistics with distinct_count = 42
            let stats = ParquetStatistics::int32(
                Some(1),   // min
                Some(100), // max
                Some(42),  // distinct_count
                Some(0),   // null_count
                false,     // is_deprecated
            );

            let row_group =
                create_row_group_with_stats(&schema_descr, vec![Some(stats)], 1000);
            let metadata = create_parquet_metadata(schema_descr, vec![row_group]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Inexact(42)
            );
        }

        #[test]
        fn test_distinct_count_multiple_row_groups_with_ndv() {
            // Multiple row groups with distinct counts should return Inexact (sum)
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);

            // Row group 1: distinct_count = 10
            let stats1 = ParquetStatistics::int32(
                Some(1),
                Some(50),
                Some(10), // distinct_count
                Some(0),
                false,
            );

            // Row group 2: distinct_count = 20
            let stats2 = ParquetStatistics::int32(
                Some(51),
                Some(100),
                Some(20), // distinct_count
                Some(0),
                false,
            );

            let row_group1 =
                create_row_group_with_stats(&schema_descr, vec![Some(stats1)], 500);
            let row_group2 =
                create_row_group_with_stats(&schema_descr, vec![Some(stats2)], 500);
            let metadata =
                create_parquet_metadata(schema_descr, vec![row_group1, row_group2]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            // Max of distinct counts (lower bound since we can't accurately merge NDV)
            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Inexact(20)
            );
        }

        #[test]
        fn test_distinct_count_no_ndv_available() {
            // No distinct count in statistics should return Absent
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);

            // Create statistics without distinct_count (None)
            let stats = ParquetStatistics::int32(
                Some(1),
                Some(100),
                None, // no distinct_count
                Some(0),
                false,
            );

            let row_group =
                create_row_group_with_stats(&schema_descr, vec![Some(stats)], 1000);
            let metadata = create_parquet_metadata(schema_descr, vec![row_group]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Absent
            );
        }

        #[test]
        fn test_distinct_count_partial_ndv_below_threshold() {
            // 1 of 2 row groups has NDV (50% < 75% threshold) -> Absent
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);

            let stats1 =
                ParquetStatistics::int32(Some(1), Some(50), Some(15), Some(0), false);
            let stats2 =
                ParquetStatistics::int32(Some(51), Some(100), None, Some(0), false);

            let row_group1 =
                create_row_group_with_stats(&schema_descr, vec![Some(stats1)], 500);
            let row_group2 =
                create_row_group_with_stats(&schema_descr, vec![Some(stats2)], 500);
            let metadata =
                create_parquet_metadata(schema_descr, vec![row_group1, row_group2]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Absent
            );
        }

        #[test]
        fn test_distinct_count_partial_ndv_above_threshold() {
            // 3 of 4 row groups have NDV (75% >= 75% threshold) -> Inexact
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);

            let stats_with = |ndv| {
                ParquetStatistics::int32(Some(1), Some(100), Some(ndv), Some(0), false)
            };
            let stats_without =
                ParquetStatistics::int32(Some(1), Some(100), None, Some(0), false);

            let rg1 = create_row_group_with_stats(
                &schema_descr,
                vec![Some(stats_with(10))],
                250,
            );
            let rg2 = create_row_group_with_stats(
                &schema_descr,
                vec![Some(stats_with(20))],
                250,
            );
            let rg3 = create_row_group_with_stats(
                &schema_descr,
                vec![Some(stats_with(15))],
                250,
            );
            let rg4 = create_row_group_with_stats(
                &schema_descr,
                vec![Some(stats_without)],
                250,
            );
            let metadata =
                create_parquet_metadata(schema_descr, vec![rg1, rg2, rg3, rg4]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Inexact(20)
            );
        }

        #[test]
        fn test_distinct_count_multiple_columns() {
            // Test with multiple columns, each with different NDV
            let schema_descr = create_schema_descr(3);
            let arrow_schema = create_arrow_schema(3);

            // col_0: distinct_count = 5
            let stats0 =
                ParquetStatistics::int32(Some(1), Some(10), Some(5), Some(0), false);
            // col_1: no distinct_count
            let stats1 =
                ParquetStatistics::int32(Some(1), Some(100), None, Some(0), false);
            // col_2: distinct_count = 100
            let stats2 =
                ParquetStatistics::int32(Some(1), Some(1000), Some(100), Some(0), false);

            let row_group = create_row_group_with_stats(
                &schema_descr,
                vec![Some(stats0), Some(stats1), Some(stats2)],
                1000,
            );
            let metadata = create_parquet_metadata(schema_descr, vec![row_group]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Inexact(5)
            );
            assert_eq!(
                result.column_statistics[1].distinct_count,
                Precision::Absent
            );
            assert_eq!(
                result.column_statistics[2].distinct_count,
                Precision::Inexact(100)
            );
        }

        #[test]
        fn test_min_max_require_complete_row_group_bounds() {
            let known =
                || ParquetStatistics::int32(Some(1), Some(3), None, Some(0), false);
            let exact = |v| Precision::Exact(ScalarValue::Int32(Some(v)));
            let cases = [
                (None, 3, Precision::Absent, Precision::Absent),
                (
                    Some(ParquetStatistics::int32(
                        None,
                        Some(6),
                        None,
                        Some(0),
                        false,
                    )),
                    3,
                    Precision::Absent,
                    exact(6),
                ),
                (
                    Some(ParquetStatistics::int32(
                        Some(4),
                        None,
                        None,
                        Some(0),
                        false,
                    )),
                    3,
                    exact(1),
                    Precision::Absent,
                ),
                (
                    Some(ParquetStatistics::int32(None, None, None, None, false)),
                    3,
                    Precision::Absent,
                    Precision::Absent,
                ),
                (
                    Some(ParquetStatistics::int32(None, None, None, Some(2), false)),
                    3,
                    Precision::Absent,
                    Precision::Absent,
                ),
                // Empty and proven all-NULL row groups do not contribute extrema.
                (None, 0, exact(1), exact(3)),
                (
                    Some(ParquetStatistics::int32(None, None, None, Some(3), false)),
                    3,
                    exact(1),
                    exact(3),
                ),
                (
                    Some(ParquetStatistics::int32(
                        Some(4),
                        Some(6),
                        None,
                        Some(0),
                        false,
                    )),
                    3,
                    exact(1),
                    exact(6),
                ),
            ];
            for (other, rows, expected_min, expected_max) in cases {
                for reverse in [false, true] {
                    let schema_descr = create_schema_descr(1);
                    let arrow_schema = create_arrow_schema(1);
                    let mut groups = vec![
                        create_row_group_with_stats(
                            &schema_descr,
                            vec![Some(known())],
                            3,
                        ),
                        create_row_group_with_stats(
                            &schema_descr,
                            vec![other.clone()],
                            rows,
                        ),
                    ];
                    if reverse {
                        groups.reverse();
                    }
                    let metadata = create_parquet_metadata(schema_descr, groups);
                    let stats = DFParquetMetadata::statistics_from_parquet_metadata(
                        &metadata,
                        &arrow_schema,
                    )
                    .unwrap();
                    assert_eq!(
                        stats.column_statistics[0].min_value, expected_min,
                        "other={other:?}, rows={rows}, reverse={reverse}"
                    );
                    assert_eq!(
                        stats.column_statistics[0].max_value, expected_max,
                        "other={other:?}, rows={rows}, reverse={reverse}"
                    );
                    assert_eq!(stats.num_rows, Precision::Exact((3 + rows) as usize));
                }
            }
        }

        #[test]
        fn test_distinct_count_no_statistics_at_all() {
            // No statistics in row group should return Absent for all stats
            let schema_descr = create_schema_descr(1);
            let arrow_schema = create_arrow_schema(1);

            // Create row group without any statistics
            let row_group = create_row_group_with_stats(&schema_descr, vec![None], 1000);
            let metadata = create_parquet_metadata(schema_descr, vec![row_group]);

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                &metadata,
                &arrow_schema,
            )
            .unwrap();

            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Absent
            );
        }

        /// Integration test that reads a real Parquet file with distinct_count statistics.
        /// The test file was created with DuckDB and has known NDV values:
        /// - id: NULL (high cardinality, not tracked)
        /// - category: 10 distinct values
        /// - name: 5 distinct values
        #[test]
        fn test_distinct_count_from_real_parquet_file() {
            // Path to test file created by DuckDB with distinct_count statistics
            let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("src/test_data/ndv_test.parquet");

            let file = File::open(&path).expect("Failed to open test parquet file");
            let reader =
                SerializedFileReader::new(file).expect("Failed to create reader");
            let parquet_metadata = reader.metadata();

            // Derive Arrow schema from parquet file metadata
            let arrow_schema = Arc::new(
                parquet_to_arrow_schema(
                    parquet_metadata.file_metadata().schema_descr(),
                    None,
                )
                .expect("Failed to convert schema"),
            );

            let result = DFParquetMetadata::statistics_from_parquet_metadata(
                parquet_metadata,
                &arrow_schema,
            )
            .expect("Failed to extract statistics");

            // id: no distinct_count (high cardinality)
            assert_eq!(
                result.column_statistics[0].distinct_count,
                Precision::Absent,
                "id column should have Absent distinct_count"
            );

            // category: 10 distinct values
            assert_eq!(
                result.column_statistics[1].distinct_count,
                Precision::Inexact(10),
                "category column should have Inexact(10) distinct_count"
            );

            // name: 5 distinct values
            assert_eq!(
                result.column_statistics[2].distinct_count,
                Precision::Inexact(5),
                "name column should have Inexact(5) distinct_count"
            );
        }
    }
}
