// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ParquetMorselizer`] state machines for opening Parquet files

mod early_stop;
#[cfg(feature = "parquet_encryption")]
mod encryption;

use self::early_stop::EarlyStoppingStream;
#[cfg(feature = "parquet_encryption")]
use self::encryption::EncryptionContext;
use crate::access_plan::PreparedAccessPlan;
use crate::bloom_filter::BloomFilterStatistics;
use crate::decoder_projection::DecoderProjection;
use crate::metrics::{
    ByteProgress, ReadAheadMetrics, RowFilterSkippedFullyMatchedMetric,
};
use crate::page_filter::PagePruningAccessPlanFilter;
use crate::push_decoder::{
    DecoderBuilderConfig, InitialDecoderState, PushDecoderStreamState, ReadAhead,
    ReadAheadMemory, ReaderFactory, RgPlanEntry, RowFilterContext, RowGroupPruner,
    RowGroupReverser,
};
use crate::row_group_filter::{RowGroupAccessPlanFilter, row_group_in_range};
use crate::{
    Int96Coercer, ParquetAccessPlan, ParquetFileMetrics, ParquetFileReaderFactory,
    ParquetRowSelection, ParquetVirtualColumn, RowGroupAccess,
    schema_coercion::apply_file_schema_type_coercions_with_rle,
};
use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use datafusion_datasource::morsel::{Morsel, MorselPlan, MorselPlanner, Morselizer};
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr_adapter::rewrite::rewrite_input_file_name_in_projection;
use datafusion_physical_expr_adapter::{
    replace_columns_with_literals, replace_columns_with_literals_keeping_metadata,
};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::mem;
use std::sync::Arc;

use arrow::datatypes::{FieldRef, Schema, SchemaRef, TimeUnit};
#[cfg(feature = "parquet_encryption")]
use datafusion_common::encryption::FileDecryptionProperties;
use datafusion_common::parquet_config::RowGroupRangeAssignment;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    ColumnStatistics, HashSet, Result, ScalarValue, Statistics, exec_err, internal_err,
};
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_physical_expr::expressions::{Column, DynamicFilterTracking, Literal};
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricCategory,
};
use datafusion_pruning::{FilePruner, PruningPredicate, PruningPredicateBuilder};

#[cfg(feature = "parquet_encryption")]
use datafusion_common::config::EncryptionFactoryOptions;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryPool};
#[cfg(feature = "parquet_encryption")]
use datafusion_execution::parquet_encryption::EncryptionFactory;
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::BoxStream};
use log::debug;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::arrow_reader::metrics::ArrowReaderMetrics;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, MaskRunIter,
};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::parquet_column;
use parquet::arrow::push_decoder::RequestGranularity;
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader, RowGroupMetaData};

/// Morselizer-level state for virtual columns, precomputed once per scan
/// partition so each file skips the validator walks, `null_replacements`
/// rebuild, and one of the `append_fields` allocations.
///
/// Only constructed when the scan actually requests virtual columns;
/// [`ParquetMorselizer`] and [`PreparedParquetOpen`] hold
/// `Option<Arc<VirtualColumnsState>>` so the zero-virtual-column path (the
/// common case) pays nothing.
pub(crate) struct VirtualColumnsState {
    /// Shared list of virtual column fields. Cloned as a `Vec` only at the
    /// arrow-rs `with_virtual_columns` call site, which takes it by value.
    virtual_columns: Arc<Vec<FieldRef>>,
    /// Null-literal substitutions keyed by virtual column name, used to strip
    /// virtual-column references from the projection fed into
    /// `build_projection_read_plan` (which only understands file columns).
    null_replacements: HashMap<String, ScalarValue>,
    /// `logical_file_schema` with the virtual columns appended. Fed into the
    /// per-file expression rewriter so virtual-column references
    /// identity-rewrite instead of being replaced with null literals.
    logical_schema_with_virtual: SchemaRef,
}

impl VirtualColumnsState {
    /// Validate each field carries a supported arrow virtual extension type
    /// and precompute the per-scan derived state.
    fn try_new(
        virtual_columns: Vec<FieldRef>,
        logical_file_schema: &SchemaRef,
    ) -> Result<Self> {
        // Gate which extension types we forward to arrow-rs. Adding a new
        // supported virtual column means adding a `ParquetVirtualColumn`
        // variant — not editing a stringly-typed allowlist here.
        for field in &virtual_columns {
            ParquetVirtualColumn::try_from(field)?;
        }
        let null_replacements = virtual_columns
            .iter()
            .map(|f| ScalarValue::try_from(f.data_type()).map(|v| (f.name().clone(), v)))
            .collect::<Result<HashMap<String, ScalarValue>>>()?;
        let logical_schema_with_virtual =
            append_fields(logical_file_schema, &virtual_columns);
        Ok(Self {
            virtual_columns: Arc::new(virtual_columns),
            null_replacements,
            logical_schema_with_virtual,
        })
    }

    /// Validated virtual column fields, in declaration order.
    pub(crate) fn virtual_columns(&self) -> &[FieldRef] {
        &self.virtual_columns
    }

    /// Null-literal substitutions keyed by virtual column name. Used to strip
    /// virtual-column references from a projection before it is fed into the
    /// parquet `ProjectionMask` (which only understands file columns).
    pub(crate) fn null_replacements(&self) -> &HashMap<String, ScalarValue> {
        &self.null_replacements
    }
}

/// Build the per-scan virtual-column state.
///
/// Two checks run here:
/// - Extension-type allowlist via [`VirtualColumnsState::try_new`]: returns
///   `Err` for unsupported virtual extension types.
/// - Predicate-reference check (when pushdown is enabled): returns `Err` if
///   the predicate references a virtual column. The contract is that callers
///   route filters through
///   [`ParquetSource::try_pushdown_filters`](crate::source::ParquetSource),
///   which classifies virtual-col filters as `PushedDown::No`. Erroring here
///   prevents silent wrong results for callers that bypass that path and set
///   the predicate directly on `ParquetSource`.
///
/// Returns `None` when the scan has no virtual columns, so callers avoid
/// allocating the shared state on the common path.
pub(crate) fn build_virtual_columns_state(
    virtual_columns: &[FieldRef],
    logical_file_schema: &SchemaRef,
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    pushdown_filters: bool,
) -> Result<Option<Arc<VirtualColumnsState>>> {
    if virtual_columns.is_empty() {
        return Ok(None);
    }
    if pushdown_filters && let Some(predicate) = predicate {
        validate_predicate_does_not_reference_virtual_columns(
            predicate,
            virtual_columns,
        )?;
    }
    let state =
        VirtualColumnsState::try_new(virtual_columns.to_vec(), logical_file_schema)?;
    Ok(Some(Arc::new(state)))
}

/// Return `base` unchanged when `extra` is empty; otherwise build a new schema
/// with `extra` appended to `base`'s fields.
pub(crate) fn append_fields(base: &SchemaRef, extra: &[FieldRef]) -> SchemaRef {
    if extra.is_empty() {
        return Arc::clone(base);
    }
    let fields = base
        .fields()
        .iter()
        .cloned()
        .chain(extra.iter().cloned())
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// Reject predicates that reference a virtual column.
///
/// arrow-rs's `RowFilter` evaluates predicates against a `ProjectionMask` that
/// addresses parquet leaves only; virtual columns (e.g. `row_number`) are
/// synthesized by the reader *after* filter evaluation and cannot be referenced
/// inside a row filter. Silently dropping such a predicate would produce wrong
/// results.
fn validate_predicate_does_not_reference_virtual_columns(
    predicate: &Arc<dyn PhysicalExpr>,
    virtual_columns: &[FieldRef],
) -> Result<()> {
    if virtual_columns.is_empty() {
        return Ok(());
    }
    let virtual_names: HashSet<&str> =
        virtual_columns.iter().map(|f| f.name().as_str()).collect();
    let mut offender: Option<String> = None;
    predicate.apply(|node: &Arc<dyn PhysicalExpr>| {
        if let Some(column) = node.downcast_ref::<Column>()
            && virtual_names.contains(column.name())
        {
            offender = Some(column.name().to_string());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if let Some(name) = offender {
        return internal_err!(
            "Predicate references virtual column '{name}'; route via \
             ParquetSource::try_pushdown_filters."
        );
    }
    Ok(())
}

/// Stateless Parquet morselizer implementation.
///
/// Reading a Parquet file is a multi-stage process, with multiple CPU-intensive
/// steps interspersed with I/O steps. The code in this module implements the steps
/// as an explicit state machine -- see [`ParquetOpenState`] for details.
#[derive(Clone)]
pub(super) struct ParquetMorselizer {
    /// Execution partition index
    pub(crate) partition_index: usize,
    /// Projection to apply on top of the table schema (i.e. can reference partition columns).
    pub projection: ProjectionExprs,
    /// Target number of rows in each output RecordBatch
    pub batch_size: usize,
    /// Optional limit on the number of rows to read
    pub(crate) limit: Option<usize>,
    /// If should keep the output rows in order
    pub preserve_order: bool,
    /// Optional predicate to apply during the scan
    pub predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Table schema, including partition columns.
    pub table_schema: TableSchema,
    /// Optional hint for how large the initial request to read parquet metadata
    /// should be
    pub metadata_size_hint: Option<usize>,
    /// Metrics for reporting
    pub metrics: ExecutionPlanMetricsSet,
    /// Factory for instantiating parquet reader
    pub parquet_file_reader_factory: Arc<dyn ParquetFileReaderFactory>,
    pub schema_provider: Option<Arc<dyn crate::ParquetFileSchemaProvider>>,
    /// Should the filters be evaluated during the parquet scan using
    /// [`DatafusionArrowPredicate`](crate::row_filter::DatafusionArrowPredicate)?
    pub pushdown_filters: bool,
    /// Should the filters be reordered to optimize the scan?
    pub reorder_filters: bool,
    /// Should we force the reader to use RowSelections for filtering
    pub force_filter_selections: bool,
    /// Should the page index be read from parquet files, if present, to skip
    /// data pages
    pub enable_page_index: bool,
    /// Should the bloom filter be read from parquet, if present, to skip row
    /// groups
    pub enable_bloom_filter: bool,
    /// Should row group pruning be applied
    pub enable_row_group_stats_pruning: bool,
    /// Coerce INT96 timestamps to specific TimeUnit
    pub coerce_int96: Option<TimeUnit>,
    /// Optional timezone applied to INT96-coerced timestamps. When `Some`, the
    /// coerced column type becomes `Timestamp(<coerce_int96>, Some(<tz>))`.
    /// No effect when `coerce_int96` is `None`.
    pub coerce_int96_tz: Option<Arc<str>>,
    /// Optional parquet FileDecryptionProperties
    #[cfg(feature = "parquet_encryption")]
    pub file_decryption_properties: Option<Arc<FileDecryptionProperties>>,
    /// Rewrite expressions in the context of the file schema
    pub(crate) expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    /// Optional factory to create file decryption properties dynamically
    #[cfg(feature = "parquet_encryption")]
    pub encryption_factory:
        Option<(Arc<dyn EncryptionFactory>, EncryptionFactoryOptions)>,
    /// Maximum size of the predicate cache, in bytes. If none, uses
    /// the arrow-rs default.
    pub max_predicate_cache_size: Option<usize>,
    /// Maximum `IN (...)` list size eligible for statistics pruning. Longer
    /// lists skip container-level pruning. Sourced from
    /// `datafusion.execution.parquet.max_in_list_size`.
    pub max_in_list_size: usize,
    /// Whether to ask arrow-rs to read promoted dictionary columns directly.
    pub enable_rle_to_dictionary: bool,
    /// How row groups are assigned to the byte ranges of a split file. Sourced
    /// from `datafusion.execution.parquet.row_group_range_assignment`.
    pub row_group_range_assignment: RowGroupRangeAssignment,
    /// Read-ahead window in bytes. If set, decode a batch at a time. Sourced
    /// from `datafusion.execution.parquet.read_ahead_bytes`.
    pub read_ahead_bytes: Option<u64>,
    /// Whether to read row groups in reverse order
    pub reverse_row_groups: bool,
    /// Whether to also reverse the rows of each row group, making a reversed
    /// scan exactly ordered. Buffers one decoded row group at a time.
    pub reverse_rows: bool,
    /// Pool charged for the row group a `reverse_rows` scan buffers, and for
    /// read-ahead buffers.
    pub memory_pool: Option<Arc<dyn MemoryPool>>,
    /// Optional sort order used to reorder row groups by their min/max statistics.
    pub sort_order_for_reorder: Option<LexOrdering>,
    /// Per-scan virtual-column state (validation already performed). `None`
    /// when no virtual columns are requested — the common path.
    pub(crate) virtual_state: Option<Arc<VirtualColumnsState>>,
}

impl fmt::Debug for ParquetMorselizer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetMorselizer")
            .field("partition_index", &self.partition_index)
            .field("preserve_order", &self.preserve_order)
            .field("enable_page_index", &self.enable_page_index)
            .field("enable_bloom_filter", &self.enable_bloom_filter)
            .finish()
    }
}

impl Morselizer for ParquetMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        Ok(Box::new(ParquetMorselPlanner::try_new(self, file)?))
    }
}

/// States for [`ParquetMorselPlanner`]
///
/// These states correspond to the steps required to read and apply various
/// filter operations.
///
/// States whose names beginning with `Load` represent waiting on IO to resolve
///
/// ```text
///      Start
///        |
///        v
/// [LoadEncryption]?
///        |
///        v
///    PruneFile
///        |
///        v
///   LoadMetadata
///        |
///        v
///  PrepareFilters
///        |
///        v
/// PruneWithStatistics
///        |
///        v
///   LoadPageIndex?   (skipped when all surviving row groups are fully matched)
///        |
///        v
///  LoadBloomFilters
///        |
///        v
///   BuildStream
///        |
///        v
///       Done
/// ```
///
/// Note: `LoadEncryption` is only present when the `parquet_encryption` feature is
/// enabled. All other states are always visited in the order shown above,
/// though any async state may return `Poll::Pending` and then resume later.
enum ParquetOpenState {
    Start {
        prepared: Box<PreparedParquetOpen>,
        #[cfg(feature = "parquet_encryption")]
        encryption_context: Arc<EncryptionContext>,
    },
    /// Loading encryption footers
    #[cfg(feature = "parquet_encryption")]
    LoadEncryption(BoxFuture<'static, Result<Box<PreparedParquetOpen>>>),
    /// Try to prune file using only file-level statistics and partition
    /// values before loading any parquet metadata
    PruneFile(Box<PreparedParquetOpen>),
    /// Loading Parquet metadata (in footer)
    LoadMetadata(BoxFuture<'static, Result<MetadataLoadedParquetOpen>>),
    /// Specialize any filters for the actual file schema (only known after
    /// metadata is loaded)
    PrepareFilters(Box<MetadataLoadedParquetOpen>),
    /// Pruning Row Groups
    PruneWithStatistics(Box<FiltersPreparedParquetOpen>),
    /// Loading [Parquet Page Index](https://parquet.apache.org/docs/file-format/pageindex/)
    LoadPageIndex(BoxFuture<'static, Result<RowGroupsPrunedParquetOpen>>),
    /// Loading bloom filters required for row-group pruning
    LoadBloomFilters(BoxFuture<'static, Result<RowGroupsPrunedParquetOpen>>),
    /// Builds the final reader stream
    ///
    /// TODO: split state as this currently does both I/O and CPU work.
    BuildStream(Box<RowGroupsPrunedParquetOpen>),
    /// Terminal state: the final opened stream is ready to return.
    Ready(BoxStream<'static, Result<RecordBatch>>),
    /// Terminal state: reading complete
    Done,
}

impl fmt::Debug for ParquetOpenState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self {
            ParquetOpenState::Start { .. } => "Start",
            #[cfg(feature = "parquet_encryption")]
            ParquetOpenState::LoadEncryption(_) => "LoadEncryption",
            ParquetOpenState::PruneFile(_) => "PruneFile",
            ParquetOpenState::LoadMetadata(_) => "LoadMetadata",
            ParquetOpenState::PrepareFilters(_) => "PrepareFilters",
            ParquetOpenState::LoadPageIndex(_) => "LoadPageIndex",
            ParquetOpenState::PruneWithStatistics(_) => "PruneWithStatistics",
            ParquetOpenState::LoadBloomFilters(_) => "LoadBloomFilters",
            ParquetOpenState::BuildStream(_) => "BuildStream",
            ParquetOpenState::Ready(_) => "Ready",
            ParquetOpenState::Done => "Done",
        };
        f.write_str(state)
    }
}

struct PreparedParquetOpen {
    partition_index: usize,
    partitioned_file: PartitionedFile,
    /// Tracks how much of this file range the scan has finished with.
    ///
    /// Held here, rather than built when the stream is, so that it covers the
    /// fallible stages of opening a file too: loading metadata, preparing
    /// filters, loading bloom filters. Any of those failing drops this state,
    /// and the guard credits the range on the way out — matching
    /// `files_processed`, which counts a file that failed to open as processed
    /// (see `FileStreamScanState`). Otherwise a scan that skipped over a bad
    /// file could never reach 100%.
    byte_progress: ByteProgress,
    file_range: Option<datafusion_datasource::FileRange>,
    extensions: datafusion_datasource::FileExtensions,
    file_name: String,
    file_metrics: ParquetFileMetrics,
    baseline_metrics: BaselineMetrics,
    file_pruner: Option<FilePruner>,
    metadata_size_hint: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    parquet_file_reader_factory: Arc<dyn ParquetFileReaderFactory>,
    schema_provider: Option<Arc<dyn crate::ParquetFileSchemaProvider>>,
    async_file_reader: Box<dyn AsyncFileReader>,
    batch_size: usize,
    logical_file_schema: SchemaRef,
    physical_file_schema: SchemaRef,
    output_schema: SchemaRef,
    projection: ProjectionExprs,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Per-scan virtual-column state, Arc-cloned from [`ParquetMorselizer`] so
    /// each file shares validated fields, precomputed null replacements, and
    /// the logical-with-virtual schema. `None` when no virtual columns were
    /// requested.
    virtual_state: Option<Arc<VirtualColumnsState>>,
    reorder_predicates: bool,
    pushdown_filters: bool,
    force_filter_selections: bool,
    enable_page_index: bool,
    enable_bloom_filter: bool,
    enable_row_group_stats_pruning: bool,
    /// True when substituting the columns `constant_columns_from_stats`
    /// proved constant for this file is on its own enough to collapse the
    /// predicate to a constant no row can satisfy — see `prune_row_groups`.
    ///
    /// Provisional until `prepare_filters` has the physical file schema: see
    /// `stats_constant_columns_in_predicate`.
    stats_prove_unsatisfiable: bool,
    /// The stats-derived constant columns the predicate actually references,
    /// recorded only when `stats_prove_unsatisfiable` is set.
    ///
    /// Collected file statistics cannot distinguish a column that is
    /// physically absent from the Parquet file from one that is present and
    /// all NULL: `statistics_from_parquet_metadata` documents that a column
    /// in the Arrow schema but not the Parquet schema gets
    /// `Precision::Exact(null)` min/max and an `Exact(num_rows)` null count —
    /// exactly what a present all-NULL column produces. So an absent column
    /// can enter the constants as a NULL and collapse the predicate, which
    /// would prune the very missing-column case this flag exists to leave
    /// alone. `prepare_filters` clears the flag once the physical schema
    /// shows whether these columns are really in the file.
    stats_constant_columns_in_predicate: Vec<String>,
    limit: Option<usize>,
    coerce_int96: Option<TimeUnit>,
    coerce_int96_tz: Option<Arc<str>>,
    expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    predicate_creation_errors: Count,
    max_predicate_cache_size: Option<usize>,
    max_in_list_size: usize,
    enable_rle_to_dictionary: bool,
    row_group_range_assignment: RowGroupRangeAssignment,
    read_ahead_bytes: Option<u64>,
    reverse_row_groups: bool,
    reverse_rows: bool,
    memory_pool: Option<Arc<dyn MemoryPool>>,
    sort_order_for_reorder: Option<LexOrdering>,
    preserve_order: bool,
    #[cfg(feature = "parquet_encryption")]
    file_decryption_properties: Option<Arc<FileDecryptionProperties>>,
}

/// State of [`ParquetOpenState`]
///
/// Result of loading parquet metadata after file-level pruning is complete.
struct MetadataLoadedParquetOpen {
    prepared: PreparedParquetOpen,
    reader_metadata: ArrowReaderMetadata,
    options: ArrowReaderOptions,
}

/// State of [`ParquetOpenState`]
///
/// Pruning Predicate and DataPage pruning information
/// specialized for the files specific schema.
struct FiltersPreparedParquetOpen {
    loaded: MetadataLoadedParquetOpen,
    pruning_predicate: Option<Arc<PruningPredicate>>,
    page_pruning_predicate: Option<Arc<PagePruningAccessPlanFilter>>,
}

/// State of [`ParquetOpenState`]
///
/// Result of CPU-only row-group pruning before optional bloom-filter I/O.
struct RowGroupsPrunedParquetOpen {
    prepared: FiltersPreparedParquetOpen,
    row_groups: RowGroupAccessPlanFilter,
    /// Built lazily for external-selection index checks and reused by the stream.
    decoder_read_plans: Option<DecoderReadPlans>,
}

/// Per-file projection and filter plans shared by index loading and decoding.
struct DecoderReadPlans {
    projection: DecoderProjection,
    row_filter_context: Option<RowFilterContext>,
}

impl DecoderReadPlans {
    fn try_new(
        prepared: &PreparedParquetOpen,
        metadata: &ArrowReaderMetadata,
    ) -> Result<Self> {
        // Build the decoder projection (mask + per-batch transform) in a
        // single call. Encapsulating it behind `DecoderProjection` keeps the
        // opener's orchestration body focused on filter / decoder / stream
        // wiring. The file-column projection excludes virtual columns and
        // respects nested field projections.
        let projection = DecoderProjection::try_new(
            &prepared.projection,
            &prepared.physical_file_schema,
            metadata.parquet_schema(),
            &prepared.output_schema,
            prepared.virtual_state.as_deref(),
        )?;
        let pushdown_predicate = prepared
            .pushdown_filters
            .then_some(prepared.predicate.as_ref())
            .flatten();
        // Precompute the candidate list once per file. Both the initial
        // `RowFilter` and any per-RG rebuilds (via
        // `RowFilterContext::build_row_filter`) reuse it, so tree walks
        // (`reassign_expr_columns`) and column resolution only run once —
        // not once per row group.
        let row_filter_context = pushdown_predicate.and_then(|predicate| {
            RowFilterContext::try_new(
                predicate,
                &prepared.physical_file_schema,
                metadata.metadata(),
                prepared.reorder_predicates,
                prepared.file_metrics.clone(),
                prepared.max_predicate_cache_size,
            )
        });
        Ok(Self {
            projection,
            row_filter_context,
        })
    }

    fn reads_leaf(&self, leaf_idx: usize) -> bool {
        self.projection.projection_mask().leaf_included(leaf_idx)
            || self
                .row_filter_context
                .as_ref()
                .is_some_and(|context| context.reads_leaf(leaf_idx))
    }
}

/// State of [`ParquetOpenState`]
impl ParquetOpenState {
    /// Applies one CPU-only state transition.
    ///
    /// `Load*` states do not transition here and are returned unchanged so the
    /// driver loop can poll their inner futures separately.
    ///
    /// Implements state machine described in [`ParquetOpenState`]
    fn transition(self) -> Result<ParquetOpenState> {
        match self {
            ParquetOpenState::Start {
                prepared,
                #[cfg(feature = "parquet_encryption")]
                encryption_context,
            } => {
                #[cfg(feature = "parquet_encryption")]
                {
                    let mut prepared = *prepared;
                    let future = async move {
                        let file_location =
                            &prepared.partitioned_file.object_meta.location;
                        prepared.file_decryption_properties = encryption_context
                            .get_file_decryption_properties(file_location)
                            .await?;
                        Ok(Box::new(prepared))
                    }
                    .boxed();
                    Ok(ParquetOpenState::LoadEncryption(future))
                }
                #[cfg(not(feature = "parquet_encryption"))]
                {
                    Ok(ParquetOpenState::PruneFile(prepared))
                }
            }
            #[cfg(feature = "parquet_encryption")]
            ParquetOpenState::LoadEncryption(future) => {
                Ok(ParquetOpenState::LoadEncryption(future))
            }
            ParquetOpenState::PruneFile(prepared) => {
                let Some(prepared) = (*prepared).prune_file()? else {
                    return Ok(ParquetOpenState::Done);
                };
                Ok(ParquetOpenState::LoadMetadata(prepared.load().boxed()))
            }
            ParquetOpenState::LoadMetadata(future) => {
                Ok(ParquetOpenState::LoadMetadata(future))
            }
            ParquetOpenState::PrepareFilters(loaded) => {
                let prepared_filters = loaded.prepare_filters()?;
                Ok(ParquetOpenState::PruneWithStatistics(Box::new(
                    prepared_filters,
                )))
            }
            ParquetOpenState::PruneWithStatistics(prepared) => {
                let mut prepared_row_groups = (*prepared).prune_row_groups()?;
                if prepared_row_groups.row_groups.is_fully_pruned() {
                    return Ok(ParquetOpenState::Done);
                }
                // A batch-granular scan fetches pages when an offset index
                // exists, so also load it when a row group is larger than the
                // read-ahead window.
                let loaded = &prepared_row_groups.prepared.loaded;
                let fetches_pages = match loaded.prepared.read_ahead_bytes {
                    Some(window)
                        if loaded.prepared.enable_page_index
                            && !loaded.prepared.reverse_rows =>
                    {
                        let metadata = loaded.reader_metadata.metadata();
                        prepared_row_groups
                            .row_groups
                            .row_group_indexes()
                            .any(|idx| row_group_bytes(metadata.row_group(idx)) > window)
                    }
                    _ => false,
                };
                if fetches_pages || prepared_row_groups.should_load_page_index()? {
                    Ok(ParquetOpenState::LoadPageIndex(
                        prepared_row_groups.load_page_index().boxed(),
                    ))
                } else {
                    if prepared_row_groups
                        .prepared
                        .page_pruning_predicate
                        .is_some()
                        && !prepared_row_groups.row_groups.is_empty()
                    {
                        let prepared = &prepared_row_groups.prepared.loaded.prepared;
                        ParquetFileMetrics::add_page_index_load_skipped(
                            &prepared.metrics,
                            prepared.partition_index,
                            &prepared.file_name,
                            1,
                        );
                    }
                    Ok(ParquetOpenState::LoadBloomFilters(
                        prepared_row_groups.load_bloom_filters().boxed(),
                    ))
                }
            }
            ParquetOpenState::LoadPageIndex(future) => {
                Ok(ParquetOpenState::LoadPageIndex(future))
            }
            ParquetOpenState::LoadBloomFilters(future) => {
                Ok(ParquetOpenState::LoadBloomFilters(future))
            }
            ParquetOpenState::BuildStream(prepared) => {
                Ok(ParquetOpenState::Ready(prepared.build_stream()?))
            }
            ParquetOpenState::Ready(stream) => Ok(ParquetOpenState::Ready(stream)),
            ParquetOpenState::Done => {
                panic!("ParquetOpenFuture polled after completion");
            }
        }
    }
}

/// Implements the Morsel API
struct ParquetStreamMorsel {
    stream: BoxStream<'static, Result<RecordBatch>>,
}

impl ParquetStreamMorsel {
    fn new(stream: BoxStream<'static, Result<RecordBatch>>) -> Self {
        Self { stream }
    }
}

impl fmt::Debug for ParquetStreamMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetStreamMorsel")
            .finish_non_exhaustive()
    }
}

impl Morsel for ParquetStreamMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        self.stream
    }
}

/// Per-file planner that owns the current [`ParquetOpenState`].
struct ParquetMorselPlanner {
    /// Ready to perform CPU-only planning work.
    state: ParquetOpenState,
}

impl fmt::Debug for ParquetMorselPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ParquetMorselPlanner::Ready")
            .field(&self.state)
            .finish()
    }
}

impl ParquetMorselPlanner {
    fn try_new(morselizer: &ParquetMorselizer, file: PartitionedFile) -> Result<Self> {
        let prepared = morselizer.prepare_open_file(file)?;
        #[cfg(feature = "parquet_encryption")]
        let state = ParquetOpenState::Start {
            prepared: Box::new(prepared),
            encryption_context: Arc::new(morselizer.get_encryption_context()),
        };
        #[cfg(not(feature = "parquet_encryption"))]
        let state = ParquetOpenState::Start {
            prepared: Box::new(prepared),
        };
        Ok(Self { state })
    }

    /// Schedule an I/O future that resolves to the next planner to run.
    ///
    /// This helper
    ///
    /// 1. drives one I/O phase to completion
    /// 2. wraps the resulting state in a new [`ParquetMorselPlanner`]
    /// 3. returns a [`MorselPlan`] containing the boxed future for the caller
    ///    to poll
    ///
    fn schedule_io<F>(future: F) -> MorselPlan
    where
        F: Future<Output = Result<ParquetOpenState>> + Send + 'static,
    {
        let io_future = async move {
            let next_state = future.await?;
            Ok(Box::new(ParquetMorselPlanner { state: next_state }) as _)
        };
        MorselPlan::new().with_pending_planner(io_future)
    }
}

impl MorselPlanner for ParquetMorselPlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        if matches!(self.state, ParquetOpenState::Done) {
            return Ok(None);
        }

        let state = self.state.transition()?;

        match state {
            #[cfg(feature = "parquet_encryption")]
            ParquetOpenState::LoadEncryption(future) => {
                Ok(Some(Self::schedule_io(async move {
                    Ok(ParquetOpenState::PruneFile(future.await?))
                })))
            }
            ParquetOpenState::LoadMetadata(future) => {
                Ok(Some(Self::schedule_io(async move {
                    Ok(ParquetOpenState::PrepareFilters(Box::new(future.await?)))
                })))
            }
            ParquetOpenState::LoadPageIndex(future) => {
                Ok(Some(Self::schedule_io(async move {
                    Ok(ParquetOpenState::LoadBloomFilters(
                        future.await?.load_bloom_filters().boxed(),
                    ))
                })))
            }
            ParquetOpenState::LoadBloomFilters(future) => {
                Ok(Some(Self::schedule_io(async move {
                    let pruned = future.await?;
                    if pruned.row_groups.is_fully_pruned() {
                        return Ok(ParquetOpenState::Done);
                    }
                    Ok(ParquetOpenState::BuildStream(Box::new(pruned)))
                })))
            }
            ParquetOpenState::Ready(stream) => {
                let morsels: Vec<Box<dyn Morsel>> =
                    vec![Box::new(ParquetStreamMorsel::new(stream))];
                Ok(Some(MorselPlan::new().with_morsels(morsels)))
            }
            ParquetOpenState::Done => Ok(None),
            cpu_state => Ok(Some(
                MorselPlan::new()
                    .with_planners(vec![Box::new(Self { state: cpu_state })]),
            )),
        }
    }
}

impl ParquetMorselizer {
    /// Perform the CPU-only setup for opening a parquet file.
    fn prepare_open_file(
        &self,
        partitioned_file: PartitionedFile,
    ) -> Result<PreparedParquetOpen> {
        let file_range = partitioned_file.range.clone();
        let extensions = partitioned_file.extensions.clone();
        let file_name = partitioned_file.object_meta.location.to_string();
        let file_metrics =
            ParquetFileMetrics::new(self.partition_index, &file_name, &self.metrics);
        let baseline_metrics = BaselineMetrics::new(&self.metrics, self.partition_index);

        let metadata_size_hint = partitioned_file
            .metadata_size_hint
            .or(self.metadata_size_hint);

        let async_file_reader: Box<dyn AsyncFileReader> =
            self.parquet_file_reader_factory.create_reader(
                self.partition_index,
                partitioned_file.clone(),
                metadata_size_hint,
                &self.metrics,
            )?;

        // Calculate the output schema from the original projection (before literal replacement)
        // so we get correct field names from column references
        let logical_file_schema = Arc::clone(self.table_schema.file_schema());
        let output_schema = Arc::new(
            self.projection
                .project_schema(self.table_schema.table_schema())?,
        );

        // Build a combined map for replacing column references with literal values.
        // This includes:
        // 1. Partition column values from the file path (e.g., region=us-west-2)
        // 2. Constant columns detected from file statistics (where min == max)
        //
        // Although partition columns *are* constant columns, we don't want to rely on
        // statistics for them being populated if we can use the partition values
        // (which are guaranteed to be present).
        //
        // For example, given a partition column `region` and predicate
        // `region IN ('us-east-1', 'eu-central-1')` with file path
        // `/data/region=us-west-2/...`, the predicate is rewritten to
        // `'us-west-2' IN ('us-east-1', 'eu-central-1')` which simplifies to FALSE.
        //
        // While partition column optimization is done during logical planning,
        // there are cases where partition columns may appear in more complex
        // predicates that cannot be simplified until we open the file (such as
        // dynamic predicates).
        let mut literal_columns: HashMap<String, ScalarValue> = self
            .table_schema
            .table_partition_cols()
            .iter()
            .zip(partitioned_file.partition_values.iter())
            .map(|(field, value)| (field.name().clone(), value.clone()))
            .collect();
        // Add constant columns from file statistics.
        // Note that if there are statistics for partition columns there will be overlap,
        // but since we use a HashMap, we'll just overwrite the partition values with the
        // constant values from statistics (which should be the same).
        let stats_constants = constant_columns_from_stats(
            partitioned_file.statistics.as_deref(),
            &logical_file_schema,
        );
        // Whether the statistics substitution *itself* proves the predicate
        // unsatisfiable has to be decided here, before the partition-value
        // and missing-column rewriting below: a predicate can collapse to a
        // constant through either of those too, and only a collapse the
        // file's own statistics produced is proof for `prune_row_groups`.
        // The referenced columns are recorded alongside the flag because this
        // is also too early to know whether they exist in the file at all —
        // `prepare_filters` re-checks them against the physical file schema.
        let stats_referenced: Vec<String> =
            match (&self.predicate, stats_constants.is_empty()) {
                (Some(predicate), false) => collect_columns(predicate)
                    .iter()
                    .filter(|c| stats_constants.contains_key(c.name()))
                    .map(|c| c.name().to_string())
                    .collect(),
                _ => Vec::new(),
            };
        // `stats_referenced` is the cheap short-circuit so the simplifier only
        // runs when a stats-derived constant is actually referenced.
        let stats_prove_unsatisfiable = !stats_referenced.is_empty()
            && self.predicate.as_ref().is_some_and(|p| {
                stats_alone_unsatisfiable(
                    p,
                    &stats_constants,
                    self.table_schema.table_schema(),
                )
            });
        let stats_constant_columns_in_predicate = match stats_prove_unsatisfiable {
            true => stats_referenced,
            false => Vec::new(),
        };
        literal_columns.extend(stats_constants);

        let mut projection = self.projection.clone();
        let mut predicate = self.predicate.clone();
        if !literal_columns.is_empty() {
            // Keep the field metadata of the replaced columns, such as extension types
            let table_schema = self.table_schema.table_schema();
            projection = projection.try_map_exprs(|expr| {
                replace_columns_with_literals_keeping_metadata(
                    Arc::clone(&expr),
                    &literal_columns,
                    table_schema,
                )
            })?;
            predicate = predicate
                .map(|p| {
                    replace_columns_with_literals_keeping_metadata(
                        p,
                        &literal_columns,
                        table_schema,
                    )
                })
                .transpose()?;
        }

        // Replace any `input_file_name()` UDFs in the projection with a literal for this file.
        projection = rewrite_input_file_name_in_projection(projection, &file_name)?;

        let predicate_creation_errors = MetricBuilder::new(&self.metrics)
            .with_category(MetricCategory::Rows)
            .global_counter("num_predicate_creation_errors");

        // `FilePruner::try_new` decides whether a pruner is worthwhile (it needs
        // a statistics struct, and either real column statistics or a dynamic
        // filter that can prune via partition-value folding) and returns `None`
        // otherwise. For a static predicate the pruner's tracker reports no
        // changes, so it runs once and adds no ongoing cost.
        let file_pruner = predicate.as_ref().and_then(|p| {
            FilePruner::try_new(
                Arc::clone(p),
                &logical_file_schema,
                &partitioned_file,
                predicate_creation_errors.clone(),
            )
        });

        let byte_progress = ByteProgress::new(
            partitioned_file.effective_size(),
            ParquetFileMetrics::bytes_processed_counter(
                &self.metrics,
                self.partition_index,
                &file_name,
            ),
        );

        Ok(PreparedParquetOpen {
            partition_index: self.partition_index,
            byte_progress,
            partitioned_file,
            file_range,
            extensions,
            file_name,
            file_metrics,
            baseline_metrics,
            file_pruner,
            metadata_size_hint,
            metrics: self.metrics.clone(),
            parquet_file_reader_factory: Arc::clone(&self.parquet_file_reader_factory),
            schema_provider: self.schema_provider.clone(),
            async_file_reader,
            batch_size: self.batch_size,
            logical_file_schema: Arc::clone(&logical_file_schema),
            physical_file_schema: logical_file_schema,
            output_schema,
            projection,
            predicate,
            virtual_state: self.virtual_state.as_ref().map(Arc::clone),
            reorder_predicates: self.reorder_filters,
            pushdown_filters: self.pushdown_filters,
            force_filter_selections: self.force_filter_selections,
            enable_page_index: self.enable_page_index,
            enable_bloom_filter: self.enable_bloom_filter,
            enable_row_group_stats_pruning: self.enable_row_group_stats_pruning,
            stats_prove_unsatisfiable,
            stats_constant_columns_in_predicate,
            limit: self.limit,
            coerce_int96: self.coerce_int96,
            coerce_int96_tz: self.coerce_int96_tz.clone(),
            expr_adapter_factory: Arc::clone(&self.expr_adapter_factory),
            predicate_creation_errors,
            max_predicate_cache_size: self.max_predicate_cache_size,
            max_in_list_size: self.max_in_list_size,
            enable_rle_to_dictionary: self.enable_rle_to_dictionary,
            row_group_range_assignment: self.row_group_range_assignment,
            read_ahead_bytes: self.read_ahead_bytes,
            reverse_row_groups: self.reverse_row_groups,
            reverse_rows: self.reverse_rows,
            memory_pool: self.memory_pool.clone(),
            sort_order_for_reorder: self.sort_order_for_reorder.clone(),
            preserve_order: self.preserve_order,
            #[cfg(feature = "parquet_encryption")]
            file_decryption_properties: None,
        })
    }
}

impl PreparedParquetOpen {
    /// Attempt file-level pruning before any metadata is loaded.
    ///
    /// Returns `None` if the file can be skipped completely.
    fn prune_file(mut self) -> Result<Option<Self>> {
        // Prune this file using the file level statistics and partition values.
        // Since dynamic filters may have been updated since planning it is
        // possible that we are able to prune files now that we couldn't prune at
        // planning time. The `FilePruner` (built when the predicate is dynamic or
        // the file carries statistics) also watches any still-active dynamic
        // filter, so the
        // `EarlyStoppingStream` wrapping the scan can re-check after each batch
        // and end the stream early once a tightened filter proves the file can
        // be skipped.
        //
        // File-level statistics may prune the file without loading any row
        // groups or metadata. Partition column predicates are already folded to
        // literals (see `replace_columns_with_literals` above), so a dynamic
        // filter that references only partition columns can prune here too even
        // when the file has no column statistics, e.g.
        // `select * from t order by partition_col limit 10`.
        if let Some(file_pruner) = &mut self.file_pruner
            && file_pruner.should_prune()?
        {
            self.file_metrics
                .files_ranges_pruned_statistics
                .add_pruned(1);
            // Dropping `self` here credits the whole range: the scan is done
            // with every byte of it without having read any.
            return Ok(None);
        }

        self.file_metrics
            .files_ranges_pruned_statistics
            .add_matched(1);
        Ok(Some(self))
    }

    /// Load parquet metadata after file-level pruning is complete.
    async fn load(mut self) -> Result<MetadataLoadedParquetOpen> {
        // Don't load the page index yet. Since it is not stored inline in
        // the footer, loading the page index if it is not needed will do
        // unnecessary I/O. We decide later if it is needed to evaluate the
        // pruning predicates. Thus default to not requesting it from the
        // underlying reader.
        let mut options =
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
        if let Some(schema) = self.partitioned_file.arrow_schema.as_ref() {
            options = options.with_schema(Arc::clone(schema));
        }
        #[cfg(feature = "parquet_encryption")]
        let mut options = options;
        #[cfg(feature = "parquet_encryption")]
        if let Some(fd_val) = &self.file_decryption_properties {
            options = options.with_file_decryption_properties(Arc::clone(fd_val));
        }

        let mut metadata_timer = self.file_metrics.metadata_load_time.timer();
        // Begin by loading the metadata from the underlying reader (note
        // the returned metadata may actually include page indexes as some
        // readers may return page indexes even when not requested -- for
        // example when they are cached)
        let metadata = self.async_file_reader.get_metadata(Some(&options)).await?;
        if self.partitioned_file.arrow_schema.is_none()
            && let Some(provider) = &self.schema_provider
        {
            let schema = provider.schema(metadata.file_metadata().schema_descr())?;
            options = options.with_schema(schema);
        }
        let reader_metadata = ArrowReaderMetadata::try_new(metadata, options.clone())?;
        metadata_timer.stop();
        drop(metadata_timer);

        Ok(MetadataLoadedParquetOpen {
            prepared: self,
            reader_metadata,
            options,
        })
    }
}

impl MetadataLoadedParquetOpen {
    /// Prepare file-schema coercions and pruning predicates once metadata is
    /// loaded.
    fn prepare_filters(self) -> Result<FiltersPreparedParquetOpen> {
        let MetadataLoadedParquetOpen {
            mut prepared,
            mut reader_metadata,
            mut options,
        } = self;

        // Note about schemas: we are actually dealing with **3 different schemas** here:
        // - The table schema as defined by the TableProvider.
        //   This is what the user sees, what they get when they `SELECT * FROM table`, etc.
        // - The logical file schema: this is the table schema minus any hive partition columns and projections.
        //   This is what the physical file schema is coerced to.
        // - The physical file schema: this is the schema that the arrow-rs
        //   parquet reader will actually produce for the file's columns. Any
        //   virtual columns (see [`crate::TableSchema::virtual_columns`]) are
        //   produced separately by the reader and are not part of this schema.
        let mut physical_file_schema = Arc::clone(reader_metadata.schema());

        // The schema loaded from the file may not be the same as the
        // desired schema (for example if we want to instruct the parquet
        // reader to read strings using Utf8View instead). Update if necessary
        let mut metadata_dirty = false;
        if let Some(merged) = apply_file_schema_type_coercions_with_rle(
            &prepared.logical_file_schema,
            &physical_file_schema,
            prepared.enable_rle_to_dictionary,
        ) {
            physical_file_schema = Arc::new(merged);
            options = options.with_schema(Arc::clone(&physical_file_schema));
            metadata_dirty = true;
        }

        if let Some(ref coerce) = prepared.coerce_int96
            && let Some(merged) = Int96Coercer::new(
                reader_metadata.parquet_schema(),
                &physical_file_schema,
                coerce,
            )
            .with_timezone(prepared.coerce_int96_tz.clone())
            .coerce()
        {
            physical_file_schema = Arc::new(merged);
            options = options.with_schema(Arc::clone(&physical_file_schema));
            metadata_dirty = true;
        }

        // Arrow-rs appends virtual columns to the supplied schema internally,
        // so any `with_schema` coercion above must stay limited to file columns.
        if let Some(state) = prepared.virtual_state.as_ref() {
            options = options.with_virtual_columns((*state.virtual_columns).clone())?;
            metadata_dirty = true;
        }

        if metadata_dirty {
            reader_metadata = ArrowReaderMetadata::try_new(
                Arc::clone(reader_metadata.metadata()),
                options.clone(),
            )?;
        }

        // Adapt the projection & filter predicate to the physical file schema.
        // This evaluates missing columns and inserts any necessary casts.
        // After rewriting to the file schema, further simplifications may be possible.
        // For example, if `'a' = col_that_is_missing` becomes `'a' = NULL` that can then be simplified to `FALSE`
        // and we can avoid doing any more work on the file (bloom filters, loading the page index, etc.).
        // Additionally, if any casts were inserted we can move casts from the column to the literal side:
        // `CAST(col AS INT) = 5` can become `col = CAST(5 AS <col type>)`, which can be evaluated statically.
        //
        // When the schemas are identical and there is no predicate, the
        // rewriter is a no-op: column indices already match (partition
        // columns are appended after file columns in the table schema),
        // types are the same, and there are no missing columns. Skip the
        // tree walk entirely in that case.
        let needs_rewrite = prepared.predicate.is_some()
            || prepared.logical_file_schema != physical_file_schema;
        if needs_rewrite {
            // When virtual columns are requested, augment the logical and
            // physical schemas passed to the rewriter/simplifier with those
            // fields. The rewriter identity-rewrites references found in both
            // schemas, keeping virtual-column references as `Column` rather
            // than replacing them with null literals; the simplifier needs
            // them present so it can resolve their data types while walking
            // expression trees. We keep `physical_file_schema` itself as the
            // pure file schema so downstream predicate pushdown, pruning, and
            // row filter construction stay unaffected.
            let (logical_for_rewrite, physical_for_rewrite) =
                if let Some(state) = prepared.virtual_state.as_ref() {
                    (
                        Arc::clone(&state.logical_schema_with_virtual),
                        append_fields(&physical_file_schema, &state.virtual_columns),
                    )
                } else {
                    (
                        Arc::clone(&prepared.logical_file_schema),
                        Arc::clone(&physical_file_schema),
                    )
                };
            let rewriter = prepared.expr_adapter_factory.create(
                Arc::clone(&logical_for_rewrite),
                Arc::clone(&physical_for_rewrite),
            )?;
            let simplifier = PhysicalExprSimplifier::new(&physical_for_rewrite);
            prepared.predicate = prepared
                .predicate
                .map(|p| simplifier.simplify(rewriter.rewrite(p)?))
                .transpose()?;
            prepared.projection = prepared
                .projection
                .try_map_exprs(|p| simplifier.simplify(rewriter.rewrite(p)?))?;
        }
        prepared.physical_file_schema = Arc::clone(&physical_file_schema);

        // The physical schema is only known here, so this is the first point
        // that can tell a stats-derived NULL constant for a column genuinely
        // present in the file from one synthesized for a column the file does
        // not have (see `stats_constant_columns_in_predicate`). Withdraw the
        // proof if any referenced column turns out to be absent: pruning on a
        // synthesized NULL would skip the missing-column case this flag is
        // meant to leave alone, and a custom `PhysicalExprAdapter` may fill a
        // missing column with a non-NULL default, so the skip could drop rows
        // that default would have matched.
        if prepared.stats_prove_unsatisfiable
            && prepared
                .stats_constant_columns_in_predicate
                .iter()
                .any(|name| physical_file_schema.field_with_name(name).is_err())
        {
            prepared.stats_prove_unsatisfiable = false;
        }

        // Build predicates for this specific file
        let pruning_predicate = build_pruning_predicates(
            prepared.predicate.as_ref(),
            &physical_file_schema,
            &prepared.predicate_creation_errors,
            prepared.max_in_list_size,
        );

        // Only build page pruning predicate if page index is enabled
        let page_pruning_predicate = if prepared.enable_page_index {
            prepared.predicate.as_ref().and_then(|predicate| {
                let p = build_page_pruning_predicate(
                    predicate,
                    &physical_file_schema,
                    prepared.max_in_list_size,
                );
                (p.filter_number() > 0).then_some(p)
            })
        } else {
            None
        };

        Ok(FiltersPreparedParquetOpen {
            loaded: MetadataLoadedParquetOpen {
                prepared,
                reader_metadata,
                options,
            },
            pruning_predicate,
            page_pruning_predicate,
        })
    }
}

impl FiltersPreparedParquetOpen {
    /// Prune row groups using file ranges and parquet metadata.
    fn prune_row_groups(self) -> Result<RowGroupsPrunedParquetOpen> {
        let loaded = &self.loaded;
        let prepared = &loaded.prepared;
        let file_metadata = Arc::clone(loaded.reader_metadata.metadata());
        let rg_metadata = file_metadata.row_groups();

        // Determine which row groups to actually read. The idea is to skip
        // as many row groups as possible based on the metadata and query
        let mut row_groups = RowGroupAccessPlanFilter::new(create_initial_plan(
            &prepared.file_name,
            &prepared.extensions,
            rg_metadata,
        )?);

        // If there is a range restricting what parts of the file to read
        if let Some(range) = prepared.file_range.as_ref() {
            row_groups.prune_by_range(
                rg_metadata,
                range,
                prepared.row_group_range_assignment,
            );
        }

        // Substituting the columns file statistics proved constant
        // (`constant_columns_from_stats`) collapsed the predicate to a
        // constant that can never be true (`false`, or NULL — filters treat
        // NULL as false), so the file's own statistics have proven that no
        // row can match: skip every remaining row group, credited to
        // statistics pruning. Without this, the substitution is strictly
        // counterproductive for such files: it *removes* the column
        // references the pruning predicate would need
        // (`build_pruning_predicates` returns `None` for a bare literal), so
        // a file that was previously pruned via its `null_count` statistics
        // is instead scanned in full.
        //
        // The flag is deliberately computed from the statistics substitution
        // alone (see `ParquetMorselizer::prepare`). A predicate can also
        // collapse via the missing-column adapter or partition-value
        // folding, and those paths keep their existing behaviour (files
        // pruned by partition values are `FilePruner`'s job); a mixed
        // predicate that only collapses once one of them has run is not
        // treated as proof here.
        if prepared.enable_row_group_stats_pruning && prepared.stats_prove_unsatisfiable {
            prepared
                .file_metrics
                .row_groups_pruned_statistics
                .add_pruned(row_groups.remaining_row_group_count());
            row_groups.skip_all();
            return Ok(RowGroupsPrunedParquetOpen {
                prepared: self,
                row_groups,
                decoder_read_plans: None,
            });
        }

        // If there is a predicate that can be evaluated against the metadata
        if let Some(predicate) = self.pruning_predicate.as_ref().map(|p| p.as_ref()) {
            if prepared.enable_row_group_stats_pruning {
                row_groups.prune_by_statistics_with_metadata(
                    &prepared.physical_file_schema,
                    &file_metadata,
                    predicate,
                    &prepared.file_metrics,
                );
            } else {
                // Update metrics: statistics unavailable, so all row groups are
                // matched (not pruned)
                prepared
                    .file_metrics
                    .row_groups_pruned_statistics
                    .add_matched(row_groups.remaining_row_group_count());
            }
        } else {
            // Update metrics: no predicate, so all row groups are matched (not pruned)
            // by statistics. Bloom pruning did not run, so its metrics are unchanged.
            let remaining = row_groups.remaining_row_group_count();
            prepared
                .file_metrics
                .row_groups_pruned_statistics
                .add_matched(remaining);
        }

        Ok(RowGroupsPrunedParquetOpen {
            prepared: self,
            row_groups,
            decoder_read_plans: None,
        })
    }
}

impl RowGroupsPrunedParquetOpen {
    /// Returns true if the reader would benefit from a page index load, given
    /// the current pruning predicate and row group access plan.
    ///
    /// Offset indexes also allow an existing row selection to skip data pages,
    /// even without a predicate or when row-group statistics fully match it.
    /// Otherwise, the page index is useful for predicate-based pruning when:
    ///
    /// 1. There is at least one row group that may have filtered rows
    ///    (if it is fully matched we know no rows will be filtered)
    ///
    /// 2. There is a page index for at least one predicate column (some
    ///    parquet writers do not write the page index).
    fn should_load_page_index(&mut self) -> Result<bool> {
        if !self.prepared.loaded.prepared.enable_page_index {
            return Ok(false);
        }
        let row_groups = &self.row_groups;
        let parquet_metadata = self.prepared.loaded.reader_metadata.metadata();
        // External row selections need offset indexes to skip pages without
        // decoding them. They do not require column statistics or a predicate.
        let mut selected_row_groups = row_groups
            .row_group_indexes()
            .filter(|&idx| {
                let RowGroupAccess::Selection(selection) =
                    &row_groups.access_plan().inner()[idx]
                else {
                    return false;
                };
                // Runs alternate between selected and skipped rows, so two runs
                // suffice. Stream bitmap runs without materializing all selectors.
                match selection.as_mask() {
                    Some(mask) => MaskRunIter::new(mask).nth(1).is_some(),
                    None => selection.iter().nth(1).is_some(),
                }
            })
            .peekable();
        if selected_row_groups.peek().is_some() {
            // Resolve the actual decoder and row-filter projections once. Keep
            // both plans for build_stream instead of constructing a separate
            // combined projection solely for this index check.
            let read_plans = match &self.decoder_read_plans {
                Some(plans) => plans,
                None => self.decoder_read_plans.insert(DecoderReadPlans::try_new(
                    &self.prepared.loaded.prepared,
                    &self.prepared.loaded.reader_metadata,
                )?),
            };
            // Partial indexes are supported: only a column read from a row group
            // with a partial selection needs an offset index to benefit.
            if selected_row_groups.any(|idx| {
                parquet_metadata
                    .row_group(idx)
                    .columns()
                    .iter()
                    .enumerate()
                    .any(|(leaf_idx, column)| {
                        read_plans.reads_leaf(leaf_idx)
                            && column.offset_index_offset().is_some()
                    })
            }) {
                return Ok(true);
            }
        }
        // A row-reversing scan under a limit reads only the tail of the first
        // row group it reaches when that row group's output is known up
        // front (see `PreparedAccessPlan::select_tail_for_limit`). The
        // offset index lets the decoder skip the pages ahead of that tail
        // instead of fetching the whole column chunk. `row_groups` is still
        // in file order here (the reversal happens when the stream is
        // built), so the row group a reversed scan reaches first is the
        // last one.
        let prepared = &self.prepared.loaded.prepared;
        if prepared.reverse_rows
            && let Some(limit) = prepared.limit
            && let Some(first_read) = row_groups.row_group_indexes().last()
        {
            let row_group = parquet_metadata.row_group(first_read);
            let output_known =
                prepared.predicate.is_none() || row_groups.is_fully_matched()[first_read];
            if output_known
                && i64::try_from(limit).is_ok_and(|limit| limit < row_group.num_rows())
                && row_group
                    .columns()
                    .iter()
                    .any(|column| column.offset_index_offset().is_some())
            {
                return Ok(true);
            }
        }
        let Some(page_pruning_predicate) = self.prepared.page_pruning_predicate.as_ref()
        else {
            return Ok(false);
        };
        let fully_matched = row_groups.is_fully_matched();
        // if all row groups are fully matched, nothing can be pruned
        if row_groups.row_group_indexes().all(|idx| fully_matched[idx]) {
            return Ok(false);
        }

        // Check the file's footer metadata to see if a page index was written
        // for at least one predicate column in a surviving row group.
        //
        // Note: offsets are recorded in the footer, so we can determine if a
        // page index exists before attempting to read it.
        let arrow_schema = &self.prepared.loaded.prepared.physical_file_schema;
        let parquet_schema = parquet_metadata.file_metadata().schema_descr();
        Ok(page_pruning_predicate.predicate_column_names().any(|name| {
            let Some((leaf_idx, _)) = parquet_column(parquet_schema, arrow_schema, name)
            else {
                return false;
            };
            row_groups.row_group_indexes().any(|rg_idx| {
                let column = parquet_metadata.row_group(rg_idx).column(leaf_idx);
                column.column_index_offset().is_some()
                    && column.offset_index_offset().is_some()
            })
        }))
    }

    /// Load the page index if pruning requires it and metadata did not include it.
    async fn load_page_index(mut self) -> Result<Self> {
        self.prepared.loaded.reader_metadata = load_page_index(
            self.prepared.loaded.reader_metadata.clone(),
            &mut self.prepared.loaded.prepared.async_file_reader,
            self.prepared
                .loaded
                .options
                .clone()
                .with_offset_index_policy(PageIndexPolicy::Optional)
                .with_column_index_policy(
                    if self.prepared.page_pruning_predicate.is_some() {
                        PageIndexPolicy::Optional
                    } else {
                        PageIndexPolicy::Skip
                    },
                ),
        )
        .await?;

        Ok(self)
    }

    /// Load bloom filters needed for pruning when enabled and a pruning predicate exists.
    async fn load_bloom_filters(mut self) -> Result<RowGroupsPrunedParquetOpen> {
        if let Some(predicate) =
            self.prepared.pruning_predicate.as_ref().map(|p| p.as_ref())
            && self.prepared.loaded.prepared.enable_bloom_filter
            && !self.row_groups.is_empty()
            && self
                .row_groups
                .row_group_indexes()
                .any(|idx| !self.row_groups.access_plan().is_fully_matched(idx))
        {
            // Use the existing reader for bloom filter I/O;
            // replace with a fresh reader for decoding below.
            let reader_metadata = self.prepared.loaded.reader_metadata.clone();
            let replacement_reader = {
                let prepared = &self.prepared.loaded.prepared;
                prepared.parquet_file_reader_factory.create_reader(
                    prepared.partition_index,
                    prepared.partitioned_file.clone(),
                    prepared.metadata_size_hint,
                    &prepared.metrics,
                )?
            };

            let prepared = &mut self.prepared.loaded.prepared;
            let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
                mem::replace(&mut prepared.async_file_reader, replacement_reader),
                reader_metadata,
            );

            let parquet_columns = predicate
                .literal_columns()
                .into_iter()
                .filter_map(|column_name| {
                    let (column_idx, _) = parquet_column(
                        builder.parquet_schema(),
                        &prepared.physical_file_schema,
                        &column_name,
                    )?;
                    Some((
                        column_name,
                        column_idx,
                        builder.parquet_schema().column(column_idx).physical_type(),
                        builder.parquet_schema().column(column_idx).type_length(),
                    ))
                })
                .collect::<Vec<_>>();

            let row_group_indexes: Vec<usize> =
                self.row_groups.row_group_indexes().collect();
            for idx in row_group_indexes {
                // Statistics have already proved that every row in this group
                // matches the predicate, so its Bloom filters cannot prune it.
                if self.row_groups.access_plan().is_fully_matched(idx) {
                    continue;
                }
                let mut bloom_filter_stats =
                    BloomFilterStatistics::with_capacity(parquet_columns.len());
                let mut pruned = false;

                for (column_name, column_idx, physical_type, type_length) in
                    &parquet_columns
                {
                    let bf: Sbbf = match builder
                        .get_row_group_column_bloom_filter(idx, *column_idx)
                        .await
                    {
                        Ok(Some(bf)) => bf,
                        Ok(None) => continue,
                        Err(e) => {
                            debug!("Ignoring error reading bloom filter: {e}");
                            prepared.file_metrics.predicate_evaluation_errors.add(1);
                            continue;
                        }
                    };

                    bloom_filter_stats.insert(
                        column_name.clone(),
                        bf,
                        *physical_type,
                        *type_length,
                    );

                    if self.row_groups.prune_row_group_with_bloom_filters(
                        idx,
                        predicate,
                        &bloom_filter_stats,
                        &prepared.file_metrics,
                    ) {
                        pruned = true;
                        break;
                    }
                }

                if !pruned
                    && !bloom_filter_stats.is_empty()
                    && self.row_groups.access_plan().should_scan(idx)
                {
                    prepared
                        .file_metrics
                        .row_groups_pruned_bloom_filter
                        .add_matched(1);
                }
            }
        }

        Ok(self)
    }
}

impl RowGroupsPrunedParquetOpen {
    /// Build the final parquet stream once all pruning work is complete.
    fn build_stream(self) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let RowGroupsPrunedParquetOpen {
            prepared,
            mut row_groups,
            decoder_read_plans,
        } = self;
        let FiltersPreparedParquetOpen {
            loaded,
            pruning_predicate: _,
            page_pruning_predicate,
        } = prepared;
        let MetadataLoadedParquetOpen {
            prepared,
            reader_metadata,
            options: _,
        } = loaded;

        let file_metadata = Arc::clone(reader_metadata.metadata());
        let rg_metadata = file_metadata.row_groups();

        // Prune by limit if limit is set and limit order is not sensitive.
        // Limits are counted in decode order, which a row reversal does not
        // follow: the rows a reversed scan keeps are the last ones of each
        // row group, so it gives up limit-based pruning and the decoder
        // limit and leaves the limit to the file stream.
        let decode_order_limit = prepared.limit.filter(|_| !prepared.reverse_rows);
        if let (Some(limit), false) = (decode_order_limit, prepared.preserve_order) {
            row_groups.prune_by_limit(limit, rg_metadata, &prepared.file_metrics);
        }

        // Build the access plan. Fully matched row groups have all rows
        // satisfying the predicate, so page pruning and row filter evaluation
        // can be skipped for them.
        let mut access_plan = row_groups.build();

        // Page index pruning: if all data on individual pages can
        // be ruled using page metadata, rows from other columns
        // with that range can be skipped as well.
        if prepared.enable_page_index
            && !access_plan.is_empty()
            && let Some(page_pruning_predicate) = page_pruning_predicate
        {
            let page_pruning_result = page_pruning_predicate
                .prune_plan_with_page_index_and_metrics(
                    access_plan,
                    &prepared.physical_file_schema,
                    reader_metadata.parquet_schema(),
                    file_metadata.as_ref(),
                    &prepared.file_metrics,
                    if prepared.preserve_order {
                        None
                    } else {
                        decode_order_limit
                    },
                );
            access_plan = page_pruning_result.access_plan;
            ParquetFileMetrics::add_page_index_pages_skipped_by_fully_matched(
                &prepared.metrics,
                prepared.partition_index,
                &prepared.file_name,
                page_pruning_result.pages_skipped_by_fully_matched,
            );
            ParquetFileMetrics::add_limit_pruned_rows(
                &prepared.metrics,
                prepared.partition_index,
                &prepared.file_name,
                page_pruning_result.limit_pruned_rows,
            );
        }

        // Prepare access plans, then apply row-group ordering tweaks per
        // run. Two composable steps:
        //
        // 1. `reorder_by_statistics`: sort row groups by `min(col)` ASC.
        //    Fixes out-of-order row groups (e.g. append-heavy workloads).
        //    Skipped gracefully when statistics aren't available or the
        //    sort expression isn't a plain column.
        //
        // 2. `reverse`: flip the iteration order for DESC requests, applied
        //    AFTER any reorder so the reversed order is correct whether or
        //    not reorder changed anything. Local selections move with their
        //    row groups.
        //
        // For sorted data: reorder is a no-op, reverse gives perfect DESC.
        // For unsorted data: reorder fixes the order, reverse flips for DESC.
        //
        // Both inputs come from the sort-pushdown channel —
        // `ParquetSource::try_pushdown_sort` sets `sort_order_for_reorder`
        // and/or `reverse_row_groups`.
        let prepare_access_plan =
            |plan: ParquetAccessPlan| -> Result<PreparedAccessPlan> {
                let mut prepared_plan = plan.prepare(rg_metadata)?;
                if let Some(sort_order) = prepared.sort_order_for_reorder.as_ref() {
                    prepared_plan = prepared_plan.reorder_by_statistics(
                        sort_order,
                        file_metadata.as_ref(),
                        &prepared.physical_file_schema,
                    )?;
                }
                if prepared.reverse_row_groups {
                    prepared_plan = prepared_plan.reverse();
                }
                // A row-reversing scan keeps the last rows of each row group,
                // so under a limit it reads only those.
                if prepared.reverse_rows
                    && let Some(limit) = prepared.limit
                {
                    prepared_plan = prepared_plan.select_tail_for_limit(
                        limit,
                        prepared.predicate.is_none(),
                        rg_metadata,
                    );
                }
                Ok(prepared_plan)
            };

        let arrow_reader_metrics = ArrowReaderMetrics::enabled();

        // Reuse plans built for the external-selection index check. Other
        // scans defer this work until the stream is built.
        let DecoderReadPlans {
            projection: decoder_projection,
            row_filter_context: precomputed_context,
        } = match decoder_read_plans {
            Some(plans) => plans,
            None => DecoderReadPlans::try_new(&prepared, &reader_metadata)?,
        };

        let read_ahead_bytes = prepared.read_ahead_bytes;

        // Lazily-registered suppression counter shared by the open-time first-RG
        // skip below and the stream's per-RG toggle (registered on first use so
        // scans that never suppress don't carry a zero-valued counter).
        let mut row_filter_skipped_fully_matched =
            RowFilterSkippedFullyMatchedMetric::new(
                &prepared.metrics,
                prepared.partition_index,
                &prepared.file_name,
            );
        let InitialDecoderState {
            decoder,
            rg_plan,
            pruner_eligible,
            filter_installed,
            row_filter_context,
        } = {
            // Build the prepared access plan first — `prepare_access_plan` may
            // call `reorder_by_statistics` (for `sort_order_for_reorder`) and
            // `reverse` (for `reverse_row_groups`), both of which arrange row
            // groups in the physical scan order the decoder will read.
            // We MUST build our `rg_plan` from this reordered
            // list, otherwise our per-RG pruner check would consult the
            // metadata of a different RG than the decoder is about to yield.
            let decoder_config = DecoderBuilderConfig {
                projection_mask: decoder_projection.projection_mask(),
                batch_size: prepared.batch_size,
                arrow_reader_metrics: &arrow_reader_metrics,
                force_filter_selections: prepared.force_filter_selections,
                decoder_limit: decode_order_limit,
            };

            let prepared_access_plan = prepare_access_plan(access_plan)?;
            let pruner_eligible = runtime_pruning_eligible(
                prepared.predicate.as_ref(),
                prepared_access_plan.row_groups.len(),
            );
            // Move selections into the decoder, retaining only the metadata
            // needed for filter toggles and byte accounting.
            let (selections, rg_plan): (Vec<_>, VecDeque<RgPlanEntry>) =
                prepared_access_plan
                    .row_groups
                    .into_iter()
                    .map(|rg| {
                        let rg_index = rg.selection.row_group_index();
                        let entry = RgPlanEntry {
                            rg_index,
                            bytes: row_group_bytes(&rg_metadata[rg_index]),
                            fully_matched: rg.fully_matched,
                        };
                        (rg.selection, entry)
                    })
                    .unzip();

            // Decide the initial row filter state based on the first RG to
            // read. If that RG is `fully_matched` the per-row predicate is
            // a no-op for every row, so we install an empty `RowFilter`
            // (arrow-rs's `has_predicates` check then short-circuits the
            // per-row eval) and the stream toggles back to the real filter
            // at the first non-fully-matched RG boundary.
            //
            // `RowFilterContext` carries everything `build_row_filter`
            // needs so the stream can regenerate the filter later — the
            // installed filter is owned by the decoder and is not
            // recoverable once replaced.
            let first_rg_fully_matched = rg_plan.front().is_some_and(|e| e.fully_matched);
            let row_filter_context = precomputed_context;

            let mut builder = decoder_config.build(selections, reader_metadata.clone());
            let mut filter_installed = false;
            if let Some(ctx) = row_filter_context.as_ref() {
                if first_rg_fully_matched {
                    // The first RG is fully matched: install an empty filter
                    // and count the suppression, exactly as the per-RG toggle
                    // does mid-scan, so the metric is consistent whether the
                    // skip happens at open time or at a later boundary. The
                    // real filter is only built (lazily, from the prebuilt
                    // candidates) at the first non-fully-matched boundary.
                    builder = builder.with_row_filter(
                        parquet::arrow::arrow_reader::RowFilter::new(vec![]),
                    );
                    row_filter_skipped_fully_matched.add_one();
                } else {
                    builder = builder.with_row_filter(ctx.build_row_filter());
                    filter_installed = true;
                    if let Some(max_predicate_cache_size) =
                        prepared.max_predicate_cache_size
                    {
                        builder = builder
                            .with_max_predicate_cache_size(max_predicate_cache_size);
                    }
                }
            }

            // A `reverse_rows` scan buffers a full row group before it
            // returns a row, so it decodes a row group at a time.
            if read_ahead_bytes.is_some() && !prepared.reverse_rows {
                builder = builder.with_request_granularity(RequestGranularity::Batch);
            }

            InitialDecoderState {
                decoder: builder.build()?,
                rg_plan,
                pruner_eligible,
                filter_installed,
                row_filter_context,
            }
        };

        // Track how much of this file range the scan has finished with. Credit
        // up front every row group it will not read: those pruning removed, and
        // — for a file split into ranges for parallelism — those belonging to
        // another range. Without this the metric would sit at zero until the
        // first row group finishes decoding, reporting no progress for a scan
        // that may have just proved most of its work unnecessary.
        let mut byte_progress = prepared.byte_progress;
        // Every row group still in `rg_plan` is one this range owns, since the
        // plan it was built from was pruned by range with the same assignment.
        // The planned row groups are therefore a subset of the in-range ones,
        // and subtracting leaves exactly those the scan will skip.
        let in_range_bytes: u64 = rg_metadata
            .iter()
            .filter(|rg_meta| {
                prepared.file_range.as_ref().is_none_or(|range| {
                    row_group_in_range(
                        rg_meta,
                        range,
                        prepared.row_group_range_assignment,
                    )
                })
            })
            .map(row_group_bytes)
            .sum();
        let planned_bytes: u64 = rg_plan.iter().map(|entry| entry.bytes).sum();
        byte_progress.credit(in_range_bytes.saturating_sub(planned_bytes));

        let predicate_cache_inner_records =
            prepared.file_metrics.predicate_cache_inner_records.clone();
        let predicate_cache_records =
            prepared.file_metrics.predicate_cache_records.clone();

        let files_ranges_pruned_statistics =
            prepared.file_metrics.files_ranges_pruned_statistics.clone();

        // Build a dynamic row-group pruner only when all three conditions hold:
        //   1) the scan has a predicate (so there is something to evaluate),
        //   2) the predicate has at least one not-yet-complete dynamic filter
        //      (`DynamicFilterTracking::Watching`) — static or already-complete
        //      predicates were fully consumed by `prune_by_statistics` at file
        //      open, so re-evaluating them per RG boundary would be wasted work,
        //   3) there is at least one pending RG that could be skipped.
        // The pruner subscribes once to every still-incomplete dynamic filter
        // via the `DynamicFilterTracker` watch channel (#22460), so detecting
        // a threshold change is a single atomic load — not a tree walk per
        // RG check.
        let row_group_pruner = match &prepared.predicate {
            Some(predicate) if pruner_eligible => Some(RowGroupPruner::new(
                Arc::clone(predicate),
                Arc::clone(&prepared.physical_file_schema),
                Arc::clone(reader_metadata.metadata()),
                prepared.predicate_creation_errors.clone(),
                prepared.file_metrics.predicate_evaluation_errors.clone(),
                prepared.max_in_list_size,
            )),
            _ => None,
        };
        let row_groups_pruned_dynamic = prepared
            .file_metrics
            .row_groups_pruned_dynamic_filter
            .clone();
        // Read-ahead does all fetches of the scan with its own readers, so
        // it takes the opener's reader. Each further reader comes from the
        // factory, with the call the opener makes.
        let (reader, read_ahead) = match read_ahead_bytes {
            Some(window) => {
                let factory = Arc::clone(&prepared.parquet_file_reader_factory);
                let partition_index = prepared.partition_index;
                let file = prepared.partitioned_file.clone();
                let metadata_size_hint = prepared.metadata_size_hint;
                let reader_metrics = prepared.metrics.clone();
                let new_reader: ReaderFactory = Box::new(move || {
                    let reader: Box<dyn AsyncFileReader> = factory.create_reader(
                        partition_index,
                        file.clone(),
                        metadata_size_hint,
                        &reader_metrics,
                    )?;
                    Ok(reader)
                });
                let metadata = reader_metadata.metadata();
                let whole_chunks = PushDecoderStreamState::whole_chunk_leaves(
                    metadata.file_metadata().schema_descr().num_columns(),
                    prepared.reverse_rows,
                    row_filter_context.as_ref().filter(|_| filter_installed),
                );
                let read_ahead = ReadAhead::new(
                    window,
                    decoder.scan_plan(),
                    metadata,
                    whole_chunks,
                    prepared.async_file_reader,
                    new_reader,
                    ReadAheadMemory::new(
                        prepared.memory_pool.clone(),
                        prepared.partition_index,
                    ),
                    ReadAheadMetrics::new(
                        &prepared.metrics,
                        prepared.partition_index,
                        &prepared.file_name,
                    ),
                );
                (None, Some(read_ahead))
            }
            None => (Some(prepared.async_file_reader), None),
        };
        let stream = PushDecoderStreamState {
            decoder: Some(decoder),
            active_reader: None,
            rg_plan,
            reader,
            decoder_projection,
            arrow_reader_metrics,
            predicate_cache_inner_records,
            predicate_cache_records,
            baseline_metrics: prepared.baseline_metrics,
            row_group_pruner,
            row_groups_pruned_dynamic,
            row_filter_context,
            filter_installed,
            row_filter_skipped_fully_matched,
            byte_progress,
            reverser: prepared.reverse_rows.then(|| {
                let reservation = prepared.memory_pool.as_ref().map(|pool| {
                    MemoryConsumer::new(format!(
                        "ParquetReverseRowGroup[{}]",
                        prepared.partition_index
                    ))
                    .register(pool)
                });
                RowGroupReverser::new(prepared.limit, reservation)
            }),
            read_ahead,
        }
        .into_stream();

        // Wrap the stream so a dynamic filter can stop the file scan early, but
        // only when the pruner is still watching a filter that can change
        // mid-scan. For a static (or already-complete) predicate the up-front
        // `prune_file` check already captured everything that can be pruned, so
        // per-batch re-checking would only add overhead.
        match prepared.file_pruner {
            Some(file_pruner) if file_pruner.is_watching() => {
                Ok(EarlyStoppingStream::new(
                    stream,
                    file_pruner,
                    files_ranges_pruned_statistics,
                )
                .boxed())
            }
            _ => Ok(stream),
        }
    }
}

/// The on-disk size of a row group, as credited to the `bytes_processed` metric documented on
/// [`ParquetFileMetrics`].
fn row_group_bytes(rg_meta: &RowGroupMetaData) -> u64 {
    u64::try_from(rg_meta.compressed_size()).unwrap_or(0)
}

type ConstantColumns = HashMap<String, ScalarValue>;

/// True when substituting `stats_constants` — the columns this file's
/// statistics prove constant — is on its own enough to collapse `predicate`
/// to a constant no row can satisfy (`false`, or NULL, which filters treat
/// as false).
///
/// Only the statistics substitution is applied, so a predicate that needs
/// the missing-column adapter or partition-value folding to collapse does
/// not qualify: those are separate proofs with their own pruning paths.
///
/// `schema` must resolve every column the predicate can reference — pass the
/// full table schema, since the simplifier types each node as it walks and
/// the substitution leaves non-constant columns in place. Substitution or
/// simplification failing is not proof, so both answer `false` and leave the
/// caller's normal pruning paths untouched.
fn stats_alone_unsatisfiable(
    predicate: &Arc<dyn PhysicalExpr>,
    stats_constants: &ConstantColumns,
    schema: &Schema,
) -> bool {
    let Ok(substituted) =
        replace_columns_with_literals(Arc::clone(predicate), stats_constants)
    else {
        return false;
    };
    let Ok(simplified) = PhysicalExprSimplifier::new(schema).simplify(substituted) else {
        return false;
    };
    simplified.downcast_ref::<Literal>().is_some_and(|l| {
        l.value().is_null() || l.value() == &ScalarValue::Boolean(Some(false))
    })
}

/// Extract constant column values from statistics, keyed by column name in the logical file schema.
fn constant_columns_from_stats(
    statistics: Option<&Statistics>,
    file_schema: &SchemaRef,
) -> ConstantColumns {
    let mut constants = HashMap::new();
    let Some(statistics) = statistics else {
        return constants;
    };

    let num_rows = match statistics.num_rows {
        Precision::Exact(num_rows) => Some(num_rows),
        _ => None,
    };

    for (idx, column_stats) in statistics
        .column_statistics
        .iter()
        .take(file_schema.fields().len())
        .enumerate()
    {
        let field = file_schema.field(idx);
        if let Some(value) =
            constant_value_from_stats(column_stats, num_rows, field.data_type())
        {
            constants.insert(field.name().clone(), value);
        }
    }

    constants
}

fn constant_value_from_stats(
    column_stats: &ColumnStatistics,
    num_rows: Option<usize>,
    data_type: &DataType,
) -> Option<ScalarValue> {
    if let (Precision::Exact(min), Precision::Exact(max)) =
        (&column_stats.min_value, &column_stats.max_value)
        && min == max
        && !min.is_null()
        && matches!(column_stats.null_count, Precision::Exact(0))
    {
        // Cast to the expected data type if needed (e.g., Utf8 -> Dictionary)
        if min.data_type() != *data_type {
            return min.cast_to(data_type).ok();
        }
        return Some(min.clone());
    }

    if let (Some(num_rows), Precision::Exact(nulls)) =
        (num_rows, &column_stats.null_count)
        && *nulls == num_rows
    {
        return ScalarValue::try_new_null(data_type).ok();
    }

    None
}

/// Return the initial [`ParquetAccessPlan`]
///
/// If the user has supplied a parquet access extension, use that; otherwise
/// return a plan that scans all row groups.
///
/// Returns an error if an invalid parquet access extension is provided.
///
/// Note: file_name is only used for error messages
fn create_initial_plan(
    file_name: &str,
    extensions: &datafusion_datasource::FileExtensions,
    rg_metadata: &[RowGroupMetaData],
) -> Result<ParquetAccessPlan> {
    let row_group_count = rg_metadata.len();
    match (
        extensions.get::<ParquetAccessPlan>(),
        extensions.get::<ParquetRowSelection>(),
    ) {
        (Some(_), Some(_)) => exec_err!(
            "Invalid parquet access extensions for {file_name}. \
            Specify either ParquetAccessPlan or ParquetRowSelection, not both"
        ),
        (Some(access_plan), None) => {
            let plan_len = access_plan.len();
            if plan_len != row_group_count {
                return exec_err!(
                    "Invalid ParquetAccessPlan for {file_name}. Specified {plan_len} row groups, but file has {row_group_count}"
                );
            }
            Ok(access_plan.clone())
        }
        (None, Some(row_selection)) => {
            ParquetAccessPlan::try_new_from_overall_row_selection(
                row_selection.selection().clone(),
                rg_metadata,
            )
        }
        // default to scanning all row groups
        (None, None) => Ok(ParquetAccessPlan::new_all(row_group_count)),
    }
}

/// Build a page pruning predicate from an optional predicate expression.
/// If the predicate is None or the predicate cannot be converted to a page pruning
/// predicate, return None.
pub(crate) fn build_page_pruning_predicate(
    predicate: &Arc<dyn PhysicalExpr>,
    file_schema: &SchemaRef,
    max_in_list_size: usize,
) -> Arc<PagePruningAccessPlanFilter> {
    Arc::new(PagePruningAccessPlanFilter::new_with_max_in_list_size(
        predicate,
        file_schema,
        max_in_list_size,
    ))
}

pub(crate) fn build_pruning_predicates(
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    file_schema: &SchemaRef,
    predicate_creation_errors: &Count,
    max_in_list_size: usize,
) -> Option<Arc<PruningPredicate>> {
    let predicate = predicate.as_ref()?;
    PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(file_schema))
        .with_error_counter(predicate_creation_errors)
        .with_max_in_list_size(max_in_list_size)
        .build(Arc::clone(predicate))
}

/// Returns a `ArrowReaderMetadata` with the page index loaded, loading
/// it from the underlying `AsyncFileReader` if necessary.
async fn load_page_index<T: AsyncFileReader>(
    reader_metadata: ArrowReaderMetadata,
    input: &mut T,
    options: ArrowReaderOptions,
) -> Result<ArrowReaderMetadata> {
    let parquet_metadata = reader_metadata.metadata();
    let missing_column_index = options.column_index_policy() != PageIndexPolicy::Skip
        && !parquet_metadata
            .page_index()
            .is_some_and(|page_index| page_index.has_column_indexes());
    let missing_offset_index = options.offset_index_policy() != PageIndexPolicy::Skip
        && !parquet_metadata
            .page_index()
            .is_some_and(|page_index| page_index.has_offset_indexes());
    // You may ask yourself: why are we even checking if the page index is already loaded here?
    // Didn't we explicitly *not* load it above?
    // Well it's possible that a custom implementation of `AsyncFileReader` gives you
    // the page index even if you didn't ask for it (e.g. because it's cached)
    // so it's important to check that here to avoid extra work.
    if missing_column_index || missing_offset_index {
        let m = Arc::try_unwrap(Arc::clone(parquet_metadata))
            .unwrap_or_else(|e| e.as_ref().clone());
        let mut reader = ParquetMetaDataReader::new_with_metadata(m)
            .with_column_index_policy(options.column_index_policy())
            .with_offset_index_policy(options.offset_index_policy());
        reader.load_page_index(input).await?;
        let new_parquet_metadata = reader.finish()?;
        let new_arrow_reader =
            ArrowReaderMetadata::try_new(Arc::new(new_parquet_metadata), options)?;
        Ok(new_arrow_reader)
    } else {
        // No need to load the page index again, just return the existing metadata
        Ok(reader_metadata)
    }
}

/// Whether the scan builds a runtime [`RowGroupPruner`]. It needs a predicate
/// with a dynamic filter that is not yet complete (static or complete
/// predicates were fully used at file open), and at least two row groups
/// (the pruner only acts at a boundary, before a later row group).
fn runtime_pruning_eligible(
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    row_group_count: usize,
) -> bool {
    row_group_count > 1
        && predicate.is_some_and(|predicate| {
            matches!(
                DynamicFilterTracking::classify(predicate),
                DynamicFilterTracking::Watching(_)
            )
        })
}

#[cfg(test)]
mod test {
    use super::*;
    use super::{ConstantColumns, ParquetMorselizer, constant_columns_from_stats};
    use crate::metadata::{CachedParquetMetaData, DFParquetMetadata};
    use crate::source::ParquetSource;
    use crate::{
        CachedParquetFileReaderFactory, DefaultParquetFileReaderFactory,
        ParquetFileReaderFactory, ParquetFileSchemaProvider, ParquetRowSelection,
        RowGroupAccess,
    };
    use arrow::array::{Array, AsArray, RecordBatch, record_batch};
    use arrow::buffer::BooleanBuffer;
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
    use bytes::{BufMut, BytesMut};
    use datafusion_common::DataFusionError;
    use datafusion_common::{
        ColumnStatistics, ScalarValue, Statistics, assert_contains, internal_err,
        stats::Precision,
    };
    use datafusion_datasource::file::FileSource;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::morsel::{Morsel, Morselizer};
    use datafusion_datasource::{PartitionedFile, TableSchema, TableSchemaBuilder};
    use datafusion_execution::cache::cache_manager::{
        CachedFileMetadataEntry, FileMetadataCache,
    };
    use datafusion_execution::cache::default_cache::DefaultCache;
    use datafusion_execution::memory_pool::GreedyMemoryPool;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_expr::{Expr, col, lit};
    use datafusion_functions::core::expr_fn::get_field;
    use datafusion_physical_expr::{
        PhysicalExpr,
        expressions::{Column, DynamicFilterPhysicalExpr, Literal},
        planner::logical2physical,
        projection::ProjectionExprs,
    };
    use datafusion_physical_expr_adapter::{
        DefaultPhysicalExprAdapterFactory, replace_columns_with_literals,
    };
    use datafusion_physical_plan::metrics::{ExecutionPlanMetricsSet, MetricValue};
    use datafusion_pruning::MAX_IN_LIST_SIZE;
    use futures::stream::BoxStream;
    use futures::{StreamExt, TryStreamExt};
    use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
    use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
    use parquet::arrow::{ArrowSchemaConverter, ArrowWriter, parquet_to_arrow_schema};
    use parquet::basic::ConvertedType;
    use parquet::data_type::{ByteArray, ByteArrayType, Int32Type as ParquetInt32Type};
    #[cfg(feature = "parquet_encryption")]
    use parquet::encryption::encrypt::FileEncryptionProperties;
    use parquet::file::metadata::{
        ColumnChunkMetaData, FileMetaData, KeyValue, ParquetMetaData,
    };
    use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::{SchemaDescPtr, SchemaDescriptor};
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Builder for creating [`ParquetMorselizer`] instances with sensible defaults for tests.
    /// This helps reduce code duplication and makes it clear what differs between test cases.
    struct ParquetMorselizerBuilder {
        store: Option<Arc<dyn ObjectStore>>,
        table_schema: Option<TableSchema>,
        partition_index: usize,
        projection_indices: Option<Vec<usize>>,
        projection: Option<ProjectionExprs>,
        batch_size: usize,
        limit: Option<usize>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        metadata_size_hint: Option<usize>,
        metrics: ExecutionPlanMetricsSet,
        parquet_file_reader_factory: Option<Arc<dyn ParquetFileReaderFactory>>,
        pushdown_filters: bool,
        reorder_filters: bool,
        force_filter_selections: bool,
        enable_page_index: bool,
        enable_bloom_filter: bool,
        enable_row_group_stats_pruning: bool,
        coerce_int96: Option<TimeUnit>,
        max_predicate_cache_size: Option<usize>,
        max_in_list_size: usize,
        enable_rle_to_dictionary: bool,
        row_group_range_assignment: RowGroupRangeAssignment,
        read_ahead_bytes: Option<u64>,
        reverse_row_groups: bool,
        reverse_rows: bool,
        memory_pool: Option<Arc<dyn MemoryPool>>,
        preserve_order: bool,
    }

    #[test]
    fn create_initial_plan_from_parquet_row_selection_extension() {
        let mut extensions = datafusion_datasource::FileExtensions::new();
        extensions.insert(ParquetRowSelection::new(RowSelection::from(vec![
            RowSelector::select(10),
            RowSelector::skip(20),
            RowSelector::select(30),
        ])));
        let rg_metadata = row_group_metadata(&[10, 20, 30]);

        let access_plan =
            create_initial_plan("test.parquet", &extensions, &rg_metadata).unwrap();

        assert_eq!(
            access_plan,
            ParquetAccessPlan::new(vec![
                RowGroupAccess::Scan,
                RowGroupAccess::Skip,
                RowGroupAccess::Scan,
            ])
        );
    }

    #[test]
    fn create_initial_plan_rejects_multiple_access_extensions() {
        let mut extensions = datafusion_datasource::FileExtensions::new();
        extensions.insert(ParquetAccessPlan::new_all(3));
        extensions.insert(ParquetRowSelection::new(RowSelection::from(vec![
            RowSelector::select(60),
        ])));
        let rg_metadata = row_group_metadata(&[10, 20, 30]);

        let err = create_initial_plan("test.parquet", &extensions, &rg_metadata)
            .unwrap_err()
            .to_string();

        assert_contains!(
            err,
            "Specify either ParquetAccessPlan or ParquetRowSelection, not both"
        );
    }

    fn row_group_metadata(row_counts: &[i64]) -> Vec<RowGroupMetaData> {
        let schema_descr = test_schema_descr();

        row_counts
            .iter()
            .map(|num_rows| {
                let column = ColumnChunkMetaData::builder(schema_descr.column(0))
                    .set_num_values(*num_rows)
                    .build()
                    .unwrap();

                RowGroupMetaData::builder(Arc::clone(&schema_descr))
                    .set_num_rows(*num_rows)
                    .set_column_metadata(vec![column])
                    .build()
                    .unwrap()
            })
            .collect()
    }

    #[test]
    fn should_load_page_index_checks_predicate_columns() {
        // "a" has page index offsets recorded in the footer, "b" does not
        let metadata = page_index_metadata(&[("a", true), ("b", false)], 1);

        // predicate on "a": the file has a page index for it, so load it
        assert!(should_load_page_index(
            metadata.clone(),
            Some(col("a").gt(lit(50i32))),
            ParquetAccessPlan::new_all(1),
        ));

        // predicate on "b": no page index for that column, so skip the load
        assert!(!should_load_page_index(
            metadata,
            Some(col("b").gt(lit(50i32))),
            ParquetAccessPlan::new_all(1),
        ));
    }

    fn test_schema_descr() -> SchemaDescPtr {
        let schema = Schema::new(vec![Field::new("a", DataType::Utf8, false)]);
        Arc::new(ArrowSchemaConverter::new().convert(&schema).unwrap())
    }

    /// Metadata for a file of Int32 `columns`, where each `(name,
    /// has_page_index)` entry controls whether the footer records page index
    /// offsets for that column.
    fn page_index_metadata(
        columns: &[(&str, bool)],
        num_row_groups: usize,
    ) -> ParquetMetaData {
        let arrow_schema = Schema::new(
            columns
                .iter()
                .map(|(name, _)| Field::new(*name, DataType::Int32, false))
                .collect::<Vec<_>>(),
        );
        let schema_descr =
            Arc::new(ArrowSchemaConverter::new().convert(&arrow_schema).unwrap());

        let row_groups = (0..num_row_groups)
            .map(|_| {
                let columns = columns
                    .iter()
                    .enumerate()
                    .map(|(idx, (_, has_page_index))| {
                        let mut builder =
                            ColumnChunkMetaData::builder(schema_descr.column(idx))
                                .set_num_values(10);
                        if *has_page_index {
                            builder = builder
                                .set_column_index_offset(Some(100))
                                .set_column_index_length(Some(10))
                                .set_offset_index_offset(Some(110))
                                .set_offset_index_length(Some(10));
                        }
                        builder.build().unwrap()
                    })
                    .collect();
                RowGroupMetaData::builder(Arc::clone(&schema_descr))
                    .set_num_rows(10)
                    .set_column_metadata(columns)
                    .build()
                    .unwrap()
            })
            .collect();
        let file_metadata =
            FileMetaData::new(1, 10, None, None, Arc::clone(&schema_descr), None);
        ParquetMetaData::new(file_metadata, row_groups)
    }

    /// Reports [`RowGroupsPrunedParquetOpen::should_load_page_index`] for
    /// hand-built parquet `metadata` (no I/O), an optional predicate, and a
    /// row group access plan.
    fn should_load_page_index(
        metadata: ParquetMetaData,
        predicate: Option<Expr>,
        plan: ParquetAccessPlan,
    ) -> bool {
        should_load_page_index_with_projection(metadata, predicate, plan, None)
    }

    fn should_load_page_index_with_projection(
        metadata: ParquetMetaData,
        predicate: Option<Expr>,
        plan: ParquetAccessPlan,
        projection: Option<&[usize]>,
    ) -> bool {
        let arrow_schema: SchemaRef = Arc::new(
            parquet_to_arrow_schema(metadata.file_metadata().schema_descr(), None)
                .unwrap(),
        );
        let page_pruning_predicate = predicate.map(|expr| {
            let predicate = logical2physical(&expr, &arrow_schema);
            build_page_pruning_predicate(&predicate, &arrow_schema, MAX_IN_LIST_SIZE)
        });

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut builder = ParquetMorselizerBuilder::new()
            .with_store(store)
            .with_schema(Arc::clone(&arrow_schema))
            .with_enable_page_index(true);
        if let Some(projection) = projection {
            builder = builder.with_projection_indices(projection);
        }
        let morselizer = builder.build();
        let file = PartitionedFile::new("test.parquet".to_string(), 100);
        let prepared = morselizer.prepare_open_file(file).unwrap();
        let options = ArrowReaderOptions::new();
        let reader_metadata =
            ArrowReaderMetadata::try_new(Arc::new(metadata), options.clone()).unwrap();
        let mut open = RowGroupsPrunedParquetOpen {
            prepared: FiltersPreparedParquetOpen {
                loaded: MetadataLoadedParquetOpen {
                    prepared,
                    reader_metadata,
                    options,
                },
                pruning_predicate: None,
                page_pruning_predicate,
            },
            row_groups: RowGroupAccessPlanFilter::new(plan),
            decoder_read_plans: None,
        };
        open.should_load_page_index().unwrap()
    }

    impl ParquetMorselizerBuilder {
        /// Create a new builder with sensible defaults for tests.
        fn new() -> Self {
            Self {
                store: None,
                table_schema: None,
                partition_index: 0,
                projection_indices: None,
                projection: None,
                batch_size: 1024,
                limit: None,
                predicate: None,
                metadata_size_hint: None,
                metrics: ExecutionPlanMetricsSet::new(),
                parquet_file_reader_factory: None,
                pushdown_filters: false,
                reorder_filters: false,
                force_filter_selections: false,
                enable_page_index: false,
                enable_bloom_filter: false,
                enable_row_group_stats_pruning: false,
                coerce_int96: None,
                max_predicate_cache_size: None,
                max_in_list_size: MAX_IN_LIST_SIZE,
                enable_rle_to_dictionary: false,
                row_group_range_assignment: RowGroupRangeAssignment::default(),
                read_ahead_bytes: None,
                reverse_row_groups: false,
                reverse_rows: false,
                memory_pool: None,
                preserve_order: false,
            }
        }

        /// Set the object store (required for building).
        fn with_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
            self.store = Some(store);
            self
        }

        /// Create a simple table schema from a file schema (for files without partition columns).
        fn with_schema(mut self, file_schema: SchemaRef) -> Self {
            self.table_schema = Some(TableSchema::from(file_schema));
            self
        }

        /// Set a custom table schema (for files with partition columns).
        fn with_table_schema(mut self, table_schema: TableSchema) -> Self {
            self.table_schema = Some(table_schema);
            self
        }

        /// Set projection by column indices.
        ///
        /// The indices are resolved against the **file schema**, not the full
        /// table schema. Callers that need to project partition columns or
        /// virtual columns must use [`Self::with_projection`] and construct a
        /// [`ProjectionExprs`] against [`TableSchema::table_schema`].
        fn with_projection_indices(mut self, indices: &[usize]) -> Self {
            self.projection_indices = Some(indices.to_vec());
            self
        }

        /// Set an explicit projection.
        ///
        /// Prefer this over [`Self::with_projection_indices`] whenever the
        /// projection must reference partition or virtual columns, since
        /// `with_projection_indices` resolves its indices against the file
        /// schema only.
        fn with_projection(mut self, projection: ProjectionExprs) -> Self {
            self.projection = Some(projection);
            self
        }

        /// Set the predicate.
        fn with_predicate(mut self, predicate: Arc<dyn PhysicalExpr>) -> Self {
            self.predicate = Some(predicate);
            self
        }

        /// Enable pushdown filters.
        fn with_pushdown_filters(mut self, enable: bool) -> Self {
            self.pushdown_filters = enable;
            self
        }

        /// Enable filter reordering.
        fn with_reorder_filters(mut self, enable: bool) -> Self {
            self.reorder_filters = enable;
            self
        }

        /// Enable row group stats pruning.
        fn with_row_group_stats_pruning(mut self, enable: bool) -> Self {
            self.enable_row_group_stats_pruning = enable;
            self
        }

        /// Enable page index.
        fn with_enable_page_index(mut self, enable: bool) -> Self {
            self.enable_page_index = enable;
            self
        }

        fn with_enable_rle_to_dictionary(mut self, enable: bool) -> Self {
            self.enable_rle_to_dictionary = enable;
            self
        }

        fn with_enable_bloom_filter(mut self, enable: bool) -> Self {
            self.enable_bloom_filter = enable;
            self
        }

        fn with_metrics(mut self, metrics: ExecutionPlanMetricsSet) -> Self {
            self.metrics = metrics;
            self
        }

        fn with_parquet_file_reader_factory(
            mut self,
            factory: Arc<dyn ParquetFileReaderFactory>,
        ) -> Self {
            self.parquet_file_reader_factory = Some(factory);
            self
        }

        /// Set the read-ahead window (`read_ahead_bytes`).
        fn with_read_ahead_bytes(mut self, bytes: u64) -> Self {
            self.read_ahead_bytes = Some(bytes);
            self
        }

        /// Set a row limit.
        fn with_limit(mut self, limit: usize) -> Self {
            self.limit = Some(limit);
            self
        }

        /// Set reverse row groups flag.
        fn with_reverse_row_groups(mut self, enable: bool) -> Self {
            self.reverse_row_groups = enable;
            self
        }

        /// Set the flag that reverses rows within each row group.
        fn with_reverse_rows(mut self, enable: bool) -> Self {
            self.reverse_rows = enable;
            self
        }

        /// Set the decoder batch size.
        fn with_batch_size(mut self, batch_size: usize) -> Self {
            self.batch_size = batch_size;
            self
        }

        /// Set the pool charged for buffered row groups.
        fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
            self.memory_pool = Some(memory_pool);
            self
        }

        /// Set whether the scan must preserve file order.
        fn with_preserve_order(mut self, enable: bool) -> Self {
            self.preserve_order = enable;
            self
        }

        /// Set how row groups are assigned to the byte ranges of a split file.
        fn with_row_group_range_assignment(
            mut self,
            assignment: RowGroupRangeAssignment,
        ) -> Self {
            self.row_group_range_assignment = assignment;
            self
        }

        /// Build the ParquetMorselizer instance, unwrapping validation errors.
        ///
        /// # Panics
        ///
        /// Panics if required fields (store, schema/table_schema) are not set,
        /// or if virtual-column validation fails. Use [`Self::try_build`]
        /// when the test wants to assert on the validation error.
        fn build(self) -> ParquetMorselizer {
            self.try_build().expect("ParquetMorselizerBuilder::build")
        }

        /// Build the ParquetMorselizer instance, returning any morselizer-level
        /// validation error (e.g. unsupported virtual extension type, or a
        /// predicate that references a virtual column with
        /// `pushdown_filters=true`).
        ///
        /// # Panics
        ///
        /// Panics if required fields (store, schema/table_schema) are not set.
        fn try_build(self) -> Result<ParquetMorselizer> {
            let store = self
                .store
                .expect("ParquetMorselizerBuilder: store must be set via with_store()");
            let table_schema = self.table_schema.expect(
                "ParquetMorselizerBuilder: table_schema must be set via with_schema() or with_table_schema()",
            );
            let file_schema = Arc::clone(table_schema.file_schema());

            let projection = if let Some(projection) = self.projection {
                projection
            } else if let Some(indices) = self.projection_indices {
                ProjectionExprs::from_indices(&indices, &file_schema)
            } else {
                // Default: project all columns
                let all_indices: Vec<usize> = (0..file_schema.fields().len()).collect();
                ProjectionExprs::from_indices(&all_indices, &file_schema)
            };

            let virtual_state = build_virtual_columns_state(
                table_schema.virtual_columns(),
                table_schema.file_schema(),
                self.predicate.as_ref(),
                self.pushdown_filters,
            )?;

            Ok(ParquetMorselizer {
                partition_index: self.partition_index,
                projection,
                batch_size: self.batch_size,
                limit: self.limit,
                preserve_order: self.preserve_order,
                predicate: self.predicate,
                table_schema,
                metadata_size_hint: self.metadata_size_hint,
                metrics: self.metrics,
                parquet_file_reader_factory: self
                    .parquet_file_reader_factory
                    .unwrap_or_else(|| {
                        Arc::new(DefaultParquetFileReaderFactory::new(store)) as _
                    }),
                schema_provider: None,
                pushdown_filters: self.pushdown_filters,
                reorder_filters: self.reorder_filters,
                force_filter_selections: self.force_filter_selections,
                enable_page_index: self.enable_page_index,
                enable_bloom_filter: self.enable_bloom_filter,
                enable_row_group_stats_pruning: self.enable_row_group_stats_pruning,
                coerce_int96: self.coerce_int96,
                // End-to-end coercion behavior (including timezone) is
                // covered by parquet.slt. No opener-level test currently
                // needs a non-default value here.
                coerce_int96_tz: None,
                #[cfg(feature = "parquet_encryption")]
                file_decryption_properties: None,
                expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
                #[cfg(feature = "parquet_encryption")]
                encryption_factory: None,
                max_predicate_cache_size: self.max_predicate_cache_size,
                max_in_list_size: self.max_in_list_size,
                enable_rle_to_dictionary: self.enable_rle_to_dictionary,
                row_group_range_assignment: self.row_group_range_assignment,
                read_ahead_bytes: self.read_ahead_bytes,
                reverse_row_groups: self.reverse_row_groups,
                reverse_rows: self.reverse_rows,
                memory_pool: self.memory_pool.clone(),
                sort_order_for_reorder: None,
                virtual_state,
            })
        }
    }

    /// Test helper that drives a [`ParquetMorselizer`] to completion and returns
    /// the first stream morsel it produces.
    ///
    /// This mirrors how `FileStream` consumes the morsel APIs: it repeatedly
    /// plans CPU work, awaits any discovered I/O futures, and feeds the planner
    /// back into the ready queue until a stream morsel is ready.
    async fn open_file(
        morselizer: &dyn Morselizer,
        file: PartitionedFile,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut planners = VecDeque::from([morselizer.plan_file(file)?]);
        let mut morsels: VecDeque<Box<dyn Morsel>> = VecDeque::new();

        loop {
            if let Some(morsel) = morsels.pop_front() {
                return Ok(Box::pin(morsel.into_stream()));
            }

            let Some(planner) = planners.pop_front() else {
                return Ok(Box::pin(futures::stream::empty()));
            };

            if let Some(mut plan) = planner.plan()? {
                morsels.extend(plan.take_morsels());
                planners.extend(plan.take_ready_planners());

                if let Some(pending_planner) = plan.take_pending_planner() {
                    planners.push_front(pending_planner.await?);
                    continue;
                }

                if morsels.is_empty() && planners.is_empty() {
                    return internal_err!("planner returned an empty morsel plan");
                }
            }
        }
    }

    /// Drives a [`ParquetMorselizer`] to completion and returns how many
    /// morsels it produced.
    async fn count_morsels(
        morselizer: &dyn Morselizer,
        file: PartitionedFile,
    ) -> Result<usize> {
        let mut planners = VecDeque::from([morselizer.plan_file(file)?]);
        let mut morsels = 0;
        while let Some(planner) = planners.pop_front() {
            if let Some(mut plan) = planner.plan()? {
                morsels += plan.take_morsels().len();
                planners.extend(plan.take_ready_planners());
                if let Some(pending_planner) = plan.take_pending_planner() {
                    planners.push_front(pending_planner.await?);
                }
            }
        }
        Ok(morsels)
    }

    fn constant_int_stats() -> (Statistics, SchemaRef) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let statistics = Statistics {
            num_rows: Precision::Exact(3),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    max_value: Precision::Exact(ScalarValue::from(5i32)),
                    min_value: Precision::Exact(ScalarValue::from(5i32)),
                    sum_value: Precision::Absent,
                    distinct_count: Precision::Absent,
                    byte_size: Precision::Absent,
                },
                ColumnStatistics::new_unknown(),
            ],
        };
        (statistics, schema)
    }

    #[test]
    fn extract_constant_columns_non_null() {
        let (statistics, schema) = constant_int_stats();
        let constants = constant_columns_from_stats(Some(&statistics), &schema);
        assert_eq!(constants.len(), 1);
        assert_eq!(constants.get("a"), Some(&ScalarValue::from(5i32)));
        assert!(!constants.contains_key("b"));
    }

    #[test]
    fn extract_constant_columns_all_null() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, true)]));
        let statistics = Statistics {
            num_rows: Precision::Exact(2),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(2),
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };

        let constants = constant_columns_from_stats(Some(&statistics), &schema);
        assert_eq!(
            constants.get("a"),
            Some(&ScalarValue::Utf8(None)),
            "all-null column should be treated as constant null"
        );
    }

    #[test]
    fn rewrite_projection_to_literals() {
        let (statistics, schema) = constant_int_stats();
        let constants = constant_columns_from_stats(Some(&statistics), &schema);
        let projection = ProjectionExprs::from_indices(&[0, 1], &schema);

        let rewritten = projection
            .try_map_exprs(|expr| replace_columns_with_literals(expr, &constants))
            .unwrap();
        let exprs = rewritten.as_ref();
        assert!(exprs[0].expr.downcast_ref::<Literal>().is_some());
        assert!(exprs[1].expr.downcast_ref::<Column>().is_some());

        // Only column `b` should remain in the projection mask
        assert_eq!(rewritten.column_indices(), vec![1]);
    }

    #[test]
    fn rewrite_physical_expr_literal() {
        let mut constants = ConstantColumns::new();
        constants.insert("a".to_string(), ScalarValue::from(7i32));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));

        let rewritten = replace_columns_with_literals(expr, &constants).unwrap();
        assert!(rewritten.downcast_ref::<Literal>().is_some());
    }

    async fn count_batches_and_rows(
        mut stream: BoxStream<'static, Result<RecordBatch>>,
    ) -> (usize, usize) {
        let mut num_batches = 0;
        let mut num_rows = 0;
        while let Some(Ok(batch)) = stream.next().await {
            num_rows += batch.num_rows();
            num_batches += 1;
        }
        (num_batches, num_rows)
    }

    /// Helper to collect all int32 values from the first column of batches
    async fn collect_int32_values(
        mut stream: BoxStream<'static, Result<RecordBatch>>,
    ) -> Vec<i32> {
        let mut values = vec![];
        while let Some(Ok(batch)) = stream.next().await {
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            for i in 0..array.len() {
                if !array.is_null(i) {
                    values.push(array.value(i));
                }
            }
        }
        values
    }

    async fn write_parquet(
        store: Arc<dyn ObjectStore>,
        filename: &str,
        batch: RecordBatch,
    ) -> usize {
        write_parquet_batches(store, filename, vec![batch], None).await
    }

    /// Write `batch` and return the statistics a collecting `ListingTable`
    /// would attach for `logical_file_schema`, produced by the same
    /// `statistics_from_parquet_metadata` the read path uses.
    ///
    /// Tests about schema evolution have to go through this rather than
    /// hand-build `Statistics`: the shape that function synthesizes for a
    /// logical column the file does not physically contain is the whole
    /// subject, so a hand-built approximation can silently stop matching it.
    async fn write_parquet_with_collected_statistics(
        store: Arc<dyn ObjectStore>,
        filename: &str,
        batch: RecordBatch,
        logical_file_schema: &SchemaRef,
    ) -> (usize, Statistics) {
        let mut out = BytesMut::new().writer();
        {
            let mut writer =
                ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let data = out.into_inner().freeze();
        let data_len = data.len();
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&data)
            .unwrap();
        let statistics = DFParquetMetadata::statistics_from_parquet_metadata(
            &metadata,
            logical_file_schema,
        )
        .unwrap();
        store.put(&Path::from(filename), data.into()).await.unwrap();
        (data_len, statistics)
    }

    /// Write multiple batches to a parquet file with optional writer properties
    async fn write_parquet_batches(
        store: Arc<dyn ObjectStore>,
        filename: &str,
        batches: Vec<RecordBatch>,
        props: Option<WriterProperties>,
    ) -> usize {
        let mut out = BytesMut::new().writer();
        {
            let schema = batches[0].schema();
            let mut writer = ArrowWriter::try_new(&mut out, schema, props).unwrap();
            for batch in batches {
                writer.write(&batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let data = out.into_inner().freeze();
        let data_len = data.len();
        store.put(&Path::from(filename), data.into()).await.unwrap();
        data_len
    }

    fn counter_metric_value(metrics: &ExecutionPlanMetricsSet, name: &str) -> usize {
        metrics
            .clone_inner()
            .sum_by_name(name)
            .map(|metric| match metric {
                MetricValue::Count { count, .. } => count.value(),
                _ => 0,
            })
            .unwrap_or(0)
    }

    fn make_dynamic_expr(expr: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        Arc::new(DynamicFilterPhysicalExpr::new(
            expr.children().into_iter().map(Arc::clone).collect(),
            expr,
        ))
    }

    /// `bytes_processed` reports how much of a file range a scan has finished
    /// with, so every one of these asserts the same invariant: by the time the
    /// stream is dropped it has advanced by exactly the size of the range,
    /// however the scan got there.
    mod bytes_processed {
        use super::*;

        /// Three batches of three rows, each forced into its own row group.
        async fn write_three_row_groups(store: Arc<dyn ObjectStore>) -> (SchemaRef, u64) {
            let batches = vec![
                record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)])).unwrap(),
                record_batch!(("a", Int32, vec![Some(4), Some(5), Some(6)])).unwrap(),
                record_batch!(("a", Int32, vec![Some(7), Some(8), Some(9)])).unwrap(),
            ];
            let schema = batches[0].schema();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(3))
                .build();
            let data_len =
                write_parquet_batches(store, "test.parquet", batches, Some(props)).await;
            (schema, u64::try_from(data_len).unwrap())
        }

        fn bytes_processed(metrics: &ExecutionPlanMetricsSet) -> u64 {
            u64::try_from(counter_metric_value(metrics, "bytes_processed")).unwrap()
        }

        #[tokio::test]
        async fn scanning_a_whole_file_credits_all_of_it() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, data_len) = write_three_row_groups(Arc::clone(&store)).await;
            let file = PartitionedFile::new("test.parquet".to_string(), data_len);
            let metrics = ExecutionPlanMetricsSet::new();

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_metrics(metrics.clone())
                .build();

            let (_, rows) =
                count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;

            assert_eq!(rows, 9);
            assert_eq!(bytes_processed(&metrics), data_len);
        }

        /// Credit lands a row group at a time while the scan runs, rather than
        /// all at once when the file closes — which is what makes this finer
        /// grained than `files_processed`.
        #[tokio::test]
        async fn credit_advances_while_the_scan_runs() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, data_len) = write_three_row_groups(Arc::clone(&store)).await;
            let file = PartitionedFile::new("test.parquet".to_string(), data_len);
            let metrics = ExecutionPlanMetricsSet::new();

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_metrics(metrics.clone())
                .build();

            let mut stream = open_file(&morselizer, file).await.unwrap();
            assert_eq!(
                bytes_processed(&metrics),
                0,
                "nothing is pruned here, so nothing is credited before decoding",
            );

            let mut seen = 0;
            let mut batches = 0;
            while let Some(batch) = stream.next().await {
                batch.unwrap();
                batches += 1;
                let processed = bytes_processed(&metrics);
                assert!(
                    processed > seen,
                    "batch {batches} must have advanced the credit past {seen}, \
                     got {processed}",
                );
                assert!(
                    processed < data_len,
                    "the whole file must not be credited while row groups remain",
                );
                seen = processed;
            }

            assert_eq!(batches, 3, "one batch per row group");
            drop(stream);
            assert_eq!(bytes_processed(&metrics), data_len);
        }

        /// The point of the metric: bytes pruning saved are credited when the
        /// file is opened, not withheld until something is decoded.
        #[tokio::test]
        async fn row_group_pruning_is_credited_before_any_batch_is_read() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, data_len) = write_three_row_groups(Arc::clone(&store)).await;
            let file = PartitionedFile::new("test.parquet".to_string(), data_len);
            let metrics = ExecutionPlanMetricsSet::new();

            // Only the first row group holds values below 4.
            let predicate = logical2physical(&col("a").lt(lit(4)), &schema);
            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .with_row_group_stats_pruning(true)
                .with_metrics(metrics.clone())
                .build();

            let stream = open_file(&morselizer, file).await.unwrap();
            let pruned_at_open = bytes_processed(&metrics);
            assert!(
                pruned_at_open > 0,
                "the two pruned row groups must be credited at open, before any \
                 batch is decoded, since that is the progress `files_processed` misses",
            );

            let (_, rows) = count_batches_and_rows(stream).await;
            assert_eq!(rows, 3);
            assert_eq!(bytes_processed(&metrics), data_len);
        }

        /// A file pruned by a dynamic filter never loads its footer, so its
        /// whole size is credited from the plan-time file size.
        #[tokio::test]
        async fn a_file_pruned_before_open_credits_its_whole_size() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, data_len) = write_three_row_groups(Arc::clone(&store)).await;
            let file = PartitionedFile::new("test.parquet".to_string(), data_len)
                .with_statistics(Arc::new(
                    Statistics::new_unknown(&schema).add_column_statistics(
                        ColumnStatistics::new_unknown()
                            .with_min_value(Precision::Exact(ScalarValue::Int32(Some(1))))
                            .with_max_value(Precision::Exact(ScalarValue::Int32(Some(9))))
                            .with_null_count(Precision::Exact(0)),
                    ),
                ));
            let metrics = ExecutionPlanMetricsSet::new();

            // No row in the file can match, so file-level pruning skips it
            // without reading anything.
            let predicate =
                make_dynamic_expr(logical2physical(&col("a").gt(lit(100)), &schema));
            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .with_metrics(metrics.clone())
                .build();

            let (_, rows) =
                count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;

            assert_eq!(rows, 0);
            assert_eq!(
                counter_metric_value(&metrics, "bytes_scanned"),
                0,
                "the file must have been pruned without being read",
            );
            assert_eq!(bytes_processed(&metrics), data_len);
        }

        /// A file split into byte ranges for parallelism: each range credits its
        /// own size and no more, so the ranges add up to the file exactly rather
        /// than each claiming all of it. The split falls just after row group 1
        /// starts, where the assignments disagree on which range reads it.
        #[tokio::test]
        async fn each_range_of_a_split_file_credits_only_its_own_bytes() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, data_len) = write_three_row_groups(Arc::clone(&store)).await;
            let file = PartitionedFile::new("test.parquet".to_string(), data_len);
            let metadata = DFParquetMetadata::new(store.as_ref(), &file.object_meta)
                .fetch_metadata()
                .await
                .unwrap();
            let rg1_start = metadata.row_group(1).column(0).byte_range().0;
            let split = i64::try_from(rg1_start).unwrap() + 1;
            let ranges = [(0, split), (split, i64::try_from(data_len).unwrap())];

            for (assignment, expected) in [
                (RowGroupRangeAssignment::StartOffset, [1..=6, 7..=9]),
                (RowGroupRangeAssignment::Midpoint, [1..=3, 4..=9]),
            ] {
                for ((start, end), expected) in ranges.into_iter().zip(expected) {
                    let file = PartitionedFile::new_with_range(
                        "test.parquet".to_string(),
                        data_len,
                        start,
                        end,
                    );
                    let expected_bytes = file.effective_size();
                    let metrics = ExecutionPlanMetricsSet::new();
                    let morselizer = ParquetMorselizerBuilder::new()
                        .with_store(Arc::clone(&store))
                        .with_schema(Arc::clone(&schema))
                        .with_projection_indices(&[0])
                        .with_metrics(metrics.clone())
                        .with_row_group_range_assignment(assignment)
                        .build();

                    let stream = open_file(&morselizer, file).await.unwrap();
                    assert_eq!(
                        bytes_processed(&metrics),
                        0,
                        "{assignment} range [{start}, {end}) must credit nothing at \
                         open: it reads every row group it owns",
                    );
                    assert_eq!(
                        collect_int32_values(stream).await,
                        expected.collect::<Vec<_>>(),
                        "{assignment} range [{start}, {end})",
                    );
                    assert_eq!(
                        bytes_processed(&metrics),
                        expected_bytes,
                        "{assignment} range [{start}, {end}) must credit exactly its own length",
                    );
                }
            }
        }

        /// A file that cannot be opened at all is still a file the scan is done
        /// with. `files_processed` counts one under `OnError::Skip`, so its
        /// byte-granular counterpart has to agree — otherwise a scan that
        /// skipped a corrupt file could never reach 100%.
        #[tokio::test]
        async fn a_file_that_fails_to_open_still_credits_its_range() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, _) = write_three_row_groups(Arc::clone(&store)).await;

            // Not a parquet file at all, so reading the footer fails long
            // before a stream — and so before a `ByteProgress` would exist if
            // one were only built alongside the decoder.
            let garbage = vec![b'x'; 512];
            let data_len = u64::try_from(garbage.len()).unwrap();
            store
                .put(&Path::from("corrupt.parquet"), garbage.into())
                .await
                .unwrap();

            let file = PartitionedFile::new("corrupt.parquet".to_string(), data_len);
            let metrics = ExecutionPlanMetricsSet::new();

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(schema)
                .with_projection_indices(&[0])
                .with_metrics(metrics.clone())
                .build();

            let opened = open_file(&morselizer, file).await;
            assert!(opened.is_err(), "a non-parquet file must fail to open");
            assert_eq!(bytes_processed(&metrics), data_len);
        }

        /// A scan that stops early still ends up crediting the whole range, so a
        /// consumer dividing by the plan's byte total is not left permanently
        /// short of 100%.
        #[tokio::test]
        async fn a_limit_that_ends_the_scan_early_still_credits_the_range() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, data_len) = write_three_row_groups(Arc::clone(&store)).await;
            let file = PartitionedFile::new("test.parquet".to_string(), data_len);
            let metrics = ExecutionPlanMetricsSet::new();

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_limit(2)
                .with_metrics(metrics.clone())
                .build();

            let (_, rows) =
                count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;

            assert_eq!(rows, 2);
            assert_eq!(bytes_processed(&metrics), data_len);
        }
    }

    #[tokio::test]
    async fn test_prune_on_statistics() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(
            ("a", Int32, vec![Some(1), Some(2), Some(2)]),
            ("b", Float32, vec![Some(1.0), Some(2.0), None])
        )
        .unwrap();

        let data_size =
            write_parquet(Arc::clone(&store), "test.parquet", batch.clone()).await;

        let schema = batch.schema();
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        )
        .with_statistics(Arc::new(
            Statistics::new_unknown(&schema)
                .add_column_statistics(ColumnStatistics::new_unknown())
                .add_column_statistics(
                    ColumnStatistics::new_unknown()
                        .with_min_value(Precision::Exact(ScalarValue::Float32(Some(1.0))))
                        .with_max_value(Precision::Exact(ScalarValue::Float32(Some(2.0))))
                        .with_null_count(Precision::Exact(1)),
                ),
        ));

        let make_opener = |predicate| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0, 1])
                .with_predicate(predicate)
                .with_row_group_stats_pruning(true)
                .build()
        };

        // A filter on "a" should not exclude any rows even if it matches the data
        let expr = col("a").eq(lit(1));
        let predicate = logical2physical(&expr, &schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);

        // A filter on `b = 5.0` should exclude all rows
        let expr = col("b").eq(lit(ScalarValue::Float32(Some(5.0))));
        let predicate = logical2physical(&expr, &schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);
    }

    #[tokio::test]
    async fn test_no_morsel_when_every_row_group_is_pruned() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let batches = vec![
            record_batch!(("a", Int32, vec![0, 2, 4])).unwrap(),
            record_batch!(("a", Int32, vec![0, 2, 4])).unwrap(),
        ];
        let schema = batches[0].schema();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(3))
            .set_bloom_filter_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let data_size = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            batches,
            Some(props),
        )
        .await;
        let file = PartitionedFile::new("test.parquet".to_string(), data_size as u64);

        let morsels = |expr: Expr| {
            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_predicate(logical2physical(&expr, &schema))
                .with_row_group_stats_pruning(true)
                .with_enable_bloom_filter(true)
                .build();
            let file = file.clone();
            async move { count_morsels(&morselizer, file).await.unwrap() }
        };

        // Statistics prune both row groups.
        assert_eq!(morsels(col("a").gt(lit(10))).await, 0);
        // Statistics keep both row groups; their Bloom filters prune both.
        assert_eq!(morsels(col("a").eq(lit(1))).await, 0);
        assert_eq!(morsels(col("a").eq(lit(2))).await, 1);
    }

    #[tokio::test]
    async fn test_prune_on_partition_statistics_with_dynamic_expression() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)])).unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "part=1/file.parquet", batch.clone()).await;

        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(
            "part=1/file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        file.partition_values = vec![ScalarValue::Int32(Some(1))];

        let table_schema = Arc::new(Schema::new(vec![
            Field::new("part", DataType::Int32, false),
            Field::new("a", DataType::Int32, false),
        ]));

        let table_schema_for_opener = TableSchemaBuilder::from(&file_schema)
            .with_table_partition_cols(vec![Arc::new(Field::new(
                "part",
                DataType::Int32,
                false,
            ))])
            .build();
        let make_opener = |predicate| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema_for_opener.clone())
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .with_row_group_stats_pruning(true)
                .build()
        };

        // Filter should match the partition value
        let expr = col("part").eq(lit(1));
        // Mark the expression as dynamic even if it's not to force partition pruning to happen
        // Otherwise we assume it already happened at the planning stage and won't re-do the work here
        let predicate = make_dynamic_expr(logical2physical(&expr, &table_schema));
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);

        // Filter should not match the partition value
        let expr = col("part").eq(lit(2));
        // Mark the expression as dynamic even if it's not to force partition pruning to happen
        // Otherwise we assume it already happened at the planning stage and won't re-do the work here
        let predicate = make_dynamic_expr(logical2physical(&expr, &table_schema));
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);
    }

    #[tokio::test]
    async fn test_prune_on_partition_values_and_file_statistics() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(
            ("a", Int32, vec![Some(1), Some(2), Some(3)]),
            ("b", Float64, vec![Some(1.0), Some(2.0), None])
        )
        .unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "part=1/file.parquet", batch.clone()).await;
        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(
            "part=1/file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        file.partition_values = vec![ScalarValue::Int32(Some(1))];
        file.statistics = Some(Arc::new(
            Statistics::new_unknown(&file_schema)
                .add_column_statistics(ColumnStatistics::new_unknown())
                .add_column_statistics(
                    ColumnStatistics::new_unknown()
                        .with_min_value(Precision::Exact(ScalarValue::Float64(Some(1.0))))
                        .with_max_value(Precision::Exact(ScalarValue::Float64(Some(2.0))))
                        .with_null_count(Precision::Exact(1)),
                ),
        ));
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("part", DataType::Int32, false),
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Float32, true),
        ]));
        let table_schema_for_opener = TableSchemaBuilder::from(&file_schema)
            .with_table_partition_cols(vec![Arc::new(Field::new(
                "part",
                DataType::Int32,
                false,
            ))])
            .build();
        let make_opener = |predicate| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema_for_opener.clone())
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .with_row_group_stats_pruning(true)
                .build()
        };

        // Filter should match the partition value and file statistics
        let expr = col("part").eq(lit(1)).and(col("b").eq(lit(1.0)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);

        // Should prune based on partition value but not file statistics
        let expr = col("part").eq(lit(2)).and(col("b").eq(lit(1.0)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);

        // Should prune based on file statistics but not partition value
        let expr = col("part").eq(lit(1)).and(col("b").eq(lit(7.0)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);

        // Should prune based on both partition value and file statistics
        let expr = col("part").eq(lit(2)).and(col("b").eq(lit(7.0)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);
    }

    /// Row groups this scan skipped through statistics pruning.
    ///
    /// The row count alone cannot tell "pruned" from "scanned, then
    /// row-filtered" — both yield zero rows — so the tests around
    /// constant-column substitution assert on this metric instead.
    fn pruned_row_groups_statistics(metrics: &ExecutionPlanMetricsSet) -> usize {
        metrics
            .clone_inner()
            .iter()
            .find_map(|m| match m.value() {
                MetricValue::PruningMetrics {
                    name,
                    pruning_metrics,
                } if name == "row_groups_pruned_statistics" => {
                    Some(pruning_metrics.pruned())
                }
                _ => None,
            })
            .expect("row_groups_pruned_statistics metric is emitted")
    }

    /// Bloom pruning counters after a scan, as `(pruned, matched)`.
    ///
    /// Direct `MetricsSet` lookup, not plan display: idle Bloom metrics are
    /// omitted from displayed plans even when the counters remain registered.
    ///
    /// Opening one file still registers this name more than once:
    /// `prepare_open_file` creates `ParquetFileMetrics`, and each
    /// `ParquetFileReaderFactory::create_reader` call (initial reader plus
    /// Bloom replacement reader) creates another independent set. Sum the
    /// counters the same way `MetricsSet::sum_by_name` aggregates pruning
    /// metrics. Only the opener's set is incremented by Bloom pruning; the
    /// reader copies stay at zero.
    fn bloom_filter_pruning_metrics(metrics: &ExecutionPlanMetricsSet) -> (usize, usize) {
        use datafusion_physical_plan::metrics::MetricValue;
        match metrics
            .clone_inner()
            .sum_by_name("row_groups_pruned_bloom_filter")
        {
            Some(MetricValue::PruningMetrics {
                pruning_metrics, ..
            }) => (pruning_metrics.pruned(), pruning_metrics.matched()),
            Some(_) => panic!("row_groups_pruned_bloom_filter is not a pruning metric"),
            None => panic!("row_groups_pruned_bloom_filter metric is registered"),
        }
    }

    #[tokio::test]
    async fn test_prune_all_null_column_equality_from_file_statistics() {
        // Regression: a column whose file statistics say every value is
        // NULL cannot satisfy `col = <literal>`, so the file's row groups
        // must be pruned. Constant-column substitution folds the all-NULL
        // column to a NULL literal, collapsing the predicate to a
        // constant; the opener has to recognise that and skip the row
        // groups, rather than lose the pruning because the substituted
        // predicate no longer references any column.
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(
            ("a", Int32, vec![Some(1), Some(2), Some(3)]),
            ("b", Utf8, vec![None::<&str>, None, None])
        )
        .unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "file.parquet", batch.clone()).await;
        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(
            "file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        // Statistics as a collecting `ListingTable` would supply them: the
        // `b` column's null count equals the row count, i.e. every value is
        // NULL. (`new_unknown` pre-fills one entry per field, so overwrite
        // rather than append.)
        let mut statistics = Statistics::new_unknown(&file_schema);
        statistics.num_rows = Precision::Exact(3);
        statistics.column_statistics[1].null_count = Precision::Exact(3);
        file.statistics = Some(Arc::new(statistics));
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ]));
        let table_schema_for_opener = TableSchemaBuilder::from(&file_schema).build();
        let make_opener = |predicate, metrics: ExecutionPlanMetricsSet| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema_for_opener.clone())
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .with_row_group_stats_pruning(true)
                .with_metrics(metrics)
                .build()
        };

        // `b = 'x'` cannot match: every `b` is NULL, so the file's one row
        // group is pruned from statistics rather than read and filtered.
        let metrics = ExecutionPlanMetricsSet::new();
        let expr = col("b").eq(lit("x"));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate, metrics.clone());
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (_, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_rows, 0);
        assert_eq!(
            pruned_row_groups_statistics(&metrics),
            1,
            "an all-NULL column cannot satisfy equality: the row group must be pruned"
        );

        // A predicate the statistics cannot disprove still reads the file,
        // so the skip above is not simply "prune everything".
        let metrics = ExecutionPlanMetricsSet::new();
        let expr = col("a").eq(lit(2));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate, metrics.clone());
        let stream = open_file(&opener, file).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);
        assert_eq!(pruned_row_groups_statistics(&metrics), 0);
    }

    #[tokio::test]
    async fn test_prune_exact_constant_column_false_predicate_from_file_statistics() {
        // The `false` half of the branch above, which the all-NULL case
        // only covers for NULL: exact min == max statistics prove `a`
        // constant, so `a = <other literal>` folds to `false` and the row
        // group is pruned on that proof.
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(("a", Int32, vec![Some(7), Some(7), Some(7)])).unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "file.parquet", batch.clone()).await;
        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(
            "file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        let mut statistics = Statistics::new_unknown(&file_schema);
        statistics.num_rows = Precision::Exact(3);
        statistics.column_statistics[0].null_count = Precision::Exact(0);
        statistics.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Int32(Some(7)));
        statistics.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int32(Some(7)));
        file.statistics = Some(Arc::new(statistics));
        let table_schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let table_schema_for_opener = TableSchemaBuilder::from(&file_schema).build();

        let metrics = ExecutionPlanMetricsSet::new();
        let expr = col("a").eq(lit(8));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_table_schema(table_schema_for_opener)
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_row_group_stats_pruning(true)
            .with_metrics(metrics.clone())
            .build();
        let stream = open_file(&opener, file).await.unwrap();
        let (_, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_rows, 0);
        assert_eq!(
            pruned_row_groups_statistics(&metrics),
            1,
            "a column statistics prove constant cannot equal a different literal: \
             the row group must be pruned"
        );
    }

    #[tokio::test]
    async fn test_no_prune_when_missing_column_collapses_mixed_predicate() {
        // A stats-derived constant appearing in the predicate is not proof
        // that the statistics are what made it unsatisfiable. Here `a = 1`
        // is proven true by statistics and folds away, and the collapse to
        // NULL comes from `b = 2` — a column this file does not have. That
        // is the schema-evolution path, which deliberately scans and
        // row-filters rather than pruning, so the statistics branch must not
        // fire.
        //
        // The statistics come from `statistics_from_parquet_metadata` rather
        // than being hand-built, because the shape that matters is the one it
        // synthesizes for a missing column: `Exact(null)` min/max and an
        // `Exact(num_rows)` null count, indistinguishable from a present
        // all-NULL column. Hand-building anything weaker (leaving `b`
        // unknown, say) stops `b` from ever becoming a constant, and the test
        // then passes without exercising this path at all.
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // The file has only `a`; `b` is in the table schema but missing
        // from this file.
        let batch = record_batch!(("a", Int32, vec![Some(1), Some(1), Some(1)])).unwrap();
        let physical_schema = batch.schema();
        let logical_file_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, true),
        ]));
        let (data_size, statistics) = write_parquet_with_collected_statistics(
            Arc::clone(&store),
            "file.parquet",
            batch,
            &logical_file_schema,
        )
        .await;
        let mut file = PartitionedFile::new(
            "file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        // Assert the premise instead of trusting it: if collection ever stops
        // representing the absent `b` as an all-NULL column, this test is no
        // longer covering the case it is named for and should say so loudly.
        assert_eq!(
            statistics.column_statistics[1].null_count,
            Precision::Exact(3),
            "collection must still report the absent column as all NULL for \
             this test to exercise the missing-column path"
        );
        file.statistics = Some(Arc::new(statistics));
        let table_schema_for_opener =
            TableSchemaBuilder::from(&logical_file_schema).build();

        let metrics = ExecutionPlanMetricsSet::new();
        let expr = col("a").eq(lit(1)).and(col("b").eq(lit(2)));
        let predicate = logical2physical(&expr, &logical_file_schema);
        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_table_schema(table_schema_for_opener)
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_row_group_stats_pruning(true)
            .with_metrics(metrics.clone())
            .build();
        let stream = open_file(&opener, file).await.unwrap();
        let (_, num_rows) = count_batches_and_rows(stream).await;
        // The row group is read and its rows handed up for the filter above
        // to apply, which is the missing-column path this test protects.
        assert_eq!(
            num_rows, 3,
            "the file must be scanned, not pruned, on the missing-column path"
        );
        assert_eq!(
            pruned_row_groups_statistics(&metrics),
            0,
            "the collapse came from the missing column, not from file \
             statistics: the statistics branch must not claim the prune"
        );
        // Guard against the file schema drifting: `b` really is absent.
        assert!(physical_schema.field_with_name("b").is_err());
    }

    #[tokio::test]
    async fn test_prune_when_present_all_null_column_collapses_mixed_predicate() {
        // The mirror of the test above, and the reason its fix cannot simply
        // be "never trust a NULL constant". Identical predicate, identical
        // statistics source, one difference: `b` is physically in the file
        // and genuinely all NULL. The collapse is then real proof about this
        // file's contents, so the row group must still be pruned.
        //
        // Collected statistics describe these two files identically — an
        // `Exact(null)` min/max and an `Exact(num_rows)` null count for `b`
        // either way — which is exactly why the decision has to wait for the
        // physical file schema.
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(
            ("a", Int32, vec![Some(1), Some(1), Some(1)]),
            ("b", Int32, vec![None::<i32>, None, None])
        )
        .unwrap();
        let physical_schema = batch.schema();
        let logical_file_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, true),
        ]));
        let (data_size, statistics) = write_parquet_with_collected_statistics(
            Arc::clone(&store),
            "file.parquet",
            batch,
            &logical_file_schema,
        )
        .await;
        let mut file = PartitionedFile::new(
            "file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        assert_eq!(
            statistics.column_statistics[1].null_count,
            Precision::Exact(3),
            "the present `b` must collect as all NULL, so that it is \
             indistinguishable from the absent `b` in the test above"
        );
        file.statistics = Some(Arc::new(statistics));
        let table_schema_for_opener =
            TableSchemaBuilder::from(&logical_file_schema).build();

        let metrics = ExecutionPlanMetricsSet::new();
        let expr = col("a").eq(lit(1)).and(col("b").eq(lit(2)));
        let predicate = logical2physical(&expr, &logical_file_schema);
        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_table_schema(table_schema_for_opener)
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_row_group_stats_pruning(true)
            .with_metrics(metrics.clone())
            .build();
        let stream = open_file(&opener, file).await.unwrap();
        let (_, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_rows, 0);
        assert_eq!(
            pruned_row_groups_statistics(&metrics),
            1,
            "the all-NULL column is really in the file: the statistics do \
             prove the predicate unsatisfiable and must prune"
        );
        // Guard against the file schema drifting: `b` really is present.
        assert!(physical_schema.field_with_name("b").is_ok());
    }

    #[tokio::test]
    async fn test_prune_on_partition_value_and_data_value() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // Note: number 3 is missing!
        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(4)])).unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "part=1/file.parquet", batch.clone()).await;

        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(
            "part=1/file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        file.partition_values = vec![ScalarValue::Int32(Some(1))];

        let table_schema = Arc::new(Schema::new(vec![
            Field::new("part", DataType::Int32, false),
            Field::new("a", DataType::Int32, false),
        ]));

        let table_schema_for_opener = TableSchemaBuilder::from(&file_schema)
            .with_table_partition_cols(vec![Arc::new(Field::new(
                "part",
                DataType::Int32,
                false,
            ))])
            .build();
        let make_opener = |predicate| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema_for_opener.clone())
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .with_pushdown_filters(true) // note that this is true!
                .with_reorder_filters(true)
                .build()
        };

        // Filter should match the partition value and data value
        let expr = col("part").eq(lit(1)).or(col("a").eq(lit(1)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);

        // Filter should match the partition value but not the data value
        let expr = col("part").eq(lit(1)).or(col("a").eq(lit(3)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);

        // Filter should not match the partition value but match the data value
        let expr = col("part").eq(lit(2)).or(col("a").eq(lit(1)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 1);

        // Filter should not match the partition value or the data value
        let expr = col("part").eq(lit(2)).or(col("a").eq(lit(3)));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);
    }

    /// Test that if the filter is not a dynamic filter and we have no stats we don't do extra pruning work at the file level.
    #[tokio::test]
    async fn test_opener_pruning_skipped_on_static_filters() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)])).unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "part=1/file.parquet", batch.clone()).await;

        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(
            "part=1/file.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );
        file.partition_values = vec![ScalarValue::Int32(Some(1))];
        file.statistics = Some(Arc::new(
            Statistics::default().add_column_statistics(
                ColumnStatistics::new_unknown()
                    .with_min_value(Precision::Exact(ScalarValue::Int32(Some(1))))
                    .with_max_value(Precision::Exact(ScalarValue::Int32(Some(3))))
                    .with_null_count(Precision::Exact(0)),
            ),
        ));

        let table_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("part", DataType::Int32, false),
        ]));

        let table_schema_for_opener = TableSchemaBuilder::from(&file_schema)
            .with_table_partition_cols(vec![Arc::new(Field::new(
                "part",
                DataType::Int32,
                false,
            ))])
            .build();
        let make_opener = |predicate| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema_for_opener.clone())
                .with_projection_indices(&[0])
                .with_predicate(predicate)
                .build()
        };

        // This filter could prune based on statistics, but since it's not dynamic it's not applied for pruning
        // (the assumption is this happened already at planning time)
        let expr = col("a").eq(lit(42));
        let predicate = logical2physical(&expr, &table_schema);
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);

        // If we make the filter dynamic, it should prune.
        // This allows dynamic filters to prune partitions/files even if they are populated late into execution.
        let predicate = make_dynamic_expr(logical2physical(&expr, &table_schema));
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);

        // If we have a filter that touches partition columns only and is dynamic, it should prune even if there are no stats.
        file.statistics = Some(Arc::new(Statistics::new_unknown(&file_schema)));
        let expr = col("part").eq(lit(2));
        let predicate = make_dynamic_expr(logical2physical(&expr, &table_schema));
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);

        // Similarly a filter that combines partition and data columns should prune even if there are no stats.
        let expr = col("part").eq(lit(2)).and(col("a").eq(lit(42)));
        let predicate = make_dynamic_expr(logical2physical(&expr, &table_schema));
        let opener = make_opener(predicate);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let (num_batches, num_rows) = count_batches_and_rows(stream).await;
        assert_eq!(num_batches, 0);
        assert_eq!(num_rows, 0);
    }

    #[tokio::test]
    async fn test_opener_prioritizes_partitioned_file_schema() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let batch = record_batch!(
            ("a", Int32, vec![Some(1), Some(2), Some(2)]),
            ("b", Float32, vec![Some(1.0), Some(2.0), None])
        )
        .unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "test.parquet", batch.clone()).await;

        let schema = batch.schema();
        let query_file = async |schema: SchemaRef| -> Result<(usize, usize)> {
            let file = PartitionedFile::new(
                "test.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            )
            .with_arrow_schema(schema.clone());

            let predicate = logical2physical(&col("a").eq(lit(1)), &schema);
            let opener = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_predicate(predicate)
                .build();

            let stream = open_file(&opener, file.clone()).await?;
            Ok(count_batches_and_rows(stream).await)
        };

        let (num_batches, num_rows) =
            query_file(schema.clone()).await.expect("query_file");
        assert_eq!(num_batches, 1);
        assert_eq!(num_rows, 3);

        let mismatching_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Float64, true),
        ]);
        assert_eq!(
            query_file(SchemaRef::new(mismatching_schema))
                .await
                .unwrap_err()
                .message(),
            "Arrow: Incompatible supplied Arrow schema: data type mismatch for field b: requested Float64 but found Float32"
        );
    }

    #[derive(Debug, Default)]
    struct EnumSchemaProvider(AtomicUsize);

    impl ParquetFileSchemaProvider for EnumSchemaProvider {
        fn schema(&self, parquet_schema: &SchemaDescriptor) -> Result<SchemaRef> {
            self.0.fetch_add(1, Ordering::Relaxed);
            let schema = parquet_to_arrow_schema(parquet_schema, None)?;
            let DataType::Struct(fields) = schema.field(1).data_type() else {
                return internal_err!("expected a nested test schema");
            };
            let fields = fields
                .iter()
                .zip(parquet_schema.columns().iter().skip(1))
                .map(|(field, column)| {
                    if column.converted_type() == ConvertedType::ENUM {
                        Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
                    } else {
                        Arc::clone(field)
                    }
                })
                .collect::<arrow::datatypes::Fields>();
            Ok(Arc::new(Schema::new(vec![
                schema.field(0).clone(),
                schema
                    .field(1)
                    .clone()
                    .with_data_type(DataType::Struct(fields)),
            ])))
        }
    }

    /// Write an ENUM beside raw bytes that are deliberately invalid UTF-8.
    async fn write_enum_file(
        store: &dyn ObjectStore,
        name: &str,
        extra_field: bool,
        props: WriterProperties,
    ) -> (PartitionedFile, SchemaRef) {
        let extra = if extra_field {
            "required int32 extra;"
        } else {
            ""
        };
        let schema = Arc::new(
            parse_message_type(&format!(
                "message test {{ required int32 id; required group nested {{
                required binary e (ENUM); required binary b; {extra}
            }} }}"
            ))
            .unwrap(),
        );
        let arrow_schema = EnumSchemaProvider::default()
            .schema(&SchemaDescriptor::new(Arc::clone(&schema)))
            .unwrap();
        let mut bytes = Vec::new();
        let mut writer =
            SerializedFileWriter::new(&mut bytes, schema, Arc::new(props)).unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        let mut column = row_group.next_column().unwrap().unwrap();
        column
            .typed::<ParquetInt32Type>()
            .write_batch(&[1, 2, 3], None, None)
            .unwrap();
        column.close().unwrap();
        for values in [
            vec![
                ByteArray::from("a"),
                ByteArray::from("b"),
                ByteArray::from("c"),
            ],
            vec![ByteArray::from(vec![0xff, 0x00]); 3],
        ] {
            let mut column = row_group.next_column().unwrap().unwrap();
            column
                .typed::<ByteArrayType>()
                .write_batch(&values, None, None)
                .unwrap();
            column.close().unwrap();
        }
        if extra_field {
            let mut column = row_group.next_column().unwrap().unwrap();
            column
                .typed::<ParquetInt32Type>()
                .write_batch(&[10, 20, 30], None, None)
                .unwrap();
            column.close().unwrap();
        }
        row_group.close().unwrap();
        writer.close().unwrap();
        let path = Path::from(name);
        store.put(&path, bytes.into()).await.unwrap();
        (
            PartitionedFile::from(store.head(&path).await.unwrap()),
            arrow_schema,
        )
    }

    fn invalid_arrow_hint() -> parquet::file::properties::WriterPropertiesBuilder {
        WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "ARROW:schema".to_string(),
                "invalid schema".to_string(),
            )]))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(1)
            .set_write_batch_size(1)
    }

    #[tokio::test]
    async fn test_schema_provider_lazy_nested_scans() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (file1, schema) = write_enum_file(
            store.as_ref(),
            "one.parquet",
            false,
            invalid_arrow_hint().build(),
        )
        .await;
        let (file2, _) = write_enum_file(
            store.as_ref(),
            "two.parquet",
            true,
            invalid_arrow_hint().build(),
        )
        .await;
        let cache: Arc<FileMetadataCache> = Arc::new(DefaultCache::new(1024 * 1024));
        let provider = Arc::new(EnumSchemaProvider::default());
        let source = ParquetSource::new(Arc::clone(&schema))
            .with_schema_provider(provider.clone())
            .with_parquet_file_reader_factory(Arc::new(
                CachedParquetFileReaderFactory::new(
                    Arc::clone(&store),
                    Arc::clone(&cache),
                ),
            ))
            .with_predicate(logical2physical(
                &get_field(col("nested"), "e").eq(lit("b")),
                &schema,
            ))
            .with_pushdown_filters(true)
            .with_enable_page_index(true)
            .with_batch_size(1024);
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::clone(&source),
        )
        .build();
        let morselizer = source
            .create_morselizer(Arc::clone(&store), &config, 0)
            .unwrap();
        assert_eq!(provider.0.load(Ordering::Relaxed), 0);
        for pass in 0..2 {
            for file in [&file1, &file2] {
                let batches = open_file(morselizer.as_ref(), file.clone())
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let batch = arrow::compute::concat_batches(&schema, &batches).unwrap();
                assert_eq!(batch.num_rows(), 1);
                assert_eq!(batch.schema(), schema);
                let nested = batch.column(1).as_struct();
                let e = nested.column(0).as_string::<i32>();
                let b = nested.column(1).as_binary::<i32>();
                assert_eq!(e.value(0), "b");
                assert_eq!(b.value(0), &[0xff, 0x00]);
            }
            assert_eq!(provider.0.load(Ordering::Relaxed), (pass + 1) * 2);
        }
    }

    #[tokio::test]
    async fn test_schema_provider_preserves_metadata_and_precedence() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (file, schema) = write_enum_file(
            store.as_ref(),
            "test.parquet",
            false,
            invalid_arrow_hint().build(),
        )
        .await;
        let cache: Arc<FileMetadataCache> = Arc::new(DefaultCache::new(1024 * 1024));
        let original = DFParquetMetadata::new(store.as_ref(), &file.object_meta)
            .with_file_metadata_cache(Some(Arc::clone(&cache)))
            .with_page_index_policy(Some(PageIndexPolicy::Optional))
            .fetch_metadata()
            .await
            .unwrap();
        assert!(
            original
                .page_index()
                .is_some_and(|page_index| page_index.is_complete())
        );
        let mut opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_parquet_file_reader_factory(Arc::new(
                CachedParquetFileReaderFactory::new(
                    Arc::clone(&store),
                    Arc::clone(&cache),
                ),
            ))
            .build();
        // The default scan still rejects an invalid advisory Arrow hint.
        assert!(
            opener
                .prepare_open_file(file.clone())
                .unwrap()
                .load()
                .await
                .is_err()
        );
        opener.schema_provider = Some(Arc::new(EnumSchemaProvider::default()));
        for _ in 0..2 {
            let loaded = opener
                .prepare_open_file(file.clone())
                .unwrap()
                .load()
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&original, loaded.reader_metadata.metadata()));
            assert_eq!(loaded.reader_metadata.schema(), &schema);
            let prepared = loaded.prepare_filters().unwrap();
            assert!(Arc::ptr_eq(
                &original,
                prepared.loaded.reader_metadata.metadata()
            ));
        }
        let cached = cache.get(&file.object_meta.location).unwrap();
        let cached = cached
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
            .unwrap();
        assert!(Arc::ptr_eq(&original, cached.parquet_metadata()));

        #[derive(Debug)]
        struct RejectSchema;
        impl ParquetFileSchemaProvider for RejectSchema {
            fn schema(&self, _: &SchemaDescriptor) -> Result<SchemaRef> {
                exec_err!("schema policy rejected file")
            }
        }
        opener.schema_provider = Some(Arc::new(RejectSchema));
        let err = opener
            .prepare_open_file(file.clone())
            .unwrap()
            .load()
            .await
            .err()
            .unwrap();
        assert_contains!(err.to_string(), "schema policy rejected file");
        // Explicit schemas skip the provider, but still undergo Arrow validation.
        let loaded = opener
            .prepare_open_file(file.clone().with_arrow_schema(Arc::clone(&schema)))
            .unwrap()
            .load()
            .await
            .unwrap();
        assert_eq!(loaded.reader_metadata.schema(), &schema);
        let incompatible = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Float64, false),
            schema.field(1).clone(),
        ]));
        let err = opener
            .prepare_open_file(file.clone().with_arrow_schema(Arc::clone(&incompatible)))
            .unwrap()
            .load()
            .await
            .err()
            .unwrap();
        assert_contains!(err.to_string(), "Incompatible supplied Arrow schema");

        #[derive(Debug)]
        struct FixedSchema(SchemaRef);
        impl ParquetFileSchemaProvider for FixedSchema {
            fn schema(&self, _: &SchemaDescriptor) -> Result<SchemaRef> {
                Ok(Arc::clone(&self.0))
            }
        }
        opener.schema_provider = Some(Arc::new(FixedSchema(incompatible)));
        let err = opener
            .prepare_open_file(file)
            .unwrap()
            .load()
            .await
            .err()
            .unwrap();
        assert_contains!(err.to_string(), "Incompatible supplied Arrow schema");
    }

    #[cfg(feature = "parquet_encryption")]
    #[tokio::test]
    async fn test_schema_provider_encrypted_scan() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let footer_key = b"0123456789012345".to_vec();
        let column_key = b"1234567890123450".to_vec();
        for plaintext_footer in [false, true] {
            let encrypt = FileEncryptionProperties::builder(footer_key.clone())
                .with_plaintext_footer(plaintext_footer)
                .with_column_key("nested.e", column_key.clone())
                .build()
                .unwrap();
            let decrypt = FileDecryptionProperties::builder(footer_key.clone())
                .with_column_key("nested.e", column_key.clone())
                .build()
                .unwrap();
            let (file, schema) = write_enum_file(
                store.as_ref(),
                "encrypted.parquet",
                false,
                invalid_arrow_hint()
                    .with_file_encryption_properties(encrypt)
                    .build(),
            )
            .await;
            let cache: Arc<FileMetadataCache> = Arc::new(DefaultCache::new(1024 * 1024));
            let mut opener = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_predicate(logical2physical(&col("id").eq(lit(2i32)), &schema))
                .with_pushdown_filters(true)
                .with_enable_page_index(true)
                .with_parquet_file_reader_factory(Arc::new(
                    CachedParquetFileReaderFactory::new(
                        Arc::clone(&store),
                        Arc::clone(&cache),
                    ),
                ))
                .build();
            opener.file_decryption_properties = Some(decrypt);
            opener.schema_provider = Some(Arc::new(EnumSchemaProvider::default()));
            let batches = open_file(&opener, file.clone())
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let batch = arrow::compute::concat_batches(&schema, &batches).unwrap();
            assert_eq!(batch.num_rows(), 1);
            let nested = batch.column(1).as_struct();
            assert_eq!(nested.column(0).as_string::<i32>().value(0), "b");
            let page_pruning = opener
                .metrics
                .clone_inner()
                .sum_by_name("page_index_rows_pruned")
                .unwrap();
            let MetricValue::PruningMetrics {
                pruning_metrics, ..
            } = page_pruning
            else {
                panic!("expected page pruning metrics");
            };
            assert_eq!(pruning_metrics.pruned(), 2);
            assert!(
                cache.get(&file.object_meta.location).is_none(),
                "encrypted metadata must not enter the shared cache"
            );
        }
    }

    #[tokio::test]
    async fn test_reverse_scan_row_groups() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // Create multiple batches to ensure multiple row groups
        let batch1 =
            record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)])).unwrap();
        let batch2 =
            record_batch!(("a", Int32, vec![Some(4), Some(5), Some(6)])).unwrap();
        let batch3 =
            record_batch!(("a", Int32, vec![Some(7), Some(8), Some(9)])).unwrap();

        // Write parquet file with multiple row groups
        // Force small row groups by setting max_row_group_size
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(3)) // Force each batch into its own row group
            .build();

        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch1.clone(), batch2, batch3],
            Some(props),
        )
        .await;

        let schema = batch1.schema();
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );

        let make_opener = |reverse_scan: bool| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_reverse_row_groups(reverse_scan)
                .build()
        };

        // Test normal scan (forward)
        let opener = make_opener(false);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let forward_values = collect_int32_values(stream).await;

        // Test reverse scan
        let opener = make_opener(true);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let reverse_values = collect_int32_values(stream).await;

        // The forward scan should return data in the order written
        assert_eq!(forward_values, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);

        // With reverse scan, row groups are reversed, so we expect:
        // Row group 3 (7,8,9), then row group 2 (4,5,6), then row group 1 (1,2,3)
        assert_eq!(reverse_values, vec![7, 8, 9, 4, 5, 6, 1, 2, 3]);
    }

    #[tokio::test]
    async fn test_reverse_scan_single_row_group() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // Create a single batch (single row group)
        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)])).unwrap();
        let data_size =
            write_parquet(Arc::clone(&store), "test.parquet", batch.clone()).await;

        let schema = batch.schema();
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_size).unwrap(),
        );

        let make_opener = |reverse_scan: bool| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_reverse_row_groups(reverse_scan)
                .build()
        };

        // With a single row group, forward and reverse should be the same
        // (only the row group order is reversed, not the rows within)
        let opener_forward = make_opener(false);
        let stream_forward = open_file(&opener_forward, file.clone()).await.unwrap();
        let (batches_forward, _) = count_batches_and_rows(stream_forward).await;

        let opener_reverse = make_opener(true);
        let stream_reverse = open_file(&opener_reverse, file).await.unwrap();
        let (batches_reverse, _) = count_batches_and_rows(stream_reverse).await;

        // Both should have the same number of batches since there's only one row group
        assert_eq!(batches_forward, batches_reverse);
    }

    /// Writes `test.parquet` with values 1..=12 in row groups of 4 rows.
    async fn write_twelve_rows_in_three_row_groups(
        store: &Arc<dyn ObjectStore>,
    ) -> (SchemaRef, PartitionedFile) {
        let batch =
            record_batch!(("a", Int32, (1..=12).map(Some).collect::<Vec<_>>())).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();
        let data_len = write_parquet_batches(
            Arc::clone(store),
            "test.parquet",
            vec![batch.clone()],
            Some(props),
        )
        .await;
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );
        (batch.schema(), file)
    }

    /// With `reverse_rows`, each row group is emitted back to front, so the
    /// whole file comes out exactly reversed. A batch size smaller than the
    /// row group makes each row group span several batches, which must be
    /// reversed as a whole rather than one batch at a time.
    #[tokio::test]
    async fn test_exact_reverse_scan_reverses_rows_within_row_groups() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_batch_size(3)
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .build();
        let stream = open_file(&opener, file).await.unwrap();

        assert_eq!(
            collect_int32_values(stream).await,
            (1..=12).rev().collect::<Vec<_>>()
        );
    }

    /// A limit is counted in decode order, which the row reversal does not
    /// follow, so a reversed scan must not hand it to the decoder: the rows
    /// it keeps are the last ones of each row group, not the first. With no
    /// predicate every row group's output is known, so only its last
    /// `limit` rows are selected; the file stream stops after the first
    /// `limit` rows of the output.
    #[tokio::test]
    async fn test_exact_reverse_scan_does_not_limit_in_decode_order() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_limit(2)
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .build();
        let stream = open_file(&opener, file).await.unwrap();

        assert_eq!(collect_int32_values(stream).await, [12, 11, 8, 7, 4, 3]);
    }

    /// A limit larger than the first row group read spans the row group
    /// boundary: row group `9..=12` is taken whole, the next one (`5..=8`)
    /// is cut to the 2 rows still needed (`7, 8`), and the walk stops, so
    /// row group `1..=4` is read as is and only its last `limit` rows are
    /// kept. The file stream stops after the first 6 rows, which are exactly
    /// `12..=7`.
    #[tokio::test]
    async fn test_exact_reverse_scan_limit_spans_row_groups() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_limit(6)
            .with_batch_size(3)
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .build();
        let stream = open_file(&opener, file).await.unwrap();
        let values = collect_int32_values(stream).await;

        assert_eq!(values[..6], [12, 11, 10, 9, 8, 7]);
        assert_eq!(values, [12, 11, 10, 9, 8, 7, 4, 3, 2, 1]);
    }

    /// Under a pushed-down filter a row group's output is known only when
    /// statistics prove every row passes. Row group `9..=12` is fully
    /// matched by `a > 5` and is cut to its last 3 rows up front; `5..=8` is
    /// not, so it is decoded and filtered, and only its last 3 surviving
    /// rows are kept; `1..=4` has none.
    #[tokio::test]
    async fn test_exact_reverse_scan_with_limit_and_filter() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;
        let predicate = logical2physical(&col("a").gt(lit(5)), &schema);

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_pushdown_filters(true)
            .with_limit(3)
            .with_batch_size(2)
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .build();
        let stream = open_file(&opener, file).await.unwrap();

        assert_eq!(collect_int32_values(stream).await, [12, 11, 10, 8, 7, 6]);
    }

    /// Selecting a row group's tail means the rows ahead of it are never
    /// read: with one row per page and the offset index loaded, a limited
    /// reverse scan fetches fewer bytes than reading the row group whole.
    #[tokio::test]
    async fn test_exact_reverse_scan_with_limit_skips_leading_pages() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let batch =
            record_batch!(("a", Int32, (1..=12).map(Some).collect::<Vec<_>>())).unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1)
            .set_write_batch_size(1)
            .build();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch.clone()],
            Some(props),
        )
        .await;
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );

        let scan = async |limit: Option<usize>| {
            let metrics = ExecutionPlanMetricsSet::new();
            let mut builder = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(batch.schema())
                .with_projection_indices(&[0])
                .with_enable_page_index(true)
                .with_metrics(metrics.clone())
                .with_reverse_row_groups(true)
                .with_reverse_rows(true);
            if let Some(limit) = limit {
                builder = builder.with_limit(limit);
            }
            let stream = open_file(&builder.build(), file.clone()).await.unwrap();
            let values = collect_int32_values(stream).await;
            (values, counter_metric_value(&metrics, "bytes_scanned"))
        };

        let (all_values, all_bytes) = scan(None).await;
        let (tail_values, tail_bytes) = scan(Some(2)).await;

        assert_eq!(all_values, (1..=12).rev().collect::<Vec<_>>());
        assert_eq!(tail_values, [12, 11]);
        assert!(
            tail_bytes < all_bytes,
            "limited scan read {tail_bytes} bytes, full scan {all_bytes}"
        );
    }

    /// The buffered row group is charged to the memory pool, so a pool too
    /// small for it fails the scan with a resources error instead of
    /// letting the process grow.
    #[tokio::test]
    async fn test_exact_reverse_scan_fails_when_memory_pool_is_exhausted() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .with_memory_pool(pool)
            .build();
        let mut stream = open_file(&opener, file).await.unwrap();

        let err = stream.next().await.unwrap().unwrap_err();
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected a resources error, got {err}"
        );
    }

    /// The reservation follows the batches held for the current row group:
    /// it is non-zero while a reversed row group is being emitted and back
    /// to zero once the scan has emitted everything.
    #[tokio::test]
    async fn test_exact_reverse_scan_releases_memory_reservation() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_batch_size(2)
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .with_memory_pool(Arc::clone(&pool))
            .build();
        let mut stream = open_file(&opener, file).await.unwrap();

        // First batch of the first row group: its second batch is still held.
        stream.next().await.unwrap().unwrap();
        assert!(pool.reserved() > 0);

        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        assert_eq!(pool.reserved(), 0);
    }

    /// Rows removed by a pushed-down filter are dropped before the reversal,
    /// and the survivors still come out back to front.
    #[tokio::test]
    async fn test_exact_reverse_scan_with_pushdown_filter() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = write_twelve_rows_in_three_row_groups(&store).await;
        let predicate = logical2physical(&col("a").gt(lit(5)), &schema);

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_pushdown_filters(true)
            .with_batch_size(3)
            .with_reverse_row_groups(true)
            .with_reverse_rows(true)
            .build();
        let stream = open_file(&opener, file).await.unwrap();

        assert_eq!(
            collect_int32_values(stream).await,
            (6..=12).rev().collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_runtime_pruning_eligible() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let static_predicate = logical2physical(&col("a").lt(lit(200i32)), &schema);
        let dynamic_predicate = make_dynamic_expr(Arc::clone(&static_predicate));

        assert!(!runtime_pruning_eligible(None, 3));
        assert!(!runtime_pruning_eligible(Some(&static_predicate), 3));
        assert!(!runtime_pruning_eligible(Some(&dynamic_predicate), 1));
        assert!(runtime_pruning_eligible(Some(&dynamic_predicate), 2));
    }

    #[tokio::test]
    async fn test_dynamic_pruning_preserves_external_row_selection() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        // After RG0, tighten the dynamic filter to a < 50. RG1 can then be
        // pruned, but RG2 survives and must retain its external selection.
        let batch = record_batch!((
            "a",
            Int32,
            vec![0, 1, 2, 3, 100, 101, 102, 103, 10, 11, 12, 13]
        ))
        .unwrap();
        let schema = batch.schema();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(4))
                    .build(),
            ),
        )
        .await;
        let file = PartitionedFile::new("test.parquet".to_string(), data_len as u64);

        for selection in [
            None,
            Some(RowSelection::from(vec![
                RowSelector::select(1),
                RowSelector::skip(1),
                RowSelector::select(1),
                RowSelector::skip(1),
            ])),
            Some(RowSelection::from(BooleanBuffer::from(vec![
                true, false, true, false,
            ]))),
        ] {
            let has_selection = selection.is_some();
            let mut file = file.clone();
            if let Some(selection) = selection {
                file = file.with_extension(ParquetAccessPlan::new(vec![
                    RowGroupAccess::Scan,
                    RowGroupAccess::Scan,
                    RowGroupAccess::Selection(selection),
                ]));
            }
            let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new("a", 0))],
                logical2physical(&col("a").lt(lit(200i32)), &schema),
            ));
            let metrics = ExecutionPlanMetricsSet::new();
            let opener = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_predicate(Arc::clone(&dynamic) as Arc<dyn PhysicalExpr>)
                .with_row_group_stats_pruning(true)
                .with_preserve_order(true)
                .with_metrics(metrics.clone())
                .build();
            let mut stream = open_file(&opener, file).await.unwrap();
            let first = stream.next().await.unwrap().unwrap();
            assert_eq!(
                first
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .as_ref(),
                &[0, 1, 2, 3]
            );
            dynamic
                .update(logical2physical(&col("a").lt(lit(50i32)), &schema))
                .unwrap();

            // Apply the final predicate as the consumer would. RG2's
            // unselected rows (11 and 13) also satisfy it, so they reach the
            // consumer only if the pruning rebuild drops RG2's selection.
            let remaining: Vec<i32> = collect_int32_values(stream)
                .await
                .into_iter()
                .filter(|&value| value < 50)
                .collect();
            let expected = if has_selection {
                vec![10, 12]
            } else {
                vec![10, 11, 12, 13]
            };
            assert_eq!(remaining, expected);
            // The late update prunes RG1 whether or not RG2 has a selection.
            assert_eq!(
                counter_metric_value(&metrics, "row_groups_pruned_dynamic_filter"),
                1
            );
        }
    }

    #[tokio::test]
    async fn test_reverse_scan_with_row_selection() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // Create 3 batches with DIFFERENT selection patterns
        let batch1 =
            record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3), Some(4)]))
                .unwrap(); // 4 rows
        let batch2 =
            record_batch!(("a", Int32, vec![Some(5), Some(6), Some(7), Some(8)]))
                .unwrap(); // 4 rows
        let batch3 =
            record_batch!(("a", Int32, vec![Some(9), Some(10), Some(11), Some(12)]))
                .unwrap(); // 4 rows

        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();

        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch1.clone(), batch2, batch3],
            Some(props),
        )
        .await;

        let schema = batch1.schema();

        let mut access_plan = ParquetAccessPlan::new_all(3);
        // Row group 0: skip first 2, select last 2 (should get: 3, 4)
        access_plan.scan_selection(
            0,
            RowSelection::from(vec![RowSelector::skip(2), RowSelector::select(2)]),
        );
        // Row group 1: select all (should get: 5, 6, 7, 8)
        // Row group 2: select first 2, skip last 2 (should get: 9, 10)
        access_plan.scan_selection(
            2,
            RowSelection::from(vec![RowSelector::select(2), RowSelector::skip(2)]),
        );

        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        )
        .with_extension(access_plan);

        let make_opener = |reverse_scan: bool| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_reverse_row_groups(reverse_scan)
                .build()
        };

        // Forward scan: RG0(3,4), RG1(5,6,7,8), RG2(9,10)
        let opener = make_opener(false);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let forward_values = collect_int32_values(stream).await;

        // Forward scan should produce: RG0(3,4), RG1(5,6,7,8), RG2(9,10)
        assert_eq!(
            forward_values,
            vec![3, 4, 5, 6, 7, 8, 9, 10],
            "Forward scan should select correct rows based on RowSelection"
        );

        // Reverse scan
        // CORRECT behavior: reverse row groups AND their corresponding selections
        // - RG2 is read first, WITH RG2's selection (select 2, skip 2) -> 9, 10
        // - RG1 is read second, WITH RG1's selection (select all) -> 5, 6, 7, 8
        // - RG0 is read third, WITH RG0's selection (skip 2, select 2) -> 3, 4
        let opener = make_opener(true);
        let stream = open_file(&opener, file).await.unwrap();
        let reverse_values = collect_int32_values(stream).await;

        // Correct expected result: row groups reversed but each keeps its own selection
        // RG2 with its selection (9,10), RG1 with its selection (5,6,7,8), RG0 with its selection (3,4)
        assert_eq!(
            reverse_values,
            vec![9, 10, 5, 6, 7, 8, 3, 4],
            "Reverse scan should reverse row group order while maintaining correct RowSelection for each group"
        );
    }

    #[tokio::test]
    async fn test_reverse_scan_with_non_contiguous_row_groups() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // Create 4 batches (4 row groups)
        let batch0 = record_batch!(("a", Int32, vec![Some(1), Some(2)])).unwrap();
        let batch1 = record_batch!(("a", Int32, vec![Some(3), Some(4)])).unwrap();
        let batch2 = record_batch!(("a", Int32, vec![Some(5), Some(6)])).unwrap();
        let batch3 = record_batch!(("a", Int32, vec![Some(7), Some(8)])).unwrap();

        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();

        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch0.clone(), batch1, batch2, batch3],
            Some(props),
        )
        .await;

        let schema = batch0.schema();

        // KEY: Skip RG1 (non-contiguous!)
        // Only scan row groups: [0, 2, 3]
        let mut access_plan = ParquetAccessPlan::new(vec![
            RowGroupAccess::Scan, // RG0
            RowGroupAccess::Skip, // RG1 - SKIPPED!
            RowGroupAccess::Scan, // RG2
            RowGroupAccess::Scan, // RG3
        ]);

        // Add RowSelection for each scanned row group
        // RG0: select first row (1), skip second (2)
        access_plan.scan_selection(
            0,
            RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(1)]),
        );
        // RG1: skipped, no selection needed
        // RG2: select first row (5), skip second (6)
        access_plan.scan_selection(
            2,
            RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(1)]),
        );
        // RG3: select first row (7), skip second (8)
        access_plan.scan_selection(
            3,
            RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(1)]),
        );

        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        )
        .with_extension(access_plan);

        let make_opener = |reverse_scan: bool| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_reverse_row_groups(reverse_scan)
                .build()
        };

        // Forward scan: RG0(1), RG2(5), RG3(7)
        // Note: RG1 is completely skipped
        let opener = make_opener(false);
        let stream = open_file(&opener, file.clone()).await.unwrap();
        let forward_values = collect_int32_values(stream).await;

        assert_eq!(
            forward_values,
            vec![1, 5, 7],
            "Forward scan with non-contiguous row groups"
        );

        // Reverse scan: RG3(7), RG2(5), RG0(1)
        // WITHOUT the bug fix, this would return WRONG values
        // because the RowSelection would be incorrectly mapped
        let opener = make_opener(true);
        let stream = open_file(&opener, file).await.unwrap();
        let reverse_values = collect_int32_values(stream).await;

        assert_eq!(
            reverse_values,
            vec![7, 5, 1],
            "Reverse scan with non-contiguous row groups should correctly map RowSelection"
        );
    }

    /// Test that page pruning predicates are only built and applied when `enable_page_index` is true.
    ///
    /// The file has a single row group with 10 pages (10 rows each, values 1..100).
    /// With page index enabled, pages whose max value <= 90 are pruned, returning only
    /// the last page (rows 91..100). With page index disabled, all 100 rows are returned
    /// since neither pushdown nor row-group pruning is active.
    #[tokio::test]
    async fn test_page_pruning_predicate_respects_enable_page_index() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        // 100 rows with values 1..=100, written as a single row group with 10 rows per page
        let values: Vec<i32> = (1..=100).collect();
        let batch = record_batch!((
            "a",
            Int32,
            values.iter().map(|v| Some(*v)).collect::<Vec<_>>()
        ))
        .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .build();
        let schema = batch.schema();
        let data_size = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;

        let file = PartitionedFile::new("test.parquet".to_string(), data_size as u64);

        // predicate: a > 90 — should allow page index to prune first 9 pages
        let predicate = logical2physical(&col("a").gt(lit(90i32)), &schema);

        let make_morselizer = |enable_page_index| {
            ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_predicate(Arc::clone(&predicate))
                .with_enable_page_index(enable_page_index)
                // disable pushdown and row-group pruning so the only pruning path is page index
                .with_pushdown_filters(false)
                .with_row_group_stats_pruning(false)
                .build()
        };
        let (_, rows_with_page_index) = count_batches_and_rows(
            open_file(&make_morselizer(true), file.clone())
                .await
                .unwrap(),
        )
        .await;
        let (_, rows_without_page_index) = count_batches_and_rows(
            open_file(&make_morselizer(false), file).await.unwrap(),
        )
        .await;

        assert_eq!(
            rows_with_page_index, 10,
            "page index should prune 9 of 10 pages"
        );
        assert_eq!(
            rows_without_page_index, 100,
            "without page index all rows are returned"
        );
    }

    #[tokio::test]
    async fn fully_matched_row_groups_skip_bloom_filter_reads() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let batches = vec![
            record_batch!(("a", Int32, vec![1, 1, 1])).unwrap(),
            record_batch!(("a", Int32, vec![0, 1, 2])).unwrap(),
        ];
        let schema = batches[0].schema();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(3))
            .set_bloom_filter_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let data_size = write_parquet_batches(
            Arc::clone(&store),
            "bloom.parquet",
            batches,
            Some(props),
        )
        .await;
        let file = PartitionedFile::new("bloom.parquet".to_string(), data_size as u64);
        let predicate = logical2physical(&col("a").eq(lit(1)), &schema);

        let mut bloom_bytes = Vec::new();
        for stats_pruning in [false, true] {
            let metrics = ExecutionPlanMetricsSet::new();
            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_predicate(Arc::clone(&predicate))
                .with_pushdown_filters(true)
                .with_row_group_stats_pruning(stats_pruning)
                .with_enable_bloom_filter(true)
                .with_metrics(metrics.clone())
                .build();
            let stream = open_file(&morselizer, file.clone()).await.unwrap();
            // The decoder has not been polled yet, so only Bloom filter reads
            // contribute to this metric.
            bloom_bytes.push(counter_metric_value(&metrics, "bytes_scanned"));
            assert_eq!(collect_int32_values(stream).await, vec![1, 1, 1, 1]);
            let (pruned, matched) = bloom_filter_pruning_metrics(&metrics);
            assert_eq!(pruned, 0);
            if stats_pruning {
                // [1,1,1] is fully matched by statistics and skips Bloom.
                // [0,1,2] still evaluates Bloom for `a = 1` and cannot prune.
                assert_eq!(matched, 1);
            } else {
                // Statistics pruning is off, so both row groups evaluate Bloom.
                assert_eq!(matched, 2);
            }
        }
        assert!(bloom_bytes[1] > 0, "partial row group needs Bloom I/O");
        assert!(
            bloom_bytes[1] < bloom_bytes[0],
            "fully matched row group should not load Bloom filters: {bloom_bytes:?}"
        );

        let all_matched = record_batch!(("a", Int32, vec![1, 1, 1])).unwrap();
        let data_size = write_parquet_batches(
            Arc::clone(&store),
            "all-matched.parquet",
            vec![all_matched],
            Some(
                WriterProperties::builder()
                    .set_bloom_filter_enabled(true)
                    .set_statistics_enabled(EnabledStatistics::Chunk)
                    .build(),
            ),
        )
        .await;
        let metrics = ExecutionPlanMetricsSet::new();
        let morselizer = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_predicate(predicate)
            .with_pushdown_filters(true)
            .with_row_group_stats_pruning(true)
            .with_enable_bloom_filter(true)
            .with_metrics(metrics.clone())
            .build();
        let stream = open_file(
            &morselizer,
            PartitionedFile::new("all-matched.parquet".to_string(), data_size as u64),
        )
        .await
        .unwrap();
        assert_eq!(counter_metric_value(&metrics, "bytes_scanned"), 0);
        assert_eq!(collect_int32_values(stream).await, vec![1, 1, 1]);
        let (pruned, matched) = bloom_filter_pruning_metrics(&metrics);
        // Bloom reads and evaluation are skipped for an entirely fully matched file.
        assert_eq!(pruned, 0);
        assert_eq!(matched, 0);
    }

    #[test]
    fn should_load_page_index_with_row_selection() {
        let mut plan = ParquetAccessPlan::new_all(1);
        plan.scan_selection(
            0,
            RowSelection::from(vec![RowSelector::skip(9), RowSelector::select(1)]),
        );
        // Offset indexes alone suffice, even without column statistics.
        let metadata = page_index_metadata(&[("a", true)], 1);
        let row_group = metadata.row_group(0).clone();
        let column = row_group
            .column(0)
            .clone()
            .into_builder()
            .set_column_index_offset(None)
            .set_column_index_length(None)
            .build()
            .unwrap();
        let row_group = row_group
            .into_builder()
            .set_column_metadata(vec![column])
            .build()
            .unwrap();
        let metadata = metadata
            .into_builder()
            .set_row_groups(vec![row_group])
            .build();
        assert!(should_load_page_index(metadata.clone(), None, plan.clone()));

        plan.mark_fully_matched(0);
        assert!(should_load_page_index(
            metadata.clone(),
            Some(col("a").is_not_null()),
            plan.clone(),
        ));
        assert!(!should_load_page_index(
            page_index_metadata(&[("a", false)], 1),
            None,
            plan.clone(),
        ));
        let all_skipped = ParquetAccessPlan::new(vec![RowGroupAccess::Selection(
            RowSelection::from(vec![RowSelector::skip(10)]),
        )]);
        assert!(!should_load_page_index(metadata.clone(), None, all_skipped,));
        plan.skip(0);
        assert!(!should_load_page_index(metadata.clone(), None, plan));

        let plan = ParquetAccessPlan::new(vec![RowGroupAccess::Selection(
            RowSelection::from(vec![RowSelector::select(10)]),
        )]);
        assert!(!should_load_page_index(metadata.clone(), None, plan));

        // Exercise both representations, including empty and uniform selections.
        for bits in [
            vec![],
            vec![true; 10],
            vec![false; 10],
            vec![true, false],
            vec![false, true],
            vec![true, false, true, false],
        ] {
            let expected = bits.contains(&true) && bits.contains(&false);
            let selectors = RowSelection::from(
                bits.iter()
                    .map(|&selected| {
                        if selected {
                            RowSelector::select(1)
                        } else {
                            RowSelector::skip(1)
                        }
                    })
                    .collect::<Vec<_>>(),
            );
            let mask = RowSelection::from_boolean_buffer(BooleanBuffer::from(bits));
            for selection in [selectors, mask] {
                let plan =
                    ParquetAccessPlan::new(vec![RowGroupAccess::Selection(selection)]);
                assert_eq!(
                    should_load_page_index(metadata.clone(), None, plan),
                    expected,
                );
            }
        }
    }

    #[test]
    fn should_load_page_index_with_row_selection_checks_projection() {
        let metadata = page_index_metadata(&[("a", false), ("b", true)], 1);
        let plan = ParquetAccessPlan::new(vec![RowGroupAccess::Selection(
            RowSelection::from(vec![RowSelector::skip(9), RowSelector::select(1)]),
        )]);
        for (projection, expected) in [
            (vec![0], false),
            (vec![1], true),
            (vec![0, 1], true),
            (vec![], false),
        ] {
            assert_eq!(
                should_load_page_index_with_projection(
                    metadata.clone(),
                    None,
                    plan.clone(),
                    Some(&projection),
                ),
                expected,
            );
        }
        for projection in [vec![0], vec![1], vec![0, 1], vec![]] {
            assert_eq!(
                should_load_page_index_with_projection(
                    page_index_metadata(&[("a", true), ("b", true)], 1),
                    None,
                    plan.clone(),
                    Some(&projection),
                ),
                !projection.is_empty(),
            );
        }
        // A missing index in a skipped row group does not prevent loading.
        let mixed_metadata = page_index_metadata(&[("a", true)], 1)
            .into_builder()
            .set_row_groups(vec![
                page_index_metadata(&[("a", true)], 1).row_group(0).clone(),
                page_index_metadata(&[("a", false)], 1).row_group(0).clone(),
            ])
            .build();
        let mixed_plan =
            ParquetAccessPlan::new(vec![plan.inner()[0].clone(), RowGroupAccess::Skip]);
        assert!(should_load_page_index(
            mixed_metadata.clone(),
            None,
            mixed_plan
        ));
        // An index in a skipped or fully scanned row group does not help the
        // partially selected row group that lacks an index.
        for access in [RowGroupAccess::Skip, RowGroupAccess::Scan] {
            let mixed_plan =
                ParquetAccessPlan::new(vec![access, plan.inner()[0].clone()]);
            assert!(!should_load_page_index(
                mixed_metadata.clone(),
                None,
                mixed_plan
            ));
        }
        // Projection restriction applies only to the external-selection path.
        assert!(should_load_page_index_with_projection(
            metadata,
            Some(col("b").gt(lit(5i32))),
            plan,
            Some(&[0]),
        ));
    }

    #[tokio::test]
    async fn test_load_page_index_policies_and_cached_offset_index() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let batch = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
        let schema = batch.schema();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let metrics = ExecutionPlanMetricsSet::new();
        let opener = ParquetMorselizerBuilder::new()
            .with_store(store)
            .with_schema(schema)
            .with_metrics(metrics.clone())
            .build();
        let file = PartitionedFile::new("test.parquet".to_string(), data_len as u64);
        let mut loaded = opener
            .prepare_open_file(file)
            .unwrap()
            .load()
            .await
            .unwrap();
        let options = loaded
            .options
            .clone()
            .with_column_index_policy(PageIndexPolicy::Skip)
            .with_offset_index_policy(PageIndexPolicy::Optional);
        let metadata = load_page_index(
            loaded.reader_metadata,
            &mut loaded.prepared.async_file_reader,
            options.clone(),
        )
        .await
        .unwrap();
        let page_index = metadata.metadata().page_index().unwrap();
        assert!(page_index.has_offset_indexes());
        assert!(!page_index.has_column_indexes());
        let bytes_scanned = counter_metric_value(&metrics, "bytes_scanned");
        let cached = load_page_index(
            metadata.clone(),
            &mut loaded.prepared.async_file_reader,
            options.clone(),
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(metadata.metadata(), cached.metadata()));
        assert_eq!(
            counter_metric_value(&metrics, "bytes_scanned"),
            bytes_scanned
        );

        // A later predicate scan must still load the missing column index.
        let metadata = load_page_index(
            cached,
            &mut loaded.prepared.async_file_reader,
            options.with_column_index_policy(PageIndexPolicy::Optional),
        )
        .await
        .unwrap();
        let page_index = metadata.metadata().page_index().unwrap();
        assert!(page_index.has_offset_indexes());
        assert!(page_index.has_column_indexes());
        assert!(counter_metric_value(&metrics, "bytes_scanned") > bytes_scanned);
    }

    #[tokio::test]
    async fn test_page_index_with_external_row_selection() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let values: Vec<i32> = (0..10_000).collect();
        let output_values: Vec<i32> = (10_000..20_000).collect();
        let batch = record_batch!(
            ("a", Int32, values.clone()),
            ("b", Int32, output_values.clone())
        )
        .unwrap();
        let schema = batch.schema();
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_1_0)
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .build();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let mut plan = ParquetAccessPlan::new_all(1);
        plan.scan_selection(
            0,
            RowSelection::from(vec![RowSelector::skip(9_900), RowSelector::select(100)]),
        );
        let file = PartitionedFile::new("test.parquet".to_string(), data_len as u64)
            .with_extension(plan);

        // Both no predicate and a predicate matching the entire row group must
        // still use the external selection to avoid reading unrelated pages.
        for fully_matched_predicate in [false, true] {
            let mut bytes_scanned = Vec::new();
            for enabled in [false, true] {
                let metrics = ExecutionPlanMetricsSet::new();
                let mut builder = ParquetMorselizerBuilder::new()
                    .with_store(Arc::clone(&store))
                    .with_schema(Arc::clone(&schema))
                    .with_projection_indices(&[0])
                    .with_enable_page_index(enabled)
                    .with_row_group_stats_pruning(true)
                    .with_pushdown_filters(false)
                    .with_metrics(metrics.clone());
                if fully_matched_predicate {
                    builder = builder.with_predicate(logical2physical(
                        &col("a").gt_eq(lit(0i32)),
                        &schema,
                    ));
                }
                let result = collect_int32_values(
                    open_file(&builder.build(), file.clone()).await.unwrap(),
                )
                .await;
                assert_eq!(result, values[9_900..]);
                bytes_scanned.push(counter_metric_value(&metrics, "bytes_scanned"));
            }
            assert!(
                bytes_scanned[1] < bytes_scanned[0],
                "offset indexes should reduce I/O: {bytes_scanned:?}"
            );
        }
        // Filter columns still read pages when the output projection is empty.
        // Filter-only columns must trigger index loading, but must not leak
        // into the output projection when the cached plans are reused.
        for projection in [vec![], vec![1]] {
            let mut bytes_scanned = Vec::new();
            for enabled in [false, true] {
                let metrics = ExecutionPlanMetricsSet::new();
                let opener = ParquetMorselizerBuilder::new()
                    .with_store(Arc::clone(&store))
                    .with_schema(Arc::clone(&schema))
                    .with_projection_indices(&projection)
                    .with_pushdown_filters(true)
                    .with_enable_page_index(enabled)
                    .with_predicate(logical2physical(
                        &col("a").gt_eq(lit(9950i32)),
                        &schema,
                    ))
                    .with_metrics(metrics.clone())
                    .build();
                let batches = open_file(&opener, file.clone())
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(
                    batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    50
                );
                assert!(
                    batches
                        .iter()
                        .all(|batch| batch.num_columns() == projection.len())
                );
                if !projection.is_empty() {
                    let result: Vec<i32> = batches
                        .iter()
                        .flat_map(|batch| {
                            assert_eq!(batch.schema().field(0).name(), "b");
                            batch
                                .column(0)
                                .as_primitive::<Int32Type>()
                                .values()
                                .iter()
                                .copied()
                        })
                        .collect();
                    assert_eq!(result, output_values[9950..]);
                }
                bytes_scanned.push(counter_metric_value(&metrics, "bytes_scanned"));
            }
            assert!(bytes_scanned[1] < bytes_scanned[0], "{bytes_scanned:?}");
        }
    }

    #[test]
    fn should_load_page_index_without_predicate() {
        assert!(!should_load_page_index(
            page_index_metadata(&[("a", true)], 2),
            None,
            ParquetAccessPlan::new_all(2),
        ));
    }

    #[test]
    fn should_load_page_index_when_surviving_row_groups_not_fully_matched() {
        assert!(should_load_page_index(
            page_index_metadata(&[("a", true)], 2),
            Some(col("a").gt(lit(50i32))),
            ParquetAccessPlan::new_all(2),
        ));
    }

    #[test]
    fn should_load_page_index_when_all_surviving_row_groups_fully_matched() {
        let mut plan = ParquetAccessPlan::new_all(1);
        plan.mark_fully_matched(0);
        assert!(!should_load_page_index(
            page_index_metadata(&[("a", true)], 1),
            Some(col("a").is_not_null()),
            plan,
        ));
    }

    #[tokio::test]
    async fn test_page_index_skipped_when_row_groups_fully_matched() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let values: Vec<i32> = (1..=100).collect();
        let batch = record_batch!((
            "a",
            Int32,
            values.iter().map(|v| Some(*v)).collect::<Vec<_>>()
        ))
        .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .build();
        let schema = batch.schema();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );
        let predicate = logical2physical(&col("a").gt(lit(0i32)), &schema);
        let metrics = ExecutionPlanMetricsSet::new();

        let morselizer = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_predicate(Arc::clone(&predicate))
            .with_enable_page_index(true)
            .with_row_group_stats_pruning(true)
            .with_pushdown_filters(false)
            .with_metrics(metrics.clone())
            .build();

        let (_, rows) =
            count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;
        assert_eq!(rows, 100);
        assert_eq!(counter_metric_value(&metrics, "page_index_load_skipped"), 1);
    }

    #[tokio::test]
    async fn test_page_index_skipped_with_cached_reader_factory() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let metadata_cache: Arc<FileMetadataCache> =
            Arc::new(DefaultCache::<Path, CachedFileMetadataEntry>::new(
                64 * 1024 * 1024,
            ));
        let values: Vec<i32> = (1..=100).collect();
        let batch = record_batch!((
            "a",
            Int32,
            values.iter().map(|v| Some(*v)).collect::<Vec<_>>()
        ))
        .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .build();
        let schema = batch.schema();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );
        let predicate = logical2physical(&col("a").gt(lit(0i32)), &schema);
        let metrics = ExecutionPlanMetricsSet::new();

        let morselizer = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_predicate(Arc::clone(&predicate))
            .with_enable_page_index(true)
            .with_row_group_stats_pruning(true)
            .with_pushdown_filters(false)
            .with_metrics(metrics.clone())
            .with_parquet_file_reader_factory(Arc::new(
                CachedParquetFileReaderFactory::new(
                    Arc::clone(&store),
                    Arc::clone(&metadata_cache),
                ),
            ))
            .build();

        let (_, rows) =
            count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;
        assert_eq!(rows, 100);
        assert_eq!(counter_metric_value(&metrics, "page_index_load_skipped"), 1);

        let cached = metadata_cache
            .get(&Path::from("test.parquet"))
            .expect("metadata cache should contain the file");
        let extra_info = cached.file_metadata.extra_info();
        let page_index_cached = extra_info.get("page_index").map(String::as_str);
        assert_eq!(
            page_index_cached,
            Some("false"),
            "cached metadata should not include page index when opener skips it"
        );
    }

    #[tokio::test]
    async fn test_page_index_loaded_when_not_fully_matched() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let values: Vec<i32> = (1..=100).collect();
        let batch = record_batch!((
            "a",
            Int32,
            values.iter().map(|v| Some(*v)).collect::<Vec<_>>()
        ))
        .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .build();
        let schema = batch.schema();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );
        let predicate = logical2physical(&col("a").gt(lit(90i32)), &schema);
        let metrics = ExecutionPlanMetricsSet::new();

        let morselizer = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_predicate(Arc::clone(&predicate))
            .with_enable_page_index(true)
            .with_pushdown_filters(false)
            .with_row_group_stats_pruning(false)
            .with_metrics(metrics.clone())
            .build();

        let (_, rows) =
            count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;
        assert_eq!(rows, 10);
        assert_eq!(counter_metric_value(&metrics, "page_index_load_skipped"), 0);
    }

    async fn fully_matched_split_test_file(
        store: Arc<dyn ObjectStore>,
    ) -> (SchemaRef, PartitionedFile) {
        let batch0 =
            record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)])).unwrap();
        let batch1 =
            record_batch!(("a", Int32, vec![Some(4), Some(5), Some(6)])).unwrap();
        let batch2 =
            record_batch!(("a", Int32, vec![Some(7), Some(1), Some(2)])).unwrap();

        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(3))
            .build();

        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch0.clone(), batch1, batch2],
            Some(props),
        )
        .await;

        let schema = batch0.schema();
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );
        (schema, file)
    }

    #[tokio::test]
    async fn test_filter_toggles_preserve_external_row_selection() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        // For a > 5, the groups are fully matched, partially matched, then
        // fully matched. Both boundaries must rebuild the decoder to toggle
        // its row filter while preserving the remaining external selections.
        let batch = record_batch!((
            "a",
            Int32,
            vec![10, 11, 12, 13, 0, 20, 21, 22, 30, 31, 32, 33]
        ))
        .unwrap();
        let schema = batch.schema();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(4))
                    .build(),
            ),
        )
        .await;
        let file = PartitionedFile::new("test.parquet".to_string(), data_len as u64);

        for selection in [
            RowSelection::from(vec![
                RowSelector::select(1),
                RowSelector::skip(1),
                RowSelector::select(1),
                RowSelector::skip(1),
            ]),
            RowSelection::from(BooleanBuffer::from(vec![true, false, true, false])),
        ] {
            let file = file.clone().with_extension(ParquetAccessPlan::new(vec![
                RowGroupAccess::Selection(selection.clone()),
                RowGroupAccess::Selection(selection.clone()),
                RowGroupAccess::Selection(selection),
            ]));
            let metrics = ExecutionPlanMetricsSet::new();
            let opener = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0])
                .with_predicate(logical2physical(&col("a").gt(lit(5i32)), &schema))
                .with_pushdown_filters(true)
                .with_row_group_stats_pruning(true)
                .with_preserve_order(true)
                .with_metrics(metrics.clone())
                .build();

            let values =
                collect_int32_values(open_file(&opener, file).await.unwrap()).await;
            // 0 tests that the filter was enabled; unselected values that
            // also pass a > 5 detect lost selections at either boundary.
            assert_eq!(values, vec![10, 12, 21, 30, 32]);
            // One skip at initialization and one after re-enabling the filter
            // for RG1 prove that the fully-matched optimization was exercised.
            assert_eq!(
                counter_metric_value(&metrics, "row_filter_skipped_fully_matched"),
                2
            );
        }
    }

    #[tokio::test]
    async fn test_fully_matched_runs_respect_global_limit() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = fully_matched_split_test_file(Arc::clone(&store)).await;
        let predicate = logical2physical(&col("a").gt_eq(lit(3)), &schema);

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_pushdown_filters(true)
            .with_row_group_stats_pruning(true)
            .with_limit(4)
            .build();

        let values = collect_int32_values(open_file(&opener, file).await.unwrap()).await;
        assert_eq!(values, vec![3, 4, 5, 6]);
    }

    #[tokio::test]
    async fn test_page_limit_pruning_preserves_order() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let batch =
            record_batch!(("a", Int32, vec![0, 10, 0, 5, 6, 7, 0, 8, 0])).unwrap();
        let schema = batch.schema();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(9))
            .set_data_page_row_count_limit(3)
            .set_write_batch_size(3)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let data_len = write_parquet_batches(
            Arc::clone(&store),
            "test.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let file = PartitionedFile::new(
            "test.parquet".to_string(),
            u64::try_from(data_len).unwrap(),
        );
        let predicate = logical2physical(&col("a").gt_eq(lit(5)), &schema);

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(schema)
            .with_predicate(predicate)
            .with_pushdown_filters(true)
            .with_row_group_stats_pruning(true)
            .with_enable_page_index(true)
            .with_preserve_order(true)
            .with_limit(3)
            .build();

        let values = collect_int32_values(open_file(&opener, file).await.unwrap()).await;
        assert_eq!(values, vec![10, 5, 6]);
    }

    #[tokio::test]
    async fn test_fully_matched_runs_preserve_reverse_order() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file) = fully_matched_split_test_file(Arc::clone(&store)).await;
        let predicate = logical2physical(&col("a").gt_eq(lit(3)), &schema);

        let opener = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&schema))
            .with_projection_indices(&[0])
            .with_predicate(predicate)
            .with_pushdown_filters(true)
            .with_row_group_stats_pruning(true)
            .with_reverse_row_groups(true)
            .build();

        let values = collect_int32_values(open_file(&opener, file).await.unwrap()).await;
        assert_eq!(values, vec![7, 4, 5, 6, 3]);
    }

    /// Helpers for tests that exercise parquet virtual columns
    /// (e.g. `row_number`) plumbed through `TableSchema`/`ParquetOpener`.
    mod virtual_columns {
        use super::*;
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::FieldRef;
        use datafusion_common::config::ConfigOptions;
        use datafusion_expr::ScalarUDF;
        use datafusion_functions::core::input_file_name::InputFileNameFunc;
        use datafusion_physical_expr::{ScalarFunctionExpr, projection::ProjectionExpr};
        use parquet::arrow::RowNumber;

        /// Build a parquet `row_number` virtual column field. Spark's
        /// `_tmp_metadata_row_index` is declared nullable, so the default
        /// matches that contract; tests that need `nullable=false` can
        /// override via `with_nullable`.
        fn row_number_field(name: &str, nullable: bool) -> FieldRef {
            Arc::new(
                Field::new(name, DataType::Int64, nullable)
                    .with_extension_type(RowNumber),
            )
        }

        fn input_file_name_expr() -> Arc<dyn PhysicalExpr> {
            Arc::new(ScalarFunctionExpr::new(
                "input_file_name",
                Arc::new(ScalarUDF::from(InputFileNameFunc::new())),
                vec![],
                Arc::new(Field::new("input_file_name", DataType::Utf8, true)),
                Arc::new(ConfigOptions::default()),
            ))
        }

        /// Collect every `Int64` value from the given column in every batch
        /// of a stream. Used to verify the `row_number` column end to end.
        async fn collect_int64_values(
            mut stream: BoxStream<'static, Result<RecordBatch>>,
            column: usize,
        ) -> Vec<i64> {
            let mut out = vec![];
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                let array = batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("expected Int64 column");
                for i in 0..array.len() {
                    assert!(
                        !array.is_null(i),
                        "row_number values produced by the reader must not be null"
                    );
                    out.push(array.value(i));
                }
            }
            out
        }

        /// Write a parquet file containing `num_row_groups` groups of
        /// `rows_per_group` rows with a single `value` Int64 column.
        /// Values are `0..num_row_groups*rows_per_group`.
        async fn write_grouped_file(
            store: &Arc<dyn ObjectStore>,
            path: &str,
            num_row_groups: usize,
            rows_per_group: usize,
        ) -> (SchemaRef, usize) {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )]));
            let mut batches = Vec::with_capacity(num_row_groups);
            for g in 0..num_row_groups {
                let start = (g * rows_per_group) as i64;
                let values: Vec<i64> = (start..start + rows_per_group as i64).collect();
                batches.push(
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![Arc::new(Int64Array::from(values))],
                    )
                    .unwrap(),
                );
            }
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows_per_group))
                .build();
            let data_size =
                write_parquet_batches(Arc::clone(store), path, batches, Some(props))
                    .await;
            (schema, data_size)
        }

        #[tokio::test]
        async fn test_row_index_basic() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, data_size) =
                write_grouped_file(&store, "basic.parquet", 1, 5).await;

            let rn_field = row_number_field("row_number", false);
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            // Project [value, row_number] — indices in table_schema are
            // [0 file:value, 1 virtual:row_number].
            let projection =
                ProjectionExprs::from_indices(&[0, 1], table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .build();

            let file = PartitionedFile::new(
                "basic.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            );
            let stream = open_file(&morselizer, file).await.unwrap();
            let row_numbers = collect_int64_values(stream, 1).await;
            assert_eq!(row_numbers, vec![0, 1, 2, 3, 4]);
        }

        #[tokio::test]
        async fn test_row_index_projection_only() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, data_size) =
                write_grouped_file(&store, "proj_only.parquet", 1, 4).await;

            let rn_field = row_number_field("row_number", false);
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            // Project only the virtual column (index 1).
            let projection =
                ProjectionExprs::from_indices(&[1], table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .build();

            let file = PartitionedFile::new(
                "proj_only.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            );
            let stream = open_file(&morselizer, file).await.unwrap();
            let row_numbers = collect_int64_values(stream, 0).await;
            assert_eq!(row_numbers, vec![0, 1, 2, 3]);
        }

        #[tokio::test]
        async fn test_input_file_name_projection() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let path = "dir/input_file_name.parquet";
            let (file_schema, data_size) = write_grouped_file(&store, path, 1, 3).await;

            let projection = ProjectionExprs::new([
                ProjectionExpr::new(Arc::new(Column::new("value", 0)), "value"),
                ProjectionExpr::new(input_file_name_expr(), "file_name"),
            ]);

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(file_schema)
                .with_projection(projection)
                .build();

            let file =
                PartitionedFile::new(path.to_string(), u64::try_from(data_size).unwrap());
            let mut stream = open_file(&morselizer, file).await.unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            assert!(stream.next().await.is_none());

            assert_eq!(batch.num_columns(), 2);
            assert_eq!(batch.schema().field(0).name(), "value");
            assert_eq!(batch.schema().field(1).name(), "file_name");

            let file_names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("file_name column should be Utf8");
            assert_eq!(file_names.len(), 3);
            for i in 0..file_names.len() {
                assert_eq!(file_names.value(i), path);
            }
        }

        #[tokio::test]
        async fn test_row_index_multi_row_group() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, data_size) =
                write_grouped_file(&store, "multi_rg.parquet", 3, 100).await;

            let rn_field = row_number_field("row_number", false);
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            let projection =
                ProjectionExprs::from_indices(&[0, 1], table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .build();

            let file = PartitionedFile::new(
                "multi_rg.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            );
            let stream = open_file(&morselizer, file).await.unwrap();
            let row_numbers = collect_int64_values(stream, 1).await;
            let expected: Vec<i64> = (0..300).collect();
            assert_eq!(row_numbers, expected);
        }

        #[tokio::test]
        async fn test_row_index_with_row_group_skip() {
            // 3 row groups of 100 rows. A predicate that excludes the middle
            // row group (values 100..200) must leave absolute row numbers
            // 0..100 and 200..300 intact — not 0..200. This guards against
            // the arrow-rs bug fixed in apache/arrow-rs#8863.
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, data_size) =
                write_grouped_file(&store, "rg_skip.parquet", 3, 100).await;

            let rn_field = row_number_field("row_number", false);
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            let projection =
                ProjectionExprs::from_indices(&[0, 1], table_schema.table_schema());

            // `value < 100 OR value >= 200` prunes the middle row group via
            // min/max statistics.
            let expr = col("value")
                .lt(lit(100i64))
                .or(col("value").gt_eq(lit(200i64)));
            let predicate = logical2physical(&expr, table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .with_predicate(predicate)
                .with_row_group_stats_pruning(true)
                .build();

            let file = PartitionedFile::new(
                "rg_skip.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            );
            let stream = open_file(&morselizer, file).await.unwrap();
            let row_numbers = collect_int64_values(stream, 1).await;
            let expected: Vec<i64> = (0..100).chain(200..300).collect();
            assert_eq!(row_numbers, expected);
        }

        #[tokio::test]
        async fn test_row_index_with_partition_cols() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, data_size) =
                write_grouped_file(&store, "part=5/data.parquet", 1, 3).await;

            let rn_field = row_number_field("row_number", false);
            let partition_col = Arc::new(Field::new("part", DataType::Int32, false));
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_table_partition_cols(vec![Arc::clone(&partition_col)])
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            // table_schema layout: [value(0), part(1), row_number(2)].
            let projection =
                ProjectionExprs::from_indices(&[0, 1, 2], table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .build();

            let mut file = PartitionedFile::new(
                "part=5/data.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            );
            file.partition_values = vec![ScalarValue::Int32(Some(5))];

            let stream = open_file(&morselizer, file).await.unwrap();
            let mut stream = stream;
            let batch = stream.next().await.unwrap().unwrap();
            assert!(stream.next().await.is_none());

            assert_eq!(batch.num_columns(), 3);
            assert_eq!(batch.schema().field(0).name(), "value");
            assert_eq!(batch.schema().field(1).name(), "part");
            assert_eq!(batch.schema().field(2).name(), "row_number");

            let part = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            assert!(part.iter().all(|v| v == Some(5)));

            let rn = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let rn_values: Vec<i64> = (0..rn.len()).map(|i| rn.value(i)).collect();
            assert_eq!(rn_values, vec![0, 1, 2]);
        }

        #[tokio::test]
        async fn test_row_index_nullable_int64() {
            // Spark declares `_tmp_metadata_row_index` nullable. Verify the
            // nullability flag flows through unchanged.
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, data_size) =
                write_grouped_file(&store, "nullable.parquet", 1, 3).await;

            let rn_field = row_number_field("_tmp_metadata_row_index", true);
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            let projection =
                ProjectionExprs::from_indices(&[0, 1], table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .build();

            let file = PartitionedFile::new(
                "nullable.parquet".to_string(),
                u64::try_from(data_size).unwrap(),
            );
            let mut stream = open_file(&morselizer, file).await.unwrap();
            let batch = stream.next().await.unwrap().unwrap();

            let schema_field = batch.schema().field(1).clone();
            assert_eq!(schema_field.name(), "_tmp_metadata_row_index");
            assert_eq!(schema_field.data_type(), &DataType::Int64);
            assert!(
                schema_field.is_nullable(),
                "nullable flag should be preserved for Spark's row index field"
            );
        }

        #[tokio::test]
        async fn test_unsupported_virtual_extension_type_rejected() {
            // Guard: opener must reject virtual columns carrying extension
            // types outside the tested allowlist, rather than silently
            // forwarding them to arrow-rs (where they would produce columns
            // we have not validated against DataFusion's projection and
            // predicate paths).
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (file_schema, _data_size) =
                write_grouped_file(&store, "unsupported.parquet", 1, 1).await;

            // RowGroupIndex is a real arrow-rs virtual type but is not in
            // SUPPORTED_VIRTUAL_EXTENSION_TYPES until a test is added for it.
            let rg_field = Arc::new(
                Field::new("row_group_index", DataType::Int64, false)
                    .with_extension_type(parquet::arrow::RowGroupIndex),
            );
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![rg_field])
                .build();
            let projection =
                ProjectionExprs::from_indices(&[0, 1], table_schema.table_schema());

            // Validation now happens at morselizer-build time (once per scan
            // partition), not once per file inside `prepare_open_file`.
            let err = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .try_build()
                .unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains("parquet.virtual.row_group_index"),
                "error should name the unsupported extension type, got: {msg}"
            );
        }

        /// Build a morselizer + file for a 5-row single-row-group parquet at
        /// `path`, with a single `row_number` virtual column and the given
        /// physical predicate applied to
        /// `table_schema = [value(0), row_number(1)]`.
        async fn build_pushdown_morselizer(
            store: &Arc<dyn ObjectStore>,
            path: &str,
            predicate_expr: Expr,
            pushdown_filters: bool,
        ) -> Result<(ParquetMorselizer, PartitionedFile)> {
            let (file_schema, data_size) = write_grouped_file(store, path, 1, 5).await;
            let rn_field = row_number_field("row_number", false);
            let table_schema = TableSchemaBuilder::new(Arc::clone(&file_schema))
                .with_virtual_columns(vec![Arc::clone(&rn_field)])
                .build();
            let projection =
                ProjectionExprs::from_indices(&[0, 1], table_schema.table_schema());
            let predicate =
                logical2physical(&predicate_expr, table_schema.table_schema());

            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(store))
                .with_table_schema(table_schema)
                .with_projection(projection)
                .with_predicate(predicate)
                .with_pushdown_filters(pushdown_filters)
                .try_build()?;

            let file =
                PartitionedFile::new(path.to_string(), u64::try_from(data_size).unwrap());
            Ok((morselizer, file))
        }

        // The predicate-vs-virtual-column check rejects callers that bypass
        // `ParquetSource::try_pushdown_filters` (which keeps virtual-col
        // filters above the scan as a `FilterExec`) and set the predicate
        // directly on the source with pushdown enabled. Without this guard,
        // arrow-rs's `RowFilter` would silently drop the virtual-col conjunct
        // and produce wrong results.
        #[tokio::test]
        async fn test_row_index_predicate_pushdown_mixed_or_errors() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let expr = col("row_number")
                .eq(lit(2i64))
                .or(col("value").eq(lit(4i64)));
            let err =
                build_pushdown_morselizer(&store, "pushdown_mixed.parquet", expr, true)
                    .await
                    .unwrap_err();
            assert!(
                err.to_string().contains("try_pushdown_filters"),
                "error should mention try_pushdown_filters, got: {err}"
            );
        }

        #[tokio::test]
        async fn test_row_index_predicate_pushdown_virtual_only_errors() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let expr = col("row_number").eq(lit(2i64));
            let err = build_pushdown_morselizer(
                &store,
                "pushdown_virtual_only.parquet",
                expr,
                true,
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string().contains("try_pushdown_filters"),
                "error should mention try_pushdown_filters, got: {err}"
            );
        }

        #[tokio::test]
        async fn test_row_index_predicate_allowed_when_pushdown_disabled() {
            // Guards the `pushdown_filters=false` path: the predicate is only
            // used for stats pruning (a no-op for row_number) and must not
            // trip the virtual-column check.
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let expr = col("row_number").eq(lit(2i64));
            let (morselizer, file) =
                build_pushdown_morselizer(&store, "pushdown_off.parquet", expr, false)
                    .await
                    .unwrap();

            let stream = open_file(&morselizer, file).await.unwrap();
            let (_batches, rows) = count_batches_and_rows(stream).await;
            assert_eq!(rows, 5);
        }
    }

    async fn collect_batches(
        morselizer: &ParquetMorselizer,
        file: PartitionedFile,
    ) -> Vec<RecordBatch> {
        let mut stream = open_file(morselizer, file).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        batches
    }

    // Proves the opener passes a promoted binary Dictionary schema to arrow-rs.
    #[tokio::test]
    async fn test_rle_binary_column_promotion() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let bin_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            true,
        )]));
        let values =
            Arc::new(arrow::array::BinaryArray::from_vec(vec![b"a", b"b", b"a"]));
        let batch = RecordBatch::try_new(Arc::clone(&bin_schema), vec![values]).unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build();
        let bin_size = write_parquet_batches(
            Arc::clone(&store),
            "binary.parquet",
            vec![batch],
            Some(props),
        )
        .await;
        let dict_bin_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            true,
        )]));
        let morselizer = ParquetMorselizerBuilder::new()
            .with_store(Arc::clone(&store))
            .with_schema(Arc::clone(&dict_bin_schema))
            .with_enable_rle_to_dictionary(true)
            .build();
        let batches = collect_batches(
            &morselizer,
            PartitionedFile::new("binary.parquet".to_string(), bin_size as u64),
        )
        .await;
        assert_eq!(
            batches[0].schema().field(0).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary))
        );
    }

    /// Read-ahead (`read_ahead_bytes`) and its accounting in the memory pool.
    mod read_ahead {
        use super::*;
        use std::ops::Range;
        use std::sync::Mutex;

        use bytes::Bytes;

        use arrow::array::Int64Array;
        use arrow::compute::concat_batches;
        use datafusion_execution::memory_pool::{
            GreedyMemoryPool, MemoryPool, PeakRecordingPool,
        };
        use futures::future::BoxFuture;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet::arrow::async_reader::AsyncFileReader;

        const WINDOW: u64 = 1024 * 1024;
        const ROWS: i64 = 400_000;

        /// Records the bytes of every data fetch of the readers it creates.
        #[derive(Debug)]
        struct RecordingReaderFactory {
            inner: DefaultParquetFileReaderFactory,
            fetches: Arc<Mutex<Vec<u64>>>,
        }

        struct RecordingReader {
            inner: Box<dyn AsyncFileReader + Send>,
            fetches: Arc<Mutex<Vec<u64>>>,
        }

        impl ParquetFileReaderFactory for RecordingReaderFactory {
            fn create_reader(
                &self,
                partition_index: usize,
                partitioned_file: PartitionedFile,
                metadata_size_hint: Option<usize>,
                metrics: &ExecutionPlanMetricsSet,
            ) -> Result<Box<dyn AsyncFileReader + Send>> {
                Ok(Box::new(RecordingReader {
                    inner: self.inner.create_reader(
                        partition_index,
                        partitioned_file,
                        metadata_size_hint,
                        metrics,
                    )?,
                    fetches: Arc::clone(&self.fetches),
                }))
            }
        }

        impl AsyncFileReader for RecordingReader {
            fn get_bytes(
                &mut self,
                range: Range<u64>,
            ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
                self.fetches.lock().unwrap().push(range.end - range.start);
                self.inner.get_bytes(range)
            }

            fn get_byte_ranges(
                &mut self,
                ranges: Vec<Range<u64>>,
            ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
                let bytes = ranges.iter().map(|r| r.end - r.start).sum();
                self.fetches.lock().unwrap().push(bytes);
                self.inner.get_byte_ranges(ranges)
            }

            fn get_metadata<'a>(
                &'a mut self,
                options: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>>
            {
                self.inner.get_metadata(options)
            }
        }

        /// A file of several MB: `a` is `0..ROWS`, `b` does not compress.
        /// Ten row groups of several pages each.
        async fn write_file(store: &Arc<dyn ObjectStore>) -> (SchemaRef, usize) {
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
            ]));
            let a: Vec<i64> = (0..ROWS).collect();
            let b: Vec<i64> = a
                .iter()
                .map(|v| v.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64))
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(a)), Arc::new(Int64Array::from(b))],
            )
            .unwrap();
            let props = WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_max_row_group_row_count(Some(ROWS as usize / 10))
                .set_data_page_row_count_limit(4096)
                .set_write_batch_size(4096)
                .build();
            let len = write_parquet_batches(
                Arc::clone(store),
                "read_ahead.parquet",
                vec![batch],
                Some(props),
            )
            .await;
            (schema, len)
        }

        struct Scan {
            /// The metrics of the scan.
            metrics: ExecutionPlanMetricsSet,
            batches: Vec<RecordBatch>,
            /// Bytes of each data fetch.
            fetches: Vec<u64>,
            /// `pool.reserved()` after each batch.
            reserved: Vec<usize>,
        }

        /// Scan the file, with read-ahead if `pool` is set.
        async fn scan(
            pool: Option<Arc<dyn MemoryPool>>,
            predicate: Option<Arc<dyn PhysicalExpr>>,
        ) -> Scan {
            scan_rows(pool, predicate, false).await
        }

        /// [`scan`], with each row group's rows in reverse order if
        /// `reverse_rows`.
        async fn scan_rows(
            pool: Option<Arc<dyn MemoryPool>>,
            predicate: Option<Arc<dyn PhysicalExpr>>,
            reverse_rows: bool,
        ) -> Scan {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let (schema, len) = write_file(&store).await;
            let fetches = Arc::new(Mutex::new(vec![]));
            let factory = RecordingReaderFactory {
                inner: DefaultParquetFileReaderFactory::new(Arc::clone(&store)),
                fetches: Arc::clone(&fetches),
            };
            let metrics = ExecutionPlanMetricsSet::new();
            let mut builder = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[0, 1])
                .with_metrics(metrics.clone())
                .with_parquet_file_reader_factory(Arc::new(factory))
                .with_reverse_rows(reverse_rows);
            if let Some(predicate) = predicate {
                builder = builder
                    .with_predicate(predicate)
                    .with_pushdown_filters(true);
            }
            if let Some(pool) = &pool {
                builder = builder
                    .with_read_ahead_bytes(WINDOW)
                    .with_memory_pool(Arc::clone(pool));
            }
            let morselizer = builder.build();
            let file = PartitionedFile::new("read_ahead.parquet".to_string(), len as u64);
            let mut stream = open_file(&morselizer, file).await.unwrap();
            let mut batches = vec![];
            let mut reserved = vec![];
            while let Some(batch) = stream.next().await {
                batches.push(batch.unwrap());
                reserved.extend(pool.as_ref().map(|p| p.reserved()));
            }
            drop(stream);
            drop(morselizer);
            if let Some(pool) = &pool {
                assert_eq!(pool.reserved(), 0, "the stream returns all it reserved");
            }
            let fetches = fetches.lock().unwrap().clone();
            Scan {
                metrics,
                batches,
                fetches,
                reserved,
            }
        }

        fn concat(batches: &[RecordBatch]) -> RecordBatch {
            concat_batches(&batches[0].schema(), batches).unwrap()
        }

        fn a_lt(value: i64) -> Arc<dyn PhysicalExpr> {
            let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
            logical2physical(&col("a").lt(lit(value)), &schema)
        }

        /// A pool far smaller than the file cannot stop the scan: the bytes
        /// the decoder needs are always granted.
        #[tokio::test]
        async fn small_pool_scan_is_correct_and_releases_all() {
            let expected = scan(None, None).await;
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024));
            let actual = scan(Some(pool), None).await;
            assert_eq!(concat(&actual.batches), concat(&expected.batches));
            assert_eq!(concat(&actual.batches).num_rows(), ROWS as usize);
        }

        /// With room in the pool, the reservation follows what read-ahead
        /// holds and stays within the window plus one required fetch.
        #[tokio::test]
        async fn reservation_is_bounded_by_window() {
            let recorder = Arc::new(PeakRecordingPool::new(Arc::new(
                GreedyMemoryPool::new(1 << 30),
            )));
            let pool: Arc<dyn MemoryPool> = Arc::clone(&recorder) as _;
            let actual = scan(Some(pool), None).await;
            // A required fetch is at most the largest fetch.
            let largest_fetch = *actual.fetches.iter().max().unwrap();
            let peak = recorder.max_reserved() as u64;
            assert!(actual.reserved.iter().any(|&r| r > 0));
            assert!(
                peak <= WINDOW + largest_fetch,
                "peak {peak}, largest fetch {largest_fetch}"
            );
        }

        /// A filter that rejects every row: without read-ahead the scan never
        /// reads `b`. Read-ahead fetches `b` ahead, unless the pool has no
        /// room for it.
        #[tokio::test]
        async fn ranges_a_filter_makes_unnecessary_are_read_ahead_within_the_pool() {
            let bytes = |scan: &Scan| scan.fetches.iter().sum::<u64>();
            let baseline = scan(None, Some(a_lt(-1))).await;
            assert_eq!(
                baseline.batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                0
            );

            let unbounded: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
            let ahead = scan(Some(unbounded), Some(a_lt(-1))).await;
            let full: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
            let required_only = scan(Some(full), Some(a_lt(-1))).await;
            assert!(bytes(&ahead) > bytes(&baseline));
            assert_eq!(bytes(&required_only), bytes(&baseline));
        }

        /// The value of a metric of the scan, or `None` if the scan did not
        /// register it.
        fn metric(scan: &Scan, name: &str) -> Option<usize> {
            scan.metrics
                .clone_inner()
                .sum_by_name(name)
                .map(|value| value.as_usize())
        }

        /// `read_ahead_bytes_fetched` counts the bytes fetched before the
        /// decoder asked for them. A scan without read-ahead registers
        /// neither read-ahead metric.
        #[tokio::test]
        async fn metrics_report_the_bytes_fetched_ahead() {
            let bytes = |scan: &Scan| scan.fetches.iter().sum::<u64>() as usize;
            let baseline = scan(None, Some(a_lt(-1))).await;
            assert_eq!(metric(&baseline, "read_ahead_bytes_fetched"), None);
            assert_eq!(metric(&baseline, "read_ahead_wait_time"), None);

            // The filter rejects every row, so the decoder never asks for
            // `b`. All the bytes above the baseline were fetched ahead.
            let unbounded: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
            let ahead = scan(Some(unbounded), Some(a_lt(-1))).await;
            let fetched_ahead = metric(&ahead, "read_ahead_bytes_fetched").unwrap();
            assert!(fetched_ahead >= bytes(&ahead) - bytes(&baseline));
            assert!(fetched_ahead <= bytes(&ahead));
            assert!(metric(&ahead, "read_ahead_wait_time").is_some());

            // A pool with no room grants no speculative bytes.
            let full: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
            let required_only = scan(Some(full), Some(a_lt(-1))).await;
            assert_eq!(metric(&required_only, "read_ahead_bytes_fetched"), Some(0));
        }

        /// A `reverse_rows` scan decodes a row group at a time. Read-ahead
        /// fetches the next row groups while it does, and the rows are the
        /// same as without read-ahead.
        #[tokio::test]
        async fn reverse_rows_scan_reads_ahead() {
            let expected = scan_rows(None, Some(a_lt(300_000)), true).await;
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
            let actual = scan_rows(Some(pool), Some(a_lt(300_000)), true).await;
            let expected = concat(&expected.batches);
            assert_eq!(expected.num_rows(), 300_000);
            let first = expected
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0);
            assert_eq!(first, 39_999, "row group 0, last row first");
            assert_eq!(concat(&actual.batches), expected);
            assert!(metric(&actual, "read_ahead_bytes_fetched").unwrap() > 0);
        }

        /// A filter toggled off for a fully matched row group and on again
        /// for the next one: the rebuilt decoders release and then read the
        /// filter column again. Read-ahead fetches it again, so the decoder
        /// never waits on a fetch of its own after the first one.
        #[tokio::test]
        async fn filter_toggle_refetches_released_ranges_ahead() {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
            ]));
            // `a >= 500` matches half of row groups 0 and 2, and all of 1.
            let batches = [0, 10_000, 0].map(|base: i64| {
                let a: Vec<i64> = (base..base + 1000).collect();
                let b: Vec<i64> = a.iter().map(|v| v * 3).collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(a)), Arc::new(Int64Array::from(b))],
                )
                .unwrap()
            });
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(1000))
                .build();
            let len = write_parquet_batches(
                Arc::clone(&store),
                "toggle.parquet",
                batches.to_vec(),
                Some(props),
            )
            .await;
            let fetches = Arc::new(Mutex::new(vec![]));
            let factory = RecordingReaderFactory {
                inner: DefaultParquetFileReaderFactory::new(Arc::clone(&store)),
                fetches: Arc::clone(&fetches),
            };
            let metrics = ExecutionPlanMetricsSet::new();
            let predicate = logical2physical(&col("a").gt_eq(lit(500i64)), &schema);
            let morselizer = ParquetMorselizerBuilder::new()
                .with_store(Arc::clone(&store))
                .with_schema(Arc::clone(&schema))
                .with_projection_indices(&[1])
                .with_predicate(predicate)
                .with_pushdown_filters(true)
                .with_row_group_stats_pruning(true)
                .with_metrics(metrics.clone())
                .with_parquet_file_reader_factory(Arc::new(factory))
                .with_read_ahead_bytes(64 * 1024 * 1024)
                .build();
            let file = PartitionedFile::new("toggle.parquet".to_string(), len as u64);
            let (_, rows) =
                count_batches_and_rows(open_file(&morselizer, file).await.unwrap()).await;
            assert_eq!(rows, 2000);
            assert_eq!(
                counter_metric_value(&metrics, "row_filter_skipped_fully_matched"),
                1
            );
            let fetches = fetches.lock().unwrap().clone();
            let fetched: u64 = fetches.iter().sum();
            let ahead = metrics
                .clone_inner()
                .sum_by_name("read_ahead_bytes_fetched")
                .unwrap()
                .as_usize() as u64;
            // The first fetch is the filter column of row group 0, which
            // the decoder asks for. All later fetches are read-ahead.
            assert_eq!(fetched - ahead, fetches[0], "fetches: {fetches:?}");
        }
    }
}
