// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::config::SchemaSource;
use crate::helpers::{
    expr_applicable_for_cols, filter_partitioned_file, pruned_partition_list,
};
use crate::{ListingOptions, ListingTableConfig};
use arrow::datatypes::{DataType, Field, Metadata, Schema, SchemaBuilder, SchemaRef};
use async_trait::async_trait;
use datafusion_catalog::{ScanArgs, ScanResult, Session, TableProvider};
use datafusion_common::pruning::PrunableStatistics;
use datafusion_common::stats::{Precision, is_known_empty};
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{
    Constraints, DFSchema, PhysicalFileStatistics, SchemaExt, SplitPoint, Statistics,
    internal_datafusion_err, plan_err, project_schema,
};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{
    FileScanConfig, FileScanConfigBuilder, output_range_partitioning_from_split_points,
};
use datafusion_datasource::file_sink_config::{FileOutputMode, FileSinkConfig};
#[expect(deprecated)]
use datafusion_datasource::schema_adapter::SchemaAdapterFactory;
use datafusion_datasource::{
    ListingTableUrl, PartitionedFile, TableSchemaBuilder, compute_all_files_statistics,
};
use datafusion_execution::cache::cache_manager::{
    CachedFileMetadata, FileStatisticsCache, SchemaFingerprint, TableScopedPath,
};
use datafusion_expr::dml::InsertOp;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    Expr, Operator, Partitioning as LogicalPartitioning, TableProviderFilterPushDown,
    TableType,
};
use datafusion_physical_expr::{create_lex_ordering, create_physical_partitioning};
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::limit::GlobalLimitExec;
use datafusion_pruning::PruningPredicateBuilder;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt, TryStreamExt, future, stream};
use object_store::ObjectStore;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Result of a file listing operation from [`ListingTable::list_files_for_scan`].
#[derive(Debug)]
pub struct ListFilesResult {
    /// File groups organized by the partitioning strategy.
    pub file_groups: Vec<FileGroup>,
    /// Aggregated statistics for all files.
    pub statistics: Statistics,
    /// Whether files are grouped by partition values.
    pub grouped_by_partition: bool,
    /// Boundaries between file groups, empty unless `grouped_by_partition` is true.
    pub partition_split_points: Vec<SplitPoint>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DictionaryFilterUse {
    Unreferenced,
    Supported,
    Unsupported,
}

impl DictionaryFilterUse {
    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unsupported, _) | (_, Self::Unsupported) => Self::Unsupported,
            (Self::Supported, _) | (_, Self::Supported) => Self::Supported,
            (Self::Unreferenced, Self::Unreferenced) => Self::Unreferenced,
        }
    }
}

/// Built in [`TableProvider`] that reads data from one or more files as a single table.
///
/// The files are read using an  [`ObjectStore`] instance, for example from
/// local files or objects from AWS S3.
///
/// # Features:
/// * Reading multiple files as a single table
/// * Hive style partitioning (e.g., directories named `date=2024-06-01`)
/// * Merges schemas from files with compatible but not identical schemas (see [`ListingTableConfig::file_schema`])
/// * `limit`, `skip`, `filter` and `projection` pushdown for formats that support it (e.g.,
///   Parquet)
/// * Statistics collection and pruning based on file metadata
/// * Pre-existing sort order (see [`ListingOptions::file_sort_order`])
/// * Metadata caching to speed up repeated queries (see [`FileMetadataCache`])
/// * Statistics caching (see [`FileStatisticsCache`])
///
/// [`FileMetadataCache`]: datafusion_execution::cache::cache_manager::FileMetadataCache
///
/// # Reading Directories and Hive Style Partitioning
///
/// For example, given the `table1` directory (or object store prefix)
///
/// ```text
/// table1
///  ├── file1.parquet
///  └── file2.parquet
/// ```
///
/// A `ListingTable` would read the files `file1.parquet` and `file2.parquet` as
/// a single table, merging the schemas if the files have compatible but not
/// identical schemas.
///
/// Given the `table2` directory (or object store prefix)
///
/// ```text
/// table2
///  ├── date=2024-06-01
///  │    ├── file3.parquet
///  │    └── file4.parquet
///  └── date=2024-06-02
///       └── file5.parquet
/// ```
///
/// A `ListingTable` would read the files `file3.parquet`, `file4.parquet`, and
/// `file5.parquet` as a single table, again merging schemas if necessary.
///
/// Given the hive style partitioning structure (e.g,. directories named
/// `date=2024-06-01` and `date=2026-06-02`), `ListingTable` also adds a `date`
/// column when reading the table:
/// * The files in `table2/date=2024-06-01` will have the value `2024-06-01`
/// * The files in `table2/date=2024-06-02` will have the value `2024-06-02`.
///
/// If the query has a predicate like `WHERE date = '2024-06-01'`
/// only the corresponding directory will be read.
///
/// # See Also
///
/// 1. [`ListingTableConfig`]: Configuration options
/// 1. [`DataSourceExec`]: `ExecutionPlan` used by `ListingTable`
///
/// [`DataSourceExec`]: datafusion_datasource::source::DataSourceExec
///
/// # Caching Metadata
///
/// Some formats, such as Parquet, use the `FileMetadataCache` to cache file
/// metadata that is needed to execute but expensive to read, such as row
/// groups and statistics. The cache is scoped to the `SessionContext` and can
/// be configured via the [runtime config options].
///
/// [runtime config options]: https://datafusion.apache.org/user-guide/configs.html#runtime-configuration-settings
///
/// # Example: Read a directory of parquet files using a [`ListingTable`]
///
/// ```no_run
/// # use datafusion_common::Result;
/// # use std::sync::Arc;
/// # use datafusion_catalog::TableProvider;
/// # use datafusion_catalog_listing::{ListingOptions, ListingTable, ListingTableConfig};
/// # use datafusion_datasource::ListingTableUrl;
/// # use datafusion_datasource_parquet::file_format::ParquetFormat;/// #
/// # use datafusion_catalog::Session;
/// async fn get_listing_table(session: &dyn Session) -> Result<Arc<dyn TableProvider>> {
///     let table_path = "/path/to/parquet";
///
///     // Parse the path
///     let table_path = ListingTableUrl::parse(table_path)?;
///
///     // Create default parquet options
///     let file_format = ParquetFormat::new();
///     let listing_options = ListingOptions::new(Arc::new(file_format))
///         .with_file_extension(".parquet");
///
/// // Resolve the schema
/// let resolved_schema = listing_options
///    .infer_schema(session, &table_path)
///    .await?;
///
/// let config = ListingTableConfig::new(table_path)
///   .with_listing_options(listing_options)
///   .with_schema(resolved_schema);
///
/// // Create a new TableProvider
/// let provider = Arc::new(ListingTable::try_new(config)?);
///
/// Ok(provider)
/// }
/// ```
#[derive(Debug, Clone)]
pub struct ListingTable {
    table_paths: Vec<ListingTableUrl>,
    /// `file_schema` contains only the columns physically stored in the data files themselves.
    ///     - Represents the actual fields found in files like Parquet, CSV, etc.
    ///     - Used when reading the raw data from files
    file_schema: SchemaRef,
    /// `table_schema` combines `file_schema` + partition columns
    ///     - Partition columns are derived from directory paths (not stored in files)
    ///     - These are columns like "year=2022/month=01" in paths like `/data/year=2022/month=01/file.parquet`
    table_schema: SchemaRef,
    /// Indicates how the schema was derived (inferred or explicitly specified)
    schema_source: SchemaSource,
    /// Options used to configure the listing table such as the file format
    /// and partitioning information
    options: ListingOptions,
    /// The SQL definition for this table, if any
    definition: Option<String>,
    /// Cache for collected file statistics
    collected_statistics: Option<Arc<FileStatisticsCache>>,
    /// Constraints applied to this table
    constraints: Constraints,
    /// Column default expressions for columns that are not physically present in the data files
    column_defaults: HashMap<String, Expr>,
    /// Optional [`PhysicalExprAdapterFactory`] for creating physical expression adapters
    expr_adapter_factory: Option<Arc<dyn PhysicalExprAdapterFactory>>,
    /// Precomputed fingerprint of `file_schema` for file-statistics cache
    /// validation. Constant for the table, so computed once here instead of per
    /// file.
    file_schema_fingerprint: Arc<SchemaFingerprint>,
}

impl ListingTable {
    /// Create new [`ListingTable`]
    ///
    /// See documentation and example on [`ListingTable`] and [`ListingTableConfig`]
    pub fn try_new(config: ListingTableConfig) -> datafusion_common::Result<Self> {
        // Extract schema_source before moving other parts of the config
        let schema_source = config.schema_source();

        let file_schema = config
            .file_schema
            .ok_or_else(|| internal_datafusion_err!("No schema provided."))?;

        let options = config
            .options
            .ok_or_else(|| internal_datafusion_err!("No ListingOptions provided"))?;

        // Files may physically contain the partition columns, for example when
        // they were written with `keep_partition_by_columns = true`. Partition
        // column values are always taken from the path, so drop such columns
        // from the file schema to avoid duplicated fields in the table schema.
        let file_schema = if options
            .table_partition_cols
            .iter()
            .any(|(name, _)| file_schema.field_with_name(name).is_ok())
        {
            let indices: Vec<usize> = file_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| {
                    !options
                        .table_partition_cols
                        .iter()
                        .any(|(name, _)| name == field.name())
                })
                .map(|(idx, _)| idx)
                .collect();
            Arc::new(file_schema.project(&indices)?)
        } else {
            file_schema
        };

        // Add the partition columns to the file schema. They are nullable because a Hive
        // compliant writer spells a null partition value with a placeholder directory name
        // (see `ExecutionOptions::listing_table_hive_default_partition_name`).
        let mut builder = SchemaBuilder::from(file_schema.as_ref().to_owned());
        for (part_col_name, part_col_type) in &options.table_partition_cols {
            builder.push(Field::new(part_col_name, part_col_type.clone(), true));
        }

        let table_schema = Arc::new(
            builder
                .finish()
                .with_metadata(file_schema.metadata().clone()),
        );

        let file_schema_fingerprint =
            Arc::new(SchemaFingerprint::from_schema(&file_schema));

        let table = Self {
            table_paths: config.table_paths,
            file_schema,
            table_schema,
            schema_source,
            options,
            definition: None,
            collected_statistics: None,
            constraints: Constraints::default(),
            column_defaults: HashMap::new(),
            expr_adapter_factory: config.expr_adapter_factory,
            file_schema_fingerprint,
        };

        Ok(table)
    }

    /// Assign constraints
    pub fn with_constraints(mut self, constraints: Constraints) -> Self {
        self.constraints = constraints;
        self
    }

    /// Assign column defaults
    pub fn with_column_defaults(
        mut self,
        column_defaults: HashMap<String, Expr>,
    ) -> Self {
        self.column_defaults = column_defaults;
        self
    }

    /// Set the [`FileStatisticsCache`] used to cache parquet file statistics.
    ///
    /// Setting a statistics cache on the `SessionContext` can avoid refetching statistics
    /// multiple times in the same session.
    ///
    pub fn with_cache(mut self, cache: Option<Arc<FileStatisticsCache>>) -> Self {
        self.collected_statistics = cache;
        self
    }

    /// Returns the [`FileStatisticsCache`] used to cache parquet file statistics, if set.
    pub fn cache(&self) -> Option<&Arc<FileStatisticsCache>> {
        self.collected_statistics.as_ref()
    }

    /// Specify the SQL definition for this table, if any
    pub fn with_definition(mut self, definition: Option<String>) -> Self {
        self.definition = definition;
        self
    }

    /// Get paths ref
    pub fn table_paths(&self) -> &Vec<ListingTableUrl> {
        &self.table_paths
    }

    /// Get options ref
    pub fn options(&self) -> &ListingOptions {
        &self.options
    }

    /// Get the schema source
    pub fn schema_source(&self) -> SchemaSource {
        self.schema_source
    }

    /// Returns the physical schema of the files, excluding partition columns.
    pub fn file_schema(&self) -> &SchemaRef {
        &self.file_schema
    }

    /// Deprecated: Set the [`SchemaAdapterFactory`] for this [`ListingTable`]
    ///
    /// `SchemaAdapterFactory` has been removed. Use [`ListingTableConfig::with_expr_adapter_factory`]
    /// and `PhysicalExprAdapterFactory` instead. See the [52.0.0 upgrade guide] for more details.
    ///
    /// [52.0.0 upgrade guide]: https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#schemaadapter-and-schemaadapterfactory-completely-removed
    ///
    /// This method is a no-op and returns `self` unchanged.
    #[deprecated(
        since = "52.0.0",
        note = "SchemaAdapterFactory has been removed. Use ListingTableConfig::with_expr_adapter_factory and PhysicalExprAdapterFactory instead. See the 52.0.0 upgrade guide for more details: https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#schemaadapter-and-schemaadapterfactory-completely-removed"
    )]
    #[expect(deprecated)]
    pub fn with_schema_adapter_factory(
        self,
        _schema_adapter_factory: Arc<dyn SchemaAdapterFactory>,
    ) -> Self {
        // No-op - just return self unchanged
        self
    }

    /// Returns the [`PhysicalExprAdapterFactory`] used by this [`ListingTable`], if set.
    pub fn expr_adapter_factory(&self) -> Option<&Arc<dyn PhysicalExprAdapterFactory>> {
        self.expr_adapter_factory.as_ref()
    }

    /// Set the [`PhysicalExprAdapterFactory`] for this [`ListingTable`].
    pub fn with_expr_adapter_factory(
        mut self,
        expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    ) -> Self {
        self.expr_adapter_factory = Some(expr_adapter_factory);
        self
    }

    /// Deprecated: Returns the [`SchemaAdapterFactory`] used by this [`ListingTable`].
    ///
    /// `SchemaAdapterFactory` has been removed. Use `PhysicalExprAdapterFactory` instead.
    /// See the [52.0.0 upgrade guide] for more details.
    ///
    /// [52.0.0 upgrade guide]: https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#schemaadapter-and-schemaadapterfactory-completely-removed
    ///
    /// Always returns `None`.
    #[deprecated(
        since = "52.0.0",
        note = "SchemaAdapterFactory has been removed. Use PhysicalExprAdapterFactory instead. See the 52.0.0 upgrade guide for more details: https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#schemaadapter-and-schemaadapterfactory-completely-removed"
    )]
    #[expect(deprecated)]
    pub fn schema_adapter_factory(&self) -> Option<Arc<dyn SchemaAdapterFactory>> {
        None
    }

    /// Creates a file source for this table
    fn create_file_source(&self) -> Arc<dyn FileSource> {
        let table_schema = TableSchemaBuilder::from(&self.file_schema)
            .with_table_partition_cols(
                self.options
                    .table_partition_cols
                    .iter()
                    // Nullable to match the table schema built in `try_new`.
                    .map(|(col, field)| Arc::new(Field::new(col, field.clone(), true)))
                    .collect::<Vec<_>>(),
            )
            .build();

        self.options.format.file_source(table_schema)
    }

    /// Creates output ordering from user-specified file_sort_order or derives
    /// from file orderings when user doesn't specify.
    ///
    /// If user specified `file_sort_order`, that takes precedence.
    /// Otherwise, attempts to derive common ordering from file orderings in
    /// the provided file groups.
    pub fn try_create_output_ordering(
        &self,
        execution_props: &ExecutionProps,
        file_groups: &[FileGroup],
    ) -> datafusion_common::Result<Vec<LexOrdering>> {
        // If user specified sort order, use that
        if !self.options.file_sort_order.is_empty() {
            return create_lex_ordering(
                &self.table_schema,
                &self.options.file_sort_order,
                execution_props,
            );
        }
        if let Some(ordering) = derive_common_ordering_from_files(file_groups) {
            return Ok(vec![ordering]);
        }
        Ok(vec![])
    }
}

/// Derives a common ordering from file orderings across all file groups.
///
/// Returns the common ordering if all files have compatible orderings,
/// otherwise returns None.
///
/// The function finds the longest common prefix among all file orderings.
/// For example, if files have orderings `[a, b, c]` and `[a, b]`, the common
/// ordering is `[a, b]`.
fn derive_common_ordering_from_files(file_groups: &[FileGroup]) -> Option<LexOrdering> {
    enum CurrentOrderingState {
        /// Initial state before processing any files
        FirstFile,
        /// Some common ordering found so far
        SomeOrdering(LexOrdering),
        /// No files have ordering
        NoOrdering,
    }
    let mut state = CurrentOrderingState::FirstFile;

    // Collect file orderings and track counts
    for group in file_groups {
        for file in group.iter() {
            if file.statistics.as_deref().is_some_and(is_known_empty) {
                continue;
            }
            state = match (&state, &file.ordering) {
                // If this is the first file with ordering, set it as current
                (CurrentOrderingState::FirstFile, Some(ordering)) => {
                    CurrentOrderingState::SomeOrdering(ordering.clone())
                }
                (CurrentOrderingState::FirstFile, None) => {
                    CurrentOrderingState::NoOrdering
                }
                // If we have an existing ordering, find common prefix with new ordering
                (CurrentOrderingState::SomeOrdering(current), Some(ordering)) => {
                    // Find common prefix between current and new ordering
                    let prefix_len = current
                        .as_ref()
                        .iter()
                        .zip(ordering.as_ref().iter())
                        .take_while(|(a, b)| a == b)
                        .count();
                    if prefix_len == 0 {
                        log::trace!(
                            "Cannot derive common ordering: no common prefix between orderings {current:?} and {ordering:?}"
                        );
                        return None;
                    } else {
                        let ordering =
                            LexOrdering::new(current.as_ref()[..prefix_len].to_vec())
                                .expect("prefix_len > 0, so ordering must be valid");
                        CurrentOrderingState::SomeOrdering(ordering)
                    }
                }
                // If one file has ordering and another doesn't, no common ordering
                // Return None and log a trace message explaining why
                (CurrentOrderingState::SomeOrdering(ordering), None)
                | (CurrentOrderingState::NoOrdering, Some(ordering)) => {
                    log::trace!(
                        "Cannot derive common ordering: some files have ordering {ordering:?}, others don't"
                    );
                    return None;
                }
                // Both have no ordering, remain in NoOrdering state
                (CurrentOrderingState::NoOrdering, None) => {
                    CurrentOrderingState::NoOrdering
                }
            };
        }
    }

    match state {
        CurrentOrderingState::SomeOrdering(ordering) => Some(ordering),
        _ => None,
    }
}

fn filter_file_group_by_partition_filters(
    file_group: FileGroup,
    filters: &[Expr],
    df_schema: &DFSchema,
) -> datafusion_common::Result<FileGroup> {
    let files = file_group
        .into_inner()
        .into_iter()
        .map(|file| filter_partitioned_file(file, filters, df_schema))
        .filter_map(Result::transpose)
        .collect::<datafusion_common::Result<Vec<_>>>()?;
    Ok(FileGroup::new(files))
}

// Expressions can be used for partition pruning if they can be evaluated using
// only the partition columns and there are partition columns.
fn can_be_evaluated_for_partition_pruning(
    partition_column_names: &[&str],
    expr: &Expr,
) -> bool {
    !partition_column_names.is_empty()
        && expr_applicable_for_cols(partition_column_names, expr)
}

#[async_trait]
impl TableProvider for ListingTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.table_schema)
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.constraints)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // Hand-written `#[async_trait]` expansion to reduce compile time. See
    // <https://github.com/apache/datafusion/issues/13814#issuecomment-5292709677>
    fn scan<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        projection: Option<&'life2 [usize]>,
        filters: &'life3 [Expr],
        limit: Option<usize>,
    ) -> BoxFuture<'async_trait, datafusion_common::Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        self.scan_boxed(state, projection, filters, limit)
    }

    // Hand-written `#[async_trait]` expansion to reduce compile time. See
    // <https://github.com/apache/datafusion/issues/13814#issuecomment-5292709677>
    fn scan_with_args<'a, 'life0, 'life1, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        args: ScanArgs<'a>,
    ) -> BoxFuture<'async_trait, datafusion_common::Result<ScanResult>>
    where
        'a: 'async_trait,
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.scan_with_args_boxed(state, args)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion_common::Result<Vec<TableProviderFilterPushDown>> {
        let partition_column_names = self
            .options
            .table_partition_cols
            .iter()
            .map(|col| col.0.as_str())
            .collect::<Vec<_>>();
        filters
            .iter()
            .map(|filter| {
                if can_be_evaluated_for_partition_pruning(&partition_column_names, filter)
                {
                    // if filter can be handled by partition pruning, it is exact
                    return Ok(TableProviderFilterPushDown::Exact);
                }

                Ok(TableProviderFilterPushDown::Inexact)
            })
            .collect()
    }

    fn supports_skip_pushdown(&self) -> bool {
        true
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.definition.as_deref()
    }

    // Hand-written `#[async_trait]` expansion to reduce compile time. See
    // <https://github.com/apache/datafusion/issues/13814#issuecomment-5292709677>
    fn insert_into<'life0, 'life1, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> BoxFuture<'async_trait, datafusion_common::Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.insert_into_boxed(state, input, insert_op)
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.column_defaults.get(column)
    }
}

impl ListingTable {
    fn filter_dictionary_use(expr: &Expr, column_name: &str) -> DictionaryFilterUse {
        let references_column = |expr: &Expr| {
            expr.exists(|expr| {
                Ok(matches!(expr, Expr::Column(column) if column.name == column_name))
            })
            .expect("logical expression column search is infallible")
        };
        match expr {
            Expr::BinaryExpr(binary) => match binary.op {
                Operator::And | Operator::Or => {
                    Self::filter_dictionary_use(binary.left.as_ref(), column_name)
                        .combine(Self::filter_dictionary_use(
                            binary.right.as_ref(),
                            column_name,
                        ))
                }
                Operator::Eq => {
                    let is_column = |expr: &Expr| matches!(expr, Expr::Column(column) if column.name == column_name);
                    if (is_column(binary.left.as_ref())
                        && matches!(binary.right.as_ref(), Expr::Literal(_, _)))
                        || (is_column(binary.right.as_ref())
                            && matches!(binary.left.as_ref(), Expr::Literal(_, _)))
                    {
                        DictionaryFilterUse::Supported
                    } else if references_column(expr) {
                        DictionaryFilterUse::Unsupported
                    } else {
                        DictionaryFilterUse::Unreferenced
                    }
                }
                _ if references_column(expr) => DictionaryFilterUse::Unsupported,
                _ => DictionaryFilterUse::Unreferenced,
            },
            Expr::InList(in_list)
                if !in_list.negated
                    && !in_list.list.is_empty()
                    && matches!(in_list.expr.as_ref(), Expr::Column(column) if column.name == column_name)
                    && in_list
                        .list
                        .iter()
                        .all(|expr| matches!(expr, Expr::Literal(_, _))) =>
            {
                DictionaryFilterUse::Supported
            }
            _ if references_column(expr) => DictionaryFilterUse::Unsupported,
            _ => DictionaryFilterUse::Unreferenced,
        }
    }

    fn physical_statistics_columns(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Vec<usize> {
        let options = state.config_options();
        if !options.execution.collect_statistics
            || !options.optimizer.enable_dictionary_preservation
        {
            return vec![];
        }

        let file_fields = self.file_schema.fields();
        let is_utf8_view = |index: &usize| {
            file_fields
                .get(*index)
                .is_some_and(|field| field.data_type() == &DataType::Utf8View)
        };
        let mut columns: Vec<_> = match projection {
            Some(projection) => projection.iter().copied().filter(is_utf8_view).collect(),
            None => (0..file_fields.len()).filter(is_utf8_view).collect(),
        };
        columns.sort_unstable();
        columns.dedup();

        // Avoid inspecting predicates for scans that cannot use physical
        // string statistics. This is the common path for numeric projections
        // and when the optimization is disabled.
        if columns.is_empty() || filters.is_empty() {
            return columns;
        }

        columns.retain(|index| {
            file_fields.get(*index).is_some_and(|field| {
                filters.iter().all(|filter| {
                    Self::filter_dictionary_use(filter, field.name())
                        != DictionaryFilterUse::Unsupported
                })
            })
        });
        columns
    }

    fn scan_with_args_boxed<'a>(
        &'a self,
        state: &'a dyn Session,
        args: ScanArgs<'a>,
    ) -> BoxFuture<'a, datafusion_common::Result<ScanResult>> {
        Box::pin(self.scan_with_args_inner(state, args))
    }

    async fn scan_with_args_inner(
        &self,
        state: &dyn Session,
        args: ScanArgs<'_>,
    ) -> datafusion_common::Result<ScanResult> {
        let projection = args.projection().map(|p| p.to_vec());
        let filters = args.filters().map(|f| f.to_vec()).unwrap_or_default();
        let limit = args.limit();
        let skip = args.skip();
        // The scan must read enough rows to satisfy `skip + limit`, not
        // just `limit`, before any rows are skipped below.
        let inflated_limit = limit.map(|l| l.saturating_add(skip.unwrap_or(0)));

        // extract types of partition columns
        let table_partition_cols = self
            .options
            .table_partition_cols
            .iter()
            .map(|col| Ok(Arc::new(self.table_schema.field_with_name(&col.0)?.clone())))
            .collect::<datafusion_common::Result<Vec<_>>>()?;

        let table_partition_col_names = table_partition_cols
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();

        // If the filters can be resolved using only partition cols, there is no need to
        // pushdown it to TableScan, otherwise, `unhandled` pruning predicates will be generated
        let (partition_filters, filters): (Vec<_>, Vec<_>) =
            filters.iter().cloned().partition(|filter| {
                can_be_evaluated_for_partition_pruning(&table_partition_col_names, filter)
            });
        let physical_statistics_columns = if limit.is_none() {
            // A data filter can remain transparent to a dictionary grouping
            // column when it does not reference that column. Equality and
            // `IN` filters can also benefit when the string is discarded
            // immediately afterwards.
            self.physical_statistics_columns(state, projection.as_deref(), &filters)
        } else {
            vec![]
        };

        let declared_output_partitioning = self.options.output_partitioning.as_ref();

        // We should not limit files before assigning declared output partitions
        // or before applying non-partition filters.
        let statistic_file_limit =
            if filters.is_empty() && declared_output_partitioning.is_none() {
                inflated_limit
            } else {
                None
            };
        let file_group_count = declared_output_partitioning
            .and_then(LogicalPartitioning::partition_count)
            .unwrap_or_else(|| state.config().target_partitions());

        let ListFilesResult {
            file_groups: mut partitioned_file_lists,
            statistics,
            grouped_by_partition: partitioned_by_file_group,
            partition_split_points,
        } = self
            .list_files_for_scan_inner(
                state,
                &partition_filters,
                &filters,
                statistic_file_limit,
                &physical_statistics_columns,
            )
            .await?;

        // if no files need to be read, return an `EmptyExec`
        if partitioned_file_lists.is_empty() {
            let projected_schema = project_schema(&self.schema(), projection.as_ref())?;
            return Ok(ScanResult::new(Arc::new(EmptyExec::new(projected_schema))));
        }

        let output_ordering = self.try_create_output_ordering(
            state.execution_props(),
            &partitioned_file_lists,
        )?;
        let split_file_groups_by_statistics = declared_output_partitioning.is_none()
            && state
                .config_options()
                .execution
                .split_file_groups_by_statistics;
        let mut regrouped_by_statistics = false;
        match split_file_groups_by_statistics
            .then(|| {
                output_ordering.first().map(|output_ordering| {
                    FileScanConfig::split_groups_by_statistics_with_target_partitions(
                        &self.table_schema,
                        &partitioned_file_lists,
                        output_ordering,
                        file_group_count,
                    )
                })
            })
            .flatten()
        {
            Some(Err(e)) => log::debug!("failed to split file groups by statistics: {e}"),
            Some(Ok(new_groups)) => {
                if new_groups.len() <= file_group_count {
                    partitioned_file_lists = new_groups;
                    regrouped_by_statistics = true;
                } else {
                    log::debug!(
                        "attempted to split file groups by statistics, but there were more file groups than target_partitions; falling back to unordered"
                    )
                }
            }
            None => {} // no ordering required
        }

        let output_partitioning = if let Some(output_partitioning) =
            declared_output_partitioning
        {
            let output_partitioning = match output_partitioning {
                LogicalPartitioning::RoundRobinBatch(_) => {
                    return datafusion_common::not_impl_err!(
                        "RoundRobinBatch output partitioning is not supported for ListingTable"
                    );
                }
                LogicalPartitioning::DistributeBy(_) => {
                    return datafusion_common::not_impl_err!(
                        "DistributeBy output partitioning is not supported for ListingTable"
                    );
                }
                LogicalPartitioning::Hash(_, _) | LogicalPartitioning::Range(_) => {
                    let df_schema = DFSchema::try_from(Arc::clone(&self.table_schema))?;
                    create_physical_partitioning(
                        output_partitioning,
                        &df_schema,
                        state.execution_props(),
                        &PhysicalPlanningContext::default(),
                    )?
                }
            };
            Some(output_partitioning)
        } else if partitioned_by_file_group && !regrouped_by_statistics {
            output_range_partitioning_from_split_points(
                &self.table_schema,
                &table_partition_cols.into(),
                partition_split_points,
            )?
        } else {
            None
        };
        if let Some(output_partitioning) = &output_partitioning {
            let partition_count = output_partitioning.partition_count();
            if partitioned_file_lists.len() != partition_count {
                return plan_err!(
                    "ListingTable output_partitioning has {partition_count} partitions, but the scan has {} file groups",
                    partitioned_file_lists.len()
                );
            }
        }

        let Some(object_store_url) =
            self.table_paths.first().map(ListingTableUrl::object_store)
        else {
            return Ok(ScanResult::new(Arc::new(EmptyExec::new(Arc::new(
                Schema::empty(),
            )))));
        };

        let file_source = self.create_file_source();
        let scan_config = FileScanConfigBuilder::new(object_store_url, file_source)
            .with_file_groups(partitioned_file_lists)
            .with_constraints(self.constraints.clone())
            .with_statistics(statistics)
            .with_projection_indices(projection)?
            .with_limit(inflated_limit)
            .with_output_ordering(output_ordering)
            .with_output_partitioning(output_partitioning)
            .with_expr_adapter(self.expr_adapter_factory.clone())
            .build();

        // create the execution plan
        let plan = self
            .options
            .format
            .create_physical_plan(state, scan_config)
            .await?;

        let plan: Arc<dyn ExecutionPlan> = match skip {
            Some(skip) => Arc::new(GlobalLimitExec::new(plan, skip, limit)),
            None => plan,
        };

        Ok(ScanResult::new(plan))
    }

    fn scan_boxed<'a>(
        &'a self,
        state: &'a dyn Session,
        projection: Option<&'a [usize]>,
        filters: &'a [Expr],
        limit: Option<usize>,
    ) -> BoxFuture<'a, datafusion_common::Result<Arc<dyn ExecutionPlan>>> {
        Box::pin(self.scan_inner(state, projection, filters, limit))
    }

    async fn scan_inner(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let options = ScanArgs::default()
            .with_projection(projection)
            .with_filters(Some(filters))
            .with_limit(limit);
        Ok(self.scan_with_args(state, options).await?.into_inner())
    }

    fn insert_into_boxed<'a>(
        &'a self,
        state: &'a dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> BoxFuture<'a, datafusion_common::Result<Arc<dyn ExecutionPlan>>> {
        Box::pin(self.insert_into_inner(state, input, insert_op))
    }

    async fn insert_into_inner(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        // Check that the schema of the plan matches the schema of this table.
        self.schema()
            .logically_equivalent_names_and_types(&input.schema())?;

        let table_path = &self.table_paths()[0];
        if !table_path.is_collection() {
            return plan_err!(
                "Inserting into a ListingTable backed by a single file is not supported, URL is possibly missing a trailing `/`. \
                To append to an existing file use StreamTable, e.g. by using CREATE UNBOUNDED EXTERNAL TABLE"
            );
        }

        // Get the object store for the table path.
        let store = state.runtime_env().object_store(table_path)?;

        let file_list_stream = pruned_partition_list(
            state,
            store.as_ref(),
            table_path,
            &[],
            &self.options.file_extension,
            &self.options.table_partition_cols,
        )
        .await?;

        let file_group = file_list_stream.try_collect::<Vec<_>>().await?.into();
        let keep_partition_by_columns =
            state.config_options().execution.keep_partition_by_columns;

        // Invalidate cache entries for this table if they exist
        if let Some(lfc) = state.runtime_env().cache_manager.get_list_files_cache() {
            if let Some(table_ref) = table_path.get_table_ref() {
                lfc.drop_table_entries(table_ref)?;
            } else {
                let table_prefix = table_path.prefix();
                let keys: Vec<_> = lfc
                    .list_entries()
                    .into_keys()
                    .filter(|key| {
                        key.table.is_none()
                            && (key.path.prefix_matches(table_prefix)
                                || table_prefix.prefix_matches(&key.path))
                    })
                    .collect();
                for key in keys {
                    let _ = lfc.remove(&key);
                }
            }
        }

        // Sink related option, apart from format
        let config = FileSinkConfig {
            original_url: String::default(),
            object_store_url: self.table_paths()[0].object_store(),
            table_paths: self.table_paths().clone(),
            file_group,
            output_schema: self.schema(),
            table_partition_cols: self.options.table_partition_cols.clone(),
            insert_op,
            keep_partition_by_columns,
            file_extension: self.options().format.get_ext(),
            file_output_mode: FileOutputMode::Automatic,
        };

        // For writes, we only use user-specified ordering (no file groups to derive from)
        let orderings = self.try_create_output_ordering(state.execution_props(), &[])?;
        // It is sufficient to pass only one of the equivalent orderings:
        let order_requirements = orderings.into_iter().next().map(Into::into);

        self.options()
            .format
            .create_writer_physical_plan(input, state, config, order_requirements)
            .await
    }
}

impl ListingTable {
    /// Get the list of files for a scan as well as the file level statistics.
    /// The list is grouped to let the execution plan know how the files should
    /// be distributed to different threads / executors.
    ///
    /// If [`ListingOptions::output_partitioning`] is set, returns one file
    /// group per declared partition, including empty trailing groups.
    pub async fn list_files_for_scan<'a>(
        &'a self,
        ctx: &'a dyn Session,
        filters: &'a [Expr],
        limit: Option<usize>,
    ) -> datafusion_common::Result<ListFilesResult> {
        let physical_statistics_columns = if limit.is_none() {
            self.physical_statistics_columns(ctx, None, filters)
        } else {
            vec![]
        };
        self.list_files_for_scan_inner(
            ctx,
            filters,
            &[],
            limit,
            &physical_statistics_columns,
        )
        .await
    }

    async fn list_files_for_scan_inner<'a>(
        &'a self,
        ctx: &'a dyn Session,
        partition_filters: &'a [Expr],
        data_filters: &'a [Expr],
        limit: Option<usize>,
        physical_statistics_columns: &[usize],
    ) -> datafusion_common::Result<ListFilesResult> {
        // Declared layouts must retain their partition identities, including empty groups.
        if let Some(output_partitioning) = self.options.output_partitioning.as_ref() {
            self.list_files_for_declared_output_partitioning(
                ctx,
                output_partitioning,
                partition_filters,
                physical_statistics_columns,
            )
            .await
        } else {
            self.list_files_for_regular_scan(
                ctx,
                partition_filters,
                data_filters,
                limit,
                physical_statistics_columns,
            )
            .await
        }
    }

    async fn collect_files_for_scan<'a>(
        &'a self,
        ctx: &'a dyn Session,
        store: &'a Arc<dyn ObjectStore>,
        listing_time_filters: &'a [Expr],
        file_limit: Option<usize>,
        physical_statistics_columns: &[usize],
    ) -> datafusion_common::Result<(FileGroup, bool)> {
        // list files (with partitions)
        let file_list = future::try_join_all(self.table_paths.iter().map(|table_path| {
            pruned_partition_list(
                ctx,
                store.as_ref(),
                table_path,
                listing_time_filters,
                &self.options.file_extension,
                &self.options.table_partition_cols,
            )
        }))
        .await?;
        let meta_fetch_concurrency =
            ctx.config_options().execution.meta_fetch_concurrency.get();
        // Table paths can overlap, for example when one path is a directory and
        // another names a file inside it. A ListingTable uses one object store,
        // so the object path uniquely identifies a file within this scan.
        let mut seen_files = HashSet::new();
        let file_list = stream::iter(file_list)
            .flatten_unordered(meta_fetch_concurrency)
            .try_filter(move |file| {
                future::ready(seen_files.insert(file.object_meta.location.clone()))
            });
        // collect the statistics and ordering if required by the config
        let files = file_list
            .map(|part_file| async {
                let part_file = part_file?;
                let (statistics, ordering, physical_statistics) =
                    if ctx.config().collect_statistics() {
                        self.do_collect_statistics_and_ordering(
                            ctx,
                            store,
                            &part_file,
                            physical_statistics_columns,
                        )
                        .await?
                    } else {
                        (
                            Arc::new(Statistics::new_unknown(&self.file_schema)),
                            None,
                            None,
                        )
                    };
                let mut part_file = part_file
                    .with_statistics(statistics)
                    .with_ordering(ordering);
                if let Some(statistics) = physical_statistics {
                    part_file.extensions.insert_arc(statistics);
                }
                Ok(part_file)
            })
            .boxed()
            .buffer_unordered(
                ctx.config_options().execution.meta_fetch_concurrency.get(),
            );

        get_files_with_limit(files, file_limit, ctx.config().collect_statistics()).await
    }

    /// Build a predicate that can remove files whose collected statistics prove
    /// the filter cannot match. This performs no I/O and leaves the normal row
    /// filters in place.
    fn file_statistics_pruning_predicate(
        &self,
        ctx: &dyn Session,
        filters: &[Expr],
    ) -> Option<Arc<datafusion_pruning::PruningPredicate>> {
        if !ctx.config().collect_statistics() || self.expr_adapter_factory.is_some() {
            return None;
        }
        // Custom adapters can change values relative to file statistics, and volatile
        // expressions must not be evaluated while planning.
        let filter = filters
            .iter()
            .filter(|f| !f.is_volatile())
            .cloned()
            .reduce(Expr::and)?;
        let Ok(schema) = DFSchema::try_from(self.table_schema.as_ref().clone()) else {
            return None;
        };
        let Ok(predicate) = ctx.create_physical_expr(filter, &schema) else {
            return None;
        };
        PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(&self.table_schema))
            .build(predicate)
    }

    fn prune_files_by_statistics(
        &self,
        predicate: Option<&datafusion_pruning::PruningPredicate>,
        files: FileGroup,
    ) -> FileGroup {
        let Some(predicate) = predicate else {
            return files;
        };
        prune_collected_files(predicate, &self.file_schema, files)
    }

    async fn list_files_for_regular_scan<'a>(
        &'a self,
        ctx: &'a dyn Session,
        filters: &'a [Expr],
        data_filters: &'a [Expr],
        limit: Option<usize>,
        physical_statistics_columns: &[usize],
    ) -> datafusion_common::Result<ListFilesResult> {
        let file_group_count = ctx.config().target_partitions();
        if file_group_count == 0 {
            return plan_err!(
                "ListingTable requires target_partitions to be greater than zero"
            );
        }

        let store = if let Some(url) = self.table_paths.first() {
            ctx.runtime_env().object_store(url)?
        } else {
            return Ok(ListFilesResult {
                file_groups: vec![],
                statistics: Statistics::new_unknown(&self.file_schema),
                grouped_by_partition: false,
                partition_split_points: vec![],
            });
        };
        let (file_group, inexact_stats) = self
            .collect_files_for_scan(
                ctx,
                &store,
                filters,
                limit,
                physical_statistics_columns,
            )
            .await?;
        let pruning_predicate = self.file_statistics_pruning_predicate(ctx, data_filters);

        // Threshold: 0 = disabled, N > 0 = enabled when distinct_keys >= N
        //
        // When enabled, files are grouped by their Hive partition column values, allowing
        // FileScanConfig to declare output partitioning. This enables the optimizer to
        // skip repartitioning for aggregates and joins on partition columns.
        let threshold = ctx.config_options().optimizer.preserve_file_partitions;

        let (file_groups, grouped_by_partition, partition_split_points) =
            if threshold > 0 && !self.options.table_partition_cols.is_empty() {
                let (grouped, split_points) = file_group
                    .group_by_partition_values_with_split_points(file_group_count);
                if grouped.len() >= threshold {
                    // Preserve the groups and split points derived from all files so
                    // pruning cannot change the declared range partitioning.
                    let grouped = grouped
                        .into_iter()
                        .map(|group| {
                            self.prune_files_by_statistics(
                                pruning_predicate.as_deref(),
                                group,
                            )
                        })
                        .collect();
                    (grouped, true, split_points)
                } else {
                    let all_files: Vec<_> =
                        grouped.into_iter().flat_map(|g| g.into_inner()).collect();
                    let file_group = self.prune_files_by_statistics(
                        pruning_predicate.as_deref(),
                        FileGroup::new(all_files),
                    );
                    (file_group.split_files(file_group_count), false, vec![])
                }
            } else {
                let file_group = self
                    .prune_files_by_statistics(pruning_predicate.as_deref(), file_group);
                (file_group.split_files(file_group_count), false, vec![])
            };

        self.list_files_result_from_groups(
            ctx,
            file_groups,
            inexact_stats,
            grouped_by_partition,
            partition_split_points,
        )
    }

    async fn list_files_for_declared_output_partitioning<'a>(
        &'a self,
        ctx: &'a dyn Session,
        output_partitioning: &LogicalPartitioning,
        filters: &'a [Expr],
        physical_statistics_columns: &[usize],
    ) -> datafusion_common::Result<ListFilesResult> {
        let Some(file_group_count) = output_partitioning.partition_count() else {
            return datafusion_common::not_impl_err!(
                "DistributeBy output partitioning is not supported for ListingTable"
            );
        };
        if file_group_count == 0 {
            return plan_err!(
                "ListingTable output_partitioning requires at least one partition"
            );
        }

        let store = if let Some(url) = self.table_paths.first() {
            ctx.runtime_env().object_store(url)?
        } else {
            return Ok(ListFilesResult {
                file_groups: vec![],
                statistics: Statistics::new_unknown(&self.file_schema),
                grouped_by_partition: false,
                partition_split_points: vec![],
            });
        };
        let (file_group, inexact_stats) = self
            .collect_files_for_scan(ctx, &store, &[], None, physical_statistics_columns)
            .await?;
        let mut file_groups = file_group.split_files(file_group_count);
        if !file_groups.is_empty() {
            file_groups.resize_with(file_group_count, || FileGroup::new(vec![]));
        }
        let file_groups =
            self.filter_declared_file_groups_by_partition_filters(file_groups, filters)?;

        self.list_files_result_from_groups(ctx, file_groups, inexact_stats, false, vec![])
    }

    fn filter_declared_file_groups_by_partition_filters(
        &self,
        file_groups: Vec<FileGroup>,
        filters: &[Expr],
    ) -> datafusion_common::Result<Vec<FileGroup>> {
        if filters.is_empty() {
            return Ok(file_groups);
        }

        let df_schema = DFSchema::from_unqualified_fields(
            self.options
                .table_partition_cols
                .iter()
                .map(|(name, data_type)| Field::new(name, data_type.clone(), true))
                .collect(),
            Metadata::new(),
        )?;

        file_groups
            .into_iter()
            .map(|file_group| {
                filter_file_group_by_partition_filters(file_group, filters, &df_schema)
            })
            .collect::<datafusion_common::Result<Vec<_>>>()
    }

    fn list_files_result_from_groups(
        &self,
        ctx: &dyn Session,
        file_groups: Vec<FileGroup>,
        inexact_stats: bool,
        grouped_by_partition: bool,
        partition_split_points: Vec<SplitPoint>,
    ) -> datafusion_common::Result<ListFilesResult> {
        let (file_groups, stats) = compute_all_files_statistics(
            file_groups,
            self.schema(),
            ctx.config().collect_statistics(),
            inexact_stats,
        )?;

        // Note: Statistics already include both file columns and partition columns.
        // PartitionedFile::with_statistics automatically appends exact partition column
        // statistics (e.g. min=max=partition_value, null_count=0, distinct_count=1) computed
        // from partition_values.
        Ok(ListFilesResult {
            file_groups,
            statistics: stats,
            grouped_by_partition,
            partition_split_points,
        })
    }

    /// Collects statistics and ordering for a given partitioned file.
    ///
    /// This method checks if statistics are cached. If cached, it returns the
    /// cached statistics and infers ordering separately. If not cached, it infers
    /// both statistics and ordering in a single metadata read for efficiency.
    async fn do_collect_statistics_and_ordering(
        &self,
        ctx: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        part_file: &PartitionedFile,
        physical_statistics_columns: &[usize],
    ) -> datafusion_common::Result<(
        Arc<Statistics>,
        Option<LexOrdering>,
        Option<Arc<PhysicalFileStatistics>>,
    )> {
        let path = TableScopedPath {
            table: part_file.table_reference.clone(),
            path: part_file.object_meta.location.clone(),
        };
        let meta = &part_file.object_meta;
        // Check cache first. The key stays `{table, path}` for cheap lookups;
        // the cached value carries the schema fingerprint to prevent reusing
        // stats computed under a different file schema.
        let cached = self
            .collected_statistics
            .as_ref()
            .and_then(|cache| cache.get(&path))
            .filter(|cached| cached.is_valid_for(meta, &self.file_schema_fingerprint));
        let physical_coverage_complete = cached.as_ref().is_some_and(|cached| {
            physical_statistics_columns.iter().all(|column| {
                cached
                    .physical_statistics_coverage()
                    .binary_search(column)
                    .is_ok()
            })
        });
        if let Some(cached) = &cached
            && physical_coverage_complete
        {
            // Return cached statistics and ordering
            return Ok((
                Arc::clone(&cached.statistics),
                cached.ordering.clone(),
                (!physical_statistics_columns.is_empty())
                    .then(|| cached.physical_statistics().map(Arc::clone))
                    .flatten(),
            ));
        }

        let requested_physical_columns = merge_physical_statistics_columns(
            physical_statistics_columns,
            cached
                .as_ref()
                .map(|cached| cached.physical_statistics_coverage()),
        );

        // Cache miss or invalid: fetch both statistics and ordering in a single metadata read
        let file_meta = if !requested_physical_columns.is_empty() {
            self.options
                .format
                .infer_stats_and_ordering_with_physical_statistics(
                    ctx,
                    store,
                    Arc::clone(&self.file_schema),
                    meta,
                    &requested_physical_columns,
                )
                .await?
        } else {
            self.options
                .format
                .infer_stats_and_ordering(ctx, store, Arc::clone(&self.file_schema), meta)
                .await?
        };

        let statistics = Arc::new(file_meta.statistics);
        let physical_statistics = file_meta.physical_statistics.map(Arc::new);

        // Store in cache
        if let Some(cache) = &self.collected_statistics {
            let cached = CachedFileMetadata::new(
                meta.clone(),
                Arc::clone(&self.file_schema_fingerprint),
                Arc::clone(&statistics),
                file_meta.ordering.clone(),
            );
            let cached = match &physical_statistics {
                Some(physical_statistics) => cached
                    .with_shared_physical_statistics(Arc::clone(physical_statistics)),
                None => cached,
            }
            .with_physical_statistics_coverage(requested_physical_columns);
            cache.put(&path, cached);
        }

        Ok((statistics, file_meta.ordering, physical_statistics))
    }
}

fn merge_physical_statistics_columns(
    requested: &[usize],
    cached: Option<&[usize]>,
) -> Vec<usize> {
    let mut columns = requested.to_vec();
    if let Some(cached) = cached {
        columns.extend_from_slice(cached);
    }
    columns.sort_unstable();
    columns.dedup();
    columns
}

/// Processes a stream of partitioned files and returns a `FileGroup` containing the files.
///
/// This function collects files from the provided stream until either:
/// 1. The stream is exhausted
/// 2. The accumulated number of rows exceeds the provided `limit` (if specified)
///
/// # Arguments
/// * `files` - A stream of `Result<PartitionedFile>` items to process
/// * `limit` - An optional row count limit. If provided, the function will stop collecting files
///   once the accumulated number of rows exceeds this limit
/// * `collect_stats` - Whether to collect and accumulate statistics from the files
///
/// # Returns
/// A `Result` containing a `FileGroup` with the collected files
/// and a boolean indicating whether the statistics are inexact.
///
/// # Note
/// The function will continue processing files if statistics are not available or if the
/// limit is not provided. If `collect_stats` is false, statistics won't be accumulated
/// but files will still be collected.
async fn get_files_with_limit(
    files: impl Stream<Item = datafusion_common::Result<PartitionedFile>>,
    limit: Option<usize>,
    collect_stats: bool,
) -> datafusion_common::Result<(FileGroup, bool)> {
    let mut file_group = FileGroup::default();
    // Fusing the stream allows us to call next safely even once it is finished.
    let mut all_files = Box::pin(files.fuse());
    enum ProcessingState {
        ReadingFiles,
        ReachedLimit,
    }

    let mut state = ProcessingState::ReadingFiles;
    let mut num_rows = Precision::Absent;

    while let Some(file_result) = all_files.next().await {
        // Early exit if we've already reached our limit
        if matches!(state, ProcessingState::ReachedLimit) {
            break;
        }

        let file = file_result?;

        // Update file statistics regardless of state
        if collect_stats && let Some(file_stats) = &file.statistics {
            num_rows = if file_group.is_empty() {
                // For the first file, just take its row count
                file_stats.num_rows
            } else {
                // For subsequent files, accumulate the counts
                num_rows.add(&file_stats.num_rows)
            };
        }

        // Always add the file to our group
        file_group.push(file);

        // Check if we've hit the limit (if one was specified)
        if let Some(limit) = limit
            && let Precision::Exact(row_count) = num_rows
            && row_count > limit
        {
            state = ProcessingState::ReachedLimit;
        }
    }
    // If we still have files in the stream, it means that the limit kicked
    // in, and the statistic could have been different had we processed the
    // files in a different order.
    let inexact_stats = all_files.next().await.is_some();
    Ok((file_group, inexact_stats))
}

/// Keep a file unless the pruning predicate proves it cannot contain a match.
fn prune_collected_files(
    predicate: &datafusion_pruning::PruningPredicate,
    file_schema: &SchemaRef,
    files: FileGroup,
) -> FileGroup {
    FileGroup::new(
        files
            .into_inner()
            .into_iter()
            .filter(|file| {
                // Same check as `FilePruner::try_new`: all-`Absent` statistics
                // cannot prune, so skip building `PrunableStatistics` for them.
                if !file.has_statistics() {
                    return true;
                }
                let Some(statistics) = &file.statistics else {
                    return true;
                };
                // One unknown file must not hide the exact bounds of another file.
                let statistics = PrunableStatistics::new(
                    vec![Arc::clone(statistics)],
                    Arc::clone(file_schema),
                );
                predicate
                    .prune(&statistics)
                    .map(|keep| keep != [false])
                    .unwrap_or(true)
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::compute::SortOptions;
    use arrow::datatypes::Schema;
    use datafusion_datasource_parquet::ParquetFormat;
    use datafusion_physical_expr::expressions::Column;
    use datafusion_physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
    use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;

    fn create_test_listing_table() -> ListingTable {
        let table_path = ListingTableUrl::parse("file:///test").unwrap();
        let file_format = Arc::new(ParquetFormat::default());
        let listing_options = ListingOptions::new(file_format);
        let schema = Arc::new(Schema::empty());

        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options)
            .with_schema(schema);

        ListingTable::try_new(config).unwrap()
    }

    #[test]
    fn physical_statistics_cache_requests_union_of_column_coverage() {
        assert_eq!(
            merge_physical_statistics_columns(&[7, 3, 7], Some(&[9, 3, 1])),
            vec![1, 3, 7, 9]
        );
        assert_eq!(merge_physical_statistics_columns(&[7], None), vec![7]);
    }

    #[test]
    fn dictionary_filter_support_matches_tpch_candidates() {
        use datafusion_expr::{col, lit};

        assert_eq!(
            ListingTable::filter_dictionary_use(
                &col("p_type").not_like(lit("MEDIUM POLISHED%")),
                "p_type"
            ),
            DictionaryFilterUse::Unsupported
        );

        let q19_filter = col("l_shipinstruct")
            .eq(lit("DELIVER IN PERSON"))
            .and(col("l_shipmode").in_list(vec![lit("AIR"), lit("AIR REG")], false));
        assert_eq!(
            ListingTable::filter_dictionary_use(&q19_filter, "l_shipinstruct"),
            DictionaryFilterUse::Supported
        );
        assert_eq!(
            ListingTable::filter_dictionary_use(&q19_filter, "l_shipmode"),
            DictionaryFilterUse::Supported
        );
        assert_eq!(
            ListingTable::filter_dictionary_use(&q19_filter, "unused"),
            DictionaryFilterUse::Unreferenced
        );
        assert_eq!(
            ListingTable::filter_dictionary_use(
                &col("l_shipmode").in_list(vec![lit("AIR")], true),
                "l_shipmode"
            ),
            DictionaryFilterUse::Unsupported
        );
    }

    /// Helper to create a PhysicalSortExpr
    fn sort_expr(
        name: &str,
        idx: usize,
        descending: bool,
        nulls_first: bool,
    ) -> PhysicalSortExpr {
        PhysicalSortExpr::new(
            Arc::new(Column::new(name, idx)),
            SortOptions {
                descending,
                nulls_first,
            },
        )
    }

    /// Helper to create a LexOrdering (unwraps the Option)
    fn lex_ordering(exprs: Vec<PhysicalSortExpr>) -> LexOrdering {
        LexOrdering::new(exprs).expect("expected non-empty ordering")
    }

    /// Helper to create a PartitionedFile with optional ordering
    fn create_file(name: &str, ordering: Option<LexOrdering>) -> PartitionedFile {
        PartitionedFile::new(name.to_string(), 1024).with_ordering(ordering)
    }

    /// Helper to create an exact zero-row file with optional ordering
    fn create_empty_file(name: &str, ordering: Option<LexOrdering>) -> PartitionedFile {
        create_file(name, ordering).with_statistics(Arc::new(Statistics {
            num_rows: Precision::Exact(0),
            ..Default::default()
        }))
    }

    #[test]
    fn test_derive_common_ordering_all_files_same_ordering() {
        // All files have the same ordering -> returns that ordering
        let ordering = lex_ordering(vec![
            sort_expr("a", 0, false, true),
            sort_expr("b", 1, true, false),
        ]);

        let file_groups = vec![
            FileGroup::new(vec![
                create_file("f1.parquet", Some(ordering.clone())),
                create_file("f2.parquet", Some(ordering.clone())),
            ]),
            FileGroup::new(vec![create_file("f3.parquet", Some(ordering.clone()))]),
        ];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, Some(ordering));
    }

    #[test]
    fn test_derive_common_ordering_common_prefix() {
        // Files have different orderings but share a common prefix
        let ordering_abc = lex_ordering(vec![
            sort_expr("a", 0, false, true),
            sort_expr("b", 1, false, true),
            sort_expr("c", 2, false, true),
        ]);
        let ordering_ab = lex_ordering(vec![
            sort_expr("a", 0, false, true),
            sort_expr("b", 1, false, true),
        ]);

        let file_groups = vec![FileGroup::new(vec![
            create_file("f1.parquet", Some(ordering_abc)),
            create_file("f2.parquet", Some(ordering_ab.clone())),
        ])];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, Some(ordering_ab));
    }

    #[test]
    fn test_derive_common_ordering_no_common_prefix() {
        // Files have completely different orderings -> returns None
        let ordering_a = lex_ordering(vec![sort_expr("a", 0, false, true)]);
        let ordering_b = lex_ordering(vec![sort_expr("b", 1, false, true)]);

        let file_groups = vec![FileGroup::new(vec![
            create_file("f1.parquet", Some(ordering_a)),
            create_file("f2.parquet", Some(ordering_b)),
        ])];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, None);
    }

    #[test]
    fn test_derive_common_ordering_mixed_with_none() {
        // Some files have ordering, some don't -> returns None
        let ordering = lex_ordering(vec![sort_expr("a", 0, false, true)]);

        let file_groups = vec![FileGroup::new(vec![
            create_file("f1.parquet", Some(ordering)),
            create_file("f2.parquet", None),
        ])];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, None);
    }

    #[test]
    fn test_derive_common_ordering_ignores_empty_files() {
        let ordering = lex_ordering(vec![sort_expr("a", 0, false, true)]);

        let file_groups = vec![FileGroup::new(vec![
            create_empty_file("empty.parquet", None),
            create_file("data.parquet", Some(ordering.clone())),
        ])];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, Some(ordering));
    }

    #[test]
    fn test_derive_common_ordering_all_none() {
        // No files have ordering -> returns None
        let file_groups = vec![FileGroup::new(vec![
            create_file("f1.parquet", None),
            create_file("f2.parquet", None),
        ])];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, None);
    }

    #[test]
    fn test_derive_common_ordering_empty_groups() {
        // Empty file groups -> returns None
        let file_groups: Vec<FileGroup> = vec![];
        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, None);
    }

    #[test]
    fn test_derive_common_ordering_single_file() {
        // Single file with ordering -> returns that ordering
        let ordering = lex_ordering(vec![
            sort_expr("a", 0, false, true),
            sort_expr("b", 1, true, false),
        ]);

        let file_groups = vec![FileGroup::new(vec![create_file(
            "f1.parquet",
            Some(ordering.clone()),
        )])];

        let result = derive_common_ordering_from_files(&file_groups);
        assert_eq!(result, Some(ordering));
    }

    fn prune_test_files(expr: Expr, statistics: Vec<Option<Statistics>>) -> Vec<String> {
        use arrow::datatypes::DataType;
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, true)]));
        let physical = datafusion_physical_expr::create_physical_expr(
            &expr,
            &DFSchema::try_from(schema.as_ref().clone()).unwrap(),
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )
        .unwrap();
        let predicate = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(&schema))
            .try_build(physical)
            .unwrap();
        let files = FileGroup::new(
            statistics
                .into_iter()
                .enumerate()
                .map(|(i, stats)| {
                    let mut file = PartitionedFile::new(format!("f{i}"), 10);
                    file.statistics = stats.map(Arc::new);
                    file
                })
                .collect(),
        );
        prune_collected_files(&predicate, &schema, files)
            .iter()
            .map(|f| f.object_meta.location.to_string())
            .collect()
    }

    fn bounds(
        min: Precision<datafusion_common::ScalarValue>,
        max: Precision<datafusion_common::ScalarValue>,
    ) -> Statistics {
        Statistics {
            num_rows: Precision::Exact(10),
            column_statistics: vec![datafusion_common::ColumnStatistics {
                min_value: min,
                max_value: max,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn statistics_pruning_keeps_missing_and_inexact_bounds() {
        use datafusion_expr::{col, lit};
        let exact = |v: i64| Precision::Exact(v.into());
        let inexact = |v: i64| Precision::Inexact(v.into());
        assert_eq!(
            prune_test_files(
                col("d").gt_eq(lit(20_i64)),
                vec![
                    None,
                    Some(bounds(Precision::Absent, Precision::Absent)),
                    Some(bounds(inexact(0), inexact(9))),
                    Some(bounds(exact(0), exact(9))),
                    Some(bounds(exact(20), exact(29)))
                ]
            ),
            ["f0", "f1", "f2", "f4"]
        );
    }

    #[test]
    fn statistics_pruning_uses_independent_bounds() {
        use datafusion_expr::{col, lit};
        assert_eq!(
            prune_test_files(
                col("d").lt(lit(20_i64)),
                vec![
                    Some(bounds(Precision::Exact(30_i64.into()), Precision::Absent)),
                    Some(bounds(Precision::Absent, Precision::Exact(10_i64.into())))
                ]
            ),
            ["f1"]
        );
    }

    #[test]
    fn statistics_pruning_preserves_null_semantics() {
        use datafusion_expr::{col, lit};
        let mut all_null = bounds(Precision::Absent, Precision::Absent);
        all_null.column_statistics[0].null_count = Precision::Exact(10);
        let mut no_null = bounds(
            Precision::Exact(0_i64.into()),
            Precision::Exact(9_i64.into()),
        );
        no_null.column_statistics[0].null_count = Precision::Exact(0);
        assert_eq!(
            prune_test_files(
                col("d").is_null(),
                vec![Some(all_null.clone()), Some(no_null.clone())]
            ),
            ["f0"]
        );
        assert_eq!(
            prune_test_files(
                col("d").is_not_null(),
                vec![Some(all_null.clone()), Some(no_null.clone())]
            ),
            ["f1"]
        );
        assert!(
            prune_test_files(col("d").eq(lit(5_i64)), vec![Some(all_null)]).is_empty()
        );
        assert_eq!(
            prune_test_files(
                col("d").eq(lit(5_i64)).or(col("d").is_null()),
                vec![Some(no_null)]
            ),
            ["f0"]
        );
    }

    #[test]
    fn statistics_pruning_keeps_file_on_evaluation_error() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{col, lit};
        // Binary bounds cannot be cast to Int64, so `prune` returns an error.
        // A Utf8 bound does not error, so it would not reach that branch.
        let binary = || Precision::Exact(ScalarValue::Binary(Some(vec![1])));
        assert_eq!(
            prune_test_files(
                col("d").gt(lit(10_i64)),
                vec![Some(bounds(binary(), binary()))]
            ),
            ["f0"]
        );
    }

    #[test]
    fn test_with_expr_adapter_factory() {
        let factory1: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(DefaultPhysicalExprAdapterFactory);
        let factory2: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(DefaultPhysicalExprAdapterFactory);

        let table =
            create_test_listing_table().with_expr_adapter_factory(Arc::clone(&factory1));

        assert!(Arc::ptr_eq(
            table.expr_adapter_factory().unwrap(),
            &factory1
        ));

        let updated_table = table
            .clone()
            .with_expr_adapter_factory(Arc::clone(&factory2));

        assert!(Arc::ptr_eq(
            updated_table.expr_adapter_factory().unwrap(),
            &factory2
        ));

        assert!(Arc::ptr_eq(
            table.expr_adapter_factory().unwrap(),
            &factory1
        ));
    }
}
