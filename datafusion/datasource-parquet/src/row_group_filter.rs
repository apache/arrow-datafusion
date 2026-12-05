// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::HashSet;
use std::sync::Arc;

use super::{ParquetAccessPlan, ParquetFileMetrics, RowGroupAccess};
use crate::bloom_filter::BloomFilterStatistics;
use crate::metadata::{
    has_untrusted_byte_array_stats, has_untrusted_min_max_order,
    missing_null_counts_are_zero,
};
use crate::pruning::{ParquetPruningPredicate, bind_to_file, build_inverted_predicate};
use crate::statistics_expr::ParquetStatisticsTarget;
use arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use arrow::compute::nullif;
use arrow::datatypes::Schema;
use datafusion_common::ScalarValue;
use datafusion_common::parquet_config::RowGroupRangeAssignment;
use datafusion_datasource::FileRange;
use datafusion_pruning::{PruningPredicate, PruningStatisticsSource};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::ColumnOrder;
use parquet::file::metadata::{FileMetaData, ParquetMetaData, RowGroupMetaData};
use parquet::schema::types::SchemaDescriptor;

/// Reduces the [`ParquetAccessPlan`] based on row group level metadata.
///
/// This struct implements the various types of pruning that are applied to a
/// set of row groups within a parquet file, progressively narrowing down the
/// set of row groups (and ranges/selections within those row groups) that
/// should be scanned, based on the available metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct RowGroupAccessPlanFilter {
    /// which row groups should be accessed
    access_plan: ParquetAccessPlan,
}

/// Returns true if `assignment` assigns this row group to `range`.
///
/// Each row group maps to a single offset, so the ranges a file is split into
/// for parallelism partition its row groups with none shared and none left over.
///
/// Note: don't use the location of metadata
/// <https://github.com/apache/datafusion/issues/5995>
pub(crate) fn row_group_in_range(
    metadata: &RowGroupMetaData,
    range: &FileRange,
    assignment: RowGroupRangeAssignment,
) -> bool {
    let col = metadata.column(0);
    let data_page_offset = col.data_page_offset();
    let offset = match assignment {
        // The rule from before this option existed. Unlike `Midpoint`, it
        // keeps a dictionary page offset that follows the first data page.
        RowGroupRangeAssignment::StartOffset => {
            col.dictionary_page_offset().unwrap_or(data_page_offset)
        }
        // Like parquet-java, ignore a dictionary page after the first data page
        RowGroupRangeAssignment::Midpoint => col
            .dictionary_page_offset()
            .map_or(data_page_offset, |offset| offset.min(data_page_offset))
            .saturating_add(metadata.compressed_size() / 2),
    };
    range.contains(offset)
}

impl RowGroupAccessPlanFilter {
    /// Create a new `RowGroupPlanBuilder` for pruning out the groups to scan
    /// based on metadata and statistics
    pub fn new(access_plan: ParquetAccessPlan) -> Self {
        Self { access_plan }
    }

    /// Skip every remaining row group: used when the predicate has been
    /// proven unsatisfiable for the whole file (for example, when
    /// constant-column substitution from file statistics collapsed it to a
    /// constant `false`/NULL), so no row group can contain a matching row.
    pub fn skip_all(&mut self) {
        let indexes: Vec<usize> = self.access_plan.row_group_indexes();
        for idx in indexes {
            self.access_plan.skip(idx);
        }
    }

    /// Return true if there are no row groups
    pub fn is_empty(&self) -> bool {
        self.access_plan.is_empty()
    }

    /// Return true if no row groups remain to be scanned, either because the
    /// file has none or because pruning has skipped every one of them.
    pub fn is_fully_pruned(&self) -> bool {
        self.access_plan.row_group_index_iter().next().is_none()
    }

    /// Return the number of row groups that are currently expected to be scanned
    pub fn remaining_row_group_count(&self) -> usize {
        self.access_plan.row_group_index_iter().count()
    }

    /// Return indexes of row groups that still need to be scanned.
    pub fn row_group_indexes(&self) -> impl Iterator<Item = usize> + '_ {
        self.access_plan.row_group_index_iter()
    }

    /// Returns the inner access plan.
    pub fn build(self) -> ParquetAccessPlan {
        self.access_plan
    }

    /// Returns a reference to the inner access plan.
    pub(crate) fn access_plan(&self) -> &ParquetAccessPlan {
        &self.access_plan
    }

    /// Returns the is_fully_matched vector.
    pub fn is_fully_matched(&self) -> &Vec<bool> {
        self.access_plan.fully_matched()
    }

    /// Prunes the access plan based on the limit and fully contained row groups.
    ///
    /// The pruning works by leveraging the concept of fully matched row groups. Consider a query like:
    /// `WHERE species LIKE 'Alpine%' AND s >= 50 LIMIT N`
    ///
    /// After initial filtering, row groups can be classified into three states:
    ///
    /// 1. Not Matching / Pruned
    /// 2. Partially Matching (Row Group/Page contains some matches)
    /// 3. Fully Matching (Entire range is within predicate)
    ///
    /// +-----------------------------------------------------------------------+
    /// |                            NOT MATCHING                               |
    /// |  Row group 1                                                          |
    /// |  +-----------------------------------+-----------------------------+  |
    /// |  | SPECIES                           | S                           |  |
    /// |  +-----------------------------------+-----------------------------+  |
    /// |  | Snow Vole                         | 7                           |  |
    /// |  | Brown Bear                        | 133 ✅                      |  |
    /// |  | Gray Wolf                         | 82  ✅                      |  |
    /// |  +-----------------------------------+-----------------------------+  |
    /// +-----------------------------------------------------------------------+
    ///
    /// +---------------------------------------------------------------------------+
    /// |                          PARTIALLY MATCHING                               |
    /// |                                                                           |
    /// |  Row group 2                              Row group 4                     |
    /// |  +------------------+--------------+      +------------------+----------+ |
    /// |  | SPECIES          | S            |      | SPECIES          | S        | |
    /// |  +------------------+--------------+      +------------------+----------+ |
    /// |  | Lynx             | 71 ✅        |      | Europ. Mole      | 4        | |
    /// |  | Red Fox          | 40           |      | Polecat          | 16       | |
    /// |  | Alpine Bat  ✅   | 6            |      | Alpine Ibex ✅  | 97 ✅    | |
    /// |  +------------------+--------------+      +------------------+----------+ |
    /// +---------------------------------------------------------------------------+
    ///
    /// +-----------------------------------------------------------------------+
    /// |                           FULLY MATCHING                              |
    /// |  Row group 3                                                          |
    /// |  +-----------------------------------+-----------------------------+  |
    /// |  | SPECIES                           | S                           |  |
    /// |  +-----------------------------------+-----------------------------+  |
    /// |  | Alpine Ibex  ✅                  | 101    ✅                   |  |
    /// |  | Alpine Goat  ✅                  | 76     ✅                   |  |
    /// |  | Alpine Sheep ✅                  | 83     ✅                   |  |
    /// |  +-----------------------------------+-----------------------------+  |
    /// +-----------------------------------------------------------------------+
    ///
    /// ### Identification of Fully Matching Row Groups
    ///
    /// DataFusion identifies row groups where ALL rows satisfy the filter by inverting the
    /// predicate and checking if statistics prove the inverted version is false for the group.
    ///
    /// For example, prefix matches like `species LIKE 'Alpine%'` are pruned using ranges:
    /// 1. Candidate Range: `species >= 'Alpine' AND species < 'Alpinf'`
    /// 2. Inverted Condition (to prove full match): `species < 'Alpine' OR species >= 'Alpinf'`
    /// 3. Statistical Evaluation (check if any row *could* satisfy the inverted condition):
    ///    `min < 'Alpine' OR max >= 'Alpinf'`
    ///
    /// If this evaluation is **false**, it proves no row can fail the original filter,
    /// so the row group is **FULLY MATCHING**.
    ///
    /// ### Impact of Statistics Truncation
    ///
    /// The precision of pruning depends on the metadata quality. Truncated statistics
    /// may prevent the system from proving a full match.
    ///
    /// **Example**: `WHERE species LIKE 'Alpine%'` (Target range: `['Alpine', 'Alpinf')`)
    ///
    /// | Truncation Length | min / max           | Inverted Evaluation                                                 | Status                 |
    /// |-------------------|---------------------|---------------------------------------------------------------------|------------------------|
    /// | **Length 6**      | `Alpine` / `Alpine` | `"Alpine" < "Alpine" (F) OR "Alpine" >= "Alpinf" (F)` -> **false**  | **FULLY MATCHING**     |
    /// | **Length 3**      | `Alp` / `Alq`       | `"Alp" < "Alpine" (T) OR "Alq" >= "Alpinf" (T)` -> **true**         | **PARTIALLY MATCHING** |
    ///
    /// Even though Row Group 3 only contains matching rows, truncation to length 3 makes
    /// the statistics `[Alp, Alq]` too broad to prove it (they could include "Alpha").
    /// The system must conservatively scan the group.
    ///
    /// Without limit pruning: Scan Partition 2 → Partition 3 → Partition 4 (until limit reached)
    /// With limit pruning: If Partition 3 contains enough rows to satisfy the limit,
    /// skip Partitions 2 and 4 entirely and go directly to Partition 3.
    ///
    /// This optimization is particularly effective when:
    /// - The limit is small relative to the total dataset size
    /// - There are row groups that are fully matched by the filter predicates
    /// - The fully matched row groups contain sufficient rows to satisfy the limit
    ///
    /// For more information, see the [paper](https://arxiv.org/pdf/2504.11540)'s "Pruning for LIMIT Queries" part
    pub fn prune_by_limit(
        &mut self,
        limit: usize,
        rg_metadata: &[RowGroupMetaData],
        metrics: &ParquetFileMetrics,
    ) {
        let mut fully_matched_row_group_indexes: Vec<usize> = Vec::new();
        let mut fully_matched_rows_count: usize = 0;

        // Iterate through the currently accessible row groups and try to
        // find a set of matching row groups that can satisfy the limit
        for &idx in self.access_plan.row_group_indexes().iter() {
            if self.access_plan.is_fully_matched(idx) {
                let row_group_row_count = match &self.access_plan.inner()[idx] {
                    RowGroupAccess::Skip => continue,
                    RowGroupAccess::Scan => rg_metadata[idx].num_rows() as usize,
                    RowGroupAccess::Selection(selection) => selection.row_count(),
                };
                fully_matched_row_group_indexes.push(idx);
                fully_matched_rows_count += row_group_row_count;
                if fully_matched_rows_count >= limit {
                    break;
                }
            }
        }

        // If we can satisfy the limit with fully matching row groups,
        // rewrite the plan to do so
        if fully_matched_rows_count >= limit {
            let original_num_accessible_row_groups =
                self.access_plan.row_group_indexes().len();
            let new_num_accessible_row_groups = fully_matched_row_group_indexes.len();
            let pruned_count = original_num_accessible_row_groups
                .saturating_sub(new_num_accessible_row_groups);
            metrics.limit_pruned_row_groups.add_pruned(pruned_count);

            let mut new_access_plan = ParquetAccessPlan::new_none(rg_metadata.len());
            for &idx in &fully_matched_row_group_indexes {
                new_access_plan.set(idx, self.access_plan.inner()[idx].clone());
                new_access_plan.mark_fully_matched(idx);
            }
            self.access_plan = new_access_plan;
        }
    }

    /// Prune remaining row groups to only those that `assignment` assigns to
    /// the specified range.
    ///
    /// Updates this set to mark row groups that should not be scanned
    ///
    /// # Panics
    /// if `groups.len() != self.len()`
    pub fn prune_by_range(
        &mut self,
        groups: &[RowGroupMetaData],
        range: &FileRange,
        assignment: RowGroupRangeAssignment,
    ) {
        assert_eq!(groups.len(), self.access_plan.len());
        for (idx, metadata) in groups.iter().enumerate() {
            if !self.access_plan.should_scan(idx) {
                continue;
            }

            if !row_group_in_range(metadata, range, assignment) {
                self.access_plan.skip(idx);
            }
        }
    }
    /// Prune remaining row groups using min/max/null_count statistics and
    /// the [`PruningPredicate`] to determine if the predicate can not be true.
    ///
    /// Updates this set to mark row groups that should not be scanned
    ///
    /// This method has no file footer, so it cannot establish the sort order
    /// of string or binary min/max statistics. Such bounds are ignored. Use
    /// [`Self::prune_by_statistics_with_metadata`] when the full metadata is
    /// available. Null counts and other columns' statistics remain usable.
    ///
    /// # Panics
    /// if `groups.len() != self.len()`
    pub fn prune_by_statistics(
        &mut self,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        groups: &[RowGroupMetaData],
        predicate: &PruningPredicate,
        metrics: &ParquetFileMetrics,
    ) {
        let Some(predicate) = bind_to_file(predicate, arrow_schema, parquet_schema)
        else {
            metrics.predicate_evaluation_errors.add(1);
            return;
        };
        self.prune_by_statistics_inner(
            arrow_schema,
            parquet_schema,
            groups,
            None,
            &predicate,
            metrics,
        );
    }

    /// Prune row groups using statistics and the comparison orders recorded
    /// in the Parquet file footer.
    ///
    /// Unlike [`Self::prune_by_statistics`], this method can use string and
    /// binary bounds when their ordering is known to match Arrow's ordering.
    ///
    /// # Panics
    /// if `metadata.num_row_groups() != self.len()`
    pub fn prune_by_statistics_with_metadata(
        &mut self,
        arrow_schema: &Schema,
        metadata: &ParquetMetaData,
        predicate: &PruningPredicate,
        metrics: &ParquetFileMetrics,
    ) {
        let parquet_schema = metadata.file_metadata().schema_descr();
        let Some(predicate) = bind_to_file(predicate, arrow_schema, parquet_schema)
        else {
            metrics.predicate_evaluation_errors.add(1);
            return;
        };
        self.prune_by_leaf_statistics(arrow_schema, metadata, &predicate, metrics);
    }

    /// [`Self::prune_by_statistics_with_metadata`] for a predicate that reads
    /// the statistics of leaf columns. `metadata` is the metadata of the file
    /// that the predicate was built for.
    pub(crate) fn prune_by_leaf_statistics(
        &mut self,
        arrow_schema: &Schema,
        metadata: &ParquetMetaData,
        predicate: &ParquetPruningPredicate,
        metrics: &ParquetFileMetrics,
    ) {
        let file_metadata = metadata.file_metadata();
        let parquet_schema = file_metadata.schema_descr();
        self.prune_by_statistics_inner(
            arrow_schema,
            parquet_schema,
            metadata.row_groups(),
            Some(file_metadata),
            predicate,
            metrics,
        );
    }

    /// `parquet_schema` is the schema of the file that `predicate` was built
    /// for.
    fn prune_by_statistics_inner(
        &mut self,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        groups: &[RowGroupMetaData],
        file_metadata: Option<&FileMetaData>,
        predicate: &ParquetPruningPredicate,
        metrics: &ParquetFileMetrics,
    ) {
        // Without the footer the writer is unknown, thus stay conservative.
        let column_orders = file_metadata
            .and_then(FileMetaData::column_orders)
            .map(Vec::as_slice);
        let missing_null_counts_as_zero =
            file_metadata.is_some_and(missing_null_counts_are_zero);
        // scoped timer updates on drop
        let _timer_guard = metrics.statistics_eval_time.timer();

        assert_eq!(groups.len(), self.access_plan.len());
        // Indexes of row groups still to scan
        let row_group_indexes = self.access_plan.row_group_indexes();
        let row_group_metadatas = row_group_indexes
            .iter()
            .map(|&i| &groups[i])
            .collect::<Vec<_>>();

        let pruning_stats = RowGroupPruningStatistics {
            parquet_schema,
            column_orders,
            row_group_metadatas,
            arrow_schema,
            missing_null_counts_as_zero,
        };

        // try to prune the row groups in a single call
        match predicate.prune(&pruning_stats) {
            Ok(values) => {
                let mut fully_contained_candidates_original_idx: Vec<usize> =
                    Vec::with_capacity(row_group_indexes.len());
                for (idx, &value) in row_group_indexes.iter().zip(values.iter()) {
                    if !value {
                        self.access_plan.skip(*idx);
                        metrics.row_groups_pruned_statistics.add_pruned(1);
                    } else {
                        metrics.row_groups_pruned_statistics.add_matched(1);
                        fully_contained_candidates_original_idx.push(*idx);
                    }
                }

                // Check if any of the matched row groups are fully contained by the predicate
                self.identify_fully_matched_row_groups(
                    &fully_contained_candidates_original_idx,
                    &pruning_stats,
                    groups,
                    predicate,
                    metrics,
                );
            }
            // stats filter array could not be built, so we can't prune
            Err(e) => {
                log::debug!("Error evaluating row group predicate values {e}");
                metrics.predicate_evaluation_errors.add(1);
            }
        }
    }

    /// Identifies row groups that are fully matched by the predicate.
    ///
    /// This optimization checks whether all rows in a row group satisfy the predicate
    /// by inverting the predicate and checking if it prunes the row group. If the
    /// inverted predicate prunes a row group, it means no rows match the inverted
    /// predicate, which implies all rows match the original predicate.
    ///
    /// Note: This optimization is relatively inexpensive for a limited number of row groups.
    fn identify_fully_matched_row_groups(
        &mut self,
        candidate_row_group_indices: &[usize],
        pruning_stats: &RowGroupPruningStatistics<'_>,
        groups: &[RowGroupMetaData],
        predicate: &ParquetPruningPredicate,
        metrics: &ParquetFileMetrics,
    ) {
        if candidate_row_group_indices.is_empty() {
            return;
        }
        let arrow_schema = pruning_stats.arrow_schema;

        let Some(inverted_predicate) = build_inverted_predicate(
            predicate,
            arrow_schema,
            pruning_stats.parquet_schema,
        ) else {
            return;
        };

        let inverted_pruning_stats = RowGroupPruningStatistics {
            parquet_schema: pruning_stats.parquet_schema,
            column_orders: pruning_stats.column_orders,
            row_group_metadatas: candidate_row_group_indices
                .iter()
                .map(|&i| &groups[i])
                .collect::<Vec<_>>(),
            arrow_schema,
            missing_null_counts_as_zero: pruning_stats.missing_null_counts_as_zero,
        };

        let Ok(inverted_values) = inverted_predicate.prune(&inverted_pruning_stats)
        else {
            return;
        };

        for (i, &original_row_group_idx) in candidate_row_group_indices.iter().enumerate()
        {
            // If the inverted predicate *also* prunes this row group (meaning inverted_values[i] is false),
            // it implies that *all* rows in this group satisfy the original predicate.
            if !inverted_values[i] {
                self.access_plan.mark_fully_matched(original_row_group_idx);
                metrics.row_groups_pruned_statistics.add_fully_matched(1);
            }
        }
    }

    /// Prune remaining row groups using loaded bloom filters and the
    /// [`PruningPredicate`].
    ///
    /// Updates this set with row groups that should not be scanned.
    /// `row_group_bloom_filters[idx]` contains the bloom filters for the
    /// parquet row group at index `idx`.
    ///
    /// # Panics
    /// if `row_group_bloom_filters` does not have the same number of row groups as this set
    #[deprecated(
        since = "57.0.0",
        note = "Bloom filters are now evaluated incrementally during loading in the parquet opener"
    )]
    pub fn prune_by_bloom_filters(
        &mut self,
        predicate: &PruningPredicate,
        metrics: &ParquetFileMetrics,
        row_group_bloom_filters: &[BloomFilterStatistics],
    ) {
        // scoped timer updates on drop
        let _timer_guard = metrics.bloom_filter_eval_time.timer();

        assert_eq!(row_group_bloom_filters.len(), self.access_plan.len());
        for (idx, stats) in row_group_bloom_filters.iter().enumerate() {
            if !self.access_plan.should_scan(idx) {
                continue;
            }

            if self.access_plan.is_fully_matched(idx) {
                // Statistics already proved every row matches. Bloom did not
                // evaluate this group, so do not record a Bloom outcome.
                continue;
            }

            // A row group without any loaded bloom filter cannot be pruned by this pass: with no
            // bloom statistics to consult, evaluation can only conclude "may match". Skip the
            // evaluation in that case: it runs once per row group and can be expensive for wide
            // predicates, a cost files written without bloom filters would pay for nothing.
            if stats.is_empty() {
                continue;
            }

            // Can this group be pruned?
            let prune_group = match predicate.prune(stats) {
                Ok(values) => !values[0],
                Err(e) => {
                    log::debug!(
                        "Error evaluating row group predicate on bloom filter: {e}"
                    );
                    metrics.predicate_evaluation_errors.add(1);
                    continue;
                }
            };

            if prune_group {
                metrics.row_groups_pruned_bloom_filter.add_pruned(1);
                self.access_plan.skip(idx);
            } else {
                metrics.row_groups_pruned_bloom_filter.add_matched(1);
            }
        }
    }

    /// Evaluates whether the currently loaded Bloom filters prune the specified row group.
    ///
    /// If the predicate evaluates to `false` on the loaded bloom filters, the row group is marked
    /// as skipped in the access plan, the `row_groups_pruned_bloom_filter` metric is incremented,
    /// and `true` is returned to indicate early rejection (allowing callers to skip loading
    /// remaining column filters).
    pub(crate) fn prune_row_group_with_bloom_filters(
        &mut self,
        idx: usize,
        predicate: &ParquetPruningPredicate,
        bloom_filters: &BloomFilterStatistics,
        metrics: &ParquetFileMetrics,
    ) -> bool {
        let _timer_guard = metrics.bloom_filter_eval_time.timer();
        match predicate.prune(bloom_filters) {
            Ok(values) if !values[0] => {
                metrics.row_groups_pruned_bloom_filter.add_pruned(1);
                self.access_plan.skip(idx);
                true
            }
            Ok(_) => false,
            Err(e) => {
                log::debug!("Error evaluating row group predicate on bloom filter: {e}");
                metrics.predicate_evaluation_errors.add(1);
                false
            }
        }
    }
}

/// Wraps a slice of [`RowGroupMetaData`] in a way that implements
/// [`PruningStatisticsSource`] for [`ParquetStatisticsTarget`].
///
/// Visible to sibling modules so runtime row-group pruners (e.g. the dynamic
/// TopK pruner in `push_decoder.rs`) can reuse this adapter without
/// duplicating the statistics plumbing.
pub(crate) struct RowGroupPruningStatistics<'a> {
    pub(crate) parquet_schema: &'a SchemaDescriptor,
    pub(crate) column_orders: Option<&'a [ColumnOrder]>,
    pub(crate) row_group_metadatas: Vec<&'a RowGroupMetaData>,
    pub(crate) arrow_schema: &'a Schema,
    pub(crate) missing_null_counts_as_zero: bool,
}

impl RowGroupPruningStatistics<'_> {
    /// Return an iterator over the row group metadata
    fn metadata_iter<'t>(&'t self) -> impl Iterator<Item = &'t RowGroupMetaData> {
        self.row_group_metadatas
            .iter()
            .map(|group| -> &'t RowGroupMetaData { group })
    }

    fn statistics_converter<'t>(
        &'t self,
        target: &'t ParquetStatisticsTarget,
    ) -> Option<StatisticsConverter<'t>> {
        let converter = target.statistics_converter(self.parquet_schema)?;
        // Unless the writer omits zero counts, a missing count cannot rule out nulls:
        // when pruning groups or when proving that every row matches the predicate.
        Some(converter.with_missing_null_counts_as_zero(self.missing_null_counts_as_zero))
    }

    fn min_max_statistics_converter<'t>(
        &'t self,
        target: &'t ParquetStatisticsTarget,
    ) -> Option<StatisticsConverter<'t>> {
        let converter = self.statistics_converter(target)?;
        let parquet_index = converter.parquet_column_index();
        if parquet_index.is_some_and(|index| {
            has_untrusted_min_max_order(self.parquet_schema, self.column_orders, index)
        }) {
            return None;
        }
        Some(converter)
    }

    fn mask_untrusted_byte_array_stats(
        &self,
        parquet_index: Option<usize>,
        values: ArrayRef,
    ) -> Option<ArrayRef> {
        if !has_untrusted_byte_array_stats(
            self.parquet_schema,
            parquet_index,
            self.metadata_iter(),
        ) {
            return Some(values);
        }
        // A file may mix legacy and modern row-group statistics. Keep the
        // modern bounds usable rather than discarding this entire column.
        let mask = BooleanArray::from_iter(self.metadata_iter().map(|group| {
            has_untrusted_byte_array_stats(self.parquet_schema, parquet_index, [group])
        }));
        nullif(values.as_ref(), &mask).ok()
    }
}

impl PruningStatisticsSource<ParquetStatisticsTarget> for RowGroupPruningStatistics<'_> {
    fn min_values(&self, target: &ParquetStatisticsTarget) -> Option<ArrayRef> {
        let converter = self.min_max_statistics_converter(target)?;
        let values = converter.row_group_mins(self.metadata_iter()).ok()?;
        self.mask_untrusted_byte_array_stats(converter.parquet_column_index(), values)
    }

    fn max_values(&self, target: &ParquetStatisticsTarget) -> Option<ArrayRef> {
        let converter = self.min_max_statistics_converter(target)?;
        let values = converter.row_group_maxes(self.metadata_iter()).ok()?;
        self.mask_untrusted_byte_array_stats(converter.parquet_column_index(), values)
    }

    fn num_containers(&self) -> usize {
        self.row_group_metadatas.len()
    }

    fn null_counts(&self, target: &ParquetStatisticsTarget) -> Option<ArrayRef> {
        self.statistics_converter(target)?
            .row_group_null_counts(self.metadata_iter())
            .ok()
            .map(|counts| Arc::new(counts) as ArrayRef)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        // Row counts are container-level — read directly from row group metadata.
        let counts: UInt64Array = self
            .metadata_iter()
            .map(|rg| Some(rg.num_rows() as u64))
            .collect();
        Some(Arc::new(counts) as ArrayRef)
    }

    fn contained(
        &self,
        _target: &ParquetStatisticsTarget,
        _values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Rem;

    use super::*;
    use crate::test_util::ExpectedPruning;

    use arrow::datatypes::DataType::Decimal128;
    use arrow::datatypes::{DataType, Field};
    use datafusion_expr::{Operator, cast, col, lit};
    use datafusion_physical_expr::planner::logical2physical;
    use datafusion_physical_expr::{
        PhysicalExpr,
        expressions::{BinaryExpr, CastExpr, Column as PhysicalColumn, Literal},
    };
    use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion_pruning::PruningPredicateBuilder;
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
    use parquet::basic::LogicalType;
    use parquet::bloom_filter::Sbbf;
    use parquet::data_type::{ByteArray, FixedLenByteArray};
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::{
        basic::Type as PhysicalType, file::statistics::Statistics as ParquetStatistics,
        schema::types::SchemaDescPtr,
    };

    fn build_test_pruning_predicate(
        expr: Arc<dyn PhysicalExpr>,
        schema: Arc<Schema>,
    ) -> PruningPredicate {
        PruningPredicateBuilder::new()
            .with_file_schema(schema)
            .try_build(expr)
            .unwrap()
    }

    struct PrimitiveTypeField {
        name: &'static str,
        physical_ty: PhysicalType,
        logical_ty: Option<LogicalType>,
        precision: Option<i32>,
        scale: Option<i32>,
        byte_len: Option<i32>,
    }

    impl PrimitiveTypeField {
        fn new(name: &'static str, physical_ty: PhysicalType) -> Self {
            Self {
                name,
                physical_ty,
                logical_ty: None,
                precision: None,
                scale: None,
                byte_len: None,
            }
        }

        fn with_logical_type(mut self, logical_type: LogicalType) -> Self {
            self.logical_ty = Some(logical_type);
            self
        }

        fn with_precision(mut self, precision: i32) -> Self {
            self.precision = Some(precision);
            self
        }

        fn with_scale(mut self, scale: i32) -> Self {
            self.scale = Some(scale);
            self
        }

        fn with_byte_len(mut self, byte_len: i32) -> Self {
            self.byte_len = Some(byte_len);
            self
        }
    }

    #[test]
    fn remaining_row_group_count_reports_non_skipped_groups() {
        let mut filter = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(4));
        assert_eq!(filter.remaining_row_group_count(), 4);

        filter.access_plan.skip(1);
        assert_eq!(filter.remaining_row_group_count(), 3);

        filter.access_plan.skip(3);
        assert_eq!(filter.remaining_row_group_count(), 2);
    }

    #[test]
    fn is_fully_pruned_only_when_every_row_group_is_skipped() {
        let mut filter = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        assert!(!filter.is_fully_pruned());

        filter.access_plan.skip(0);
        assert!(!filter.is_fully_pruned());

        filter.access_plan.skip(1);
        assert!(filter.is_fully_pruned());
        // Skipped row groups are still part of the plan
        assert!(!filter.is_empty());

        assert!(
            RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(0))
                .is_fully_pruned()
        );
    }

    /// A row group with one column chunk of `size` bytes at the given offsets
    fn row_group_at(
        dictionary_page_offset: Option<i64>,
        data_page_offset: i64,
        size: i64,
    ) -> RowGroupMetaData {
        let schema_descr = get_test_schema_descr(vec![PrimitiveTypeField::new(
            "c1",
            PhysicalType::INT32,
        )]);
        let column = ColumnChunkMetaData::builder(schema_descr.column(0))
            .set_dictionary_page_offset(dictionary_page_offset)
            .set_data_page_offset(data_page_offset)
            .set_total_compressed_size(size)
            .build()
            .unwrap();
        RowGroupMetaData::builder(schema_descr)
            .set_column_metadata(vec![column])
            .build()
            .unwrap()
    }

    /// Indexes of the row groups that `assignment` gives to `[start, end)`
    fn row_groups_in_range(
        groups: &[RowGroupMetaData],
        start: i64,
        end: i64,
        assignment: RowGroupRangeAssignment,
    ) -> Vec<usize> {
        let mut filter =
            RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
        filter.prune_by_range(groups, &FileRange { start, end }, assignment);
        filter.build().row_group_indexes()
    }

    /// Two row groups that both start before a 128MB split, as in
    /// apache/datafusion-comet#3817
    #[test]
    fn prune_by_range_with_large_row_groups() {
        use RowGroupRangeAssignment::{Midpoint, StartOffset};

        const MB: i64 = 1024 * 1024;
        let groups = [
            row_group_at(None, 4, 122 * MB - 4),
            row_group_at(None, 122 * MB, 67 * MB),
        ];
        let (split, end) = (128 * MB, 190 * MB);

        assert_eq!(row_groups_in_range(&groups, 0, split, StartOffset), [0, 1]);
        assert!(row_groups_in_range(&groups, split, end, StartOffset).is_empty());
        assert_eq!(row_groups_in_range(&groups, 0, split, Midpoint), [0]);
        assert_eq!(row_groups_in_range(&groups, split, end, Midpoint), [1]);
    }

    /// Wherever a file is split in two, each row group is read exactly once
    #[test]
    fn prune_by_range_assigns_each_row_group_once() {
        let mut groups = vec![];
        let mut start = 4;
        for size in [100, 5, 300, 40] {
            groups.push(row_group_at(None, start, size));
            start += size;
        }
        let end = start + 60;
        let all: Vec<usize> = (0..groups.len()).collect();

        for assignment in [
            RowGroupRangeAssignment::StartOffset,
            RowGroupRangeAssignment::Midpoint,
        ] {
            for split in 0..=end {
                let mut indexes = row_groups_in_range(&groups, 0, split, assignment);
                indexes.extend(row_groups_in_range(&groups, split, end, assignment));
                assert_eq!(indexes, all, "{assignment} split at {split}");
            }
        }
    }

    /// Like parquet-java, `Midpoint` ignores a dictionary page offset after the
    /// first data page
    #[test]
    fn midpoint_ignores_dictionary_offset_after_first_data_page() {
        let group = row_group_at(Some(1000), 100, 200);
        let range = FileRange { start: 0, end: 500 };

        // Midpoint is 100 + 200 / 2 = 200, start offset is 1000
        assert!(row_group_in_range(
            &group,
            &range,
            RowGroupRangeAssignment::Midpoint
        ));
        assert!(!row_group_in_range(
            &group,
            &range,
            RowGroupRangeAssignment::StartOffset
        ));
    }

    #[test]
    fn row_group_pruning_predicate_simple_expr() {
        use datafusion_expr::{col, lit};
        // int > 1 => c1_max > 1
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let expr = col("c1").gt(lit(15));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));

        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32);
        let schema_descr = get_test_schema_descr(vec![field]);
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(
                Some(1),
                Some(10),
                None,
                Some(0),
                false,
            )],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(
                Some(11),
                Some(20),
                None,
                Some(0),
                false,
            )],
        );

        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1]))
    }

    #[test]
    fn row_group_fully_matched_requires_known_non_null_predicate_columns() {
        use datafusion_expr::{col, lit};

        let schema = Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, true)]));
        let expr = logical2physical(&col("c1").gt(lit(15)), &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));

        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32);
        let schema_descr = get_test_schema_descr(vec![field]);

        // All three row groups have non-null values in the predicate range,
        // so none are pruned. Only the second row group can be proven fully
        // matched because it is the only one with a known zero null count.
        let rg_with_null = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(
                Some(16),
                Some(20),
                None,
                Some(1),
                false,
            )],
        );
        let rg_without_null = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(
                Some(16),
                Some(20),
                None,
                Some(0),
                false,
            )],
        );
        let rg_unknown_null_count = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(
                Some(16),
                Some(20),
                None,
                None,
                false,
            )],
        );

        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(3));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rg_with_null, rg_without_null, rg_unknown_null_count],
            &pruning_predicate,
            &metrics,
        );

        assert_eq!(row_groups.access_plan.row_group_indexes(), vec![0, 1, 2]);
        assert_eq!(row_groups.is_fully_matched(), &vec![false, true, false]);
    }

    /// A missing null count is unknown, not zero. A struct field leaf reads its
    /// statistics through the same `statistics_converter`, so this test covers
    /// nested fields as well.
    #[test]
    fn row_group_pruning_predicate_missing_null_count() {
        let schema = Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, true)]));
        let schema_descr = get_test_schema_descr(vec![PrimitiveTypeField::new(
            "c1",
            PhysicalType::INT32,
        )]);
        let groups = [None, Some(0), Some(1)].map(|null_count| {
            get_row_group_meta_data(
                &schema_descr,
                vec![ParquetStatistics::int32(
                    Some(100),
                    Some(101),
                    None,
                    null_count,
                    false,
                )],
            )
        });

        for (expr, expected) in [
            (col("c1").is_null(), vec![0, 2]),
            (col("c1").is_null().or(col("c1").lt(lit(0))), vec![0, 2]),
            (col("c1").lt(lit(0)), vec![]),
        ] {
            let predicate = build_test_pruning_predicate(
                logical2physical(&expr, &schema),
                Arc::clone(&schema),
            );
            let mut filter =
                RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
            filter.prune_by_statistics(
                &schema,
                &schema_descr,
                &groups,
                &predicate,
                &parquet_file_metrics(),
            );
            assert_eq!(filter.build().row_group_indexes(), expected, "{expr}");
        }
    }

    #[test]
    fn prune_by_limit_preserves_row_selection() {
        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32);
        let schema_descr = get_test_schema_descr(vec![field]);
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(None, None, None, Some(0), false)],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(None, None, None, Some(0), false)],
        );
        let groups = &[rgm1, rgm2];

        let selection =
            RowSelection::from(vec![RowSelector::skip(900), RowSelector::select(100)]);
        let mut access_plan = ParquetAccessPlan::new_all(2);
        access_plan.scan_selection(0, selection.clone());
        access_plan.mark_fully_matched(0);
        access_plan.mark_fully_matched(1);

        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(access_plan);
        row_groups.prune_by_limit(50, groups, &metrics);

        assert_eq!(row_groups.access_plan.row_group_indexes(), vec![0]);
        assert_eq!(
            row_groups.access_plan.inner(),
            &[RowGroupAccess::Selection(selection), RowGroupAccess::Skip]
        );
        assert_eq!(row_groups.is_fully_matched(), &vec![true, false]);
    }

    #[test]
    fn prune_by_limit_counts_only_selected_rows() {
        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32);
        let schema_descr = get_test_schema_descr(vec![field]);
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(None, None, None, Some(0), false)],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(None, None, None, Some(0), false)],
        );
        let groups = &[rgm1, rgm2];

        let selection =
            RowSelection::from(vec![RowSelector::select(10), RowSelector::skip(990)]);
        let mut access_plan = ParquetAccessPlan::new_all(2);
        access_plan.scan_selection(0, selection.clone());
        access_plan.mark_fully_matched(0);

        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(access_plan);
        row_groups.prune_by_limit(50, groups, &metrics);

        assert_eq!(row_groups.access_plan.row_group_indexes(), vec![0, 1]);
        assert_eq!(
            row_groups.access_plan.inner(),
            &[RowGroupAccess::Selection(selection), RowGroupAccess::Scan]
        );
        assert_eq!(row_groups.is_fully_matched(), &vec![true, false]);
    }

    #[test]
    fn row_group_pruning_predicate_missing_stats() {
        use datafusion_expr::{col, lit};
        // int > 1 => c1_max > 1
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let expr = col("c1").gt(lit(15));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));

        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32);
        let schema_descr = get_test_schema_descr(vec![field]);
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(None, None, None, Some(0), false)],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::int32(
                Some(11),
                Some(20),
                None,
                Some(0),
                false,
            )],
        );
        let metrics = parquet_file_metrics();
        // missing statistics for first row group mean that the result from the predicate expression
        // is null / undefined so the first row group can't be filtered out
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::None);
    }

    #[test]
    fn row_group_pruning_predicate_partial_expr() {
        use datafusion_expr::{col, lit};
        // test row group predicate with partially supported expression
        // (int > 1) and ((int % 2) = 0) => c1_max > 1 and true
        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ]));
        let expr = col("c1").gt(lit(15)).and(col("c2").rem(lit(2)).eq(lit(0)));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));

        let schema_descr = get_test_schema_descr(vec![
            PrimitiveTypeField::new("c1", PhysicalType::INT32),
            PrimitiveTypeField::new("c2", PhysicalType::INT32),
        ]);
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![
                ParquetStatistics::int32(Some(1), Some(10), None, Some(0), false),
                ParquetStatistics::int32(Some(1), Some(10), None, Some(0), false),
            ],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![
                ParquetStatistics::int32(Some(11), Some(20), None, Some(0), false),
                ParquetStatistics::int32(Some(11), Some(20), None, Some(0), false),
            ],
        );

        let metrics = parquet_file_metrics();
        let groups = &[rgm1, rgm2];
        // the first row group is still filtered out because the predicate expression can be partially evaluated
        // when conditions are joined using AND
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            groups,
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1]));

        // if conditions in predicate are joined with OR and an unsupported expression is used
        // this bypasses the entire predicate expression and no row groups are filtered out
        let expr = col("c1").gt(lit(15)).or(col("c2").rem(lit(2)).eq(lit(0)));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));

        // if conditions in predicate are joined with OR and an unsupported expression is used
        // this bypasses the entire predicate expression and no row groups are filtered out
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            groups,
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::None);
    }

    #[test]
    fn row_group_pruning_predicate_file_schema() {
        use datafusion_expr::{col, lit};
        // test row group predicate when file schema is different than table schema
        // c1 > 0
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ]));
        let expr = col("c1").gt(lit(0));
        let expr = logical2physical(&expr, &table_schema);
        let pruning_predicate =
            build_test_pruning_predicate(expr, Arc::clone(&table_schema));

        // Model a file schema's column order c2 then c1, which is the opposite
        // of the table schema
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("c2", DataType::Int32, false),
            Field::new("c1", DataType::Int32, false),
        ]));
        let schema_descr = get_test_schema_descr(vec![
            PrimitiveTypeField::new("c2", PhysicalType::INT32),
            PrimitiveTypeField::new("c1", PhysicalType::INT32),
        ]);
        // rg1 has c2 less than zero, c1 greater than zero
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![
                ParquetStatistics::int32(Some(-10), Some(-1), None, Some(0), false), // c2
                ParquetStatistics::int32(Some(1), Some(10), None, Some(0), false),
            ],
        );
        // rg1 has c2 greater than zero, c1 less than zero
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![
                ParquetStatistics::int32(Some(1), Some(10), None, Some(0), false),
                ParquetStatistics::int32(Some(-10), Some(-1), None, Some(0), false),
            ],
        );

        let metrics = parquet_file_metrics();
        let groups = &[rgm1, rgm2];
        // the first row group should be left because c1 is greater than zero
        // the second should be filtered out because c1 is less than zero
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_statistics(
            &file_schema,
            &schema_descr,
            groups,
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![0]));
    }

    fn gen_row_group_meta_data_for_pruning_predicate() -> Vec<RowGroupMetaData> {
        let schema_descr = get_test_schema_descr(vec![
            PrimitiveTypeField::new("c1", PhysicalType::INT32),
            PrimitiveTypeField::new("c2", PhysicalType::BOOLEAN),
        ]);
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![
                ParquetStatistics::int32(Some(1), Some(10), None, Some(0), false),
                ParquetStatistics::boolean(Some(false), Some(true), None, Some(0), false),
            ],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![
                ParquetStatistics::int32(Some(11), Some(20), None, Some(0), false),
                ParquetStatistics::boolean(Some(false), Some(true), None, Some(1), false),
            ],
        );
        vec![rgm1, rgm2]
    }

    #[test]
    fn row_group_pruning_predicate_null_expr() {
        use datafusion_expr::{col, lit};
        // int > 1 and IsNull(bool) => c1_max > 1 and bool_null_count > 0
        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Boolean, false),
        ]));
        let schema_descr = ArrowSchemaConverter::new().convert(&schema).unwrap();
        let expr = col("c1").gt(lit(15)).and(col("c2").is_null());
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        let groups = gen_row_group_meta_data_for_pruning_predicate();

        let metrics = parquet_file_metrics();
        // First row group was filtered out because it contains no null value on "c2".
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &groups,
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1]));
    }

    #[test]
    fn row_group_pruning_predicate_eq_null_expr() {
        use datafusion_expr::{col, lit};
        // test row group predicate with an unknown (Null) expr
        //
        // int > 1 and bool = NULL => c1_max > 1 and null
        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Boolean, false),
        ]));
        let schema_descr = ArrowSchemaConverter::new().convert(&schema).unwrap();
        let expr = col("c1")
            .gt(lit(15))
            .and(col("c2").eq(lit(ScalarValue::Boolean(None))));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        let groups = gen_row_group_meta_data_for_pruning_predicate();

        let metrics = parquet_file_metrics();
        // bool = NULL always evaluates to NULL (and thus will not
        // pass predicates. Ideally these should both be false
        let mut row_groups =
            RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &groups,
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1]));
    }

    #[test]
    fn row_group_pruning_predicate_decimal_type() {
        // For the decimal data type, parquet can use `INT32`, `INT64`, `BYTE_ARRAY`, `FIXED_LENGTH_BYTE_ARRAY` to
        // store the data.
        // In this case, construct four types of statistics to filtered with the decimal predication.

        // INT32: c1 > 5, the c1 is decimal(9,2)
        // The type of scalar value if decimal(9,2), don't need to do cast
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", Decimal128(9, 2), false)]));
        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32)
            .with_logical_type(LogicalType::decimal(2, 9))
            .with_scale(2)
            .with_precision(9);
        let schema_descr = get_test_schema_descr(vec![field]);
        let expr = col("c1").gt(lit(ScalarValue::Decimal128(Some(500), 9, 2)));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            // [1.00, 6.00]
            // c1 > 5, this row group will be included in the results.
            vec![ParquetStatistics::int32(
                Some(100),
                Some(600),
                None,
                Some(0),
                false,
            )],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            // [0.1, 0.2]
            // c1 > 5, this row group will not be included in the results.
            vec![ParquetStatistics::int32(
                Some(10),
                Some(20),
                None,
                Some(0),
                false,
            )],
        );
        let rgm3 = get_row_group_meta_data(
            &schema_descr,
            // [1, None]
            // c1 > 5, this row group can not be filtered out, so will be included in the results.
            vec![ParquetStatistics::int32(
                Some(100),
                None,
                None,
                Some(0),
                false,
            )],
        );
        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(3));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2, rgm3],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![0, 2]));
    }

    #[test]
    fn row_group_pruning_predicate_decimal_type2() {
        // INT32: c1 > 5, but parquet decimal type has different precision or scale to arrow decimal
        // The c1 type is decimal(9,0) in the parquet file, and the type of scalar is decimal(5,2).
        // We should convert all type to the coercion type, which is decimal(11,2)
        // The decimal of arrow is decimal(5,2), the decimal of parquet is decimal(9,0)
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", Decimal128(9, 0), false)]));

        let field = PrimitiveTypeField::new("c1", PhysicalType::INT32)
            .with_logical_type(LogicalType::decimal(0, 9))
            .with_scale(0)
            .with_precision(9);
        let schema_descr = get_test_schema_descr(vec![field]);
        let expr = cast(col("c1"), Decimal128(11, 2)).gt(cast(
            lit(ScalarValue::Decimal128(Some(500), 5, 2)),
            Decimal128(11, 2),
        ));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            // [100, 600]
            // c1 > 5, this row group will be included in the results.
            vec![ParquetStatistics::int32(
                Some(100),
                Some(600),
                None,
                Some(0),
                false,
            )],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            // [10, 20]
            // c1 > 5, this row group will be included in the results.
            vec![ParquetStatistics::int32(
                Some(10),
                Some(20),
                None,
                Some(0),
                false,
            )],
        );
        let rgm3 = get_row_group_meta_data(
            &schema_descr,
            // [0, 2]
            // c1 > 5, this row group will not be included in the results.
            vec![ParquetStatistics::int32(
                Some(0),
                Some(2),
                None,
                Some(0),
                false,
            )],
        );
        let rgm4 = get_row_group_meta_data(
            &schema_descr,
            // [None, 2]
            // c1 > 5, this row group will also not be included in the results
            // (the min value is unknown, but the max value is 2, so no values can be greater than 5)
            vec![ParquetStatistics::int32(
                None,
                Some(2),
                None,
                Some(0),
                false,
            )],
        );
        let rgm5 = get_row_group_meta_data(
            &schema_descr,
            // [2, None]
            // c1 > 5, this row group must be included
            // (the min value is 2, but the max value is unknown, so it may have values greater than 5)
            vec![ParquetStatistics::int32(
                Some(2),
                None,
                None,
                Some(0),
                false,
            )],
        );
        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(5));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2, rgm3, rgm4, rgm5],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![0, 1, 4]));
    }
    #[test]
    fn row_group_pruning_predicate_decimal_type3() {
        // INT64: c1 < 5, the c1 is decimal(18,2)
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c1",
            Decimal128(18, 2),
            false,
        )]));
        let field = PrimitiveTypeField::new("c1", PhysicalType::INT64)
            .with_logical_type(LogicalType::decimal(2, 18))
            .with_scale(2)
            .with_precision(18);
        let schema_descr = get_test_schema_descr(vec![field]);
        let expr = col("c1").lt(lit(ScalarValue::Decimal128(Some(500), 18, 2)));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            // [6.00, 8.00]
            vec![ParquetStatistics::int32(
                Some(600),
                Some(800),
                None,
                Some(0),
                false,
            )],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            // [0.1, 0.2]
            vec![ParquetStatistics::int64(
                Some(10),
                Some(20),
                None,
                Some(0),
                false,
            )],
        );
        let rgm3 = get_row_group_meta_data(
            &schema_descr,
            // [0.1, 0.2]
            vec![ParquetStatistics::int64(None, None, None, Some(0), false)],
        );
        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(3));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2, rgm3],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1, 2]));
    }
    #[test]
    fn row_group_pruning_predicate_decimal_type4() {
        // FIXED_LENGTH_BYTE_ARRAY: c1 = decimal128(100000, 28, 3), the c1 is decimal(18,2)
        // the type of parquet is decimal(18,2)
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c1",
            Decimal128(18, 2),
            false,
        )]));
        let field = PrimitiveTypeField::new("c1", PhysicalType::FIXED_LEN_BYTE_ARRAY)
            .with_logical_type(LogicalType::decimal(2, 18))
            .with_scale(2)
            .with_precision(18)
            .with_byte_len(16);
        let schema_descr = get_test_schema_descr(vec![field]);
        // cast the type of c1 to decimal(28,3)
        let left = cast(col("c1"), Decimal128(28, 3));
        let expr = left.eq(lit(ScalarValue::Decimal128(Some(100000), 28, 3)));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        // we must use the big-endian when encode the i128 to bytes or vec[u8].
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::fixed_len_byte_array(
                // 5.00
                Some(FixedLenByteArray::from(ByteArray::from(
                    500i128.to_be_bytes().to_vec(),
                ))),
                // 80.00
                Some(FixedLenByteArray::from(ByteArray::from(
                    8000i128.to_be_bytes().to_vec(),
                ))),
                None,
                Some(0),
                false,
            )],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::fixed_len_byte_array(
                // 5.00
                Some(FixedLenByteArray::from(ByteArray::from(
                    500i128.to_be_bytes().to_vec(),
                ))),
                // 200.00
                Some(FixedLenByteArray::from(ByteArray::from(
                    20000i128.to_be_bytes().to_vec(),
                ))),
                None,
                Some(0),
                false,
            )],
        );

        let rgm3 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::fixed_len_byte_array(
                None,
                None,
                None,
                Some(0),
                false,
            )],
        );
        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(3));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2, rgm3],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1, 2]));
    }
    #[test]
    fn row_group_pruning_predicate_decimal_type5() {
        // BYTE_ARRAY: c1 = decimal128(100000, 28, 3), the c1 is decimal(18,2)
        // the type of parquet is decimal(18,2)
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c1",
            Decimal128(18, 2),
            false,
        )]));
        let field = PrimitiveTypeField::new("c1", PhysicalType::BYTE_ARRAY)
            .with_logical_type(LogicalType::decimal(2, 18))
            .with_scale(2)
            .with_precision(18)
            .with_byte_len(16);
        let schema_descr = get_test_schema_descr(vec![field]);
        // cast the type of c1 to decimal(28,3)
        let left = cast(col("c1"), Decimal128(28, 3));
        let expr = left.eq(lit(ScalarValue::Decimal128(Some(100000), 28, 3)));
        let expr = logical2physical(&expr, &schema);
        let pruning_predicate = build_test_pruning_predicate(expr, Arc::clone(&schema));
        // we must use the big-endian when encode the i128 to bytes or vec[u8].
        let rgm1 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::byte_array(
                // 5.00
                Some(ByteArray::from(500i128.to_be_bytes().to_vec())),
                // 80.00
                Some(ByteArray::from(8000i128.to_be_bytes().to_vec())),
                None,
                Some(0),
                false,
            )],
        );
        let rgm2 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::byte_array(
                // 5.00
                Some(ByteArray::from(500i128.to_be_bytes().to_vec())),
                // 200.00
                Some(ByteArray::from(20000i128.to_be_bytes().to_vec())),
                None,
                Some(0),
                false,
            )],
        );
        let rgm3 = get_row_group_meta_data(
            &schema_descr,
            vec![ParquetStatistics::byte_array(
                None,
                None,
                None,
                Some(0),
                false,
            )],
        );
        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(3));
        row_groups.prune_by_statistics(
            &schema,
            &schema_descr,
            &[rgm1, rgm2, rgm3],
            &pruning_predicate,
            &metrics,
        );
        assert_pruned(row_groups, ExpectedPruning::Some(vec![1, 2]));
    }

    #[test]
    #[expect(deprecated)]
    fn bloom_filter_pruning_evaluates_row_groups_with_bloom_filters() {
        // c1 = 15
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let expr = logical2physical(&col("c1").eq(lit(15)), &schema);
        let pruning_predicate = PruningPredicateBuilder::new()
            .with_file_schema(schema)
            .build(expr)
            .unwrap();

        // Row group 0 has no bloom filter; row group 1 has a bloom filter
        // whose values do not include 15, so it can be pruned.
        let mut sbbf = Sbbf::new_with_ndv_fpp(10, 0.01).unwrap();
        sbbf.insert(&1_i32);
        sbbf.insert(&2_i32);
        let mut with_bloom_filter = BloomFilterStatistics::new();
        with_bloom_filter.insert("c1", sbbf, PhysicalType::INT32, 4);

        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        row_groups.prune_by_bloom_filters(
            &pruning_predicate,
            &metrics,
            &[BloomFilterStatistics::new(), with_bloom_filter],
        );

        // The bloom-filter-less row group is kept without evaluation while
        // the row group with a bloom filter is still evaluated and pruned.
        assert_pruned(row_groups, ExpectedPruning::Some(vec![0]));
        assert_eq!(metrics.row_groups_pruned_bloom_filter.pruned(), 1);
        assert_eq!(metrics.row_groups_pruned_bloom_filter.matched(), 0);
    }

    #[test]
    #[expect(deprecated)]
    fn bloom_filter_pruning_error_retains_row_group_without_match() {
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        // c1 = CAST('abc' AS Int32): constant folding fails, so the
        // simplifier keeps the cast, and the cast fails at evaluation.
        let value: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
            Arc::new(Literal::new(ScalarValue::from("abc"))),
            DataType::Int32,
            None,
        ));
        let expr = Arc::new(BinaryExpr::new(
            Arc::new(PhysicalColumn::new("c1", 0)),
            Operator::Eq,
            value,
        ));
        let pruning_predicate = PruningPredicateBuilder::new()
            .with_file_schema(schema)
            .try_build(expr)
            .unwrap();

        // A nonempty map bypasses the no-filter path. Evaluating the predicate
        // then fails because 'abc' is not an Int32.
        let mut sbbf = Sbbf::new_with_ndv_fpp(10, 0.01).unwrap();
        sbbf.insert(&1_i32);
        let mut bloom_statistics = BloomFilterStatistics::new();
        bloom_statistics.insert("loaded_filter", sbbf, PhysicalType::INT32, 4);
        assert!(pruning_predicate.prune(&bloom_statistics).is_err());

        let metrics = parquet_file_metrics();
        let mut row_groups = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(1));
        row_groups.prune_by_bloom_filters(
            &pruning_predicate,
            &metrics,
            &[bloom_statistics],
        );

        // An evaluation failure is conservative: retain the row group, report
        // the error separately, and do not call the result a Bloom match.
        assert_pruned(row_groups, ExpectedPruning::Some(vec![0]));
        assert_eq!(metrics.predicate_evaluation_errors.value(), 1);
        assert_eq!(metrics.row_groups_pruned_bloom_filter.pruned(), 0);
        assert_eq!(metrics.row_groups_pruned_bloom_filter.matched(), 0);
    }

    fn get_row_group_meta_data(
        schema_descr: &SchemaDescPtr,
        column_statistics: Vec<ParquetStatistics>,
    ) -> RowGroupMetaData {
        let mut columns = vec![];
        let number_row = 1000;
        for (i, s) in column_statistics.iter().enumerate() {
            let column = ColumnChunkMetaData::builder(schema_descr.column(i))
                .set_statistics(s.clone())
                .set_num_values(number_row)
                .build()
                .unwrap();
            columns.push(column);
        }
        RowGroupMetaData::builder(schema_descr.clone())
            .set_num_rows(number_row)
            .set_total_byte_size(2000)
            .set_column_metadata(columns)
            .build()
            .unwrap()
    }

    fn get_test_schema_descr(fields: Vec<PrimitiveTypeField>) -> SchemaDescPtr {
        use parquet::schema::types::Type as SchemaType;
        let schema_fields = fields
            .iter()
            .map(|field| {
                let mut builder =
                    SchemaType::primitive_type_builder(field.name, field.physical_ty);
                // add logical type for the parquet field
                if let Some(logical_type) = &field.logical_ty {
                    builder = builder.with_logical_type(Some(logical_type.clone()));
                }
                if let Some(precision) = field.precision {
                    builder = builder.with_precision(precision);
                }
                if let Some(scale) = field.scale {
                    builder = builder.with_scale(scale);
                }
                if let Some(byte_len) = field.byte_len {
                    builder = builder.with_length(byte_len);
                }
                Arc::new(builder.build().unwrap())
            })
            .collect::<Vec<_>>();
        let schema = SchemaType::group_type_builder("schema")
            .with_fields(schema_fields)
            .build()
            .unwrap();

        Arc::new(SchemaDescriptor::new(Arc::new(schema)))
    }

    fn parquet_file_metrics() -> ParquetFileMetrics {
        let metrics = Arc::new(ExecutionPlanMetricsSet::new());
        ParquetFileMetrics::new(0, "file.parquet", &metrics)
    }

    fn assert_pruned(row_groups: RowGroupAccessPlanFilter, expected: ExpectedPruning) {
        expected.assert(&row_groups);
    }

    /// The public entry points take a predicate with column targets. They
    /// bind it to the file, so it reads the statistics of struct fields too.
    #[test]
    fn prune_by_statistics_binds_the_predicate_to_the_file() {
        use arrow::array::{ArrayRef, Int32Array, RecordBatch, StructArray};
        use arrow::datatypes::Fields;
        use datafusion_functions::core::expr_fn::get_field;
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        // The values of `s.a`, for each row group
        let row_groups = [[1, 2], [10, 11]];
        let fields = Fields::from(vec![Field::new("a", DataType::Int32, true)]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(fields.clone()),
            true,
        )]));
        let mut writer =
            ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None).unwrap();
        for values in row_groups {
            let a: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
            let s = StructArray::new(fields.clone(), vec![a], None);
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(s)]).unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        let file = bytes::Bytes::from(writer.into_inner().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();

        let expr = logical2physical(&get_field(col("s"), "a").gt(lit(5)), &schema);
        let predicate = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(&schema))
            .try_build(expr)
            .unwrap();
        // With column targets, the predicate reads no statistics.
        assert!(predicate.always_true());

        let metrics = ParquetFileMetrics::new(0, "test", &ExecutionPlanMetricsSet::new());
        let mut filter = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(2));
        filter.prune_by_statistics_with_metadata(
            &schema,
            reader.metadata(),
            &predicate,
            &metrics,
        );
        assert_eq!(filter.build().row_group_indexes(), vec![1]);
    }
}
