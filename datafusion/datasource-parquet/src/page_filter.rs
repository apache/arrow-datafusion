// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Contains code to filter entire pages

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use super::metrics::ParquetFileMetrics;
use crate::metadata::has_untrusted_min_max_order;
use crate::pruning::{ParquetPruningPredicate, bind_to_file, build_inverted_predicate};
use crate::statistics_expr::{ParquetStatisticsResolver, ParquetStatisticsTarget};
use crate::{ParquetAccessPlan, RowGroupAccess};

use arrow::array::BooleanArray;
use arrow::{
    array::ArrayRef,
    datatypes::{Schema, SchemaRef},
};
use datafusion_common::ScalarValue;
use datafusion_physical_expr::{PhysicalExpr, split_conjunction};
use datafusion_pruning::{
    ColumnResolver, MAX_IN_LIST_SIZE, PruningPredicate, PruningPredicateBuilder,
    PruningStatisticsSource, StatisticsResolver,
};

use log::{debug, trace};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::SchemaDescriptor;
use parquet::{
    arrow::arrow_reader::{RowSelection, RowSelector},
    file::metadata::{ParquetMetaData, RowGroupMetaData},
};

/// Filters a [`ParquetAccessPlan`] based on the [Parquet PageIndex], if present
///
/// It does so by evaluating statistics from the [`PageIndexProvider`] (column
/// and offset indexes) and converting them to [`RowSelection`].
///
/// [Parquet PageIndex]: https://github.com/apache/parquet-format/blob/master/PageIndex.md
///
/// For example, given a row group with two column (chunks) for `A`
/// and `B` with the following with page level statistics:
///
/// ```text
/// ┏━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━
///    ┌ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   ┌ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─   ┃
/// ┃     ┌──────────────┐  │     ┌──────────────┐  │  ┃
/// ┃  │  │              │     │  │              │     ┃
/// ┃     │              │  │     │     Page     │  │
///    │  │              │     │  │      3       │     ┃
/// ┃     │              │  │     │   min: "A"   │  │  ┃
/// ┃  │  │              │     │  │   max: "C"   │     ┃
/// ┃     │     Page     │  │     │ first_row: 0 │  │
///    │  │      1       │     │  │              │     ┃
/// ┃     │   min: 10    │  │     └──────────────┘  │  ┃
/// ┃  │  │   max: 20    │     │  ┌──────────────┐     ┃
/// ┃     │ first_row: 0 │  │     │              │  │
///    │  │              │     │  │     Page     │     ┃
/// ┃     │              │  │     │      4       │  │  ┃
/// ┃  │  │              │     │  │   min: "D"   │     ┃
/// ┃     │              │  │     │   max: "G"   │  │
///    │  │              │     │  │first_row: 100│     ┃
/// ┃     └──────────────┘  │     │              │  │  ┃
/// ┃  │  ┌──────────────┐     │  │              │     ┃
/// ┃     │              │  │     └──────────────┘  │
///    │  │     Page     │     │  ┌──────────────┐     ┃
/// ┃     │      2       │  │     │              │  │  ┃
/// ┃  │  │   min: 30    │     │  │     Page     │     ┃
/// ┃     │   max: 40    │  │     │      5       │  │
///    │  │first_row: 200│     │  │   min: "H"   │     ┃
/// ┃     │              │  │     │   max: "Z"   │  │  ┃
/// ┃  │  │              │     │  │first_row: 250│     ┃
/// ┃     └──────────────┘  │     │              │  │
///    │                       │  └──────────────┘     ┃
/// ┃   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘  ┃
/// ┃       ColumnChunk            ColumnChunk         ┃
/// ┃            A                      B
///  ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━━ ━━┛
///
///   Total rows: 300
/// ```
///
/// Given the predicate `A > 35 AND B = 'F'`:
///
/// Using `A > 35`: can rule out all of values in Page 1 (rows 0 -> 199)
///
/// Using `B = 'F'`: can rule out all values in Page 3 and Page 5 (rows 0 -> 99, and 250 -> 299)
///
/// So we can entirely skip rows 0->199 and 250->299 as we know they
/// can not contain rows that match the predicate.
///
/// # Implementation notes
///
/// Single column predicates are evaluated using the PageIndex information
/// for that column to determine which row ranges can be skipped based.
///
/// The resulting [`RowSelection`]'s are combined into a final
/// row selection that is added to the [`ParquetAccessPlan`].
#[derive(Debug)]
pub struct PagePruningAccessPlanFilter {
    /// single column predicates (e.g. (`col = 5`) extracted from the overall
    /// predicate. Must all be true for a row to be included in the result.
    predicates: PagePredicates,
    /// Whether every original conjunct can be evaluated from one column's page
    /// statistics. Otherwise no range can be classified as fully matched.
    all_predicates_supported: bool,
}

/// The predicates of a [`PagePruningAccessPlanFilter`].
///
/// | Variant   | Built by                  | Bound to a file                         |
/// |-----------|---------------------------|-----------------------------------------|
/// | `Unbound` | `new` (deprecated)        | Each time the filter prunes a file      |
/// | `Bound`   | `new_with_parquet_schema` | When the filter is built                |
///
/// Only `Bound` predicates prune. See [`PagePredicates::bound`].
#[derive(Debug)]
enum PagePredicates {
    Unbound(Vec<PruningPredicate>),
    Bound(Vec<ParquetPruningPredicate>),
}

impl PagePredicates {
    /// Returns the predicates for the file with these schemas, and whether
    /// page pruning can use every one of them.
    fn bound(
        &self,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
    ) -> (Cow<'_, [ParquetPruningPredicate]>, bool) {
        match self {
            Self::Bound(predicates) => (Cow::Borrowed(predicates), true),
            Self::Unbound(predicates) => {
                let bound: Vec<_> = predicates
                    .iter()
                    .filter_map(|predicate| {
                        bind_to_file(predicate, arrow_schema, parquet_schema)
                    })
                    .filter(|predicate| single_target(predicate).is_some())
                    .collect();
                let all_bound = bound.len() == predicates.len();
                (Cow::Owned(bound), all_bound)
            }
        }
    }
}

/// Result of applying page-index pruning to a [`ParquetAccessPlan`].
pub(crate) struct PagePruningResult {
    pub(crate) access_plan: ParquetAccessPlan,
    /// Pages skipped because the containing row group was fully matched by
    /// row-group statistics.
    pub(crate) pages_skipped_by_fully_matched: usize,
    /// Rows skipped by page-level limit pruning.
    pub(crate) limit_pruned_rows: usize,
}

impl PagePruningResult {
    fn new(
        access_plan: ParquetAccessPlan,
        pages_skipped_by_fully_matched: usize,
        limit_pruned_rows: usize,
    ) -> Self {
        Self {
            access_plan,
            pages_skipped_by_fully_matched,
            limit_pruned_rows,
        }
    }
}

impl PagePruningAccessPlanFilter {
    /// Create a new [`PagePruningAccessPlanFilter`] from a physical
    /// expression, using the default `IN (...)` pruning limit.
    ///
    /// The filter builds its predicates again for each file that it prunes,
    /// because it does not know the Parquet schema of the file here.
    #[deprecated(
        since = "57.0.0",
        note = "Use `PagePruningAccessPlanFilter::new_with_parquet_schema`, which builds the predicates one time"
    )]
    #[expect(clippy::needless_pass_by_value)]
    pub fn new(expr: &Arc<dyn PhysicalExpr>, schema: SchemaRef) -> Self {
        let (predicates, all_predicates_supported) =
            build_page_predicates(expr, &schema, &ColumnResolver, MAX_IN_LIST_SIZE);
        Self {
            predicates: PagePredicates::Unbound(predicates),
            all_predicates_supported,
        }
    }

    /// Create a new [`PagePruningAccessPlanFilter`] from a physical
    /// expression, for the Parquet file with these schemas. It uses the
    /// default `IN (...)` pruning limit.
    ///
    /// The filter prunes with the statistics of columns and of struct fields.
    /// Use it only with the page index of a file that has `parquet_schema`.
    pub fn new_with_parquet_schema(
        expr: &Arc<dyn PhysicalExpr>,
        schema: &SchemaRef,
        parquet_schema: &SchemaDescriptor,
    ) -> Self {
        Self::new_with_max_in_list_size(expr, schema, parquet_schema, MAX_IN_LIST_SIZE)
    }

    /// Create a page filter using the same `IN (...)` limit as row-group pruning.
    pub(crate) fn new_with_max_in_list_size(
        expr: &Arc<dyn PhysicalExpr>,
        schema: &SchemaRef,
        parquet_schema: &SchemaDescriptor,
        max_in_list_size: usize,
    ) -> Self {
        let resolver = ParquetStatisticsResolver::new(schema, parquet_schema);
        let (predicates, all_predicates_supported) =
            build_page_predicates(expr, schema, &resolver, max_in_list_size);
        Self {
            predicates: PagePredicates::Bound(predicates),
            all_predicates_supported,
        }
    }

    /// Returns an updated [`ParquetAccessPlan`] by applying predicates to the
    /// parquet page index, if any
    pub fn prune_plan_with_page_index(
        &self,
        access_plan: ParquetAccessPlan,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        parquet_metadata: &ParquetMetaData,
        file_metrics: &ParquetFileMetrics,
    ) -> ParquetAccessPlan {
        self.prune_plan_with_page_index_and_metrics(
            access_plan,
            arrow_schema,
            parquet_schema,
            parquet_metadata,
            file_metrics,
            None,
        )
        .access_plan
    }

    /// Returns an updated [`ParquetAccessPlan`] and metrics by applying predicates
    /// to the parquet page index, if any.
    pub(crate) fn prune_plan_with_page_index_and_metrics(
        &self,
        mut access_plan: ParquetAccessPlan,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        parquet_metadata: &ParquetMetaData,
        file_metrics: &ParquetFileMetrics,
        limit: Option<usize>,
    ) -> PagePruningResult {
        // scoped timer updates on drop
        let _timer_guard = file_metrics.page_index_eval_time.timer();
        let groups = parquet_metadata.row_groups();
        let (predicates, all_bound) = self.predicates.bound(arrow_schema, parquet_schema);
        if predicates.is_empty() || groups.is_empty() {
            return PagePruningResult::new(access_plan, 0, 0);
        }

        let mut pruner = PagePruner::new(parquet_schema, parquet_metadata, file_metrics);
        if !pruner.has_complete_page_index() {
            return PagePruningResult::new(access_plan, 0, 0);
        }

        // Build inverse predicates only for unordered LIMIT queries. Ordinary
        // page pruning does not need them.
        let inverted_predicates =
            if limit.is_some() && self.all_predicates_supported && all_bound {
                inverted_predicates(&predicates, arrow_schema, parquet_schema)
            } else {
                None
            };

        // track pages for which page-index pruning was skipped because the
        // containing row group was already proven fully matched by statistics
        let mut total_pages_skipped_by_fully_matched = 0;
        let mut fully_matched_page_selections = inverted_predicates
            .as_ref()
            .map(|_| vec![None; groups.len()]);
        let mut guaranteed_rows = 0;

        // for each row group specified in the access plan
        for row_group_index in access_plan.row_group_indexes() {
            // Skip page pruning for fully matched row groups: all rows are
            // known to satisfy the predicate, so page-level pruning is wasted work.
            if access_plan.is_fully_matched(row_group_index) {
                total_pages_skipped_by_fully_matched +=
                    pruner.page_count(row_group_index);
                guaranteed_rows += selected_rows_in_access(
                    &access_plan.inner()[row_group_index],
                    &groups[row_group_index],
                );

                continue;
            }

            let selection = pruner.prune_row_group(row_group_index, &predicates);
            pruner.apply_selection(&mut access_plan, row_group_index, selection);

            if guaranteed_rows < limit.unwrap_or(0)
                && access_plan.should_scan(row_group_index)
                && let Some(inverted_predicates) = &inverted_predicates
                && let Some(selections) = fully_matched_page_selections.as_mut()
                && let Some(selection) =
                    pruner.fully_matched_selection(row_group_index, inverted_predicates)
            {
                guaranteed_rows += match &access_plan.inner()[row_group_index] {
                    RowGroupAccess::Skip => 0,
                    RowGroupAccess::Scan => selection.row_count(),
                    RowGroupAccess::Selection(existing) => {
                        existing.intersection(&selection).row_count()
                    }
                };
                selections[row_group_index] = Some(selection);
            }
        }

        pruner.counts.add_to(file_metrics);

        let mut limit_pruned_rows = 0;
        if let Some(limit) = limit
            && let Some(fully_matched_page_selections) =
                fully_matched_page_selections.as_deref()
            && let Some((limit_plan, pruned_rows, pruned_row_groups)) = limit_pruned_plan(
                &access_plan,
                fully_matched_page_selections,
                limit,
                groups,
            )
        {
            access_plan = limit_plan;
            limit_pruned_rows = pruned_rows;
            file_metrics
                .limit_pruned_row_groups
                .add_pruned(pruned_row_groups);
        }

        PagePruningResult::new(
            access_plan,
            total_pages_skipped_by_fully_matched,
            limit_pruned_rows,
        )
    }

    /// Returns the number of filters in the [`PagePruningAccessPlanFilter`]
    pub fn filter_number(&self) -> usize {
        match &self.predicates {
            PagePredicates::Unbound(predicates) => predicates.len(),
            PagePredicates::Bound(predicates) => predicates.len(),
        }
    }

    /// Returns the index of the leaf column that each page pruning predicate
    /// reads in the file with these schemas. A predicate without a leaf
    /// column in the file has no entry.
    pub(crate) fn leaf_indexes(
        &self,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
    ) -> Vec<usize> {
        let (predicates, _) = self.predicates.bound(arrow_schema, parquet_schema);
        predicates
            .iter()
            .filter_map(|predicate| Some(single_target(predicate)?.leaf()))
            .collect()
    }
}

/// Splits `expr` into the conjuncts that page pruning can use, and builds a
/// predicate for each one.
///
/// Also returns whether page pruning can use every conjunct. Ordinary pruning
/// can use any supported conjunct. Fully matched ranges require every
/// original conjunct to be supported.
fn build_page_predicates<R>(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
    resolver: &R,
    max_in_list_size: usize,
) -> (Vec<PruningPredicate<R::Target>>, bool)
where
    R: StatisticsResolver,
    R::Target: PartialEq,
{
    let mut predicates = vec![];
    let mut all_predicates_supported = true;

    for predicate in split_conjunction(expr) {
        let pp = match PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(schema))
            .with_resolver(resolver)
            .with_max_in_list_size(max_in_list_size)
            .try_build(Arc::clone(predicate))
        {
            Ok(pp) => pp,
            Err(e) => {
                debug!("Ignoring error creating page pruning predicate: {e}");
                all_predicates_supported = false;
                continue;
            }
        };

        if pp.always_true() {
            debug!("Ignoring always true page pruning predicate: {predicate}");
            all_predicates_supported = false;
            continue;
        }

        if single_target(&pp).is_none() {
            debug!("Ignoring multi-column page pruning predicate: {predicate}");
            all_predicates_supported = false;
            continue;
        }

        predicates.push(pp);
    }

    (predicates, all_predicates_supported)
}

/// Returns the inverse of each predicate, see
/// [`PruningPredicateBuilder::try_build_inverse`]. Returns `None` if page
/// pruning cannot use the inverse of every predicate.
fn inverted_predicates(
    predicates: &[ParquetPruningPredicate],
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
) -> Option<Vec<ParquetPruningPredicate>> {
    predicates
        .iter()
        .map(|predicate| {
            let inverted =
                build_inverted_predicate(predicate, arrow_schema, parquet_schema)?;
            single_target(&inverted).is_some().then_some(inverted)
        })
        .collect()
}

/// Returns the target of every statistic that `predicate` reads. Returns
/// `None` if the predicate reads the statistics of several targets, or of
/// none.
///
/// The pages of each leaf column have their own row boundaries. So page
/// pruning can evaluate a predicate only on the pages of one leaf column.
fn single_target<T: PartialEq>(predicate: &PruningPredicate<T>) -> Option<&T> {
    let mut targets = predicate.required_columns().targets();
    let first = targets.next()?;
    targets.all(|target| target == first).then_some(first)
}

fn update_selection(
    current_selection: Option<RowSelection>,
    row_selection: RowSelection,
) -> Option<RowSelection> {
    match current_selection {
        None => Some(row_selection),
        Some(current_selection) => Some(current_selection.intersection(&row_selection)),
    }
}

fn complement_selection(selection: RowSelection) -> RowSelection {
    let selectors: Vec<RowSelector> = selection.into();
    selectors
        .into_iter()
        .map(|selector| {
            if selector.skip {
                RowSelector::select(selector.row_count)
            } else {
                RowSelector::skip(selector.row_count)
            }
        })
        .collect()
}

/// Build a plan containing only ranges known to satisfy the predicate, if
/// those ranges contain enough rows to satisfy `limit`.
fn limit_pruned_plan(
    access_plan: &ParquetAccessPlan,
    fully_matched_page_selections: &[Option<RowSelection>],
    limit: usize,
    groups: &[RowGroupMetaData],
) -> Option<(ParquetAccessPlan, usize, usize)> {
    let original_rows = selected_row_count(access_plan, groups);
    let original_row_groups = access_plan.row_group_indexes().len();
    let mut candidate_plan = ParquetAccessPlan::new_none(access_plan.len());
    if limit == 0 {
        return Some((candidate_plan, original_rows, original_row_groups));
    }

    let mut candidate_rows = 0;

    for row_group_index in access_plan.row_group_indexes() {
        let access = if access_plan.is_fully_matched(row_group_index) {
            access_plan.inner()[row_group_index].clone()
        } else {
            let Some(selection) = fully_matched_page_selections[row_group_index].as_ref()
            else {
                continue;
            };
            match &access_plan.inner()[row_group_index] {
                RowGroupAccess::Skip => continue,
                RowGroupAccess::Scan => RowGroupAccess::Selection(selection.clone()),
                RowGroupAccess::Selection(existing) => {
                    RowGroupAccess::Selection(existing.intersection(selection))
                }
            }
        };

        let rows = selected_rows_in_access(&access, &groups[row_group_index]);
        if rows == 0 {
            continue;
        }

        candidate_plan.set(row_group_index, access);
        if access_plan.is_fully_matched(row_group_index) {
            candidate_plan.mark_fully_matched(row_group_index);
        }
        candidate_rows += rows;

        if candidate_rows >= limit {
            let pruned_rows = original_rows.saturating_sub(candidate_rows);
            let pruned_row_groups = original_row_groups
                .saturating_sub(candidate_plan.row_group_indexes().len());
            return Some((candidate_plan, pruned_rows, pruned_row_groups));
        }
    }

    None
}

fn selected_row_count(
    access_plan: &ParquetAccessPlan,
    groups: &[RowGroupMetaData],
) -> usize {
    access_plan
        .inner()
        .iter()
        .zip(groups)
        .map(|(access, group)| selected_rows_in_access(access, group))
        .sum()
}

fn selected_rows_in_access(access: &RowGroupAccess, group: &RowGroupMetaData) -> usize {
    match access {
        RowGroupAccess::Skip => 0,
        RowGroupAccess::Scan => group.num_rows() as usize,
        RowGroupAccess::Selection(selection) => selection.row_count(),
    }
}

/// The rows and pages that one pass of page pruning counts.
#[derive(Debug, Default)]
struct PagePruningCounts {
    /// Rows that should be skipped
    rows_pruned: usize,
    /// Rows that should not be skipped
    rows_matched: usize,
    /// Pages that should be skipped
    pages_pruned: usize,
    /// Pages that should not be skipped
    pages_matched: usize,
}

impl PagePruningCounts {
    fn add_to(&self, file_metrics: &ParquetFileMetrics) {
        let rows = &file_metrics.page_index_rows_pruned;
        rows.add_pruned(self.rows_pruned);
        rows.add_matched(self.rows_matched);
        let pages = &file_metrics.page_index_pages_pruned;
        pages.add_pruned(self.pages_pruned);
        pages.add_matched(self.pages_matched);
    }
}

/// One pass of page pruning over the row groups of one file.
///
/// It holds the file that the pass reads and the counts that the pass
/// reports.
struct PagePruner<'a> {
    parquet_schema: &'a SchemaDescriptor,
    parquet_metadata: &'a ParquetMetaData,
    file_metrics: &'a ParquetFileMetrics,
    counts: PagePruningCounts,
    /// The pages of the current row group that every predicate matches.
    /// The pruner reuses the allocation across row groups.
    matched_pages_in_group: HashSet<usize>,
    /// The pages of the current row group that one predicate matches.
    /// The pruner reuses the allocation across row groups.
    matched_pages_indexes: HashSet<usize>,
}

impl<'a> PagePruner<'a> {
    fn new(
        parquet_schema: &'a SchemaDescriptor,
        parquet_metadata: &'a ParquetMetaData,
        file_metrics: &'a ParquetFileMetrics,
    ) -> Self {
        Self {
            parquet_schema,
            parquet_metadata,
            file_metrics,
            counts: PagePruningCounts::default(),
            matched_pages_in_group: HashSet::new(),
            matched_pages_indexes: HashSet::new(),
        }
    }

    /// Returns true if the file has the column index and the offset index of
    /// every column. Page pruning needs both.
    fn has_complete_page_index(&self) -> bool {
        let page_index = self.parquet_metadata.page_index();
        let complete = page_index.is_some_and(|page_index| page_index.is_complete());
        if !complete {
            debug!(
                "Can not prune pages due to lack of indexes. Have offset: {}, column index: {}",
                page_index.is_some_and(|page_index| page_index.has_offset_indexes()),
                page_index.is_some_and(|page_index| page_index.has_column_indexes())
            );
        }
        complete
    }

    /// Returns the number of pages of the first column of the row group.
    /// Page pruning reports this number as the pages of the row group.
    fn page_count(&self, row_group_index: usize) -> usize {
        self.parquet_metadata
            .page_index()
            .and_then(|page_index| page_index.offset_index(row_group_index, 0))
            .map_or(0, |offset_index| offset_index.page_locations().len())
    }

    /// Applies each predicate to the pages of one row group, and counts the
    /// pages that every predicate matches.
    ///
    /// Returns the rows that every predicate can match. Returns `None` if no
    /// predicate can prune the row group.
    fn prune_row_group(
        &mut self,
        row_group_index: usize,
        predicates: &[ParquetPruningPredicate],
    ) -> Option<RowSelection> {
        // The selection for this particular row group
        let mut overall_selection = None;

        let total_pages_in_group = self.page_count(row_group_index);
        // stores the indexes of the matched pages
        self.matched_pages_in_group.clear();
        self.matched_pages_in_group.extend(0..total_pages_in_group);

        for predicate in predicates {
            let selection = self.prune_pages_for_predicate(row_group_index, predicate);

            let Some((selection, pages)) = selection else {
                trace!("No pages pruned in prune_pages_in_one_row_group");
                continue;
            };

            debug!(
                "Use filter and page index to create RowSelection {:?} from predicate: {:?}",
                selection,
                predicate.predicate_expr(),
            );

            self.matched_pages_indexes.clear();
            self.matched_pages_indexes
                .extend(pages.into_iter().enumerate().filter(|x| x.1).map(|x| x.0));
            let matched_pages_indexes = &self.matched_pages_indexes;
            self.matched_pages_in_group
                .retain(|x| matched_pages_indexes.contains(x));

            overall_selection = update_selection(overall_selection, selection);

            // if the overall selection has ruled out all rows, no need to
            // continue with the other predicates
            let selects_any = overall_selection
                .as_ref()
                .map(|selection| selection.selects_any())
                .unwrap_or(true);

            if !selects_any {
                break;
            }
        }

        let pages_matched = self.matched_pages_in_group.len();
        self.counts.pages_matched += pages_matched;
        self.counts.pages_pruned += total_pages_in_group - pages_matched;

        overall_selection
    }

    /// Records the result of [`Self::prune_row_group`] in the access plan, and
    /// counts the rows that the selection skips and selects.
    fn apply_selection(
        &mut self,
        access_plan: &mut ParquetAccessPlan,
        row_group_index: usize,
        selection: Option<RowSelection>,
    ) {
        let rows_in_group =
            self.parquet_metadata.row_group(row_group_index).num_rows() as usize;
        let Some(selection) = selection else {
            self.counts.rows_matched += rows_in_group;
            return;
        };

        let rows_selected = selection.row_count();
        if rows_selected > 0 {
            let rows_skipped = selection.skipped_row_count();
            trace!(
                "Overall selection from predicate skipped {rows_skipped}, selected {rows_selected}: {selection:?}"
            );
            self.counts.rows_pruned += rows_skipped;
            self.counts.rows_matched += rows_selected;
            access_plan.scan_selection(row_group_index, selection)
        } else {
            // Selection skips all rows, so skip the entire row group
            access_plan.skip(row_group_index);
            self.counts.rows_pruned += rows_in_group;
            trace!(
                "Overall selection from predicate is empty, \
                skipping all {rows_in_group} rows in row group {row_group_index}"
            );
        }
    }

    /// Returns the rows of one row group that pass every predicate for
    /// certain. `inverted_predicates` holds the inverse of each predicate.
    ///
    /// Returns `None` if a page index cannot evaluate one of the inverses.
    fn fully_matched_selection(
        &self,
        row_group_index: usize,
        inverted_predicates: &[ParquetPruningPredicate],
    ) -> Option<RowSelection> {
        let mut fully_matched_selection = None;

        for predicate in inverted_predicates {
            let (selection, _) =
                self.prune_pages_for_predicate(row_group_index, predicate)?;

            fully_matched_selection = update_selection(
                fully_matched_selection,
                complement_selection(selection),
            );

            // An empty intersection cannot gain rows from later conjuncts.
            if !fully_matched_selection
                .as_ref()
                .is_some_and(|selection| selection.selects_any())
            {
                break;
            }
        }

        fully_matched_selection
    }

    /// Applies one predicate to the pages of the column that it reads, see
    /// [`prune_pages_in_one_row_group`].
    fn prune_pages_for_predicate(
        &self,
        row_group_index: usize,
        predicate: &ParquetPruningPredicate,
    ) -> Option<(RowSelection, Vec<bool>)> {
        #[cfg(test)]
        tests::PAGE_PREDICATE_CALLS.set(tests::PAGE_PREDICATE_CALLS.get() + 1);

        let target = single_target(predicate)?;
        let Some(converter) = target.statistics_converter(self.parquet_schema) else {
            debug!("Could not create statistics converter for {target:?}");
            return None;
        };

        prune_pages_in_one_row_group(
            row_group_index,
            predicate,
            target,
            converter,
            self.parquet_metadata,
            self.file_metrics,
        )
    }
}

/// Returns a [`RowSelection`] for the rows in this row group to scan, in addition to a vec of
/// booleans that state if each page was matched (true) or not (false).
///
/// This Row Selection is formed from the page index and the predicate skips row
/// ranges that can be ruled out based on the predicate.
///
/// Returns `None` if there is an error evaluating the predicate or the required
/// page information is not present.
fn prune_pages_in_one_row_group(
    row_group_index: usize,
    pruning_predicate: &ParquetPruningPredicate,
    target: &ParquetStatisticsTarget,
    converter: StatisticsConverter<'_>,
    parquet_metadata: &ParquetMetaData,
    metrics: &ParquetFileMetrics,
) -> Option<(RowSelection, Vec<bool>)> {
    let pruning_stats = PagesPruningStatistics::try_new(
        row_group_index,
        converter,
        target,
        parquet_metadata,
    )?;

    // Each element in values is a boolean indicating whether the page may have
    // values that match the predicate (true) or could not possibly have values
    // that match the predicate (false).
    let values = match pruning_predicate.prune(&pruning_stats) {
        Ok(values) => values,
        Err(e) => {
            debug!("Error evaluating page index predicate values {e}");
            metrics.predicate_evaluation_errors.add(1);
            return None;
        }
    };

    // Convert the information of which pages to skip into a RowSelection
    // that describes the ranges of rows to skip.
    let Some(page_row_counts) = pruning_stats.page_row_counts() else {
        debug!(
            "Can not determine page row counts for row group {row_group_index}, skipping"
        );
        metrics.predicate_evaluation_errors.add(1);
        return None;
    };

    let mut vec = Vec::with_capacity(values.len());
    assert_eq!(page_row_counts.len(), values.len());
    let mut sum_row = *page_row_counts.first().unwrap();
    let mut selected = *values.first().unwrap();
    trace!("Pruned to {values:?} using {pruning_stats:?}");
    for (i, &f) in values.iter().enumerate().skip(1) {
        if f == selected {
            sum_row += *page_row_counts.get(i).unwrap();
        } else {
            let selector = if selected {
                RowSelector::select(sum_row)
            } else {
                RowSelector::skip(sum_row)
            };
            vec.push(selector);
            sum_row = *page_row_counts.get(i).unwrap();
            selected = f;
        }
    }

    let selector = if selected {
        RowSelector::select(sum_row)
    } else {
        RowSelector::skip(sum_row)
    };
    vec.push(selector);

    Some((RowSelection::from(vec), values))
}

/// Implement [`PruningStatisticsSource`] for one leaf column's [`PageIndexProvider`]
#[derive(Debug)]
struct PagesPruningStatistics<'a> {
    row_group_index: usize,
    row_group_metadatas: &'a [RowGroupMetaData],
    converter: StatisticsConverter<'a>,
    page_index: &'a dyn PageIndexProvider,
    page_offsets: &'a Vec<PageLocation>,
    trusted_min_max: bool,
    /// The target of the leaf column whose pages these statistics describe.
    /// The pages of another leaf column have other row boundaries, so these
    /// statistics answer for this target only.
    target: &'a ParquetStatisticsTarget,
}

impl<'a> PagesPruningStatistics<'a> {
    /// Creates a new [`PagesPruningStatistics`] for a column in a row group, if
    /// possible.
    ///
    /// Returns None if the `parquet_metadata` does not have sufficient
    /// information to create the statistics.
    fn try_new(
        row_group_index: usize,
        converter: StatisticsConverter<'a>,
        target: &'a ParquetStatisticsTarget,
        parquet_metadata: &'a ParquetMetaData,
    ) -> Option<Self> {
        let Some(parquet_column_index) = converter.parquet_column_index() else {
            trace!(
                "Column {:?} not in parquet file, skipping",
                converter.arrow_field()
            );
            return None;
        };

        let page_index: &dyn PageIndexProvider = parquet_metadata.page_index()?.as_ref();
        if !page_index.is_complete() {
            return None;
        }
        let row_group_metadatas = parquet_metadata.row_groups();

        let Some(offset_index_metadata) =
            page_index.offset_index(row_group_index, parquet_column_index)
        else {
            trace!(
                "No page offsets for column {:?} in row group {row_group_index}, skipping",
                converter.arrow_field()
            );
            return None;
        };
        let page_offsets = offset_index_metadata.page_locations();
        let file_metadata = parquet_metadata.file_metadata();
        let trusted_min_max = !has_untrusted_min_max_order(
            file_metadata.schema_descr(),
            file_metadata.column_orders().map(Vec::as_slice),
            parquet_column_index,
        );

        Some(Self {
            row_group_index,
            row_group_metadatas,
            converter,
            page_index,
            page_offsets,
            trusted_min_max,
            target,
        })
    }

    /// return the row counts in each data page, if possible.
    fn page_row_counts(&self) -> Option<Vec<usize>> {
        let row_group_metadata = self
            .row_group_metadatas
            .get(self.row_group_index)
            // fail fast/panic if row_group_index is out of bounds
            .unwrap();

        let num_rows_in_row_group = row_group_metadata.num_rows() as usize;

        let page_offsets = self.page_offsets;
        let mut vec = Vec::with_capacity(page_offsets.len());
        page_offsets.windows(2).for_each(|x| {
            let start = x[0].first_row_index as usize;
            let end = x[1].first_row_index as usize;
            vec.push(end - start);
        });
        vec.push(num_rows_in_row_group - page_offsets.last()?.first_row_index as usize);
        Some(vec)
    }
}
impl PruningStatisticsSource<ParquetStatisticsTarget> for PagesPruningStatistics<'_> {
    fn min_values(&self, target: &ParquetStatisticsTarget) -> Option<ArrayRef> {
        if !self.trusted_min_max || target != self.target {
            return None;
        }
        match self
            .converter
            .data_page_mins(self.page_index, [&self.row_group_index])
        {
            Ok(min_values) => Some(min_values),
            Err(e) => {
                debug!("Error evaluating data page min values {e}");
                None
            }
        }
    }

    fn max_values(&self, target: &ParquetStatisticsTarget) -> Option<ArrayRef> {
        if !self.trusted_min_max || target != self.target {
            return None;
        }
        match self
            .converter
            .data_page_maxes(self.page_index, [&self.row_group_index])
        {
            Ok(min_values) => Some(min_values),
            Err(e) => {
                debug!("Error evaluating data page max values {e}");
                None
            }
        }
    }

    fn num_containers(&self) -> usize {
        self.page_offsets.len()
    }

    fn null_counts(&self, target: &ParquetStatisticsTarget) -> Option<ArrayRef> {
        if target != self.target {
            return None;
        }
        match self
            .converter
            .data_page_null_counts(self.page_index, [&self.row_group_index])
        {
            Ok(null_counts) => Some(Arc::new(null_counts)),
            Err(e) => {
                debug!("Error evaluating data page null counts {e}");
                None
            }
        }
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        match self.converter.data_page_row_counts(
            self.page_index,
            self.row_group_metadatas,
            [&self.row_group_index],
        ) {
            Ok(row_counts) => row_counts.map(|a| Arc::new(a) as ArrayRef),
            Err(e) => {
                debug!("Error evaluating data page row counts {e}");
                None
            }
        }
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
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field};
    use arrow::record_batch::RecordBatch;
    use bytes::Bytes;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{
        ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
    };
    use parquet::basic::Type as PhysicalType;
    use parquet::file::metadata::{ColumnChunkMetaData, PageIndexPolicy};
    use parquet::file::properties::WriterProperties;
    use parquet::schema::types::{SchemaDescriptor, Type as SchemaType};

    thread_local! {
        pub(super) static PAGE_PREDICATE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn inverse_pruning_short_circuits() {
        // Each row group has three two-row pages. Only the middle page can
        // prove a > 5; mixed pages must still be scanned by ordinary pruning.
        for (middle, limit, selected, fully_matched, expected_calls, expected_rows) in [
            ([0, 10], Some(2), 6, false, 9, 18), // Empty inverse: skip the second conjunct.
            ([10, 10], Some(2), 6, false, 8, 2), // First group covers LIMIT.
            ([10, 10], Some(3), 6, false, 10, 4), // Two groups cover LIMIT.
            ([10, 10], Some(7), 6, false, 12, 18), // Insufficient proof: retain the plan.
            ([10, 10], None, 6, false, 6, 18),   // Ordinary pruning only.
            ([10, 10], Some(0), 6, false, 6, 0),
            ([10, 10], Some(2), 3, false, 10, 3), // Only one guaranteed row in RG0.
            ([10, 10], Some(2), 1, true, 6, 3), // Fully matched RG0 contributes one row.
        ] {
            let schema =
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
            let props = WriterProperties::builder()
                .set_data_page_row_count_limit(2)
                .set_write_batch_size(2)
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props))
                    .unwrap();
            for row_group in 0..3 {
                let values = if fully_matched && row_group == 0 {
                    vec![10; 6]
                } else {
                    vec![0, 10, middle[0], middle[1], 0, 10]
                };
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(values))],
                )
                .unwrap();
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            }
            let options = ArrowReaderOptions::new()
                .with_page_index_policy(PageIndexPolicy::Required);
            let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(
                Bytes::from(writer.into_inner().unwrap()),
                options,
            )
            .unwrap();
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
            let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::clone(&column),
                    Operator::Gt,
                    lit(5i32),
                )),
                Operator::And,
                Arc::new(BinaryExpr::new(column, Operator::Lt, lit(20i32))),
            ));
            // A filter bound to the file when it is built, and a filter bound
            // each time it prunes. They prune the same pages.
            let leaves = PagePruningAccessPlanFilter::new_with_parquet_schema(
                &expr,
                &schema,
                reader.parquet_schema(),
            );
            #[expect(deprecated)]
            let columns = PagePruningAccessPlanFilter::new(&expr, Arc::clone(&schema));
            for filter in [leaves, columns] {
                let mut plan = ParquetAccessPlan::new_all(3);
                plan.scan_selection(
                    0,
                    vec![
                        RowSelector::select(selected),
                        RowSelector::skip(6 - selected),
                    ]
                    .into(),
                );
                if fully_matched {
                    plan.mark_fully_matched(0);
                }
                let metrics =
                    ParquetFileMetrics::new(0, "test", &ExecutionPlanMetricsSet::new());
                PAGE_PREDICATE_CALLS.set(0);
                let result = filter.prune_plan_with_page_index_and_metrics(
                    plan,
                    &schema,
                    reader.parquet_schema(),
                    reader.metadata(),
                    &metrics,
                    limit,
                );
                assert_eq!(
                    PAGE_PREDICATE_CALLS.get(),
                    expected_calls,
                    "middle={middle:?}, limit={limit:?}, selected={selected}, fully_matched={fully_matched}"
                );
                assert_eq!(
                    selected_row_count(
                        &result.access_plan,
                        reader.metadata().row_groups()
                    ),
                    expected_rows
                );
            }
        }
    }

    #[test]
    fn limit_plan_preserves_existing_selections() {
        let groups = vec![row_group_metadata(6), row_group_metadata(6)];
        let mut access_plan = ParquetAccessPlan::new(vec![
            RowGroupAccess::Selection(
                vec![
                    RowSelector::skip(2),
                    RowSelector::select(1),
                    RowSelector::skip(3),
                ]
                .into(),
            ),
            RowGroupAccess::Selection(
                vec![
                    RowSelector::select(2),
                    RowSelector::skip(1),
                    RowSelector::select(3),
                ]
                .into(),
            ),
        ]);
        access_plan.mark_fully_matched(0);

        let fully_matched_pages = vec![
            None,
            Some(
                vec![
                    RowSelector::skip(1),
                    RowSelector::select(4),
                    RowSelector::skip(1),
                ]
                .into(),
            ),
        ];

        // One selected row from the fully matched row group plus three rows
        // from the fully matched page satisfy the limit.
        let (plan, pruned_rows, _) =
            limit_pruned_plan(&access_plan, &fully_matched_pages, 4, &groups).unwrap();
        assert_eq!(selected_row_count(&plan, &groups), 4);
        assert_eq!(pruned_rows, 2);
        assert!(plan.is_fully_matched(0));
        assert_eq!(plan.inner()[0], access_plan.inner()[0]);
        assert_eq!(
            plan.inner()[1],
            RowGroupAccess::Selection(
                vec![
                    RowSelector::skip(1),
                    RowSelector::select(1),
                    RowSelector::skip(1),
                    RowSelector::select(2),
                    RowSelector::skip(1),
                ]
                .into()
            )
        );

        // The same candidates are insufficient for a larger limit.
        assert!(
            limit_pruned_plan(&access_plan, &fully_matched_pages, 5, &groups).is_none()
        );
    }

    fn row_group_metadata(num_rows: i64) -> RowGroupMetaData {
        let field = SchemaType::primitive_type_builder("a", PhysicalType::INT32)
            .build()
            .unwrap();
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            SchemaType::group_type_builder("schema")
                .with_fields(vec![Arc::new(field)])
                .build()
                .unwrap(),
        )));
        let column = ColumnChunkMetaData::builder(schema.column(0))
            .set_num_values(num_rows)
            .build()
            .unwrap();

        RowGroupMetaData::builder(schema)
            .set_num_rows(num_rows)
            .set_column_metadata(vec![column])
            .build()
            .unwrap()
    }

    #[test]
    fn single_target_requires_one_target() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let cmp = |name: &str, idx, op| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new(name, idx)),
                op,
                lit(1),
            ))
        };
        let one: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            cmp("a", 0, Operator::Gt),
            Operator::And,
            cmp("a", 0, Operator::Lt),
        ));
        let pp = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(&schema))
            .try_build(one)
            .unwrap();
        assert_eq!(
            single_target(&pp),
            Some(&datafusion_common::Column::from_name("a"))
        );

        let two: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            cmp("a", 0, Operator::Gt),
            Operator::And,
            cmp("b", 1, Operator::Lt),
        ));
        let pp = PruningPredicateBuilder::new()
            .with_file_schema(schema)
            .try_build(two)
            .unwrap();
        assert_eq!(single_target(&pp), None);
    }
}
