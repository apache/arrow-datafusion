// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Preserve profitable file-native dictionary encodings through supported operators.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{JoinType, PhysicalFileStatistics, Result, Statistics};
use datafusion_datasource::file::try_rewrite_dictionary_filter_predicate;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, InListExpr, Literal,
};
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, aggregate_expressions,
};
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::joins::HashJoinExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::statistics::StatisticsArgs;
use datafusion_physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions,
};

use crate::PhysicalOptimizerRule;
use crate::optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};

// Every Utf8View row hashes a 16-byte view, even when its value is inline and
// much shorter. Dictionary grouping hashes each distinct value and then uses
// the 4-byte keys, so cost short strings by their view slot rather than only
// their logical payload width.
const UTF8_VIEW_SLOT_BYTES: usize = size_of::<u128>();
// Require the decoded values to be substantially larger than the uncompressed
// Parquet dictionary representation.
const MIN_VALUE_BYTES_PER_PARQUET_BYTE: usize = 4;
// Filtering needs a larger storage win than grouping because it does not also
// replace repeated hash-table keys. The TPC-H column sweep found no filter win
// below this ratio, while both Q19 candidates clear it comfortably.
const MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE: usize = 8;
// Avoid changing representation when too little string data reaches the
// aggregate for cheaper key hashing to repay the scan and output conversions.
const MIN_AGGREGATE_VALUE_BYTES: usize = 8 * 1024 * 1024;
// The canonical dictionary aggregation benchmark wins at 10M rows / 1K
// distinct values for strings at least 16 bytes wide, but loses by 10K
// distinct values. Keep the NDV signal independent from the byte/work gate so
// this conservative boundary can be calibrated by end-to-end benchmarks.
const MIN_AGGREGATION_ROWS_PER_DISTINCT_VALUE: usize = 10_000;
// For filter-only rewrites, credit only the logical value bytes beyond a
// 4-byte dictionary key, capped by a 16-byte Utf8View slot. This conservative
// work proxy avoids changing representation for short inline strings whose
// direct comparisons are already cheap.
const MIN_FILTER_VALUE_WORK_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
enum DictionaryUse {
    Aggregate,
    Filter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterCandidateUse {
    Unreferenced,
    Supported,
    Unsupported,
}

impl FilterCandidateUse {
    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unsupported, _) | (_, Self::Unsupported) => Self::Unsupported,
            (Self::Supported, _) | (_, Self::Supported) => Self::Supported,
            (Self::Unreferenced, Self::Unreferenced) => Self::Unreferenced,
        }
    }
}

impl DictionaryUse {
    fn min_value_bytes_per_parquet_byte(self) -> usize {
        match self {
            Self::Aggregate => MIN_VALUE_BYTES_PER_PARQUET_BYTE,
            Self::Filter => MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
        }
    }

    fn min_work_bytes(self) -> usize {
        match self {
            Self::Aggregate => MIN_AGGREGATE_VALUE_BYTES,
            Self::Filter => MIN_FILTER_VALUE_WORK_BYTES,
        }
    }

    fn work_bytes_per_row(self, value_bytes_per_row: usize) -> usize {
        match self {
            Self::Aggregate => value_bytes_per_row.max(UTF8_VIEW_SLOT_BYTES),
            Self::Filter => value_bytes_per_row
                .min(UTF8_VIEW_SLOT_BYTES)
                .saturating_sub(size_of::<i32>()),
        }
    }
}

/// Rewrites eligible string columns to use dictionaries emitted natively by
/// their file source when grouping or filter-only use can profit from them.
#[derive(Debug, Default)]
pub struct DictionaryPreservation {
    phase: DictionaryPhase,
}

#[derive(Debug, Default)]
enum DictionaryPhase {
    #[default]
    Aggregation,
    Filter,
}

#[derive(Debug, Clone)]
struct GroupColumn {
    group_index: usize,
    aggregate_input_index: usize,
    scan: Arc<dyn ExecutionPlan>,
    table_index: usize,
    scan_path: Vec<usize>,
    /// Whether the scan-to-aggregate path contains a `FilterExec`.
    has_filter_exec: bool,
    /// Whether the scan-to-aggregate path contains a `HashJoinExec`.
    has_join_exec: bool,
}

#[derive(Debug, Clone)]
struct ScanTarget {
    scan: Arc<dyn ExecutionPlan>,
    table_index: usize,
    scan_path: Vec<usize>,
    /// Whether the traced path contains a `FilterExec`.
    has_filter_exec: bool,
    /// Whether the traced path contains a `HashJoinExec`.
    has_join_exec: bool,
}

impl ScanTarget {
    fn prepend_child(mut self, child_index: usize) -> Self {
        self.scan_path.insert(0, child_index);
        self
    }
}

#[derive(Debug)]
struct ScanRewrite {
    scan_path: Vec<usize>,
    table_indices: Vec<usize>,
}

impl DictionaryPreservation {
    /// Create the grouped-aggregation pass of [`DictionaryPreservation`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the filter pass that runs after projection pushdown has made
    /// filter-only columns explicit.
    pub fn new_filter_pass() -> Self {
        Self {
            phase: DictionaryPhase::Filter,
        }
    }

    fn try_rewrite_plan_node(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        match self.phase {
            DictionaryPhase::Aggregation => Self::try_rewrite_aggregate(plan, context),
            DictionaryPhase::Filter => Self::try_rewrite_filter(plan, context),
        }
    }

    pub(crate) fn try_rewrite_aggregate(
        plan: &Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(final_agg) = plan.downcast_ref::<AggregateExec>() else {
            return Ok(None);
        };

        match final_agg.mode() {
            AggregateMode::Single | AggregateMode::SinglePartitioned => {
                Self::rewrite_aggregate_chain(final_agg, None, context)
            }
            AggregateMode::Final | AggregateMode::FinalPartitioned => {
                let Some(partial_agg) = final_agg.input().downcast_ref::<AggregateExec>()
                else {
                    return Ok(None);
                };
                if partial_agg.mode() != &AggregateMode::Partial {
                    return Ok(None);
                }
                Self::rewrite_aggregate_chain(final_agg, Some(partial_agg), context)
            }
            AggregateMode::Partial | AggregateMode::PartialReduce => Ok(None),
        }
    }

    pub(crate) fn try_rewrite_filter(
        plan: &Arc<dyn ExecutionPlan>,
        _context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(filter) = plan.downcast_ref::<FilterExec>() else {
            return Ok(None);
        };
        let Some(projection) = filter.projection() else {
            return Ok(None);
        };
        if filter.fetch().is_some() {
            return Ok(None);
        }

        let Some(scan) = filter.input().downcast_ref::<DataSourceExec>() else {
            return Ok(None);
        };
        let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(None);
        };
        if config.limit.is_some() {
            return Ok(None);
        }
        if Self::first_file_physical_statistics(config).is_none() {
            return Ok(None);
        }
        if config.file_source.exact_filter().is_some() {
            return Ok(None);
        }

        let input_schema = filter.input().schema();
        let source_predicate = config.file_source.filter();
        let projected_input_indices: HashSet<_> = projection.iter().copied().collect();
        // ProjectionPushdown leaves a direct scan input containing only output
        // and predicate columns. Start with its discarded string fields so the
        // cost gates can reject cheap scans without walking a large predicate.
        // The use classifier below removes any conservative extras.
        let candidate_input_indices: Vec<_> = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(input_index, field)| {
                (!projected_input_indices.contains(&input_index)
                    && field.data_type() == &DataType::Utf8View)
                    .then_some(input_index)
            })
            .collect();
        if candidate_input_indices.is_empty() {
            return Ok(None);
        }

        let scan_table_indices =
            Self::scan_table_indices(config, &candidate_input_indices);
        let mut candidates = vec![];
        for (input_index, table_index) in
            candidate_input_indices.into_iter().zip(scan_table_indices)
        {
            let Some(table_index) = table_index else {
                continue;
            };
            // Reject obviously ineligible columns before validating the full scan.
            if !Self::first_file_may_be_profitable(
                config,
                table_index,
                DictionaryUse::Filter,
            ) {
                continue;
            }
            candidates.push((input_index, table_index));
        }
        if candidates.is_empty() {
            return Ok(None);
        }
        let Some(physical_files) = Self::unique_physical_file_statistics(config) else {
            return Ok(None);
        };
        candidates.retain(|(_, table_index)| {
            Self::is_profitable_with_physical_files(
                &physical_files,
                *table_index,
                None,
                DictionaryUse::Filter,
            )
        });
        // Apply the scan-wide work gate before walking a potentially large
        // predicate again for each surviving candidate column.
        let table_indices: Vec<_> = candidates
            .into_iter()
            .filter_map(|(input_index, table_index)| {
                (Self::candidate_filter_use(filter.predicate(), input_index)
                    == FilterCandidateUse::Supported
                    && source_predicate.as_ref().is_none_or(|predicate| {
                        Self::candidate_filter_use(predicate, table_index)
                            != FilterCandidateUse::Unsupported
                    }))
                .then_some(table_index)
            })
            .collect();
        if table_indices.is_empty() {
            return Ok(None);
        }

        let rewrites = [ScanRewrite {
            scan_path: vec![0],
            table_indices,
        }];
        let Some(rewritten) = Self::rewrite_scans(plan, &rewrites, &mut vec![])? else {
            return Ok(None);
        };
        if rewritten.schema() != plan.schema() {
            return Ok(None);
        }
        Ok(Some(rewritten))
    }

    fn scan_table_indices(
        config: &FileScanConfig,
        output_indices: &[usize],
    ) -> Vec<Option<usize>> {
        let Some(projection) = config.file_source.projection() else {
            return output_indices.iter().copied().map(Some).collect();
        };

        let table_indices: Vec<_> = output_indices
            .iter()
            .map(|output_index| {
                projection
                    .as_ref()
                    .get(*output_index)
                    .and_then(|expr| expr.expr.downcast_ref::<Column>())
                    .map(Column::index)
            })
            .collect();
        let requested_table_indices: HashSet<_> =
            table_indices.iter().flatten().copied().collect();
        let mut counts = HashMap::with_capacity(table_indices.len());
        for table_index in projection.iter().filter_map(|expr| {
            expr.expr
                .downcast_ref::<Column>()
                .map(Column::index)
                .filter(|index| requested_table_indices.contains(index))
        }) {
            *counts.entry(table_index).or_insert(0usize) += 1;
        }
        table_indices
            .into_iter()
            .map(|table_index| {
                table_index.filter(|table_index| counts.get(table_index) == Some(&1))
            })
            .collect()
    }

    fn candidate_filter_use(
        expr: &Arc<dyn PhysicalExpr>,
        candidate_index: usize,
    ) -> FilterCandidateUse {
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            return match binary.op() {
                Operator::And | Operator::Or => {
                    Self::candidate_filter_use(binary.left(), candidate_index).combine(
                        Self::candidate_filter_use(binary.right(), candidate_index),
                    )
                }
                Operator::Eq => {
                    let is_candidate = |expr: &Arc<dyn PhysicalExpr>| {
                        expr.downcast_ref::<Column>()
                            .is_some_and(|column| column.index() == candidate_index)
                    };
                    if (is_candidate(binary.left())
                        && binary.right().downcast_ref::<Literal>().is_some())
                        || (is_candidate(binary.right())
                            && binary.left().downcast_ref::<Literal>().is_some())
                    {
                        FilterCandidateUse::Supported
                    } else if Self::expression_references_column(expr, candidate_index) {
                        FilterCandidateUse::Unsupported
                    } else {
                        FilterCandidateUse::Unreferenced
                    }
                }
                _ if Self::expression_references_column(expr, candidate_index) => {
                    FilterCandidateUse::Unsupported
                }
                _ => FilterCandidateUse::Unreferenced,
            };
        }

        if expr.downcast_ref::<InListExpr>().is_some_and(|in_list| {
            !in_list.negated()
                && !in_list.list().is_empty()
                && in_list
                    .expr()
                    .downcast_ref::<Column>()
                    .is_some_and(|column| column.index() == candidate_index)
                && in_list
                    .list()
                    .iter()
                    .all(|expr| expr.downcast_ref::<Literal>().is_some())
        }) {
            FilterCandidateUse::Supported
        } else if Self::expression_references_column(expr, candidate_index) {
            FilterCandidateUse::Unsupported
        } else {
            FilterCandidateUse::Unreferenced
        }
    }

    fn expression_references_column(
        expr: &Arc<dyn PhysicalExpr>,
        column_index: usize,
    ) -> bool {
        expr.exists(|expr| {
            Ok(expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column.index() == column_index))
        })
        .expect("expression column search is infallible")
    }

    fn expression_references_any_column(
        expr: &Arc<dyn PhysicalExpr>,
        column_indices: &HashSet<usize>,
    ) -> bool {
        expr.exists(|expr| {
            Ok(expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column_indices.contains(&column.index())))
        })
        .expect("expression column search is infallible")
    }

    fn rewrite_aggregate_chain(
        final_agg: &AggregateExec,
        partial_agg: Option<&AggregateExec>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let raw_agg = partial_agg.unwrap_or(final_agg);
        if raw_agg.group_expr().is_empty()
            || raw_agg.group_expr().has_grouping_set()
            || !raw_agg.group_expr().null_expr().is_empty()
            || raw_agg.limit_options().is_some()
            || final_agg.limit_options().is_some()
        {
            return Ok(None);
        }

        let group_columns = Self::group_columns(raw_agg)?;
        if group_columns.is_empty() {
            return Ok(None);
        }

        // Reject scans without usable physical evidence before computing
        // aggregate input statistics. Most grouped queries do not have a
        // dictionary candidate, and statistics can require a full plan walk.
        let group_columns: Vec<_> = group_columns
            .into_iter()
            .filter(|column| {
                let scan = column
                    .scan
                    .downcast_ref::<DataSourceExec>()
                    .expect("group column lineage ends at a data source");
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .expect("group column lineage ends at a file scan");
                config.limit.is_none()
                    && Self::first_file_may_be_profitable(
                        config,
                        column.table_index,
                        DictionaryUse::Aggregate,
                    )
                    && config.file_source.exact_filter().is_none()
            })
            .collect();
        if group_columns.is_empty() {
            return Ok(None);
        }

        let mut physical_files_by_scan = HashMap::new();
        let group_columns: Vec<_> = group_columns
            .into_iter()
            .filter(|column| {
                if column.has_join_exec {
                    return true;
                }
                let scan = column
                    .scan
                    .downcast_ref::<DataSourceExec>()
                    .expect("group column lineage ends at a data source");
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .expect("group column lineage ends at a file scan");
                let physical_files = physical_files_by_scan
                    .entry(std::ptr::from_ref(config))
                    .or_insert_with(|| Self::unique_physical_file_statistics(config));
                physical_files.as_deref().is_some_and(|physical_files| {
                    Self::aggregate_candidate_can_meet_cost_with_scan_rows(
                        physical_files,
                        column.table_index,
                    )
                })
            })
            .collect();
        if group_columns.is_empty() {
            return Ok(None);
        }

        // Prove the surviving columns are not evaluated by an intervening
        // filter before computing fallible aggregate-input statistics.
        // The scan-row upper bound above keeps this walk off cheap rejected
        // paths without changing which candidates can be accepted.
        let mut validated_group_columns = Vec::with_capacity(group_columns.len());
        for column in group_columns {
            let Some(target) = Self::trace_group_column(
                raw_agg.input(),
                column.aggregate_input_index,
                true,
            )?
            else {
                continue;
            };
            if target.table_index != column.table_index
                || target.scan_path != column.scan_path
                || target.has_filter_exec != column.has_filter_exec
                || target.has_join_exec != column.has_join_exec
                || !Arc::ptr_eq(&target.scan, &column.scan)
            {
                continue;
            }
            let scan = target
                .scan
                .downcast_ref::<DataSourceExec>()
                .expect("group column lineage ends at a data source");
            let config = scan
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .expect("group column lineage ends at a file scan");
            if config.file_source.filter().is_some_and(|predicate| {
                Self::expression_references_column(&predicate, target.table_index)
            }) {
                continue;
            }
            validated_group_columns.push(column);
        }
        let group_columns = validated_group_columns;
        if group_columns.is_empty() {
            return Ok(None);
        }

        // A dictionary that is cheap at the scan can still be a loss when an
        // intervening join or projection leaves too little work at the
        // aggregate. Cost the representation change where it is consumed.
        let statistics =
            context.compute_statistics(raw_agg.input(), &StatisticsArgs::new())?;
        if !matches!(statistics.num_rows, Precision::Exact(_)) {
            return Ok(None);
        }

        let group_columns: Vec<_> = group_columns
            .into_iter()
            .filter(|column| {
                let scan = column
                    .scan
                    .downcast_ref::<DataSourceExec>()
                    .expect("group column lineage ends at a data source");
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .expect("group column lineage ends at a file scan");
                let has_source_filter = config.file_source.filter().is_some();
                let input_rows = match statistics.num_rows {
                    Precision::Exact(rows)
                        if !has_source_filter || column.has_filter_exec =>
                    {
                        rows
                    }
                    Precision::Exact(_) | Precision::Inexact(_) | Precision::Absent => {
                        return false;
                    }
                };
                let physical_files = physical_files_by_scan
                    .entry(std::ptr::from_ref(config))
                    .or_insert_with(|| Self::unique_physical_file_statistics(config));
                let Some(physical_files) = physical_files.as_deref() else {
                    return false;
                };
                let distinct_count =
                    Self::dictionary_distinct_count_upper_bound_with_physical_files(
                        physical_files,
                        column.table_index,
                    );
                let may_have_null = statistics
                    .column_statistics
                    .get(column.aggregate_input_index)
                    .is_none_or(|column| {
                        !matches!(column.null_count, Precision::Exact(0))
                    });
                distinct_count.is_some_and(|distinct_count| {
                    Self::has_sufficient_aggregation_heaviness(
                        input_rows,
                        distinct_count,
                        may_have_null,
                    )
                }) && Self::is_profitable_with_physical_files(
                    physical_files,
                    column.table_index,
                    Some(input_rows),
                    DictionaryUse::Aggregate,
                )
            })
            .collect();
        if group_columns.is_empty() {
            return Ok(None);
        }

        let encoded_input_indices: HashSet<_> = group_columns
            .iter()
            .map(|column| column.aggregate_input_index)
            .collect();
        let raw_references_candidate =
            Self::aggregate_references_columns(raw_agg, &encoded_input_indices)?;
        if raw_references_candidate {
            return Ok(None);
        }

        if let Some(partial_agg) = partial_agg {
            if final_agg.group_expr().expr().len() != raw_agg.group_expr().expr().len()
                || !final_agg.group_expr().expr().iter().enumerate().all(
                    |(index, (expr, _))| {
                        expr.downcast_ref::<Column>()
                            .is_some_and(|column| column.index() == index)
                    },
                )
            {
                return Ok(None);
            }
            let final_group_indices: HashSet<_> = group_columns
                .iter()
                .map(|column| column.group_index)
                .collect();
            let final_references_candidate =
                Self::aggregate_references_columns(final_agg, &final_group_indices)?;
            if final_references_candidate
                || partial_agg.group_expr().expr().len()
                    != final_agg.group_expr().expr().len()
            {
                return Ok(None);
            }
        }

        let scan_rewrites = Self::scan_rewrites(&group_columns);
        let Some(new_raw_input) =
            Self::rewrite_scans(raw_agg.input(), &scan_rewrites, &mut vec![])?
        else {
            return Ok(None);
        };
        let raw_input_schema = new_raw_input.schema();

        let new_raw_agg = Arc::new(AggregateExec::try_new(
            *raw_agg.mode(),
            raw_agg.group_expr().clone(),
            raw_agg.aggr_expr().to_vec(),
            raw_agg.filter_expr().to_vec(),
            new_raw_input,
            Arc::clone(&raw_input_schema),
        )?);

        let new_final_agg: Arc<dyn ExecutionPlan> = if partial_agg.is_some() {
            Arc::new(AggregateExec::try_new(
                *final_agg.mode(),
                final_agg.group_expr().clone(),
                final_agg.aggr_expr().to_vec(),
                final_agg.filter_expr().to_vec(),
                new_raw_agg,
                raw_input_schema,
            )?)
        } else {
            new_raw_agg
        };

        Self::restore_output_schema(&final_agg.schema(), new_final_agg, &group_columns)
            .map(Some)
    }

    fn group_columns(aggregate: &AggregateExec) -> Result<Vec<GroupColumn>> {
        let input_schema = aggregate.input().schema();
        let mut columns = vec![];
        for (group_index, (expr, _)) in aggregate.group_expr().expr().iter().enumerate() {
            let Some(column) = expr.downcast_ref::<Column>() else {
                // A grouping expression could itself depend on a candidate
                // column and therefore cannot safely retain its old input type.
                return Ok(vec![]);
            };
            if input_schema
                .fields()
                .get(column.index())
                .is_none_or(|field| field.data_type() != &DataType::Utf8View)
            {
                continue;
            }
            if let Some(target) =
                Self::trace_group_column(aggregate.input(), column.index(), false)?
            {
                columns.push(GroupColumn {
                    group_index,
                    aggregate_input_index: column.index(),
                    scan: target.scan,
                    table_index: target.table_index,
                    scan_path: target.scan_path,
                    has_filter_exec: target.has_filter_exec,
                    has_join_exec: target.has_join_exec,
                });
            }
        }
        Ok(columns)
    }

    /// Trace a direct grouping column to one file scan while proving every
    /// intervening operator treats it as payload rather than evaluating it.
    fn trace_group_column(
        plan: &Arc<dyn ExecutionPlan>,
        output_index: usize,
        validate_filter_use: bool,
    ) -> Result<Option<ScanTarget>> {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(None);
            };
            let table_index = match config.file_source.projection() {
                Some(projection) => {
                    // Re-typing below an expression would leave that expression
                    // with the old input type. Ordinary scans have only direct
                    // column projections, so fail closed on any other shape.
                    let mut projected_columns =
                        Vec::with_capacity(projection.as_ref().len());
                    for expr in projection.as_ref() {
                        let Some(column) = expr.expr.downcast_ref::<Column>() else {
                            return Ok(None);
                        };
                        projected_columns.push(column.index());
                    }
                    let Some(&table_index) = projected_columns.get(output_index) else {
                        return Ok(None);
                    };
                    if projected_columns
                        .iter()
                        .filter(|&&index| index == table_index)
                        .count()
                        != 1
                    {
                        return Ok(None);
                    }
                    table_index
                }
                None => output_index,
            };
            return Ok(Some(ScanTarget {
                scan: Arc::clone(plan),
                table_index,
                scan_path: vec![],
                has_filter_exec: false,
                has_join_exec: false,
            }));
        }

        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let Some(target) = projection.expr().get(output_index) else {
                return Ok(None);
            };
            let Some(column) = target.expr.downcast_ref::<Column>() else {
                return Ok(None);
            };
            let input_index = column.index();
            // Projection expressions are normally short. Validate them during
            // the cheap lineage pass so an unsafe candidate cannot trigger a
            // scan-wide physical-statistics walk first.
            if projection.expr().iter().enumerate().any(|(index, expr)| {
                index != output_index
                    && Self::expression_references_column(&expr.expr, input_index)
            }) {
                return Ok(None);
            }
            let target = Self::trace_group_column(
                projection.input(),
                input_index,
                validate_filter_use,
            )?;
            return Ok(target.map(|target| target.prepend_child(0)));
        }

        if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            if filter.fetch().is_some() {
                return Ok(None);
            }
            let input_index = match filter.projection() {
                Some(projection) => {
                    let Some(&input_index) = projection.get(output_index) else {
                        return Ok(None);
                    };
                    if projection
                        .iter()
                        .filter(|&&index| index == input_index)
                        .count()
                        != 1
                    {
                        return Ok(None);
                    }
                    input_index
                }
                None => output_index,
            };
            if validate_filter_use
                && Self::expression_references_column(filter.predicate(), input_index)
            {
                return Ok(None);
            }
            let target = Self::trace_group_column(
                filter.input(),
                input_index,
                validate_filter_use,
            )?;
            return Ok(target.map(|mut target| {
                target.has_filter_exec = true;
                target.prepend_child(0)
            }));
        }

        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            if join.join_type() != &JoinType::Inner
                || join.filter().is_some()
                || join.fetch().is_some()
            {
                return Ok(None);
            }
            let join_output_index = match &join.projection {
                Some(projection) => {
                    let Some(&join_output_index) = projection.get(output_index) else {
                        return Ok(None);
                    };
                    if projection
                        .iter()
                        .filter(|&&index| index == join_output_index)
                        .count()
                        != 1
                    {
                        return Ok(None);
                    }
                    join_output_index
                }
                None => output_index,
            };
            // Inner-join output columns are the left columns followed by the
            // right columns. Other join types are rejected above.
            let left_len = join.left().schema().fields().len();
            let right_len = join.right().schema().fields().len();
            let (input, child_index, input_index, is_join_key) =
                if join_output_index < left_len {
                    (
                        join.left(),
                        0,
                        join_output_index,
                        join.on().iter().any(|(left, _)| {
                            Self::expression_references_column(left, join_output_index)
                        }),
                    )
                } else {
                    let right_index = join_output_index - left_len;
                    if right_index >= right_len {
                        return Ok(None);
                    }
                    (
                        join.right(),
                        1,
                        right_index,
                        join.on().iter().any(|(_, right)| {
                            Self::expression_references_column(right, right_index)
                        }),
                    )
                };
            if is_join_key {
                return Ok(None);
            }
            let target =
                Self::trace_group_column(input, input_index, validate_filter_use)?;
            return Ok(target.map(|mut target| {
                target.has_join_exec = true;
                target.prepend_child(child_index)
            }));
        }

        // Repartitions and every other unrecognized node are rejected until
        // their expression and reconstruction contracts are covered explicitly.
        Ok(None)
    }

    fn scan_rewrites(group_columns: &[GroupColumn]) -> Vec<ScanRewrite> {
        let mut rewrites: Vec<ScanRewrite> = vec![];
        for column in group_columns {
            if let Some(rewrite) = rewrites
                .iter_mut()
                .find(|rewrite| rewrite.scan_path == column.scan_path)
            {
                if !rewrite.table_indices.contains(&column.table_index) {
                    rewrite.table_indices.push(column.table_index);
                }
            } else {
                rewrites.push(ScanRewrite {
                    scan_path: column.scan_path.clone(),
                    table_indices: vec![column.table_index],
                });
            }
        }
        rewrites
    }

    fn rewrite_scans(
        plan: &Arc<dyn ExecutionPlan>,
        rewrites: &[ScanRewrite],
        path: &mut Vec<usize>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(rewrite) = rewrites.iter().find(|rewrite| rewrite.scan_path == *path)
        {
            let scan = plan
                .downcast_ref::<DataSourceExec>()
                .expect("scan rewrite target is a data source");
            let config = scan
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .expect("scan rewrite target is a file scan");
            let Some(file_source) = config
                .file_source
                .try_pushdown_dictionary_encoding(&rewrite.table_indices)?
            else {
                return Ok(None);
            };
            let statistics =
                Self::retype_statistics(config.statistics(), &rewrite.table_indices);
            let file_groups = config
                .file_groups
                .iter()
                .map(|group| {
                    let files = group
                        .iter()
                        .cloned()
                        .map(|mut file| {
                            if let Some(statistics) = &mut file.statistics {
                                let retyped = Self::retype_statistics(
                                    statistics.as_ref().clone(),
                                    &rewrite.table_indices,
                                );
                                *statistics = Arc::new(retyped);
                            }
                            file
                        })
                        .collect();
                    let mut new_group = FileGroup::new(files);
                    if let Some(statistics) = group.file_statistics(None) {
                        new_group =
                            new_group.with_statistics(Arc::new(Self::retype_statistics(
                                statistics.clone(),
                                &rewrite.table_indices,
                            )));
                    }
                    new_group
                })
                .collect();
            let new_config = FileScanConfigBuilder::from(config.clone())
                .with_source(file_source)
                .with_file_groups(file_groups)
                .with_statistics(statistics)
                .build();
            return Ok(Some(DataSourceExec::from_data_source(new_config)));
        }

        let children = plan.children();
        if children.is_empty() {
            return Ok(Some(Arc::clone(plan)));
        }
        let mut changed = false;
        let mut new_children = Vec::with_capacity(children.len());
        for (child_index, child) in children.into_iter().enumerate() {
            path.push(child_index);
            let new_child = if rewrites
                .iter()
                .any(|rewrite| rewrite.scan_path.starts_with(path.as_slice()))
            {
                let Some(new_child) = Self::rewrite_scans(child, rewrites, path)? else {
                    return Ok(None);
                };
                new_child
            } else {
                Arc::clone(child)
            };
            path.pop();
            changed |= !Arc::ptr_eq(&new_child, child);
            new_children.push(new_child);
        }
        if !changed {
            return Ok(Some(Arc::clone(plan)));
        }

        let rewritten = if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            Arc::new(ProjectionExec::try_new_with_schema_metadata(
                projection.expr().iter().cloned(),
                new_children.swap_remove(0),
                projection.schema().as_ref(),
            )?) as Arc<dyn ExecutionPlan>
        } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            let new_input = new_children.swap_remove(0);
            let old_schema = filter.input().schema();
            let new_schema = new_input.schema();
            let changed_column_indices = old_schema
                .fields()
                .iter()
                .zip(new_schema.fields())
                .enumerate()
                .filter_map(|(index, (old, new))| {
                    (old.data_type() != new.data_type()).then_some(index)
                })
                .collect::<Vec<_>>();
            let Some(predicate) = try_rewrite_dictionary_filter_predicate(
                filter.predicate(),
                new_schema.as_ref(),
                &changed_column_indices,
            )?
            else {
                return Ok(None);
            };
            Arc::new(
                FilterExecBuilder::from(filter)
                    .with_input(new_input)
                    .with_predicate(predicate)
                    .build()?,
            ) as Arc<dyn ExecutionPlan>
        } else {
            let result = Arc::clone(plan).replace_children(
                new_children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            );
            match result {
                Ok(rewritten) => rewritten,
                // A prepared hash join intentionally rejects replacing its
                // build child. Treat that and any other unsupported hash-join
                // reconstruction as an inapplicable rewrite, not a query error.
                Err(_) if plan.downcast_ref::<HashJoinExec>().is_some() => {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        };
        Ok(Some(rewritten))
    }

    fn retype_statistics(
        mut statistics: Statistics,
        table_indices: &[usize],
    ) -> Statistics {
        statistics.total_byte_size = Precision::Absent;
        for &index in table_indices {
            let Some(column) = statistics.column_statistics.get_mut(index) else {
                continue;
            };
            column.min_value = column
                .min_value
                .cast_to(&DataType::Utf8)
                .unwrap_or(Precision::Absent);
            column.max_value = column
                .max_value
                .cast_to(&DataType::Utf8)
                .unwrap_or(Precision::Absent);
            column.sum_value = Precision::Absent;
            column.byte_size = Precision::Absent;
        }
        statistics
    }

    fn aggregate_references_columns(
        aggregate: &AggregateExec,
        column_indices: &HashSet<usize>,
    ) -> Result<bool> {
        let references_candidate = |expr: &Arc<dyn PhysicalExpr>| {
            Self::expression_references_any_column(expr, column_indices)
        };
        let aggregate_expressions = aggregate_expressions(
            aggregate.aggr_expr(),
            aggregate.mode(),
            aggregate.group_expr().expr().len(),
        )?;
        Ok(aggregate_expressions
            .iter()
            .flatten()
            .any(references_candidate)
            || aggregate
                .filter_expr()
                .iter()
                .flatten()
                .any(references_candidate))
    }

    /// File scan repartitioning splits one Parquet file into byte ranges and
    /// clones the file-level encoding metadata onto every range. Accept those
    /// ranges only when they form one exact, non-overlapping cover of the full
    /// object. This rejects caller-supplied partial or duplicated scans, whose
    /// row count may not match the file-level cost evidence.
    fn ranges_cover_full_files(config: &FileScanConfig) -> bool {
        let mut files_by_path = HashMap::new();
        for file in config.file_groups.iter().flat_map(|group| group.iter()) {
            let Ok(file_size) = i64::try_from(file.object_meta.size) else {
                return false;
            };
            let (object_meta, ranges) = files_by_path
                .entry(file.object_meta.location.to_string())
                .or_insert_with(|| (file.object_meta.clone(), Vec::new()));
            if object_meta != &file.object_meta {
                return false;
            }
            ranges.push(
                file.range
                    .clone()
                    .unwrap_or(datafusion_datasource::FileRange {
                        start: 0,
                        end: file_size,
                    }),
            );
        }

        files_by_path
            .into_values()
            .all(|(object_meta, mut ranges)| {
                let Ok(file_size) = i64::try_from(object_meta.size) else {
                    return false;
                };
                ranges.sort_unstable();
                let mut next_start = 0;
                for range in ranges {
                    if range.start != next_start
                        || range.end <= range.start
                        || range.end > file_size
                    {
                        return false;
                    }
                    next_start = range.end;
                }
                next_start == file_size
            })
    }

    fn unique_physical_file_statistics(
        config: &FileScanConfig,
    ) -> Option<Vec<Arc<PhysicalFileStatistics>>> {
        if config.expr_adapter_factory.is_some() || !Self::ranges_cover_full_files(config)
        {
            return None;
        }
        let mut files_by_path = HashMap::new();
        for file in config.file_groups.iter().flat_map(|group| group.iter()) {
            if file.arrow_schema.is_some() || file.extensions.len() != 1 {
                return None;
            }
            let physical = file.extensions.get_arc::<PhysicalFileStatistics>()?;
            match files_by_path.entry(file.object_meta.location.clone()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(physical);
                }
                std::collections::hash_map::Entry::Occupied(entry)
                    if !Arc::ptr_eq(entry.get(), &physical)
                        && entry.get().as_ref() != physical.as_ref() =>
                {
                    return None;
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }
        (!files_by_path.is_empty()).then(|| files_by_path.into_values().collect())
    }

    /// Cheap reject-only gate before validating and deduplicating every file
    /// range. Acceptance still requires the full scan-wide checks below.
    fn first_file_physical_statistics(
        config: &FileScanConfig,
    ) -> Option<&PhysicalFileStatistics> {
        let file = config
            .file_groups
            .iter()
            .flat_map(|group| group.iter())
            .next()?;
        if file.arrow_schema.is_some() || file.extensions.len() != 1 {
            return None;
        }
        file.extension::<PhysicalFileStatistics>()
    }

    fn first_file_may_be_profitable(
        config: &FileScanConfig,
        table_index: usize,
        dictionary_use: DictionaryUse,
    ) -> bool {
        let Some(column) = Self::first_file_physical_statistics(config)
            .and_then(|statistics| statistics.column(table_index))
        else {
            return false;
        };
        let Some(value_bytes_per_row) = column.min_row_group_value_bytes_per_row else {
            return false;
        };
        column.dictionary_distinct_count_upper_bound.is_some()
            && column.native_dictionary_value_type == Some(DataType::Utf8)
            && column
                .min_row_group_value_bytes_per_encoded_byte
                .is_some_and(|ratio| {
                    ratio >= dictionary_use.min_value_bytes_per_parquet_byte()
                })
            && dictionary_use.work_bytes_per_row(value_bytes_per_row) > 0
    }

    fn dictionary_distinct_count_upper_bound_with_physical_files(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
    ) -> Option<usize> {
        physical_files.iter().try_fold(0usize, |total, physical| {
            total.checked_add(
                physical
                    .column(table_index)?
                    .dictionary_distinct_count_upper_bound?,
            )
        })
    }

    fn physical_file_rows(
        physical_files: &[Arc<PhysicalFileStatistics>],
    ) -> Option<usize> {
        physical_files.iter().try_fold(0usize, |total, physical| {
            total.checked_add(physical.num_rows?)
        })
    }

    fn aggregate_candidate_can_meet_cost_with_scan_rows(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
    ) -> bool {
        let Some(rows) = Self::physical_file_rows(physical_files) else {
            // This is only a reject-only upper-bound check. Missing or
            // overflowing footer row counts do not prove the exact
            // aggregate-input row count is unprofitable.
            return true;
        };
        let Some(distinct_count) =
            Self::dictionary_distinct_count_upper_bound_with_physical_files(
                physical_files,
                table_index,
            )
        else {
            return false;
        };
        // Without an intervening join, no filter or projection can increase
        // the scan's row count. Use the most favorable null-group assumption
        // as a reject-only upper bound; the exact aggregate-input statistics
        // remain the acceptance gate below.
        let may_have_null = distinct_count == 0;
        Self::has_sufficient_aggregation_heaviness(rows, distinct_count, may_have_null)
            && Self::is_profitable_with_physical_files(
                physical_files,
                table_index,
                Some(rows),
                DictionaryUse::Aggregate,
            )
    }

    fn has_sufficient_aggregation_heaviness(
        rows: usize,
        distinct_count: usize,
        may_have_null: bool,
    ) -> bool {
        if rows == 0 {
            return false;
        }
        // Distinct-count statistics exclude nulls. Account for a possible null
        // group unless statistics prove there are none.
        let groups = distinct_count
            .saturating_add(usize::from(may_have_null))
            .min(rows);
        groups > 0
            && groups
                .checked_mul(MIN_AGGREGATION_ROWS_PER_DISTINCT_VALUE)
                .is_some_and(|minimum_rows| rows >= minimum_rows)
    }

    #[cfg(test)]
    fn is_profitable(
        config: &FileScanConfig,
        table_index: usize,
        input_rows: Option<usize>,
        dictionary_use: DictionaryUse,
    ) -> bool {
        let Some(physical_files) = Self::unique_physical_file_statistics(config) else {
            return false;
        };
        Self::is_profitable_with_physical_files(
            &physical_files,
            table_index,
            input_rows,
            dictionary_use,
        )
    }

    fn is_profitable_with_physical_files(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
        input_rows: Option<usize>,
        dictionary_use: DictionaryUse,
    ) -> bool {
        let input_rows = match dictionary_use {
            DictionaryUse::Aggregate => {
                let Some(input_rows) = input_rows else {
                    return false;
                };
                input_rows
            }
            DictionaryUse::Filter => {
                if input_rows.is_some() {
                    return false;
                }
                // Footer rows provide a stable file-size heuristic for the
                // filter-only path, while hosted benchmarks remain the gate.
                let Some(input_rows) = Self::physical_file_rows(physical_files) else {
                    return false;
                };
                input_rows
            }
        };

        let mut saw_file = false;
        let mut min_value_bytes_per_row = usize::MAX;
        for physical in physical_files {
            saw_file = true;
            let Some(column) = physical.column(table_index) else {
                return false;
            };
            if column.dictionary_distinct_count_upper_bound.is_none() {
                return false;
            }
            let Some(value_bytes_per_row) = column.min_row_group_value_bytes_per_row
            else {
                return false;
            };
            if column.native_dictionary_value_type != Some(DataType::Utf8)
                || column
                    .min_row_group_value_bytes_per_encoded_byte
                    .is_none_or(|ratio| {
                        ratio < dictionary_use.min_value_bytes_per_parquet_byte()
                    })
            {
                return false;
            }
            min_value_bytes_per_row = min_value_bytes_per_row.min(value_bytes_per_row);
        }
        let work_bytes_per_row =
            dictionary_use.work_bytes_per_row(min_value_bytes_per_row);
        saw_file
            && work_bytes_per_row > 0
            && input_rows >= dictionary_use.min_work_bytes().div_ceil(work_bytes_per_row)
    }

    fn restore_output_schema(
        output_schema: &SchemaRef,
        input: Arc<dyn ExecutionPlan>,
        group_columns: &[GroupColumn],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let encoded_groups: HashSet<_> = group_columns
            .iter()
            .map(|column| column.group_index)
            .collect();
        let expressions =
            output_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    let column = Arc::new(Column::new(field.name(), index))
                        as Arc<dyn PhysicalExpr>;
                    let expr = if encoded_groups.contains(&index) {
                        Arc::new(CastExpr::new_with_target_field(
                            column,
                            Arc::clone(field),
                            None,
                        )) as Arc<dyn PhysicalExpr>
                    } else {
                        column
                    };
                    (expr, field.name().clone())
                });
        Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            expressions,
            input,
            output_schema.as_ref(),
        )?))
    }
}

impl PhysicalOptimizerRule for DictionaryPreservation {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !context
            .config_options()
            .optimizer
            .enable_dictionary_preservation
        {
            return Ok(plan);
        }
        // A read-only walk avoids cloning and rebuilding child lists for the
        // common no-op case. Cache the first rewrite so queries with an
        // applicable candidate do not repeat its metadata and cost checks.
        let mut first_rewrite = None;
        plan.apply(|candidate| {
            let Some(rewritten) = self.try_rewrite_plan_node(candidate, context)? else {
                return Ok(TreeNodeRecursion::Continue);
            };
            first_rewrite = Some((Arc::clone(candidate), rewritten));
            Ok(TreeNodeRecursion::Stop)
        })?;
        let Some((first_original, first_rewritten)) = first_rewrite else {
            return Ok(plan);
        };
        let mut first_rewritten = Some(first_rewritten);

        plan.transform_down(|plan| {
            if Arc::ptr_eq(&plan, &first_original) {
                if let Some(rewritten) = first_rewritten.take() {
                    return Ok(Transformed::yes(rewritten));
                }
            }
            Ok(match self.try_rewrite_plan_node(&plan, context)? {
                Some(rewritten) => Transformed::yes(rewritten),
                None => Transformed::no(plan),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        match self.phase {
            DictionaryPhase::Aggregation => "DictionaryPreservation(Aggregation)",
            DictionaryPhase::Filter => "DictionaryPreservation(Filter)",
        }
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, BooleanArray, DictionaryArray, Int64Array};
    use arrow::datatypes::{Field, Int32Type, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::{
        ColumnStatistics, JoinSide, NullEquality, PhysicalColumnStatistics, ScalarValue,
        Statistics,
    };
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file::FileSource;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource_parquet::source::ParquetSource;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_expr::ColumnarValue;
    use datafusion_expr::test::function_stub::count_udaf;
    use datafusion_functions_aggregate::count::count_udaf as real_count_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{IsNotNullExpr, LikeExpr};
    use datafusion_physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
    use datafusion_physical_plan::aggregates::PhysicalGroupBy;
    use datafusion_physical_plan::empty::EmptyExec;
    use datafusion_physical_plan::filter::FilterExec;
    use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter};
    use datafusion_physical_plan::joins::{HashJoinExec, PartitionMode};

    fn aggregate_plan(
        value_bytes: &[usize],
        parquet_uncompressed_bytes: &[Option<usize>],
        dictionary_distinct_count_upper_bound: Option<usize>,
        include_physical_statistics: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(value_bytes.len(), parquet_uncompressed_bytes.len());
        let fields = value_bytes
            .iter()
            .enumerate()
            .map(|(index, _)| {
                Field::new(format!("key_{index}"), DataType::Utf8View, false)
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let physical_statistics = PhysicalFileStatistics {
            num_rows: Some(10_000_000),
            column_statistics: value_bytes
                .iter()
                .zip(parquet_uncompressed_bytes)
                .enumerate()
                .map(|(index, (bytes, parquet_uncompressed_bytes))| {
                    (
                        index,
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound,
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(*bytes / 10_000_000),
                            min_row_group_value_bytes_per_encoded_byte:
                                parquet_uncompressed_bytes
                                    .filter(|bytes| *bytes != 0)
                                    .map(|encoded_bytes| *bytes / encoded_bytes),
                        },
                    )
                })
                .collect(),
        };
        let mut file = PartitionedFile::new("data.parquet", 1024);
        if include_physical_statistics {
            file = file.with_extension(physical_statistics);
        }
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: value_bytes
                .iter()
                .map(|_| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                })
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file(file)
        .with_statistics(statistics)
        .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let raw_input_schema = scan.schema();
        let raw_group_by = PhysicalGroupBy::new_single(
            schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        Arc::new(Column::new(field.name(), index))
                            as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect(),
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            raw_group_by,
            vec![],
            vec![],
            scan,
            Arc::clone(&raw_input_schema),
        )?);
        let final_group_by = PhysicalGroupBy::new_single(
            schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        Arc::new(Column::new(field.name(), index))
                            as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect(),
        );
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            final_group_by,
            vec![],
            vec![],
            partial,
            raw_input_schema,
        )?))
    }

    fn optimize(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        DictionaryPreservation::new().optimize(plan, &config)
    }

    fn optimize_filter(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        DictionaryPreservation::new_filter_pass().optimize(plan, &config)
    }

    fn candidate_physical_statistics(
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
    ) -> PhysicalFileStatistics {
        candidate_physical_statistics_with_distinct_count(
            column_count,
            candidate_index,
            native_value_type,
            value_bytes_per_row,
            value_bytes_per_parquet_byte,
            Some(100),
        )
    }

    fn candidate_physical_statistics_with_distinct_count(
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
        dictionary_distinct_count_upper_bound: Option<usize>,
    ) -> PhysicalFileStatistics {
        PhysicalFileStatistics {
            num_rows: Some(10_000_000),
            column_statistics: (0..column_count)
                .map(|index| {
                    let statistics = if index == candidate_index {
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound,
                            native_dictionary_value_type: Some(native_value_type.clone()),
                            min_row_group_value_bytes_per_row: Some(value_bytes_per_row),
                            min_row_group_value_bytes_per_encoded_byte: Some(
                                value_bytes_per_parquet_byte,
                            ),
                        }
                    } else {
                        PhysicalColumnStatistics::default()
                    };
                    (index, statistics)
                })
                .collect(),
        }
    }

    fn candidate_file(
        path: &str,
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
    ) -> PartitionedFile {
        PartitionedFile::new(path, 1024).with_extension(candidate_physical_statistics(
            column_count,
            candidate_index,
            native_value_type,
            value_bytes_per_row,
            value_bytes_per_parquet_byte,
        ))
    }

    fn candidate_file_with_distinct_count(
        path: &str,
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
        dictionary_distinct_count_upper_bound: Option<usize>,
    ) -> PartitionedFile {
        PartitionedFile::new(path, 1024).with_extension(
            candidate_physical_statistics_with_distinct_count(
                column_count,
                candidate_index,
                native_value_type,
                value_bytes_per_row,
                value_bytes_per_parquet_byte,
                dictionary_distinct_count_upper_bound,
            ),
        )
    }

    fn scan_plan(
        schema: SchemaRef,
        files: Vec<PartitionedFile>,
        projection: Option<Vec<usize>>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut source = ParquetSource::new(Arc::clone(&schema));
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: schema
                .fields()
                .iter()
                .map(|_| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                })
                .collect(),
        };
        let mut builder = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source),
        )
        .with_statistics(statistics)
        .with_limit(limit);
        for file in files {
            builder = builder.with_file(file);
        }
        builder = builder.with_projection_indices(projection)?;
        Ok(DataSourceExec::from_data_source(builder.build()))
    }

    fn equality_filter_plan(
        project_candidate: bool,
        value_bytes_per_parquet_byte: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("measure", DataType::Int64, false),
            Field::new("filter_key", DataType::Utf8View, true),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("filter_key", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "target".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file(
            "data.parquet",
            2,
            1,
            DataType::Utf8,
            12,
            value_bytes_per_parquet_byte,
        );
        let scan =
            scan_plan(schema, vec![file], None, Some(Arc::clone(&predicate)), None)?;
        let projection = if project_candidate {
            vec![0, 1]
        } else {
            vec![0]
        };
        Ok(Arc::new(
            FilterExecBuilder::new(predicate, scan)
                .apply_projection(Some(projection))?
                .build()?,
        ))
    }

    fn assert_predicate_result(
        predicate: &Arc<dyn PhysicalExpr>,
        batch: &RecordBatch,
        expected: Vec<Option<bool>>,
    ) -> Result<()> {
        let ColumnarValue::Array(actual) = predicate.evaluate(batch)? else {
            panic!("filter predicate should evaluate to an array");
        };
        let actual = actual
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("filter predicate should return a BooleanArray");
        assert_eq!(actual, &BooleanArray::from(expected));
        Ok(())
    }

    fn q19_filter_predicate(
        schema: &Schema,
        shipmode_index: usize,
        shipinstruct_index: usize,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let literal = |value: Option<&str>| {
            Arc::new(Literal::new(match value {
                Some(value) => ScalarValue::Utf8View(Some(value.to_string())),
                None => ScalarValue::Null,
            })) as Arc<dyn PhysicalExpr>
        };
        let in_list = |values: &[Option<&str>]| -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(InListExpr::try_new(
                Arc::new(Column::new("shipmode", shipmode_index)),
                values.iter().map(|value| literal(*value)).collect(),
                false,
                schema,
            )?))
        };
        let instruct_eq = |value: &str| {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("shipinstruct", shipinstruct_index)),
                Operator::Eq,
                literal(Some(value)),
            )) as Arc<dyn PhysicalExpr>
        };
        let branch = |modes: &[Option<&str>],
                      instruction: &str|
         -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(BinaryExpr::new(
                in_list(modes)?,
                Operator::And,
                instruct_eq(instruction),
            )))
        };
        Ok(Arc::new(BinaryExpr::new(
            branch(&[Some("AIR"), Some("AIR REG")], "DELIVER IN PERSON")?,
            Operator::Or,
            branch(&[Some("SHIP"), None], "TAKE BACK RETURN")?,
        )))
    }

    fn single_group_aggregate(
        input: Arc<dyn ExecutionPlan>,
        group_index: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = input.schema();
        let field = input_schema.field(group_index);
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new(field.name(), group_index)) as Arc<dyn PhysicalExpr>,
            field.name().clone(),
        )]);
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![],
            vec![],
            input,
            input_schema,
        )?))
    }

    fn profitable_scan(schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
        let physical_statistics = PhysicalFileStatistics {
            num_rows: Some(10_000_000),
            column_statistics: schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, _)| {
                    let statistics = if index == 1 {
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound: Some(100),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(24),
                            min_row_group_value_bytes_per_encoded_byte: Some(6),
                        }
                    } else {
                        PhysicalColumnStatistics::default()
                    };
                    (index, statistics)
                })
                .collect(),
        };
        let file = PartitionedFile::new("data.parquet", 1024)
            .with_extension(physical_statistics);
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: schema
                .fields()
                .iter()
                .map(|_| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                })
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file(file)
        .with_statistics(statistics)
        .build();
        DataSourceExec::from_data_source(config)
    }

    #[derive(Clone, Copy)]
    enum JoinPlanShape {
        Safe,
        CandidateIsJoinKey,
        InputFilter,
        DuplicateProjection,
        FilteredJoin,
        FetchedJoin,
        LeftJoin,
        DuplicateJoinProjection,
    }

    fn join_aggregate_plan(shape: JoinPlanShape) -> Result<Arc<dyn ExecutionPlan>> {
        let candidate_is_join_key = matches!(shape, JoinPlanShape::CandidateIsJoinKey);
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let mut left = profitable_scan(left_schema);
        if matches!(shape, JoinPlanShape::InputFilter) {
            let predicate =
                Arc::new(IsNotNullExpr::new(Arc::new(Column::new("group_key", 1))));
            left = Arc::new(FilterExec::try_new(predicate, left)?);
        }

        let right_type = if candidate_is_join_key {
            DataType::Utf8View
        } else {
            DataType::Int64
        };
        let right_schema = Arc::new(Schema::new(vec![Field::new(
            "right_key",
            right_type,
            false,
        )]));
        let right = scan_plan(
            right_schema,
            vec![PartitionedFile::new("right.parquet", 1024)],
            None,
            None,
            None,
        )?;
        let left_join_index = usize::from(candidate_is_join_key);
        let join_filter = matches!(shape, JoinPlanShape::FilteredJoin).then(|| {
            JoinFilter::new(
                Arc::new(IsNotNullExpr::new(Arc::new(Column::new("group_key", 0)))),
                vec![ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                }],
                Arc::new(Schema::new(vec![Field::new(
                    "group_key",
                    DataType::Utf8View,
                    false,
                )])),
            )
        });
        let join_type = if matches!(shape, JoinPlanShape::LeftJoin) {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let join_projection = if matches!(shape, JoinPlanShape::DuplicateJoinProjection) {
            vec![1, 1]
        } else {
            vec![1]
        };
        let join = HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new(
                    if candidate_is_join_key {
                        "group_key"
                    } else {
                        "join_key"
                    },
                    left_join_index,
                )),
                Arc::new(Column::new("right_key", 0)),
            )],
            join_filter,
            &join_type,
            Some(join_projection),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        let join = if matches!(shape, JoinPlanShape::FetchedJoin) {
            join.builder().with_fetch(Some(1)).build()?
        } else {
            join
        };
        let join = Arc::new(join) as Arc<dyn ExecutionPlan>;

        let mut projection_expr = vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )];
        if matches!(shape, JoinPlanShape::DuplicateProjection) {
            projection_expr.push((
                Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
                "duplicate_group_key".to_string(),
            ));
        }
        let projection = Arc::new(ProjectionExec::try_new(projection_expr, join)?)
            as Arc<dyn ExecutionPlan>;
        let input_schema = projection.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )]);
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![],
            vec![],
            projection,
            input_schema,
        )?))
    }

    fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            return scan.data_source().downcast_ref::<FileScanConfig>();
        }
        plan.children()
            .into_iter()
            .find_map(|child| find_scan(child))
    }

    fn rewritten_scan(plan: &Arc<dyn ExecutionPlan>) -> &FileScanConfig {
        let projection = plan
            .downcast_ref::<ProjectionExec>()
            .expect("eligible aggregation should have a schema-restoring projection");
        let final_agg = projection
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("projection input should be final aggregate");
        let partial_agg = final_agg
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("final aggregate input should be partial aggregate");
        let scan = partial_agg
            .input()
            .downcast_ref::<DataSourceExec>()
            .expect("partial aggregate input should be scan");
        scan.data_source()
            .downcast_ref::<FileScanConfig>()
            .expect("scan should use FileScanConfig")
    }

    #[test]
    fn rewrites_profitable_group_key_and_preserves_output_schema() -> Result<()> {
        let plan = aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let original_schema = plan.schema();
        let optimized = optimize(plan)?;

        assert_eq!(optimized.schema(), original_schema);
        let scan = rewritten_scan(&optimized);
        assert_eq!(
            scan.file_schema().field(0).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        let optimized_again = optimize(Arc::clone(&optimized))?;
        assert!(
            Arc::ptr_eq(&optimized_again, &optimized),
            "dictionary rewrite should be idempotent"
        );
        Ok(())
    }

    #[test]
    fn preserves_nonempty_output_metadata() -> Result<()> {
        let field_metadata = HashMap::from([(
            "field-metadata-key".to_string(),
            "field-metadata-value".to_string(),
        )]);
        let schema_metadata = HashMap::from([(
            "schema-metadata-key".to_string(),
            "schema-metadata-value".to_string(),
        )]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("measure", DataType::Int64, false),
                Field::new("group_key", DataType::Utf8View, false)
                    .with_metadata(field_metadata.clone()),
            ],
            schema_metadata.clone(),
        ));
        let plan = single_group_aggregate(profitable_scan(schema), 1)?;
        let original_schema = plan.schema();
        assert_eq!(original_schema.field(0).metadata(), &field_metadata);
        assert_eq!(original_schema.metadata(), &schema_metadata);

        let optimized = optimize(plan)?;
        assert_eq!(optimized.schema(), original_schema);
        assert_eq!(optimized.schema().field(0).metadata(), &field_metadata);
        assert_eq!(optimized.schema().metadata(), &schema_metadata);
        Ok(())
    }

    #[test]
    fn rewrites_all_applicable_nodes_after_preflight() -> Result<()> {
        use datafusion_physical_plan::union::UnionExec;

        let candidate =
            aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let union = UnionExec::try_new(vec![Arc::clone(&candidate), candidate])?;

        let optimized = optimize(union)?;
        let union = optimized
            .downcast_ref::<UnionExec>()
            .expect("optimizer should preserve the union");
        assert_eq!(union.inputs().len(), 2);
        for input in union.inputs() {
            let scan = rewritten_scan(input);
            assert!(matches!(
                scan.file_schema().field(0).data_type(),
                DataType::Dictionary(_, _)
            ));
        }
        Ok(())
    }

    #[test]
    fn rewrites_only_columns_that_pass_the_cost_gate() -> Result<()> {
        let plan = aggregate_plan(
            &[240_000_000, 80_000_000],
            &[Some(12_000_000), Some(40_000_000)],
            Some(100),
            true,
        )?;
        let original_schema = plan.schema();
        let optimized = optimize(plan)?;

        assert_eq!(optimized.schema(), original_schema);
        let scan = rewritten_scan(&optimized);
        assert!(matches!(
            scan.file_schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn rewrites_multiple_short_group_keys() -> Result<()> {
        let plan = aggregate_plan(
            &[10_000_000, 10_000_000],
            &[Some(2_000_000), Some(2_000_000)],
            Some(100),
            true,
        )?;
        let optimized = optimize(plan)?;
        let scan = rewritten_scan(&optimized);
        for index in 0..2 {
            assert!(matches!(
                scan.file_schema().field(index).data_type(),
                DataType::Dictionary(_, _)
            ));
        }
        Ok(())
    }

    #[test]
    fn final_state_columns_do_not_alias_raw_aggregate_arguments() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let raw_input_schema = scan.schema();
        let aggregate = Arc::new(
            AggregateExprBuilder::new(
                real_count_udaf(),
                vec![Arc::new(Column::new("value", 0))],
            )
            .schema(Arc::clone(&raw_input_schema))
            .alias("count_value")
            .build()?,
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("group_key", 1)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            )]),
            vec![Arc::clone(&aggregate)],
            vec![None],
            scan,
            Arc::clone(&raw_input_schema),
        )?) as Arc<dyn ExecutionPlan>;
        let final_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            )]),
            vec![aggregate],
            vec![None],
            partial,
            raw_input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = optimize(final_aggregate)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn skips_when_cost_or_storage_evidence_is_incomplete() -> Result<()> {
        let cases = [
            // The dictionary representation does not avoid enough value bytes.
            (240_000_000, Some(80_000_000), Some(100), true),
            // The writer did not report decoded byte-array sizes.
            (240_000_000, None, Some(100), true),
            // At least one data page is not dictionary encoded.
            (240_000_000, Some(12_000_000), None, true),
            // The file format supplied no physical encoding metadata.
            (240_000_000, Some(12_000_000), Some(100), false),
        ];
        for (bytes, parquet_bytes, distinct_count, include_physical) in cases {
            let plan = aggregate_plan(
                &[bytes],
                &[parquet_bytes],
                distinct_count,
                include_physical,
            )?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(
                Arc::ptr_eq(&optimized, &plan),
                "ineligible plan should be returned unchanged"
            );
        }
        Ok(())
    }

    #[test]
    fn disabled_rule_returns_plan_unchanged() -> Result<()> {
        let plan = aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = false;
        let optimized =
            DictionaryPreservation::new().optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn built_in_aggregation_wrapper_preserves_public_rule_behavior() -> Result<()> {
        use crate::limited_distinct_aggregation::LimitedDistinctAggregation;

        let plan = aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        config.optimizer.enable_distinct_aggregation_soft_limit = false;

        let public =
            LimitedDistinctAggregation::new().optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&public, &plan));

        let optimized = LimitedDistinctAggregation::new_with_dictionary_preservation()
            .optimize(Arc::clone(&plan), &config)?;
        let scan = rewritten_scan(&optimized);
        assert!(matches!(
            scan.file_schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));

        config.optimizer.enable_dictionary_preservation = false;
        let disabled = LimitedDistinctAggregation::new_with_dictionary_preservation()
            .optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&disabled, &plan));

        config.optimizer.enable_dictionary_preservation = true;
        config.execution.collect_statistics = false;
        let no_statistics =
            LimitedDistinctAggregation::new_with_dictionary_preservation()
                .optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&no_statistics, &plan));
        Ok(())
    }

    #[test]
    fn built_in_projection_wrapper_preserves_public_rule_behavior() -> Result<()> {
        use crate::projection_pushdown::ProjectionPushdown;

        let plan = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;

        let public = ProjectionPushdown::new().optimize(Arc::clone(&plan), &config)?;
        let public_scan = find_scan(&public).expect("public rule should retain the scan");
        assert_eq!(
            public_scan.file_schema().field(1).data_type(),
            &DataType::Utf8View
        );

        let optimized = ProjectionPushdown::new_with_dictionary_preservation()
            .optimize(Arc::clone(&plan), &config)?;
        let scan =
            find_scan(&optimized).expect("built-in wrapper should retain the scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));

        config.optimizer.enable_dictionary_preservation = false;
        let disabled = ProjectionPushdown::new_with_dictionary_preservation()
            .optimize(Arc::clone(&plan), &config)?;
        let disabled_scan =
            find_scan(&disabled).expect("disabled wrapper should retain the scan");
        assert_eq!(
            disabled_scan.file_schema().field(1).data_type(),
            &DataType::Utf8View
        );

        config.optimizer.enable_dictionary_preservation = true;
        config.execution.collect_statistics = false;
        let no_statistics = ProjectionPushdown::new_with_dictionary_preservation()
            .optimize(Arc::clone(&plan), &config)?;
        let scan = find_scan(&no_statistics)
            .expect("no-statistics wrapper should retain the scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn default_optimizer_runs_fused_filter_pass() -> Result<()> {
        use crate::optimizer::PhysicalOptimizer;

        let optimize = |mut plan: Arc<dyn ExecutionPlan>,
                        config: &ConfigOptions|
         -> Result<Arc<dyn ExecutionPlan>> {
            for rule in PhysicalOptimizer::new().rules {
                plan = rule.optimize(plan, config)?;
            }
            Ok(plan)
        };

        let plan = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        // Keep the direct FilterExec -> DataSourceExec shape produced when a
        // scan already has the requested partition count.
        config.execution.target_partitions = 1;
        let optimized = optimize(Arc::clone(&plan), &config)?;
        let scan =
            find_scan(&optimized).expect("default optimizer should retain the scan");
        let formatted =
            datafusion_physical_plan::displayable(optimized.as_ref()).indent(false);
        assert!(
            matches!(
                scan.file_schema().field(1).data_type(),
                DataType::Dictionary(_, _)
            ),
            "expected default optimizer to preserve the dictionary:\n{formatted}"
        );

        config.optimizer.enable_dictionary_preservation = false;
        let disabled = optimize(plan, &config)?;
        let scan =
            find_scan(&disabled).expect("default optimizer should retain the scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn aggregate_workload_cost_gate_boundaries() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 16, 4);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let config = find_scan(&scan).expect("test scan should use FileScanConfig");
        let rows_at_threshold = MIN_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;

        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold - 1),
            DictionaryUse::Aggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold),
            DictionaryUse::Aggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(usize::MAX),
            DictionaryUse::Aggregate,
        ));

        let narrow = candidate_file(
            "narrow.parquet",
            1,
            0,
            DataType::Utf8,
            1,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        let scan = scan_plan(schema, vec![narrow], None, None, None)?;
        let config = find_scan(&scan).expect("test scan should use FileScanConfig");
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold - 1),
            DictionaryUse::Aggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold),
            DictionaryUse::Aggregate,
        ));
        Ok(())
    }

    #[test]
    fn aggregate_scan_row_precheck_preserves_unknown_upper_bounds() {
        let mut missing_rows = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        missing_rows.num_rows = None;
        assert!(
            DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(missing_rows)],
                0,
            )
        );

        let mut overflowing_rows = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        overflowing_rows.num_rows = Some(usize::MAX);
        let mut extra_row = overflowing_rows.clone();
        extra_row.num_rows = Some(1);
        assert!(
            DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(overflowing_rows), Arc::new(extra_row)],
                0,
            )
        );
    }

    #[test]
    fn rewrites_with_missing_physical_row_count() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let mut physical_statistics = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            24,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        physical_statistics.num_rows = None;
        let file = PartitionedFile::new("data.parquet", 1024)
            .with_extension(physical_statistics);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(plan)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn filter_workload_cost_gate_boundaries() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "filter_key",
            DataType::Utf8View,
            false,
        )]));
        let work_bytes_per_row = UTF8_VIEW_SLOT_BYTES - size_of::<i32>();
        let rows_at_threshold = MIN_FILTER_VALUE_WORK_BYTES.div_ceil(work_bytes_per_row);
        for (rows, expected) in [
            (Some(rows_at_threshold - 1), false),
            (Some(rows_at_threshold), true),
            (None, false),
        ] {
            let physical_statistics = PhysicalFileStatistics {
                num_rows: rows,
                column_statistics: vec![(
                    0,
                    PhysicalColumnStatistics {
                        dictionary_distinct_count_upper_bound: Some(100),
                        native_dictionary_value_type: Some(DataType::Utf8),
                        min_row_group_value_bytes_per_row: Some(16),
                        min_row_group_value_bytes_per_encoded_byte: Some(
                            MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
                        ),
                    },
                )],
            };
            let file = PartitionedFile::new("data.parquet", 1024)
                .with_extension(physical_statistics);
            let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
            let config = find_scan(&scan).expect("test scan should use FileScanConfig");
            assert_eq!(
                DictionaryPreservation::is_profitable(
                    config,
                    0,
                    None,
                    DictionaryUse::Filter,
                ),
                expected
            );
        }

        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(3), 0);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(4), 0);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(5), 1);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(16), 12);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(32), 12);

        let short_values = PhysicalFileStatistics {
            num_rows: Some(usize::MAX),
            column_statistics: vec![(
                0,
                PhysicalColumnStatistics {
                    dictionary_distinct_count_upper_bound: Some(100),
                    native_dictionary_value_type: Some(DataType::Utf8),
                    min_row_group_value_bytes_per_row: Some(size_of::<i32>()),
                    min_row_group_value_bytes_per_encoded_byte: Some(
                        MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
                    ),
                },
            )],
        };
        let file =
            PartitionedFile::new("short.parquet", 1024).with_extension(short_values);
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let config = find_scan(&scan).expect("test scan should use FileScanConfig");
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            None,
            DictionaryUse::Filter,
        ));
        Ok(())
    }

    #[test]
    fn skips_missing_aggregate_input_rows() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let config = find_scan(&scan)
            .expect("test scan should use FileScanConfig")
            .clone();
        let config = FileScanConfigBuilder::from(config)
            .with_statistics(Statistics::new_unknown(schema.as_ref()))
            .build();
        let plan = single_group_aggregate(DataSourceExec::from_data_source(config), 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn aggregation_heaviness_requires_nonzero_bounded_ndv() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        for (distinct_count, expected_rewrite) in [
            (Some(1_000), true),
            (Some(1_001), false),
            (Some(0), false),
            (None, false),
        ] {
            let file = candidate_file_with_distinct_count(
                "data.parquet",
                1,
                0,
                DataType::Utf8,
                24,
                6,
                distinct_count,
            );
            let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert_eq!(
                !Arc::ptr_eq(&optimized, &plan),
                expected_rewrite,
                "unexpected rewrite for physical NDV bound {distinct_count:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn aggregation_heaviness_sums_ndv_across_files() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        for (second_file_distinct_count, expected_rewrite) in [(500, true), (501, false)]
        {
            let files = [
                ("first.parquet", 500),
                ("second.parquet", second_file_distinct_count),
            ]
            .into_iter()
            .map(|(path, distinct_count)| {
                candidate_file_with_distinct_count(
                    path,
                    1,
                    0,
                    DataType::Utf8,
                    24,
                    6,
                    Some(distinct_count),
                )
            })
            .collect();
            let scan = scan_plan(Arc::clone(&schema), files, None, None, None)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert_eq!(
                !Arc::ptr_eq(&optimized, &plan),
                expected_rewrite,
                "dictionary NDV bounds must be summed across files"
            );
        }
        Ok(())
    }

    #[test]
    fn skips_if_any_file_fails_the_cost_gate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let good = candidate_file("good.parquet", 1, 0, DataType::Utf8, 24, 6);
        let bad = candidate_file("bad.parquet", 1, 0, DataType::Utf8, 8, 2);
        let scan = scan_plan(Arc::clone(&schema), vec![good, bad], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(
            Arc::ptr_eq(&optimized, &plan),
            "a profitable first file must not mask an unprofitable later file"
        );
        Ok(())
    }

    #[test]
    fn skips_logical_utf8_view_backed_by_native_binary() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Binary, 24, 6);
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn handles_file_ranges_and_skips_reader_overrides() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let with_extra_extension =
            candidate_file("extra-extension.parquet", 1, 0, DataType::Utf8, 24, 6)
                .with_extension(String::from("reader-specific metadata"));
        let with_arrow_schema =
            candidate_file("arrow-schema.parquet", 1, 0, DataType::Utf8, 24, 6)
                .with_arrow_schema(Arc::clone(&schema));

        for file in [with_extra_extension, with_arrow_schema] {
            let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(
                Arc::ptr_eq(&optimized, &plan),
                "reader-specific file behavior must fail closed"
            );
        }

        for files in [
            vec![
                candidate_file("range.parquet", 1, 0, DataType::Utf8, 24, 6)
                    .with_range(0, 1024),
            ],
            vec![
                candidate_file("split.parquet", 1, 0, DataType::Utf8, 24, 6)
                    .with_range(0, 512),
                candidate_file("split.parquet", 1, 0, DataType::Utf8, 24, 6)
                    .with_range(512, 1024),
            ],
        ] {
            let scan = scan_plan(Arc::clone(&schema), files, None, None, None)?;
            let optimized = optimize(single_group_aggregate(scan, 0)?)?;
            let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
            assert!(matches!(
                scan.file_schema().field(0).data_type(),
                DataType::Dictionary(_, _)
            ));
        }

        let partial_range =
            candidate_file("partial.parquet", 1, 0, DataType::Utf8, 24, 6)
                .with_range(0, 512);
        let scan = scan_plan(schema, vec![partial_range], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_custom_expression_adapter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let config = find_scan(&scan)
            .expect("test scan should use FileScanConfig")
            .clone();
        let config = FileScanConfigBuilder::from(config)
            .with_expr_adapter(Some(Arc::new(DefaultPhysicalExprAdapterFactory)))
            .build();
        let plan = single_group_aggregate(DataSourceExec::from_data_source(config), 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn retypes_scan_group_and_file_statistics() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("untouched", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let untouched = ColumnStatistics {
            null_count: Precision::Exact(0),
            min_value: Precision::Exact(ScalarValue::Int64(Some(1))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(9))),
            sum_value: Precision::Exact(ScalarValue::Int64(Some(10))),
            distinct_count: Precision::Exact(9),
            byte_size: Precision::Exact(80_000_000),
        };
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Exact(320_000_000),
            column_statistics: vec![
                untouched.clone(),
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    min_value: Precision::Exact(ScalarValue::Utf8View(Some(
                        "alpha".to_string(),
                    ))),
                    max_value: Precision::Exact(ScalarValue::Utf8View(Some(
                        "omega".to_string(),
                    ))),
                    sum_value: Precision::Exact(ScalarValue::Utf8View(Some(
                        "not meaningful".to_string(),
                    ))),
                    distinct_count: Precision::Inexact(10),
                    byte_size: Precision::Exact(240_000_000),
                },
            ],
        };
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6)
            .with_statistics(Arc::new(statistics.clone()));
        let group =
            FileGroup::new(vec![file]).with_statistics(Arc::new(statistics.clone()));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_group(group)
        .with_statistics(statistics)
        .with_projection_indices(Some(vec![1, 0]))?
        .build();
        let plan = single_group_aggregate(DataSourceExec::from_data_source(config), 0)?;

        let optimized = optimize(plan)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        let assert_retyped = |statistics: &Statistics| {
            assert_eq!(statistics.total_byte_size, Precision::Absent);
            assert_eq!(statistics.column_statistics[0], untouched);
            let column = &statistics.column_statistics[1];
            assert_eq!(
                column.min_value,
                Precision::Exact(ScalarValue::Utf8(Some("alpha".to_string())))
            );
            assert_eq!(
                column.max_value,
                Precision::Exact(ScalarValue::Utf8(Some("omega".to_string())))
            );
            assert_eq!(column.sum_value, Precision::Absent);
            assert_eq!(column.byte_size, Precision::Absent);
            assert_eq!(column.distinct_count, Precision::Inexact(10));
        };
        assert_retyped(&scan.statistics());
        let group = &scan.file_groups[0];
        assert_retyped(
            group
                .file_statistics(None)
                .expect("group statistics should be retained"),
        );
        assert_retyped(
            group
                .iter()
                .next()
                .and_then(|file| file.statistics.as_deref())
                .expect("file statistics should be retained"),
        );
        Ok(())
    }

    #[test]
    fn skips_source_predicate_without_filter_exec() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("filter_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let predicate =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("filter_key", 0))))
                as Arc<dyn PhysicalExpr>;
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(schema, vec![file], None, Some(predicate), None)?;
        let plan = single_group_aggregate(scan, 1)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_source_filtered_aggregate_with_inexact_rows() -> Result<()> {
        for (upper_bound, pushdown_filters) in
            [(94_i64, false), (19_i64, false), (94_i64, true)]
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("filter_key", DataType::Int64, false),
                Field::new("group_key", DataType::Utf8View, false),
            ]));
            let predicate = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("filter_key", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(upper_bound)))),
            )) as Arc<dyn PhysicalExpr>;
            let source = ParquetSource::new(Arc::clone(&schema))
                .with_predicate(Arc::clone(&predicate))
                .with_pushdown_filters(pushdown_filters);
            let statistics = Statistics {
                num_rows: Precision::Exact(10_000_000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![
                    ColumnStatistics {
                        null_count: Precision::Exact(0),
                        min_value: Precision::Exact(ScalarValue::Int64(Some(0))),
                        max_value: Precision::Exact(ScalarValue::Int64(Some(99))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        null_count: Precision::Exact(0),
                        ..Default::default()
                    },
                ],
            };
            let scan = DataSourceExec::from_data_source(
                FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(source),
                )
                .with_file(candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6))
                .with_statistics(statistics)
                .build(),
            );
            let filter =
                Arc::new(FilterExec::try_new(predicate, scan)?) as Arc<dyn ExecutionPlan>;
            let config = ConfigOptions::new();
            let context = ConfigOnlyContext::new(&config);
            let filtered_rows = context
                .compute_statistics(&filter, &StatisticsArgs::new())?
                .num_rows;
            assert!(matches!(filtered_rows, Precision::Inexact(_)));

            let plan = single_group_aggregate(filter, 1)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_scan_predicate_on_candidate_and_limit() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let candidate_predicate =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("group_key", 0))))
                as Arc<dyn PhysicalExpr>;
        let cases = [(Some(candidate_predicate), None), (None, Some(100))];

        for (predicate, limit) in cases {
            let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
            let scan =
                scan_plan(Arc::clone(&schema), vec![file], None, predicate, limit)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn traverses_filter_that_does_not_reference_candidate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("filter_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let scan = profitable_scan(schema);
        let predicate =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("filter_key", 0))));
        let filter =
            Arc::new(FilterExec::try_new(predicate, scan)?) as Arc<dyn ExecutionPlan>;
        let optimized = optimize(single_group_aggregate(filter, 1)?)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn rewrites_equality_filter_only_column() -> Result<()> {
        let plan = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let output_schema = plan.schema();
        let optimized = optimize_filter(plan)?;
        assert_eq!(optimized.schema(), output_schema);
        let filter = optimized
            .downcast_ref::<FilterExec>()
            .expect("optimized plan should remain a filter");
        let arrays = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(DictionaryArray::<Int32Type>::from_iter([
                Some("target"),
                Some("other"),
                None,
            ])) as ArrayRef,
        ];
        let batch = RecordBatch::try_new(filter.input().schema(), arrays.clone())?;
        assert_predicate_result(
            filter.predicate(),
            &batch,
            vec![Some(true), Some(false), None],
        )?;

        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        let source_predicate = scan
            .file_source
            .filter()
            .expect("rewritten Parquet source should retain its predicate");
        let batch = RecordBatch::try_new(
            Arc::clone(scan.file_source.table_schema().table_schema()),
            arrays,
        )?;
        assert_predicate_result(
            &source_predicate,
            &batch,
            vec![Some(true), Some(false), None],
        )?;
        let optimized_again = optimize_filter(Arc::clone(&optimized))?;
        assert!(
            Arc::ptr_eq(&optimized_again, &optimized),
            "filter-only dictionary rewrite should be idempotent"
        );
        Ok(())
    }

    #[test]
    fn rewrites_q19_filter_with_reordered_scan_projection() -> Result<()> {
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("measure", DataType::Int64, false),
            Field::new("shipmode", DataType::Utf8View, true),
            Field::new("shipinstruct", DataType::Utf8View, true),
        ]));
        let source_predicate = q19_filter_predicate(&table_schema, 1, 2)?;
        let source = ParquetSource::new(Arc::clone(&table_schema))
            .with_predicate(source_predicate);
        let candidate = || PhysicalColumnStatistics {
            dictionary_distinct_count_upper_bound: Some(100),
            native_dictionary_value_type: Some(DataType::Utf8),
            min_row_group_value_bytes_per_row: Some(12),
            min_row_group_value_bytes_per_encoded_byte: Some(
                MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
            ),
        };
        let file = PartitionedFile::new("lineitem.parquet", 1024).with_extension(
            PhysicalFileStatistics {
                num_rows: Some(10_000_000),
                column_statistics: vec![
                    (0, PhysicalColumnStatistics::default()),
                    (1, candidate()),
                    (2, candidate()),
                ],
            },
        );
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: table_schema
                .fields()
                .iter()
                .map(|_| ColumnStatistics::default())
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source),
        )
        .with_file(file)
        .with_statistics(statistics)
        .with_projection_indices(Some(vec![2, 0, 1]))?
        .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let scan_predicate = q19_filter_predicate(scan.schema().as_ref(), 2, 0)?;
        let plan = Arc::new(
            FilterExecBuilder::new(scan_predicate, scan)
                .apply_projection(Some(vec![1]))?
                .build()?,
        ) as Arc<dyn ExecutionPlan>;
        let output_schema = plan.schema();

        let optimized = optimize_filter(plan)?;
        assert_eq!(optimized.schema(), output_schema);
        let filter = optimized
            .downcast_ref::<FilterExec>()
            .expect("optimized plan should remain a filter");
        let measure = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])) as ArrayRef;
        let shipmode = Arc::new(DictionaryArray::<Int32Type>::from_iter([
            Some("AIR"),
            Some("SHIP"),
            Some("SHIP"),
            Some("AIR"),
            None,
            Some("TRUCK"),
        ])) as ArrayRef;
        let shipinstruct = Arc::new(DictionaryArray::<Int32Type>::from_iter([
            Some("DELIVER IN PERSON"),
            Some("DELIVER IN PERSON"),
            Some("TAKE BACK RETURN"),
            None,
            Some("OTHER"),
            Some("TAKE BACK RETURN"),
        ])) as ArrayRef;
        let expected = vec![Some(true), Some(false), Some(true), None, Some(false), None];
        let batch = RecordBatch::try_new(
            filter.input().schema(),
            vec![
                Arc::clone(&shipinstruct),
                Arc::clone(&measure),
                Arc::clone(&shipmode),
            ],
        )?;
        assert_predicate_result(filter.predicate(), &batch, expected.clone())?;

        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert!(matches!(
            scan.file_schema().field(2).data_type(),
            DataType::Dictionary(_, _)
        ));
        let source_predicate = scan
            .file_source
            .filter()
            .expect("rewritten Parquet source should retain its predicate");
        let batch = RecordBatch::try_new(
            Arc::clone(scan.file_source.table_schema().table_schema()),
            vec![measure, shipmode, shipinstruct],
        )?;
        assert_predicate_result(&source_predicate, &batch, expected)?;
        Ok(())
    }

    #[test]
    fn skips_group_key_rewrite_when_filter_has_fetch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_key", DataType::Utf8View, false),
            Field::new("filter_key", DataType::Int64, false),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("filter_key", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file("data.parquet", 2, 0, DataType::Utf8, 24, 6);
        let scan =
            scan_plan(schema, vec![file], None, Some(Arc::clone(&predicate)), None)?;
        let filtered = Arc::new(
            FilterExecBuilder::new(predicate, scan)
                .with_fetch(Some(1))
                .build()?,
        ) as Arc<dyn ExecutionPlan>;
        let plan = single_group_aggregate(filtered, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_filter_on_group_key() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        // This is the filter shape from TPC-H Q16. It regressed in the hosted
        // benchmark and must not opt a surviving grouping column into a dictionary.
        let predicate = Arc::new(LikeExpr::new(
            true,
            false,
            Arc::new(Column::new("group_key", 0)),
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "MEDIUM POLISHED%".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 16, 8);
        let scan = scan_plan(
            Arc::clone(&schema),
            vec![file],
            None,
            Some(Arc::clone(&predicate)),
            None,
        )?;
        let filtered =
            Arc::new(FilterExec::try_new(predicate, scan)?) as Arc<dyn ExecutionPlan>;
        let plan = single_group_aggregate(filtered, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_filter_column_that_survives_or_misses_cost_gate() -> Result<()> {
        let cases = [
            equality_filter_plan(true, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?,
            equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE - 1)?,
        ];
        for plan in cases {
            let optimized = optimize_filter(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_unreferenced_filter_candidate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("candidate", DataType::Utf8View, false),
            Field::new("filter_key", DataType::Utf8View, false),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("filter_key", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "target".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file(
            "data.parquet",
            2,
            0,
            DataType::Utf8,
            12,
            MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        let scan =
            scan_plan(schema, vec![file], None, Some(Arc::clone(&predicate)), None)?;
        let plan = Arc::new(
            FilterExecBuilder::new(predicate, scan)
                .apply_projection(Some(vec![1]))?
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        let optimized = optimize_filter(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn classifies_mixed_filter_uses_as_unsupported() {
        let equality = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("candidate", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "target".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let unsupported =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("candidate", 0))))
                as Arc<dyn PhysicalExpr>;
        let mixed = Arc::new(BinaryExpr::new(equality, Operator::And, unsupported))
            as Arc<dyn PhysicalExpr>;

        assert_eq!(
            DictionaryPreservation::candidate_filter_use(&mixed, 0),
            FilterCandidateUse::Unsupported
        );
        assert_eq!(
            DictionaryPreservation::candidate_filter_use(&mixed, 1),
            FilterCandidateUse::Unreferenced
        );
    }

    #[test]
    fn skips_filter_rewrite_with_fetch_scan_limit_or_exact_filter() -> Result<()> {
        let base = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let filter = base
            .downcast_ref::<FilterExec>()
            .expect("test plan should be a filter");
        let fetched = Arc::new(
            FilterExecBuilder::from(filter)
                .with_fetch(Some(1))
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        let config = find_scan(&base)
            .expect("test plan should contain a file scan")
            .clone();
        let limited_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::from(config.clone())
                .with_limit(Some(1))
                .build(),
        );
        let limited = Arc::new(
            FilterExecBuilder::from(filter)
                .with_input(limited_scan)
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        let parquet = config
            .file_source
            .downcast_ref::<ParquetSource>()
            .expect("test scan should use ParquetSource")
            .clone()
            .with_pushdown_filters(true);
        assert!(parquet.exact_filter().is_some());
        let exact_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::from(config)
                .with_source(Arc::new(parquet))
                .build(),
        );
        let exact = Arc::new(
            FilterExecBuilder::from(filter)
                .with_input(exact_scan)
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        for plan in [fetched, limited, exact] {
            let optimized = optimize_filter(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_non_equality_filter_use() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "filter_key",
            DataType::Utf8View,
            false,
        )]));
        let predicates = [
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("filter_key", 0))))
                as Arc<dyn PhysicalExpr>,
            Arc::new(LikeExpr::new(
                false,
                false,
                Arc::new(Column::new("filter_key", 0)),
                Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                    "prefix%".to_string(),
                )))),
            )) as Arc<dyn PhysicalExpr>,
        ];
        for predicate in predicates {
            let file = candidate_file(
                "data.parquet",
                1,
                0,
                DataType::Utf8,
                12,
                MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
            );
            let scan = scan_plan(
                Arc::clone(&schema),
                vec![file],
                None,
                Some(Arc::clone(&predicate)),
                None,
            )?;
            let plan = Arc::new(
                FilterExecBuilder::new(predicate, scan)
                    .apply_projection(Some(vec![]))?
                    .build()?,
            ) as Arc<dyn ExecutionPlan>;

            let optimized = optimize_filter(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_when_aggregate_reads_candidate_column() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let input_schema = scan.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )]);
        let count = AggregateExprBuilder::new(
            count_udaf(),
            vec![Arc::new(Column::new("group_key", 0))],
        )
        .schema(Arc::clone(&input_schema))
        .alias("count_group_key")
        .build()?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![Arc::new(count)],
            vec![None],
            scan,
            input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn rewrites_reordered_scan_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("unused", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(
            Arc::clone(&schema),
            vec![file],
            Some(vec![1, 0]),
            None,
            None,
        )?;
        let plan = single_group_aggregate(scan, 0)?;
        let optimized = optimize(plan)?;

        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert_eq!(
            scan.file_schema().field(1).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(
            scan.projected_schema()?.field(0).data_type(),
            scan.file_schema().field(1).data_type()
        );
        Ok(())
    }

    #[test]
    fn skips_duplicated_scan_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("unused", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(schema, vec![file], Some(vec![1, 1]), None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_unfiltered_inexact_join_payload_through_projection() -> Result<()> {
        let plan = join_aggregate_plan(JoinPlanShape::Safe)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_unfiltered_inexact_right_join_payload() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "join_key",
            DataType::Int64,
            false,
        )]));
        let left = scan_plan(
            left_schema,
            vec![PartitionedFile::new("left.parquet", 1024)],
            None,
            None,
            None,
        )?;
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let right = profitable_scan(right_schema);
        let join = Arc::new(HashJoinExec::try_new(
            left,
            Arc::clone(&right),
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("join_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![2]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let target = DictionaryPreservation::trace_group_column(&join, 0, false)?
            .expect("projected right payload should trace to its scan");
        assert!(Arc::ptr_eq(&target.scan, &right));
        assert_eq!(target.table_index, 1);
        assert_eq!(target.scan_path, vec![1]);
        assert!(target.has_join_exec);
        let plan = single_group_aggregate(join, 0)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_small_post_join_payload() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "join_key",
            DataType::Int64,
            false,
        )]));
        let left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(left_schema));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let right = profitable_scan(right_schema);
        let join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("join_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![2]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let plan = single_group_aggregate(join, 0)?;

        // The source is otherwise profitable, but the empty build side proves
        // that no rows reach the aggregate.
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_unsafe_join_lineage() -> Result<()> {
        for plan in [
            join_aggregate_plan(JoinPlanShape::CandidateIsJoinKey)?,
            join_aggregate_plan(JoinPlanShape::InputFilter)?,
            join_aggregate_plan(JoinPlanShape::DuplicateProjection)?,
            join_aggregate_plan(JoinPlanShape::FilteredJoin)?,
            join_aggregate_plan(JoinPlanShape::FetchedJoin)?,
            join_aggregate_plan(JoinPlanShape::LeftJoin)?,
            join_aggregate_plan(JoinPlanShape::DuplicateJoinProjection)?,
        ] {
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(
                Arc::ptr_eq(&optimized, &plan),
                "unsafe lineage should be returned unchanged"
            );
        }
        Ok(())
    }

    #[test]
    fn skips_unfiltered_inexact_shared_scan() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let shared_scan = profitable_scan(schema);
        let join = Arc::new(HashJoinExec::try_new(
            Arc::clone(&shared_scan),
            shared_scan,
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("join_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let input_schema = join.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )]);
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![],
            vec![],
            join,
            input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }
}
