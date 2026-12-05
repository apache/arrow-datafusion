// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use datafusion_physical_expr::projection::{ProjectionRef, combine_projections};
use itertools::Itertools;

use super::{
    ColumnStatistics, DisplayAs, ExecutionPlanProperties, PlanProperties,
    RecordBatchStream, SendableRecordBatchStream, Statistics,
};
use crate::coalesce::{LimitedBatchCoalescer, PushBatchStatus};
use crate::common::can_project;
use crate::execution_plan::CardinalityEffect;
use crate::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, FilterRemapper, PushedDown,
};
use crate::limit::LocalLimitExec;
use crate::metrics::{MetricBuilder, MetricType};
use crate::projection::{
    EmbeddedProjection, ProjectionExec, ProjectionExpr, make_with_child,
    try_embed_projection, update_expr,
};
use crate::sort_pushdown::SortOrderPushdownResult;
use crate::statistics::{ChildStats, StatisticsArgs, StatisticsContext};
use crate::stream::EmptyRecordBatchStream;
use crate::{ChildrenPropertiesMode, ReplaceChildrenOptions, validate_child_count};
use crate::{
    DisplayFormatType, ExecutionPlan,
    metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RatioMetrics},
};

use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::config::ConfigOptions;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DataFusionError, Result, ScalarValue, internal_datafusion_err, internal_err,
    plan_err, project_schema,
};
use datafusion_execution::TaskContext;
use datafusion_expr::Operator;
use datafusion_physical_expr::equivalence::ProjectionMapping;
use datafusion_physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, lit,
};
use datafusion_physical_expr::intervals::utils::check_statistics_support;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{
    AcrossPartitions, AnalysisContext, ConstExpr, ExprBoundaries, PhysicalExpr, analyze,
    conjunction, conjunction_opt, split_conjunction,
};

use datafusion_physical_expr_common::physical_expr::fmt_sql;
use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;
use futures::stream::{Stream, StreamExt};
use log::trace;

const FILTER_EXEC_DEFAULT_SELECTIVITY: u8 = 20;
const FILTER_EXEC_DEFAULT_BATCH_SIZE: usize = 8192;

/// FilterExec evaluates a boolean predicate against all input batches to determine which rows to
/// include in its output batches.
#[derive(Debug, Clone)]
pub struct FilterExec {
    /// The expression to filter on. This expression must evaluate to a boolean value.
    predicate: Arc<dyn PhysicalExpr>,
    /// The input plan
    input: Arc<dyn ExecutionPlan>,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    /// Selectivity for statistics. 0 = no rows, 100 = all rows
    default_selectivity: u8,
    /// Properties equivalence properties, partitioning, etc.
    cache: Arc<PlanProperties>,
    /// The projection indices of the columns in the output schema of join
    projection: Option<ProjectionRef>,
    /// Target batch size for output batches
    batch_size: usize,
    /// Number of rows to fetch
    fetch: Option<usize>,
}

/// Builder for [`FilterExec`] to set optional parameters
pub struct FilterExecBuilder {
    predicate: Arc<dyn PhysicalExpr>,
    input: Arc<dyn ExecutionPlan>,
    projection: Option<ProjectionRef>,
    default_selectivity: u8,
    batch_size: usize,
    fetch: Option<usize>,
}

impl FilterExecBuilder {
    /// Create a new builder with required parameters (predicate and input)
    pub fn new(predicate: Arc<dyn PhysicalExpr>, input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            predicate,
            input,
            projection: None,
            default_selectivity: FILTER_EXEC_DEFAULT_SELECTIVITY,
            batch_size: FILTER_EXEC_DEFAULT_BATCH_SIZE,
            fetch: None,
        }
    }

    /// Set the input execution plan
    pub fn with_input(mut self, input: Arc<dyn ExecutionPlan>) -> Self {
        self.input = input;
        self
    }

    /// Set the predicate expression
    pub fn with_predicate(mut self, predicate: Arc<dyn PhysicalExpr>) -> Self {
        self.predicate = predicate;
        self
    }

    /// Set the projection, composing with any existing projection.
    ///
    /// If a projection is already set, the new projection indices are mapped
    /// through the existing projection. For example, if the current projection
    /// is `[0, 2, 3]` and `apply_projection(Some(vec![0, 2]))` is called, the
    /// resulting projection will be `[0, 3]` (indices 0 and 2 of `[0, 2, 3]`).
    ///
    /// If no projection is currently set, the new projection is used directly.
    /// If `None` is passed, the projection is cleared.
    pub fn apply_projection(self, projection: Option<Vec<usize>>) -> Result<Self> {
        let projection = projection.map(Into::into);
        self.apply_projection_by_ref(projection.as_ref())
    }

    /// The same as [`Self::apply_projection`] but takes projection shared reference.
    pub fn apply_projection_by_ref(
        mut self,
        projection: Option<&ProjectionRef>,
    ) -> Result<Self> {
        // Check if the projection is valid against current output schema
        can_project(&self.input.schema(), projection.map(AsRef::as_ref))?;
        self.projection = combine_projections(projection, self.projection.as_ref())?;
        Ok(self)
    }

    /// Set the default selectivity
    pub fn with_default_selectivity(mut self, default_selectivity: u8) -> Self {
        self.default_selectivity = default_selectivity;
        self
    }

    /// Set the batch size
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Set the fetch limit
    pub fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Build the FilterExec, computing properties once with all configured parameters
    pub fn build(self) -> Result<FilterExec> {
        if self.batch_size == 0 {
            return plan_err!("FilterExec: batch_size must be greater than 0");
        }

        // Validate predicate type
        match self.predicate.data_type(self.input.schema().as_ref())? {
            DataType::Boolean => {}
            other => {
                return plan_err!(
                    "Filter predicate must return BOOLEAN values, got {other:?}"
                );
            }
        }

        // Validate selectivity
        if self.default_selectivity > 100 {
            return plan_err!(
                "Default filter selectivity value needs to be less than or equal to 100"
            );
        }

        // Validate projection if provided
        can_project(&self.input.schema(), self.projection.as_deref())?;

        // Compute properties once with all parameters
        let cache = FilterExec::compute_properties(
            &self.input,
            &self.predicate,
            self.default_selectivity,
            self.projection.as_deref(),
        )?;

        Ok(FilterExec {
            predicate: self.predicate,
            input: self.input,
            metrics: ExecutionPlanMetricsSet::new(),
            default_selectivity: self.default_selectivity,
            cache: Arc::new(cache),
            projection: self.projection,
            batch_size: self.batch_size,
            fetch: self.fetch,
        })
    }
}

impl From<&FilterExec> for FilterExecBuilder {
    fn from(exec: &FilterExec) -> Self {
        Self {
            predicate: Arc::clone(&exec.predicate),
            input: Arc::clone(&exec.input),
            projection: exec.projection.clone(),
            default_selectivity: exec.default_selectivity,
            batch_size: exec.batch_size,
            fetch: exec.fetch,
            // We could cache / copy over PlanProperties
            // here but that would require invalidating them in FilterExecBuilder::apply_projection, etc.
            // and currently every call to this method ends up invalidating them anyway.
            // If useful this can be added in the future as a non-breaking change.
        }
    }
}

impl FilterExec {
    /// Create a FilterExec on an input using the builder pattern
    pub fn try_new(
        predicate: Arc<dyn PhysicalExpr>,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Self> {
        FilterExecBuilder::new(predicate, input).build()
    }

    /// Get a batch size
    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Set the default selectivity
    pub fn with_default_selectivity(
        mut self,
        default_selectivity: u8,
    ) -> Result<Self, DataFusionError> {
        if default_selectivity > 100 {
            return plan_err!(
                "Default filter selectivity value needs to be less than or equal to 100"
            );
        }
        self.default_selectivity = default_selectivity;
        Ok(self)
    }

    /// Return new instance of [FilterExec] with the given projection.
    ///
    /// # Deprecated
    /// Use [`FilterExecBuilder::apply_projection`] instead
    #[deprecated(
        since = "52.0.0",
        note = "Use FilterExecBuilder::apply_projection instead"
    )]
    pub fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        let builder = FilterExecBuilder::from(self);
        builder.apply_projection(projection)?.build()
    }

    /// Set the batch size
    pub fn with_batch_size(&self, batch_size: usize) -> Result<Self> {
        if batch_size == 0 {
            return plan_err!("FilterExec: batch_size must be greater than 0");
        }
        Ok(Self {
            predicate: Arc::clone(&self.predicate),
            input: Arc::clone(&self.input),
            metrics: self.metrics.clone(),
            default_selectivity: self.default_selectivity,
            cache: Arc::clone(&self.cache),
            projection: self.projection.clone(),
            batch_size,
            fetch: self.fetch,
        })
    }

    /// The expression to filter on. This expression must evaluate to a boolean value.
    pub fn predicate(&self) -> &Arc<dyn PhysicalExpr> {
        &self.predicate
    }

    /// The input plan
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The default selectivity
    pub fn default_selectivity(&self) -> u8 {
        self.default_selectivity
    }

    /// Describe which parent filters (in this node's output coordinates) can
    /// be forwarded to the input, remapped into input coordinates.
    ///
    /// With an embedded projection the output position `i` reads input column
    /// `projection[i]`; without one the positions are identical. Mapping by
    /// position keeps same-named input columns distinct.
    fn parent_filters_for_input(
        &self,
        parent_filters: &[Arc<dyn PhysicalExpr>],
    ) -> Result<ChildFilterDescription> {
        if parent_filters.is_empty() {
            return Ok(ChildFilterDescription::empty());
        }
        match self.projection.as_ref() {
            Some(projection) => ChildFilterDescription::from_child_with_column_mapping(
                parent_filters,
                projection.iter().copied().enumerate().collect(),
                self.input(),
            ),
            None => ChildFilterDescription::from_child(parent_filters, self.input()),
        }
    }

    /// Projection
    pub fn projection(&self) -> &Option<ProjectionRef> {
        &self.projection
    }

    /// Calculates `Statistics` for `FilterExec` by applying the filter's
    /// selectivity (estimated from interval analysis, string statistics, or the
    /// distinct values of an `IN` list column, with a configurable fallback) to
    /// the input statistics.
    ///
    /// The estimated output row count is used to keep the per-column statistics
    /// consistent with it:
    /// - distinct counts are capped at the estimated row count;
    /// - null counts for non-predicate columns are scaled by the selectivity
    ///   (assuming independence from the predicate) and capped at the estimated
    ///   row count, preserving an exact zero; predicate columns that are not
    ///   null-rejecting are only capped;
    /// - byte sizes (per column and total) are scaled by the selectivity, and
    ///   are an exact zero when the row count is an exact zero;
    /// - a column constrained to a single value (`col = literal`, or an
    ///   interval that collapses to one point) gets a distinct count of 1;
    /// - a column in a null-rejecting conjunct gets a null count of 0.
    ///
    /// When interval analysis applies, min/max are also tightened to the
    /// surviving value range.
    ///
    /// A bare `IS NULL` or `IS NOT NULL` check uses the column's null count
    /// when available. The result is exact only when the input row count and
    /// null count are both exact.
    ///
    /// A contradictory predicate (e.g. `a = 1 AND a = 2`) yields zero rows and
    /// empty-column statistics.
    pub(crate) fn statistics_helper(
        schema: &SchemaRef,
        input_stats: Statistics,
        predicate: &Arc<dyn PhysicalExpr>,
        default_selectivity: u8,
    ) -> Result<Statistics> {
        let null_check = null_check_column(predicate);
        if let Some((column, is_null)) = null_check
            && let Some(num_rows) = null_check_num_rows(&input_stats, column, is_null)
        {
            return Ok(null_check_statistics(
                input_stats,
                column,
                is_null,
                num_rows,
            ));
        }

        let (eq_columns, is_infeasible) = collect_equality_columns(predicate);

        let input_num_rows = input_stats.num_rows;
        let input_total_byte_size = input_stats.total_byte_size;

        // A column holding each of its values once, as a primary key or unique
        // constraint says, matches one row per value asked for. No selectivity
        // expresses that.
        let match_limit = unique_match_limit(predicate, &input_stats);

        let (selectivity, num_rows, mut column_statistics) = if is_infeasible {
            // Contradictory predicate: no rows survive.
            let cs = vec![empty_column_statistics(); input_stats.column_statistics.len()];
            (0.0, Precision::Exact(0), cs)
        } else {
            let null_rejecting_columns = collect_null_rejecting_columns(predicate);
            let predicate_columns: HashSet<usize> = collect_columns(predicate)
                .into_iter()
                .map(|column| column.index())
                .collect();

            let supports_intervals = |expr: &Arc<dyn PhysicalExpr>| {
                check_statistics_support(expr, schema)
                    && !has_decimal_equality(expr, schema)
            };
            let (interval_predicate, residual) = if supports_intervals(predicate) {
                (Some(Arc::clone(predicate)), vec![])
            } else if predicate
                .downcast_ref::<BinaryExpr>()
                .is_some_and(|binary| *binary.op() == Operator::And)
            {
                // Analyze the supported conjuncts together so that constraints
                // on the same column intersect before estimating selectivity.
                let (supported, residual): (Vec<_>, Vec<_>) =
                    split_conjunction(predicate)
                        .into_iter()
                        .partition(|expr| supports_intervals(expr));
                (conjunction_opt(supported.into_iter().cloned()), residual)
            } else {
                (None, vec![])
            };
            let analysis_ctx = if let Some(interval_predicate) = interval_predicate {
                let input_analysis_ctx = AnalysisContext::try_from_statistics(
                    schema,
                    &input_stats.column_statistics,
                )?;
                Some(analyze(&interval_predicate, input_analysis_ctx, schema)?)
            } else {
                None
            };

            // Interval analysis gives no selectivity when it cannot tell how
            // many values of a column in the predicate pass, e.g. for an
            // aggregate output without min/max, as in `HAVING sum(l_quantity)
            // > 300` in TPC-H Q18. The heuristic estimate below is used then,
            // while the analyzed bounds still narrow the column statistics.
            let (interval_selectivity, unestimated_conjuncts) = match analysis_ctx
                .as_ref()
                .and_then(|analysis_ctx| analysis_ctx.selectivity)
            {
                Some(selectivity) => (selectivity, residual),
                None => (1.0, split_conjunction(predicate)),
            };
            // Treat interval and residual estimates as independent even when
            // both constrain the same column.
            let selectivity = interval_selectivity
                * compute_fallback_selectivity(
                    &unestimated_conjuncts,
                    schema,
                    &input_stats,
                    default_selectivity,
                );
            let filtered_num_rows =
                input_num_rows.with_estimated_selectivity(selectivity);

            if let Some(analysis_ctx) = analysis_ctx {
                let cs = collect_new_statistics(
                    schema,
                    &input_stats.column_statistics,
                    analysis_ctx.boundaries,
                    selectivity,
                    &eq_columns,
                    &null_rejecting_columns,
                    &predicate_columns,
                    filtered_num_rows,
                );
                (selectivity, filtered_num_rows, cs)
            } else {
                let mut cs = input_stats.column_statistics;
                for (idx, col_stat) in cs.iter_mut().enumerate() {
                    // Read the null count before `to_inexact` demotes it, so an
                    // exact zero null count stays exact.
                    let input_null_count = col_stat.null_count;
                    *col_stat = std::mem::take(col_stat).to_inexact();
                    col_stat.byte_size = scale_byte_size_at_rows(
                        col_stat.byte_size,
                        selectivity,
                        filtered_num_rows,
                    );
                    col_stat.null_count = if null_rejecting_columns.contains(&idx) {
                        Precision::Exact(0)
                    } else if predicate_columns.contains(&idx) {
                        cap_at_rows(col_stat.null_count, filtered_num_rows)
                    } else {
                        scale_null_count_at_rows(
                            input_null_count,
                            selectivity,
                            filtered_num_rows,
                        )
                    };
                    col_stat.distinct_count = if eq_columns.contains(&idx) {
                        distinct_count_for_singleton_domain(filtered_num_rows)
                    } else {
                        cap_at_rows(col_stat.distinct_count, filtered_num_rows)
                    };
                }
                (selectivity, filtered_num_rows, cs)
            }
        };

        let num_rows = match (match_limit, num_rows.get_value()) {
            (Some(limit), Some(rows)) if *rows > limit => Precision::Inexact(limit),
            _ => num_rows,
        };
        let total_byte_size =
            scale_byte_size_at_rows(input_total_byte_size, selectivity, num_rows);
        if let Some((column, true)) = null_check
            && let Some(column_stats) = column_statistics.get_mut(column)
        {
            // These properties hold even when the input null count is unknown.
            set_all_null_column_statistics(column_stats, num_rows);
        }

        Ok(Statistics {
            num_rows,
            total_byte_size,
            column_statistics,
        })
    }

    /// Applies the filter's `fetch` to its output statistics for `partition`,
    /// or for all partitions when `partition` is `None`. The fetch stops each
    /// partition separately.
    #[inline]
    pub(crate) fn statistics_with_fetch(
        &self,
        stats: Statistics,
        partition: Option<usize>,
    ) -> Result<Statistics> {
        match self.fetch {
            Some(fetch) => self.statistics_under_fetch(stats, fetch, partition),
            None => Ok(stats),
        }
    }

    fn statistics_under_fetch(
        &self,
        stats: Statistics,
        fetch: usize,
        partition: Option<usize>,
    ) -> Result<Statistics> {
        if stats
            .num_rows
            .get_value()
            .is_some_and(|rows| *rows <= fetch)
        {
            // No partition reaches the fetch, so no rows are dropped.
            return Ok(stats);
        }
        let partitions = self.properties().partitioning.partition_count();
        let single = partition.is_some() || partitions <= 1;
        let bound = if single {
            fetch
        } else {
            fetch.saturating_mul(partitions)
        };
        let input_columns = stats.column_statistics.clone();
        let stats = if single {
            stats
        } else {
            // Any partition can hold more than `fetch` rows, so the total
            // under the fetch is only an estimate.
            stats.to_inexact()
        };

        let mut stats = stats.with_fetch(Some(bound), 0, 1)?;
        if stats.num_rows == Precision::Exact(0) {
            stats.total_byte_size = Precision::Exact(0);
            stats.column_statistics.fill(empty_column_statistics());
            return Ok(stats);
        }
        // A fetch only drops rows. A count that is exactly zero stays exact, and
        // so does a column with one value in every row while rows remain.
        for (column_stats, input) in stats.column_statistics.iter_mut().zip(input_columns)
        {
            if input.null_count == Precision::Exact(0) {
                if fetch > 0 && input.is_singleton() {
                    column_stats.min_value = input.min_value;
                    column_stats.max_value = input.max_value;
                    if input.distinct_count == Precision::Exact(1) {
                        column_stats.distinct_count = input.distinct_count;
                    }
                }
                column_stats.null_count = input.null_count;
            } else {
                column_stats.null_count =
                    cap_at_rows(column_stats.null_count, stats.num_rows);
            }
            if input.distinct_count == Precision::Exact(0) {
                column_stats.distinct_count = input.distinct_count;
            }
        }
        if let Some((column, true)) = null_check_column(self.predicate())
            && let Some(column_stats) = stats.column_statistics.get_mut(column)
        {
            // Every surviving row is still null after the fetch.
            column_stats.null_count = stats.num_rows;
        }
        Ok(stats)
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        predicate: &Arc<dyn PhysicalExpr>,
        default_selectivity: u8,
        projection: Option<&[usize]>,
    ) -> Result<PlanProperties> {
        // Combine the equal predicates with the input equivalence properties
        // to construct the equivalence properties:
        let schema = input.schema();
        let stats = Self::statistics_helper(
            &schema,
            Arc::unwrap_or_clone(
                StatisticsContext::new()
                    .compute(input.as_ref(), &StatisticsArgs::new())?,
            ),
            predicate,
            default_selectivity,
        )?;
        let mut eq_properties = input.equivalence_properties().clone();
        let (equal_pairs, _) = collect_columns_from_predicate_inner(predicate);
        for (lhs, rhs) in equal_pairs {
            eq_properties.add_equal_conditions(Arc::clone(lhs), Arc::clone(rhs))?
        }
        // Add the columns that have only one viable value (singleton) after
        // filtering to constants.
        let constants = collect_columns(predicate)
            .into_iter()
            .filter(|column| stats.column_statistics[column.index()].is_singleton())
            .map(|column| {
                let value = stats.column_statistics[column.index()]
                    .min_value
                    .get_value();
                let expr = Arc::new(column) as _;
                ConstExpr::new(expr, AcrossPartitions::Uniform(value.cloned()))
            });
        // This is for statistics
        eq_properties.add_constants(constants)?;
        // This is for logical constant (for example: a = '1', then a could be marked as a constant)
        // to do: how to deal with multiple situation to represent = (for example c1 between 0 and 0)
        eq_properties.add_constants(ConstExpr::collect_predicate_constants(
            input.equivalence_properties(),
            predicate,
        ))?;

        let mut output_partitioning = input.output_partitioning().clone();
        // If contains projection, update the PlanProperties.
        if let Some(projection) = projection {
            let schema = eq_properties.schema();
            let projection_mapping = ProjectionMapping::from_indices(projection, schema)?;
            let out_schema = project_schema(schema, Some(&projection))?;
            output_partitioning =
                output_partitioning.project(&projection_mapping, &eq_properties);
            eq_properties = eq_properties.project(&projection_mapping, out_schema);
        }

        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            input.pipeline_behavior(),
            input.boundedness(),
        ))
    }
}

impl DisplayAs for FilterExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let display_projections = if let Some(projection) =
                    self.projection.as_ref()
                {
                    format!(
                        ", projection=[{}]",
                        projection
                            .iter()
                            .map(|index| format!(
                                "{}@{}",
                                self.input.schema().fields().get(*index).unwrap().name(),
                                index
                            ))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                } else {
                    "".to_string()
                };
                let fetch = self
                    .fetch
                    .map_or_else(|| "".to_string(), |f| format!(", fetch={f}"));
                write!(
                    f,
                    "FilterExec: {}{}{}",
                    self.predicate, display_projections, fetch
                )
            }
            DisplayFormatType::TreeRender => {
                if let Some(fetch) = self.fetch {
                    writeln!(f, "fetch={fetch}")?;
                }
                write!(f, "predicate={}", fmt_sql(self.predicate.as_ref()))
            }
        }
    }
}

impl ExecutionPlan for FilterExec {
    fn name(&self) -> &'static str {
        "FilterExec"
    }

    /// Return a reference to Any that can be used for downcasting
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        crate::apply_expression_roots([&self.predicate], f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // Tell optimizer this operator doesn't reorder its input
        vec![true]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => Ok(Arc::new(Self {
                input: children.swap_remove(0),
                metrics: ExecutionPlanMetricsSet::new(),
                ..Self::clone(&*self)
            })),
            ChildrenPropertiesMode::Recompute => {
                let new_input = children.swap_remove(0);
                FilterExecBuilder::from(&*self)
                    .with_input(new_input)
                    .build()
                    .map(|e| Arc::new(e) as _)
            }
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        trace!(
            "Start FilterExec::execute for partition {} of context session_id {} and task_id {:?}",
            partition,
            context.session_id(),
            context.task_id()
        );
        let metrics = FilterExecMetrics::new(&self.metrics, partition);
        Ok(Box::pin(FilterExecStream {
            schema: self.schema(),
            predicate: Arc::clone(&self.predicate),
            input: self.input.execute(partition, context)?,
            metrics,
            projection: self.projection.clone(),
            batch_coalescer: LimitedBatchCoalescer::new(
                self.schema(),
                self.batch_size,
                self.fetch,
            ),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    /// The output statistics of a filtering operation can be estimated if the
    /// predicate's selectivity value can be determined for the incoming data.
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let input_stats = input_stats[0].as_ref().clone();
        let stats = Self::statistics_helper(
            &self.input.schema(),
            input_stats,
            self.predicate(),
            self.default_selectivity,
        )?;
        let stats = self.statistics_with_fetch(stats, args.partition())?;
        Ok(Arc::new(stats.project(self.projection.as_ref())))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }

    /// Tries to swap `projection` with its input (`filter`). If possible, performs
    /// the swap and returns [`FilterExec`] as the top plan. Otherwise, returns `None`.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // If the projection does not narrow the schema, we should not try to push it down:
        if projection.expr().len() < projection.input().schema().fields().len() {
            // Each column in the predicate expression must exist after the projection.
            if let Some(new_predicate) =
                update_expr(self.predicate(), projection.expr(), false)?
            {
                return FilterExecBuilder::from(self)
                    .with_input(make_with_child(projection, self.input())?)
                    .with_predicate(new_predicate)
                    // The original FilterExec projection referenced columns from its old
                    // input. After the swap the new input is the ProjectionExec which
                    // already handles column selection, so clear the projection here.
                    .apply_projection(None)?
                    .build()
                    .map(|e| Some(Arc::new(e) as _));
            }
        }
        try_embed_projection(projection, self)
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        let mut child = self.parent_filters_for_input(&parent_filters);
        if phase == FilterPushdownPhase::Pre {
            child = child.map(|child| {
                child.with_self_filters(
                    split_conjunction(&self.predicate)
                        .into_iter()
                        .cloned()
                        .collect(),
                )
            });
        }
        child.map(|child| FilterDescription::new().with_child(child))
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if phase != FilterPushdownPhase::Pre {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }
        // We absorb any parent filters that were not handled by our children
        let mut unsupported_parent_filters: Vec<Arc<dyn PhysicalExpr>> =
            child_pushdown_result
                .parent_filters
                .iter()
                .filter_map(|f| {
                    matches!(f.all(), PushedDown::No).then_some(Arc::clone(&f.filter))
                })
                .collect();

        // If this FilterExec has a projection, the unsupported parent filters
        // are in the output schema (after projection) coordinates. We need to
        // remap them to the input schema coordinates before combining with self
        // filters. Map by position through the projection: the input may
        // contain several columns with the same name.
        if let Some(projection) = self.projection.as_ref()
            && !unsupported_parent_filters.is_empty()
        {
            let remapper = FilterRemapper::with_column_mapping(
                self.input().schema(),
                projection.iter().copied().enumerate().collect(),
            );
            unsupported_parent_filters = unsupported_parent_filters
                .into_iter()
                .map(|expr| {
                    remapper.try_remap(&expr)?.ok_or_else(|| {
                        internal_datafusion_err!(
                            "Parent filter {expr} references a column that is not in the FilterExec projection {projection:?}"
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?;
        }

        let unsupported_self_filters = child_pushdown_result
            .self_filters
            .first()
            .expect("we have exactly one child")
            .iter()
            .filter_map(|f| match f.discriminant {
                PushedDown::Yes => None,
                PushedDown::No => Some(&f.predicate),
            })
            .cloned();

        let unhandled_filters = unsupported_parent_filters
            .into_iter()
            .chain(unsupported_self_filters)
            .collect_vec();

        // If we have unhandled filters, we need to create a new FilterExec
        let filter_input = Arc::clone(self.input());
        let new_predicate = conjunction(unhandled_filters);
        let updated_node = if new_predicate.eq(&lit(true)) {
            // FilterExec is no longer needed, but we may need to leave a projection in place.
            // If this FilterExec had a fetch limit, propagate it to the child.
            // When the child also has a fetch, use the minimum of both to preserve
            // the tighter constraint.
            let filter_input = if let Some(outer_fetch) = self.fetch {
                let effective_fetch = match filter_input.fetch() {
                    Some(inner_fetch) => outer_fetch.min(inner_fetch),
                    None => outer_fetch,
                };
                match filter_input.with_fetch(Some(effective_fetch)) {
                    Some(node) => node,
                    None => Arc::new(LocalLimitExec::new(filter_input, effective_fetch)),
                }
            } else {
                filter_input
            };
            match self.projection().as_ref() {
                Some(projection_indices) => {
                    let filter_child_schema = filter_input.schema();
                    let proj_exprs = projection_indices
                        .iter()
                        .map(|p| {
                            let field = filter_child_schema.field(*p).clone();
                            ProjectionExpr {
                                expr: Arc::new(Column::new(field.name(), *p))
                                    as Arc<dyn PhysicalExpr>,
                                alias: field.name().to_string(),
                            }
                        })
                        .collect::<Vec<_>>();
                    Some(Arc::new(ProjectionExec::try_new(proj_exprs, filter_input)?)
                        as Arc<dyn ExecutionPlan>)
                }
                None => {
                    // No projection needed, just return the input
                    Some(filter_input)
                }
            }
        } else if new_predicate.eq(&self.predicate) {
            // The new predicate is the same as our current predicate
            None
        } else {
            // Create a new FilterExec with the new predicate, preserving the projection
            let new = FilterExec {
                predicate: Arc::clone(&new_predicate),
                input: Arc::clone(&filter_input),
                metrics: self.metrics.clone(),
                default_selectivity: self.default_selectivity,
                cache: Arc::new(Self::compute_properties(
                    &filter_input,
                    &new_predicate,
                    self.default_selectivity,
                    self.projection.as_deref(),
                )?),
                projection: self.projection.clone(),
                batch_size: self.batch_size,
                fetch: self.fetch,
            };
            Some(Arc::new(new) as _)
        };

        Ok(FilterPushdownPropagation {
            filters: vec![PushedDown::Yes; child_pushdown_result.parent_filters.len()],
            updated_node,
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(Self {
            predicate: Arc::clone(&self.predicate),
            input: Arc::clone(&self.input),
            metrics: self.metrics.clone(),
            default_selectivity: self.default_selectivity,
            cache: Arc::clone(&self.cache),
            projection: self.projection.clone(),
            batch_size: self.batch_size,
            fetch,
        }))
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        if self.fetch.is_some() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }

        let child_order = match &self.projection {
            None => order.to_vec(),
            Some(projection) => {
                // Remap parent output column indices back to child input column indices
                let remapper = FilterRemapper::with_column_mapping(
                    self.input.schema(),
                    projection.iter().copied().enumerate().collect(),
                );
                let mut child_order = Vec::with_capacity(order.len());
                for sort_expr in order {
                    let Some(expr) = remapper.try_remap(&sort_expr.expr)? else {
                        return Ok(SortOrderPushdownResult::Unsupported);
                    };
                    child_order.push(PhysicalSortExpr {
                        expr,
                        options: sort_expr.options,
                    });
                }
                child_order
            }
        };

        self.input
            .try_pushdown_sort(&child_order)?
            .try_map(|new_input| {
                let new_filter = FilterExecBuilder::from(self)
                    .with_input(new_input)
                    .build()?;
                Ok(Arc::new(new_filter) as Arc<dyn ExecutionPlan>)
            })
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_common::utils::usize_to_wire;
        use datafusion_proto_models::protobuf;
        // Destructure exhaustively (no `..`) so that adding a field to
        // `FilterExec` is a compile error here until it is either serialized or
        // explicitly documented as not needing to be.
        let Self {
            predicate,
            input,
            // Runtime metrics, not part of the plan shape.
            metrics: _,
            default_selectivity,
            // Derived plan properties, recomputed on decode.
            cache: _,
            projection,
            batch_size,
            fetch,
        } = self;
        let input_node = ctx.encode_child(input)?;
        let expr = ctx.encode_expr(predicate)?;
        if *batch_size == 0 {
            return plan_err!("FilterExec: batch_size must be greater than 0");
        }
        let batch_size = usize_to_wire(*batch_size, "FilterExec", "batch_size")?;
        let fetch = fetch
            .map(|fetch| usize_to_wire(fetch, "FilterExec", "fetch"))
            .transpose()?;
        // The identity projection `[0, 1, ..., num_fields - 1]` is the
        // canonical wire representation of a full projection, so `None` is
        // encoded that way (and decodes back to `None`).
        let projection = if let Some(v) = projection {
            v.iter().map(|x| *x as u32).collect()
        } else {
            (0..input.schema().fields().len())
                .map(|i| i as u32)
                .collect()
        };
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Filter(Box::new(
                    protobuf::FilterExecNode {
                        input: Some(Box::new(input_node)),
                        expr: Some(expr),
                        default_filter_selectivity: *default_selectivity as u32,
                        projection,
                        batch_size,
                        fetch,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl FilterExec {
    /// Reconstruct a [`FilterExec`] from its protobuf representation.
    ///
    /// The exact inverse of [`ExecutionPlan::try_to_proto`]: it takes the whole
    /// [`PhysicalPlanNode`] so every plan's `try_from_proto` shares one signature.
    ///
    /// [`PhysicalPlanNode`]: datafusion_proto_models::protobuf::PhysicalPlanNode
    /// [`ExecutionPlan::try_to_proto`]: crate::ExecutionPlan::try_to_proto
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_common::utils::usize_from_wire;
        use datafusion_proto_models::protobuf;
        let filter_node = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Filter,
            "FilterExec",
        );
        // Destructure exhaustively so that a new field on `FilterExecNode` is a
        // compile error here rather than a silently dropped field.
        let protobuf::FilterExecNode {
            input,
            expr,
            default_filter_selectivity,
            projection,
            batch_size,
            fetch,
        } = &**filter_node;
        let input = ctx.decode_required_child(input.as_deref(), "FilterExec", "input")?;
        let predicate = ctx.decode_required_expr(
            expr.as_ref(),
            input.schema().as_ref(),
            "FilterExec",
            "expr",
        )?;
        let filter_selectivity = (*default_filter_selectivity).try_into();

        // `None` is encoded as the full identity projection. Reconstruct it only
        // when all input columns are present in order, leaving an empty list as
        // `Some(vec![])`.
        let num_fields = input.schema().fields().len();
        let mut is_full_projection = projection.len() == num_fields;
        let mut projection_vec: Vec<usize> = Vec::with_capacity(projection.len());
        for (i, idx) in projection.iter().enumerate() {
            let idx = *idx as usize;
            is_full_projection &= idx == i;
            projection_vec.push(idx);
        }
        let projection = if is_full_projection {
            None
        } else {
            Some(projection_vec)
        };
        // Proto3's zero default means "use the builder default."
        let batch_size = match *batch_size {
            0 => FILTER_EXEC_DEFAULT_BATCH_SIZE,
            batch_size => usize_from_wire(batch_size, "FilterExec", "batch_size")?,
        };
        let fetch = fetch
            .map(|f| usize_from_wire(f, "FilterExec", "fetch"))
            .transpose()?;
        let filter = FilterExecBuilder::new(predicate, input)
            .apply_projection(projection)?
            .with_batch_size(batch_size)
            .with_fetch(fetch)
            .build()?;
        match filter_selectivity {
            Ok(filter_selectivity) => Ok(Arc::new(
                filter.with_default_selectivity(filter_selectivity)?,
            )),
            Err(_) => Err(datafusion_common::internal_datafusion_err!(
                "filter_selectivity in PhysicalPlanNode is invalid"
            )),
        }
    }
}

impl EmbeddedProjection for FilterExec {
    fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        FilterExecBuilder::from(self)
            .apply_projection(projection)?
            .build()
    }
}

/// The most rows a filter can match, when it restricts a column holding each value
/// once to a fixed set of values: one row per value.
fn unique_match_limit(
    predicate: &Arc<dyn PhysicalExpr>,
    statistics: &Statistics,
) -> Option<usize> {
    let mut limit: Option<usize> = None;
    for expr in split_conjunction(predicate) {
        let Some((index, values)) = restricted_column(expr) else {
            continue;
        };
        let holds_once = statistics
            .column_statistics
            .get(index)
            .is_some_and(|column| holds_each_value_once(column, &statistics.num_rows));
        if !holds_once {
            continue;
        }
        limit = Some(limit.map_or(values, |limit: usize| limit.min(values)));
    }
    limit
}

/// The column an expression restricts to a fixed set of values, and how many values
/// that is. NULL is never one of them: it matches nothing.
fn restricted_column(expr: &Arc<dyn PhysicalExpr>) -> Option<(usize, usize)> {
    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        if in_list.negated() {
            return None;
        }
        let (index, values, _) = literal_in_list(in_list)?;
        return Some((index, values.len()));
    }

    let binary = expr.downcast_ref::<BinaryExpr>()?;
    if *binary.op() != Operator::Eq {
        return None;
    }
    let (column, literal) = match (
        binary.left().downcast_ref::<Column>(),
        binary.right().downcast_ref::<Column>(),
    ) {
        (Some(column), None) => (column, binary.right()),
        (None, Some(column)) => (column, binary.left()),
        _ => return None,
    };
    let value = literal.downcast_ref::<Literal>()?.value();
    (!value.is_null()).then_some((column.index(), 1))
}

/// The column a literal `IN` list tests, its distinct non-null values, and
/// whether the list holds a NULL. The list must test a bare column and hold
/// only literals.
#[allow(clippy::allow_attributes, clippy::mutable_key_type)] // ScalarValue has interior mutability but is intentionally used as hash key
fn literal_in_list(
    in_list: &InListExpr,
) -> Option<(usize, impl ExactSizeIterator<Item = &ScalarValue>, bool)> {
    let column = in_list.expr().downcast_ref::<Column>()?;
    let mut values = HashSet::with_capacity(in_list.len());
    let mut has_null = false;
    for expr in in_list.list() {
        let value = expr.downcast_ref::<Literal>()?.value();
        if value.is_null() {
            has_null = true;
        } else {
            values.insert(value);
        }
    }
    Some((column.index(), values.into_iter(), has_null))
}

/// Whether the column has as many distinct values as it has non-null rows, so each
/// value appears once.
fn holds_each_value_once(column: &ColumnStatistics, num_rows: &Precision<usize>) -> bool {
    let (Some(rows), Some(distinct), Some(nulls)) = (
        num_rows.get_value(),
        column.distinct_count.get_value(),
        column.null_count.get_value(),
    ) else {
        return false;
    };
    distinct.saturating_add(*nulls) >= *rows
}

/// Heuristic selectivity for conjuncts without an interval estimate.
///
/// For string comparisons and `IN` lists on the same column, conservatively
/// use the smallest estimate so their shared NULL rejection is counted once.
/// For other equalities with a known column NDV, use `1 / NDV`, taking the
/// larger NDV when both sides have one. Apply the default selectivity once
/// for all conjuncts without an estimate.
fn compute_fallback_selectivity(
    conjuncts: &[&Arc<dyn PhysicalExpr>],
    schema: &Schema,
    input_stats: &Statistics,
    default_selectivity: u8,
) -> f64 {
    let default_selectivity = default_selectivity as f64 / 100.0;
    // Multiply column estimates in a stable order for reproducible rounding.
    let mut column_selectivities = BTreeMap::<usize, f64>::new();
    let mut selectivity = 1.0;
    let mut has_unhandled = false;

    for expr in conjuncts {
        if let Some((column, estimate)) =
            string_selectivity(expr, schema, input_stats, default_selectivity).or_else(
                || in_list_selectivity(expr.downcast_ref::<InListExpr>()?, input_stats),
            )
        {
            column_selectivities
                .entry(column)
                .and_modify(|current| *current = current.min(estimate))
                .or_insert(estimate);
            continue;
        }

        if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
            && *binary.op() == Operator::Eq
            && let Some(ndv) = [binary.left(), binary.right()]
                .into_iter()
                .filter_map(|operand| column_ndv(operand, &input_stats.column_statistics))
                .max()
        {
            selectivity *= 1.0 / ndv as f64;
        } else {
            has_unhandled = true;
        }
    }

    if has_unhandled {
        selectivity *= default_selectivity;
    }

    selectivity * column_selectivities.into_values().product::<f64>()
}

/// Returns true if `predicate` compares a decimal value with `=`.
///
/// Interval analysis estimates an equality from the number of values in the
/// column's range, and for a decimal that counts every step of its scale.
/// Decimal columns often hold far fewer distinct values. For example, TPC-DS
/// stores whole-hour time zone offsets in `ca_gmt_offset DECIMAL(5, 2)`:
/// `ca_gmt_offset = -5` matches over a third of the rows, but the range
/// [-10.00, -5.00] holds 501 values. These predicates keep the estimate they
/// had before interval analysis supported decimals.
fn has_decimal_equality(predicate: &Arc<dyn PhysicalExpr>, schema: &SchemaRef) -> bool {
    predicate
        .exists(|expr| {
            Ok(expr.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
                *binary.op() == Operator::Eq
                    && [binary.left(), binary.right()].iter().any(|side| {
                        side.data_type(schema)
                            .is_ok_and(|data_type| data_type.is_decimal())
                    })
            }))
        })
        .unwrap_or(false)
}

/// Extracts the NDV from a [`Column`] reference, if the expression is a bare
/// column and its statistics carry a positive distinct count.
fn column_ndv(
    expr: &Arc<dyn PhysicalExpr>,
    column_statistics: &[ColumnStatistics],
) -> Option<usize> {
    let col = expr.downcast_ref::<Column>()?;
    let stat = column_statistics.get(col.index())?;
    match stat.distinct_count {
        Precision::Exact(ndv) | Precision::Inexact(ndv) if ndv > 0 => Some(ndv),
        _ => None,
    }
}

/// Collects column equality information from `col = literal` predicates in a
/// conjunction.
///
/// Returns `(eq_columns, is_infeasible)`:
/// - `eq_columns`: set of column indices constrained to a single literal value.
/// - `is_infeasible`: `true` when the same column is equated to two different
///   non-null literals (e.g. `name = 'alice' AND name = 'bob'`), which is
///   always unsatisfiable.
///
/// Only AND conjunctions are traversed; OR is intentionally skipped
/// since `a = 1 OR a = 2` does not pin NDV to 1.
fn collect_equality_columns(predicate: &Arc<dyn PhysicalExpr>) -> (HashSet<usize>, bool) {
    let mut eq_values: HashMap<usize, ScalarValue> = HashMap::new();
    let mut infeasible = false;

    for expr in split_conjunction(predicate) {
        let Some(binary) = expr.downcast_ref::<BinaryExpr>() else {
            continue;
        };
        if *binary.op() != Operator::Eq {
            continue;
        }
        let left = binary.left();
        let right = binary.right();
        let pair = if let Some(col) = left.downcast_ref::<Column>()
            && let Some(lit) = right.downcast_ref::<Literal>()
            && !lit.value().is_null()
        {
            Some((col.index(), lit.value().clone()))
        } else if let Some(col) = right.downcast_ref::<Column>()
            && let Some(lit) = left.downcast_ref::<Literal>()
            && !lit.value().is_null()
        {
            Some((col.index(), lit.value().clone()))
        } else {
            None
        };

        if let Some((idx, value)) = pair {
            match eq_values.entry(idx) {
                Entry::Occupied(prev) => {
                    if *prev.get() != value {
                        infeasible = true;
                        break;
                    }
                }
                Entry::Vacant(slot) => {
                    slot.insert(value);
                }
            }
        }
    }

    (eq_values.into_keys().collect(), infeasible)
}

/// Collects columns that cannot be NULL in any surviving row.
///
/// A filter keeps only rows where the predicate is TRUE, so a column is
/// null-rejecting if some top-level AND conjunct evaluates to NULL or FALSE
/// whenever that column is NULL. These conjuncts are recognized:
///
/// - a binary operator that returns NULL on NULL input, applied directly to the
///   column (e.g. `a = 10`, `a < b`);
/// - a `LIKE` with the column as either operand (e.g. `a LIKE 'x%'`);
/// - a non-empty `IN` list that tests the column (e.g. `a NOT IN (1, 2)`);
/// - an `IS NOT NULL` check on the column (e.g. `a IS NOT NULL`).
///
/// This analysis is conservative; for example, OR clauses are not considered
/// null-rejecting, and neither are indirect operands like `a + 1 < 10`.
fn collect_null_rejecting_columns(predicate: &Arc<dyn PhysicalExpr>) -> HashSet<usize> {
    let mut columns = HashSet::new();

    for expr in split_conjunction(predicate) {
        // LIKE (including ILIKE and their negations) returns NULL if either
        // operand is NULL.
        if let Some(like) = expr.downcast_ref::<LikeExpr>() {
            for operand in [like.expr(), like.pattern()] {
                if let Some(col) = operand.downcast_ref::<Column>() {
                    columns.insert(col.index());
                }
            }
            continue;
        }

        // `NULL [NOT] IN (...)` is NULL unless the list is empty.
        if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
            if !in_list.is_empty()
                && let Some(col) = in_list.expr().downcast_ref::<Column>()
            {
                columns.insert(col.index());
            }
            continue;
        }

        // `col IS NOT NULL` keeps only rows where `col` is non-null.
        if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
            if let Some(col) = is_not_null.arg().downcast_ref::<Column>() {
                columns.insert(col.index());
            }
            continue;
        }

        // A binary operator that returns NULL on NULL input rejects rows where
        // a direct column operand is NULL.
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            if !binary.op().returns_null_on_null() {
                continue;
            }
            if let Some(col) = binary.left().downcast_ref::<Column>() {
                columns.insert(col.index());
            }
            if let Some(col) = binary.right().downcast_ref::<Column>() {
                columns.insert(col.index());
            }
        }
    }

    columns
}

/// Returns the column index and selectivity for a string comparison with a literal.
fn string_selectivity(
    predicate: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    input_stats: &Statistics,
    default_selectivity: f64,
) -> Option<(usize, f64)> {
    let (column, literal, negated, like) =
        if let Some(binary) = predicate.downcast_ref::<BinaryExpr>() {
            if !matches!(binary.op(), Operator::Eq | Operator::NotEq) {
                return None;
            }
            let operands = [
                (binary.left(), binary.right()),
                (binary.right(), binary.left()),
            ];
            let (column, literal) = operands.into_iter().find_map(|(left, right)| {
                Some((
                    left.downcast_ref::<Column>()?,
                    right.downcast_ref::<Literal>()?,
                ))
            })?;
            (column, literal, *binary.op() == Operator::NotEq, None)
        } else {
            let like = predicate.downcast_ref::<LikeExpr>()?;
            (
                like.expr().downcast_ref::<Column>()?,
                like.pattern().downcast_ref::<Literal>()?,
                like.negated(),
                Some(like),
            )
        };

    let index = column.index();
    if !matches!(
        schema.field(index).data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return None;
    }
    let Some(value) = literal.value().try_as_str()? else {
        // Both a comparison and its negation evaluate to NULL here.
        return Some((index, 0.0));
    };
    let column_stats = input_stats.column_statistics.get(index)?;
    let equality_selectivity = column_stats
        .distinct_count
        .get_value()
        .filter(|&&ndv| ndv > 0)
        .map_or(default_selectivity, |&ndv| 1.0 / ndv as f64);
    let positive_selectivity = match like {
        Some(like) => like_selectivity(
            value,
            like.case_insensitive(),
            equality_selectivity,
            default_selectivity,
        ),
        None => equality_selectivity,
    };
    let selectivity = if negated {
        1.0 - positive_selectivity
    } else {
        positive_selectivity
    };
    Some((
        index,
        scale_to_non_null_rows(
            selectivity,
            &input_stats.num_rows,
            &column_stats.null_count,
        ),
    ))
}

/// Applies a selectivity, complement included, within the non-null rows of
/// a column, not across all input rows. Unknown null counts use the usual
/// assumption of no nulls.
fn scale_to_non_null_rows(
    selectivity: f64,
    num_rows: &Precision<usize>,
    null_count: &Precision<usize>,
) -> f64 {
    match (num_rows.get_value(), null_count.get_value()) {
        (Some(&rows), Some(&nulls)) if rows > 0 => {
            rows.saturating_sub(nulls) as f64 * selectivity / rows as f64
        }
        (Some(0), _) => 0.0,
        _ => selectivity,
    }
}

/// Classifies a LIKE pattern without treating escaped wildcards as operators.
/// In the absence of string histograms, wildcard patterns use the configured
/// fallback, halved for each anchored end. Thus prefix/suffix patterns are
/// estimated to match fewer rows than an unanchored contains pattern. These are
/// heuristics, not bounds on the number of matches.
fn like_selectivity(
    pattern: &str,
    case_insensitive: bool,
    equality_selectivity: f64,
    default_selectivity: f64,
) -> f64 {
    let mut chars = pattern.chars();
    let mut has_wildcard = false;
    let mut all_percent = !pattern.is_empty();
    let mut starts_with_percent = false;
    let mut ends_with_percent = false;
    let mut first = true;
    while let Some(ch) = chars.next() {
        let percent = ch == '%';
        if ch == '\\' {
            // Arrow treats a trailing backslash as a literal backslash too.
            chars.next();
        } else if matches!(ch, '%' | '_') {
            has_wildcard = true;
        }
        all_percent &= percent;
        if first {
            starts_with_percent = percent;
            first = false;
        }
        ends_with_percent = percent;
    }
    if all_percent {
        1.0
    } else if !has_wildcard {
        // Case folding may merge several distinct input values, so the raw
        // NDV does not give the selectivity of a literal ILIKE pattern.
        if case_insensitive {
            default_selectivity
        } else {
            equality_selectivity
        }
    } else {
        let start_factor = if starts_with_percent { 1.0 } else { 0.5 };
        let end_factor = if ends_with_percent { 1.0 } else { 0.5 };
        default_selectivity * start_factor * end_factor
    }
}

/// Returns the column index and selectivity for `col [NOT] IN (literals)`.
/// The estimate uses the share of distinct values named by the list among
/// non-null rows. Lists without an estimate use the default.
///
/// Like an equality, each distinct value is assumed to hold the same number of
/// rows, and a listed value between the column's min and max is assumed to
/// occur in the column.
fn in_list_selectivity(
    in_list: &InListExpr,
    statistics: &Statistics,
) -> Option<(usize, f64)> {
    let (index, values, has_null) = literal_in_list(in_list)?;
    let column = statistics.column_statistics.get(index)?;
    // `col NOT IN (.., NULL)` is never TRUE: it is FALSE when `col` is listed
    // and NULL otherwise. A list of only NULLs matches nothing either.
    if has_null && (in_list.negated() || values.len() == 0) {
        return Some((index, 0.0));
    }
    let distinct = estimated_distinct_count(column, &statistics.num_rows)?;
    let listed = values.filter(|value| may_hold(column, value)).count();
    let matched = (listed as f64 / distinct as f64).min(1.0);
    let selectivity = if in_list.negated() {
        1.0 - matched
    } else {
        matched
    };
    Some((
        index,
        scale_to_non_null_rows(selectivity, &statistics.num_rows, &column.null_count),
    ))
}

/// The column's distinct count or, for integer and `Date32` columns without
/// one, the number of values from min to max. Never more than the non-null
/// rows, when they are known.
///
/// Other types do not use min and max: a float, decimal, `Date64`, or
/// timestamp range holds many more values than a column usually does.
fn estimated_distinct_count(
    column: &ColumnStatistics,
    num_rows: &Precision<usize>,
) -> Option<usize> {
    let distinct = match column.distinct_count {
        Precision::Exact(ndv) | Precision::Inexact(ndv) if ndv > 0 => ndv,
        _ => {
            let min = column.min_value.get_value()?;
            let max = column.max_value.get_value()?;
            let data_type = min.data_type();
            if !(data_type.is_integer() || data_type == DataType::Date32)
                || min.is_null()
                || max.is_null()
                || min > max
            {
                return None;
            }
            let span = max.distance_u64(min)?.saturating_add(1);
            usize::try_from(span).unwrap_or(usize::MAX)
        }
    };
    let non_null_rows = num_rows.get_value().map(|&rows| {
        rows.saturating_sub(column.null_count.get_value().copied().unwrap_or(0))
    });
    Some(match non_null_rows {
        Some(rows) if rows > 0 => distinct.min(rows),
        _ => distinct,
    })
}

/// Whether `value` can lie between the column's min and max. Values that
/// cannot be compared with a bound count as inside it.
fn may_hold(column: &ColumnStatistics, value: &ScalarValue) -> bool {
    // A typed NULL bound is unknown, not a bound: `Int32(NULL)` orders below
    // every value.
    let below_min = column
        .min_value
        .get_value()
        .is_some_and(|min| !min.is_null() && value < min);
    let above_max = column
        .max_value
        .get_value()
        .is_some_and(|max| !max.is_null() && value > max);
    !below_min && !above_max
}

/// Returns the checked column index, and whether the check is `IS NULL`, when
/// `predicate` is a bare `IS NULL` or `IS NOT NULL` check on a column.
pub(crate) fn null_check_column(
    predicate: &Arc<dyn PhysicalExpr>,
) -> Option<(usize, bool)> {
    let (arg, is_null) = if let Some(expr) = predicate.downcast_ref::<IsNullExpr>() {
        (expr.arg(), true)
    } else {
        let expr = predicate.downcast_ref::<IsNotNullExpr>()?;
        (expr.arg(), false)
    };
    Some((arg.downcast_ref::<Column>()?.index(), is_null))
}

/// Estimates the rows that pass a bare null check on `column` from the
/// column's null count. Checks on expressions or compound predicates still use
/// the usual filter estimation.
fn null_check_num_rows(
    input_stats: &Statistics,
    column: usize,
    is_null: bool,
) -> Option<Precision<usize>> {
    let mut null_count = input_stats.column_statistics.get(column)?.null_count;
    if !matches!(input_stats.num_rows, Precision::Exact(_)) {
        // Keep the filtered row estimate conservative when input rows are uncertain.
        null_count = null_count.to_inexact();
    }
    if let (Some(nulls), Some(rows)) =
        (null_count.get_value(), input_stats.num_rows.get_value())
        && nulls > rows
    {
        // Estimates can disagree, but filtering cannot add rows.
        null_count = input_stats.num_rows.to_inexact();
    }
    let num_rows = if input_stats.num_rows == Precision::Exact(0) {
        Precision::Exact(0)
    } else if is_null {
        null_count
    } else {
        input_stats.num_rows.sub(&null_count)
    };
    num_rows.get_value().is_some().then_some(num_rows)
}

/// Builds the statistics of a bare null check on `column` that keeps
/// `num_rows` of the input rows.
fn null_check_statistics(
    mut stats: Statistics,
    column: usize,
    is_null: bool,
    num_rows: Precision<usize>,
) -> Statistics {
    let input_rows = stats.num_rows;
    stats.num_rows = num_rows;
    if num_rows == Precision::Exact(0) {
        stats.total_byte_size = Precision::Exact(0);
        stats.column_statistics.fill(empty_column_statistics());
        return stats;
    }

    let selectivity = if num_rows.get_value() == Some(&0) {
        Some(0.0)
    } else if let (Some(&rows), Some(&input_rows)) =
        (num_rows.get_value(), input_rows.get_value())
        && input_rows > 0
    {
        Some(rows as f64 / input_rows as f64)
    } else {
        None
    };
    let scale_bytes = |bytes: Precision<usize>| {
        selectivity.map_or(Precision::Absent, |selectivity| {
            bytes.with_estimated_selectivity(selectivity)
        })
    };
    stats.total_byte_size = scale_bytes(stats.total_byte_size.to_inexact());
    for column_stats in &mut stats.column_statistics {
        // Read the null count before `to_inexact` demotes it, so an exact zero
        // null count stays exact.
        let input_null_count = column_stats.null_count;
        *column_stats = std::mem::take(column_stats).to_inexact();
        column_stats.null_count = match selectivity {
            Some(selectivity) => {
                scale_null_count_at_rows(input_null_count, selectivity, num_rows)
            }
            None if input_null_count == Precision::Exact(0) => Precision::Exact(0),
            None => cap_at_rows(input_null_count, num_rows),
        };
        column_stats.distinct_count = cap_at_rows(column_stats.distinct_count, num_rows);
        column_stats.byte_size = scale_bytes(column_stats.byte_size);
    }
    let column_stats = &mut stats.column_statistics[column];
    if is_null {
        set_all_null_column_statistics(column_stats, num_rows);
    } else {
        column_stats.null_count = Precision::Exact(0);
    }
    stats
}

/// Every row passing `IS NULL` is null, regardless of how rows were estimated.
fn set_all_null_column_statistics(
    column_stats: &mut ColumnStatistics,
    num_rows: Precision<usize>,
) {
    column_stats.null_count = num_rows;
    column_stats.distinct_count = Precision::Exact(0);
    column_stats.min_value = Precision::Absent;
    column_stats.max_value = Precision::Absent;
    column_stats.sum_value = Precision::Absent;
}

/// Column statistics of an exactly empty output: no nulls, distinct values or
/// bytes, and no value bounds.
fn empty_column_statistics() -> ColumnStatistics {
    ColumnStatistics {
        null_count: Precision::Exact(0),
        distinct_count: Precision::Exact(0),
        byte_size: Precision::Exact(0),
        ..ColumnStatistics::new_unknown()
    }
}

/// Converts an interval bound to a [`Precision`] value. NULL bounds (which
/// represent "unbounded" in the interval type) map to [`Precision::Absent`].
fn interval_bound_to_precision(
    bound: ScalarValue,
    is_exact: bool,
) -> Precision<ScalarValue> {
    if bound.is_null() {
        Precision::Absent
    } else if is_exact {
        Precision::Exact(bound)
    } else {
        Precision::Inexact(bound)
    }
}

/// Caps a row-bounded column statistic (a null count or distinct count) at the
/// filtered row count, since a column cannot have more nulls or distinct values
/// than it has rows. Known counts are demoted to inexact because a
/// filter-derived row bound is normally an estimate, the exception being an
/// exact zero, which proves the column is empty.
fn cap_at_rows(
    value: Precision<usize>,
    filtered_num_rows: Precision<usize>,
) -> Precision<usize> {
    match filtered_num_rows {
        Precision::Absent => value.to_inexact(),
        Precision::Exact(0) => Precision::Exact(0),
        rows => value.to_inexact().min(&rows),
    }
}

/// Scales a null count by the filter selectivity and caps it at the filtered
/// row count. An exact zero null count or an exact zero row count stays exact.
fn scale_null_count_at_rows(
    null_count: Precision<usize>,
    selectivity: f64,
    filtered_num_rows: Precision<usize>,
) -> Precision<usize> {
    if null_count == Precision::Exact(0) {
        Precision::Exact(0)
    } else {
        cap_at_rows(
            null_count.with_estimated_selectivity(selectivity),
            filtered_num_rows,
        )
    }
}

/// Scales a byte size by the filter selectivity. An exact zero row count means
/// the output is exactly empty, so the byte size is an exact zero too.
fn scale_byte_size_at_rows(
    byte_size: Precision<usize>,
    selectivity: f64,
    filtered_num_rows: Precision<usize>,
) -> Precision<usize> {
    if filtered_num_rows == Precision::Exact(0) {
        Precision::Exact(0)
    } else {
        byte_size.with_estimated_selectivity(selectivity)
    }
}

/// Returns the NDV for a column constrained to one non-null value (e.g.
/// `column = literal` or a singleton interval), derived from the filtered row
/// estimate: zero rows means zero distinct values, an exact positive row count
/// means exactly one, and an estimated or unknown row count means an inexact
/// one (the column could still be empty).
///
/// The caller is responsible for proving the singleton domain.
fn distinct_count_for_singleton_domain(
    filtered_num_rows: Precision<usize>,
) -> Precision<usize> {
    match filtered_num_rows {
        Precision::Exact(0) | Precision::Inexact(0) => filtered_num_rows,
        Precision::Exact(_) => Precision::Exact(1),
        // The row count is not known exactly, so the column could still be
        // empty (zero distinct values); report an inexact one.
        Precision::Inexact(_) | Precision::Absent => Precision::Inexact(1),
    }
}

/// Builds output column statistics from interval-analysis boundaries.
///
/// The interval bounds become min/max values, singleton intervals become
/// singleton NDV, and row-bounded counts are kept consistent with the filtered
/// row estimate.
#[expect(clippy::too_many_arguments)]
fn collect_new_statistics(
    schema: &SchemaRef,
    input_column_stats: &[ColumnStatistics],
    analysis_boundaries: Vec<ExprBoundaries>,
    selectivity: f64,
    eq_columns: &HashSet<usize>,
    null_rejecting_columns: &HashSet<usize>,
    predicate_columns: &HashSet<usize>,
    filtered_num_rows: Precision<usize>,
) -> Vec<ColumnStatistics> {
    analysis_boundaries
        .into_iter()
        .enumerate()
        .map(
            |(
                idx,
                ExprBoundaries {
                    interval,
                    distinct_count,
                    ..
                },
            )| {
                let Some(interval) = interval else {
                    // If the interval is `None`, we can say that there are no rows.
                    // Use a typed null to preserve the column's data type, so that
                    // downstream interval analysis can still intersect intervals
                    // of the same type.
                    let typed_null = ScalarValue::try_from(schema.field(idx).data_type())
                        .unwrap_or(ScalarValue::Null);
                    return ColumnStatistics {
                        null_count: Precision::Exact(0),
                        max_value: Precision::Exact(typed_null.clone()),
                        min_value: Precision::Exact(typed_null.clone()),
                        sum_value: Precision::Exact(typed_null),
                        distinct_count: Precision::Exact(0),
                        byte_size: Precision::Exact(0),
                    };
                };
                let (lower, upper) = interval.into_bounds();
                let is_single_value =
                    !lower.is_null() && !upper.is_null() && lower == upper;
                let min_value = interval_bound_to_precision(lower, is_single_value);
                let max_value = interval_bound_to_precision(upper, is_single_value);

                // Distinct and null counts cannot exceed the number of rows
                // that survive the filter. Singleton intervals and
                // null-rejecting predicates provide tighter bounds.
                let capped_distinct_count =
                    if is_single_value || eq_columns.contains(&idx) {
                        distinct_count_for_singleton_domain(filtered_num_rows)
                    } else {
                        cap_at_rows(distinct_count, filtered_num_rows)
                    };
                let null_count = if null_rejecting_columns.contains(&idx) {
                    Precision::Exact(0)
                } else if predicate_columns.contains(&idx) {
                    cap_at_rows(input_column_stats[idx].null_count, filtered_num_rows)
                } else {
                    scale_null_count_at_rows(
                        input_column_stats[idx].null_count,
                        selectivity,
                        filtered_num_rows,
                    )
                };
                let byte_size = scale_byte_size_at_rows(
                    input_column_stats[idx].byte_size,
                    selectivity,
                    filtered_num_rows,
                );
                ColumnStatistics {
                    null_count,
                    max_value,
                    min_value,
                    sum_value: Precision::Absent,
                    distinct_count: capped_distinct_count,
                    byte_size,
                }
            },
        )
        .collect()
}

/// The FilterExec streams wraps the input iterator and applies the predicate expression to
/// determine which rows to include in its output batches
struct FilterExecStream {
    /// Output schema after the projection
    schema: SchemaRef,
    /// The expression to filter on. This expression must evaluate to a boolean value.
    predicate: Arc<dyn PhysicalExpr>,
    /// The input partition to filter.
    input: SendableRecordBatchStream,
    /// Runtime metrics recording
    metrics: FilterExecMetrics,
    /// The projection indices of the columns in the input schema
    projection: Option<ProjectionRef>,
    /// Batch coalescer to combine small batches
    batch_coalescer: LimitedBatchCoalescer,
}

/// The metrics for `FilterExec`
struct FilterExecMetrics {
    /// Common metrics for most operators
    baseline_metrics: BaselineMetrics,
    /// Selectivity of the filter, calculated as output_rows / input_rows
    selectivity: RatioMetrics,
    // Remember to update `docs/source/user-guide/metrics.md` when adding new metrics,
    // or modifying metrics comments
}

impl FilterExecMetrics {
    pub fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            baseline_metrics: BaselineMetrics::new(metrics, partition),
            selectivity: MetricBuilder::new(metrics)
                .with_type(MetricType::Summary)
                .ratio_metrics("selectivity", partition),
        }
    }
}

pub fn batch_filter(
    batch: &RecordBatch,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Result<RecordBatch> {
    filter_and_project(batch, predicate, None)
}

fn filter_and_project(
    batch: &RecordBatch,
    predicate: &Arc<dyn PhysicalExpr>,
    projection: Option<&[usize]>,
) -> Result<RecordBatch> {
    predicate
        .evaluate(batch)
        .and_then(|v| v.into_array(batch.num_rows()))
        .and_then(|array| {
            Ok(match (as_boolean_array(&array), projection) {
                // Apply filter array to record batch
                (Ok(filter_array), None) => filter_record_batch(batch, filter_array)?,
                (Ok(filter_array), Some(projection)) => {
                    let projected_batch = batch.project(projection)?;
                    filter_record_batch(&projected_batch, filter_array)?
                }
                (Err(_), _) => {
                    return internal_err!(
                        "Cannot create filter_array from non-boolean predicates"
                    );
                }
            })
        })
}

impl Stream for FilterExecStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let elapsed_compute = self.metrics.baseline_metrics.elapsed_compute().clone();
        loop {
            // If there is a completed batch ready, return it
            if let Some(batch) = self.batch_coalescer.next_completed_batch() {
                self.metrics.selectivity.add_part(batch.num_rows());
                let poll = Poll::Ready(Some(Ok(batch)));
                return self.metrics.baseline_metrics.record_poll(poll);
            }

            if self.batch_coalescer.is_finished() {
                // If input is done and no batches are ready, return None to signal end of stream.
                return Poll::Ready(None);
            }

            // Attempt to pull the next batch from the input stream.
            match ready!(self.input.poll_next_unpin(cx)) {
                None => {
                    self.batch_coalescer.finish()?;
                    // Release the input pipeline's resources.
                    let input_schema = self.input.schema();
                    self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
                    // continue draining the coalescer
                }
                Some(Ok(batch)) => {
                    let timer = elapsed_compute.timer();
                    let status = self.predicate.as_ref()
                        .evaluate(&batch)
                        .and_then(|v| v.into_array(batch.num_rows()))
                        .and_then(|array| {
                            Ok(match self.projection.as_ref()  {
                                Some(projection) => {
                                    let projected_batch = batch.project(projection)?;
                                    (array, projected_batch)
                                },
                                None => (array, batch)
                            })
                        }).and_then(|(array, batch)| {
                            match as_boolean_array(&array) {
                                Ok(filter_array) => {
                                    self.metrics.selectivity.add_total(batch.num_rows());
                                    let state = self.batch_coalescer.push_batch_with_filter(batch, filter_array)?;
                                    Ok(state)
                                }
                                Err(_) => {
                                    internal_err!(
                                        "Cannot create filter_array from non-boolean predicates"
                                    )
                                }
                            }
                        })?;
                    timer.done();

                    match status {
                        PushBatchStatus::Continue => {
                            // Keep pushing more batches
                        }
                        PushBatchStatus::LimitReached => {
                            // limit was reached, so stop early
                            self.batch_coalescer.finish()?;
                            // Release the input pipeline's resources.
                            let input_schema = self.input.schema();
                            self.input =
                                Box::pin(EmptyRecordBatchStream::new(input_schema));
                            // continue draining the coalescer
                        }
                    }
                }

                // Error case
                other => return Poll::Ready(other),
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Same number of record batches
        self.input.size_hint()
    }
}
impl RecordBatchStream for FilterExecStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Return the equals Column-Pairs and Non-equals Column-Pairs
#[deprecated(
    since = "51.0.0",
    note = "This function will be internal in the future"
)]
pub fn collect_columns_from_predicate(
    predicate: &'_ Arc<dyn PhysicalExpr>,
) -> EqualAndNonEqual<'_> {
    collect_columns_from_predicate_inner(predicate)
}

fn collect_columns_from_predicate_inner(
    predicate: &'_ Arc<dyn PhysicalExpr>,
) -> EqualAndNonEqual<'_> {
    let mut eq_predicate_columns = Vec::<PhysicalExprPairRef>::new();
    let mut ne_predicate_columns = Vec::<PhysicalExprPairRef>::new();

    let predicates = split_conjunction(predicate);
    for p in predicates {
        if let Some(binary) = p.downcast_ref::<BinaryExpr>() {
            // Only extract pairs where at least one side is a Column reference.
            // Pairs like `complex_expr = literal` should not create equivalence
            // classes — the literal could appear in many unrelated expressions
            // (e.g. sort keys), and normalize_expr's deep traversal would
            // replace those occurrences with the complex expression, corrupting
            // sort orderings. Constant propagation for such pairs is handled
            // separately by `extend_constants`.
            let has_direct_column_operand =
                binary.left().downcast_ref::<Column>().is_some()
                    || binary.right().downcast_ref::<Column>().is_some();
            if !has_direct_column_operand {
                continue;
            }
            match binary.op() {
                Operator::Eq => {
                    eq_predicate_columns.push((binary.left(), binary.right()))
                }
                Operator::NotEq => {
                    ne_predicate_columns.push((binary.left(), binary.right()))
                }
                _ => {}
            }
        }
    }

    (eq_predicate_columns, ne_predicate_columns)
}

/// Pair of `Arc<dyn PhysicalExpr>`s
pub type PhysicalExprPairRef<'a> = (&'a Arc<dyn PhysicalExpr>, &'a Arc<dyn PhysicalExpr>);

/// The equals Column-Pairs and Non-equals Column-Pairs in the Predicates
pub type EqualAndNonEqual<'a> =
    (Vec<PhysicalExprPairRef<'a>>, Vec<PhysicalExprPairRef<'a>>);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::collect;
    use crate::empty::EmptyExec;
    use crate::expressions::*;
    use crate::statistics::{StatisticsArgs, StatisticsContext};
    use crate::test;
    use crate::test::exec::StatisticsExec;
    use arrow::array::Int32Array;
    use arrow::datatypes::{Field, UnionFields, UnionMode};

    #[tokio::test]
    async fn test_filter_exec_fetch_truncates_within_selected_rows() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )?;
        let input = test::TestMemoryExec::try_new_exec(
            &[vec![batch]],
            Arc::clone(&schema),
            None,
        )?;
        let predicate = binary(col("i", &schema)?, Operator::GtEq, lit(2i32), &schema)?;
        let filter = Arc::new(
            FilterExecBuilder::new(predicate, input)
                .with_fetch(Some(3))
                .build()?,
        );

        let task_ctx = Arc::new(TaskContext::default());
        let batches = collect(filter.execute(0, task_ctx)?).await?;
        let values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(values, vec![2, 3, 4]);
        Ok(())
    }

    #[test]
    fn filter_rejects_zero_batch_size() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        assert!(
            FilterExecBuilder::new(lit(true), Arc::clone(&input))
                .with_batch_size(0)
                .build()
                .is_err()
        );

        let filter = FilterExec::try_new(lit(true), input)?;
        assert!(filter.with_batch_size(0).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn collect_columns_predicates() -> Result<()> {
        let schema = test::aggr_test_schema();
        let predicate: Arc<dyn PhysicalExpr> = binary(
            binary(
                binary(col("c2", &schema)?, Operator::GtEq, lit(1u32), &schema)?,
                Operator::And,
                binary(col("c2", &schema)?, Operator::Eq, lit(4u32), &schema)?,
                &schema,
            )?,
            Operator::And,
            binary(
                binary(
                    col("c2", &schema)?,
                    Operator::Eq,
                    col("c9", &schema)?,
                    &schema,
                )?,
                Operator::And,
                binary(
                    col("c1", &schema)?,
                    Operator::NotEq,
                    col("c13", &schema)?,
                    &schema,
                )?,
                &schema,
            )?,
            &schema,
        )?;

        let (equal_pairs, ne_pairs) = collect_columns_from_predicate_inner(&predicate);
        assert_eq!(2, equal_pairs.len());
        assert!(equal_pairs[0].0.eq(&col("c2", &schema)?));
        assert!(equal_pairs[0].1.eq(&lit(4u32)));

        assert!(equal_pairs[1].0.eq(&col("c2", &schema)?));
        assert!(equal_pairs[1].1.eq(&col("c9", &schema)?));

        assert_eq!(1, ne_pairs.len());
        assert!(ne_pairs[0].0.eq(&col("c1", &schema)?));
        assert!(ne_pairs[0].1.eq(&col("c13", &schema)?));

        Ok(())
    }

    /// An equality on a column that holds each value once matches one row at most,
    /// including on a type interval analysis cannot read, where the default
    /// selectivity would otherwise apply.
    #[tokio::test]
    async fn test_filter_statistics_equality_on_a_unique_column() -> Result<()> {
        let schema = Schema::new(vec![Field::new("id", DataType::Utf8, true)]);
        let unique = ColumnStatistics {
            null_count: Precision::Exact(0),
            distinct_count: Precision::Exact(100),
            ..Default::default()
        };
        let rows = |column: ColumnStatistics| -> Result<Precision<usize>> {
            let input = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows: Precision::Exact(100),
                    total_byte_size: Precision::Exact(800),
                    column_statistics: vec![column],
                },
                schema.clone(),
            ));
            let predicate =
                binary(col("id", &schema)?, Operator::Eq, lit("seven"), &schema)?;
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input)?);
            Ok(StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?
                .num_rows)
        };

        assert_eq!(rows(unique.clone())?, Precision::Inexact(1));

        // The nulls a unique column may repeat do not make it hold a value twice.
        assert_eq!(
            rows(ColumnStatistics {
                null_count: Precision::Exact(10),
                distinct_count: Precision::Exact(90),
                ..unique.clone()
            })?,
            Precision::Inexact(1)
        );

        // Without a distinct count, the default selectivity applies as before.
        assert_eq!(
            rows(ColumnStatistics {
                distinct_count: Precision::Absent,
                ..unique
            })?,
            Precision::Inexact(20)
        );

        Ok(())
    }

    /// Asking a unique column for three values matches three rows at most.
    #[tokio::test]
    async fn test_filter_statistics_in_list_on_a_unique_column() -> Result<()> {
        use datafusion_physical_expr::expressions::in_list;

        let schema = Schema::new(vec![Field::new("id", DataType::Utf8, true)]);
        let rows = |list: Vec<&str>, negated: bool| -> Result<Precision<usize>> {
            let input = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows: Precision::Exact(100),
                    total_byte_size: Precision::Exact(800),
                    column_statistics: vec![ColumnStatistics {
                        null_count: Precision::Exact(0),
                        distinct_count: Precision::Exact(100),
                        ..Default::default()
                    }],
                },
                schema.clone(),
            ));
            let predicate = in_list(
                col("id", &schema)?,
                list.into_iter().map(|value| lit(value) as _).collect(),
                &negated,
                &schema,
            )?;
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input)?);
            Ok(StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?
                .num_rows)
        };

        assert_eq!(rows(vec!["a", "b", "c"], false)?, Precision::Inexact(3));
        // Repeats ask for the same row twice.
        assert_eq!(rows(vec!["a", "b", "a"], false)?, Precision::Inexact(2));
        // `NOT IN` excludes one row for each distinct value it names.
        assert_eq!(rows(vec!["a", "b", "c"], true)?, Precision::Inexact(97));

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_basic_expr() -> Result<()> {
        // Table:
        //      a: min=1, max=100
        let bytes_per_row = 4;
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(100 * bytes_per_row),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // a <= 25
        let predicate: Arc<dyn PhysicalExpr> =
            binary(col("a", &schema)?, Operator::LtEq, lit(25i32), &schema)?;

        // WHERE a <= 25
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(25));
        assert_eq!(
            statistics.total_byte_size,
            Precision::Inexact(25 * bytes_per_row)
        );
        assert_eq!(
            statistics.column_statistics,
            vec![ColumnStatistics {
                // `a <= 25` rejects nulls, so the column has no surviving nulls.
                null_count: Precision::Exact(0),
                min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                max_value: Precision::Inexact(ScalarValue::Int32(Some(25))),
                ..Default::default()
            }]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_decimal_expr() -> Result<()> {
        // Table:
        //      a: Decimal128(15, 2), min=0.00, max=0.10
        let decimal = |v: i128| ScalarValue::Decimal128(Some(v), 15, 2);
        let schema =
            Schema::new(vec![Field::new("a", DataType::Decimal128(15, 2), false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1100),
                total_byte_size: Precision::Absent,
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(decimal(0)),
                    max_value: Precision::Inexact(decimal(10)),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // a >= 0.05 AND a < 0.08
        let predicate: Arc<dyn PhysicalExpr> = binary(
            binary(col("a", &schema)?, Operator::GtEq, lit(decimal(5)), &schema)?,
            Operator::And,
            binary(col("a", &schema)?, Operator::Lt, lit(decimal(8)), &schema)?,
            &schema,
        )?;

        // WHERE a >= 0.05 AND a < 0.08
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        // The strict bound tightens to 0.07, so [0.05, 0.07] keeps 3 of the 11
        // representable values in [0.00, 0.10].
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(300));
        assert_eq!(
            statistics.column_statistics,
            vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                min_value: Precision::Inexact(decimal(5)),
                max_value: Precision::Inexact(decimal(7)),
                ..Default::default()
            }]
        );

        Ok(())
    }

    /// Arithmetic changes the precision and scale of decimal results, so it must
    /// not narrow decimal columns: these predicates fall back to the default
    /// selectivity and keep the input bounds in the column's own type.
    #[tokio::test]
    async fn test_filter_statistics_decimal_arithmetic_expr() -> Result<()> {
        // Table:
        //      a: Decimal128(15, 2), min=1.00, max=10.00
        let decimal = |v: i128| ScalarValue::Decimal128(Some(v), 15, 2);
        let schema =
            Schema::new(vec![Field::new("a", DataType::Decimal128(15, 2), false)]);
        let input_stats = Statistics {
            num_rows: Precision::Inexact(1000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                min_value: Precision::Inexact(decimal(100)),
                max_value: Precision::Inexact(decimal(1000)),
                ..Default::default()
            }],
        };

        // a * 2.00 > 5.0000 and a - 2.00 > 5.00
        for (op, rhs) in [
            (Operator::Multiply, 50_000_i128), // 5.0000 at the product's scale 4
            (Operator::Minus, 500_i128),       // 5.00 at the difference's scale 2
        ] {
            let arithmetic =
                Arc::new(BinaryExpr::new(col("a", &schema)?, op, lit(decimal(200))))
                    as Arc<dyn PhysicalExpr>;
            let DataType::Decimal128(precision, scale) = arithmetic.data_type(&schema)?
            else {
                unreachable!()
            };
            let predicate = Arc::new(BinaryExpr::new(
                arithmetic,
                Operator::Gt,
                lit(ScalarValue::Decimal128(Some(rhs), precision, scale)),
            ));
            let input =
                Arc::new(StatisticsExec::new(input_stats.clone(), schema.clone()));
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input)?);

            let statistics = StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?;
            assert_eq!(statistics.num_rows, Precision::Inexact(200), "{op}");
            let column = &statistics.column_statistics[0];
            assert_eq!(column.min_value, Precision::Inexact(decimal(100)), "{op}");
            assert_eq!(column.max_value, Precision::Inexact(decimal(1000)), "{op}");
            for bound in [&column.min_value, &column.max_value] {
                let value = bound.get_value().unwrap();
                assert_eq!(value.data_type(), DataType::Decimal128(15, 2), "{op}");
            }
        }

        // Negation keeps the decimal type, so -a >= -5.00 still narrows `a` to
        // [1.00, 5.00]: 401 of the 901 representable values in [1.00, 10.00],
        // rounded up.
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(NegativeExpr::new(col("a", &schema)?)),
            Operator::GtEq,
            lit(decimal(-500)),
        ));
        let input = Arc::new(StatisticsExec::new(input_stats, schema.clone()));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(446));
        let column = &statistics.column_statistics[0];
        assert_eq!(column.min_value, Precision::Inexact(decimal(100)));
        assert_eq!(column.max_value, Precision::Inexact(decimal(500)));

        Ok(())
    }

    /// Interval analysis cannot tell how many values of a column without
    /// min/max statistics, such as an aggregate output, pass a predicate.
    /// Predicates on such columns use the default selectivity.
    #[tokio::test]
    async fn test_filter_statistics_without_bounds() -> Result<()> {
        // Table:
        //      a: Decimal128(15, 2), bounds vary per case
        //      b: Int32, min=0, max=99
        //      c: Int64, bounds vary per case
        let decimal = |v: i128| ScalarValue::Decimal128(Some(v), 15, 2);
        let schema = Schema::new(vec![
            Field::new("a", DataType::Decimal128(15, 2), true),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int64, true),
        ]);
        let b_stats = ColumnStatistics {
            min_value: Precision::Inexact(ScalarValue::Int32(Some(0))),
            max_value: Precision::Inexact(ScalarValue::Int32(Some(99))),
            ..Default::default()
        };

        // a > 3.00
        let a_gt = binary(col("a", &schema)?, Operator::Gt, lit(decimal(300)), &schema)?;
        // c > 3
        let c_gt = binary(col("c", &schema)?, Operator::Gt, lit(3i64), &schema)?;
        // b < 50 AND a > 3.00
        let b_lt_and_a_gt = binary(
            binary(col("b", &schema)?, Operator::Lt, lit(50i32), &schema)?,
            Operator::And,
            Arc::clone(&a_gt),
            &schema,
        )?;

        for (a_stats, c_stats) in [
            (
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ),
            // Only a lower bound
            (
                ColumnStatistics {
                    min_value: Precision::Inexact(decimal(100)),
                    ..Default::default()
                },
                ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(1))),
                    ..Default::default()
                },
            ),
            // Null bounds
            (
                ColumnStatistics {
                    min_value: Precision::Exact(ScalarValue::Decimal128(None, 15, 2)),
                    max_value: Precision::Exact(ScalarValue::Decimal128(None, 15, 2)),
                    ..Default::default()
                },
                ColumnStatistics {
                    min_value: Precision::Exact(ScalarValue::Int64(None)),
                    max_value: Precision::Exact(ScalarValue::Int64(None)),
                    ..Default::default()
                },
            ),
        ] {
            for predicate in [&a_gt, &c_gt, &b_lt_and_a_gt] {
                let input = Arc::new(StatisticsExec::new(
                    Statistics {
                        num_rows: Precision::Inexact(1000),
                        total_byte_size: Precision::Absent,
                        column_statistics: vec![
                            a_stats.clone(),
                            b_stats.clone(),
                            c_stats.clone(),
                        ],
                    },
                    schema.clone(),
                ));
                let filter: Arc<dyn ExecutionPlan> =
                    Arc::new(FilterExec::try_new(Arc::clone(predicate), input)?);
                let statistics = StatisticsContext::new()
                    .compute(filter.as_ref(), &StatisticsArgs::new())?;
                assert_eq!(statistics.num_rows, Precision::Inexact(200), "{predicate}");
            }
        }

        Ok(())
    }

    /// Equality on a decimal column keeps the estimate it had before decimals
    /// were analyzed: 1 / NDV when the distinct count is known, otherwise the
    /// default selectivity. Ranges on the same column still use interval
    /// analysis.
    #[tokio::test]
    async fn test_filter_statistics_decimal_equality() -> Result<()> {
        // Table:
        //      a: Decimal128(5, 2), min=-10.00, max=-5.00
        let decimal = |v: i128| ScalarValue::Decimal128(Some(v), 5, 2);
        let schema =
            Schema::new(vec![Field::new("a", DataType::Decimal128(5, 2), false)]);
        let a_stats = ColumnStatistics {
            min_value: Precision::Inexact(decimal(-1000)),
            max_value: Precision::Inexact(decimal(-500)),
            ..Default::default()
        };
        // a = -5.00
        let a_eq = binary(
            col("a", &schema)?,
            Operator::Eq,
            lit(decimal(-500)),
            &schema,
        )?;
        // a >= -6.00
        let a_gt_eq = binary(
            col("a", &schema)?,
            Operator::GtEq,
            lit(decimal(-600)),
            &schema,
        )?;

        let cases = [
            // The default 20%, not 1 of the 501 values in [-10.00, -5.00]
            (a_stats.clone(), Arc::clone(&a_eq), 200),
            // 1 of 6 distinct values, rounded up
            (
                ColumnStatistics {
                    distinct_count: Precision::Inexact(6),
                    ..a_stats.clone()
                },
                Arc::clone(&a_eq),
                167,
            ),
            // 101 of the 501 values in the range, rounded up
            (a_stats, a_gt_eq, 202),
        ];
        for (a_stats, predicate, expected_rows) in cases {
            let input = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows: Precision::Inexact(1000),
                    total_byte_size: Precision::Absent,
                    column_statistics: vec![a_stats],
                },
                schema.clone(),
            ));
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(Arc::clone(&predicate), input)?);
            let statistics = StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?;
            assert_eq!(
                statistics.num_rows,
                Precision::Inexact(expected_rows),
                "{predicate}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_decimal_mixed_scale_expr() -> Result<()> {
        // Table:
        //      a: Decimal128(15, 2), min=0.00, max=0.10
        let schema =
            Schema::new(vec![Field::new("a", DataType::Decimal128(15, 2), false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1100),
                total_byte_size: Precision::Absent,
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Decimal128(
                        Some(0),
                        15,
                        2,
                    )),
                    max_value: Precision::Inexact(ScalarValue::Decimal128(
                        Some(10),
                        15,
                        2,
                    )),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // Type coercion compares `a` with the float literals as Decimal128(30, 15),
        // so the column is cast to the literals' scale:
        // CAST(a AS Decimal128(30, 15)) >= 0.055 AND CAST(a AS Decimal128(30, 15)) < 0.085
        let coerced = DataType::Decimal128(30, 15);
        let literal = |v: i128| lit(ScalarValue::Decimal128(Some(v), 30, 15));
        let predicate: Arc<dyn PhysicalExpr> = binary(
            binary(
                cast(col("a", &schema)?, &schema, coerced.clone())?,
                Operator::GtEq,
                literal(55_000_000_000_000),
                &schema,
            )?,
            Operator::And,
            binary(
                cast(col("a", &schema)?, &schema, coerced)?,
                Operator::Lt,
                literal(85_000_000_000_000),
                &schema,
            )?,
            &schema,
        )?;
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        // The bounds are cast back to scale 2 as [0.06, 0.08], keeping 3 of the
        // 11 representable values in [0.00, 0.10].
        assert_eq!(statistics.num_rows, Precision::Inexact(300));
        assert_eq!(
            statistics.column_statistics,
            vec![ColumnStatistics {
                min_value: Precision::Inexact(ScalarValue::Decimal128(Some(6), 15, 2)),
                max_value: Precision::Inexact(ScalarValue::Decimal128(Some(8), 15, 2)),
                ..Default::default()
            }]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_column_level_nested() -> Result<()> {
        // Table:
        //      a: min=1, max=100
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                    ..Default::default()
                }],
                total_byte_size: Precision::Absent,
            },
            schema.clone(),
        ));

        // WHERE a <= 25
        let sub_filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            binary(col("a", &schema)?, Operator::LtEq, lit(25i32), &schema)?,
            input,
        )?);

        // Nested filters (two separate physical plans, instead of AND chain in the expr)
        // WHERE a >= 10
        // WHERE a <= 25
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            binary(col("a", &schema)?, Operator::GtEq, lit(10i32), &schema)?,
            sub_filter,
        )?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(16));
        assert_eq!(
            statistics.column_statistics,
            vec![ColumnStatistics {
                // `a <= 25 AND a >= 10` rejects nulls in `a`.
                null_count: Precision::Exact(0),
                min_value: Precision::Inexact(ScalarValue::Int32(Some(10))),
                max_value: Precision::Inexact(ScalarValue::Int32(Some(25))),
                ..Default::default()
            }]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_column_level_nested_multiple() -> Result<()> {
        // Table:
        //      a: min=1, max=100
        //      b: min=1, max=50
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(50))),
                        ..Default::default()
                    },
                ],
                total_byte_size: Precision::Absent,
            },
            schema.clone(),
        ));

        // WHERE a <= 25
        let a_lte_25: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            binary(col("a", &schema)?, Operator::LtEq, lit(25i32), &schema)?,
            input,
        )?);

        // WHERE b > 45
        let b_gt_5: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            binary(col("b", &schema)?, Operator::Gt, lit(45i32), &schema)?,
            a_lte_25,
        )?);

        // WHERE a >= 10
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            binary(col("a", &schema)?, Operator::GtEq, lit(10i32), &schema)?,
            b_gt_5,
        )?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        // On a uniform distribution, only fifteen rows will satisfy the
        // filter that 'a' proposed (a >= 10 AND a <= 25) (15/100) and only
        // 5 rows will satisfy the filter that 'b' proposed (b > 45) (5/50).
        //
        // Which would result with a selectivity of  '15/100 * 5/50' or 0.015
        // and that means about %1.5 of the all rows (rounded up to 2 rows).
        assert_eq!(statistics.num_rows, Precision::Inexact(2));
        assert_eq!(
            statistics.column_statistics,
            vec![
                ColumnStatistics {
                    // `a <= 25 AND a >= 10` rejects nulls in `a`.
                    null_count: Precision::Exact(0),
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(10))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(25))),
                    ..Default::default()
                },
                ColumnStatistics {
                    // `b > 45` in the upstream filter zeroes b's nulls; the outer
                    // filter preserves an exact zero null count.
                    null_count: Precision::Exact(0),
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(46))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(50))),
                    ..Default::default()
                }
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_when_input_stats_missing() -> Result<()> {
        // Table:
        //      a: min=???, max=??? (missing)
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema.clone(),
        ));

        // a <= 25
        let predicate: Arc<dyn PhysicalExpr> =
            binary(col("a", &schema)?, Operator::LtEq, lit(25i32), &schema)?;

        // WHERE a <= 25
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Absent);

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_multiple_columns() -> Result<()> {
        // Table:
        //      a: min=1, max=100
        //      b: min=1, max=3
        //      c: min=1000.0  max=1100.0
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Float32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(3))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Float32(Some(1000.0))),
                        max_value: Precision::Inexact(ScalarValue::Float32(Some(1100.0))),
                        ..Default::default()
                    },
                ],
            },
            schema,
        ));
        // WHERE a<=53 AND (b=3 AND (c<=1075.0 AND a>b))
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(53)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b", 1)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(3)))),
                )),
                Operator::And,
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("c", 2)),
                        Operator::LtEq,
                        Arc::new(Literal::new(ScalarValue::Float32(Some(1075.0)))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Gt,
                        Arc::new(Column::new("b", 1)),
                    )),
                )),
            )),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        // 0.5 (from a) * 0.333333... (from b) * 0.798387... (from c) ≈ 0.1330...
        // num_rows after ceil => 133.0... => 134
        // total_byte_size after ceil => 532.0... => 533
        assert_eq!(statistics.num_rows, Precision::Inexact(134));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(533));
        let exp_col_stats = vec![
            ColumnStatistics {
                min_value: Precision::Inexact(ScalarValue::Int32(Some(4))),
                max_value: Precision::Inexact(ScalarValue::Int32(Some(53))),
                ..Default::default()
            },
            ColumnStatistics {
                min_value: Precision::Inexact(ScalarValue::Int32(Some(3))),
                max_value: Precision::Inexact(ScalarValue::Int32(Some(3))),
                ..Default::default()
            },
            ColumnStatistics {
                min_value: Precision::Inexact(ScalarValue::Float32(Some(1000.0))),
                max_value: Precision::Inexact(ScalarValue::Float32(Some(1075.0))),
                ..Default::default()
            },
        ];
        let _ = exp_col_stats
            .into_iter()
            .zip(statistics.column_statistics.clone())
            .map(|(expected, actual)| {
                if let Some(val) = actual.min_value.get_value() {
                    if val.data_type().is_floating() {
                        // Windows rounds arithmetic operation results differently for floating point numbers.
                        // Therefore, we check if the actual values are in an epsilon range.
                        let actual_min = actual.min_value.get_value().unwrap();
                        let actual_max = actual.max_value.get_value().unwrap();
                        let expected_min = expected.min_value.get_value().unwrap();
                        let expected_max = expected.max_value.get_value().unwrap();
                        let eps = ScalarValue::Float32(Some(1e-6));

                        assert!(actual_min.sub(expected_min).unwrap() < eps);
                        assert!(actual_min.sub(expected_min).unwrap() < eps);

                        assert!(actual_max.sub(expected_max).unwrap() < eps);
                        assert!(actual_max.sub(expected_max).unwrap() < eps);
                    } else {
                        assert_eq!(actual, expected);
                    }
                } else {
                    assert_eq!(actual, expected);
                }
            });

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_full_selective() -> Result<()> {
        // Table:
        //      a: min=1, max=100
        //      b: min=1, max=3
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(3))),
                        ..Default::default()
                    },
                ],
            },
            schema,
        ));
        // WHERE a<200 AND 1<=b
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Lt,
                Arc::new(Literal::new(ScalarValue::Int32(Some(200)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                Operator::LtEq,
                Arc::new(Column::new("b", 1)),
            )),
        ));
        // The filter predicate passes all (non-null) entries, so min/max/NDV
        // are unchanged. `a < 200` and `1 <= b` are null-rejecting, though, so
        // both columns lose any nulls regardless of selectivity.
        let mut expected = StatisticsContext::new()
            .compute(input.as_ref(), &StatisticsArgs::new())?
            .column_statistics
            .clone();
        for col in &mut expected {
            col.null_count = Precision::Exact(0);
        }
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;

        assert_eq!(statistics.num_rows, Precision::Inexact(1000));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(4000));
        assert_eq!(statistics.column_statistics, expected);

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_zero_selective() -> Result<()> {
        // Table:
        //      a: min=1, max=100
        //      b: min=1, max=3
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(3))),
                        ..Default::default()
                    },
                ],
            },
            schema,
        ));
        // WHERE a>200 AND 1<=b
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Int32(Some(200)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                Operator::LtEq,
                Arc::new(Column::new("b", 1)),
            )),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;

        assert_eq!(statistics.num_rows, Precision::Inexact(0));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(0));
        assert_eq!(
            statistics.column_statistics,
            vec![
                ColumnStatistics {
                    min_value: Precision::Exact(ScalarValue::Int32(None)),
                    max_value: Precision::Exact(ScalarValue::Int32(None)),
                    sum_value: Precision::Exact(ScalarValue::Int32(None)),
                    distinct_count: Precision::Exact(0),
                    null_count: Precision::Exact(0),
                    byte_size: Precision::Exact(0),
                },
                ColumnStatistics {
                    min_value: Precision::Exact(ScalarValue::Int32(None)),
                    max_value: Precision::Exact(ScalarValue::Int32(None)),
                    sum_value: Precision::Exact(ScalarValue::Int32(None)),
                    distinct_count: Precision::Exact(0),
                    null_count: Precision::Exact(0),
                    byte_size: Precision::Exact(0),
                },
            ]
        );

        Ok(())
    }

    /// Regression test: stacking two FilterExecs where the inner filter
    /// proves zero selectivity should not panic with a type mismatch
    /// during interval intersection.
    ///
    /// Previously, when a filter proved no rows could match, the column
    /// statistics used untyped `ScalarValue::Null` (data type `Null`).
    /// If an outer FilterExec then tried to analyze its own predicate
    /// against those statistics, `Interval::intersect` would fail with:
    ///   "Only intervals with the same data type are intersectable, lhs:Null, rhs:Int32"
    #[tokio::test]
    async fn test_nested_filter_with_zero_selectivity_inner() -> Result<()> {
        // Inner table: a: [1, 100], b: [1, 3]
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(3))),
                        ..Default::default()
                    },
                ],
            },
            schema,
        ));

        // Inner filter: a > 200 (impossible given a max=100 → zero selectivity)
        let inner_predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(200)))),
        ));
        let inner_filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(inner_predicate, input)?);

        // Outer filter: a = 50
        // Before the fix, this would panic because the inner filter's
        // zero-selectivity statistics produced Null-typed intervals for
        // column `a`, which couldn't intersect with the Int32 literal.
        let outer_predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(50)))),
        ));
        let outer_filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(outer_predicate, inner_filter)?);

        // Should succeed without error
        let statistics = StatisticsContext::new()
            .compute(outer_filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(0));

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_more_inputs() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                ],
            },
            schema,
        ));
        // WHERE a<50
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(50)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;

        assert_eq!(statistics.num_rows, Precision::Inexact(490));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(1960));
        assert_eq!(
            statistics.column_statistics,
            vec![
                ColumnStatistics {
                    // `a < 50` rejects nulls in `a`.
                    null_count: Precision::Exact(0),
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(49))),
                    ..Default::default()
                },
                // `b` is not referenced by the predicate, so its stats are
                // unchanged (null count stays unknown).
                ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                    ..Default::default()
                },
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_empty_input_statistics() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema,
        ));
        // WHERE a <= 10 AND 0 <= a - 5
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
                Operator::LtEq,
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Minus,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
                )),
            )),
        ));
        // i32::MIN also satisfies this predicate because subtracting 5 wraps.
        // A mathematical lower bound of 5 would exclude a valid input value.
        let batch = RecordBatch::try_new(
            input.schema(),
            vec![Arc::new(Int32Array::from(vec![i32::MIN]))],
        )
        .unwrap();
        let result = predicate.evaluate(&batch).unwrap().into_array(1).unwrap();
        assert_eq!(
            result.as_ref(),
            &arrow::array::BooleanArray::from(vec![true])
        );
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let filter_statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;

        let expected_filter_statistics = Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                // `a <= 10` rejects nulls, so `a` has no surviving nulls even
                // though the input statistics are entirely unknown.
                null_count: Precision::Exact(0),
                min_value: Precision::Absent,
                max_value: Precision::Inexact(ScalarValue::Int32(Some(10))),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };

        assert_eq!(*filter_statistics, expected_filter_statistics);

        Ok(())
    }

    #[tokio::test]
    async fn test_statistics_with_constant_column() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema,
        ));
        // WHERE a = 10
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let filter_statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        // First column is "a", and it is a column with only one value after the filter.
        assert!(filter_statistics.column_statistics[0].is_singleton());

        Ok(())
    }

    #[tokio::test]
    async fn test_validation_filter_selectivity() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema,
        ));
        // WHERE a = 10
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        ));
        let filter = FilterExec::try_new(predicate, input)?;
        assert!(filter.with_default_selectivity(120).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_custom_filter_selectivity() -> Result<()> {
        // Need a type unsupported by interval analysis to trigger the default
        // selectivity
        let schema = Schema::new(vec![Field::new("a", DataType::Utf8, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![ColumnStatistics::default()],
            },
            schema,
        ));
        // WHERE a = '10'
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::from("10"))),
        ));
        let filter = FilterExec::try_new(predicate, input)?;
        let statistics =
            StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(200));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(800));
        let filter = filter.with_default_selectivity(40)?;
        let statistics =
            StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(400));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(1600));
        Ok(())
    }

    #[test]
    fn test_equivalence_properties_union_type() -> Result<()> {
        let union_type = DataType::Union(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("f1", DataType::Int32, true),
                    Field::new("f2", DataType::Utf8, true),
                ],
            )
            .unwrap(),
            UnionMode::Sparse,
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", union_type, true),
        ]));

        let exec = FilterExec::try_new(
            binary(
                binary(col("c1", &schema)?, Operator::GtEq, lit(1i32), &schema)?,
                Operator::And,
                binary(col("c1", &schema)?, Operator::LtEq, lit(4i32), &schema)?,
                &schema,
            )?,
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        )?;

        StatisticsContext::new()
            .compute(&exec, &StatisticsArgs::new())
            .unwrap();

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_with_projection() -> Result<()> {
        // Create a schema with multiple columns
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]));

        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        // Create a filter predicate: a > 10
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        ));

        // Create filter with projection [0, 2] (columns a and c) using builder
        let projection = Some(vec![0, 2]);
        let filter = FilterExecBuilder::new(predicate, input)
            .apply_projection(projection.clone())
            .unwrap()
            .build()?;

        // Verify projection is set correctly
        assert_eq!(filter.projection(), &Some([0, 2].into()));

        // Verify schema contains only projected columns
        let output_schema = filter.schema();
        assert_eq!(output_schema.fields().len(), 2);
        assert_eq!(output_schema.field(0).name(), "a");
        assert_eq!(output_schema.field(1).name(), "c");

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_without_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));

        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
        ));

        // Create filter without projection using builder
        let filter = FilterExecBuilder::new(predicate, input).build()?;

        // Verify no projection is set
        assert!(filter.projection().is_none());

        // Verify schema contains all columns
        let output_schema = filter.schema();
        assert_eq!(output_schema.fields().len(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_invalid_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));

        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
        ));

        // Try to create filter with invalid projection (index out of bounds) using builder
        let result =
            FilterExecBuilder::new(predicate, input).apply_projection(Some(vec![0, 5])); // 5 is out of bounds

        // Should return an error
        assert!(result.is_err());

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_vs_with_projection() -> Result<()> {
        // This test verifies that the builder with projection produces the same result
        // as try_new().with_projection(), but more efficiently (one compute_properties call)
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
            Field::new("d", DataType::Int32, false),
        ]);

        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(4000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics::default(),
                    ColumnStatistics::default(),
                    ColumnStatistics::default(),
                ],
            },
            schema,
        ));
        let input: Arc<dyn ExecutionPlan> = input;

        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(50)))),
        ));

        let projection = Some(vec![0, 2]);

        // Method 1: Builder with projection (one call to compute_properties)
        let filter1 = FilterExecBuilder::new(Arc::clone(&predicate), Arc::clone(&input))
            .apply_projection(projection.clone())
            .unwrap()
            .build()?;

        // Method 2: Also using builder for comparison (deprecated try_new().with_projection() removed)
        let filter2 = FilterExecBuilder::new(predicate, input)
            .apply_projection(projection)
            .unwrap()
            .build()?;

        // Both methods should produce equivalent results
        assert_eq!(filter1.schema(), filter2.schema());
        assert_eq!(filter1.projection(), filter2.projection());

        // Verify statistics are the same
        let stats1 =
            StatisticsContext::new().compute(&filter1, &StatisticsArgs::new())?;
        let stats2 =
            StatisticsContext::new().compute(&filter2, &StatisticsArgs::new())?;
        assert_eq!(stats1.num_rows, stats2.num_rows);
        assert_eq!(stats1.total_byte_size, stats2.total_byte_size);

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_statistics_with_projection() -> Result<()> {
        // Test that statistics are correctly computed when using builder with projection
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);

        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(12000),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(10))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(200))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(5))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(50))),
                        ..Default::default()
                    },
                ],
            },
            schema,
        ));

        // Filter: a < 50, Project: [0, 2]
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(50)))),
        ));

        let filter = FilterExecBuilder::new(predicate, input)
            .apply_projection(Some(vec![0, 2]))
            .unwrap()
            .build()?;

        let statistics =
            StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;

        // Verify statistics reflect both filtering and projection
        assert!(matches!(statistics.num_rows, Precision::Inexact(_)));

        // Schema should only have 2 columns after projection
        assert_eq!(filter.schema().fields().len(), 2);

        Ok(())
    }

    #[test]
    fn test_builder_predicate_validation() -> Result<()> {
        // Test that builder validates predicate type correctly
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));

        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        // Create a predicate that doesn't return boolean (returns Int32)
        let invalid_predicate = Arc::new(Column::new("a", 0));

        // Should fail because predicate doesn't return boolean
        let result = FilterExecBuilder::new(invalid_predicate, input)
            .apply_projection(Some(vec![0]))
            .unwrap()
            .build();

        assert!(result.is_err());

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_projection_composition() -> Result<()> {
        // Test that calling apply_projection multiple times composes projections
        // If initial projection is [0, 2, 3] and we call apply_projection([0, 2]),
        // the result should be [0, 3] (indices 0 and 2 of [0, 2, 3])
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
            Field::new("d", DataType::Int32, false),
        ]));

        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        // Create a filter predicate: a > 10
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        ));

        // First projection: [0, 2, 3] -> select columns a, c, d
        // Second projection: [0, 2] -> select indices 0 and 2 of [0, 2, 3] -> [0, 3]
        // Final result: columns a and d
        let filter = FilterExecBuilder::new(predicate, input)
            .apply_projection(Some(vec![0, 2, 3]))?
            .apply_projection(Some(vec![0, 2]))?
            .build()?;

        // Verify composed projection is [0, 3]
        assert_eq!(filter.projection(), &Some([0, 3].into()));

        // Verify schema contains only columns a and d
        let output_schema = filter.schema();
        assert_eq!(output_schema.fields().len(), 2);
        assert_eq!(output_schema.field(0).name(), "a");
        assert_eq!(output_schema.field(1).name(), "d");

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_projection_composition_none_clears() -> Result<()> {
        // Test that passing None clears the projection
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));

        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
        ));

        // Set a projection then clear it with None
        let filter = FilterExecBuilder::new(predicate, input)
            .apply_projection(Some(vec![0]))?
            .apply_projection(None)?
            .build()?;

        // Projection should be cleared
        assert_eq!(filter.projection(), &None);

        // Schema should have all columns
        let output_schema = filter.schema();
        assert_eq!(output_schema.fields().len(), 2);

        Ok(())
    }

    #[test]
    fn test_filter_with_projection_remaps_post_phase_parent_filters() -> Result<()> {
        // Test that FilterExec with a projection must remap parent dynamic
        // filter column indices from its output schema to the input schema
        // before passing them to the child.
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("c", DataType::Float64, false),
        ]));
        let input = Arc::new(EmptyExec::new(Arc::clone(&input_schema)));

        // FilterExec: a > 0, projection=[c@2]
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let filter = FilterExecBuilder::new(predicate, input)
            .apply_projection(Some(vec![2]))?
            .build()?;

        // Output schema should be [c:Float64]
        let output_schema = filter.schema();
        assert_eq!(output_schema.fields().len(), 1);
        assert_eq!(output_schema.field(0).name(), "c");

        // Simulate a parent dynamic filter referencing output column c@0
        let parent_filter: Arc<dyn PhysicalExpr> = Arc::new(Column::new("c", 0));

        let config = ConfigOptions::new();
        let desc = filter.gather_filters_for_pushdown(
            FilterPushdownPhase::Post,
            vec![parent_filter],
            &config,
        )?;

        // The filter pushed to the child must reference c@2 (input schema),
        // not c@0 (output schema).
        let parent_filters = desc.parent_filters();
        assert_eq!(parent_filters.len(), 1); // one child
        assert_eq!(parent_filters[0].len(), 1); // one filter
        let remapped = &parent_filters[0][0].predicate;
        let display = format!("{remapped}");
        assert_eq!(
            display, "c@2",
            "Post-phase parent filter column index must be remapped \
             from output schema (c@0) to input schema (c@2)"
        );

        Ok(())
    }

    /// Regression test for https://github.com/apache/datafusion/issues/20194
    ///
    /// `collect_columns_from_predicate_inner` should only extract equality
    /// pairs where at least one side is a Column. Pairs like
    /// `complex_expr = literal` must not create equivalence classes because
    /// `normalize_expr`'s deep traversal would replace the literal inside
    /// unrelated expressions (e.g. sort keys) with the complex expression.
    #[test]
    fn test_collect_columns_skips_non_column_pairs() -> Result<()> {
        let schema = test::aggr_test_schema();

        // Simulate: nvl(c2, 0) = 0  →  (c2 IS DISTINCT FROM 0) = 0
        // Neither side is a Column, so this should NOT be extracted.
        let complex_expr: Arc<dyn PhysicalExpr> = binary(
            col("c2", &schema)?,
            Operator::IsDistinctFrom,
            lit(0u32),
            &schema,
        )?;
        let predicate: Arc<dyn PhysicalExpr> =
            binary(complex_expr, Operator::Eq, lit(0u32), &schema)?;

        let (equal_pairs, _) = collect_columns_from_predicate_inner(&predicate);
        assert_eq!(
            0,
            equal_pairs.len(),
            "Should not extract equality pairs where neither side is a Column"
        );

        // But col = literal should still be extracted
        let predicate: Arc<dyn PhysicalExpr> =
            binary(col("c2", &schema)?, Operator::Eq, lit(0u32), &schema)?;
        let (equal_pairs, _) = collect_columns_from_predicate_inner(&predicate);
        assert_eq!(
            1,
            equal_pairs.len(),
            "Should extract equality pairs where one side is a Column"
        );

        Ok(())
    }

    /// Columns with Absent min/max statistics should remain Absent after
    /// FilterExec.
    #[tokio::test]
    async fn test_filter_statistics_absent_columns_stay_absent() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![
                    ColumnStatistics::default(),
                    ColumnStatistics::default(),
                ],
            },
            schema.clone(),
        ));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        let col_b_stats = &statistics.column_statistics[1];
        assert_eq!(col_b_stats.min_value, Precision::Absent);
        assert_eq!(col_b_stats.max_value, Precision::Absent);

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_ndv() -> Result<()> {
        #[expect(clippy::type_complexity)]
        let cases: Vec<(
            &str,
            Vec<Field>,
            Vec<ColumnStatistics>,
            Arc<dyn PhysicalExpr>,
            Vec<Precision<usize>>,
        )> = vec![
            (
                "utf8 equality",
                vec![Field::new("name", DataType::Utf8, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("name", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Utf8(Some("hello".to_string())))),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "utf8view equality",
                vec![Field::new("name", DataType::Utf8View, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("name", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                        "hello".to_string(),
                    )))),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "largeutf8 equality",
                vec![Field::new("name", DataType::LargeUtf8, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("name", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::LargeUtf8(Some(
                        "hello".to_string(),
                    )))),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "utf8 reversed (literal = column)",
                vec![Field::new("name", DataType::Utf8, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Literal::new(ScalarValue::Utf8(Some("hello".to_string())))),
                    Operator::Eq,
                    Arc::new(Column::new("name", 0)),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "OR is not collapsed to NDV=1, but NDV is capped at filtered rows",
                vec![Field::new("name", DataType::Utf8, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("name", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some("a".to_string())))),
                    )),
                    Operator::Or,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("name", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some("b".to_string())))),
                    )),
                )),
                // Input NDV is 50, but the 20% default selectivity on 100 rows
                // estimates 20 output rows, so NDV is capped at 20.
                vec![Precision::Inexact(20)],
            ),
            (
                "AND with mixed types (Utf8 + Int32)",
                vec![
                    Field::new("name", DataType::Utf8, false),
                    Field::new("age", DataType::Int32, false),
                ],
                vec![
                    ColumnStatistics {
                        distinct_count: Precision::Inexact(50),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        distinct_count: Precision::Inexact(80),
                        ..Default::default()
                    },
                ],
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("name", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            "hello".to_string(),
                        )))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("age", 1)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                )),
                vec![Precision::Inexact(1), Precision::Inexact(1)],
            ),
            (
                "numeric equality with min/max bounds (interval analysis path)",
                vec![Field::new("a", DataType::Int32, false)],
                vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                    distinct_count: Precision::Inexact(80),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "timestamp equality",
                vec![Field::new(
                    "ts",
                    DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                    false,
                )],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(500),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("ts", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::TimestampNanosecond(
                        Some(1_609_459_200_000_000_000),
                        None,
                    ))),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "contradictory numeric equality (infeasible)",
                vec![Field::new("a", DataType::Int32, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(99)))),
                    )),
                )),
                vec![Precision::Exact(0)],
            ),
            (
                "utf8 equality with absent input NDV",
                vec![Field::new("name", DataType::Utf8, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Absent,
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("name", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Utf8(Some("hello".to_string())))),
                )),
                vec![Precision::Inexact(1)],
            ),
            (
                "contradictory utf8 equality (infeasible)",
                vec![Field::new("name", DataType::Utf8, false)],
                vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(100),
                    ..Default::default()
                }],
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("name", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            "alice".to_string(),
                        )))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("name", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            "bob".to_string(),
                        )))),
                    )),
                )),
                vec![Precision::Exact(0)],
            ),
            (
                "redundant same-value equality combined with another column",
                vec![
                    Field::new("a", DataType::Int32, false),
                    Field::new("b", DataType::Int32, false),
                ],
                vec![
                    ColumnStatistics {
                        distinct_count: Precision::Inexact(80),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        distinct_count: Precision::Inexact(40),
                        ..Default::default()
                    },
                ],
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("a", 0)),
                            Operator::Eq,
                            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                        )),
                        Operator::And,
                        Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("a", 0)),
                            Operator::Eq,
                            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                        )),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("b", 1)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
                    )),
                )),
                vec![Precision::Inexact(1), Precision::Inexact(1)],
            ),
        ];

        for (desc, fields, col_stats, predicate, expected_ndvs) in cases {
            let schema = Schema::new(fields);
            let input = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows: Precision::Inexact(100),
                    total_byte_size: Precision::Inexact(1000),
                    column_statistics: col_stats,
                },
                schema.clone(),
            ));
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input)?);
            let statistics = StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?;

            for (i, expected) in expected_ndvs.iter().enumerate() {
                assert_eq!(
                    statistics.column_statistics[i].distinct_count, *expected,
                    "case '{desc}': column {i} NDV mismatch"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_preserves_exactly_empty_input() -> Result<()> {
        // A satisfiable predicate over an exactly empty input: the filter cannot
        // produce rows, so the whole estimate stays exact. Column `b` is not
        // mentioned by the predicate, so its null and distinct counts go through
        // the generic row cap.
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let input_stats = Statistics {
            num_rows: Precision::Exact(0),
            total_byte_size: Precision::Exact(0),
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    byte_size: Precision::Exact(0),
                    ..Default::default()
                },
                ColumnStatistics {
                    null_count: Precision::Exact(3),
                    distinct_count: Precision::Exact(7),
                    byte_size: Precision::Exact(0),
                    ..Default::default()
                },
            ],
        };
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
        ));

        let input = Arc::new(StatisticsExec::new(input_stats, schema.clone()));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;

        assert_eq!(statistics.num_rows, Precision::Exact(0));
        assert_eq!(statistics.total_byte_size, Precision::Exact(0));
        assert_eq!(
            statistics.column_statistics[0].byte_size,
            Precision::Exact(0)
        );
        assert_eq!(
            statistics.column_statistics[1].null_count,
            Precision::Exact(0)
        );
        assert_eq!(
            statistics.column_statistics[1].distinct_count,
            Precision::Exact(0)
        );

        // A contradictory predicate (`a = 1 AND a = 2`) discards all rows, the
        // output is empty independently of the input.
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(8000),
                column_statistics: vec![ColumnStatistics::new_unknown(); 2],
            },
            schema,
        ));
        let contradiction = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
            )),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(contradiction, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;

        assert_eq!(statistics.num_rows, Precision::Exact(0));
        assert_eq!(statistics.total_byte_size, Precision::Exact(0));

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_exact_empty_input_zeroes_byte_size() -> Result<()> {
        let cases = [
            ("absent", Precision::Absent, Precision::Absent),
            ("inexact", Precision::Inexact(8000), Precision::Inexact(400)),
        ];

        for (desc, input_total_byte_size, input_byte_size) in cases {
            let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
            let input_stats = Statistics {
                num_rows: Precision::Exact(0),
                total_byte_size: input_total_byte_size,
                column_statistics: vec![ColumnStatistics {
                    byte_size: input_byte_size,
                    ..Default::default()
                }],
            };
            let predicate = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
            ));

            let input = Arc::new(StatisticsExec::new(input_stats, schema));
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input)?);
            let statistics = StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?;

            assert_eq!(
                statistics.num_rows,
                Precision::Exact(0),
                "case '{desc}': num_rows mismatch"
            );
            assert_eq!(
                statistics.total_byte_size,
                Precision::Exact(0),
                "case '{desc}': total_byte_size mismatch"
            );
            assert_eq!(
                statistics.column_statistics[0].byte_size,
                Precision::Exact(0),
                "case '{desc}': byte_size mismatch"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_empty_input_equality_ndv_zero() -> Result<()> {
        let cases: Vec<(&str, Schema, Statistics, Arc<dyn PhysicalExpr>)> = vec![
            (
                "fallback string equality",
                Schema::new(vec![Field::new("name", DataType::Utf8, true)]),
                Statistics {
                    num_rows: Precision::Exact(0),
                    total_byte_size: Precision::Exact(0),
                    column_statistics: vec![ColumnStatistics {
                        distinct_count: Precision::Exact(0),
                        null_count: Precision::Exact(0),
                        byte_size: Precision::Exact(0),
                        ..Default::default()
                    }],
                },
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("name", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Utf8(Some("x".to_string())))),
                )),
            ),
            (
                "interval numeric equality",
                Schema::new(vec![Field::new("a", DataType::Int32, true)]),
                Statistics {
                    num_rows: Precision::Exact(0),
                    total_byte_size: Precision::Exact(0),
                    column_statistics: vec![ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(10))),
                        distinct_count: Precision::Exact(0),
                        null_count: Precision::Exact(0),
                        byte_size: Precision::Exact(0),
                        ..Default::default()
                    }],
                },
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
                )),
            ),
        ];

        for (desc, schema, input_stats, predicate) in cases {
            let input = Arc::new(StatisticsExec::new(input_stats, schema));
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(predicate, input)?);
            let statistics = StatisticsContext::new()
                .compute(filter.as_ref(), &StatisticsArgs::new())?;

            assert_eq!(
                statistics.num_rows,
                Precision::Exact(0),
                "case '{desc}': row count mismatch"
            );
            assert_eq!(
                statistics.column_statistics[0].distinct_count,
                Precision::Exact(0),
                "case '{desc}': NDV should be capped at zero rows"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_and_equality_ndv() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(1200),
                column_statistics: vec![
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                        null_count: Precision::Inexact(80),
                        distinct_count: Precision::Inexact(80),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(50))),
                        distinct_count: Precision::Inexact(40),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(200))),
                        null_count: Precision::Inexact(90),
                        distinct_count: Precision::Inexact(150),
                        ..Default::default()
                    },
                ],
            },
            schema.clone(),
        ));

        // a = 42 AND b > 10 AND c = 7
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                )),
                Operator::And,
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b", 1)),
                    Operator::Gt,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
                )),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", 2)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(7)))),
            )),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        // Equality predicates collapse NDV and reject nulls for their columns.
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        // b > 10 narrows to [11, 50] but doesn't collapse to a single value.
        // The combined selectivity of a=42 (1/80) and c=7 (1/150) on 100 rows
        // computes num_rows = 1, so NDV is capped at the row count: min(40, 1) = 1.
        assert_eq!(
            statistics.column_statistics[1].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(
            statistics.column_statistics[2].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(
            statistics.column_statistics[2].null_count,
            Precision::Exact(0)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_absent_bounds_ndv() -> Result<()> {
        // a: ndv=80, no min/max
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(400),
                column_statistics: vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(80),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // Even without input bounds, interval analysis can derive singleton
        // bounds from the equality itself.
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_int8_ndv() -> Result<()> {
        // a: min=-100, max=100, ndv=50
        let schema = Schema::new(vec![Field::new("a", DataType::Int8, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(100),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int8(Some(-100))),
                    max_value: Precision::Inexact(ScalarValue::Int8(Some(100))),
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int8(Some(42)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_int64_ndv() -> Result<()> {
        // a: min=0, max=1_000_000, ndv=100_000
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100_000),
                total_byte_size: Precision::Inexact(800_000),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(0))),
                    max_value: Precision::Inexact(ScalarValue::Int64(Some(1_000_000))),
                    distinct_count: Precision::Inexact(100_000),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int64(Some(42)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_float32_ndv() -> Result<()> {
        // a: min=0.0, max=100.0, ndv=50
        let schema = Schema::new(vec![Field::new("a", DataType::Float32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(400),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Float32(Some(0.0))),
                    max_value: Precision::Inexact(ScalarValue::Float32(Some(100.0))),
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Float32(Some(42.5)))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_reversed_ndv() -> Result<()> {
        // a: min=1, max=100, ndv=80
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(400),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                    distinct_count: Precision::Inexact(80),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // 42 = a (literal on the left)
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
            Operator::Eq,
            Arc::new(Column::new("a", 0)),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_equality_timestamp_ndv() -> Result<()> {
        // ts: min=1_000_000_000, max=2_000_000_000, ndv=500
        let schema = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
            false,
        )]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Inexact(8000),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::TimestampNanosecond(
                        Some(1_000_000_000),
                        None,
                    )),
                    max_value: Precision::Inexact(ScalarValue::TimestampNanosecond(
                        Some(2_000_000_000),
                        None,
                    )),
                    distinct_count: Precision::Inexact(500),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("ts", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::TimestampNanosecond(
                Some(1_500_000_000),
                None,
            ))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[test]
    fn test_collect_equality_columns() {
        use std::collections::HashSet;
        // (description, predicate, expected_column_indices, expected_infeasible)
        #[expect(clippy::type_complexity)]
        let cases: Vec<(&str, Arc<dyn PhysicalExpr>, Vec<usize>, bool)> = vec![
            (
                "simple col = literal",
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                )),
                vec![0],
                false,
            ),
            (
                "reversed literal = col",
                Arc::new(BinaryExpr::new(
                    Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    Operator::Eq,
                    Arc::new(Column::new("a", 0)),
                )),
                vec![0],
                false,
            ),
            (
                "AND with two equalities",
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("b", 1)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            "hello".to_string(),
                        )))),
                    )),
                )),
                vec![0, 1],
                false,
            ),
            (
                "OR produces empty set",
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                    Operator::Or,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(99)))),
                    )),
                )),
                vec![],
                false,
            ),
            (
                "greater-than produces empty set",
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Gt,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                )),
                vec![],
                false,
            ),
            (
                "col = col produces empty set",
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Column::new("b", 1)),
                )),
                vec![],
                false,
            ),
            (
                "nested AND with three equalities",
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("a", 0)),
                            Operator::Eq,
                            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                        )),
                        Operator::And,
                        Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("b", 1)),
                            Operator::Eq,
                            Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
                        )),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("c", 2)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(3)))),
                    )),
                )),
                vec![0, 1, 2],
                false,
            ),
            (
                "AND with mixed equality and non-equality",
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("b", 1)),
                        Operator::Gt,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
                    )),
                )),
                vec![0],
                false,
            ),
            (
                "col = NULL is excluded",
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Int32(None))),
                )),
                vec![],
                false,
            ),
            (
                "NULL = col is excluded",
                Arc::new(BinaryExpr::new(
                    Arc::new(Literal::new(ScalarValue::Utf8(None))),
                    Operator::Eq,
                    Arc::new(Column::new("a", 0)),
                )),
                vec![],
                false,
            ),
            (
                "contradictory: same col, different literals",
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            "alice".to_string(),
                        )))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            "bob".to_string(),
                        )))),
                    )),
                )),
                vec![0],
                true,
            ),
            (
                "same col, same literal is not contradictory",
                Arc::new(BinaryExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
                    )),
                )),
                vec![0],
                false,
            ),
        ];

        for (desc, expr, expected_cols, expected_infeasible) in cases {
            let (result, infeasible) = collect_equality_columns(&expr);
            let expected: HashSet<usize> = expected_cols.into_iter().collect();
            if expected_infeasible {
                // When infeasible, the scan is short-circuited, so we only
                // assert the infeasibility flag — the partial column set
                // contents are an implementation detail.
                assert!(infeasible, "case '{desc}': expected infeasible");
            } else {
                assert_eq!(result, expected, "case '{desc}': columns mismatch");
                assert!(!infeasible, "case '{desc}': expected feasible");
            }
        }
    }

    /// Regression test: ProjectionExec on top of a FilterExec that already has
    /// an explicit projection must not panic when `try_swapping_with_projection`
    /// attempts to swap the two nodes.
    ///
    /// Before the fix, `FilterExecBuilder::from(self)` copied the old projection
    /// (e.g. `[0, 1, 2]`) from the FilterExec. After `.with_input` replaced the
    /// input with the narrower ProjectionExec (2 columns), `.build()` tried to
    /// validate the stale `[0, 1, 2]` projection against the 2-column schema and
    /// panicked with "project index 2 out of bounds, max field 2".
    #[test]
    fn test_filter_with_projection_swap_does_not_panic() -> Result<()> {
        use crate::projection::ProjectionExpr;
        use datafusion_physical_expr::expressions::col;

        // Schema: [ts: Int64, tokens: Int64, svc: Utf8]
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("tokens", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, false),
        ]));
        let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        // FilterExec: ts > 0, projection=[ts@0, tokens@1, svc@2] (all 3 cols)
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("ts", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int64(Some(0)))),
        ));
        let filter = Arc::new(
            FilterExecBuilder::new(predicate, input)
                .apply_projection(Some(vec![0, 1, 2]))?
                .build()?,
        );

        // ProjectionExec: narrows to [ts, tokens] (drops svc)
        let proj_exprs = vec![
            ProjectionExpr {
                expr: col("ts", &filter.schema())?,
                alias: "ts".to_string(),
            },
            ProjectionExpr {
                expr: col("tokens", &filter.schema())?,
                alias: "tokens".to_string(),
            },
        ];
        let projection = Arc::new(ProjectionExec::try_new(
            proj_exprs,
            Arc::clone(&filter) as _,
        )?);

        // This must not panic
        let result = filter.try_swapping_with_projection(&projection)?;
        assert!(result.is_some(), "swap should succeed");

        let new_plan = result.unwrap();
        // Output schema must still be [ts, tokens]
        let out_schema = new_plan.schema();
        assert_eq!(out_schema.fields().len(), 2);
        assert_eq!(out_schema.field(0).name(), "ts");
        assert_eq!(out_schema.field(1).name(), "tokens");
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_ndv_capped_at_row_count() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(1000),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                    null_count: Precision::Inexact(80),
                    distinct_count: Precision::Inexact(80),
                    byte_size: Precision::Exact(1000),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // a <= 10 => ~10 rows out of 100
        let predicate: Arc<dyn PhysicalExpr> =
            binary(col("a", &schema)?, Operator::LtEq, lit(10i32), &schema)?;

        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        // Filter estimates ~10 rows (selectivity = 10/100)
        assert_eq!(statistics.num_rows, Precision::Inexact(10));
        let ndv = &statistics.column_statistics[0].distinct_count;
        assert!(
            ndv.get_value().copied() <= Some(10),
            "Expected NDV <= 10 (filtered row count), got {ndv:?}"
        );
        // `a <= 10` rejects nulls, so the 80 input nulls drop to exactly zero.
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        // byte_size follows the same 10% selectivity estimate.
        assert_eq!(
            statistics.column_statistics[0].byte_size,
            Precision::Inexact(100)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_default_selectivity_column_stats() -> Result<()> {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(1000),
                column_statistics: vec![ColumnStatistics {
                    null_count: Precision::Inexact(80),
                    distinct_count: Precision::Inexact(60),
                    byte_size: Precision::Exact(1000),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // Utf8 interval analysis is unsupported, so this exercises the default
        // selectivity path. The predicate rejects nulls but does not constrain
        // the column to one value.
        let predicate: Arc<dyn PhysicalExpr> =
            binary(col("name", &schema)?, Operator::Gt, lit("m"), &schema)?;
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(20));
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        assert_eq!(
            statistics.column_statistics[0].byte_size,
            Precision::Inexact(200)
        );
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(20)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_or_does_not_reject_nulls() -> Result<()> {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(1000),
                column_statistics: vec![ColumnStatistics {
                    null_count: Precision::Inexact(80),
                    distinct_count: Precision::Inexact(60),
                    byte_size: Precision::Exact(1000),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let predicate: Arc<dyn PhysicalExpr> = binary(
            binary(col("name", &schema)?, Operator::Gt, lit("m"), &schema)?,
            Operator::Or,
            is_null(col("name", &schema)?)?,
            &schema,
        )?;
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(20));
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Inexact(20)
        );
        assert_eq!(
            statistics.column_statistics[0].byte_size,
            Precision::Inexact(200)
        );
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(20)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_null_checks() -> Result<()> {
        use Precision::{Absent, Exact, Inexact};

        // A null count gives an exact result only with an exact row count.
        let cases = [
            (Exact(100), Exact(30), [Exact(30), Exact(70)]),
            (Exact(100), Inexact(30), [Inexact(30), Inexact(70)]),
            (Inexact(100), Exact(30), [Inexact(30), Inexact(70)]),
            (Inexact(100), Inexact(30), [Inexact(30), Inexact(70)]),
            (Exact(100), Exact(0), [Exact(0), Exact(100)]),
            (Exact(100), Exact(100), [Exact(100), Exact(0)]),
            (Exact(0), Exact(0), [Exact(0), Exact(0)]),
            (Exact(0), Inexact(0), [Exact(0), Exact(0)]),
            (Exact(0), Absent, [Exact(0), Exact(0)]),
            (Exact(100), Absent, [Inexact(40), Inexact(40)]),
            (Absent, Exact(0), [Inexact(0), Absent]),
            (Absent, Exact(30), [Inexact(30), Absent]),
            (Absent, Inexact(30), [Inexact(30), Absent]),
            (Absent, Absent, [Absent, Absent]),
            (Exact(100), Inexact(120), [Inexact(100), Inexact(0)]),
        ];

        for data_type in [DataType::Int64, DataType::Utf8, DataType::Decimal128(10, 2)] {
            let schema = Schema::new(vec![Field::new("a", data_type, true)]);
            for (num_rows, null_count, expected) in cases {
                let input: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
                    Statistics {
                        num_rows,
                        total_byte_size: Absent,
                        column_statistics: vec![ColumnStatistics {
                            null_count,
                            ..Default::default()
                        }],
                    },
                    schema.clone(),
                ));
                let predicates = [
                    is_null(col("a", &schema)?)?,
                    is_not_null(col("a", &schema)?)?,
                ];
                for (predicate, expected_rows) in predicates.into_iter().zip(expected) {
                    let filter = FilterExecBuilder::new(predicate, Arc::clone(&input))
                        .with_default_selectivity(40)
                        .build()?;
                    let stats = StatisticsContext::new()
                        .compute(&filter, &StatisticsArgs::new())?;
                    assert_eq!(
                        stats.num_rows,
                        expected_rows,
                        "{} with rows={num_rows:?}, nulls={null_count:?}",
                        filter.predicate()
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_null_check_column_stats() -> Result<()> {
        use Precision::{Absent, Exact, Inexact};

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        for num_rows in [Exact(100), Absent] {
            let input: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows,
                    total_byte_size: Exact(800),
                    column_statistics: vec![
                        ColumnStatistics {
                            null_count: Exact(30),
                            distinct_count: Exact(50),
                            min_value: Exact(ScalarValue::Int32(Some(1))),
                            max_value: Exact(ScalarValue::Int32(Some(50))),
                            sum_value: Exact(ScalarValue::Int64(Some(1000))),
                            byte_size: Exact(400),
                        };
                        2
                    ],
                },
                schema.clone(),
            ));
            let predicate = is_null(col("a", &schema)?)?;
            let filter = FilterExecBuilder::new(predicate, input)
                .apply_projection(Some(vec![1, 0]))?
                .build()?;
            let stats =
                StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;

            // Without an exact input row count, the null count is an estimate.
            let rows = if num_rows == Absent {
                Inexact(30)
            } else {
                Exact(30)
            };
            assert_eq!(stats.num_rows, rows);
            // The projection moves the checked column to index 1.
            let checked = &stats.column_statistics[1];
            assert_eq!(checked.null_count, rows);
            assert_eq!(checked.distinct_count, Exact(0));
            assert_eq!(checked.min_value, Absent);
            assert_eq!(checked.max_value, Absent);
            assert_eq!(checked.sum_value, Absent);
            let other_nulls = if num_rows == Absent {
                Inexact(30)
            } else {
                Inexact(9)
            };
            assert_eq!(stats.column_statistics[0].null_count, other_nulls);
            assert_eq!(stats.column_statistics[0].distinct_count, Inexact(30));
            let (total_bytes, column_bytes) = if num_rows == Absent {
                // The null count determines rows, but not the fraction of input bytes.
                (Absent, Absent)
            } else {
                (Inexact(240), Inexact(120))
            };
            assert_eq!(stats.total_byte_size, total_bytes);
            assert_eq!(checked.byte_size, column_bytes);
            assert_eq!(stats.column_statistics[0].byte_size, column_bytes);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_is_not_null_column_stats() -> Result<()> {
        use Precision::{Exact, Inexact};

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let input: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Inexact(100),
                total_byte_size: Exact(800),
                column_statistics: vec![
                    ColumnStatistics {
                        null_count: Inexact(50),
                        distinct_count: Exact(80),
                        min_value: Exact(ScalarValue::Int32(Some(1))),
                        byte_size: Exact(400),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        null_count: Inexact(60),
                        distinct_count: Inexact(90),
                        byte_size: Exact(400),
                        ..Default::default()
                    },
                ],
            },
            schema.clone(),
        ));
        let predicate = is_not_null(col("a", &schema)?)?;
        let filter = FilterExecBuilder::new(predicate, input).build()?;
        let stats = StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;

        // 100 rows minus 50 nulls, where the default selectivity gives 20 rows.
        assert_eq!(stats.num_rows, Inexact(50));
        assert_eq!(stats.total_byte_size, Inexact(400));
        // The surviving null count is exactly zero even though the input counts
        // and the resulting row count are estimates.
        let checked = &stats.column_statistics[0];
        assert_eq!(checked.null_count, Exact(0));
        assert_eq!(checked.distinct_count, Inexact(50));
        assert_eq!(checked.min_value, Inexact(ScalarValue::Int32(Some(1))));
        assert_eq!(checked.byte_size, Inexact(200));
        let other = &stats.column_statistics[1];
        assert_eq!(other.null_count, Inexact(30));
        assert_eq!(other.distinct_count, Inexact(50));
        assert_eq!(other.byte_size, Inexact(200));
        Ok(())
    }

    fn non_predicate_null_count_fixture() -> (Schema, Statistics) {
        use Precision::Exact;

        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("tag", DataType::Utf8, true),
            Field::new("flag", DataType::Int32, true),
            Field::new("non_null", DataType::Int32, false),
        ]);
        let stats = Statistics {
            num_rows: Exact(1000),
            total_byte_size: Exact(16000),
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Exact(300),
                    min_value: Exact(ScalarValue::Int32(Some(1))),
                    max_value: Exact(ScalarValue::Int32(Some(700))),
                    ..Default::default()
                },
                ColumnStatistics {
                    null_count: Exact(0),
                    ..Default::default()
                },
                ColumnStatistics {
                    null_count: Exact(301),
                    ..Default::default()
                },
                ColumnStatistics {
                    null_count: Exact(0),
                    min_value: Exact(ScalarValue::Int32(Some(1))),
                    max_value: Exact(ScalarValue::Int32(Some(700))),
                    ..Default::default()
                },
            ],
        };
        (schema, stats)
    }

    #[tokio::test]
    async fn test_filter_statistics_scales_non_predicate_null_count() -> Result<()> {
        use Precision::{Absent, Exact, Inexact};

        let (schema, base_stats) = non_predicate_null_count_fixture();
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(StatisticsExec::new(base_stats.clone(), schema.clone()));

        // Default 20% selectivity on `tag = 'hit'` -> 200 rows; `k` nulls scale 300 * 0.2 = 60.
        let tag_filter = FilterExecBuilder::new(
            binary(col("tag", &schema)?, Operator::Eq, lit("hit"), &schema)?,
            Arc::clone(&input),
        )
        .build()?;
        let tag_stats =
            StatisticsContext::new().compute(&tag_filter, &StatisticsArgs::new())?;
        assert_eq!(tag_stats.num_rows, Inexact(200));
        assert_eq!(tag_stats.column_statistics[0].null_count, Inexact(60));
        // Scaling a known zero null count must not turn it inexact.
        assert_eq!(tag_stats.column_statistics[3].null_count, Exact(0));

        // `flag > 10 OR flag IS NULL` references `flag` without rejecting its nulls:
        // `flag` is only capped at 200 rows, while non-predicate `k` scales to 60.
        let or_null_filter = FilterExecBuilder::new(
            binary(
                binary(col("flag", &schema)?, Operator::Gt, lit(10), &schema)?,
                Operator::Or,
                is_null(col("flag", &schema)?)?,
                &schema,
            )?,
            Arc::clone(&input),
        )
        .build()?;
        let or_null_stats =
            StatisticsContext::new().compute(&or_null_filter, &StatisticsArgs::new())?;
        assert_eq!(or_null_stats.num_rows, Inexact(200));
        assert_eq!(or_null_stats.column_statistics[0].null_count, Inexact(60));
        assert_eq!(or_null_stats.column_statistics[2].null_count, Inexact(200));

        // `flag IS NULL` -> 301 rows (selectivity 0.301); `k` nulls scale ceil(300 * 0.301) = 91.
        let flag_filter =
            FilterExecBuilder::new(is_null(col("flag", &schema)?)?, Arc::clone(&input))
                .build()?;
        let flag_stats =
            StatisticsContext::new().compute(&flag_filter, &StatisticsArgs::new())?;
        assert_eq!(flag_stats.num_rows, Exact(301));
        assert_eq!(flag_stats.column_statistics[0].null_count, Inexact(91));
        assert_eq!(flag_stats.column_statistics[3].null_count, Exact(0));

        // Without an input row count there is no selectivity to scale by, so
        // non-predicate columns are only capped while exact zeros stay exact.
        let absent_input: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Absent,
                ..base_stats
            },
            schema.clone(),
        ));
        let absent_filter =
            FilterExecBuilder::new(is_null(col("flag", &schema)?)?, absent_input)
                .build()?;
        let absent_stats =
            StatisticsContext::new().compute(&absent_filter, &StatisticsArgs::new())?;
        assert_eq!(absent_stats.num_rows, Inexact(301));
        assert_eq!(absent_stats.column_statistics[0].null_count, Inexact(300));
        assert_eq!(absent_stats.column_statistics[3].null_count, Exact(0));

        // Interval-analysis path (`collect_new_statistics`): `k > 300` rejects
        // nulls in `k` and preserves `non_null`'s exact zero null count.
        let range_filter = FilterExecBuilder::new(
            binary(col("k", &schema)?, Operator::Gt, lit(300), &schema)?,
            input,
        )
        .build()?;
        let range_stats =
            StatisticsContext::new().compute(&range_filter, &StatisticsArgs::new())?;
        assert_eq!(range_stats.column_statistics[0].null_count, Exact(0));
        assert_eq!(range_stats.column_statistics[3].null_count, Exact(0));
        Ok(())
    }

    #[test]
    fn test_scale_null_count_at_rows() {
        use Precision::{Exact, Inexact};

        for (null_count, selectivity, filtered_num_rows, expected) in [
            // Exact zero stays exact; an estimated zero stays inexact.
            (Exact(0), 0.5, Inexact(200), Exact(0)),
            (Inexact(0), 0.5, Inexact(200), Inexact(0)),
            // Positive counts scale by selectivity and cap at filtered rows.
            (Exact(300), 0.5, Inexact(200), Inexact(150)),
            (Exact(300), 0.5, Inexact(100), Inexact(100)),
            (Exact(300), 0.5, Exact(0), Exact(0)),
        ] {
            assert_eq!(
                scale_null_count_at_rows(null_count, selectivity, filtered_num_rows),
                expected,
            );
        }
    }

    #[tokio::test]
    async fn test_filter_scaled_null_count_prevents_join_cardinality_explosion()
    -> Result<()> {
        use crate::joins::{HashJoinExec, PartitionMode};
        use Precision::Inexact;
        use datafusion_common::JoinType;

        let (schema, base_stats) = non_predicate_null_count_fixture();
        let left_base: Arc<dyn ExecutionPlan> =
            Arc::new(StatisticsExec::new(base_stats.clone(), schema.clone()));
        let right_base: Arc<dyn ExecutionPlan> =
            Arc::new(StatisticsExec::new(base_stats, schema.clone()));

        let left_filtered: Arc<dyn ExecutionPlan> = Arc::new(
            FilterExecBuilder::new(
                binary(col("tag", &schema)?, Operator::Eq, lit("hit"), &schema)?,
                left_base,
            )
            .build()?,
        );
        let right_filtered: Arc<dyn ExecutionPlan> = Arc::new(
            FilterExecBuilder::new(
                is_null(col("flag", &schema)?)?,
                Arc::clone(&right_base),
            )
            .build()?,
        );

        let on = vec![(col("k", &schema)?, col("k", &schema)?)];
        let less_filtered_join = HashJoinExec::try_new(
            Arc::clone(&left_filtered),
            right_base,
            on.clone(),
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            datafusion_common::NullEquality::NullEqualsNothing,
            false,
        )?;
        let more_filtered_join = HashJoinExec::try_new(
            left_filtered,
            right_filtered,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            datafusion_common::NullEquality::NullEqualsNothing,
            false,
        )?;

        let less_stats = StatisticsContext::new()
            .compute(&less_filtered_join, &StatisticsArgs::new())?;
        let more_stats = StatisticsContext::new()
            .compute(&more_filtered_join, &StatisticsArgs::new())?;

        // With scaled null counts, non-null row bounds stay realistic instead of
        // collapsing to 0 and 1 and inflating the more-filtered join to 60_200 rows.
        assert_eq!(less_stats.num_rows, Inexact(285));
        assert_eq!(more_stats.num_rows, Inexact(286));
        Ok(())
    }

    #[test]
    fn test_string_selectivity_non_string_literal() {
        let schema =
            Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("name", 0)),
            Operator::Eq,
            lit(42_i32),
        ));
        let statistics = Statistics::new_unknown(&schema);

        // SQL coerces comparison operands, so exercise this defensive fallback directly.
        assert_eq!(
            string_selectivity(&predicate, &schema, &statistics, 0.2),
            None
        );
    }

    fn like_filter_statistics(
        num_rows: Precision<usize>,
        column: ColumnStatistics,
        pattern: Option<&str>,
        negated: bool,
    ) -> Arc<Statistics> {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows,
                total_byte_size: Precision::Absent,
                column_statistics: vec![column],
            },
            schema.clone(),
        ));
        let predicate = Arc::new(LikeExpr::new(
            negated,
            false,
            col("name", &schema).expect("name column exists"),
            lit(ScalarValue::Utf8(pattern.map(str::to_owned))),
        ));
        let filter = FilterExec::try_new(predicate, input).expect("valid LIKE filter");
        StatisticsContext::new()
            .compute(&filter, &StatisticsArgs::new())
            .expect("LIKE filter statistics")
    }

    #[test]
    fn test_filter_statistics_like_literal_patterns() {
        // SQL simplification rewrites these patterns before FilterExec sees
        // them. Construct LIKE directly to exercise physical-plan callers too.
        for (pattern, positive_rows, negative_rows) in [
            (Some("%"), 800, 0),
            (Some("%%%"), 800, 0),
            (Some(""), 40, 760),
            (Some(r"\%"), 40, 760),
            (Some(r"\_"), 40, 760),
            (Some(r"\%%"), 80, 720),
            (Some(r"%\%"), 80, 720),
            (None, 0, 0),
        ] {
            for (negated, expected_rows) in
                [(false, positive_rows), (true, negative_rows)]
            {
                let statistics = like_filter_statistics(
                    Precision::Exact(1000),
                    ColumnStatistics {
                        null_count: Precision::Exact(200),
                        distinct_count: Precision::Exact(20),
                        ..Default::default()
                    },
                    pattern,
                    negated,
                );
                assert_eq!(
                    statistics.num_rows,
                    Precision::Inexact(expected_rows),
                    "pattern={pattern:?}, negated={negated}"
                );
                assert_eq!(
                    statistics.column_statistics[0].null_count,
                    Precision::Exact(0)
                );
            }
        }
    }

    #[test]
    fn test_filter_statistics_like_missing_or_zero_counts() {
        use Precision::{Absent, Exact, Inexact};

        for (rows, nulls, distinct, positive_rows, negative_rows) in [
            (Exact(1000), Absent, Exact(20), Inexact(50), Inexact(950)),
            (
                Exact(1000),
                Exact(200),
                Exact(0),
                Inexact(160),
                Inexact(640),
            ),
            (Exact(1000), Exact(1000), Exact(0), Inexact(0), Inexact(0)),
            (Exact(0), Exact(0), Exact(0), Exact(0), Exact(0)),
            (Inexact(0), Absent, Absent, Inexact(0), Inexact(0)),
            (Absent, Absent, Exact(20), Absent, Absent),
        ] {
            for (negated, expected_rows) in
                [(false, positive_rows), (true, negative_rows)]
            {
                let statistics = like_filter_statistics(
                    rows,
                    ColumnStatistics {
                        null_count: nulls,
                        distinct_count: distinct,
                        ..Default::default()
                    },
                    Some(""),
                    negated,
                );
                assert_eq!(
                    statistics.num_rows, expected_rows,
                    "rows={rows:?}, nulls={nulls:?}, distinct={distinct:?}, negated={negated}"
                );
                assert_eq!(statistics.column_statistics[0].null_count, Exact(0));
            }
        }
    }

    #[test]
    fn test_filter_statistics_like_column_pattern_rejects_nulls() {
        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
        ]);
        for negated in [false, true] {
            let input = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows: Precision::Exact(1000),
                    total_byte_size: Precision::Absent,
                    column_statistics: [200, 300]
                        .into_iter()
                        .map(|nulls| ColumnStatistics {
                            null_count: Precision::Exact(nulls),
                            distinct_count: Precision::Exact(20),
                            ..Default::default()
                        })
                        .collect(),
                },
                schema.clone(),
            ));
            let predicate = Arc::new(LikeExpr::new(
                negated,
                false,
                col("name", &schema).expect("name column exists"),
                col("pattern", &schema).expect("pattern column exists"),
            ));
            let filter =
                FilterExec::try_new(predicate, input).expect("valid LIKE filter");
            let statistics = StatisticsContext::new()
                .compute(&filter, &StatisticsArgs::new())
                .expect("LIKE filter statistics");
            // A varying pattern retains the fallback estimate, but neither
            // operand can be NULL in any surviving row.
            assert_eq!(statistics.num_rows, Precision::Inexact(200));
            for column in &statistics.column_statistics {
                assert_eq!(column.null_count, Precision::Exact(0));
            }
        }
    }

    /// Output statistics of `a [NOT] IN (list)` on a single column `a` of the
    /// list's type.
    fn in_list_filter_statistics(
        num_rows: Precision<usize>,
        column: ColumnStatistics,
        list: &[ScalarValue],
        negated: bool,
    ) -> Result<Arc<Statistics>> {
        use datafusion_physical_expr::expressions::in_list;

        let schema = Schema::new(vec![Field::new("a", list[0].data_type(), true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows,
                total_byte_size: Precision::Absent,
                column_statistics: vec![column],
            },
            schema.clone(),
        ));
        let list = list.iter().map(|value| lit(value.clone())).collect();
        let predicate = in_list(col("a", &schema)?, list, &negated, &schema)?;
        let filter = FilterExec::try_new(predicate, input)?;
        StatisticsContext::new().compute(&filter, &StatisticsArgs::new())
    }

    fn int32_column(
        min: i32,
        max: i32,
        null_count: Precision<usize>,
    ) -> ColumnStatistics {
        ColumnStatistics {
            null_count,
            min_value: Precision::Exact(ScalarValue::Int32(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int32(Some(max))),
            ..Default::default()
        }
    }

    fn int32_list(values: &[Option<i32>]) -> Vec<ScalarValue> {
        values
            .iter()
            .map(|&value| ScalarValue::Int32(value))
            .collect()
    }

    /// An integer column without a distinct count has the values from min to
    /// max as its distinct values (#25621).
    #[test]
    fn test_filter_statistics_in_list_values() -> Result<()> {
        for (list, in_rows, not_in_rows) in [
            (vec![Some(2), Some(3)], 200, 800),
            ((1..=10).map(Some).collect(), 1000, 0),
            // A value outside min and max matches nothing.
            (vec![Some(5), Some(50)], 100, 900),
            // A repeated value counts once.
            (vec![Some(2), Some(2), Some(3)], 200, 800),
            // A NULL item matches nothing, and `NOT IN` with one is never TRUE.
            (vec![Some(2), None], 100, 0),
            (vec![None], 0, 0),
        ] {
            for (negated, expected_rows) in [(false, in_rows), (true, not_in_rows)] {
                let statistics = in_list_filter_statistics(
                    Precision::Exact(1000),
                    int32_column(1, 10, Precision::Exact(0)),
                    &int32_list(&list),
                    negated,
                )?;
                assert_eq!(
                    statistics.num_rows,
                    Precision::Inexact(expected_rows),
                    "list={list:?}, negated={negated}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_filter_statistics_in_list_null_and_row_counts() -> Result<()> {
        use Precision::{Absent, Exact, Inexact};

        let list = int32_list(&[Some(1), Some(2)]);
        for (rows, nulls, in_rows, not_in_rows) in [
            // The estimate applies within the non-null rows.
            (Exact(1000), Exact(200), Inexact(160), Inexact(640)),
            // An unknown null count is taken as zero.
            (Exact(1000), Absent, Inexact(200), Inexact(800)),
        ] {
            for (negated, expected_rows) in [(false, in_rows), (true, not_in_rows)] {
                let statistics = in_list_filter_statistics(
                    rows,
                    int32_column(1, 10, nulls),
                    &list,
                    negated,
                )?;
                assert_eq!(
                    statistics.num_rows, expected_rows,
                    "rows={rows:?}, nulls={nulls:?}, negated={negated}"
                );
                assert_eq!(statistics.column_statistics[0].null_count, Exact(0));
            }
        }

        // A range wider than the non-null rows holds no more distinct values
        // than there are rows.
        for (negated, expected_rows) in [(false, 2), (true, 98)] {
            let statistics = in_list_filter_statistics(
                Exact(100),
                int32_column(1, 1000, Exact(0)),
                &list,
                negated,
            )?;
            assert_eq!(statistics.num_rows, Inexact(expected_rows));
        }
        Ok(())
    }

    #[test]
    fn test_filter_statistics_in_list_with_a_distinct_count() -> Result<()> {
        let strings = ["a", "b", "c", "d"].map(ScalarValue::from);
        let integers = int32_list(&[Some(5), Some(6)]);
        for (column, list, in_rows, not_in_rows) in [
            (
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    distinct_count: Precision::Inexact(50),
                    ..Default::default()
                },
                &strings[..],
                80,
                920,
            ),
            // A typed NULL bound is unknown. It does not place every value
            // outside the column's range.
            (
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    distinct_count: Precision::Exact(10),
                    min_value: Precision::Exact(ScalarValue::Int32(Some(1))),
                    max_value: Precision::Exact(ScalarValue::Int32(None)),
                    ..Default::default()
                },
                &integers[..],
                200,
                800,
            ),
        ] {
            for (negated, expected_rows) in [(false, in_rows), (true, not_in_rows)] {
                let statistics = in_list_filter_statistics(
                    Precision::Exact(1000),
                    column.clone(),
                    list,
                    negated,
                )?;
                assert_eq!(
                    statistics.num_rows,
                    Precision::Inexact(expected_rows),
                    "list={list:?}, negated={negated}"
                );
            }
        }
        Ok(())
    }

    /// Without a distinct count, only integer and `Date32` columns count the
    /// values from min to max. Other types keep the default selectivity.
    #[test]
    fn test_filter_statistics_in_list_by_type_without_a_distinct_count() -> Result<()> {
        // The min 1, the max 10, and the list (2, 3, 4), in days.
        for ([min, max, list @ ..], in_rows, not_in_rows) in [
            (
                [1, 10, 2, 3, 4].map(|day| ScalarValue::Date32(Some(day))),
                300,
                700,
            ),
            (
                [1, 10, 2, 3, 4].map(|day| ScalarValue::Date64(Some(day * 86_400_000))),
                200,
                200,
            ),
        ] {
            let column = ColumnStatistics {
                null_count: Precision::Exact(0),
                min_value: Precision::Exact(min),
                max_value: Precision::Exact(max),
                ..Default::default()
            };
            for (negated, expected_rows) in [(false, in_rows), (true, not_in_rows)] {
                let statistics = in_list_filter_statistics(
                    Precision::Exact(1000),
                    column.clone(),
                    &list,
                    negated,
                )?;
                assert_eq!(
                    statistics.num_rows,
                    Precision::Inexact(expected_rows),
                    "list={list:?}, negated={negated}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_filter_statistics_in_list_with_fallback() -> Result<()> {
        use datafusion_physical_expr::expressions::in_list;

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let a = col("a", &schema)?;
        let b = col("b", &schema)?;
        let literal_list = in_list(Arc::clone(&a), vec![lit(1i32)], &false, &schema)?;
        let cases = [
            // A list item that is not a literal.
            (
                in_list(
                    Arc::clone(&a),
                    vec![lit(1i32), Arc::clone(&b)],
                    &false,
                    &schema,
                )?,
                200,
            ),
            (Arc::clone(&literal_list), 10),
            (
                conjunction([
                    Arc::clone(&literal_list),
                    binary(Arc::clone(&b), Operator::Gt, lit(5i32), &schema)?,
                ]),
                5,
            ),
            (
                conjunction([
                    literal_list,
                    binary(b, Operator::NotEq, lit(5i32), &schema)?,
                ]),
                2,
            ),
        ];
        for (predicate, expected_rows) in cases {
            let input = Arc::new(StatisticsExec::new(
                Statistics {
                    num_rows: Precision::Exact(1000),
                    total_byte_size: Precision::Absent,
                    column_statistics: vec![
                        int32_column(1, 100, Precision::Exact(0)),
                        int32_column(1, 10, Precision::Exact(0)),
                    ],
                },
                schema.clone(),
            ));
            let filter = FilterExec::try_new(Arc::clone(&predicate), input)?;
            let statistics =
                StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;
            assert_eq!(
                statistics.num_rows,
                Precision::Inexact(expected_rows),
                "predicate={predicate}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_filter_statistics_mixed_conjunction_string_equality_ndv() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("size", DataType::Int32, false),
            Field::new("kind", DataType::Utf8, true),
        ]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Exact(1000),
                column_statistics: vec![
                    int32_column(1, 20, Precision::Exact(0)),
                    ColumnStatistics {
                        null_count: Precision::Exact(500),
                        distinct_count: Precision::Exact(10),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            schema.clone(),
        ));
        let predicate = conjunction([
            binary(col("size", &schema)?, Operator::Gt, lit(10i32), &schema)?,
            binary(col("kind", &schema)?, Operator::Eq, lit("STEEL"), &schema)?,
        ]);
        let filter = FilterExec::try_new(predicate, input)?;
        let statistics =
            StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(25));
        assert_eq!(
            statistics.column_statistics[1].distinct_count,
            Precision::Inexact(1)
        );
        Ok(())
    }

    #[test]
    fn test_filter_statistics_same_column_residuals() -> Result<()> {
        use datafusion_physical_expr::expressions::in_list;

        let schema = Schema::new(vec![
            Field::new("kind", DataType::Utf8, true),
            Field::new("color", DataType::Utf8, true),
        ]);
        let column = ColumnStatistics {
            null_count: Precision::Exact(500),
            distinct_count: Precision::Exact(10),
            ..Default::default()
        };
        let input: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Exact(1000),
                column_statistics: vec![column; 2],
                ..Default::default()
            },
            schema.clone(),
        ));
        let kind = col("kind", &schema)?;
        let comparisons = ["A", "B", "C", "D", "E"]
            .into_iter()
            .map(|value| binary(Arc::clone(&kind), Operator::NotEq, lit(value), &schema))
            .collect::<Result<Vec<_>>>()?;
        let not_in = in_list(kind, vec![lit("B"), lit("C")], &true, &schema)?;
        let color_ne =
            binary(col("color", &schema)?, Operator::NotEq, lit("A"), &schema)?;
        let mut estimates = Vec::new();
        for predicate in [
            Arc::clone(&comparisons[0]),
            conjunction(comparisons[..3].iter().cloned()),
            conjunction(comparisons.iter().cloned()),
            conjunction([Arc::clone(&comparisons[0]), not_in]),
            conjunction([Arc::clone(&comparisons[0]), color_ne]),
        ] {
            let filter = FilterExec::try_new(predicate, Arc::clone(&input))?;
            let stats =
                StatisticsContext::new().compute(&filter, &StatisticsArgs::new())?;
            estimates.push(stats.num_rows);
        }
        // The strongest estimate on `kind` accounts for its NULLs once.
        assert_eq!(estimates, [450, 450, 450, 400, 203].map(Precision::Inexact));
        Ok(())
    }

    #[test]
    fn test_filter_statistics_fetch_preserves_singleton() -> Result<()> {
        use Precision::{Absent, Exact, Inexact};

        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema,
        ));
        let filter = FilterExecBuilder::new(lit(true), input)
            .with_fetch(Some(3))
            .build()?;
        // A positive fetch keeps the singleton that its input reports, for
        // both overall and partition stats.
        for num_rows in [Exact(100), Inexact(100), Absent] {
            for partition in [None, Some(0)] {
                let stats = filter.statistics_with_fetch(
                    Statistics {
                        num_rows,
                        total_byte_size: Absent,
                        column_statistics: vec![ColumnStatistics {
                            null_count: Exact(0),
                            distinct_count: Exact(1),
                            min_value: Exact(ScalarValue::Int32(Some(5))),
                            max_value: Exact(ScalarValue::Int32(Some(5))),
                            ..Default::default()
                        }],
                    },
                    partition,
                )?;
                let column = &stats.column_statistics[0];
                assert_eq!(column.null_count, Exact(0));
                assert!(column.is_singleton());
                assert_eq!(column.distinct_count, Exact(1));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_fetch_statistics_match_execution() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )?;
        for partitions in [1, 2] {
            let input: Arc<dyn ExecutionPlan> = test::TestMemoryExec::try_new_exec(
                &vec![vec![batch.clone()]; partitions],
                Arc::clone(&schema),
                None,
            )?;
            for fetch in [0, 3] {
                let filter: Arc<dyn ExecutionPlan> = Arc::new(
                    FilterExecBuilder::new(lit(true), Arc::clone(&input))
                        .with_fetch(Some(fetch))
                        .build()?,
                );
                let stats = StatisticsContext::new()
                    .compute(filter.as_ref(), &StatisticsArgs::new())?;
                let partition_stats = StatisticsContext::new().compute(
                    filter.as_ref(),
                    &StatisticsArgs::new().with_partition(Some(0)),
                )?;
                assert_eq!(stats.num_rows.get_value(), Some(&(fetch * partitions)));
                assert_eq!(partition_stats.num_rows.get_value(), Some(&fetch));
                let batches = crate::execution_plan::collect(
                    filter,
                    Arc::new(TaskContext::default()),
                )
                .await?;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    fetch * partitions
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_filter_fetch_null_column_statistics() -> Result<()> {
        use Precision::{Exact, Inexact};

        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let stats = Statistics {
            num_rows: Exact(100),
            total_byte_size: Exact(400),
            column_statistics: vec![ColumnStatistics {
                null_count: Exact(100),
                distinct_count: Exact(0),
                byte_size: Exact(400),
                ..Default::default()
            }],
        };
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            StatisticsExec::new(stats.clone(), schema.clone())
                .with_partition_statistics(vec![stats.clone()]),
        );
        for fetch in [0, 3, 200] {
            let filter =
                FilterExecBuilder::new(is_null(col("a", &schema)?)?, Arc::clone(&input))
                    .with_fetch(Some(fetch))
                    .build()?;
            let output = filter.statistics_with_fetch(stats.clone(), None)?;
            assert_eq!(output.num_rows, Exact(fetch.min(100)));
            assert_eq!(output.column_statistics[0].null_count, output.num_rows);
            assert_eq!(output.column_statistics[0].distinct_count, Exact(0));
            let expected_bytes = match fetch {
                0 => Exact(0),
                3 => Inexact(12),
                _ => Exact(400),
            };
            assert_eq!(output.total_byte_size, expected_bytes);
            assert_eq!(output.column_statistics[0].byte_size, expected_bytes);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_singleton_precision() -> Result<()> {
        use Precision::{Exact, Inexact};

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        // The bounds include 5, but no row contains it.
        let values = Int32Array::from_iter_values(
            (0..1000).map(|i| if i % 2 == 0 { 1 } else { 100 }),
        );
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])?;
        let input = test::TestMemoryExec::try_new_exec(
            &[vec![batch]],
            Arc::clone(&schema),
            None,
        )?;
        let mut input_stats = StatisticsContext::new()
            .compute(input.as_ref(), &StatisticsArgs::new())?
            .as_ref()
            .clone();
        // Supply the bounds a file scan could report for these rows.
        input_stats.column_statistics[0].min_value = Exact(ScalarValue::Int32(Some(1)));
        input_stats.column_statistics[0].max_value = Exact(ScalarValue::Int32(Some(100)));
        let predicate = binary(col("a", &schema)?, Operator::Eq, lit(5i32), &schema)?;
        let filter = FilterExecBuilder::new(predicate, input).build()?;
        let stats = filter
            .statistics_from_inputs(&[Arc::new(input_stats)], &StatisticsArgs::new())?;
        let batches =
            collect(filter.execute(0, Arc::new(TaskContext::default()))?).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        assert_eq!(stats.column_statistics[0].distinct_count, Inexact(1));
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_null_checks_match_execution() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        for values in [
            vec![Some(1), None, Some(3), Some(4)],
            vec![None, None],
            vec![Some(1), Some(2)],
            vec![],
        ] {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(values.clone())),
                    Arc::new(Int32Array::from(values)),
                ],
            )?;
            for partitions in [1, 2] {
                let input: Arc<dyn ExecutionPlan> = test::TestMemoryExec::try_new_exec(
                    &vec![vec![batch.clone()]; partitions],
                    Arc::clone(&schema),
                    None,
                )?;
                for predicate in [
                    is_null(col("a", &schema)?)?,
                    is_not_null(col("a", &schema)?)?,
                ] {
                    for fetch in [None, Some(0), Some(1)] {
                        let filter: Arc<dyn ExecutionPlan> = Arc::new(
                            FilterExecBuilder::new(
                                Arc::clone(&predicate),
                                Arc::clone(&input),
                            )
                            .with_fetch(fetch)
                            .build()?,
                        );
                        let stats = StatisticsContext::new()
                            .compute(filter.as_ref(), &StatisticsArgs::new())?;
                        let batches = crate::execution_plan::collect(
                            filter,
                            Arc::new(TaskContext::default()),
                        )
                        .await?;
                        let rows = batches.iter().map(RecordBatch::num_rows).sum();
                        if fetch.is_none() || stats.num_rows.is_exact() == Some(true) {
                            assert_eq!(stats.num_rows, Precision::Exact(rows));
                        } else {
                            // Each partition stops at the fetch, so the total
                            // over several partitions is only an upper bound.
                            assert!(
                                matches!(stats.num_rows, Precision::Inexact(n) if n >= rows)
                            );
                        }
                        let checked = &stats.column_statistics[0];
                        if predicate.downcast_ref::<IsNullExpr>().is_some() {
                            assert_eq!(checked.null_count, stats.num_rows);
                            assert_eq!(checked.distinct_count, Precision::Exact(0));
                        } else {
                            assert_eq!(checked.null_count, Precision::Exact(0));
                        }
                        for column in &stats.column_statistics {
                            assert!(
                                column.null_count.get_value().unwrap()
                                    <= stats.num_rows.get_value().unwrap()
                            );
                        }
                        if stats.num_rows == Precision::Exact(0) {
                            assert_eq!(stats.total_byte_size, Precision::Exact(0));
                            let column = &stats.column_statistics[0];
                            assert_eq!(column.null_count, Precision::Exact(0));
                            assert_eq!(column.distinct_count, Precision::Exact(0));
                            assert_eq!(column.byte_size, Precision::Exact(0));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_statistics_is_not_null_rejects_nulls() -> Result<()> {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, true)]);
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(100),
                total_byte_size: Precision::Inexact(1000),
                column_statistics: vec![ColumnStatistics {
                    null_count: Precision::Absent,
                    distinct_count: Precision::Inexact(60),
                    byte_size: Precision::Exact(1000),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // `name IS NOT NULL` keeps only non-null rows, so the surviving null
        // count is exactly zero. Without an input null count, the check uses
        // the default selectivity.
        let predicate: Arc<dyn PhysicalExpr> = is_not_null(col("name", &schema)?)?;
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);

        let statistics =
            StatisticsContext::new().compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Inexact(20));
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        assert_eq!(
            statistics.column_statistics[0].byte_size,
            Precision::Inexact(200)
        );
        assert_eq!(
            statistics.column_statistics[0].distinct_count,
            Precision::Inexact(20)
        );
        Ok(())
    }

    // ---------------------------------------------------------------
    // Unit tests for compute_fallback_selectivity
    // ---------------------------------------------------------------

    fn fallback_selectivity_for_columns(
        conjuncts: &[&Arc<dyn PhysicalExpr>],
        schema: &Schema,
        column_statistics: Vec<ColumnStatistics>,
    ) -> f64 {
        let stats = Statistics {
            column_statistics,
            ..Default::default()
        };
        compute_fallback_selectivity(conjuncts, schema, &stats, 20)
    }

    #[test]
    fn test_fallback_selectivity_single_handled_equality() {
        // col_0 = <expr>, NDV(col_0) = 100 → selectivity = 1/100
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let predicate: Arc<dyn PhysicalExpr> = binary(
            col("a", &schema).unwrap(),
            Operator::Eq,
            lit(42i32),
            &schema,
        )
        .unwrap();
        let col_stats = vec![ColumnStatistics {
            distinct_count: Precision::Inexact(100),
            ..Default::default()
        }];
        let result = fallback_selectivity_for_columns(&[&predicate], &schema, col_stats);
        assert!(
            (result - 0.01).abs() < 1e-12,
            "expected 1/100 = 0.01, got {result}"
        );
    }

    #[test]
    fn test_fallback_selectivity_missing_column_statistics() {
        // col_0 = <expr>, but col_stats is empty. -> NDV is unknown, default selectivity is applied.
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let predicate: Arc<dyn PhysicalExpr> = binary(
            col("a", &schema).unwrap(),
            Operator::Eq,
            lit(42i32),
            &schema,
        )
        .unwrap();
        // Empty column statistics, so getting index 0 will return None
        let col_stats = vec![];
        let result = fallback_selectivity_for_columns(&[&predicate], &schema, col_stats);
        assert!(
            (result - 0.2).abs() < 1e-12,
            "expected default selectivity 0.2, got {result}"
        );
    }

    #[test]
    fn test_fallback_selectivity_multiple_unhandled_conjuncts() {
        // s <> 1 AND t <> 2 AND u <> 3
        // All three selectivities are unknown → selectivity = default once = 0.2
        let schema = Schema::new(vec![
            Field::new("s", DataType::Int32, false),
            Field::new("t", DataType::Int32, false),
            Field::new("u", DataType::Int32, false),
        ]);
        // Simulate three non-equality conjuncts via NotEq operators
        let pred1 = binary(
            col("s", &schema).unwrap(),
            Operator::NotEq,
            lit(1i32),
            &schema,
        )
        .unwrap();
        let pred2 = binary(
            col("t", &schema).unwrap(),
            Operator::NotEq,
            lit(2i32),
            &schema,
        )
        .unwrap();
        let pred3 = binary(
            col("u", &schema).unwrap(),
            Operator::NotEq,
            lit(3i32),
            &schema,
        )
        .unwrap();
        let combined: Arc<dyn PhysicalExpr> = conjunction(vec![pred1, pred2, pred3]);
        let col_stats = vec![
            ColumnStatistics::new_unknown(),
            ColumnStatistics::new_unknown(),
            ColumnStatistics::new_unknown(),
        ];
        let result = fallback_selectivity_for_columns(
            &split_conjunction(&combined),
            &schema,
            col_stats,
        );
        // default_selectivity applied exactly once: 0.2
        assert!((result - 0.2).abs() < 1e-12, "expected 0.2, got {result}");
    }

    #[test]
    fn test_fallback_selectivity_mixed_handled_and_unhandled() {
        // col_a = 42 AND col_b <> 2
        // col_a has NDV=50, col_b is unhandled
        // selectivity = (1/50) * 0.2 = 0.004
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let eq_pred = binary(
            col("a", &schema).unwrap(),
            Operator::Eq,
            lit(42i32),
            &schema,
        )
        .unwrap();
        let neq_pred = binary(
            col("b", &schema).unwrap(),
            Operator::NotEq,
            lit(2i32),
            &schema,
        )
        .unwrap();
        let combined: Arc<dyn PhysicalExpr> = conjunction(vec![eq_pred, neq_pred]);
        let col_stats = vec![
            ColumnStatistics {
                distinct_count: Precision::Inexact(50),
                ..Default::default()
            },
            ColumnStatistics::new_unknown(),
        ];
        let result = fallback_selectivity_for_columns(
            &split_conjunction(&combined),
            &schema,
            col_stats,
        );
        let expected = (1.0 / 50.0) * 0.2;
        assert!(
            (result - expected).abs() < 1e-12,
            "expected {expected}, got {result}"
        );
    }

    #[test]
    fn test_fallback_selectivity_col_eq_col_uses_max_ndv() {
        // col_a = col_b uses 1 / max(NDV_left, NDV_right). We verify both column
        // orderings to ensure the max is taken symmetrically.
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);

        // (a=100, b=200) → right NDV dominates → 1/200
        let pred_ab: Arc<dyn PhysicalExpr> = binary(
            col("a", &schema).unwrap(),
            Operator::Eq,
            col("b", &schema).unwrap(),
            &schema,
        )
        .unwrap();
        let stats_ab = vec![
            ColumnStatistics {
                distinct_count: Precision::Inexact(100),
                ..Default::default()
            },
            ColumnStatistics {
                distinct_count: Precision::Inexact(200),
                ..Default::default()
            },
        ];
        let result_ab = fallback_selectivity_for_columns(&[&pred_ab], &schema, stats_ab);
        assert!(
            (result_ab - 1.0 / 200.0).abs() < 1e-12,
            "expected 1/200 (right NDV dominates), got {result_ab}"
        );

        // (a=500, b=100) → left NDV dominates → 1/500
        let pred_ba: Arc<dyn PhysicalExpr> = binary(
            col("a", &schema).unwrap(),
            Operator::Eq,
            col("b", &schema).unwrap(),
            &schema,
        )
        .unwrap();
        let stats_ba = vec![
            ColumnStatistics {
                distinct_count: Precision::Exact(500),
                ..Default::default()
            },
            ColumnStatistics {
                distinct_count: Precision::Exact(100),
                ..Default::default()
            },
        ];
        let result_ba = fallback_selectivity_for_columns(&[&pred_ba], &schema, stats_ba);
        assert!(
            (result_ba - 1.0 / 500.0).abs() < 1e-12,
            "expected 1/500 (left NDV dominates), got {result_ba}"
        );
    }

    /// Verify that `FilterExec` uses NDV-based fallback selectivity for predicates
    /// that `check_support` cannot handle. A Utf8 equality `name = 'alice'` fails
    /// interval analysis, so the filter falls back to `1 / NDV` instead of the
    /// flat 20% default.
    #[tokio::test]
    async fn test_filter_statistics_fallback_uses_ndv_for_unsupported_predicate() {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, false)]);
        // 1000 rows, NDV = 200 for the `name` column.
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(200),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        // Utf8 equality fails `check_support`, triggering the NDV fallback.
        // Expected selectivity = 1 / 200 = 0.005 → num_rows = 1000 * 0.005 = 5.
        let predicate: Arc<dyn PhysicalExpr> = binary(
            col("name", &schema).unwrap(),
            Operator::Eq,
            lit("alice"),
            &schema,
        )
        .unwrap();
        let filter = Arc::new(FilterExec::try_new(predicate, input).unwrap());
        let stats = StatisticsContext::new()
            .compute(filter.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Inexact(5));
    }

    /// Verify that `FilterExec` uses NDV-based fallback selectivity for a scalar
    /// subquery equality predicate `a = <ScalarSubqueryExpr>`.
    ///
    /// The scalar subquery is unresolved during planning and fails interval
    /// analysis (`check_support`), but the fallback heuristic estimates
    /// selectivity as `1.0 / NDV` rather than the flat 20% default.
    #[tokio::test]
    async fn test_filter_statistics_fallback_scalar_subquery_uses_ndv() {
        use datafusion_expr::physical_planning_context::{
            ScalarSubqueryResults, SubqueryIndex,
        };
        use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;

        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        // 1000 rows, NDV = 200 for column `a`.
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(200),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let subquery_expr = Arc::new(ScalarSubqueryExpr::new(
            DataType::Int32,
            false,
            SubqueryIndex::new(0),
            ScalarSubqueryResults::new(1),
        ));

        // a = <ScalarSubqueryExpr>
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            col("a", &schema).unwrap(),
            Operator::Eq,
            subquery_expr,
        ));

        let filter = Arc::new(FilterExec::try_new(predicate, input).unwrap());
        let stats = StatisticsContext::new()
            .compute(filter.as_ref(), &StatisticsArgs::new())
            .unwrap();

        // Expected selectivity = 1 / 200 = 0.005 -> 1000 * 0.005 = 5 rows
        // (rather than 20% default = 200 rows).
        assert_eq!(stats.num_rows, Precision::Inexact(5));
    }

    /// Verify that a `CAST(a AS Int64) = <ScalarSubqueryExpr>` predicate — where
    /// the column is wrapped in a `CastExpr` and the subquery is unresolved —
    /// falls back to the default selectivity (20%) because `column_ndv` does
    /// not unwrap casts.
    #[tokio::test]
    async fn test_filter_statistics_fallback_cast_scalar_subquery_uses_default() {
        use datafusion_expr::physical_planning_context::{
            ScalarSubqueryResults, SubqueryIndex,
        };
        use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;

        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        // 1000 rows, NDV = 200 for column `a`.
        let input = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(1000),
                total_byte_size: Precision::Absent,
                column_statistics: vec![ColumnStatistics {
                    distinct_count: Precision::Inexact(200),
                    ..Default::default()
                }],
            },
            schema.clone(),
        ));

        let subquery_expr = Arc::new(ScalarSubqueryExpr::new(
            DataType::Int64,
            false,
            SubqueryIndex::new(0),
            ScalarSubqueryResults::new(1),
        ));

        // CAST(a AS Int64) = <ScalarSubqueryExpr>
        let cast_col: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
            col("a", &schema).unwrap(),
            DataType::Int64,
            None,
        ));
        let predicate: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(cast_col, Operator::Eq, subquery_expr));

        let filter = Arc::new(
            FilterExec::try_new(predicate, input)
                .unwrap()
                .with_default_selectivity(20)
                .unwrap(),
        );
        let stats = StatisticsContext::new()
            .compute(filter.as_ref(), &StatisticsArgs::new())
            .unwrap();

        // CAST wraps the column, so column_ndv returns None.
        // Falls back to default selectivity 20% -> 1000 * 0.20 = 200 rows.
        assert_eq!(stats.num_rows, Precision::Inexact(200));
    }

    #[test]
    fn test_fallback_selectivity_right_col_uses_ndv() {
        // <scalar_expr> = col_a: column is on the right-hand side of the equality.
        // Verifies that column_ndv identifies the NDV regardless of operand order,
        // yielding 1 / NDV(col_a) rather than falling back to default selectivity.
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let predicate: Arc<dyn PhysicalExpr> = binary(
            lit(42i32),
            Operator::Eq,
            col("a", &schema).unwrap(),
            &schema,
        )
        .unwrap();
        let col_stats = vec![ColumnStatistics {
            distinct_count: Precision::Inexact(80),
            ..Default::default()
        }];
        let result = fallback_selectivity_for_columns(&[&predicate], &schema, col_stats);
        let expected = 1.0 / 80.0;
        assert!(
            (result - expected).abs() < 1e-12,
            "expected 1/80 = {expected} when column is on the right side, got {result}"
        );
    }

    #[test]
    fn test_fallback_selectivity_ndv_zero_falls_back_to_default() {
        // col = lit where the column statistics report NDV = 0 (empty table or
        // unknown). `column_ndv` returns None for ndv == 0, so the conjunct is
        // unhandled and the default selectivity is applied.
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let predicate: Arc<dyn PhysicalExpr> =
            binary(col("a", &schema).unwrap(), Operator::Eq, lit(1i32), &schema).unwrap();
        let col_stats = vec![ColumnStatistics {
            distinct_count: Precision::Exact(0), // ndv == 0 → column_ndv returns None
            ..Default::default()
        }];
        let result = fallback_selectivity_for_columns(&[&predicate], &schema, col_stats);
        assert!(
            (result - 0.2).abs() < 1e-12,
            "expected default 0.2 when ndv=0, got {result}"
        );
    }

    #[test]
    fn test_fallback_selectivity_col_eq_col_no_ndv_falls_back_to_default() {
        // col_a = col_b where neither column has NDV statistics.
        // Both sides return None from column_ndv, so (None, None) matches and
        // the conjunct is unhandled → default selectivity applied once.
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let predicate: Arc<dyn PhysicalExpr> = binary(
            col("a", &schema).unwrap(),
            Operator::Eq,
            col("b", &schema).unwrap(),
            &schema,
        )
        .unwrap();
        let col_stats = vec![
            ColumnStatistics::new_unknown(), // no NDV
            ColumnStatistics::new_unknown(), // no NDV
        ];
        let result = fallback_selectivity_for_columns(&[&predicate], &schema, col_stats);
        assert!(
            (result - 0.2).abs() < 1e-12,
            "expected default 0.2 when both columns lack NDV, got {result}"
        );
    }
}
