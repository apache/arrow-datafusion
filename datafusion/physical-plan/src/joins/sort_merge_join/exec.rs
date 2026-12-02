// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines the Sort-Merge join execution plan.
//! A Sort-Merge join plan consumes two sorted children plans and produces
//! joined output by given join type and other options.

use std::fmt::Formatter;
use std::sync::Arc;

use super::bitwise_stream::BitwiseSortMergeJoinStream;
use super::materializing_stream::MaterializingSortMergeJoinStream;
use super::metrics::SortMergeJoinMetrics;
use crate::execution_plan::{EmissionType, boundedness_from_children};
use crate::expressions::PhysicalSortExpr;
use crate::joins::utils::{
    JoinFilter, JoinOn, JoinOnRef, build_join_schema, check_join_is_valid,
    estimate_join_statistics, reorder_output_after_swap, swap_join_projection,
    symmetric_join_output_partitioning,
};
use crate::metrics::{ExecutionPlanMetricsSet, MetricsSet, SpillMetrics};
use crate::projection::{
    EmbeddedProjection, JoinData, ProjectionExec, try_embed_projection,
    try_pushdown_through_join_with_column_indices,
};
use crate::spill::spill_manager::SpillManager;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::RecordBatchStreamAdapter;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, InputDistributionRequirements, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, Statistics, common::can_project,
    validate_child_count,
};

use arrow::compute::SortOptions;
use arrow::datatypes::SchemaRef;
use datafusion_common::project_schema;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    JoinSide, JoinType, NullEquality, Result, assert_eq_or_internal_err, internal_err,
    plan_err,
};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::MemoryConsumer;
use datafusion_physical_expr::equivalence::{
    ProjectionMapping, join_equivalence_properties,
};
use datafusion_physical_expr_common::physical_expr::{PhysicalExprRef, fmt_sql};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, OrderingRequirements};
use futures::StreamExt;

/// Null-aware (`NOT IN`) semantics of a sort merge join, derived from
/// [`SortMergeJoinExec::null_aware`] and the join type.
///
/// Only these combinations are legal (see [`Self::try_new`]), so the
/// stream matches on this instead of re-checking `null_aware && join_type == ..`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NullAwareMode {
    /// `left.key NOT IN (right.key)`: emits left rows.
    LeftAnti,
}

impl NullAwareMode {
    /// Validates that `null_aware` may be set for this join and returns its mode.
    pub(crate) fn try_new(
        join_type: JoinType,
        num_keys: usize,
        has_filter: bool,
        null_equality: NullEquality,
        sort_options: &[SortOptions],
    ) -> Result<Self> {
        if num_keys != 1 || has_filter {
            return plan_err!("null-aware SortMergeJoin requires one key and no filter");
        }

        // NULL keys must not match each other.
        // The null-aware execution path handles UNKNOWN results separately.
        // UNKNOWN happens when `WHERE x NOT IN (NULL)`
        if null_equality != NullEquality::NullEqualsNothing {
            return plan_err!("null-aware SortMergeJoin requires NullEqualsNothing");
        }

        let mode = match join_type {
            JoinType::LeftAnti => Self::LeftAnti,
            _ => {
                return plan_err!(
                    "null-aware SortMergeJoin only supports LeftAnti, got {join_type}"
                );
            }
        };

        match mode {
            Self::LeftAnti => {
                // With a single right-side partition and NULLS FIRST,
                // the first row reveals whether the subquery contains NULL.
                if sort_options.len() != 1 || !sort_options[0].nulls_first {
                    return plan_err!(
                        "null-aware {join_type} SortMergeJoin requires NULLS FIRST ordering"
                    );
                }
                Ok(mode)
            }
        }
    }
}

/// Join execution plan that executes equi-join predicates on multiple partitions using Sort-Merge
/// join algorithm and applies an optional filter post join. Can be used to join arbitrarily large
/// inputs where one or both of the inputs don't fit in the available memory.
///
/// # Join Expressions
///
/// Equi-join predicate (e.g. `<col1> = <col2>`) expressions are represented by [`Self::on`].
///
/// Non-equality predicates, which can not be pushed down to join inputs (e.g.
/// `<col1> != <col2>`) are known as "filter expressions" and are evaluated
/// after the equijoin predicates. They are represented by [`Self::filter`]. These are optional
/// expressions.
///
/// # Sorting
///
/// Assumes that both the left and right input to the join are pre-sorted. It is not the
/// responsibility of this execution plan to sort the inputs.
///
/// # "Streamed" vs "Buffered"
///
/// The number of record batches of streamed input currently present in the memory will depend
/// on the output batch size of the execution plan. There is no spilling support for streamed input.
/// The comparisons are performed from values of join keys in streamed input with the values of
/// join keys in buffered input. One row in streamed record batch could be matched with multiple rows in
/// buffered input batches. Streamed input batches are represented by `StreamedBatch`.
///
/// Buffered input is buffered for all record batches having the same value of join key.
/// If the memory limit increases beyond the specified value and spilling is enabled,
/// buffered batches could be spilled to disk. If spilling is disabled, the execution
/// will fail under the same conditions. Multiple record batches of buffered could currently reside
/// in memory/disk during the execution. The number of buffered batches residing in
/// memory/disk depends on the number of rows of buffered input having the same value
/// of join key as that of streamed input rows currently present in memory. Due to pre-sorted inputs,
/// the algorithm understands when it is not needed anymore, and releases the buffered batches
/// from memory/disk. Buffered input batches are represented by `BufferedBatch`.
///
/// Depending on the type of join, left or right input may be selected as streamed or buffered
/// respectively. For example, in a left-outer join, the left execution plan will be selected as
/// streamed input while in a right-outer join, the right execution plan will be selected as the
/// streamed input.
///
/// Reference for the algorithm:
/// <https://en.wikipedia.org/wiki/Sort-merge_join>.
///
/// Helpful short video demonstration:
/// <https://www.youtube.com/watch?v=jiWCPJtDE2c>.
#[derive(Debug, Clone)]
pub struct SortMergeJoinExec {
    /// Left sorted joining execution plan
    pub left: Arc<dyn ExecutionPlan>,
    /// Right sorting joining execution plan
    pub right: Arc<dyn ExecutionPlan>,
    /// Set of common columns used to join on
    pub on: JoinOn,
    /// Filters which are applied while finding matching rows
    pub filter: Option<JoinFilter>,
    /// How the join is performed
    pub join_type: JoinType,
    /// The schema once the join is applied
    schema: SchemaRef,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    /// The left SortExpr
    left_sort_exprs: LexOrdering,
    /// The right SortExpr
    right_sort_exprs: LexOrdering,
    /// Sort options of join columns used in sorting left and right execution plans
    pub sort_options: Vec<SortOptions>,
    /// Defines the null equality for the join.
    pub null_equality: NullEquality,
    /// Flag to indicate if this join uses null-aware equality semantics.
    ///
    /// Currently supported only for uncorrelated `LeftAnti` joins with one
    /// join key, no join filter, and [`NullEquality::NullEqualsNothing`].
    ///
    /// Both inputs must have a single partition and be sorted with NULLS FIRST.
    /// This lets the join determine whether the entire right input is empty
    /// or contains a NULL key before emitting any left rows.
    ///
    /// An empty right input preserves all left rows, including NULL keys.
    /// A right input containing a NULL key produces no rows.
    /// Otherwise, only unmatched left rows with non-NULL keys are emitted.
    pub null_aware: bool,
    /// The columns of `schema` to emit, in order. `None` emits all of them.
    pub projection: Option<Vec<usize>>,
    /// Cache holding plan properties like equivalences, output partitioning etc.
    cache: Arc<PlanProperties>,
}

impl SortMergeJoinExec {
    /// Tries to create a new [SortMergeJoinExec].
    /// The inputs are sorted using `sort_options` are applied to the columns in the `on`
    ///
    /// Null-aware semantics are disabled by default. Enable them with
    /// [`Self::with_null_aware`].
    /// # Error
    /// This function errors when it is not possible to join the left and right sides on keys `on`.
    pub fn try_new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: JoinOn,
        filter: Option<JoinFilter>,
        join_type: JoinType,
        sort_options: Vec<SortOptions>,
        null_equality: NullEquality,
    ) -> Result<Self> {
        let left_schema = left.schema();
        let right_schema = right.schema();

        check_join_is_valid(&left_schema, &right_schema, &on)?;
        if sort_options.len() != on.len() {
            return plan_err!(
                "Expected number of sort options: {}, actual: {}",
                on.len(),
                sort_options.len()
            );
        }

        let (left_sort_exprs, right_sort_exprs): (Vec<_>, Vec<_>) = on
            .iter()
            .zip(sort_options.iter())
            .map(|((l, r), sort_op)| {
                let left = PhysicalSortExpr {
                    expr: Arc::clone(l),
                    options: *sort_op,
                };
                let right = PhysicalSortExpr {
                    expr: Arc::clone(r),
                    options: *sort_op,
                };
                (left, right)
            })
            .unzip();
        let Some(left_sort_exprs) = LexOrdering::new(left_sort_exprs) else {
            return plan_err!(
                "SortMergeJoinExec requires valid sort expressions for its left side"
            );
        };
        let Some(right_sort_exprs) = LexOrdering::new(right_sort_exprs) else {
            return plan_err!(
                "SortMergeJoinExec requires valid sort expressions for its right side"
            );
        };

        let schema =
            Arc::new(build_join_schema(&left_schema, &right_schema, &join_type).0);
        let cache =
            Self::compute_properties(&left, &right, &schema, join_type, &on, None)?;
        Ok(Self {
            left,
            right,
            on,
            filter,
            join_type,
            schema,
            metrics: ExecutionPlanMetricsSet::new(),
            left_sort_exprs,
            right_sort_exprs,
            sort_options,
            null_equality,
            null_aware: false,
            projection: None,
            cache: Arc::new(cache),
        })
    }

    /// Enables or disables null-aware (`NOT IN`) semantics.
    ///
    /// Enabling requires an uncorrelated `LeftAnti` join with one key, no
    /// filter, [`NullEquality::NullEqualsNothing`], and NULLS FIRST ordering.
    /// Both inputs must have a single partition when executed.
    pub fn with_null_aware(mut self, null_aware: bool) -> Result<Self> {
        self.null_aware = null_aware;
        self.null_aware_mode()?;
        Ok(self)
    }

    /// Returns this join emitting only the columns in `projection`, in that order.
    /// The indices address the join's own schema, before any projection.
    pub fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        can_project(&self.schema, projection.as_deref())?;
        let cache = Self::compute_properties(
            &self.left,
            &self.right,
            &self.schema,
            self.join_type,
            &self.on,
            projection.as_deref(),
        )?;
        Ok(Self {
            projection,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::new(cache),
            ..Self::clone(self)
        })
    }

    /// Get probe side (e.g streaming side) information for this sort merge join.
    /// In current implementation, probe side is determined according to join type.
    pub fn probe_side(join_type: &JoinType) -> JoinSide {
        // When output schema contains only the right side, probe side is right.
        // Otherwise probe side is the left side.
        match join_type {
            // TODO: sort merge support for right mark (tracked here: https://github.com/apache/datafusion/issues/16226)
            JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark => JoinSide::Right,
            JoinType::Inner
            | JoinType::Left
            | JoinType::Full
            | JoinType::LeftAnti
            | JoinType::LeftSemi
            | JoinType::LeftMark => JoinSide::Left,
        }
    }

    /// Calculate order preservation flags for this sort merge join.
    fn maintains_input_order(join_type: JoinType) -> Vec<bool> {
        match join_type {
            JoinType::Inner => vec![true, false],
            JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark => vec![true, false],
            JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark => {
                vec![false, true]
            }
            _ => vec![false, false],
        }
    }

    /// Set of common columns used to join on
    pub fn on(&self) -> &[(PhysicalExprRef, PhysicalExprRef)] {
        &self.on
    }

    /// Ref to right execution plan
    pub fn right(&self) -> &Arc<dyn ExecutionPlan> {
        &self.right
    }

    /// Join type
    pub fn join_type(&self) -> JoinType {
        self.join_type
    }

    /// Ref to left execution plan
    pub fn left(&self) -> &Arc<dyn ExecutionPlan> {
        &self.left
    }

    /// Ref to join filter
    pub fn filter(&self) -> &Option<JoinFilter> {
        &self.filter
    }

    /// Ref to sort options
    pub fn sort_options(&self) -> &[SortOptions] {
        &self.sort_options
    }

    /// Null equality
    pub fn null_equality(&self) -> NullEquality {
        self.null_equality
    }

    /// Return whether this join uses null-aware (NOT IN) semantics
    pub fn null_aware(&self) -> bool {
        self.null_aware
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        left: &Arc<dyn ExecutionPlan>,
        right: &Arc<dyn ExecutionPlan>,
        schema: &SchemaRef,
        join_type: JoinType,
        join_on: JoinOnRef,
        projection: Option<&[usize]>,
    ) -> Result<PlanProperties> {
        // Calculate equivalence properties:
        let mut eq_properties = join_equivalence_properties(
            left.equivalence_properties().clone(),
            right.equivalence_properties().clone(),
            &join_type,
            Arc::clone(schema),
            &Self::maintains_input_order(join_type),
            Some(Self::probe_side(&join_type)),
            join_on,
        )?;

        let mut output_partitioning =
            symmetric_join_output_partitioning(left, right, &join_type)?;

        if let Some(projection) = projection {
            let mapping = ProjectionMapping::from_indices(projection, schema)?;
            let projected = project_schema(schema, Some(projection))?;
            output_partitioning = output_partitioning.project(&mapping, &eq_properties);
            eq_properties = eq_properties.project(&mapping, projected);
        }

        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            EmissionType::Incremental,
            boundedness_from_children([left, right]),
        ))
    }

    /// # Notes:
    ///
    /// This function should be called BEFORE inserting any repartitioning
    /// operators on the join's children. Check [`super::super::HashJoinExec::swap_inputs`]
    /// for more details.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// Direct use of this API in downstream projects is discouraged because
    /// correctness depends on strict preconditions. See the notes above for
    /// correct usage.
    ///
    /// This API may change frequently as internal join optimizations evolve.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn swap_inputs(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let left = self.left();
        let right = self.right();
        let new_join = SortMergeJoinExec::try_new(
            Arc::clone(right),
            Arc::clone(left),
            self.on()
                .iter()
                .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                .collect::<Vec<_>>(),
            self.filter().as_ref().map(JoinFilter::swap),
            self.join_type().swap(),
            self.sort_options.clone(),
            self.null_equality,
        )?
        .with_null_aware(self.null_aware)?
        .with_projection(swap_join_projection(
            left.schema().fields().len(),
            right.schema().fields().len(),
            self.projection.as_deref(),
            &self.join_type(),
        ))?;

        // A semi, anti or mark join emits one side, and a projection already names the
        // columns to emit, so in both cases swapping leaves the output order alone.
        if matches!(
            self.join_type(),
            JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::LeftAnti
                | JoinType::RightAnti
                | JoinType::LeftMark
                | JoinType::RightMark
        ) || self.projection.is_some()
        {
            Ok(Arc::new(new_join))
        } else {
            reorder_output_after_swap(Arc::new(new_join), &left.schema(), &right.schema())
        }
    }

    /// The null-aware semantics of this join, if [`Self::null_aware`] is set.
    ///
    /// Errors if `null_aware` is set on a join that does not support it.
    pub(super) fn null_aware_mode(&self) -> Result<Option<NullAwareMode>> {
        self.null_aware
            .then(|| {
                NullAwareMode::try_new(
                    self.join_type,
                    self.on.len(),
                    self.filter.is_some(),
                    self.null_equality(),
                    self.sort_options(),
                )
            })
            .transpose()
    }
}

impl EmbeddedProjection for SortMergeJoinExec {
    fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        self.with_projection(projection)
    }
}

impl DisplayAs for SortMergeJoinExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let on = self
                    .on
                    .iter()
                    .map(|(c1, c2)| format!("({c1}, {c2})"))
                    .collect::<Vec<String>>()
                    .join(", ");
                let display_null_equality =
                    if self.null_equality() == NullEquality::NullEqualsNull {
                        ", NullsEqual: true"
                    } else {
                        ""
                    };
                let display_null_aware = if self.null_aware() {
                    ", null_aware"
                } else {
                    ""
                };
                let display_projections = match &self.projection {
                    Some(projection) => format!(
                        ", projection=[{}]",
                        projection
                            .iter()
                            .map(|index| format!(
                                "{}@{}",
                                self.schema.field(*index).name(),
                                index
                            ))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    None => String::new(),
                };
                write!(
                    f,
                    "{}: join_type={:?}, on=[{}]{}{}{}{}",
                    Self::static_name(),
                    self.join_type,
                    on,
                    self.filter.as_ref().map_or_else(
                        || "".to_string(),
                        |f| format!(", filter={}", f.expression())
                    ),
                    display_null_equality,
                    display_null_aware,
                    display_projections,
                )
            }
            DisplayFormatType::TreeRender => {
                let on = self
                    .on
                    .iter()
                    .map(|(c1, c2)| {
                        format!("({} = {})", fmt_sql(c1.as_ref()), fmt_sql(c2.as_ref()))
                    })
                    .collect::<Vec<String>>()
                    .join(", ");

                if self.join_type() != JoinType::Inner {
                    writeln!(f, "join_type={:?}", self.join_type)?;
                }
                writeln!(f, "on={on}")?;

                if self.null_equality() == NullEquality::NullEqualsNull {
                    writeln!(f, "NullsEqual: true")?;
                }

                if self.null_aware() {
                    writeln!(f, "null_aware")?;
                }

                Ok(())
            }
        }
    }
}

impl ExecutionPlan for SortMergeJoinExec {
    fn name(&self) -> &'static str {
        "SortMergeJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        // Null-aware NOT IN needs facts about the entire right input.
        // Require a single partition on both sides to use the existing
        // sort-merge join's partition pairing without cross-partition coordination.
        //
        // TODO: Allow multiple left partitions by sharing the right-side summary
        // and providing each left partition with the right input for matching.
        if self.null_aware {
            return InputDistributionRequirements::new(vec![
                Distribution::SinglePartition,
                Distribution::SinglePartition,
            ]);
        }
        let (left_expr, right_expr) = self
            .on
            .iter()
            .map(|(l, r)| (Arc::clone(l), Arc::clone(r)))
            .unzip();
        InputDistributionRequirements::co_partitioned(vec![
            Distribution::KeyPartitioned(left_expr),
            Distribution::KeyPartitioned(right_expr),
        ])
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![
            Some(OrderingRequirements::from(self.left_sort_exprs.clone())),
            Some(OrderingRequirements::from(self.right_sort_exprs.clone())),
        ]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        Self::maintains_input_order(self.join_type)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn crate::PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let join_keys = self.on.iter().flat_map(|(left, right)| [left, right]);
        let filter = self.filter.iter().map(|filter| filter.expression());
        crate::apply_expression_roots(join_keys.chain(filter), f)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => {
                let left = children.swap_remove(0);
                let right = children.swap_remove(0);
                Ok(Arc::new(Self {
                    left,
                    right,
                    metrics: ExecutionPlanMetricsSet::new(),
                    ..Self::clone(&*self)
                }))
            }
            ChildrenPropertiesMode::Recompute => match &children[..] {
                [left, right] => Ok(Arc::new(
                    SortMergeJoinExec::try_new(
                        Arc::clone(left),
                        Arc::clone(right),
                        self.on.clone(),
                        self.filter.clone(),
                        self.join_type,
                        self.sort_options.clone(),
                        self.null_equality,
                    )?
                    .with_null_aware(self.null_aware)?
                    .with_projection(self.projection.clone())?,
                )),
                _ => internal_err!("SortMergeJoin wrong number of children"),
            },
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
        let left_partitions = self.left.output_partitioning().partition_count();
        let right_partitions = self.right.output_partitioning().partition_count();
        assert_eq_or_internal_err!(
            left_partitions,
            right_partitions,
            "Invalid SortMergeJoinExec, partition count mismatch {left_partitions}!={right_partitions},\
                 consider using RepartitionExec"
        );

        let null_aware = self.null_aware_mode()?;

        // Null-aware execution requires a single partition on both sides.
        // Validate this at execution time because callers may bypass the
        // optimizer or modify the public null_aware flag after planning.
        if null_aware.is_some()
            && (partition != 0 || left_partitions != 1 || right_partitions != 1)
        {
            return internal_err!(
                "null-aware SortMergeJoin requires partition 0 and single-partition inputs"
            );
        }

        // execute children plans
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, Arc::clone(&context))?;
        let (on_left, on_right) = self.on.iter().cloned().unzip();

        sort_merge_join_stream(
            SortMergeJoinInputs {
                schema: Arc::clone(&self.schema),
                projection: self.projection.clone(),
                sort_options: self.sort_options.clone(),
                null_equality: self.null_equality,
                null_aware,
                left,
                right,
                on_left,
                on_right,
                filter: self.filter.clone(),
                join_type: self.join_type,
                partition,
            },
            &self.metrics,
            &context,
        )
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition), ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        // SortMergeJoinExec uses symmetric hash partitioning where both left and right
        // inputs are hash-partitioned on the join keys. This means partition `i` of the
        // left input is joined with partition `i` of the right input.
        //
        // TODO stats: it is not possible in general to know the output size of joins
        // There are some special cases though, for example:
        // - `A LEFT JOIN B ON A.col=B.col` with `COUNT_DISTINCT(B.col)=COUNT(B.col)`
        let left_stats = input_stats[0].as_ref().clone();
        let right_stats = input_stats[1].as_ref().clone();
        let stats = estimate_join_statistics(
            left_stats,
            right_stats,
            &self.on,
            self.null_equality,
            &self.join_type,
            &self.schema,
            self.filter.as_ref(),
        )?;
        Ok(Arc::new(match &self.projection {
            Some(projection) => stats.project(Some(projection)),
            None => stats,
        }))
    }

    /// Tries to push `projection` down through this join. If possible, returns a
    /// new [`SortMergeJoinExec`] whose children are the projected inputs. Otherwise
    /// the join applies the projection itself (see [`EmbeddedProjection`]).
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if self.projection.is_some() {
            return Ok(None);
        }

        let schema = self.schema();
        let (_, column_indices) = build_join_schema(
            &self.left().schema(),
            &self.right().schema(),
            &self.join_type,
        );

        // Remaps the join keys and the filter's column indices to the
        // projected children, and declines the pushdown if the projection
        // drops a column the filter needs.
        if let Some(JoinData {
            projected_left_child,
            projected_right_child,
            join_filter,
            join_on,
        }) = try_pushdown_through_join_with_column_indices(
            projection,
            self.left(),
            self.right(),
            self.on(),
            &schema,
            self.filter().as_ref(),
            &column_indices,
        )? {
            Ok(Some(Arc::new(
                SortMergeJoinExec::try_new(
                    Arc::new(projected_left_child),
                    Arc::new(projected_right_child),
                    join_on,
                    join_filter,
                    self.join_type,
                    self.sort_options.clone(),
                    self.null_equality,
                )?
                .with_null_aware(self.null_aware)?,
            )))
        } else {
            try_embed_projection(projection, self)
        }
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_proto_models::protobuf;

        // Destructure exhaustively (no `..`) so that a newly added field is a
        // compile error here instead of being silently left out of the proto.
        let Self {
            left,
            right,
            on,
            filter,
            join_type,
            sort_options,
            null_equality,
            null_aware,
            projection,
            // derived from the children's schemas by `try_new` on decode
            schema: _,
            // runtime metrics, not part of the plan
            metrics: _,
            // recomputed from `on` and `sort_options` by `try_new` on decode
            left_sort_exprs: _,
            // recomputed from `on` and `sort_options` by `try_new` on decode
            right_sort_exprs: _,
            // recomputed by `try_new` on decode
            cache: _,
        } = self;

        let left = ctx.encode_child(left)?;
        let right = ctx.encode_child(right)?;
        let on = on
            .iter()
            .map(|(left, right)| {
                Ok(protobuf::JoinOn {
                    left: Some(ctx.encode_expr(left)?),
                    right: Some(ctx.encode_expr(right)?),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let join_type = crate::joins::proto::join_type_to_proto(*join_type);
        let null_equality = crate::joins::proto::null_equality_to_proto(*null_equality);
        let filter = filter
            .as_ref()
            .map(|filter| crate::joins::proto::join_filter_to_proto(filter, ctx))
            .transpose()?;
        let sort_options = sort_options
            .iter()
            .map(|options| protobuf::SortExprNode {
                expr: None,
                asc: !options.descending,
                nulls_first: options.nulls_first,
            })
            .collect();

        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::SortMergeJoin(Box::new(
                    protobuf::SortMergeJoinExecNode {
                        left: Some(Box::new(left)),
                        right: Some(Box::new(right)),
                        on,
                        join_type: join_type.into(),
                        filter,
                        sort_options,
                        null_equality: null_equality.into(),
                        null_aware: *null_aware,
                        // Proto3 `repeated` cannot distinguish `None` from
                        // `Some(vec![])`. `Some(vec![])` (reachable via
                        // `try_embed_projection` for e.g. `SELECT count(1) … JOIN …`)
                        // changes the output schema, so it is encoded with the
                        // single-element sentinel `[u32::MAX]` (never a valid column
                        // index); every other state is sent as-is. See
                        // `try_from_proto` for the matching decoder.
                        projection: match projection.as_ref() {
                            None => Vec::new(),
                            Some(indices) if indices.is_empty() => vec![u32::MAX],
                            Some(indices) => {
                                indices.iter().map(|index| *index as u32).collect()
                            }
                        },
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl SortMergeJoinExec {
    /// Reconstruct a [`SortMergeJoinExec`] from its protobuf representation.
    ///
    /// The exact inverse of [`ExecutionPlan::try_to_proto`].
    ///
    /// [`ExecutionPlan::try_to_proto`]: crate::ExecutionPlan::try_to_proto
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_proto_models::protobuf;

        let sort_join = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::SortMergeJoin,
            "SortMergeJoinExec",
        );
        // Destructure exhaustively (no `..`) so that a newly added proto field
        // is a compile error here instead of being silently ignored.
        let protobuf::SortMergeJoinExecNode {
            left,
            right,
            on,
            join_type,
            filter,
            sort_options,
            null_equality,
            null_aware,
            projection,
        } = &**sort_join;

        let left =
            ctx.decode_required_child(left.as_deref(), "SortMergeJoinExec", "left")?;
        let right =
            ctx.decode_required_child(right.as_deref(), "SortMergeJoinExec", "right")?;
        let left_schema = left.schema();
        let right_schema = right.schema();
        let on = on
            .iter()
            .map(|columns| {
                let left = ctx.decode_required_expr(
                    columns.left.as_ref(),
                    left_schema.as_ref(),
                    "SortMergeJoinExec",
                    "on.left",
                )?;
                let right = ctx.decode_required_expr(
                    columns.right.as_ref(),
                    right_schema.as_ref(),
                    "SortMergeJoinExec",
                    "on.right",
                )?;
                Ok((left, right))
            })
            .collect::<Result<JoinOn>>()?;

        let join_type =
            crate::joins::proto::join_type_from_proto(*join_type, "SortMergeJoinExec")?;
        let null_equality = crate::joins::proto::null_equality_from_proto(
            *null_equality,
            "SortMergeJoinExec",
        )?;

        let filter = filter
            .as_ref()
            .map(|filter| {
                crate::joins::proto::join_filter_from_proto(
                    filter,
                    ctx,
                    "SortMergeJoinExec",
                )
            })
            .transpose()?;
        let sort_options = sort_options
            .iter()
            .map(|options| SortOptions {
                descending: !options.asc,
                nulls_first: options.nulls_first,
            })
            .collect();

        // Preserve the empty-projection sentinel written by `try_to_proto`.
        let projection = match projection.as_slice() {
            [] => None,
            [u32::MAX] => Some(Vec::new()),
            indices => Some(indices.iter().map(|index| *index as usize).collect()),
        };

        Ok(Arc::new(
            Self::try_new(
                left,
                right,
                on,
                filter,
                join_type,
                sort_options,
                null_equality,
            )?
            .with_null_aware(*null_aware)?
            .with_projection(projection)?,
        ))
    }
}

/// The two sorted inputs of one partition of a sort-merge join, and how to
/// join them.
pub(crate) struct SortMergeJoinInputs {
    /// The join schema (before any projection)
    pub(crate) schema: SchemaRef,
    /// The columns of `schema` that the join emits, in order
    pub(crate) projection: Option<Vec<usize>>,
    /// Sort options of the join keys, one per key, that both inputs are sorted with
    pub(crate) sort_options: Vec<SortOptions>,
    pub(crate) null_equality: NullEquality,
    pub(crate) null_aware: Option<NullAwareMode>,
    /// Left input, sorted on `on_left` with `sort_options`
    pub(crate) left: SendableRecordBatchStream,
    /// Right input, sorted on `on_right` with `sort_options`
    pub(crate) right: SendableRecordBatchStream,
    pub(crate) on_left: Vec<PhysicalExprRef>,
    pub(crate) on_right: Vec<PhysicalExprRef>,
    pub(crate) filter: Option<JoinFilter>,
    pub(crate) join_type: JoinType,
    pub(crate) partition: usize,
}

/// Joins two sorted inputs with the sort-merge join algorithm.
///
/// Picks the streamed and buffered side by join type and the join stream
/// implementation by join type family. [`SortMergeJoinExec::execute`] is the
/// only caller today; it is a separate function so that an operator which
/// already holds two sorted streams can reuse it. The stream's metrics are
/// registered in `metrics`; its buffered side spills through the context's
/// disk manager under the memory pool's control.
pub(crate) fn sort_merge_join_stream(
    inputs: SortMergeJoinInputs,
    metrics: &ExecutionPlanMetricsSet,
    context: &Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    let SortMergeJoinInputs {
        schema,
        projection,
        sort_options,
        null_equality,
        null_aware,
        left,
        right,
        on_left,
        on_right,
        filter,
        join_type,
        partition,
    } = inputs;

    let left_width = left.schema().fields().len();
    let streamed_is_left = SortMergeJoinExec::probe_side(&join_type) == JoinSide::Left;
    let (streamed, buffered, on_streamed, on_buffered) = if streamed_is_left {
        (left, right, on_left, on_right)
    } else {
        (right, left, on_right, on_left)
    };

    let batch_size = context.session_config().batch_size();
    // The stream spills its buffered batches when it cannot grow, so a
    // pool that budgets spillable and unspillable consumers differently
    // (`FairSpillPool`) has to know it can.
    let reservation = MemoryConsumer::new(format!("SMJStream[{partition}]"))
        .with_can_spill(true)
        .register(context.memory_pool());
    let spill_manager = SpillManager::new(
        context.runtime_env(),
        SpillMetrics::new(metrics, partition),
        buffered.schema(),
    )
    .with_compression_type(context.session_config().spill_compression());

    if matches!(
        join_type,
        JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::LeftMark
            | JoinType::RightMark
    ) {
        let stream = BitwiseSortMergeJoinStream::try_new(
            schema,
            sort_options,
            null_equality,
            null_aware,
            streamed,
            buffered,
            on_streamed,
            on_buffered,
            filter,
            join_type,
            batch_size,
            partition,
            metrics,
            context.session_config().cpu_time_metrics(),
            reservation,
            spill_manager,
            context.runtime_env(),
        )?;
        project_stream(stream, projection)
    } else {
        // The stream materializes only the columns that the projection keeps,
        // in the join schema's order, and `project_stream` puts them in the
        // projection's order.
        let mut emitted = projection
            .clone()
            .unwrap_or_else(|| (0..schema.fields().len()).collect());
        emitted.sort_unstable();
        emitted.dedup();
        let split = emitted.partition_point(|&c| c < left_width);
        let left_columns = emitted[..split].to_vec();
        let right_columns = emitted[split..].iter().map(|c| c - left_width).collect();
        let reorder = projection.filter(|p| *p != emitted).map(|projection| {
            projection
                .iter()
                .map(|c| emitted.partition_point(|e| e < c))
                .collect()
        });
        let (streamed_columns, buffered_columns) = if streamed_is_left {
            (left_columns, right_columns)
        } else {
            (right_columns, left_columns)
        };
        let stream = MaterializingSortMergeJoinStream::try_new(
            Arc::new(schema.project(&emitted)?),
            streamed_columns,
            buffered_columns,
            sort_options,
            null_equality,
            streamed,
            buffered,
            on_streamed,
            on_buffered,
            filter,
            join_type,
            batch_size,
            SortMergeJoinMetrics::new(partition, metrics)
                .with_cpu_time(context.session_config().cpu_time_metrics()),
            reservation,
            spill_manager,
            context.runtime_env(),
        )?;
        project_stream(stream, reorder)
    }
}

/// `stream` with each batch reduced to the columns of `projection`, in order.
fn project_stream(
    stream: SendableRecordBatchStream,
    projection: Option<Vec<usize>>,
) -> Result<SendableRecordBatchStream> {
    let Some(projection) = projection else {
        return Ok(stream);
    };
    let schema = Arc::new(stream.schema().project(&projection)?);
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        stream.map(move |batch| Ok(batch?.project(&projection)?)),
    )))
}
