// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Partial Sort deals with input data that partially
//! satisfies the required sort order. Such an input data can be
//! partitioned into segments where each segment already has the
//! required information for lexicographic sorting so sorting
//! can be done without loading the entire dataset.
//!
//! Consider a sort plan having an input with ordering `a ASC, b ASC`
//!
//! ```text
//! +---+---+---+
//! | a | b | d |
//! +---+---+---+
//! | 0 | 0 | 3 |
//! | 0 | 0 | 2 |
//! | 0 | 1 | 1 |
//! | 0 | 2 | 0 |
//! +---+---+---+
//! ```
//!
//! and required ordering for the plan is `a ASC, b ASC, d ASC`.
//! The first 3 rows(segment) can be sorted as the segment already
//! has the required information for the sort, but the last row
//! requires further information as the input can continue with a
//! batch with a starting row where a and b does not change as below
//!
//! ```text
//! +---+---+---+
//! | a | b | d |
//! +---+---+---+
//! | 0 | 2 | 4 |
//! +---+---+---+
//! ```
//!
//! The plan buffers the trailing prefix group across incoming batches and
//! continues partial sorting once that group is complete.

use std::fmt::Debug;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use crate::sorts::sort::sort_batch;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::EmptyRecordBatchStream;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, Statistics, validate_child_count,
};

use arrow::compute::{
    SortColumn, concat, concat_batches, interleave_record_batch, lexsort_to_indices,
};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_ord::ord::make_comparator;
use datafusion_common::Result;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::evaluate_partition_ranges;
use datafusion_execution::{RecordBatchStream, TaskContext};
use datafusion_physical_expr::{LexOrdering, PhysicalExpr};
use datafusion_physical_expr_common::sort_expr::OrderingRequirements;

use futures::{Stream, StreamExt, ready};
use log::trace;

/// Sort execution plan for inputs that are already partially sorted.
///
/// This operator takes input ordered by a prefix of the required ordering, and
/// produces output ordered by the required ordering, emitting rows sooner
/// (streaming) and using less peak memory than [`SortExec`] which must buffer
/// all rows before producing any output.
///
/// [`PartialSortExec`] relies on the property that rows with the same sort
/// prefix are contiguous, so it can sort one prefix group at a time, emitting
/// completed groups without reading (and buffering) the entire input.
///
/// For example, if the required output is `(a, b, c)`, but the input is only
/// ordered by `(a, b)`, `PartialSortExec` sorts only within each `(a, b)`
/// group to produce output ordered by `(a, b, c)`.
///
/// ```text
/// input ordered by a, b              output ordered by a, b, c
///
/// +---+---+---+                      +---+---+---+
/// | a | b | c |                      | a | b | c |
/// +---+---+---+                      +---+---+---+
/// | 0 | 0 | 3 |  --  new group  -->  | 0 | 0 | 1 |
/// | 0 | 0 | 2 |                      | 0 | 0 | 2 |
/// | 0 | 0 | 1 |                      | 0 | 0 | 3 |
/// | 0 | 1 | 1 |  --  new group  -->  | 0 | 1 | 1 |
/// | 0 | 2 | 4 |  --  new group  -->  | 0 | 2 | 0 |
/// | 0 | 2 | 0 |                      | 0 | 2 | 4 |
/// | 1 | 0 | 5 |  --  new group  -->  | 1 | 0 | 5 |
/// +---+---+---+                      +---+---+---+
/// ```
///
/// # Buffering and Emitting Rows
///
/// [`PartialSortExec`] buffers rows only until it can *prove* a prefix group
/// will never be seen again, then sorts and emits buffered rows. A group is
/// guaranteed to never be seen again once a row with a *different* prefix
/// value arrives. This relies on the input's existing ordering guarantees.
///
/// Using the example from above, rows accumulate in the in-memory buffer in
/// batches. As long as the `(a, b)` prefix keeps repeating, more rows are
/// buffered.
///
/// ```text
///            Buffer
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 0 | 0 | 3 |
///        | 0 | 0 | 2 |
///        | 0 | 0 | 1 |
///        +---+---+---+
/// ```
///
/// Once a batch arrives that contains a new `(a, b)` prefix, e.g. `(0, 2)`:
/// every buffered row for previous prefixes may be emitted:
///
/// ```text
///            Buffer
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 0 | 0 | 3 |
///        | 0 | 0 | 2 |
///        | 0 | 0 | 1 |
///        | 0 | 1 | 1 |  <-- first row of new batch, new prefix
///        | 0 | 2 | 4 |  <-- new prefix
///        | 0 | 2 | 0 |
///        | 1 | 0 | 5 |  <-- last row of new batch, new prefix
///        +---+---+---+
/// ```
///
/// Once known complete, each prefix group is sorted by the remaining suffix
/// ordering and emitted as a [`RecordBatch`]. Any rows from the most recently
/// seen prefix remain buffered, as more rows with the same prefix may arrive in
/// future batches.
///
/// ```text
///          Emitted      <-- fully sorted on (a, b, c)
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 0 | 0 | 1 |   <-- completed group
///        | 0 | 0 | 2 |
///        | 0 | 0 | 3 |
///        | 0 | 1 | 1 |   <-- completed group
///        | 0 | 2 | 0 |   <-- completed group
///        | 0 | 2 | 4 |
///        +---+---+---+
///
///            Buffer
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 1 | 0 | 5 |   <-- (possibly) in progress group
///        +---+---+---+
/// ```
///
/// [`SortExec`]: crate::sorts::sort::SortExec
#[derive(Debug, Clone)]
pub struct PartialSortExec {
    /// Input schema
    pub(crate) input: Arc<dyn ExecutionPlan>,
    /// Sort expressions
    expr: LexOrdering,
    /// Length of continuous matching columns of input that satisfy
    /// the required ordering for the sort
    common_prefix_length: usize,
    /// Containing all metrics set created during sort
    metrics_set: ExecutionPlanMetricsSet,
    /// Preserve partitions of input plan. If false, the input partitions
    /// will be sorted and merged into a single output partition.
    preserve_partitioning: bool,
    /// Fetch highest/lowest n results
    fetch: Option<usize>,
    /// Cache holding plan properties like equivalences, output partitioning etc.
    cache: Arc<PlanProperties>,
}

impl PartialSortExec {
    /// Create a new partial sort execution plan
    pub fn new(
        expr: LexOrdering,
        input: Arc<dyn ExecutionPlan>,
        common_prefix_length: usize,
    ) -> Self {
        debug_assert!(common_prefix_length > 0);
        let preserve_partitioning = false;
        let cache = Self::compute_properties(&input, expr.clone(), preserve_partitioning)
            .unwrap();
        Self {
            input,
            expr,
            common_prefix_length,
            metrics_set: ExecutionPlanMetricsSet::new(),
            preserve_partitioning,
            fetch: None,
            cache: Arc::new(cache),
        }
    }

    /// Whether this `PartialSortExec` preserves partitioning of the children
    pub fn preserve_partitioning(&self) -> bool {
        self.preserve_partitioning
    }

    /// Specify the partitioning behavior of this partial sort exec
    ///
    /// If `preserve_partitioning` is true, sorts each partition
    /// individually, producing one sorted stream for each input partition.
    ///
    /// If `preserve_partitioning` is false, sorts and merges all
    /// input partitions producing a single, sorted partition.
    pub fn with_preserve_partitioning(mut self, preserve_partitioning: bool) -> Self {
        self.preserve_partitioning = preserve_partitioning;
        Arc::make_mut(&mut self.cache).partitioning =
            Self::output_partitioning_helper(&self.input, self.preserve_partitioning);
        self
    }

    /// Modify how many rows to include in the result
    ///
    /// If None, then all rows will be returned, in sorted order.
    /// If Some, then only the top `fetch` rows will be returned.
    /// This can reduce the memory pressure required by the sort
    /// operation since rows that are not going to be included
    /// can be dropped.
    pub fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Input schema
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// Sort expressions
    pub fn expr(&self) -> &LexOrdering {
        &self.expr
    }

    /// If `Some(fetch)`, limits output to only the first "fetch" items
    pub fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    /// Common prefix length
    pub fn common_prefix_length(&self) -> usize {
        self.common_prefix_length
    }

    fn output_partitioning_helper(
        input: &Arc<dyn ExecutionPlan>,
        preserve_partitioning: bool,
    ) -> Partitioning {
        // Get output partitioning:
        if preserve_partitioning {
            input.output_partitioning().clone()
        } else {
            Partitioning::UnknownPartitioning(1)
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        sort_exprs: LexOrdering,
        preserve_partitioning: bool,
    ) -> Result<PlanProperties> {
        // Calculate equivalence properties; i.e. reset the ordering equivalence
        // class with the new ordering:
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.reorder(sort_exprs)?;

        // Get output partitioning:
        let output_partitioning =
            Self::output_partitioning_helper(input, preserve_partitioning);

        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            input.pipeline_behavior(),
            input.boundedness(),
        ))
    }
}

impl DisplayAs for PartialSortExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let common_prefix_length = self.common_prefix_length;
                match self.fetch {
                    Some(fetch) => {
                        write!(
                            f,
                            "PartialSortExec: TopK(fetch={fetch}), expr=[{}], common_prefix_length=[{common_prefix_length}]",
                            self.expr
                        )
                    }
                    None => write!(
                        f,
                        "PartialSortExec: expr=[{}], common_prefix_length=[{common_prefix_length}]",
                        self.expr
                    ),
                }
            }
            DisplayFormatType::TreeRender => match self.fetch {
                Some(fetch) => {
                    writeln!(f, "{}", self.expr)?;
                    writeln!(f, "limit={fetch}")
                }
                None => {
                    writeln!(f, "{}", self.expr)
                }
            },
        }
    }
}

impl ExecutionPlan for PartialSortExec {
    fn name(&self) -> &'static str {
        "PartialSortExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> crate::InputDistributionRequirements {
        crate::InputDistributionRequirements::new(if self.preserve_partitioning {
            vec![Distribution::UnspecifiedDistribution]
        } else {
            vec![Distribution::SinglePartition]
        })
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        let prefix = self.expr[..self.common_prefix_length].to_vec();
        vec![LexOrdering::new(prefix).map(OrderingRequirements::from)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        crate::apply_expression_roots(
            self.expr.iter().map(|sort_expr| &sort_expr.expr),
            f,
        )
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
                metrics_set: ExecutionPlanMetricsSet::new(),
                ..Self::clone(&*self)
            })),
            ChildrenPropertiesMode::Recompute => {
                let new_partial_sort = PartialSortExec::new(
                    self.expr.clone(),
                    Arc::clone(&children[0]),
                    self.common_prefix_length,
                )
                .with_fetch(self.fetch)
                .with_preserve_partitioning(self.preserve_partitioning);

                Ok(Arc::new(new_partial_sort))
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
            "Start PartialSortExec::execute for partition {} of context session_id {} and task_id {:?}",
            partition,
            context.session_id(),
            context.task_id()
        );

        let input = self.input.execute(partition, Arc::clone(&context))?;

        trace!("End PartialSortExec's input.execute for partition: {partition}");

        // Make sure common prefix length is larger than 0
        // Otherwise, we should use SortExec.
        debug_assert!(self.common_prefix_length > 0);

        Ok(Box::pin(PartialSortStream {
            input,
            expr: self.expr.clone(),
            common_prefix_length: self.common_prefix_length,
            suffix_ordering: LexOrdering::new(
                self.expr.iter().skip(self.common_prefix_length).cloned(),
            ),
            pending_prefix_batches: vec![],
            fetch: self.fetch,
            is_closed: false,
            baseline_metrics: BaselineMetrics::new(&self.metrics_set, partition)
                .with_cpu_time(context.session_config().cpu_time_metrics()),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics_set.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }
}

struct PartialSortStream {
    /// The input plan
    input: SendableRecordBatchStream,
    /// Sort expressions
    expr: LexOrdering,
    /// Length of prefix common to input ordering and required ordering of plan
    /// should be more than 0 otherwise PartialSort is not applicable
    common_prefix_length: usize,
    /// Sort expressions not already satisfied by the input ordering
    suffix_ordering: Option<LexOrdering>,
    /// Fragments of the trailing prefix group that is not ready for sort
    pending_prefix_batches: Vec<RecordBatch>,
    /// Fetch top N results
    fetch: Option<usize>,
    /// Whether the stream has finished returning all of its data or not
    is_closed: bool,
    /// Execution metrics
    baseline_metrics: BaselineMetrics,
}

/// Describes completed prefix groups without concatenating their backing batches.
///
/// The batches are treated as one logical batch. For example, batches with 3 and
/// 5 rows have `batch_ends = [3, 8]`. With `prefix_ends = [5, 8]`, the first
/// prefix consists of rows `0..3` from the first batch and rows `0..2` from the
/// second batch, while the second prefix consists of rows `2..5` from the second
/// batch.
///
/// This mapping lets the multi-prefix path concatenate only suffix sort columns
/// for prefixes spanning batches. Payload columns remain in their original
/// batches until the final interleave materializes the output.
#[derive(Debug)]
struct CompletedPrefixes {
    /// Backing batches containing only completed prefix groups.
    batches: Vec<RecordBatch>,
    /// Exclusive logical row offset for each backing batch.
    batch_ends: Vec<usize>,
    /// Exclusive logical row offset for each completed prefix group.
    prefix_ends: Vec<usize>,
}

impl CompletedPrefixes {
    fn new(batches: Vec<RecordBatch>, prefix_ends: Vec<usize>) -> Self {
        debug_assert!(!batches.is_empty());
        debug_assert!(batches.iter().all(|batch| batch.num_rows() > 0));
        debug_assert!(prefix_ends.windows(2).all(|ends| ends[0] < ends[1]));

        let mut total_rows = 0;
        let batch_ends = batches
            .iter()
            .map(|batch| {
                total_rows += batch.num_rows();
                total_rows
            })
            .collect::<Vec<_>>();
        debug_assert_eq!(prefix_ends.last().copied(), Some(total_rows));

        Self {
            batches,
            batch_ends,
            prefix_ends,
        }
    }

    fn single(batches: Vec<RecordBatch>) -> Self {
        let total_rows = batches.iter().map(RecordBatch::num_rows).sum();
        Self::new(batches, vec![total_rows])
    }

    fn num_prefixes(&self) -> usize {
        self.prefix_ends.len()
    }

    fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    /// Returns each prefix range in the logical concatenation of `batches`.
    fn prefix_ranges(&self) -> impl Iterator<Item = Range<usize>> + '_ {
        self.prefix_ends.iter().copied().scan(0, |start, end| {
            let range = *start..end;
            *start = end;
            Some(range)
        })
    }

    /// Splits a logical row range into its physical batch-local ranges.
    fn fragments(
        &self,
        logical_range: Range<usize>,
    ) -> impl Iterator<Item = (usize, Range<usize>)> + '_ {
        debug_assert!(logical_range.start < logical_range.end);
        debug_assert!(logical_range.end <= self.batch_ends.last().copied().unwrap());
        let first_batch = self
            .batch_ends
            .partition_point(|batch_end| *batch_end <= logical_range.start);
        let end_batch = self
            .batch_ends
            .partition_point(|batch_end| *batch_end < logical_range.end)
            + 1;
        (first_batch..end_batch).map(move |batch_index| {
            let batch_end = self.batch_ends[batch_index];
            let batch_start = if batch_index == 0 {
                0
            } else {
                self.batch_ends[batch_index - 1]
            };
            let fragment_start = logical_range.start.max(batch_start);
            let fragment_end = logical_range.end.min(batch_end);
            (
                batch_index,
                (fragment_start - batch_start)..(fragment_end - batch_start),
            )
        })
    }

    /// Maps a logical row offset to the `(batch index, row index)` required by
    /// the final interleave.
    fn source_row(&self, logical_row: usize) -> (usize, usize) {
        debug_assert!(logical_row < self.batch_ends.last().copied().unwrap());
        let last_batch_index = self.batches.len() - 1;
        let last_batch_start = if last_batch_index == 0 {
            0
        } else {
            self.batch_ends[last_batch_index - 1]
        };
        if logical_row >= last_batch_start {
            return (last_batch_index, logical_row - last_batch_start);
        }

        let batch_index = self
            .batch_ends
            .partition_point(|batch_end| *batch_end <= logical_row);
        let batch_start = if batch_index == 0 {
            0
        } else {
            self.batch_ends[batch_index - 1]
        };
        (batch_index, logical_row - batch_start)
    }

    /// Builds the suffix sort columns for one prefix, concatenating only when
    /// that prefix spans more than one backing batch.
    fn gather_sort_columns(
        &self,
        prefix_range: Range<usize>,
        sort_columns_by_batch: &[Vec<SortColumn>],
        suffix_ordering: &LexOrdering,
    ) -> Result<Vec<SortColumn>> {
        let fragments = self.fragments(prefix_range).collect::<Vec<_>>();
        suffix_ordering
            .iter()
            .enumerate()
            .map(|(sort_index, expr)| {
                let values = fragments
                    .iter()
                    .map(|(batch_index, row_range)| {
                        let values =
                            &sort_columns_by_batch[*batch_index][sort_index].values;
                        if row_range == &(0..self.batches[*batch_index].num_rows()) {
                            Arc::clone(values)
                        } else {
                            values.slice(row_range.start, row_range.len())
                        }
                    })
                    .collect::<Vec<_>>();
                let values = if values.len() == 1 {
                    Arc::clone(&values[0])
                } else {
                    let values = values
                        .iter()
                        .map(|values| values.as_ref())
                        .collect::<Vec<_>>();
                    concat(&values)?
                };
                Ok(SortColumn {
                    values,
                    options: Some(expr.options),
                })
            })
            .collect()
    }
}

impl Stream for PartialSortStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let poll = self.poll_next_inner(cx);
        self.baseline_metrics.record_poll(poll)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // we can't predict the size of incoming batches so re-use the size hint from the input
        self.input.size_hint()
    }
}

impl RecordBatchStream for PartialSortStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

impl PartialSortStream {
    fn poll_next_inner(
        self: &mut Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch>>> {
        if self.is_closed {
            return Poll::Ready(None);
        }
        loop {
            // Check if we've already reached the fetch limit
            if self.fetch == Some(0) {
                self.is_closed = true;
                // Release the input pipeline's resources.
                let input_schema = self.input.schema();
                self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
                return Poll::Ready(None);
            }

            match ready!(self.input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }

                    let prefix_ranges = self.get_prefix_ranges(&batch)?;
                    let boundary_changed = self
                        .pending_prefix_batches
                        .last()
                        .map(|previous| {
                            self.prefix_changed_at_batch_boundary(previous, &batch)
                        })
                        .transpose()?
                        .unwrap_or(false);

                    let completed = if prefix_ranges.len() >= 2 {
                        let trailing_range = prefix_ranges.last().unwrap();
                        let trailing_batch =
                            batch.slice(trailing_range.start, trailing_range.len());
                        let completed_batch = batch.slice(0, trailing_range.start);

                        let mut completed_batches =
                            std::mem::take(&mut self.pending_prefix_batches);
                        let pending_rows = completed_batches
                            .iter()
                            .map(RecordBatch::num_rows)
                            .sum::<usize>();
                        let mut completed_prefix_ends = Vec::with_capacity(
                            prefix_ranges.len() + usize::from(boundary_changed),
                        );
                        if pending_rows > 0 && boundary_changed {
                            completed_prefix_ends.push(pending_rows);
                        }
                        completed_prefix_ends.extend(
                            prefix_ranges[..prefix_ranges.len() - 1]
                                .iter()
                                .map(|range| pending_rows + range.end),
                        );

                        completed_batches.push(completed_batch);
                        self.pending_prefix_batches.push(trailing_batch);
                        Some(CompletedPrefixes::new(
                            completed_batches,
                            completed_prefix_ends,
                        ))
                    } else if boundary_changed {
                        let completed_batches =
                            std::mem::take(&mut self.pending_prefix_batches);
                        self.pending_prefix_batches.push(batch);
                        Some(CompletedPrefixes::single(completed_batches))
                    } else {
                        self.pending_prefix_batches.push(batch);
                        None
                    };

                    if let Some(completed) = completed {
                        let sorted_batch = self.sort_completed_prefixes(completed)?;
                        if sorted_batch.num_rows() > 0 {
                            return Poll::Ready(Some(Ok(sorted_batch)));
                        }
                    }
                }
                Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                None => {
                    self.is_closed = true;
                    // Release the input pipeline's resources before sorting.
                    let input_schema = self.input.schema();
                    self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
                    // Once input is consumed, the trailing prefix is complete.
                    let completed_batches =
                        std::mem::take(&mut self.pending_prefix_batches);
                    if completed_batches.is_empty() {
                        return Poll::Ready(None);
                    }
                    let completed = CompletedPrefixes::single(completed_batches);
                    let remaining_batch = self.sort_completed_prefixes(completed)?;
                    return if remaining_batch.num_rows() > 0 {
                        Poll::Ready(Some(Ok(remaining_batch)))
                    } else {
                        Poll::Ready(None)
                    };
                }
            }
        }
    }

    fn sort_completed_prefixes(
        self: &mut Pin<&mut Self>,
        completed: CompletedPrefixes,
    ) -> Result<RecordBatch> {
        let result = if completed.num_prefixes() == 1 {
            self.sort_single_prefix(completed.into_batches())?
        } else {
            self.sort_multiple_prefixes(&completed)?
        };

        if let Some(remaining_fetch) = self.fetch {
            self.fetch = Some(remaining_fetch - result.num_rows());
        }
        Ok(result)
    }

    fn sort_single_prefix(
        &self,
        completed_batches: Vec<RecordBatch>,
    ) -> Result<RecordBatch> {
        // A single prefix may span batches, so concatenate it at most once.
        let batch = if completed_batches.len() == 1 {
            completed_batches.into_iter().next().unwrap()
        } else {
            concat_batches(&self.schema(), &completed_batches)?
        };

        if let Some(suffix_ordering) = &self.suffix_ordering {
            sort_batch(&batch, suffix_ordering, self.fetch)
        } else {
            let row_count = self
                .fetch
                .unwrap_or_else(|| batch.num_rows())
                .min(batch.num_rows());
            Ok(batch.slice(0, row_count))
        }
    }

    fn sort_multiple_prefixes(
        &self,
        completed: &CompletedPrefixes,
    ) -> Result<RecordBatch> {
        // Evaluate suffix expressions once per source batch, then sort each
        // prefix independently and materialize the result with one interleave.
        let sort_columns_by_batch = completed
            .batches
            .iter()
            .map(|batch| {
                self.suffix_ordering
                    .iter()
                    .flat_map(|exprs| exprs.iter())
                    .map(|expr| expr.evaluate_to_sort_column(batch))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut remaining_fetch = self.fetch.unwrap_or(usize::MAX);
        let total_rows = completed.batch_ends.last().copied().unwrap_or(0);
        let mut interleave_indices = Vec::with_capacity(remaining_fetch.min(total_rows));
        let mut sorted_indices: Vec<usize> = Vec::new();

        for prefix_range in completed.prefix_ranges() {
            if remaining_fetch == 0 {
                break;
            }

            let row_count = prefix_range.len();
            let prefix_fetch = remaining_fetch.min(row_count);
            sorted_indices.clear();
            if let Some(suffix_ordering) = &self.suffix_ordering {
                let sort_columns = completed.gather_sort_columns(
                    prefix_range.clone(),
                    &sort_columns_by_batch,
                    suffix_ordering,
                )?;
                let fetch = (prefix_fetch < row_count).then_some(prefix_fetch);
                sorted_indices.extend(
                    lexsort_to_indices(&sort_columns, fetch)?
                        .values()
                        .iter()
                        .map(|idx| *idx as usize),
                );
            } else {
                sorted_indices.extend(0..prefix_fetch);
            }

            interleave_indices.extend(
                sorted_indices
                    .iter()
                    .map(|&index| completed.source_row(prefix_range.start + index)),
            );
            remaining_fetch -= prefix_fetch;
        }

        if completed.batches[0].num_columns() == 0 {
            let options =
                RecordBatchOptions::new().with_row_count(Some(interleave_indices.len()));
            Ok(RecordBatch::try_new_with_options(
                self.schema(),
                vec![],
                &options,
            )?)
        } else {
            let completed_batches = completed.batches.iter().collect::<Vec<_>>();
            Ok(interleave_record_batch(
                &completed_batches,
                &interleave_indices,
            )?)
        }
    }

    fn get_prefix_ranges(&self, batch: &RecordBatch) -> Result<Vec<Range<usize>>> {
        let common_prefix_sort_keys = (0..self.common_prefix_length)
            .map(|idx| self.expr[idx].evaluate_to_sort_column(batch))
            .collect::<Result<Vec<_>>>()?;
        evaluate_partition_ranges(batch.num_rows(), &common_prefix_sort_keys)
    }

    fn prefix_changed_at_batch_boundary(
        &self,
        previous_batch: &RecordBatch,
        batch: &RecordBatch,
    ) -> Result<bool> {
        debug_assert!(previous_batch.num_rows() > 0);
        debug_assert!(batch.num_rows() > 0);
        let previous_row = previous_batch.slice(previous_batch.num_rows() - 1, 1);
        let current_row = batch.slice(0, 1);

        for sort_expr in self.expr.iter().take(self.common_prefix_length) {
            let previous_key = sort_expr.evaluate_to_sort_column(&previous_row)?;
            let current_key = sort_expr.evaluate_to_sort_column(&current_row)?;
            let comparator = make_comparator(
                previous_key.values.as_ref(),
                current_key.values.as_ref(),
                sort_expr.options,
            )?;
            if !comparator(0, 0).is_eq() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::*;
    use arrow::compute::SortOptions;
    use arrow::datatypes::*;
    use datafusion_common::test_util::batches_to_string;
    use futures::FutureExt;
    use insta::allow_duplicates;
    use insta::assert_snapshot;
    use itertools::Itertools;

    use crate::collect;
    use crate::expressions::PhysicalSortExpr;
    use crate::expressions::col;
    use crate::sorts::sort::SortExec;
    use crate::test;
    use crate::test::TestMemoryExec;
    use crate::test::assert_is_pending;
    use crate::test::exec::{BlockingExec, assert_strong_count_converges_to_zero};

    use super::*;

    #[tokio::test]
    async fn test_partial_sort() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let source = test::build_table_scan_i32(
            ("a", &vec![0, 0, 0, 1, 1, 1]),
            ("b", &vec![1, 1, 2, 2, 3, 3]),
            ("c", &vec![1, 0, 5, 4, 3, 2]),
        );
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };

        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            Arc::clone(&source),
            2,
        ));

        let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;

        assert_eq!(2, result.len());
        allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+---+---+
            | a | b | c |
            +---+---+---+
            | 0 | 1 | 0 |
            | 0 | 1 | 1 |
            | 0 | 2 | 5 |
            | 1 | 2 | 4 |
            | 1 | 3 | 2 |
            | 1 | 3 | 3 |
            +---+---+---+
            ");
        }
        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_with_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let source = test::build_table_scan_i32(
            ("a", &vec![0, 0, 1, 1, 1]),
            ("b", &vec![1, 2, 2, 3, 3]),
            ("c", &vec![4, 3, 2, 1, 0]),
        );
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };

        for common_prefix_length in [1, 2] {
            let partial_sort_exec = Arc::new(
                PartialSortExec::new(
                    [
                        PhysicalSortExpr {
                            expr: col("a", &schema)?,
                            options: option_asc,
                        },
                        PhysicalSortExpr {
                            expr: col("b", &schema)?,
                            options: option_asc,
                        },
                        PhysicalSortExpr {
                            expr: col("c", &schema)?,
                            options: option_asc,
                        },
                    ]
                    .into(),
                    Arc::clone(&source),
                    common_prefix_length,
                )
                .with_fetch(Some(4)),
            );

            let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;

            assert_eq!(2, result.len());
            allow_duplicates! {
                assert_snapshot!(batches_to_string(&result), @r"
                +---+---+---+
                | a | b | c |
                +---+---+---+
                | 0 | 1 | 4 |
                | 0 | 2 | 3 |
                | 1 | 2 | 2 |
                | 1 | 3 | 0 |
                +---+---+---+
                ");
            }
            assert_eq!(
                task_ctx.runtime_env().memory_pool.reserved(),
                0,
                "The sort should have returned all memory used back to the memory manager"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort2() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let source_tables = [
            test::build_table_scan_i32(
                ("a", &vec![0, 0, 0, 0, 1, 1, 1, 1]),
                ("b", &vec![1, 1, 3, 3, 4, 4, 2, 2]),
                ("c", &vec![7, 6, 5, 4, 3, 2, 1, 0]),
            ),
            test::build_table_scan_i32(
                ("a", &vec![0, 0, 0, 0, 1, 1, 1, 1]),
                ("b", &vec![1, 1, 3, 3, 2, 2, 4, 4]),
                ("c", &vec![7, 6, 5, 4, 1, 0, 3, 2]),
            ),
        ];
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        for (common_prefix_length, source) in
            [(1, &source_tables[0]), (2, &source_tables[1])]
        {
            let partial_sort_exec = Arc::new(PartialSortExec::new(
                [
                    PhysicalSortExpr {
                        expr: col("a", &schema)?,
                        options: option_asc,
                    },
                    PhysicalSortExpr {
                        expr: col("b", &schema)?,
                        options: option_asc,
                    },
                    PhysicalSortExpr {
                        expr: col("c", &schema)?,
                        options: option_asc,
                    },
                ]
                .into(),
                Arc::clone(source),
                common_prefix_length,
            ));

            let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;
            assert_eq!(2, result.len());
            assert_eq!(
                task_ctx.runtime_env().memory_pool.reserved(),
                0,
                "The sort should have returned all memory used back to the memory manager"
            );
            allow_duplicates! {
                assert_snapshot!(batches_to_string(&result), @r"
                +---+---+---+
                | a | b | c |
                +---+---+---+
                | 0 | 1 | 6 |
                | 0 | 1 | 7 |
                | 0 | 3 | 4 |
                | 0 | 3 | 5 |
                | 1 | 2 | 0 |
                | 1 | 2 | 1 |
                | 1 | 4 | 2 |
                | 1 | 4 | 3 |
                +---+---+---+
                ");
            }
        }
        Ok(())
    }

    fn prepare_partitioned_input() -> Arc<dyn ExecutionPlan> {
        let batch1 = test::build_table_i32(
            ("a", &vec![1; 100]),
            ("b", &(0..100).rev().collect()),
            ("c", &(0..100).rev().collect()),
        );
        let batch2 = test::build_table_i32(
            ("a", &[&vec![1; 25][..], &vec![2; 75][..]].concat()),
            ("b", &(100..200).rev().collect()),
            ("c", &(0..100).collect()),
        );
        let batch3 = test::build_table_i32(
            ("a", &[&vec![3; 50][..], &vec![4; 50][..]].concat()),
            ("b", &(150..250).rev().collect()),
            ("c", &(0..100).rev().collect()),
        );
        let batch4 = test::build_table_i32(
            ("a", &vec![4; 100]),
            ("b", &(50..150).rev().collect()),
            ("c", &(0..100).rev().collect()),
        );
        let schema = batch1.schema();

        TestMemoryExec::try_new_exec(
            &[vec![batch1, batch2, batch3, batch4]],
            Arc::clone(&schema),
            None,
        )
        .unwrap() as Arc<dyn ExecutionPlan>
    }

    #[test]
    fn requires_common_prefix_ordering() {
        let expr = [("a", 0), ("b", 1)].map(|(name, i)| {
            PhysicalSortExpr::new_default(Arc::new(crate::expressions::Column::new(
                name, i,
            )) as _)
        });
        let first = LexOrdering::from([expr[0].clone()]);
        let plan = PartialSortExec::new(expr.into(), prepare_partitioned_input(), 1);
        assert_eq!(
            plan.required_input_ordering(),
            vec![Some(OrderingRequirements::from(first))]
        );
    }

    #[tokio::test]
    async fn test_partitioned_input_partial_sort() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let mem_exec = prepare_partitioned_input();
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let option_desc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let schema = mem_exec.schema();
        let partial_sort_exec = PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_desc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            Arc::clone(&mem_exec),
            1,
        );
        let sort_exec = Arc::new(SortExec::new(
            partial_sort_exec.expr.clone(),
            Arc::clone(&partial_sort_exec.input),
        ));
        let result = collect(Arc::new(partial_sort_exec), Arc::clone(&task_ctx)).await?;
        assert_eq!(
            result.iter().map(|r| r.num_rows()).collect_vec(),
            [125, 125, 150]
        );

        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );
        let partial_sort_result = concat_batches(&schema, &result).unwrap();
        let sort_result = collect(sort_exec, Arc::clone(&task_ctx)).await?;
        assert_eq!(sort_result[0], partial_sort_result);

        Ok(())
    }

    #[tokio::test]
    async fn test_partitioned_input_partial_sort_with_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let mem_exec = prepare_partitioned_input();
        let schema = mem_exec.schema();
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let option_desc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        for (fetch_size, expected_batch_num_rows) in [
            (Some(50), vec![50]),
            (Some(120), vec![120]),
            (Some(150), vec![125, 25]),
            (Some(250), vec![125, 125]),
        ] {
            let partial_sort_exec = PartialSortExec::new(
                [
                    PhysicalSortExpr {
                        expr: col("a", &schema)?,
                        options: option_asc,
                    },
                    PhysicalSortExpr {
                        expr: col("b", &schema)?,
                        options: option_desc,
                    },
                    PhysicalSortExpr {
                        expr: col("c", &schema)?,
                        options: option_asc,
                    },
                ]
                .into(),
                Arc::clone(&mem_exec),
                1,
            )
            .with_fetch(fetch_size);

            let sort_exec = Arc::new(
                SortExec::new(
                    partial_sort_exec.expr.clone(),
                    Arc::clone(&partial_sort_exec.input),
                )
                .with_fetch(fetch_size),
            );
            let result =
                collect(Arc::new(partial_sort_exec), Arc::clone(&task_ctx)).await?;
            assert_eq!(
                result.iter().map(|r| r.num_rows()).collect_vec(),
                expected_batch_num_rows
            );

            assert_eq!(
                task_ctx.runtime_env().memory_pool.reserved(),
                0,
                "The sort should have returned all memory used back to the memory manager"
            );
            let partial_sort_result = concat_batches(&schema, &result)?;
            let sort_result = collect(sort_exec, Arc::clone(&task_ctx)).await?;
            assert_eq!(sort_result[0], partial_sort_result);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_no_empty_batches() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let mem_exec = prepare_partitioned_input();
        let schema = mem_exec.schema();
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let fetch_size = Some(250);
        let partial_sort_exec = PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            Arc::clone(&mem_exec),
            1,
        )
        .with_fetch(fetch_size);

        let result = collect(Arc::new(partial_sort_exec), Arc::clone(&task_ctx)).await?;
        for rb in result {
            assert!(rb.num_rows() > 0);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_metadata() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let field_metadata: HashMap<String, String> =
            vec![("foo".to_string(), "bar".to_string())]
                .into_iter()
                .collect();
        let schema_metadata: HashMap<String, String> =
            vec![("baz".to_string(), "barf".to_string())]
                .into_iter()
                .collect();

        let mut field = Field::new("field_name", DataType::UInt64, true);
        field.set_metadata(field_metadata.clone());
        let schema = Schema::new_with_metadata(vec![field], schema_metadata.clone());
        let schema = Arc::new(schema);

        let data: ArrayRef =
            Arc::new(vec![1, 1, 2].into_iter().map(Some).collect::<UInt64Array>());

        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![data])?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;

        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [PhysicalSortExpr {
                expr: col("field_name", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            input,
            1,
        ));

        let result: Vec<RecordBatch> = collect(partial_sort_exec, task_ctx).await?;
        let expected_batch = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(
                    vec![1, 1].into_iter().map(Some).collect::<UInt64Array>(),
                )],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(
                    vec![2].into_iter().map(Some).collect::<UInt64Array>(),
                )],
            )?,
        ];

        // Data is correct
        assert_eq!(&expected_batch, &result);

        // explicitly ensure the metadata is present
        assert_eq!(result[0].schema().fields()[0].metadata(), &field_metadata);
        assert_eq!(result[0].schema().metadata(), &schema_metadata);

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_cross_batch_null_nan_prefixes() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("prefix", DataType::Float64, true),
            Field::new("suffix", DataType::Int32, false),
        ]));
        let task_ctx = Arc::new(TaskContext::default());

        for (descending, nulls_first) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let options = SortOptions {
                descending,
                nulls_first,
            };
            let mut prefixes = vec![Some(1.0), Some(2.0), Some(f64::NAN)];
            if descending {
                prefixes.reverse();
            }
            if nulls_first {
                prefixes.insert(0, None);
            } else {
                prefixes.push(None);
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Float64Array::from(
                        prefixes
                            .into_iter()
                            .flat_map(|prefix| [prefix; 4])
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Int32Array::from([4, 3, 2, 1].repeat(4))),
                ],
            )?;
            // Each prefix occurs both within and across batches, with suffix
            // values requiring reordering across the batch boundaries.
            let batches = (0..batch.num_rows())
                .step_by(3)
                .map(|offset| batch.slice(offset, 3.min(batch.num_rows() - offset)))
                .collect::<Vec<_>>();
            let input: Arc<dyn ExecutionPlan> =
                TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
            let ordering: LexOrdering = [
                PhysicalSortExpr {
                    expr: col("prefix", &schema)?,
                    options,
                },
                PhysicalSortExpr {
                    expr: col("suffix", &schema)?,
                    options: SortOptions::default(),
                },
            ]
            .into();
            let partial_sort = Arc::new(PartialSortExec::new(
                ordering.clone(),
                Arc::clone(&input),
                1,
            ));
            let full_sort = Arc::new(SortExec::new(ordering, input));
            let actual = collect(partial_sort, Arc::clone(&task_ctx)).await?;
            let expected = collect(full_sort, Arc::clone(&task_ctx)).await?;
            assert_eq!(
                batches_to_string(&actual),
                batches_to_string(&expected),
                "prefix sort options: {options:?}",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_lex_sort_by_float() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float64, true),
            Field::new("c", DataType::Float64, true),
        ]));
        let option_asc = SortOptions {
            descending: false,
            nulls_first: true,
        };
        let option_desc = SortOptions {
            descending: true,
            nulls_first: true,
        };

        // define data.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Float32Array::from(vec![
                    Some(1.0_f32),
                    Some(1.0_f32),
                    Some(1.0_f32),
                    Some(2.0_f32),
                    Some(2.0_f32),
                    Some(3.0_f32),
                    Some(3.0_f32),
                    Some(3.0_f32),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(20.0_f64),
                    Some(20.0_f64),
                    Some(40.0_f64),
                    Some(40.0_f64),
                    Some(f64::NAN),
                    None,
                    None,
                    Some(f64::NAN),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(10.0_f64),
                    Some(20.0_f64),
                    Some(10.0_f64),
                    Some(100.0_f64),
                    Some(f64::NAN),
                    Some(100.0_f64),
                    None,
                    Some(f64::NAN),
                ])),
            ],
        )?;

        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_desc,
                },
            ]
            .into(),
            TestMemoryExec::try_new_exec(&[vec![batch]], schema, None)?,
            2,
        ));

        assert_eq!(
            DataType::Float32,
            *partial_sort_exec.schema().field(0).data_type()
        );
        assert_eq!(
            DataType::Float64,
            *partial_sort_exec.schema().field(1).data_type()
        );
        assert_eq!(
            DataType::Float64,
            *partial_sort_exec.schema().field(2).data_type()
        );

        let result: Vec<RecordBatch> = collect(
            Arc::clone(&partial_sort_exec) as Arc<dyn ExecutionPlan>,
            task_ctx,
        )
        .await?;
        assert_snapshot!(batches_to_string(&result), @r"
        +-----+------+-------+
        | a   | b    | c     |
        +-----+------+-------+
        | 1.0 | 20.0 | 20.0  |
        | 1.0 | 20.0 | 10.0  |
        | 1.0 | 40.0 | 10.0  |
        | 2.0 | 40.0 | 100.0 |
        | 2.0 | NaN  | NaN   |
        | 3.0 |      |       |
        | 3.0 |      | 100.0 |
        | 3.0 | NaN  | NaN   |
        +-----+------+-------+
        ");
        assert_eq!(result.len(), 2);
        let metrics = partial_sort_exec.metrics().unwrap();
        assert!(metrics.elapsed_compute().unwrap() > 0);
        assert_eq!(metrics.output_rows().unwrap(), 8);

        let columns = result[0].columns();

        assert_eq!(DataType::Float32, *columns[0].data_type());
        assert_eq!(DataType::Float64, *columns[1].data_type());
        assert_eq!(DataType::Float64, *columns[2].data_type());

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float32, true),
        ]));

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let refs = blocking_exec.refs();
        let sort_exec = Arc::new(PartialSortExec::new(
            [PhysicalSortExpr {
                expr: col("a", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            blocking_exec,
            1,
        ));

        let fut = collect(sort_exec, Arc::clone(&task_ctx));
        let mut fut = fut.boxed();

        assert_is_pending(&mut fut);
        drop(fut);
        assert_strong_count_converges_to_zero(refs).await;

        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_with_homogeneous_batches() -> Result<()> {
        // Test case for the bug where batches with homogeneous sort keys
        // (e.g., [1,1,1], [2,2,2]) would not be properly detected as having
        // slice points between batches.
        let task_ctx = Arc::new(TaskContext::default());

        // Create batches where each batch has homogeneous values for sort keys
        let batch1 = test::build_table_i32(
            ("a", &vec![1; 3]),
            ("b", &vec![1; 3]),
            ("c", &vec![3, 2, 1]),
        );
        let batch2 = test::build_table_i32(
            ("a", &vec![2; 3]),
            ("b", &vec![2; 3]),
            ("c", &vec![4, 6, 4]),
        );
        let batch3 = test::build_table_i32(
            ("a", &vec![3; 3]),
            ("b", &vec![3; 3]),
            ("c", &vec![9, 7, 8]),
        );

        let schema = batch1.schema();
        let mem_exec = TestMemoryExec::try_new_exec(
            &[vec![batch1, batch2, batch3]],
            Arc::clone(&schema),
            None,
        )?;

        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };

        // Partial sort with common prefix of 2 (sorting by a, b, c)
        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            mem_exec,
            2,
        ));

        let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;

        assert_eq!(result.len(), 3,);

        allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+---+---+
            | a | b | c |
            +---+---+---+
            | 1 | 1 | 1 |
            | 1 | 1 | 2 |
            | 1 | 1 | 3 |
            | 2 | 2 | 4 |
            | 2 | 2 | 4 |
            | 2 | 2 | 6 |
            | 3 | 3 | 7 |
            | 3 | 3 | 8 |
            | 3 | 3 | 9 |
            +---+---+---+
            ");
        }

        assert_eq!(task_ctx.runtime_env().memory_pool.reserved(), 0,);
        Ok(())
    }
}
