// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines the merge plan for executing partitions in parallel and then merging the results
//! into a single partition

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use super::common::SharedMemoryReservation;
use super::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
#[cfg(target_arch = "wasm32")]
use super::stream::RecordBatchStreamAdapter;
use super::stream::{EmptyRecordBatchStream, ObservedStream, ReceiverStreamBuilder};
use super::{
    DisplayAs, ExecutionPlanProperties, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream, Statistics,
};
use crate::execution_plan::LimitBehavior;
use crate::execution_plan::{CardinalityEffect, EvaluationType, SchedulingType};
use crate::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use crate::projection::{ProjectionExec, make_with_child};
use crate::sort_pushdown::SortOrderPushdownResult;
use crate::spill::spill_manager::SpillManager;
use crate::spill::spill_pool;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::{
    ChildrenPropertiesMode, DisplayFormatType, ExecutionPlan, Partitioning,
    ReplaceChildrenOptions, validate_child_count,
};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, assert_eq_or_internal_err, internal_err};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::MemoryConsumer;
use datafusion_physical_expr::PhysicalExpr;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};

/// Merge execution plan executes partitions in parallel and combines them into a single
/// partition. No guarantees are made about the order of the resulting partition.
#[derive(Debug, Clone)]
pub struct CoalescePartitionsExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
    /// Optional number of rows to fetch. Stops producing rows after this fetch
    pub(crate) fetch: Option<usize>,
}

impl CoalescePartitionsExec {
    /// Create a new CoalescePartitionsExec
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let cache = Self::compute_properties(&input);
        CoalescePartitionsExec {
            input,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::new(cache),
            fetch: None,
        }
    }

    /// Update fetch with the argument
    pub fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Input execution plan
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(input: &Arc<dyn ExecutionPlan>) -> PlanProperties {
        let input_partitions = input.output_partitioning().partition_count();
        let (drive, scheduling) = if input_partitions > 1 {
            (EvaluationType::Eager, SchedulingType::Cooperative)
        } else {
            (
                input.properties().evaluation_type,
                input.properties().scheduling_type,
            )
        };

        // Coalescing partitions loses existing orderings:
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.clear_orderings();
        eq_properties.clear_per_partition_constants();
        PlanProperties::new(
            eq_properties,                        // Equivalence Properties
            Partitioning::UnknownPartitioning(1), // Output Partitioning
            input.pipeline_behavior(),
            input.boundedness(),
        )
        .with_evaluation_type(drive)
        .with_scheduling_type(scheduling)
    }
}

impl DisplayAs for CoalescePartitionsExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => match self.fetch {
                Some(fetch) => {
                    write!(f, "CoalescePartitionsExec: fetch={fetch}")
                }
                None => write!(f, "CoalescePartitionsExec"),
            },
            DisplayFormatType::TreeRender => match self.fetch {
                Some(fetch) => {
                    write!(f, "limit: {fetch}")
                }
                None => write!(f, ""),
            },
        }
    }
}

impl ExecutionPlan for CoalescePartitionsExec {
    fn name(&self) -> &'static str {
        "CoalescePartitionsExec"
    }

    /// Return a reference to Any that can be used for downcasting
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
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
                let mut plan = CoalescePartitionsExec::new(children.swap_remove(0));
                plan.fetch = self.fetch;
                Ok(Arc::new(plan))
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
        // CoalescePartitionsExec produces a single partition
        assert_eq_or_internal_err!(
            partition,
            0,
            "CoalescePartitionsExec invalid partition {partition}"
        );

        let input_partitions = self.input.output_partitioning().partition_count();
        match input_partitions {
            0 => internal_err!(
                "CoalescePartitionsExec requires at least one input partition"
            ),
            1 => {
                // single-partition path: execute child directly, but ensure fetch is respected
                // (wrap with ObservedStream only if fetch is present so we don't add overhead otherwise)
                let child_stream = self.input.execute(0, context)?;
                if self.fetch.is_some() {
                    let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);
                    return Ok(Box::pin(ObservedStream::new(
                        child_stream,
                        baseline_metrics,
                        self.fetch,
                    )));
                }
                Ok(child_stream)
            }
            _ => {
                let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

                // wasm has no tokio reactor, so avoid `JoinSet::spawn`; poll
                // input partitions cooperatively via `select_all` instead.
                #[cfg(target_arch = "wasm32")]
                {
                    let elapsed_compute = baseline_metrics.elapsed_compute().clone();
                    let _timer = elapsed_compute.timer();

                    let mut streams = Vec::with_capacity(input_partitions);
                    for i in 0..input_partitions {
                        streams.push(self.input.execute(i, Arc::clone(&context))?);
                    }
                    let merged = futures::stream::select_all(streams);
                    return Ok(Box::pin(ObservedStream::new(
                        Box::pin(RecordBatchStreamAdapter::new(self.schema(), merged)),
                        baseline_metrics,
                        self.fetch,
                    )));
                }

                // record the (very) minimal work done so that
                // elapsed_compute is not reported as 0
                let elapsed_compute = baseline_metrics.elapsed_compute().clone();
                let _timer = elapsed_compute.timer();

                let spill_metrics = SpillMetrics::new(&self.metrics, partition);
                let spill_manager = SpillManager::new(
                    Arc::clone(&context.runtime_env()),
                    spill_metrics,
                    self.input.schema(),
                )
                .with_compression_type(context.session_config().spill_compression());

                let max_file_size = context
                    .session_config()
                    .options()
                    .execution
                    .max_spill_file_size_bytes
                    .get();

                let (spill_writer, spill_stream) =
                    spill_pool::mpsc_channel(max_file_size, Arc::new(spill_manager));

                let reservation: SharedMemoryReservation = Arc::new(
                    MemoryConsumer::new(format!("{}[{partition}]", self.name()))
                        .with_can_spill(true)
                        .register(context.memory_pool()),
                );

                // use a stream that allows each sender to put in at
                // least one result in an attempt to maximize
                // parallelism.
                let mut builder =
                    ReceiverStreamBuilder::<CoalesceBatch>::new(input_partitions);

                // Spawn independent tasks whose resulting streams (of batches)
                // are sent to the channel for consumption.
                // Each task reserves memory for each batch before putting it in
                // the channel; if the pool is exhausted it spills to the SpillPool
                // instead. Batches waiting in the channel are thus accounted for in
                // the memory pool until the consumer reads them.
                for part_i in 0..input_partitions {
                    let tx = builder.tx();
                    let input = Arc::clone(&self.input);
                    let context = Arc::clone(&context);
                    let reservation = Arc::clone(&reservation);
                    let spill_sink = spill_writer.new_sink();

                    builder.spawn(async move {
                        let mut stream = match input.execute(part_i, context) {
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return Ok(());
                            }
                            Ok(s) => s,
                        };
                        drop(input);

                        while let Some(item) = stream.next().await {
                            let batch = match item {
                                Ok(b) => b,
                                Err(e) => {
                                    let _ = tx.send(Err(e)).await;
                                    return Ok(());
                                }
                            };

                            if batch.num_rows() == 0 {
                                let msg = CoalesceBatch::Memory {
                                    batch,
                                    reserved_bytes: 0,
                                };
                                if tx.send(Ok(msg)).await.is_err() {
                                    return Ok(());
                                }
                                continue;
                            }

                            let size = batch.get_array_memory_size();
                            let (payload, reserved_bytes) =
                                match reservation.try_grow(size) {
                                    Ok(_) => (
                                        Ok(CoalesceBatch::Memory {
                                            batch,
                                            reserved_bytes: size,
                                        }),
                                        size,
                                    ),
                                    Err(_) => match spill_sink.push_batch(&batch) {
                                        Ok(()) => (Ok(CoalesceBatch::Spilled), 0),
                                        Err(e) => (Err(e), 0),
                                    },
                                };

                            let result = tx.send(payload).await;
                            if result.is_err() {
                                if reserved_bytes > 0 {
                                    reservation.shrink(reserved_bytes);
                                }
                                return Ok(());
                            }
                        }
                        Ok(())
                    });
                }
                drop(spill_writer);

                let receiver = builder.build();
                let stream = Box::pin(CoalescePartitionsStream {
                    schema: self.schema(),
                    receiver,
                    reservation,
                    spill_stream,
                    state: StreamState::ReadingMemory,
                });

                Ok(Box::pin(ObservedStream::new(
                    stream,
                    baseline_metrics,
                    self.fetch,
                )))
            }
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, _partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(None)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let stats = input_stats[0].as_ref().clone();
        Ok(Arc::new(stats.with_fetch(self.fetch, 0, 1)?))
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn limit_behavior(&self) -> LimitBehavior {
        LimitBehavior::Merge
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        if self.fetch.is_none() {
            CardinalityEffect::Equal
        } else {
            CardinalityEffect::LowerEqual
        }
    }

    /// Tries to swap `projection` with its input, which is known to be a
    /// [`CoalescePartitionsExec`]. If possible, performs the swap and returns
    /// [`CoalescePartitionsExec`] as the top plan. Otherwise, returns `None`.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // If the projection does not narrow the schema, we should not try to push it down:
        if projection.expr().len() >= projection.input().schema().fields().len() {
            return Ok(None);
        }
        // CoalescePartitionsExec always has a single child, so zero indexing is safe.
        make_with_child(projection, projection.input().children()[0]).map(|e| {
            if self.fetch.is_some() {
                let mut plan = CoalescePartitionsExec::new(e);
                plan.fetch = self.fetch;
                Some(Arc::new(plan) as _)
            } else {
                Some(Arc::new(CoalescePartitionsExec::new(e)) as _)
            }
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(CoalescePartitionsExec {
            input: Arc::clone(&self.input),
            fetch: limit,
            metrics: self.metrics.clone(),
            cache: Arc::clone(&self.cache),
        }))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        // CoalescePartitionsExec merges multiple partitions into one, which loses
        // global ordering. However, we can still push the sort requirement down
        // to optimize individual partitions - the Sort operator above will handle
        // the global ordering.
        //
        // Note: The result will always be at most Inexact (never Exact) when there
        // are multiple partitions, because merging destroys global ordering.
        let result = self.input.try_pushdown_sort(order)?;

        // If we have multiple partitions, we can't return Exact even if the
        // underlying source claims Exact - merging destroys global ordering
        let has_multiple_partitions =
            self.input.output_partitioning().partition_count() > 1;

        result
            .try_map(|new_input| {
                Ok(
                    Arc::new(
                        CoalescePartitionsExec::new(new_input).with_fetch(self.fetch),
                    ) as Arc<dyn ExecutionPlan>,
                )
            })
            .map(|r| {
                if has_multiple_partitions {
                    // Downgrade Exact to Inexact when merging multiple partitions
                    r.into_inexact()
                } else {
                    r
                }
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
        // `CoalescePartitionsExec` is a compile error here until it is either
        // serialized or explicitly documented as not needing to be.
        let Self {
            input,
            // Runtime metrics, not part of the plan shape.
            metrics: _,
            // Derived plan properties, recomputed on decode.
            cache: _,
            fetch,
        } = self;
        let input = ctx.encode_child(input)?;
        let fetch = fetch
            .map(|fetch| usize_to_wire(fetch, "CoalescePartitionsExec", "fetch"))
            .transpose()?;
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Merge(Box::new(
                    protobuf::CoalescePartitionsExecNode {
                        input: Some(Box::new(input)),
                        fetch,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl CoalescePartitionsExec {
    /// Reconstruct a [`CoalescePartitionsExec`] from its protobuf representation.
    ///
    /// The exact inverse of [`ExecutionPlan::try_to_proto`]. Note the protobuf
    /// variant is named `Merge` (node [`CoalescePartitionsExecNode`]).
    ///
    /// [`CoalescePartitionsExecNode`]: datafusion_proto_models::protobuf::CoalescePartitionsExecNode
    /// [`ExecutionPlan::try_to_proto`]: crate::ExecutionPlan::try_to_proto
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_common::utils::usize_from_wire;
        use datafusion_proto_models::protobuf;
        let merge = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Merge,
            "CoalescePartitionsExec",
        );
        // Destructure exhaustively so that a new field on
        // `CoalescePartitionsExecNode` is a compile error here rather than a
        // silently dropped field.
        let protobuf::CoalescePartitionsExecNode { input, fetch } = &**merge;
        let input = ctx.decode_required_child(
            input.as_deref(),
            "CoalescePartitionsExec",
            "input",
        )?;
        let fetch = fetch
            .map(|f| usize_from_wire(f, "CoalescePartitionsExec", "fetch"))
            .transpose()?;
        Ok(Arc::new(
            CoalescePartitionsExec::new(input).with_fetch(fetch),
        ))
    }
}

/// A batch in the coalesce queue - either in memory or spilled to disk.
#[derive(Debug)]
enum CoalesceBatch {
    /// Batch held in memory along with the bytes reserved for it.
    Memory {
        batch: RecordBatch,
        reserved_bytes: usize,
    },
    /// Marker indicating a batch was spilled to the partition's SpillPool.
    Spilled,
}

#[derive(Debug, PartialEq, Eq)]
enum StreamState {
    ReadingMemory,
    ReadingSpilled,
}

/// Stream that receives batches from all input partitions, maintaining
/// memory accounting for batches queued in the channel and replaying spilled batches.
struct CoalescePartitionsStream {
    schema: SchemaRef,
    receiver: BoxStream<'static, Result<CoalesceBatch>>,
    reservation: SharedMemoryReservation,
    spill_stream: SendableRecordBatchStream,
    state: StreamState,
}

impl Stream for CoalescePartitionsStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        loop {
            match self.state {
                StreamState::ReadingMemory => {
                    let next = match self.receiver.poll_next_unpin(cx) {
                        Poll::Ready(v) => v,
                        Poll::Pending => return Poll::Pending,
                    };

                    match next {
                        Some(Ok(CoalesceBatch::Memory {
                            batch,
                            reserved_bytes,
                        })) => {
                            if reserved_bytes > 0 {
                                self.reservation.shrink(reserved_bytes);
                            }
                            return Poll::Ready(Some(Ok(batch)));
                        }
                        Some(Ok(CoalesceBatch::Spilled)) => {
                            self.state = StreamState::ReadingSpilled;
                        }
                        Some(Err(e)) => {
                            return Poll::Ready(Some(Err(e)));
                        }
                        None => {
                            return Poll::Ready(None);
                        }
                    }
                }
                StreamState::ReadingSpilled => {
                    match self.spill_stream.poll_next_unpin(cx) {
                        Poll::Ready(Some(Ok(batch))) => {
                            self.state = StreamState::ReadingMemory;
                            return Poll::Ready(Some(Ok(batch)));
                        }
                        Poll::Ready(Some(Err(e))) => {
                            return Poll::Ready(Some(Err(e)));
                        }
                        Poll::Ready(None) => {
                            let spill_schema = self.spill_stream.schema();
                            self.spill_stream =
                                Box::pin(EmptyRecordBatchStream::new(spill_schema));
                            self.state = StreamState::ReadingMemory;
                        }
                        Poll::Pending => {
                            return Poll::Pending;
                        }
                    }
                }
            }
        }
    }
}

impl RecordBatchStream for CoalescePartitionsStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::exec::{
        BarrierExec, BlockingExec, PanicExec, assert_strong_count_converges_to_zero,
    };
    use crate::test::{self, assert_is_pending};
    use crate::{collect, common};

    use std::time::Duration;

    use arrow::array::RecordBatch;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_physical_expr::expressions::col;

    use futures::FutureExt;

    #[rstest::rstest]
    #[case::single_partition(1)]
    #[case::multiple_partitions(2)]
    fn coalesce_clears_explicit_grouping(#[case] partitions: usize) -> Result<()> {
        let input = test::mem_exec(partitions);
        let grouping = col("i", &input.schema())?;
        let input = Arc::new(
            input.try_with_grouping_information(vec![vec![Arc::clone(&grouping)]])?,
        );
        assert!(
            input
                .properties()
                .equivalence_properties()
                .grouping_satisfy([Arc::clone(&grouping)])?
        );
        let merge = CoalescePartitionsExec::new(input);
        let properties = merge.properties().equivalence_properties();
        assert!(properties.geq_class().is_empty());
        assert!(!properties.grouping_satisfy([grouping])?);
        Ok(())
    }

    #[tokio::test]
    async fn merge() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        let num_partitions = 4;
        let csv = test::scan_partitioned(num_partitions);

        // input should have 4 partitions
        assert_eq!(csv.output_partitioning().partition_count(), num_partitions);

        let merge = CoalescePartitionsExec::new(csv);

        // output of CoalescePartitionsExec should have a single partition
        assert_eq!(
            merge.properties().output_partitioning().partition_count(),
            1
        );

        // the result should contain 4 batches (one per input partition)
        let iter = merge.execute(0, task_ctx)?;
        let batches = common::collect(iter).await?;
        assert_eq!(batches.len(), num_partitions);

        // there should be a total of 400 rows (100 per each partition)
        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(row_count, 400);

        Ok(())
    }

    #[tokio::test]
    async fn drops_input_plan_after_input_streams_start() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));
        let input_partitions = 2;
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let input = Arc::new(
            BarrierExec::new(vec![vec![batch]; input_partitions], schema)
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );
        let refs = Arc::downgrade(&input);

        let input_plan: Arc<BarrierExec> = Arc::clone(&input);
        let coalesce = CoalescePartitionsExec::new(input_plan);
        let stream = coalesce.execute(0, task_ctx)?;
        drop(coalesce);

        tokio::time::timeout(Duration::from_secs(5), async {
            // Why not `wait_finish` here: that releases the barrier which lets the input tasks
            // finish, which drops the input Arcs and hides the bug.
            while !input.is_finish_barrier_reached() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input streams should reach pending");

        drop(input);

        assert_strong_count_converges_to_zero(refs).await;

        drop(stream);

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 2));
        let refs = blocking_exec.refs();
        let coalesce_partitions_exec =
            Arc::new(CoalescePartitionsExec::new(blocking_exec));

        let fut = collect(coalesce_partitions_exec, task_ctx);
        let mut fut = fut.boxed();

        assert_is_pending(&mut fut);
        drop(fut);
        assert_strong_count_converges_to_zero(refs).await;

        Ok(())
    }

    #[tokio::test]
    #[should_panic(expected = "PanickingStream did panic")]
    async fn test_panic() {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));

        let panicking_exec = Arc::new(PanicExec::new(Arc::clone(&schema), 2));
        let coalesce_partitions_exec =
            Arc::new(CoalescePartitionsExec::new(panicking_exec));

        collect(coalesce_partitions_exec, task_ctx).await.unwrap();
    }

    #[tokio::test]
    async fn test_single_partition_with_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Use existing scan_partitioned with 1 partition (returns 100 rows per partition)
        let input = test::scan_partitioned(1);

        // Test with fetch=3
        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(3));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(row_count, 3, "Should only return 3 rows due to fetch=3");

        Ok(())
    }

    #[tokio::test]
    async fn test_multi_partition_with_fetch_one() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Create 4 partitions, each with 100 rows
        // This simulates the real-world scenario where each partition has data
        let input = test::scan_partitioned(4);

        // Test with fetch=1 (the original bug: was returning multiple rows instead of 1)
        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(1));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            row_count, 1,
            "Should only return 1 row due to fetch=1, not one per partition"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_single_partition_without_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Use scan_partitioned with 1 partition
        let input = test::scan_partitioned(1);

        // Test without fetch (should return all rows)
        let coalesce = CoalescePartitionsExec::new(input);

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            row_count, 100,
            "Should return all 100 rows when fetch is None"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_single_partition_fetch_larger_than_batch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Use scan_partitioned with 1 partition (returns 100 rows)
        let input = test::scan_partitioned(1);

        // Test with fetch larger than available rows
        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(200));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            row_count, 100,
            "Should return all available rows (100) when fetch (200) is larger"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_multi_partition_fetch_exact_match() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Create 4 partitions, each with 100 rows
        let num_partitions = 4;
        let csv = test::scan_partitioned(num_partitions);

        // Test with fetch=400 (exactly all rows)
        let coalesce = CoalescePartitionsExec::new(csv).with_fetch(Some(400));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(row_count, 400, "Should return exactly 400 rows");

        Ok(())
    }

    #[test]
    fn test_cardinality_effect_with_fetch() {
        let input = test::scan_partitioned(4);

        let coalesce = CoalescePartitionsExec::new(Arc::clone(&input));
        assert!(matches!(
            coalesce.cardinality_effect(),
            CardinalityEffect::Equal
        ));

        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(10));
        assert!(matches!(
            coalesce.cardinality_effect(),
            CardinalityEffect::LowerEqual
        ));
    }

    #[tokio::test]
    async fn test_coalesce_partitions_spilling() -> Result<()> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let num_partitions = 4;
        let csv = test::scan_partitioned(num_partitions);

        // Memory limit of 1 byte forces all batches to spill to disk
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1, 1.0)
            .build_arc()?;

        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let coalesce = CoalescePartitionsExec::new(csv);
        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        // 4 partitions with 100 rows each -> 400 rows total
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 400);

        let metrics = coalesce.metrics().unwrap();
        assert!(
            metrics.spill_count().unwrap() > 0,
            "expected spill count > 0"
        );
        assert!(
            metrics.spilled_bytes().unwrap() > 0,
            "expected spilled bytes > 0"
        );
        assert!(
            metrics.spilled_rows().unwrap() > 0,
            "expected spilled rows > 0"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_channel_memory_reservation() -> Result<()> {
        use arrow::array::Int32Array;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![4, 5, 6]))],
        )?;
        let expected_reserved =
            batch1.get_array_memory_size() + batch2.get_array_memory_size();

        let runtime = RuntimeEnvBuilder::default().build_arc()?;
        let pool = Arc::clone(&runtime.memory_pool);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let input = Arc::new(
            BarrierExec::new(vec![vec![batch1], vec![batch2]], schema)
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );

        let coalesce = CoalescePartitionsExec::new(Arc::clone(&input) as _);
        let mut stream = coalesce.execute(0, task_ctx)?;

        // Wait until both input tasks finish sending their batches into the channel
        // and reach the finish barrier
        tokio::time::timeout(Duration::from_secs(5), async {
            while !input.is_finish_barrier_reached() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input streams should reach finish barrier");

        // Both batches are sitting in the channel, so memory must be reserved
        assert_eq!(
            pool.reserved(),
            expected_reserved,
            "memory should be reserved for batches waiting in the channel"
        );

        // Release the finish barrier so input streams can terminate cleanly
        input.wait_finish().await;

        // Read all batches from the stream
        let mut row_count = 0;
        while let Some(b) = stream.next().await {
            row_count += b?.num_rows();
        }
        assert_eq!(row_count, 6);

        // Once all batches are read, memory reservation should be completely freed
        assert_eq!(
            pool.reserved(),
            0,
            "memory reservation should be zero after stream completion"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_zero_row_sliced_batch() -> Result<()> {
        use arrow::array::Int32Array;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let full_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4]))],
        )?;
        // A zero-row slice still reports non-zero get_array_memory_size()
        let empty_slice = full_batch.slice(0, 0);
        assert!(empty_slice.get_array_memory_size() > 0);

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let input = Arc::new(
            BarrierExec::new(vec![vec![empty_slice.clone()], vec![empty_slice]], schema)
                .without_start_barrier()
                .with_log(false),
        );

        let coalesce = CoalescePartitionsExec::new(input);
        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_partial_spill() -> Result<()> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let batch = test::make_partition(100);
        let batch_size = batch.get_array_memory_size();
        let schema = batch.schema();

        // Room for 2 batches in memory; with 4 partitions sending concurrently
        // before the finish barrier, 2 batches stay reserved in the channel and
        // 2 spill to disk.
        let pool_limit = batch_size * 2;
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(pool_limit, 1.0)
            .build_arc()?;
        let pool = Arc::clone(&runtime.memory_pool);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let input = Arc::new(
            BarrierExec::new(
                vec![
                    vec![test::make_partition(100)],
                    vec![test::make_partition(100)],
                    vec![test::make_partition(100)],
                    vec![test::make_partition(100)],
                ],
                schema,
            )
            .without_start_barrier()
            .with_finish_barrier()
            .with_log(false),
        );

        let coalesce = CoalescePartitionsExec::new(Arc::clone(&input) as _);
        let stream = coalesce.execute(0, task_ctx)?;

        tokio::time::timeout(Duration::from_secs(5), async {
            while !input.is_finish_barrier_reached() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input streams should reach finish barrier");

        assert_eq!(pool.reserved(), pool_limit);

        input.wait_finish().await;

        let batches = common::collect(stream).await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 400);
        assert_eq!(pool.reserved(), 0);

        let metrics = coalesce.metrics().unwrap();
        assert!(metrics.spill_count().unwrap() > 0);
        assert_eq!(metrics.spilled_rows().unwrap(), 200);

        Ok(())
    }
}
