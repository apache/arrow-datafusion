// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Execution plans for `WITH x AS MATERIALIZED (...)`.
//!
//! [`MaterializedCteExec`] owns the CTE body and the continuation (the rest of
//! the query). Every [`MaterializedCteScanExec`] in the continuation shares one
//! [`MaterializedCteBuffer`] with it. The first consumer to execute runs every
//! partition of the body to completion and buffers the output; every scan then
//! replays that buffer.
//!
//! The body is fully materialized before any scan yields a row. This is a
//! pipeline break, but it cannot deadlock when two consumers of the same CTE
//! are read at different rates (for example the build and probe side of one
//! hash join), which a bounded fan-out channel can.
//!
//! Buffered batches are accounted in the memory pool. When a reservation
//! fails, the rest of that partition is written to a spill file, and the scans
//! read the in-memory prefix and then the spill files, so row order within a
//! partition is kept.
//!
//! A scan reads a spill file one batch at a time, without read-ahead. After
//! the body is buffered, memory for one decoded batch per concurrent reader is
//! reserved. If the pool cannot grant it, in-memory batches are moved to spill
//! files until it can. An in-memory batch that is larger than the batches on
//! disk is written in pieces, so that the move does not raise the memory that
//! each reader needs.
//!
//! A scan is a leaf, and the body is not its child, so the planner copies the
//! properties of the body to the scan. See
//! [`MaterializedCteScanExec::with_body_statistics`] and
//! [`MaterializedCteScanExec::with_body_properties`].

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, Statistics, internal_err};
use datafusion_common_runtime::JoinSet;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion_physical_expr::equivalence::AcrossPartitions;
use datafusion_physical_expr::expressions::UnKnownColumn;
use datafusion_physical_expr::projection::ProjectionMapping;
use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use parking_lot::Mutex;

use crate::coop::cooperative;
use crate::execution_plan::{
    Boundedness, CardinalityEffect, EmissionType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, SchedulingType,
};
use crate::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation,
};
use crate::joins::utils::{OnceAsync, OnceFut};
use crate::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, SpillMetrics,
};
use crate::spill::spill_manager::SpillManager;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::RecordBatchStreamAdapter;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ReplaceChildrenOptions,
};

/// The buffered output of one body partition: an in-memory prefix followed by
/// spill files with the remaining batches, in order.
struct BufferedPartition {
    batches: Vec<RecordBatch>,
    spill_files: Vec<Arc<dyn SpillFile>>,
    /// The memory size of the largest batch in `spill_files` when decoded.
    max_spilled_batch_size: usize,
    /// Holds `batches`. Released when the buffer is dropped.
    reservation: MemoryReservation,
}

/// A plan to move the in-memory batches `split..` of a [`BufferedPartition`]
/// to a spill file. See [`BufferedPartition::plan_spill`].
struct SpillPlan {
    split: usize,
    /// A batch larger than this is written in pieces of about this size.
    piece_size: usize,
    /// The memory that the move releases, less the memory that it adds to
    /// the replay of the spill files.
    gain: usize,
}

impl BufferedPartition {
    /// Plan a move of in-memory batches from the end of `batches` to a spill
    /// file, to gain at least `bytes`.
    ///
    /// A spilled batch that is larger than every batch already on disk makes
    /// each scan reserve more memory to decode it. `added_replay_memory`
    /// returns that increase for a new `max_spilled_batch_size`. To keep it
    /// small, a batch larger than `piece_size` is written in pieces.
    ///
    /// Returns `None` when no move releases more memory than it adds.
    fn plan_spill(
        &self,
        bytes: usize,
        piece_size: usize,
        added_replay_memory: impl Fn(usize) -> usize,
    ) -> Option<SpillPlan> {
        let mut best: Option<SpillPlan> = None;
        let mut released = 0;
        let mut max_size = self.max_spilled_batch_size;
        let mut added = 0;
        for (split, batch) in self.batches.iter().enumerate().rev() {
            let size = batch.get_array_memory_size();
            released += size;
            // A batch of one row cannot be written in pieces.
            let spilled_size = match batch.num_rows() {
                0 | 1 => size,
                _ => size.min(piece_size),
            };
            if spilled_size > max_size {
                max_size = spilled_size;
                added = added_replay_memory(max_size);
            }
            let gain = released.saturating_sub(added);
            if gain > best.as_ref().map_or(0, |b| b.gain) {
                best = Some(SpillPlan {
                    split,
                    piece_size,
                    gain,
                });
            }
            if gain >= bytes {
                break;
            }
        }
        best
    }

    /// Move the in-memory batches of `plan` to a new spill file. The new file
    /// is read before the existing spill files, so the order of the partition
    /// is kept.
    fn spill(&mut self, plan: &SpillPlan, spill_manager: &SpillManager) -> Result<()> {
        let suffix = self.batches.split_off(plan.split);
        let mut file = spill_manager.create_in_progress_file("MaterializedCte")?;
        let mut released = 0;
        for batch in &suffix {
            let size = batch.get_array_memory_size();
            released += size;
            let rows = batch.num_rows();
            // Rows per piece, so that a piece is about `piece_size`.
            let piece_rows = rows.div_ceil(size.div_ceil(plan.piece_size).max(1)).max(1);
            for offset in (0..rows.max(1)).step_by(piece_rows) {
                let piece = batch.slice(offset, piece_rows.min(rows - offset));
                let size = file.append_batch(&piece)?;
                self.max_spilled_batch_size = self.max_spilled_batch_size.max(size);
            }
        }
        if let Some(file) = file.finish()? {
            self.spill_files.insert(0, file);
        }
        self.reservation.shrink(released);
        Ok(())
    }
}

/// The materialized output of a CTE body.
struct MaterializedOutput {
    partitions: Vec<BufferedPartition>,
    spill_manager: SpillManager,
    /// Memory for the batches that the scans decode from the spill files.
    /// Released when the buffer is dropped.
    _replay_reservation: MemoryReservation,
}

/// The memory that the scans need to read the spill files of the body
/// partitions. `max_spilled_batch_sizes` has one entry per body partition.
///
/// Partition `p` of a scan with `n` partitions reads the body partitions
/// `p, p + n, ...` one after the other, with at most one decoded batch in
/// memory. All scan partitions can read at the same time.
fn replay_memory(max_spilled_batch_sizes: &[usize], scan_partitions: &[usize]) -> usize {
    scan_partitions
        .iter()
        .map(|&n| {
            (0..n)
                .map(|p| {
                    max_spilled_batch_sizes
                        .iter()
                        .skip(p)
                        .step_by(n)
                        .max()
                        .copied()
                        .unwrap_or(0)
                })
                .sum::<usize>()
        })
        .sum()
}

/// Grow `reservation` to the memory the scans need to replay `partitions`.
/// If the pool cannot grant it, move in-memory batches to spill files until
/// it can.
///
/// A move can also raise the memory that the replay needs, because a scan
/// reserves memory for the largest batch that it reads from disk. Each step
/// makes the move that gains the most memory, and a batch that is larger than
/// the batches on disk is written in pieces. If no move gains memory, the
/// allocation error is returned.
fn reserve_replay_memory(
    partitions: &mut [BufferedPartition],
    scan_partitions: &[usize],
    spill_manager: &SpillManager,
    reservation: &mut MemoryReservation,
) -> Result<()> {
    loop {
        let sizes: Vec<_> = partitions
            .iter()
            .map(|p| p.max_spilled_batch_size)
            .collect();
        let required = replay_memory(&sizes, scan_partitions);
        let Err(e) = reservation.try_resize(required) else {
            return Ok(());
        };
        // `required` is not zero, so at least one partition has a spill file.
        let largest = sizes.iter().copied().max().unwrap_or(0).max(1);
        let plan = partitions
            .iter()
            .enumerate()
            .filter_map(|(i, partition)| {
                let piece_size = match sizes[i] {
                    0 => largest,
                    size => size,
                };
                let added_replay_memory = |size| {
                    let mut sizes = sizes.clone();
                    sizes[i] = size;
                    replay_memory(&sizes, scan_partitions).saturating_sub(required)
                };
                let plan =
                    partition.plan_spill(required, piece_size, added_replay_memory)?;
                Some((i, plan))
            })
            .max_by_key(|(_, plan)| plan.gain);
        let Some((i, plan)) = plan else {
            return Err(e);
        };
        partitions[i].spill(&plan, spill_manager)?;
    }
}

/// State shared by one [`MaterializedCteExec`] and all its
/// [`MaterializedCteScanExec`]s.
pub struct MaterializedCteBuffer {
    id: u64,
    name: String,
    /// The body to run. [`MaterializedCteExec`] updates it every time it is
    /// rebuilt (for example by a physical optimizer rule), so it is the body of
    /// the final plan. A scan can run the body before the owning
    /// `MaterializedCteExec` executes, for example from a scalar subquery.
    body: Mutex<Option<Arc<dyn ExecutionPlan>>>,
    output: Mutex<Arc<OnceAsync<MaterializedOutput>>>,
    /// The partition count of every scan bound to this buffer.
    scan_partitions: Mutex<Vec<usize>>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for MaterializedCteBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MaterializedCteBuffer")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl MaterializedCteBuffer {
    pub fn new(id: u64, name: impl Into<String>) -> Self {
        Self {
            id,
            name: name.into(),
            body: Mutex::new(None),
            output: Mutex::new(Arc::default()),
            scan_partitions: Mutex::new(vec![]),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// The id that binds scans to this buffer.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The name of the CTE.
    pub fn name(&self) -> &str {
        &self.name
    }

    fn set_body(&self, body: Arc<dyn ExecutionPlan>) {
        *self.body.lock() = Some(body);
    }

    fn body(&self) -> Option<Arc<dyn ExecutionPlan>> {
        self.body.lock().clone()
    }

    fn reset(&self) {
        *self.output.lock() = Arc::default();
    }

    /// Return a future that resolves once the body has been fully buffered.
    /// The body runs at most once, whichever consumer asks first.
    fn materialize(
        self: &Arc<Self>,
        context: Arc<TaskContext>,
    ) -> Result<OnceFut<MaterializedOutput>> {
        let Some(body) = self.body.lock().clone() else {
            return internal_err!("MaterializedCte {} has no body", self.name);
        };
        let once = Arc::clone(&self.output.lock());
        let name = self.name.clone();
        let scan_partitions = self.scan_partitions.lock().clone();
        let metrics = self.metrics.clone();
        once.try_once(move || {
            Ok(buffer_body(name, body, scan_partitions, context, metrics))
        })
    }
}

async fn buffer_body(
    name: String,
    body: Arc<dyn ExecutionPlan>,
    scan_partitions: Vec<usize>,
    context: Arc<TaskContext>,
    metrics: ExecutionPlanMetricsSet,
) -> Result<MaterializedOutput> {
    let spill_manager = SpillManager::new(
        context.runtime_env(),
        SpillMetrics::new(&metrics, 0),
        body.schema(),
    )
    .with_compression_type(context.session_config().spill_compression());
    let buffered_rows = MetricBuilder::new(&metrics).global_counter("buffered_rows");

    let mut join_set = JoinSet::new();
    for partition in 0..body.output_partitioning().partition_count() {
        let stream = body.execute(partition, Arc::clone(&context))?;
        let reservation =
            MemoryConsumer::new(format!("MaterializedCte[{name}][{partition}]"))
                .with_can_spill(true)
                .register(context.memory_pool());
        let spill_manager = spill_manager.clone();
        let buffered_rows = buffered_rows.clone();
        join_set.spawn(async move {
            let result =
                buffer_partition(stream, reservation, &spill_manager, &buffered_rows)
                    .await;
            (partition, result)
        });
    }

    let mut partitions = Vec::with_capacity(join_set.len());
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok((partition, result)) => partitions.push((partition, result?)),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => return internal_err!("MaterializedCte task failed: {e}"),
        }
    }
    partitions.sort_by_key(|(partition, _)| *partition);
    let mut partitions: Vec<_> = partitions.into_iter().map(|(_, p)| p).collect();

    let mut replay_reservation =
        MemoryConsumer::new(format!("MaterializedCte[{name}] replay"))
            .register(context.memory_pool());
    reserve_replay_memory(
        &mut partitions,
        &scan_partitions,
        &spill_manager,
        &mut replay_reservation,
    )?;
    Ok(MaterializedOutput {
        partitions,
        spill_manager,
        _replay_reservation: replay_reservation,
    })
}

async fn buffer_partition(
    mut stream: SendableRecordBatchStream,
    reservation: MemoryReservation,
    spill_manager: &SpillManager,
    buffered_rows: &crate::metrics::Count,
) -> Result<BufferedPartition> {
    let mut batches = vec![];
    let mut spill = None;
    let mut max_spilled_batch_size = 0;
    while let Some(batch) = stream.next().await.transpose()? {
        buffered_rows.add(batch.num_rows());
        // Once a partition spills, every later batch goes to the same file,
        // so replay keeps the order of the partition.
        if spill.is_none() && reservation.try_grow(batch.get_array_memory_size()).is_ok()
        {
            batches.push(batch);
            continue;
        }
        if spill.is_none() {
            spill = Some(spill_manager.create_in_progress_file("MaterializedCte")?);
        }
        if let Some(file) = spill.as_mut() {
            let size = file.append_batch(&batch)?;
            max_spilled_batch_size = max_spilled_batch_size.max(size);
        }
    }
    let spill_file = match spill {
        Some(mut file) => file.finish()?,
        None => None,
    };
    Ok(BufferedPartition {
        batches,
        spill_files: spill_file.into_iter().collect(),
        max_spilled_batch_size,
        reservation,
    })
}

/// Stream the buffered partitions `partition, partition + n, ...` of `output`,
/// where `n` is the number of output partitions of the scan.
fn replay(
    output: Arc<MaterializedOutput>,
    partition: usize,
    output_partitions: usize,
) -> Result<ReplayStream> {
    let mut streams = vec![];
    for buffered in output
        .partitions
        .iter()
        .skip(partition)
        .step_by(output_partitions)
    {
        let schema = Arc::clone(output.spill_manager.schema());
        let batches = buffered.batches.clone();
        streams.push(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches.into_iter().map(Ok)),
        )) as SendableRecordBatchStream);
        // Read without read-ahead, so that the decoded batch fits in the
        // replay reservation.
        for file in &buffered.spill_files {
            streams.push(output.spill_manager.read_spill_as_stream_unbuffered(
                Arc::clone(file),
                Some(buffered.max_spilled_batch_size),
            )?);
        }
    }
    Ok(ReplayStream {
        stream: futures::stream::iter(streams).flatten().boxed(),
        _output: output,
    })
}

/// The replay of one scan partition.
///
/// Holds the [`MaterializedOutput`], and with it the memory reservations of
/// the buffered batches and of the spill reads, until the replay is dropped.
/// The scan can outlive its plan, for example when the plan is dropped after
/// `execute`, so the output must not be released earlier.
struct ReplayStream {
    stream: BoxStream<'static, Result<RecordBatch>>,
    _output: Arc<MaterializedOutput>,
}

impl Stream for ReplayStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.stream.poll_next_unpin(cx)
    }
}

/// Computes a CTE body once and runs the continuation, whose
/// [`MaterializedCteScanExec`]s read the buffered body output.
///
/// Children: `[body, continuation]`. The output is the output of the
/// continuation.
#[derive(Debug)]
pub struct MaterializedCteExec {
    body: Arc<dyn ExecutionPlan>,
    continuation: Arc<dyn ExecutionPlan>,
    buffer: Arc<MaterializedCteBuffer>,
    cache: Arc<PlanProperties>,
}

impl MaterializedCteExec {
    pub fn new(
        body: Arc<dyn ExecutionPlan>,
        continuation: Arc<dyn ExecutionPlan>,
        buffer: Arc<MaterializedCteBuffer>,
    ) -> Self {
        buffer.set_body(Arc::clone(&body));
        let cache = Arc::clone(continuation.properties());
        Self {
            body,
            continuation,
            buffer,
            cache,
        }
    }

    pub fn buffer(&self) -> &Arc<MaterializedCteBuffer> {
        &self.buffer
    }

    /// The plan of the CTE body.
    pub fn body(&self) -> &Arc<dyn ExecutionPlan> {
        &self.body
    }

    /// Make this node the owner of its buffer: the buffer runs the body of
    /// this node, for scans with the partition counts `scan_partitions`.
    ///
    /// [`MaterializedCteScanExec::bind`] adds the partition count of one scan
    /// to the buffer, and each new `MaterializedCteExec` sets the body. Call
    /// this function on the final plan when the planner made more than one
    /// plan with the same buffer.
    pub fn register(&self, scan_partitions: Vec<usize>) {
        self.buffer.set_body(Arc::clone(&self.body));
        *self.buffer.scan_partitions.lock() = scan_partitions;
    }
}

impl DisplayAs for MaterializedCteExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "MaterializedCteExec: name={}", self.buffer.name)
            }
            DisplayFormatType::TreeRender => write!(f, "name={}", self.buffer.name),
        }
    }
}

impl ExecutionPlan for MaterializedCteExec {
    fn name(&self) -> &'static str {
        "MaterializedCteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.body, &self.continuation]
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
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 2 {
            return internal_err!("MaterializedCteExec takes 2 children");
        }
        let continuation = children.pop().unwrap();
        let body = children.pop().unwrap();
        Ok(Arc::new(Self::new(
            body,
            continuation,
            Arc::clone(&self.buffer),
        )))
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

    /// Clears the shared buffer in place and returns `self`.
    ///
    /// This is an exception to the `reset_state` contract, which expects a
    /// new node and leaves the old node unchanged. `RecursiveQueryExec` resets
    /// the recursive term before each iteration, and a `MATERIALIZED` CTE in
    /// that term must be computed again. A new buffer would also need new
    /// scans, and a scan in a scalar subquery is not below this node, so this
    /// node cannot rebind it. `ScalarSubqueryExec::reset_state` does the same.
    ///
    /// Two overlapping runs of one plan share this buffer. Nothing in
    /// DataFusion does that today. See
    /// <https://github.com/apache/datafusion/issues/26229>.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        self.buffer.reset();
        Ok(self)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false, true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![true, false]
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // The body runs lazily, when the first scan polls it.
        self.buffer.set_body(Arc::clone(&self.body));
        self.continuation.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.buffer.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::Skip, ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[1]))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    /// The output is the output of the continuation, so parent filters go to
    /// the continuation only. The body is shared by every scan and must not
    /// be filtered for one consumer.
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        Ok(FilterDescription::new()
            .with_child(ChildFilterDescription::all_unsupported(&parent_filters))
            .with_child(ChildFilterDescription::from_child(
                &parent_filters,
                &self.continuation,
            )?))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // The body always reports `No`, so a filter is handled when the
        // continuation handles it.
        Ok(FilterPushdownPropagation::if_any(child_pushdown_result))
    }
}

/// The statistics of a CTE body, copied to its scans.
#[derive(Debug, Clone)]
struct BodyStatistics {
    /// The statistics of all partitions.
    total: Arc<Statistics>,
    /// The statistics of each partition, or empty when they are not known.
    partitions: Arc<[Arc<Statistics>]>,
}

/// Reads the buffered output of a [`MaterializedCteExec`] body.
///
/// Partition `p` of a scan with `n` partitions replays the body partitions
/// `p, p + n, ...` one after the other, and keeps the row order of each.
///
/// The scan is a leaf, so it cannot ask the body for its properties. The
/// planner copies them to the scan:
///
/// - [`Self::with_body_statistics`] sets the statistics.
/// - [`Self::with_body_properties`] sets the output ordering and the hash
///   partitioning. These are a promise about the body of the final plan, and
///   a wrong promise gives wrong results. The planner optimizes the body
///   before it calls this, and does not change the body after.
#[derive(Debug)]
pub struct MaterializedCteScanExec {
    id: u64,
    name: String,
    schema: SchemaRef,
    /// The partition count of a scan that does not mirror the body.
    partitions: usize,
    /// True when the scan has the partition count, the output ordering and
    /// the hash partitioning of the body. See [`Self::with_body_properties`].
    mirrors_body: bool,
    /// The statistics of the body.
    ///
    /// These are valid only because the scan always returns every row of
    /// the body. If an operator that changes the rows (for example a limit
    /// or a filter) is ever pushed down into this scan, these statistics
    /// must be updated to match.
    statistics: Option<BodyStatistics>,
    /// The indexes of the columns of the body that this scan outputs. `None`
    /// means all the columns.
    projection: Option<Vec<usize>>,
    buffer: Option<Arc<MaterializedCteBuffer>>,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
}

impl MaterializedCteScanExec {
    /// Create a scan that is not yet bound to a buffer. See [`Self::bind`].
    ///
    /// The scan outputs all the columns of the body, which must have the
    /// schema `schema`. See [`Self::with_body_projection`].
    pub fn new(
        id: u64,
        name: impl Into<String>,
        schema: SchemaRef,
        partitions: usize,
    ) -> Self {
        let partitions = partitions.max(1);
        let cache = Self::compute_properties(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
        );
        Self {
            id,
            name: name.into(),
            schema,
            partitions,
            mirrors_body: false,
            statistics: None,
            projection: None,
            buffer: None,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::new(cache),
        }
    }

    /// Make this scan output only the columns `projection` of the body, in
    /// this order.
    ///
    /// The schema given to [`Self::new`] must then be the schema of these
    /// columns, not the schema of the body. Returns an error if `projection`
    /// does not have one index for each column of that schema.
    ///
    /// Call this before [`Self::with_body_statistics`] and
    /// [`Self::with_body_properties`]. Both compute their result for the
    /// projection that the scan has when they run.
    pub fn with_body_projection(mut self, projection: Vec<usize>) -> Result<Self> {
        let len = self.schema.fields().len();
        if projection.len() != len {
            return internal_err!(
                "The scan of the materialized CTE {} has {len} columns, but its projection has {} indexes",
                self.name,
                projection.len()
            );
        }
        self.projection = Some(projection);
        Ok(self)
    }

    /// The indexes of the columns of the body that this scan outputs. `None`
    /// means all the columns.
    pub fn projection(&self) -> Option<&[usize]> {
        self.projection.as_deref()
    }

    /// Check that this scan can read a body with the schema `body`: the
    /// columns that it reads must exist and have the names and types of its
    /// schema.
    pub fn check_body_schema(&self, body: &Schema) -> Result<()> {
        let indices: Vec<usize> = match &self.projection {
            Some(projection) => projection.clone(),
            None => (0..body.fields().len()).collect(),
        };
        let matches = indices.len() == self.schema.fields().len()
            && indices
                .iter()
                .zip(self.schema.fields())
                .all(|(index, field)| {
                    body.fields().get(*index).is_some_and(|b| {
                        b.name() == field.name() && b.data_type() == field.data_type()
                    })
                });
        if !matches {
            return internal_err!(
                "MaterializedCteScanExec {} reads the columns {indices:?} as {}, but the CTE has the schema {body}",
                self.name,
                self.schema
            );
        }
        Ok(())
    }

    fn compute_properties(
        eq_properties: EquivalenceProperties,
        partitioning: Partitioning,
    ) -> PlanProperties {
        PlanProperties::new(
            eq_properties,
            partitioning,
            EmissionType::Final,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative)
    }

    /// Bind this scan to the buffer of its [`MaterializedCteExec`].
    ///
    /// The new scan does not have the statistics or the properties of the
    /// body.
    pub fn bind(&self, buffer: Arc<MaterializedCteBuffer>) -> Self {
        let scan = Self::new(
            self.id,
            self.name.clone(),
            Arc::clone(&self.schema),
            self.partitions,
        );
        buffer.scan_partitions.lock().push(scan.partitions);
        Self {
            projection: self.projection.clone(),
            buffer: Some(buffer),
            ..scan
        }
    }

    /// Copy this scan, with the statistics of all partitions of the CTE
    /// body (`statistics`) and the statistics of each partition of the body
    /// (`partition_statistics`, empty when they are not known).
    ///
    /// The scan returns every row of the body, so the statistics stay
    /// correct when the body is rewritten to a plan that gives the same rows
    /// in the same partitions.
    pub fn with_body_statistics(
        &self,
        statistics: Arc<Statistics>,
        partition_statistics: Vec<Arc<Statistics>>,
    ) -> Self {
        Self {
            id: self.id,
            name: self.name.clone(),
            schema: Arc::clone(&self.schema),
            partitions: self.partitions,
            mirrors_body: self.mirrors_body,
            statistics: Some(BodyStatistics {
                total: Arc::new(self.project_statistics(statistics)),
                partitions: partition_statistics
                    .into_iter()
                    .map(|statistics| Arc::new(self.project_statistics(statistics)))
                    .collect(),
            }),
            projection: self.projection.clone(),
            buffer: self.buffer.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::clone(&self.cache),
        }
    }

    /// The statistics of the columns that this scan reads, from the
    /// statistics of the body. `Statistics::project` keeps the byte size of
    /// the body, so the byte size is computed again for the projected columns.
    fn project_statistics(&self, statistics: Arc<Statistics>) -> Statistics {
        let statistics = Arc::unwrap_or_clone(statistics);
        if self.projection.is_none() {
            return statistics;
        }
        let mut statistics = statistics.project(self.projection.as_ref());
        statistics.calculate_total_byte_size(&self.schema);
        statistics
    }

    /// The names of the columns that this scan outputs, if it has a
    /// projection.
    fn projected_names(&self) -> Option<String> {
        self.projection.as_ref()?;
        let names: Vec<&str> = self
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        Some(names.join(", "))
    }

    /// Give the scan the partition count of `body`, its hash partitioning and
    /// its equivalence properties (orderings, equivalences and constants).
    /// Partition `p` of the scan then replays partition `p` of the body.
    ///
    /// When the scan has a projection, the properties are moved to the
    /// projected columns. A hash partitioning on a column that the scan does
    /// not read is dropped.
    ///
    /// Returns `None` when the scan has no output ordering and no hash
    /// partitioning, or when [`Self::check_body_schema`] fails for `body`.
    ///
    /// The caller must make sure that the body of the plan that is executed
    /// is `body`, or has the same properties. Otherwise the scan returns an
    /// internal error when it executes.
    pub fn with_body_properties(&self, body: &dyn ExecutionPlan) -> Option<Self> {
        let mapping = self.body_mapping(&body.schema())?;
        let body_eq = body.equivalence_properties();
        let eq_properties = body_eq.project(&mapping, Arc::clone(&self.schema));
        let ordering = eq_properties.output_ordering();
        let partitioning = match body.output_partitioning().project(&mapping, body_eq) {
            Partitioning::Hash(exprs, n)
                if exprs
                    .iter()
                    .all(|e| e.downcast_ref::<UnKnownColumn>().is_none()) =>
            {
                Some(Partitioning::Hash(exprs, n))
            }
            _ => None,
        };
        if ordering.is_none() && partitioning.is_none() {
            return None;
        }
        let partitions = body.output_partitioning().partition_count();
        let cache = Self::compute_properties(
            eq_properties,
            partitioning.unwrap_or(Partitioning::UnknownPartitioning(partitions)),
        );
        Some(Self {
            id: self.id,
            name: self.name.clone(),
            schema: Arc::clone(&self.schema),
            partitions: self.partitions,
            mirrors_body: true,
            statistics: self.statistics.clone(),
            projection: self.projection.clone(),
            buffer: self.buffer.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::new(cache),
        })
    }

    /// The mapping from the columns of a body with the schema `body` to the
    /// columns of this scan, or `None` if this scan cannot read that body.
    fn body_mapping(&self, body: &SchemaRef) -> Option<ProjectionMapping> {
        self.check_body_schema(body).ok()?;
        let indices: Vec<usize> = match &self.projection {
            Some(projection) => projection.clone(),
            None => (0..body.fields().len()).collect(),
        };
        ProjectionMapping::from_indices(&indices, body).ok()
    }

    /// Check that `body` has the properties that this scan copied from the
    /// body in [`Self::with_body_properties`].
    ///
    /// The planner does not change the body after the copy, but a rewrite of
    /// the plan after planning (for example in a distributed engine) could,
    /// and a scan that reports properties that its rows do not have gives
    /// wrong results.
    fn check_body_properties(&self, body: &dyn ExecutionPlan) -> Result<()> {
        let Some(mapping) = self.body_mapping(&body.schema()) else {
            return internal_err!(
                "MaterializedCteScanExec {} cannot read the columns of the CTE body",
                self.name
            );
        };
        let claimed = &self.cache.eq_properties;
        let body_eq = body.equivalence_properties();
        // The properties of the body, moved to the columns of this scan.
        let actual = body_eq.project(&mapping, Arc::clone(&self.schema));
        let same_partitioning = match &self.cache.partitioning {
            hash @ Partitioning::Hash(_, _) => {
                &body.output_partitioning().project(&mapping, body_eq) == hash
            }
            _ => true,
        };
        let mut satisfied = same_partitioning
            && claimed
                .constraints()
                .iter()
                .all(|c| actual.constraints().contains(c))
            && claimed.eq_group().iter().all(|class| {
                let mut exprs = class.iter();
                exprs.next().is_none_or(|first| {
                    exprs.all(|expr| actual.eq_group().exprs_equal(first, expr))
                })
            })
            && claimed.constants().iter().all(|constant| {
                match (
                    &constant.across_partitions,
                    actual.is_expr_constant(&constant.expr),
                ) {
                    (_, None) => false,
                    (AcrossPartitions::Heterogeneous, Some(_)) => true,
                    (
                        AcrossPartitions::Uniform(None),
                        Some(AcrossPartitions::Uniform(_)),
                    ) => true,
                    (AcrossPartitions::Uniform(claimed), Some(actual)) => {
                        actual == AcrossPartitions::Uniform(claimed.clone())
                    }
                }
            });
        for ordering in claimed.oeq_class().iter() {
            if !satisfied {
                break;
            }
            satisfied = actual.ordering_satisfy(ordering.clone())?;
        }
        if !satisfied {
            return internal_err!(
                "MaterializedCteScanExec {} reports properties that the CTE body does not have",
                self.name
            );
        }
        Ok(())
    }

    /// The partition count of this scan.
    fn partition_count(&self) -> usize {
        self.cache.partitioning.partition_count()
    }

    /// The id of the [`MaterializedCteBuffer`] this scan reads.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Whether [`Self::bind`] has been called on this scan.
    pub fn is_bound(&self) -> bool {
        self.buffer.is_some()
    }
}

impl DisplayAs for MaterializedCteScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "MaterializedCteScanExec: name={}", self.name)?;
                if let Some(names) = self.projected_names() {
                    write!(f, ", projection=[{names}]")?;
                }
                if self.mirrors_body {
                    if let Partitioning::Hash(_, _) = &self.cache.partitioning {
                        write!(f, ", partitioning={}", self.cache.partitioning)?;
                    }
                    if let Some(ordering) = self.cache.output_ordering() {
                        write!(f, ", output_ordering=[{ordering}]")?;
                    }
                }
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "name={}", self.name)?;
                if let Some(names) = self.projected_names() {
                    writeln!(f, "projection=[{names}]")?;
                }
            }
        }
        Ok(())
    }
}

impl ExecutionPlan for MaterializedCteScanExec {
    fn name(&self) -> &'static str {
        "MaterializedCteScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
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

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(buffer) = &self.buffer else {
            return internal_err!(
                "MaterializedCteScanExec {} is not bound to its CTE",
                self.name
            );
        };
        if self.mirrors_body
            && let Some(body) = buffer.body()
        {
            self.check_body_properties(body.as_ref())?;
        }
        let mut output = buffer.materialize(context)?;
        let output_partitions = self.partition_count();
        let mirrors_body = self.mirrors_body;
        let name = self.name.clone();
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let projection = self.projection.clone();
        let stream = futures::stream::once(async move {
            let output = std::future::poll_fn(|cx| output.get_shared(cx)).await?;
            // The ordering and the hash partitioning of the scan are only
            // correct when one scan partition replays one body partition.
            if mirrors_body && output.partitions.len() != output_partitions {
                return internal_err!(
                    "MaterializedCteScanExec {name} has {output_partitions} partitions, but the CTE body has {}",
                    output.partitions.len()
                );
            }
            replay(output, partition, output_partitions)
        })
        .try_flatten()
        .map(move |batch| match (batch, &projection) {
            // The buffered batches are shared, so only the scan drops the
            // columns that it does not output. The row count is kept when
            // no column is left.
            (Ok(batch), Some(projection)) => Ok(batch.project(projection)?),
            (batch, _) => batch,
        })
        .inspect_ok(move |batch| baseline.record_output(batch.num_rows()));
        // The replay of in-memory batches never returns `Pending`, so it must
        // consume the Tokio budget explicitly.
        Ok(Box::pin(cooperative(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            Box::pin(stream),
        ))))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// Returns the statistics that the planner copied from the CTE body.
    /// See [`Self::with_body_statistics`].
    ///
    /// Partition `p` of a scan with `n` partitions replays the body
    /// partitions `p, p + n, ...`, so its statistics are those of these body
    /// partitions, merged.
    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let unknown = || Ok(Arc::new(Statistics::new_unknown(&self.schema)));
        let Some(statistics) = &self.statistics else {
            return unknown();
        };
        let output_partitions = self.partition_count();
        let partition = match args.partition() {
            None => return Ok(Arc::clone(&statistics.total)),
            Some(_) if output_partitions == 1 => {
                return Ok(Arc::clone(&statistics.total));
            }
            Some(partition) => partition,
        };
        let replayed = statistics
            .partitions
            .iter()
            .skip(partition)
            .step_by(output_partitions)
            .map(|statistics| statistics.as_ref())
            .collect::<Vec<_>>();
        match replayed.as_slice() {
            [] => unknown(),
            [one] => Ok(Arc::new((*one).clone())),
            many => Ok(Arc::new(Statistics::try_merge_iter(
                many.iter().copied(),
                &self.schema,
            )?)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::collect;
    use crate::empty::EmptyExec;
    use crate::filter::FilterExec;
    use crate::filter_pushdown::PushedDown;
    use crate::projection::ProjectionExec;
    use crate::repartition::RepartitionExec;
    use crate::sorts::sort::SortExec;
    use crate::statistics::StatisticsContext;
    use crate::test::TestMemoryExec;
    use arrow::array::{Array, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::stats::Precision;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_physical_expr::expressions::{col, lit};
    use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};

    fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]))
    }

    /// A body with `partitions` partitions that each hold the values 3, 1, 2.
    fn unsorted_body(partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = int_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
        )?;
        let body: Arc<dyn ExecutionPlan> =
            TestMemoryExec::try_new_exec(&vec![vec![batch]; partitions], schema, None)?;
        Ok(body)
    }

    fn sorted(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(col("a", &input.schema())?)])
                .unwrap();
        Ok(Arc::new(
            SortExec::new(ordering, input).with_preserve_partitioning(true),
        ))
    }

    fn hash_partitioned(
        input: Arc<dyn ExecutionPlan>,
        partitions: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let partitioning =
            Partitioning::Hash(vec![col("a", &input.schema())?], partitions);
        Ok(Arc::new(RepartitionExec::try_new(input, partitioning)?))
    }

    /// A scan of a new CTE with the body `body`, with 4 partitions.
    fn bound_scan(
        body: Arc<dyn ExecutionPlan>,
    ) -> (MaterializedCteExec, MaterializedCteScanExec) {
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let schema = body.schema();
        let exec = MaterializedCteExec::new(
            body,
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Arc::clone(&buffer),
        );
        let scan = MaterializedCteScanExec::new(0, "c", schema, 4).bind(buffer);
        (exec, scan)
    }

    #[test]
    fn scan_reports_body_statistics() -> Result<()> {
        let body = unsorted_body(2)?;
        let context = StatisticsContext::new();
        let body_statistics = context.compute(body.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(body_statistics.num_rows, Precision::Exact(6));

        let (_exec, scan) = bound_scan(body);
        let statistics = context.compute(&scan, &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Absent);

        let scan = scan.with_body_statistics(body_statistics, vec![]);
        let statistics = context.compute(&scan, &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Exact(6));
        // Without the statistics of each body partition, the statistics of
        // one scan partition are not known.
        let args = StatisticsArgs::new().with_partition(Some(0));
        let statistics = context.compute(&scan, &args)?;
        assert_eq!(statistics.num_rows, Precision::Absent);
        Ok(())
    }

    /// The number of rows of each partition of `scan`.
    fn partition_rows(scan: &MaterializedCteScanExec) -> Result<Vec<Precision<usize>>> {
        let context = StatisticsContext::new();
        (0..scan.partition_count())
            .map(|partition| {
                let args = StatisticsArgs::new().with_partition(Some(partition));
                Ok(context.compute(scan, &args)?.num_rows)
            })
            .collect()
    }

    #[test]
    fn scan_reports_body_partition_statistics() -> Result<()> {
        // A body with 3 partitions of 3 rows.
        let schema = int_schema();
        let rows = |rows| {
            Arc::new(
                Statistics::new_unknown(&schema).with_num_rows(Precision::Exact(rows)),
            )
        };
        let statistics = rows(9);
        let partition_statistics = vec![rows(3); 3];
        let scan = |partitions: usize| {
            let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
            MaterializedCteScanExec::new(0, "c", Arc::clone(&schema), partitions)
                .bind(buffer)
                .with_body_statistics(
                    Arc::clone(&statistics),
                    partition_statistics.clone(),
                )
        };
        let exact = Precision::Exact;
        // One scan partition for each body partition.
        assert_eq!(partition_rows(&scan(3))?, vec![exact(3); 3]);
        // Scan partition 0 replays the body partitions 0 and 2.
        assert_eq!(partition_rows(&scan(2))?, vec![exact(6), exact(3)]);
        // One scan partition replays all body partitions.
        assert_eq!(partition_rows(&scan(1))?, vec![exact(9)]);
        // Scan partition 3 replays no body partition.
        assert_eq!(
            partition_rows(&scan(4))?,
            vec![exact(3), exact(3), exact(3), Precision::Absent]
        );
        Ok(())
    }

    #[test]
    fn scan_reports_body_column_statistics() -> Result<()> {
        use crate::test::exec::StatisticsExec;
        use datafusion_common::{ColumnStatistics, ScalarValue};

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, false),
        ]);
        let column = |min: i32, max: i32, nulls: usize, distinct: usize| {
            ColumnStatistics::new_unknown()
                .with_min_value(Precision::Exact(ScalarValue::Int32(Some(min))))
                .with_max_value(Precision::Exact(ScalarValue::Int32(Some(max))))
                .with_null_count(Precision::Exact(nulls))
                .with_distinct_count(Precision::Inexact(distinct))
                .with_byte_size(Precision::Exact(400))
        };
        let body_statistics = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Exact(800),
            column_statistics: vec![column(1, 50, 7, 40), column(-3, 3, 0, 7)],
        };
        let body = StatisticsExec::new(body_statistics.clone(), schema.clone());
        let context = StatisticsContext::new();
        let computed = context.compute(&body, &StatisticsArgs::new())?;
        assert_eq!(*computed, body_statistics);

        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let scan = MaterializedCteScanExec::new(0, "c", Arc::new(schema.clone()), 1)
            .bind(buffer)
            .with_body_statistics(computed, vec![]);
        // Every column keeps its min, max, null count, distinct count and
        // byte size, in the order of the scan schema.
        let statistics = context.compute(&scan, &StatisticsArgs::new())?;
        assert_eq!(*statistics, body_statistics);
        // A scan with one partition reads all rows of the body in that
        // partition, so the statistics of partition 0 are the same.
        let args = StatisticsArgs::new().with_partition(Some(0));
        let statistics = context.compute(&scan, &args)?;
        assert_eq!(*statistics, body_statistics);

        // A scan with a projection reports the statistics of its columns.
        let projected_schema = Arc::new(schema.project(&[1])?);
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let scan = MaterializedCteScanExec::new(0, "c", projected_schema, 1)
            .with_body_projection(vec![1])?
            .bind(buffer)
            .with_body_statistics(
                Arc::new(body_statistics.clone()),
                vec![Arc::new(body_statistics.clone())],
            );
        // The scan reads 1 of the 2 Int32 columns of the 100 rows, in total
        // and in its only partition.
        for args in [
            StatisticsArgs::new(),
            StatisticsArgs::new().with_partition(Some(0)),
        ] {
            let statistics = context.compute(&scan, &args)?;
            assert_eq!(statistics.total_byte_size, Precision::Exact(400));
            assert_eq!(statistics.num_rows, Precision::Exact(100));
            assert_eq!(
                statistics.column_statistics,
                vec![body_statistics.column_statistics[1].clone()]
            );
        }
        Ok(())
    }

    #[test]
    fn scan_mirrors_body_ordering_and_partitioning() -> Result<()> {
        // No ordering and no hash partitioning: nothing to mirror.
        let (_exec, scan) = bound_scan(unsorted_body(2)?);
        assert!(
            scan.with_body_properties(unsorted_body(2)?.as_ref())
                .is_none()
        );
        assert!(scan.properties().output_ordering().is_none());
        assert_eq!(scan.partition_count(), 4);

        // Ordering.
        let body = sorted(unsorted_body(2)?)?;
        let mirror = scan.with_body_properties(body.as_ref()).unwrap();
        assert_eq!(
            mirror.properties().output_ordering(),
            body.output_ordering()
        );
        assert_eq!(mirror.partition_count(), 2);
        assert!(mirror.is_bound());

        // Hash partitioning.
        let body = hash_partitioned(unsorted_body(2)?, 3)?;
        let mirror = scan.with_body_properties(body.as_ref()).unwrap();
        assert_eq!(
            &mirror.properties().partitioning,
            body.output_partitioning()
        );
        assert!(mirror.properties().output_ordering().is_none());

        // `bind` removes the properties of the body.
        let (_exec, rebound) = bound_scan(body);
        let rebound = mirror.bind(Arc::clone(rebound.buffer.as_ref().unwrap()));
        assert_eq!(rebound.partition_count(), 4);
        assert!(matches!(
            &rebound.properties().partitioning,
            Partitioning::UnknownPartitioning(4)
        ));
        Ok(())
    }

    /// A scan with the properties of the body replays one body partition per
    /// partition, in order.
    #[tokio::test]
    async fn mirror_scan_replays_each_body_partition() -> Result<()> {
        let body = sorted(unsorted_body(2)?)?;
        let (_exec, scan) = bound_scan(Arc::clone(&body));
        let scan = scan.with_body_properties(body.as_ref()).unwrap();
        let context = Arc::new(TaskContext::default());
        for partition in 0..2 {
            let batches = collect(scan.execute(partition, Arc::clone(&context))?).await?;
            let values: Vec<i32> = batches
                .iter()
                .flat_map(|b| {
                    let array = b.column(0).as_any().downcast_ref::<Int32Array>();
                    array.unwrap().values().to_vec()
                })
                .collect();
            assert_eq!(values, vec![1, 2, 3]);
        }
        Ok(())
    }

    /// If the body changes after the scan got its properties, and the planner
    /// did not check the scan, the scan fails. It must not interleave body
    /// partitions and report them as sorted.
    #[tokio::test]
    async fn mirror_scan_rejects_other_body_partition_count() -> Result<()> {
        let body = sorted(unsorted_body(2)?)?;
        let (exec, scan) = bound_scan(Arc::clone(&body));
        let scan = scan.with_body_properties(body.as_ref()).unwrap();
        let _exec = MaterializedCteExec::new(
            sorted(unsorted_body(3)?)?,
            Arc::new(EmptyExec::new(int_schema())),
            Arc::clone(exec.buffer()),
        );
        let context = Arc::new(TaskContext::default());
        let error = collect(scan.execute(0, context)?).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("has 2 partitions, but the CTE body has 3"),
            "{error}"
        );
        Ok(())
    }

    /// Execute partition 0 of a scan with the properties of `body`, after the
    /// body of its CTE is replaced with `final_body`, and return the error.
    async fn mirror_scan_error(
        body: Arc<dyn ExecutionPlan>,
        final_body: Arc<dyn ExecutionPlan>,
    ) -> Result<String> {
        let (exec, scan) = bound_scan(Arc::clone(&body));
        let scan = scan.with_body_properties(body.as_ref()).unwrap();
        let _exec = MaterializedCteExec::new(
            final_body,
            Arc::new(EmptyExec::new(body.schema())),
            Arc::clone(exec.buffer()),
        );
        let context = Arc::new(TaskContext::default());
        let result = match scan.execute(0, context) {
            Ok(stream) => collect(stream).await,
            Err(e) => Err(e),
        };
        Ok(result.unwrap_err().to_string())
    }

    #[tokio::test]
    async fn mirror_scan_rejects_unsorted_body() -> Result<()> {
        let error =
            mirror_scan_error(sorted(unsorted_body(2)?)?, unsorted_body(2)?).await?;
        assert!(
            error.contains("reports properties that the CTE body does not have"),
            "{error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn mirror_scan_rejects_other_hash_keys() -> Result<()> {
        let body = hash_partitioned(unsorted_body(1)?, 2)?;
        let schema = body.schema();
        let a_plus_one = Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
            col("a", &schema)?,
            datafusion_expr::Operator::Plus,
            lit(1i32),
        )) as Arc<dyn PhysicalExpr>;
        let final_body = Arc::new(RepartitionExec::try_new(
            unsorted_body(1)?,
            Partitioning::Hash(vec![a_plus_one], 2),
        )?);
        let error = mirror_scan_error(body, final_body).await?;
        assert!(
            error.contains("reports properties that the CTE body does not have"),
            "{error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn mirror_scan_rejects_body_without_constant() -> Result<()> {
        let only_ones =
            |input: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
                let predicate =
                    Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
                        col("a", &input.schema())?,
                        datafusion_expr::Operator::Eq,
                        lit(1i32),
                    ));
                Ok(Arc::new(FilterExec::try_new(predicate, input)?))
            };
        let body = only_ones(hash_partitioned(unsorted_body(1)?, 2)?)?;
        let final_body = hash_partitioned(unsorted_body(1)?, 2)?;
        let error = mirror_scan_error(body, final_body).await?;
        assert!(
            error.contains("reports properties that the CTE body does not have"),
            "{error}"
        );
        Ok(())
    }

    /// The scan reports the constants and the equivalences of the body, not
    /// only its first ordering.
    #[test]
    fn mirror_scan_reports_body_equivalences() -> Result<()> {
        let input = hash_partitioned(unsorted_body(1)?, 2)?;
        let predicate = Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
            col("a", &input.schema())?,
            datafusion_expr::Operator::Eq,
            lit(1i32),
        ));
        let body: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, input)?);
        let (_exec, scan) = bound_scan(Arc::clone(&body));
        let scan = scan.with_body_properties(body.as_ref()).unwrap();
        let a = col("a", &scan.schema())?;
        assert!(
            scan.properties()
                .eq_properties
                .is_expr_constant(&a)
                .is_some()
        );

        let a = col("a", &int_schema())?;
        let projection = ProjectionExec::try_new(
            vec![(Arc::clone(&a), "a".to_string()), (a, "b".to_string())],
            unsorted_body(2)?,
        )?;
        let body = sorted(Arc::new(projection))?;
        let (_exec, scan) = bound_scan(Arc::clone(&body));
        let scan = scan.with_body_properties(body.as_ref()).unwrap();
        let b = col("b", &scan.schema())?;
        assert!(
            scan.properties()
                .eq_properties
                .ordering_satisfy([PhysicalSortExpr::new_default(b)])?
        );
        Ok(())
    }

    #[test]
    fn parent_filters_go_to_the_continuation_only() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let body = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let continuation = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let exec = MaterializedCteExec::new(
            body,
            continuation,
            Arc::new(MaterializedCteBuffer::new(0, "c")),
        );
        let filter = Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
            col("a", &schema)?,
            datafusion_expr::Operator::Eq,
            lit(1i32),
        )) as Arc<dyn PhysicalExpr>;

        let description = exec.gather_filters_for_pushdown(
            FilterPushdownPhase::Pre,
            vec![filter],
            &ConfigOptions::default(),
        )?;
        let parent_filters = description.parent_filters();
        assert_eq!(parent_filters.len(), 2);
        assert!(matches!(parent_filters[0][0].discriminant, PushedDown::No));
        assert!(matches!(parent_filters[1][0].discriminant, PushedDown::Yes));
        Ok(())
    }

    /// A scan with a projection outputs the selected columns of the buffered
    /// batches. A scan that selects no column keeps the row count.
    #[tokio::test]
    async fn scan_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![100, 200, 300])),
            ],
        )?;
        let body =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let _exec = MaterializedCteExec::new(
            body,
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Arc::clone(&buffer),
        );
        let context = Arc::new(TaskContext::default());

        let all = MaterializedCteScanExec::new(0, "c", Arc::clone(&schema), 1);
        all.check_body_schema(&schema)?;
        assert_eq!(all.projection(), None);

        let ca_schema = Arc::new(schema.project(&[2, 0])?);
        let ca = MaterializedCteScanExec::new(0, "c", Arc::clone(&ca_schema), 1)
            .with_body_projection(vec![2, 0])?;
        ca.check_body_schema(&schema)?;
        assert_eq!(ca.projection(), Some([2, 0].as_slice()));
        // The projection selects other types or columns than the scan schema.
        assert!(all.check_body_schema(&ca_schema).is_err());
        let wrong = MaterializedCteScanExec::new(0, "c", Arc::clone(&ca_schema), 1)
            .with_body_projection(vec![2, 5])?;
        assert!(wrong.check_body_schema(&schema).is_err());
        // The projection must have one index for each column of the schema.
        let short = MaterializedCteScanExec::new(0, "c", Arc::clone(&ca_schema), 1)
            .with_body_projection(vec![2]);
        assert!(short.is_err());
        // The columns must also have the names of the scan schema.
        let renamed = Arc::new(Schema::new(vec![
            Field::new("x", ca_schema.field(0).data_type().clone(), true),
            ca_schema.field(1).as_ref().clone(),
        ]));
        let renamed = MaterializedCteScanExec::new(0, "c", renamed, 1)
            .with_body_projection(vec![2, 0])?;
        assert!(renamed.check_body_schema(&schema).is_err());
        assert_eq!(
            crate::displayable(&ca).one_line().to_string().trim(),
            "MaterializedCteScanExec: name=c, projection=[c, a]"
        );
        assert_eq!(
            crate::displayable(&ca).tree_render().to_string(),
            "┌───────────────────────────┐\n\
             │  MaterializedCteScanExec  │\n\
             │    --------------------   │\n\
             │          name: c          │\n\
             │     projection: [c, a]    │\n\
             └───────────────────────────┘\n"
        );

        let ca = ca.bind(Arc::clone(&buffer));
        let batches = collect(ca.execute(0, Arc::clone(&context))?).await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema(), ca_schema);
        let column = |i: usize| {
            let array = batches[0].column(i).as_any().downcast_ref::<Int32Array>();
            array.unwrap().values().to_vec()
        };
        assert_eq!(column(0), [100, 200, 300]);
        assert_eq!(column(1), [1, 2, 3]);

        let empty_schema = Arc::new(Schema::empty());
        let none = MaterializedCteScanExec::new(0, "c", empty_schema, 1)
            .with_body_projection(vec![])?;
        none.check_body_schema(&schema)?;
        assert_eq!(none.projection(), Some([].as_slice()));
        let none = none.bind(Arc::clone(&buffer));
        let batches = collect(none.execute(0, context)?).await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_columns(), 0);
        assert_eq!(batches[0].num_rows(), 3);
        Ok(())
    }

    /// The in-memory prefix takes all the memory that the pool can grant.
    /// Some of it is then moved to disk, so that the two scans have memory to
    /// decode the spill files, and both scans still return every row in order.
    #[tokio::test]
    async fn spill_replay_memory_is_reserved() -> Result<()> {
        let memory_limit = 20_000;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batches = (0..10)
            .map(|i| {
                let values = Int32Array::from_iter_values(i * 1000..(i + 1) * 1000);
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let body = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let exec = MaterializedCteExec::new(
            body,
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Arc::clone(&buffer),
        );
        let scan = MaterializedCteScanExec::new(0, "c", Arc::clone(&schema), 1);
        let scans = [
            scan.bind(Arc::clone(&buffer)),
            scan.bind(Arc::clone(&buffer)),
        ];

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        let mut once = buffer.materialize(Arc::clone(&context))?;
        let output = std::future::poll_fn(|cx| once.get_shared(cx)).await?;
        let partition = &output.partitions[0];
        assert!(
            partition.spill_files.len() > 1,
            "the prefix was not spilled"
        );
        assert!(partition.max_spilled_batch_size > 0);
        // The pool holds the in-memory prefix and one decoded batch per scan.
        let reserved =
            partition.reservation.size() + 2 * partition.max_spilled_batch_size;
        assert_eq!(context.memory_pool().reserved(), reserved);
        assert!(reserved <= memory_limit);

        // The replay streams keep the reservations after the plan is dropped.
        let mut streams = scans
            .iter()
            .map(|scan| scan.execute(0, Arc::clone(&context)))
            .collect::<Result<Vec<_>>>()?;
        drop((once, output, scans, exec, buffer));
        // Once every stream has returned a batch, only the streams hold the
        // buffered output.
        let mut firsts = vec![];
        for stream in &mut streams {
            firsts.push(stream.next().await.transpose()?.unwrap());
        }
        assert_eq!(context.memory_pool().reserved(), reserved);

        for (stream, first) in streams.into_iter().zip(firsts) {
            let mut batches = vec![first];
            batches.extend(collect(stream).await?);
            let values: Vec<i32> = batches
                .iter()
                .flat_map(|b| {
                    let array = b.column(0).as_any().downcast_ref::<Int32Array>();
                    array.unwrap().values().to_vec()
                })
                .collect();
            assert_eq!(values, (0..10_000).collect::<Vec<_>>());
        }
        assert_eq!(context.memory_pool().reserved(), 0);
        Ok(())
    }

    /// Scans with different projections, one of them reordered, read a
    /// multi-column body whose prefix is spilled. Each scan returns its
    /// columns, with its own schema, for every row in order.
    #[tokio::test]
    async fn spill_replay_with_scan_projections() -> Result<()> {
        let memory_limit = 60_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]));
        let rows = 10_000;
        let batches = (0..10)
            .map(|i| {
                let range = || i * 1000..(i + 1) * 1000;
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int32Array::from_iter_values(range())),
                        Arc::new(Int32Array::from_iter_values(range().map(|v| -v))),
                        Arc::new(Int32Array::from_iter_values(range().map(|v| 2 * v))),
                    ],
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let body = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let _exec = MaterializedCteExec::new(
            body,
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Arc::clone(&buffer),
        );
        let scan = |projection: Vec<usize>| {
            let projected = Arc::new(schema.project(&projection).unwrap());
            let scan = MaterializedCteScanExec::new(0, "c", Arc::clone(&projected), 1)
                .with_body_projection(projection)
                .unwrap();
            scan.check_body_schema(&schema).unwrap();
            (projected, scan.bind(Arc::clone(&buffer)))
        };
        let scans = [scan(vec![2, 0]), scan(vec![1]), scan(vec![0, 1, 2])];

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let mut once = buffer.materialize(Arc::clone(&context))?;
        let output = std::future::poll_fn(|cx| once.get_shared(cx)).await?;
        assert!(
            !output.partitions[0].spill_files.is_empty(),
            "the prefix was not spilled"
        );
        drop((once, output));

        let expected = |column: &str| -> Vec<i32> {
            match column {
                "a" => (0..rows).collect(),
                "b" => (0..rows).map(|v| -v).collect(),
                "c" => (0..rows).map(|v| 2 * v).collect(),
                _ => unreachable!(),
            }
        };
        for (projected, scan) in scans {
            let batches = collect(scan.execute(0, Arc::clone(&context))?).await?;
            assert!(batches.iter().all(|b| b.schema() == projected));
            let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(num_rows, rows as usize);
            for (i, field) in projected.fields().iter().enumerate() {
                let values: Vec<i32> = batches
                    .iter()
                    .flat_map(|b| {
                        let array = b.column(i).as_any().downcast_ref::<Int32Array>();
                        array.unwrap().values().to_vec()
                    })
                    .collect();
                assert_eq!(values, expected(field.name()), "column {}", field.name());
            }
        }
        Ok(())
    }

    /// The first batch is larger than the batches on disk. To move it to disk
    /// whole would raise the memory that each scan needs to decode a batch
    /// above the memory limit, so it is written in pieces.
    #[tokio::test]
    async fn spill_of_large_in_memory_batch_does_not_raise_replay_memory() -> Result<()> {
        let memory_limit = 17_500;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = |range: std::ops::Range<i32>| {
            let values = Int32Array::from_iter_values(range);
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])
        };
        let mut batches = vec![batch(0..4000)?];
        for i in 0..10 {
            batches.push(batch(4000 + i * 250..4000 + (i + 1) * 250)?);
        }
        let small_batch_size = batches[1].get_array_memory_size();
        let body = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "c"));
        let _exec = MaterializedCteExec::new(
            body,
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Arc::clone(&buffer),
        );
        let scan = MaterializedCteScanExec::new(0, "c", Arc::clone(&schema), 1);
        let scans = [
            scan.bind(Arc::clone(&buffer)),
            scan.bind(Arc::clone(&buffer)),
        ];

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        let mut once = buffer.materialize(Arc::clone(&context))?;
        let output = std::future::poll_fn(|cx| once.get_shared(cx)).await?;
        let partition = &output.partitions[0];
        assert!(partition.batches.is_empty(), "the large batch is in memory");
        assert!(partition.max_spilled_batch_size <= small_batch_size);
        assert!(context.memory_pool().reserved() <= memory_limit);

        for scan in &scans {
            let batches = collect(scan.execute(0, Arc::clone(&context))?).await?;
            let values: Vec<i32> = batches
                .iter()
                .flat_map(|b| {
                    let array = b.column(0).as_any().downcast_ref::<Int32Array>();
                    array.unwrap().values().to_vec()
                })
                .collect();
            assert_eq!(values, (0..6500).collect::<Vec<_>>());
        }
        Ok(())
    }

    /// A scan with a projection reports the properties of the body on its
    /// own columns, and drops a hash partitioning on a column it does not read.
    #[test]
    fn projected_scan_mirrors_body_properties() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![3, 1, 2])),
                Arc::new(Int32Array::from(vec![6, 4, 5])),
            ],
        )?;
        let body: Arc<dyn ExecutionPlan> =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let b_scan = |body: &Arc<dyn ExecutionPlan>| -> Result<MaterializedCteScanExec> {
            let (_exec, scan) = bound_scan(Arc::clone(body));
            let b_schema = Arc::new(schema.project(&[1])?);
            let buffer = Arc::clone(scan.buffer.as_ref().unwrap());
            Ok(MaterializedCteScanExec::new(0, "c", b_schema, 4)
                .with_body_projection(vec![1])?
                .bind(buffer))
        };

        // Hash partitioning on `b`, which the scan reads as its column 0.
        let partitioning = Partitioning::Hash(vec![col("b", &schema)?], 3);
        let body: Arc<dyn ExecutionPlan> =
            Arc::new(RepartitionExec::try_new(Arc::clone(&body), partitioning)?);
        let scan = b_scan(&body)?;
        let mirror = scan.with_body_properties(body.as_ref()).unwrap();
        assert_eq!(
            mirror.properties().partitioning.to_string(),
            "Hash([b@0], 3)"
        );

        // Hash partitioning on `a`, which the scan does not read.
        let input = Arc::clone(body.children()[0]);
        let partitioning = Partitioning::Hash(vec![col("a", &schema)?], 3);
        let body: Arc<dyn ExecutionPlan> =
            Arc::new(RepartitionExec::try_new(input, partitioning)?);
        let scan = b_scan(&body)?;
        assert!(scan.with_body_properties(body.as_ref()).is_none());
        Ok(())
    }
}
