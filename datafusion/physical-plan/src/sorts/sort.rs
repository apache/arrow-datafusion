// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Sort that deals with an arbitrary size of the input.
//! It will do in-memory sorting if it has enough memory budget
//! but spills to disk if needed.

use std::fmt;
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;

use crate::execution_plan::{
    Boundedness, CardinalityEffect, EmissionType, has_same_children_properties,
    replace_children_if_necessary,
};
use crate::expressions::PhysicalSortExpr;
use crate::filter::FilterExec;
use crate::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, PushedDown,
};
use crate::limit::LimitStream;
use crate::metrics::{
    BaselineMetrics, ElapsedComputeFutureExt, ExecutionPlanMetricsSet, MetricsSet,
    SpillMetrics,
};
use crate::projection::{ProjectionExec, make_with_child, update_ordering};
use crate::sorts::IncrementalSortIterator;
use crate::sorts::streaming_merge::{
    SortedSpillFile, StreamingMergeBuilder, merges_in_row_format,
};
use crate::spill::in_progress_spill_file::InProgressSpillFile;
use crate::spill::spill_manager::{GetSlicedSize, SpillManager};
use crate::spill::{gc_view_arrays, get_record_batch_memory_size, views_share_bytes};
use crate::statistics::{ChildStats, StatisticsArgs, with_per_partition_fetch};
use crate::stream::{ObservedStream, RecordBatchStreamAdapter};
use crate::topk::TopK;
use crate::topk::TopKDynamicFilters;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution,
    EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, Statistics,
};

use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::compute::{concat_batches, lexsort_to_indices, take_arrays};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::config::SpillCompression;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::{
    get_available_parallelism, memory::RecordBatchMemoryCounter,
};
use datafusion_common::{
    DataFusionError, Result, assert_eq_or_internal_err, assert_or_internal_err,
    internal_datafusion_err, unwrap_or_internal_err,
};
use datafusion_common_runtime::SpawnedTask;
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, MergeMemoryPool,
};
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};

use futures::{Stream, StreamExt, TryStreamExt};
use log::{debug, trace};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Semaphore;

#[cfg(test)]
mod spill_tests;

struct ExternalSorterMetrics {
    /// metrics
    baseline: BaselineMetrics,

    spill_metrics: SpillMetrics,
}

impl ExternalSorterMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            spill_metrics: SpillMetrics::new(metrics, partition),
        }
    }
}

/// Limits concurrent batch sorting across the partitions of one [`SortExec`].
#[derive(Debug, Clone)]
struct SortConcurrency {
    /// Each partition can use the full concurrency budget, but queues at most this
    /// many jobs so it cannot put all its runs ahead of other partitions.
    per_partition_limit: usize,
    /// Shared budget: a job holds a permit until its run has been sorted.
    permits: Arc<Semaphore>,
}

impl SortConcurrency {
    /// Returns the shared limit on multithreaded Tokio runtimes, initialized
    /// on first use.
    fn for_current_runtime(cell: &OnceLock<Self>) -> Option<Self> {
        let handle = Handle::try_current().ok()?;
        if handle.runtime_flavor() != RuntimeFlavor::MultiThread {
            return None;
        }
        Some(
            cell.get_or_init(|| {
                // These jobs are CPU-bound. Cap concurrency by the worker count
                // to avoid queuing jobs that cannot run, and by estimated CPU
                // parallelism to avoid oversubscribing CPUs on larger runtimes.
                let limit = handle
                    .metrics()
                    .num_workers()
                    .min(get_available_parallelism());
                Self {
                    per_partition_limit: limit,
                    permits: Arc::new(Semaphore::new(limit)),
                }
            })
            .clone(),
        )
    }
}

/// Sorts an arbitrary sized, unsorted, stream of [`RecordBatch`]es to
/// a total order. Depending on the input size and memory manager
/// configuration, writes intermediate results to disk ("spills")
/// using Arrow IPC format.
///
/// # Algorithm
///
/// 1. get a non-empty new batch from input
///
/// 2. check with the memory manager there is sufficient space to
///    buffer the batch in memory.
///
/// 2.1 if memory is sufficient, buffer batch in memory, go to 1.
///
/// 2.2 if no more memory is available, sort all buffered batches and
///     spill to file.  buffer the next batch in memory, go to 1.
///
/// 3. when input is exhausted, merge all in memory batches and spills
///    to get a total order.
///
/// # When data fits in available memory
///
/// If there is sufficient memory, data is sorted in memory to produce the output
///
/// ```text
///    ┌─────┐
///    │  2  │
///    │  3  │
///    │  1  │─ ─ ─ ─ ─ ─ ─ ─ ─ ┐
///    │  4  │
///    │  2  │                  │
///    └─────┘                  ▼
///    ┌─────┐
///    │  1  │              In memory
///    │  4  │─ ─ ─ ─ ─ ─▶ sort/merge  ─ ─ ─ ─ ─▶  total sorted output
///    │  1  │
///    └─────┘                  ▲
///      ...                    │
///
///    ┌─────┐                  │
///    │  4  │
///    │  3  │─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
///    └─────┘
///
/// in_mem_batches
/// ```
///
/// # When data does not fit in available memory
///
///  When memory is exhausted, data is first sorted and written to one
///  or more spill files on disk:
///
/// ```text
///    ┌─────┐                               .─────────────────.
///    │  2  │                              (                   )
///    │  3  │                              │`─────────────────'│
///    │  1  │─ ─ ─ ─ ─ ─ ─                 │  ┌────┐           │
///    │  4  │             │                │  │ 1  │░          │
///    │  2  │                              │  │... │░          │
///    └─────┘             ▼                │  │ 4  │░  ┌ ─ ─   │
///    ┌─────┐                              │  └────┘░    1  │░ │
///    │  1  │         In memory            │   ░░░░░░  │    ░░ │
///    │  4  │─ ─ ▶   sort/merge    ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─▶ ... │░ │
///    │  1  │     and write to file        │           │    ░░ │
///    └─────┘                              │             4  │░ │
///      ...               ▲                │           └░─░─░░ │
///                        │                │            ░░░░░░ │
///    ┌─────┐                              │.─────────────────.│
///    │  4  │             │                (                   )
///    │  3  │─ ─ ─ ─ ─ ─ ─                  `─────────────────'
///    └─────┘
///
/// in_mem_batches                                  spills
///                                         (file on disk in Arrow
///                                               IPC format)
/// ```
///
/// Once the input is completely read, the spill files are read and
/// merged with any in memory batches to produce a single total sorted
/// output:
///
/// ```text
///   .─────────────────.
///  (                   )
///  │`─────────────────'│
///  │  ┌────┐           │
///  │  │ 1  │░          │
///  │  │... │─ ─ ─ ─ ─ ─│─ ─ ─ ─ ─ ─
///  │  │ 4  │░ ┌────┐   │           │
///  │  └────┘░ │ 1  │░  │           ▼
///  │   ░░░░░░ │    │░  │
///  │          │... │─ ─│─ ─ ─ ▶ merge  ─ ─ ─▶  total sorted output
///  │          │    │░  │
///  │          │ 4  │░  │           ▲
///  │          └────┘░  │           │
///  │           ░░░░░░  │
///  │.─────────────────.│           │
///  (                   )
///   `─────────────────'            │
///         spills
///                                  │
///
///                                  │
///
///     ┌─────┐                      │
///     │  1  │
///     │  4  │─ ─ ─ ─               │
///     └─────┘       │
///       ...                   In memory
///                   └ ─ ─ ─▶  sort/merge
///     ┌─────┐
///     │  4  │                      ▲
///     │  3  │─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
///     └─────┘
///
///  in_mem_batches
/// ```
struct ExternalSorter {
    // ========================================================================
    // PROPERTIES:
    // Fields that define the sorter's configuration and remain constant
    // ========================================================================
    /// Schema of the output (and the input)
    schema: SchemaRef,
    /// Sort expressions
    expr: LexOrdering,
    /// The target number of rows for output batches
    batch_size: usize,
    /// If the in size of buffered memory batches is below this size,
    /// the data will be concatenated and sorted in place rather than
    /// sort/merged.
    sort_in_place_threshold_bytes: usize,

    // ========================================================================
    // STATE BUFFERS:
    // Fields that hold intermediate data during sorting
    // ========================================================================
    /// Unsorted input batches stored in the memory buffer
    in_mem_batches: Vec<RecordBatch>,
    /// Counts the buffers retained by `in_mem_batches`. The batches can share
    /// buffers, for example zero-copy slices of one larger batch, and each
    /// buffer is reserved only once. `None` if the sorted runs keep referencing
    /// input buffers (see [`sorted_copy_keeps_buffers`]), in which case each
    /// batch is reserved on its own.
    in_mem_batches_counter: Option<RecordBatchMemoryCounter>,

    /// During external sorting, in-memory intermediate data will be appended to
    /// this file incrementally. Once finished, this file will be moved to [`Self::finished_spill_files`].
    ///
    /// this is a tuple of:
    /// 1. `InProgressSpillFile` - the file that is being written to
    /// 2. `max_record_batch_memory` - the maximum memory usage of a single batch in this spill file.
    in_progress_spill_file: Option<(InProgressSpillFile, usize)>,
    /// If data has previously been spilled, the locations of the spill files (in
    /// Arrow IPC format)
    /// Within the same spill file, the data might be chunked into multiple batches,
    /// and ordered by sort keys.
    finished_spill_files: Vec<SortedSpillFile>,

    // ========================================================================
    // EXECUTION RESOURCES:
    // Fields related to managing execution resources and monitoring performance.
    // ========================================================================
    /// Runtime metrics
    metrics: ExternalSorterMetrics,
    /// A handle to the runtime to get spill files
    runtime: Arc<RuntimeEnv>,
    /// Reservation for in_mem_batches
    reservation: MemoryReservation,
    spill_manager: SpillManager,

    /// Reservation for the merging of in-memory batches. If the sort
    /// might spill, `sort_spill_reservation_bytes` will be
    /// pre-reserved to ensure there is some space for this sort/merge.
    merge_reservation: MemoryReservation,
    /// Keeps that workspace available to the merge's cursor, row, and batch
    /// reservations even when the execution pool cannot grant more memory.
    merge_pool: Arc<MergeMemoryPool>,
    /// How much memory to reserve for performing in-memory sort/merges
    /// prior to spilling.
    sort_spill_reservation_bytes: usize,
    /// Partitions of the owning `SortExec`, this one included, still reading
    /// their input. Each one will need memory from the pool this sort shares.
    partitions_reading_input: Arc<AtomicUsize>,
    /// Whether this partition is still counted in `partitions_reading_input`.
    /// It leaves the count when it starts its final sort, or when it is
    /// dropped before that (its stream dropped early, or its input failed).
    reading_input: bool,
    /// Shared by the owning SortExec's partitions. Initialized on the runtime
    /// that polls the sort, which may differ from the one calling `execute`.
    sort_concurrency: Arc<OnceLock<SortConcurrency>>,
}

impl ExternalSorter {
    // TODO: make a builder or some other nicer API to avoid the
    // clippy warning
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        partition_id: usize,
        schema: SchemaRef,
        expr: LexOrdering,
        batch_size: usize,
        sort_spill_reservation_bytes: usize,
        sort_in_place_threshold_bytes: usize,
        // Configured via `datafusion.execution.spill_compression`.
        spill_compression: SpillCompression,
        metrics: &ExecutionPlanMetricsSet,
        runtime: Arc<RuntimeEnv>,
    ) -> Result<Self> {
        let metrics = ExternalSorterMetrics::new(metrics, partition_id);
        let reservation = MemoryConsumer::new(format!("ExternalSorter[{partition_id}]"))
            .with_can_spill(true)
            .register(&runtime.memory_pool);

        let merge_name = format!("ExternalSorterMerge[{partition_id}]");
        let merge_pool = Arc::new(MergeMemoryPool::new(
            Arc::clone(&runtime.memory_pool),
            MemoryConsumer::new(&merge_name),
        ));
        let merge_reservation = MemoryConsumer::new(merge_name)
            .register(&(Arc::clone(&merge_pool) as Arc<dyn MemoryPool>));

        let spill_manager = SpillManager::new(
            Arc::clone(&runtime),
            metrics.spill_metrics.clone(),
            Arc::clone(&schema),
        )
        .with_compression_type(spill_compression);

        let in_mem_batches_counter = (!schema
            .fields()
            .iter()
            .any(|field| sorted_copy_keeps_buffers(field.data_type())))
        .then(RecordBatchMemoryCounter::new);

        Ok(Self {
            schema,
            in_mem_batches: vec![],
            in_mem_batches_counter,
            in_progress_spill_file: None,
            finished_spill_files: vec![],
            expr,
            metrics,
            reservation,
            spill_manager,
            merge_reservation,
            merge_pool,
            runtime,
            batch_size,
            sort_spill_reservation_bytes,
            sort_in_place_threshold_bytes,
            partitions_reading_input: Arc::new(AtomicUsize::new(1)),
            reading_input: true,
            sort_concurrency: Arc::new(OnceLock::new()),
        })
    }

    /// Share the count of partitions still reading their input with the
    /// other partitions of this sort. It must include this partition.
    fn with_partitions_reading_input(mut self, reading: Arc<AtomicUsize>) -> Self {
        self.partitions_reading_input = reading;
        self
    }

    /// Records that this partition has read all its input, and returns whether
    /// another partition still reads its own. Executing partitions again
    /// without `reset_state` finds the count already at zero and keeps it
    /// there, so those partitions keep headroom only for other consumers of
    /// the pool; their output is the same.
    fn finish_reading_input(&mut self) -> bool {
        if !std::mem::replace(&mut self.reading_input, false) {
            return false;
        }
        let before = self
            .partitions_reading_input
            .try_update(Ordering::AcqRel, Ordering::Acquire, |reading| {
                Some(reading.saturating_sub(1))
            })
            .unwrap_or_else(|reading| reading);
        before > 1
    }

    /// Appends an unsorted [`RecordBatch`] to `in_mem_batches`
    ///
    /// Updates memory usage metrics, and possibly triggers spilling to disk
    async fn insert_batch(&mut self, input: RecordBatch) -> Result<()> {
        if input.num_rows() == 0 {
            return Ok(());
        }

        self.reserve_memory_for_merge()?;
        self.reserve_memory_for_batch_and_maybe_spill(&input)
            .await?;

        self.in_mem_batches.push(input);
        Ok(())
    }

    fn spilled_before(&self) -> bool {
        !self.finished_spill_files.is_empty()
    }

    /// Returns the final sorted output of all batches inserted via
    /// [`Self::insert_batch`] as a stream of [`RecordBatch`]es.
    ///
    /// This process could either be:
    ///
    /// 1. An in-memory sort/merge (if the input fit in memory)
    ///
    /// 2. A combined streaming merge incorporating both in-memory
    ///    batches and data from spill files on disk.
    async fn sort(&mut self) -> Result<SendableRecordBatchStream> {
        let other_partitions_reading = self.finish_reading_input();
        if self.spilled_before() {
            // Sort `in_mem_batches` and spill it first. If there are many
            // `in_mem_batches` and the memory limit is almost reached, merging
            // them with the spilled files at the same time might cause OOM.
            if !self.in_mem_batches.is_empty() {
                self.sort_and_spill_in_mem_batches().await?;
            }

            // Transfer the pre-reserved merge memory to the streaming merge
            // using `take()` instead of `new_empty()`. This ensures the merge
            // stream starts with `sort_spill_reservation_bytes` already
            // allocated, preventing starvation when concurrent sort partitions
            // compete for pool memory. `take()` moves the bytes atomically
            // without releasing them back to the pool, so other partitions
            // cannot race to consume the freed memory.
            StreamingMergeBuilder::new()
                .with_sorted_spill_files(std::mem::take(&mut self.finished_spill_files))
                .with_spill_manager(self.spill_manager.clone())
                .with_schema(Arc::clone(&self.schema))
                .with_expressions(&self.expr.clone())
                .with_metrics(self.metrics.baseline.clone())
                .with_batch_size(self.batch_size)
                .with_fetch(None)
                .with_reservation(self.merge_reservation.take())
                .with_merge_pool(Arc::clone(&self.merge_pool))
                // Other partitions of this sort, still buffering input, share
                // the pool with this merge, and may hold nothing at the moment
                // it seats its runs. Seating every run the pool admits would
                // leave them nothing, so keep headroom while any of them is
                // still reading or anyone else holds memory in the pool;
                // partitions already merging hold memory, so the second check
                // covers them. A lone partition, or the last one to finish
                // reading, with the pool to itself seats every run that fits:
                // the operator consuming its output reserves nothing before
                // its first batch, and keeping headroom for it would cost an
                // extra merge pass whether or not it ever needs the memory.
                .with_fan_in_headroom(
                    Arc::clone(&self.runtime.memory_pool),
                    other_partitions_reading,
                )
                .build()
        } else {
            // Final output needs no reserve for future spills. Return unused
            // workspace so another sorter can start while this stream is alive.
            self.merge_pool.release_unused();
            self.merge_reservation.free();
            self.in_mem_sort_stream(true, true).await
        }
    }

    /// How much memory is buffered in this `ExternalSorter`?
    fn used(&self) -> usize {
        self.reservation.size()
    }

    /// How much memory is reserved for the merge phase?
    #[cfg(test)]
    fn merge_reservation_size(&self) -> usize {
        self.merge_reservation.size()
    }

    /// How many bytes have been spilled to disk?
    fn spilled_bytes(&self) -> usize {
        self.metrics.spill_metrics.spilled_bytes.value()
    }

    /// How many rows have been spilled to disk?
    fn spilled_rows(&self) -> usize {
        self.metrics.spill_metrics.spilled_rows.value()
    }

    /// How many spill files have been created?
    fn spill_count(&self) -> usize {
        self.metrics.spill_metrics.spill_file_count.value()
    }

    /// Appending globally sorted batches to the in-progress spill file, and clears
    /// the `globally_sorted_batches` (also its memory reservation) afterwards.
    async fn consume_and_spill_append(
        &mut self,
        globally_sorted_batches: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        if globally_sorted_batches.is_empty() {
            return Ok(());
        }

        // Lazily initialize the in-progress spill file
        if self.in_progress_spill_file.is_none() {
            self.in_progress_spill_file =
                Some((self.spill_manager.create_in_progress_file("Sorting")?, 0));
        }

        debug!("Spilling sort data of ExternalSorter to disk whilst inserting");

        let batches_to_spill = std::mem::take(globally_sorted_batches);
        // Keep the reservation alive while the batches remain in memory across
        // asynchronous writes. It is released on success or error via RAII.
        let _spill_reservation = self.reservation.take();

        let (in_progress_file, max_record_batch_size) =
            self.in_progress_spill_file.as_mut().ok_or_else(|| {
                internal_datafusion_err!("In-progress spill file should be initialized")
            })?;

        for batch in batches_to_spill {
            let gc_sliced_size = in_progress_file.append_batch_async(&batch).await?;

            *max_record_batch_size = (*max_record_batch_size).max(gc_sliced_size);
        }

        assert_or_internal_err!(
            globally_sorted_batches.is_empty(),
            "This function consumes globally_sorted_batches, so it should be empty after taking."
        );

        Ok(())
    }

    /// Finishes the in-progress spill file and moves it to the finished spill files.
    async fn spill_finish(&mut self) -> Result<()> {
        let (mut in_progress_file, max_record_batch_memory) =
            self.in_progress_spill_file.take().ok_or_else(|| {
                internal_datafusion_err!("Should be called after `spill_append`")
            })?;
        let spill_file = in_progress_file.finish_async().await?;

        if let Some(spill_file) = spill_file {
            self.finished_spill_files.push(SortedSpillFile {
                file: spill_file,
                max_record_batch_memory,
            });
        }

        Ok(())
    }

    async fn abort_in_progress_spill(&mut self) {
        if let Some((in_progress_file, _)) = &mut self.in_progress_spill_file
            && let Err(error) = in_progress_file.abort_async().await
        {
            debug!("Failed to abort in-progress sort spill: {error}");
        }
        self.in_progress_spill_file.take();
    }

    /// Sorts the in-memory batches and writes sorted runs to spill files.
    /// Dictionary keys spill independently when merge workspace is limited.
    async fn sort_and_spill_in_mem_batches(&mut self) -> Result<()> {
        let result = self.try_sort_and_spill_in_mem_batches().await;
        if result.is_err() {
            self.abort_in_progress_spill().await;
        }
        result
    }

    async fn try_sort_and_spill_in_mem_batches(&mut self) -> Result<()> {
        assert_or_internal_err!(
            !self.in_mem_batches.is_empty(),
            "in_mem_batches must not be empty when attempting to sort and spill"
        );

        if self.expr.len() > 1
            && self.in_mem_batches.len() > 1
            && self.reservation.size() >= self.sort_in_place_threshold_bytes
            && self.merge_reservation.size() < self.reservation.size()
            && self.expr.iter().try_fold(false, |found, expr| {
                Ok::<_, DataFusionError>(
                    found
                        || match expr.expr.data_type(&self.schema)? {
                            DataType::Dictionary(_, _) => true,
                            DataType::RunEndEncoded(_, values) => {
                                matches!(values.data_type(), DataType::Dictionary(_, _))
                            }
                            _ => false,
                        },
                )
            })?
        {
            // A row-format merge initializes keys for every buffered run before
            // releasing any input. Dictionary keys, including run-end-encoded ones,
            // can expand beyond the remaining pool capacity. Spill independent runs
            // instead, retaining the input reservations and merge workspace while
            // each run is written.
            // Keep non-dictionary keys and better-reserved merges on the existing
            // path: independent runs lose parallel preparation and add merge I/O,
            // and even short strings can exceed disk quotas through file overhead.
            // This workspace comparison is a heuristic, not a bound on encoded keys.
            let batches = std::mem::take(&mut self.in_mem_batches);
            let (sizes, shared_input_size) = self.sort_run_sizes(&batches)?;
            let _shared_input =
                shared_input_size.map(|size| self.reservation.split(size));
            self.in_mem_batches_counter = self.new_buffered_batches_counter();
            let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();

            for (batch, size) in batches.into_iter().zip(sizes) {
                let _reservation = self.reservation.split(size);
                self.in_progress_spill_file =
                    Some((self.spill_manager.create_in_progress_file("Sorting")?, 0));
                let mut sorted_batches = IncrementalSortIterator::new(
                    batch,
                    self.expr.clone(),
                    self.batch_size,
                );
                while let Some(batch) = {
                    let _timer = elapsed_compute.timer();
                    sorted_batches.next()
                } {
                    let batch = batch?;
                    let (file, max_record_batch_memory) =
                        self.in_progress_spill_file.as_mut().unwrap();
                    let size = file.append_batch_async(&batch).await?;
                    *max_record_batch_memory = (*max_record_batch_memory).max(size);
                }
                self.spill_finish().await?;
            }
            return Ok(());
        }

        // Reuse the pre-reserved workspace across cursor, encoded-row, and
        // batch reservations. Returning it to the execution pool here can
        // make spilling fail if another task consumes it or our share shrinks.
        self.merge_reservation.free();

        let mut sorted_stream = self
            .in_mem_sort_stream(
                false,
                // No coalescing on the spill path: it raises per-run peak memory.
                false,
            )
            .await?;
        // After `in_mem_sort_stream()` is constructed, all `in_mem_batches` is taken
        // to construct a globally sorted stream.
        assert_or_internal_err!(
            self.in_mem_batches.is_empty(),
            "in_mem_batches should be empty after constructing sorted stream"
        );
        // 'global' here refers to all buffered batches when the memory limit is
        // reached. This variable will buffer the sorted batches after
        // sort-preserving merge and incrementally append to spill files.
        let mut globally_sorted_batches: Vec<RecordBatch> = vec![];

        while let Some(batch) = sorted_stream.next().await {
            let batch = batch?;
            // The output is already sorted, so no sorted-copy budget is needed.
            let sorted_size = get_record_batch_memory_size(&batch);
            let spill_workspace = match self.reservation.try_grow(sorted_size) {
                Ok(()) => None,
                Err(_) => {
                    let workspace = self.merge_pool.borrow(sorted_size);
                    // The batch is already materialized, so account for it while
                    // spilling, reusing available workspace before growing the
                    // reservation even if this exceeds the pool limit.
                    self.reservation.grow(sorted_size - workspace.size());
                    Some(workspace)
                }
            };
            // Even if the reservation is not enough, the batch is already in
            // memory, so it's okay to combine it with previously sorted
            // batches, and spill together.
            globally_sorted_batches.push(batch);
            if let Some(_spill_workspace) = spill_workspace {
                self.consume_and_spill_append(&mut globally_sorted_batches)
                    .await?; // reservation is released when the spill completes
            }
        }

        // Drop early to free up memory reserved by the sorted stream, otherwise the
        // upcoming `self.reserve_memory_for_merge()` may fail due to insufficient memory.
        drop(sorted_stream);

        self.consume_and_spill_append(&mut globally_sorted_batches)
            .await?;
        self.spill_finish().await?;

        // Sanity check after spilling
        let buffers_cleared_property =
            self.in_mem_batches.is_empty() && globally_sorted_batches.is_empty();
        assert_or_internal_err!(
            buffers_cleared_property,
            "in_mem_batches and globally_sorted_batches should be cleared before"
        );

        // Reserve headroom for next sort/merge
        self.reserve_memory_for_merge()?;

        Ok(())
    }

    /// Consumes in_mem_batches returning a sorted stream of
    /// batches. This proceeds in one of two ways:
    ///
    /// # Small Datasets
    ///
    /// For "smaller" datasets, the data is first concatenated into a
    /// single batch and then sorted. This is often faster than
    /// sorting and then merging.
    ///
    /// ```text
    ///        ┌─────┐
    ///        │  2  │
    ///        │  3  │
    ///        │  1  │─ ─ ─ ─ ┐            ┌─────┐
    ///        │  4  │                     │  2  │
    ///        │  2  │        │            │  3  │
    ///        └─────┘                     │  1  │             sorted output
    ///        ┌─────┐        ▼            │  4  │                stream
    ///        │  1  │                     │  2  │
    ///        │  4  │─ ─▶ concat ─ ─ ─ ─ ▶│  1  │─ ─ ▶  sort  ─ ─ ─ ─ ─▶
    ///        │  1  │                     │  4  │
    ///        └─────┘        ▲            │  1  │
    ///          ...          │            │ ... │
    ///                                    │  4  │
    ///        ┌─────┐        │            │  3  │
    ///        │  4  │                     └─────┘
    ///        │  3  │─ ─ ─ ─ ┘
    ///        └─────┘
    ///     in_mem_batches
    /// ```
    ///
    /// # Larger datasets
    ///
    /// For larger datasets, the batches are first sorted individually
    /// and then merged together.
    ///
    /// ```text
    ///      ┌─────┐                ┌─────┐
    ///      │  2  │                │  1  │
    ///      │  3  │                │  2  │
    ///      │  1  │─ ─▶  sort  ─ ─▶│  2  │─ ─ ─ ─ ─ ┐
    ///      │  4  │                │  3  │
    ///      │  2  │                │  4  │          │
    ///      └─────┘                └─────┘               sorted output
    ///      ┌─────┐                ┌─────┐          ▼       stream
    ///      │  1  │                │  1  │
    ///      │  4  │─ ▶  sort  ─ ─ ▶│  1  ├ ─ ─ ▶ merge  ─ ─ ─ ─▶
    ///      │  1  │                │  4  │
    ///      └─────┘                └─────┘          ▲
    ///        ...       ...         ...             │
    ///
    ///      ┌─────┐                ┌─────┐          │
    ///      │  4  │                │  3  │
    ///      │  3  │─ ▶  sort  ─ ─ ▶│  4  │─ ─ ─ ─ ─ ┘
    ///      └─────┘                └─────┘
    ///
    ///   in_mem_batches
    /// ```
    /// `coalesce_runs` merges buffered batches into fewer, larger sorted runs to
    /// reduce merge fan-in. Disabled on the spill path to keep peak memory low.
    async fn in_mem_sort_stream(
        &mut self,
        is_output_stream: bool,
        coalesce_runs: bool,
    ) -> Result<SendableRecordBatchStream> {
        if self.in_mem_batches.is_empty() {
            let empty_stream =
                Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)));
            return Ok(self.observe_if_output(empty_stream, is_output_stream));
        }

        // Every path below consumes all of `in_mem_batches`
        self.in_mem_batches_counter = self.new_buffered_batches_counter();

        // The elapsed compute timer is updated when the value is dropped.
        // There is no need for an explicit call to drop.
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();

        // Sorting can resize reservations and borrow spill workspace.
        // Prepared output stays reserved until each batch is read from its run stream.
        // The consumer of the merged stream reserves its final output.

        if self.in_mem_batches.len() == 1 {
            let batch = self.in_mem_batches.swap_remove(0);
            let reservation = self.reservation.take();
            let sorted_stream =
                self.sort_batch_stream(batch, reservation, None, self.batch_size)?;
            return Ok(self.observe_if_output(sorted_stream, is_output_stream));
        }

        // If less than sort_in_place_threshold_bytes, concatenate and sort in place
        if self.reservation.size() < self.sort_in_place_threshold_bytes {
            // Concatenation can grow the ordinary sort reservation, which cannot
            // borrow merge workspace. Return idle workspace to the execution pool
            // so that growth can use it.
            self.merge_pool.release_unused();
            // Concatenate memory batches together and sort
            let batch = concat_batches(&self.schema, &self.in_mem_batches)?;
            self.in_mem_batches.clear();
            self.reservation
                .try_resize(get_reserved_bytes_for_record_batch(&batch)?)
                .map_err(Self::err_with_oom_context)?;
            let reservation = self.reservation.take();
            let sorted_stream =
                self.sort_batch_stream(batch, reservation, None, self.batch_size)?;
            return Ok(self.observe_if_output(sorted_stream, is_output_stream));
        }

        // For single-column sorts, coalesce the buffered batches into fewer,
        // larger runs to cut the merge fan-in (where the cheap per-key compare is
        // dominated by per-stream cursor/merge overhead). Multi-column sorts are
        // left as one run per batch: the row-format merge of many small runs
        // beats sorting a few large runs with the lexicographic comparator.
        let batches = std::mem::take(&mut self.in_mem_batches);
        let runs = if coalesce_runs && self.expr.len() == 1 {
            self.coalesce_in_mem_batches_into_runs(batches)?
        } else {
            batches
        };

        let concurrency = SortConcurrency::for_current_runtime(&self.sort_concurrency);
        let streams = if let Some(concurrency) = concurrency {
            // Time this task's setup and collection work, excluding waits for jobs.
            timer.stop();
            let streams = self
                .prepare_sort_runs(runs, &concurrency)
                .with_elapsed_compute(elapsed_compute.clone())
                .await?;
            timer.restart();
            streams
        } else {
            // Outside a multithreaded runtime, sort each run when the merge polls it.
            self.sort_run_streams(runs)?
        };

        StreamingMergeBuilder::new()
            .with_streams(streams)
            .with_schema(Arc::clone(&self.schema))
            .with_expressions(&self.expr.clone())
            .with_metrics(if is_output_stream {
                self.metrics.baseline.clone()
            } else {
                self.metrics.baseline.intermediate()
            })
            .with_batch_size(self.batch_size)
            .with_fetch(None)
            .with_reservation(self.merge_reservation.new_empty())
            .build()
    }

    /// Sort runs concurrently, returning their streams in input order.
    async fn prepare_sort_runs(
        &mut self,
        runs: Vec<RecordBatch>,
        concurrency: &SortConcurrency,
    ) -> Result<Vec<SendableRecordBatchStream>> {
        let run_count = runs.len();
        let (sizes, shared_input_size) = self.sort_run_sizes(&runs)?;
        let shared_input =
            shared_input_size.map(|size| Arc::new(self.reservation.split(size)));
        let jobs =
            runs.into_iter()
                .zip(sizes)
                .enumerate()
                .map(move |(index, (batch, size))| {
                    let reservation = self.reservation.split(size);
                    let batch_size = self.merge_run_batch_size(&batch)?;
                    let sort = self.sort_run(
                        batch,
                        reservation,
                        shared_input.clone(),
                        batch_size,
                    )?;
                    let permits = Arc::clone(&concurrency.permits);
                    Ok::<_, DataFusionError>(async move {
                        let stream = Self::prepare_sort_run(sort, permits).await?;
                        Ok((index, stream))
                    })
                });
        // Ordered buffering would keep completed runs behind a slow earlier run,
        // filling the window and preventing new jobs from starting.
        let jobs = futures::stream::iter(jobs)
            .try_buffer_unordered(concurrency.per_partition_limit);
        Self::collect_prepared_runs(run_count, jobs).await
    }

    /// Restore input order so job completion order does not affect the merge's output.
    async fn collect_prepared_runs(
        run_count: usize,
        mut jobs: impl Stream<Item = Result<(usize, SendableRecordBatchStream)>> + Unpin,
    ) -> Result<Vec<SendableRecordBatchStream>> {
        let mut streams: Vec<_> = (0..run_count).map(|_| None).collect();
        while let Some((index, stream)) = jobs.try_next().await? {
            streams[index] = Some(stream);
        }
        streams
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| internal_datafusion_err!("Missing prepared sort run"))
    }

    /// Sort one run under a shared permit, retaining its output reservations.
    ///
    /// The sort must finish independently of other runs and partitions so its
    /// permit can be returned before the merge starts consuming output.
    async fn prepare_sort_run(
        sort: impl Future<Output = Result<SendableRecordBatchStream>> + Send + 'static,
        permits: Arc<Semaphore>,
    ) -> Result<SendableRecordBatchStream> {
        // Acquire before spawning so queued runs do not become Tokio tasks.
        let permit = permits
            .acquire_owned()
            .await
            .map_err(|e| internal_datafusion_err!("Sort concurrency closed: {e}"))?;
        let stream = SpawnedTask::spawn(async move {
            // Keep the permit until this job exits, even if its caller is cancelled.
            let _permit = permit;
            sort.await
        })
        .join_unwind()
        .await
        .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        Ok(Self::with_lookahead(stream))
    }

    /// [`Self::sort_run`] materializes all output and releases each batch's
    /// reservation when that batch is pulled. Reading one batch ahead returns
    /// extra spill workspace for the merge's current batch and cursor.
    /// Each run can hold one prefetched batch whose reservation is already released.
    fn with_lookahead(stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = stream.schema();
        // Buffer the current batch and one ahead to return borrowed spill workspace
        // before the merge processes the current batch.
        let batches = stream.map(std::future::ready).buffered(2);
        Box::pin(RecordBatchStreamAdapter::new(schema, batches))
    }

    /// Concatenates `batches` into fewer, larger runs, each bounded by
    /// `sort_in_place_threshold_bytes`, to reduce merge fan-in. `self.reservation`
    /// is resized to the coalesced footprint so the caller's per-run splits stay
    /// exact.
    fn coalesce_in_mem_batches_into_runs(
        &mut self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>> {
        let target = self.sort_in_place_threshold_bytes.max(1);
        let mut runs: Vec<RecordBatch> = Vec::new();
        let mut group: Vec<RecordBatch> = Vec::new();
        let mut group_bytes = 0usize;
        // Count the buffers the batches share as when they were buffered
        let mut counter = self.new_buffered_batches_counter();

        // Flush a group into a run, skipping the copy for a single-batch group.
        let flush = |group: &mut Vec<RecordBatch>,
                     runs: &mut Vec<RecordBatch>,
                     schema: &SchemaRef|
         -> Result<()> {
            match group.len() {
                0 => {}
                1 => runs.push(group.pop().unwrap()),
                _ => {
                    runs.push(concat_batches(schema, group.iter())?);
                    group.clear();
                }
            }
            Ok(())
        };

        for batch in batches {
            let bytes =
                get_reserved_bytes_for_next_record_batch(&batch, counter.as_mut())?;
            if !group.is_empty() && group_bytes.saturating_add(bytes) > target {
                flush(&mut group, &mut runs, &self.schema)?;
                group_bytes = 0;
            }
            group_bytes += bytes;
            group.push(batch);
        }
        flush(&mut group, &mut runs, &self.schema)?;

        // Realign the reservation: concatenation may shift the footprint slightly.
        let mut counter = self.new_buffered_batches_counter();
        let total: usize = runs
            .iter()
            .map(|run| get_reserved_bytes_for_next_record_batch(run, counter.as_mut()))
            .sum::<Result<usize>>()?;
        self.reservation
            .try_resize(total)
            .map_err(Self::err_with_oom_context)?;

        Ok(runs)
    }

    /// Returns a counter for sizing batches that are buffered together, or
    /// `None` if each batch is sized on its own (see
    /// [`Self::in_mem_batches_counter`]).
    fn new_buffered_batches_counter(&self) -> Option<RecordBatchMemoryCounter> {
        self.in_mem_batches_counter
            .as_ref()
            .map(|_| RecordBatchMemoryCounter::new())
    }

    /// Calculates each run's reservation size and any shared input size.
    ///
    /// - With no shared input size (`None`), each run's size covers its input
    ///   buffers and an estimated sorted copy.
    /// - With a shared input size (`Some`), that size counts all input buffers
    ///   once, including buffers private to one run. Each run's size covers only
    ///   its estimated sorted copy.
    ///
    /// Deduplication is local to these runs. Other operators can retain and reserve
    /// the same buffers independently, so their reservations can overlap.
    ///
    /// Runs can share buffers, for example zero-copy slices of one larger batch.
    /// Callers hold the shared input reservation until all runs are sorted.
    /// Otherwise each run holds its input charge until its own sort finishes.
    fn sort_run_sizes(
        &self,
        runs: &[RecordBatch],
    ) -> Result<(Vec<usize>, Option<usize>)> {
        let mut counter = self.new_buffered_batches_counter();
        let mut shares_buffers = false;
        let mut sizes = Vec::with_capacity(runs.len());
        for run in runs {
            let memory_size = get_record_batch_memory_size(run);
            let retained = counter
                .as_mut()
                .map_or(memory_size, |counter| counter.count_batch(run));
            shares_buffers |= retained < memory_size;
            sizes.push((retained, run.get_sliced_size()?));
        }

        let shared_input_size =
            shares_buffers.then(|| sizes.iter().map(|(retained, _)| retained).sum());

        let sizes = sizes
            .into_iter()
            .map(|(retained, sliced)| match shared_input_size {
                Some(_) => sliced,
                None => get_reserved_bytes_for_record_batch_size(retained, sliced),
            })
            .collect();
        Ok((sizes, shared_input_size))
    }

    /// Sorts each run into its own stream, splitting `self.reservation` between
    /// them.
    fn sort_run_streams(
        &self,
        runs: Vec<RecordBatch>,
    ) -> Result<Vec<SendableRecordBatchStream>> {
        let (sizes, shared_input_size) = self.sort_run_sizes(&runs)?;
        let shared_input =
            shared_input_size.map(|size| Arc::new(self.reservation.split(size)));
        runs.into_iter()
            .zip(sizes)
            .map(|(run, size)| {
                let reservation = self.reservation.split(size);
                let batch_size = self.merge_run_batch_size(&run)?;
                self.sort_batch_stream(run, reservation, shared_input.clone(), batch_size)
            })
            .collect()
    }

    /// Sorts a single `RecordBatch` into a single stream.
    ///
    /// This may output multiple batches depending on the size of the
    /// sorted data and the target batch size.
    /// If given, `shared_input` covers the input buffers of every run, which can
    /// share buffers, and `reservation` only covers sorting `batch`. This stream
    /// drops its handle to `shared_input` once `batch` is sorted.
    /// For single-batch output cases, `reservation` is freed when the batch is output,
    /// and the consumer of the stream is expected to reserve the batch.
    /// For multi-batch output cases, `reservation` and any borrowed spill workspace
    /// cover the sorted output, releasing its memory as each batch is output.
    /// (This leads to the same behaviour, as futures are only evaluated when polled by the consumer.)
    /// The whole batch is sorted on the first poll.
    fn sort_batch_stream(
        &self,
        batch: RecordBatch,
        reservation: MemoryReservation,
        shared_input: Option<Arc<MemoryReservation>>,
        batch_size: usize,
    ) -> Result<SendableRecordBatchStream> {
        let schema = batch.schema();
        let sort = self.sort_run(batch, reservation, shared_input, batch_size)?;
        let stream = futures::stream::once(sort).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    /// Sorts a batch and reserves its complete output before returning a stream.
    /// The stream releases reservations as its consumer takes each output batch.
    /// If present, `shared_input` covers the runs' shared buffers and is held
    /// until sorting finishes; `reservation` covers this run's sorting and output.
    fn sort_run(
        &self,
        batch: RecordBatch,
        reservation: MemoryReservation,
        shared_input: Option<Arc<MemoryReservation>>,
        batch_size: usize,
    ) -> Result<impl Future<Output = Result<SendableRecordBatchStream>> + Send + use<>>
    {
        let reserved_bytes = get_reserved_bytes_for_record_batch(&batch)?;
        match &shared_input {
            None => assert_eq_or_internal_err!(reserved_bytes, reservation.size()),
            // `shared_input` covers every buffer of every run's input
            Some(shared) => assert_or_internal_err!(
                reservation.size() + shared.size() >= reserved_bytes
            ),
        }

        let expressions = self.expr.clone();
        let merge_pool = Arc::clone(&self.merge_pool);
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();
        // Set when `merge_run_batch_size` split this run
        let split = batch_size < self.batch_size;

        Ok(async move {
            // Held until `batch` is sorted, when this block ends. The last run to
            // drop it releases the reservation for the runs' input.
            let _shared_input = shared_input;
            // Measure sorting where it runs, including on spawned tasks.
            let _timer = elapsed_compute.timer();
            let schema = batch.schema();

            // Sort the batch immediately and get all output batches
            let mut sorted_batches =
                sort_batch_chunked(&batch, &expressions, batch_size)?;
            // `take` keeps the data buffers of view arrays, so splitting would
            // charge every batch for all of them.
            if split && sorted_batches.len() > 1 {
                sorted_batches = sorted_batches
                    .iter()
                    .map(gc_view_arrays)
                    .collect::<Result<_>>()?;
            }

            // Chunked output can retain shared buffers in every batch and
            // exceed the input estimate. Borrow only already-reserved spill
            // workspace; any remainder still uses the original sort consumer.
            let total_sorted_size: usize = sorted_batches
                .iter()
                .map(get_record_batch_memory_size)
                .sum();
            let mut workspace =
                merge_pool.borrow(total_sorted_size.saturating_sub(reservation.size()));
            reservation
                .try_resize(total_sorted_size - workspace.size())
                .map_err(Self::err_with_oom_context)?;

            // Return borrowed workspace first so the merge's cursors can reuse
            // it immediately. Both reservations also release on stream drop.
            let batches = sorted_batches.into_iter().map(move |batch| {
                let size = get_record_batch_memory_size(&batch);
                let borrowed = size.min(workspace.size());
                workspace.shrink(borrowed);
                reservation.shrink(size - borrowed);
                Ok(batch)
            });
            Result::<_, DataFusionError>::Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter(batches),
            )) as SendableRecordBatchStream)
        })
    }

    /// Batch size of the sorted run `run` when it feeds a merge. A merge in the
    /// row format holds the keys of every run's current batch at once. The sort
    /// reserves about twice the run, so the keys fit next to the sorted copy if
    /// they are at most as large as the run. Otherwise, with a memory limit, the
    /// run uses an eighth of `batch_size`, but at least 1024 rows to keep the
    /// per-batch merge cost small. The merge output still uses `batch_size`.
    ///
    /// Runs keep `batch_size` when their batches would share buffers other than
    /// the data of top-level view columns, such as dictionary values, or when the
    /// views of `run` share bytes, since every batch is charged for them.
    fn merge_run_batch_size(&self, run: &RecordBatch) -> Result<usize> {
        let limited = !matches!(
            self.runtime.memory_pool.memory_limit(),
            MemoryLimit::Infinite
        );
        let shares_buffers = self.schema.fields().iter().any(|field| {
            let data_type = field.data_type();
            sorted_copy_keeps_buffers(data_type)
                && !matches!(data_type, DataType::Utf8View | DataType::BinaryView)
        });
        if limited
            && !shares_buffers
            && merges_in_row_format(&self.expr, &self.schema)
            && self.encoded_keys_may_exceed(run)?
            && !views_share_bytes(run)
        {
            Ok((self.batch_size / 8).max(1024).min(self.batch_size))
        } else {
            Ok(self.batch_size)
        }
    }

    /// Returns whether the row-format keys of `run` may be larger than `run`. A
    /// computed key is sized from its type if that has a fixed width, and
    /// otherwise counts as larger, since sizing it would evaluate it again.
    fn encoded_keys_may_exceed(&self, run: &RecordBatch) -> Result<bool> {
        // An 8-byte offset per row, then a null byte and the bytes of each key
        let mut encoded = run.num_rows() * size_of::<usize>();
        for sort_expr in self.expr.iter() {
            let key_bytes = match sort_expr.expr.downcast_ref::<Column>() {
                Some(column) => run
                    .column(column.index())
                    .to_data()
                    .get_slice_memory_size()?,
                None => {
                    let width = sort_expr
                        .expr
                        .data_type(self.schema.as_ref())
                        .ok()
                        .and_then(|data_type| data_type.primitive_width());
                    let Some(width) = width else {
                        return Ok(true);
                    };
                    run.num_rows() * width
                }
            };
            encoded += run.num_rows() + key_bytes;
        }
        Ok(encoded > run.get_sliced_size()?)
    }

    /// If this sort may spill, pre-allocates
    /// `sort_spill_reservation_bytes` of memory to guarantee memory
    /// left for the in memory sort/merge.
    fn reserve_memory_for_merge(&mut self) -> Result<()> {
        // Reserve headroom for next merge sort
        if self.runtime.disk_manager.tmp_files_enabled() {
            let size = self.sort_spill_reservation_bytes;
            if self.merge_reservation.size() != size {
                self.merge_reservation
                    .try_resize(size)
                    .map_err(Self::err_with_oom_context)?;
            }
            self.merge_pool.retain(size);
        }

        Ok(())
    }

    /// Reserves memory to be able to accommodate the given batch.
    /// If memory is scarce, tries to spill current in-memory batches to disk first.
    async fn reserve_memory_for_batch_and_maybe_spill(
        &mut self,
        input: &RecordBatch,
    ) -> Result<()> {
        let size = get_reserved_bytes_for_next_record_batch(
            input,
            self.in_mem_batches_counter.as_mut(),
        )?;

        match self.reservation.try_grow(size) {
            Ok(_) => Ok(()),
            Err(e) => {
                if self.in_mem_batches.is_empty() {
                    return Err(Self::err_with_oom_context(e));
                }

                // Spill and try again. Nothing is buffered after the spill, so
                // `input` shares no buffers with a buffered batch.
                self.sort_and_spill_in_mem_batches().await?;
                let size = get_reserved_bytes_for_next_record_batch(
                    input,
                    self.in_mem_batches_counter.as_mut(),
                )?;
                self.reservation
                    .try_grow(size)
                    .map_err(Self::err_with_oom_context)
            }
        }
    }

    /// Wraps the error with a context message suggesting settings to tweak.
    /// This is meant to be used with DataFusionError::ResourcesExhausted only.
    fn err_with_oom_context(e: DataFusionError) -> DataFusionError {
        match e {
            DataFusionError::ResourcesExhausted(_) => e.context(
                "Not enough memory to continue external sort. \
                    Consider increasing the memory limit config: 'datafusion.runtime.memory_limit', \
                    or decreasing the config: 'datafusion.execution.sort_spill_reservation_bytes'."
            ),
            // This is not an OOM error, so just return it as is.
            _ => e,
        }
    }

    fn observe_if_output(
        &self,
        mut stream: SendableRecordBatchStream,
        wrap: bool,
    ) -> SendableRecordBatchStream {
        if wrap {
            stream = Box::pin(ObservedStream::new(
                stream,
                self.metrics.baseline.clone(),
                None,
            ))
        }

        stream
    }
}

/// Estimate how much memory is needed to sort a `RecordBatch`.
///
/// This is used to pre-reserve memory for the sort/merge. The sort/merge process involves
/// creating sorted copies of sorted columns in record batches for speeding up comparison
/// in sorting and merging. The sorted copies are in either row format or array format.
/// Please refer to cursor.rs and stream.rs for more details. No matter what format the
/// sorted copies are, they will use more memory than the original record batch.
///
/// This can basically be calculated as the sum of the actual space it takes in
/// memory (which would be larger for a sliced batch), and the size of the actual data.
pub(crate) fn get_reserved_bytes_for_record_batch_size(
    record_batch_size: usize,
    sliced_size: usize,
) -> usize {
    // Even 2x may not be enough for some cases, but it's a good enough estimation as a baseline.
    // If 2x is not enough, user can set a larger value for `sort_spill_reservation_bytes`
    // to compensate for the extra memory needed.
    record_batch_size + sliced_size
}

/// Estimate how much memory is needed to sort a `RecordBatch`.
/// This will just call `get_reserved_bytes_for_record_batch_size` with the
/// memory size of the record batch and its sliced size.
pub(crate) fn get_reserved_bytes_for_record_batch(batch: &RecordBatch) -> Result<usize> {
    batch.get_sliced_size().map(|sliced_size| {
        get_reserved_bytes_for_record_batch_size(
            get_record_batch_memory_size(batch),
            sliced_size,
        )
    })
}

/// Estimate how much memory is needed to sort `batch` when it is buffered with
/// the batches `counter` has already counted.
///
/// Like [`get_reserved_bytes_for_record_batch`], but only counts the buffers of
/// `batch` that `counter` has not seen. Buffered batches can share buffers, for
/// example zero-copy slices of one larger batch, and a shared buffer only needs
/// to be reserved once. Without a `counter`, every buffer of `batch` is counted.
fn get_reserved_bytes_for_next_record_batch(
    batch: &RecordBatch,
    counter: Option<&mut RecordBatchMemoryCounter>,
) -> Result<usize> {
    let Some(counter) = counter else {
        return get_reserved_bytes_for_record_batch(batch);
    };
    let sliced_size = batch.get_sliced_size()?;
    Ok(get_reserved_bytes_for_record_batch_size(
        counter.count_batch(batch),
        sliced_size,
    ))
}

/// Returns whether the sorted copy of an array of `data_type` keeps
/// referencing some of the array's buffers.
///
/// Sorting takes the selected rows into new buffers, except that `take` keeps
/// the data buffers of view arrays and the values of dictionaries and list
/// views. Every sorted run is charged for those buffers in full, so buffered
/// batches that share them must be charged for them each, too. Otherwise the
/// sorter buffers more batches than the merge of their sorted runs can hold.
pub(crate) fn sorted_copy_keeps_buffers(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::Dictionary(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => sorted_copy_keeps_buffers(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| sorted_copy_keeps_buffers(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| sorted_copy_keeps_buffers(field.data_type())),
        DataType::RunEndEncoded(_, values) => {
            sorted_copy_keeps_buffers(values.data_type())
        }
        _ => false,
    }
}

impl Drop for ExternalSorter {
    /// A partition dropped before its final sort no longer reads its input,
    /// so it must not keep its siblings' merges holding headroom for it.
    fn drop(&mut self) {
        self.finish_reading_input();
    }
}

impl Debug for ExternalSorter {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("ExternalSorter")
            .field("memory_used", &self.used())
            .field("spilled_bytes", &self.spilled_bytes())
            .field("spilled_rows", &self.spilled_rows())
            .field("spill_count", &self.spill_count())
            .finish()
    }
}

pub fn sort_batch(
    batch: &RecordBatch,
    expressions: &LexOrdering,
    fetch: Option<usize>,
) -> Result<RecordBatch> {
    let sort_columns = expressions
        .iter()
        .map(|expr| expr.evaluate_to_sort_column(batch))
        .collect::<Result<Vec<_>>>()?;

    let indices = lexsort_to_indices(&sort_columns, fetch)?;
    let columns = take_arrays(batch.columns(), &indices, None)?;

    let options = RecordBatchOptions::new().with_row_count(Some(indices.len()));
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &options,
    )?)
}

/// Sort a batch and return the result as multiple batches of size `batch_size`.
/// This is useful when you want to avoid creating one large sorted batch in memory,
/// and instead want to process the sorted data in smaller chunks.
pub fn sort_batch_chunked(
    batch: &RecordBatch,
    expressions: &LexOrdering,
    batch_size: usize,
) -> Result<Vec<RecordBatch>> {
    IncrementalSortIterator::new(batch.clone(), expressions.clone(), batch_size).collect()
}

/// Sort execution plan.
///
/// Support sorting datasets that are larger than the memory allotted
/// by the memory manager, by spilling to disk.
///
/// On multithreaded Tokio runtimes, large inputs are sorted in batches on
/// separate tasks before merging. All partitions share a task limit capped by
/// both the worker count of the runtime that first performs this sorting and
/// the estimated available CPU parallelism. Clones and concurrent executions
/// of the same plan share this limit. The plan returned by
/// [`ExecutionPlan::reset_state`] starts with a fresh limit.
/// Inputs sorted in a single pass, current-thread runtimes, execution outside
/// Tokio, and TopK sorting continue sorting inline.
/// Under memory pressure, multi-key spills with dictionary keys and limited
/// reserved merge workspace sort and write one run at a time inline.
#[derive(Debug, Clone)]
pub struct SortExec {
    /// Input schema
    pub(crate) input: Arc<dyn ExecutionPlan>,
    /// Sort expressions
    expr: LexOrdering,
    /// Containing all metrics set created during sort
    metrics_set: ExecutionPlanMetricsSet,
    /// Preserve partitions of input plan. If false, the input partitions
    /// will be sorted and merged into a single output partition.
    ///
    /// This is an optimizer flag used to determine
    /// [`ExecutionPlan::required_input_distribution`] for this node. The optimizer
    /// may then insert an extra `CoalescePartitionsExec` below it.
    ///
    /// The flag affects plan property propagation indirectly: when the optimizer
    /// replaces the child, the plan properties should be recomputed from the new
    /// child. The flag itself does not directly influence the plan properties.
    ///
    /// It also does not influence the semantics or execution logic within `SortExec`.
    preserve_partitioning: bool,
    /// Fetch highest/lowest n results
    fetch: Option<usize>,
    /// Normalized common sort prefix between the input and the sort expressions (only used with fetch)
    common_sort_prefix: Vec<PhysicalSortExpr>,
    /// Cache holding plan properties like equivalences, output partitioning etc.
    cache: Arc<PlanProperties>,
    /// Filter matching the state of the sort for dynamic filter pushdown.
    /// If `fetch` is `Some`, this will also be set and a TopK operator may be used.
    /// If `fetch` is `None`, this will be `None`.
    filter: Option<Arc<RwLock<TopKDynamicFilters>>>,
    /// Batch-sort limit shared by partitions and clones.
    /// `reset_state` returns a new plan with a fresh limit.
    sort_concurrency: Arc<OnceLock<SortConcurrency>>,
    /// Partitions still reading their input, shared with their sorters. Set
    /// on the first `execute`, once the input can no longer change.
    /// `reset_state` returns a new plan with a fresh count.
    partitions_reading_input: Arc<OnceLock<Arc<AtomicUsize>>>,
}

impl SortExec {
    /// Create a new sort execution plan that produces a single,
    /// sorted output partition.
    pub fn new(expr: LexOrdering, input: Arc<dyn ExecutionPlan>) -> Self {
        let preserve_partitioning = false;
        let (cache, sort_prefix) =
            Self::compute_properties(&input, expr.clone(), preserve_partitioning)
                .unwrap();
        Self {
            expr,
            input,
            metrics_set: ExecutionPlanMetricsSet::new(),
            preserve_partitioning,
            fetch: None,
            common_sort_prefix: sort_prefix,
            cache: Arc::new(cache),
            filter: None,
            sort_concurrency: Arc::new(OnceLock::new()),
            partitions_reading_input: Arc::new(OnceLock::new()),
        }
    }

    /// Whether this `SortExec` preserves partitioning of the children
    pub fn preserve_partitioning(&self) -> bool {
        self.preserve_partitioning
    }

    /// Specify the partitioning behavior of this sort exec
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
        if self.fetch.is_some() {
            self.rebuild_filter_for_current_partitioning();
        }
        self
    }

    fn topk_emitter_count(&self) -> usize {
        self.cache.output_partitioning().partition_count()
    }

    /// Build a new shared TopK dynamic filter wrapper for this `SortExec`.
    fn create_filter(&self) -> Arc<RwLock<TopKDynamicFilters>> {
        let children = self
            .expr
            .iter()
            .map(|sort_expr| Arc::clone(&sort_expr.expr))
            .collect::<Vec<_>>();
        self.create_filter_with_expr(Arc::new(DynamicFilterPhysicalExpr::new(
            children,
            lit(true),
        )))
    }

    fn create_filter_with_expr(
        &self,
        expr: Arc<DynamicFilterPhysicalExpr>,
    ) -> Arc<RwLock<TopKDynamicFilters>> {
        Arc::new(RwLock::new(
            TopKDynamicFilters::new_with_topk_emitter_count(
                expr,
                self.topk_emitter_count(),
            ),
        ))
    }

    /// Rebuild the shared TopK filter wrapper for the current output partitioning.
    ///
    /// The dynamic filter expression is preserved, but wrapper state such as the
    /// shared threshold and remaining emitter count is reset for the new
    /// partitioning.
    fn rebuild_filter_for_current_partitioning(&mut self) {
        let filter_expr = self.filter.as_ref().map(|filter| filter.read().expr());
        if let Some(filter_expr) = filter_expr {
            self.filter = Some(self.create_filter_with_expr(filter_expr));
        }
    }

    fn cloned(&self) -> Self {
        SortExec {
            input: Arc::clone(&self.input),
            expr: self.expr.clone(),
            metrics_set: self.metrics_set.clone(),
            preserve_partitioning: self.preserve_partitioning,
            common_sort_prefix: self.common_sort_prefix.clone(),
            fetch: self.fetch,
            cache: Arc::clone(&self.cache),
            filter: self.filter.clone(),
            sort_concurrency: Arc::clone(&self.sort_concurrency),
            partitions_reading_input: Arc::clone(&self.partitions_reading_input),
        }
    }

    /// Modify how many rows to include in the result
    ///
    /// If None, then all rows will be returned, in sorted order.
    /// If Some, then only the top `fetch` rows will be returned.
    /// This can reduce the memory pressure required by the sort
    /// operation since rows that are not going to be included
    /// can be dropped.
    pub fn with_fetch(&self, fetch: Option<usize>) -> Self {
        let mut cache = PlanProperties::clone(&self.cache);
        // If the SortExec can emit incrementally (that means the sort requirements
        // and properties of the input match), the SortExec can generate its result
        // without scanning the entire input when a fetch value exists.
        let is_pipeline_friendly = matches!(
            cache.emission_type,
            EmissionType::Incremental | EmissionType::Both
        );
        if fetch.is_some() && is_pipeline_friendly {
            cache = cache.with_boundedness(Boundedness::Bounded);
        }
        let mut new_sort = self.cloned();
        new_sort.fetch = fetch;
        new_sort.cache = cache.into();
        if fetch.is_some() {
            if new_sort.filter.is_some() {
                // Keep the dynamic filter expression, but reset wrapper state
                // such as the shared threshold and expected emitter count.
                new_sort.rebuild_filter_for_current_partitioning();
            } else {
                new_sort.filter = Some(new_sort.create_filter());
            }
        } else {
            new_sort.filter = None;
        }
        new_sort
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

    /// Returns the dynamic filter expression for this sort (TopK), if set.
    #[deprecated(
        since = "55.0.0",
        note = "Use ExecutionPlan::dynamic_expressions_produced instead"
    )]
    pub fn dynamic_filter_expr(&self) -> Option<Arc<DynamicFilterPhysicalExpr>> {
        self.filter.as_ref().map(|f| f.read().expr())
    }

    /// Replace the dynamic filter expression for this sort.
    ///
    ///
    /// Resets any internal state which may depend on the previous dynamic filter.
    ///
    /// Validates that the filter's children reference valid columns in
    /// the sort's input schema.
    #[deprecated(
        since = "56.0.0",
        note = "unused by DataFusion; `SortExec` restores its dynamic filter in `SortExec::try_from_proto`, which sets the field directly. There is no replacement; please open an issue if you have a use case for it."
    )]
    pub fn with_dynamic_filter_expr(
        self,
        filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Result<Self> {
        self.set_dynamic_filter(filter)
    }

    /// Replace the dynamic filter expression for this sort, resetting any
    /// internal state which depends on the previous one and validating that the
    /// filter's children reference valid columns in the sort's input schema.
    ///
    /// Only used to restore the filter when decoding a serialized plan: every
    /// other code path creates the filter in [`SortExec::with_fetch`].
    fn set_dynamic_filter(
        mut self,
        filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Result<Self> {
        let input_schema = self.input.schema();
        for child in filter.children() {
            child.data_type(&input_schema)?;
        }
        self.filter = Some(self.create_filter_with_expr(filter));
        Ok(self)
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
    /// It also returns the common sort prefix between the input and the sort expressions.
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        sort_exprs: LexOrdering,
        preserve_partitioning: bool,
    ) -> Result<(PlanProperties, Vec<PhysicalSortExpr>)> {
        let (sort_prefix, sort_satisfied) = input
            .equivalence_properties()
            .extract_common_sort_prefix(sort_exprs.clone())?;

        // The emission type depends on whether the input is already sorted:
        // - If already fully sorted, we can emit results in the same way as the input
        // - If not sorted, we must wait until all data is processed to emit results (Final)
        let emission_type = if sort_satisfied {
            input.pipeline_behavior()
        } else {
            EmissionType::Final
        };

        // The boundedness depends on whether the input is already sorted:
        // - If already sorted, we have the same property as the input
        // - If not sorted and input is unbounded, we require infinite memory and generates
        //   unbounded data (not practical).
        // - If not sorted and input is bounded, then the SortExec is bounded, too.
        let boundedness = if sort_satisfied {
            input.boundedness()
        } else {
            match input.boundedness() {
                Boundedness::Unbounded { .. } => Boundedness::Unbounded {
                    requires_infinite_memory: true,
                },
                bounded => bounded,
            }
        };

        // Calculate equivalence properties; i.e. reset the ordering equivalence
        // class with the new ordering:
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.reorder(sort_exprs)?;

        // Get output partitioning:
        let output_partitioning =
            Self::output_partitioning_helper(input, preserve_partitioning);

        Ok((
            PlanProperties::new(
                eq_properties,
                output_partitioning,
                emission_type,
                boundedness,
            ),
            sort_prefix,
        ))
    }
}

impl DisplayAs for SortExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let preserve_partitioning = self.preserve_partitioning;
                match self.fetch {
                    Some(fetch) => {
                        write!(
                            f,
                            "SortExec: TopK(fetch={fetch}), expr=[{}], preserve_partitioning=[{preserve_partitioning}]",
                            self.expr
                        )?;
                        if let Some(filter) = &self.filter
                            && let Ok(current) = filter.read().expr().current()
                            && !current.eq(&lit(true))
                        {
                            write!(f, ", filter=[{current}]")?;
                        }
                        if !self.common_sort_prefix.is_empty() {
                            write!(f, ", sort_prefix=[")?;
                            let mut first = true;
                            for sort_expr in &self.common_sort_prefix {
                                if first {
                                    first = false;
                                } else {
                                    write!(f, ", ")?;
                                }
                                write!(f, "{sort_expr}")?;
                            }
                            write!(f, "]")
                        } else {
                            Ok(())
                        }
                    }
                    None => write!(
                        f,
                        "SortExec: expr=[{}], preserve_partitioning=[{preserve_partitioning}]",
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

impl ExecutionPlan for SortExec {
    fn name(&self) -> &'static str {
        match self.fetch {
            Some(_) => "SortExec(TopK)",
            None => "SortExec",
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> crate::InputDistributionRequirements {
        crate::InputDistributionRequirements::new(if self.preserve_partitioning {
            vec![Distribution::UnspecifiedDistribution]
        } else {
            // global sort
            // TODO support range partitioning and OrderedDistribution.
            // See https://github.com/apache/datafusion/issues/22395
            vec![Distribution::SinglePartition]
        })
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let dynamic_filter = self
            .filter
            .as_ref()
            .map(|filter| filter.read().expr() as Arc<dyn PhysicalExpr>);
        crate::apply_expression_roots(
            self.expr
                .iter()
                .map(|sort_expr| &sort_expr.expr)
                .chain(dynamic_filter.iter()),
            f,
        )
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.filter
            .iter()
            .map(|filter| filter.read().expr() as Arc<dyn PhysicalExpr>)
            .collect()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut new_sort = self.cloned();
        assert_eq!(children.len(), 1, "SortExec should have exactly one child");
        new_sort.input = Arc::clone(&children[0]);

        if options.children_properties == ChildrenPropertiesMode::Recompute {
            // Recompute the properties based on the new input since they may have changed.
            let (cache, sort_prefix) = Self::compute_properties(
                &new_sort.input,
                new_sort.expr.clone(),
                new_sort.preserve_partitioning,
            )?;
            new_sort.cache = Arc::new(cache);
            new_sort.common_sort_prefix = sort_prefix;
            if new_sort.fetch.is_some() {
                new_sort.rebuild_filter_for_current_partitioning();
            }
        }

        Ok(Arc::new(new_sort))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match has_same_children_properties(self.as_ref(), &children)? {
            true => self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
            ),
            false => self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            ),
        }
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let children = self.children().into_iter().cloned().collect();
        let new_sort = replace_children_if_necessary(self, children)?;
        let mut new_sort = new_sort
            .downcast_ref::<SortExec>()
            .expect("rebuilt SortExec with new children")
            .clone();
        // Our dynamic filter, execution metrics, sort concurrency and count of
        // partitions reading input are the state we need to reset.
        if let Some(filter) = &new_sort.filter {
            filter.read().expr().reset();
            new_sort.filter = Some(new_sort.create_filter());
        }
        new_sort.metrics_set = ExecutionPlanMetricsSet::new();
        new_sort.sort_concurrency = Arc::new(OnceLock::new());
        new_sort.partitions_reading_input = Arc::new(OnceLock::new());

        Ok(Arc::new(new_sort))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        trace!(
            "Start SortExec::execute for partition {} of context session_id {} and task_id {:?}",
            partition,
            context.session_id(),
            context.task_id()
        );

        let mut input = self.input.execute(partition, Arc::clone(&context))?;

        let execution_options = &context.session_config().options().execution;

        trace!("End SortExec's input.execute for partition: {partition}");

        let sort_satisfied = self
            .input
            .equivalence_properties()
            .ordering_satisfy(self.expr.clone())?;

        match (sort_satisfied, self.fetch.as_ref()) {
            (true, Some(fetch)) => Ok(Box::pin(LimitStream::new(
                input,
                0,
                Some(*fetch),
                BaselineMetrics::new(&self.metrics_set, partition),
            ))),
            (true, None) => Ok(input),
            // `TopK` requires `k > 0`. `LIMIT 0` is normally removed by the
            // logical optimizer, but a `SortExec` with `fetch = Some(0)` can
            // still reach execution, for example when the logical optimizer
            // is disabled or the plan is built directly.
            (false, Some(0)) => Ok(Box::pin(EmptyRecordBatchStream::new(self.schema()))),
            (false, Some(fetch)) => {
                let filter = self.filter.clone();
                let mut topk = TopK::try_new(
                    partition,
                    input.schema(),
                    self.common_sort_prefix.clone(),
                    self.expr.clone(),
                    *fetch,
                    context.session_config().batch_size(),
                    context.runtime_env(),
                    &self.metrics_set,
                    Arc::clone(&unwrap_or_internal_err!(filter)),
                )?;
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    futures::stream::once(async move {
                        while let Some(batch) = input.next().await {
                            let batch = batch?;
                            topk.insert_batch(batch)?;
                            if topk.finished {
                                break;
                            }
                        }
                        drop(input);
                        topk.emit()
                    })
                    .try_flatten(),
                )))
            }
            (false, None) => {
                let mut sorter = ExternalSorter::new(
                    partition,
                    input.schema(),
                    self.expr.clone(),
                    context.session_config().batch_size(),
                    execution_options.sort_spill_reservation_bytes,
                    execution_options.sort_in_place_threshold_bytes,
                    context.session_config().spill_compression(),
                    &self.metrics_set,
                    context.runtime_env(),
                )?
                .with_partitions_reading_input(Arc::clone(
                    self.partitions_reading_input.get_or_init(|| {
                        Arc::new(AtomicUsize::new(
                            self.input.output_partitioning().partition_count(),
                        ))
                    }),
                ));
                sorter.sort_concurrency = Arc::clone(&self.sort_concurrency);
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    futures::stream::once(async move {
                        while let Some(batch) = input.next().await {
                            let batch = match batch {
                                Ok(batch) => batch,
                                Err(error) => {
                                    sorter.abort_in_progress_spill().await;
                                    return Err(error);
                                }
                            };
                            if let Err(error) = sorter.insert_batch(batch).await {
                                sorter.abort_in_progress_spill().await;
                                return Err(error);
                            }
                        }
                        drop(input);
                        sorter.sort().await
                    })
                    .try_flatten(),
                )))
            }
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics_set.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        let child_partition = if self.preserve_partitioning() {
            partition
        } else {
            None
        };
        vec![ChildStats::At(child_partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let stats = input_stats[0].as_ref().clone();
        // With `preserve_partitioning`, the fetch applies to each partition.
        Ok(Arc::new(with_per_partition_fetch(
            stats,
            self.fetch,
            self.properties().output_partitioning().partition_count(),
            args,
        )?))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(SortExec::with_fetch(self, limit)))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        if self.fetch.is_none() {
            CardinalityEffect::Equal
        } else {
            CardinalityEffect::LowerEqual
        }
    }

    /// Tries to swap the projection with its input [`SortExec`]. If it can be done,
    /// it returns the new swapped version having the [`SortExec`] as the top plan.
    /// Otherwise, it returns None.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // If the projection does not narrow the schema, we should not try to push it down.
        if projection.expr().len() >= projection.input().schema().fields().len() {
            return Ok(None);
        }

        let Some(updated_exprs) = update_ordering(self.expr.clone(), projection.expr())?
        else {
            return Ok(None);
        };

        Ok(Some(Arc::new(
            SortExec::new(updated_exprs, make_with_child(projection, self.input())?)
                .with_fetch(self.fetch())
                .with_preserve_partitioning(self.preserve_partitioning()),
        )))
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &datafusion_common::config::ConfigOptions,
    ) -> Result<FilterDescription> {
        if phase != FilterPushdownPhase::Post {
            if self.fetch.is_some() {
                return Ok(FilterDescription::all_unsupported(
                    &parent_filters,
                    &self.children(),
                ));
            }
            return FilterDescription::from_children(parent_filters, &self.children());
        }

        // In Post phase: block parent filters when fetch is set,
        // but still push the TopK dynamic filter (self-filter).
        let mut child = if self.fetch.is_some() {
            ChildFilterDescription::all_unsupported(&parent_filters)
        } else {
            ChildFilterDescription::from_child(&parent_filters, self.input())?
        };

        if let Some(filter) = &self.filter
            && config.optimizer.enable_topk_dynamic_filter_pushdown
        {
            child = child.with_self_filter(filter.read().expr());
        }

        Ok(FilterDescription::new().with_child(child))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &datafusion_common::config::ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // For a plain sort (no fetch) we intercept any unsupported filters
        // by inserting a FilterExec below this Sort. Moving the filter below
        // Sort is safe because Sort preserves all rows.
        //
        // Why not fetch (TopK)?
        // A sort with fetch limits the number of output rows.  Inserting a
        // FilterExec *below* the TopK would change semantics.  A filter *above*
        // the TopK is supposed to post-filter its output (e.g. "take the top 10
        // rows, then keep only those with a > 5").  Pushing the filter below
        // Sort changes the meaning to "filter first, then take top 10", which
        // produces a different result.
        if self.fetch.is_some() {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        // Collect parent filters that were NOT successfully pushed to our child.
        let unsupported_filters: Vec<Arc<dyn PhysicalExpr>> = child_pushdown_result
            .parent_filters
            .iter()
            .filter(|&f| matches!(f.all(), PushedDown::No))
            .map(|f| Arc::clone(&f.filter))
            .collect();

        if unsupported_filters.is_empty() {
            // All filters were pushed — nothing extra to do.
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        // Build a single conjunctive predicate from the unsupported filters
        // and insert a FilterExec between this SortExec and its child.
        let predicate = datafusion_physical_expr::conjunction(unsupported_filters);
        let new_child =
            Arc::new(FilterExec::try_new(predicate, Arc::clone(self.input()))?)
                as Arc<dyn ExecutionPlan>;
        let new_sort = Arc::new(
            SortExec::new(self.expr.clone(), new_child)
                .with_fetch(self.fetch())
                .with_preserve_partitioning(self.preserve_partitioning()),
        ) as Arc<dyn ExecutionPlan>;

        Ok(FilterPushdownPropagation {
            filters: vec![PushedDown::Yes; child_pushdown_result.parent_filters.len()],
            updated_node: Some(new_sort),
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
        // `SortExec` is a compile error here until it is either serialized or
        // explicitly documented as not needing to be.
        let Self {
            input,
            expr,
            // Runtime metrics, not part of the plan shape.
            metrics_set: _,
            preserve_partitioning,
            fetch,
            // Derived from `input` and `expr` at construction time.
            common_sort_prefix: _,
            // Derived plan properties, recomputed on decode.
            cache: _,
            filter,
            // Execution state, initialized on the runtime polling the decoded plan.
            sort_concurrency: _,
            partitions_reading_input: _,
        } = self;
        let input = ctx.encode_child(input)?;
        let expr = expr
            .iter()
            .map(|sort_expr| {
                let sort_node = Box::new(protobuf::PhysicalSortExprNode {
                    expr: Some(Box::new(ctx.encode_expr(&sort_expr.expr)?)),
                    asc: !sort_expr.options.descending,
                    nulls_first: sort_expr.options.nulls_first,
                });
                Ok(protobuf::PhysicalExprNode {
                    expr_id: None,
                    expr_type: Some(protobuf::physical_expr_node::ExprType::Sort(
                        sort_node,
                    )),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let dynamic_filter = filter
            .as_ref()
            .map(|filter| {
                let df_expr: Arc<dyn PhysicalExpr> = filter.read().expr();
                ctx.encode_expr(&df_expr)
            })
            .transpose()?;
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Sort(Box::new(
                    protobuf::SortExecNode {
                        input: Some(Box::new(input)),
                        expr,
                        fetch: match fetch {
                            Some(n) => usize_to_wire(*n, "SortExec", "fetch")?,
                            None => -1, // no limit
                        },
                        preserve_partitioning: *preserve_partitioning,
                        dynamic_filter,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl SortExec {
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_common::utils::usize_from_wire;
        use datafusion_proto_models::protobuf;
        use protobuf::physical_expr_node::ExprType;
        let sort = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Sort,
            "SortExec",
        );
        // Destructure exhaustively so that a new field on `SortExecNode` is a
        // compile error here rather than a silently dropped field.
        let protobuf::SortExecNode {
            input,
            expr,
            fetch,
            preserve_partitioning,
            dynamic_filter,
        } = &**sort;
        let input = ctx.decode_required_child(input.as_deref(), "SortExec", "input")?;
        let input_schema = input.schema();
        let exprs = expr
            .iter()
            .map(|expr| {
                let Some(ExprType::Sort(sort_expr)) = expr.expr_type.as_ref() else {
                    return datafusion_common::internal_err!(
                        "SortExec expr must be a sort expression"
                    );
                };
                let expr_node = sort_expr.expr.as_deref().ok_or_else(|| {
                    internal_datafusion_err!(
                        "SortExec sort expression is missing its inner expr"
                    )
                })?;
                Ok(PhysicalSortExpr {
                    expr: ctx.decode_expr(expr_node, input_schema.as_ref())?,
                    options: arrow::compute::SortOptions {
                        descending: !sort_expr.asc,
                        nulls_first: sort_expr.nulls_first,
                    },
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let Some(ordering) = LexOrdering::new(exprs) else {
            return datafusion_common::internal_err!("SortExec requires an ordering");
        };
        let fetch = (*fetch >= 0)
            .then(|| usize_from_wire(*fetch, "SortExec", "fetch"))
            .transpose()?;
        let new_sort = SortExec::new(ordering, input)
            .with_fetch(fetch)
            .with_preserve_partitioning(*preserve_partitioning);

        let new_sort = if let Some(df_proto) = dynamic_filter {
            let df_expr =
                ctx.decode_expr(df_proto, new_sort.input().schema().as_ref())?;
            let df = (df_expr as Arc<dyn std::any::Any + Send + Sync>)
                .downcast::<DynamicFilterPhysicalExpr>()
                .map_err(|_| {
                    internal_datafusion_err!(
                        "SortExec dynamic_filter did not decode to a DynamicFilterPhysicalExpr"
                    )
                })?;
            new_sort.set_dynamic_filter(df)?
        } else {
            new_sort
        };

        Ok(Arc::new(new_sort))
    }
}

/// Field-level tests for the `try_to_proto` / `try_from_proto` hooks.
///
/// These sit next to the fields they cover so they rot when a field is added,
/// and they assert on the wire representation directly — `fetch`, in
/// particular, is not printed by `SortExec`'s `Debug` impl, which is how a
/// dropped `fetch` survived the central round-trip tests in #24165.
#[cfg(all(test, feature = "proto"))]
mod proto_tests {
    use super::*;
    use crate::proto::{ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx};
    use crate::proto_test_util::{
        StubPlanDecoder, StubPlanEncoder, UnreachablePlanDecoder, column_node,
        encoded_child_node, sort_expr_node, stub_child,
    };
    use arrow::compute::SortOptions;
    use datafusion_physical_expr::expressions::Column;
    use datafusion_proto_models::protobuf;

    /// A `SortExec` over `a ASC NULLS LAST` with the given fetch.
    fn sort_fixture(fetch: Option<usize>) -> SortExec {
        let input = stub_child();
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("a", 0)),
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        )])
        .unwrap();
        SortExec::new(ordering, input).with_fetch(fetch)
    }

    /// Encode `plan` with a stub encoder, returning the `SortExecNode`.
    fn encode(plan: &SortExec, encoder: &StubPlanEncoder) -> protobuf::SortExecNode {
        let ctx = ExecutionPlanEncodeCtx::new(encoder);
        let node = plan
            .try_to_proto(&ctx)
            .unwrap()
            .expect("SortExec should encode to Some(node)");
        match node.physical_plan_type {
            Some(protobuf::physical_plan_node::PhysicalPlanType::Sort(sort)) => *sort,
            other => panic!("expected a Sort node, got {other:?}"),
        }
    }

    /// A hand-built `SortExecNode` wrapped in its `PhysicalPlanNode`.
    fn sort_node(node: protobuf::SortExecNode) -> protobuf::PhysicalPlanNode {
        protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Sort(Box::new(node)),
            ),
        }
    }

    /// A decodable `SortExecNode`: one child, one sort key, no dynamic filter.
    fn decodable_node(fetch: i64, preserve_partitioning: bool) -> protobuf::SortExecNode {
        protobuf::SortExecNode {
            input: Some(Box::new(encoded_child_node())),
            expr: vec![sort_expr_node("a", 0, true, false)],
            fetch,
            preserve_partitioning,
            dynamic_filter: None,
        }
    }

    /// Decode `node`, returning the `SortExec`.
    fn decode(node: protobuf::SortExecNode, decoder: &StubPlanDecoder) -> Arc<SortExec> {
        let ctx = ExecutionPlanDecodeCtx::new(decoder);
        SortExec::try_from_proto(&sort_node(node), &ctx)
            .unwrap()
            .downcast_ref::<SortExec>()
            .expect("decoded plan should be a SortExec")
            .clone()
            .into()
    }

    #[test]
    fn try_to_proto_encodes_absent_fetch_as_negative_one() {
        let encoder = StubPlanEncoder::ok();
        let node = encode(&sort_fixture(None), &encoder);

        assert_eq!(node.fetch, -1);
        // No fetch means no TopK dynamic filter to carry either.
        assert_eq!(node.dynamic_filter, None);
        assert_eq!(encoder.plan_calls(), 1);
    }

    #[test]
    fn try_to_proto_encodes_present_fetch() {
        let encoder = StubPlanEncoder::ok();
        let node = encode(&sort_fixture(Some(10)), &encoder);

        assert_eq!(node.fetch, 10);
    }

    /// `Some(0)` must not collapse into the "absent" encoding: a `LIMIT 0`
    /// sort returns no rows, an unlimited one returns all of them.
    #[test]
    fn try_to_proto_distinguishes_zero_fetch_from_absent_fetch() {
        let encoder = StubPlanEncoder::ok();
        let node = encode(&sort_fixture(Some(0)), &encoder);

        assert_eq!(node.fetch, 0);
    }

    /// `usize::MAX` does not fit the signed wire field on a 64-bit target and
    /// must be rejected instead of wrapping to the `-1` "absent" encoding.
    #[test]
    #[cfg(target_pointer_width = "64")]
    fn try_to_proto_rejects_usize_max_fetch() {
        let encoder = StubPlanEncoder::ok();
        let ctx = ExecutionPlanEncodeCtx::new(&encoder);
        let err = sort_fixture(Some(usize::MAX))
            .try_to_proto(&ctx)
            .unwrap_err();

        assert_eq!(
            err.strip_backtrace(),
            format!(
                "Error during planning: SortExec: fetch value {} is out of range for the plan wire format",
                usize::MAX
            )
        );
    }

    #[test]
    fn try_to_proto_encodes_preserve_partitioning() {
        let encoder = StubPlanEncoder::ok();
        let plan = sort_fixture(None).with_preserve_partitioning(true);

        assert!(encode(&plan, &encoder).preserve_partitioning);
        assert!(
            !encode(&sort_fixture(None), &StubPlanEncoder::ok()).preserve_partitioning
        );
    }

    /// The wire format stores `asc`, the plan stores `descending`; the
    /// inversion has to survive both directions.
    #[test]
    fn try_to_proto_inverts_descending_into_asc() {
        let input = stub_child();
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("a", 0)),
            SortOptions {
                descending: true,
                nulls_first: true,
            },
        )])
        .unwrap();
        let encoder = StubPlanEncoder::ok();
        let node = encode(&SortExec::new(ordering, input), &encoder);

        let sort_expr = match node.expr[0].expr_type.as_ref().unwrap() {
            protobuf::physical_expr_node::ExprType::Sort(sort) => sort,
            other => panic!("expected a Sort expr node, got {other:?}"),
        };
        assert!(!sort_expr.asc);
        assert!(sort_expr.nulls_first);
    }

    /// A fetch turns the sort into a TopK, which produces a dynamic filter that
    /// has to ride along on the wire.
    #[test]
    fn try_to_proto_encodes_the_topk_dynamic_filter() {
        let encoder = StubPlanEncoder::ok();
        let node = encode(&sort_fixture(Some(3)), &encoder);

        assert!(node.dynamic_filter.is_some());
        // One call for the sort key, one for the dynamic filter.
        assert_eq!(encoder.expr_calls(), 2);
    }

    #[test]
    fn try_to_proto_propagates_child_encode_error() {
        let encoder = StubPlanEncoder::failing_on_plan(1);
        let ctx = ExecutionPlanEncodeCtx::new(&encoder);

        let err = sort_fixture(None).try_to_proto(&ctx).unwrap_err();
        assert!(err.to_string().contains("stub plan encode failure"));
    }

    #[test]
    fn try_to_proto_propagates_expr_encode_error() {
        let encoder = StubPlanEncoder::failing_on_expr(1);
        let ctx = ExecutionPlanEncodeCtx::new(&encoder);

        let err = sort_fixture(None).try_to_proto(&ctx).unwrap_err();
        assert!(err.to_string().contains("stub expr encode failure"));
    }

    #[test]
    fn try_from_proto_decodes_negative_fetch_as_absent() {
        let decoder = StubPlanDecoder::ok();
        let plan = decode(decodable_node(-1, false), &decoder);

        assert_eq!(plan.fetch(), None);
        assert_eq!(decoder.plan_calls(), 1);
        assert_eq!(decoder.expr_calls(), 1);
    }

    #[test]
    fn try_from_proto_decodes_zero_fetch_as_some_zero() {
        let decoder = StubPlanDecoder::ok();

        assert_eq!(decode(decodable_node(0, false), &decoder).fetch(), Some(0));
    }

    #[test]
    fn try_from_proto_decodes_present_fetch() {
        let decoder = StubPlanDecoder::ok();

        assert_eq!(decode(decodable_node(7, false), &decoder).fetch(), Some(7));
    }

    #[test]
    fn try_from_proto_restores_preserve_partitioning() {
        let decoder = StubPlanDecoder::ok();

        assert!(decode(decodable_node(-1, true), &decoder).preserve_partitioning());
        assert!(!decode(decodable_node(-1, false), &decoder).preserve_partitioning());
    }

    #[test]
    fn try_from_proto_restores_sort_options() {
        let decoder = StubPlanDecoder::ok();
        let mut node = decodable_node(-1, false);
        node.expr = vec![sort_expr_node("a", 0, false, true)];

        let plan = decode(node, &decoder);
        let sort_expr = plan.expr().first();
        assert!(sort_expr.options.descending);
        assert!(sort_expr.options.nulls_first);
    }

    #[test]
    fn try_from_proto_rejects_a_different_plan_variant() {
        let decoder = UnreachablePlanDecoder::new();
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);

        let err = SortExec::try_from_proto(&encoded_child_node(), &ctx).unwrap_err();
        assert!(err.to_string().contains("not a SortExec"));
    }

    #[test]
    fn try_from_proto_rejects_a_missing_input() {
        let decoder = UnreachablePlanDecoder::new();
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);
        let mut node = decodable_node(-1, false);
        node.input = None;

        let err = SortExec::try_from_proto(&sort_node(node), &ctx).unwrap_err();
        assert!(
            err.to_string()
                .contains("SortExec is missing required field 'input'")
        );
    }

    #[test]
    fn try_from_proto_rejects_a_non_sort_expression() {
        let decoder = StubPlanDecoder::ok();
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);
        let mut node = decodable_node(-1, false);
        node.expr = vec![column_node("a", 0)];

        let err = SortExec::try_from_proto(&sort_node(node), &ctx).unwrap_err();
        assert!(
            err.to_string()
                .contains("SortExec expr must be a sort expression")
        );
    }

    #[test]
    fn try_from_proto_rejects_an_empty_ordering() {
        let decoder = StubPlanDecoder::ok();
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);
        let mut node = decodable_node(-1, false);
        node.expr = vec![];

        let err = SortExec::try_from_proto(&sort_node(node), &ctx).unwrap_err();
        assert!(err.to_string().contains("SortExec requires an ordering"));
    }

    /// `dynamic_filter` is plan-owned state, not just another expression: the
    /// node has to come back as a `DynamicFilterPhysicalExpr`, and one holding
    /// anything else is rejected rather than quietly dropped. This is the
    /// decode-side counterpart of the encode test above.
    #[test]
    fn try_from_proto_rejects_a_dynamic_filter_of_the_wrong_type() {
        let decoder = StubPlanDecoder::ok();
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);
        let mut node = decodable_node(3, false);
        node.dynamic_filter = Some(column_node("a", 0));

        let err = SortExec::try_from_proto(&sort_node(node), &ctx).unwrap_err();
        assert!(err.to_string().contains(
            "SortExec dynamic_filter did not decode to a DynamicFilterPhysicalExpr"
        ));
        // The sort key and the dynamic filter both reached the codec.
        assert_eq!(decoder.expr_calls(), 2);
    }

    #[test]
    fn try_from_proto_propagates_child_decode_error() {
        let decoder = StubPlanDecoder::failing_on_plan(1);
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);

        let err = SortExec::try_from_proto(&sort_node(decodable_node(-1, false)), &ctx)
            .unwrap_err();
        assert!(err.to_string().contains("stub plan decode failure"));
    }

    #[test]
    fn try_from_proto_propagates_expr_decode_error() {
        let decoder = StubPlanDecoder::failing_on_expr(1);
        let ctx = ExecutionPlanDecodeCtx::new(&decoder);

        let err = SortExec::try_from_proto(&sort_node(decodable_node(-1, false)), &ctx)
            .unwrap_err();
        assert!(err.to_string().contains("stub expr decode failure"));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::task::{Context, Poll};

    use super::*;
    use crate::coalesce_partitions::CoalescePartitionsExec;
    use crate::empty::EmptyExec;
    use crate::execution_plan::Boundedness;
    use crate::expressions::col;
    use crate::filter_pushdown::{FilterPushdownPhase, PushedDown};
    use crate::statistics::StatisticsContext;
    use crate::test;
    use crate::test::TestMemoryExec;
    use crate::test::exec::{
        BlockingExec, TestStream, assert_strong_count_converges_to_zero,
    };
    use crate::test::{assert_is_pending, make_partition};
    use crate::{collect, collect_partitioned};

    use arrow::array::*;
    use arrow::compute::SortOptions;
    use arrow::datatypes::*;
    use async_trait::async_trait;
    use bytes::Bytes;
    use datafusion_common::ScalarValue;
    use datafusion_common::cast::as_primitive_array;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::stats::Precision;
    use datafusion_common::test_util::batches_to_string;
    use datafusion_execution::RecordBatchStream;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::disk_manager::DiskManagerBuilder;
    use datafusion_execution::memory_pool::{
        FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_execution::{
        AsyncSpillWriter, SpillFile, SpillWriter, TempFileFactory,
    };
    use datafusion_physical_expr::expressions::{CastExpr, Column, Literal};
    use datafusion_physical_expr::{DynamicFilterTracking, EquivalenceProperties};

    use datafusion_physical_expr_common::metrics::MetricValue;
    use futures::{FutureExt, Stream, TryStreamExt};
    use insta::assert_snapshot;
    use tokio::sync::Notify;

    /// Runs sharing a buffer address with different capacities, as FFI-imported
    /// slices do. <https://github.com/apache/datafusion/issues/27069>
    #[tokio::test]
    async fn sort_runs_sharing_address_with_different_capacities() -> Result<()> {
        use arrow::buffer::{Buffer, ScalarBuffer};
        use std::ptr::NonNull;

        let owner: Arc<Vec<i32>> = Arc::new((0..1024).rev().collect());
        let ptr = NonNull::new(owner.as_ptr().cast::<u8>().cast_mut()).unwrap();
        let batch = |len: usize| -> Result<RecordBatch> {
            // SAFETY: `owner` holds `len` values at `ptr`; the buffer keeps it alive.
            let buffer = unsafe {
                Buffer::from_custom_allocation(
                    ptr,
                    len * size_of::<i32>(),
                    Arc::clone(&owner) as _,
                )
            };
            let array = Int32Array::new(ScalarBuffer::new(buffer, 0, len), None);
            Ok(RecordBatch::try_from_iter([(
                "a",
                Arc::new(array) as ArrayRef,
            )])?)
        };
        // Smaller capacity first, so it is the first one seen for the address.
        let batches = vec![batch(16)?, batch(1024)?];
        let schema = batches[0].schema();
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let sort = SortExec::new(
            [PhysicalSortExpr::new_default(col("a", &schema)?)].into(),
            input,
        );
        // Keep each batch as its own run.
        let context = Arc::new(TaskContext::default().with_session_config(
            SessionConfig::new().with_sort_in_place_threshold_bytes(0),
        ));

        let output = collect(Arc::new(sort), context).await?;
        let values = output
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        let mut expected = (0..1024).chain(1008..1024).collect::<Vec<i32>>();
        expected.sort_unstable();
        assert_eq!(values, expected);
        Ok(())
    }

    #[tokio::test]
    async fn sort_run_records_compute_before_consumption() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "a",
            Arc::new(Int32Array::from_iter_values((0..4096).rev())) as ArrayRef,
        )])?;
        let sorter = ExternalSorter::new(
            0,
            batch.schema(),
            [PhysicalSortExpr::new_default(col("a", &batch.schema())?)].into(),
            1024,
            0,
            0,
            SpillCompression::Uncompressed,
            &ExecutionPlanMetricsSet::new(),
            Arc::new(RuntimeEnv::default()),
        )?;
        let elapsed_compute = sorter.metrics.baseline.elapsed_compute();
        for spawned in [false, true] {
            let reservation = sorter.reservation.new_empty();
            reservation.try_grow(get_reserved_bytes_for_record_batch(&batch)?)?;
            let before = elapsed_compute.value();
            let sort =
                sorter.sort_run(batch.clone(), reservation, None, sorter.batch_size)?;
            assert_eq!(elapsed_compute.value(), before);

            let stream = if spawned {
                ExternalSorter::prepare_sort_run(sort, Arc::new(Semaphore::new(1)))
                    .await?
            } else {
                sort.await?
            };
            assert!(elapsed_compute.value() > before);
            drop(stream);
        }
        Ok(())
    }

    #[tokio::test]
    async fn sort_preparation_holds_permit_and_releases_on_drop() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.acquire().await.unwrap();
        let started = Arc::new(Notify::new());
        let sort = {
            let started = Arc::clone(&started);
            async move {
                started.notify_one();
                futures::future::pending::<Result<SendableRecordBatchStream>>().await
            }
        };
        let mut preparation =
            ExternalSorter::prepare_sort_run(sort, Arc::clone(&permits)).boxed();
        assert_is_pending(&mut preparation);
        assert_eq!(Handle::current().metrics().num_alive_tasks(), 0);
        drop(held);
        assert_is_pending(&mut preparation);
        started.notified().await;
        assert_eq!(permits.available_permits(), 0);
        drop(preparation);
        let _permit =
            tokio::time::timeout(std::time::Duration::from_secs(10), permits.acquire())
                .await
                .expect("cancelled preparation must release its permit")
                .unwrap();
    }

    #[tokio::test]
    async fn sort_preparation_propagates_errors_and_releases_permit() {
        let permits = Arc::new(Semaphore::new(1));
        let sort = async { Err(internal_datafusion_err!("sort failed")) };
        let error = ExternalSorter::prepare_sort_run(sort, Arc::clone(&permits))
            .await
            .err()
            .expect("preparation must propagate the sort error");
        assert!(error.to_string().contains("sort failed"), "{error}");
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn sort_preparation_restores_run_order() -> Result<()> {
        let runs = [
            record_batch!(("a", Int32, [1]), ("payload", Utf8, ["first"]))?,
            record_batch!(("a", Int32, [1]), ("payload", Utf8, ["second"]))?,
        ];
        // Completed runs arrive in reverse order; the merge needs their input order.
        let jobs = runs
            .iter()
            .cloned()
            .enumerate()
            .rev()
            .map(|(index, batch)| {
                let stream = TestStream::new(vec![batch]);
                Ok((index, Box::pin(stream) as SendableRecordBatchStream))
            });
        let streams = ExternalSorter::collect_prepared_runs(
            runs.len(),
            futures::stream::iter(jobs),
        )
        .await?;
        assert_eq!(streams.len(), runs.len());
        for (stream, expected) in streams.into_iter().zip(runs) {
            assert_eq!(stream.try_collect::<Vec<_>>().await?, vec![expected]);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sort_execution_initializes_and_resets_concurrency() -> Result<()> {
        let batch = record_batch!(
            ("a", Int32, [2, 1, 2, 1]),
            ("payload", Utf8, ["b", "a", "d", "c"])
        )?;
        // Distinct payloads make equal-key ordering across runs observable.
        let runs = vec![batch.slice(0, 2), batch.slice(2, 2)];
        let input =
            TestMemoryExec::try_new_exec(&[runs.clone(), runs], batch.schema(), None)?;
        let sort = SortExec::new(
            [PhysicalSortExpr::new_default(col("a", &batch.schema())?)].into(),
            input,
        )
        .with_preserve_partitioning(true);
        let context = Arc::new(TaskContext::default().with_session_config(
            SessionConfig::new().with_sort_in_place_threshold_bytes(0),
        ));

        // Execution must initialize the cell owned by the plan, not a private sorter cell.
        let output =
            collect_partitioned(Arc::new(sort.clone()), Arc::clone(&context)).await?;
        let expected = record_batch!(
            ("a", Int32, [1, 1, 2, 2]),
            ("payload", Utf8, ["a", "c", "b", "d"])
        )?;
        assert_eq!(output.len(), 2);
        for partition in output {
            assert_eq!(concat_batches(&batch.schema(), &partition)?, expected);
        }
        assert!(sort.sort_concurrency.get().is_some());
        let reset = Arc::new(sort.clone()).reset_state()?;
        assert!(
            reset
                .downcast_ref::<SortExec>()
                .unwrap()
                .sort_concurrency
                .get()
                .is_none()
        );

        Ok(())
    }

    #[derive(Default)]
    struct PendingWriteState {
        write_started: Notify,
        resume_write: Notify,
        aborted: Notify,
        abort_count: AtomicUsize,
        files_created: AtomicUsize,
        files_finished: AtomicUsize,
        live_files: AtomicUsize,
        pause_file: usize,
        fail_write: bool,
    }

    struct PendingWriteTempFileFactory {
        state: Arc<PendingWriteState>,
    }

    impl TempFileFactory for PendingWriteTempFileFactory {
        fn create_temp_file(&self, _description: &str) -> Result<Arc<dyn SpillFile>> {
            self.state.live_files.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(Arc::new(PendingWriteSpillFile {
                state: Arc::clone(&self.state),
                pause: self
                    .state
                    .files_created
                    .fetch_add(1, AtomicOrdering::Relaxed)
                    == self.state.pause_file,
            }))
        }
    }

    struct PendingWriteSpillFile {
        state: Arc<PendingWriteState>,
        pause: bool,
    }

    impl Drop for PendingWriteSpillFile {
        fn drop(&mut self) {
            self.state.live_files.fetch_sub(1, AtomicOrdering::Relaxed);
        }
    }

    #[async_trait]
    impl SpillFile for PendingWriteSpillFile {
        fn path(&self) -> Option<&Path> {
            None
        }

        fn size(&self) -> Option<u64> {
            Some(0)
        }

        fn read_stream(
            &self,
        ) -> Result<Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>> {
            Ok(Box::pin(futures::stream::empty()))
        }

        fn open_writer(&self) -> Result<Box<dyn SpillWriter>> {
            datafusion_common::not_impl_err!(
                "test backend only supports asynchronous writes"
            )
        }

        async fn open_async_writer(&self) -> Result<Box<dyn AsyncSpillWriter>> {
            Ok(Box::new(PendingWriteWriter {
                state: Arc::clone(&self.state),
                pause: self.pause,
            }))
        }
    }

    struct PendingWriteWriter {
        state: Arc<PendingWriteState>,
        pause: bool,
    }

    #[async_trait]
    impl AsyncSpillWriter for PendingWriteWriter {
        async fn write_all(&mut self, _data: Bytes) -> Result<()> {
            if std::mem::take(&mut self.pause) {
                self.state.write_started.notify_one();
                self.state.resume_write.notified().await;
                if self.state.fail_write {
                    return datafusion_common::exec_err!("injected spill write failure");
                }
            }
            Ok(())
        }

        async fn finish(&mut self) -> Result<()> {
            self.state
                .files_finished
                .fetch_add(1, AtomicOrdering::Relaxed);
            Ok(())
        }

        async fn abort(&mut self) -> Result<()> {
            self.state.abort_count.fetch_add(1, AtomicOrdering::Relaxed);
            self.state.aborted.notify_one();
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    pub struct SortedUnboundedExec {
        schema: Schema,
        batch_size: u64,
        cache: Arc<PlanProperties>,
    }

    impl DisplayAs for SortedUnboundedExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
            match t {
                DisplayFormatType::Default
                | DisplayFormatType::Verbose
                | DisplayFormatType::TreeRender => write!(f, "UnboundableExec").unwrap(),
            }
            Ok(())
        }
    }

    impl SortedUnboundedExec {
        fn compute_properties(schema: SchemaRef) -> PlanProperties {
            let mut eq_properties = EquivalenceProperties::new(schema);
            eq_properties.add_ordering([PhysicalSortExpr::new_default(Arc::new(
                Column::new("c1", 0),
            ))]);
            PlanProperties::new(
                eq_properties,
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Unbounded {
                    requires_infinite_memory: false,
                },
            )
        }
    }

    impl ExecutionPlan for SortedUnboundedExec {
        fn name(&self) -> &'static str {
            Self::static_name()
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.cache
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn replace_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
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
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            Ok(Box::pin(SortedUnboundedStream {
                schema: Arc::new(self.schema.clone()),
                batch_size: self.batch_size,
                offset: 0,
            }))
        }
    }

    #[derive(Debug)]
    pub struct SortedUnboundedStream {
        schema: SchemaRef,
        batch_size: u64,
        offset: u64,
    }

    impl Stream for SortedUnboundedStream {
        type Item = Result<RecordBatch>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            let batch = SortedUnboundedStream::create_record_batch(
                Arc::clone(&self.schema),
                self.offset,
                self.batch_size,
            );
            self.offset += self.batch_size;
            Poll::Ready(Some(Ok(batch)))
        }
    }

    impl RecordBatchStream for SortedUnboundedStream {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    impl SortedUnboundedStream {
        fn create_record_batch(
            schema: SchemaRef,
            offset: u64,
            batch_size: u64,
        ) -> RecordBatch {
            let values = (0..batch_size).map(|i| offset + i).collect::<Vec<_>>();
            let array = UInt64Array::from(values);
            let array_ref: ArrayRef = Arc::new(array);
            RecordBatch::try_new(schema, vec![array_ref]).unwrap()
        }
    }

    #[tokio::test]
    async fn test_in_mem_sort() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let partitions = 4;
        let csv = test::scan_partitioned(partitions);
        let schema = csv.schema();

        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: col("i", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            Arc::new(CoalescePartitionsExec::new(csv)),
        ));

        let result = collect(sort_exec, Arc::clone(&task_ctx)).await?;

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].num_rows(), 400);
        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[rstest::rstest]
    #[case::no_headroom(0, 128)]
    #[case::reserved_headroom_chunked(256 * 1024, 47)]
    fn test_spill_wide_dictionary_keys(
        #[case] merge_headroom: usize,
        #[case] batch_size: usize,
        #[values(false, true)] multithreaded: bool,
        #[values(false, true)] run_end_encoded: bool,
    ) -> Result<()> {
        const KEY_COLUMNS: usize = 32;
        const VALUE_COUNT: usize = 32;
        const ROWS_PER_BATCH: usize = 128;
        const BATCH_COUNT: usize = 32;
        // Row-format merge keys expand these compact dictionaries enough to
        // exhaust the pool if all buffered runs are merged before spilling.
        let values = (0..VALUE_COUNT)
            .map(|i| format!("{i:04}{}", "x".repeat(64)))
            .collect::<Vec<_>>();
        let keys = (0..KEY_COLUMNS)
            .map(|column| {
                Arc::new(DictionaryArray::<UInt32Type>::from_iter(
                    (0..ROWS_PER_BATCH)
                        .map(|row| Some(values[(row + column) % VALUE_COUNT].as_str())),
                )) as ArrayRef
            })
            .collect::<Vec<_>>();
        let batches = (0..BATCH_COUNT)
            .map(|batch| {
                let start = batch * ROWS_PER_BATCH;
                let mut columns = keys.clone();
                columns[1] = Arc::new(DictionaryArray::<UInt32Type>::from_iter(
                    (0..ROWS_PER_BATCH).map(|row| {
                        Some(values[(row / VALUE_COUNT + batch) % VALUE_COUNT].as_str())
                    }),
                ));
                if run_end_encoded {
                    let run_ends =
                        Int32Array::from_iter_values(1..=ROWS_PER_BATCH as i32);
                    for column in &mut columns {
                        *column = Arc::new(RunArray::<Int32Type>::try_new(
                            &run_ends,
                            column.as_ref(),
                        )?);
                    }
                }
                columns.push(Arc::new(Int64Array::from_iter_values(
                    (start..start + ROWS_PER_BATCH).rev().map(|id| id as i64),
                )));
                RecordBatch::try_from_iter(
                    columns
                        .into_iter()
                        .enumerate()
                        .map(|(i, array)| (format!("c{i}"), array)),
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = batches[0].schema();
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let expressions = (0..=KEY_COLUMNS)
            .map(|i| {
                PhysicalSortExpr::new_default(Arc::new(Column::new(&format!("c{i}"), i)))
            })
            .collect::<Vec<_>>();
        let sort = Arc::new(SortExec::new(LexOrdering::new(expressions).unwrap(), input));
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(4 * 1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .with_max_spill_merge_fan_in(2)
            .build_arc()?;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(
                    SessionConfig::new()
                        .with_batch_size(batch_size)
                        .with_sort_spill_reservation_bytes(merge_headroom),
                )
                .with_runtime(runtime),
        );
        let mut builder = if multithreaded {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(2);
            builder
        } else {
            tokio::runtime::Builder::new_current_thread()
        };
        let executor = builder.enable_all().build()?;
        let output = executor.block_on(collect(
            Arc::clone(&sort) as Arc<dyn ExecutionPlan>,
            task_ctx,
        ))?;
        assert_eq!(output[0].schema(), schema);
        let decoded = output
            .iter()
            .map(|batch| {
                RecordBatch::try_from_iter(
                    batch
                        .columns()
                        .iter()
                        .enumerate()
                        .map(|(i, array)| {
                            let array = if i < KEY_COLUMNS {
                                arrow::compute::cast(array, &DataType::Utf8)
                            } else {
                                Ok(Arc::clone(array))
                            };
                            array.map(|array| (format!("c{i}"), array))
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let actual = concat_batches(&decoded[0].schema(), &decoded)?;
        let key_index =
            |id: usize| (ROWS_PER_BATCH - 1 - id % ROWS_PER_BATCH) % VALUE_COUNT;
        let second_key_index = |id: usize| {
            ((ROWS_PER_BATCH - 1 - id % ROWS_PER_BATCH) / VALUE_COUNT
                + id / ROWS_PER_BATCH)
                % VALUE_COUNT
        };
        let mut ids = (0..ROWS_PER_BATCH * BATCH_COUNT).collect::<Vec<_>>();
        ids.sort_by_key(|&id| (key_index(id), second_key_index(id), id));
        let mut expected = (0..KEY_COLUMNS)
            .map(|column| {
                Arc::new(StringArray::from_iter_values(ids.iter().map(|&id| {
                    let index = if column == 1 {
                        second_key_index(id)
                    } else {
                        (key_index(id) + column) % VALUE_COUNT
                    };
                    values[index].as_str()
                }))) as ArrayRef
            })
            .collect::<Vec<_>>();
        expected.push(Arc::new(Int64Array::from_iter_values(
            ids.into_iter().map(|id| id as i64),
        )));
        assert_eq!(actual, RecordBatch::try_new(actual.schema(), expected)?);
        assert!(sort.metrics().unwrap().spill_count().unwrap_or(0) > 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Single-column run coalescing: many small batches above a tiny in-place
    /// threshold (with ample memory, so no spill) must still produce a correct
    /// total order, including NULLs.
    #[tokio::test]
    async fn test_in_mem_sort_coalesced_runs() -> Result<()> {
        // Tiny in-place threshold forces the sort-then-merge path and, for a
        // single column, the coalescing branch. Ample memory => no spill.
        let task_ctx = Arc::new(
            TaskContext::default().with_session_config(
                SessionConfig::new()
                    .with_batch_size(64)
                    .with_sort_in_place_threshold_bytes(1024),
            ),
        );

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));

        // Build many small batches of shuffled values with interspersed NULLs,
        // so coalescing produces several multi-row runs that must be merged.
        let num_batches = 40;
        let rows_per_batch = 50;
        let mut all_values: Vec<Option<i32>> = Vec::new();
        let mut batches = Vec::with_capacity(num_batches);
        for b in 0..num_batches {
            let mut col_values: Vec<Option<i32>> = Vec::with_capacity(rows_per_batch);
            for r in 0..rows_per_batch {
                let idx = (b * rows_per_batch + r) as i64;
                // Deterministic scramble to avoid any pre-existing ordering.
                let scrambled = ((idx.wrapping_mul(2_654_435_761)) % 1000) as i32;
                let v = if idx % 7 == 0 { None } else { Some(scrambled) };
                col_values.push(v);
                all_values.push(v);
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(col_values))],
            )?;
            batches.push(batch);
        }
        let total_rows = num_batches * rows_per_batch;

        let options = SortOptions::default();
        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: col("a", &schema)?,
                options,
            }]
            .into(),
            TestMemoryExec::try_new_exec(
                std::slice::from_ref(&batches),
                Arc::clone(&schema),
                None,
            )?,
        ));

        let result = collect(
            Arc::clone(&sort_exec) as Arc<dyn ExecutionPlan>,
            Arc::clone(&task_ctx),
        )
        .await?;

        // Flatten the sorted output.
        let mut got: Vec<Option<i32>> = Vec::with_capacity(total_rows);
        for batch in &result {
            let arr = as_primitive_array::<Int32Type>(batch.column(0))?;
            for i in 0..arr.len() {
                got.push(if arr.is_null(i) {
                    None
                } else {
                    Some(arr.value(i))
                });
            }
        }
        assert_eq!(got.len(), total_rows, "row count must be preserved");

        // Reference: sort the original values with the same semantics
        // (ascending, NULLs first per SortOptions::default()).
        let mut expected = all_values.clone();
        expected.sort_by(|a, b| match (a, b) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less, // nulls_first
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(x), Some(y)) => x.cmp(y),
        });

        assert_eq!(
            got, expected,
            "coalesced-run sort output must be totally ordered"
        );
        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_spill() -> Result<()> {
        // trigger spill w/ 100 batches
        let session_config = SessionConfig::new();
        let sort_spill_reservation_bytes = session_config
            .options()
            .execution
            .sort_spill_reservation_bytes;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(sort_spill_reservation_bytes + 12288, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config)
                .with_runtime(runtime),
        );

        // The input has 100 partitions, each partition has a batch containing 100 rows.
        // Each row has a single Int32 column with values 0..100. The total size of the
        // input is roughly 40000 bytes.
        let partitions = 100;
        let input = test::scan_partitioned(partitions);
        let schema = input.schema();

        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: col("i", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            Arc::new(CoalescePartitionsExec::new(input)),
        ));

        let result = collect(
            Arc::clone(&sort_exec) as Arc<dyn ExecutionPlan>,
            Arc::clone(&task_ctx),
        )
        .await?;

        assert_eq!(result.len(), 2);

        // Now, validate metrics
        let metrics = sort_exec.metrics().unwrap();

        assert_eq!(metrics.output_rows().unwrap(), 10000);
        assert!(metrics.elapsed_compute().unwrap() > 0);

        let spill_count = metrics.spill_count().unwrap();
        let spilled_rows = metrics.spilled_rows().unwrap();
        let spilled_bytes = metrics.spilled_bytes().unwrap();
        // Processing 40000 bytes of data using 12288 bytes of memory requires 3 spills
        // unless we do something really clever. It will spill roughly 9000+ rows and 36000
        // bytes. We leave a little wiggle room for the actual numbers.
        assert!((3..=10).contains(&spill_count));
        assert!((9000..=10000).contains(&spilled_rows));
        assert!((38000..=44000).contains(&spilled_bytes));

        let columns = result[0].columns();

        let i = as_primitive_array::<Int32Type>(&columns[0])?;
        assert_eq!(i.value(0), 0);
        assert_eq!(i.value(i.len() - 1), 81);
        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_batch_reservation_error() -> Result<()> {
        // Pick a memory limit and sort_spill_reservation that make the first batch reservation fail.
        let merge_reservation: usize = 0; // Set to 0 for simplicity

        let session_config =
            SessionConfig::new().with_sort_spill_reservation_bytes(merge_reservation);

        let plan = test::scan_partitioned(1);

        // Read the first record batch to determine the actual memory requirement
        let expected_batch_reservation = {
            let temp_ctx = Arc::new(TaskContext::default());
            let mut stream = plan.execute(0, Arc::clone(&temp_ctx))?;
            let first_batch = stream.next().await.unwrap()?;
            get_reserved_bytes_for_record_batch(&first_batch)?
        };

        // Set memory limit just short of what we need
        let memory_limit: usize = expected_batch_reservation + merge_reservation - 1;

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config)
                .with_runtime(runtime),
        );

        // Verify that our memory limit is insufficient
        {
            let mut stream = plan.execute(0, Arc::clone(&task_ctx))?;
            let first_batch = stream.next().await.unwrap()?;
            let batch_reservation = get_reserved_bytes_for_record_batch(&first_batch)?;

            assert_eq!(batch_reservation, expected_batch_reservation);
            assert!(memory_limit < (merge_reservation + batch_reservation));
        }

        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr::new_default(col("i", &plan.schema())?)].into(),
            plan,
        ));

        let result = collect(Arc::clone(&sort_exec) as _, Arc::clone(&task_ctx)).await;

        let err = result.unwrap_err();
        assert!(
            matches!(err, DataFusionError::Context(..)),
            "Assertion failed: expected a Context error, but got: {err:?}"
        );

        // Assert that the context error is wrapping a resources exhausted error.
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "Assertion failed: expected a ResourcesExhausted error, but got: {err:?}"
        );

        // Verify external sorter error message when resource is exhausted
        let config_vector = vec![
            "datafusion.runtime.memory_limit",
            "datafusion.execution.sort_spill_reservation_bytes",
        ];
        let error_message = err.message().to_string();
        for config in config_vector.into_iter() {
            assert!(
                error_message.as_str().contains(config),
                "Config: '{}' should be contained in error message: {}.",
                config,
                error_message.as_str()
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_spill_short_utf8_keys_with_disk_quota() -> Result<()> {
        const ROWS: usize = 4096;
        const ROWS_PER_BATCH: usize = 4;
        const KEYS: [&str; 4] = [
            "key-000000000003",
            "key-000000000000",
            "key-000000000002",
            "key-000000000001",
        ];
        let batches = (0..ROWS / ROWS_PER_BATCH)
            .map(|batch| {
                let start = batch * ROWS_PER_BATCH;
                RecordBatch::try_from_iter([
                    (
                        "key",
                        Arc::new(StringArray::from_iter_values(
                            (start..start + ROWS_PER_BATCH)
                                .map(|id| KEYS[id % KEYS.len()]),
                        )) as ArrayRef,
                    ),
                    (
                        "id",
                        Arc::new(Int64Array::from_iter_values(
                            (start..start + ROWS_PER_BATCH).map(|id| id as i64),
                        )) as ArrayRef,
                    ),
                ])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = batches[0].schema();
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let sort = Arc::new(SortExec::new(
            [
                PhysicalSortExpr::new_default(col("key", &schema)?),
                PhysicalSortExpr::new_default(col("id", &schema)?),
            ]
            .into(),
            input,
        ));
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(256 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .with_max_spill_merge_fan_in(2)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_max_temp_directory_size(300 * 1024),
            )
            .build_arc()?;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_runtime(Arc::clone(&runtime))
                .with_session_config(
                    SessionConfig::new()
                        .with_batch_size(128)
                        .with_sort_in_place_threshold_bytes(0)
                        .with_sort_spill_reservation_bytes(120 * 1024),
                ),
        );
        let output = collect(Arc::clone(&sort) as _, task_ctx).await?;
        let mut ids = (0..ROWS).collect::<Vec<_>>();
        ids.sort_by_key(|&id| (KEYS[id % KEYS.len()], id));
        let expected = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from_iter_values(
                    ids.iter().map(|&id| KEYS[id % KEYS.len()]),
                )),
                Arc::new(Int64Array::from_iter_values(
                    ids.into_iter().map(|id| id as i64),
                )),
            ],
        )?;
        assert_eq!(concat_batches(&schema, &output)?, expected);
        assert!(sort.metrics().unwrap().spill_count().unwrap_or(0) > 0);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(runtime.disk_manager.used_disk_space(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_sort_spill_utf8_strings() -> Result<()> {
        let session_config = SessionConfig::new()
            .with_batch_size(100)
            .with_sort_in_place_threshold_bytes(20 * 1024)
            .with_sort_spill_reservation_bytes(100 * 1024);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(500 * 1024, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config)
                .with_runtime(runtime),
        );

        // The input has 200 partitions, each partition has a batch containing 100 rows.
        // Each row has a single Utf8 column, the Utf8 string values are roughly 42 bytes.
        // The total size of the input is roughly 820 KB.
        let input = test::scan_partitioned_utf8(200);
        let schema = input.schema();

        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: col("i", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            Arc::new(CoalescePartitionsExec::new(input)),
        ));

        let result = collect(Arc::clone(&sort_exec) as _, Arc::clone(&task_ctx)).await?;

        let num_rows = result.iter().map(|batch| batch.num_rows()).sum::<usize>();
        assert_eq!(num_rows, 20000);

        // Now, validate metrics
        let metrics = sort_exec.metrics().unwrap();

        assert_eq!(metrics.output_rows().unwrap(), 20000);
        assert!(metrics.elapsed_compute().unwrap() > 0);

        let spill_count = metrics.spill_count().unwrap();
        let spilled_rows = metrics.spilled_rows().unwrap();
        let spilled_bytes = metrics.spilled_bytes().unwrap();

        // This test case is processing 840KB of data using 400KB of memory. Note
        // that buffered batches can't be dropped until all sorted batches are
        // generated, so we can only buffer `sort_spill_reservation_bytes` of sorted
        // batches.
        // The number of spills is roughly calculated as:
        //  `number_of_batches / (sort_spill_reservation_bytes / batch_size)`

        // If this assertion fail with large spill count, make sure the following
        // case does not happen:
        // During external sorting, one sorted run should be spilled to disk in a
        // single file, due to memory limit we might need to append to the file
        // multiple times to spill all the data. Make sure we're not writing each
        // appending as a separate file.
        assert!((4..=8).contains(&spill_count));
        assert!((15000..=20000).contains(&spilled_rows));
        assert!((900000..=1000000).contains(&spilled_bytes));

        // Verify that the result is sorted
        let concated_result = concat_batches(&schema, &result)?;
        let columns = concated_result.columns();
        let string_array = as_string_array(&columns[0]);
        for i in 0..string_array.len() - 1 {
            assert!(string_array.value(i) <= string_array.value(i + 1));
        }

        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_fetch_memory_calculation() -> Result<()> {
        // This test mirrors down the size from the example above.
        let avg_batch_size = 400;
        let partitions = 4;

        // A tuple of (fetch, expect_spillage)
        let test_options = vec![
            // Since we don't have a limit (and the memory is less than the total size of
            // all the batches we are processing, we expect it to spill.
            (None, true),
            // When we have a limit however, the buffered size of batches should fit in memory
            // since it is much lower than the total size of the input batch.
            (Some(1), false),
        ];

        for (fetch, expect_spillage) in test_options {
            let session_config = SessionConfig::new();
            let sort_spill_reservation_bytes = session_config
                .options()
                .execution
                .sort_spill_reservation_bytes;

            let runtime = RuntimeEnvBuilder::new()
                .with_memory_limit(
                    sort_spill_reservation_bytes + avg_batch_size * (partitions - 1),
                    1.0,
                )
                .build_arc()?;
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_runtime(runtime)
                    .with_session_config(session_config),
            );

            let csv = test::scan_partitioned(partitions);
            let schema = csv.schema();

            let sort_exec = Arc::new(
                SortExec::new(
                    [PhysicalSortExpr {
                        expr: col("i", &schema)?,
                        options: SortOptions::default(),
                    }]
                    .into(),
                    Arc::new(CoalescePartitionsExec::new(csv)),
                )
                .with_fetch(fetch),
            );

            let result =
                collect(Arc::clone(&sort_exec) as _, Arc::clone(&task_ctx)).await?;
            assert_eq!(result.len(), 1);

            let metrics = sort_exec.metrics().unwrap();
            let did_it_spill = metrics.spill_count().unwrap_or(0) > 0;
            assert_eq!(did_it_spill, expect_spillage, "with fetch: {fetch:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_sort_memory_reduction_per_batch() -> Result<()> {
        // This test verifies that memory reservation is reduced for every batch emitted
        // during the sort process. This is important to ensure we don't hold onto
        // memory longer than necessary.

        // Create a large enough batch that will be split into multiple output batches
        let batch_size = 50; // Small batch size to force multiple output batches
        let num_rows = 1000; // Create enough data for multiple batches

        let task_ctx = Arc::new(
            TaskContext::default().with_session_config(
                SessionConfig::new()
                    .with_batch_size(batch_size)
                    .with_sort_in_place_threshold_bytes(usize::MAX), // Ensure we don't concat batches
            ),
        );

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        // Create unsorted data
        let mut values: Vec<i32> = (0..num_rows).collect();
        values.reverse();

        let input_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )?;

        let batches = vec![input_batch];

        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: Arc::new(Column::new("a", 0)),
                options: SortOptions::default(),
            }]
            .into(),
            TestMemoryExec::try_new_exec(
                std::slice::from_ref(&batches),
                Arc::clone(&schema),
                None,
            )?,
        ));

        let mut stream = sort_exec.execute(0, Arc::clone(&task_ctx))?;

        let mut previous_reserved = task_ctx.runtime_env().memory_pool.reserved();
        let mut batch_count = 0;

        // Collect batches and verify memory is reduced with each batch
        while let Some(result) = stream.next().await {
            let batch = result?;
            batch_count += 1;

            // Verify we got a non-empty batch
            assert!(batch.num_rows() > 0, "Batch should not be empty");

            let current_reserved = task_ctx.runtime_env().memory_pool.reserved();

            // After the first batch, memory should be reducing or staying the same
            // (it should not increase as we emit batches)
            if batch_count > 1 {
                assert!(
                    current_reserved <= previous_reserved,
                    "Memory reservation should decrease or stay same as batches are emitted. \
                     Batch {batch_count}: previous={previous_reserved}, current={current_reserved}"
                );
            }

            previous_reserved = current_reserved;
        }

        assert!(
            batch_count > 1,
            "Expected multiple batches to be emitted, got {batch_count}"
        );

        // Verify all memory is returned at the end
        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "All memory should be returned after consuming all batches"
        );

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
            Arc::new(vec![3, 2, 1].into_iter().map(Some).collect::<UInt64Array>());

        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![data])?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;

        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: col("field_name", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            input,
        ));

        let result: Vec<RecordBatch> = collect(sort_exec, task_ctx).await?;

        let expected_data: ArrayRef =
            Arc::new(vec![1, 2, 3].into_iter().map(Some).collect::<UInt64Array>());
        let expected_batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![expected_data])?;

        // Data is correct
        assert_eq!(&vec![expected_batch], &result);

        // explicitly ensure the metadata is present
        assert_eq!(result[0].schema().fields()[0].metadata(), &field_metadata);
        assert_eq!(result[0].schema().metadata(), &schema_metadata);

        Ok(())
    }

    #[tokio::test]
    async fn test_lex_sort_by_mixed_types() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new(
                "b",
                DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
                true,
            ),
        ]));

        // define data.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(2), None, Some(1), Some(2)])),
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(3)]),
                    Some(vec![Some(1)]),
                    Some(vec![Some(6), None]),
                    Some(vec![Some(5)]),
                ])),
            ],
        )?;

        let sort_exec = Arc::new(SortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: SortOptions {
                        descending: false,
                        nulls_first: true,
                    },
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: SortOptions {
                        descending: true,
                        nulls_first: false,
                    },
                },
            ]
            .into(),
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?,
        ));

        assert_eq!(DataType::Int32, *sort_exec.schema().field(0).data_type());
        assert_eq!(
            DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
            *sort_exec.schema().field(1).data_type()
        );

        let result: Vec<RecordBatch> =
            collect(Arc::clone(&sort_exec) as Arc<dyn ExecutionPlan>, task_ctx).await?;
        let metrics = sort_exec.metrics().unwrap();
        assert!(metrics.elapsed_compute().unwrap() > 0);
        assert_eq!(metrics.output_rows().unwrap(), 4);
        assert_eq!(result.len(), 1);

        let expected = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![None, Some(1), Some(2), Some(2)])),
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(1)]),
                    Some(vec![Some(6), None]),
                    Some(vec![Some(5)]),
                    Some(vec![Some(3)]),
                ])),
            ],
        )?;

        assert_eq!(expected, result[0]);

        Ok(())
    }

    #[tokio::test]
    async fn test_lex_sort_by_float() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float64, true),
        ]));

        // define data.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Float32Array::from(vec![
                    Some(f32::NAN),
                    None,
                    None,
                    Some(f32::NAN),
                    Some(1.0_f32),
                    Some(1.0_f32),
                    Some(2.0_f32),
                    Some(3.0_f32),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(200.0_f64),
                    Some(20.0_f64),
                    Some(10.0_f64),
                    Some(100.0_f64),
                    Some(f64::NAN),
                    None,
                    None,
                    Some(f64::NAN),
                ])),
            ],
        )?;

        let sort_exec = Arc::new(SortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: SortOptions {
                        descending: true,
                        nulls_first: true,
                    },
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                },
            ]
            .into(),
            TestMemoryExec::try_new_exec(&[vec![batch]], schema, None)?,
        ));

        assert_eq!(DataType::Float32, *sort_exec.schema().field(0).data_type());
        assert_eq!(DataType::Float64, *sort_exec.schema().field(1).data_type());

        let result: Vec<RecordBatch> =
            collect(Arc::clone(&sort_exec) as Arc<dyn ExecutionPlan>, task_ctx).await?;
        let metrics = sort_exec.metrics().unwrap();
        assert!(metrics.elapsed_compute().unwrap() > 0);
        assert_eq!(metrics.output_rows().unwrap(), 8);
        assert_eq!(result.len(), 1);

        let columns = result[0].columns();

        assert_eq!(DataType::Float32, *columns[0].data_type());
        assert_eq!(DataType::Float64, *columns[1].data_type());

        let a = as_primitive_array::<Float32Type>(&columns[0])?;
        let b = as_primitive_array::<Float64Type>(&columns[1])?;

        // convert result to strings to allow comparing to expected result containing NaN
        let result: Vec<(Option<String>, Option<String>)> = (0..result[0].num_rows())
            .map(|i| {
                let aval = if a.is_valid(i) {
                    Some(a.value(i).to_string())
                } else {
                    None
                };
                let bval = if b.is_valid(i) {
                    Some(b.value(i).to_string())
                } else {
                    None
                };
                (aval, bval)
            })
            .collect();

        let expected: Vec<(Option<String>, Option<String>)> = vec![
            (None, Some("10".to_owned())),
            (None, Some("20".to_owned())),
            (Some("NaN".to_owned()), Some("100".to_owned())),
            (Some("NaN".to_owned()), Some("200".to_owned())),
            (Some("3".to_owned()), Some("NaN".to_owned())),
            (Some("2".to_owned()), None),
            (Some("1".to_owned()), Some("NaN".to_owned())),
            (Some("1".to_owned()), None),
        ];

        assert_eq!(expected, result);

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let refs = blocking_exec.refs();
        let sort_exec = Arc::new(SortExec::new(
            [PhysicalSortExpr {
                expr: col("a", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            blocking_exec,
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

    #[test]
    fn test_empty_sort_batch() {
        let schema = Arc::new(Schema::empty());
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        let batch =
            RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options)
                .unwrap();

        let expressions = [PhysicalSortExpr {
            expr: Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
            options: SortOptions::default(),
        }]
        .into();

        let result = sort_batch(&batch, &expressions, None).unwrap();
        assert_eq!(result.num_rows(), 1);
    }

    #[tokio::test]
    async fn topk_unbounded_source() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Schema::new(vec![Field::new("c1", DataType::UInt64, false)]);
        let source = SortedUnboundedExec {
            schema: schema.clone(),
            batch_size: 2,
            cache: Arc::new(SortedUnboundedExec::compute_properties(Arc::new(
                schema.clone(),
            ))),
        };
        let mut plan = SortExec::new(
            [PhysicalSortExpr::new_default(Arc::new(Column::new(
                "c1", 0,
            )))]
            .into(),
            Arc::new(source),
        );
        plan = plan.with_fetch(Some(9));

        let batches = collect(Arc::new(plan), task_ctx).await?;
        assert_snapshot!(batches_to_string(&batches), @r"
        +----+
        | c1 |
        +----+
        | 0  |
        | 1  |
        | 2  |
        | 3  |
        | 4  |
        | 5  |
        | 6  |
        | 7  |
        | 8  |
        +----+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn should_return_stream_with_batches_in_the_requested_size_and_update_metrics()
    -> Result<()> {
        let batch_size = 100;

        let create_task_ctx = |_: &[RecordBatch]| {
            TaskContext::default().with_session_config(
                SessionConfig::new()
                    .with_batch_size(batch_size)
                    .with_sort_in_place_threshold_bytes(usize::MAX),
            )
        };

        // Smaller than batch size and require more than a single batch to get the requested batch size
        test_sort_output_batch_size_and_base_metrics(10, batch_size / 4, create_task_ctx)
            .await?;

        // Not evenly divisible by batch size
        test_sort_output_batch_size_and_base_metrics(10, batch_size + 7, create_task_ctx)
            .await?;

        // Evenly divisible by batch size and is larger than 2 output batches
        test_sort_output_batch_size_and_base_metrics(10, batch_size * 3, create_task_ctx)
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_return_stream_with_batches_in_the_requested_size_and_update_metrics_when_sorting_in_place()
    -> Result<()> {
        let batch_size = 100;

        let create_task_ctx = |_: &[RecordBatch]| {
            TaskContext::default().with_session_config(
                SessionConfig::new()
                    .with_batch_size(batch_size)
                    .with_sort_in_place_threshold_bytes(usize::MAX - 1),
            )
        };

        // Smaller than batch size and require more than a single batch to get the requested batch size
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                10,
                batch_size / 4,
                create_task_ctx,
            )
            .await?;

            assert_eq!(
                metrics.spill_count(),
                Some(0),
                "Expected no spills when sorting in place"
            );
        }

        // Not evenly divisible by batch size
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                10,
                batch_size + 7,
                create_task_ctx,
            )
            .await?;

            assert_eq!(
                metrics.spill_count(),
                Some(0),
                "Expected no spills when sorting in place"
            );
        }

        // Evenly divisible by batch size and is larger than 2 output batches
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                10,
                batch_size * 3,
                create_task_ctx,
            )
            .await?;

            assert_eq!(
                metrics.spill_count(),
                Some(0),
                "Expected no spills when sorting in place"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn should_return_stream_with_batches_in_the_requested_size_and_update_metrics_when_having_a_single_batch()
    -> Result<()> {
        let batch_size = 100;

        let create_task_ctx = |_: &[RecordBatch]| {
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size))
        };

        // Smaller than batch size and require more than a single batch to get the requested batch size
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                // Single batch
                1,
                batch_size / 4,
                create_task_ctx,
            )
            .await?;

            assert_eq!(
                metrics.spill_count(),
                Some(0),
                "Expected no spills when sorting in place"
            );
        }

        // Not evenly divisible by batch size
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                // Single batch
                1,
                batch_size + 7,
                create_task_ctx,
            )
            .await?;

            assert_eq!(
                metrics.spill_count(),
                Some(0),
                "Expected no spills when sorting in place"
            );
        }

        // Evenly divisible by batch size and is larger than 2 output batches
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                // Single batch
                1,
                batch_size * 3,
                create_task_ctx,
            )
            .await?;

            assert_eq!(
                metrics.spill_count(),
                Some(0),
                "Expected no spills when sorting in place"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn should_return_stream_with_batches_in_the_requested_size_and_update_metrics_when_having_to_spill()
    -> Result<()> {
        let batch_size = 100;

        let create_task_ctx = |generated_batches: &[RecordBatch]| {
            let batches_memory = generated_batches
                .iter()
                .map(|b| b.get_array_memory_size())
                .sum::<usize>();

            TaskContext::default()
                .with_session_config(
                    SessionConfig::new()
                        .with_batch_size(batch_size)
                        // To make sure there is no in place sorting
                        .with_sort_in_place_threshold_bytes(1)
                        .with_sort_spill_reservation_bytes(1),
                )
                .with_runtime(
                    RuntimeEnvBuilder::default()
                        .with_memory_limit(batches_memory, 1.0)
                        .build_arc()
                        .unwrap(),
                )
        };

        // Smaller than batch size and require more than a single batch to get the requested batch size
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                10,
                batch_size / 4,
                create_task_ctx,
            )
            .await?;

            assert_ne!(metrics.spill_count().unwrap(), 0, "expected to spill");
        }

        // Not evenly divisible by batch size
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                10,
                batch_size + 7,
                create_task_ctx,
            )
            .await?;

            assert_ne!(metrics.spill_count().unwrap(), 0, "expected to spill");
        }

        // Evenly divisible by batch size and is larger than 2 batches
        {
            let metrics = test_sort_output_batch_size_and_base_metrics(
                10,
                batch_size * 3,
                create_task_ctx,
            )
            .await?;

            assert_ne!(metrics.spill_count().unwrap(), 0, "expected to spill");
        }

        Ok(())
    }

    async fn test_sort_output_batch_size_and_base_metrics(
        number_of_batches: usize,
        batch_size_to_generate: usize,
        create_task_ctx: impl Fn(&[RecordBatch]) -> TaskContext,
    ) -> Result<MetricsSet> {
        let batches = (0..number_of_batches)
            .map(|_| make_partition(batch_size_to_generate as i32))
            .collect::<Vec<_>>();
        let task_ctx = create_task_ctx(batches.as_slice());

        let output_rows = batches.iter().map(|item| item.num_rows()).sum();

        let expected_batch_size = task_ctx.session_config().batch_size();

        let schema = batches[0].schema();
        let (mut output_batches, metrics) =
            run_sort_on_input(task_ctx, "i", batches, schema).await?;

        let last_batch = output_batches.pop().unwrap();

        for batch in output_batches {
            assert_eq!(batch.num_rows(), expected_batch_size);
        }

        let mut last_expected_batch_size =
            (batch_size_to_generate * number_of_batches) % expected_batch_size;
        if last_expected_batch_size == 0 {
            last_expected_batch_size = expected_batch_size;
        }
        assert_eq!(last_batch.num_rows(), last_expected_batch_size);

        assert_baseline_metrics_for_non_empty_output(
            &metrics,
            output_rows,
            expected_batch_size,
        );

        Ok(metrics)
    }

    #[tokio::test]
    async fn empty_sort_stream_should_report_end_time() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
        let task_ctx = TaskContext::default();

        let (_, metrics) = run_sort_on_input(task_ctx, "i", vec![], schema).await?;

        let end_time = metrics
            .iter()
            .find_map(|item| match item.value() {
                MetricValue::EndTimestamp(end) => Some(end),
                _ => None,
            })
            .expect("Must have end time metric since it exists in the baseline");

        assert_eq!(
            metrics.spill_count().unwrap_or_default(),
            0,
            "expected to not have spills"
        );
        assert_ne!(end_time.value(), None);

        Ok(())
    }

    fn assert_baseline_metrics_for_non_empty_output(
        metrics: &MetricsSet,
        output_rows: usize,
        batch_size: usize,
    ) {
        let end_time = metrics
            .iter()
            .find_map(|item| match item.value() {
                MetricValue::EndTimestamp(end) => Some(end),
                _ => None,
            })
            .expect("Must have end time metric since it exists in the baseline");

        assert_ne!(end_time.value(), None);

        assert_eq!(metrics.output_rows(), Some(output_rows));

        let output_bytes = metrics
            .iter()
            .find_map(|item| match item.value() {
                MetricValue::OutputBytes(total) => Some(total),
                _ => None,
            })
            .expect("Must have output_bytes metric since it exists in the baseline");

        assert_ne!(output_bytes.value(), 0_usize);

        let output_batches = metrics
            .iter()
            .find_map(|item| match item.value() {
                MetricValue::OutputBatches(total) => Some(total),
                _ => None,
            })
            .expect("Must have output_batches metric since it exists in the baseline");

        assert_eq!(output_batches.value(), output_rows.div_ceil(batch_size));
    }

    async fn run_sort_on_input(
        task_ctx: TaskContext,
        order_by_col: &str,
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
    ) -> Result<(Vec<RecordBatch>, MetricsSet)> {
        let task_ctx = Arc::new(task_ctx);

        // let task_ctx = env.
        let ordering: LexOrdering = [PhysicalSortExpr {
            expr: col(order_by_col, &schema)?,
            options: SortOptions {
                descending: false,
                nulls_first: true,
            },
        }]
        .into();
        let sort_exec: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
            ordering.clone(),
            TestMemoryExec::try_new_exec(
                std::slice::from_ref(&batches),
                Arc::clone(&schema),
                None,
            )?,
        ));

        let sorted_batches =
            collect(Arc::clone(&sort_exec), Arc::clone(&task_ctx)).await?;

        let metrics = sort_exec.metrics().expect("sort have metrics");

        // assert output
        {
            let input_batches_concat = concat_batches(&schema, &batches)?;
            let sorted_input_batch = sort_batch(&input_batches_concat, &ordering, None)?;

            let sorted_batches_concat = concat_batches(&schema, &sorted_batches)?;

            assert_eq!(sorted_input_batch, sorted_batches_concat);
        }

        Ok((sorted_batches, metrics))
    }

    #[tokio::test]
    async fn test_sort_batch_chunked_basic() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        // Create a batch with 1000 rows
        let mut values: Vec<i32> = (0..1000).collect();
        // Shuffle to make it unsorted
        values.reverse();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )?;

        let expressions: LexOrdering =
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();

        // Sort with batch_size = 250
        let result_batches = sort_batch_chunked(&batch, &expressions, 250)?;

        // Verify 4 batches are returned
        assert_eq!(result_batches.len(), 4);

        // Verify each batch has <= 250 rows
        let mut total_rows = 0;
        for (i, batch) in result_batches.iter().enumerate() {
            assert!(
                batch.num_rows() <= 250,
                "Batch {} has {} rows, expected <= 250",
                i,
                batch.num_rows()
            );
            total_rows += batch.num_rows();
        }

        // Verify total row count matches input
        assert_eq!(total_rows, 1000);

        // Verify data is correctly sorted across all chunks
        let concatenated = concat_batches(&schema, &result_batches)?;
        let array = as_primitive_array::<Int32Type>(concatenated.column(0))?;
        for i in 0..array.len() - 1 {
            assert!(
                array.value(i) <= array.value(i + 1),
                "Array not sorted at position {}: {} > {}",
                i,
                array.value(i),
                array.value(i + 1)
            );
        }
        assert_eq!(array.value(0), 0);
        assert_eq!(array.value(array.len() - 1), 999);

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_batch_chunked_smaller_than_batch_size() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        // Create a batch with 50 rows
        let values: Vec<i32> = (0..50).rev().collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )?;

        let expressions: LexOrdering =
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();

        // Sort with batch_size = 100
        let result_batches = sort_batch_chunked(&batch, &expressions, 100)?;

        // Should return exactly 1 batch
        assert_eq!(result_batches.len(), 1);
        assert_eq!(result_batches[0].num_rows(), 50);

        // Verify it's correctly sorted
        let array = as_primitive_array::<Int32Type>(result_batches[0].column(0))?;
        for i in 0..array.len() - 1 {
            assert!(array.value(i) <= array.value(i + 1));
        }
        assert_eq!(array.value(0), 0);
        assert_eq!(array.value(49), 49);

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_batch_chunked_exact_multiple() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        // Create a batch with 1000 rows
        let values: Vec<i32> = (0..1000).rev().collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )?;

        let expressions: LexOrdering =
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();

        // Sort with batch_size = 100
        let result_batches = sort_batch_chunked(&batch, &expressions, 100)?;

        // Should return exactly 10 batches of 100 rows each
        assert_eq!(result_batches.len(), 10);
        for batch in &result_batches {
            assert_eq!(batch.num_rows(), 100);
        }

        // Verify sorted correctly across all batches
        let concatenated = concat_batches(&schema, &result_batches)?;
        let array = as_primitive_array::<Int32Type>(concatenated.column(0))?;
        for i in 0..array.len() - 1 {
            assert!(array.value(i) <= array.value(i + 1));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_batch_chunked_empty_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        let batch = RecordBatch::new_empty(Arc::clone(&schema));

        let expressions: LexOrdering =
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();

        let result_batches = sort_batch_chunked(&batch, &expressions, 100)?;

        // Empty input produces no output batches (0 chunks)
        assert_eq!(result_batches.len(), 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_reserved_bytes_for_record_batch_with_sliced_batches() -> Result<()>
    {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        // Create a larger batch then slice it
        let large_array = Int32Array::from((0..1000).collect::<Vec<i32>>());
        let sliced_array = large_array.slice(100, 50); // Take 50 elements starting at 100

        let sliced_batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(sliced_array)])?;
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(large_array)])?;

        let sliced_reserved = get_reserved_bytes_for_record_batch(&sliced_batch)?;
        let reserved = get_reserved_bytes_for_record_batch(&batch)?;

        // The reserved memory for the sliced batch should be less than that of the full batch
        assert!(reserved > sliced_reserved);

        Ok(())
    }

    #[test]
    fn test_with_dynamic_filter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let child = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let sort = SortExec::new(
            LexOrdering::new(vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("a", 0)),
                options: SortOptions::default(),
            }])
            .unwrap(),
            child,
        )
        .with_fetch(Some(10));

        // SortExec with fetch creates a dynamic filter automatically.
        let produced = sort.dynamic_expressions_produced();
        assert_eq!(produced.len(), 1);
        let original_id = produced[0]
            .expression_id()
            .expect("DynamicFilterPhysicalExpr always has an expression_id");

        // set_dynamic_filter replaces it with a new TopKDynamicFilters.
        let new_df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0)) as _],
            lit(true),
        ));
        let new_id = new_df
            .expression_id()
            .expect("DynamicFilterPhysicalExpr always has an expression_id");
        let sort = sort.set_dynamic_filter(Arc::clone(&new_df))?;
        let produced = sort.dynamic_expressions_produced();
        assert_eq!(produced.len(), 1);
        let restored_id = produced[0]
            .expression_id()
            .expect("DynamicFilterPhysicalExpr always has an expression_id");
        assert_eq!(restored_id, new_id);
        assert_ne!(restored_id, original_id);
        Ok(())
    }

    async fn emit_sort_partition(
        sort: &Arc<SortExec>,
        partition: usize,
        task_ctx: Arc<TaskContext>,
    ) -> Result<()> {
        let _batches: Vec<RecordBatch> =
            sort.execute(partition, task_ctx)?.try_collect().await?;
        Ok(())
    }

    fn assert_filter_still_waiting(filter: &Arc<DynamicFilterPhysicalExpr>) {
        let dynamic_filter_expr: Arc<dyn PhysicalExpr> =
            Arc::<DynamicFilterPhysicalExpr>::clone(filter);
        assert!(
            matches!(
                DynamicFilterTracking::classify(&dynamic_filter_expr),
                DynamicFilterTracking::Watching(_)
            ),
            "the shared filter should remain watchable until every partition emits"
        );
    }

    fn dynamic_filter_produced(
        plan: &dyn ExecutionPlan,
    ) -> Arc<DynamicFilterPhysicalExpr> {
        let expr = plan
            .dynamic_expressions_produced()
            .into_iter()
            .next()
            .expect("plan should produce a dynamic filter");
        (expr as Arc<dyn std::any::Any + Send + Sync>)
            .downcast::<DynamicFilterPhysicalExpr>()
            .expect("produced expression should be a DynamicFilterPhysicalExpr")
    }

    #[tokio::test]
    async fn test_preserved_topk_filter_waits_for_all_sort_partitions() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let partitions = vec![
            vec![RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
            )?],
            vec![RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![6, 4, 5]))],
            )?],
        ];
        let input = TestMemoryExec::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        let sort = SortExec::new(
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into(),
            input,
        )
        // `with_fetch` creates the TopK filter; preserving partitioning after
        // that must rebuild it with one emitter per output partition.
        .with_fetch(Some(2))
        .with_preserve_partitioning(true);

        let dynamic_filter = dynamic_filter_produced(&sort);
        let sort = Arc::new(sort);
        let task_ctx = Arc::new(TaskContext::default());

        emit_sort_partition(&sort, 0, Arc::clone(&task_ctx)).await?;
        assert_filter_still_waiting(&dynamic_filter);

        emit_sort_partition(&sort, 1, task_ctx).await?;
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            dynamic_filter.wait_complete(),
        )
        .await
        .expect("the final preserved SortExec partition should complete the filter");

        Ok(())
    }

    #[tokio::test]
    async fn test_with_fetch_rebuilds_existing_topk_filter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let partitions = vec![
            vec![RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
            )?],
            vec![RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![6, 4, 5]))],
            )?],
        ];
        let input = TestMemoryExec::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        let dynamic_filter_id = dynamic_filter
            .expression_id()
            .expect("DynamicFilterPhysicalExpr always has an expression_id");
        let sort = SortExec::new(
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into(),
            input,
        )
        .set_dynamic_filter(dynamic_filter)?
        .with_preserve_partitioning(true)
        .with_fetch(Some(2));

        let dynamic_filter = dynamic_filter_produced(&sort);
        assert_eq!(
            dynamic_filter
                .expression_id()
                .expect("DynamicFilterPhysicalExpr always has an expression_id"),
            dynamic_filter_id
        );

        let sort = Arc::new(sort);
        let task_ctx = Arc::new(TaskContext::default());

        emit_sort_partition(&sort, 0, Arc::clone(&task_ctx)).await?;
        assert_filter_still_waiting(&dynamic_filter);

        emit_sort_partition(&sort, 1, task_ctx).await?;
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            dynamic_filter.wait_complete(),
        )
        .await
        .expect("the final preserved SortExec partition should complete the filter");

        Ok(())
    }

    #[test]
    fn test_with_dynamic_filter_rejects_invalid_columns() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let child = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let sort = SortExec::new(
            LexOrdering::new(vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("a", 0)),
                options: SortOptions::default(),
            }])
            .unwrap(),
            child,
        )
        .with_fetch(Some(10));

        // Column index 99 is out of bounds for the input schema.
        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("bad", 99)) as _],
            lit(true),
        ));
        assert!(sort.set_dynamic_filter(df).is_err());
        Ok(())
    }

    #[rstest::rstest]
    #[case::no_workspace(0)]
    #[case::partial_workspace(6)]
    #[case::full_workspace(12)]
    #[tokio::test]
    async fn test_spill_reservation_held_during_async_write(
        #[case] workspace_bytes: usize,
    ) -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));
        let state = Arc::new(PendingWriteState::default());
        let disk_manager_builder = DiskManagerBuilder::default().with_temp_file_factory(
            Arc::new(PendingWriteTempFileFactory {
                state: Arc::clone(&state),
            }),
        );
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .with_disk_manager_builder(disk_manager_builder)
            .build_arc()?;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let metrics = ExecutionPlanMetricsSet::new();
        let mut sorter = ExternalSorter::new(
            0,
            Arc::clone(&schema),
            [PhysicalSortExpr::new_default(Arc::new(Column::new("x", 0)))].into(),
            128,
            0,
            usize::MAX,
            SpillCompression::Uncompressed,
            &metrics,
            runtime,
        )?;
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![3, 2, 1]))],
        )?;
        let reserved_bytes = get_record_batch_memory_size(&batch);
        sorter
            .reservation
            .grow(get_reserved_bytes_for_record_batch(&batch)?);
        sorter.merge_reservation.grow(workspace_bytes);
        sorter.merge_pool.retain(workspace_bytes);
        let merge_pool = Arc::clone(&sorter.merge_pool);
        sorter.in_mem_batches.push(batch);

        #[expect(clippy::disallowed_methods)] // spawn allowed only in tests
        let task =
            tokio::spawn(async move { sorter.sort_and_spill_in_mem_batches().await });

        if tokio::time::timeout(
            std::time::Duration::from_secs(5),
            state.write_started.notified(),
        )
        .await
        .is_err()
        {
            task.abort();
            let _ = task.await;
            panic!("spill write did not start before the timeout");
        }
        // An idle retained workspace must not mask an early release of the loan.
        merge_pool.release_unused();
        assert_eq!(merge_pool.reserved(), workspace_bytes);
        assert_eq!(
            pool.reserved(),
            reserved_bytes,
            "resident batches must remain accounted for while an async spill is pending"
        );

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(std::time::Duration::from_secs(1), state.aborted.notified())
            .await
            .expect("cancelling the spill should abort its writer");
        assert_eq!(state.abort_count.load(AtomicOrdering::Relaxed), 1);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[rstest::rstest]
    #[case::success(false, false)]
    #[case::write_error(false, true)]
    #[case::cancel(true, false)]
    #[tokio::test]
    async fn test_independent_spill_retains_shared_input(
        #[case] cancel: bool,
        #[case] fail_write: bool,
    ) -> Result<()> {
        const ROWS_PER_RUN: usize = 4;
        const RUNS: usize = 3;
        const WORKSPACE: usize = 64;
        let shared = Int32Array::from_iter_values(
            (0..ROWS_PER_RUN * RUNS).rev().map(|i| i as i32),
        );
        let shared_bytes = shared.get_buffer_memory_size();
        let mut private_bytes = 0;
        let batches = (0..RUNS)
            .map(|run| {
                let private = StringArray::from(vec!["z", "a", "y", "b"]);
                private_bytes += private.get_buffer_memory_size();
                RecordBatch::try_from_iter([
                    (
                        "shared",
                        Arc::new(shared.slice(run * ROWS_PER_RUN, ROWS_PER_RUN))
                            as ArrayRef,
                    ),
                    ("private", Arc::new(private) as ArrayRef),
                ])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        drop(shared);
        let schema = batches[0].schema();
        let state = Arc::new(PendingWriteState {
            pause_file: 1,
            fail_write,
            ..Default::default()
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_temp_file_factory(Arc::new(
                    PendingWriteTempFileFactory {
                        state: Arc::clone(&state),
                    },
                )),
            )
            .build_arc()?;
        // A dictionary-valued expression keeps shared-input accounting enabled:
        // dictionary buffers in the input schema would disable it.
        let ordering = [
            PhysicalSortExpr::new_default(Arc::new(Column::new("shared", 0))),
            PhysicalSortExpr::new_default(Arc::new(CastExpr::new(
                Arc::new(Column::new("private", 1)),
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                None,
            ))),
        ]
        .into();
        let mut sorter = ExternalSorter::new(
            0,
            schema,
            ordering,
            2,
            WORKSPACE,
            0,
            SpillCompression::Uncompressed,
            &ExecutionPlanMetricsSet::new(),
            Arc::clone(&runtime),
        )?;
        for batch in batches {
            sorter.insert_batch(batch).await?;
        }
        #[expect(clippy::disallowed_methods)] // spawn allowed only in tests
        let task = tokio::spawn(async move {
            sorter.sort_and_spill_in_mem_batches().await?;
            Ok::<_, DataFusionError>(sorter)
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            state.write_started.notified(),
        )
        .await
        .expect("the second spill must reach its asynchronous write");
        assert_eq!(state.files_finished.load(AtomicOrdering::Relaxed), 1);
        // The first run has released its sort-copy budget, but all input buffers
        // remain covered until the last run no longer refers to the shared input.
        let run_sort_bytes =
            ROWS_PER_RUN * (size_of::<i32>() + 1) + (ROWS_PER_RUN + 1) * size_of::<i32>();
        let remaining_sort_bytes = (RUNS - 1) * run_sort_bytes;
        assert_eq!(
            pool.reserved(),
            WORKSPACE + shared_bytes + private_bytes + remaining_sort_bytes
        );
        assert_eq!(state.live_files.load(AtomicOrdering::Relaxed), 2);

        if cancel {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            state.resume_write.notify_one();
            let result = task.await.unwrap();
            if fail_write {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("injected spill write failure")
                );
            } else {
                let sorter = result?;
                assert_eq!(state.files_finished.load(AtomicOrdering::Relaxed), RUNS);
                assert_eq!(pool.reserved(), WORKSPACE);
                drop(sorter);
            }
        }
        if cancel || fail_write {
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                state.aborted.notified(),
            )
            .await
            .expect("the active spill must be aborted");
            assert_eq!(state.abort_count.load(AtomicOrdering::Relaxed), 1);
        }
        assert_eq!(pool.reserved(), 0);
        assert_eq!(state.live_files.load(AtomicOrdering::Relaxed), 0);
        Ok(())
    }

    /// Verifies that `ExternalSorter::sort()` transfers the pre-reserved
    /// merge bytes to the merge stream via `take()`, rather than leaving
    /// them in the sorter (via `new_empty()`).
    ///
    /// 1. Create a sorter with a tight memory pool and insert enough data
    ///    to force spilling
    /// 2. Verify `merge_reservation` holds the pre-reserved bytes before sort
    /// 3. Call `sort()` to get the merge stream
    /// 4. Verify `merge_reservation` is now 0 (bytes transferred to merge stream)
    /// 5. Simulate contention: a competing consumer grabs all available pool memory
    /// 6. Verify the merge stream still works (it uses its pre-reserved bytes
    ///    as initial budget, not requesting from pool starting at 0)
    ///
    /// With `new_empty()` (before fix), step 4 fails: `merge_reservation`
    /// still holds the bytes, the merge stream starts with 0 budget, and
    /// those bytes become unaccounted-for reserved memory that nobody uses.
    #[tokio::test]
    async fn test_sort_merge_reservation_transferred_not_freed() -> Result<()> {
        let sort_spill_reservation_bytes: usize = 10 * 1024; // 10 KB

        // Pool: merge reservation (10KB) + enough room for sort to work.
        // The room must accommodate batch data accumulation before spilling.
        let sort_working_memory: usize = 40 * 1024; // 40 KB for sort operations
        let pool_size = sort_spill_reservation_bytes + sort_working_memory;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_size));

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()?;

        let metrics_set = ExecutionPlanMetricsSet::new();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));

        let mut sorter = ExternalSorter::new(
            0,
            Arc::clone(&schema),
            [PhysicalSortExpr::new_default(Arc::new(Column::new("x", 0)))].into(),
            128, // batch_size
            sort_spill_reservation_bytes,
            usize::MAX, // sort_in_place_threshold_bytes (high to avoid concat path)
            SpillCompression::Uncompressed,
            &metrics_set,
            Arc::clone(&runtime),
        )?;

        // Insert enough data to force spilling.
        let num_batches = 200;
        for i in 0..num_batches {
            let values: Vec<i32> = ((i * 100)..((i + 1) * 100)).rev().collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(values))],
            )?;
            sorter.insert_batch(batch).await?;
        }

        assert!(
            sorter.spilled_before(),
            "Test requires spilling to exercise the merge path"
        );

        // Before sort(), merge_reservation holds sort_spill_reservation_bytes.
        assert!(
            sorter.merge_reservation_size() >= sort_spill_reservation_bytes,
            "merge_reservation should hold the pre-reserved bytes before sort()"
        );

        // Call sort() to get the merge stream. With the fix (take()),
        // the pre-reserved merge bytes are transferred to the merge
        // stream. Without the fix (free() + new_empty()), the bytes
        // are released back to the pool and the merge stream starts
        // with 0 bytes.
        let merge_stream = sorter.sort().await?;

        // THE KEY ASSERTION: after sort(), merge_reservation must be 0.
        // This proves take() transferred the bytes to the merge stream,
        // rather than them being freed back to the pool where other
        // partitions could steal them.
        assert_eq!(
            sorter.merge_reservation_size(),
            0,
            "After sort(), merge_reservation should be 0 (bytes transferred \
             to merge stream via take()). If non-zero, the bytes are still \
             held by the sorter and will be freed on drop, allowing other \
             partitions to steal them."
        );

        // Drop the sorter to free its reservations back to the pool.
        drop(sorter);

        // Simulate contention: another partition grabs ALL available
        // pool memory. If the merge stream didn't receive the
        // pre-reserved bytes via take(), it will fail when it tries
        // to allocate memory for reading spill files.
        let contender = MemoryConsumer::new("CompetingPartition").register(&pool);
        let available = pool_size.saturating_sub(pool.reserved());
        if available > 0 {
            contender.try_grow(available).unwrap();
        }

        // The merge stream must still produce correct results despite
        // the pool being fully consumed by the contender. This only
        // works if sort() transferred the pre-reserved bytes to the
        // merge stream (via take()) rather than freeing them.
        let batches: Vec<RecordBatch> = merge_stream.try_collect().await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows,
            (num_batches * 100) as usize,
            "Merge stream should produce all rows even under memory contention"
        );

        // Verify data is sorted
        let merged = concat_batches(&schema, &batches)?;
        let col = merged.column(0).as_primitive::<Int32Type>();
        for i in 1..col.len() {
            assert!(
                col.value(i - 1) <= col.value(i),
                "Output should be sorted, but found {} > {} at index {}",
                col.value(i - 1),
                col.value(i),
                i
            );
        }

        drop(contender);
        Ok(())
    }

    fn make_sort_exec_with_fetch(fetch: Option<usize>) -> SortExec {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let input = Arc::new(EmptyExec::new(schema));
        SortExec::new(
            [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into(),
            input,
        )
        .with_fetch(fetch)
    }

    #[test]
    fn test_sort_with_fetch_blocks_filter_pushdown() -> Result<()> {
        let sort = make_sort_exec_with_fetch(Some(10));
        let desc = sort.gather_filters_for_pushdown(
            FilterPushdownPhase::Pre,
            vec![Arc::new(Column::new("a", 0))],
            &ConfigOptions::new(),
        )?;
        // Sort with fetch (TopK) must not allow filters to be pushed below it.
        assert!(matches!(
            desc.parent_filters()[0][0].discriminant,
            PushedDown::No
        ));
        Ok(())
    }

    #[test]
    fn test_sort_without_fetch_allows_filter_pushdown() -> Result<()> {
        let sort = make_sort_exec_with_fetch(None);
        let desc = sort.gather_filters_for_pushdown(
            FilterPushdownPhase::Pre,
            vec![Arc::new(Column::new("a", 0))],
            &ConfigOptions::new(),
        )?;
        // Plain sort (no fetch) is filter-commutative.
        assert!(matches!(
            desc.parent_filters()[0][0].discriminant,
            PushedDown::Yes
        ));
        Ok(())
    }

    #[test]
    fn test_sort_with_fetch_allows_topk_self_filter_in_post_phase() -> Result<()> {
        let sort = make_sort_exec_with_fetch(Some(10));
        assert!(sort.filter.is_some(), "TopK filter should be created");

        let mut config = ConfigOptions::new();
        config.optimizer.enable_topk_dynamic_filter_pushdown = true;
        let desc = sort.gather_filters_for_pushdown(
            FilterPushdownPhase::Post,
            vec![Arc::new(Column::new("a", 0))],
            &config,
        )?;
        // Parent filters are still blocked in the Post phase.
        assert!(matches!(
            desc.parent_filters()[0][0].discriminant,
            PushedDown::No
        ));
        // But the TopK self-filter should be pushed down.
        assert_eq!(desc.self_filters()[0].len(), 1);
        Ok(())
    }

    /// A TopK that preserves partitioning keeps `fetch` rows from every
    /// partition, so its overall statistics must count all of them.
    #[tokio::test]
    async fn test_partitioned_topk_statistics_count_every_partition() -> Result<()> {
        // Four partitions of 100 rows each.
        let input = test::scan_partitioned(4);
        let ordering = LexOrdering::new(vec![PhysicalSortExpr {
            expr: col("i", &input.schema())?,
            options: SortOptions::default(),
        }])
        .unwrap();
        let topk = |preserve_partitioning| -> Arc<dyn ExecutionPlan> {
            Arc::new(
                SortExec::new(ordering.clone(), Arc::clone(&input))
                    .with_fetch(Some(10))
                    .with_preserve_partitioning(preserve_partitioning),
            )
        };
        let num_rows = |plan: &Arc<dyn ExecutionPlan>, partition| {
            StatisticsContext::new()
                .compute(
                    plan.as_ref(),
                    &StatisticsArgs::new().with_partition(partition),
                )
                .map(|stats| stats.num_rows)
        };

        let per_partition = topk(true);
        let emitted: usize =
            collect(Arc::clone(&per_partition), Arc::new(TaskContext::default()))
                .await?
                .iter()
                .map(|batch| batch.num_rows())
                .sum();
        // The partitions share the TopK's dynamic filter, which can prune a few
        // rows, but together they emit far more than one partition's 10.
        assert!((11..=40).contains(&emitted), "emitted {emitted} rows");
        assert_eq!(num_rows(&per_partition, None)?, Precision::Inexact(40));
        // The scan has no statistics for a single partition, so there the fetch
        // alone bounds the estimate.
        assert_eq!(num_rows(&per_partition, Some(0))?, Precision::Inexact(10));

        // Sorting the whole input keeps 10 rows in total.
        assert_eq!(num_rows(&topk(false), None)?, Precision::Exact(10));
        Ok(())
    }

    /// Regression test for <https://github.com/apache/datafusion/issues/27130>
    ///
    /// Plans derived from the same TopK plan via `reset_state` must not share
    /// dynamic filter state. This models a cached `LIMIT 1` plan that is reset
    /// and executed by two queries at the same time: both copies are created
    /// before either executes, and the first one to finish must not cause the
    /// other to return an empty result.
    #[tokio::test]
    async fn test_topk_reset_state_copies_are_independent() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
        )?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into(),
                input,
            )
            .with_fetch(Some(1)),
        );

        // Both executions are prepared before either runs
        let first = Arc::clone(&sort).reset_state()?;
        let second = Arc::clone(&sort).reset_state()?;

        let task_ctx = Arc::new(TaskContext::default());
        let first_result = collect(first, Arc::clone(&task_ctx)).await?;
        let second_result = collect(second, task_ctx).await?;

        assert_snapshot!(batches_to_string(&first_result), @r"
        +---+
        | a |
        +---+
        | 1 |
        +---+
        ");
        assert_snapshot!(batches_to_string(&second_result), @r"
        +---+
        | a |
        +---+
        | 1 |
        +---+
        ");

        Ok(())
    }

    /// A scan below a TopK keeps the dynamic filter it was given at planning
    /// time. After the plan has run once, `reset_state` must clear that
    /// filter's bounds, or running the reset plan again can return too few rows.
    #[tokio::test]
    async fn test_topk_reset_state_clears_pushed_down_filter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
        )?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into(),
                input,
            )
            .with_fetch(Some(1)),
        );
        // The filter a scan would have received during filter pushdown
        let pushed_down = sort.dynamic_expressions_produced();
        assert_eq!(pushed_down.len(), 1);
        let pushed_down = Arc::clone(&pushed_down[0]);

        collect(Arc::clone(&sort), Arc::new(TaskContext::default())).await?;
        assert_snapshot!(pushed_down.to_string(), @"DynamicFilter [ a@0 IS NULL OR a@0 < 1 ]");

        let _reset = Arc::clone(&sort).reset_state()?;
        assert_snapshot!(pushed_down.to_string(), @"DynamicFilter [ true ]");

        Ok(())
    }
}
