// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! 2-stage hash aggregation stream implementation.
//!
//! See comments in [`PartialHashAggregateStream`] and [`FinalHashAggregateStream`]
//! for details.

use std::mem::size_of;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{TaskContext, TryEmitter, async_try_stream};
use futures::stream::{Stream, StreamExt};

use super::aggregate_hash_table::{
    AggregateHashTable, ClusteredAggregateTableMetrics, FinalMarker,
    MaterializedAggregateOutput, PartialMarker,
};
use super::order::GroupClusteringMode;
use super::skip_partial::SkipAggregationProbe;
use super::spill::AggregateSpill;
use super::{AggregateExec, incoming_state_batch_reservation_bytes};
use crate::metrics::{
    BaselineMetrics, MetricBuilder, MetricCategory, RecordOutput, SpillMetrics,
};
use crate::stream::{EmptyRecordBatchStream, RecordBatchStreamAdapter};
use crate::{SendableRecordBatchStream, metrics};

/// Hash aggregation is implemented in two stages: partial and final. This
/// stream implements the partial stage.
///
/// # Example
///
/// SELECT k, AVG(v) FROM t GROUP BY k;
///
/// ## Plan
/// AggregateExec(stage=final)
/// -- RepartitionExec(hash(k))
/// ---- AggregateExec(stage=partial)
///
/// ## Partial Stage Behavior
/// Input: raw rows
/// Output: partial states for all groups (for example, `AVG(x)` emits `SUM(x)`
/// and `COUNT(x)`)
///
/// ## Final Stage Behavior
/// Input: partial states
/// Output: results for all groups (for example, `AVG(x)` calculated from the
/// state)
///
/// # Optimization: DISTINCT LIMIT Soft Limit
///
/// This optimization applies to both [`PartialHashAggregateStream`] and
/// [`FinalHashAggregateStream`].
///
/// Unordered distinct queries such as:
///
/// ```sql
/// SELECT DISTINCT x FROM t LIMIT 10;
/// ```
///
/// are optimized into a two-stage aggregate like:
///
/// ```txt
/// LimitExec, limit=10
/// --AggregateExec(Final), group_by=[x], aggr=[], soft_limit=10
/// ---- RepartitionExec, partitioning=hash(x)
/// ------ AggregateExec(Partial), group_by=[x], aggr=[], soft_limit=10
/// -------- Scan(t)
/// ```
///
/// After each input batch, the stream checks whether the soft limit has been
/// reached. If so, it emits the accumulated groups and stops reading input.
///
/// This operator does not guarantee an exact limit because a single batch can
/// cross the threshold. The downstream limit operator enforces the exact result
/// size.
///
/// # Optimization: Partial Aggregation Skip
///
/// Partial aggregation can be counterproductive for high-cardinality inputs,
/// where most rows create distinct groups. The stream probes the ratio of
/// accumulated groups to input rows while it is still aggregating. If the ratio
/// crosses the configured threshold and all aggregate accumulators can convert
/// raw inputs directly to partial state, the stream emits any already
/// accumulated groups, then switches to a skip state. In that state, each
/// input batch is converted directly to partial aggregate state rows without
/// inserting rows into the grouped hash table. Periodically the stream resumes
/// aggregation with an empty table to probe whether grouping is useful again.
///
/// # Feature: Grouping Sets
///
/// `GROUPING SETS`, `CUBE` and `ROLLUP` are expanded in the partial stage: every
/// grouping set of an input batch is evaluated (with the grouping expressions
/// that are not part of the set replaced by `NULL`, plus an internal
/// `__grouping_id` column) and interned into the same hash table. The final
/// stage then merges the expanded keys as a plain group by.
///
/// The partial aggregation skip optimization is disabled for grouping sets.
///
/// # Feature: Memory-limited Execution
///
/// ## Partial Aggregation
///
/// Partial aggregation can emit incomplete results because the final stage merges
/// all intermediate states for the same group. If the memory reservation exceeds
/// its limit after aggregating an input batch, this stream emits all accumulated
/// states and continues aggregating the remaining input with an empty table.
///
/// ## Final Aggregation
///
/// During final aggregation, group keys and states accumulate. If memory usage
/// exceeds the budget, spilling is triggered as follows:
/// 1. After aggregating a new input batch, if the memory reservation exceeds its
///    limit, spill all accumulated groups and states.
///    - Sort all groups by the group keys before spilling.
/// 2. Repeat until the input is exhausted.
/// 3. Perform a sort-preserving merge of all spill files and feed the merged output
///    into an ordered streaming aggregation, which ensures bounded memory usage and
///    evaluates the final result.
///    - [`ClusteredFinalAggregateStream`](super::clustered_final_stream::ClusteredFinalAggregateStream) is reused for the streaming aggregation.
pub(crate) struct PartialHashAggregateStream {
    /// Output schema: group columns followed by partial aggregate state columns.
    schema: SchemaRef,

    /// Input batches containing raw rows, not partial aggregate state.
    input: SendableRecordBatchStream,

    /// Target output batch size from configuration.
    batch_size: usize,

    /// Memory reservation for group keys and accumulators.
    reservation: MemoryReservation,

    /// Execution metrics shared with the aggregate plan node.
    baseline_metrics: BaselineMetrics,

    reduction_factor: metrics::RatioMetrics,

    /// Number of times accumulated states were emitted due to memory pressure.
    early_emit_count: metrics::Count,

    /// Tracks whether partial aggregation should switch to direct state conversion.
    skip_aggregation_probe: Option<SkipAggregationProbe>,

    /// Optional soft limit on the number of groups to accumulate before output.
    ///
    /// Invariant: when this is `Some(..)`, the accumulators inside `hash_table` must
    /// be empty. See struct comments for details.
    group_values_soft_limit: Option<usize>,

    /// The hash table owns the lower-level state for emitting output batches.
    hash_table: Option<AggregateHashTable<PartialMarker>>,
}

/// Hash aggregation is implemented in two stages: partial and final. This
/// stream implements the final stage.
///
/// See [`PartialHashAggregateStream`] for details.
pub(crate) struct FinalHashAggregateStream {
    /// Output schema: group columns followed by final aggregate value columns.
    schema: SchemaRef,

    /// Input batches containing partial aggregate state rows.
    input: SendableRecordBatchStream,

    /// Execution metrics shared with the aggregate plan node.
    baseline_metrics: BaselineMetrics,

    /// Memory reservation for group keys, accumulators, and spill sorting.
    reservation: MemoryReservation,

    /// See comments for the same variable in [`PartialHashAggregateStream`].
    group_values_soft_limit: Option<usize>,

    /// The hash table owns the lower-level
    /// state for emitting output batches.
    ///
    /// This will be None when creating the stream
    hash_table: Option<AggregateHashTable<FinalMarker>>,
    /// `None` if spilling is not supported by the configured `DiskManager`.
    spill_context: Option<Box<AggregateSpill>>,
}

#[derive(PartialEq)]
enum HandleInputResult {
    ProcessNext,
    ReachedLimit,
    #[expect(clippy::upper_case_acronyms)]
    OOM,
    SwitchToSkipAggregation,
}

impl PartialHashAggregateStream {
    pub fn new(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
    ) -> Result<Self> {
        debug_assert_eq!(agg.mode, super::AggregateMode::Partial);
        debug_assert_eq!(agg.group_clustering_mode, GroupClusteringMode::None);

        let schema = Arc::clone(&agg.schema);
        let input = agg.input.execute(partition, Arc::clone(context))?;
        let batch_size = context.session_config().batch_size();
        let baseline_metrics = BaselineMetrics::new(&agg.metrics, partition);

        // Preserve the existing aggregate metric surface for this plan node.
        let _spill_metrics = SpillMetrics::new(&agg.metrics, partition);
        let reduction_factor = MetricBuilder::new(&agg.metrics)
            .with_type(metrics::MetricType::Summary)
            .ratio_metrics("reduction_factor", partition);
        let early_emit_count =
            MetricBuilder::new(&agg.metrics).counter("early_emit_count", partition);

        let hash_table = AggregateHashTable::<PartialMarker>::new(
            agg,
            partition,
            Arc::clone(&schema),
            batch_size,
        )?;
        let skip_aggregation_probe = if agg.group_by().is_single() {
            let options = &context.session_config().options().execution;
            let probe_ratio_threshold =
                options.skip_partial_aggregation_probe_ratio_threshold;
            // A threshold >= 1.0 means the ratio (num_groups / input_rows) can
            // never exceed it, so the feature is effectively disabled.
            if probe_ratio_threshold >= 1.0 {
                None
            } else {
                let skipped_aggregation_rows = MetricBuilder::new(&agg.metrics)
                    .with_category(MetricCategory::Rows)
                    .counter("skipped_aggregation_rows", partition);
                Some(SkipAggregationProbe::new(
                    options.skip_partial_aggregation_probe_rows_threshold,
                    probe_ratio_threshold,
                    skipped_aggregation_rows,
                ))
            }
        } else {
            None
        };

        let reservation =
            MemoryConsumer::new(format!("PartialHashAggregateStream[{partition}]"))
                // We interpret 'can spill' as 'can handle memory back pressure'.
                // This value needs to be set to true for the default memory pool implementations
                // to ensure fair application of back pressure amongst the memory consumers.
                .with_can_spill(true)
                .register(context.memory_pool());

        // Reserve memory for the initial hash table. that we hold for the lifetime of the stream.
        reservation.try_grow(hash_table.memory_size())?;

        Ok(Self {
            schema,
            input,
            batch_size,
            baseline_metrics,
            reservation,
            reduction_factor,
            early_emit_count,
            skip_aggregation_probe,
            group_values_soft_limit: agg.limit_options().map(|config| config.limit()),
            hash_table: Some(hash_table),
        })
    }

    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);

        Box::pin(RecordBatchStreamAdapter::new(schema, self.create_stream()))
    }

    /// Entry point for the partial hash aggregate state machine.
    ///
    /// See comments in [`PartialHashAggregateStream`] for high-level ideas.
    fn create_stream(mut self) -> impl Stream<Item = Result<RecordBatch>> {
        async_try_stream(|mut emitter| async move {
            let mut hash_table = self
                .hash_table
                .take()
                .expect("hash_table should not be None");

            debug_assert!(hash_table.is_building());
            let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

            while let Some(batch) = self.input.next().await.transpose()? {
                let timer = elapsed_compute.timer();
                if self.should_skip_aggregation() {
                    if let Some(probe) = self.skip_aggregation_probe.as_mut() {
                        probe.record_skipped(&batch);
                    }
                    let output = hash_table.convert_batch_to_state(&batch)?;
                    timer.done();
                    emitter
                        .emit(output.record_output(&self.baseline_metrics))
                        .await;
                    continue;
                }

                let state = self.handle_input_batch(&batch, &mut hash_table)?;
                drop(batch);
                match state {
                    HandleInputResult::ProcessNext => {}
                    HandleInputResult::ReachedLimit => break,
                    HandleInputResult::OOM
                    | HandleInputResult::SwitchToSkipAggregation => {
                        let materialized_group_states = hash_table.take_state_batch()?.ok_or_else(|| {
                            internal_datafusion_err!(
                                "Partial hash aggregate flushed with no aggregated groups"
                            )
                        })?;
                        if state == HandleInputResult::OOM {
                            self.early_emit_count.add(1);
                        }
                        timer.done();
                        self.emit_partial_state(
                            materialized_group_states,
                            &mut emitter,
                            hash_table.memory_size(),
                        )
                        .await?;
                    }
                }
            }

            let timer = elapsed_compute.timer();
            self.close_input();
            hash_table.start_output()?;
            timer.done();
            self.produce_output(hash_table, &mut emitter).await?;

            Ok(())
        })
    }

    /// See comments in [`Self::group_values_soft_limit`] for details.
    fn hit_soft_group_limit(
        &self,
        hash_table: &AggregateHashTable<PartialMarker>,
    ) -> bool {
        self.group_values_soft_limit
            .is_some_and(|limit| limit <= hash_table.building_group_count())
    }

    /// Updates skip aggregation probe state.
    fn update_skip_aggregation_probe(&mut self, input_rows: usize, new_groups: usize) {
        if let Some(probe) = self.skip_aggregation_probe.as_mut() {
            probe.update_state(input_rows, new_groups);
        }
    }

    /// Returns true if the aggregation probe indicates that aggregation
    /// should be skipped.
    fn should_skip_aggregation(&self) -> bool {
        self.skip_aggregation_probe
            .as_ref()
            .is_some_and(|probe| probe.should_skip())
    }

    fn close_input(&mut self) {
        let input_schema = self.input.schema();
        self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
    }

    /// Aggregate input batch into the hash table
    fn handle_input_batch(
        &mut self,
        batch: &RecordBatch,
        hash_table: &mut AggregateHashTable<PartialMarker>,
    ) -> Result<HandleInputResult> {
        // ----------------------------------
        // Step 1: Aggregate the input batch
        // ----------------------------------
        let input_rows = batch.num_rows();
        self.reduction_factor.add_total(input_rows);
        let groups_before = hash_table.building_group_count();
        hash_table.aggregate_batch(batch)?;

        // --------------------------------
        // Step 2: Soft limit optimization
        // --------------------------------
        if self.hit_soft_group_limit(hash_table) {
            return Ok(HandleInputResult::ReachedLimit);
        }

        // ----------------------------------------------
        // Step 3: Skip partial aggregation optimization
        // ----------------------------------------------
        let new_groups = hash_table.building_group_count() - groups_before;
        self.update_skip_aggregation_probe(input_rows, new_groups);

        // True branch: a decision has been made to skip partial aggregation.
        if self.should_skip_aggregation() {
            return Ok(HandleInputResult::SwitchToSkipAggregation);
        }

        // -------------------------------------------------
        // Step 4: Larger-than-memory execution (early emit)
        // -------------------------------------------------
        let resize_result = self.reservation.try_resize(hash_table.memory_size());
        match resize_result {
            Ok(()) => Ok(HandleInputResult::ProcessNext),
            Err(DataFusionError::ResourcesExhausted(_)) => Ok(HandleInputResult::OOM),
            Err(e) => Err(e),
        }
    }

    /// Emit a materialized partial-state batch in `batch_size` slices.
    async fn emit_partial_state(
        &mut self,
        remaining_groups: RecordBatch,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
        hash_table_mem_size: usize,
    ) -> Result<()> {
        let mut output = MaterializedAggregateOutput::new(remaining_groups);
        let last_batch = loop {
            let Some(batch) = output.next_batch(self.batch_size)? else {
                break None;
            };
            if output.is_exhausted() {
                break Some(batch);
            }
            match self
                .reservation
                .try_resize(hash_table_mem_size + output.memory_size())
            {
                Ok(()) => {}
                // As in terminal output, retain the previous reservation if this
                // already-materialized output cannot fit, so draining can proceed.
                Err(DataFusionError::ResourcesExhausted(_)) => {}
                Err(error) => return Err(error),
            }
            self.reduction_factor.add_part(batch.num_rows());
            emitter
                .emit(batch.record_output(&self.baseline_metrics))
                .await;
        };

        drop(output);
        self.reservation.try_resize(hash_table_mem_size)?;
        if let Some(batch) = last_batch {
            self.reduction_factor.add_part(batch.num_rows());
            emitter
                .emit(batch.record_output(&self.baseline_metrics))
                .await;
        }
        Ok(())
    }

    /// emit partial aggregate state batches.
    async fn produce_output(
        &mut self,
        mut hash_table: AggregateHashTable<PartialMarker>,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        debug_assert!(!hash_table.is_building());

        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();

        loop {
            let Some(batch) = hash_table.next_output_batch()? else {
                // Only reachable when the table held no groups at all: a
                // non-empty table always reports its last batch together with
                // the `Done` state, which the `try_resize` below already zeroes.
                self.reservation.try_resize(0)?;
                return Ok(());
            };

            debug_assert!(batch.num_rows() > 0);

            // The table hands over its groups as they are materialized and
            // reports a size of 0 once it reaches `Done`, so this releases the
            // reservation before the final batch goes downstream.
            let _ = self.reservation.try_resize(hash_table.memory_size());
            self.reduction_factor.add_part(batch.num_rows());

            timer.done();
            emitter
                .emit(batch.record_output(&self.baseline_metrics))
                .await;
            timer = elapsed_compute.timer();
        }
    }
}

impl FinalHashAggregateStream {
    pub fn new(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
    ) -> Result<Self> {
        debug_assert!(matches!(
            agg.mode,
            super::AggregateMode::Final | super::AggregateMode::FinalPartitioned
        ));
        debug_assert_eq!(agg.group_clustering_mode, GroupClusteringMode::None);

        let input = agg.input.execute(partition, Arc::clone(context))?;
        Self::new_with_input(agg, context, partition, input)
    }

    /// Builds the stream over `input` instead of executing the plan's input.
    pub(in crate::aggregates) fn new_with_input(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
        input: SendableRecordBatchStream,
    ) -> Result<Self> {
        let schema = Arc::clone(&agg.schema);
        let input_schema = input.schema();
        let batch_size = context.session_config().batch_size();
        let baseline_metrics = BaselineMetrics::new(&agg.metrics, partition);
        let spill_metrics = SpillMetrics::new(&agg.metrics, partition);

        let hash_table = AggregateHashTable::<FinalMarker>::new(
            agg,
            partition,
            Arc::clone(&schema),
            batch_size,
        )?;

        let can_spill = context.runtime_env().disk_manager.tmp_files_enabled();
        let spill_context = if can_spill {
            Some(Box::new(AggregateSpill::try_new(
                "FinalHashAggregateSpill",
                agg,
                context,
                partition,
                batch_size,
                &GroupClusteringMode::None,
                &input_schema,
                spill_metrics,
            )?))
        } else {
            None
        };

        let reservation =
            MemoryConsumer::new(format!("FinalHashAggregateStream[{partition}]"))
                .with_can_spill(can_spill)
                .register(context.memory_pool());

        // Reserve memory for the initial hash table. that we hold for the lifetime of the stream.
        reservation.try_grow(hash_table.memory_size())?;

        Ok(Self {
            schema,
            input,
            baseline_metrics,
            reservation,
            group_values_soft_limit: agg.limit_options().map(|config| config.limit()),
            hash_table: Some(hash_table),
            spill_context,
        })
    }

    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);

        Box::pin(RecordBatchStreamAdapter::new(schema, self.create_stream()))
    }

    /// Entry point for the final hash aggregate flow
    ///
    /// See comments in [`FinalHashAggregateStream`] for high-level ideas.
    fn create_stream(mut self) -> impl Stream<Item = Result<RecordBatch>> {
        async_try_stream(|emitter| async move {
            let mut hash_table = self
                .hash_table
                .take()
                .expect("hash_table should not be None");

            let mut spill_context = self.spill_context.take();

            self.consume_input(&mut hash_table, &mut spill_context)
                .await?;
            self.close_input();

            match spill_context {
                // - If spilled before, perform merging spill runs
                Some(spill_context) if spill_context.has_spills() => {
                    self.produce_output_from_spills(hash_table, spill_context, emitter)
                        .await?
                }
                // Either all the input fit in memory or hit soft group limit with no spilling
                spill_context => {
                    self.produce_output_from_memory(hash_table, spill_context, emitter)
                        .await?
                }
            }

            Ok(())
        })
    }

    fn close_input(&mut self) {
        let input_schema = self.input.schema();
        self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
    }

    /// See comments in [`Self::group_values_soft_limit`] for details.
    fn hit_soft_group_limit(&self, hash_table: &AggregateHashTable<FinalMarker>) -> bool {
        self.group_values_soft_limit
            .is_some_and(|limit| limit <= hash_table.building_group_count())
    }

    /// Reserve memory for the current aggregate table.
    fn reservation_size_for_table(
        hash_table: &AggregateHashTable<FinalMarker>,
        spill_context: Option<&AggregateSpill>,
    ) -> usize {
        let table_size = hash_table.memory_size();
        if spill_context.is_some() {
            // Count extra space needed for in-memory sorting and spilling. Only
            // count memory for indices, the payload will be materialize incrementally
            // in smaller chunks.
            table_size.saturating_add(
                hash_table
                    .building_group_count()
                    .saturating_mul(size_of::<u32>()),
            )
        } else {
            table_size
        }
    }

    fn spill_table(
        hash_table: &mut AggregateHashTable<FinalMarker>,
        spill_context: &mut AggregateSpill,
        reservation: &MemoryReservation,
    ) -> Result<()> {
        if hash_table.building_group_count() == 0 {
            return Ok(());
        }
        let result = hash_table
            .take_state_batch()
            .and_then(|state| spill_context.sort_and_spill(state));
        reservation
            .try_resize(hash_table.memory_size())
            .map_err(|e| {
                e.context("Decreasing allocation after spilling should succeed")
            })?;
        result
    }

    /// Read input stream, if no memory, then spill and continue reading - aggregate partial state batches into the hash table.
    ///
    /// Spilling: The table cannot reserve enough memory.
    ///           Move all current states into one fully group-key-sorted spill run.
    async fn consume_input(
        &mut self,
        hash_table: &mut AggregateHashTable<FinalMarker>,
        spill_context: &mut Option<Box<AggregateSpill>>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

        while let Some(batch) = self.input.next().await.transpose()? {
            let _timer = elapsed_compute.timer();
            // Partial states may retain input-sized buffers. Account for the
            // incoming batch before merging it into the table.
            let batch_memory = incoming_state_batch_reservation_bytes(&batch);
            let admission = if batch_memory > 0 {
                self.reservation.try_grow(batch_memory)
            } else {
                Ok(())
            };
            match admission {
                Ok(()) => {}
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let Some(spill_ctx) = spill_context.as_mut() else {
                        return Err(e.context(
                            "Final hash aggregate cannot spill because temporary files are not enabled in the DiskManager",
                        ));
                    };
                    Self::spill_table(hash_table, spill_ctx.as_mut(), &self.reservation)?;
                    if self.reservation.try_grow(batch_memory).is_err() {
                        // The batch itself cannot fit into the pool even with an empty table.
                        // Spill the incoming state batch directly so execution can proceed via
                        // spill replay.
                        spill_ctx.sort_and_spill(Some(batch))?;
                        continue;
                    }
                }
                Err(e) => return Err(e),
            }
            hash_table.aggregate_batch(&batch)?;

            // Soft group limits are usually small and rarely coincide with
            // spilling. Once spilling has occurred, skip this optimization to
            // make the internal logic simpler.
            let spilled = spill_context
                .as_ref()
                .is_some_and(|context| context.has_spills());
            if self.hit_soft_group_limit(hash_table) && !spilled {
                break;
            }

            // Replace the input-batch reservation with the table footprint,
            // spilling if the table cannot be reserved.
            let resize_result =
                self.reservation
                    .try_resize(Self::reservation_size_for_table(
                        hash_table,
                        spill_context.as_deref(),
                    ));

            match resize_result {
                Ok(()) => {}

                // The table cannot reserve enough memory.
                // Move all current states into one fully group-key-sorted spill run.
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let Some(spill_ctx) = spill_context.as_mut() else {
                        return Err(e.context(
                            "Final hash aggregate cannot spill because temporary files are not enabled in the DiskManager",
                        ));
                    };
                    Self::spill_table(hash_table, spill_ctx.as_mut(), &self.reservation)?;
                }
                Err(e) => return Err(e),
            }
        }

        Ok(())
    }

    /// Produce output from spills
    /// 1. Spill in progress in-memory hash table
    /// 2. Switch to clustered final stream
    /// 3. passthrough stream output
    async fn produce_output_from_spills(
        &mut self,
        mut hash_table: AggregateHashTable<FinalMarker>,
        mut spill_context: Box<AggregateSpill>,
        mut emitter: TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let timer = elapsed_compute.timer();

        // Input was exhausted after spilling. Spill the last in-memory run
        hash_table
            .take_state_batch()
            .and_then(|batch| spill_context.sort_and_spill(batch))?;

        // Construct the ordered input used to merge all spill files.
        let mut output_stream =
            self.switch_to_clustered_final_stream(hash_table, spill_context)?;

        timer.done();

        // The clustered final stream records elapsed time and output batches
        // while consuming the merged spill runs, so forwarding does not record them.
        while let Some(batch) = output_stream.next().await.transpose()? {
            emitter.emit(batch).await;
        }

        Ok(())
    }

    /// 1. Constructs a globally ordered input stream by applying a sort-preserving
    ///    merge to all spills.
    /// 2. Constructs a replay stream: a clustered final aggregate stream over the
    ///    fully ordered input constructed from the spills.
    ///
    /// Returns the replay stream
    fn switch_to_clustered_final_stream(
        &mut self,
        hash_table: AggregateHashTable<FinalMarker>,
        spill_context: Box<AggregateSpill>,
    ) -> Result<SendableRecordBatchStream> {
        let metrics = ClusteredAggregateTableMetrics::from_hash_table(&hash_table);
        drop(hash_table);
        self.reservation.try_resize(0)?;
        spill_context.into_replay_stream(
            &self.baseline_metrics,
            metrics,
            self.reservation.new_empty(),
        )
    }

    /// Emit final aggregate value batches:
    /// Input was exhausted without spilling, or the soft group limit was reached.
    async fn produce_output_from_memory(
        &mut self,
        mut hash_table: AggregateHashTable<FinalMarker>,
        spill_context: Option<Box<AggregateSpill>>,
        mut emitter: TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

        let mut timer = elapsed_compute.timer();
        hash_table.start_output()?;

        loop {
            let Some(batch) = hash_table.next_output_batch()? else {
                // Only reachable when the table held no groups at all: a
                // non-empty table always reports its last batch together with
                // the `Done` state, which the `try_resize` below already zeroes.
                self.reservation.try_resize(0)?;
                return Ok(());
            };

            // The table hands over its groups as they are materialized and
            // reports a size of 0 once it reaches `Done`, so this releases the
            // reservation before the final batch goes downstream.
            match self.reservation.try_resize(hash_table.memory_size()) {
                Ok(()) => {}
                // The materialized output is bigger than the table was. Write
                // it to disk and stream it back instead of failing the query.
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let spill_context = spill_context.ok_or_else(|| e.context(
                        "Final hash aggregate cannot spill its output because temporary files are not enabled in the DiskManager",
                    ))?;
                    let remaining =
                        std::iter::from_fn(|| hash_table.next_output_batch().transpose());
                    let mut output = spill_context.spill_output(
                        Arc::clone(&self.schema),
                        std::iter::once(Ok(batch)).chain(remaining),
                    )?;
                    drop(hash_table);
                    self.reservation.try_resize(0)?;
                    timer.done();

                    while let Some(batch) = output.next().await.transpose()? {
                        emitter
                            .emit(batch.record_output(&self.baseline_metrics))
                            .await;
                    }
                    return Ok(());
                }
                Err(e) => return Err(e),
            }

            timer.done();
            emitter
                .emit(batch.record_output(&self.baseline_metrics))
                .await;
            timer = elapsed_compute.timer();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::aggregates::GroupClusteringMode;
    use crate::aggregates::clustered_test_util::collect_under_limit;
    use crate::aggregates::{AggregateMode, PhysicalGroupBy};
    use crate::common::collect;
    use crate::execution_plan::ExecutionPlan;
    use crate::test::TestMemoryExec;
    use crate::test::exec::BarrierExec;

    use arrow::array::{
        Array, ArrayRef, AsArray, DictionaryArray, Int32Array, Int64Array, StringArray,
        StringViewArray,
    };
    use arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema};
    use datafusion_common::Result;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryPool, UnboundedMemoryPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_functions_aggregate::approx_distinct::approx_distinct_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::{min_max::min_udaf, sum::sum_udaf};
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::col;
    use futures::channel::mpsc;
    use futures::{FutureExt, StreamExt};
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn test_partial_hash_stream_double_emission_race_condition_bug() -> Result<()> {
        // Switching to skip aggregation must emit each accumulated group once,
        // even when its hash table exceeds the memory limit.

        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));

        // This high-cardinality batch exceeds the probe thresholds and the memory
        // allowance, and has more groups than one output batch.
        let batch_size = 1024; // We'll set this in session config
        let num_groups = batch_size + 100; // Slightly more than batch_size (1124 groups)

        // Create exactly 1 row per group = 100% cardinality ratio
        let group_ids: Vec<i32> = (0..num_groups as i32).collect();
        let values: Vec<i64> = vec![1; num_groups];

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )?;
        let input_partitions = vec![vec![batch]];

        // Create constrained memory to trigger early emission but not completely fail
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(5 * 1024, 1.0) // fits the initial table but will trigger pressure
            .build_arc()?;

        let mut task_ctx = TaskContext::default().with_runtime(runtime);

        // Decide to skip on this batch before attempting an early emit.
        let mut session_config = task_ctx.session_config().clone();
        session_config = session_config.set(
            "datafusion.execution.batch_size",
            &datafusion_common::ScalarValue::UInt64(Some(1024)),
        );
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            &datafusion_common::ScalarValue::UInt64(Some(50)),
        );
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &datafusion_common::ScalarValue::Float64(Some(0.8)),
        );
        task_ctx = task_ctx.with_session_config(session_config);
        let task_ctx = Arc::new(task_ctx);

        // Create aggregate: COUNT(*) GROUP BY group_col
        let group_expr = vec![(col("group_col", &schema)?, "group_col".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        let exec = TestMemoryExec::try_new(&input_partitions, Arc::clone(&schema), None)?;
        let exec = Arc::new(TestMemoryExec::update_cache(&Arc::new(exec)));

        // Use Partial mode where the race condition occurs
        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr,
            vec![None],
            exec,
            Arc::clone(&schema),
        )?;

        // Execute and collect results
        let mut stream =
            PartialHashAggregateStream::new(&aggregate_exec, &Arc::clone(&task_ctx), 0)?
                .into_stream();
        let mut results = Vec::new();

        while let Some(result) = stream.next().await {
            let batch = result?;
            results.push(batch);
        }

        // Count total groups emitted
        let mut total_output_groups = 0;
        for batch in &results {
            total_output_groups += batch.num_rows();
        }

        assert_eq!(
            total_output_groups, num_groups,
            "Unexpected number of groups",
        );
        assert_eq!(
            aggregate_exec
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize(),
            0
        );

        // Disable skip aggregation so the same input is emitted on memory pressure.
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(5 * 1024, 1.0)
            .build_arc()?;
        let session_config = task_ctx.session_config().clone().set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &datafusion_common::ScalarValue::Float64(Some(2.0)),
        );
        let no_skip_task_ctx = Arc::new(
            TaskContext::default()
                .with_runtime(runtime)
                .with_session_config(session_config),
        );
        let mut stream =
            PartialHashAggregateStream::new(&aggregate_exec, &no_skip_task_ctx, 0)?
                .into_stream();
        while let Some(result) = stream.next().await {
            result?;
        }

        assert_eq!(
            aggregate_exec
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize(),
            1
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_skip_aggregation_probe_not_locked_until_skip()
    -> Result<()> {
        // Test that the probe is not locked until we actually decide to skip.
        // This allows us to continue evaluating the skip condition across multiple batches.
        //
        // Scenario:
        // - Batch 1: Hits rows threshold but NOT ratio threshold (low cardinality) -> don't skip
        // - Batch 2: Now hits ratio threshold (high cardinality) -> skip
        //
        // Without the fix, the probe would be locked after batch 1, preventing the skip
        // decision from being made on batch 2.

        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int32, false),
        ]));

        // Configure thresholds:
        // - probe_rows_threshold: 100 rows
        // - probe_ratio_threshold: 0.8 (80%)
        let probe_rows_threshold = 100;
        let probe_ratio_threshold = 0.8;

        // Batch 1: 100 rows with only 10 unique groups
        // Ratio: 10/100 = 0.1 (10%) < 0.8 -> should NOT skip
        // This will hit the rows threshold but not the ratio threshold
        let batch1_rows = 100;
        let batch1_groups = 10;
        let mut group_ids_batch1 = Vec::new();
        for i in 0..batch1_rows {
            group_ids_batch1.push((i % batch1_groups) as i32);
        }
        let values_batch1: Vec<i32> = vec![1; batch1_rows];

        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids_batch1)),
                Arc::new(Int32Array::from(values_batch1)),
            ],
        )?;

        // Batch 2: 360 rows with 360 unique NEW groups (starting from group 10)
        // After batch 2, total: 460 rows, 370 groups
        // Ratio: 370/460 is about 0.804 (80.4%) > 0.8 -> SHOULD decide to skip
        let batch2_rows = 360;
        let batch2_groups = 360;
        let group_ids_batch2: Vec<i32> = (batch1_groups..(batch1_groups + batch2_groups))
            .map(|x| x as i32)
            .collect();
        let values_batch2: Vec<i32> = vec![1; batch2_rows];

        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids_batch2)),
                Arc::new(Int32Array::from(values_batch2)),
            ],
        )?;

        // Batch 3: This batch should be skipped since we decided to skip after batch 2
        // 100 rows with 100 unique groups (continuing from where batch 2 left off)
        let batch3_rows = 100;
        let batch3_groups = 100;
        let batch3_start_group = batch1_groups + batch2_groups;
        let group_ids_batch3: Vec<i32> = (batch3_start_group
            ..(batch3_start_group + batch3_groups))
            .map(|x| x as i32)
            .collect();
        let values_batch3: Vec<i32> = vec![1; batch3_rows];

        let batch3 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids_batch3)),
                Arc::new(Int32Array::from(values_batch3)),
            ],
        )?;

        let input_partitions = vec![vec![batch1, batch2, batch3]];

        let runtime = RuntimeEnvBuilder::default().build_arc()?;
        let mut task_ctx = TaskContext::default().with_runtime(runtime);

        // Configure skip aggregation settings
        let mut session_config = task_ctx.session_config().clone();
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            &datafusion_common::ScalarValue::UInt64(Some(probe_rows_threshold)),
        );
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &datafusion_common::ScalarValue::Float64(Some(probe_ratio_threshold)),
        );
        task_ctx = task_ctx.with_session_config(session_config);
        let task_ctx = Arc::new(task_ctx);

        // Create aggregate: COUNT(*) GROUP BY group_col
        let group_expr = vec![(col("group_col", &schema)?, "group_col".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        let exec = TestMemoryExec::try_new(&input_partitions, Arc::clone(&schema), None)?;
        let exec = Arc::new(TestMemoryExec::update_cache(&Arc::new(exec)));

        // Use Partial mode
        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr,
            vec![None],
            exec,
            Arc::clone(&schema),
        )?;

        // Execute and collect results
        let mut stream =
            PartialHashAggregateStream::new(&aggregate_exec, &Arc::clone(&task_ctx), 0)?
                .into_stream();
        let mut results = Vec::new();

        while let Some(result) = stream.next().await {
            let batch = result?;
            results.push(batch);
        }

        // Check that skip aggregation actually happened.
        // The key metric is skipped_aggregation_rows.
        let metrics = aggregate_exec.metrics().unwrap();
        let skipped_rows = metrics
            .sum_by_name("skipped_aggregation_rows")
            .map(|m| m.as_usize())
            .unwrap_or(0);

        // We expect batch 3's rows to be skipped (100 rows)
        assert_eq!(
            skipped_rows, batch3_rows,
            "Expected batch 3's rows ({batch3_rows}) to be skipped",
        );

        Ok(())
    }

    #[rstest::rstest]
    #[case::unique((0, 40, 0), 1, 16, Some(64 * 1024), Some(24))]
    #[case::repeated((0, 40, 0), 2, 16, Some(64 * 1024), Some(0))]
    #[case::changing((0, 32, 256), 1, 1, None, None)]
    #[case::late_changing((32, 160, 256), 1, 1, None, None)]
    #[case::capped_retry((0, 195, 256), 1, 1, None, None)]
    #[case::empty((0, 0, 0), 1, 1, None, Some(0))]
    #[case::eof_after_probe((0, 1, 0), 1, 1, None, Some(0))]
    #[case::eof_after_skip((0, 5, 0), 1, 1, None, Some(4))]
    #[case::eof_after_reprobe((0, 6, 0), 1, 1, None, Some(4))]
    #[tokio::test]
    async fn test_partial_aggregation_skip_probe(
        #[case] phases: (usize, usize, usize),
        #[case] key_repeats: usize,
        #[case] probe_batches: usize,
        #[case] memory_limit: Option<usize>,
        #[case] expected_skipped_batches: Option<usize>,
    ) -> Result<()> {
        let (useful_prefix, unique_batches, useful_suffix) = phases;
        let total_batches = useful_prefix + unique_batches + useful_suffix;
        let batch_rows = 128;
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        let mut batches = vec![empty.clone()];
        let mut expected = BTreeMap::<i32, (i64, i64)>::new();
        for batch in 0..total_batches {
            let keys = (0..batch_rows)
                .map(|row| {
                    if (useful_prefix..useful_prefix + unique_batches).contains(&batch) {
                        ((batch * batch_rows + row) / key_repeats) as i32
                    } else {
                        (row % 8) as i32
                    }
                })
                .collect::<Vec<_>>();
            let values = (0..batch_rows)
                .map(|row| (batch * batch_rows + row) as i64)
                .collect::<Vec<_>>();
            for (&key, &value) in keys.iter().zip(&values) {
                let entry = expected.entry(key).or_default();
                entry.0 += 1;
                entry.1 += value;
            }
            batches.push(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(keys)),
                    Arc::new(Int64Array::from(values)),
                ],
            )?);
            batches.push(empty.clone());
        }
        let group_by = PhysicalGroupBy::new_single(vec![(
            col("group_col", &schema)?,
            "group_col".into(),
        )]);
        let expressions = [count_udaf(), sum_udaf()]
            .into_iter()
            .map(|udaf| {
                AggregateExprBuilder::new(
                    Arc::clone(&udaf),
                    vec![col("value_col", &schema)?],
                )
                .schema(Arc::clone(&schema))
                .alias(udaf.name())
                .build()
                .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let pool: Arc<dyn MemoryPool> = match memory_limit {
            Some(limit) => Arc::new(GreedyMemoryPool::new(limit)),
            None => Arc::new(UnboundedMemoryPool::default()),
        };
        let config = SessionConfig::new().with_batch_size(batch_rows).set_usize(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            probe_batches * batch_rows,
        );
        let context = Arc::new(
            TaskContext::default()
                .with_runtime(
                    RuntimeEnvBuilder::default()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                )
                .with_session_config(config),
        );
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            expressions,
            vec![None; 2],
            input,
            schema,
        )?;
        let stream = aggregate.execute_typed(0, &context)?;
        let output = collect(stream.into()).await?;
        let mut actual = BTreeMap::<i32, (i64, i64)>::new();
        for batch in &output {
            let keys = batch.column(0).as_primitive::<Int32Type>();
            let counts = batch.column(1).as_primitive::<Int64Type>();
            let sums = batch.column(2).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                let entry = actual.entry(keys.value(row)).or_default();
                entry.0 += counts.value(row);
                entry.1 += sums.value(row);
            }
        }
        assert_eq!(actual, expected);
        assert_eq!(pool.reserved(), 0);
        let metrics = aggregate.metrics().unwrap();
        let metric = |name| {
            metrics
                .sum_by_name(name)
                .map_or(0, |value| value.as_usize())
        };
        if memory_limit.is_some() {
            assert!(metric("early_emit_count") > 0, "expected early emission");
        }
        let skipped = metric("skipped_aggregation_rows");
        if let Some(expected) = expected_skipped_batches {
            assert_eq!(skipped, expected * batch_rows);
        } else {
            let output_rows: usize = output.iter().map(RecordBatch::num_rows).sum();
            assert!(
                output_rows < total_batches * batch_rows / 2,
                "repeated keys should be reduced after skipping: {output_rows} output rows"
            );
            assert!(
                skipped > 20 * batch_rows,
                "ineffective probes must return to skipping"
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case(true, 0)]
    #[case(false, 0)]
    #[case(true, 200)]
    #[tokio::test]
    async fn test_partial_aggregation_reprobes_memory_pressure(
        #[case] release_pressure: bool,
        #[case] release_after_skipped_batches: usize,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let batch_rows = 256;
        let num_batches = if release_after_skipped_batches == 0 {
            400
        } else {
            1200
        };
        let num_groups = 2048;
        let batches = (0..num_batches)
            .map(|batch| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int32Array::from_iter_values((0..batch_rows).map(
                            |row| ((batch * batch_rows + row) % num_groups) as i32,
                        ))),
                        Arc::new(Int64Array::from(vec![1; batch_rows])),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(512 * 1024));
        let pressure = MemoryConsumer::new("other operator").register(&pool);
        pressure.try_grow(496 * 1024)?;
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()?;
        let config = SessionConfig::new().with_batch_size(batch_rows).set_usize(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            16 * batch_rows,
        );
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_runtime(runtime)
                .with_session_config(config),
        );
        let input = TestMemoryExec::try_new_exec(
            std::slice::from_ref(&batches),
            Arc::clone(&schema),
            None,
        )?;
        let group_by = PhysicalGroupBy::new_single(vec![(
            col("group_col", &schema)?,
            "group_col".to_string(),
        )]);
        let count =
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?;
        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            vec![Arc::new(count)],
            vec![None],
            input,
            schema,
        )?;
        let mut stream = aggregate_exec.execute(0, task_ctx)?;
        let metrics = aggregate_exec.metrics().unwrap();
        let mut counts = BTreeMap::<i32, i64>::new();
        let mut output_rows = 0;
        while let Some(batch) = stream.next().await.transpose()? {
            let keys = batch.column(0).as_primitive::<Int32Type>();
            let values = batch.column(1).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                *counts.entry(keys.value(row)).or_default() += values.value(row);
            }
            output_rows += batch.num_rows();
            if release_pressure
                && metrics
                    .sum_by_name("skipped_aggregation_rows")
                    .is_some_and(|m| {
                        m.as_usize() > release_after_skipped_batches * batch_rows
                    })
            {
                pressure.free();
            }
        }
        assert_eq!(counts.len(), num_groups);
        assert!(
            counts
                .values()
                .all(|&count| count == (num_batches * batch_rows / num_groups) as i64)
        );
        let skipped = metrics
            .sum_by_name("skipped_aggregation_rows")
            .unwrap()
            .as_usize();
        assert!(
            skipped > 0,
            "memory pressure must initially trigger skipping"
        );
        if release_pressure {
            assert!(
                output_rows < num_batches * batch_rows * 3 / 4,
                "aggregation should recover after memory is released: {output_rows} output rows"
            );
        } else {
            assert!(
                output_rows > num_batches * batch_rows * 3 / 4,
                "persistent pressure must still prevent effective reduction: {output_rows} output rows"
            );
        }
        drop(stream);
        pressure.free();
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Builds a partial hash aggregate stream over a single input batch of
    /// `num_groups` distinct groups, running under `memory_limit` bytes.
    ///
    /// The input does not signal end-of-stream until `wait_finish` is called
    /// on the returned [`BarrierExec`], so any output produced before that can
    /// only come from early emission or switching to skip mode (normal output
    /// waits for all input).
    fn partial_stream_under_memory_limit(
        memory_limit: usize,
        batch_size: usize,
        num_groups: usize,
        skip_ratio_threshold: f64,
    ) -> Result<(
        SendableRecordBatchStream,
        Arc<BarrierExec>,
        Arc<datafusion_execution::runtime_env::RuntimeEnv>,
    )> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));

        let group_ids: Vec<i32> = (0..num_groups as i32).collect();
        let values: Vec<i64> = vec![1; num_groups];

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )?;
        partial_stream_from_batch(memory_limit, batch_size, batch, skip_ratio_threshold)
    }

    fn partial_stream_from_batch(
        memory_limit: usize,
        batch_size: usize,
        batch: RecordBatch,
        skip_ratio_threshold: f64,
    ) -> Result<(
        SendableRecordBatchStream,
        Arc<BarrierExec>,
        Arc<datafusion_execution::runtime_env::RuntimeEnv>,
    )> {
        let schema = batch.schema();
        let input_partitions = vec![vec![batch]];
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;

        let mut task_ctx = TaskContext::default().with_runtime(Arc::clone(&runtime));
        let session_config = task_ctx
            .session_config()
            .clone()
            .set(
                "datafusion.execution.batch_size",
                &datafusion_common::ScalarValue::UInt64(Some(batch_size as u64)),
            )
            .set_usize(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                batch_size,
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &datafusion_common::ScalarValue::Float64(Some(skip_ratio_threshold)),
            );
        task_ctx = task_ctx.with_session_config(session_config);
        let task_ctx = Arc::new(task_ctx);

        // Create aggregate: COUNT(*) GROUP BY group_col
        let group_expr = vec![(col("group_col", &schema)?, "group_col".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        let input = Arc::new(
            BarrierExec::new(input_partitions, Arc::clone(&schema))
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );

        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr,
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            Arc::clone(&schema),
        )?;

        let stream =
            PartialHashAggregateStream::new(&aggregate_exec, &task_ctx, 0)?.into_stream();

        Ok((stream, input, runtime))
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_partial_flush_releases_input_batch(
        #[values(0.8, 1.0)] skip_ratio: f64,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let values = Arc::new(Int64Array::from(vec![1; 4096]));
        let input_values = Arc::downgrade(&values);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..4096)), values],
        )?;
        let input = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(
                col("group_col", &schema)?,
                "group_col".into(),
            )]),
            vec![Arc::new(
                AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("count_value")
                    .build()?,
            )],
            vec![None],
            input,
            Arc::clone(&schema),
        )?;
        let config = SessionConfig::new()
            .with_batch_size(128)
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &datafusion_common::ScalarValue::Float64(Some(skip_ratio)),
            )
            .set_usize(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                128,
            );
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(32 * 1024, 1.0)
            .build_arc()?;
        let context = Arc::new(
            TaskContext::default()
                .with_runtime(Arc::clone(&runtime))
                .with_session_config(config),
        );
        let mut partial = PartialHashAggregateStream::new(&aggregate, &context, 0)?;
        // Move the batch into the stream so no source plan keeps another copy.
        partial.input = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok(batch)]),
        ));
        let mut stream = partial.into_stream();
        assert!(input_values.upgrade().is_some());
        let first = stream.next().await.unwrap()?;
        assert_eq!(first.num_rows(), 128);
        assert!(input_values.upgrade().is_none());
        drop(stream);
        assert_eq!(runtime.memory_pool.reserved(), 0);
        Ok(())
    }

    #[rstest::rstest]
    #[case::skip(0.8, 1_048_576, false)]
    #[case::skip_tight_pool(0.8, 32_768, false)]
    #[case::early_emit(1.0, 100_000, false)]
    #[case::early_emit_tight_pool(1.0, 32_768, false)]
    #[case::eof(1.0, 1_048_576, true)]
    #[tokio::test]
    async fn test_partial_flush_compacts_dictionary_keys(
        #[case] skip_ratio: f64,
        #[case] memory_limit: usize,
        #[case] finish_input: bool,
        #[values(false, true)] cancel_after_first: bool,
    ) -> Result<()> {
        let num_groups = 4096;
        let batch_size = 128;
        let keys = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter(
                (0..num_groups).map(|i| (i + 1 < num_groups).then_some(i as i32)),
            ),
            Arc::new(StringArray::from_iter_values(
                (0..num_groups).map(|i| format!("key_{i:04}")),
            )),
        )?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", keys.data_type().clone(), true),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(keys),
                Arc::new(Int64Array::from(vec![1; num_groups])),
            ],
        )?;
        let (mut stream, input, runtime) =
            partial_stream_from_batch(memory_limit, batch_size, batch, skip_ratio)?;
        if finish_input {
            input.wait_finish().await;
        }
        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("partial output should be available")
            .expect("partial output")?;
        if cancel_after_first {
            if memory_limit == 1_048_576 {
                assert!(runtime.memory_pool.reserved() > 0);
            }
            drop(first);
            drop(stream);
            assert_eq!(runtime.memory_pool.reserved(), 0);
            return Ok(());
        }
        if !finish_input {
            input.wait_finish().await;
        }
        let mut batches = vec![first];
        batches.extend(collect(stream).await?);
        let mut counts = BTreeMap::new();
        for batch in batches {
            assert!(batch.num_rows() <= batch_size);
            let keys = batch.column(0).as_dictionary::<Int32Type>();
            assert!(keys.values().len() <= batch_size);
            let decoded = arrow::compute::cast(keys, &DataType::Utf8)?;
            let decoded = decoded.as_string::<i32>();
            let values = batch.column(1).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                let key = (!decoded.is_null(row)).then(|| decoded.value(row).to_owned());
                *counts.entry(key).or_insert(0) += values.value(row);
            }
        }
        assert_eq!(counts.len(), num_groups);
        assert_eq!(counts.get(&None), Some(&1));
        for i in 0..num_groups - 1 {
            assert_eq!(counts.get(&Some(format!("key_{i:04}"))), Some(&1));
        }
        assert_eq!(runtime.memory_pool.reserved(), 0);
        Ok(())
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_partial_flush_allows_downstream_progress(
        #[values(0.8, 1.0)] skip_ratio: f64,
    ) -> Result<()> {
        use crate::filter::FilterExec;
        use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
        use datafusion_expr::Operator;
        use datafusion_physical_expr::expressions::{BinaryExpr, lit};

        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from_iter_values(0..4096)),
                Arc::new(Int64Array::from(vec![1; 4096])),
            ],
        )?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let groups = PhysicalGroupBy::new_single(vec![(
            col("group_col", &schema)?,
            "group_col".into(),
        )]);
        let expressions = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            expressions.clone(),
            vec![None],
            input,
            Arc::clone(&schema),
        )?);
        let predicate = Arc::new(BinaryExpr::new(
            col("group_col", &partial.schema())?,
            Operator::Eq,
            lit(0i32),
        ));
        // Keep this filter above Partial and emit immediately, so Final must
        // allocate while Partial still holds the remainder of its flush.
        let filtered =
            Arc::new(FilterExec::try_new(predicate, partial)?.with_batch_size(1)?);
        let final_aggregate = AggregateExec::try_new(
            AggregateMode::Final,
            groups.as_final(),
            expressions,
            vec![None],
            filtered,
            schema,
        )?;
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(32 * 1024, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()?;
        let config = SessionConfig::new()
            .with_batch_size(128)
            .set_usize(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                128,
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &datafusion_common::ScalarValue::Float64(Some(skip_ratio)),
            );
        let context = Arc::new(
            TaskContext::default()
                .with_runtime(Arc::clone(&runtime))
                .with_session_config(config),
        );
        let output = collect(final_aggregate.execute(0, context)?).await?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(output[0].column(0).as_primitive::<Int32Type>().value(0), 0);
        assert_eq!(output[0].column(1).as_primitive::<Int64Type>().value(0), 1);
        assert_eq!(runtime.memory_pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_accounts_held_batch_on_memory_pressure_while_slicing()
    -> Result<()> {
        let batch_size = 1024;
        let num_groups = 4 * batch_size;
        let memory_limit = 100 * 1024;
        let (mut stream, input, runtime) =
            partial_stream_under_memory_limit(memory_limit, batch_size, num_groups, 1.0)?;

        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("early emit should occur")
            .expect("stream ended early")?;
        assert_eq!(first.num_rows(), batch_size);

        let held_size = first.get_array_memory_size();
        assert!(runtime.memory_pool.reserved() >= held_size);

        let second = stream.next().await.expect("stream ended early")?;
        assert_eq!(second.num_rows(), batch_size);
        assert_eq!(
            first
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .inner()
                .data_ptr(),
            second
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .inner()
                .data_ptr(),
            "batches should slice one materialized state batch"
        );

        input.wait_finish().await;
        let mut total_rows = first.num_rows() + second.num_rows();
        while let Some(batch) = stream.next().await {
            total_rows += batch?.num_rows();
        }
        assert_eq!(total_rows, num_groups);
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_slices_when_held_batch_does_not_fit() -> Result<()>
    {
        let batch_size = 1024;
        let num_groups = 4 * batch_size;
        let memory_limit = 32 * 1024;
        let (mut stream, input, runtime) =
            partial_stream_under_memory_limit(memory_limit, batch_size, num_groups, 1.0)?;

        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("early emit should occur")
            .expect("stream ended early")?;
        assert_eq!(first.num_rows(), batch_size);
        assert!(first.get_array_memory_size() > memory_limit);
        assert!(runtime.memory_pool.reserved() < first.get_array_memory_size());

        input.wait_finish().await;
        let mut total_rows = first.num_rows();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            assert!(batch.num_rows() <= batch_size);
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, num_groups);
        assert_eq!(runtime.memory_pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_releases_held_batch_after_last_slice() -> Result<()>
    {
        let batch_size = 1024;
        let num_slices = 4;
        let num_groups = num_slices * batch_size;
        let memory_limit = 100 * 1024;
        let (mut stream, input, runtime) =
            partial_stream_under_memory_limit(memory_limit, batch_size, num_groups, 1.0)?;

        let mut held_size = 0;
        for slice_idx in 0..num_slices {
            let slice = if slice_idx == 0 {
                tokio::time::timeout(Duration::from_secs(5), stream.next())
                    .await
                    .expect("early emit should occur")
                    .expect("stream ended early")?
            } else {
                stream.next().await.expect("stream ended early")?
            };
            assert_eq!(slice.num_rows(), batch_size);
            held_size = slice.get_array_memory_size();
            if slice_idx + 1 < num_slices {
                assert!(runtime.memory_pool.reserved() >= held_size);
            } else {
                assert!(runtime.memory_pool.reserved() < held_size);
            }
        }
        assert!(held_size > 0);

        input.wait_finish().await;
        let mut total_rows = num_groups;
        while let Some(batch) = stream.next().await {
            total_rows += batch?.num_rows();
        }
        assert_eq!(total_rows, num_groups);
        Ok(())
    }

    #[derive(Clone, Copy)]
    enum Finish {
        Collect,
        DropDuringReplay,
        InputError,
    }

    #[tokio::test]
    async fn final_hash_spill_replay_with_other_partitions_holding_state() -> Result<()> {
        for spills in [1, 2, 3] {
            run_shared_pool_case(spills, Some(1024 * 1024), Finish::Collect).await?;
        }
        // Collision-mode scratch can exceed a fixed reference budget. Use an
        // unbounded pool so this case always exercises output without spilling.
        run_shared_pool_case(0, None, Finish::Collect).await
    }

    #[tokio::test]
    async fn final_hash_spill_replay_releases_memory_on_drop() -> Result<()> {
        run_shared_pool_case(1, Some(1024 * 1024), Finish::DropDuringReplay).await
    }

    #[tokio::test]
    async fn final_hash_spill_releases_memory_on_input_error() -> Result<()> {
        run_shared_pool_case(1, Some(1024 * 1024), Finish::InputError).await
    }

    /// Partition 0 spills `spills` times and replays while partitions 1..3
    /// keep their aggregate state in the same greedy pool. With `spills` at 0,
    /// partition 0 reads a fixed input that fits in memory.
    ///
    /// Input sizes follow the observed reservations, so the cases do not
    /// depend on the memory accounting of a platform or feature set.
    ///
    /// These cases cover the spill and replay lifecycle in a shared pool:
    /// results, spill metrics, and memory release. Case G in
    /// `aggregate_memory_spill.slt` covers the merge fan-in regression for
    /// issue #25423.
    async fn run_shared_pool_case(
        spills: usize,
        limit: Option<usize>,
        finish: Finish,
    ) -> Result<()> {
        const PARTITIONS: usize = 4;
        /// Partitions 1..3 hold at least this much state.
        const HELD_BYTES: usize = 512 * 1024;
        /// A case that never reaches its target fails instead of looping.
        const MAX_BATCHES: i64 = 1000;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let groups = PhysicalGroupBy::new_single(vec![
            (col("a", &schema)?, "a".into()),
            (col("b", &schema)?, "b".into()),
        ]);
        let expressions = vec![
            Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("s", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("min")
                    .build()?,
            ),
        ];
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            expressions.clone(),
            vec![None; 2],
            empty,
            Arc::clone(&schema),
        )?;
        let partial_schema = partial.schema();
        let input = TestMemoryExec::try_new_exec(
            &vec![vec![]; PARTITIONS],
            Arc::clone(&partial_schema),
            None,
        )?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            groups.as_final(),
            expressions,
            vec![None; 2],
            input,
            schema,
        )?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );

        let pool: Arc<dyn MemoryPool> = match limit {
            Some(limit) => Arc::new(GreedyMemoryPool::new(limit)),
            None => Arc::new(UnboundedMemoryPool::default()),
        };
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(128))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
        );
        let make_stream = |partition| -> Result<_> {
            let (sender, receiver) = mpsc::unbounded();
            let input = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&partial_schema),
                receiver,
            ));
            let stream = FinalHashAggregateStream::new_with_input(
                &aggregate, &context, partition, input,
            )?
            .into_stream();
            Ok((sender, stream))
        };

        // Construct the holders first. Their reservation is the baseline that
        // must survive partition 0's spill/replay lifecycle.
        let mut streams = vec![];
        let mut senders = vec![];
        for partition in 1..PARTITIONS {
            let (sender, stream) = make_stream(partition)?;
            senders.push(sender);
            streams.push(stream);
        }
        let mut expected = BTreeMap::new();
        let mut make_batch = |partition: i64, start: i64| {
            for value in start..start + 128 {
                let entry = expected
                    .entry((
                        partition,
                        if partition == 0 && value % 128 == 0 {
                            0
                        } else {
                            value
                        },
                    ))
                    .or_insert_with(|| (0, (value % 2).to_string()));
                entry.0 += value * 2;
            }
            RecordBatch::try_new(
                Arc::clone(&partial_schema),
                vec![
                    Arc::new(Int64Array::from(vec![partition; 128])),
                    Arc::new(Int64Array::from_iter_values((start..start + 128).map(
                        |value| {
                            if partition == 0 && value % 128 == 0 {
                                0
                            } else {
                                value
                            }
                        },
                    ))),
                    Arc::new(Int64Array::from_iter_values(
                        (start..start + 128).map(|v| v * 2),
                    )),
                    Arc::new(StringViewArray::from_iter_values(
                        (start..start + 128).map(|v| if v % 2 == 0 { "0" } else { "1" }),
                    )),
                ],
            )
            .unwrap()
        };
        // Channel inputs return Pending after each supplied batch, so the
        // interleaving below does not depend on task scheduling.
        let mut held_batches = 0;
        while pool.reserved() < HELD_BYTES {
            assert!(held_batches < MAX_BATCHES, "held state stays small");
            for (partition, (sender, stream)) in
                senders.iter().zip(streams.iter_mut()).enumerate()
            {
                let partition = partition + 1;
                sender
                    .unbounded_send(Ok(make_batch(partition as i64, held_batches * 128)))
                    .unwrap();
                assert!(stream.next().now_or_never().is_none());
            }
            held_batches += 1;
        }
        let held = pool.reserved();
        let spill_count = || aggregate.metrics().unwrap().spill_count().unwrap();
        assert_eq!(spill_count(), 0);

        // Do not include partition 0's empty table in `held`: it is correctly
        // released when that stream spills, errors, or is dropped.
        let (partition_zero_sender, mut first) = make_stream(0)?;
        // Feed partition 0 until it has spilled `spills` times. Key (0, 0)
        // repeats in every batch, so replay must merge its sum across runs.
        let mut batches = 0;
        loop {
            let done = if spills == 0 {
                batches == 70
            } else {
                spill_count() >= spills
            };
            if done {
                break;
            }
            assert!(batches < MAX_BATCHES, "partition 0 did not spill");
            partition_zero_sender
                .unbounded_send(Ok(make_batch(0, batches * 128)))
                .unwrap();
            assert!(first.next().now_or_never().is_none());
            batches += 1;
        }
        // Add groups after the last spill so replay also merges the final
        // in-memory run.
        for _ in 0..8 {
            partition_zero_sender
                .unbounded_send(Ok(make_batch(0, batches * 128)))
                .unwrap();
            assert!(first.next().now_or_never().is_none());
            batches += 1;
        }
        assert!(spill_count() >= spills);
        assert_eq!(spill_count() == 0, spills == 0);
        match finish {
            Finish::Collect => {
                partition_zero_sender.close_channel();
                let mut output = collect(first).await?;
                assert_eq!(pool.reserved(), held);
                for sender in &senders {
                    sender.close_channel();
                }
                for stream in streams.drain(..) {
                    output.extend(collect(stream).await?);
                }
                let mut actual = BTreeMap::new();
                for batch in output {
                    let a = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let b = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let sum = batch
                        .column(2)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let min = batch
                        .column(3)
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    for row in 0..batch.num_rows() {
                        assert!(
                            actual
                                .insert(
                                    (a.value(row), b.value(row)),
                                    (sum.value(row), min.value(row).to_string())
                                )
                                .is_none()
                        );
                    }
                }
                assert_eq!(actual, expected);
                assert_eq!(spill_count() == 0, spills == 0);
            }
            Finish::DropDuringReplay => {
                partition_zero_sender.close_channel();
                first.next().await.unwrap()?;
                assert!(pool.reserved() > held);
                drop(first);
                assert_eq!(pool.reserved(), held);
            }
            Finish::InputError => {
                partition_zero_sender
                    .unbounded_send(datafusion_common::exec_err!(
                        "injected input failure"
                    ))
                    .unwrap();
                let error = first.next().await.unwrap().unwrap_err();
                assert!(error.to_string().contains("injected input failure"));
                assert_eq!(pool.reserved(), held);
                drop(first);
            }
        }
        drop(streams);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Every row is a distinct group, so under memory pressure the stream
    /// emits every state. After the emit, `APPROX_DISTINCT` must release the
    /// hashes of the last batch (64 KB for 8192 rows), or reserving the empty
    /// table fails the limit.
    #[tokio::test]
    async fn emitted_states_release_accumulator_scratch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batches = [0..8192, 8192..16384, 16384..24576]
            .into_iter()
            .map(|range| {
                let values: ArrayRef = Arc::new(Int64Array::from_iter_values(range));
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::clone(&values), values],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]),
            vec![Arc::new(
                AggregateExprBuilder::new(
                    approx_distinct_udaf(),
                    vec![col("v", &schema)?],
                )
                .schema(Arc::clone(&schema))
                .alias("approx_distinct")
                .build()?,
            )],
            vec![None],
            input,
            schema,
        )?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );
        let output = collect_under_limit(&aggregate, 64 * 1024).await?;
        assert_eq!(output.iter().map(|b| b.num_rows()).sum::<usize>(), 24576);
        assert!(
            aggregate
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize()
                > 0
        );
        Ok(())
    }

    #[tokio::test]
    async fn final_hash_reserves_incoming_state_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?;
        let state_schema = partial.schema();
        // 64 rows that reference 1 MB of string keys, like the few rows of a `median` state.
        let key_str = "a".repeat(16 * 1024);
        let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..64).map(|_| key_str.as_str()),
        ));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
        let batch = RecordBatch::try_new(Arc::clone(&state_schema), vec![keys, values])?;
        let input = TestMemoryExec::try_new_exec(
            &[vec![batch]],
            Arc::clone(&state_schema),
            None,
        )?;
        let final_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            state_schema,
        )?);
        assert_eq!(
            final_aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );

        let config = SessionConfig::new();
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(64 * 1024)))
            .with_disk_manager_builder(
                datafusion_execution::disk_manager::DiskManagerBuilder::default()
                    .with_mode(
                        datafusion_execution::disk_manager::DiskManagerMode::Disabled,
                    ),
            )
            .build_arc()?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(config.clone())
                .with_runtime(runtime),
        );
        let err = collect(final_aggregate.execute(0, context)?)
            .await
            .unwrap_err();
        assert!(matches!(
            err.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(3 * 1024 * 1024)))
            .build_arc()?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime),
        );
        let output = collect(final_aggregate.execute(0, context)?).await?;
        let result = output[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(result.value(0), 64);
        Ok(())
    }

    /// Spilling the table makes room for a state batch that did not fit next to it.
    #[tokio::test]
    async fn final_hash_spills_to_admit_large_state_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        let regular_batch = {
            let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..4000).map(|i| format!("k_{i:04}")),
            ));
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 4000]));
            RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?
        };
        // 64 rows of 32 KB string keys (2 MB), like the few rows of a `median` state.
        let large_batch = {
            let large_str = "x".repeat(32 * 1024);
            let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..64).map(|i| format!("large_{i:02}_{large_str}")),
            ));
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
            RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?
        };
        let input = TestMemoryExec::try_new_exec(
            &[vec![regular_batch, large_batch]],
            Arc::clone(&state),
            None,
        )?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            Arc::clone(&state),
        )?);
        // Fits the large batch, but not next to the table of 4000 groups.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(2400 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        assert!(plan.metrics().unwrap().spill_count().unwrap() > 0);
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4064);
        let mut total = 0;
        for b in &output {
            total +=
                arrow::compute::sum(b.column(1).as_primitive::<Int64Type>()).unwrap_or(0);
        }
        assert_eq!(total, 4064);
        Ok(())
    }

    /// When an incoming state batch itself exceeds the memory pool, it is spilled
    /// directly to disk and processed via spill replay.
    #[tokio::test]
    async fn final_hash_spills_when_state_batch_exceeds_pool() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        // 64 rows of 32 KB string keys (2 MB).
        let large_str = "x".repeat(32 * 1024);
        let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..64).map(|i| format!("k_{i:02}_{large_str}")),
        ));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
        let large_batch = RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![large_batch]], Arc::clone(&state), None)?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            Arc::clone(&state),
        )?);
        // Pool is 1500 KB, smaller than the 2 MB incoming batch.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(1500 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        assert!(plan.metrics().unwrap().spill_count().unwrap() > 0);
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 64);
        let mut total = 0;
        for b in &output {
            total +=
                arrow::compute::sum(b.column(1).as_primitive::<Int64Type>()).unwrap_or(0);
        }
        assert_eq!(total, 64);
        Ok(())
    }

    /// Slices of a larger partial output share buffers that the partial
    /// aggregate still reserves, so only their rows are charged.
    #[tokio::test]
    async fn final_hash_does_not_charge_buffers_shared_by_slices() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        // A partial output of 1M groups (16 MB) emitted as 8192-row slices.
        let rows = 1 << 20;
        let output = RecordBatch::try_new(
            Arc::clone(&state),
            vec![
                Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(Int64Array::from(vec![1_i64; rows as usize])),
            ],
        )?;
        let slices = vec![output.slice(0, 8192), output.slice(8192, 8192)];
        let input = TestMemoryExec::try_new_exec(&[slices], Arc::clone(&state), None)?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            Arc::clone(&state),
        )?);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 16384);
        Ok(())
    }
}
