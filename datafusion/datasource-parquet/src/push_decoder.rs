// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Push-based Parquet decoder setup and stream driver.
//!
//! This module owns the push-decoder lifecycle:
//!
//! - [`DecoderBuilderConfig`] holds the shared options applied to the
//!   [`ParquetPushDecoderBuilder`] for a file scan, exposing a single `build`
//!   entry point.
//! - [`PushDecoderStreamState`] is the per-file stream driver. It owns a
//!   **single** [`ParquetPushDecoder`] plus an [`RgPlanEntry`] queue
//!   (`rg_plan`) and uses arrow-rs's [`ParquetRecordBatchReader`] iterator
//!   to pause at row-group boundaries. At each boundary the optional
//!   [`RowGroupPruner`] is consulted, and
//!   [`ParquetPushDecoder::retain_row_groups`] drops the row groups it proves
//!   unwinnable from the decoder's queue, so they are bypassed entirely: no
//!   fetch, no decode, no row-filter eval.
//!
//! The opener constructs both halves and hands the state off to
//! [`PushDecoderStreamState::into_stream`] for consumption.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{RecordBatch, UInt32Array};
use arrow::compute::take_record_batch;
use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use log::debug;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::metrics::ArrowReaderMetrics;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, RowFilter, RowSelectionPolicy,
};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::push_decoder::{
    PageKind, ParquetPushDecoder, ParquetPushDecoderBuilder, PlannedRange,
    RowGroupSelection, ScanPlan,
};
use parquet::file::metadata::ParquetMetaData;

use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_common_runtime::SpawnedTask;
use datafusion_execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};
use datafusion_physical_expr::expressions::DynamicFilterTracking;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, Gauge, ScopedTimerGuard,
};
use datafusion_pruning::{PruningPredicate, PruningPredicateBuilder};

use crate::ParquetFileMetrics;
use crate::decoder_projection::DecoderProjection;
use crate::metadata::missing_null_counts_are_zero;
use crate::metrics::{
    ByteProgress, ReadAheadMetrics, RowFilterSkippedFullyMatchedMetric,
};
use crate::row_filter::{
    PrebuiltRowFilterCandidate, prebuild_row_filter_candidates, row_filter_from_prebuilt,
};
use crate::row_group_filter::RowGroupPruningStatistics;

/// Shared options applied to the [`ParquetPushDecoderBuilder`] for a file
/// scan, and to any later rebuilds performed via
/// [`ParquetPushDecoder::into_builder`] at row-group boundaries (the
/// `RowFilter` toggle for fully matched row groups).
pub(crate) struct DecoderBuilderConfig<'a> {
    /// Projection mask installed on every decoder in the scan. Sourced from
    /// the file's [`DecoderProjection`].
    pub(crate) projection_mask: &'a ProjectionMask,
    pub(crate) batch_size: usize,
    pub(crate) arrow_reader_metrics: &'a ArrowReaderMetrics,
    pub(crate) force_filter_selections: bool,
    pub(crate) decoder_limit: Option<usize>,
}

impl DecoderBuilderConfig<'_> {
    /// Build a [`ParquetPushDecoderBuilder`] from row-group-local selections.
    ///
    /// The caller is expected to attach the
    /// [`RowFilter`] and predicate
    /// cache size on the returned builder.
    pub(crate) fn build(
        &self,
        row_group_selections: Vec<RowGroupSelection>,
        metadata: ArrowReaderMetadata,
    ) -> ParquetPushDecoderBuilder {
        let mut builder = ParquetPushDecoderBuilder::new_with_metadata(metadata)
            .with_projection(self.projection_mask.clone())
            .with_batch_size(self.batch_size)
            .with_metrics(self.arrow_reader_metrics.clone());
        if self.force_filter_selections {
            builder = builder.with_row_selection_policy(RowSelectionPolicy::Selectors);
        }
        builder = builder.with_row_group_selections(row_group_selections);
        if let Some(limit) = self.decoder_limit {
            builder = builder.with_limit(limit);
        }
        builder
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RgPlanEntry {
    pub(crate) rg_index: usize,
    /// `true` when static pruning proved every row of this RG satisfies the
    /// predicate, so the per-row `RowFilter` can be skipped as a no-op.
    pub(crate) fully_matched: bool,
    /// On-disk size of this row group, credited to the `bytes_processed` metric documented on
    /// [`ParquetFileMetrics`] once the scan is done with it.
    ///
    /// [`ParquetFileMetrics`]: crate::ParquetFileMetrics
    pub(crate) bytes: u64,
}

/// The initial per-file decoder state the opener builds and hands off to the
/// [`PushDecoderStreamState`] stream driver.
///
/// Named rather than a bare tuple so the fields carried out of the decoder
/// setup block stay self-documenting as more are added.
pub(crate) struct InitialDecoderState {
    /// The freshly built push decoder for this file.
    pub(crate) decoder: ParquetPushDecoder,
    /// The per-row-group plan, in the physical scan order the decoder reads.
    pub(crate) rg_plan: VecDeque<RgPlanEntry>,
    /// Whether the scan builds a runtime row-group pruner.
    pub(crate) pruner_eligible: bool,
    /// Whether the freshly built decoder carries a real (non-empty)
    /// [`RowFilter`]. `false` when the first row group is fully matched and
    /// the filter was suppressed at open time.
    pub(crate) filter_installed: bool,
    /// Cache that lets the stream rebuild the [`RowFilter`] at later
    /// row-group boundaries. `None` when the scan has no pushdown predicate.
    pub(crate) row_filter_context: Option<RowFilterContext>,
}

/// Runtime row-group pruner driven by a dynamic predicate (e.g. the
/// threshold expression a `TopK` operator pushes down).
///
/// Mirrors the [`FilePruner`](datafusion_pruning::FilePruner) pattern at
/// the row-group level: subscribes once to every still-incomplete dynamic
/// filter inside the predicate via
/// [`DynamicFilterTracker`](datafusion_physical_expr::expressions::DynamicFilterTracker)
/// and only rebuilds the [`PruningPredicate`] when one of those
/// subscriptions reports an update, then evaluates the cached predicate
/// against the statistics of the requested row groups.
pub(crate) struct RowGroupPruner {
    predicate: Arc<dyn PhysicalExpr>,
    arrow_schema: SchemaRef,
    parquet_metadata: Arc<ParquetMetaData>,
    /// Classifies the predicate's dynamic-filter content. The `Watching`
    /// variant carries a tracker that subscribes to every not-yet-complete
    /// dynamic filter; for `Static` / `AllComplete` the predicate cannot
    /// change so a single up-front `pruning_predicate` build suffices.
    tracking: DynamicFilterTracking,
    /// First-call sentinel: forces an initial `pruning_predicate` build
    /// even when `tracking` is `Static` / `AllComplete`.
    needs_initial_build: bool,
    /// Cached pruning predicate. `None` means we couldn't build one for the
    /// current generation (e.g. the predicate has no analyzable bounds);
    /// in that case we conservatively don't prune.
    pruning_predicate: Option<Arc<PruningPredicate>>,
    /// Metric for `build_pruning_predicate` failures (predicate creation).
    predicate_creation_errors: Count,
    /// Metric for `PruningPredicate::prune` failures (evaluating an
    /// already-built predicate against row-group statistics).
    predicate_evaluation_errors: Count,
    /// Cap on the `IN (...)` list size that the pruning predicate will
    /// rewrite into per-value statistics checks. Longer lists skip
    /// container-level pruning. Sourced from
    /// `datafusion.execution.parquet.max_in_list_size`.
    max_in_list_size: usize,
}

impl RowGroupPruner {
    pub(crate) fn new(
        predicate: Arc<dyn PhysicalExpr>,
        arrow_schema: SchemaRef,
        parquet_metadata: Arc<ParquetMetaData>,
        predicate_creation_errors: Count,
        predicate_evaluation_errors: Count,
        max_in_list_size: usize,
    ) -> Self {
        let tracking = DynamicFilterTracking::classify(&predicate);
        Self {
            predicate,
            arrow_schema,
            parquet_metadata,
            tracking,
            needs_initial_build: true,
            pruning_predicate: None,
            predicate_creation_errors,
            predicate_evaluation_errors,
            max_in_list_size,
        }
    }

    /// Returns `true` when the statistics for `row_group_indices` prove that
    /// every requested row group can be skipped under the current value of
    /// the dynamic predicate.
    ///
    /// On any error (predicate construction, statistics evaluation) the
    /// pruner conservatively returns `false` and logs the failure, so a
    /// flaky pruning path never silently drops data.
    pub(crate) fn should_prune(&mut self, row_group_indices: &[usize]) -> bool {
        if row_group_indices.is_empty() {
            return false;
        }

        // Refresh the cached `PruningPredicate` on the first call and
        // whenever a watched dynamic filter has advanced since we last
        // looked. `changed()` is a single atomic load per still-incomplete
        // filter — no tree walk on every check.
        let dynamic_changed = self
            .tracking
            .watcher()
            .is_some_and(|tracker| tracker.changed());
        if self.needs_initial_build || dynamic_changed {
            self.pruning_predicate = PruningPredicateBuilder::new()
                .with_file_schema(Arc::clone(&self.arrow_schema))
                .with_error_counter(&self.predicate_creation_errors)
                .with_max_in_list_size(self.max_in_list_size)
                .build(Arc::clone(&self.predicate));
            self.needs_initial_build = false;
        }

        let Some(pp) = self.pruning_predicate.as_ref() else {
            return false;
        };

        let row_group_metadatas = row_group_indices
            .iter()
            .map(|&i| self.parquet_metadata.row_group(i))
            .collect::<Vec<_>>();
        let stats = RowGroupPruningStatistics {
            parquet_schema: self.parquet_metadata.file_metadata().schema_descr(),
            column_orders: self
                .parquet_metadata
                .file_metadata()
                .column_orders()
                .map(Vec::as_slice),
            row_group_metadatas,
            arrow_schema: self.arrow_schema.as_ref(),
            missing_null_counts_as_zero: missing_null_counts_are_zero(
                self.parquet_metadata.file_metadata(),
            ),
        };

        match pp.prune(&stats) {
            // `prune` returns `false` per container that the predicate proves
            // cannot contain matching rows. We can skip the run only when
            // every requested row group is in that state.
            Ok(values) => values.iter().all(|&keep| !keep),
            Err(e) => {
                // The predicate was already built successfully (we hold `pp`);
                // this failure is in *evaluating* it against the row-group
                // stats, so it belongs in the evaluation-errors counter, not
                // creation-errors.
                debug!(
                    "Ignoring error evaluating runtime row-group pruning predicate: {e}"
                );
                self.predicate_evaluation_errors.add(1);
                false
            }
        }
    }
}

/// State for a stream that decodes a single Parquet file using a push-based decoder.
///
/// The [`transition`](Self::transition) method drives the decoder in a loop: it requests
/// byte ranges from the [`AsyncFileReader`], pushes the fetched data into the
/// [`ParquetPushDecoder`], and yields projected [`RecordBatch`]es until the file is
/// fully consumed.
pub(crate) struct PushDecoderStreamState {
    pub(crate) decoder: Option<ParquetPushDecoder>,
    pub(crate) active_reader: Option<ParquetRecordBatchReader>,
    pub(crate) rg_plan: VecDeque<RgPlanEntry>,
    /// The file reader. `None` with read-ahead, which owns the readers.
    pub(crate) reader: Option<Box<dyn AsyncFileReader>>,
    /// Per-file projection: the mask installed on every decoder and the
    /// per-batch transform applied by [`Self::project_batch`].
    pub(crate) decoder_projection: DecoderProjection,
    pub(crate) arrow_reader_metrics: ArrowReaderMetrics,
    pub(crate) predicate_cache_inner_records: Gauge,
    pub(crate) predicate_cache_records: Gauge,
    pub(crate) baseline_metrics: BaselineMetrics,
    /// Dynamic row-group pruner consulted at every row-group boundary.
    ///
    /// When the file scan was opened with a still-watching dynamic predicate
    /// (typically the threshold expression a `TopK` `SortExec` pushed down),
    /// we re-evaluate that predicate against the next pending RG's
    /// statistics and drop RGs the current threshold proves cannot
    /// contribute, with [`ParquetPushDecoder::retain_row_groups`]. `None`
    /// when the scan has no watching dynamic
    /// predicate or only one row group remains.
    pub(crate) row_group_pruner: Option<RowGroupPruner>,
    /// Count of row groups skipped at runtime by [`Self::row_group_pruner`].
    pub(crate) row_groups_pruned_dynamic: Count,
    /// Cache that lets the per-RG `fully_matched` toggle reinstall the
    /// parquet [`RowFilter`] when it flips from skip → install. `None` when
    /// the scan has no pushdown predicate (the toggle is then a no-op).
    pub(crate) row_filter_context: Option<RowFilterContext>,
    /// Whether the currently-installed decoder is running with a non-empty
    /// row filter. Toggled per RG by the `fully_matched` skip path.
    pub(crate) filter_installed: bool,
    /// Lazily-registered counter of suppression events for the per-row
    /// [`RowFilter`] (registered on first use so scans that never suppress
    /// don't carry a zero-valued counter).
    pub(crate) row_filter_skipped_fully_matched: RowFilterSkippedFullyMatchedMetric,
    /// How much of this file range the scan has finished with. Credited a row
    /// group at a time as they are decoded or skipped, and topped up to the
    /// full range when the stream is dropped.
    pub(crate) byte_progress: ByteProgress,
    /// Set when the scan emits each row group's rows in reverse order: the
    /// row group is decoded in full before any of it is returned, so one
    /// decoded row group is held in memory at a time.
    pub(crate) reverser: Option<RowGroupReverser>,
    /// Read-ahead, set by `read_ahead_bytes`. It does all fetches of the
    /// scan. Without [`Self::reverser`], [`Self::transition_streaming`]
    /// drives the decoder a batch at a time.
    pub(crate) read_ahead: Option<ReadAhead>,
}

/// A reusable, `Arc`-shared list of prebuilt row-filter candidates.
///
/// Wrapping the `Arc<Vec<_>>` keeps the "prebuilt candidates" concept behind
/// a named type and makes cloning it into stream state cheap.
#[derive(Clone)]
pub(crate) struct PrebuiltRowFilterCandidateList {
    inner: Arc<Vec<PrebuiltRowFilterCandidate>>,
}

impl PrebuiltRowFilterCandidateList {
    fn new(candidates: Vec<PrebuiltRowFilterCandidate>) -> Self {
        Self {
            inner: Arc::new(candidates),
        }
    }

    fn as_slice(&self) -> &[PrebuiltRowFilterCandidate] {
        &self.inner
    }
}

/// Cache that lets [`PushDecoderStreamState`] rebuild the parquet
/// [`RowFilter`] mid-scan: it keeps the prebuilt candidate list alongside the
/// stream so a non-fully-matched row group can be re-wrapped into a fresh
/// [`RowFilter`] without redoing the tree walks and column resolution the
/// initial build did.
pub(crate) struct RowFilterContext {
    /// Prebuilt candidates: expression already column-reassigned, projection
    /// mask already resolved. Shared across the file's row groups.
    pub(crate) prebuilt: PrebuiltRowFilterCandidateList,
    pub(crate) reorder_predicates: bool,
    pub(crate) file_metrics: ParquetFileMetrics,
    pub(crate) max_predicate_cache_size: Option<usize>,
}

impl RowFilterContext {
    /// Precompute the candidate list from the raw predicate + file schema +
    /// metadata. Returns `None` when the predicate has no push-downable
    /// conjuncts (mirrors the file-open path behaviour).
    pub(crate) fn try_new(
        predicate: &Arc<dyn PhysicalExpr>,
        physical_file_schema: &SchemaRef,
        file_metadata: &Arc<ParquetMetaData>,
        reorder_predicates: bool,
        file_metrics: ParquetFileMetrics,
        max_predicate_cache_size: Option<usize>,
    ) -> Option<Self> {
        match prebuild_row_filter_candidates(
            predicate,
            physical_file_schema,
            file_metadata.as_ref(),
        ) {
            Ok(Some(prebuilt)) => Some(Self {
                prebuilt: PrebuiltRowFilterCandidateList::new(prebuilt),
                reorder_predicates,
                file_metrics,
                max_predicate_cache_size,
            }),
            Ok(None) => None,
            Err(e) => {
                debug!("Ignoring error prebuilding row filter candidates: {e}");
                None
            }
        }
    }

    /// Whether any pushed-down predicate reads this Parquet leaf column.
    pub(crate) fn reads_leaf(&self, leaf_idx: usize) -> bool {
        self.prebuilt
            .as_slice()
            .iter()
            .any(|candidate| candidate.reads_leaf(leaf_idx))
    }

    /// Build a fresh [`RowFilter`] for the next non-fully-matched run using
    /// the cached candidates. Cheap: no tree walks, only counter allocation
    /// and (optionally) a sort by `required_bytes`.
    ///
    /// Infallible by construction: [`Self::try_new`] only produces a context
    /// when the prebuilt candidate list is non-empty.
    pub(crate) fn build_row_filter(&self) -> RowFilter {
        row_filter_from_prebuilt(
            self.prebuilt.as_slice(),
            self.reorder_predicates,
            &self.file_metrics,
        )
    }
}

impl PushDecoderStreamState {
    /// Drive the state machine to completion as a [`futures::Stream`] of record batches.
    ///
    /// The returned stream is fused and boxed so the caller can wrap it (for
    /// example, with an early-stopping adapter) without naming the unfold type.
    pub(crate) fn into_stream(self) -> BoxStream<'static, Result<RecordBatch>> {
        futures::stream::unfold(self, |state| async move { state.transition().await })
            .fuse()
            .boxed()
    }

    /// Advances the decoder state machine until the next [`RecordBatch`] is
    /// produced, the file is fully consumed, or an error occurs.
    ///
    /// On each iteration the decoder is polled via [`ParquetPushDecoder::try_decode`]:
    /// - [`NeedsData`](DecodeResult::NeedsData) – the requested byte ranges are
    ///   fetched from the [`AsyncFileReader`] and fed back into the decoder.
    /// - [`Data`](DecodeResult::Data) – a decoded batch is projected and returned.
    /// - [`Finished`](DecodeResult::Finished) – signals end-of-stream (`None`).
    ///
    /// Takes `self` by value (rather than `&mut self`) so the generated future
    /// owns the state directly. This avoids a Stacked Borrows violation under
    /// miri where `&mut self` creates a single opaque borrow that conflicts
    /// with `unfold`'s ownership across yield points.
    async fn transition(mut self) -> Option<(Result<RecordBatch>, Self)> {
        // Everything below is CPU work (decoding, row group pruning, building
        // readers, projection) except fetching byte ranges, so the timer runs
        // for the whole transition and is paused only across that await.
        // Cloning `Time` shares the underlying counter and keeps the guard
        // from borrowing `self`. The guard records on drop, which covers
        // every return.
        if self.read_ahead.is_some() && self.reverser.is_none() {
            return self.transition_streaming().await;
        }
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();
        loop {
            // Step 0: a reversed row group still being emitted.
            if let Some(batch) = self.reverser.as_mut().and_then(RowGroupReverser::pop) {
                return Some((Ok(batch), self));
            }

            // Step 1: drain a batch from the active reader if any.
            if let Some(reader) = self.active_reader.as_mut() {
                match reader.next() {
                    Some(Ok(batch)) => {
                        self.copy_arrow_reader_metrics();
                        let result = self.project_batch(&batch);
                        let Some(reverser) = self.reverser.as_mut() else {
                            return Some((result, self));
                        };
                        // Reverse mode holds the row group until it is fully
                        // decoded. Yield between its batches so that decoding
                        // a large row group does not block cancellation.
                        if let Err(e) = result.and_then(|batch| reverser.push(batch)) {
                            return Some((Err(e), self));
                        }
                        timer.stop();
                        tokio::task::yield_now().await;
                        timer.restart();
                        continue;
                    }
                    Some(Err(e)) => {
                        return Some((Err(DataFusionError::from(e)), self));
                    }
                    None => {
                        // Reader exhausted: drop and fall through to per-RG
                        // boundary handling, then try_next_reader.
                        self.active_reader = None;
                        // In reverse mode, emit the row group from step 0
                        // first.
                        if let Some(reverser) = self.reverser.as_mut() {
                            if let Err(e) = reverser.finish() {
                                return Some((Err(e), self));
                            }
                            continue;
                        }
                    }
                }
            }

            // Step 2: row-group boundary work (pruning, filter toggle), then
            // read-ahead (after pruning).
            if self.read_ahead.is_some()
                && let Err(e) = self.land_ready()
            {
                return Some((Err(e), self));
            }
            match self.handle_row_group_boundary() {
                Ok(true) => return None,
                Ok(false) => {}
                Err(e) => return Some((Err(e), self)),
            }
            self.sync_memory();
            if let Err(e) = self.start_read_ahead() {
                return Some((Err(e), self));
            }

            // Step 3: drive the decoder.
            let decoder = self.decoder.as_mut().expect("decoder present");
            let decoded = decoder.try_next_reader();
            self.follow_decoder();
            match decoded {
                Ok(DecodeResult::NeedsData(ranges)) => {
                    if let Err(e) = self.fetch(ranges, &mut timer).await {
                        return Some((Err(e), self));
                    }
                }
                Ok(DecodeResult::Data(reader)) => {
                    self.active_reader = Some(reader);
                }
                Ok(DecodeResult::Finished) => {
                    self.finish_row_groups();
                    return None;
                }
                Err(e) => {
                    return Some((Err(DataFusionError::from(e)), self));
                }
            }
        }
    }

    /// Fetch `ranges` for the default driver and push them into the decoder,
    /// through read-ahead if it is set. Pauses `compute` while it waits.
    async fn fetch(
        &mut self,
        ranges: Vec<Range<u64>>,
        compute: &mut ScopedTimerGuard<'_>,
    ) -> Result<()> {
        if self.read_ahead.is_some() {
            return self.fetch_needed(ranges, compute).await;
        }
        compute.stop();
        let data = self
            .reader
            .as_mut()
            .expect("the reader is set without read-ahead")
            .get_byte_ranges(ranges.clone())
            .await;
        compute.restart();
        self.decoder
            .as_mut()
            .expect("decoder present")
            .push_ranges(ranges, data?)?;
        Ok(())
    }

    /// Row-group boundary work, shared by both drivers. Returns `Ok(true)`
    /// when the stream should finish.
    ///
    /// At a row-group boundary, drop every queued row group that the pruner
    /// proves cannot contribute, then toggle the per-row `RowFilter` for the
    /// next row group. The toggle rebuilds the decoder, and
    /// [`ParquetPushDecoder::into_builder`] errors mid-row-group. The pruner
    /// is stateful and idempotent, so waiting for the next boundary loses
    /// nothing.
    fn handle_row_group_boundary(&mut self) -> Result<bool> {
        let at_boundary = self
            .decoder
            .as_ref()
            .expect("decoder present")
            .is_at_row_group_boundary();
        if !at_boundary || self.rg_plan.is_empty() {
            return Ok(false);
        }
        let pruned = self.prune_row_groups()?;
        if self.rg_plan.is_empty() {
            return Ok(true);
        }
        let toggled = self.toggle_row_filter()?;
        if pruned > 0 || toggled {
            self.reset_read_ahead_plan();
        }
        Ok(false)
    }

    /// Credit the row groups that the decoder is done with, after each call
    /// that can start a row group: the row groups before its active row group,
    /// which it skipped without a reader, and the active one.
    ///
    /// `rg_plan` then holds only row groups that the decoder has not started:
    /// the row groups that [`ParquetPushDecoder::retain_row_groups`] can drop.
    fn follow_decoder(&mut self) {
        let Some(active) = self
            .decoder
            .as_ref()
            .expect("decoder present")
            .active_row_group()
        else {
            return;
        };
        let Some(idx) = self.rg_plan.iter().position(|e| e.rg_index == active) else {
            return;
        };
        for entry in self.rg_plan.drain(..=idx) {
            self.byte_progress.credit(entry.bytes);
        }
        if let Some(read_ahead) = self.read_ahead.as_mut() {
            let live: HashSet<usize> = self
                .rg_plan
                .iter()
                .map(|entry| entry.rg_index)
                .chain([active])
                .collect();
            read_ahead.covered.retain(|_, rg, _| live.contains(&rg));
        }
    }

    /// Credit the row groups that the decoder will not read: it has finished.
    fn finish_row_groups(&mut self) {
        for entry in self.rg_plan.drain(..) {
            self.byte_progress.credit(entry.bytes);
        }
    }

    /// The row group the decoder reads next, if it has not started it.
    fn next_row_group(&self) -> Result<Option<&RgPlanEntry>> {
        let next = self
            .decoder
            .as_ref()
            .expect("decoder present")
            .peek_next_row_group()?;
        Ok(next.and_then(|next| self.rg_plan.iter().find(|e| e.rg_index == next)))
    }

    /// Drop the queued row groups that the dynamic pruner proves cannot
    /// contribute, and return how many were dropped.
    fn prune_row_groups(&mut self) -> Result<usize> {
        let Some(pruner) = self.row_group_pruner.as_mut() else {
            return Ok(0);
        };
        let mut pruned = HashSet::new();
        let dropped = self
            .decoder
            .as_mut()
            .expect("decoder present")
            .retain_row_groups(|queued| {
                let row_group = queued.row_group_index();
                let prune = pruner.should_prune(&[row_group]);
                if prune {
                    pruned.insert(row_group);
                }
                !prune
            })?;
        if dropped == 0 {
            return Ok(0);
        }
        self.row_groups_pruned_dynamic.add(dropped);
        let byte_progress = &mut self.byte_progress;
        self.rg_plan.retain(|entry| {
            let keep = !pruned.contains(&entry.rg_index);
            if !keep {
                // The scan is done with this row group's bytes.
                byte_progress.credit(entry.bytes);
            }
            keep
        });
        Ok(dropped)
    }

    /// Install the per-row `RowFilter` for the next row group, or suppress it
    /// if the row group is fully matched, by rebuilding the decoder. Returns
    /// whether it rebuilt the decoder.
    fn toggle_row_filter(&mut self) -> Result<bool> {
        // `desired_filter` is `Some(true)` when the next RG needs a real
        // filter, `Some(false)` when it is fully-matched (filter is a no-op, so
        // we suppress it), and `None` when there is no pushdown predicate at
        // all (toggling is meaningless).
        let desired_filter: Option<bool> = match self.row_filter_context {
            Some(_) => self.next_row_group()?.map(|e| !e.fully_matched),
            None => None,
        };
        let Some(want_filter) =
            desired_filter.filter(|&want| want != self.filter_installed)
        else {
            return Ok(false);
        };

        let decoder = self.decoder.take().expect("decoder present");
        let mut builder = decoder.into_builder().map_err(DataFusionError::from)?;
        if want_filter {
            let ctx = self
                .row_filter_context
                .as_ref()
                .expect("a desired filter implies a context");
            builder = builder.with_row_filter(ctx.build_row_filter());
            if let Some(cap) = ctx.max_predicate_cache_size {
                builder = builder.with_max_predicate_cache_size(cap);
            }
            self.filter_installed = true;
        } else {
            // Skip per-row filtering for the upcoming fully-matched RG.
            builder = builder.with_row_filter(RowFilter::new(vec![]));
            self.filter_installed = false;
            self.row_filter_skipped_fully_matched.add_one();
        }
        self.decoder = Some(builder.build().map_err(DataFusionError::from)?);
        Ok(true)
    }

    /// Follow a decoder that dropped row groups or was rebuilt: a held
    /// [`ScanPlan`] is a snapshot of the row groups queued when it was made.
    fn reset_read_ahead_plan(&mut self) {
        let Some(read_ahead) = self.read_ahead.as_mut() else {
            return;
        };
        let decoder = self.decoder.as_ref().expect("decoder present");
        let filter = self
            .row_filter_context
            .as_ref()
            .filter(|_| self.filter_installed);
        let whole_chunks = Self::whole_chunk_leaves(
            read_ahead.whole_chunks.len(),
            self.reverser.is_some(),
            filter,
        );
        let projection = self.decoder_projection.projection_mask();
        read_ahead.reset_plan(decoder.scan_plan(), whole_chunks, |leaf| {
            projection.leaf_included(leaf)
                || filter.is_some_and(|ctx| ctx.reads_leaf(leaf))
        });
    }

    /// Copies metrics from ArrowReaderMetrics (the metrics collected by the
    /// arrow-rs parquet reader) to the parquet file metrics for DataFusion
    fn copy_arrow_reader_metrics(&self) {
        if let Some(v) = self.arrow_reader_metrics.records_read_from_inner() {
            self.predicate_cache_inner_records.set(v);
        }
        if let Some(v) = self.arrow_reader_metrics.records_read_from_cache() {
            self.predicate_cache_records.set(v);
        }
    }

    fn project_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        self.decoder_projection.map(batch)
    }
}

/// Buffers one row group's decoded batches and returns them with the row
/// group's rows in reverse order.
pub(crate) struct RowGroupReverser {
    /// The scan's row limit, if any. No more than this many rows of a row
    /// group can reach the output, so only its last `limit` rows are kept.
    limit: Option<usize>,
    /// The row group's batches as decoded so far.
    pending: VecDeque<RecordBatch>,
    /// Rows in [`Self::pending`].
    pending_rows: usize,
    /// The finished row group's batches, each already row-reversed and kept
    /// in decode order, so popping from the end yields the row group back to
    /// front.
    reversed: Vec<RecordBatch>,
    /// Charges the memory pool for the batches held. `None` when the scan was
    /// opened without a pool.
    reservation: Option<MemoryReservation>,
}

impl RowGroupReverser {
    pub(crate) fn new(
        limit: Option<usize>,
        reservation: Option<MemoryReservation>,
    ) -> Self {
        Self {
            limit,
            pending: VecDeque::new(),
            pending_rows: 0,
            reversed: Vec::new(),
            reservation,
        }
    }

    /// Returns the next batch of the finished row group, last rows first.
    fn pop(&mut self) -> Option<RecordBatch> {
        let batch = self.reversed.pop()?;
        if let Some(reservation) = &self.reservation {
            reservation.shrink(batch.get_array_memory_size());
        }
        Some(batch)
    }

    /// Adds the next decoded batch of the current row group. Under
    /// [`Self::limit`], batches that fall entirely before the row group's last
    /// `limit` rows are dropped as soon as later batches cover the limit, so
    /// at most `limit` rows plus one batch are held.
    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if let Some(reservation) = &self.reservation {
            reservation.try_grow(batch.get_array_memory_size())?;
        }
        self.pending_rows += batch.num_rows();
        self.pending.push_back(batch);
        if let Some(limit) = self.limit {
            while let Some(front) = self.pending.front()
                && self.pending_rows - front.num_rows() >= limit
            {
                self.pending_rows -= front.num_rows();
                if let Some(dropped) = self.pending.pop_front()
                    && let Some(reservation) = &self.reservation
                {
                    reservation.shrink(dropped.get_array_memory_size());
                }
            }
        }
        Ok(())
    }

    /// Ends the current row group: trims it to its last `limit` rows and
    /// reverses it, ready for [`Self::pop`].
    fn finish(&mut self) -> Result<()> {
        if let Some(limit) = self.limit
            && self.pending_rows > limit
            && let Some(front) = self.pending.front_mut()
        {
            let excess = self.pending_rows - limit;
            *front = front.slice(excess, front.num_rows() - excess);
        }
        self.pending_rows = 0;
        // The reversed copies replace the decoded batches, so the
        // reservation is resized to exactly what is stored, which `pop`
        // releases batch by batch.
        for batch in self.pending.drain(..) {
            self.reversed.push(reverse_batch_rows(&batch)?);
        }
        if let Some(reservation) = &self.reservation {
            let stored = self
                .reversed
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum();
            reservation.try_resize(stored)?;
        }
        Ok(())
    }
}

// `datafusion.execution.parquet.read_ahead_bytes`: a batch-granular push
// decoder (`RequestGranularity::Batch`) plus [`ReadAhead`], which fetches
// [`ParquetPushDecoder::scan_plan`] ranges within a byte window.

/// The most fetches that read-ahead keeps in flight for a file, and so the
/// most readers it holds. The window in bytes is the main limit.
const MAX_FETCHES_IN_FLIGHT: usize = 8;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;

/// Creates a reader for the file, with the call that the opener makes. Each
/// fetch in flight uses its own reader.
pub(crate) type ReaderFactory = Box<dyn Fn() -> Result<Box<dyn AsyncFileReader>> + Send>;

/// The largest gap between two ranges that one fetch reads through. The gap
/// costs bytes, a separate fetch costs a round trip.
fn gap_limit(window: u64) -> u64 {
    (window / 16).clamp(64 * KIB, MIB)
}

/// The size of a read-ahead fetch of a row group that does not fit in the
/// free window: large enough to be worth a round trip, small enough that
/// several fit in the window.
fn target_part(window: u64) -> u64 {
    (window / 2).clamp(64 * KIB, 8 * MIB)
}

/// The smallest range pushed into the decoder: a planned range, or the
/// byte-contiguous planned ranges of a column chunk that the decoder requests
/// as one range. The decoder serves a request only from one pushed buffer
/// that contains all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unit {
    range: Range<u64>,
    row_group: usize,
    column: usize,
    /// A dictionary page, which is fetched as its own run. See [`merge_runs`].
    dictionary: bool,
}

impl Unit {
    fn len(&self) -> u64 {
        self.range.end - self.range.start
    }
}

/// The units of one row group that read-ahead has not taken, in plan order.
struct PlannedRowGroup {
    row_group: usize,
    units: VecDeque<Unit>,
    /// Total length of `units`.
    bytes: u64,
}

/// The units of one row group's planned ranges, in plan order. The ranges of
/// a column in `whole_chunks` merge into units of byte-contiguous ranges, at
/// the place of the first of them. The dictionary page of such a column is
/// inside its unit, as it is inside the decoder's request.
fn units_of(ranges: Vec<PlannedRange>, whole_chunks: &[bool]) -> Vec<Unit> {
    let mut units: Vec<Unit> = Vec::with_capacity(ranges.len());
    // The index in `units` of the last unit of each whole-chunk column.
    let mut last: HashMap<usize, usize> = HashMap::new();
    for planned in ranges {
        let column = planned.column;
        if whole_chunks.get(column).copied().unwrap_or(false) {
            if let Some(&idx) = last.get(&column)
                && units[idx].range.end == planned.range.start
            {
                units[idx].range.end = planned.range.end;
                units[idx].dictionary = false;
                continue;
            }
            last.insert(column, units.len());
        }
        units.push(Unit {
            range: planned.range,
            row_group: planned.row_group,
            column,
            dictionary: planned.kind == PageKind::Dictionary,
        });
    }
    units
}

/// Merges ranges, sorted by start, into runs. A run takes the next range if
/// both are in the same row group, the gap between them is at most
/// `gap_limit`, and the run stays within `max_len` bytes.
///
/// A dictionary page (the `bool`) is always a run of its own. The decoder
/// holds a column chunk's dictionary page until the row group ends, and any
/// slice it holds keeps the whole run's allocation, and its charge, alive.
/// Merged with data pages, the dictionary page would keep the window full
/// for the rest of a large row group.
fn merge_runs(
    ranges: impl IntoIterator<Item = (Range<u64>, usize, bool)>,
    gap_limit: u64,
    max_len: u64,
) -> Vec<(Range<u64>, usize)> {
    let mut runs: Vec<(Range<u64>, usize)> = vec![];
    // Whether the last run is a dictionary page.
    let mut last_alone = false;
    for (range, row_group, alone) in ranges {
        if !alone
            && !last_alone
            && let Some((run, run_row_group)) = runs.last_mut()
            && *run_row_group == row_group
            && range.start <= run.end.saturating_add(gap_limit)
            && range.end.max(run.end) - run.start <= max_len
        {
            run.end = run.end.max(range.end);
            continue;
        }
        runs.push((range, row_group));
        last_alone = alone;
    }
    runs
}

/// One fetch: a contiguous byte range of one row group, read with one
/// [`AsyncFileReader::get_bytes`] call and pushed into the decoder as one
/// buffer. It includes the gaps between the units it was made for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Run {
    range: Range<u64>,
    row_group: usize,
    /// The decoder asked for bytes of this run, so it is pushed even if its
    /// row group is no longer live.
    required: bool,
}

impl Run {
    fn len(&self) -> u64 {
        self.range.end - self.range.start
    }

    fn contains(&self, range: &Range<u64>) -> bool {
        self.range.start <= range.start && range.end <= self.range.end
    }
}

/// What a background fetch returns: the reader and the data.
type FetchResult = (Box<dyn AsyncFileReader>, parquet::errors::Result<Bytes>);

struct InFlight {
    id: u64,
    run: Run,
    task: SpawnedTask<FetchResult>,
}

/// A run pushed into the decoder. The decoder holds slices of `data` until
/// it releases them.
struct Landed {
    data: Bytes,
    row_group: usize,
}

/// Byte ranges that are fetched or in flight, so that read-ahead does not
/// fetch them again.
#[derive(Default)]
struct Coverage {
    /// Keyed by `(start, end)`. The value is the row group and, for a
    /// planned unit, its column. A range the decoder asked for has no column.
    ranges: BTreeMap<(u64, u64), (usize, Option<usize>)>,
    /// At least the length of the longest range in `ranges`, so that a
    /// lookup stops after the ranges that can contain the requested range.
    max_len: u64,
}

impl Coverage {
    fn insert(&mut self, range: &Range<u64>, row_group: usize, column: Option<usize>) {
        self.max_len = self.max_len.max(range.end - range.start);
        self.ranges
            .insert((range.start, range.end), (row_group, column));
    }

    /// Whether one range in the coverage contains all of `range`.
    fn contains(&self, range: &Range<u64>) -> bool {
        self.ranges
            .range(..=(range.start, u64::MAX))
            .rev()
            .take_while(|((start, _), _)| start.saturating_add(self.max_len) >= range.end)
            .any(|((_, end), _)| *end >= range.end)
    }

    fn retain(&mut self, mut keep: impl FnMut(Range<u64>, usize, Option<usize>) -> bool) {
        self.ranges
            .retain(|&(start, end), &mut (row_group, column)| {
                keep(start..end, row_group, column)
            });
    }
}

/// Accounts read-ahead in the [`MemoryPool`]: the runs pushed into the
/// decoder that it still holds, plus the runs in flight, each at its full
/// length including gaps. Bytes the decoder asks for are always reserved.
/// Speculative read-ahead takes only what the pool can grant.
pub(crate) struct ReadAheadMemory {
    pool: Arc<dyn MemoryPool>,
    reservation: MemoryReservation,
}

impl ReadAheadMemory {
    /// Register a consumer in `pool`, or in an unbounded pool if `None`.
    pub(crate) fn new(pool: Option<Arc<dyn MemoryPool>>, partition: usize) -> Self {
        let pool = pool.unwrap_or_else(|| Arc::new(UnboundedMemoryPool::default()));
        let reservation =
            MemoryConsumer::new(format!("ParquetReadAhead[{partition}]")).register(&pool);
        Self { pool, reservation }
    }

    /// Reserve bytes the decoder needs. Never fails and can exceed the pool
    /// limit: the decoder cannot continue without these bytes.
    fn reserve_required(&self, bytes: u64) {
        self.reservation.grow(to_usize(bytes));
    }

    /// Bytes the pool can grant now. Unlimited if the pool has no limit or
    /// does not report one (then [`Self::try_reserve_speculative`] decides).
    fn available(&self) -> u64 {
        match self.pool.memory_limit() {
            MemoryLimit::Finite(limit) => {
                limit.saturating_sub(self.pool.reserved()) as u64
            }
            MemoryLimit::Infinite | MemoryLimit::Unknown => u64::MAX,
        }
    }

    /// Reserve bytes for speculative read-ahead. `false` if the pool refuses.
    fn try_reserve_speculative(&self, bytes: u64) -> bool {
        self.reservation.try_grow(to_usize(bytes)).is_ok()
    }

    /// Set the reservation to what is held plus what is in flight.
    fn sync(&self, held: u64, in_flight: u64) {
        self.reservation
            .resize(to_usize(held.saturating_add(in_flight)));
    }
}

fn to_usize(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// Read-ahead for a scan with `read_ahead_bytes`. It owns the fetching: it
/// reads the decoder's [`ScanPlan`] as far as the window reaches, merges the
/// planned ranges into runs, fetches each run with its own reader, and pushes
/// each run into the decoder as one buffer. It also fetches the ranges that
/// the decoder asks for.
///
/// The window bounds the bytes of runs in flight plus the bytes of landed
/// runs that the decoder still holds. A read-ahead fetch starts when the
/// window has room for `min(target_part, rest of the next row group)`
/// bytes. It takes the rest of the row group if that fits in the free
/// window, and a part of about [`target_part`] bytes if not.
pub(crate) struct ReadAhead {
    window: u64,
    /// The rest of the decoder's plan, after `lookahead`.
    plan: ScanPlan,
    /// The first planned range of the row group after the last one in
    /// `planned`.
    lookahead: Option<PlannedRange>,
    /// Row groups pulled from `plan`, in plan order.
    planned: VecDeque<PlannedRowGroup>,
    /// Per leaf column: the decoder requests the column chunk as one range.
    whole_chunks: Vec<bool>,
    covered: Coverage,
    in_flight: Vec<InFlight>,
    next_id: u64,
    landed: Vec<Landed>,
    /// Idle readers.
    readers: Vec<Box<dyn AsyncFileReader>>,
    new_reader: ReaderFactory,
    /// The first byte of each row group, sorted by it.
    row_group_starts: Vec<(u64, usize)>,
    /// The `(start, end)` of the dictionary-page units of the row groups in
    /// `pulled`, so that a requested dictionary page is a run of its own too.
    dictionaries: HashSet<(u64, u64)>,
    /// The row groups pulled from a plan so far.
    pulled: HashSet<usize>,
    /// No fetch has been made yet.
    first_fetch: bool,
    memory: ReadAheadMemory,
    metrics: ReadAheadMetrics,
}

impl ReadAhead {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        window: u64,
        plan: ScanPlan,
        metadata: &ParquetMetaData,
        whole_chunks: Vec<bool>,
        reader: Box<dyn AsyncFileReader>,
        new_reader: ReaderFactory,
        memory: ReadAheadMemory,
        metrics: ReadAheadMetrics,
    ) -> Self {
        let mut row_group_starts: Vec<(u64, usize)> = metadata
            .row_groups()
            .iter()
            .enumerate()
            .filter_map(|(idx, row_group)| {
                let start = row_group
                    .columns()
                    .iter()
                    .map(|column| column.byte_range().0)
                    .min()?;
                Some((start, idx))
            })
            .collect();
        row_group_starts.sort_unstable();
        Self {
            window,
            plan,
            lookahead: None,
            planned: VecDeque::new(),
            whole_chunks,
            covered: Coverage::default(),
            in_flight: vec![],
            next_id: 0,
            landed: vec![],
            readers: vec![reader],
            new_reader,
            row_group_starts,
            dictionaries: HashSet::new(),
            pulled: HashSet::new(),
            first_fetch: true,
            memory,
            metrics,
        }
    }

    /// Follow a rebuilt decoder: its plan covers only the row groups it
    /// still reads, and lists the ranges it holds too.
    ///
    /// Building the decoder released the buffered bytes of the leaf columns
    /// it does not read (`reads_leaf`), so their coverage goes. A later
    /// rebuild that reads them again plans them, and read-ahead fetches them
    /// again. A run in flight lands after the rebuild and stays buffered,
    /// so its coverage stays. The ranges the decoder asked for belong to the
    /// row group that just ended.
    fn reset_plan(
        &mut self,
        plan: ScanPlan,
        whole_chunks: Vec<bool>,
        reads_leaf: impl Fn(usize) -> bool,
    ) {
        self.plan = plan;
        self.lookahead = None;
        self.planned.clear();
        self.whole_chunks = whole_chunks;
        let in_flight = &self.in_flight;
        self.covered.retain(|range, _, column| {
            column.is_some_and(&reads_leaf)
                || in_flight.iter().any(|fetch| fetch.run.contains(&range))
        });
    }

    /// The row group that contains byte `offset`.
    fn row_group_of(&self, offset: u64) -> usize {
        let idx = self
            .row_group_starts
            .partition_point(|&(start, _)| start <= offset);
        self.row_group_starts
            .get(idx.saturating_sub(1))
            .map_or(0, |&(_, row_group)| row_group)
    }

    /// Pull the next row group from the plan into `planned`. `false` at the
    /// end of the plan.
    fn pull_row_group(&mut self) -> bool {
        let Some(first) = self.lookahead.take().or_else(|| self.plan.next()) else {
            return false;
        };
        let row_group = first.row_group;
        let mut ranges = vec![first];
        for next in self.plan.by_ref() {
            if next.row_group != row_group {
                self.lookahead = Some(next);
                break;
            }
            ranges.push(next);
        }
        self.pulled.insert(row_group);
        let units = units_of(ranges, &self.whole_chunks);
        self.dictionaries.extend(
            units
                .iter()
                .filter(|unit| unit.dictionary)
                .map(|unit| (unit.range.start, unit.range.end)),
        );
        let units: VecDeque<Unit> = units
            .into_iter()
            .filter(|unit| !self.covered.contains(&unit.range))
            .collect();
        let bytes = units.iter().map(Unit::len).sum();
        self.planned.push_back(PlannedRowGroup {
            row_group,
            units,
            bytes,
        });
        true
    }

    /// Whether the rest of the plan fits in `limit` bytes. Pulls at most
    /// `limit` bytes of plan.
    fn rest_fits(&mut self, limit: u64) -> bool {
        let mut bytes = 0u64;
        let mut idx = 0;
        loop {
            if idx == self.planned.len() && !self.pull_row_group() {
                return true;
            }
            bytes = bytes.saturating_add(self.planned[idx].bytes);
            if bytes > limit {
                return false;
            }
            idx += 1;
        }
    }

    /// The bytes left to read ahead in the next row group that `keep`
    /// accepts. Row groups before it are dropped.
    fn next_row_group(&mut self, keep: &mut impl FnMut(usize) -> bool) -> Option<u64> {
        loop {
            if self.planned.is_empty() && !self.pull_row_group() {
                return None;
            }
            let front = &self.planned[0];
            if front.bytes == 0 || !keep(front.row_group) {
                self.planned.pop_front();
                continue;
            }
            return Some(front.bytes);
        }
    }

    /// Take units of the next row group in plan order: the first unit if it
    /// fits in `free` bytes, then more while all fit in `limit` bytes.
    fn take(&mut self, free: u64, limit: u64) -> Vec<Unit> {
        let Some(front) = self.planned.front_mut() else {
            return vec![];
        };
        let mut taken = vec![];
        let mut bytes = 0u64;
        while let Some(unit) = front.units.front() {
            let len = unit.len();
            if self.covered.contains(&unit.range) {
                front.bytes -= len;
                front.units.pop_front();
                continue;
            }
            let max = if taken.is_empty() { free } else { limit };
            if bytes + len > max {
                break;
            }
            bytes += len;
            front.bytes -= len;
            taken.extend(front.units.pop_front());
        }
        taken
    }

    /// Return units that [`Self::take`] took, in the order it took them.
    fn untake(&mut self, units: Vec<Unit>) {
        let front = self.planned.front_mut().expect("units were taken from it");
        for unit in units.into_iter().rev() {
            front.bytes += unit.len();
            front.units.push_front(unit);
        }
    }

    /// The runs that fetch `units`.
    fn runs_of(&self, units: &[Unit]) -> Vec<(Range<u64>, usize)> {
        let mut ranges: Vec<(Range<u64>, usize, bool)> = units
            .iter()
            .map(|unit| (unit.range.clone(), unit.row_group, unit.dictionary))
            .collect();
        ranges.sort_by_key(|(range, _, _)| range.start);
        merge_runs(ranges, gap_limit(self.window), u64::MAX)
    }

    /// The bytes of landed runs plus the bytes of runs in flight.
    fn charged(&self) -> (u64, u64) {
        let landed = self.landed.iter().map(|l| l.data.len() as u64).sum();
        let in_flight = self.in_flight.iter().map(|f| f.run.len()).sum();
        (landed, in_flight)
    }

    /// Start read-ahead fetches while the window has room. Ranges of row
    /// groups that `keep` rejects are skipped: the decoder asks for them if
    /// it reads them after all.
    fn start_fetches(&mut self, mut keep: impl FnMut(usize) -> bool) -> Result<()> {
        // The first fetch is made for `NeedsData`, see `fetch_required`.
        if self.first_fetch {
            return Ok(());
        }
        let target = target_part(self.window);
        while self.in_flight.len() < MAX_FETCHES_IN_FLIGHT {
            let (landed, in_flight) = self.charged();
            let free = self
                .window
                .saturating_sub(landed + in_flight)
                .min(self.memory.available());
            let Some(row_group_bytes) = self.next_row_group(&mut keep) else {
                break;
            };
            // The rest of the plan is at least the rest of this row group,
            // so it does not lower this bound.
            if free < target.min(row_group_bytes) {
                break;
            }
            // Split a row group into parts only if it does not fit: each
            // part costs a GET per column chunk it reads.
            let limit = if row_group_bytes <= free {
                free
            } else {
                free.min(target)
            };
            let mut units = self.take(free, limit);
            if units.is_empty() {
                if self.planned.front().is_some_and(|front| front.bytes == 0) {
                    continue;
                }
                break;
            }
            // The runs include the gaps between the units.
            let runs = loop {
                let runs = self.runs_of(&units);
                let bytes: u64 = runs.iter().map(|(r, _)| r.end - r.start).sum();
                if bytes <= free || units.len() == 1 {
                    break runs;
                }
                let last = units.pop().expect("more than one unit");
                self.untake(vec![last]);
            };
            let bytes = runs.iter().map(|(r, _)| r.end - r.start).sum();
            if !self.memory.try_reserve_speculative(bytes) {
                self.untake(units);
                break;
            }
            for unit in &units {
                self.covered
                    .insert(&unit.range, unit.row_group, Some(unit.column));
            }
            self.metrics.bytes_fetched.add(to_usize(bytes));
            for (range, row_group) in runs {
                self.spawn(Run {
                    range,
                    row_group,
                    required: false,
                })?;
            }
        }
        Ok(())
    }

    /// Start fetches for the ranges that the decoder asked for and that no
    /// fetch in flight contains. Returns the fetches to wait for: these and
    /// the fetches in flight that contain the other ranges.
    fn fetch_required(&mut self, needed: Vec<Range<u64>>) -> Result<Vec<u64>> {
        let mut wait = vec![];
        let mut missing = vec![];
        for range in needed {
            match self.in_flight.iter().find(|f| f.run.contains(&range)) {
                Some(fetch) => wait.push(fetch.id),
                None => missing.push(range),
            }
        }
        missing.sort_by_key(|range| range.start);
        let missing: Vec<(Range<u64>, usize)> = missing
            .into_iter()
            .map(|range| {
                let row_group = self.row_group_of(range.start);
                (range, row_group)
            })
            .collect();
        // Pull the plan through the requested row groups to learn their
        // dictionary pages.
        for (_, row_group) in &missing {
            while !self.pulled.contains(row_group) && self.pull_row_group() {}
        }
        let missing: Vec<(Range<u64>, usize, bool)> = missing
            .into_iter()
            .map(|(range, row_group)| {
                let dictionary = self.dictionaries.contains(&(range.start, range.end));
                (range, row_group, dictionary)
            })
            .collect();
        let runs = merge_runs(missing, gap_limit(self.window), target_part(self.window));
        for (range, row_group) in runs {
            self.memory.reserve_required(range.end - range.start);
            self.covered.insert(&range, row_group, None);
            wait.push(self.spawn(Run {
                range,
                row_group,
                required: true,
            })?);
        }
        wait.sort_unstable();
        wait.dedup();
        Ok(wait)
    }

    fn spawn(&mut self, run: Run) -> Result<u64> {
        let mut reader = match self.readers.pop() {
            Some(reader) => reader,
            None => (self.new_reader)()?,
        };
        let range = run.range.clone();
        let task = SpawnedTask::spawn(async move {
            let data = reader.get_bytes(range).await;
            (reader, data)
        });
        let id = self.next_id;
        self.next_id += 1;
        self.in_flight.push(InFlight { id, run, task });
        Ok(id)
    }

    fn return_reader(&mut self, reader: Box<dyn AsyncFileReader>) {
        if self.readers.len() < MAX_FETCHES_IN_FLIGHT {
            self.readers.push(reader);
        }
    }

    /// Take the result of the finished fetch of `run`: keep its reader, and
    /// push its data into `decoder` as one buffer if `push`.
    fn land(
        &mut self,
        decoder: &mut ParquetPushDecoder,
        run: Run,
        joined: std::result::Result<FetchResult, tokio::task::JoinError>,
        push: bool,
    ) -> Result<()> {
        let (reader, data) =
            joined.map_err(|e| DataFusionError::External(Box::new(e)))?;
        self.return_reader(reader);
        let data = data?;
        if data.len() as u64 != run.len() {
            return internal_err!(
                "fetched {} bytes for the {} bytes of {:?}",
                data.len(),
                run.len(),
                run.range
            );
        }
        if push {
            decoder.push_range(run.range, data.clone())?;
            self.landed.push(Landed {
                data,
                row_group: run.row_group,
            });
        }
        Ok(())
    }

    /// Set the reservation to the landed runs the decoder still holds plus
    /// the runs in flight.
    fn sync(&mut self, live: impl Fn(usize) -> bool) {
        // `data` is unique once the decoder released all its slices. Data
        // that the reader shares with others (a cache, an in-memory store) is
        // never unique: it is released with its row group.
        self.landed
            .retain(|landed| !landed.data.is_unique() && live(landed.row_group));
        let (landed, in_flight) = self.charged();
        self.memory.sync(landed, in_flight);
    }
}

/// Whether read-ahead should fetch ranges of `row_group`: it is the row
/// group being read, or it is still in the plan and the dynamic row-group
/// pruner (whose predicate only tightens) does not already prune it.
fn keep_row_group<'a>(
    current_row_group: Option<usize>,
    rg_plan: &'a VecDeque<RgPlanEntry>,
    mut pruner: Option<&'a mut RowGroupPruner>,
) -> impl FnMut(usize) -> bool + 'a {
    move |row_group| {
        current_row_group == Some(row_group)
            || (rg_plan.iter().any(|entry| entry.rg_index == row_group)
                && !pruner
                    .as_deref_mut()
                    .is_some_and(|pruner| pruner.should_prune(&[row_group])))
    }
}

/// Whether the decoder still reads `row_group`.
fn row_group_live(
    current_row_group: Option<usize>,
    rg_plan: &VecDeque<RgPlanEntry>,
    row_group: usize,
) -> bool {
    current_row_group == Some(row_group)
        || rg_plan.iter().any(|entry| entry.rg_index == row_group)
}

impl PushDecoderStreamState {
    /// Driver for `read_ahead_bytes`: [`Self::transition`] with
    /// `try_decode` and [`ReadAhead`].
    async fn transition_streaming(mut self) -> Option<(Result<RecordBatch>, Self)> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();
        loop {
            // Step 1: push the read-ahead fetches that have landed. Does not
            // wait.
            if let Err(e) = self.land_ready() {
                return Some((Err(e), self));
            }

            // Step 2: row-group boundary work, then read-ahead (after pruning).
            match self.handle_row_group_boundary() {
                Ok(true) => return None,
                Ok(false) => {}
                Err(e) => return Some((Err(e), self)),
            }
            self.sync_memory();
            if let Err(e) = self.start_read_ahead() {
                return Some((Err(e), self));
            }

            // Step 3: decode the next batch, or fetch what it needs.
            let decoded = self.decoder.as_mut().expect("decoder present").try_decode();
            self.follow_decoder();
            match decoded {
                Ok(DecodeResult::Data(batch)) => {
                    // Decoding can release buffered bytes.
                    self.sync_memory();
                    self.copy_arrow_reader_metrics();
                    let result = self.project_batch(&batch);
                    return Some((result, self));
                }
                Ok(DecodeResult::NeedsData(ranges)) => {
                    if let Err(e) = self.fetch_needed(ranges, &mut timer).await {
                        return Some((Err(e), self));
                    }
                }
                Ok(DecodeResult::Finished) => {
                    self.finish_row_groups();
                    return None;
                }
                Err(e) => return Some((Err(DataFusionError::from(e)), self)),
            }
        }
    }

    /// Push the fetches that have landed into the decoder. Does not wait.
    fn land_ready(&mut self) -> Result<()> {
        let mut idx = 0;
        loop {
            let read_ahead = self.read_ahead.as_mut().expect("read-ahead is set");
            let Some(fetch) = read_ahead.in_flight.get_mut(idx) else {
                break;
            };
            match (&mut fetch.task).now_or_never() {
                Some(joined) => {
                    let fetch = read_ahead.in_flight.swap_remove(idx);
                    self.land(fetch.run, joined)?;
                }
                None => idx += 1,
            }
        }
        self.sync_memory();
        Ok(())
    }

    /// Wait for the fetches `ids` and push them into the decoder.
    async fn land_fetches(&mut self, ids: &[u64]) -> Result<()> {
        for &id in ids {
            let read_ahead = self.read_ahead.as_mut().expect("read-ahead is set");
            let Some(idx) = read_ahead.in_flight.iter().position(|f| f.id == id) else {
                continue;
            };
            let mut fetch = read_ahead.in_flight.swap_remove(idx);
            let joined = (&mut fetch.task).await;
            self.land(fetch.run, joined)?;
        }
        Ok(())
    }

    /// Push a finished fetch into the decoder, unless read-ahead fetched it
    /// for a row group that the decoder does not read.
    fn land(
        &mut self,
        run: Run,
        joined: std::result::Result<FetchResult, tokio::task::JoinError>,
    ) -> Result<()> {
        let push = run.required
            || row_group_live(self.active_row_group(), &self.rg_plan, run.row_group);
        let decoder = self.decoder.as_mut().expect("decoder present");
        let read_ahead = self.read_ahead.as_mut().expect("read-ahead is set");
        read_ahead.land(decoder, run, joined, push)
    }

    /// The row group the decoder reads. `rg_plan` does not hold it.
    fn active_row_group(&self) -> Option<usize> {
        self.decoder.as_ref().and_then(|d| d.active_row_group())
    }

    /// Start read-ahead fetches while the window has room.
    fn start_read_ahead(&mut self) -> Result<()> {
        let current = self.active_row_group();
        let Some(read_ahead) = self.read_ahead.as_mut() else {
            return Ok(());
        };
        read_ahead.start_fetches(keep_row_group(
            current,
            &self.rg_plan,
            self.row_group_pruner.as_mut(),
        ))
    }

    /// Fetch what the decoder asked for and wait for it, while read-ahead
    /// fetches go on. A range that a read-ahead fetch in flight contains is
    /// not fetched again. The first fetch of a plan larger than the window
    /// starts no read-ahead until it lands, for time to first batch.
    ///
    /// The wait is I/O: it pauses `compute` and counts as
    /// `read_ahead_wait_time`.
    async fn fetch_needed(
        &mut self,
        needed: Vec<Range<u64>>,
        compute: &mut ScopedTimerGuard<'_>,
    ) -> Result<()> {
        let read_ahead = self.read_ahead.as_mut().expect("read-ahead is set");
        let wait = read_ahead.fetch_required(needed)?;
        if !read_ahead.first_fetch || read_ahead.rest_fits(read_ahead.window) {
            read_ahead.first_fetch = false;
            self.start_read_ahead()?;
        }
        let wait_time = self
            .read_ahead
            .as_ref()
            .expect("read-ahead is set")
            .metrics
            .wait_time
            .clone();
        compute.stop();
        let wait_timer = wait_time.timer();
        let result = self.land_fetches(&wait).await;
        wait_timer.done();
        compute.restart();
        self.read_ahead
            .as_mut()
            .expect("read-ahead is set")
            .first_fetch = false;
        self.sync_memory();
        result
    }

    /// Set the read-ahead memory reservation to the landed runs that the
    /// decoder still holds plus the runs in flight.
    fn sync_memory(&mut self) {
        let current = self.active_row_group();
        let Some(read_ahead) = self.read_ahead.as_mut() else {
            return;
        };
        let rg_plan = &self.rg_plan;
        read_ahead.sync(|row_group| row_group_live(current, rg_plan, row_group));
    }

    /// Per leaf column: whether the decoder requests the column chunk as one
    /// range. With [`RequestGranularity::RowGroup`] it requests every column
    /// that way. Otherwise only the columns of a [`RowFilter`], which it reads
    /// a row group at a time.
    ///
    /// [`RequestGranularity::RowGroup`]: parquet::arrow::push_decoder::RequestGranularity::RowGroup
    pub(crate) fn whole_chunk_leaves(
        num_leaves: usize,
        row_group_granularity: bool,
        filter: Option<&RowFilterContext>,
    ) -> Vec<bool> {
        (0..num_leaves)
            .map(|leaf| {
                row_group_granularity || filter.is_some_and(|ctx| ctx.reads_leaf(leaf))
            })
            .collect()
    }
}

/// Returns `batch` with its rows in reverse order.
fn reverse_batch_rows(batch: &RecordBatch) -> Result<RecordBatch> {
    let num_rows = u32::try_from(batch.num_rows()).map_err(|_| {
        DataFusionError::Internal(format!(
            "record batch of {} rows is too large to reverse",
            batch.num_rows()
        ))
    })?;
    let indices = UInt32Array::from_iter_values((0..num_rows).rev());
    Ok(take_record_batch(batch, &indices)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use datafusion_common::ScalarValue;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{
        BinaryExpr, Column, DynamicFilterPhysicalExpr, lit,
    };
    use datafusion_physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
    use datafusion_pruning::MAX_IN_LIST_SIZE;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataPushDecoder;
    use parquet::file::properties::WriterProperties;

    /// Build a tiny in-memory Parquet file with three row groups whose `v`
    /// column statistics are disjoint: RG0 → 0..1000, RG1 → 1000..2000,
    /// RG2 → 2000..3000. Returns (metadata, schema).
    fn build_three_rg_file() -> (Arc<ParquetMetaData>, SchemaRef) {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let mut buf = Vec::new();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1000))
            .build();
        let mut writer =
            ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).unwrap();
        for rg in 0..3i64 {
            let base = rg * 1000;
            let vals: Vec<i64> = (base..base + 1000).collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vals))],
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();

        let file = Bytes::from(buf);
        let len = file.len() as u64;
        let mut md = ParquetMetaDataPushDecoder::try_new(len).unwrap();
        // One range covering the whole file. Using `expect` rather than
        // `allow` per this crate's `clippy::allow-attributes` lint.
        #[expect(
            clippy::single_range_in_vec_init,
            reason = "we want a single range covering the whole file"
        )]
        let ranges = vec![0..len];
        md.push_ranges(ranges, vec![file]).unwrap();
        let DecodeResult::Data(meta) = md.try_decode().unwrap() else {
            panic!("decoding metadata");
        };
        assert_eq!(meta.num_row_groups(), 3, "test fixture must have 3 RGs");
        (Arc::new(meta), schema)
    }

    /// Create a fresh `(creation_errors, evaluation_errors)` counter pair
    /// for tests. The names mirror the two metrics
    /// [`RowGroupPruner::new`] consumes — predicate construction is
    /// accounted separately from per-row-group evaluation.
    fn pruner_error_counters() -> (Count, Count) {
        let metrics = ExecutionPlanMetricsSet::new();
        let creation =
            MetricBuilder::new(&metrics).counter("num_predicate_creation_errors", 0);
        let evaluation =
            MetricBuilder::new(&metrics).counter("predicate_evaluation_errors", 0);
        (creation, evaluation)
    }

    /// `v > literal` predicate on a single-column schema.
    fn gt_predicate(threshold: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("v", 0)),
            Operator::Gt,
            lit(ScalarValue::Int64(Some(threshold))),
        ))
    }

    #[test]
    fn row_group_pruner_skips_only_disqualified_row_groups() {
        let (meta, schema) = build_three_rg_file();
        let (creation, evaluation) = pruner_error_counters();
        let mut pruner = RowGroupPruner::new(
            gt_predicate(1500),
            Arc::clone(&schema),
            Arc::clone(&meta),
            creation,
            evaluation,
            MAX_IN_LIST_SIZE,
        );

        // RG0 (0..1000) is entirely below threshold → fully prunable.
        assert!(pruner.should_prune(&[0]), "RG0 should be pruned");
        // RG1 (1000..2000) straddles the threshold → not safe to prune.
        assert!(!pruner.should_prune(&[1]), "RG1 must NOT be pruned");
        // RG2 (2000..3000) is entirely above threshold → keep.
        assert!(!pruner.should_prune(&[2]), "RG2 must NOT be pruned");
        // Run covering both RG0 and RG1 cannot be skipped — RG1 is alive.
        assert!(
            !pruner.should_prune(&[0, 1]),
            "mixed run with a live RG must NOT be pruned"
        );
        // Empty input is a no-op (defensive guard).
        assert!(!pruner.should_prune(&[]));
    }

    #[test]
    fn row_group_pruner_tracks_dynamic_filter_updates() {
        let (meta, schema) = build_three_rg_file();
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("v", 0))],
            gt_predicate(500),
        ));
        let (creation, evaluation) = pruner_error_counters();
        let mut pruner = RowGroupPruner::new(
            Arc::clone(&dynamic) as Arc<dyn PhysicalExpr>,
            Arc::clone(&schema),
            Arc::clone(&meta),
            creation,
            evaluation,
            MAX_IN_LIST_SIZE,
        );

        // Initial threshold 500 → only the lower half of RG0 fails, so RG0
        // (0..1000) straddles the threshold and stays alive.
        assert!(!pruner.should_prune(&[0]));
        assert!(!pruner.should_prune(&[1]));

        // Tighten the threshold via the dynamic filter — TopK fills its
        // heap and updates the threshold to 2500.
        dynamic
            .update(gt_predicate(2500))
            .expect("update threshold");

        // After the update the pruner must rebuild its `PruningPredicate`
        // (driven by the `DynamicFilterTracker`'s change notification) and
        // re-evaluate. RG0 and RG1 are both entirely below 2500 now.
        assert!(
            pruner.should_prune(&[0]),
            "RG0 must be pruned after threshold tightens to 2500"
        );
        assert!(
            pruner.should_prune(&[1]),
            "RG1 must be pruned after threshold tightens to 2500"
        );
        assert!(
            !pruner.should_prune(&[2]),
            "RG2 (2000..3000) still straddles 2500"
        );
    }

    #[test]
    fn row_group_pruner_falls_back_to_conservative_when_predicate_has_no_bounds() {
        // A predicate the pruning analyzer can't decompose (e.g. a bare
        // column reference of bool type would normally be valid, but a
        // non-binary expression on a non-bool column doesn't yield bounds).
        // We use `lit(true)` which produces no column references, so
        // `build_pruning_predicate` will return None.
        let (meta, schema) = build_three_rg_file();
        let (creation, evaluation) = pruner_error_counters();
        let mut pruner = RowGroupPruner::new(
            lit(true) as Arc<dyn PhysicalExpr>,
            Arc::clone(&schema),
            Arc::clone(&meta),
            creation,
            evaluation,
            MAX_IN_LIST_SIZE,
        );
        // No pruning predicate could be built → conservatively keep RGs.
        assert!(!pruner.should_prune(&[0]));
        assert!(!pruner.should_prune(&[1]));
        assert!(!pruner.should_prune(&[2]));
    }

    #[test]
    fn read_ahead_memory_tracks_held_and_in_flight() {
        use datafusion_execution::memory_pool::GreedyMemoryPool;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = ReadAheadMemory::new(Some(Arc::clone(&pool)), 0);
        // Required bytes can exceed the limit; speculative bytes cannot.
        memory.reserve_required(150);
        assert_eq!(pool.reserved(), 150);
        assert_eq!(memory.available(), 0);
        assert!(!memory.try_reserve_speculative(1));
        memory.sync(40, 20);
        assert_eq!(pool.reserved(), 60);
        assert_eq!(memory.available(), 40);
        assert!(memory.try_reserve_speculative(40));
        assert!(!memory.try_reserve_speculative(1));
        assert_eq!(pool.reserved(), 100);
        drop(memory);
        assert_eq!(pool.reserved(), 0);
    }

    /// Read-ahead scheduling, fetching and accounting, on in-memory files.
    mod read_ahead {
        use super::*;
        use std::sync::Mutex;

        use datafusion_execution::memory_pool::GreedyMemoryPool;
        use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
        use futures::future::BoxFuture;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet::arrow::push_decoder::RequestGranularity;
        use parquet::file::metadata::PageIndexPolicy;
        use parquet::schema::types::ColumnPath;

        /// Serves a file from memory and records the range of every call.
        struct MemoryReader {
            file: Bytes,
            gets: Arc<Mutex<Vec<Range<u64>>>>,
            /// Return a copy, which the caller owns alone, or a slice of
            /// `file`, which is never unique.
            copy: bool,
        }

        impl AsyncFileReader for MemoryReader {
            fn get_bytes(
                &mut self,
                range: Range<u64>,
            ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
                self.gets.lock().unwrap().push(range.clone());
                let data = self.file.slice(range.start as usize..range.end as usize);
                let data = if self.copy {
                    Bytes::copy_from_slice(&data)
                } else {
                    data
                };
                async move { Ok(data) }.boxed()
            }

            fn get_byte_ranges(
                &mut self,
                _ranges: Vec<Range<u64>>,
            ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
                panic!("read-ahead fetches one range per call")
            }

            fn get_metadata<'a>(
                &'a mut self,
                _options: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>>
            {
                panic!("read-ahead does not read metadata")
            }
        }

        /// `rows` rows of the `Int64` columns `names`, in row groups of
        /// `row_group_rows` rows and pages of 1024 rows. Only the columns in
        /// `dictionary` are dictionary encoded.
        fn file(
            names: &[&str],
            dictionary: &[&str],
            rows: i64,
            row_group_rows: usize,
        ) -> (Bytes, ArrowReaderMetadata) {
            let schema = Arc::new(Schema::new(
                names
                    .iter()
                    .map(|name| Field::new(*name, DataType::Int64, false))
                    .collect::<Vec<_>>(),
            ));
            let columns = names
                .iter()
                .enumerate()
                .map(|(idx, _)| {
                    Arc::new(Int64Array::from_iter_values(
                        (0..rows).map(|v| v.wrapping_mul(idx as i64 + 7919)),
                    )) as _
                })
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let mut props = WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_max_row_group_row_count(Some(row_group_rows))
                .set_data_page_row_count_limit(1024)
                .set_write_batch_size(1024);
            for name in dictionary {
                props =
                    props.set_column_dictionary_enabled(ColumnPath::from(*name), true);
            }
            let mut buf = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut buf, schema, Some(props.build())).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let file = Bytes::from(buf);
            let options = ArrowReaderOptions::new()
                .with_page_index_policy(PageIndexPolicy::Required);
            let metadata = ArrowReaderMetadata::load(&file, options).unwrap();
            (file, metadata)
        }

        struct Setup {
            decoder: ParquetPushDecoder,
            read_ahead: ReadAhead,
            pool: Arc<dyn MemoryPool>,
            gets: Arc<Mutex<Vec<Range<u64>>>>,
        }

        /// A batch-granular decoder of `leaves` and a read-ahead for it,
        /// past its first fetch.
        fn setup(
            file: &Bytes,
            metadata: &ArrowReaderMetadata,
            leaves: &[usize],
            window: u64,
            copy: bool,
        ) -> Setup {
            let projection = ProjectionMask::leaves(
                metadata.metadata().file_metadata().schema_descr(),
                leaves.iter().copied(),
            );
            let decoder = ParquetPushDecoderBuilder::new_with_metadata(metadata.clone())
                .with_projection(projection)
                .with_request_granularity(RequestGranularity::Batch)
                .build()
                .unwrap();
            let gets = Arc::new(Mutex::new(vec![]));
            let new_reader: ReaderFactory = {
                let (file, gets) = (file.clone(), Arc::clone(&gets));
                Box::new(move || {
                    Ok(Box::new(MemoryReader {
                        file: file.clone(),
                        gets: Arc::clone(&gets),
                        copy,
                    }))
                })
            };
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
            let num_leaves = metadata
                .metadata()
                .file_metadata()
                .schema_descr()
                .num_columns();
            let mut read_ahead = ReadAhead::new(
                window,
                decoder.scan_plan(),
                metadata.metadata(),
                vec![false; num_leaves],
                new_reader().unwrap(),
                new_reader,
                ReadAheadMemory::new(Some(Arc::clone(&pool)), 0),
                ReadAheadMetrics::new(&ExecutionPlanMetricsSet::new(), 0, "file"),
            );
            read_ahead.first_fetch = false;
            Setup {
                decoder,
                read_ahead,
                pool,
                gets,
            }
        }

        impl Setup {
            /// The ranges of the fetches in flight, sorted.
            fn in_flight(&self) -> Vec<Range<u64>> {
                let mut runs: Vec<_> = self
                    .read_ahead
                    .in_flight
                    .iter()
                    .map(|fetch| fetch.run.range.clone())
                    .collect();
                runs.sort_by_key(|range| range.start);
                runs
            }

            /// Wait for the fetches in flight and push them into the decoder.
            async fn land_all(&mut self) {
                for fetch in std::mem::take(&mut self.read_ahead.in_flight) {
                    let joined = fetch.task.await;
                    self.read_ahead
                        .land(&mut self.decoder, fetch.run, joined, true)
                        .unwrap();
                }
            }

            /// The ranges fetched so far, sorted.
            fn gets(&self) -> Vec<Range<u64>> {
                let mut gets = self.gets.lock().unwrap().clone();
                gets.sort_by_key(|range| range.start);
                gets
            }
        }

        /// The byte range of column `column` of row group `row_group`.
        fn chunk(
            metadata: &ArrowReaderMetadata,
            row_group: usize,
            column: usize,
        ) -> Range<u64> {
            let (start, len) = metadata
                .metadata()
                .row_group(row_group)
                .column(column)
                .byte_range();
            start..start + len
        }

        /// One row group of 400,000 rows of a dictionary-encoded column with
        /// 1,000 distinct values, in pages of 1024 rows.
        fn dictionary_file() -> (Bytes, ArrowReaderMetadata) {
            let schema =
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
            let a = Int64Array::from_iter_values((0..400_000).map(|v| v % 1000));
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(a)]).unwrap();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(400_000))
                .set_data_page_row_count_limit(1024)
                .set_write_batch_size(1024)
                .build();
            let mut buf = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let file = Bytes::from(buf);
            let options = ArrowReaderOptions::new()
                .with_page_index_policy(PageIndexPolicy::Required);
            let metadata = ArrowReaderMetadata::load(&file, options).unwrap();
            (file, metadata)
        }

        /// The dictionary page and the data pages of column 0 of row group 0.
        fn dictionary_and_pages(
            metadata: &ArrowReaderMetadata,
        ) -> (Range<u64>, Vec<Range<u64>>) {
            let pages: Vec<Range<u64>> = metadata
                .metadata()
                .page_index_for_row_group(0)
                .page_locations(0)
                .unwrap()
                .iter()
                .map(|page| {
                    page.offset as u64
                        ..page.offset as u64 + page.compressed_page_size as u64
                })
                .collect();
            let dictionary = chunk(metadata, 0, 0).start..pages[0].start;
            assert!(!dictionary.is_empty());
            (dictionary, pages)
        }

        /// A dictionary page is fetched as a run of its own. The decoder holds
        /// it until the row group ends, but releases the data runs before
        /// that, and their charge with them.
        #[tokio::test]
        async fn dictionary_page_is_its_own_run() {
            let (file, metadata) = dictionary_file();
            let (dictionary, pages) = dictionary_and_pages(&metadata);
            let whole = chunk(&metadata, 0, 0);
            // Two parts fit in the window, and the row group does not.
            let window = (whole.end - whole.start) / 2;
            let target = target_part(window);
            assert_eq!(target, window / 2);
            let mut setup = setup(&file, &metadata, &[0], window, true);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            let runs = setup.in_flight();
            assert_eq!(runs.len(), 3, "{runs:?}");
            assert_eq!(runs[0], dictionary);
            // The data runs are whole pages, in order, from the first page.
            assert_eq!(runs[1].start, pages[0].start);
            assert_eq!(runs[2].start, runs[1].end);
            assert!(pages.iter().any(|page| page.end == runs[1].end));
            assert!(pages.iter().any(|page| page.end == runs[2].end));
            setup.land_all().await;

            // Decode up to the first page that was not fetched.
            loop {
                match setup.decoder.try_decode().unwrap() {
                    DecodeResult::Data(_) => {}
                    DecodeResult::NeedsData(ranges) => {
                        assert_eq!(ranges[0].start, runs[2].end);
                        break;
                    }
                    DecodeResult::Finished => panic!("the row group was not fetched"),
                }
            }
            setup.read_ahead.sync(|_| true);
            let landed: Vec<u64> = setup
                .read_ahead
                .landed
                .iter()
                .map(|landed| landed.data.len() as u64)
                .collect();
            let len = |range: &Range<u64>| range.end - range.start;
            assert_eq!(landed[0], len(&dictionary));
            assert!(!landed.contains(&len(&runs[1])), "{landed:?}");
            assert_eq!(setup.pool.reserved() as u64, landed.iter().sum::<u64>());

            // A requested dictionary page is a run of its own too.
            let mut setup = setup_for(&file, &metadata, window);
            let needed = vec![dictionary.clone(), pages[0].clone()];
            setup.read_ahead.fetch_required(needed).unwrap();
            assert_eq!(setup.in_flight(), vec![dictionary, pages[0].clone()]);
        }

        /// [`setup`] of column 0, before its first fetch.
        fn setup_for(file: &Bytes, metadata: &ArrowReaderMetadata, window: u64) -> Setup {
            let mut setup = setup(file, metadata, &[0], window, true);
            setup.read_ahead.first_fetch = true;
            setup
        }

        /// A row group larger than a part but within the free window is
        /// fetched whole, one GET per column chunk, not in parts.
        #[tokio::test]
        async fn row_group_that_fits_the_window_is_fetched_whole() {
            let (file, metadata) = file(&["a", "b", "c", "d", "e"], &[], 10_000, 10_000);
            let window = 384 * KIB;
            let target = target_part(window);
            let (a, c, e) = (
                chunk(&metadata, 0, 0),
                chunk(&metadata, 0, 2),
                chunk(&metadata, 0, 4),
            );
            let len = |range: &Range<u64>| range.end - range.start;
            let projected = len(&a) + len(&c) + len(&e);
            assert!(target < projected && projected <= window, "{projected}");
            // `b` and `d` are gaps too large to read through.
            assert!(len(&chunk(&metadata, 0, 1)) > gap_limit(window));
            assert!(len(&chunk(&metadata, 0, 3)) > gap_limit(window));
            let mut setup = setup(&file, &metadata, &[0, 2, 4], window, true);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            let expected = vec![a, c, e];
            assert_eq!(setup.in_flight(), expected);
            setup.land_all().await;
            assert_eq!(setup.gets(), expected);
            assert_eq!(setup.pool.reserved() as u64, projected);
        }

        /// Row groups that fit in a part are fetched whole, one fetch each,
        /// up to `MAX_FETCHES_IN_FLIGHT`.
        #[tokio::test]
        async fn small_row_groups_are_fetched_whole() {
            let (file, metadata) = file(&["a"], &[], 10_000, 1_000);
            let mut setup = setup(&file, &metadata, &[0], MIB, true);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            let expected: Vec<_> = (0..MAX_FETCHES_IN_FLIGHT)
                .map(|row_group| chunk(&metadata, row_group, 0))
                .collect();
            assert_eq!(setup.in_flight(), expected);
            setup.land_all().await;
            assert_eq!(setup.gets(), expected);

            // The two row groups left start once fetches land.
            setup.read_ahead.start_fetches(|_| true).unwrap();
            assert_eq!(
                setup.in_flight(),
                vec![chunk(&metadata, 8, 0), chunk(&metadata, 9, 0)]
            );
        }

        /// A row group larger than a part is fetched in parts of at most
        /// `target_part` bytes, while the window has room for a part.
        #[tokio::test]
        async fn large_row_group_is_fetched_in_parts() {
            let (file, metadata) = file(&["a"], &[], 200_000, 200_000);
            let window = 256 * KIB;
            let target = target_part(window);
            assert_eq!(target, 128 * KIB);
            let mut setup = setup(&file, &metadata, &[0], window, true);
            setup.read_ahead.start_fetches(|_| true).unwrap();

            // The parts are whole pages, taken while they fit in the target.
            let pages = metadata
                .metadata()
                .page_index_for_row_group(0)
                .page_locations(0)
                .unwrap()
                .clone();
            let mut parts: Vec<Range<u64>> = vec![];
            let mut part: Option<Range<u64>> = None;
            for page in &pages {
                let range = page.offset as u64
                    ..page.offset as u64 + page.compressed_page_size as u64;
                part = match part {
                    Some(p) if range.end - p.start <= target => Some(p.start..range.end),
                    Some(p) => {
                        parts.push(p);
                        Some(range)
                    }
                    None => Some(range),
                };
            }
            parts.extend(part);
            let first_two = parts[..2].to_vec();
            assert!(first_two.iter().all(|p| p.end - p.start <= target));
            assert!(first_two[0].end - first_two[0].start > target - 16 * KIB);
            // The window has room for two parts only.
            assert_eq!(setup.in_flight(), first_two);
            assert_eq!(
                setup.pool.reserved() as u64,
                first_two.iter().map(|p| p.end - p.start).sum::<u64>()
            );
            setup.land_all().await;
            assert_eq!(setup.gets(), first_two);
            // The decoder holds both parts, so the window is still full.
            setup.read_ahead.sync(|_| true);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            assert_eq!(setup.in_flight(), vec![]);
        }

        /// A column that is not read and is smaller than the gap limit is
        /// fetched through, and its bytes are charged.
        #[tokio::test]
        async fn gap_is_fetched_and_charged() {
            let (file, metadata) = file(&["a", "b", "c"], &["b"], 4_000, 4_000);
            let (a, b, c) = (
                chunk(&metadata, 0, 0),
                chunk(&metadata, 0, 1),
                chunk(&metadata, 0, 2),
            );
            assert_eq!((a.end, b.end), (b.start, c.start));
            assert!(b.end - b.start < gap_limit(MIB));
            let mut setup = setup(&file, &metadata, &[0, 2], MIB, true);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            assert_eq!(setup.in_flight(), vec![a.start..c.end]);
            assert_eq!(setup.pool.reserved() as u64, c.end - a.start);
            setup.land_all().await;
            assert_eq!(setup.gets(), vec![a.start..c.end]);
        }

        /// Decode `decoder` to the end.
        fn decode_all(decoder: &mut ParquetPushDecoder) -> usize {
            let mut rows = 0;
            loop {
                match decoder.try_decode().unwrap() {
                    DecodeResult::Data(batch) => rows += batch.num_rows(),
                    DecodeResult::NeedsData(ranges) => {
                        panic!("read-ahead fetched the whole file, not {ranges:?}")
                    }
                    DecodeResult::Finished => return rows,
                }
            }
        }

        /// A landed run stays charged until the decoder releases it.
        #[tokio::test]
        async fn reservation_drops_after_the_decoder_releases() {
            let (file, metadata) = file(&["a"], &[], 4_000, 4_000);
            let whole = chunk(&metadata, 0, 0);
            let mut setup = setup(&file, &metadata, &[0], MIB, true);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            setup.land_all().await;
            setup.read_ahead.sync(|_| true);
            assert_eq!(setup.pool.reserved() as u64, whole.end - whole.start);
            assert_eq!(decode_all(&mut setup.decoder), 4_000);
            setup.read_ahead.sync(|_| true);
            assert_eq!(setup.pool.reserved(), 0);
        }

        /// A reader that shares its data with others returns data that is
        /// never unique. It stays charged until its row group is done.
        #[tokio::test]
        async fn shared_data_is_released_with_its_row_group() {
            let (file, metadata) = file(&["a"], &[], 4_000, 4_000);
            let whole = chunk(&metadata, 0, 0);
            let mut setup = setup(&file, &metadata, &[0], MIB, false);
            setup.read_ahead.start_fetches(|_| true).unwrap();
            setup.land_all().await;
            assert_eq!(decode_all(&mut setup.decoder), 4_000);
            setup.read_ahead.sync(|_| true);
            assert_eq!(setup.pool.reserved() as u64, whole.end - whole.start);
            setup.read_ahead.sync(|_| false);
            assert_eq!(setup.pool.reserved(), 0);
        }

        /// A requested range inside a fetch in flight waits for that fetch.
        /// Other requested ranges are fetched, always reserved.
        #[tokio::test]
        async fn required_ranges_reuse_fetches_in_flight() {
            let (file, metadata) = file(&["a"], &[], 10_000, 1_000);
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
            let mut setup = setup(&file, &metadata, &[0], MIB, true);
            setup.read_ahead.memory = ReadAheadMemory::new(Some(Arc::clone(&pool)), 0);
            setup.read_ahead.first_fetch = true;
            let rg0 = chunk(&metadata, 0, 0);
            let inner = rg0.start + 10..rg0.end - 10;
            let wait = setup
                .read_ahead
                .fetch_required([inner.clone()].to_vec())
                .unwrap();
            assert_eq!(wait.len(), 1);
            assert_eq!(setup.in_flight(), vec![inner.clone()]);
            assert_eq!(pool.reserved() as u64, inner.end - inner.start);
            // The pool has no room for speculative bytes.
            setup.read_ahead.first_fetch = false;
            setup.read_ahead.start_fetches(|_| true).unwrap();
            assert_eq!(setup.in_flight(), vec![inner.clone()]);
            let again = setup
                .read_ahead
                .fetch_required(std::iter::once(inner.start + 1..inner.end - 1).collect())
                .unwrap();
            assert_eq!(again, wait);
            assert_eq!(setup.in_flight(), vec![inner]);
        }
    }
}
