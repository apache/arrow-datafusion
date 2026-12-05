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
//!   [`RowGroupPruner`] is consulted; row groups it proves unwinnable are
//!   dropped from the head of `rg_plan` and the decoder is rebuilt via
//!   [`ParquetPushDecoder::into_builder`] +
//!   [`ParquetPushDecoderBuilder::with_row_group_selections`] so the skipped RGs are
//!   bypassed entirely — no decode, no row-filter eval.
//!
//! The opener constructs both halves and hands the state off to
//! [`PushDecoderStreamState::into_stream`] for consumption.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{RecordBatch, UInt32Array};
use arrow::compute::take_record_batch;
use arrow::datatypes::SchemaRef;
use futures::StreamExt;
use futures::stream::BoxStream;
use log::debug;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::metrics::ArrowReaderMetrics;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, RowFilter, RowSelection,
    RowSelectionPolicy,
};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::push_decoder::{
    ParquetPushDecoder, ParquetPushDecoderBuilder, RowGroupSelection,
};
use parquet::file::metadata::ParquetMetaData;

use datafusion_common::utils::memory::RecordBatchMemoryTracker;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_physical_expr::expressions::DynamicFilterTracking;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_plan::metrics::{BaselineMetrics, Count, Gauge};
use datafusion_pruning::{PruningPredicate, PruningPredicateBuilder};

use crate::ParquetFileMetrics;
use crate::decoder_projection::DecoderProjection;
use crate::metadata::missing_null_counts_are_zero;
use crate::metrics::{ByteProgress, RowFilterSkippedFullyMatchedMetric};
use crate::row_filter::{
    PrebuiltRowFilterCandidate, prebuild_row_filter_candidates, row_filter_from_prebuilt,
};
use crate::row_group_filter::RowGroupPruningStatistics;

/// Shared options applied to the [`ParquetPushDecoderBuilder`] for a file
/// scan, and to any later rebuilds performed via
/// [`ParquetPushDecoder::into_builder`] at row-group boundaries (e.g. when
/// the [`RowGroupPruner`] drops subsequent row groups).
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
    /// The row-group-local selection the decoder was built with for this RG.
    /// A runtime-pruning rebuild passes it back, because the decoder does not
    /// expose the selections of the row groups it has not started. `None`
    /// when the scan has no runtime pruner, because nothing reads it then.
    pub(crate) selection: Option<RowSelection>,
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
    /// Whether the scan builds a runtime row-group pruner. When it does not,
    /// the `rg_plan` entries hold no selections.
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
    pub(crate) reader: Box<dyn AsyncFileReader>,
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
    /// contribute. The decoder is rebuilt via
    /// [`ParquetPushDecoder::into_builder`] +
    /// [`ParquetPushDecoderBuilder::with_row_group_selections`] so the skipped RGs are
    /// bypassed entirely. `None` when the scan has no watching dynamic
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

            // Step 2: when the decoder is sitting on a row-group boundary,
            // scan the entire `rg_plan` and drop every RG the pruner proves
            // cannot contribute — head, interior, and tail alike. Evaluating
            // per-RG stats against the cached `PruningPredicate` is cheap;
            // the expensive part is the `into_builder` rebuild, so we do at
            // most one rebuild per boundary regardless of how many RGs were
            // dropped. Buffered bytes for already-fetched RGs carry across
            // the rebuild.
            //
            // `into_builder` errors out mid-row-group, so we gate the prune
            // pass on `is_at_row_group_boundary()`. When the decoder is
            // mid-RG (e.g. byte ranges have been pushed but no reader has
            // been handed back yet), step 3 drives it forward and we get
            // another chance at the next boundary — the pruner is stateful
            // and idempotent, so deferring loses nothing.
            let at_boundary = self
                .decoder
                .as_ref()
                .expect("decoder present")
                .is_at_row_group_boundary();
            // Keep `rg_plan.front()` aligned with the row group the decoder will
            // actually emit next: arrow-rs silently finishes row groups whose
            // post-predicate selection is empty without handing back a reader, so
            // without this sync `rg_plan` trails the decoder by one and a rebuild
            // either re-reads an already-delivered row group (#24352) or toggles
            // the per-RG filter for the wrong row group. Both the runtime pruner
            // and the per-RG `RowFilter` toggle consume `rg_plan`, so sync when
            // either is active; gating avoids the O(remaining row groups) cost of
            // `peek_next_row_group()` on ordinary scans that never rebuild.
            if at_boundary
                && (self.row_group_pruner.is_some() || self.row_filter_context.is_some())
                && let Err(e) = self.sync_rg_plan_to_decoder_frontier()
            {
                return Some((Err(e), self));
            }
            if at_boundary && !self.rg_plan.is_empty() {
                let pruned_count = self.prune_boundary_row_groups();
                match self.rebuild_decoder_at_boundary(pruned_count) {
                    Ok(true) => return None,
                    Ok(false) => {}
                    Err(e) => return Some((Err(e), self)),
                }
            }

            // Step 3: drive the decoder.
            let decoder = self.decoder.as_mut().expect("decoder present");
            match decoder.try_next_reader() {
                Ok(DecodeResult::NeedsData(ranges)) => {
                    // I/O, not compute.
                    timer.stop();
                    let data = self
                        .reader
                        .get_byte_ranges(ranges.clone())
                        .await
                        .map_err(DataFusionError::from);
                    timer.restart();
                    match data {
                        Ok(data) => {
                            if let Err(e) = self
                                .decoder
                                .as_mut()
                                .expect("decoder present")
                                .push_ranges(ranges, data)
                            {
                                return Some((Err(DataFusionError::from(e)), self));
                            }
                        }
                        Err(e) => return Some((Err(e), self)),
                    }
                }
                Ok(DecodeResult::Data(reader)) => {
                    // Pop the RG this reader is for (we already filtered
                    // pruned ones in step 2, so `rg_plan.front()` is the RG
                    // the decoder is about to read).
                    //
                    // Its bytes are credited here rather than once the reader
                    // is drained: the decoder has already fetched them, and a
                    // reader that is abandoned mid-row-group (`LIMIT`, early
                    // stop) would otherwise never credit them until the file
                    // closes.
                    if let Some(entry) = self.rg_plan.pop_front() {
                        self.byte_progress.credit(entry.bytes);
                    }
                    self.active_reader = Some(reader);
                }
                Ok(DecodeResult::Finished) => return None,
                Err(e) => {
                    return Some((Err(DataFusionError::from(e)), self));
                }
            }
        }
    }

    /// Keep `rg_plan.front()` aligned with the row group the decoder will emit
    /// next. `try_next_reader` silently finishes row groups whose post-predicate
    /// selection is empty (no reader handed back) — e.g. page-index pruning
    /// removed every page — which would otherwise leave `rg_plan` trailing the
    /// decoder by one: a later prune/rebuild would then re-include an
    /// already-delivered row group (#24352) or toggle the filter for the wrong RG.
    /// Row-group-local selections keep selections and match status aligned when
    /// preparing or reordering the plan, but do not prevent this decoder-side
    /// advancement, so frontier synchronization is still required.
    fn sync_rg_plan_to_decoder_frontier(&mut self) -> Result<()> {
        match self
            .decoder
            .as_ref()
            .expect("decoder present")
            .peek_next_row_group()
            .map_err(DataFusionError::from)?
        {
            Some(actual) => Self::advance_rg_plan_to(
                &mut self.rg_plan,
                actual,
                &mut self.byte_progress,
            )?,
            // Decoder has nothing left to emit — drain our plan so the stream
            // finishes cleanly, crediting what it will now never read.
            None => {
                for entry in self.rg_plan.drain(..) {
                    self.byte_progress.credit(entry.bytes);
                }
            }
        }
        Ok(())
    }

    /// Pop entries off `rg_plan` until its front is `target`.
    ///
    /// `target` is the RG the decoder will emit next and must still be in the
    /// plan. A missing `target` means the decoder's frontier and `rg_plan` have
    /// diverged; we surface that as an internal error rather than silently
    /// draining the plan, which would truncate the scan. Kept free-standing on
    /// `rg_plan` (rather than `&mut self`) so the pop/guard logic is
    /// unit-testable without constructing a full stream state.
    fn advance_rg_plan_to(
        rg_plan: &mut VecDeque<RgPlanEntry>,
        target: usize,
        byte_progress: &mut ByteProgress,
    ) -> Result<()> {
        while let Some(front) = rg_plan.front() {
            if front.rg_index == target {
                return Ok(());
            }
            // Popped here means arrow-rs finished this row group without
            // handing back a reader, so the scan is done with its bytes.
            let popped = rg_plan.pop_front().expect("front present");
            byte_progress.credit(popped.bytes);
        }
        internal_err!(
            "push decoder frontier RG {target} is not in rg_plan; \
             decoder and plan have diverged"
        )
    }

    /// Drop every `rg_plan` entry the dynamic pruner proves cannot contribute,
    /// returning how many were pruned. The single decoder rebuild that acts on
    /// the survivors is left to the caller (at most one rebuild per boundary).
    fn prune_boundary_row_groups(&mut self) -> usize {
        let Some(pruner) = self.row_group_pruner.as_mut() else {
            return 0;
        };
        let mut pruned_count = 0usize;
        let mut kept = VecDeque::with_capacity(self.rg_plan.len());
        while let Some(entry) = self.rg_plan.pop_front() {
            if pruner.should_prune(&[entry.rg_index]) {
                pruned_count += 1;
                self.row_groups_pruned_dynamic.add(1);
                // The scan is done with this row group's bytes.
                self.byte_progress.credit(entry.bytes);
            } else {
                kept.push_back(entry);
            }
        }
        self.rg_plan = kept;
        pruned_count
    }

    /// At a row-group boundary, rebuild the decoder so it reads only the
    /// surviving `rg_plan` and toggle the per-row `RowFilter` for the upcoming
    /// RG. Rebuilds only when something changed (`pruned_count > 0` or the
    /// filter status flips), doing at most one `into_builder` rebuild per
    /// boundary. Returns `Ok(true)` when the plan is now empty (the stream
    /// should finish).
    fn rebuild_decoder_at_boundary(
        &mut self,
        pruned_count: usize,
    ) -> Result<bool, DataFusionError> {
        // `desired_filter` is `Some(true)` when the next RG needs a real
        // filter, `Some(false)` when it is fully-matched (filter is a no-op, so
        // we suppress it), and `None` when there is no pushdown predicate at
        // all (toggling is meaningless).
        let desired_filter: Option<bool> = self
            .row_filter_context
            .as_ref()
            .and_then(|_| self.rg_plan.front().map(|e| !e.fully_matched));
        let filter_needs_toggle =
            desired_filter.is_some_and(|want| want != self.filter_installed);

        if pruned_count == 0 && !filter_needs_toggle {
            return Ok(false);
        }
        if self.rg_plan.is_empty() {
            return Ok(true);
        }

        let decoder = self.decoder.take().expect("decoder present");
        let mut builder = decoder.into_builder().map_err(DataFusionError::from)?;
        // Filter-only rebuilds preserve the decoder's remaining selections.
        // A pruning rebuild replaces the row-group list, so it passes each
        // survivor's selection back. Rebuilds happen only at a row-group
        // boundary, so no survivor has started and each selection is intact.
        if pruned_count > 0 {
            let selections = self
                .rg_plan
                .iter()
                .map(|e| RowGroupSelection::new(e.rg_index, e.selection.clone()))
                .collect();
            builder = builder.with_row_group_selections(selections);
        }
        if filter_needs_toggle {
            let want_filter = desired_filter.expect("filter_needs_toggle ⇒ desired Some");
            if want_filter {
                let ctx = self
                    .row_filter_context
                    .as_ref()
                    .expect("filter_needs_toggle ⇒ context set");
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
        }
        self.decoder = Some(builder.build().map_err(DataFusionError::from)?);
        Ok(false)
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
    /// Tracks the distinct buffers held by [`Self::pending`] and
    /// [`Self::reversed`], so buffers shared across batches are charged once.
    memory: RecordBatchMemoryTracker,
    /// Set when a failed finish left state that must not be polled again.
    failed: bool,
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
            memory: RecordBatchMemoryTracker::new(),
            failed: false,
            reservation,
        }
    }

    /// Returns the next batch of the finished row group, last rows first.
    fn pop(&mut self) -> Option<RecordBatch> {
        if self.failed {
            return None;
        }
        let batch = self.reversed.pop()?;
        let freed = self.memory.uncount_batch_with_array_overhead(&batch);
        if let Some(reservation) = &self.reservation {
            reservation.shrink(freed);
        }
        Some(batch)
    }

    /// Adds the next decoded batch of the current row group. Under
    /// [`Self::limit`], batches that fall entirely before the row group's last
    /// `limit` rows are dropped as soon as later batches cover the limit, so
    /// at most `limit` rows plus one batch are held.
    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if self.failed {
            return internal_err!("cannot push after a failed row group reversal");
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let charged = self.memory.count_batch_with_array_overhead(&batch);
        if let Some(reservation) = &self.reservation
            && let Err(e) = reservation.try_grow(charged)
        {
            self.memory.uncount_batch_with_array_overhead(&batch);
            return Err(e);
        }
        self.pending_rows += batch.num_rows();
        self.pending.push_back(batch);
        if let Some(limit) = self.limit {
            while let Some(front) = self.pending.front()
                && self.pending_rows - front.num_rows() >= limit
            {
                self.pending_rows -= front.num_rows();
                if let Some(dropped) = self.pending.pop_front() {
                    let freed = self.memory.uncount_batch_with_array_overhead(&dropped);
                    if let Some(reservation) = &self.reservation {
                        reservation.shrink(freed);
                    }
                }
            }
        }
        Ok(())
    }

    /// Ends the current row group: trims it to its last `limit` rows and
    /// reverses it, ready for [`Self::pop`].
    fn finish(&mut self) -> Result<()> {
        if self.failed {
            return internal_err!("cannot finish after a failed row group reversal");
        }
        if let Some(limit) = self.limit
            && self.pending_rows > limit
            && let Some(front) = self.pending.front_mut()
        {
            let excess = self.pending_rows - limit;
            let original = front.clone();
            let sliced = original.slice(excess, original.num_rows() - excess);
            self.memory.count_batch_with_array_overhead(&sliced);
            self.memory.uncount_batch_with_array_overhead(&original);
            *front = sliced;
        }
        self.pending_rows = 0;

        // Reverse every pending batch before mutating the tracker or the
        // reservation, so a reversal error leaves both untouched.
        let reversed: Result<Vec<_>> =
            self.pending.iter().map(reverse_batch_rows).collect();
        let reversed = match reversed {
            Ok(reversed) => reversed,
            Err(e) => {
                self.rollback();
                return Err(e);
            }
        };
        // The reversed copies replace the decoded batches, so count each
        // reversed batch before releasing the decoded one. Shared buffers stay
        // charged until the last batch that holds them is released.
        for (batch, reversed) in self.pending.drain(..).zip(reversed) {
            self.memory.count_batch_with_array_overhead(&reversed);
            self.memory.uncount_batch_with_array_overhead(&batch);
            self.reversed.push(reversed);
        }
        if let Some(reservation) = &self.reservation {
            let stored = self.memory.memory_usage();
            if let Err(e) = reservation.try_resize(stored) {
                self.rollback();
                return Err(e);
            }
        }
        Ok(())
    }

    /// Releases every retained batch and resets the reservation after a failed
    /// finish, so a later poll cannot shrink more than the reservation holds.
    fn rollback(&mut self) {
        for batch in self.pending.drain(..) {
            self.memory.uncount_batch_with_array_overhead(&batch);
        }
        for batch in self.reversed.drain(..) {
            self.memory.uncount_batch_with_array_overhead(&batch);
        }
        self.pending_rows = 0;
        if let Some(reservation) = &self.reservation {
            let _ = reservation.try_resize(0);
        }
        self.failed = true;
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
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryConsumer, MemoryPool,
    };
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

    /// A plan whose row group `i` is `100 * (i + 1)` bytes.
    fn rg_plan(indexes: impl IntoIterator<Item = usize>) -> VecDeque<RgPlanEntry> {
        indexes
            .into_iter()
            .map(|rg_index| RgPlanEntry {
                rg_index,
                fully_matched: false,
                bytes: 100 * (rg_index as u64 + 1),
                selection: None,
            })
            .collect()
    }

    #[test]
    fn advance_rg_plan_to_pops_up_to_target() {
        let mut plan = rg_plan([0usize, 1, 2, 3]);
        let bytes_processed = Count::new();
        let mut byte_progress = ByteProgress::new(1_000, Count::clone(&bytes_processed));

        PushDecoderStreamState::advance_rg_plan_to(&mut plan, 2, &mut byte_progress)
            .unwrap();

        assert_eq!(
            plan.iter().map(|e| e.rg_index).collect::<Vec<_>>(),
            vec![2, 3],
            "must pop the entries before `target` and stop at it",
        );
        assert_eq!(
            bytes_processed.value(),
            300,
            "row groups finished without a reader must still credit their bytes",
        );
    }

    #[test]
    fn advance_rg_plan_to_errors_when_target_absent() {
        let mut plan = rg_plan([0usize, 1, 2]);
        let mut byte_progress = ByteProgress::new(1_000, Count::new());

        let err =
            PushDecoderStreamState::advance_rg_plan_to(&mut plan, 5, &mut byte_progress)
                .expect_err("a target absent from the plan must be an internal error");
        assert!(
            err.to_string().contains("diverged"),
            "expected a divergence internal error, got: {err}",
        );
    }

    /// A batch whose clone shares every buffer with the original.
    fn shared_buffer_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..1024))],
        )
        .unwrap()
    }

    #[test]
    fn row_group_reverser_counts_shared_buffers_once() {
        let batch = shared_buffer_batch();
        let mut tracker = RecordBatchMemoryTracker::new();
        tracker.count_batch_with_array_overhead(&batch);
        let expected = tracker.memory_usage();
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(expected + expected / 2));
        let reservation = MemoryConsumer::new("reverse-test").register(&pool);
        let mut reverser = RowGroupReverser::new(None, Some(reservation));

        // A clone shares every buffer with the original, so the second push
        // must not charge the same buffers again.
        reverser.push(batch.clone()).unwrap();
        reverser.push(batch).unwrap();

        assert_eq!(
            pool.reserved(),
            expected,
            "shared buffers must be charged exactly once"
        );
    }

    #[test]
    fn row_group_reverser_releases_shared_buffers() {
        let batch = shared_buffer_batch();
        let mut tracker = RecordBatchMemoryTracker::new();
        tracker.count_batch_with_array_overhead(&batch);
        let expected = tracker.memory_usage();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(expected * 8));
        let reservation = MemoryConsumer::new("reverse-test").register(&pool);
        let mut reverser = RowGroupReverser::new(None, Some(reservation));

        reverser.push(batch.clone()).unwrap();
        reverser.push(batch).unwrap();
        reverser.finish().unwrap();
        let total = pool.reserved();
        assert!(total > 0);

        // The first pop must release exactly the first reversed batch, not the
        // whole reservation and not part of the batch that remains.
        let first = reverser.pop().unwrap();
        let mut first_tracker = RecordBatchMemoryTracker::new();
        first_tracker.count_batch_with_array_overhead(&first);
        let first_size = first_tracker.memory_usage();
        assert!(total >= first_size);
        assert_eq!(
            pool.reserved(),
            total - first_size,
            "intermediate reservation after the first pop"
        );

        assert!(reverser.pop().is_some());
        assert!(reverser.pop().is_none());
        assert_eq!(pool.reserved(), 0, "all held batches must be released");
    }

    #[test]
    fn row_group_reverser_resize_error_rolls_back() {
        let batch = shared_buffer_batch();
        let mut tracker = RecordBatchMemoryTracker::new();
        tracker.count_batch_with_array_overhead(&batch);
        let expected = tracker.memory_usage();
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(expected + expected / 2));
        let reservation = MemoryConsumer::new("reverse-test").register(&pool);
        let mut reverser = RowGroupReverser::new(None, Some(reservation));

        reverser.push(batch.clone()).unwrap();
        reverser.push(batch).unwrap();
        // Reversing the two batches needs independent buffers, more than the
        // pool allows. The failed finish must roll back, not leave a smaller
        // reservation behind for a later pop to over-shrink.
        let err = reverser.finish().unwrap_err();
        assert!(
            err.to_string().contains("Failed to allocate"),
            "unexpected error: {err}"
        );
        assert!(reverser.pop().is_none());
        assert_eq!(pool.reserved(), 0);
    }
}
