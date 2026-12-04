// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Sort Pushdown Optimization
//!
//! This optimizer attempts to push sort requirements down through the execution plan
//! tree to data sources that can natively handle them (e.g., by scanning files in
//! reverse order).
//!
//! ## How it works
//!
//! 1. Detects `SortExec` nodes in the plan
//! 2. Calls `try_pushdown_sort()` on the input to recursively push the sort requirement
//! 3. Each node type defines its own pushdown behavior:
//!    - **Transparent nodes** (CoalesceBatchesExec, RepartitionExec, etc.) delegate to
//!      their children and wrap the result
//!    - **Data sources** (DataSourceExec) check if they can optimize for the ordering
//!    - **Blocking nodes** return `Unsupported` to stop pushdown
//! 4. Based on the result:
//!    - `Exact`: Remove the Sort operator (data source guarantees perfect ordering)
//!    - `Inexact`: Keep Sort but use optimized input (enables early termination for TopK)
//!    - `Unsupported`: No change
//!
//! ## Capabilities
//!
//! - **Sort elimination**: when a data source's natural ordering satisfies the
//!   request, return `Exact` and remove the `SortExec` entirely. Preserves
//!   `fetch` (LIMIT) from the eliminated `SortExec` for early termination,
//!   pushed down as far as [`LimitPushdown`] would push it.
//! - **Statistics-based file sorting**: sort files within each partition by
//!   min/max statistics. When files are non-overlapping but listed in wrong
//!   order (e.g., alphabetical order ≠ sort key order), this fixes the ordering
//!   and enables sort elimination. Works for both single-partition and
//!   multi-partition plans with multi-file groups.
//! - **Reverse scan optimization**: when required sort is the reverse of the data source's
//!   natural ordering, enable reverse scanning (reading row groups in reverse order)
//! - **Prefix matching**: if data has ordering [A DESC, B ASC] and query needs
//!   [A DESC], the existing ordering satisfies the requirement (`Exact`).
//!   If the query needs [A ASC] (reverse of the prefix), a reverse scan is
//!   used (`Inexact`, `SortExec` retained)
//!
//! Related issue: <https://github.com/apache/datafusion/issues/17348>
//!
//! [`LimitPushdown`]: crate::limit_pushdown::LimitPushdown

use crate::PhysicalOptimizerRule;
use crate::limit_pushdown::push_down_limits;
use crate::optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, with_statistics_context,
};
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_physical_plan::SortOrderPushdownResult;
use datafusion_physical_plan::buffer::BufferExec;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::statistics::StatisticsContext;
use datafusion_physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::sync::Arc;

/// A PhysicalOptimizerRule that attempts to push down sort requirements to data sources.
///
/// See module-level documentation for details.
#[derive(Debug, Clone, Default)]
pub struct PushdownSort;

impl PushdownSort {
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for PushdownSort {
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
        let config = context.config_options();
        // Check if sort pushdown optimization is enabled
        if !config.optimizer.enable_sort_pushdown {
            return Ok(plan);
        }

        let buffer_capacity = config.execution.sort_pushdown_buffer_capacity;
        with_statistics_context(context, |stats_ctx| {
            pushdown_sorts(plan, buffer_capacity, stats_ctx)
        })
    }

    fn name(&self) -> &str {
        "PushdownSort"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn pushdown_sorts(
    plan: Arc<dyn ExecutionPlan>,
    buffer_capacity: usize,
    stats_ctx: &StatisticsContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Use transform_down to find and optimize all SortExec nodes (including nested ones)
    // Also handles SPM → SortExec pattern to insert BufferExec when sort is eliminated
    plan.transform_down(|plan: Arc<dyn ExecutionPlan>| {
        // Pattern 1: SPM → SortExec(preserve_partitioning)
        // When we eliminate the SortExec, SPM loses its memory buffer and reads
        // directly from I/O-bound sources. Insert a BufferExec to compensate.
        if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>()
            && let Some(sort_child) = spm.input().downcast_ref::<SortExec>()
            && sort_child.preserve_partitioning()
        {
            let sort_input = Arc::clone(sort_child.input());
            if input_has_fetch(&sort_input)? {
                return Ok(Transformed::no(plan));
            }
            let required_ordering = sort_child.expr();
            let input_partitions = sort_input.output_partitioning().partition_count();
            match sort_input.try_pushdown_sort(required_ordering)? {
                SortOrderPushdownResult::Exact { inner } => {
                    // Preserve fetch (LIMIT) from the eliminated SortExec.
                    // Use LocalLimitExec (not Global) since input is multi-partition.
                    let inner = if let Some(fetch) = sort_child.fetch() {
                        push_down_limits(
                            Arc::new(LocalLimitExec::new(inner, fetch)),
                            stats_ctx,
                        )?
                    } else {
                        inner
                    };
                    // Insert BufferExec to replace SortExec's buffering role.
                    // SortExec buffered all data in memory; BufferExec provides
                    // bounded buffering so SPM doesn't stall on I/O.
                    let capacity = partition_buffer_capacity(
                        buffer_capacity,
                        input_partitions,
                        &inner,
                    );
                    let buffered: Arc<dyn ExecutionPlan> =
                        Arc::new(BufferExec::new(inner, capacity));
                    let new_spm =
                        SortPreservingMergeExec::new(spm.expr().clone(), buffered)
                            .with_fetch(spm.fetch());
                    return Ok(Transformed::yes(Arc::new(new_spm)));
                }
                SortOrderPushdownResult::Inexact { inner } => {
                    let new_sort = SortExec::new(required_ordering.clone(), inner)
                        .with_fetch(sort_child.fetch())
                        .with_preserve_partitioning(true);
                    let new_spm = SortPreservingMergeExec::new(
                        spm.expr().clone(),
                        Arc::new(new_sort),
                    )
                    .with_fetch(spm.fetch());
                    // The replacement already has the required
                    // `SortPreservingMergeExec` parent. Do not descend
                    // into its `SortExec` child and treat it as a
                    // standalone TopK.
                    return Ok(Transformed::new(
                        Arc::new(new_spm),
                        true,
                        TreeNodeRecursion::Jump,
                    ));
                }
                SortOrderPushdownResult::Unsupported => {
                    return Ok(Transformed::no(plan));
                }
            }
        }

        // Pattern 2: Standalone SortExec (no SPM parent)
        let Some(sort_exec) = plan.downcast_ref::<SortExec>() else {
            return Ok(Transformed::no(plan));
        };

        let sort_input = Arc::clone(sort_exec.input());
        if input_has_fetch(&sort_input)? {
            return Ok(Transformed::no(plan));
        }
        let required_ordering = sort_exec.expr();

        // Try to push the sort requirement down through the plan tree
        // Each node type defines its own pushdown behavior via try_pushdown_sort()
        let input_partitions = sort_input.output_partitioning().partition_count();
        match sort_input.try_pushdown_sort(required_ordering)? {
            SortOrderPushdownResult::Exact { inner }
                if inner.output_partitioning().partition_count() != input_partitions =>
            {
                // The source split into more partitions, each in the requested order.
                // A sort that needed a single partition becomes a merge of them, with
                // the fetch applied to every partition and to the merge. A sort that
                // kept its partitions has a parent that relies on them, so leave it.
                if sort_exec.preserve_partitioning() {
                    return Ok(Transformed::no(plan));
                }
                let inner = match sort_exec.fetch() {
                    Some(fetch) => push_down_limits(
                        Arc::new(LocalLimitExec::new(inner, fetch)),
                        stats_ctx,
                    )?,
                    None => inner,
                };
                // As in the merge pattern above, a buffer takes over the sort's
                // buffering so the merge does not stall on I/O.
                let capacity =
                    partition_buffer_capacity(buffer_capacity, input_partitions, &inner);
                let buffered: Arc<dyn ExecutionPlan> =
                    Arc::new(BufferExec::new(inner, capacity));
                let merge =
                    SortPreservingMergeExec::new(required_ordering.clone(), buffered)
                        .with_fetch(sort_exec.fetch());
                Ok(Transformed::yes(Arc::new(merge)))
            }
            SortOrderPushdownResult::Exact { inner } => {
                // Data source guarantees perfect ordering - remove the Sort operator.
                //
                // If the SortExec carried a fetch (LIMIT), we must preserve it.
                // Keep whether the limit applies to each partition or to the
                // entire input, then push it down as far as it goes, e.g.
                // through a projection into the source.
                if let Some(fetch) = sort_exec.fetch() {
                    let limit: Arc<dyn ExecutionPlan> =
                        if sort_exec.preserve_partitioning() {
                            Arc::new(LocalLimitExec::new(inner, fetch))
                        } else {
                            Arc::new(GlobalLimitExec::new(inner, 0, Some(fetch)))
                        };
                    Ok(Transformed::yes(push_down_limits(limit, stats_ctx)?))
                } else {
                    Ok(Transformed::yes(inner))
                }
            }
            SortOrderPushdownResult::Inexact { inner }
                if inner.output_partitioning().partition_count() != input_partitions =>
            {
                // `Inexact` must keep the partitioning; the sort above relies on it.
                Ok(Transformed::no(plan))
            }
            SortOrderPushdownResult::Inexact { inner } => {
                // Data source is optimized for the ordering but not perfectly sorted
                // Keep the Sort operator but use the optimized input
                // Benefits: TopK queries can terminate early, better cache locality
                // A standalone multi-partition TopK still needs a global
                // merge; otherwise a later coalesce can concatenate
                // locally sorted partitions.
                let preserve_partitioning = sort_exec.preserve_partitioning();
                let needs_global_topk =
                    preserve_partitioning && sort_exec.fetch().is_some();
                let input_partitions = inner.output_partitioning().partition_count();
                let new_sort: Arc<dyn ExecutionPlan> = Arc::new(
                    SortExec::new(required_ordering.clone(), inner)
                        .with_fetch(sort_exec.fetch())
                        .with_preserve_partitioning(preserve_partitioning),
                );
                if needs_global_topk && input_partitions > 1 {
                    let new_spm =
                        SortPreservingMergeExec::new(required_ordering.clone(), new_sort)
                            .with_fetch(sort_exec.fetch());
                    // Do not descend into the newly inserted
                    // `SortExec`, or this standalone branch will wrap it
                    // in another `SortPreservingMergeExec`.
                    Ok(Transformed::new(
                        Arc::new(new_spm),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                } else {
                    Ok(Transformed::yes(new_sort))
                }
            }
            SortOrderPushdownResult::Unsupported => {
                // Cannot optimize for this ordering - no change
                Ok(Transformed::no(plan))
            }
        }
    })
    .data()
}

/// Per-partition capacity of the `BufferExec` that replaces a removed sort.
///
/// When `inner` keeps the partitions of the sort's input, each one gets
/// `buffer_capacity`, as before. When the source split into more partitions, it
/// chose the count, which can be large, and a partition whose rows sort after
/// another's keeps reading until its buffer is full, so the partitions share
/// `buffer_capacity` instead of each taking all of it. A partition still buffers
/// at least one batch.
fn partition_buffer_capacity(
    buffer_capacity: usize,
    input_partitions: usize,
    inner: &Arc<dyn ExecutionPlan>,
) -> usize {
    let partitions = inner.output_partitioning().partition_count();
    if partitions == input_partitions {
        buffer_capacity
    } else {
        (buffer_capacity / partitions).max(1)
    }
}

/// Whether a node below this sort has a fetch. A fetch keeps the first rows in the
/// input's current order, so changing that order would change which rows it keeps.
fn input_has_fetch(input: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    input.exists(|node| Ok(node.fetch().is_some()))
}
