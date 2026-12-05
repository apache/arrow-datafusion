// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stop unordered DISTINCT aggregation once enough groups have been found.

use std::sync::Arc;

use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties,
    ReplaceChildrenOptions,
};

use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};

use crate::PhysicalOptimizerRule;
use crate::dictionary_aggregation::DictionaryPreservation;
use crate::optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};

/// Pushes a soft limit into unordered DISTINCT aggregations. For
/// `SELECT DISTINCT a FROM t LIMIT 10`, any ten distinct values are sufficient:
/// later rows cannot change the groups already found. The same reasoning applies
/// to `GROUP BY a` without aggregate expressions. Aggregates such as `SUM` need
/// every row in each group.
///
/// Each partial stage can also stop after finding ten distinct keys: those keys
/// remain distinct in the final stage, even if other partitions contribute
/// duplicates.
///
/// Before:
///
/// ```txt
/// Limit(10)
///   Aggregate(Final, a)
///     Aggregate(Partial, a)
///       Scan
/// ```
///
/// After:
///
/// ```txt
/// Limit(10)
///   Aggregate(Final, a, soft_limit=10)
///     Aggregate(Partial, a, soft_limit=10)
///       Scan
/// ```
///
/// # What this rule assumes
///
/// This rule assumes the logical aggregate only have one shape showed below, this
/// is what the current physical planning produces.
///
/// ```txt
/// Limit
///   AggregateExec(mode=Final)
///     AggregateExec(mode=Partial)
/// ```
///
/// If future changes or extensions produce a different shape, this rule skips the
/// rewrite rather than reporting an error, potentially missing an optimization
/// opportunity.
///
/// # What this rule promises
///
/// Immediately after an eligible rewrite, both stages have a soft-limit hint.
/// Otherwise, this rule leaves both stages unchanged.
///
/// If a later rule removes the limit, it won't affect correctness, but it may
/// miss an optimization opportunity.
#[derive(Debug)]
pub struct LimitedDistinctAggregation {}

#[derive(Debug)]
pub(crate) struct LimitedDistinctAggregationWithDictionaryPreservation;

impl LimitedDistinctAggregation {
    /// Create a new `LimitedDistinctAggregation`
    pub fn new() -> Self {
        Self {}
    }

    /// Create the built-in aggregation pass, which also preserves profitable
    /// file-native dictionaries without adding another plan traversal.
    pub(crate) fn new_with_dictionary_preservation()
    -> LimitedDistinctAggregationWithDictionaryPreservation {
        LimitedDistinctAggregationWithDictionaryPreservation
    }

    /// Rewrite a limit and its immediately adjacent final/partial aggregate pair.
    fn transform_limit(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        // Step 1: Identify the plan shape,
        //
        // Limit
        //   Aggregate(final)
        //     Aggregate(partial)

        // Check the current plan is limit, and extract limit value, input plan.
        let (limit, input) = match (
            plan.downcast_ref::<LocalLimitExec>(),
            plan.downcast_ref::<GlobalLimitExec>(),
        ) {
            (Some(local), _) => (local.fetch(), local.input()),
            (_, Some(global)) => match global.fetch() {
                Some(fetch) => (global.skip() + fetch, global.input()),
                None => return Ok(Transformed::no(plan)),
            },
            _ => return Ok(Transformed::no(plan)),
        };

        if plan.output_ordering().is_some() || plan.required_input_ordering()[0].is_some()
        {
            return Ok(Transformed::no(plan));
        }

        let Some(final_agg) = input.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(plan));
        };
        let Some(partial_agg) = final_agg.input().downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(plan));
        };

        // Step 2: Verify partial/final aggregate is compatible, then apply optimization
        if !final_agg.matches_partial(partial_agg) {
            return Ok(Transformed::no(plan));
        }

        // Validate both stages before replacing either one.
        let (Some(final_agg), Some(partial_agg)) = (
            final_agg.clone().try_optimize_distinct_soft_limit(limit),
            partial_agg.clone().try_optimize_distinct_soft_limit(limit),
        ) else {
            return Ok(Transformed::no(plan));
        };
        if !final_agg.transformed && !partial_agg.transformed {
            return Ok(Transformed::no(plan));
        }

        let input = Arc::new(final_agg.data).replace_children(
            vec![Arc::new(partial_agg.data)],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        plan.replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .map(Transformed::yes)
    }

    fn optimize_impl(
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
        preserve_dictionaries: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let optimizer = &context.config_options().optimizer;
        let optimize_distinct = optimizer.enable_distinct_aggregation_soft_limit;
        let preserve_dictionaries = preserve_dictionaries
            && optimizer.enable_dictionary_preservation
            && context.config_options().execution.collect_statistics;
        if !optimize_distinct && !preserve_dictionaries {
            return Ok(plan);
        }

        // Both optimizations target aggregates at this point in the pipeline.
        // Keep them in one traversal so enabling dictionary preservation does
        // not add a whole-plan walk to queries without an eligible column.
        plan.transform_down(|plan| {
            let plan = if optimize_distinct {
                let transformed = Self::transform_limit(plan)?;
                if transformed.transformed {
                    return Ok(transformed);
                }
                transformed.data
            } else {
                plan
            };

            Ok(
                match preserve_dictionaries
                    .then(|| {
                        DictionaryPreservation::try_rewrite_aggregate(&plan, context)
                    })
                    .transpose()?
                    .flatten()
                {
                    Some(rewritten) => Transformed::yes(rewritten),
                    None => Transformed::no(plan),
                },
            )
        })
        .data()
    }
}

impl Default for LimitedDistinctAggregation {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOptimizerRule for LimitedDistinctAggregation {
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
        Self::optimize_impl(plan, context, false)
    }

    fn name(&self) -> &str {
        "LimitedDistinctAggregation"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl PhysicalOptimizerRule for LimitedDistinctAggregationWithDictionaryPreservation {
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
        LimitedDistinctAggregation::optimize_impl(plan, context, true)
    }

    fn name(&self) -> &str {
        "LimitedDistinctAggregation"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

// See tests in datafusion/core/tests/physical_optimizer
