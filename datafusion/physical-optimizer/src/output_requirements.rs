// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The [`OutputRequirements`] optimizer rule preserves the query's output
//! ordering and distribution requirements.

use std::sync::Arc;

use arrow::datatypes::Schema;

use crate::PhysicalOptimizerRule;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{Result, Statistics, internal_err};
use datafusion_execution::TaskContext;
use datafusion_physical_expr::Distribution;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use datafusion_physical_expr_common::sort_expr::OrderingRequirements;
use datafusion_physical_plan::execution_plan::{
    Boundedness, replace_children_if_necessary,
};
use datafusion_physical_plan::projection::{
    ProjectionExec, make_with_child, update_expr, update_ordering_requirement,
};
use datafusion_physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, StatisticsArgs,
};

/// OptimizerRule that preserves the final query output ordering and
/// distribution requirements across physical plan rewrites.
///
/// This rule is needed because global ordering (and distribution) requirements
/// are not explicitly represented in an [`ExecutionPlan`]. Thus, the optimizer
/// may rewrite the plan in ways that break the global ordering (and thus
/// produce wrong results).
///
/// # Example
///
/// For example, the query `SELECT a FROM t ORDER BY a` requires that the final
/// output be sorted by `a`.
///
/// If a single partition data source is already sorted by `a`, the simplified
/// physical plan starts with a sort above the scan:
///
/// ```text
/// SortExec: expr=[a@0 ASC NULLS LAST], preserve_partitioning=[false]
///   DataSourceExec: projection=[a], output_ordering=[a@0 ASC NULLS LAST]
/// ```
///
/// The optimizer then removes the redundant sort because the scan already
/// produces the requested order.
///
/// ```text
/// DataSourceExec: projection=[a], output_ordering=[a@0 ASC NULLS LAST]
/// ```
///
/// However, a later rewrite could split the scan into several partitions to
/// read it in parallel, and the resulting plan would no longer be globally
/// sorted (and thus would produce wrong results).
///
/// To ensure the output is sorted correctly, this rule adds an
/// [`OutputRequirementExec`] above the original sort. It reports the overall
/// query's requirements as its required input ordering and distribution, which
/// are ensured by [`EnsureRequirements`].
///
/// [`EnsureRequirements`]: crate::ensure_requirements::EnsureRequirements
///
/// ```text
/// OutputRequirementExec: order_by=[(a@0, asc)], dist_by=SinglePartition
///   SortExec: expr=[a@0 ASC NULLS LAST], preserve_partitioning=[false]
///     DataSourceExec: projection=[a], output_ordering=[a@0 ASC NULLS LAST]
/// ```
///
/// # Add and Remove Modes
///
/// At the start of physical optimization, the rule runs in **add** mode and
/// always places an [`OutputRequirementExec`]. If there is no `SortExec` or
/// `SortPreservingMergeExec` to take the requirements from, it is placed at the
/// root with no ordering requirement and an unspecified distribution.
///
/// After [`EnsureRequirements`] has made the plan satisfy the requirements, the
/// rule runs in **remove** mode to take the [`OutputRequirementExec`] out. Rules
/// that run after remove mode can no longer see the requirements, so they must
/// keep the plan's output ordering and partitioning themselves.
#[derive(Debug)]
pub struct OutputRequirements {
    mode: RuleMode,
}

impl OutputRequirements {
    /// Creates an [`OutputRequirements`] rule in add mode.
    ///
    /// Idempotent: on a plan that already contains an [`OutputRequirementExec`]
    /// (at the root or below it), it returns the plan unchanged.
    pub fn new_add_mode() -> Self {
        Self {
            mode: RuleMode::Add,
        }
    }

    /// Creates an [`OutputRequirements`] rule in remove mode.
    pub fn new_remove_mode() -> Self {
        Self {
            mode: RuleMode::Remove,
        }
    }
}

#[derive(Debug, Ord, PartialOrd, PartialEq, Eq, Hash)]
enum RuleMode {
    Add,
    Remove,
}

/// A temporary [`ExecutionPlan`] that encodes a query's output requirements
///
/// See [`OutputRequirements`] for details. This operator is only used during
/// optimization and is removed before execution.
#[derive(Debug)]
pub struct OutputRequirementExec {
    input: Arc<dyn ExecutionPlan>,
    order_requirement: Option<OrderingRequirements>,
    dist_requirement: Distribution,
    cache: Arc<PlanProperties>,
    fetch: Option<usize>,
}

impl OutputRequirementExec {
    /// Wraps `input` with the requested ordering, distribution, and optional fetch limit.
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        requirements: Option<OrderingRequirements>,
        dist_requirement: Distribution,
        fetch: Option<usize>,
    ) -> Self {
        let cache = Self::compute_properties(&input, fetch);
        Self {
            input,
            order_requirement: requirements,
            dist_requirement,
            cache: Arc::new(cache),
            fetch,
        }
    }

    /// Returns the plan that must satisfy the output requirements.
    pub fn input(&self) -> Arc<dyn ExecutionPlan> {
        Arc::clone(&self.input)
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        fetch: Option<usize>,
    ) -> PlanProperties {
        let boundedness = if fetch.is_some() {
            Boundedness::Bounded
        } else {
            input.boundedness()
        };

        PlanProperties::new(
            input.equivalence_properties().clone(), // Equivalence Properties
            input.output_partitioning().clone(),    // Output Partitioning
            input.pipeline_behavior(),              // Pipeline Behavior
            boundedness,                            // Boundedness
        )
    }

    /// Returns the row limit recorded from the sort or merge, if any.
    pub fn fetch(&self) -> Option<usize> {
        self.fetch
    }
}

impl DisplayAs for OutputRequirementExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let order_cols = self
                    .order_requirement
                    .as_ref()
                    .map(|reqs| reqs.first())
                    .map(|lex| {
                        let pairs: Vec<String> = lex
                            .iter()
                            .map(|req| {
                                let direction = req
                                    .options
                                    .as_ref()
                                    .map(
                                        |opt| if opt.descending { "desc" } else { "asc" },
                                    )
                                    .unwrap_or("unspecified");
                                format!("({}, {direction})", req.expr)
                            })
                            .collect();
                        format!("[{}]", pairs.join(", "))
                    })
                    .unwrap_or_else(|| "[]".to_string());

                write!(
                    f,
                    "OutputRequirementExec: order_by={}, dist_by={}",
                    order_cols, self.dist_requirement
                )
            }
            DisplayFormatType::TreeRender => {
                write!(f, "")
            }
        }
    }
}

impl ExecutionPlan for OutputRequirementExec {
    fn name(&self) -> &'static str {
        "OutputRequirementExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(
        &self,
    ) -> datafusion_physical_plan::InputDistributionRequirements {
        datafusion_physical_plan::InputDistributionRequirements::new(vec![
            self.dist_requirement.clone(),
        ])
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.order_requirement.clone()]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            children.remove(0), // has a single child
            self.order_requirement.clone(),
            self.dist_requirement.clone(),
            self.fetch,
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

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unreachable!();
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

    #[expect(
        deprecated,
        reason = "HashPartitioned is accepted during the KeyPartitioned migration"
    )]
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // If the projection does not narrow the schema, we should not try to push it down:
        let proj_exprs = projection.expr();
        if proj_exprs.len() >= projection.input().schema().fields().len() {
            return Ok(None);
        }

        let mut requirements = self.required_input_ordering().swap_remove(0);
        if let Some(reqs) = requirements {
            let (lexes, soft) = reqs.into_alternatives();
            let mut updated_reqs = Vec::with_capacity(lexes.len());
            for lex in lexes.into_iter() {
                let Some(updated_lex) = update_ordering_requirement(lex, proj_exprs)?
                else {
                    return Ok(None);
                };
                updated_reqs.push(updated_lex);
            }
            requirements = OrderingRequirements::new_alternatives(updated_reqs, soft);
        }

        let input_distributions = self.input_distribution_requirements();
        let dist_req = match input_distributions.child_distribution(0) {
            Some(
                Distribution::HashPartitioned(exprs)
                | Distribution::KeyPartitioned(exprs),
            ) => {
                let mut updated_exprs = Vec::with_capacity(exprs.len());
                for expr in exprs {
                    let Some(new_expr) = update_expr(expr, projection.expr(), false)?
                    else {
                        return Ok(None);
                    };
                    updated_exprs.push(new_expr);
                }
                Distribution::KeyPartitioned(updated_exprs)
            }
            Some(dist) => dist.clone(),
            None => {
                return internal_err!(
                    "OutputRequirementExec missing input distribution requirement"
                );
            }
        };

        make_with_child(projection, &self.input()).map(|input| {
            let e = OutputRequirementExec::new(input, requirements, dist_req, self.fetch);
            Some(Arc::new(e) as _)
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr_common::physical_expr::PhysicalExpr>,
        ) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

impl PhysicalOptimizerRule for OutputRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match self.mode {
            RuleMode::Add => require_top_ordering(plan),
            RuleMode::Remove => plan
                .transform_up(|plan| {
                    if let Some(sort_req) = plan.downcast_ref::<OutputRequirementExec>() {
                        Ok(Transformed::yes(sort_req.input()))
                    } else {
                        Ok(Transformed::no(plan))
                    }
                })
                .data(),
        }
    }

    fn name(&self) -> &str {
        "OutputRequirements"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// This functions adds ancillary `OutputRequirementExec` to the physical plan, so that
/// global requirements are not lost during optimization.
///
/// Idempotent: re-running this rule (as adaptive execution in datafusion-ballista
/// AQE does after every completed stage, see datafusion-ballista#1359) does not
/// stack wrappers, whether the previously-added `OutputRequirementExec` sits at
/// the root (handled here) or below it (handled in `require_top_ordering_helper`).
fn require_top_ordering(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if plan.downcast_ref::<OutputRequirementExec>().is_some() {
        return Ok(plan);
    }
    let (new_plan, is_changed) = require_top_ordering_helper(plan)?;
    if is_changed {
        lift_ordering_requirement_to_root(new_plan)
    } else {
        // Add `OutputRequirementExec` to the top, with no specified ordering and distribution requirement.
        Ok(Arc::new(OutputRequirementExec::new(
            new_plan,
            // there is no ordering requirement
            None,
            Distribution::UnspecifiedDistribution,
            None,
        )) as _)
    }
}

/// Which child (if any) `require_top_ordering_helper` should descend into when
/// searching for the operator that establishes the global ordering.
fn output_requirement_child(plan: &dyn ExecutionPlan) -> Option<usize> {
    if plan.children().len() == 1 {
        Some(0)
    } else if plan.downcast_ref::<ScalarSubqueryExec>().is_some() {
        // `ScalarSubqueryExec` is multi-child but order-transparent on child 0
        // (the main input); its other children are subquery plans that don't
        // affect output ordering, so descend into child 0. Without this the
        // search stops here and loses the query's global ORDER BY.
        Some(0)
    } else {
        None
    }
}

/// Helper function that adds an ancillary `OutputRequirementExec` to the given plan.
/// First entry in the tuple is resulting plan, second entry indicates whether any
/// `OutputRequirementExec` is added to the plan.
fn require_top_ordering_helper(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, bool)> {
    // A previous run of this rule already captured the ordering requirement at
    // this node. Report it as already handled.
    if plan.downcast_ref::<OutputRequirementExec>().is_some() {
        return Ok((plan, true));
    }

    // Global ordering defines desired ordering in the final result.
    if let Some(sort_exec) = plan.downcast_ref::<SortExec>() {
        // In case of constant columns, output ordering of the `SortExec` would
        // be an empty set. Therefore; we check the sort expression field to
        // assign the requirements.
        let req_dist = sort_exec
            .input_distribution_requirements()
            .into_per_child()
            .swap_remove(0);
        let req_ordering = sort_exec.expr();
        let reqs = OrderingRequirements::from(req_ordering.clone());
        let fetch = sort_exec.fetch();

        Ok((
            Arc::new(OutputRequirementExec::new(
                plan,
                Some(reqs),
                req_dist,
                fetch,
            )) as _,
            true,
        ))
    } else if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>() {
        let reqs = OrderingRequirements::from(spm.expr().clone());
        let fetch = spm.fetch();
        Ok((
            Arc::new(OutputRequirementExec::new(
                plan,
                Some(reqs),
                Distribution::SinglePartition,
                fetch,
            )) as _,
            true,
        ))
    } else if let Some(idx) = output_requirement_child(plan.as_ref()) {
        // Keep searching for a `SortExec` / `SortPreservingMergeExec` as long as
        // ordering is maintained, and on-the-way operators do not themselves
        // require an ordering. When an operator requires an ordering, any
        // `SortExec` below can not be responsible for (i.e. the originator of)
        // the global ordering.
        if plan.maintains_input_order()[idx]
            && plan.required_input_ordering()[idx]
                .as_ref()
                .is_none_or(|o| matches!(o, OrderingRequirements::Soft(_)))
        {
            let mut children: Vec<Arc<dyn ExecutionPlan>> =
                plan.children().into_iter().map(Arc::clone).collect();
            let (new_child, is_changed) =
                require_top_ordering_helper(Arc::clone(&children[idx]))?;
            if is_changed {
                children[idx] = new_child;
                return Ok((replace_children_if_necessary(plan, children)?, true));
            }
        }
        Ok((plan, false))
    } else {
        // Stop searching, there is no global ordering desired for the query.
        Ok((plan, false))
    }
}

/// Moves the single-partition requirement of an `OutputRequirementExec` placed
/// below the root by [`require_top_ordering_helper`] to a new
/// `OutputRequirementExec` at the root, when its ordering can be expressed in
/// the root's schema.
///
/// Operators between the root and the sort keep their input order, but
/// `EnsureRequirements` may still repartition below them to parallelize their
/// work, which splits the global ordering across partitions. A requirement at
/// the root makes `EnsureRequirements` merge such partitions back in order.
/// When a sort key is not available at the root, the requirement stays at the
/// sort, and `EnsureRequirements` does not add round-robin repartitioning
/// between the two.
fn lift_ordering_requirement_to_root(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut path = vec![];
    let mut node = Arc::clone(&plan);
    let requirement = loop {
        if let Some(output_requirement) = node.downcast_ref::<OutputRequirementExec>() {
            break output_requirement;
        }
        let Some(idx) = output_requirement_child(node.as_ref()) else {
            return Ok(plan);
        };
        let child = Arc::clone(node.children()[idx]);
        path.push((node, idx));
        node = child;
    };
    if path.is_empty()
        || !matches!(requirement.dist_requirement, Distribution::SinglePartition)
    {
        return Ok(plan);
    }
    let Some(ordering) = requirement.order_requirement.clone() else {
        return Ok(plan);
    };
    // A merge above a repartition evaluates the sort expressions again.
    let (mut lexes, soft) = ordering.clone().into_alternatives();
    if lexes
        .iter()
        .flatten()
        .any(|sort_expr| is_volatile(&sort_expr.expr))
    {
        return Ok(plan);
    }

    // The sort keeps its requirement, but only the root now needs a single
    // partition, so `EnsureRequirements` may repartition in between.
    let mut below: Arc<dyn ExecutionPlan> = Arc::new(OutputRequirementExec::new(
        requirement.input(),
        Some(ordering),
        Distribution::UnspecifiedDistribution,
        requirement.fetch,
    ));
    for (parent, idx) in path.into_iter().rev() {
        let child = parent.children()[idx];
        lexes = if let Some(projection) = parent.downcast_ref::<ProjectionExec>() {
            let mut updated = Vec::with_capacity(lexes.len());
            for lex in lexes {
                let Some(lex) = update_ordering_requirement(lex, projection.expr())?
                else {
                    return Ok(plan);
                };
                updated.push(lex);
            }
            updated
        } else if same_columns(parent.schema().as_ref(), child.schema().as_ref()) {
            lexes
        } else {
            return Ok(plan);
        };
        let mut children: Vec<_> = parent.children().into_iter().cloned().collect();
        children[idx] = below;
        below = replace_children_if_necessary(parent, children)?;
    }
    let Some(ordering) = OrderingRequirements::new_alternatives(lexes, soft) else {
        return Ok(plan);
    };
    Ok(Arc::new(OutputRequirementExec::new(
        below,
        Some(ordering),
        Distribution::SinglePartition,
        None,
    )))
}

fn same_columns(left: &Schema, right: &Schema) -> bool {
    left.fields().len() == right.fields().len()
        && left
            .fields()
            .iter()
            .zip(right.fields())
            .all(|(l, r)| l.name() == r.name() && l.data_type() == r.data_type())
}

// See tests in datafusion/core/tests/physical_optimizer
