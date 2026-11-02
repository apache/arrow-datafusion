// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Planner for [`LogicalPlan`] to [`ExecutionPlan`]

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::datasource::file_format::file_type_to_format;
use crate::datasource::listing::ListingTableUrl;
use crate::datasource::physical_plan::{FileOutputMode, FileSinkConfig};
use crate::datasource::{DefaultTableSource, source_as_provider};
use crate::error::{DataFusionError, Result};
use crate::execution::context::ExecutionProps;
use crate::execution::session_state::SessionState;
use crate::logical_expr::utils::generate_sort_key;
use crate::logical_expr::{
    Aggregate, EmptyRelation, Join, Projection, Sort, TableScan, Unnest, Values, Window,
};
use crate::logical_expr::{Expr, LogicalPlan, PlanType, Repartition};
use crate::physical_expr::{
    create_physical_expr, create_physical_exprs, create_physical_partitioning,
};
use crate::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use crate::physical_plan::analyze::AnalyzeExec;
use crate::physical_plan::explain::ExplainExec;
use crate::physical_plan::filter::FilterExecBuilder;
use crate::physical_plan::joins::utils as join_utils;
use crate::physical_plan::joins::{
    AsOfJoinExec, AsOfMatchExpr, CrossJoinExec, HashJoinExecBuilder, NestedLoopJoinExec,
    PartitionMode, SortMergeJoinExec,
};
use crate::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use crate::physical_plan::materialized_cte::{
    MaterializedCteBuffer, MaterializedCteExec, MaterializedCteScanExec,
};
use crate::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use crate::physical_plan::repartition::RepartitionExec;
use crate::physical_plan::sorts::sort::SortExec;
use crate::physical_plan::union::UnionExec;
use crate::physical_plan::unnest::UnnestExec;
use crate::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use crate::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, InputOrderMode, PhysicalExpr, WindowExpr,
    displayable, windows,
};
use crate::schema_equivalence::schema_satisfied_by;

use arrow::array::{ArrayRef, RecordBatch, UInt64Array};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Schema};
use arrow_schema::Field;
use datafusion_catalog::ScanArgs;
use datafusion_catalog::information_schema::InformationSchemaProvider;
use datafusion_common::Column;
use datafusion_common::HashMap as DFHashMap;
use datafusion_common::config::ConfigOptions;
use datafusion_common::display::ToStringifiedPlan;
use datafusion_common::format::ExplainAnalyzeCategories;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, DFSchemaRef, ScalarValue, Statistics, exec_err, internal_datafusion_err,
    internal_err, not_impl_err, plan_err,
};
use datafusion_common::{
    NullEquality, TableReference, assert_eq_or_internal_err, assert_or_internal_err,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_expr::dml::{CopyTo, InsertOp};
use datafusion_expr::expr::{
    Alias, GroupingSet, NullTreatment, WindowFunction, WindowFunctionParams,
    physical_name,
};
use datafusion_expr::expr_rewriter::unnormalize_cols;
use datafusion_expr::logical_plan::Subquery;
use datafusion_expr::logical_plan::builder::wrap_projection_for_join_if_necessary;
use datafusion_expr::physical_planning_context::{
    PhysicalPlanningContext, ScalarSubqueryResults, SubqueryIndex,
};
use datafusion_expr::utils::{expr_to_columns, split_conjunction};
use datafusion_expr::{
    Analyze, BinaryExpr, DmlStatement, Explain, ExplainFormat, Extension, FetchType,
    Filter, JoinType, MaterializedCtePlan, Operator, RecursiveQuery, Show, ShowKind,
    SkipType, StringifiedPlan, WindowFrame, WindowFrameBound, WriteOp,
    renumber_materialized_ctes,
};
use datafusion_physical_expr::aggregate::{
    AggregateFunctionExpr, LoweredAggregate, LoweredAggregateBuilder,
};
use datafusion_physical_expr::expressions::Literal;
use datafusion_physical_expr::{
    LexOrdering, PhysicalSortExpr, create_physical_sort_exprs,
};
use datafusion_physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion_physical_optimizer::sanity_checker::{
    check_plan_tree_sanity, input_requirements_hold,
};
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::execution_plan::InvariantLevel;
use datafusion_physical_plan::joins::PiecewiseMergeJoinExec;
use datafusion_physical_plan::operator_statistics::StatisticsRegistry;
use datafusion_physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion_physical_plan::recursive_query::RecursiveQueryExec;
use datafusion_physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion_physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion_physical_plan::unnest::ListUnnest;
use datafusion_session::{PhysicalOptimizerContext, PhysicalOptimizerRule, Session};

use async_trait::async_trait;
use datafusion_physical_plan::async_func::{AsyncFuncExec, AsyncMapper};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use indexmap::IndexSet;
use itertools::{Itertools, multiunzip};
use log::debug;
use tokio::sync::Mutex;

// Re-export from this module for backwards compatibility.
pub use datafusion_session::{ExtensionPlanner, PhysicalPlanner};

/// Called with the plan after each physical optimizer rule.
type OptimizerObserver<'a> =
    dyn FnMut(&Arc<dyn ExecutionPlan>, &dyn PhysicalOptimizerRule) + 'a;

struct SessionOptimizerContext<'a> {
    session: &'a dyn Session,
    statistics_context: StatisticsContext,
}

impl<'a> SessionOptimizerContext<'a> {
    fn new(session: &'a dyn Session) -> Self {
        let statistics_context = match session.statistics_registry() {
            Some(registry) => StatisticsContext::new_with_registry(registry.clone()),
            None => StatisticsContext::new(),
        };
        Self {
            session,
            statistics_context,
        }
    }
}

impl PhysicalOptimizerContext for SessionOptimizerContext<'_> {
    fn config_options(&self) -> &ConfigOptions {
        self.session.config_options()
    }

    fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
        self.session.statistics_registry()
    }

    fn statistics_context(&self) -> Option<&StatisticsContext> {
        Some(&self.statistics_context)
    }
}

/// Default single node physical query planner that converts a
/// `LogicalPlan` to an `ExecutionPlan` suitable for execution.
///
/// This planner first flattens the `LogicalPlan` tree with a depth-first
/// traversal. It then builds the physical plan from the leaves to the root.
/// Up to [`planning_concurrency`] tasks execute concurrently.
///
/// [`planning_concurrency`]: crate::config::ExecutionOptions::planning_concurrency
#[derive(Default)]
pub struct DefaultPhysicalPlanner {
    extension_planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>>,
}

#[async_trait]
impl PhysicalPlanner for DefaultPhysicalPlanner {
    /// Create a physical plan from a logical plan
    // Hand-written `#[async_trait]` expansion to reduce compile time. See
    // <https://github.com/apache/datafusion/issues/13814#issuecomment-5292709677>
    fn create_physical_plan<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        logical_plan: &'life1 LogicalPlan,
        session_state: &'life2 dyn Session,
    ) -> BoxFuture<'async_trait, Result<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.create_physical_plan_boxed(logical_plan, session_state)
    }

    /// Create a physical expression from a logical expression
    /// suitable for evaluation
    ///
    /// `e`: the expression to convert
    ///
    /// `input_dfschema`: the logical plan schema for evaluating `e`
    fn create_physical_expr(
        &self,
        expr: &Expr,
        input_dfschema: &DFSchema,
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        create_physical_expr(
            expr,
            input_dfschema,
            session_state.execution_props(),
            planning_ctx,
        )
    }
}

impl DefaultPhysicalPlanner {
    fn create_physical_plan_boxed<'a>(
        &'a self,
        logical_plan: &'a LogicalPlan,
        session_state: &'a dyn Session,
    ) -> BoxFuture<'a, Result<Arc<dyn ExecutionPlan>>> {
        Box::pin(self.create_physical_plan_inner(logical_plan, session_state))
    }

    async fn create_physical_plan_inner(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(plan) = self
            .handle_explain_or_analyze(logical_plan, session_state)
            .await?
        {
            return Ok(plan);
        }
        // The ids must be new for each planning run. See
        // `renumber_materialized_ctes`.
        let renumbered = renumber_materialized_ctes(logical_plan)?;
        let logical_plan = renumbered.as_ref().unwrap_or(logical_plan);
        let plan = self
            .create_initial_plan(logical_plan, session_state)
            .await?;
        self.optimize_physical_plan_with_observer(plan, session_state, None)
    }
}

/// Points every [`MaterializedCteScanExec`] at the buffer of the
/// [`MaterializedCteExec`] with the same id.
///
/// [`renumber_materialized_ctes`] makes the ids unique before the physical
/// plan is created.
///
/// A scan that is already bound comes from a separate planning run, such as
/// the `scan` of a [`ViewTable`], and is bound again. That run can have given
/// it the ordering and the partitioning of a body that is optimized again
/// now, and the new scan does not have them.
/// [`register_materialized_ctes`] sets the partition counts of the scans of
/// the final plan in the buffer.
///
/// Scans are planned before the node that owns their CTE, and a scan inside a
/// scalar subquery is planned in a separate subtree, so the binding is done
/// on the whole initial plan.
///
/// [`ViewTable`]: crate::datasource::ViewTable
fn bind_materialized_cte_scans(
    plan: Arc<dyn ExecutionPlan>,
    ctes: &HashMap<u64, Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(cte) = ctes.get(&scan.id()) else {
            if scan.is_bound() {
                return Ok(Transformed::no(node));
            }
            return internal_err!("MaterializedCteScanExec {} has no CTE", scan.id());
        };
        let cte = as_materialized_cte(cte)?;
        // The scan reads the batches of the body by position.
        scan.check_body_schema(&cte.body().schema())?;
        let scan = scan.bind(Arc::clone(cte.buffer()));
        Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>))
    })
    .map(|t| t.data)
}

/// The [`MaterializedCteExec`] nodes of `plan`, by id.
fn materialized_ctes(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<HashMap<u64, Arc<dyn ExecutionPlan>>> {
    let mut ctes = HashMap::new();
    plan.apply(|node| {
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>()
            && ctes.insert(cte.buffer().id(), Arc::clone(node)).is_some()
        {
            return internal_err!(
                "Two MaterializedCteExec nodes have the id {}",
                cte.buffer().id()
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(ctes)
}

fn as_materialized_cte(plan: &Arc<dyn ExecutionPlan>) -> Result<&MaterializedCteExec> {
    match plan.downcast_ref::<MaterializedCteExec>() {
        Some(cte) => Ok(cte),
        None => internal_err!("Expected a MaterializedCteExec"),
    }
}

/// The ids of `ctes`, in an order in which each CTE comes after the CTEs
/// that its body reads or defines.
fn materialized_cte_order(
    ctes: &HashMap<u64, Arc<dyn ExecutionPlan>>,
) -> Result<Vec<u64>> {
    fn visit(
        id: u64,
        ctes: &HashMap<u64, Arc<dyn ExecutionPlan>>,
        visiting: &mut HashSet<u64>,
        order: &mut Vec<u64>,
    ) -> Result<()> {
        if order.contains(&id) {
            return Ok(());
        }
        if !visiting.insert(id) {
            return internal_err!("The body of MaterializedCteExec {id} reads itself");
        }
        let mut reads = vec![];
        as_materialized_cte(&ctes[&id])?.body().apply(|node| {
            if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>()
                && ctes.contains_key(&scan.id())
            {
                reads.push(scan.id());
            }
            if let Some(cte) = node.downcast_ref::<MaterializedCteExec>() {
                reads.push(cte.buffer().id());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        for read in reads {
            visit(read, ctes, visiting, order)?;
        }
        order.push(id);
        Ok(())
    }

    let mut ids: Vec<u64> = ctes.keys().copied().collect();
    ids.sort_unstable();
    let mut visiting = HashSet::new();
    let mut order = vec![];
    for id in ids {
        visit(id, ctes, &mut visiting, &mut order)?;
    }
    Ok(order)
}

/// A CTE body after the optimizers ran on it.
struct OptimizedCteBody {
    plan: Arc<dyn ExecutionPlan>,
    /// The statistics of all partitions.
    statistics: Arc<Statistics>,
    /// The statistics of each partition.
    partition_statistics: Vec<Arc<Statistics>>,
}

/// Prepare `plan` for the optimizers, after the bodies in `bodies` are
/// optimized:
///
/// - Each scan whose CTE is in `bodies` gets the statistics, the partition
///   count, the output ordering and the hash partitioning of that body.
/// - Each [`MaterializedCteExec`] whose body is in `bodies` becomes a
///   [`FrozenMaterializedCteExec`], so that the optimizers do not see or
///   change the body again.
fn freeze_materialized_ctes(
    plan: Arc<dyn ExecutionPlan>,
    bodies: &HashMap<u64, OptimizedCteBody>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>()
            && let Some(body) = bodies.get(&scan.id())
        {
            let scan = scan.with_body_statistics(
                Arc::clone(&body.statistics),
                body.partition_statistics.clone(),
            );
            let scan = scan
                .with_body_properties(body.plan.as_ref())
                .unwrap_or(scan);
            return Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>));
        }
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>()
            && let Some(body) = bodies.get(&cte.buffer().id())
        {
            let continuation = Arc::clone(node.children()[1]);
            let frozen = FrozenMaterializedCteExec::new(
                Arc::clone(&body.plan),
                continuation,
                Arc::clone(cte.buffer()),
            );
            return Ok(Transformed::yes(Arc::new(frozen) as Arc<dyn ExecutionPlan>));
        }
        Ok(Transformed::no(node))
    })
    .map(|t| t.data)
}

/// Turn each [`FrozenMaterializedCteExec`] of `plan` back into a
/// [`MaterializedCteExec`].
fn thaw_materialized_ctes(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(frozen) = node.downcast_ref::<FrozenMaterializedCteExec>() else {
            return Ok(Transformed::no(node));
        };
        let cte = MaterializedCteExec::new(
            Arc::clone(&frozen.body),
            Arc::clone(&frozen.continuation),
            Arc::clone(&frozen.buffer),
        );
        Ok(Transformed::yes(Arc::new(cte) as Arc<dyn ExecutionPlan>))
    })
    .map(|t| t.data)
}

mod frozen_cte {
    use std::fmt;
    use std::sync::Arc;

    use datafusion_common::config::ConfigOptions;
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_common::{Result, Statistics, internal_err};
    use datafusion_execution::{SendableRecordBatchStream, TaskContext};
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_plan::execution_plan::{CardinalityEffect, PlanProperties};
    use datafusion_physical_plan::filter_pushdown::{
        ChildFilterDescription, ChildPushdownResult, FilterDescription,
        FilterPushdownPhase, FilterPushdownPropagation,
    };
    use datafusion_physical_plan::materialized_cte::MaterializedCteBuffer;
    use datafusion_physical_plan::statistics::StatisticsArgs;
    use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};

    #[cfg(doc)]
    use datafusion_physical_plan::materialized_cte::MaterializedCteExec;

    /// A [`MaterializedCteExec`] whose body is already optimized, while the
    /// optimizers run on the rest of the plan.
    ///
    /// The body is not a child, so the optimizers cannot change it, and the
    /// properties that the scans copied from it stay true. For the continuation,
    /// this node acts like a [`MaterializedCteExec`].
    #[derive(Debug)]
    pub(super) struct FrozenMaterializedCteExec {
        pub(super) body: Arc<dyn ExecutionPlan>,
        pub(super) continuation: Arc<dyn ExecutionPlan>,
        pub(super) buffer: Arc<MaterializedCteBuffer>,
    }

    impl FrozenMaterializedCteExec {
        pub(super) fn new(
            body: Arc<dyn ExecutionPlan>,
            continuation: Arc<dyn ExecutionPlan>,
            buffer: Arc<MaterializedCteBuffer>,
        ) -> Self {
            Self {
                body,
                continuation,
                buffer,
            }
        }
    }

    impl DisplayAs for FrozenMaterializedCteExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            match t {
                DisplayFormatType::Default | DisplayFormatType::Verbose => {
                    write!(f, "FrozenMaterializedCteExec: name={}", self.buffer.name())
                }
                DisplayFormatType::TreeRender => write!(f, "name={}", self.buffer.name()),
            }
        }
    }

    impl ExecutionPlan for FrozenMaterializedCteExec {
        fn name(&self) -> &'static str {
            "FrozenMaterializedCteExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.continuation.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.continuation]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if children.len() != 1 {
                return internal_err!("FrozenMaterializedCteExec takes 1 child");
            }
            Ok(Arc::new(Self::new(
                Arc::clone(&self.body),
                children.pop().unwrap(),
                Arc::clone(&self.buffer),
            )))
        }

        fn maintains_input_order(&self) -> Vec<bool> {
            vec![true]
        }

        fn benefits_from_input_partitioning(&self) -> Vec<bool> {
            vec![false]
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            internal_err!("FrozenMaterializedCteExec is only used during planning")
        }

        fn statistics_from_inputs(
            &self,
            input_stats: &[Arc<Statistics>],
            _args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            Ok(Arc::clone(&input_stats[0]))
        }

        fn cardinality_effect(&self) -> CardinalityEffect {
            CardinalityEffect::Equal
        }

        fn gather_filters_for_pushdown(
            &self,
            _phase: FilterPushdownPhase,
            parent_filters: Vec<Arc<dyn PhysicalExpr>>,
            _config: &ConfigOptions,
        ) -> Result<FilterDescription> {
            Ok(
                FilterDescription::new().with_child(ChildFilterDescription::from_child(
                    &parent_filters,
                    &self.continuation,
                )?),
            )
        }

        fn handle_child_pushdown_result(
            &self,
            _phase: FilterPushdownPhase,
            child_pushdown_result: ChildPushdownResult,
            _config: &ConfigOptions,
        ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
            Ok(FilterPushdownPropagation::if_any(child_pushdown_result))
        }
    }

    /// How a [`FrozenMaterializedCteExec`] is shown to the observer of the
    /// optimizers, for example in `EXPLAIN VERBOSE`.
    ///
    /// The body is a child here, so the plan display shows it. The
    /// optimizers never see this node.
    #[derive(Debug)]
    pub(super) struct ShownFrozenMaterializedCteExec {
        body: Arc<dyn ExecutionPlan>,
        continuation: Arc<dyn ExecutionPlan>,
        buffer: Arc<MaterializedCteBuffer>,
    }

    impl ShownFrozenMaterializedCteExec {
        pub(super) fn new(frozen: &FrozenMaterializedCteExec) -> Self {
            Self {
                body: Arc::clone(&frozen.body),
                continuation: Arc::clone(&frozen.continuation),
                buffer: Arc::clone(&frozen.buffer),
            }
        }
    }

    impl DisplayAs for ShownFrozenMaterializedCteExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            let frozen = FrozenMaterializedCteExec::new(
                Arc::clone(&self.body),
                Arc::clone(&self.continuation),
                Arc::clone(&self.buffer),
            );
            frozen.fmt_as(t, f)
        }
    }

    impl ExecutionPlan for ShownFrozenMaterializedCteExec {
        fn name(&self) -> &'static str {
            "FrozenMaterializedCteExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.continuation.properties()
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

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if children.len() != 2 {
                return internal_err!("ShownFrozenMaterializedCteExec takes 2 children");
            }
            let continuation = children.pop().unwrap();
            let body = children.pop().unwrap();
            Ok(Arc::new(Self {
                body,
                continuation,
                buffer: Arc::clone(&self.buffer),
            }))
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            internal_err!("ShownFrozenMaterializedCteExec is only used for display")
        }

        /// The output is the output of the continuation, as for
        /// [`FrozenMaterializedCteExec`].
        fn statistics_from_inputs(
            &self,
            input_stats: &[Arc<Statistics>],
            _args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            Ok(Arc::clone(&input_stats[1]))
        }
    }
}

use frozen_cte::{FrozenMaterializedCteExec, ShownFrozenMaterializedCteExec};

/// Make a copy of `plan` to show to the observer of the optimizers, in which
/// each [`FrozenMaterializedCteExec`] shows its body as a child.
fn show_frozen_materialized_ctes(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Arc::clone(plan)
        .transform_up(|node| {
            let Some(frozen) = node.downcast_ref::<FrozenMaterializedCteExec>() else {
                return Ok(Transformed::no(node));
            };
            let shown = ShownFrozenMaterializedCteExec::new(frozen);
            Ok(Transformed::yes(Arc::new(shown) as Arc<dyn ExecutionPlan>))
        })
        .map(|t| t.data)
}

/// Make each [`MaterializedCteExec`] of the final `plan` the owner of its
/// buffer. The planner makes more than one plan with the same buffers.
fn register_materialized_ctes(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    let mut scan_partitions: HashMap<u64, Vec<usize>> = HashMap::new();
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() {
            scan_partitions
                .entry(scan.id())
                .or_default()
                .push(node.output_partitioning().partition_count());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    for (id, cte) in materialized_ctes(plan)? {
        as_materialized_cte(&cte)?
            .register(scan_partitions.remove(&id).unwrap_or_default());
    }
    Ok(())
}

#[derive(Debug)]
struct ExecutionPlanChild {
    /// Index needed to order children of parent to ensure consistency with original
    /// `LogicalPlan`
    index: usize,
    plan: Arc<dyn ExecutionPlan>,
}

#[derive(Debug)]
enum NodeState {
    ZeroOrOneChild,
    /// Nodes with multiple children will have multiple tasks accessing it,
    /// and each task will append their contribution until the last task takes
    /// all the children to build the parent node.
    TwoOrMoreChildren(Mutex<Vec<ExecutionPlanChild>>),
}

/// To avoid needing to pass single child wrapped in a Vec for nodes
/// with only one child.
enum ChildrenContainer {
    None,
    One(Arc<dyn ExecutionPlan>),
    Multiple(Vec<Arc<dyn ExecutionPlan>>),
}

impl ChildrenContainer {
    fn one(self) -> Result<Arc<dyn ExecutionPlan>> {
        match self {
            Self::One(p) => Ok(p),
            _ => internal_err!("More than one child in ChildrenContainer"),
        }
    }

    fn two(self) -> Result<[Arc<dyn ExecutionPlan>; 2]> {
        match self {
            Self::Multiple(v) if v.len() == 2 => Ok(v.try_into().unwrap()),
            _ => internal_err!("ChildrenContainer doesn't contain exactly 2 children"),
        }
    }

    fn vec(self) -> Vec<Arc<dyn ExecutionPlan>> {
        match self {
            Self::None => vec![],
            Self::One(p) => vec![p],
            Self::Multiple(v) => v,
        }
    }
}

#[derive(Debug)]
struct LogicalNode<'a> {
    node: &'a LogicalPlan,
    // None if root
    parent_index: Option<usize>,
    state: NodeState,
}

impl DefaultPhysicalPlanner {
    /// Create a physical planner that uses `extension_planners` to
    /// plan user-defined logical nodes [`LogicalPlan::Extension`]
    /// or user-defined table sources in [`LogicalPlan::TableScan`].
    /// The planner uses the first [`ExtensionPlanner`] to return a non-`None`
    /// plan.
    pub fn with_extension_planners(
        extension_planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>>,
    ) -> Self {
        Self { extension_planners }
    }

    fn ensure_schema_matches(
        &self,
        logical_schema: &DFSchemaRef,
        physical_plan: &Arc<dyn ExecutionPlan>,
        context_factory: impl FnOnce() -> String,
    ) -> Result<()> {
        if !logical_schema.matches_arrow_schema(&physical_plan.schema()) {
            return plan_err!(
                "{} created an ExecutionPlan with mismatched schema. \
                    LogicalPlan schema: {:?}, ExecutionPlan schema: {:?}",
                context_factory(),
                logical_schema,
                physical_plan.schema()
            );
        }
        Ok(())
    }

    /// Collect uncorrelated scalar subqueries. We don't descend into nested
    /// subqueries here: each call to `create_initial_plan` handles subqueries
    /// at its level and then recurses in order to handle nested subqueries.
    #[allow(clippy::allow_attributes, clippy::mutable_key_type)] // Subquery contains Arc with interior mutability but is intentionally used as hash key
    fn collect_scalar_subqueries(plan: &LogicalPlan) -> Vec<Subquery> {
        let mut subqueries = IndexSet::new();
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|e| {
                    if let Expr::ScalarSubquery(sq) = e
                        && sq.outer_ref_columns.is_empty()
                    {
                        subqueries.insert(sq.clone());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .expect("infallible");
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("infallible");
        subqueries.into_iter().collect()
    }

    /// Create a physical plan from a logical plan.
    ///
    /// Uncorrelated scalar subqueries in the plan's own expressions are
    /// collected, planned as separate physical plans, and each assigned an
    /// index in a shared [`ScalarSubqueryResults`] container that will hold its
    /// result at execution time. The index map and shared results container are
    /// stored in a [`PhysicalPlanningContext`] and passed explicitly to
    /// [`create_physical_expr`] so it can convert `Expr::ScalarSubquery` into
    /// [`ScalarSubqueryExpr`] nodes that read from that container.
    ///
    /// The resulting physical plan is wrapped in a [`ScalarSubqueryExec`] node
    /// that executes those subquery plans before any data flows through the
    /// main plan. If a subquery itself contains nested uncorrelated subqueries,
    /// the recursive call produces its own [`ScalarSubqueryExec`] inside the
    /// subquery plan — each level manages only its own subqueries.
    ///
    /// Returns a [`BoxFuture`] rather than using `async fn` because of
    /// this recursion.
    ///
    /// [`ScalarSubqueryExpr`]: datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr
    /// [`BoxFuture`]: futures::future::BoxFuture
    fn create_initial_plan<'a>(
        &'a self,
        logical_plan: &'a LogicalPlan,
        session_state: &'a dyn Session,
    ) -> BoxFuture<'a, Result<Arc<dyn ExecutionPlan>>> {
        Box::pin(async move {
            // When `enable_physical_uncorrelated_scalar_subquery` is disabled, the
            // `ScalarSubqueryToJoin` optimizer rule rewrites all uncorrelated
            // scalar subqueries to joins, so none should reach this point.
            // Skip collection in that case to avoid creating a no-op
            // `ScalarSubqueryExec` wrapper.
            let all_subqueries = if session_state
                .config_options()
                .optimizer
                .enable_physical_uncorrelated_scalar_subquery
            {
                Self::collect_scalar_subqueries(logical_plan)
            } else {
                Vec::new()
            };
            let (links, index_map) = self
                .plan_scalar_subqueries(all_subqueries, session_state)
                .await?;

            if links.is_empty() {
                return self
                    .create_initial_plan_inner(
                        logical_plan,
                        session_state,
                        &PhysicalPlanningContext::default(),
                    )
                    .await;
            }

            // Build a `PhysicalPlanningContext` that carries the index map and
            // shared results container into calls that create physical expressions.
            // The context is threaded explicitly through physical planning rather
            // than being stashed in `ExecutionProps`, so the planner does not need
            // a mutable `SessionState` and each recursively planned subtree receives
            // the correct context.
            let results = ScalarSubqueryResults::new(links.len());
            let planning_ctx = PhysicalPlanningContext::new(index_map, results.clone());

            let plan = self
                .create_initial_plan_inner(logical_plan, session_state, &planning_ctx)
                .await?;
            Ok(Arc::new(ScalarSubqueryExec::new(plan, links, results)))
        })
    }

    /// Inner physical planning that converts a logical plan tree into an
    /// execution plan tree without collecting scalar subqueries.
    async fn create_initial_plan_inner(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // DFS the tree to flatten it into a Vec.
        // This will allow us to build the Physical Plan from the leaves up
        // to avoid recursion, and also to make it easier to build a valid
        // Physical Plan from the start and not rely on some intermediate
        // representation (since parents need to know their children at
        // construction time).
        let mut flat_tree = vec![];
        let mut dfs_visit_stack = vec![(None, logical_plan)];
        // Use this to be able to find the leaves to start construction bottom
        // up concurrently.
        let mut flat_tree_leaf_indices = vec![];
        while let Some((parent_index, node)) = dfs_visit_stack.pop() {
            let current_index = flat_tree.len();
            // Because of how we extend the visit stack here, we visit the children
            // in reverse order of how they appear, so later we need to reverse
            // the order of children when building the nodes.
            dfs_visit_stack
                .extend(node.inputs().iter().map(|&n| (Some(current_index), n)));
            let state = match node.inputs().len() {
                0 => {
                    flat_tree_leaf_indices.push(current_index);
                    NodeState::ZeroOrOneChild
                }
                1 => NodeState::ZeroOrOneChild,
                _ => {
                    let ready_children = Vec::with_capacity(node.inputs().len());
                    let ready_children = Mutex::new(ready_children);
                    NodeState::TwoOrMoreChildren(ready_children)
                }
            };
            let node = LogicalNode {
                node,
                parent_index,
                state,
            };
            flat_tree.push(node);
        }
        let flat_tree = Arc::new(flat_tree);

        let planning_concurrency = session_state
            .config_options()
            .execution
            .planning_concurrency;
        // Can never spawn more tasks than leaves in the tree, as these tasks must
        // all converge down to the root node, which can only be processed by a
        // single task.
        let max_concurrency = planning_concurrency.min(flat_tree_leaf_indices.len());

        // Spawning tasks which will traverse leaf up to the root.
        let tasks = flat_tree_leaf_indices.into_iter().map(|index| {
            self.task_helper(index, Arc::clone(&flat_tree), session_state, planning_ctx)
        });
        let mut outputs = futures::stream::iter(tasks)
            .buffer_unordered(max_concurrency)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        // Ideally this never happens if we have a valid LogicalPlan tree
        assert_eq_or_internal_err!(
            outputs.len(),
            1,
            "Failed to convert LogicalPlan to ExecutionPlan: More than one root detected"
        );
        let plan = outputs.pop().unwrap();
        Ok(plan)
    }

    /// These tasks start at a leaf and traverse up the tree towards the root, building
    /// an ExecutionPlan as they go. When they reach a node with two or more children,
    /// they append their current result (a child of the parent node) to the children
    /// vector, and if this is sufficient to create the parent then continues traversing
    /// the tree to create nodes. Otherwise, the task terminates.
    async fn task_helper<'a>(
        &'a self,
        leaf_starter_index: usize,
        flat_tree: Arc<Vec<LogicalNode<'a>>>,
        session_state: &'a dyn Session,
        planning_ctx: &'a PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // We always start with a leaf, so can ignore status and pass empty children
        let mut node = flat_tree.get(leaf_starter_index).ok_or_else(|| {
            internal_datafusion_err!(
                "Invalid index whilst creating initial physical plan"
            )
        })?;
        let mut plan = self
            .map_logical_node_to_physical(
                node.node,
                session_state,
                planning_ctx,
                ChildrenContainer::None,
            )
            .await?;
        let mut current_index = leaf_starter_index;
        // parent_index is None only for root
        while let Some(parent_index) = node.parent_index {
            node = flat_tree.get(parent_index).ok_or_else(|| {
                internal_datafusion_err!(
                    "Invalid index whilst creating initial physical plan"
                )
            })?;
            match &node.state {
                NodeState::ZeroOrOneChild => {
                    plan = self
                        .map_logical_node_to_physical(
                            node.node,
                            session_state,
                            planning_ctx,
                            ChildrenContainer::One(plan),
                        )
                        .await?;
                }
                // See if we have all children to build the node.
                NodeState::TwoOrMoreChildren(children) => {
                    let mut children: Vec<ExecutionPlanChild> = {
                        let mut guard = children.lock().await;
                        // Add our contribution to this parent node.
                        // Vec is pre-allocated so no allocation should occur here.
                        guard.push(ExecutionPlanChild {
                            index: current_index,
                            plan,
                        });
                        if guard.len() < node.node.inputs().len() {
                            // This node is not ready yet, still pending more children.
                            // This task is finished forever.
                            return Ok(None);
                        }

                        // With this task's contribution we have enough children.
                        // This task is the only one building this node now, and thus
                        // no other task will need the Mutex for this node, so take
                        // all children.
                        std::mem::take(guard.as_mut())
                    };

                    // Indices refer to position in flat tree Vec, which means they are
                    // guaranteed to be unique, hence unstable sort used.
                    //
                    // We reverse sort because of how we visited the node in the initial
                    // DFS traversal (see above).
                    children.sort_unstable_by_key(|epc| std::cmp::Reverse(epc.index));
                    let children = children.into_iter().map(|epc| epc.plan).collect();
                    let children = ChildrenContainer::Multiple(children);
                    plan = self
                        .map_logical_node_to_physical(
                            node.node,
                            session_state,
                            planning_ctx,
                            children,
                        )
                        .await?;
                }
            }
            current_index = parent_index;
        }
        // Only one task should ever reach this point for a valid LogicalPlan tree.
        Ok(Some(plan))
    }

    /// Given a single LogicalPlan node, map it to its physical ExecutionPlan counterpart.
    async fn map_logical_node_to_physical(
        &self,
        node: &LogicalPlan,
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
        children: ChildrenContainer,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let execution_props = session.execution_props();
        let exec_node: Arc<dyn ExecutionPlan> = match node {
            // Leaves (no children)
            LogicalPlan::TableScan(scan) => {
                let TableScan {
                    source,
                    projection,
                    filters,
                    fetch,
                    skip: offset,
                    projected_schema,
                    statistics_requests,
                    ..
                } = scan;

                if let Ok(source) = source_as_provider(source) {
                    // Remove all qualifiers from the scan as the provider
                    // doesn't know (nor should care) how the relation was
                    // referred to in the query
                    let filters = unnormalize_cols(filters.iter().cloned());
                    let filters_vec = filters.into_iter().collect::<Vec<_>>();
                    let stats_requests =
                        statistics_requests.iter().cloned().collect::<Vec<_>>();
                    let opts = ScanArgs::default()
                        .with_projection(projection.as_deref())
                        .with_filters(Some(&filters_vec))
                        .with_limit(*fetch)
                        .with_skip(*offset)
                        .with_statistics_requests(&stats_requests);
                    let res = source.scan_with_args(session, opts).await?;
                    Arc::clone(res.plan())
                } else {
                    let mut maybe_plan = None;
                    for planner in &self.extension_planners {
                        if maybe_plan.is_some() {
                            break;
                        }

                        maybe_plan = planner
                            .plan_table_scan(self, scan, session, planning_ctx)
                            .await?;
                    }

                    let Some(plan) = maybe_plan else {
                        return plan_err!(
                            "No installed planner was able to plan TableScan for custom TableSource: {:?}",
                            scan.table_name
                        );
                    };

                    self.ensure_schema_matches(projected_schema, &plan, || {
                        format!("Extension planner for table scan {}", scan.table_name)
                    })?;

                    plan
                }
            }
            LogicalPlan::Values(Values { values, schema }) => {
                let exprs = values
                    .iter()
                    .map(|row| {
                        row.iter()
                            .map(|expr| {
                                create_physical_expr(
                                    expr,
                                    schema,
                                    execution_props,
                                    planning_ctx,
                                )
                            })
                            .collect::<Result<Vec<Arc<dyn PhysicalExpr>>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                MemorySourceConfig::try_new_as_values(Arc::clone(schema.inner()), exprs)?
                    as _
            }
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema,
            }) => Arc::new(EmptyExec::new(Arc::clone(schema.inner()))),
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: true,
                schema,
            }) => Arc::new(PlaceholderRowExec::new(Arc::clone(schema.inner()))),
            LogicalPlan::Show(Show {
                kind: ShowKind::Tables,
                ..
            }) => create_information_schema_provider(session).show_tables()?,
            LogicalPlan::Show(Show {
                kind: ShowKind::Describe { schema },
                ..
            }) => create_information_schema_provider(session).describe_schema(schema)?,
            LogicalPlan::Show(Show {
                kind: ShowKind::Columns { table_ref, detail },
                ..
            }) => {
                let catalog_options = &session.config_options().catalog;
                let resolved = table_ref.clone().resolve(
                    &catalog_options.default_catalog,
                    &catalog_options.default_schema,
                );
                create_information_schema_provider(session)
                    .show_columns(&resolved, *detail)
                    .await?
            }
            LogicalPlan::Show(Show {
                kind: ShowKind::CreateTable { table_ref },
                ..
            }) => {
                let catalog_options = &session.config_options().catalog;
                let resolved = table_ref.clone().resolve(
                    &catalog_options.default_catalog,
                    &catalog_options.default_schema,
                );

                create_information_schema_provider(session)
                    .show_create_table(&resolved)
                    .await?
            }
            LogicalPlan::Show(Show {
                kind: ShowKind::Variables { name, verbose },
                ..
            }) => create_information_schema_provider(session).show_variables(
                session.config_options(),
                session.runtime_env(),
                name.as_deref(),
                *verbose,
            )?,
            LogicalPlan::Show(Show {
                kind: ShowKind::Functions { filter },
                ..
            }) => {
                // Table functions (UDTFs) are only reachable through the
                // concrete `SessionState` (the `Session` trait has no
                // accessor for them); a custom `Session` implementor will
                // simply see no `TABLE`-typed routines in `SHOW FUNCTIONS`.
                let table_functions = session
                    .as_any()
                    .downcast_ref::<SessionState>()
                    .map(|state| state.table_functions().clone())
                    .unwrap_or_default();
                create_information_schema_provider(session)
                    .with_table_functions(table_functions)
                    .show_functions(
                        session.scalar_functions(),
                        session.aggregate_functions(),
                        session.window_functions(),
                        filter.as_deref(),
                    )?
            }

            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => {
                // Unbound until `bind_materialized_cte_scans` runs on the whole plan.
                let exec = MaterializedCteScanExec::new(
                    scan.id().as_u64(),
                    scan.name(),
                    Arc::clone(scan.schema().inner()),
                    session.config().target_partitions(),
                );
                match scan.projection() {
                    Some(projection) => {
                        Arc::new(exec.with_body_projection(projection.to_vec())?)
                    }
                    None => Arc::new(exec),
                }
            }

            // 1 Child
            LogicalPlan::Copy(CopyTo {
                input,
                output_url,
                file_type,
                partition_by,
                options: source_option_tuples,
                output_schema: _,
            }) => {
                let original_url = output_url.clone();
                let input_exec = children.one()?;
                let parsed_url = ListingTableUrl::parse(output_url)?;
                let object_store_url = parsed_url.object_store();

                let schema = Arc::clone(input.schema().inner());

                // Note: the DataType passed here is ignored for the purposes of writing and inferred instead
                // from the schema of the RecordBatch being written. This allows COPY statements to specify only
                // the column name rather than column name + explicit data type.
                let table_partition_cols = partition_by
                    .iter()
                    .map(|s| (s.to_string(), DataType::Null))
                    .collect::<Vec<_>>();

                let keep_partition_by_columns = match source_option_tuples
                    .get("execution.keep_partition_by_columns")
                    .map(|v| v.trim())
                {
                    None => {
                        session
                            .config()
                            .options()
                            .execution
                            .keep_partition_by_columns
                    }
                    Some("true") => true,
                    Some("false") => false,
                    Some(value) => {
                        return Err(DataFusionError::Configuration(format!(
                            "provided value for 'execution.keep_partition_by_columns' was not recognized: \"{value}\""
                        )));
                    }
                };

                // Parse single_file_output option if explicitly set
                let file_output_mode = match source_option_tuples
                    .get("single_file_output")
                    .map(|v| v.trim())
                {
                    None => FileOutputMode::Automatic,
                    Some("true") => FileOutputMode::SingleFile,
                    Some("false") => FileOutputMode::Directory,
                    Some(value) => {
                        return Err(DataFusionError::Configuration(format!(
                            "provided value for 'single_file_output' was not recognized: \"{value}\""
                        )));
                    }
                };

                // Filter out sink-related options that are not format options
                let format_options: HashMap<String, String> = source_option_tuples
                    .iter()
                    .filter(|(k, _)| k.as_str() != "single_file_output")
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();

                let sink_format =
                    file_type_to_format(file_type)?.create(session, &format_options)?;

                // Determine extension based on format extension and compression
                let file_extension = match sink_format.compression_type() {
                    Some(compression_type) => sink_format
                        .get_ext_with_compression(&compression_type)
                        .unwrap_or_else(|_| sink_format.get_ext()),
                    None => sink_format.get_ext(),
                };

                // Set file sink related options
                let config = FileSinkConfig {
                    original_url,
                    object_store_url,
                    table_paths: vec![parsed_url],
                    file_group: FileGroup::default(),
                    output_schema: schema,
                    table_partition_cols,
                    insert_op: InsertOp::Append,
                    keep_partition_by_columns,
                    file_extension,
                    file_output_mode,
                };

                // For queries like:
                // `COPY (SELECT * FROM t ORDER BY c1) TO 'ordered.parquet'`
                // Preserve the explicit sort order as an input ordering requirement,
                // otherwise it might be lost during optimization.
                //
                // Use the explicit ordering from SortExec rather than the child's inferred
                // output ordering, which may be incorrect at this stage. The plan may still
                // require a `CoalescePartitionsExec`, inserted later by `EnsureRequirements`,
                // which can change the inferred output ordering.
                let ordering = input_exec
                    .downcast_ref::<SortExec>()
                    .map(|sort| sort.expr().clone());

                sink_format
                    .create_writer_physical_plan(
                        input_exec,
                        session,
                        config,
                        ordering.map(Into::into),
                    )
                    .await?
            }
            LogicalPlan::Dml(DmlStatement {
                target,
                op: WriteOp::Insert(insert_op),
                ..
            }) => {
                if let Some(provider) = target.downcast_ref::<DefaultTableSource>() {
                    let input_exec = children.one()?;
                    provider
                        .table_provider
                        .insert_into(session, input_exec, *insert_op)
                        .await?
                } else {
                    return exec_err!(
                        "Table source can't be downcasted to DefaultTableSource"
                    );
                }
            }
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op: WriteOp::Delete,
                input,
                output_schema,
            }) => {
                if let Some(provider) = target.downcast_ref::<DefaultTableSource>() {
                    let allowed_refs = collect_dml_target_refs(input, table_name)?;
                    match classify_dml_input(input, table_name, &allowed_refs, "DELETE")?
                    {
                        DmlInput::NoRows => {
                            zero_rows_affected_exec(Arc::clone(output_schema.inner()))?
                        }
                        DmlInput::Filters => {
                            let filters =
                                extract_dml_filters(input, table_name, &allowed_refs)?;
                            provider
                                .table_provider
                                .delete_from(session, filters)
                                .await
                                .map_err(|e| {
                                    e.context(format!(
                                        "DELETE operation on table '{table_name}'"
                                    ))
                                })?
                        }
                    }
                } else {
                    return exec_err!(
                        "Table source can't be downcasted to DefaultTableSource"
                    );
                }
            }
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op: WriteOp::Update,
                input,
                output_schema,
            }) => {
                if let Some(provider) = target.downcast_ref::<DefaultTableSource>() {
                    let allowed_refs = collect_dml_target_refs(input, table_name)?;
                    match classify_dml_input(input, table_name, &allowed_refs, "UPDATE")?
                    {
                        DmlInput::NoRows => {
                            zero_rows_affected_exec(Arc::clone(output_schema.inner()))?
                        }
                        DmlInput::Filters => {
                            // For UPDATE, the assignments are encoded in the projection of input
                            // We pass the filters and let the provider handle the projection
                            let filters =
                                extract_dml_filters(input, table_name, &allowed_refs)?;
                            // Extract assignments from the projection in input plan
                            let assignments = extract_update_assignments(input)?;
                            provider
                                .table_provider
                                .update(session, assignments, filters)
                                .await
                                .map_err(|e| {
                                    e.context(format!(
                                        "UPDATE operation on table '{table_name}'"
                                    ))
                                })?
                        }
                    }
                } else {
                    return exec_err!(
                        "Table source can't be downcasted to DefaultTableSource"
                    );
                }
            }
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op: WriteOp::Truncate,
                ..
            }) => {
                if let Some(provider) = target.downcast_ref::<DefaultTableSource>() {
                    provider
                        .table_provider
                        .truncate(session)
                        .await
                        .map_err(|e| {
                            e.context(format!(
                                "TRUNCATE operation on table '{table_name}'"
                            ))
                        })?
                } else {
                    return exec_err!(
                        "Table source can't be downcasted to DefaultTableSource"
                    );
                }
            }
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op: WriteOp::MergeInto(merge_op),
                input,
                ..
            }) => {
                let provider = source_as_provider(target).map_err(|e| {
                    e.context(format!("MERGE INTO operation on table '{table_name}'"))
                })?;
                let input_exec = children.one()?;
                let merge_schema = Arc::new(
                    merge_op.expression_schema(&target.schema(), input.schema())?,
                );
                provider
                    .merge_into(
                        session,
                        input_exec,
                        merge_schema,
                        merge_op.on.clone(),
                        merge_op.clauses.clone(),
                    )
                    .await
                    .map_err(|e| {
                        e.context(format!("MERGE INTO operation on table '{table_name}'"))
                    })?
            }
            LogicalPlan::Window(Window { window_expr, .. }) => {
                assert_or_internal_err!(
                    !window_expr.is_empty(),
                    "Impossibly got empty window expression"
                );

                let input_exec = children.one()?;

                let get_sort_keys = |expr: &Expr| match expr {
                    Expr::WindowFunction(window_fun) => {
                        let WindowFunctionParams {
                            partition_by,
                            order_by,
                            ..
                        } = &window_fun.as_ref().params;
                        generate_sort_key(partition_by, order_by)
                    }
                    Expr::Alias(Alias { expr, .. }) => {
                        // Convert &Box<T> to &T
                        match &**expr {
                            Expr::WindowFunction(window_fun) => {
                                let WindowFunctionParams {
                                    partition_by,
                                    order_by,
                                    ..
                                } = &window_fun.as_ref().params;
                                generate_sort_key(partition_by, order_by)
                            }
                            _ => unreachable!(),
                        }
                    }
                    _ => unreachable!(),
                };
                let sort_keys = get_sort_keys(&window_expr[0])?;
                if window_expr.len() > 1 {
                    debug_assert!(
                        window_expr[1..]
                            .iter()
                            .all(|expr| get_sort_keys(expr).unwrap() == sort_keys),
                        "all window expressions shall have the same sort keys, as guaranteed by logical planning"
                    );
                }

                let logical_schema = node.schema();
                let window_expr = window_expr
                    .iter()
                    .map(|e| {
                        create_window_expr(
                            e,
                            logical_schema,
                            execution_props,
                            planning_ctx,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;

                let can_repartition = session.config().target_partitions() > 1
                    && session.config().repartition_window_functions();

                let uses_bounded_memory =
                    window_expr.iter().all(|e| e.uses_bounded_memory());
                // If all window expressions can run with bounded memory,
                // choose the bounded window variant:
                if uses_bounded_memory {
                    Arc::new(BoundedWindowAggExec::try_new(
                        window_expr,
                        input_exec,
                        InputOrderMode::Sorted,
                        can_repartition,
                    )?)
                } else {
                    Arc::new(WindowAggExec::try_new(
                        window_expr,
                        input_exec,
                        can_repartition,
                    )?)
                }
            }
            LogicalPlan::Aggregate(aggregate) => self.plan_aggregate(
                aggregate,
                session,
                planning_ctx,
                execution_props,
                children,
            )?,
            LogicalPlan::Projection(Projection { input, expr, .. }) => self
                .create_project_physical_exec_with_props(
                    execution_props,
                    planning_ctx,
                    children.one()?,
                    input,
                    expr,
                    node.schema(),
                )?,
            LogicalPlan::Filter(Filter {
                predicate, input, ..
            }) => {
                let physical_input = children.one()?;
                let input_dfschema = input.schema();
                let runtime_expr = create_physical_expr(
                    predicate,
                    input_dfschema,
                    execution_props,
                    planning_ctx,
                )?;

                let input_schema = input.schema();
                let filter = match self.try_plan_async_exprs(
                    input_schema.fields().len(),
                    PlannedExprResult::Expr(vec![runtime_expr]),
                    input_schema.as_arrow(),
                )? {
                    PlanAsyncExpr::Sync(PlannedExprResult::Expr(runtime_expr)) => {
                        FilterExecBuilder::new(
                            Arc::clone(&runtime_expr[0]),
                            physical_input,
                        )
                        .with_batch_size(session.config().batch_size())
                        .build()?
                    }
                    PlanAsyncExpr::Async(
                        async_map,
                        PlannedExprResult::Expr(runtime_expr),
                    ) => {
                        let async_exec = AsyncFuncExec::try_new(
                            async_map.async_exprs,
                            physical_input,
                        )?;
                        FilterExecBuilder::new(
                            Arc::clone(&runtime_expr[0]),
                            Arc::new(async_exec),
                        )
                        // project the output columns excluding the async functions
                        // The async functions are always appended to the end of the schema.
                        .apply_projection(Some(
                            (0..input.schema().fields().len()).collect::<Vec<_>>(),
                        ))?
                        .with_batch_size(session.config().batch_size())
                        .build()?
                    }
                    _ => {
                        return internal_err!(
                            "Unexpected result from try_plan_async_exprs"
                        );
                    }
                };

                let selectivity = session
                    .config()
                    .options()
                    .optimizer
                    .default_filter_selectivity
                    .get();
                let filter_exec: Arc<dyn ExecutionPlan> =
                    Arc::new(filter.with_default_selectivity(selectivity)?);
                filter_exec
            }
            LogicalPlan::Repartition(Repartition {
                input,
                partitioning_scheme,
            }) => {
                let physical_input = children.one()?;
                let input_dfschema = input.as_ref().schema();
                let physical_partitioning = create_physical_partitioning(
                    partitioning_scheme,
                    input_dfschema,
                    execution_props,
                    planning_ctx,
                )?;
                Arc::new(RepartitionExec::try_new(
                    physical_input,
                    physical_partitioning,
                )?)
            }
            LogicalPlan::Sort(Sort { expr, input, fetch }) => {
                let physical_input = children.one()?;
                let input_dfschema = input.as_ref().schema();
                let sort_exprs = create_physical_sort_exprs(
                    expr,
                    input_dfschema,
                    execution_props,
                    planning_ctx,
                )?;
                let Some(ordering) = LexOrdering::new(sort_exprs) else {
                    return internal_err!(
                        "SortExec requires at least one sort expression"
                    );
                };
                let new_sort = SortExec::new(ordering, physical_input).with_fetch(*fetch);
                Arc::new(new_sort)
            }
            // The optimizer's decorrelation passes remove Subquery nodes
            // for supported patterns. This error is hit for correlated
            // patterns that the optimizer cannot (yet) decorrelate.
            LogicalPlan::Subquery(_) => {
                return not_impl_err!(
                    "Physical plan does not support undecorrelated Subquery"
                );
            }
            LogicalPlan::SubqueryAlias(_) => children.one()?,
            LogicalPlan::Limit(limit) => {
                let input = children.one()?;
                // `get_skip_type` / `get_fetch_type` only return a non literal
                // type for an expression that is present
                let SkipType::Literal(skip) = limit.get_skip_type()? else {
                    let skip = limit.skip.as_deref().map(ToString::to_string);
                    return not_impl_err!(
                        "Unsupported OFFSET expression: {}",
                        skip.unwrap_or_default()
                    );
                };
                let FetchType::Literal(fetch) = limit.get_fetch_type()? else {
                    let fetch = limit.fetch.as_deref().map(ToString::to_string);
                    return not_impl_err!(
                        "Unsupported LIMIT expression: {}",
                        fetch.unwrap_or_default()
                    );
                };

                // GlobalLimitExec requires a single partition for input
                let input = if input.output_partitioning().partition_count() == 1 {
                    input
                } else {
                    // Apply a LocalLimitExec to each partition. The optimizer will also insert
                    // a CoalescePartitionsExec between the GlobalLimitExec and LocalLimitExec
                    if let Some(fetch) = fetch {
                        Arc::new(LocalLimitExec::new(input, fetch + skip))
                    } else {
                        input
                    }
                };

                Arc::new(GlobalLimitExec::new(input, skip, fetch))
            }
            LogicalPlan::Unnest(Unnest {
                list_type_columns,
                struct_type_columns,
                schema,
                options,
                ..
            }) => {
                let input = children.one()?;
                let schema = Arc::clone(schema.inner());
                let list_column_indices = list_type_columns
                    .iter()
                    .map(|(index, unnesting)| ListUnnest {
                        index_in_input_schema: *index,
                        depth: unnesting.depth,
                    })
                    .collect();
                Arc::new(UnnestExec::new(
                    input,
                    list_column_indices,
                    struct_type_columns.clone(),
                    schema,
                    options.clone(),
                )?)
            }

            // 2 Children
            LogicalPlan::Join(Join {
                left: original_left,
                right: original_right,
                on: keys,
                filter,
                join_type,
                null_equality,
                null_aware,
                null_aware_value_keys,
                schema: join_schema,
                ..
            }) => {
                let [physical_left, physical_right] = children.two()?;

                // If join has expression equijoin keys, add physical projection.
                let has_expr_join_key = keys.iter().any(|(l, r)| {
                    !(matches!(l, Expr::Column(_)) && matches!(r, Expr::Column(_)))
                });
                let (new_logical, physical_left, physical_right) = if has_expr_join_key {
                    // TODO: Can we extract this transformation to somewhere before physical plan
                    //       creation?
                    let (left_keys, right_keys): (Vec<_>, Vec<_>) =
                        keys.iter().cloned().unzip();

                    let (left, left_col_keys, left_projected) =
                        wrap_projection_for_join_if_necessary(
                            &left_keys,
                            original_left.as_ref().clone(),
                        )?;
                    let (right, right_col_keys, right_projected) =
                        wrap_projection_for_join_if_necessary(
                            &right_keys,
                            original_right.as_ref().clone(),
                        )?;
                    let column_on = (left_col_keys, right_col_keys);

                    let left = Arc::new(left);
                    let right = Arc::new(right);
                    let (new_join, requalified) = Join::try_new_with_project_input(
                        node,
                        Arc::clone(&left),
                        Arc::clone(&right),
                        column_on,
                    )?;

                    let new_join = LogicalPlan::Join(new_join);

                    // If inputs were projected then create ExecutionPlan for these new
                    // LogicalPlan nodes.
                    let physical_left = match (left_projected, left.as_ref()) {
                        // If left_projected is true we are guaranteed that left is a Projection
                        (
                            true,
                            LogicalPlan::Projection(Projection { input, expr, .. }),
                        ) => self.create_project_physical_exec_with_props(
                            execution_props,
                            planning_ctx,
                            physical_left,
                            input,
                            expr,
                            left.schema(),
                        )?,
                        _ => physical_left,
                    };
                    let physical_right = match (right_projected, right.as_ref()) {
                        // If right_projected is true we are guaranteed that right is a Projection
                        (
                            true,
                            LogicalPlan::Projection(Projection { input, expr, .. }),
                        ) => self.create_project_physical_exec_with_props(
                            execution_props,
                            planning_ctx,
                            physical_right,
                            input,
                            expr,
                            right.schema(),
                        )?,
                        _ => physical_right,
                    };

                    // Remove temporary projected columns
                    if left_projected || right_projected {
                        // Re-qualify the join schema only if the inputs were previously requalified in
                        // `try_new_with_project_input`. This ensures that when building the Projection
                        // it can correctly resolve field nullability and data types
                        // by disambiguating fields from the left and right sides of the join.
                        let qualified_join_schema = if requalified {
                            Arc::new(qualify_join_schema_sides(
                                join_schema,
                                original_left,
                                original_right,
                            )?)
                        } else {
                            Arc::clone(join_schema)
                        };

                        let final_join_result = qualified_join_schema
                            .iter()
                            .map(Expr::from)
                            .collect::<Vec<_>>();
                        let projection = LogicalPlan::Projection(Projection::try_new(
                            final_join_result,
                            Arc::new(new_join),
                        )?);
                        // LogicalPlan mutated
                        (Cow::Owned(projection), physical_left, physical_right)
                    } else {
                        // LogicalPlan mutated
                        (Cow::Owned(new_join), physical_left, physical_right)
                    }
                } else {
                    // LogicalPlan unchanged
                    (Cow::Borrowed(node), physical_left, physical_right)
                };

                // Retrieving new left/right and join keys (in case plan was mutated above)
                let (left, right, keys, new_project) = match new_logical.as_ref() {
                    LogicalPlan::Projection(Projection { input, expr, .. }) => {
                        if let LogicalPlan::Join(Join {
                            left, right, on, ..
                        }) = input.as_ref()
                        {
                            (left, right, on, Some((input, expr)))
                        } else {
                            unreachable!()
                        }
                    }
                    LogicalPlan::Join(Join {
                        left, right, on, ..
                    }) => (left, right, on, None),
                    // Should either be the original Join, or Join with a Projection on top
                    _ => unreachable!(),
                };

                // All equi-join keys are columns now, create physical join plan
                let left_df_schema = left.schema();
                let right_df_schema = right.schema();
                let join_on = keys
                    .iter()
                    .map(|(l, r)| {
                        let l = create_physical_expr(
                            l,
                            left_df_schema,
                            execution_props,
                            planning_ctx,
                        )?;
                        let r = create_physical_expr(
                            r,
                            right_df_schema,
                            execution_props,
                            planning_ctx,
                        )?;
                        Ok((l, r))
                    })
                    .collect::<Result<join_utils::JoinOn>>()?;

                // TODO: `num_range_filters` can be used later on for ASOF joins (`num_range_filters > 1`)
                let mut num_range_filters = 0;
                let mut range_filters: Vec<Expr> = Vec::new();
                let mut total_filters = 0;

                let join_filter = match filter {
                    Some(expr) => {
                        let split_expr = split_conjunction(expr);
                        for expr in split_expr.iter() {
                            match *expr {
                                Expr::BinaryExpr(BinaryExpr {
                                    left: _,
                                    right: _,
                                    op,
                                }) => {
                                    if matches!(
                                        op,
                                        Operator::Lt
                                            | Operator::LtEq
                                            | Operator::Gt
                                            | Operator::GtEq
                                    ) {
                                        range_filters.push((**expr).clone());
                                        num_range_filters += 1;
                                    }
                                    total_filters += 1;
                                }
                                // TODO: Want to deal with `Expr::Between` for IEJoins, it counts as two range predicates
                                // which is why it is not dealt with in PWMJ
                                // Expr::Between(_) => {},
                                _ => {
                                    total_filters += 1;
                                }
                            }
                        }

                        // Extract columns from filter expression and saved in a HashSet
                        let cols = expr.column_refs();

                        // Collect left & right field indices, the field indices are sorted in ascending order
                        let left_field_indices = cols
                            .iter()
                            .filter_map(|c| left_df_schema.index_of_column(c).ok())
                            .sorted()
                            .collect::<Vec<_>>();
                        let right_field_indices = cols
                            .iter()
                            .filter_map(|c| right_df_schema.index_of_column(c).ok())
                            .sorted()
                            .collect::<Vec<_>>();

                        // Collect DFFields and Fields required for intermediate schemas
                        let (filter_df_fields, filter_fields): (Vec<_>, Vec<_>) =
                            left_field_indices
                                .clone()
                                .into_iter()
                                .map(|i| {
                                    (
                                        left_df_schema.qualified_field(i),
                                        physical_left.schema().field(i).clone(),
                                    )
                                })
                                .chain(right_field_indices.clone().into_iter().map(|i| {
                                    (
                                        right_df_schema.qualified_field(i),
                                        physical_right.schema().field(i).clone(),
                                    )
                                }))
                                .unzip();
                        let filter_df_fields = filter_df_fields
                            .into_iter()
                            .map(|(qualifier, field)| {
                                (qualifier.cloned(), Arc::clone(field))
                            })
                            .collect();

                        let metadata: HashMap<_, _> = left_df_schema
                            .metadata()
                            .clone()
                            .into_iter()
                            .chain(right_df_schema.metadata().clone())
                            .collect();

                        // Construct intermediate schemas used for filtering data and
                        // convert logical expression to physical according to filter schema
                        let filter_df_schema = DFSchema::new_with_metadata(
                            filter_df_fields,
                            metadata.clone(),
                        )?;
                        let filter_schema =
                            Schema::new_with_metadata(filter_fields, metadata);

                        let filter_expr = create_physical_expr(
                            expr,
                            &filter_df_schema,
                            execution_props,
                            planning_ctx,
                        )?;
                        let column_indices = join_utils::JoinFilter::build_column_indices(
                            left_field_indices,
                            right_field_indices,
                        );

                        Some(join_utils::JoinFilter::new(
                            filter_expr,
                            column_indices,
                            Arc::new(filter_schema),
                        ))
                    }
                    _ => None,
                };

                let prefer_hash_join =
                    session.config_options().optimizer.prefer_hash_join;
                // Null-aware hash joins require CollectLeft for global NULL tracking,
                // so they must not be hash-repartitioned.
                // Supported null-aware LeftAnti joins can instead use the
                // single-partition sort-merge path below.
                let can_repartition_join = session.config().target_partitions() > 1
                    && session.config().repartition_joins()
                    && !*null_aware;

                // Only `HashJoinExec` and the null-aware `LeftAnti` path in `SortMergeJoinExec`
                // implements null-aware semantics, and those need equi-join keys to do so.
                // Without them the join would be planned as a nested loop (or piecewise merge)
                // join, which silently ignores the flag and returns wrong results for
                // `NOT IN` over a nullable subquery. Fail loudly instead.
                if *null_aware && join_on.is_empty() {
                    return plan_err!(
                        "null_aware {join_type} join requires equi-join keys, but the join has none"
                    );
                }

                // TODO: Allow PWMJ to deal with residual equijoin conditions
                let join: Arc<dyn ExecutionPlan> = if join_on.is_empty() {
                    if join_filter.is_none() && *join_type == JoinType::Inner {
                        // cross join if there is no join conditions and no join filter set
                        Arc::new(CrossJoinExec::new(physical_left, physical_right))
                    } else if num_range_filters == 1
                        && total_filters == 1
                        && session
                            .config_options()
                            .optimizer
                            .enable_piecewise_merge_join
                    {
                        let Expr::BinaryExpr(be) = &range_filters[0] else {
                            return plan_err!(
                                "Unsupported expression for PWMJ: Expected `Expr::BinaryExpr`"
                            );
                        };

                        let mut op = be.op;
                        if !matches!(
                            op,
                            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
                        ) {
                            return plan_err!(
                                "Unsupported operator for PWMJ: {:?}. Expected one of <, <=, >, >=",
                                op
                            );
                        }

                        fn reverse_ineq(op: Operator) -> Operator {
                            match op {
                                Operator::Lt => Operator::Gt,
                                Operator::LtEq => Operator::GtEq,
                                Operator::Gt => Operator::Lt,
                                Operator::GtEq => Operator::LtEq,
                                _ => op,
                            }
                        }

                        // `Neither` covers an operand that references no column from
                        // either side (e.g. a literal), and `Both` an operand that
                        // references columns from both. PWMJ needs one operand pinned
                        // to each side, so both fall back to NestedLoopJoin below rather
                        // than erroring or (for `Neither`) panicking.
                        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
                        enum Side {
                            Left,
                            Right,
                            Both,
                            Neither,
                        }

                        let side_of = |e: &Expr| -> Side {
                            let cols = e.column_refs();
                            let any_left = cols
                                .iter()
                                .any(|c| left_df_schema.index_of_column(c).is_ok());
                            let any_right = cols
                                .iter()
                                .any(|c| right_df_schema.index_of_column(c).is_ok());

                            match (any_left, any_right) {
                                (true, false) => Side::Left,
                                (false, true) => Side::Right,
                                (true, true) => Side::Both,
                                (false, false) => Side::Neither,
                            }
                        };

                        let mut lhs_logical = &be.left;
                        let mut rhs_logical = &be.right;

                        let left_side = side_of(lhs_logical);
                        let right_side = side_of(rhs_logical);

                        if left_side == Side::Right && right_side == Side::Left {
                            std::mem::swap(&mut lhs_logical, &mut rhs_logical);
                            op = reverse_ineq(op);
                        } else if !(left_side == Side::Left && right_side == Side::Right)
                        {
                            // Anything other than a clean left/right split -- both
                            // operands on one side, one referencing neither side, or
                            // either referencing both -- isn't a range predicate PWMJ
                            // can plan, so let NestedLoopJoin evaluate it instead.
                            return Ok(Arc::new(NestedLoopJoinExec::try_new(
                                physical_left,
                                physical_right,
                                join_filter,
                                join_type,
                                None,
                            )?));
                        }

                        let on_left = create_physical_expr(
                            lhs_logical,
                            left_df_schema,
                            execution_props,
                            planning_ctx,
                        )?;
                        let on_right = create_physical_expr(
                            rhs_logical,
                            right_df_schema,
                            execution_props,
                            planning_ctx,
                        )?;

                        Arc::new(PiecewiseMergeJoinExec::try_new(
                            physical_left,
                            physical_right,
                            (on_left, on_right),
                            op,
                            *join_type,
                            session.config().target_partitions(),
                        )?)
                    } else {
                        // there is no equal join condition, use the nested loop join
                        Arc::new(NestedLoopJoinExec::try_new(
                            physical_left,
                            physical_right,
                            join_filter,
                            join_type,
                            None,
                        )?)
                    }
                } else if *null_aware
                    && !prefer_hash_join
                    && *join_type == JoinType::LeftAnti
                    && join_on.len() == 1
                    && join_filter.is_none()
                    && *null_equality == NullEquality::NullEqualsNothing
                {
                    // Use null-aware sort-merge join for single-key LeftAnti joins
                    // without a filter. Single-partition inputs and NULLS FIRST ordering
                    // let the stream determine whether the entire RHS is empty or
                    // contains NULL before emitting any rows.
                    Arc::new(
                        SortMergeJoinExec::try_new(
                            physical_left,
                            physical_right,
                            join_on,
                            join_filter,
                            *join_type,
                            vec![SortOptions::new(false, true)], // ASC NULLS FIRST
                            *null_equality,
                        )?
                        .with_null_aware(true)?,
                    )
                } else if session.config().target_partitions() > 1
                    && session.config().repartition_joins()
                    && !prefer_hash_join
                    && !*null_aware
                // Null-aware joins (e.g. `NOT IN` with a nullable subquery) that do not
                // satisfy the conditions above must use the CollectLeft HashJoin below.
                // SortMergeJoinExec currently supports null-aware semantics only for
                // single-key LeftAnti joins without a filter, using NullEqualsNothing.
                // Routing other null-aware joins through the ordinary sort-merge path
                // would not preserve NOT IN semantics, including when the subquery
                // contains a NULL key.
                {
                    // Use ordinary sort-merge join when hash join is not preferred.
                    // Null-aware joins not handled above fall back to CollectLeft
                    // HashJoin because their semantics are not supported by sort-merge join.
                    let join_on_len = join_on.len();
                    Arc::new(SortMergeJoinExec::try_new(
                        physical_left,
                        physical_right,
                        join_on,
                        join_filter,
                        *join_type,
                        vec![SortOptions::default(); join_on_len],
                        *null_equality,
                    )?)
                } else {
                    // Remaining null-aware joins need global probe-side state, so keep
                    // them in CollectLeft mode.
                    let partition_mode = if can_repartition_join {
                        PartitionMode::Auto
                    } else {
                        PartitionMode::CollectLeft
                    };

                    Arc::new(
                        HashJoinExecBuilder::new(
                            physical_left,
                            physical_right,
                            join_on,
                            *join_type,
                        )
                        .with_filter(join_filter)
                        .with_partition_mode(partition_mode)
                        .with_null_equality(*null_equality)
                        .with_null_aware(*null_aware)
                        .with_null_aware_value_keys(*null_aware_value_keys)
                        .build()?,
                    )
                };

                // If plan was mutated previously then need to create the ExecutionPlan
                // for the new Projection that was applied on top.
                if let Some((input, expr)) = new_project {
                    self.create_project_physical_exec_with_props(
                        execution_props,
                        planning_ctx,
                        join,
                        input,
                        expr,
                        new_logical.schema(),
                    )?
                } else {
                    join
                }
            }
            LogicalPlan::AsOfJoin(join) => {
                let [physical_left, physical_right] = children.two()?;
                let join_on = join
                    .on
                    .iter()
                    .map(|(left, right)| {
                        Ok((
                            create_physical_expr(
                                left,
                                join.left.schema(),
                                execution_props,
                                planning_ctx,
                            )?,
                            create_physical_expr(
                                right,
                                join.right.schema(),
                                execution_props,
                                planning_ctx,
                            )?,
                        ))
                    })
                    .collect::<Result<join_utils::JoinOn>>()?;
                let match_condition = AsOfMatchExpr::new(
                    create_physical_expr(
                        &join.match_condition.left,
                        join.left.schema(),
                        execution_props,
                        planning_ctx,
                    )?,
                    join.match_condition.op,
                    create_physical_expr(
                        &join.match_condition.right,
                        join.right.schema(),
                        execution_props,
                        planning_ctx,
                    )?,
                );
                Arc::new(AsOfJoinExec::try_new(
                    physical_left,
                    physical_right,
                    join_on,
                    match_condition,
                    None,
                )?)
            }
            LogicalPlan::RecursiveQuery(RecursiveQuery {
                name,
                is_distinct,
                schema,
                ..
            }) => {
                let [static_term, recursive_term] = children.two()?;
                Arc::new(RecursiveQueryExec::try_new(
                    name.clone(),
                    Arc::clone(schema.inner()),
                    static_term,
                    recursive_term,
                    *is_distinct,
                )?)
            }

            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                let [body, continuation] = children.two()?;
                // A CTE that nothing reads is never evaluated.
                if cte.scans()?.is_empty() {
                    return Ok(continuation);
                }
                // The body is fully buffered before a scan yields a row, so an
                // unbounded body would never produce output.
                if body.boundedness().is_unbounded() {
                    return plan_err!(
                        "MATERIALIZED CTE {} reads an unbounded source, which cannot be materialized",
                        cte.name()
                    );
                }
                let buffer =
                    Arc::new(MaterializedCteBuffer::new(cte.id().as_u64(), cte.name()));
                Arc::new(MaterializedCteExec::new(body, continuation, buffer))
            }

            // N Children
            LogicalPlan::Union(_) => UnionExec::try_new(children.vec())?,
            LogicalPlan::Extension(Extension { node }) => {
                let mut maybe_plan = None;
                let children = children.vec();
                let logical_input = node.inputs();
                for planner in &self.extension_planners {
                    if maybe_plan.is_some() {
                        break;
                    }

                    maybe_plan = planner
                        .plan_extension(
                            self,
                            node.as_ref(),
                            &logical_input,
                            &children,
                            session,
                            planning_ctx,
                        )
                        .await?;
                }

                let plan = match maybe_plan {
                    Some(v) => Ok(v),
                    _ => plan_err!(
                        "No installed planner was able to convert the custom node to an execution plan: {:?}",
                        node
                    ),
                }?;

                self.ensure_schema_matches(node.schema(), &plan, || {
                    format!("Extension planner for {node:?}")
                })?;

                plan
            }

            // Other
            LogicalPlan::Statement(statement) => {
                // DataFusion is a read-only query engine, but also a library, so consumers may implement this
                let name = statement.name();
                return not_impl_err!("Unsupported logical plan: Statement({name})");
            }
            LogicalPlan::Dml(dml) => {
                // DataFusion is a read-only query engine, but also a library, so consumers may implement this
                return not_impl_err!("Unsupported logical plan: Dml({0})", dml.op);
            }
            LogicalPlan::Ddl(ddl) => {
                // There is no default plan for DDl statements --
                // it must be handled at a higher level (so that
                // the appropriate table can be registered with
                // the context)
                let name = ddl.name();
                return not_impl_err!("Unsupported logical plan: {name}");
            }
            LogicalPlan::Explain(_) => {
                return internal_err!(
                    "Unsupported logical plan: Explain must be root of the plan"
                );
            }
            LogicalPlan::Distinct(_) => {
                return internal_err!(
                    "Unsupported logical plan: Distinct should be replaced to Aggregate"
                );
            }
            LogicalPlan::Analyze(_) => {
                return internal_err!(
                    "Unsupported logical plan: Analyze must be root of the plan"
                );
            }
        };
        Ok(exec_node)
    }

    fn plan_aggregate(
        &self,
        aggregate: &Aggregate,
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
        execution_props: &ExecutionProps,
        children: ChildrenContainer,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Aggregate {
            input,
            group_expr,
            aggr_expr,
            ..
        } = aggregate;
        let options = session_state.config().options();
        // Initially need to perform the aggregate and then merge the partitions
        let input_exec = children.one()?;
        let physical_input_schema = input_exec.schema();
        let logical_input_schema = input.as_ref().schema();
        let physical_input_schema_from_logical = logical_input_schema.inner();

        if !options.execution.skip_physical_aggregate_schema_check
            && !schema_satisfied_by(
                physical_input_schema_from_logical,
                &physical_input_schema,
            )
        {
            let mut differences = Vec::new();

            if physical_input_schema.metadata()
                != physical_input_schema_from_logical.metadata()
            {
                differences.push(format!(
                    "schema metadata differs: (physical) {:?} vs (logical) {:?}",
                    physical_input_schema.metadata(),
                    physical_input_schema_from_logical.metadata()
                ));
            }

            if physical_input_schema.fields().len()
                != physical_input_schema_from_logical.fields().len()
            {
                differences.push(format!(
                    "Different number of fields: (physical) {} vs (logical) {}",
                    physical_input_schema.fields().len(),
                    physical_input_schema_from_logical.fields().len()
                ));
            }
            for (i, (physical_field, logical_field)) in physical_input_schema
                .fields()
                .iter()
                .zip(physical_input_schema_from_logical.fields())
                .enumerate()
            {
                if physical_field.name() != logical_field.name() {
                    differences.push(format!(
                        "field name at index {}: (physical) {} vs (logical) {}",
                        i,
                        physical_field.name(),
                        logical_field.name()
                    ));
                }
                if physical_field.data_type() != logical_field.data_type() {
                    differences.push(format!(
                        "field data type at index {} [{}]: (physical) {} vs (logical) {}",
                        i,
                        physical_field.name(),
                        physical_field.data_type(),
                        logical_field.data_type()
                    ));
                }
                if physical_field.is_nullable() && !logical_field.is_nullable() {
                    differences.push(format!("field nullability at index {} [{}]: (physical) {} vs (logical) {}", i, physical_field.name(), physical_field.is_nullable(), logical_field.is_nullable()));
                }
                if physical_field.metadata() != logical_field.metadata() {
                    differences.push(format!(
                        "field metadata at index {} [{}]: (physical) {:?} vs (logical) {:?}",
                        i,
                        physical_field.name(),
                        physical_field.metadata(),
                        logical_field.metadata()
                    ));
                }
            }
            return internal_err!(
                "Physical input schema should be the same as the one converted from logical input schema. Differences: {}",
                differences.iter().map(|s| format!("\n\t- {s}")).join("")
            );
        }

        let groups = self.create_grouping_physical_expr(
            group_expr,
            logical_input_schema,
            &physical_input_schema,
            execution_props,
            planning_ctx,
        )?;

        let agg_filter = aggr_expr
            .iter()
            .map(|e| {
                LoweredAggregateBuilder::new(
                    e,
                    logical_input_schema,
                    &physical_input_schema,
                    execution_props,
                    planning_ctx,
                )
                .build()
                .map(lowered_aggregate_to_tuple)
            })
            .collect::<Result<Vec<_>>>()?;

        let (mut aggregates, filters, _order_bys): (Vec<_>, Vec<_>, Vec<_>) =
            multiunzip(agg_filter);

        let mut async_exprs = Vec::new();
        let num_input_columns = physical_input_schema.fields().len();

        for agg_func in &mut aggregates {
            match self.try_plan_async_exprs(
                num_input_columns,
                PlannedExprResult::Expr(agg_func.expressions()),
                physical_input_schema.as_ref(),
            )? {
                PlanAsyncExpr::Async(
                    async_map,
                    PlannedExprResult::Expr(physical_exprs),
                ) => {
                    async_exprs.extend(async_map.async_exprs);

                    if let Some(new_agg_func) = agg_func.with_new_expressions(
                        physical_exprs,
                        agg_func
                            .order_bys()
                            .iter()
                            .cloned()
                            .map(|x| x.expr)
                            .collect(),
                    ) {
                        *agg_func = Arc::new(new_agg_func);
                    } else {
                        return internal_err!("Failed to plan async expression");
                    }
                }
                PlanAsyncExpr::Sync(PlannedExprResult::Expr(_)) => {
                    // Do nothing
                }
                _ => {
                    return internal_err!("Unexpected result from try_plan_async_exprs");
                }
            }
        }
        let input_exec = if !async_exprs.is_empty() {
            Arc::new(AsyncFuncExec::try_new(async_exprs, input_exec)?)
        } else {
            input_exec
        };

        let initial_aggr = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            aggregates,
            filters.clone(),
            input_exec,
            Arc::clone(&physical_input_schema),
        )?);

        let can_repartition = !groups.is_empty()
            && session_state.config().target_partitions() > 1
            && session_state.config().repartition_aggregations();

        // Some aggregators may be modified during initialization for
        // optimization purposes. For example, a FIRST_VALUE may turn
        // into a LAST_VALUE with the reverse ordering requirement.
        // To reflect such changes to subsequent stages, use the updated
        // `AggregateFunctionExpr`/`PhysicalSortExpr` objects.
        let updated_aggregates = initial_aggr.aggr_expr().to_vec();

        let next_partition_mode = if can_repartition {
            // construct a second aggregation with 'AggregateMode::FinalPartitioned'
            AggregateMode::FinalPartitioned
        } else {
            // construct a second aggregation, keeping the final column name equal to the
            // first aggregation and the expressions corresponding to the respective aggregate
            AggregateMode::Final
        };

        let final_grouping_set = initial_aggr.group_expr().as_final();

        Ok(Arc::new(AggregateExec::try_new(
            next_partition_mode,
            final_grouping_set,
            updated_aggregates,
            filters,
            initial_aggr,
            Arc::clone(&physical_input_schema),
        )?))
    }

    fn create_grouping_physical_expr(
        &self,
        group_expr: &[Expr],
        input_dfschema: &DFSchema,
        input_schema: &Schema,
        execution_props: &ExecutionProps,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<PhysicalGroupBy> {
        if group_expr.len() == 1 {
            match &group_expr[0] {
                Expr::GroupingSet(GroupingSet::GroupingSets(grouping_sets)) => {
                    merge_grouping_set_physical_expr(
                        grouping_sets,
                        input_dfschema,
                        input_schema,
                        execution_props,
                        planning_ctx,
                    )
                }
                Expr::GroupingSet(GroupingSet::Cube(exprs)) => create_cube_physical_expr(
                    exprs,
                    input_dfschema,
                    input_schema,
                    execution_props,
                    planning_ctx,
                ),
                Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                    create_rollup_physical_expr(
                        exprs,
                        input_dfschema,
                        input_schema,
                        execution_props,
                        planning_ctx,
                    )
                }
                expr => Ok(PhysicalGroupBy::new_single(vec![tuple_err((
                    create_physical_expr(
                        expr,
                        input_dfschema,
                        execution_props,
                        planning_ctx,
                    ),
                    physical_name(expr),
                ))?])),
            }
        } else if group_expr.is_empty() {
            // No GROUP BY clause - create empty PhysicalGroupBy
            // no expressions, no null expressions and no grouping expressions
            Ok(PhysicalGroupBy::new(vec![], vec![], vec![], false))
        } else {
            Ok(PhysicalGroupBy::new_single(
                group_expr
                    .iter()
                    .map(|e| {
                        tuple_err((
                            create_physical_expr(
                                e,
                                input_dfschema,
                                execution_props,
                                planning_ctx,
                            ),
                            physical_name(e),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
            ))
        }
    }
}

fn create_information_schema_provider(
    session: &dyn Session,
) -> InformationSchemaProvider {
    // Do not set a catalog filter. `SHOW` statements describe all catalogs,
    // regardless of `SessionConfig::partition_information_schema`
    let provider = InformationSchemaProvider::new(session.catalog_list());
    provider
        .with_information_schema_enabled(session.config().information_schema())
        .with_extension_type_registry(Arc::clone(session.extension_type_registry()))
}

/// Expand and align a GROUPING SET expression.
/// (see <https://www.postgresql.org/docs/current/queries-table-expressions.html#QUERIES-GROUPING-SETS>)
///
/// This will take a list of grouping sets and ensure that each group is
/// properly aligned for the physical execution plan. We do this by
/// identifying all unique expression in each group and conforming each
/// group to the same set of expression types and ordering.
/// For example, if we have something like `GROUPING SETS ((a,b,c),(a),(b),(b,c))`
/// we would expand this to `GROUPING SETS ((a,b,c),(a,NULL,NULL),(NULL,b,NULL),(NULL,b,c))
/// (see <https://www.postgresql.org/docs/current/queries-table-expressions.html#QUERIES-GROUPING-SETS>)
fn merge_grouping_set_physical_expr(
    grouping_sets: &[Vec<Expr>],
    input_dfschema: &DFSchema,
    input_schema: &Schema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<PhysicalGroupBy> {
    let num_groups = grouping_sets.len();
    let mut all_exprs: Vec<Expr> = vec![];
    let mut grouping_set_expr: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![];
    let mut null_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![];

    for expr in grouping_sets.iter().flatten() {
        if !all_exprs.contains(expr) {
            all_exprs.push(expr.clone());

            grouping_set_expr.push(get_physical_expr_pair(
                expr,
                input_dfschema,
                execution_props,
                planning_ctx,
            )?);

            null_exprs.push(get_null_physical_expr_pair(
                expr,
                input_dfschema,
                input_schema,
                execution_props,
                planning_ctx,
            )?);
        }
    }

    let mut merged_sets: Vec<Vec<bool>> = Vec::with_capacity(num_groups);

    for expr_group in grouping_sets.iter() {
        let group: Vec<bool> = all_exprs
            .iter()
            .map(|expr| !expr_group.contains(expr))
            .collect();

        merged_sets.push(group)
    }

    Ok(PhysicalGroupBy::new(
        grouping_set_expr,
        null_exprs,
        merged_sets,
        true,
    ))
}

/// Expand and align a CUBE expression. This is a special case of GROUPING SETS
/// (see <https://www.postgresql.org/docs/current/queries-table-expressions.html#QUERIES-GROUPING-SETS>)
fn create_cube_physical_expr(
    exprs: &[Expr],
    input_dfschema: &DFSchema,
    input_schema: &Schema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<PhysicalGroupBy> {
    let num_of_exprs = exprs.len();
    let num_groups = num_of_exprs * num_of_exprs;

    let mut null_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(num_of_exprs);
    let mut all_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(num_of_exprs);

    for expr in exprs {
        null_exprs.push(get_null_physical_expr_pair(
            expr,
            input_dfschema,
            input_schema,
            execution_props,
            planning_ctx,
        )?);

        all_exprs.push(get_physical_expr_pair(
            expr,
            input_dfschema,
            execution_props,
            planning_ctx,
        )?)
    }

    let mut groups: Vec<Vec<bool>> = Vec::with_capacity(num_groups);

    groups.push(vec![false; num_of_exprs]);

    for null_count in 1..=num_of_exprs {
        for null_idx in (0..num_of_exprs).combinations(null_count) {
            let mut next_group: Vec<bool> = vec![false; num_of_exprs];
            for i in null_idx {
                next_group[i] = true;
            }
            groups.push(next_group);
        }
    }

    Ok(PhysicalGroupBy::new(all_exprs, null_exprs, groups, true))
}

/// Expand and align a ROLLUP expression. This is a special case of GROUPING SETS
/// (see <https://www.postgresql.org/docs/current/queries-table-expressions.html#QUERIES-GROUPING-SETS>)
fn create_rollup_physical_expr(
    exprs: &[Expr],
    input_dfschema: &DFSchema,
    input_schema: &Schema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<PhysicalGroupBy> {
    let num_of_exprs = exprs.len();

    let mut null_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(num_of_exprs);
    let mut all_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(num_of_exprs);

    let mut groups: Vec<Vec<bool>> = Vec::with_capacity(num_of_exprs + 1);

    for expr in exprs {
        null_exprs.push(get_null_physical_expr_pair(
            expr,
            input_dfschema,
            input_schema,
            execution_props,
            planning_ctx,
        )?);

        all_exprs.push(get_physical_expr_pair(
            expr,
            input_dfschema,
            execution_props,
            planning_ctx,
        )?)
    }

    for total in 0..=num_of_exprs {
        let mut group: Vec<bool> = Vec::with_capacity(num_of_exprs);

        for index in 0..num_of_exprs {
            if index < total {
                group.push(false);
            } else {
                group.push(true);
            }
        }

        groups.push(group)
    }

    Ok(PhysicalGroupBy::new(all_exprs, null_exprs, groups, true))
}

/// For a given logical expr, get a properly typed NULL ScalarValue physical expression
fn get_null_physical_expr_pair(
    expr: &Expr,
    input_dfschema: &DFSchema,
    input_schema: &Schema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<(Arc<dyn PhysicalExpr>, String)> {
    let physical_expr =
        create_physical_expr(expr, input_dfschema, execution_props, planning_ctx)?;
    let physical_name = physical_name(&expr.clone())?;

    let data_type = physical_expr.data_type(input_schema)?;
    let null_value: ScalarValue = (&data_type).try_into()?;

    let null_value = Literal::new(null_value);
    Ok((Arc::new(null_value), physical_name))
}

/// Qualifies the fields in a join schema with "left" and "right" qualifiers
/// without mutating the original schema. This function should only be used when
/// the join inputs have already been requalified earlier in `try_new_with_project_input`.
///
/// The purpose is to avoid ambiguity errors later in planning (e.g., in nullability or data type resolution)
/// when converting expressions to fields.
fn qualify_join_schema_sides(
    join_schema: &DFSchema,
    left: &LogicalPlan,
    right: &LogicalPlan,
) -> Result<DFSchema> {
    let left_fields = left.schema().fields();
    let right_fields = right.schema().fields();
    let join_fields = join_schema.fields();

    // Validate lengths
    assert_eq_or_internal_err!(
        join_fields.len(),
        left_fields.len() + right_fields.len(),
        "Join schema field count must match left and right field count."
    );

    // Validate field names match
    for (i, (field, expected)) in join_fields
        .iter()
        .zip(left_fields.iter().chain(right_fields.iter()))
        .enumerate()
    {
        assert_eq_or_internal_err!(
            field.name(),
            expected.name(),
            "Field name mismatch at index {}",
            i
        );
    }

    // qualify sides
    let qualifiers = join_fields
        .iter()
        .enumerate()
        .map(|(i, _)| {
            if i < left_fields.len() {
                Some(TableReference::Bare {
                    table: Arc::from("left"),
                })
            } else {
                Some(TableReference::Bare {
                    table: Arc::from("right"),
                })
            }
        })
        .collect();

    join_schema.with_field_specific_qualified_schema(qualifiers)
}

fn get_physical_expr_pair(
    expr: &Expr,
    input_dfschema: &DFSchema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<(Arc<dyn PhysicalExpr>, String)> {
    let physical_expr =
        create_physical_expr(expr, input_dfschema, execution_props, planning_ctx)?;
    let physical_name = physical_name(expr)?;
    Ok((physical_expr, physical_name))
}

/// How a DELETE or an UPDATE reaches its target table.
///
/// The `filters` argument of [`TableProvider::delete_from`] and
/// [`TableProvider::update`] is the only channel that carries the `WHERE` clause
/// to the provider, and an empty vector means "no `WHERE` clause, so every row".
/// A plan whose row restriction cannot travel through that channel must
/// therefore never reach the provider.
///
/// [`TableProvider::delete_from`]: datafusion_catalog::TableProvider::delete_from
/// [`TableProvider::update`]: datafusion_catalog::TableProvider::update
enum DmlInput {
    /// Every row restriction of the statement reaches the provider as a filter.
    Filters,
    /// No row matches, so the statement affects no rows and the provider is not
    /// called at all.
    NoRows,
}

/// Collect the table references that a predicate of a DELETE or an UPDATE may
/// name: the target table itself, and the alias of every scan of the target
/// table in the input plan.
///
/// Both [`classify_dml_input`] and [`extract_dml_filters`] need this set, so the
/// caller collects it once and passes it to each of them.
fn collect_dml_target_refs(
    input: &Arc<LogicalPlan>,
    target: &TableReference,
) -> Result<Vec<TableReference>> {
    let mut allowed_refs = vec![target.clone()];
    input.apply(|node| {
        if let LogicalPlan::SubqueryAlias(alias) = node
            // Check if this alias points to the target table
            && let LogicalPlan::TableScan(scan) = alias.input.as_ref()
            && scan.table_name.resolved_eq(target)
        {
            allowed_refs.push(TableReference::bare(alias.alias.to_string()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(allowed_refs)
}

/// Check that the input plan of a DELETE or an UPDATE can reach the table
/// provider without losing part of its `WHERE` clause.
///
/// The optimizer rewrites an `IN` or an `EXISTS` subquery into a semi join, and
/// it folds an always-false predicate into an empty relation. In both cases the
/// condition leaves the `Filter` nodes that [`extract_dml_filters`] reads, and
/// the provider would see an empty filter list and change every row.
///
/// # Parameters
/// - `input`: the input plan of the DELETE or the UPDATE
/// - `target`: the target table of the statement
/// - `allowed_refs`: the target table and its aliases, from [`collect_dml_target_refs`]
/// - `op`: `"DELETE"` or `"UPDATE"`, used in the error message
///
/// # Returns
/// * [`DmlInput::Filters`] when the provider may be called
/// * [`DmlInput::NoRows`] when the statement matches no row
/// * a "not implemented" error when part of the `WHERE` clause cannot reach the provider.
fn classify_dml_input(
    input: &Arc<LogicalPlan>,
    target: &TableReference,
    allowed_refs: &[TableReference],
    op: &str,
) -> Result<DmlInput> {
    let mut result = DmlInput::Filters;
    input.apply(|node| {
        match node {
            // An empty relation means the optimizer proved that no row matches,
            // so the statement affects no rows.
            LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row => {
                result = DmlInput::NoRows;
                return Ok(TreeNodeRecursion::Stop);
            }
            // A join carries the condition in its `on` clause, where
            // `extract_dml_filters` cannot read it. The optimizer builds one for
            // an `IN` or an `EXISTS` subquery.
            LogicalPlan::Join(join) => {
                return not_impl_err!(
                    "{op} on table '{target}' with an IN or an EXISTS subquery in its \
                     WHERE clause is not supported: the optimizer rewrites the subquery \
                     into a {} join, and the condition does not reach the table provider",
                    join.join_type
                );
            }
            LogicalPlan::Filter(filter) => {
                // A predicate on another table restricts the rows of the target
                // table, and the provider cannot evaluate it.
                for predicate in split_conjunction(&filter.predicate) {
                    if !predicate_is_on_target_multi(predicate, allowed_refs)? {
                        return not_impl_err!(
                            "{op} on table '{target}' with a WHERE clause that \
                             references another table is not supported"
                        );
                    }
                }
            }
            // Plans that pass every row of the target table through, or that
            // hold no row restriction of their own.
            LogicalPlan::TableScan(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Repartition(_)
            // A `Limit` carries no predicate, so it reaches the provider as no
            // filter at all and `DELETE FROM t LIMIT n` deletes every matching
            // row. `UPDATE ... LIMIT` is already rejected by the SQL planner.
            // That gap is separate from this one, and it is tracked separately.
            | LogicalPlan::Limit(_)
            // A subquery expression that survives to this point fails later,
            // when the provider compiles the filter it belongs to.
            | LogicalPlan::Subquery(_) => {}
            // Everything else either restricts or multiplies the rows of the
            // target table in a way that no filter list can express.
            other => {
                return not_impl_err!(
                    "{op} on table '{target}' is not supported: the statement plan \
                     contains \"{}\", and its effect on the rows cannot reach the table \
                     provider as a filter",
                    other.display()
                );
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    Ok(result)
}

/// Build a plan that reports no rows affected, for a DELETE or an UPDATE that
/// matches no row. `schema` is the output schema of the statement, one `count`
/// column of type `UInt64`.
fn zero_rows_affected_exec(schema: Arc<Schema>) -> Result<Arc<dyn ExecutionPlan>> {
    let count = Arc::new(UInt64Array::from(vec![0_u64])) as ArrayRef;
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![count])?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema,
        None,
    )?)
}

/// Extract filter predicates from a DML input plan (DELETE/UPDATE).
///
/// Walks the logical plan tree and collects Filter predicates and any filters
/// pushed down into TableScan nodes, splitting AND conjunctions into individual expressions.
///
/// For UPDATE...FROM queries involving multiple tables, this function only extracts predicates
/// that reference the target table. Filters from source table scans are excluded to prevent
/// incorrect filter semantics.
///
/// Column qualifiers are stripped so expressions can be evaluated against the TableProvider's
/// schema. Deduplication is performed because filters may appear in both Filter nodes and
/// TableScan.filters when the optimizer performs partial (Inexact) filter pushdown.
///
/// # Parameters
/// - `input`: The logical plan tree to extract filters from (typically a DELETE or UPDATE plan)
/// - `target`: The target table reference to scope filter extraction (prevents multi-table filter leakage)
/// - `allowed_refs`: The target table and its aliases, from [`collect_dml_target_refs`]
///
/// # Returns
/// A vector of unqualified filter expressions that can be passed to the TableProvider for execution.
/// Returns an empty vector if no applicable filters are found.
///
#[allow(clippy::allow_attributes, clippy::mutable_key_type)] // Expr contains Arc with interior mutability but is intentionally used as hash key
fn extract_dml_filters(
    input: &Arc<LogicalPlan>,
    target: &TableReference,
    allowed_refs: &[TableReference],
) -> Result<Vec<Expr>> {
    let mut filters = Vec::new();

    input.apply(|node| {
        match node {
            LogicalPlan::Filter(filter) => {
                // Split AND predicates into individual expressions
                for predicate in split_conjunction(&filter.predicate) {
                    if predicate_is_on_target_multi(predicate, allowed_refs)? {
                        filters.push(predicate.clone());
                    }
                }
            }
            LogicalPlan::TableScan(TableScan {
                table_name,
                filters: scan_filters,
                ..
            }) => {
                // Only extract filters from the target table scan.
                // This prevents incorrect filter extraction in UPDATE...FROM scenarios
                // where multiple table scans may have filters.
                if table_name.resolved_eq(target) {
                    for filter in scan_filters {
                        filters.extend(split_conjunction(filter).into_iter().cloned());
                    }
                }
            }
            // Plans without filter information
            LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::Extension(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::MaterializedCte(_) => {
                // No filters to extract from leaf/meta plans
            }
            // Plans with inputs (may contain filters in children)
            LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::AsOfJoin(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Subquery(_) => {
                // Filter information may appear in child nodes; continue traversal
                // to extract filters from Filter/TableScan nodes deeper in the plan
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    // Strip qualifiers and deduplicate. This ensures:
    // 1. Only target-table predicates are retained from Filter nodes
    // 2. Qualifiers stripped for TableProvider compatibility
    // 3. Duplicates removed (from Filter nodes + TableScan.filters)
    //
    // Deduplication is necessary because filters may appear in both Filter nodes
    // and TableScan.filters when the optimizer performs partial (Inexact) pushdown.
    let num_filters = filters.len();
    let mut seen_filters = HashSet::with_capacity(num_filters);
    filters.into_iter().try_fold(
        Vec::with_capacity(num_filters),
        |mut deduped, filter| {
            let unqualified = strip_column_qualifiers(filter).map_err(|e| {
                e.context(format!(
                    "Failed to strip column qualifiers for DML filter on table '{target}'"
                ))
            })?;
            if seen_filters.insert(unqualified.clone()) {
                deduped.push(unqualified);
            }
            Ok(deduped)
        },
    )
}

/// Determine whether a predicate references only columns from the target table
/// or its aliases.
///
/// Columns may be qualified with the target table name or any of its aliases.
/// Unqualified columns are also accepted as they implicitly belong to the target table.
fn predicate_is_on_target_multi(
    expr: &Expr,
    allowed_refs: &[TableReference],
) -> Result<bool> {
    let mut columns = HashSet::new();
    expr_to_columns(expr, &mut columns)?;

    // Short-circuit on first mismatch: returns false if any column references a table not in allowed_refs.
    // Columns are accepted if:
    // 1. They are unqualified (no relation specified), OR
    // 2. Their relation matches one of the allowed table references using resolved equality
    Ok(!columns.iter().any(|column| {
        column.relation.as_ref().is_some_and(|relation| {
            !allowed_refs
                .iter()
                .any(|allowed| relation.resolved_eq(allowed))
        })
    }))
}

/// Strip table qualifiers from column references in an expression.
/// This is needed because DML filter expressions contain qualified column names
/// (e.g., "table.column") but the TableProvider's schema only has simple names.
fn strip_column_qualifiers(expr: Expr) -> Result<Expr> {
    expr.transform(|e| {
        if let Expr::Column(col) = &e
            && col.relation.is_some()
        {
            // Strip the qualifier
            return Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                col.name.clone(),
            ))));
        }
        Ok(Transformed::no(e))
    })
    .map(|t| t.data)
}

/// Extract column assignments from an UPDATE input plan.
/// For UPDATE statements, the SQL planner encodes assignments as a projection
/// over the source table. This function extracts column name and expression pairs
/// from the projection. Column qualifiers are stripped from the expressions.
///
fn extract_update_assignments(input: &Arc<LogicalPlan>) -> Result<Vec<(String, Expr)>> {
    // The UPDATE input plan structure is:
    // Projection(updated columns as expressions with aliases)
    //   Filter(optional WHERE clause)
    //     TableScan
    //
    // Each projected expression has an alias matching the column name
    let mut assignments = Vec::new();

    // Find the top-level projection
    if let LogicalPlan::Projection(projection) = input.as_ref() {
        for expr in &projection.expr {
            if let Expr::Alias(alias) = expr {
                // The alias name is the column name being updated
                // The inner expression is the new value
                let column_name = alias.name.clone();
                // Only include if it's not just a column reference to itself
                // (those are columns that aren't being updated)
                if !is_identity_assignment(&alias.expr, &column_name) {
                    // Strip qualifiers from the assignment expression
                    let stripped_expr = strip_column_qualifiers((*alias.expr).clone())?;
                    assignments.push((column_name, stripped_expr));
                }
            }
        }
    } else {
        // Try to find projection deeper in the plan
        input.apply(|node| {
            if let LogicalPlan::Projection(projection) = node {
                for expr in &projection.expr {
                    if let Expr::Alias(alias) = expr {
                        let column_name = alias.name.clone();
                        if !is_identity_assignment(&alias.expr, &column_name) {
                            let stripped_expr =
                                strip_column_qualifiers((*alias.expr).clone())?;
                            assignments.push((column_name, stripped_expr));
                        }
                    }
                }
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }

    Ok(assignments)
}

/// Check if an assignment is an identity assignment (column = column)
/// These are columns that are not being modified in the UPDATE
fn is_identity_assignment(expr: &Expr, column_name: &str) -> bool {
    match expr {
        Expr::Column(col) => col.name == column_name,
        _ => false,
    }
}

/// Check if window bounds are valid after schema information is available, and
/// window_frame bounds are casted to the corresponding column type.
/// queries like:
/// OVER (ORDER BY a RANGES BETWEEN 3 PRECEDING AND 5 PRECEDING)
/// OVER (ORDER BY a RANGES BETWEEN INTERVAL '3 DAY' PRECEDING AND '5 DAY' PRECEDING)  are rejected
pub fn is_window_frame_bound_valid(window_frame: &WindowFrame) -> bool {
    match (&window_frame.start_bound, &window_frame.end_bound) {
        (WindowFrameBound::Following(_), WindowFrameBound::Preceding(_))
        | (WindowFrameBound::Following(_), WindowFrameBound::CurrentRow)
        | (WindowFrameBound::CurrentRow, WindowFrameBound::Preceding(_)) => false,
        (WindowFrameBound::Preceding(lhs), WindowFrameBound::Preceding(rhs)) => {
            !rhs.is_null() && (lhs.is_null() || (lhs >= rhs))
        }
        (WindowFrameBound::Following(lhs), WindowFrameBound::Following(rhs)) => {
            !lhs.is_null() && (rhs.is_null() || (lhs <= rhs))
        }
        _ => true,
    }
}

/// Create a window expression with a name from a logical expression
///
/// See [`create_physical_expr`] for details on the `planning_ctx` argument.
pub fn create_window_expr_with_name(
    e: &Expr,
    name: impl Into<String>,
    logical_schema: &DFSchema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<Arc<dyn WindowExpr>> {
    let name = name.into();
    let physical_schema = Arc::clone(logical_schema.inner());
    match e {
        Expr::WindowFunction(window_fun) => {
            let WindowFunction {
                fun,
                params:
                    WindowFunctionParams {
                        args,
                        partition_by,
                        order_by,
                        window_frame,
                        null_treatment,
                        distinct,
                        filter,
                    },
            } = window_fun.as_ref();
            let physical_args = create_physical_exprs(
                args,
                logical_schema,
                execution_props,
                planning_ctx,
            )?;
            let partition_by = create_physical_exprs(
                partition_by,
                logical_schema,
                execution_props,
                planning_ctx,
            )?;
            let order_by = create_physical_sort_exprs(
                order_by,
                logical_schema,
                execution_props,
                planning_ctx,
            )?;

            if !is_window_frame_bound_valid(window_frame) {
                return plan_err!(
                    "Invalid window frame: start bound ({}) cannot be larger than end bound ({})",
                    window_frame.start_bound,
                    window_frame.end_bound
                );
            }

            let window_frame = Arc::new(window_frame.clone());
            let ignore_nulls = null_treatment.unwrap_or(NullTreatment::RespectNulls)
                == NullTreatment::IgnoreNulls;
            let physical_filter = filter
                .as_ref()
                .map(|f| {
                    create_physical_expr(f, logical_schema, execution_props, planning_ctx)
                })
                .transpose()?;

            windows::create_window_expr(
                fun,
                name,
                &physical_args,
                &partition_by,
                &order_by,
                window_frame,
                physical_schema,
                ignore_nulls,
                *distinct,
                physical_filter,
            )
        }
        other => plan_err!("Invalid window expression '{other:?}'"),
    }
}

/// Create a window expression from a logical expression or an alias
///
/// See [`create_physical_expr`] for details on the `planning_ctx` argument.
pub fn create_window_expr(
    e: &Expr,
    logical_schema: &DFSchema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
) -> Result<Arc<dyn WindowExpr>> {
    // unpack aliased logical expressions, e.g. "sum(col) over () as total"
    let (name, e) = match e {
        Expr::Alias(alias) => (
            alias.name.clone(),
            alias.expr.as_ref().clone().unalias_nested().data,
        ),
        _ => (e.schema_name().to_string(), e.clone()),
    };
    create_window_expr_with_name(&e, name, logical_schema, execution_props, planning_ctx)
}

type AggregateExprWithOptionalArgs = (
    Arc<AggregateFunctionExpr>,
    // The filter clause, if any
    Option<Arc<dyn PhysicalExpr>>,
    // Expressions in the ORDER BY clause
    Vec<PhysicalSortExpr>,
);

/// Create an aggregate expression with a name from a logical expression
#[deprecated(since = "54.0.0", note = "use LoweredAggregateBuilder")]
pub fn create_aggregate_expr_with_name_and_maybe_filter(
    e: &Expr,
    name: Option<String>,
    human_display: String,
    logical_input_schema: &DFSchema,
    physical_input_schema: &Schema,
    execution_props: &ExecutionProps,
) -> Result<AggregateExprWithOptionalArgs> {
    let planning_ctx = PhysicalPlanningContext::default();
    let mut builder = LoweredAggregateBuilder::new(
        e,
        logical_input_schema,
        physical_input_schema,
        execution_props,
        &planning_ctx,
    )
    .with_human_display(human_display);

    if let Some(name) = name {
        builder = builder.with_name(name);
    }

    builder.build().map(lowered_aggregate_to_tuple)
}

/// Create an aggregate expression from a logical expression or an alias
#[deprecated(since = "54.0.0", note = "use LoweredAggregateBuilder")]
pub fn create_aggregate_expr_and_maybe_filter(
    e: &Expr,
    logical_input_schema: &DFSchema,
    physical_input_schema: &Schema,
    execution_props: &ExecutionProps,
) -> Result<AggregateExprWithOptionalArgs> {
    // Preserve the pre-builder behavior for callers that still use this helper:
    // use a single display string and do not attach a separate display alias.
    let (name, human_display, e) = match e {
        Expr::Alias(alias) => (
            Some(alias.name.clone()),
            e.human_display().to_string(),
            e.clone(),
        ),
        Expr::AggregateFunction(_) => (
            Some(e.schema_name().to_string()),
            e.human_display().to_string(),
            e.clone(),
        ),
        _ => (None, String::default(), e.clone()),
    };

    let planning_ctx = PhysicalPlanningContext::default();
    let mut builder = LoweredAggregateBuilder::new(
        &e,
        logical_input_schema,
        physical_input_schema,
        execution_props,
        &planning_ctx,
    )
    .with_human_display(human_display);

    if let Some(name) = name {
        builder = builder.with_name(name);
    }

    builder.build().map(lowered_aggregate_to_tuple)
}

fn lowered_aggregate_to_tuple(
    lowered: LoweredAggregate,
) -> AggregateExprWithOptionalArgs {
    (lowered.aggregate, lowered.filter, lowered.order_bys)
}

impl DefaultPhysicalPlanner {
    /// Handles capturing the various plans for EXPLAIN queries
    ///
    /// Returns
    /// Some(plan) if optimized, and None if logical_plan was not an
    /// explain (and thus needs to be optimized as normal)
    async fn handle_explain_or_analyze(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let execution_plan = match logical_plan {
            LogicalPlan::Explain(e) => self.handle_explain(e, session_state).await?,
            LogicalPlan::Analyze(a) => self.handle_analyze(a, session_state).await?,
            _ => return Ok(None),
        };
        Ok(Some(execution_plan))
    }

    /// Planner for `LogicalPlan::Explain`
    async fn handle_explain(
        &self,
        e: &Explain,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use PlanType::*;
        let mut stringified_plans = vec![];

        let config = &session_state.config_options().explain;
        let explain_format = &e.explain_format;
        // Statement-level override wins over session config for show_statistics.
        let show_statistics = e.show_statistics.unwrap_or(config.show_statistics);
        let statistics_registry = session_state
            .statistics_registry()
            .cloned()
            .unwrap_or_default();

        if !e.logical_optimization_succeeded {
            return Ok(Arc::new(ExplainExec::new(
                Arc::clone(e.schema.inner()),
                e.stringified_plans.clone(),
                true,
            )));
        }

        match explain_format {
            ExplainFormat::Indent => { /* fall through */ }
            ExplainFormat::Tree => {
                // Tree render does not try to explain errors,
                let physical_plan = self
                    .create_initial_plan(e.plan.as_ref(), session_state)
                    .await?;

                let optimized_plan = self.optimize_physical_plan(
                    physical_plan,
                    session_state,
                    |_plan, _optimizer| {},
                )?;

                stringified_plans.push(StringifiedPlan::new(
                    FinalPhysicalPlan,
                    displayable(optimized_plan.as_ref())
                        .set_tree_maximum_render_width(config.tree_maximum_render_width)
                        .set_show_equivalences(config.show_equivalences)
                        .tree_render()
                        .to_string(),
                ));
            }
            ExplainFormat::PostgresJSON => {
                stringified_plans.push(StringifiedPlan::new(
                    FinalLogicalPlan,
                    e.plan.display_pg_json().to_string(),
                ));
            }
            ExplainFormat::Graphviz => {
                stringified_plans.push(StringifiedPlan::new(
                    FinalLogicalPlan,
                    e.plan.display_graphviz().to_string(),
                ));
            }
        }

        if !stringified_plans.is_empty() {
            return Ok(Arc::new(ExplainExec::new(
                Arc::clone(e.schema.inner()),
                stringified_plans,
                e.verbose,
            )));
        }

        // The indent mode is quite sophisticated, and handles quite a few
        // different cases / options for displaying the plan.
        if !config.physical_plan_only {
            stringified_plans.clone_from(&e.stringified_plans);
            if e.logical_optimization_succeeded {
                stringified_plans.push(e.plan.to_stringified(FinalLogicalPlan));
            }
        }

        if !config.logical_plan_only && e.logical_optimization_succeeded {
            let render_indent =
                |plan: &dyn ExecutionPlan, show_statistics: bool, show_schema: bool| {
                    displayable(plan)
                        .set_show_statistics(show_statistics)
                        .set_statistics_registry(statistics_registry.clone())
                        .set_show_schema(show_schema)
                        .set_show_equivalences(config.show_equivalences)
                        .indent(e.verbose)
                        .to_string()
                };
            match self
                .create_initial_plan(e.plan.as_ref(), session_state)
                .await
            {
                Ok(input) => {
                    // Include statistics / schema if enabled
                    stringified_plans.push(StringifiedPlan::new(
                        InitialPhysicalPlan,
                        render_indent(
                            input.as_ref(),
                            show_statistics,
                            config.show_schema,
                        ),
                    ));

                    // Show statistics + schema in verbose output even if not
                    // explicitly requested
                    if e.verbose {
                        if !show_statistics {
                            stringified_plans.push(StringifiedPlan::new(
                                InitialPhysicalPlanWithStats,
                                render_indent(input.as_ref(), true, false),
                            ));
                        }
                        if !config.show_schema {
                            stringified_plans.push(StringifiedPlan::new(
                                InitialPhysicalPlanWithSchema,
                                // Schema only: statistics are off, so this
                                // renders without the registry.
                                displayable(input.as_ref())
                                    .set_show_schema(true)
                                    .indent(e.verbose)
                                    .to_string(),
                            ));
                        }
                    }

                    let optimized_plan = self.optimize_physical_plan(
                        input,
                        session_state,
                        |plan, optimizer| {
                            let optimizer_name = optimizer.name().to_string();
                            let plan_type = OptimizedPhysicalPlan { optimizer_name };
                            stringified_plans.push(StringifiedPlan::new(
                                plan_type,
                                render_indent(plan, show_statistics, config.show_schema),
                            ));
                        },
                    );
                    match optimized_plan {
                        Ok(input) => {
                            // This plan will includes statistics if show_statistics is on
                            stringified_plans.push(StringifiedPlan::new(
                                FinalPhysicalPlan,
                                render_indent(
                                    input.as_ref(),
                                    show_statistics,
                                    config.show_schema,
                                ),
                            ));

                            // Show statistics + schema in verbose output even if not
                            // explicitly requested
                            if e.verbose {
                                if !show_statistics {
                                    stringified_plans.push(StringifiedPlan::new(
                                        FinalPhysicalPlanWithStats,
                                        render_indent(input.as_ref(), true, false),
                                    ));
                                }
                                if !config.show_schema {
                                    stringified_plans.push(StringifiedPlan::new(
                                        FinalPhysicalPlanWithSchema,
                                        // This will include schema if show_schema is on
                                        // and will be set to true if verbose is on
                                        displayable(input.as_ref())
                                            .set_show_schema(true)
                                            .indent(e.verbose)
                                            .to_string(),
                                    ));
                                }
                            }
                        }
                        Err(DataFusionError::Context(optimizer_name, e)) => {
                            let plan_type = OptimizedPhysicalPlan { optimizer_name };
                            stringified_plans
                                .push(StringifiedPlan::new(plan_type, e.to_string()))
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(err) => {
                    stringified_plans.push(StringifiedPlan::new(
                        PhysicalPlanError,
                        err.strip_backtrace(),
                    ));
                }
            }
        }

        Ok(Arc::new(ExplainExec::new(
            Arc::clone(e.schema.inner()),
            stringified_plans,
            e.verbose,
        )))
    }

    async fn handle_analyze(
        &self,
        a: &Analyze,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = self.create_physical_plan(&a.input, session_state).await?;
        let schema = Arc::clone(a.schema.inner());
        let show_statistics = session_state.config_options().explain.show_statistics;
        // Statement-level overrides take precedence over the session config.
        let analyze_level = a
            .analyze_level
            .unwrap_or_else(|| session_state.config_options().explain.analyze_level);
        let metric_types = analyze_level.included_types();
        let analyze_categories = a.analyze_categories.clone().unwrap_or_else(|| {
            session_state
                .config_options()
                .explain
                .analyze_categories
                .clone()
        });
        let metric_categories = match analyze_categories {
            ExplainAnalyzeCategories::All => None,
            ExplainAnalyzeCategories::Only(cats) => Some(cats),
        };
        let statistics_registry = session_state
            .statistics_registry()
            .cloned()
            .unwrap_or_default();
        Ok(Arc::new(
            AnalyzeExec::builder(a.verbose, show_statistics, input, schema)
                .with_metric_types(metric_types)
                .with_metric_categories(metric_categories)
                .with_format(a.format.clone())
                .with_statistics_registry(statistics_registry)
                .build(),
        ))
    }

    /// Optimize a physical plan by applying each physical optimizer,
    /// calling observer(plan, optimizer after each one)
    ///
    /// # Materialized CTEs
    ///
    /// A [`MaterializedCteScanExec`] is a leaf, and the CTE body is not its
    /// child, so this function copies the properties of the body to the scan:
    ///
    /// 1. Each scan is bound to the buffer of its [`MaterializedCteExec`].
    /// 2. Each body is optimized one time, on its own, after the bodies that
    ///    it reads or defines. It is optimized as the child of a
    ///    [`MaterializedCteExec`], as in the full plan. A
    ///    [`MaterializedCteExec`] puts no requirement on its body, so this
    ///    plan of the body does not depend on the rest of the plan.
    /// 3. Each scan gets the statistics, the partition count, the output
    ///    ordering and the hash partitioning of its optimized body.
    /// 4. The rest of the plan is optimized. The optimized bodies are hidden
    ///    from the optimizers in this step, so they are not changed, and the
    ///    properties of the scans stay true.
    ///
    /// The observer sees only the rules of step 4. In the plans that it sees,
    /// each body is shown as a child of a `FrozenMaterializedCteExec`, a
    /// node that exists only during this step.
    pub fn optimize_physical_plan<F>(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        session_state: &dyn Session,
        mut observer: F,
    ) -> Result<Arc<dyn ExecutionPlan>>
    where
        F: FnMut(&dyn ExecutionPlan, &dyn PhysicalOptimizerRule),
    {
        let mut observer =
            |plan: &Arc<dyn ExecutionPlan>, optimizer: &dyn PhysicalOptimizerRule| {
                observer(plan.as_ref(), optimizer)
            };
        self.optimize_physical_plan_with_observer(
            plan,
            session_state,
            Some(&mut observer),
        )
    }

    /// See [`Self::optimize_physical_plan`]. Without an observer, the plans
    /// to show are not made.
    fn optimize_physical_plan_with_observer(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        session_state: &dyn Session,
        mut observer: Option<&mut OptimizerObserver>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let ctes = materialized_ctes(&plan)?;
        let plan = bind_materialized_cte_scans(plan, &ctes)?;
        if ctes.is_empty() {
            return match observer {
                Some(observer) => {
                    self.run_physical_optimizers(plan, session_state, observer)
                }
                None => self.run_physical_optimizers(plan, session_state, &mut |_, _| {}),
            };
        }
        let ctes = materialized_ctes(&plan)?;
        let statistics_context = match session_state.statistics_registry() {
            Some(registry) => StatisticsContext::new_with_registry(registry.clone()),
            None => StatisticsContext::new(),
        };

        let mut bodies = HashMap::new();
        for id in materialized_cte_order(&ctes)? {
            let cte = as_materialized_cte(&ctes[&id])?;
            let body = freeze_materialized_ctes(Arc::clone(cte.body()), &bodies)?;
            let empty = Arc::new(EmptyExec::new(body.schema()));
            let alone: Arc<dyn ExecutionPlan> = Arc::new(MaterializedCteExec::new(
                body,
                empty,
                Arc::clone(cte.buffer()),
            ));
            let optimized =
                self.run_physical_optimizers(alone, session_state, &mut |_, _| {})?;
            let optimized = as_materialized_cte(&optimized)?.body();
            let optimized = thaw_materialized_ctes(Arc::clone(optimized))?;
            let statistics =
                statistics_context.compute(optimized.as_ref(), &StatisticsArgs::new())?;
            let partition_statistics =
                (0..optimized.output_partitioning().partition_count())
                    .map(|partition| {
                        let args = StatisticsArgs::new().with_partition(Some(partition));
                        statistics_context.compute(optimized.as_ref(), &args)
                    })
                    .collect::<Result<_>>()?;
            bodies.insert(
                id,
                OptimizedCteBody {
                    plan: optimized,
                    statistics,
                    partition_statistics,
                },
            );
        }

        let plan = freeze_materialized_ctes(plan, &bodies)?;
        let mut show_plan =
            |plan: &Arc<dyn ExecutionPlan>, optimizer: &dyn PhysicalOptimizerRule| {
                let Some(observer) = observer.as_mut() else {
                    return;
                };
                match show_frozen_materialized_ctes(plan) {
                    Ok(shown) => observer(&shown, optimizer),
                    Err(_) => observer(plan, optimizer),
                }
            };
        let optimized =
            self.run_physical_optimizers(plan, session_state, &mut show_plan)?;
        let optimized = thaw_materialized_ctes(optimized)?;
        register_materialized_ctes(&optimized)?;
        Ok(optimized)
    }

    /// Apply each physical optimizer to `plan`, and call `observer` with the
    /// plan after each one.
    fn run_physical_optimizers(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        session_state: &dyn Session,
        observer: &mut OptimizerObserver,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let optimizers = session_state.physical_optimizers();
        debug!(
            "Input physical plan:\n{}\n",
            displayable(plan.as_ref()).indent(false)
        );
        debug!(
            "Detailed input physical plan:\n{}",
            displayable(plan.as_ref()).indent(true)
        );

        // This runs once before any optimization,
        // to verify that the plan fulfills the base requirements.
        InvariantChecker(InvariantLevel::Always).check(&plan)?;

        let mut new_plan = Arc::clone(&plan);
        let optimizer_context = SessionOptimizerContext::new(session_state);
        for optimizer in optimizers {
            let before_schema = new_plan.schema();
            new_plan = optimizer
                .optimize_with_context(new_plan, &optimizer_context)
                .map_err(|e| {
                    DataFusionError::Context(optimizer.name().to_string(), Box::new(e))
                })?;

            // This only checks the schema in release build, and performs additional checks in debug mode.
            OptimizationInvariantChecker::new(optimizer)
                .check(&new_plan, &before_schema)?;

            debug!(
                "Optimized physical plan by {}:\n{}\n",
                optimizer.name(),
                displayable(new_plan.as_ref()).indent(false)
            );
            observer(&new_plan, optimizer.as_ref())
        }

        // This runs once after all optimizer runs are complete, including
        // rules appended by the user, to verify that the plan is executable.
        let optimizer_options = &session_state.config_options().optimizer;
        if let Err(e) = check_plan_tree_sanity(&new_plan, optimizer_options) {
            return Err(sanity_check_error(
                e,
                &new_plan,
                plan,
                optimizers,
                &optimizer_context,
            ));
        }

        debug!(
            "Optimized physical plan:\n{}\n",
            displayable(new_plan.as_ref()).indent(false)
        );

        // Don't print new_plan directly, as that may overflow the stack.
        // For example:
        // thread 'tokio-runtime-worker' has overflowed its stack
        // fatal runtime error: stack overflow, aborting
        debug!(
            "Detailed optimized physical plan:\n{}\n",
            displayable(new_plan.as_ref()).indent(true)
        );
        Ok(new_plan)
    }

    /// Build physical plans for scalar subqueries and assign each an ordinal
    /// `SubqueryIndex`. Returns the links (plan + index) and a map from logical
    /// `Subquery` to its index.
    async fn plan_scalar_subqueries(
        &self,
        subqueries: Vec<Subquery>,
        session_state: &dyn Session,
    ) -> Result<(Vec<ScalarSubqueryLink>, DFHashMap<Subquery, SubqueryIndex>)> {
        let mut links = Vec::with_capacity(subqueries.len());
        let mut index_map = DFHashMap::with_capacity(subqueries.len());
        for sq in subqueries {
            // Callers deduplicate, but guard against accidental double-planning.
            if index_map.contains_key(&sq) {
                continue;
            }
            let physical_plan = self
                .create_initial_plan(&sq.subquery, session_state)
                .await?;
            let index = SubqueryIndex::new(links.len());
            links.push(ScalarSubqueryLink {
                plan: physical_plan,
                index,
            });
            index_map.insert(sq, index);
        }
        Ok((links, index_map))
    }

    fn create_project_physical_exec_with_props(
        &self,
        execution_props: &ExecutionProps,
        planning_ctx: &PhysicalPlanningContext,
        input_exec: Arc<dyn ExecutionPlan>,
        input: &Arc<LogicalPlan>,
        expr: &[Expr],
        output_schema: &DFSchema,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_logical_schema = input.as_ref().schema();
        let input_physical_schema = input_exec.schema();
        let physical_exprs = expr
            .iter()
            .map(|e| {
                // For projections, SQL planner and logical plan builder may convert user
                // provided expressions into logical Column expressions if their results
                // are already provided from the input plans. Because we work with
                // qualified columns in logical plane, derived columns involve operators or
                // functions will contain qualifiers as well. This will result in logical
                // columns with names like `SUM(t1.c1)`, `t1.c1 + t1.c2`, etc.
                //
                // If we run these logical columns through physical_name function, we will
                // get physical names with column qualifiers, which violates DataFusion's
                // field name semantics. To account for this, we need to derive the
                // physical name from physical input instead.
                //
                // This depends on the invariant that logical schema field index MUST match
                // with physical schema field index.
                let physical_name = if let Expr::Column(col) = e {
                    match input_logical_schema.index_of_column(col) {
                        Ok(idx) => {
                            // index physical field using logical field index
                            Ok(input_exec.schema().field(idx).name().to_string())
                        }
                        // logical column is not a derived column, safe to pass along to
                        // physical_name
                        Err(_) => physical_name(e),
                    }
                } else {
                    physical_name(e)
                };

                let physical_expr = create_physical_expr(
                    e,
                    input_logical_schema,
                    execution_props,
                    planning_ctx,
                );

                tuple_err((physical_expr, physical_name))
            })
            .collect::<Result<Vec<_>>>()?;

        let num_input_columns = input_exec.schema().fields().len();

        match self.try_plan_async_exprs(
            num_input_columns,
            PlannedExprResult::ExprWithName(physical_exprs),
            input_physical_schema.as_ref(),
        )? {
            PlanAsyncExpr::Sync(PlannedExprResult::ExprWithName(physical_exprs)) => {
                let proj_exprs: Vec<ProjectionExpr> = physical_exprs
                    .into_iter()
                    .map(|(expr, alias)| ProjectionExpr { expr, alias })
                    .collect();
                Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
                    proj_exprs,
                    input_exec,
                    output_schema.as_arrow(),
                )?))
            }
            PlanAsyncExpr::Async(
                async_map,
                PlannedExprResult::ExprWithName(physical_exprs),
            ) => {
                let async_exec =
                    AsyncFuncExec::try_new(async_map.async_exprs, input_exec)?;
                let proj_exprs: Vec<ProjectionExpr> = physical_exprs
                    .into_iter()
                    .map(|(expr, alias)| ProjectionExpr { expr, alias })
                    .collect();
                let new_proj_exec = ProjectionExec::try_new_with_schema_metadata(
                    proj_exprs,
                    Arc::new(async_exec),
                    output_schema.as_arrow(),
                )?;
                Ok(Arc::new(new_proj_exec))
            }
            _ => internal_err!("Unexpected PlanAsyncExpressions variant"),
        }
    }

    fn try_plan_async_exprs(
        &self,
        num_input_columns: usize,
        physical_expr: PlannedExprResult,
        schema: &Schema,
    ) -> Result<PlanAsyncExpr> {
        let mut async_map = AsyncMapper::new(num_input_columns);
        match &physical_expr {
            PlannedExprResult::ExprWithName(exprs) => {
                exprs
                    .iter()
                    .try_for_each(|(expr, _)| async_map.find_references(expr, schema))?;
            }
            PlannedExprResult::Expr(exprs) => {
                exprs
                    .iter()
                    .try_for_each(|expr| async_map.find_references(expr, schema))?;
            }
        }

        if async_map.is_empty() {
            return Ok(PlanAsyncExpr::Sync(physical_expr));
        }

        let new_exprs = match physical_expr {
            PlannedExprResult::ExprWithName(exprs) => PlannedExprResult::ExprWithName(
                exprs
                    .iter()
                    .map(|(expr, column_name)| {
                        let new_expr = Arc::clone(expr)
                            .transform_up(|e| Ok(async_map.map_expr(e)))?;
                        Ok((new_expr.data, column_name.to_string()))
                    })
                    .collect::<Result<_>>()?,
            ),
            PlannedExprResult::Expr(exprs) => PlannedExprResult::Expr(
                exprs
                    .iter()
                    .map(|expr| {
                        let new_expr = Arc::clone(expr)
                            .transform_up(|e| Ok(async_map.map_expr(e)))?;
                        Ok(new_expr.data)
                    })
                    .collect::<Result<_>>()?,
            ),
        };
        // rewrite the projection's expressions in terms of the columns with the result of async evaluation
        Ok(PlanAsyncExpr::Async(async_map, new_exprs))
    }
}

#[derive(Debug)]
enum PlannedExprResult {
    ExprWithName(Vec<(Arc<dyn PhysicalExpr>, String)>),
    Expr(Vec<Arc<dyn PhysicalExpr>>),
}

#[derive(Debug)]
enum PlanAsyncExpr {
    Sync(PlannedExprResult),
    Async(AsyncMapper, PlannedExprResult),
}

fn tuple_err<T, R>(value: (Result<T>, Result<R>)) -> Result<(T, R)> {
    match value {
        (Ok(e), Ok(e1)) => Ok((e, e1)),
        (Err(e), Ok(_)) => Err(e),
        (Ok(_), Err(e1)) => Err(e1),
        (Err(e), Err(_)) => Err(e),
    }
}

/// Adds context to an error from the final [`check_plan_tree_sanity`].
///
/// `EnsureRequirements` makes the order and distribution requirements hold,
/// and every rule after it must keep them. When they do not hold for
/// `final_plan`, the context names the rule that broke this contract: either
/// `EnsureRequirements` itself, or the rule after which the requirements
/// stopped holding. To find it, `optimizers` run again from `input_plan`, so
/// planning that succeeds keeps no intermediate plans.
fn sanity_check_error(
    error: DataFusionError,
    final_plan: &Arc<dyn ExecutionPlan>,
    input_plan: Arc<dyn ExecutionPlan>,
    optimizers: &[Arc<dyn PhysicalOptimizerRule + Send + Sync>],
    optimizer_context: &dyn PhysicalOptimizerContext,
) -> DataFusionError {
    const SANITY_CHECK: &str = "SanityCheckPlan";
    let plain_error =
        |error| DataFusionError::Context(SANITY_CHECK.to_string(), Box::new(error));
    if input_requirements_hold(final_plan) {
        // The error is about unbounded inputs or another invariant.
        return plain_error(error);
    }

    let ensure_requirements = EnsureRequirements::new();
    let enforced = optimizers
        .iter()
        .rposition(|rule| rule.name() == ensure_requirements.name());
    // Plans before `EnsureRequirements` need not satisfy the requirements, so
    // only plans from its last run onwards are checked. Without it, every
    // plan is checked, starting with the input plan.
    let first_checked = enforced.unwrap_or(0);
    let mut held = enforced.is_none() && input_requirements_hold(&input_plan);
    let mut broken_by = None;
    let mut plan = input_plan;
    for (idx, rule) in optimizers.iter().enumerate() {
        plan = match rule.optimize_with_context(plan, optimizer_context) {
            Ok(plan) => plan,
            // The rules did not run as they did before, so no rule is named.
            Err(_) => return plain_error(error),
        };
        if idx >= first_checked {
            let holds = input_requirements_hold(&plan);
            if held && !holds {
                broken_by = Some(rule);
            }
            held = holds;
        }
    }
    let context = match (broken_by, enforced) {
        (Some(rule), _) => format!(
            "{SANITY_CHECK}: order and distribution requirements stopped holding \
             after physical optimizer rule '{}'",
            rule.name()
        ),
        (None, Some(_)) => format!(
            "{SANITY_CHECK}: the plan produced by physical optimizer rule '{}' \
             does not satisfy the order and distribution requirements",
            ensure_requirements.name()
        ),
        (None, None) => format!(
            "{SANITY_CHECK}: no physical optimizer rule produced a plan that \
             satisfies the order and distribution requirements"
        ),
    };
    DataFusionError::Context(context, Box::new(error))
}

struct OptimizationInvariantChecker<'a> {
    rule: &'a Arc<dyn PhysicalOptimizerRule + Send + Sync>,
}

impl<'a> OptimizationInvariantChecker<'a> {
    /// Create an [`OptimizationInvariantChecker`] that performs checking per tule.
    pub fn new(rule: &'a Arc<dyn PhysicalOptimizerRule + Send + Sync>) -> Self {
        Self { rule }
    }

    /// Checks that the plan change is permitted, returning an Error if not.
    ///
    /// Conditionally performs schema checks per [PhysicalOptimizerRule::schema_check].
    /// In debug mode, this recursively walks the entire physical plan
    /// and performs [`ExecutionPlan::check_invariants`].
    pub fn check(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        previous_schema: &Arc<Schema>,
    ) -> Result<()> {
        // if the rule is not permitted to change the schema, confirm that it did not change.
        if self.rule.schema_check() {
            is_allowed_schema_change(previous_schema.as_ref(), plan.schema().as_ref())
                .map_err(|e| {
                    e.context(format!(
                        "PhysicalOptimizer rule '{}' failed. Schema mismatch.",
                        self.rule.name(),
                    ))
                })?
        }

        // check invariants per each ExecutionPlan node
        #[cfg(debug_assertions)]
        plan.apply(|node| {
            // Checks for the more permissive `InvariantLevel::Always`.
            // Plans are not guaranteed to be executable after each physical optimizer run.
            node.check_invariants(InvariantLevel::Always).map_err(|e|
                e.context(format!("Invariant for ExecutionPlan node '{}' failed for PhysicalOptimizer rule '{}'", node.name(), self.rule.name()))
            )?;
            Ok(TreeNodeRecursion::Continue)
        })?;

        Ok(())
    }
}

/// Checks if the change from `old` schema to `new` is allowed or not.
///
/// The current implementation only allows nullability of individual fields to change
/// from 'nullable' to 'not nullable'. This can happen due to physical expressions knowing
/// more about their null-ness than their logical counterparts.
/// This change is allowed because for any field the non-nullable domain `F` is a strict subset
/// of the nullable domain `F ∪ { NULL }`. A physical schema that guarantees a stricter subset
/// of values will not violate any assumptions made based on the less strict schema.
fn is_allowed_schema_change(old: &Schema, new: &Schema) -> Result<()> {
    if new.metadata != old.metadata {
        return internal_err!(
            "Schema metadata mismatch: Expected original metadata: {:?}, got metadata: {:?}",
            old.metadata,
            new.metadata
        );
    }

    if new.fields.len() != old.fields.len() {
        return internal_err!(
            "Schema field mismatch: Expected original field count: {}, got field count: {}",
            old.fields.len(),
            new.fields.len()
        );
    }

    let new_fields = new.fields.iter().map(|f| f.as_ref());
    let old_fields = old.fields.iter().map(|f| f.as_ref());
    old_fields
        .zip(new_fields)
        .try_for_each(|(old, new)| is_allowed_field_change(old, new))
}

fn is_allowed_field_change(old_field: &Field, new_field: &Field) -> Result<()> {
    if new_field.name() == old_field.name()
        && new_field.data_type() == old_field.data_type()
        && new_field.metadata() == old_field.metadata()
        && (new_field.is_nullable() == old_field.is_nullable()
            || !new_field.is_nullable())
    {
        Ok(())
    } else {
        internal_err!(
            "Schema field unallowed change: old field: {:?}, new field: {:?}",
            old_field,
            new_field
        )
    }
}

/// Check [`ExecutionPlan`] invariants per [`InvariantLevel`].
struct InvariantChecker(InvariantLevel);

impl InvariantChecker {
    /// Checks that the plan is executable, returning an Error if not.
    pub fn check(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
        // check invariants per each ExecutionPlan node
        plan.apply(|node| {
            node.check_invariants(self.0).map_err(|e| {
                e.context(format!(
                    "Invariant for ExecutionPlan node '{}' failed",
                    node.name()
                ))
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::fmt::{self, Debug};
    use std::mem::size_of_val;
    use std::ops::{BitAnd, Not};
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

    use super::*;
    use crate::datasource::MemTable;
    use crate::datasource::file_format::options::CsvReadOptions;
    use crate::physical_plan::{
        DisplayAs, DisplayFormatType, Partitioning, PlanProperties,
        SendableRecordBatchStream, expressions,
    };
    use crate::prelude::{SessionConfig, SessionContext};
    use crate::test_util::{scan_empty, scan_empty_with_partitions};

    use crate::execution::context::SessionState;
    use crate::execution::session_state::SessionStateBuilder;
    use crate::logical_expr::UserDefinedLogicalNode;
    use arrow::array::{ArrayRef, DictionaryArray, Int32Array};
    use arrow::datatypes::{DataType, Field, Int32Type};
    use arrow_schema::{FieldRef, SchemaRef};
    use datafusion_catalog::CatalogProviderList;
    use datafusion_common::Statistics;
    use datafusion_common::config::{ConfigOptions, TableOptions};
    use datafusion_common::{
        DFSchemaRef, ScalarValue, SplitPoint, TableReference, ToDFSchema as _,
        assert_batches_eq, assert_contains,
    };
    use datafusion_execution::TaskContext;
    use datafusion_execution::runtime_env::RuntimeEnv;
    use datafusion_expr::builder::subquery_alias;
    use datafusion_expr::dml::MergeIntoClause;
    use datafusion_expr::expr::AggregateFunctionParams;
    use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
    use datafusion_expr::registry::ExtensionTypeRegistryRef;
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, ExprFunctionExt, HigherOrderUDF,
        LogicalPlanBuilder, Partitioning as LogicalPartitioning, RangePartitioning,
        ScalarUDF, Signature, TableSource, UserDefinedLogicalNodeCore, Volatility,
        WindowFunctionDefinition, WindowUDF, col, lit, scalar_subquery,
    };
    use datafusion_functions_aggregate::count::{count_all, count_udaf};
    use datafusion_functions_aggregate::expr_fn::sum;
    use datafusion_physical_expr::EquivalenceProperties;
    use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion_physical_plan::operator_statistics::StatisticsRegistry;
    use datafusion_physical_plan::statistics::StatisticsArgs;
    use datafusion_physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
    use datafusion_session::QueryPlanner;
    use parking_lot::Mutex as SyncMutex;

    /// Records the root statistics computed with the shared statistics context
    #[derive(Debug)]
    struct ContextCheckingRule {
        recorded: Arc<SyncMutex<Vec<Arc<Statistics>>>>,
    }

    impl PhysicalOptimizerRule for ContextCheckingRule {
        fn optimize(
            &self,
            plan: Arc<dyn ExecutionPlan>,
            _config: &ConfigOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(plan)
        }

        fn optimize_with_context(
            &self,
            plan: Arc<dyn ExecutionPlan>,
            context: &dyn PhysicalOptimizerContext,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            assert!(context.statistics_registry().is_some());
            let statistics_context = context
                .statistics_context()
                .expect("the planner shares a statistics context");
            let statistics =
                statistics_context.compute_arc(&plan, &StatisticsArgs::new())?;
            self.recorded.lock().push(statistics);
            Ok(plan)
        }

        fn name(&self) -> &str {
            "context_checking_rule"
        }

        fn schema_check(&self) -> bool {
            true
        }
    }

    #[derive(Debug)]
    struct TestQueryPlanner {
        invoked: Arc<AtomicBool>,
    }

    #[async_trait]
    impl QueryPlanner for TestQueryPlanner {
        async fn create_physical_plan(
            &self,
            logical_plan: &LogicalPlan,
            session: &dyn Session,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.invoked.store(true, AtomicOrdering::Relaxed);
            DefaultPhysicalPlanner::default()
                .create_physical_plan(logical_plan, session)
                .await
        }
    }

    struct TestSession {
        inner: SessionState,
        query_planner: Arc<dyn QueryPlanner + Send + Sync>,
    }

    #[async_trait]
    impl Session for TestSession {
        fn session_id(&self) -> &str {
            self.inner.session_id()
        }

        fn config(&self) -> &SessionConfig {
            self.inner.config()
        }

        fn catalog_list(&self) -> Arc<dyn CatalogProviderList> {
            Arc::clone(self.inner.catalog_list())
        }

        fn query_planner(&self) -> Arc<dyn QueryPlanner + Send + Sync> {
            Arc::clone(&self.query_planner)
        }

        fn optimize(&self, plan: &LogicalPlan) -> Result<LogicalPlan> {
            self.inner.optimize(plan)
        }

        fn physical_optimizers(&self) -> &[Arc<dyn PhysicalOptimizerRule + Send + Sync>] {
            self.inner.physical_optimizers()
        }

        fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
            self.inner.statistics_registry()
        }

        async fn create_physical_plan(
            &self,
            logical_plan: &LogicalPlan,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let logical_plan = self.optimize(logical_plan)?;
            self.query_planner()
                .create_physical_plan(&logical_plan, self)
                .await
        }

        fn create_physical_expr(
            &self,
            expr: Expr,
            df_schema: &DFSchema,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Session::create_physical_expr(&self.inner, expr, df_schema)
        }

        fn scalar_functions(&self) -> &HashMap<String, Arc<ScalarUDF>> {
            Session::scalar_functions(&self.inner)
        }

        fn higher_order_functions(&self) -> &HashMap<String, Arc<HigherOrderUDF>> {
            Session::higher_order_functions(&self.inner)
        }

        fn aggregate_functions(&self) -> &HashMap<String, Arc<AggregateUDF>> {
            Session::aggregate_functions(&self.inner)
        }

        fn window_functions(&self) -> &HashMap<String, Arc<WindowUDF>> {
            Session::window_functions(&self.inner)
        }

        fn extension_type_registry(&self) -> &ExtensionTypeRegistryRef {
            Session::extension_type_registry(&self.inner)
        }

        fn runtime_env(&self) -> &Arc<RuntimeEnv> {
            self.inner.runtime_env()
        }

        fn execution_props(&self) -> &ExecutionProps {
            self.inner.execution_props()
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn table_options(&self) -> &TableOptions {
            self.inner.table_options()
        }

        fn table_options_mut(&mut self) -> &mut TableOptions {
            self.inner.table_options_mut()
        }

        fn task_ctx(&self) -> Arc<TaskContext> {
            self.inner.task_ctx()
        }
    }

    fn make_session_state() -> SessionState {
        let runtime = Arc::new(RuntimeEnv::default());
        let config = SessionConfig::new().with_target_partitions(4);
        let config = config.set_bool("datafusion.optimizer.skip_failed_rules", false);
        SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features()
            .build()
    }

    #[derive(Debug)]
    struct CaptureMergeProvider {
        schema: SchemaRef,
        captured: Mutex<Option<(DFSchemaRef, String, usize)>>,
    }

    #[async_trait]
    impl TableProvider for CaptureMergeProvider {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&[usize]>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(EmptyExec::new(Arc::clone(&self.schema))))
        }

        async fn merge_into(
            &self,
            state: &dyn Session,
            source: Arc<dyn ExecutionPlan>,
            merge_schema: DFSchemaRef,
            on: Expr,
            clauses: Vec<MergeIntoClause>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let physical_on = state.create_physical_expr(on, &merge_schema)?;
            *self.captured.lock().await =
                Some((merge_schema, format!("{physical_on:?}"), clauses.len()));
            Ok(source)
        }
    }

    #[tokio::test]
    async fn merge_into_provider_receives_combined_logical_schema() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let target = Arc::new(CaptureMergeProvider {
            schema: Arc::clone(&schema),
            captured: Mutex::new(None),
        });
        let source = Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![]])?);
        let ctx = SessionContext::new();
        ctx.register_table("target", target.clone())?;
        ctx.register_table("source", source)?;

        ctx.sql(
            "MERGE INTO target AS t USING source AS target ON t.id = target.id \
             WHEN MATCHED AND t.id > target.id THEN DELETE",
        )
        .await?
        .create_physical_plan()
        .await?;

        let captured = target.captured.lock().await;
        let (merge_schema, physical_on, clause_count) =
            captured.as_ref().expect("merge_into should be called");
        assert_eq!(*clause_count, 1);
        assert_eq!(
            merge_schema.index_of_column(&Column::new(Some("t"), "id"))?,
            0
        );
        assert_eq!(
            merge_schema.index_of_column(&Column::new(Some("target"), "id"))?,
            1
        );
        assert_contains!(physical_on, "index: 0");
        assert_contains!(physical_on, "index: 1");
        Ok(())
    }

    async fn plan(logical_plan: &LogicalPlan) -> Result<Arc<dyn ExecutionPlan>> {
        let session_state = make_session_state();
        // optimize the logical plan
        let logical_plan = session_state.optimize(logical_plan)?;
        let planner = DefaultPhysicalPlanner::default();
        planner
            .create_physical_plan(&logical_plan, &session_state)
            .await
    }

    #[tokio::test]
    async fn plans_with_non_session_state_implementation() -> Result<()> {
        let recorded = Arc::new(SyncMutex::new(vec![]));
        let inner = SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rules(vec![Arc::new(ContextCheckingRule {
                recorded: Arc::clone(&recorded),
            })])
            .with_statistics_registry(StatisticsRegistry::new())
            .build();
        let query_planner_invoked = Arc::new(AtomicBool::new(false));
        let session = TestSession {
            inner,
            query_planner: Arc::new(TestQueryPlanner {
                invoked: Arc::clone(&query_planner_invoked),
            }),
        };
        assert!(session.as_any().downcast_ref::<SessionState>().is_none());

        let logical_plan = LogicalPlanBuilder::empty(false).build()?;
        let physical_plan = session.create_physical_plan(&logical_plan).await?;
        assert!(physical_plan.is::<EmptyExec>());
        assert!(query_planner_invoked.load(AtomicOrdering::Relaxed));
        assert_eq!(recorded.lock().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn optimizer_rules_share_statistics_context() -> Result<()> {
        let recorded = Arc::new(SyncMutex::new(vec![]));
        let rule = || -> Arc<dyn PhysicalOptimizerRule + Send + Sync> {
            Arc::new(ContextCheckingRule {
                recorded: Arc::clone(&recorded),
            })
        };
        let session_state = SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rules(vec![rule(), rule()])
            .with_statistics_registry(StatisticsRegistry::new())
            .build();

        let logical_plan = LogicalPlanBuilder::empty(false).build()?;
        session_state.create_physical_plan(&logical_plan).await?;

        // The second rule reads the statistics the first rule cached
        let recorded = recorded.lock();
        assert_eq!(recorded.len(), 2);
        assert!(Arc::ptr_eq(&recorded[0], &recorded[1]));
        Ok(())
    }

    async fn aggregate_explain(logical_plan: &LogicalPlan) -> Result<String> {
        let physical_plan = plan(logical_plan).await?;
        Ok(displayable(physical_plan.as_ref()).indent(true).to_string())
    }

    async fn aggregate_explain_for(
        schema: Schema,
        aggr_expr: Vec<Expr>,
    ) -> Result<String> {
        let logical_plan = scan_empty(None, &schema, None)?
            .aggregate(Vec::<Expr>::new(), aggr_expr)?
            .build()?;

        aggregate_explain(&logical_plan).await
    }

    fn int64_field(name: &str, nullable: bool) -> Field {
        Field::new(name, DataType::Int64, nullable)
    }

    #[tokio::test]
    async fn logical_range_repartition_plans_output_partitioning() -> Result<()> {
        let batch = RecordBatch::try_from_iter(vec![(
            "a",
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        )])?;
        let table = Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?);
        let source = Arc::new(DefaultTableSource::new(table));
        let logical_plan = LogicalPlanBuilder::scan("test", source, None)?
            .repartition(LogicalPartitioning::Range(RangePartitioning::try_new(
                vec![col("a").sort(true, true)],
                vec![SplitPoint::new(vec![ScalarValue::Int32(Some(10))])],
            )?))?
            .build()?;

        let planner = DefaultPhysicalPlanner::default();
        let physical_plan = planner
            .create_initial_plan(&logical_plan, &make_session_state())
            .await?;
        let repartition = physical_plan
            .as_ref()
            .downcast_ref::<RepartitionExec>()
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "expected RepartitionExec, got {}",
                    physical_plan.name()
                )
            })?;
        let Partitioning::Range(range) = repartition.partitioning() else {
            return internal_err!(
                "expected Range target partitioning, got {:?}",
                repartition.partitioning()
            );
        };
        assert_eq!(range.partition_count(), 2);
        assert_eq!(physical_plan.output_partitioning().partition_count(), 2);

        Ok(())
    }

    #[test]
    fn test_create_window_expr_unwraps_alias_with_metadata() -> Result<()> {
        use std::collections::HashMap;

        use datafusion_common::metadata::FieldMetadata;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "column1",
            DataType::Int64,
            true,
        )]));
        let logical_schema = schema.as_ref().clone().to_dfschema_ref()?;
        let metadata = FieldMetadata::from(HashMap::from([(
            "some_key".to_string(),
            "some_value".to_string(),
        )]));
        let expr = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(count_udaf()),
            vec![col("column1")],
        ))
        .alias_with_metadata("window_alias", Some(metadata));

        let window_expr = create_window_expr(
            &expr,
            &logical_schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;

        assert_eq!(window_expr.name(), "window_alias");
        Ok(())
    }

    #[tokio::test]
    async fn test_projection_preserves_field_metadata_for_aggregate() -> Result<()> {
        use datafusion_common::metadata::FieldMetadata;
        use datafusion_expr::expr::AggregateFunction;
        use datafusion_functions_aggregate::min_max::max_udaf;

        let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema.to_dfschema()?),
        });
        let metadata =
            FieldMetadata::from(HashMap::from([("foo".to_string(), "bar".to_string())]));
        let projection = LogicalPlan::Projection(Projection::try_new(
            vec![col("value").alias_with_metadata("value", Some(metadata))],
            Arc::new(input),
        )?);
        let aggregate = LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(projection),
            vec![],
            vec![Expr::AggregateFunction(AggregateFunction::new_udf(
                max_udaf(),
                vec![col("value")],
                false,
                None,
                vec![],
                None,
            ))],
        )?);

        DefaultPhysicalPlanner::default()
            .create_physical_plan(&aggregate, &SessionContext::new().state())
            .await?;

        Ok(())
    }

    #[derive(Debug, Default)]
    struct NullAccumulator;

    impl Accumulator for NullAccumulator {
        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![self.evaluate()?])
        }

        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct CustomHumanDisplayUdaf {
        signature: Signature,
    }

    impl CustomHumanDisplayUdaf {
        fn new() -> Self {
            Self {
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl AggregateUDFImpl for CustomHumanDisplayUdaf {
        fn name(&self) -> &str {
            "custom_human_display_udaf"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(NullAccumulator))
        }

        fn state_fields(&self, _args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
            Ok(vec![
                Field::new("custom_state", DataType::Int64, true).into(),
            ])
        }

        fn human_display(&self, params: &AggregateFunctionParams) -> Result<String> {
            Ok(format!(
                "custom_display({})",
                params.args[0].human_display()
            ))
        }
    }

    async fn plan_sql(query: &str) -> Result<Arc<dyn ExecutionPlan>> {
        let ctx = SessionContext::new();
        ctx.sql(query).await?.create_physical_plan().await
    }

    async fn collect_sql(query: &str) -> Result<Vec<RecordBatch>> {
        let ctx = SessionContext::new();
        ctx.sql(query).await?.collect().await
    }

    #[tokio::test]
    async fn test_all_operators() -> Result<()> {
        let logical_plan = test_csv_scan()
            .await?
            // filter clause needs the type coercion rule applied
            .filter(col("c7").lt(lit(5_u8)))?
            .project(vec![col("c1"), col("c2")])?
            .aggregate(vec![col("c1")], vec![sum(col("c2"))])?
            .sort(vec![col("c1").sort(true, true)])?
            .limit(3, Some(10))?
            .build()?;

        let exec_plan = plan(&logical_plan).await?;

        // verify that the plan correctly casts u8 to i64
        // the cast from u8 to i64 for literal will be simplified, and get lit(int64(5))
        // the cast here is implicit so has CastOptions with safe=true
        let expected = r#"BinaryExpr { left: Column { name: "c7", index: 2 }, op: Lt, right: Literal { value: Int64(5), field: Field { name: "lit", data_type: Int64 } }, fail_on_overflow: false"#;

        assert_contains!(format!("{exec_plan:?}"), expected);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_sort_expr_plans() -> Result<()> {
        let plan = plan_sql(
            "SELECT x \
             FROM (VALUES (2), (1)) AS t(x) \
             ORDER BY x + (SELECT max(y) FROM (VALUES (10), (20)) AS u(y))",
        )
        .await?;

        assert_contains!(format!("{plan:?}"), "ScalarSubqueryExec");
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_sort_expr_executes() -> Result<()> {
        let batches = collect_sql(
            "SELECT x \
             FROM (VALUES (2), (1), (3)) AS t(x) \
             ORDER BY x + (SELECT max(y) FROM (VALUES (10), (20)) AS u(y)) DESC",
        )
        .await?;

        assert_batches_eq!(
            &[
                "+---+", "| x |", "+---+", "| 3 |", "| 2 |", "| 1 |", "+---+",
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_aggregate_arg_plans() -> Result<()> {
        let plan = plan_sql(
            "SELECT sum(x + (SELECT max(y) FROM (VALUES (10), (20)) AS u(y))) \
             FROM (VALUES (2), (1)) AS t(x)",
        )
        .await?;

        assert_contains!(format!("{plan:?}"), "ScalarSubqueryExec");
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_aggregate_arg_executes() -> Result<()> {
        let batches = collect_sql(
            "SELECT sum(x + (SELECT max(y) FROM (VALUES (10), (20)) AS u(y))) AS s \
             FROM (VALUES (2), (1)) AS t(x)",
        )
        .await?;

        assert_batches_eq!(
            &["+----+", "| s  |", "+----+", "| 43 |", "+----+",],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_join_on_plans() -> Result<()> {
        let plan = plan_sql(
            "SELECT l.x, r.y \
             FROM (VALUES (1), (2)) AS l(x) \
             JOIN (VALUES (11), (12)) AS r(y) \
             ON l.x + (SELECT 10) = r.y",
        )
        .await?;

        let formatted = format!("{plan:?}");
        assert_contains!(&formatted, "ScalarSubqueryExec");
        assert!(
            formatted.contains("HashJoinExec")
                || formatted.contains("SortMergeJoinExec")
                || formatted.contains("NestedLoopJoinExec")
        );
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_mixed_correlated_and_uncorrelated_executes() -> Result<()> {
        let query = "SELECT t.x, \
                     (SELECT max(y) FROM (VALUES (10), (20)) AS u(y)) + \
                     (SELECT count(*) FROM (VALUES (1), (1), (2)) AS v(z) WHERE v.z = t.x) AS total \
                     FROM (VALUES (1), (2), (3)) AS t(x) \
                     ORDER BY x";
        let plan = plan_sql(query).await?;

        let formatted = format!("{plan:?}");
        assert_eq!(formatted.matches("ScalarSubqueryExec").count(), 1);
        assert!(
            formatted.contains("HashJoinExec")
                || formatted.contains("SortMergeJoinExec")
                || formatted.contains("NestedLoopJoinExec")
        );

        let batches = collect_sql(query).await?;
        assert_batches_eq!(
            &[
                "+---+-------+",
                "| x | total |",
                "+---+-------+",
                "| 1 | 22    |",
                "| 2 | 21    |",
                "| 3 | 20    |",
                "+---+-------+",
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn correlated_not_in_is_null_uses_null_aware_hash_mark_join() -> Result<()> {
        let query = "
            SELECT value
            FROM (
              VALUES
                (1, 1, 'a'),
                (3, 1, 'b'),
                (1, 2, 'c'),
                (NULL, 1, 'd'),
                (5, 3, 'e'),
                (2, 1, 'f'),
                (NULL, 2, 'g')
            ) AS outer_corr_table(id, grp, value)
            WHERE (id NOT IN (
              SELECT id
              FROM (
                VALUES
                  (2, 1),
                  (NULL, 1),
                  (1, 2)
              ) AS inner_corr_table(id, grp)
              WHERE inner_corr_table.grp = outer_corr_table.grp
            )) IS NULL
            ORDER BY value";

        let config = SessionConfig::new()
            .with_target_partitions(4)
            .set_bool("datafusion.optimizer.prefer_hash_join", false);
        let ctx = SessionContext::new_with_config(config);

        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let formatted = displayable(plan.as_ref()).indent(true).to_string();
        assert_contains!(
            &formatted,
            "HashJoinExec: mode=CollectLeft, join_type=LeftMark"
        );
        assert!(!formatted.contains("SortMergeJoinExec"), "{formatted}");

        let batches = ctx.sql(query).await?.collect().await?;
        assert_batches_eq!(
            &[
                "+-------+",
                "| value |",
                "+-------+",
                "| a     |",
                "| b     |",
                "| d     |",
                "| g     |",
                "+-------+",
            ],
            &batches
        );

        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_projection_and_filter_plans() -> Result<()> {
        let plan = plan_sql(
            "SELECT x + (SELECT max(y) FROM (VALUES (10), (20)) AS u(y)) \
             FROM (VALUES (2), (1)) AS t(x) \
             WHERE x > (SELECT min(y) FROM (VALUES (0), (1)) AS v(y))",
        )
        .await?;

        let formatted = format!("{plan:?}");
        // All uncorrelated scalar subqueries are hoisted to a single root node.
        assert_eq!(formatted.matches("ScalarSubqueryExec").count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_create_cube_expr() -> Result<()> {
        let logical_plan = test_csv_scan().await?.build()?;

        let plan = plan(&logical_plan).await?;

        let exprs = vec![col("c1"), col("c2"), col("c3")];

        let physical_input_schema = plan.schema();
        let physical_input_schema = physical_input_schema.as_ref();
        let logical_input_schema = logical_plan.schema();
        let session_state = make_session_state();

        let cube = create_cube_physical_expr(
            &exprs,
            logical_input_schema,
            physical_input_schema,
            session_state.execution_props(),
            &PhysicalPlanningContext::default(),
        );

        insta::assert_debug_snapshot!(cube, @r#"
        Ok(
            PhysicalGroupBy {
                expr: [
                    (
                        Column {
                            name: "c1",
                            index: 0,
                        },
                        "c1",
                    ),
                    (
                        Column {
                            name: "c2",
                            index: 1,
                        },
                        "c2",
                    ),
                    (
                        Column {
                            name: "c3",
                            index: 2,
                        },
                        "c3",
                    ),
                ],
                null_expr: [
                    (
                        Literal {
                            value: Utf8(NULL),
                            field: Field {
                                name: "lit",
                                data_type: Utf8,
                                nullable: true,
                            },
                        },
                        "c1",
                    ),
                    (
                        Literal {
                            value: Int64(NULL),
                            field: Field {
                                name: "lit",
                                data_type: Int64,
                                nullable: true,
                            },
                        },
                        "c2",
                    ),
                    (
                        Literal {
                            value: Int64(NULL),
                            field: Field {
                                name: "lit",
                                data_type: Int64,
                                nullable: true,
                            },
                        },
                        "c3",
                    ),
                ],
                groups: [
                    [
                        false,
                        false,
                        false,
                    ],
                    [
                        true,
                        false,
                        false,
                    ],
                    [
                        false,
                        true,
                        false,
                    ],
                    [
                        false,
                        false,
                        true,
                    ],
                    [
                        true,
                        true,
                        false,
                    ],
                    [
                        true,
                        false,
                        true,
                    ],
                    [
                        false,
                        true,
                        true,
                    ],
                    [
                        true,
                        true,
                        true,
                    ],
                ],
                has_grouping_set: true,
            },
        )
        "#);

        Ok(())
    }

    #[tokio::test]
    async fn test_create_rollup_expr() -> Result<()> {
        let logical_plan = test_csv_scan().await?.build()?;

        let plan = plan(&logical_plan).await?;

        let exprs = vec![col("c1"), col("c2"), col("c3")];

        let physical_input_schema = plan.schema();
        let physical_input_schema = physical_input_schema.as_ref();
        let logical_input_schema = logical_plan.schema();
        let session_state = make_session_state();

        let rollup = create_rollup_physical_expr(
            &exprs,
            logical_input_schema,
            physical_input_schema,
            session_state.execution_props(),
            &PhysicalPlanningContext::default(),
        );

        insta::assert_debug_snapshot!(rollup, @r#"
        Ok(
            PhysicalGroupBy {
                expr: [
                    (
                        Column {
                            name: "c1",
                            index: 0,
                        },
                        "c1",
                    ),
                    (
                        Column {
                            name: "c2",
                            index: 1,
                        },
                        "c2",
                    ),
                    (
                        Column {
                            name: "c3",
                            index: 2,
                        },
                        "c3",
                    ),
                ],
                null_expr: [
                    (
                        Literal {
                            value: Utf8(NULL),
                            field: Field {
                                name: "lit",
                                data_type: Utf8,
                                nullable: true,
                            },
                        },
                        "c1",
                    ),
                    (
                        Literal {
                            value: Int64(NULL),
                            field: Field {
                                name: "lit",
                                data_type: Int64,
                                nullable: true,
                            },
                        },
                        "c2",
                    ),
                    (
                        Literal {
                            value: Int64(NULL),
                            field: Field {
                                name: "lit",
                                data_type: Int64,
                                nullable: true,
                            },
                        },
                        "c3",
                    ),
                ],
                groups: [
                    [
                        true,
                        true,
                        true,
                    ],
                    [
                        false,
                        true,
                        true,
                    ],
                    [
                        false,
                        false,
                        true,
                    ],
                    [
                        false,
                        false,
                        false,
                    ],
                ],
                has_grouping_set: true,
            },
        )
        "#);

        Ok(())
    }

    #[tokio::test]
    async fn test_create_not() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Boolean, true)]);
        let dfschema = DFSchema::try_from(schema.clone())?;

        let planner = DefaultPhysicalPlanner::default();

        let expr = planner.create_physical_expr(
            &col("a").not(),
            &dfschema,
            &make_session_state(),
            &PhysicalPlanningContext::default(),
        )?;
        let expected = expressions::not(expressions::col("a", &schema)?)?;

        assert_eq!(format!("{expr:?}"), format!("{expected:?}"));

        Ok(())
    }

    #[tokio::test]
    async fn test_with_csv_plan() -> Result<()> {
        let logical_plan = test_csv_scan()
            .await?
            .filter(col("c7").lt(col("c12")))?
            .limit(3, None)?
            .build()?;

        let plan = plan(&logical_plan).await?;

        let plan_debug_str = format!("{plan:?}");
        assert!(plan_debug_str.contains("GlobalLimitExec"));
        assert!(plan_debug_str.contains("skip: 3"));
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_in_extension_expr_plans() -> Result<()> {
        let subquery = LogicalPlanBuilder::empty(true)
            .project(vec![lit(42_i32)])?
            .build()?;
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoOpExtensionNode {
                expressions: vec![scalar_subquery(Arc::new(subquery))],
                ..Default::default()
            }),
        });
        let planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
            ExpressionExtensionPlanner,
        )]);
        let session = TestSession {
            inner: make_session_state(),
            query_planner: Arc::new(TestQueryPlanner {
                invoked: Arc::new(AtomicBool::new(false)),
            }),
        };
        assert!(session.as_any().downcast_ref::<SessionState>().is_none());

        let plan = planner
            .create_physical_plan(&logical_plan, &session)
            .await?;

        assert_contains!(format!("{plan:?}"), "ScalarSubqueryExec");
        Ok(())
    }

    #[tokio::test]
    async fn error_during_extension_planning() {
        let session_state = make_session_state();
        let planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
            ErrorExtensionPlanner {},
        )]);

        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoOpExtensionNode::default()),
        });
        match planner
            .create_physical_plan(&logical_plan, &session_state)
            .await
        {
            Ok(_) => panic!("Expected planning failure"),
            Err(e) => assert!(e.to_string().contains("BOOM"),),
        }
    }

    #[tokio::test]
    async fn test_with_zero_offset_plan() -> Result<()> {
        let logical_plan = test_csv_scan().await?.limit(0, None)?.build()?;
        let plan = plan(&logical_plan).await?;
        assert!(!format!("{plan:?}").contains("limit="));
        Ok(())
    }

    #[tokio::test]
    async fn test_limit_with_partitions() -> Result<()> {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let logical_plan = scan_empty_with_partitions(Some("test"), &schema, None, 2)?
            .limit(3, Some(5))?
            .build()?;
        let plan = plan(&logical_plan).await?;

        assert!(format!("{plan:?}").contains("GlobalLimitExec"));
        assert!(format!("{plan:?}").contains("skip: 3, fetch: Some(5)"));

        Ok(())
    }

    #[tokio::test]
    async fn errors() -> Result<()> {
        let bool_expr = col("c1").eq(col("c1"));
        let cases = vec![
            // utf8 = utf8
            col("c1").eq(col("c1")),
            // u8 AND u8
            col("c3").bitand(col("c3")),
            // utf8 = u8
            col("c1").eq(col("c3")),
            // bool AND bool
            bool_expr.clone().and(bool_expr),
        ];
        for case in cases {
            test_csv_scan().await?.project(vec![case.clone()]).unwrap();
        }
        Ok(())
    }

    #[tokio::test]
    async fn default_extension_planner() {
        let session_state = make_session_state();
        let planner = DefaultPhysicalPlanner::default();
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoOpExtensionNode::default()),
        });
        let plan = planner
            .create_physical_plan(&logical_plan, &session_state)
            .await;

        let expected_error = "No installed planner was able to convert the custom node to an execution plan: NoOp";
        match plan {
            Ok(_) => panic!("Expected planning failure"),
            Err(e) => assert!(
                e.to_string().contains(expected_error),
                "Error '{e}' did not contain expected error '{expected_error}'"
            ),
        }
    }

    #[tokio::test]
    async fn bad_extension_planner() {
        // Test that creating an execution plan whose schema doesn't
        // match the logical plan's schema generates an error.
        let session_state = make_session_state();
        let planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
            BadExtensionPlanner {},
        )]);

        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoOpExtensionNode::default()),
        });
        let e = planner
            .create_physical_plan(&logical_plan, &session_state)
            .await
            .expect_err("planning error")
            .strip_backtrace();

        insta::assert_snapshot!(e, @r#"Error during planning: Extension planner for NoOp created an ExecutionPlan with mismatched schema. LogicalPlan schema: DFSchema { inner: Schema { fields: [Field { name: "a", data_type: Int32 }], metadata: {} }, field_qualifiers: [None], functional_dependencies: FunctionalDependencies { deps: [] } }, ExecutionPlan schema: Schema { fields: [Field { name: "b", data_type: Int32 }], metadata: {} }"#);
    }

    #[tokio::test]
    async fn in_list_types_mixed_string_int_error() -> Result<()> {
        // expression: "c1 in ('a', 1)" where c1 is Utf8
        let list = vec![lit("a"), lit(1i64)];
        let logical_plan = test_csv_scan()
            .await?
            .filter(col("c12").lt(lit(0.05)))?
            .project(vec![col("c1").in_list(list, false)])?
            .build()?;
        let e = plan(&logical_plan).await.unwrap_err().to_string();

        assert_contains!(&e, "Cannot cast string 'a' to value of Int64 type");

        Ok(())
    }

    #[tokio::test]
    async fn in_list_types_struct_literal() -> Result<()> {
        // expression: "a in (struct::null, 'a')"
        let list = vec![struct_literal(), lit("a")];

        let logical_plan = test_csv_scan()
            .await?
            // filter clause needs the type coercion rule applied
            .filter(col("c12").lt(lit(0.05)))?
            .project(vec![col("c12").lt_eq(lit(0.025)).in_list(list, false)])?
            .build()?;
        let e = plan(&logical_plan).await.unwrap_err().to_string();

        assert_contains!(
            &e,
            r#"Error during planning: Can not find compatible types to compare Boolean with [Struct("foo": non-null Boolean), Utf8]"#
        );

        Ok(())
    }

    /// Return a `null` literal representing a struct type like: `{ a: bool }`
    fn struct_literal() -> Expr {
        let struct_literal = ScalarValue::try_from(DataType::Struct(
            vec![Field::new("foo", DataType::Boolean, false)].into(),
        ))
        .unwrap();

        lit(struct_literal)
    }

    #[tokio::test]
    async fn hash_agg_input_schema() -> Result<()> {
        let logical_plan = test_csv_scan_with_name("aggregate_test_100")
            .await?
            .aggregate(vec![col("c1")], vec![sum(col("c2"))])?
            .build()?;

        let execution_plan = plan(&logical_plan).await?;
        let final_hash_agg = execution_plan
            .downcast_ref::<AggregateExec>()
            .expect("hash aggregate");
        assert_eq!(
            "sum(aggregate_test_100.c2)",
            final_hash_agg.schema().field(1).name()
        );
        // we need access to the input to the partial aggregate so that other projects can
        // implement serde
        assert_eq!("c2", final_hash_agg.input_schema().field(1).name());

        Ok(())
    }

    #[tokio::test]
    async fn hash_agg_grouping_set_input_schema() -> Result<()> {
        let grouping_set_expr = Expr::GroupingSet(GroupingSet::GroupingSets(vec![
            vec![col("c1")],
            vec![col("c2")],
            vec![col("c1"), col("c2")],
        ]));
        let logical_plan = test_csv_scan_with_name("aggregate_test_100")
            .await?
            .aggregate(vec![grouping_set_expr], vec![sum(col("c3"))])?
            .build()?;

        let execution_plan = plan(&logical_plan).await?;
        let final_hash_agg = execution_plan
            .downcast_ref::<AggregateExec>()
            .expect("hash aggregate");
        assert_eq!(
            "sum(aggregate_test_100.c3)",
            final_hash_agg.schema().field(3).name()
        );
        // we need access to the input to the partial aggregate so that other projects can
        // implement serde
        assert_eq!("c3", final_hash_agg.input_schema().field(2).name());

        Ok(())
    }

    #[tokio::test]
    async fn hash_agg_group_by_partitioned() -> Result<()> {
        let logical_plan = test_csv_scan()
            .await?
            .aggregate(vec![col("c1")], vec![sum(col("c2"))])?
            .build()?;

        let execution_plan = plan(&logical_plan).await?;
        let formatted = format!("{execution_plan:?}");

        // Make sure the plan contains a FinalPartitioned, which means it will not use the Final
        // mode in Aggregate (which is slower)
        assert!(formatted.contains("FinalPartitioned"));

        Ok(())
    }

    #[tokio::test]
    async fn hash_agg_group_by_partitioned_on_dicts() -> Result<()> {
        let dict_array: DictionaryArray<Int32Type> =
            vec!["A", "B", "A", "A", "C", "A"].into_iter().collect();
        let val_array: Int32Array = vec![1, 2, 2, 4, 1, 1].into();

        let batch = RecordBatch::try_from_iter(vec![
            ("d1", Arc::new(dict_array) as ArrayRef),
            ("d2", Arc::new(val_array) as ArrayRef),
        ])
        .unwrap();

        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        let ctx = SessionContext::new();

        let logical_plan = LogicalPlanBuilder::from(
            ctx.read_table(Arc::new(table))?.into_optimized_plan()?,
        )
        .aggregate(vec![col("d1")], vec![sum(col("d2"))])?
        .build()?;

        let execution_plan = plan(&logical_plan).await?;
        let formatted = format!("{execution_plan:?}");

        // Make sure the plan contains a FinalPartitioned, which means it will not use the Final
        // mode in Aggregate (which is slower)
        assert!(formatted.contains("FinalPartitioned"));
        Ok(())
    }

    #[tokio::test]
    async fn hash_agg_grouping_set_by_partitioned() -> Result<()> {
        let grouping_set_expr = Expr::GroupingSet(GroupingSet::GroupingSets(vec![
            vec![col("c1")],
            vec![col("c2")],
            vec![col("c1"), col("c2")],
        ]));
        let logical_plan = test_csv_scan()
            .await?
            .aggregate(vec![grouping_set_expr], vec![sum(col("c3"))])?
            .build()?;

        let execution_plan = plan(&logical_plan).await?;
        let formatted = format!("{execution_plan:?}");

        // Make sure the plan contains a FinalPartitioned, which means it will not use the Final
        // mode in Aggregate (which is slower)
        assert!(formatted.contains("FinalPartitioned"));

        Ok(())
    }

    #[tokio::test]
    async fn aggregate_with_alias() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Utf8, false),
            Field::new("c2", DataType::UInt32, false),
        ]));

        let logical_plan = scan_empty(None, schema.as_ref(), None)?
            .aggregate(vec![col("c1")], vec![sum(col("c2"))])?
            .project(vec![col("c1"), sum(col("c2")).alias("total_salary")])?
            .build()?;

        let physical_plan = plan(&logical_plan).await?;
        assert_eq!("c1", physical_plan.schema().field(0).name().as_str());
        assert_eq!(
            "total_salary",
            physical_plan.schema().field(1).name().as_str()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_count_all_with_alias() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Utf8, false),
            Field::new("c2", DataType::UInt32, false),
        ]));

        let logical_plan = scan_empty(None, schema.as_ref(), None)?
            .aggregate(Vec::<Expr>::new(), vec![count_all().alias("total_rows")])?
            .build()?;

        let physical_plan = plan(&logical_plan).await?;
        assert_eq!(
            "total_rows",
            physical_plan.schema().field(0).name().as_str()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_explain_shows_quoted_user_alias() -> Result<()> {
        assert_contains!(
            aggregate_explain_for(
                Schema::new(vec![int64_field("column1", false)]),
                vec![sum(col("column1")).alias("total rows")],
            )
            .await?,
            "AggregateExec: mode=Single, gby=[], aggr=[sum(?table?.column1) as total rows]"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_explain_shows_aliased_filter_expression() -> Result<()> {
        let expr = sum(col("column1"))
            .filter(col("column2").lt_eq(lit(0_i64)))
            .build()?
            .alias("agg");

        assert_contains!(
            aggregate_explain_for(
                Schema::new(vec![
                    int64_field("column1", false),
                    int64_field("column2", false),
                ]),
                vec![expr],
            )
            .await?,
            "AggregateExec: mode=Single, gby=[], aggr=[sum(?table?.column1) FILTER (WHERE ?table?.column2 <= Int64(0)) as agg]"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_explain_shows_aliased_respect_nulls() -> Result<()> {
        let expr = datafusion_functions_aggregate::first_last::first_value_udaf()
            .call(vec![col("column1")])
            .order_by(vec![col("column2").sort(true, true)])
            .null_treatment(NullTreatment::RespectNulls)
            .build()?
            .alias("agg");

        assert_contains!(
            aggregate_explain_for(
                Schema::new(vec![
                    int64_field("column1", true),
                    int64_field("column2", false),
                ]),
                vec![expr],
            )
            .await?,
            "AggregateExec: mode=Single, gby=[], aggr=[first_value(?table?.column1) RESPECT NULLS ORDER BY [?table?.column2 ASC NULLS FIRST] as agg]"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_explain_shows_count_all() -> Result<()> {
        let logical_plan = test_csv_scan()
            .await?
            .aggregate(Vec::<Expr>::new(), vec![count_all()])?
            .build()?;

        assert_contains!(
            aggregate_explain(&logical_plan).await?,
            "aggr=[count(1) as count(*)]"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_explain_shows_count_all_with_user_alias() -> Result<()> {
        let logical_plan = test_csv_scan()
            .await?
            .aggregate(Vec::<Expr>::new(), vec![count_all().alias("total_rows")])?
            .build()?;

        assert_contains!(
            aggregate_explain(&logical_plan).await?,
            "aggr=[count(1) as total_rows]"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_explain_shows_aliased_custom_human_display() -> Result<()> {
        assert_contains!(
            aggregate_explain_for(
                Schema::new(vec![int64_field("column1", false)]),
                vec![
                    AggregateUDF::from(CustomHumanDisplayUdaf::new())
                        .call(vec![col("column1")])
                        .alias("agg"),
                ],
            )
            .await?,
            "AggregateExec: mode=Single, gby=[], aggr=[custom_display(?table?.column1) as agg]"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_explain() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let logical_plan = scan_empty(Some("employee"), &schema, None)
            .unwrap()
            .explain(true, false)
            .unwrap()
            .build()
            .unwrap();

        let plan = plan(&logical_plan).await.unwrap();
        if let Some(plan) = plan.downcast_ref::<ExplainExec>() {
            let stringified_plans = plan.stringified_plans();
            assert!(stringified_plans.len() >= 4);
            assert!(
                stringified_plans
                    .iter()
                    .any(|p| p.plan_type == PlanType::FinalLogicalPlan)
            );
            assert!(
                stringified_plans
                    .iter()
                    .any(|p| p.plan_type == PlanType::InitialPhysicalPlan)
            );
            assert!(
                stringified_plans.iter().any(|p| matches!(
                    p.plan_type,
                    PlanType::OptimizedPhysicalPlan { .. }
                ))
            );
            assert!(
                stringified_plans
                    .iter()
                    .any(|p| p.plan_type == PlanType::FinalPhysicalPlan)
            );
        } else {
            panic!(
                "Plan was not an explain plan: {}",
                displayable(plan.as_ref()).indent(true)
            );
        }
    }

    #[tokio::test]
    async fn test_explain_indent_err() {
        let planner = DefaultPhysicalPlanner::default();
        let ctx = SessionContext::new();
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let plan = Arc::new(
            scan_empty(Some("employee"), &schema, None)
                .unwrap()
                .explain(true, false)
                .unwrap()
                .build()
                .unwrap(),
        );

        // Create a schema
        let schema = Arc::new(Schema::new(vec![
            Field::new("plan_type", DataType::Utf8, false),
            Field::new("plan", DataType::Utf8, false),
        ]));

        // Create invalid indentation in the plan
        let stringified_plans =
            vec![StringifiedPlan::new(PlanType::FinalLogicalPlan, "Test Err")];

        let explain = Explain {
            verbose: false,
            explain_format: ExplainFormat::Indent,
            plan,
            stringified_plans,
            schema: schema.to_dfschema_ref().unwrap(),
            logical_optimization_succeeded: false,
            show_statistics: None,
        };
        let plan = planner
            .handle_explain(&explain, &ctx.state())
            .await
            .unwrap();
        if let Some(plan) = plan.downcast_ref::<ExplainExec>() {
            let stringified_plans = plan.stringified_plans();
            assert_eq!(stringified_plans.len(), 1);
            assert_eq!(stringified_plans[0].plan.as_str(), "Test Err");
        } else {
            panic!(
                "Plan was not an explain plan: {}",
                displayable(plan.as_ref()).indent(true)
            );
        }
    }

    struct ErrorExtensionPlanner {}

    #[async_trait]
    impl ExtensionPlanner for ErrorExtensionPlanner {
        /// Create a physical plan for an extension node
        async fn plan_extension(
            &self,
            _planner: &dyn PhysicalPlanner,
            _node: &dyn UserDefinedLogicalNode,
            _logical_inputs: &[&LogicalPlan],
            _physical_inputs: &[Arc<dyn ExecutionPlan>],
            _session_state: &dyn Session,
            _planning_ctx: &PhysicalPlanningContext,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
            internal_err!("BOOM")
        }
    }
    /// An example extension node that doesn't do anything
    #[derive(PartialEq, Eq, Hash)]
    struct NoOpExtensionNode {
        schema: DFSchemaRef,
        expressions: Vec<Expr>,
    }

    impl Default for NoOpExtensionNode {
        fn default() -> Self {
            Self {
                schema: DFSchemaRef::new(
                    DFSchema::from_unqualified_fields(
                        vec![Field::new("a", DataType::Int32, false)].into(),
                        HashMap::new(),
                    )
                    .unwrap(),
                ),
                expressions: vec![],
            }
        }
    }

    impl Debug for NoOpExtensionNode {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "NoOp")
        }
    }

    // Implementation needed for `UserDefinedLogicalNodeCore`, since the only field is
    // a schema, we can't derive `PartialOrd`, and we can't compare these.
    impl PartialOrd for NoOpExtensionNode {
        fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
            None
        }
    }

    impl UserDefinedLogicalNodeCore for NoOpExtensionNode {
        fn name(&self) -> &str {
            "NoOp"
        }

        fn inputs(&self) -> Vec<&LogicalPlan> {
            vec![]
        }

        fn schema(&self) -> &DFSchemaRef {
            &self.schema
        }

        fn expressions(&self) -> Vec<Expr> {
            self.expressions.clone()
        }

        fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "NoOp")
        }

        fn with_exprs_and_inputs(
            &self,
            exprs: Vec<Expr>,
            _inputs: Vec<LogicalPlan>,
        ) -> Result<Self> {
            Ok(Self {
                schema: Arc::clone(&self.schema),
                expressions: exprs,
            })
        }

        fn supports_limit_pushdown(&self) -> bool {
            false // Disallow limit push-down by default
        }
    }

    #[derive(Debug)]
    struct NoOpExecutionPlan {
        cache: Arc<PlanProperties>,
    }

    impl NoOpExecutionPlan {
        fn new(schema: SchemaRef) -> Self {
            let cache = Self::compute_properties(schema);
            Self {
                cache: Arc::new(cache),
            }
        }

        /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
        fn compute_properties(schema: SchemaRef) -> PlanProperties {
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
        }
    }

    impl DisplayAs for NoOpExecutionPlan {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            match t {
                DisplayFormatType::Default | DisplayFormatType::Verbose => {
                    write!(f, "NoOpExecutionPlan")
                }
                DisplayFormatType::TreeRender => {
                    // TODO: collect info
                    write!(f, "")
                }
            }
        }
    }

    impl ExecutionPlan for NoOpExecutionPlan {
        fn name(&self) -> &'static str {
            "NoOpExecutionPlan"
        }

        /// Return a reference to Any that can be used for downcasting
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.cache
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn replace_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if children.is_empty() {
                Ok(self)
            } else {
                exec_err!("NoOpExecutionPlan does not support children")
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

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!("NoOpExecutionPlan::execute");
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
    }

    struct ExpressionExtensionPlanner;

    #[async_trait]
    impl ExtensionPlanner for ExpressionExtensionPlanner {
        async fn plan_extension(
            &self,
            planner: &dyn PhysicalPlanner,
            node: &dyn UserDefinedLogicalNode,
            _logical_inputs: &[&LogicalPlan],
            _physical_inputs: &[Arc<dyn ExecutionPlan>],
            session_state: &dyn Session,
            planning_ctx: &PhysicalPlanningContext,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
            for expr in node.expressions() {
                planner.create_physical_expr(
                    &expr,
                    node.schema(),
                    session_state,
                    planning_ctx,
                )?;
            }
            Ok(Some(Arc::new(NoOpExecutionPlan::new(Arc::clone(
                node.schema().inner(),
            )))))
        }
    }

    //  Produces an execution plan where the schema is mismatched from
    //  the logical plan node.
    struct BadExtensionPlanner {}

    #[async_trait]
    impl ExtensionPlanner for BadExtensionPlanner {
        /// Create a physical plan for an extension node
        async fn plan_extension(
            &self,
            _planner: &dyn PhysicalPlanner,
            _node: &dyn UserDefinedLogicalNode,
            _logical_inputs: &[&LogicalPlan],
            _physical_inputs: &[Arc<dyn ExecutionPlan>],
            _session_state: &dyn Session,
            _planning_ctx: &PhysicalPlanningContext,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
            Ok(Some(Arc::new(NoOpExecutionPlan::new(SchemaRef::new(
                Schema::new(vec![Field::new("b", DataType::Int32, false)]),
            )))))
        }
    }

    async fn test_csv_scan_with_name(name: &str) -> Result<LogicalPlanBuilder> {
        let ctx = SessionContext::new();
        let testdata = crate::test_util::arrow_test_data();
        let path = format!("{testdata}/csv/aggregate_test_100.csv");
        let options = CsvReadOptions::new().schema_infer_max_records(100);
        let logical_plan =
            match ctx.read_csv(path, options).await?.into_optimized_plan()? {
                LogicalPlan::TableScan(ref scan) => {
                    let mut scan = scan.clone();
                    let table_reference = TableReference::from(name);
                    scan.table_name = table_reference;
                    let new_schema = scan
                        .projected_schema
                        .as_ref()
                        .clone()
                        .replace_qualifier(name.to_string());
                    scan.projected_schema = Arc::new(new_schema);
                    LogicalPlan::TableScan(scan)
                }
                _ => unimplemented!(),
            };
        Ok(LogicalPlanBuilder::from(logical_plan))
    }

    async fn test_csv_scan() -> Result<LogicalPlanBuilder> {
        let ctx = SessionContext::new();
        let testdata = crate::test_util::arrow_test_data();
        let path = format!("{testdata}/csv/aggregate_test_100.csv");
        let options = CsvReadOptions::new().schema_infer_max_records(100);
        Ok(LogicalPlanBuilder::from(
            ctx.read_csv(path, options).await?.into_optimized_plan()?,
        ))
    }

    #[tokio::test]
    async fn test_display_plan_in_graphviz_format() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let logical_plan = scan_empty(Some("employee"), &schema, None)
            .unwrap()
            .project(vec![col("id") + lit(2)])
            .unwrap()
            .build()
            .unwrap();

        let plan = plan(&logical_plan).await.unwrap();

        let expected_graph = r#"
// Begin DataFusion GraphViz Plan,
// display it online here: https://dreampuf.github.io/GraphvizOnline

digraph {
    1[shape=box label="ProjectionExec: expr=[id@0 + 2 as employee.id + Int32(2)]", tooltip=""]
    2[shape=box label="EmptyExec", tooltip=""]
    1 -> 2 [arrowhead=none, arrowtail=normal, dir=back]
}
// End DataFusion GraphViz Plan
"#;

        let generated_graph = format!("{}", displayable(&*plan).graphviz());

        assert_eq!(expected_graph, generated_graph);
    }

    #[tokio::test]
    async fn test_display_graphviz_with_statistics() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);

        let logical_plan = scan_empty(Some("employee"), &schema, None)
            .unwrap()
            .project(vec![col("id") + lit(2)])
            .unwrap()
            .build()
            .unwrap();

        let plan = plan(&logical_plan).await.unwrap();

        let expected_tooltip = ", tooltip=\"statistics=[";

        let generated_graph = format!(
            "{}",
            displayable(&*plan).set_show_statistics(true).graphviz()
        );

        assert_contains!(generated_graph, expected_tooltip);
    }

    /// Extension Node which passes invariant checks
    #[derive(Debug)]
    struct OkExtensionNode(Vec<Arc<dyn ExecutionPlan>>);
    impl ExecutionPlan for OkExtensionNode {
        fn name(&self) -> &str {
            "always ok"
        }
        fn replace_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self(children)))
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
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::empty())
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            self.0.iter().collect::<Vec<_>>()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            unimplemented!()
        }
        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }
        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
    }
    impl DisplayAs for OkExtensionNode {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "{}", self.name())
        }
    }

    /// Extension Node which fails the [`OptimizationInvariantChecker`].
    #[derive(Debug)]
    struct InvariantFailsExtensionNode;
    impl ExecutionPlan for InvariantFailsExtensionNode {
        fn name(&self) -> &str {
            "InvariantFailsExtensionNode"
        }
        fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
            match check {
                InvariantLevel::Always => plan_err!(
                    "extension node failed it's user-defined always-invariant check"
                ),
                InvariantLevel::Executable => panic!(
                    "the OptimizationInvariantChecker should not be checking for executableness"
                ),
            }
        }
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::empty())
        }
        fn replace_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            unimplemented!()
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
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            unimplemented!()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            unimplemented!()
        }
        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }
        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
    }
    impl DisplayAs for InvariantFailsExtensionNode {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "{}", self.name())
        }
    }

    /// Extension Optimizer rule that requires the schema check
    #[derive(Debug)]
    struct OptimizerRuleWithSchemaCheck;
    impl PhysicalOptimizerRule for OptimizerRuleWithSchemaCheck {
        fn optimize(
            &self,
            plan: Arc<dyn ExecutionPlan>,
            _config: &ConfigOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(plan)
        }
        fn name(&self) -> &str {
            "OptimizerRuleWithSchemaCheck"
        }
        fn schema_check(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_optimization_invariant_checker() -> Result<()> {
        let rule: Arc<dyn PhysicalOptimizerRule + Send + Sync> =
            Arc::new(OptimizerRuleWithSchemaCheck);

        // ok plan
        let ok_node: Arc<dyn ExecutionPlan> = Arc::new(OkExtensionNode(vec![]));
        let child = Arc::clone(&ok_node);
        let ok_plan = Arc::clone(&ok_node).replace_children(
            vec![
                Arc::clone(&child).replace_children(
                    vec![Arc::clone(&child)],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?,
                Arc::clone(&child),
            ],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;

        // Test: check should pass with same schema
        let equal_schema = ok_plan.schema();
        OptimizationInvariantChecker::new(&rule).check(&ok_plan, &equal_schema)?;

        // Test: should fail with schema changed
        let different_schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Boolean, false)]));
        let expected_err = OptimizationInvariantChecker::new(&rule)
            .check(&ok_plan, &different_schema)
            .unwrap_err();
        assert!(expected_err.to_string().contains("PhysicalOptimizer rule 'OptimizerRuleWithSchemaCheck' failed. Schema mismatch."));

        // The recursive `check_invariants` walk only runs under `debug_assertions`
        // (see `OptimizationInvariantChecker::check`). In release builds the walk is
        // skipped, so the checker returns `Ok` rather than surfacing the node's error.

        // Test: should fail when extension node fails it's own invariant check
        let failing_node: Arc<dyn ExecutionPlan> = Arc::new(InvariantFailsExtensionNode);
        let result = OptimizationInvariantChecker::new(&rule)
            .check(&failing_node, &ok_plan.schema());
        if cfg!(debug_assertions) {
            assert!(result.unwrap_err().to_string().contains(
                "extension node failed it's user-defined always-invariant check"
            ));
        } else {
            assert!(result.is_ok());
        }

        // Test: should fail when descendent extension node fails
        let failing_node: Arc<dyn ExecutionPlan> = Arc::new(InvariantFailsExtensionNode);
        let invalid_plan = ok_node.replace_children(
            vec![
                Arc::clone(&child).replace_children(
                    vec![Arc::clone(&failing_node)],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?,
                Arc::clone(&child),
            ],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let result = OptimizationInvariantChecker::new(&rule)
            .check(&invalid_plan, &ok_plan.schema());
        if cfg!(debug_assertions) {
            assert!(result.unwrap_err().to_string().contains(
                "extension node failed it's user-defined always-invariant check"
            ));
        } else {
            assert!(result.is_ok());
        }

        Ok(())
    }

    /// Extension Node which fails the [`InvariantChecker`]
    /// if, and only if, [`InvariantLevel::Executable`]
    #[derive(Debug)]
    struct ExecutableInvariantFails;
    impl ExecutionPlan for ExecutableInvariantFails {
        fn name(&self) -> &str {
            "ExecutableInvariantFails"
        }
        fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
            match check {
                InvariantLevel::Always => Ok(()),
                InvariantLevel::Executable => plan_err!(
                    "extension node failed it's user-defined executable-invariant check"
                ),
            }
        }
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::empty())
        }
        fn replace_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            unimplemented!()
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
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            unimplemented!()
        }
        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }
        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
    }
    impl DisplayAs for ExecutableInvariantFails {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "{}", self.name())
        }
    }

    #[test]
    fn test_invariant_checker_levels() -> Result<()> {
        // plan that passes the always-invariant, but fails the executable check
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ExecutableInvariantFails);

        // Test: check should pass with less stringent Always check
        InvariantChecker(InvariantLevel::Always).check(&plan)?;

        // Test: should fail the executable check
        let expected_err = InvariantChecker(InvariantLevel::Executable)
            .check(&plan)
            .unwrap_err();
        assert!(expected_err.to_string().contains(
            "extension node failed it's user-defined executable-invariant check"
        ));

        // Test: should fail when descendent extension node fails
        let failing_node: Arc<dyn ExecutionPlan> = Arc::new(ExecutableInvariantFails);
        let ok_node: Arc<dyn ExecutionPlan> = Arc::new(OkExtensionNode(vec![]));
        let child = Arc::clone(&ok_node);
        let plan = ok_node.replace_children(
            vec![
                Arc::clone(&child).replace_children(
                    vec![Arc::clone(&failing_node)],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?,
                Arc::clone(&child),
            ],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let expected_err = InvariantChecker(InvariantLevel::Executable)
            .check(&plan)
            .unwrap_err();
        assert!(expected_err.to_string().contains(
            "extension node failed it's user-defined executable-invariant check"
        ));

        Ok(())
    }

    // Reproducer for DataFusion issue #17405:
    //
    // The following SQL is semantically invalid. Notably, the `SELECT left_table.a, right_table.a`
    // clause is missing from the explicit logical plan:
    //
    // SELECT a FROM (
    //       -- SELECT left_table.a, right_table.a
    //       FROM left_table
    //       FULL JOIN right_table ON left_table.a = right_table.a
    // ) AS alias
    // GROUP BY a;
    //
    // As a result, the variables within `alias` subquery are not properly distinguished, which
    // leads to a bug for logical and physical planning.
    //
    // The fix is to implicitly insert a Projection node to represent the missing SELECT clause to
    // ensure each field is correctly aliased to a unique name when the SubqueryAlias node is added.
    #[tokio::test]
    async fn subquery_alias_confusing_the_optimizer() -> Result<()> {
        let state = make_session_state();

        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let schema = Arc::new(schema);

        let table = MemTable::try_new(schema.clone(), vec![vec![]])?;
        let table = Arc::new(table);

        let source = DefaultTableSource::new(table);
        let source = Arc::new(source);

        let left = LogicalPlanBuilder::scan("left", source.clone(), None)?;
        let right = LogicalPlanBuilder::scan("right", source, None)?.build()?;

        let join_keys = (
            vec![Column::new(Some("left"), "a")],
            vec![Column::new(Some("right"), "a")],
        );

        let join = left.join(right, JoinType::Full, join_keys, None)?.build()?;

        let alias = subquery_alias(join, "alias")?;

        let planner = DefaultPhysicalPlanner::default();

        let logical_plan = LogicalPlanBuilder::new(alias)
            .aggregate(vec![col("a:1")], Vec::<Expr>::new())?
            .build()?;
        let _physical_plan = planner.create_physical_plan(&logical_plan, &state).await?;

        let optimized_logical_plan = state.optimize(&logical_plan)?;
        let _optimized_physical_plan = planner
            .create_physical_plan(&optimized_logical_plan, &state)
            .await?;

        Ok(())
    }

    // --- Tests for aggregate schema mismatch error messages ---

    use crate::catalog::TableProvider;
    use datafusion_catalog::Session;
    use datafusion_expr::TableType;

    /// A TableProvider that returns schemas for logical planning vs physical planning.
    /// Used to test schema mismatch error messages.
    #[derive(Debug)]
    struct MockSchemaTableProvider {
        logical_schema: SchemaRef,
        physical_schema: SchemaRef,
    }

    #[async_trait]
    impl TableProvider for MockSchemaTableProvider {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.logical_schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&[usize]>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(NoOpExecutionPlan::new(Arc::clone(
                &self.physical_schema,
            ))))
        }
    }

    /// Attempts to plan a query with potentially mismatched schemas.
    async fn plan_with_schemas(
        logical_schema: SchemaRef,
        physical_schema: SchemaRef,
        query: &str,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let provider = MockSchemaTableProvider {
            logical_schema,
            physical_schema,
        };
        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(provider)).unwrap();

        ctx.sql(query).await.unwrap().create_physical_plan().await
    }

    #[tokio::test]
    // When schemas match, planning proceeds past the schema_satisfied_by check
    // and succeeds.
    async fn test_aggregate_schema_check_passes() {
        let schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));

        plan_with_schemas(
            Arc::clone(&schema),
            schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_metadata() {
        let logical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let physical_schema = Arc::new(
            Schema::new(vec![Field::new("c1", DataType::Int32, false)])
                .with_metadata(HashMap::from([("key".into(), "value".into())])),
        );

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "schema metadata differs");
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_field_count() {
        let logical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ]));

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "Different number of fields");
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_field_name() {
        let logical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let physical_schema = Arc::new(Schema::new(vec![Field::new(
            "different_name",
            DataType::Int32,
            false,
        )]));

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "field name at index");
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_field_type() {
        let logical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let physical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int64, false)]));

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "field data type at index");
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_field_nullability() {
        let logical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let physical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, true)]));

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "field nullability at index");
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_field_metadata() {
        let logical_schema =
            Arc::new(Schema::new(vec![Field::new("c1", DataType::Int32, false)]));
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false)
                .with_metadata(HashMap::from([("key".into(), "value".into())])),
        ]));

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "field metadata at index");
    }

    #[tokio::test]
    async fn test_aggregate_schema_mismatch_multiple() {
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Utf8, false),
        ]));
        let physical_schema = Arc::new(
            Schema::new(vec![
                Field::new("c1", DataType::Int64, true)
                    .with_metadata(HashMap::from([("key".into(), "value".into())])),
                Field::new("c2", DataType::Utf8, false),
            ])
            .with_metadata(HashMap::from([(
                "schema_key".into(),
                "schema_value".into(),
            )])),
        );

        let err = plan_with_schemas(
            logical_schema,
            physical_schema,
            "SELECT count(*) FROM test GROUP BY c1",
        )
        .await
        .unwrap_err();

        // Verify all applicable error fragments are present
        let err_str = err.to_string();
        assert_contains!(&err_str, "schema metadata differs");
        assert_contains!(&err_str, "field data type at index");
        assert_contains!(&err_str, "field nullability at index");
        assert_contains!(&err_str, "field metadata at index");
    }

    #[derive(Debug)]
    struct MockTableSource {
        schema: SchemaRef,
    }

    impl TableSource for MockTableSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    struct MockTableScanExtensionPlanner;

    #[async_trait]
    impl ExtensionPlanner for MockTableScanExtensionPlanner {
        async fn plan_extension(
            &self,
            _planner: &dyn PhysicalPlanner,
            _node: &dyn UserDefinedLogicalNode,
            _logical_inputs: &[&LogicalPlan],
            _physical_inputs: &[Arc<dyn ExecutionPlan>],
            _session_state: &dyn Session,
            _planning_ctx: &PhysicalPlanningContext,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
            Ok(None)
        }

        async fn plan_table_scan(
            &self,
            _planner: &dyn PhysicalPlanner,
            scan: &TableScan,
            _session_state: &dyn Session,
            _planning_ctx: &PhysicalPlanningContext,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
            if scan.source.is::<MockTableSource>() {
                Ok(Some(Arc::new(EmptyExec::new(Arc::clone(
                    scan.projected_schema.inner(),
                )))))
            } else {
                Ok(None)
            }
        }
    }

    #[tokio::test]
    async fn test_table_scan_extension_planner() {
        let session_state = make_session_state();
        let planner = Arc::new(MockTableScanExtensionPlanner);
        let physical_planner =
            DefaultPhysicalPlanner::with_extension_planners(vec![planner]);

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        let table_source = Arc::new(MockTableSource {
            schema: Arc::clone(&schema),
        });
        let logical_plan = LogicalPlanBuilder::scan("test", table_source, None)
            .unwrap()
            .build()
            .unwrap();

        let plan = physical_planner
            .create_physical_plan(&logical_plan, &session_state)
            .await
            .unwrap();

        assert_eq!(plan.schema(), schema);
        assert!(plan.is::<EmptyExec>());
    }
}

#[cfg(test)]
mod materialized_cte_tests {
    use super::*;
    use crate::execution::session_state::SessionStateBuilder;
    use crate::physical_plan::Partitioning;
    use crate::physical_plan::repartition::RepartitionExec;
    use crate::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
    use crate::prelude::{SessionConfig, SessionContext};
    use arrow::array::AsArray;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::stats::Precision;
    use datafusion_common::test_util::batches_to_sort_string;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const QUERY: &str = "WITH c AS MATERIALIZED \
           (SELECT column1 AS g, sum(column2) AS s FROM t GROUP BY column1) \
         SELECT g, max(s) FROM c GROUP BY g";
    const MIRROR_SCAN: &str =
        "MaterializedCteScanExec: name=c, partitioning=Hash([g@0], 4)";

    /// Changes the partitioning of every CTE body that it sees, when a scan
    /// in the plan reports the partitioning of a body. No correct rule does
    /// this. It would make each plan in which a scan has the properties of
    /// its body wrong.
    #[derive(Debug)]
    struct RepartitionMirroredBodies;

    impl PhysicalOptimizerRule for RepartitionMirroredBodies {
        fn optimize(
            &self,
            plan: Arc<dyn ExecutionPlan>,
            _config: &ConfigOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if !displayable(plan.as_ref())
                .indent(true)
                .to_string()
                .contains(MIRROR_SCAN)
            {
                return Ok(plan);
            }
            plan.transform_up(|node| {
                let Some(cte) = node.downcast_ref::<MaterializedCteExec>() else {
                    return Ok(Transformed::no(node));
                };
                let body = Arc::new(RepartitionExec::try_new(
                    Arc::clone(cte.body()),
                    Partitioning::RoundRobinBatch(3),
                )?);
                let continuation = Arc::clone(node.children()[1]);
                node.replace_children(
                    vec![body, continuation],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
                .map(Transformed::yes)
            })
            .map(|t| t.data)
        }

        fn name(&self) -> &str {
            "RepartitionMirroredBodies"
        }

        fn schema_check(&self) -> bool {
            true
        }
    }

    /// Counts the plans that the optimizer runs on.
    #[derive(Debug, Default)]
    struct CountRuns(AtomicUsize);

    impl PhysicalOptimizerRule for CountRuns {
        fn optimize(
            &self,
            plan: Arc<dyn ExecutionPlan>,
            _config: &ConfigOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(plan)
        }

        fn name(&self) -> &str {
            "CountRuns"
        }

        fn schema_check(&self) -> bool {
            true
        }
    }

    /// Plans and runs [`QUERY`]. Returns the plan, the results and the
    /// number of optimizer runs.
    async fn plan_and_run(
        rule: Option<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    ) -> Result<(String, String, usize)> {
        let runs = Arc::new(CountRuns::default());
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .set_str("datafusion.sql_parser.dialect", "PostgreSQL");
        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features();
        if let Some(rule) = rule {
            builder = builder.with_physical_optimizer_rule(rule);
        }
        builder = builder.with_physical_optimizer_rule(Arc::clone(&runs) as _);
        let ctx = SessionContext::new_with_state(builder.build());
        ctx.sql("CREATE TABLE t AS VALUES (1, 10), (1, 20), (2, 30)")
            .await?
            .collect()
            .await?;
        let df = ctx.sql(QUERY).await?;
        let before = runs.0.load(Ordering::Relaxed);
        let plan = df.clone().create_physical_plan().await?;
        let runs = runs.0.load(Ordering::Relaxed) - before;
        let plan = displayable(plan.as_ref()).indent(true).to_string();
        let results = batches_to_sort_string(&df.collect().await?);
        Ok((plan, results, runs))
    }

    /// The scan gets the partitioning of the CTE body, so the aggregate above
    /// it has no `RepartitionExec`. The body is optimized one time on its own,
    /// and the full plan one time.
    #[tokio::test]
    async fn scan_has_partitioning_of_body() -> Result<()> {
        let (plan, results, runs) = plan_and_run(None).await?;
        assert_eq!(runs, 2);
        assert!(plan.contains(MIRROR_SCAN), "{plan}");
        assert_eq!(plan.matches("RepartitionExec").count(), 1, "{plan}");
        insta::assert_snapshot!(results, @r"
        +---+----------+
        | g | max(c.s) |
        +---+----------+
        | 1 | 30       |
        | 2 | 30       |
        +---+----------+
        ");
        Ok(())
    }

    /// Each partition of a scan that replays one body partition has the
    /// statistics of that body partition.
    #[tokio::test]
    async fn scan_has_partition_statistics_of_body() -> Result<()> {
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .set_str("datafusion.sql_parser.dialect", "PostgreSQL");
        let ctx = SessionContext::new_with_config(config);
        ctx.sql(
            "CREATE TABLE t AS SELECT value % 50 AS column1, value AS column2 \
             FROM generate_series(1, 4000)",
        )
        .await?
        .collect()
        .await?;
        let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        let mut cte = None;
        let mut scan = None;
        plan.apply(|node| {
            if node.downcast_ref::<MaterializedCteExec>().is_some() {
                cte = Some(Arc::clone(node));
            }
            if node.downcast_ref::<MaterializedCteScanExec>().is_some() {
                scan = Some(Arc::clone(node));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let body = Arc::clone(cte.unwrap().children()[0]);
        let scan = scan.unwrap();
        assert_eq!(scan.output_partitioning().partition_count(), 4);
        let context = StatisticsContext::new();
        for partition in 0..4 {
            let args = StatisticsArgs::new().with_partition(Some(partition));
            let body_statistics = context.compute(body.as_ref(), &args)?;
            let scan_statistics = context.compute(scan.as_ref(), &args)?;
            assert_ne!(scan_statistics.num_rows, Precision::Absent);
            assert_eq!(scan_statistics, body_statistics);
        }
        Ok(())
    }

    /// In `EXPLAIN VERBOSE`, the plans after each rule show the frozen node
    /// with its body, and the final plan shows the `MaterializedCteExec`.
    #[tokio::test]
    async fn explain_verbose_shows_frozen_body() -> Result<()> {
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .set_str("datafusion.sql_parser.dialect", "PostgreSQL");
        let ctx = SessionContext::new_with_config(config);
        ctx.sql("CREATE TABLE t AS VALUES (1, 10), (1, 20), (2, 30)")
            .await?
            .collect()
            .await?;
        let batches = ctx
            .sql(&format!("EXPLAIN VERBOSE {QUERY}"))
            .await?
            .collect()
            .await?;
        let mut plans = vec![];
        for batch in &batches {
            let plan_type = batch.column(0).as_string::<i32>();
            let plan = batch.column(1).as_string::<i32>();
            for row in 0..batch.num_rows() {
                plans.push((
                    plan_type.value(row).to_string(),
                    plan.value(row).to_string(),
                ));
            }
        }
        let after_rules = plans
            .iter()
            .filter(|(plan_type, plan)| {
                plan_type.starts_with("physical_plan after")
                    && plan != "SAME TEXT AS ABOVE"
            })
            .collect::<Vec<_>>();
        assert!(!after_rules.is_empty());
        for (plan_type, plan) in after_rules {
            let lines = plan.lines().collect::<Vec<_>>();
            let frozen = lines
                .iter()
                .position(|line| line.contains("FrozenMaterializedCteExec: name=c"))
                .unwrap_or_else(|| panic!("{plan_type}:\n{plan}"));
            // The first child is the body, which computes `s`.
            assert!(
                lines[frozen + 1].contains(
                    "ProjectionExec: expr=[column1@0 as g, sum(t.column2)@1 as s]"
                ),
                "{plan_type}:\n{plan}"
            );
        }
        let (_, final_plan) = plans
            .iter()
            .find(|(plan_type, _)| plan_type == "physical_plan")
            .unwrap();
        assert!(
            final_plan.contains("MaterializedCteExec: name=c"),
            "{final_plan}"
        );
        assert!(!final_plan.contains("Frozen"), "{final_plan}");
        Ok(())
    }

    /// A rule that runs after the scans got the properties of the body does
    /// not see the body, so it cannot change it.
    #[tokio::test]
    async fn optimized_body_is_hidden_from_later_rules() -> Result<()> {
        let (plan, results, runs) =
            plan_and_run(Some(Arc::new(RepartitionMirroredBodies))).await?;
        assert_eq!(runs, 2);
        assert!(plan.contains(MIRROR_SCAN), "{plan}");
        assert!(!plan.contains("RoundRobinBatch(3)"), "{plan}");
        assert_eq!(plan.matches("RepartitionExec").count(), 1, "{plan}");
        insta::assert_snapshot!(results, @r"
        +---+----------+
        | g | max(c.s) |
        +---+----------+
        | 1 | 30       |
        | 2 | 30       |
        +---+----------+
        ");
        Ok(())
    }
}
