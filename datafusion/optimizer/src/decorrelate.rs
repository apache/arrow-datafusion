// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`PullUpCorrelatedExpr`] converts correlated subqueries to `Joins`

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::push_down_filter::lr_is_preserved;
use crate::simplify_expressions::ExprSimplifier;
use crate::utils::{aggregate_emits_on_empty_input, replace_qualified_name};

use arrow::array::Array;
use arrow::datatypes::DataType;
use datafusion_common::nested_struct::is_injective_cast;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion_common::utils::has_float_leaf;
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, HashMap, Result, ScalarValue, assert_or_internal_err,
    plan_err,
};
use datafusion_expr::expr::{Alias, GroupingSet};
use datafusion_expr::expr_rewriter::strip_outer_reference;
use datafusion_expr::logical_plan::builder::unique_field_aliases;
use datafusion_expr::logical_plan::{Join, JoinType, Unnest};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::{collect_subquery_cols, conjunction, split_conjunction};
use datafusion_expr::{
    Aggregate, BinaryExpr, Cast, Distinct, EmptyRelation, Expr, ExprSchemable, FetchType,
    LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCtePlan, Operator,
    SkipType, Window, expr, lit,
};

/// This struct rewrite the sub query plan by pull up the correlated
/// expressions(contains outer reference columns) from the inner subquery's
/// 'Filter'. It adds the inner reference columns to the 'Projection' or
/// 'Aggregate' of the subquery if they are missing, so that they can be
/// evaluated by the parent operator as the join condition.
#[derive(Debug)]
pub struct PullUpCorrelatedExpr {
    pub join_filters: Vec<Expr>,
    /// mapping from the plan to its holding correlated columns
    pub correlated_subquery_cols_map: HashMap<LogicalPlan, BTreeSet<Column>>,
    pub in_predicate_opt: Option<Expr>,
    /// Is this an Exists(Not Exists) SubQuery. Defaults to **FALSE**
    pub exists_sub_query: bool,
    /// Can the correlated expressions be pulled up. Defaults to **TRUE**
    pub can_pull_up: bool,
    /// Indicates if we encounter any correlated expression that can not be pulled up
    /// above a aggregation without changing the meaning of the query.
    can_pull_over_aggregation: bool,
    /// Whether every correlated conjunct seen so far passes
    /// [`is_partitionable_equality`], so a Window above them can partition by their
    /// columns.
    can_extend_partition_by: bool,
    /// Do we need to handle [the count bug] during the pull up process.
    ///
    /// The "count bug" was described in [Optimization of Nested SQL
    /// Queries Revisited](https://dl.acm.org/doi/pdf/10.1145/38714.38723). This bug is
    /// not specific to the COUNT function, and it can occur with any aggregate function,
    /// such as SUM, AVG, etc. The anomaly arises because aggregates fail to distinguish
    /// between an empty set and null values when optimizing a correlated query as a join.
    /// Here, we use "the count bug" to refer to all such cases.
    ///
    /// [the count bug]: https://github.com/apache/datafusion/issues/10553
    pub need_handle_count_bug: bool,
    /// mapping from the plan to its expressions' evaluation result on empty batch
    pub collected_count_expr_map: HashMap<LogicalPlan, ExprResultMap>,
    /// pull up having expr, which must be evaluated after the Join
    pub pull_up_having_expr: Option<Expr>,
    /// Outer-reference conditions from a `Filter` that sits directly above a
    /// count-bug `Aggregate`: a `HAVING` clause (or an outer-only filter)
    /// that filters the aggregate *output*. Unlike `join_filters`, these do
    /// not merely correlate the two sides: an unmatched LEFT JOIN row may
    /// mean one of them rejected the group rather than that no group
    /// matched, and a scalar subquery must yield NULL for a rejected group.
    /// `build_join` uses them to reject such queries up front.
    pub having_like_join_filters: Vec<Expr>,
    /// whether we have converted a scalar aggregation into a group aggregation. When unnesting
    /// lateral joins, we need to produce a left outer join in such cases.
    ///
    /// An `Aggregate` above stops the pull up when this is set. `f_up` visits
    /// the aggregate that sets it before any node above.
    pub pulled_up_scalar_agg: bool,
    /// Whether the pull up added a correlated column to the `GROUP BY` of an
    /// aggregate that had none. Unlike [`Self::pulled_up_scalar_agg`], an
    /// uncorrelated aggregate visited after a correlated filter leaves it unset.
    regrouped_scalar_agg: bool,
    /// Whether an `Unnest` above a regrouped scalar aggregate may emit more
    /// than one row per input group, which would duplicate outer rows in a
    /// `LEFT JOIN` used for count-bug compensation.
    pub(crate) unnest_may_multiply_rows: bool,
    /// Every correlated conjunct that a `Filter` of the subquery applies,
    /// before `remove_duplicated_filter` drops the ones that the `IN`
    /// predicate already covers. The outer references are kept, so that a
    /// subquery column and an outer column with the same qualified name stay
    /// apart.
    ///
    /// `join_filters` holds only the conjuncts that the join still needs.
    /// This list is what the subquery enforces on its own rows. The caller
    /// uses it to tell if a join key can be NULL inside the scope of an outer
    /// row: `x IN (SELECT y FROM .. WHERE y = x)` keeps every NULL `y` out of
    /// its result, although `join_filters` no longer says so.
    ///
    /// The list is cleared when the pull up passes a node that can put a NULL
    /// back into such a column: an outer join, a union or a grouping set.
    pub correlated_filters: Vec<Expr>,
    /// Columns each node on the path from the subquery's root to the node
    /// [`Self::f_down`]/[`Self::f_up`] is currently visiting reads in its own
    /// expressions: one entry per node on that path, pushed in `f_down` and
    /// popped in `f_up`. When `f_up` visits an `Aggregate`, this holds every
    /// node strictly above it - its own entry is popped first - so a
    /// grouping set that omits a correlated column can tell whether
    /// something above it reads the column the pull up would fill in.
    column_refs_above: Vec<BTreeSet<Column>>,
    /// For each node on that same path, whether it returns rows based only on
    /// whether its input has rows (see [`depends_only_on_input_having_rows`]). One
    /// entry per node, pushed and popped with [`Self::column_refs_above`].
    /// `f_down`'s `Limit` arm reads it: a `Limit` is only dropped from an
    /// `EXISTS` subquery when this holds for every node above it.
    depends_only_on_input_having_rows_above: Vec<bool>,
    /// For each node on that same path, how many plans [`Self::alias_order`]
    /// held when `f_down` reached the node. Pushed and popped with
    /// [`Self::column_refs_above`].
    aliases_before: Vec<usize>,
    /// Each `SubqueryAlias` plan `f_up` has returned so far, in the order it
    /// first did, and whether it has had facts in
    /// `correlated_subquery_cols_map` or `collected_count_expr_map`.
    ///
    /// Both maps are keyed by the plan value, so two equal `SubqueryAlias`
    /// nodes at different places in the subquery share one entry, and one of
    /// them reads or replaces the facts of the other. When a node returns a
    /// `SubqueryAlias` plan that some node outside its own subtree returned
    /// first, and either of them has facts, the pull up stops. See
    /// <https://github.com/apache/datafusion/issues/26692>.
    alias_order: HashMap<LogicalPlan, (usize, bool)>,
}

impl Default for PullUpCorrelatedExpr {
    fn default() -> Self {
        Self::new()
    }
}

impl PullUpCorrelatedExpr {
    pub fn new() -> Self {
        Self {
            join_filters: vec![],
            correlated_subquery_cols_map: HashMap::new(),
            in_predicate_opt: None,
            exists_sub_query: false,
            can_pull_up: true,
            can_pull_over_aggregation: true,
            can_extend_partition_by: true,
            need_handle_count_bug: false,
            collected_count_expr_map: HashMap::new(),
            pull_up_having_expr: None,
            having_like_join_filters: Vec::new(),
            pulled_up_scalar_agg: false,
            regrouped_scalar_agg: false,
            unnest_may_multiply_rows: false,
            correlated_filters: Vec::new(),
            column_refs_above: Vec::new(),
            depends_only_on_input_having_rows_above: Vec::new(),
            aliases_before: Vec::new(),
            alias_order: HashMap::new(),
        }
    }

    /// Set if we need to handle [the count bug] during the pull up process
    ///
    /// [the count bug]: https://github.com/apache/datafusion/issues/10553
    pub fn with_need_handle_count_bug(mut self, need_handle_count_bug: bool) -> Self {
        self.need_handle_count_bug = need_handle_count_bug;
        self
    }

    /// Set the in_predicate_opt
    pub fn with_in_predicate_opt(mut self, in_predicate_opt: Option<Expr>) -> Self {
        self.in_predicate_opt = in_predicate_opt;
        self
    }

    /// Set if this is an Exists(Not Exists) SubQuery
    pub fn with_exists_sub_query(mut self, exists_sub_query: bool) -> Self {
        self.exists_sub_query = exists_sub_query;
        self
    }
}

/// The outcome of trying to fold the pull up's columns into a grouping set
/// `Aggregate`. See [`PullUpCorrelatedExpr::grouping_sets_pull_up_outcome`].
#[derive(Debug, PartialEq, Eq)]
enum GroupingSetsPullUp {
    /// Every set already groups by the columns; the aggregate's `group_expr`
    /// stays as it is.
    NoColumnsToAdd,
    /// Some set leaves a required column out, but extending every set with it
    /// changes nothing the rest of the query can observe.
    SafeToExtend,
    /// Some set leaves a required column out, and extending every set with it
    /// would change what the query returns.
    Unsafe,
}

/// Used to indicate the unmatched rows from the inner(subquery) table after the left out Join
/// This is used to handle [the Count bug]
///
/// [the Count bug]: https://github.com/apache/datafusion/issues/10553
pub const UN_MATCHED_ROW_INDICATOR: &str = "__always_true";

/// Mapping from expr display name to its evaluation result on empty record
/// batch (for example: 'count(*)' is 'ScalarValue(0)', 'count(*) + 2' is
/// 'ScalarValue(2)')
pub type ExprResultMap = HashMap<String, Expr>;

impl TreeNodeRewriter for PullUpCorrelatedExpr {
    type Node = LogicalPlan;

    fn f_down(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        // Tracks the columns this node's own expressions read, so a
        // descendant `Aggregate` can later tell what reads above it. Popped
        // by the matching `f_up` call for this same node.
        let mut column_refs = BTreeSet::new();
        for expr in plan.expressions() {
            column_refs.extend(expr.column_refs().into_iter().cloned());
        }
        self.column_refs_above.push(column_refs);
        self.depends_only_on_input_having_rows_above
            .push(depends_only_on_input_having_rows(&plan));
        self.aliases_before.push(self.alias_order.len());

        // This match is exhaustive on purpose. A correlated filter moves above
        // a node only when the node is known to keep the result the same. Add
        // each new `LogicalPlan` variant to one of the groups below.
        match plan {
            LogicalPlan::Filter(_) => Ok(Transformed::no(plan)),
            // Subquery nodes are scope boundaries for correlation. A nested
            // Subquery's outer references belong to a different decorrelation
            // level and must not be pulled up into the current scope.
            LogicalPlan::Subquery(_) => {
                Ok(Transformed::new(plan, false, TreeNodeRecursion::Jump))
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(ref cte))
                if !cte.cte.all_out_ref_exprs().is_empty() =>
            {
                // A correlated body would have to run once per outer row.
                Ok(self.stop_pull_up(plan))
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                // Only the continuation can hold correlated expressions. Rewrite
                // it alone, so that the body shared by every scan keeps its schema.
                let continuation =
                    Arc::unwrap_or_clone(cte.continuation).rewrite(self)?;
                Ok(Transformed::new(
                    LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                        MaterializedCte {
                            continuation: Arc::new(continuation.data),
                            ..cte
                        },
                    )),
                    continuation.transformed,
                    TreeNodeRecursion::Jump,
                ))
            }
            // A correlated filter can only move above a join from a side whose
            // rows the join preserves. Below the side an outer join fills with
            // NULLs, the filter decides which rows are unmatched, so pulling it
            // above the join changes the result. The side a semi, anti or mark
            // join does not output cannot give its columns to a pulled up
            // filter either.
            LogicalPlan::Join(ref join) if !correlated_inputs_are_preserved(join) => {
                Ok(self.stop_pull_up(plan))
            }
            // An ASOF join keeps each left row once, so a filter on the left
            // side can move above it. A filter on the right side selects the
            // rows the join can match, so it must stay below the join.
            LogicalPlan::AsOfJoin(ref join) if holds_outer_reference(&join.right) => {
                Ok(self.stop_pull_up(plan))
            }
            // An Unnest replaces the column it unnests with the values of that
            // column, so a filter on it means something else above the
            // Unnest. The output column loses its qualifier, so compare names.
            // The SQL planner unnests a new `__unnest_placeholder` column and
            // passes the original column through, so this only stops plans
            // built with `unnest_column` and similar.
            LogicalPlan::Unnest(ref unnest)
                if correlated_filter_columns(&unnest.input).iter().any(|col| {
                    unnest
                        .exec_columns
                        .iter()
                        .any(|exec_col| exec_col.name == col.name)
                }) =>
            {
                Ok(self.stop_pull_up(plan))
            }
            // A correlated filter cannot move out of one input of a Union, and
            // `f_up` does not add its columns to a Sort or an Extension, so no
            // correlated filter may be below these nodes.
            LogicalPlan::Union(_) | LogicalPlan::Sort(_) | LogicalPlan::Extension(_) => {
                if holds_outer_reference(&plan) {
                    Ok(self.stop_pull_up(plan))
                } else {
                    Ok(Transformed::no(plan))
                }
            }
            // For EXISTS only emptiness matters, so `f_down` removes or
            // replaces a Limit over a correlated filter where it can. Any other
            // Limit keeps the correlated filters below it.
            LogicalPlan::Limit(ref limit) => {
                if !holds_outer_reference(&plan) {
                    return Ok(Transformed::no(plan));
                }
                if !self.exists_sub_query {
                    return Ok(self.stop_pull_up(plan));
                }
                // A `LIMIT 0` always gives an empty input, whatever is
                // above it, so it becomes an empty relation.
                let fetch = limit.get_fetch_type()?;
                if matches!(fetch, FetchType::Literal(Some(0))) {
                    return Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                        EmptyRelation {
                            produce_one_row: false,
                            schema: Arc::clone(limit.input.schema()),
                        },
                    )));
                }
                // `EXISTS` asks whether the whole subquery returns a row, not
                // whether this `Limit` does. If a node above the `Limit` looks
                // at which rows it gets, such as a `Filter` or the `HAVING` in
                // https://github.com/apache/datafusion/issues/26629, removing
                // the `Limit` hands it different rows and can change the
                // answer, so the `Limit` has to stay.
                let (_, above) = self
                    .depends_only_on_input_having_rows_above
                    .split_last()
                    .expect("f_down pushed this Limit's own entry");
                if !above.iter().all(|follows| *follows) {
                    return Ok(self.stop_pull_up(plan));
                }

                match (limit.get_skip_type()?, fetch) {
                    (SkipType::Literal(0), FetchType::Literal(_)) => {
                        // The rewriter does not call `f_down` on the returned
                        // node, so do it here. This call pushes its own
                        // entry onto `column_refs_above`; pop the one this
                        // call pushed for the `Limit` itself first; only one
                        // `f_up` call reaches this tree position once `Limit`
                        // is gone, so only one entry must remain pushed.
                        self.column_refs_above.pop();
                        self.depends_only_on_input_having_rows_above.pop();
                        self.aliases_before.pop();
                        let mut t = self.f_down((*limit.input).clone())?;
                        t.transformed = true;
                        Ok(t)
                    }
                    _ => Ok(self.stop_pull_up(plan)),
                }
            }
            // A correlated filter below these nodes can move above them. The
            // node itself must not hold an outer reference, because only a
            // Filter gives its outer references to the join.
            // - `f_up` adds the columns the pulled up filter needs to a
            //   Projection or an Aggregate, and checks that the filter can move
            //   above an Aggregate.
            // - A `DISTINCT` shares the exemption of an Aggregate without
            //   aggregate functions: its output takes the columns the node
            //   below it adds, so they become part of its keys. This is only
            //   right when the pulled up filter fixes those columns for each
            //   outer row. A non-equality filter can return duplicates, see
            //   https://github.com/apache/datafusion/issues/25808.
            // - A Window keeps or drops whole partitions when the filter reads
            //   only its `PARTITION BY` columns. For other filters, `f_up` adds
            //   the columns of a column equality to `PARTITION BY` and keeps
            //   the subquery correlated in the remaining cases.
            // - An Unnest maps each input row to its own output rows, so a
            //   filter on a column it passes through keeps the same rows.
            //   The arm above checks that the filter does not read an unnested
            //   column.
            LogicalPlan::Projection(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Distinct(Distinct::All(_))
            | LogicalPlan::Window(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::AsOfJoin(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::TableScan(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_))
            | LogicalPlan::Values(_) => {
                if plan.contains_outer_reference() {
                    // the unsupported cases, the plan expressions contain out
                    // reference columns
                    Ok(self.stop_pull_up(plan))
                } else {
                    Ok(Transformed::no(plan))
                }
            }
            // A correlated filter below these nodes cannot move above them:
            // - `DISTINCT ON` keeps the first row of each group, so the filter
            //   changes which row is first.
            // - A RecursiveQuery repeats its recursive term.
            // - The other nodes are not queries and are not in a subquery.
            LogicalPlan::Distinct(Distinct::On(_))
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Show(_) => {
                if holds_outer_reference(&plan) {
                    Ok(self.stop_pull_up(plan))
                } else {
                    Ok(Transformed::no(plan))
                }
            }
        }
    }

    fn f_up(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        // Pop this node's own entry, pushed by the matching `f_down` call, so
        // `column_refs_above` holds only the nodes strictly above `plan`.
        self.column_refs_above.pop();
        self.depends_only_on_input_having_rows_above.pop();
        let aliases_before = self.aliases_before.pop().unwrap_or(0);

        let transformed = self.pull_up(plan)?;
        if matches!(transformed.data, LogicalPlan::SubqueryAlias(_)) {
            let has_facts = self.has_facts(&transformed.data);
            let next_order = self.alias_order.len();
            match self.alias_order.get_mut(&transformed.data) {
                Some((order, had_facts)) => {
                    if *order < aliases_before && (*had_facts || has_facts) {
                        self.can_pull_up = false;
                    }
                    *had_facts |= has_facts;
                }
                None => {
                    self.alias_order
                        .insert(transformed.data.clone(), (next_order, has_facts));
                }
            }
        }
        Ok(transformed)
    }
}

impl PullUpCorrelatedExpr {
    /// Whether `plan` has an entry with something in it in either map.
    fn has_facts(&self, plan: &LogicalPlan) -> bool {
        self.correlated_subquery_cols_map
            .get(plan)
            .is_some_and(|cols| !cols.is_empty())
            || self
                .collected_count_expr_map
                .get(plan)
                .is_some_and(|exprs| !exprs.is_empty())
    }

    /// The `f_up` step for one node, after its children.
    fn pull_up(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        // A node that null-extends or regroups rows can put a NULL back into
        // a column that a correlated filter below it rejected, so the filters
        // recorded so far no longer bound what the subquery returns.
        if !self.correlated_filters.is_empty() && may_reintroduce_nulls(&plan) {
            self.correlated_filters.clear();
        }
        let subquery_schema = plan.schema();
        match &plan {
            LogicalPlan::Filter(plan_filter) => {
                let subquery_filter_exprs = split_conjunction(&plan_filter.predicate);
                for &expr in subquery_filter_exprs.iter().filter(|e| e.contains_outer()) {
                    self.can_pull_over_aggregation &= can_pullup_over_aggregation(expr);
                    self.can_extend_partition_by &=
                        is_partitionable_equality(expr, plan_filter.input.schema());
                }
                for expr in &subquery_filter_exprs {
                    if expr.contains_outer() && !self.correlated_filters.contains(expr) {
                        self.correlated_filters.push((*expr).clone());
                    }
                }
                let (mut join_filters, subquery_filters) =
                    find_join_exprs(subquery_filter_exprs);
                if let Some(in_predicate) = &self.in_predicate_opt {
                    // in_predicate may be already included in the join filters, remove it from the join filters first.
                    join_filters = remove_duplicated_filter(join_filters, in_predicate)?;
                }
                // A `Filter` directly above a count-bug `Aggregate` is a
                // HAVING clause (or an outer-only filter above the aggregate):
                // its outer-reference conditions filter the aggregate *output*,
                // so a LEFT JOIN row can be unmatched either because the
                // correlation matched no group or because one of them rejected
                // the group. Record them so the scalar rewrite can tell the
                // two apart; where the output needs count-bug compensation it
                // rejects the query instead of guessing. A `Filter` below the
                // aggregate only prunes input rows and is left out.
                if self
                    .collected_count_expr_map
                    .contains_key(&*plan_filter.input)
                {
                    self.having_like_join_filters
                        .extend(join_filters.iter().cloned());
                }
                let correlated_subquery_cols =
                    collect_subquery_cols(&join_filters, subquery_schema)?;
                for expr in join_filters {
                    if !self.join_filters.contains(&expr) {
                        self.join_filters.push(expr)
                    }
                }

                let mut expr_result_map_for_count_bug = HashMap::new();
                let pull_up_expr_opt = if let Some(expr_result_map) =
                    self.collected_count_expr_map.get(&*plan_filter.input)
                {
                    if let Some(expr) = conjunction(subquery_filters.clone()) {
                        filter_exprs_evaluation_result_on_empty_batch(
                            &expr,
                            Arc::clone(plan_filter.input.schema()),
                            expr_result_map,
                            &mut expr_result_map_for_count_bug,
                        )?
                    } else {
                        None
                    }
                } else {
                    None
                };

                if self.exists_sub_query
                    && self.pull_up_having_expr.is_some()
                    && let Some(expr) = conjunction(subquery_filters.clone())
                {
                    let unqualified_expr = expr
                        .transform_up(|e| {
                            if let Expr::Column(Column { name, .. }) = &e {
                                Ok(Transformed::yes(Expr::Column(
                                    Column::new_unqualified(name),
                                )))
                            } else {
                                Ok(Transformed::no(e))
                            }
                        })
                        .data()?;
                    let combined = match self.pull_up_having_expr.take() {
                        Some(existing) => existing.and(unqualified_expr),
                        None => unqualified_expr,
                    };
                    self.pull_up_having_expr = Some(combined);
                    let new_plan =
                        LogicalPlanBuilder::from((*plan_filter.input).clone()).build()?;
                    let mut carried_correlated_cols = correlated_subquery_cols;
                    if let Some(existing) =
                        self.correlated_subquery_cols_map.get(&*plan_filter.input)
                    {
                        carried_correlated_cols.extend(existing.iter().cloned());
                    }
                    self.correlated_subquery_cols_map
                        .insert(new_plan.clone(), carried_correlated_cols);
                    if !expr_result_map_for_count_bug.is_empty() {
                        self.collected_count_expr_map
                            .insert(new_plan.clone(), expr_result_map_for_count_bug);
                    } else if let Some(input_map) = self
                        .collected_count_expr_map
                        .get(&*plan_filter.input)
                        .cloned()
                    {
                        self.collected_count_expr_map
                            .insert(new_plan.clone(), input_map);
                    }
                    return Ok(Transformed::yes(new_plan));
                }

                match (&pull_up_expr_opt, &self.pull_up_having_expr) {
                    (Some(_), Some(_)) => {
                        // Error path
                        plan_err!("Unsupported Subquery plan")
                    }
                    (Some(_), None) => {
                        self.pull_up_having_expr = pull_up_expr_opt;
                        let new_plan =
                            LogicalPlanBuilder::from((*plan_filter.input).clone())
                                .build()?;
                        self.correlated_subquery_cols_map
                            .entry(new_plan.clone())
                            .or_default()
                            .extend(correlated_subquery_cols);
                        Ok(Transformed::yes(new_plan))
                    }
                    (None, _) => {
                        // if the subquery still has filter expressions, restore them.
                        let mut plan =
                            LogicalPlanBuilder::from((*plan_filter.input).clone());
                        if let Some(expr) = conjunction(subquery_filters) {
                            plan = plan.filter(expr)?
                        }
                        let new_plan = plan.build()?;
                        self.correlated_subquery_cols_map
                            .entry(new_plan.clone())
                            .or_default()
                            .extend(correlated_subquery_cols);
                        Ok(Transformed::yes(new_plan))
                    }
                }
            }
            LogicalPlan::Projection(projection)
                if self.in_predicate_opt.is_some() || !self.join_filters.is_empty() =>
            {
                let mut local_correlated_cols = BTreeSet::new();
                collect_local_correlated_cols(
                    &plan,
                    &self.correlated_subquery_cols_map,
                    &mut local_correlated_cols,
                );
                // add missing columns to Projection
                let mut missing_exprs = self.collect_missing_exprs(
                    &projection.expr,
                    &local_correlated_cols,
                    projection.input.schema(),
                )?;

                let mut expr_result_map_for_count_bug = HashMap::new();
                if let Some(expr_result_map) =
                    self.collected_count_expr_map.get(&*projection.input)
                {
                    proj_exprs_evaluation_result_on_empty_batch(
                        &missing_exprs,
                        projection.input.schema(),
                        expr_result_map,
                        &mut expr_result_map_for_count_bug,
                    )?;
                    if !expr_result_map_for_count_bug.is_empty() {
                        // has count bug
                        let un_matched_row = Expr::Column(Column::new_unqualified(
                            UN_MATCHED_ROW_INDICATOR.to_string(),
                        ));
                        // add the unmatched rows indicator to the Projection expressions
                        missing_exprs.push(un_matched_row);
                    }
                }

                let new_plan = LogicalPlanBuilder::from((*projection.input).clone())
                    .project(missing_exprs)?
                    .build()?;
                if !expr_result_map_for_count_bug.is_empty() {
                    self.collected_count_expr_map
                        .insert(new_plan.clone(), expr_result_map_for_count_bug);
                }
                Ok(Transformed::yes(new_plan))
            }
            LogicalPlan::Aggregate(aggregate)
                if self.in_predicate_opt.is_some() || !self.join_filters.is_empty() =>
            {
                // A pulled up scalar aggregate below gives no row for unmatched
                // outer rows, so this aggregate would see an empty input. Stop
                // the rewrite here, since rebuilding the nodes above can fail
                // with a schema error. See https://github.com/apache/datafusion/issues/26508
                if self.pulled_up_scalar_agg {
                    self.can_pull_up = false;
                    return Ok(Transformed::new(plan, false, TreeNodeRecursion::Stop));
                }
                // If the aggregation is from a distinct it will not change the result for
                // exists/in subqueries so we can still pull up all predicates.
                let is_distinct = aggregate.aggr_expr.is_empty();
                if !is_distinct {
                    self.can_pull_up = self.can_pull_up && self.can_pull_over_aggregation;
                }
                let mut local_correlated_cols = BTreeSet::new();
                collect_local_correlated_cols(
                    &plan,
                    &self.correlated_subquery_cols_map,
                    &mut local_correlated_cols,
                );
                // A grouping set that omits a column the pull up adds either
                // keeps its sets as they are (every set already groups by the
                // column), or gains the column in every set, `ROLLUP(i.k)`
                // (`GROUPING SETS ((i.k), ())`) becoming
                // `GROUPING SETS ((i.k), (i.k, i.k))`. The latter loses the
                // empty set, and with it the grand total row the subquery
                // returns for every outer row, including the rows whose
                // correlated filter matches nothing, so it is only safe when
                // no set is empty and nothing reads the column the fill
                // changes from `NULL` to the correlated value.
                let mut missing_exprs = if aggregate
                    .group_expr
                    .iter()
                    .any(|expr| matches!(expr, Expr::GroupingSet(_)))
                {
                    match self
                        .grouping_sets_pull_up_outcome(aggregate, &local_correlated_cols)
                    {
                        GroupingSetsPullUp::NoColumnsToAdd => {
                            // Every set already groups by them, so the sets stay as
                            // they are. Adding the columns again would repeat them
                            // inside every set.
                            aggregate.group_expr.to_vec()
                        }
                        GroupingSetsPullUp::SafeToExtend => {
                            // No set is empty and nothing reads the columns the
                            // fill changes from `NULL` to the correlated value,
                            // so extending every set is invisible to the rest of
                            // the query.
                            self.collect_missing_exprs(
                                &aggregate.group_expr,
                                &local_correlated_cols,
                                aggregate.input.schema(),
                            )?
                        }
                        GroupingSetsPullUp::Unsafe => {
                            self.can_pull_up = false;
                            // The rewrite still runs, the same way the
                            // `can_pull_over_aggregation` case above does. The callers
                            // read `can_pull_up` only after the whole rewrite has
                            // finished, and the nodes above this one still expect the
                            // pulled up columns in its output, so leaving them out here
                            // would fail the rewrite with a schema error instead. They
                            // drop this plan and keep the correlated subquery.
                            self.collect_missing_exprs(
                                &aggregate.group_expr,
                                &local_correlated_cols,
                                aggregate.input.schema(),
                            )?
                        }
                    }
                } else {
                    // add missing columns to Aggregation's group expressions
                    self.collect_missing_exprs(
                        &aggregate.group_expr,
                        &local_correlated_cols,
                        aggregate.input.schema(),
                    )?
                };

                // if the original group expressions are empty, need to handle the Count bug
                let mut expr_result_map_for_count_bug = HashMap::new();
                if self.need_handle_count_bug
                    && aggregate.group_expr.is_empty()
                    && !missing_exprs.is_empty()
                {
                    agg_exprs_evaluation_result_on_empty_batch(
                        &aggregate.aggr_expr,
                        aggregate.input.schema(),
                        &mut expr_result_map_for_count_bug,
                    )?;
                    if !expr_result_map_for_count_bug.is_empty() {
                        // has count bug
                        let un_matched_row = lit(true).alias(UN_MATCHED_ROW_INDICATOR);
                        // add the unmatched rows indicator to the Aggregation's group expressions
                        missing_exprs.push(un_matched_row);
                    }
                }
                if aggregate.group_expr.is_empty() {
                    self.pulled_up_scalar_agg = true;
                    self.regrouped_scalar_agg |= !local_correlated_cols.is_empty();
                }
                let new_plan = LogicalPlanBuilder::from((*aggregate.input).clone())
                    .aggregate(missing_exprs, aggregate.aggr_expr.to_vec())?
                    .build()?;
                if !expr_result_map_for_count_bug.is_empty() {
                    self.collected_count_expr_map
                        .insert(new_plan.clone(), expr_result_map_for_count_bug);
                }
                Ok(Transformed::yes(new_plan))
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let mut local_correlated_cols = BTreeSet::new();
                collect_local_correlated_cols(
                    &plan,
                    &self.correlated_subquery_cols_map,
                    &mut local_correlated_cols,
                );
                let mut new_correlated_cols = BTreeSet::new();
                for col in local_correlated_cols.iter() {
                    check_alias_keeps_column_name(alias.input.schema(), col)?;
                    new_correlated_cols
                        .insert(Column::new(Some(alias.alias.clone()), col.name.clone()));
                }

                let new_plan = if alias.input.schema().fields().len()
                    != alias.schema.fields().len()
                {
                    LogicalPlanBuilder::from((*alias.input).clone())
                        .alias(alias.alias.clone())?
                        .build()?
                } else {
                    plan.clone()
                };

                self.correlated_subquery_cols_map
                    .insert(new_plan.clone(), new_correlated_cols);
                if let Some(input_map) = self.collected_count_expr_map.get(&*alias.input)
                {
                    self.collected_count_expr_map
                        .insert(new_plan.clone(), input_map.clone());
                }

                if new_plan != plan {
                    Ok(Transformed::yes(new_plan))
                } else {
                    Ok(Transformed::no(plan))
                }
            }
            LogicalPlan::Limit(limit) => {
                if let Some(input_map) =
                    self.collected_count_expr_map.get(&*limit.input).cloned()
                {
                    self.collected_count_expr_map
                        .insert(plan.clone(), input_map);
                }
                Ok(Transformed::no(plan))
            }
            LogicalPlan::Window(window) => {
                let mut local_correlated_cols = BTreeSet::new();
                collect_local_correlated_cols(
                    &plan,
                    &self.correlated_subquery_cols_map,
                    &mut local_correlated_cols,
                );
                // A filter that reads only `PARTITION BY` columns keeps or drops
                // whole partitions, so each window function sees the same rows
                // above it or below it. A filter on any other column changes the
                // rows of a partition.
                if !local_correlated_cols.is_empty()
                    && !window
                        .window_expr
                        .iter()
                        .all(|expr| partitions_by_all(expr, &local_correlated_cols))
                {
                    // `inner.y = outer.k` keeps the rows of one `y` value for
                    // each outer row, so partitioning by `y` as well gives each
                    // window function the same rows. An aggregate without
                    // `GROUP BY` below returns a row for an outer row without
                    // a match, which the pulled up filter would drop.
                    if self.can_extend_partition_by && !self.pulled_up_scalar_agg {
                        let extended =
                            partition_window_by(window, &local_correlated_cols)?;
                        return self.pass_through_pulled_up_cols(extended);
                    }
                    self.can_pull_up = false;
                }
                self.pass_through_pulled_up_cols(plan)
            }
            // `f_down` checked that the pulled up filters do not read an
            // unnested column.
            LogicalPlan::Unnest(_) => self.pull_up_unnest(plan),
            LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_) => {
                // A regrouped aggregate below gives no row for an outer row
                // without a match, where the aggregate gave one. `IN` and the
                // `EXISTS` retry run without count bug handling, so
                // `collected_count_expr_map` can be empty here.
                if self.regrouped_scalar_agg {
                    self.can_pull_up = false;
                }
                self.pass_through_pulled_up_cols(plan)
            }
            _ => Ok(Transformed::no(plan)),
        }
    }
}

impl PullUpCorrelatedExpr {
    /// Keeps the correlated expressions below `plan` where they are. The caller
    /// then keeps the subquery correlated.
    fn stop_pull_up(&mut self, plan: LogicalPlan) -> Transformed<LogicalPlan> {
        self.can_pull_up = false;
        Transformed::new(plan, false, TreeNodeRecursion::Jump)
    }

    /// Rebuilds a node whose output holds every column of its input, so that
    /// it outputs the columns the pull up added below it.
    ///
    /// The count bug handling of a Projection or a Filter above reads the
    /// values an aggregate below gives on an empty input. Those values do not
    /// hold once a Window, an Unnest or a Join runs over the aggregate, so the
    /// pull up stops in that case.
    fn pass_through_pulled_up_cols(
        &mut self,
        plan: LogicalPlan,
    ) -> Result<Transformed<LogicalPlan>> {
        if plan
            .inputs()
            .iter()
            .any(|input| self.collected_count_expr_map.contains_key(*input))
        {
            self.can_pull_up = false;
        }
        Ok(Transformed::yes(plan.recompute_schema()?))
    }

    fn pull_up_unnest(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        if !self.regrouped_scalar_agg {
            return self.pass_through_pulled_up_cols(plan);
        }
        if !self.need_handle_count_bug {
            // `EXISTS` retries without count-bug handling when compensation
            // fails; do not let that retry drop unmatched outer rows. `IN`
            // runs a second pass with count-bug handling on to validate.
            if self.exists_sub_query {
                self.can_pull_up = false;
            }
            return self.pass_through_pulled_up_cols(plan);
        }
        let LogicalPlan::Unnest(unnest) = &plan else {
            return self.pass_through_pulled_up_cols(plan);
        };
        let Some(input_map) = self.collected_count_expr_map.get(&*unnest.input).cloned()
        else {
            return self.pass_through_pulled_up_cols(plan);
        };
        // Scalar subqueries and LATERAL joins depend on exact row multiplicity,
        // so only predicate subqueries propagate uniform unnest outputs.
        if !self.exists_sub_query && self.in_predicate_opt.is_none() {
            return self.pass_through_pulled_up_cols(plan);
        }

        let outcome = evaluate_unnest_on_empty_batch(unnest, &input_map)?;
        let new_plan = plan.recompute_schema()?;
        match outcome {
            UnnestEmptyBatchResult::Empty => Ok(Transformed::yes(new_plan)),
            UnnestEmptyBatchResult::UniformRows {
                expr_map,
                never_drops_matched_rows,
                single_row_per_input,
            } => {
                // `build_join_with_count_bug` uses `UN_MATCHED_ROW_INDICATOR IS NULL`
                // on a `LEFT JOIN`, which cannot distinguish an unmatched outer row
                // from a matched group that `Unnest` turned into 0 rows.
                if self.exists_sub_query && !never_drops_matched_rows {
                    self.can_pull_up = false;
                }
                if !single_row_per_input {
                    self.unnest_may_multiply_rows = true;
                }
                self.collected_count_expr_map
                    .insert(new_plan.clone(), expr_map);
                Ok(Transformed::yes(new_plan))
            }
            UnnestEmptyBatchResult::Unknown => {
                self.can_pull_up = false;
                Ok(Transformed::yes(new_plan))
            }
        }
    }

    /// Whether the pull up can add its columns to a grouping set `Aggregate`,
    /// and whether it needs to.
    ///
    /// [`GroupingSetsPullUp::NoColumnsToAdd`] when every set of every grouping
    /// set already groups by each column [`Self::collect_missing_exprs`]
    /// would add: the pull up adds nothing and the aggregate keeps the sets
    /// it has.
    ///
    /// Otherwise some set leaves a required column out, which fills that
    /// column with `NULL` in the set's rows. Adding the column to every set
    /// (`LogicalPlanBuilder::aggregate` cross joins a plain group expression
    /// with the sets that are already there) gives it a value instead. This
    /// is only invisible to the rest of the query when:
    ///  - no set is empty. `ROLLUP(i.k)`, `GROUPING SETS ((i.k), ())`, always
    ///    holds one, and turns into `GROUPING SETS ((i.k), (i.k, i.k))`,
    ///    losing the empty set and the grand total row it yields for every
    ///    outer row, including the rows the correlated filter matches
    ///    nothing for. The join that replaces the filter cannot bring that
    ///    row back.
    ///  - the aggregate does not compute `GROUPING`/`GROUPING_ID`, which
    ///    reads whether a row's set groups by a column.
    ///  - nothing above the aggregate reads the column, which
    ///    `column_refs_above` tracks as `f_down`/`f_up` push and pop a node's
    ///    own columns while they walk down to and back up from it.
    ///
    /// When one of these fails, [`GroupingSetsPullUp::Unsafe`] is returned:
    /// the columns are still added, so the schema the nodes above expect
    /// stays correct, but the caller must give up on decorrelating.
    fn grouping_sets_pull_up_outcome(
        &self,
        aggregate: &Aggregate,
        correlated_subquery_cols: &BTreeSet<Column>,
    ) -> GroupingSetsPullUp {
        let group_expr = &aggregate.group_expr;
        let grouping_sets = group_expr
            .iter()
            .filter_map(|expr| match expr {
                Expr::GroupingSet(grouping_set) => Some(grouping_set),
                _ => None,
            })
            .collect::<Vec<_>>();
        if grouping_sets.is_empty() {
            return GroupingSetsPullUp::NoColumnsToAdd;
        }

        // The same columns `collect_missing_exprs` appends: the correlated columns
        // and the columns of a pulled up HAVING, minus the ones `group_expr`
        // already lists on their own, which it leaves alone.
        let mut required_cols = correlated_subquery_cols.iter().collect::<BTreeSet<_>>();
        if let Some(pull_up_having) = &self.pull_up_having_expr {
            required_cols.extend(pull_up_having.column_refs());
        }
        required_cols.retain(|col| {
            !group_expr
                .iter()
                .any(|expr| matches!(expr, Expr::Column(c) if c == *col))
        });
        if required_cols.is_empty() {
            return GroupingSetsPullUp::NoColumnsToAdd;
        }

        let already_covered =
            grouping_sets.iter().all(|grouping_set| match grouping_set {
                GroupingSet::Rollup(_) | GroupingSet::Cube(_) => false,
                GroupingSet::GroupingSets(sets) => sets.iter().all(|set| {
                    required_cols.iter().all(|col| {
                        set.iter()
                            .any(|expr| matches!(expr, Expr::Column(c) if c == *col))
                    })
                }),
            });
        if already_covered {
            return GroupingSetsPullUp::NoColumnsToAdd;
        }

        let has_empty_set = aggregate_emits_on_empty_input(group_expr);
        // `GROUPING`/`GROUPING_ID` are resolved to bit tests on `__grouping_id`
        // above the aggregate by `ResolveGroupingFunction` before this rule
        // runs, so `aggregate.aggr_expr` never holds a `GROUPING` call by the
        // time this is reached; adding a column shifts those bits instead.
        let unsafe_read = self.column_refs_above.iter().flatten().any(|col| {
            col.name == Aggregate::INTERNAL_GROUPING_ID || required_cols.contains(col)
        });

        if has_empty_set || unsafe_read {
            GroupingSetsPullUp::Unsafe
        } else {
            GroupingSetsPullUp::SafeToExtend
        }
    }

    fn collect_missing_exprs(
        &mut self,
        exprs: &[Expr],
        correlated_subquery_cols: &BTreeSet<Column>,
        _subquery_schema: &DFSchemaRef,
    ) -> Result<Vec<Expr>> {
        let mut missing_exprs =
            Vec::with_capacity(exprs.len() + correlated_subquery_cols.len());
        for expr in exprs {
            if !missing_exprs.contains(expr) {
                missing_exprs.push(expr.clone())
            }
        }
        for col in correlated_subquery_cols.iter() {
            let col_expr = Expr::Column(col.clone());
            if !collides_with_existing(&missing_exprs, &col_expr) {
                missing_exprs.push(col_expr)
            }
        }
        if let Some(pull_up_having) = &self.pull_up_having_expr {
            for col in pull_up_having.column_refs() {
                let col_expr = Expr::Column(col.clone());
                // `col` is unqualified but the projection may already have
                // it as `agg.c`. Check by bare name so that doesn't get
                // added twice.
                let already_present = missing_exprs
                    .iter()
                    .any(|expr| matches!(expr, Expr::Column(c) if c.name == col.name))
                    || collides_with_existing(&missing_exprs, &col_expr);
                if !already_present {
                    missing_exprs.push(col_expr)
                }
            }
        }
        Ok(missing_exprs)
    }
}

/// Whether `plan` returns rows based only on whether its input has rows, and
/// not on which rows those are.
///
/// This is what lets `EXISTS` drop a `Limit` with no skip and a non-zero
/// fetch. Such a `Limit` returns rows exactly when its input has rows. If
/// every node above it also only depends on whether it gets rows, the whole
/// subquery returns rows exactly when the `Limit`'s input has rows, with or
/// without the `Limit`, so removing it cannot change the `EXISTS` result.
///
/// It holds for:
/// - `Projection`, `SubqueryAlias`, `Sort`, `Window` and `Repartition`, which
///   return rows whenever their input has rows (a `Sort` with a fetch of 0
///   returns none either way)
/// - `DISTINCT` and a grouped `Aggregate`, which return at least one row for a
///   non-empty input and none for an empty one
/// - an `Aggregate` without grouping, which always returns one row
/// - a materialized CTE, which returns its continuation's rows
///
/// It does not hold for a `Filter`, which keeps or removes rows by their
/// values, so the rows the `Limit` kept decide whether any survive. A `Join`
/// and an `Unnest` can also turn rows into none. Every other plan, including a
/// user-defined `Extension`, is treated as not holding: the `Limit` stays and
/// the subquery is not decorrelated.
fn depends_only_on_input_having_rows(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Distinct(Distinct::All(_))
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
    )
}

/// Whether `plan` can output a NULL in a column that a filter below it keeps
/// free of NULLs: an outer join fills the columns of its unmatched side with
/// NULL, a union adds the rows of its other inputs, and a grouping set fills
/// the columns it leaves out with NULL, such as the grand total row of `ROLLUP`.
fn may_reintroduce_nulls(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join(join) => {
            matches!(
                join.join_type,
                JoinType::Left | JoinType::Right | JoinType::Full
            )
        }
        LogicalPlan::Union(_) => true,
        LogicalPlan::Aggregate(aggregate) => aggregate
            .group_expr
            .iter()
            .any(|expr| matches!(expr, Expr::GroupingSet(_))),
        _ => false,
    }
}

/// Whether every input of `join` that holds outer references is a side whose
/// rows the join preserves, so a correlated filter below it can be pulled above
/// the join without changing the result.
fn correlated_inputs_are_preserved(join: &Join) -> bool {
    let (left_preserved, right_preserved) = lr_is_preserved(join.join_type);
    (left_preserved || !holds_outer_reference(&join.left))
        && (right_preserved || !holds_outer_reference(&join.right))
}

/// Whether `plan` or any of its inputs holds an outer reference of the scope
/// being decorrelated. Like [`PullUpCorrelatedExpr`], this does not descend into
/// a [`LogicalPlan::Subquery`], whose outer references belong to a nested
/// scope, such as the right side of a `LATERAL` join that is not decorrelated
/// yet.
fn holds_outer_reference(plan: &LogicalPlan) -> bool {
    let mut found = false;
    plan.apply(|node| {
        Ok(match node {
            LogicalPlan::Subquery(_) => TreeNodeRecursion::Jump,
            _ if node.contains_outer_reference() => {
                found = true;
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })
    .expect("apply closure is infallible");
    found
}

/// The columns that the correlated conjuncts of the Filters in `plan` read,
/// in the scope being decorrelated. Like [`holds_outer_reference`], this does
/// not descend into a [`LogicalPlan::Subquery`].
fn correlated_filter_columns(plan: &LogicalPlan) -> Vec<Column> {
    let mut cols = vec![];
    plan.apply(|node| {
        Ok(match node {
            LogicalPlan::Subquery(_) => TreeNodeRecursion::Jump,
            LogicalPlan::Filter(filter) => {
                for expr in split_conjunction(&filter.predicate) {
                    if expr.contains_outer() {
                        cols.extend(expr.column_refs().into_iter().cloned());
                    }
                }
                TreeNodeRecursion::Continue
            }
            _ => TreeNodeRecursion::Continue,
        })
    })
    .expect("apply closure is infallible");
    cols
}

/// Adds `cols` to the `PARTITION BY` of every window function of `window`. Each
/// window expression keeps its old output name, so nothing above sees a change.
fn partition_window_by(window: &Window, cols: &BTreeSet<Column>) -> Result<LogicalPlan> {
    let window_expr = window
        .window_expr
        .iter()
        .map(|expr| {
            add_partition_by(expr, cols).alias_if_changed(expr.schema_name().to_string())
        })
        .collect::<Result<Vec<_>>>()?;
    Window::try_new(window_expr, Arc::clone(&window.input)).map(LogicalPlan::Window)
}

fn add_partition_by(expr: &Expr, cols: &BTreeSet<Column>) -> Expr {
    match expr {
        Expr::Alias(alias) => Expr::Alias(Alias {
            expr: Box::new(add_partition_by(&alias.expr, cols)),
            ..alias.clone()
        }),
        Expr::WindowFunction(window_fun) => {
            let mut window_fun = window_fun.clone();
            for col in cols {
                let partitioned = window_fun
                    .params
                    .partition_by
                    .iter()
                    .any(|expr| matches!(expr, Expr::Column(c) if c == col));
                if !partitioned {
                    window_fun
                        .params
                        .partition_by
                        .push(Expr::Column(col.clone()));
                }
            }
            Expr::WindowFunction(window_fun)
        }
        _ => expr.clone(),
    }
}

/// Whether the window function `expr` lists each of `cols` as a plain
/// `PARTITION BY` column.
fn partitions_by_all(expr: &Expr, cols: &BTreeSet<Column>) -> bool {
    let mut expr = expr;
    while let Expr::Alias(Alias { expr: inner, .. }) = expr {
        expr = inner;
    }
    let Expr::WindowFunction(window_fun) = expr else {
        return false;
    };
    let partition_by = &window_fun.params.partition_by;
    cols.iter().all(|col| {
        partition_by
            .iter()
            .any(|expr| matches!(expr, Expr::Column(c) if c == col))
    })
}

/// True if `candidate` collides with an existing entry's schema name,
/// e.g. a bare column already wrapped in an equally-named `CAST`.
/// Colliding means `LogicalPlanBuilder::project` would reject it as a duplicate.
fn collides_with_existing(exprs: &[Expr], candidate: &Expr) -> bool {
    let candidate_name = candidate.schema_name().to_string();
    exprs
        .iter()
        .any(|expr| expr.schema_name().to_string() == candidate_name)
}

fn can_pullup_over_aggregation(expr: &Expr) -> bool {
    split_column_equality(expr).is_some()
}

/// Whether partitioning by the columns of `expr` keeps the rows `expr` matches
/// for one outer row in one partition. That holds for `col = <expr>` or
/// `<expr> = col`, where:
/// - `<expr>` reads no subquery column and is not volatile.
/// - `col` has no float leaf, because `-0.0 = 0.0` holds but a partition
///   keeps the two apart.
/// - `col` is cast only by a cast that keeps distinct values distinct. A lossy
///   cast lets several `col` values match one outer row, see #26014.
fn is_partitionable_equality(expr: &Expr, schema: &DFSchema) -> bool {
    let Some((col_side, other)) = split_column_equality(expr) else {
        return false;
    };
    let (col, cast_to) = match col_side {
        Expr::Cast(Cast { expr, field }) => (&**expr, Some(field.data_type())),
        _ => (col_side, None),
    };
    let Ok(col_type) = col.get_type(schema) else {
        return false;
    };
    !other.is_volatile()
        && !has_float_leaf(&col_type)
        && cast_to.is_none_or(|to| is_injective_cast(&col_type, to))
}

/// Splits `col = <expr>` or `<expr> = col` into the subquery column side, a
/// column or a cast of one, and the other side, which reads no subquery column.
fn split_column_equality(expr: &Expr) -> Option<(&Expr, &Expr)> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = expr
    else {
        return None;
    };
    [(&**left, &**right), (&**right, &**left)]
        .into_iter()
        .find(|(col_side, other)| {
            let is_col = match col_side {
                Expr::Column(_) => true,
                Expr::Cast(Cast { expr, .. }) => matches!(&**expr, Expr::Column(_)),
                _ => false,
            };
            is_col && !other.any_column_refs()
        })
}

fn collect_local_correlated_cols(
    plan: &LogicalPlan,
    all_cols_map: &HashMap<LogicalPlan, BTreeSet<Column>>,
    local_cols: &mut BTreeSet<Column>,
) {
    for child in plan.inputs() {
        if let Some(cols) = all_cols_map.get(child) {
            local_cols.extend(cols.iter().cloned());
        }
        // SubqueryAlias is treated as the leaf node
        if !matches!(child, LogicalPlan::SubqueryAlias(_)) {
            collect_local_correlated_cols(child, all_cols_map, local_cols);
        }
    }
}

/// Extracts correlated predicates, such as a comparison between a column from the
/// subquery and a column from the outer scope.
///
/// Preserves [`Expr::OuterReferenceColumn`] markers so callers can distinguish
/// inner and outer columns when qualifying join filters (see [`build_join_filter`]).
///
/// # Arguments
///
/// * `exprs` - Subquery filter predicates to classify.
///
/// # Return value
///
/// Tuple of (correlated join filters, remaining subquery filters). Correlated
/// self-equalities are discarded from both lists.
pub(crate) fn find_join_exprs(exprs: Vec<&Expr>) -> (Vec<Expr>, Vec<Expr>) {
    let mut joins = vec![];
    let mut others = vec![];
    for filter in exprs {
        // Predicates containing outer references become join filters.
        if filter.contains_outer() {
            // Compare with the outer-reference markers intact: inner and outer
            // columns with the same qualified name belong to different scopes.
            if !matches!(filter, Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) if left.eq(right))
            {
                joins.push(filter.clone());
            }
        } else {
            others.push(filter.clone());
        }
    }
    (joins, others)
}

/// Returns an error if `col` would be renamed when `schema` is wrapped in a `SubqueryAlias`.
///
/// Wrapping `schema` in a `SubqueryAlias` renames fields that collide with
/// earlier field names or aliases (`k:1`, ...), so qualifying `col` as
/// `<alias>.<name>` refers to `col` only when its original name is preserved.
/// See <https://github.com/apache/datafusion/issues/26234>.
pub(crate) fn check_alias_keeps_column_name(
    schema: &DFSchema,
    col: &Column,
) -> Result<()> {
    let Some(index) = schema.maybe_index_of_column(col) else {
        return Ok(());
    };
    if unique_field_aliases(schema.fields())[index].is_some() {
        return plan_err!(
            "Unsupported correlated subquery: correlated column {col} has the same name as an earlier column of the subquery output"
        );
    }
    Ok(())
}

/// Combines join filters and qualifies their inner columns with the subquery alias.
///
/// Aliasing must precede stripping outer references so inner and outer columns
/// with the same qualified name remain distinguishable.
pub(crate) fn build_join_filter<'a>(
    join_filters: Vec<Expr>,
    correlated_cols: impl IntoIterator<Item = &'a Column>,
    subquery_schema: &DFSchema,
    subquery_alias: &str,
) -> Result<Option<Expr>> {
    let correlated_cols = correlated_cols
        .into_iter()
        .cloned()
        .collect::<BTreeSet<_>>();

    for col in &correlated_cols {
        check_alias_keeps_column_name(subquery_schema, col)?;
    }

    conjunction(join_filters)
        .map(|filter| {
            replace_qualified_name(filter, &correlated_cols, subquery_alias)
                .map(strip_outer_reference)
        })
        .transpose()
}

fn remove_duplicated_filter(
    filters: Vec<Expr>,
    in_predicate: &Expr,
) -> Result<Vec<Expr>> {
    // We assume below that swapping the order of operands to an operator does
    // not change behavior, which is only true if the operator is commutative.
    assert_or_internal_err!(
        match in_predicate {
            Expr::BinaryExpr(b) => b.op.swap() == Some(b.op),
            _ => true,
        },
        "in_predicate must use a commutative operator"
    );

    Ok(filters
        .into_iter()
        .filter(|filter| {
            let filter = &strip_outer_reference(filter.clone());
            if filter == in_predicate {
                return false;
            }

            // Treat swapped operand order to a binary operator as equivalent
            !match (filter, in_predicate) {
                (Expr::BinaryExpr(a_expr), Expr::BinaryExpr(b_expr)) => {
                    a_expr.op == b_expr.op
                        && ((a_expr.left == b_expr.left && a_expr.right == b_expr.right)
                            || (a_expr.left == b_expr.right
                                && a_expr.right == b_expr.left))
                }
                _ => false,
            }
        })
        .collect::<Vec<_>>())
}

fn agg_exprs_evaluation_result_on_empty_batch(
    agg_expr: &[Expr],
    schema: &DFSchemaRef,
    expr_result_map_for_count_bug: &mut ExprResultMap,
) -> Result<()> {
    let info = SimplifyContext::builder()
        .with_schema(Arc::clone(schema))
        .build();
    let simplifier = ExprSimplifier::new(info);
    for e in agg_expr.iter() {
        let result_expr = e
            .clone()
            .transform_up(|expr| {
                let new_expr = if let Expr::AggregateFunction(agg) = &expr {
                    let return_type = expr.get_type(schema.as_ref())?;
                    let default_value = agg.func.default_value(&return_type)?;
                    Transformed::yes(Expr::Literal(default_value, None))
                } else {
                    Transformed::no(expr)
                };
                Ok(new_expr)
            })
            .data()?;

        let result_expr = result_expr.unalias();
        let result_expr = simplifier.simplify(result_expr)?;
        expr_result_map_for_count_bug.insert(e.schema_name().to_string(), result_expr);
    }
    Ok(())
}

fn proj_exprs_evaluation_result_on_empty_batch(
    proj_expr: &[Expr],
    schema: &DFSchemaRef,
    input_expr_result_map_for_count_bug: &ExprResultMap,
    expr_result_map_for_count_bug: &mut ExprResultMap,
) -> Result<()> {
    for expr in proj_expr.iter() {
        let result_expr = expr
            .clone()
            .transform_up(|expr| {
                if let Expr::Column(Column { name, .. }) = &expr {
                    if let Some(result_expr) =
                        input_expr_result_map_for_count_bug.get(name)
                    {
                        Ok(Transformed::yes(result_expr.clone()))
                    } else {
                        Ok(Transformed::no(expr))
                    }
                } else {
                    Ok(Transformed::no(expr))
                }
            })
            .data()?;

        // An expression that reads no column, like `1 AS x`, keeps its value
        // on an empty input, while the join that replaces the subquery gives
        // it NULL for an outer row without a match.
        let is_constant = !expr.any_column_refs() && !expr.contains_outer();
        if result_expr.ne(expr) || is_constant {
            let info = SimplifyContext::builder()
                .with_schema(Arc::clone(schema))
                .build();
            let simplifier = ExprSimplifier::new(info);
            let result_expr = simplifier.simplify(result_expr)?;
            let expr_name = match expr {
                Expr::Alias(Alias { name, .. }) => name.to_string(),
                Expr::Column(Column {
                    relation: _,
                    name,
                    spans: _,
                }) => name.to_string(),
                _ => expr.schema_name().to_string(),
            };
            expr_result_map_for_count_bug.insert(expr_name, result_expr);
        }
    }
    Ok(())
}

fn filter_exprs_evaluation_result_on_empty_batch(
    filter_expr: &Expr,
    schema: DFSchemaRef,
    input_expr_result_map_for_count_bug: &ExprResultMap,
    expr_result_map_for_count_bug: &mut ExprResultMap,
) -> Result<Option<Expr>> {
    let result_expr = filter_expr
        .clone()
        .transform_up(|expr| {
            if let Expr::Column(Column { name, .. }) = &expr {
                if let Some(result_expr) = input_expr_result_map_for_count_bug.get(name) {
                    Ok(Transformed::yes(result_expr.clone()))
                } else {
                    Ok(Transformed::no(expr))
                }
            } else {
                Ok(Transformed::no(expr))
            }
        })
        .data()?;

    let pull_up_expr = if result_expr.ne(filter_expr) {
        let info = SimplifyContext::builder().with_schema(schema).build();
        let simplifier = ExprSimplifier::new(info);
        let result_expr = simplifier.simplify(result_expr)?;
        match &result_expr {
            Expr::Literal(ScalarValue::Null, _)
            | Expr::Literal(ScalarValue::Boolean(None), _)
            | Expr::Literal(ScalarValue::Boolean(Some(false)), _) => {
                for (name, exprs) in input_expr_result_map_for_count_bug {
                    expr_result_map_for_count_bug.insert(name.clone(), exprs.clone());
                }
                None
            }
            // evaluate to true on empty batch, need to pull up the expr
            Expr::Literal(ScalarValue::Boolean(Some(true)), _) => {
                for (name, exprs) in input_expr_result_map_for_count_bug {
                    expr_result_map_for_count_bug.insert(name.clone(), exprs.clone());
                }
                Some(filter_expr.clone())
            }
            // can not evaluate statically
            _ => {
                for input_expr in input_expr_result_map_for_count_bug.values() {
                    let new_expr = Expr::Case(expr::Case {
                        expr: None,
                        when_then_expr: vec![(
                            Box::new(result_expr.clone()),
                            Box::new(input_expr.clone()),
                        )],
                        else_expr: Some(Box::new(Expr::Literal(ScalarValue::Null, None))),
                    });
                    let expr_key = new_expr.schema_name().to_string();
                    expr_result_map_for_count_bug.insert(expr_key, new_expr);
                }
                None
            }
        }
    } else {
        for (name, exprs) in input_expr_result_map_for_count_bug {
            expr_result_map_for_count_bug.insert(name.clone(), exprs.clone());
        }
        None
    };
    Ok(pull_up_expr)
}

enum UnnestEmptyBatchResult {
    /// On empty input to the aggregate, `Unnest` produces 0 rows.
    Empty,
    /// On empty input to the aggregate, `Unnest` produces one or more identical
    /// rows whose output column values are stored in `expr_map`.
    UniformRows {
        expr_map: ExprResultMap,
        never_drops_matched_rows: bool,
        single_row_per_input: bool,
    },
    /// Cannot statically determine uniform empty-input output.
    Unknown,
}

fn strip_aliases(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    expr
}

fn evaluate_unnest_on_empty_batch(
    unnest: &Unnest,
    input_map: &ExprResultMap,
) -> Result<UnnestEmptyBatchResult> {
    if !unnest.struct_type_columns.is_empty() || unnest.list_type_columns.len() != 1 {
        return Ok(UnnestEmptyBatchResult::Unknown);
    }
    let (input_idx, col_unnest) = &unnest.list_type_columns[0];
    if col_unnest.depth != 1 {
        return Ok(UnnestEmptyBatchResult::Unknown);
    }

    let input_col_name = unnest.input.schema().field(*input_idx).name();
    let Some(Expr::Literal(scalar, _)) = input_map.get(input_col_name).map(strip_aliases)
    else {
        return Ok(UnnestEmptyBatchResult::Unknown);
    };

    let output_field = unnest
        .schema
        .field_with_unqualified_name(&col_unnest.output_column.name)?;
    let typed_null =
        || ScalarValue::try_from(output_field.data_type()).unwrap_or(ScalarValue::Null);

    let outcome = match scalar {
        ScalarValue::Null => {
            if unnest.options.preserve_nulls() {
                ListElementOutcome::Uniform(typed_null())
            } else {
                ListElementOutcome::Empty
            }
        }
        ScalarValue::List(arr) => {
            list_element_outcome(arr.is_null(0), || arr.value(0), unnest, &typed_null)?
        }
        ScalarValue::LargeList(arr) => {
            list_element_outcome(arr.is_null(0), || arr.value(0), unnest, &typed_null)?
        }
        ScalarValue::FixedSizeList(arr) => {
            list_element_outcome(arr.is_null(0), || arr.value(0), unnest, &typed_null)?
        }
        _ => return Ok(UnnestEmptyBatchResult::Unknown),
    };

    let elem = match outcome {
        ListElementOutcome::Empty => return Ok(UnnestEmptyBatchResult::Empty),
        ListElementOutcome::Uniform(elem) => elem,
        ListElementOutcome::Mixed => return Ok(UnnestEmptyBatchResult::Unknown),
    };

    let mut expr_map = HashMap::new();
    for field in unnest.schema.fields() {
        let name = field.name();
        if name == &col_unnest.output_column.name {
            expr_map.insert(name.clone(), Expr::Literal(elem.clone(), None));
        } else if let Some(val) = input_map.get(name) {
            expr_map.insert(name.clone(), val.clone());
        }
    }

    let (never_drops_matched_rows, single_row_per_input) =
        unnest_row_cardinality_bounds(unnest, *input_idx);

    Ok(UnnestEmptyBatchResult::UniformRows {
        expr_map,
        never_drops_matched_rows,
        single_row_per_input,
    })
}

enum ListElementOutcome {
    Empty,
    Uniform(ScalarValue),
    Mixed,
}

fn list_element_outcome(
    is_null: bool,
    values: impl FnOnce() -> arrow::array::ArrayRef,
    unnest: &Unnest,
    typed_null: &impl Fn() -> ScalarValue,
) -> Result<ListElementOutcome> {
    if is_null {
        return Ok(if unnest.options.preserve_nulls() {
            ListElementOutcome::Uniform(typed_null())
        } else {
            ListElementOutcome::Empty
        });
    }
    let values = values();
    if values.is_empty() {
        return Ok(if unnest.options.expand_empty_as_null() {
            ListElementOutcome::Uniform(typed_null())
        } else {
            ListElementOutcome::Empty
        });
    }
    let first = ScalarValue::try_from_array(&values, 0)?;
    for i in 1..values.len() {
        if ScalarValue::try_from_array(&values, i)? != first {
            return Ok(ListElementOutcome::Mixed);
        }
    }
    Ok(ListElementOutcome::Uniform(first))
}

/// Returns `(never_drops_matched_rows, single_row_per_input)` for a single
/// depth-1 list column unnest.
fn unnest_row_cardinality_bounds(unnest: &Unnest, input_idx: usize) -> (bool, bool) {
    let options_never_drop =
        unnest.options.preserve_nulls() && unnest.options.expand_empty_as_null();
    let input_field = unnest.input.schema().field(input_idx);
    if let DataType::FixedSizeList(_, size) = input_field.data_type() {
        let never_drops = options_never_drop
            || (*size > 0
                && (!input_field.is_nullable() || unnest.options.preserve_nulls()));
        let single_row = *size <= 1;
        return (never_drops, single_row);
    }

    if let LogicalPlan::Projection(proj) = unnest.input.as_ref()
        && let Some(expr) = proj.expr.get(input_idx)
    {
        match strip_aliases(expr) {
            Expr::ScalarFunction(func) if func.func.name() == "make_array" => {
                let len = func.args.len();
                return (options_never_drop || len >= 1, len <= 1);
            }
            Expr::Literal(scalar, _) => {
                let len = match scalar {
                    ScalarValue::List(arr) if !arr.is_null(0) => Some(arr.value(0).len()),
                    ScalarValue::LargeList(arr) if !arr.is_null(0) => {
                        Some(arr.value(0).len())
                    }
                    ScalarValue::FixedSizeList(arr) if !arr.is_null(0) => {
                        Some(arr.value(0).len())
                    }
                    _ => None,
                };
                if let Some(len) = len {
                    return (options_never_drop || len >= 1, len <= 1);
                }
            }
            _ => {}
        }
    }

    (options_never_drop, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use datafusion_expr::{col, out_ref_col};

    #[test]
    fn test_find_join_exprs_preserves_outer_references() {
        let outer = out_ref_col(DataType::Int32, "t.a");
        let correlated = col("t.a").eq(outer.clone());
        let self_equality = outer.clone().eq(outer);
        let local = col("t.b").gt(lit(2));

        assert_eq!(
            find_join_exprs(vec![&correlated, &self_equality, &local]),
            (vec![correlated], vec![local])
        );
    }

    #[test]
    fn test_build_join_filter() -> Result<()> {
        let empty_schema = DFSchema::empty();
        assert_eq!(build_join_filter(vec![], [], &empty_schema, "sq")?, None);

        let column = Column::from("t.a");
        let outer = out_ref_col(DataType::Int32, "t.a");
        let filters = vec![col("t.a").eq(outer.clone()), outer.gt(lit(1))];
        let schema = DFSchema::from_unqualified_fields(
            vec![arrow::datatypes::Field::new("a", DataType::Int32, true)].into(),
            std::collections::HashMap::new(),
        )?;

        assert_eq!(
            build_join_filter(filters.clone(), [&column, &column], &schema, "sq")?,
            Some(col("sq.a").eq(col("t.a")).and(col("t.a").gt(lit(1))))
        );

        // Under the alias, `one.a` keeps the name `a` and `two.a` becomes `a:1`,
        // so only `one.a` can be qualified as `sq.a`.
        let field_a = Arc::new(arrow::datatypes::Field::new("a", DataType::Int32, true));
        let dup_schema = DFSchema::new_with_metadata(
            vec![
                (Some("one".into()), Arc::clone(&field_a)),
                (Some("two".into()), field_a),
            ],
            std::collections::HashMap::new(),
        )?;
        let one_a = Column::from("one.a");
        let two_a = Column::from("two.a");
        assert!(build_join_filter(vec![], [&one_a], &dup_schema, "sq").is_ok());
        assert!(build_join_filter(vec![], [&two_a], &dup_schema, "sq").is_err());
        Ok(())
    }
}
