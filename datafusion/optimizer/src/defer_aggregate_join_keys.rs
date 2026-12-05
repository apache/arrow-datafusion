// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DeferAggregateJoinKeys`] moves join keys on aggregate results into the
//! join filter.

use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, NullEquality, Result};
use datafusion_expr::logical_plan::{Join, LogicalPlan};
use datafusion_expr::utils::conjunction;
use datafusion_expr::{Expr, JoinType};

use crate::optimizer::ApplyOrder;
use crate::{OptimizerConfig, OptimizerRule};

/// Moves the equality of a join key that is an aggregate result, such as
/// `ps_supplycost = min(ps_supplycost)` from a decorrelated scalar subquery,
/// from the equijoin keys into the join filter, as long as another key remains.
///
/// The join then filters its other input by the remaining keys only. These are
/// grouping keys of the aggregate, so that filter can reach below the
/// aggregate, which then only aggregates the groups that can match.
#[derive(Default, Debug)]
pub struct DeferAggregateJoinKeys;

impl DeferAggregateJoinKeys {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

/// Whether `column` of `plan` is computed from aggregate results of an
/// [`LogicalPlan::Aggregate`] (and not a grouping key passed through).
fn is_aggregate_result(plan: &LogicalPlan, column: &Column) -> bool {
    let Ok(index) = plan.schema().index_of_column(column) else {
        return false;
    };
    is_aggregate_result_at(plan, index)
}

fn is_aggregate_result_at(plan: &LogicalPlan, index: usize) -> bool {
    match plan {
        LogicalPlan::Aggregate(aggregate) => aggregate
            .group_expr_len()
            .is_ok_and(|group_len| index >= group_len),
        LogicalPlan::Projection(projection) => {
            let Some(expr) = projection.expr.get(index) else {
                return false;
            };
            let columns = expr.column_refs();
            !columns.is_empty()
                && columns
                    .into_iter()
                    .all(|column| is_aggregate_result(&projection.input, column))
        }
        LogicalPlan::SubqueryAlias(alias) => is_aggregate_result_at(&alias.input, index),
        LogicalPlan::Filter(filter) => is_aggregate_result_at(&filter.input, index),
        LogicalPlan::Sort(sort) => is_aggregate_result_at(&sort.input, index),
        LogicalPlan::Limit(limit) => is_aggregate_result_at(&limit.input, index),
        _ => false,
    }
}

fn is_aggregate_key(expr: &Expr, plan: &LogicalPlan) -> bool {
    match expr {
        Expr::Column(column) => is_aggregate_result(plan, column),
        Expr::Cast(cast) => is_aggregate_key(&cast.expr, plan),
        _ => false,
    }
}

impl OptimizerRule for DeferAggregateJoinKeys {
    fn name(&self) -> &str {
        "defer_aggregate_join_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if std::env::var("DF_DEFER_AGG_KEYS").is_ok_and(|v| v == "0") {
            return Ok(Transformed::no(plan));
        }
        let LogicalPlan::Join(join) = plan else {
            return Ok(Transformed::no(plan));
        };
        if join.on.len() < 2
            || join.null_equality != NullEquality::NullEqualsNothing
            || join.null_aware
            || !matches!(
                join.join_type,
                JoinType::Inner
                    | JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
            )
        {
            return Ok(Transformed::no(LogicalPlan::Join(join)));
        }

        let (deferred, kept): (Vec<_>, Vec<_>) =
            join.on.iter().cloned().partition(|(left, right)| {
                is_aggregate_key(left, &join.left) || is_aggregate_key(right, &join.right)
            });
        if deferred.is_empty()
            || kept.is_empty()
            || kept.iter().any(|(left, right)| {
                is_aggregate_key(left, &join.left) || is_aggregate_key(right, &join.right)
            })
        {
            return Ok(Transformed::no(LogicalPlan::Join(join)));
        }

        let filter = conjunction(
            join.filter
                .iter()
                .cloned()
                .chain(deferred.into_iter().map(|(left, right)| left.eq(right))),
        );
        Ok(Transformed::yes(LogicalPlan::Join(Join {
            on: kept,
            filter,
            ..join
        })))
    }
}
