// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use crate::select::Disallowed;

use datafusion_common::{Constraints, DFSchema, Result, not_impl_err, plan_err};
use datafusion_expr::expr::Sort;

use datafusion_expr::{
    CreateMemoryTable, DdlStatement, Distinct, Expr, LogicalPlan, LogicalPlanBuilder,
};
use sqlparser::ast::{
    Expr as SQLExpr, ExprWithAlias, ExprWithAliasAndOrderBy, LimitClause, ObjectName,
    Offset, OffsetRows, OrderBy, OrderByExpr, OrderByKind, PipeOperator, Query,
    SelectInto, SelectItem, SetExpr, SetOperator, SetQuantifier, TableAlias, Value,
};

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// Generate a logical plan from an SQL query/subquery
    pub(crate) fn query_to_plan(
        &self,
        query: Query,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // Each query has its own planner context, including CTEs that are visible within that query.
        // It also inherits the CTEs from the outer query by cloning the outer planner context.
        let mut query_plan_context = outer_planner_context.clone();
        let planner_context = &mut query_plan_context;

        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks: _,
            for_clause: _,
            settings: _,
            format_clause: _,
            pipe_operators,
        } = query;

        if fetch.is_some() {
            return not_impl_err!("FETCH clause is not supported yet");
        }

        let materialized_ctes = match with {
            Some(with) => self.plan_with_clause(with, planner_context)?,
            None => vec![],
        };

        let set_expr = *body;
        let plan = match set_expr {
            SetExpr::Select(mut select) => {
                let select_into = select.into.take();
                let plan =
                    self.select_to_plan(*select, order_by.clone(), planner_context)?;
                let plan = self.limit(plan, limit_clause.clone(), planner_context)?;
                // Process the `SELECT INTO` after `LIMIT`.
                self.select_into(plan, select_into)
            }
            other => {
                // The functions called from `set_expr_to_plan()` need more than 128KB
                // stack in debug builds as investigated in:
                // https://github.com/apache/datafusion/pull/13310#discussion_r1836813902
                let plan = crate::stack::maybe_grow(|| {
                    self.set_expr_to_plan(other, planner_context)
                })?;
                let oby_exprs =
                    to_order_by_exprs(order_by, plan.schema().fields().len())?;
                let order_by_rex = self.order_by_to_sort_expr(
                    oby_exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                let plan = self.order_by(plan, order_by_rex)?;
                self.limit(plan, limit_clause, planner_context)
            }
        }?;

        let plan = self.pipe_operators(plan, pipe_operators, planner_context)?;
        if !materialized_ctes.is_empty() && matches!(plan, LogicalPlan::Ddl(_)) {
            return not_impl_err!("MATERIALIZED CTEs are not supported with SELECT INTO");
        }
        // A later CTE may read an earlier one, so the first CTE is the outermost.
        materialized_ctes
            .into_iter()
            .rev()
            .try_fold(plan, |plan, cte| cte.wrap(plan))
    }

    /// Apply pipe operators to a plan
    fn pipe_operators(
        &self,
        mut plan: LogicalPlan,
        pipe_operators: Vec<PipeOperator>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        for pipe_operator in pipe_operators {
            plan = self.pipe_operator(plan, pipe_operator, planner_context)?;
        }
        Ok(plan)
    }

    /// Apply a pipe operator to a plan
    fn pipe_operator(
        &self,
        plan: LogicalPlan,
        pipe_operator: PipeOperator,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match pipe_operator {
            PipeOperator::Where { expr } => {
                self.plan_selection(Some(expr), plan, planner_context)
            }
            PipeOperator::OrderBy { exprs } => self.select_parts_to_plan(
                plan,
                vec![SelectItem::Wildcard(Default::default())],
                vec![],
                exprs,
                Disallowed::Aggregates {
                    operator: "|> ORDER BY",
                },
                planner_context,
            ),
            PipeOperator::Limit { expr, offset } => self.limit(
                plan,
                Some(LimitClause::LimitOffset {
                    limit: Some(expr),
                    offset: offset.map(|offset| Offset {
                        value: offset,
                        rows: OffsetRows::None,
                    }),
                    limit_by: vec![],
                }),
                planner_context,
            ),
            PipeOperator::Select { exprs } => self.select_parts_to_plan(
                plan,
                exprs,
                vec![],
                vec![],
                Disallowed::Aggregates {
                    operator: "|> SELECT",
                },
                planner_context,
            ),
            PipeOperator::Extend { exprs } => {
                let projection =
                    std::iter::once(SelectItem::Wildcard(Default::default()))
                        .chain(exprs)
                        .collect();
                self.select_parts_to_plan(
                    plan,
                    projection,
                    vec![],
                    vec![],
                    Disallowed::Aggregates {
                        operator: "|> EXTEND",
                    },
                    planner_context,
                )
            }
            PipeOperator::As { alias } => self.apply_table_alias(
                plan,
                TableAlias {
                    name: alias,
                    // Apply to all fields
                    columns: vec![],
                    explicit: true,
                    at: None,
                },
            ),
            PipeOperator::Union {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Union,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Intersect {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Intersect,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Except {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Except,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Aggregate {
                full_table_exprs,
                group_by_expr,
            } => self.pipe_operator_aggregate(
                plan,
                full_table_exprs,
                group_by_expr,
                planner_context,
            ),
            PipeOperator::Join(join) => {
                self.parse_relation_join(plan, join, planner_context)
            }

            x => not_impl_err!("`{x}` pipe operator is not supported yet"),
        }
    }

    /// Handle Union/Intersect/Except pipe operators
    fn pipe_operator_set(
        &self,
        mut plan: LogicalPlan,
        set_operator: SetOperator,
        set_quantifier: SetQuantifier,
        queries: Vec<Query>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        for query in queries {
            let right_plan = self.query_to_plan(query, planner_context)?;
            plan = self.set_operation_to_plan(
                set_operator,
                plan,
                right_plan,
                set_quantifier,
            )?;
        }

        Ok(plan)
    }

    /// Wrap a plan in a limit
    fn limit(
        &self,
        input: LogicalPlan,
        limit_clause: Option<LimitClause>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let Some(limit_clause) = limit_clause else {
            return Ok(input);
        };

        let empty_schema = DFSchema::empty();

        let (skip, fetch, limit_by_exprs) = match limit_clause {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                let skip = offset
                    .map(|o| self.sql_to_expr(o.value, &empty_schema, planner_context))
                    .transpose()?;

                let fetch = limit
                    .map(|e| self.sql_to_expr(e, &empty_schema, planner_context))
                    .transpose()?;

                let limit_by_exprs = limit_by
                    .into_iter()
                    .map(|e| self.sql_to_expr(e, &empty_schema, planner_context))
                    .collect::<Result<Vec<_>>>()?;

                (skip, fetch, limit_by_exprs)
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                let skip =
                    Some(self.sql_to_expr(offset, &empty_schema, planner_context)?);
                let fetch =
                    Some(self.sql_to_expr(limit, &empty_schema, planner_context)?);
                (skip, fetch, vec![])
            }
        };

        if !limit_by_exprs.is_empty() {
            return not_impl_err!("LIMIT BY clause is not supported yet");
        }

        if skip.is_none() && fetch.is_none() {
            return Ok(input);
        }

        LogicalPlanBuilder::from(input)
            .limit_by_expr(skip, fetch)?
            .build()
    }

    /// Wrap the logical in a sort
    pub(super) fn order_by(
        &self,
        plan: LogicalPlan,
        order_by: Vec<Sort>,
    ) -> Result<LogicalPlan> {
        if order_by.is_empty() {
            return Ok(plan);
        }

        if let LogicalPlan::Distinct(Distinct::On(ref distinct_on)) = plan {
            // In case of `DISTINCT ON` we must capture the sort expressions since during the plan
            // optimization we're effectively doing a `first_value` aggregation according to them.
            let distinct_on = distinct_on.clone().with_sort_expr(order_by)?;
            Ok(LogicalPlan::Distinct(Distinct::On(distinct_on)))
        } else {
            LogicalPlanBuilder::from(plan).sort(order_by)?.build()
        }
    }

    /// Plans `|> AGGREGATE a GROUP BY g` as `SELECT g, a GROUP BY g`, ordered
    /// by the items that have an ordering suffix, grouping items first
    fn pipe_operator_aggregate(
        &self,
        plan: LogicalPlan,
        full_table_exprs: Vec<ExprWithAliasAndOrderBy>,
        group_by_expr: Vec<ExprWithAliasAndOrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A SELECT reads an integer literal in GROUP BY as an ordinal, which pipe
        // syntax doesn't allow. Grouping by it as a constant instead would be
        // surprising, so reject it
        if let Some(literal) = group_by_expr
            .iter()
            .map(|item| &item.expr.expr)
            .find(|expr| is_integer_literal(expr))
        {
            return plan_err!(
                "Integer literals are not allowed in the GROUP BY of |> AGGREGATE: {literal}"
            );
        }
        let group_by = group_by_expr
            .iter()
            .map(|item| item.expr.expr.clone())
            .collect();
        let mut projection = vec![];
        let mut order_by = vec![];
        for (index, item) in group_by_expr
            .into_iter()
            .chain(full_table_exprs)
            .enumerate()
        {
            let ExprWithAliasAndOrderBy {
                expr: ExprWithAlias { expr, alias },
                order_by: options,
            } = item;
            if options.sort.is_some() || options.nulls_first.is_some() {
                order_by.push(OrderByExpr {
                    expr: SQLExpr::value(Value::Number((index + 1).to_string(), false)),
                    options,
                    with_fill: None,
                });
            }
            projection.push(match alias {
                Some(alias) => SelectItem::ExprWithAlias { expr, alias },
                None => SelectItem::UnnamedExpr(expr),
            });
        }
        self.select_parts_to_plan(
            plan,
            projection,
            group_by,
            order_by,
            Disallowed::WindowFunctions {
                operator: "|> AGGREGATE",
                help: "Compute the window function with |> EXTEND before |> AGGREGATE",
            },
            planner_context,
        )
    }

    /// Wrap the logical plan in a `SelectInto`
    fn select_into(
        &self,
        plan: LogicalPlan,
        select_into: Option<SelectInto>,
    ) -> Result<LogicalPlan> {
        match select_into {
            Some(into) => {
                let name = match into.targets.as_slice() {
                    [SQLExpr::Identifier(ident)] => ObjectName::from(vec![ident.clone()]),
                    [SQLExpr::CompoundIdentifier(idents)] => {
                        ObjectName::from(idents.clone())
                    }
                    _ => {
                        return not_impl_err!(
                            "SELECT INTO only supports a single table name target"
                        );
                    }
                };
                Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                    CreateMemoryTable {
                        name: self.object_name_to_table_reference(name)?,
                        constraints: Constraints::default(),
                        input: Arc::new(plan),
                        if_not_exists: false,
                        or_replace: false,
                        temporary: false,
                        column_defaults: vec![],
                    },
                )))
            }
            _ => Ok(plan),
        }
    }
}

/// Whether a SELECT would read `expr` in GROUP BY as a column ordinal
fn is_integer_literal(expr: &SQLExpr) -> bool {
    match expr {
        SQLExpr::Value(v) => match &v.value {
            Value::Number(n, _) => n.parse::<i64>().is_ok(),
            _ => false,
        },
        _ => false,
    }
}

/// Returns the order by expressions from the query.
fn to_order_by_exprs(
    order_by: Option<OrderBy>,
    order_by_all_column_count: usize,
) -> Result<Vec<OrderByExpr>> {
    let Some(OrderBy { kind, interpolate }) = order_by else {
        return Ok(vec![]);
    };
    if let Some(_interpolate) = interpolate {
        return not_impl_err!("ORDER BY INTERPOLATE is not supported");
    }
    match kind {
        OrderByKind::All(options) => Ok((1..=order_by_all_column_count)
            .map(|position| OrderByExpr {
                expr: SQLExpr::value(Value::Number(position.to_string(), false)),
                options: options.clone(),
                with_fill: None,
            })
            .collect()),
        OrderByKind::Expressions(order_by_exprs) => Ok(order_by_exprs),
    }
}

/// Returns the order by expressions from the query with the select expressions.
pub(crate) fn to_order_by_exprs_with_select(
    order_by: Option<OrderBy>,
    select_exprs: Option<&Vec<Expr>>,
) -> Result<Vec<OrderByExpr>> {
    let Some(select_exprs) = select_exprs else {
        return to_order_by_exprs(order_by, 0);
    };
    to_order_by_exprs(order_by, select_exprs.len())
}
