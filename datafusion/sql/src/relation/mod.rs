// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cell::Cell;
use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use crate::resolve::ResolvedReference;

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    DFSchema, Diagnostic, Result, ScalarValue, Span, Spans, TableReference, internal_err,
    not_impl_err, plan_err,
};
use datafusion_expr::TableRequest;
use datafusion_expr::builder::subquery_alias;
use datafusion_expr::planner::{
    PlannedRelation, RelationPlannerContext, RelationPlanning, TableRequestContext,
};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Volatility, expr::Unnest};
use datafusion_expr::{Subquery, SubqueryAlias};
use sqlparser::ast::{
    Expr as SQLExpr, FunctionArg, FunctionArgExpr, Spanned, Statement, TableFactor,
};

mod join;

struct SqlToRelRelationContext<'a, 'b, S: ContextProvider> {
    planner: &'a SqlToRel<'b, S>,
    planner_context: &'a mut PlannerContext,
}

/// Look up a CTE using the same string key as DataFusion's built-in relation
/// planning.
fn get_cte_for_table_reference<'a>(
    planner_context: &'a PlannerContext,
    name: &TableReference,
) -> Option<&'a LogicalPlan> {
    planner_context.get_cte(&name.to_string())
}

// Implement RelationPlannerContext
impl<S: ContextProvider> RelationPlannerContext for SqlToRelRelationContext<'_, '_, S> {
    fn context_provider(&self) -> &dyn ContextProvider {
        self.planner.context_provider
    }

    fn plan(&mut self, relation: TableFactor) -> Result<LogicalPlan> {
        self.planner.create_relation(relation, self.planner_context)
    }

    fn get_cte(&self, name: &TableReference) -> Option<&LogicalPlan> {
        get_cte_for_table_reference(self.planner_context, name)
    }

    fn sql_to_expr(
        &mut self,
        expr: sqlparser::ast::Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        self.planner.sql_to_expr(expr, schema, self.planner_context)
    }

    fn sql_expr_to_logical_expr(
        &mut self,
        expr: sqlparser::ast::Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        self.planner
            .sql_expr_to_logical_expr(expr, schema, self.planner_context)
    }

    fn normalize_ident(&self, ident: sqlparser::ast::Ident) -> String {
        self.planner.ident_normalizer.normalize(ident)
    }

    fn object_name_to_table_reference(
        &self,
        name: sqlparser::ast::ObjectName,
    ) -> Result<TableReference> {
        self.planner.object_name_to_table_reference(name)
    }
}

struct SqlToRelTableRequestContext<'a, 'b, S: ContextProvider> {
    planner: &'a SqlToRel<'b, S>,
    /// The table factor whose request is determined
    relation: &'a TableFactor,
    /// Whether the statement is being prepared, in which case expressions
    /// must not depend on the time of execution
    prepared: bool,
    /// The error message for an expression that depends on the time of
    /// execution, in a prepared statement
    execution_dependent: Cell<Option<String>>,
}

impl<'a, 'b, S: ContextProvider> SqlToRelTableRequestContext<'a, 'b, S> {
    fn new(
        planner: &'a SqlToRel<'b, S>,
        relation: &'a TableFactor,
        prepared: bool,
    ) -> Self {
        Self {
            planner,
            relation,
            prepared,
            execution_dependent: Cell::new(None),
        }
    }
}

impl<S: ContextProvider> TableRequestContext for SqlToRelTableRequestContext<'_, '_, S> {
    fn evaluate_const_expr(&self, expr: SQLExpr) -> Result<ScalarValue> {
        // A fresh planner context, so planning the expression can neither
        // depend on nor affect the planning of the query that references the
        // table, and the request is the same before and during planning
        let expr = self.planner.sql_to_expr(
            expr,
            &DFSchema::empty(),
            &mut PlannerContext::new(),
        )?;
        if expr.exists(|e| Ok(matches!(e, Expr::Placeholder(_))))? {
            return not_impl_err!(
                "Parameters are not supported in table requests: {}",
                self.relation
            );
        }
        // The request is determined when the statement is prepared, so
        // functions such as `now()` would return the time of preparation
        // rather than of execution
        if self.prepared
            && expr.exists(|e| {
                Ok(matches!(
                    e,
                    Expr::ScalarFunction(f)
                        if f.func.signature().volatility != Volatility::Immutable
                ))
            })?
        {
            let message = format!(
                "Table requests in prepared statements must not depend on the time \
                 of execution, such as with now(): {}",
                self.relation
            );
            self.execution_dependent.set(Some(message.clone()));
            return not_impl_err!("{message}");
        }
        self.planner.context_provider.evaluate_const_expr(expr)
    }
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// Create a `LogicalPlan` that scans the named relation.
    ///
    /// First tries any registered extension planners. If no extension handles
    /// the relation, falls back to the default planner.
    fn create_relation(
        &self,
        relation: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let planned_relation =
            match self.create_extension_relation(relation, planner_context)? {
                RelationPlanning::Planned(planned) => planned,
                RelationPlanning::Original(original) => {
                    Box::new(self.create_default_relation(*original, planner_context)?)
                }
            };

        let optimized_plan = optimize_subquery_sort(
            planned_relation.plan,
            self.context_provider
                .options()
                .sql_parser
                .enable_subquery_sort_elimination,
        )?
        .data;
        if let Some(alias) = planned_relation.alias {
            self.apply_table_alias(optimized_plan, alias)
        } else {
            Ok(optimized_plan)
        }
    }

    fn create_extension_relation(
        &self,
        relation: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<RelationPlanning> {
        let planners = self.context_provider.get_relation_planners();
        if planners.is_empty() {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }

        let mut current_relation = relation;
        for planner in planners.iter() {
            let mut context = SqlToRelRelationContext {
                planner: self,
                planner_context,
            };

            match planner.plan_relation(current_relation, &mut context)? {
                RelationPlanning::Planned(planned) => {
                    return Ok(RelationPlanning::Planned(planned));
                }
                RelationPlanning::Original(original) => {
                    current_relation = *original;
                }
            }
        }

        Ok(RelationPlanning::Original(Box::new(current_relation)))
    }

    fn create_default_relation(
        &self,
        relation: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedRelation> {
        let relation_span = relation.span();
        // References to CTEs are read without a request
        let (table_ref, request) = match &relation {
            TableFactor::Table {
                name, args: None, ..
            } => {
                let table_ref = self.object_name_to_table_reference(name.clone())?;
                let request =
                    match get_cte_for_table_reference(planner_context, &table_ref) {
                        Some(_) => TableRequest::new(),
                        None => self.table_request(&table_ref, &relation)?,
                    };
                (Some(table_ref), request)
            }
            _ => (None, TableRequest::new()),
        };
        let (plan, alias) = match relation {
            TableFactor::Table {
                name,
                alias,
                args,
                version,
                ..
            } => {
                if let Some(func_args) = args {
                    if version.is_some() {
                        return not_impl_err!(
                            "Time travel is not supported for table functions"
                        );
                    }
                    let tbl_func_name =
                        name.0.first().unwrap().as_ident().unwrap().to_string();
                    let args = func_args
                        .args
                        .into_iter()
                        .map(|arg| {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg
                            {
                                self.sql_expr_to_logical_expr(
                                    expr,
                                    &DFSchema::empty(),
                                    planner_context,
                                )
                            } else {
                                plan_err!("Unsupported function argument type: {}", arg)
                            }
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let provider = self
                        .context_provider
                        .get_table_function_source(&tbl_func_name, args)?;
                    let plan = LogicalPlanBuilder::scan(
                        TableReference::Bare {
                            table: format!("{tbl_func_name}()").into(),
                        },
                        provider,
                        None,
                    )?
                    .build()?;
                    (plan, alias)
                } else {
                    let Some(table_ref) = table_ref else {
                        return internal_err!(
                            "The name of table '{name}' was not normalized"
                        );
                    };
                    let cte = get_cte_for_table_reference(planner_context, &table_ref);
                    if cte.is_some() && version.is_some() {
                        return plan_err!(
                            "Time travel is not supported for CTE '{table_ref}'"
                        );
                    }
                    if !request.is_empty() {
                        let plan = self.requested_table_scan(
                            table_ref,
                            &request,
                            relation_span,
                        )?;
                        return Ok(PlannedRelation::new(plan, alias));
                    }
                    (
                        match (
                            cte,
                            self.context_provider.get_table_source(table_ref.clone()),
                        ) {
                            (Some(cte_plan), _) => Ok(cte_plan.clone()),
                            (_, Ok(provider)) => LogicalPlanBuilder::scan(
                                table_ref.clone(),
                                provider,
                                None,
                            )?
                            .build(),
                            (None, Err(e)) => {
                                let e = e.with_diagnostic(Diagnostic::new_error(
                                    format!("table '{table_ref}' not found"),
                                    Span::try_from_sqlparser_span(relation_span),
                                ));
                                Err(e)
                            }
                        }?,
                        alias,
                    )
                }
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let logical_plan = self.query_to_plan(*subquery, planner_context)?;
                (logical_plan, alias)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => (
                self.plan_table_with_joins(*table_with_joins, planner_context)?,
                alias,
            ),
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset: false,
                with_offset_alias: None,
                with_ordinality,
            } => {
                if with_ordinality {
                    return not_impl_err!("UNNEST with ordinality is not supported yet");
                }

                // Unnest table factor has empty input
                let schema = DFSchema::empty();
                let input = LogicalPlanBuilder::empty(true).build()?;
                // Unnest table factor can have multiple arguments.
                // We treat each argument as a separate unnest expression.
                let unnest_exprs = array_exprs
                    .into_iter()
                    .map(|sql_expr| {
                        let expr = self.sql_expr_to_logical_expr(
                            sql_expr,
                            &schema,
                            planner_context,
                        )?;
                        Self::check_unnest_arg(&expr, &schema)?;
                        Ok(Expr::Unnest(Unnest::new(expr)))
                    })
                    .collect::<Result<Vec<_>>>()?;
                if unnest_exprs.is_empty() {
                    return plan_err!("UNNEST must have at least one argument");
                }
                let logical_plan = self.try_process_unnest(input, unnest_exprs)?;
                (logical_plan, alias)
            }
            TableFactor::UNNEST { .. } => {
                return not_impl_err!(
                    "UNNEST table factor with offset is not supported yet"
                );
            }
            TableFactor::Function {
                name, args, alias, ..
            } => {
                let tbl_func_ref = self.object_name_to_table_reference(name)?;
                let schema = planner_context
                    .outer_queries_schemas()
                    .last()
                    .cloned()
                    .unwrap_or_else(|| Arc::new(DFSchema::empty()));
                let func_args = args
                    .into_iter()
                    .map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(expr),
                            ..
                        } => {
                            self.sql_expr_to_logical_expr(expr, &schema, planner_context)
                        }
                        _ => plan_err!("Unsupported function argument: {arg:?}"),
                    })
                    .collect::<Result<Vec<Expr>>>()?;
                let provider = self
                    .context_provider
                    .get_table_function_source(tbl_func_ref.table(), func_args)?;
                let plan =
                    LogicalPlanBuilder::scan(tbl_func_ref.table(), provider, None)?
                        .build()?;
                (plan, alias)
            }
            // @todo Support TableFactory::TableFunction?
            _ => {
                return not_impl_err!(
                    "Unsupported ast node {relation:?} in create_relation"
                );
            }
        };
        Ok(PlannedRelation::new(plan, alias))
    }

    /// Determines what a table factor that references `table` asks of the
    /// table, by applying the registered [`TableRequestPlanner`]s in order.
    ///
    /// Returns an empty request if the table is to be read by name only.
    ///
    /// [`TableRequestPlanner`]: datafusion_expr::planner::TableRequestPlanner
    pub fn table_request(
        &self,
        table: &TableReference,
        relation: &TableFactor,
    ) -> Result<TableRequest> {
        let context = SqlToRelTableRequestContext::new(self, relation, false);
        self.plan_table_request(table, relation, &context)
    }

    fn plan_table_request(
        &self,
        table: &TableReference,
        relation: &TableFactor,
        context: &SqlToRelTableRequestContext<'_, '_, S>,
    ) -> Result<TableRequest> {
        let mut request = TableRequest::new();
        for planner in self.context_provider.get_table_request_planners() {
            planner.plan_table_request(table, relation, context, &mut request)?;
        }
        Ok(request)
    }

    /// Plans a scan of a table that serves `request`.
    fn requested_table_scan(
        &self,
        table_ref: TableReference,
        request: &TableRequest,
        relation_span: sqlparser::tokenizer::Span,
    ) -> Result<LogicalPlan> {
        let provider = self
            .context_provider
            .get_table_source_with_request(table_ref.clone(), request)
            .map_err(|e| {
                e.with_diagnostic(Diagnostic::new_error(
                    format!("cannot read table '{table_ref}' with request: {request}"),
                    Span::try_from_sqlparser_span(relation_span),
                ))
            })?;
        LogicalPlanBuilder::scan(table_ref, provider, None)?.build()
    }

    /// Rejects table requests in a prepared statement that depend on the time
    /// of execution, such as `AT (TIMESTAMP => now())`.
    ///
    /// Table requests are determined, and the table is retrieved from the
    /// catalog, when the statement is prepared. Functions such as `now()`
    /// would therefore return the time of preparation rather than of
    /// execution.
    pub(crate) fn check_prepared_table_requests(
        &self,
        statement: &Statement,
    ) -> Result<()> {
        // Visit the same table factors as are retrieved from the catalog
        // before planning, which excludes references to CTEs
        let mut execution_dependent = false;
        let result = crate::resolve::resolve_sql_references(
            statement,
            self.options.enable_ident_normalization,
            |reference| {
                let ResolvedReference::TableFactor(table, table_factor) = reference
                else {
                    return Ok(());
                };
                let context = SqlToRelTableRequestContext::new(self, table_factor, true);
                // Other errors are reported when the statement is planned
                let _ = self.plan_table_request(&table, table_factor, &context);
                match context.execution_dependent.into_inner() {
                    Some(message) => {
                        execution_dependent = true;
                        not_impl_err!("{message}")
                    }
                    None => Ok(()),
                }
            },
        );
        // Other errors, such as for invalid table names, are reported when the
        // statement is planned
        if execution_dependent {
            result.map(|_| ())
        } else {
            Ok(())
        }
    }

    pub(crate) fn create_relation_subquery(
        &self,
        subquery: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // At this point for a syntactically valid query the outer_from_schema is
        // guaranteed to be set, so the `.unwrap()` call will never panic. This
        // is the case because we only call this method for lateral table
        // factors, and those can never be the first factor in a FROM list. This
        // means we arrived here through the `for` loop in `plan_from_tables` or
        // the `for` loop in `plan_table_with_joins`.
        let old_from_schema = planner_context
            .set_outer_from_schema(None)
            .unwrap_or_else(|| Arc::new(DFSchema::empty()));
        let outer_query_schema = planner_context.pop_outer_query_schema();
        let new_query_schema = match outer_query_schema {
            Some(ref old_query_schema) => {
                let mut new_query_schema = old_from_schema.as_ref().clone();
                new_query_schema.merge(old_query_schema.as_ref());
                Arc::new(new_query_schema)
            }
            None => Arc::clone(&old_from_schema),
        };
        planner_context.append_outer_query_schema(new_query_schema);

        let plan = self.create_relation(subquery, planner_context)?;
        let outer_ref_columns = plan.all_out_ref_exprs();

        planner_context.pop_outer_query_schema();
        if let Some(schema) = outer_query_schema {
            planner_context.append_outer_query_schema(schema);
        }
        planner_context.set_outer_from_schema(Some(old_from_schema));

        // We can omit the subquery wrapper if there are no columns
        // referencing the outer scope.
        if outer_ref_columns.is_empty() {
            return Ok(plan);
        }

        match plan {
            LogicalPlan::SubqueryAlias(SubqueryAlias { input, alias, .. }) => {
                subquery_alias(
                    LogicalPlan::Subquery(Subquery {
                        subquery: input,
                        outer_ref_columns,
                        spans: Spans::new(),
                    }),
                    alias,
                )
            }
            plan => Ok(LogicalPlan::Subquery(Subquery {
                subquery: Arc::new(plan),
                outer_ref_columns,
                spans: Spans::new(),
            })),
        }
    }
}

fn optimize_subquery_sort(
    plan: LogicalPlan,
    enable_subquery_sort_elimination: bool,
) -> Result<Transformed<LogicalPlan>> {
    if !enable_subquery_sort_elimination {
        return Ok(Transformed::no(plan));
    }

    // When initializing subqueries, we examine sort options since they might be unnecessary.
    // They are only important if the subquery result is affected by the ORDER BY statement,
    // which can happen when we have:
    // 1. DISTINCT ON / ARRAY_AGG ... => Handled by an `Aggregate` and its requirements.
    // 2. RANK / ROW_NUMBER ... => Handled by a `WindowAggr` and its requirements.
    // 3. LIMIT => Handled by a `Sort`, so we need to search for it.
    let mut has_limit = false;

    plan.transform_down(|c| {
        if let LogicalPlan::Limit(_) = c {
            has_limit = true;
            return Ok(Transformed::no(c));
        }
        match c {
            LogicalPlan::Sort(s) => {
                if !has_limit {
                    has_limit = false;
                    return Ok(Transformed::yes(Arc::unwrap_or_clone(s.input)));
                }
                Ok(Transformed::no(LogicalPlan::Sort(s)))
            }
            _ => Ok(Transformed::no(c)),
        }
    })
}
