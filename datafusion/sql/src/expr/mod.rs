// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::planner::{
    PlannerResult, RawBinaryExpr, RawDictionaryExpr, RawFieldAccessExpr,
};
use sqlparser::ast::{
    AccessExpr, BinaryOperator, CastFormat, CastKind, CeilFloorKind,
    DataType as SQLDataType, DateTimeField, DictionaryField, Expr as SQLExpr,
    ExprWithAlias as SQLExprWithAlias, JsonPath, JsonPathElem, MapEntry, Spanned,
    StructField, Subscript, TrimWhereField, TypedString, Value, ValueWithSpan,
};
use sqlparser::ast::{Query, Visit, Visitor};

use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, Diagnostic, HashMap, Result, ScalarValue, Span, internal_datafusion_err,
    internal_err, not_impl_err, plan_err,
};

use datafusion_expr::expr::InList;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::expr::SetQuantifier;
use datafusion_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion_expr::utils::{
    disjunction, find_window_exprs, window_function_not_allowed_err,
};
use datafusion_expr::{
    Between, BinaryExpr, Cast, Expr, ExprSchemable, GetFieldAccess, Like, Literal,
    Operator, TryCast, lit, when,
};

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion_functions_nested::expr_fn::{
    array_has, array_max, array_min, array_position, cardinality,
};

mod binary_op;
mod function;
mod grouping_set;
mod identifier;
mod order_by;
mod subquery;
mod substring;
mod unary_op;
mod value;

/// Returns `None` if `expr` is not a NULL literal, and `Some(span)` where
/// `span` is the literal's span, if it has one.
#[expect(
    clippy::option_option,
    reason = "The two levels mean different things, see above"
)]
fn null_value_span(expr: &SQLExpr) -> Option<Option<Span>> {
    if let SQLExpr::Value(ValueWithSpan {
        value: Value::Null,
        span,
    }) = expr
    {
        Some(Span::try_from_sqlparser_span(*span))
    } else {
        None
    }
}

fn null_equality_warning(expr: &SQLExpr) -> Option<Diagnostic> {
    let SQLExpr::BinaryOp { left, op, right } = expr else {
        return None;
    };

    let null_span = null_value_span(left).or_else(|| null_value_span(right))?;

    let (message, help) = match op {
        BinaryOperator::Eq => (
            "comparison with NULL using `=` always evaluates to NULL",
            "use `IS NULL` to check for NULL values",
        ),
        BinaryOperator::NotEq => (
            "comparison with NULL using `<>` always evaluates to NULL",
            "use `IS NOT NULL` to check for non-NULL values",
        ),
        _ => return None,
    };

    Some(
        Diagnostic::new_warning(message, Span::try_from_sqlparser_span(expr.span()))
            .with_help(help, null_span),
    )
}

struct NullEqualityPredicateVisitor<'a, 'b, S: ContextProvider> {
    sql_to_rel: &'a SqlToRel<'b, S>,
    subquery_depth: usize,
}

impl<'a, 'b, S: ContextProvider> NullEqualityPredicateVisitor<'a, 'b, S> {
    fn new(sql_to_rel: &'a SqlToRel<'b, S>) -> Self {
        Self {
            sql_to_rel,
            subquery_depth: 0,
        }
    }
}

impl<S: ContextProvider> Visitor for NullEqualityPredicateVisitor<'_, '_, S> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.subquery_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.subquery_depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<Self::Break> {
        if self.subquery_depth == 0
            && let Some(warning) = null_equality_warning(expr)
        {
            self.sql_to_rel.add_warning(warning);
        }
        ControlFlow::Continue(())
    }
}

/// Finds the location of the first window function call in a SQL expression.
/// An identifier that is an alias of a `SELECT` expression containing a window
/// function call counts as well, since aliases are resolved before the window
/// function check (`HAVING total > 0` where `total` is `sum(x) OVER ()`).
/// Subqueries are skipped: window functions are legal there.
struct WindowFunctionSpanVisitor<'a, 'b, S: ContextProvider> {
    sql_to_rel: &'a SqlToRel<'b, S>,
    aliases: &'a HashMap<String, Expr>,
    subquery_depth: usize,
    span: Option<sqlparser::tokenizer::Span>,
}

impl<S: ContextProvider> Visitor for WindowFunctionSpanVisitor<'_, '_, S> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.subquery_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.subquery_depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<Self::Break> {
        if self.subquery_depth > 0 {
            return ControlFlow::Continue(());
        }
        let found = match expr {
            SQLExpr::Function(function) => function.over.is_some(),
            SQLExpr::Identifier(ident) => {
                let name = self.sql_to_rel.ident_normalizer.normalize(ident.clone());
                self.aliases
                    .get(&name)
                    .is_some_and(|aliased| !find_window_exprs([aliased]).is_empty())
            }
            _ => false,
        };
        if found {
            self.span = Some(expr.span());
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

/// Help for a window function in `WHERE` or `HAVING`: `QUALIFY` is the clause
/// that filters on window function results.
pub(crate) const QUALIFY_HELP: &str = "Move the condition that uses this window function to a QUALIFY clause, which is evaluated after window functions are computed";

/// Returns an error if `expr`, planned from a clause where window functions
/// cannot be evaluated, contains a window function call. `clause` names it in
/// the message, `help` says how to rewrite the query and `span` is the location
/// of the call in the SQL text, see [`SqlToRel::window_function_span`].
///
/// The physical planner rejects such expressions in every position, but
/// without a span or a clause-specific hint. This check exists to give a
/// better error for the common mistakes.
pub(crate) fn reject_window_functions(
    expr: &Expr,
    clause: &str,
    help: &str,
    span: Option<Span>,
) -> Result<()> {
    match find_window_exprs([expr]).into_iter().next() {
        None => Ok(()),
        Some(window) => Err(window_function_not_allowed_err(&window, clause, span, help)),
    }
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(crate) fn warn_on_null_equality_predicate(&self, predicate: &SQLExpr) {
        let mut visitor = NullEqualityPredicateVisitor::new(self);
        let _ = predicate.visit(&mut visitor);
    }

    /// The location in the SQL text of the first window function call in
    /// `expr`, or of the first identifier that is an alias (in `aliases`) of a
    /// `SELECT` expression containing one. Falls back to the location of the
    /// whole of `expr`, and returns `None` only if the parser recorded no
    /// spans.
    ///
    /// Used to point the [`Diagnostic`] for a window function in `WHERE` or
    /// `HAVING` at the offending call, which the planned [`Expr`] cannot do:
    /// only columns carry spans there.
    pub(crate) fn window_function_span(
        &self,
        expr: &SQLExpr,
        aliases: &HashMap<String, Expr>,
    ) -> Option<Span> {
        let mut visitor = WindowFunctionSpanVisitor {
            sql_to_rel: self,
            aliases,
            subquery_depth: 0,
            span: None,
        };
        let _ = expr.visit(&mut visitor);
        Span::try_from_sqlparser_span(visitor.span.unwrap_or_else(|| expr.span()))
    }

    pub(crate) fn sql_expr_to_logical_expr_with_alias(
        &self,
        sql: SQLExprWithAlias,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr =
            self.sql_expr_to_logical_expr(sql.expr, schema, planner_context)?;
        if let Some(alias) = sql.alias {
            expr = expr.alias(alias.value);
        }
        Ok(expr)
    }
    pub(crate) fn sql_expr_to_logical_expr(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        enum StackEntry {
            SQLExpr(Box<SQLExpr>),
            Operator(BinaryOperator),
        }

        // Virtual stack machine to convert SQLExpr to Expr
        // This allows visiting the expr tree in a depth-first manner which
        // produces expressions in postfix notations, i.e. `a + b` => `a b +`.
        // See https://github.com/apache/datafusion/issues/1444
        let mut stack = vec![StackEntry::SQLExpr(Box::new(sql))];
        let mut eval_stack = vec![];

        while let Some(entry) = stack.pop() {
            match entry {
                StackEntry::SQLExpr(sql_expr) => {
                    match *sql_expr {
                        SQLExpr::BinaryOp { left, op, right } => {
                            // Note the order that we push the entries to the stack
                            // is important. We want to visit the left node first.
                            stack.push(StackEntry::Operator(op));
                            stack.push(StackEntry::SQLExpr(right));
                            stack.push(StackEntry::SQLExpr(left));
                        }
                        _ => {
                            let expr = self.sql_expr_to_logical_expr_internal(
                                *sql_expr,
                                schema,
                                planner_context,
                            )?;
                            eval_stack.push(expr);
                        }
                    }
                }
                StackEntry::Operator(op) => {
                    let right = eval_stack.pop().unwrap();
                    let left = eval_stack.pop().unwrap();
                    let expr = self.build_logical_expr(op, left, right, schema)?;
                    eval_stack.push(expr);
                }
            }
        }

        assert_eq!(1, eval_stack.len());
        let expr = eval_stack.pop().unwrap();
        Ok(expr)
    }

    fn build_logical_expr(
        &self,
        op: BinaryOperator,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let binary_expr = RawBinaryExpr { op, left, right };
        match self.try_plan_binary_op(binary_expr, schema)? {
            PlannerResult::Planned(expr) => Ok(expr),
            PlannerResult::Original(RawBinaryExpr { op, left, right }) => {
                self.build_binary_expr(&op, left, right)
            }
        }
    }

    fn try_plan_binary_op(
        &self,
        mut binary_expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_binary_op(binary_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(PlannerResult::Planned(expr));
                }
                PlannerResult::Original(expr) => {
                    binary_expr = expr;
                }
            }
        }
        Ok(PlannerResult::Original(binary_expr))
    }

    pub fn sql_to_expr_with_alias(
        &self,
        sql: SQLExprWithAlias,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr =
            self.sql_expr_to_logical_expr_with_alias(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, &[expr.clone()])?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        Ok(expr)
    }

    /// Generate a relational expression from a SQL expression
    pub fn sql_to_expr(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // The location of the original SQL expression in the source code
        let mut expr = self.sql_expr_to_logical_expr(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, std::slice::from_ref(&expr))?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        Ok(expr)
    }

    /// Rewrite aliases which are not-complete (e.g. ones that only include only table qualifier in a schema.table qualified relation)
    fn rewrite_partial_qualifier(&self, expr: Expr, schema: &DFSchema) -> Expr {
        match expr {
            Expr::Column(col) => match &col.relation {
                Some(q) => {
                    match schema.iter().find(|(qualifier, field)| match qualifier {
                        Some(field_q) => {
                            field.name() == &col.name
                                && field_q.to_string().ends_with(&format!(".{q}"))
                        }
                        _ => false,
                    }) {
                        Some((qualifier, df_field)) => Expr::from((qualifier, df_field)),
                        None => Expr::Column(col),
                    }
                }
                None => Expr::Column(col),
            },
            _ => expr,
        }
    }

    /// Internal implementation. Use
    /// [`Self::sql_expr_to_logical_expr`] to plan exprs.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn sql_expr_to_logical_expr_internal(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // NOTE: This function is called recursively, so each match arm body should be as
        //       small as possible to decrease stack requirement.
        //       Follow the common pattern of extracting into a separate function for
        //       non-trivial arms. See https://github.com/apache/datafusion/pull/12384 for
        //       more context.
        match sql {
            SQLExpr::Value(value) => {
                self.parse_value(value.into(), planner_context.prepare_param_data_types())
            }
            SQLExpr::Extract { field, expr, .. } => {
                let mut extract_args = vec![
                    Expr::Literal(ScalarValue::from(format!("{field}")), None),
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
                ];

                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_extract(extract_args)? {
                        PlannerResult::Planned(expr) => return Ok(expr),
                        PlannerResult::Original(args) => {
                            extract_args = args;
                        }
                    }
                }

                not_impl_err!("Extract not supported by ExprPlanner: {extract_args:?}")
            }

            SQLExpr::Array(arr) => self.sql_array_literal(arr.elem, schema),
            SQLExpr::Interval(interval) => self.sql_interval_to_expr(false, interval),
            SQLExpr::Identifier(id) => {
                self.sql_identifier_to_expr(id, schema, planner_context)
            }

            // <expr>["foo"], <expr>[4] or <expr>[4:5]
            SQLExpr::CompoundFieldAccess { root, access_chain } => self
                .sql_compound_field_access_to_expr(
                    *root,
                    access_chain,
                    schema,
                    planner_context,
                ),

            SQLExpr::CompoundIdentifier(ids) => {
                self.sql_compound_identifier_to_expr(ids, schema, planner_context)
            }

            SQLExpr::Case {
                operand,
                conditions,
                else_result,
                case_token: _,
                end_token: _,
            } => self.sql_case_identifier_to_expr(
                operand,
                conditions,
                else_result,
                schema,
                planner_context,
            ),

            SQLExpr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type,
                format,
            } => {
                self.sql_cast_to_expr(*expr, &data_type, format, schema, planner_context)
            }

            SQLExpr::Cast {
                kind: CastKind::TryCast | CastKind::SafeCast,
                expr,
                data_type,
                format,
            } => {
                if let Some(format) = format {
                    return not_impl_err!("CAST with format is not supported: {format}");
                }

                Ok(Expr::TryCast(TryCast::new_from_field(
                    Box::new(self.sql_expr_to_logical_expr(
                        *expr,
                        schema,
                        planner_context,
                    )?),
                    self.convert_data_type_to_field(&data_type)?,
                )))
            }

            SQLExpr::TypedString(TypedString {
                data_type,
                value,
                uses_odbc_syntax: _,
            }) => {
                let Some(value) = value.into_string() else {
                    return plan_err!("Typed literal requires a string payload");
                };

                Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(lit(value)),
                    self.convert_data_type_to_field(&data_type)?,
                )))
            }

            SQLExpr::IsNull(expr) => Ok(Expr::IsNull(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsNotNull(expr) => Ok(Expr::IsNotNull(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsDistinctFrom(left, right) => {
                Ok(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(self.sql_expr_to_logical_expr(
                        *left,
                        schema,
                        planner_context,
                    )?),
                    Operator::IsDistinctFrom,
                    Box::new(self.sql_expr_to_logical_expr(
                        *right,
                        schema,
                        planner_context,
                    )?),
                )))
            }

            SQLExpr::IsNotDistinctFrom(left, right) => {
                Ok(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(self.sql_expr_to_logical_expr(
                        *left,
                        schema,
                        planner_context,
                    )?),
                    Operator::IsNotDistinctFrom,
                    Box::new(self.sql_expr_to_logical_expr(
                        *right,
                        schema,
                        planner_context,
                    )?),
                )))
            }

            SQLExpr::IsTrue(expr) => Ok(Expr::IsTrue(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsFalse(expr) => Ok(Expr::IsFalse(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsNotTrue(expr) => Ok(Expr::IsNotTrue(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsNotFalse(expr) => Ok(Expr::IsNotFalse(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsUnknown(expr) => Ok(Expr::IsUnknown(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::IsNotUnknown(expr) => Ok(Expr::IsNotUnknown(Box::new(
                self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
            ))),

            SQLExpr::UnaryOp { op, expr } => {
                self.parse_sql_unary_op(op, *expr, schema, planner_context)
            }

            SQLExpr::Between {
                expr,
                negated,
                low,
                high,
            } => Ok(Expr::Between(Between::new(
                Box::new(self.sql_expr_to_logical_expr(
                    *expr,
                    schema,
                    planner_context,
                )?),
                negated,
                Box::new(self.sql_expr_to_logical_expr(*low, schema, planner_context)?),
                Box::new(self.sql_expr_to_logical_expr(
                    *high,
                    schema,
                    planner_context,
                )?),
            ))),

            SQLExpr::InList {
                expr,
                list,
                negated,
            } => self.sql_in_list_to_expr(*expr, list, negated, schema, planner_context),

            SQLExpr::Like {
                negated,
                expr,
                pattern,
                escape_char,
                any,
            } => self.sql_like_to_expr(
                negated,
                *expr,
                *pattern,
                escape_char,
                schema,
                planner_context,
                false,
                any,
            ),

            SQLExpr::ILike {
                negated,
                expr,
                pattern,
                escape_char,
                any,
            } => self.sql_like_to_expr(
                negated,
                *expr,
                *pattern,
                escape_char,
                schema,
                planner_context,
                true,
                any,
            ),

            SQLExpr::RLike {
                negated,
                expr,
                pattern,
                regexp: _,
            } => {
                let fun = self
                    .context_provider
                    .get_function_meta("regexp_like")
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Unable to find expected 'regexp_like' function"
                        )
                    })?;
                let args = vec![
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
                    self.sql_expr_to_logical_expr(*pattern, schema, planner_context)?,
                ];
                let regexp_like =
                    Expr::ScalarFunction(ScalarFunction::new_udf(fun, args));
                Ok(if negated {
                    Expr::Not(Box::new(regexp_like))
                } else {
                    regexp_like
                })
            }

            SQLExpr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => self.sql_similarto_to_expr(
                negated,
                *expr,
                *pattern,
                escape_char,
                schema,
                planner_context,
            ),

            SQLExpr::BinaryOp { .. } => {
                internal_err!("binary_op should be handled by sql_expr_to_logical_expr.")
            }

            #[cfg(feature = "unicode_expressions")]
            SQLExpr::Substring {
                expr,
                substring_from,
                substring_for,
                special: _,
                shorthand: _,
            } => self.sql_substring_to_expr(
                expr,
                substring_from,
                substring_for,
                schema,
                planner_context,
            ),

            #[cfg(not(feature = "unicode_expressions"))]
            SQLExpr::Substring { .. } => {
                internal_err!(
                    "statement substring requires compilation with feature flag: unicode_expressions."
                )
            }

            SQLExpr::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters,
            } => self.sql_trim_to_expr(
                *expr,
                trim_where,
                trim_what,
                trim_characters,
                schema,
                planner_context,
            ),

            SQLExpr::Function(function) => {
                self.sql_function_to_expr(function, schema, planner_context)
            }

            SQLExpr::Rollup(exprs) => {
                self.sql_rollup_to_expr(exprs, schema, planner_context)
            }
            SQLExpr::Cube(exprs) => self.sql_cube_to_expr(exprs, schema, planner_context),
            SQLExpr::GroupingSets(exprs) => {
                self.sql_grouping_sets_to_expr(exprs, schema, planner_context)
            }

            SQLExpr::Floor { expr, field } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    self.sql_fn_name_to_expr(*expr, "floor", schema, planner_context)
                }
                CeilFloorKind::DateTimeField(_) => {
                    not_impl_err!("FLOOR with datetime is not supported")
                }
                CeilFloorKind::Scale(_) => {
                    not_impl_err!("FLOOR with scale is not supported")
                }
            },
            SQLExpr::Ceil { expr, field } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    self.sql_fn_name_to_expr(*expr, "ceil", schema, planner_context)
                }
                CeilFloorKind::DateTimeField(_) => {
                    not_impl_err!("CEIL with datetime is not supported")
                }
                CeilFloorKind::Scale(_) => {
                    not_impl_err!("CEIL with scale is not supported")
                }
            },
            SQLExpr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => self.sql_overlay_to_expr(
                *expr,
                *overlay_what,
                *overlay_from,
                overlay_for,
                schema,
                planner_context,
            ),
            SQLExpr::Nested(e) => {
                self.sql_expr_to_logical_expr(*e, schema, planner_context)
            }

            SQLExpr::Exists { subquery, negated } => {
                self.parse_exists_subquery(*subquery, negated, schema, planner_context)
            }
            SQLExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                self.parse_in_subquery(*expr, *subquery, negated, schema, planner_context)
            }
            SQLExpr::Subquery(subquery) => {
                self.parse_scalar_subquery(*subquery, schema, planner_context)
            }

            SQLExpr::Struct { values, fields } => {
                self.parse_struct(schema, planner_context, values, &fields)
            }
            SQLExpr::Position { expr, r#in } => {
                self.sql_position_to_expr(*expr, *r#in, schema, planner_context)
            }
            SQLExpr::AtTimeZone {
                timestamp,
                time_zone,
            } => self.sql_at_time_zone_to_expr(
                *timestamp,
                *time_zone,
                schema,
                planner_context,
            ),
            SQLExpr::Dictionary(fields) => {
                self.try_plan_dictionary_literal(fields, schema, planner_context)
            }
            SQLExpr::Map(map) => {
                self.try_plan_map_literal(map.entries, schema, planner_context)
            }
            SQLExpr::AnyOp {
                left,
                compare_op,
                right,
                // ANY/SOME are equivalent, this field specifies which the user
                // specified but it doesn't affect the plan so ignore the field
                is_some: _,
            } => match *right {
                SQLExpr::Subquery(subquery) => self.parse_set_comparison_subquery(
                    *left,
                    *subquery,
                    &compare_op,
                    SetQuantifier::Any,
                    schema,
                    planner_context,
                ),
                _ => {
                    let left_expr = self.sql_to_expr(*left, schema, planner_context)?;
                    let right_expr = self.sql_to_expr(*right, schema, planner_context)?;
                    plan_any_op(left_expr, right_expr, &compare_op)
                }
            },
            SQLExpr::AllOp {
                left,
                compare_op,
                right,
            } => match *right {
                SQLExpr::Subquery(subquery) => self.parse_set_comparison_subquery(
                    *left,
                    *subquery,
                    &compare_op,
                    SetQuantifier::All,
                    schema,
                    planner_context,
                ),
                _ => {
                    let left_expr = self.sql_to_expr(*left, schema, planner_context)?;
                    let right_expr = self.sql_to_expr(*right, schema, planner_context)?;
                    plan_all_op(&left_expr, &right_expr, &compare_op)
                }
            },
            SQLExpr::Tuple(values) => self.parse_tuple(schema, planner_context, values),
            SQLExpr::JsonAccess { value, path } => {
                self.parse_json_access(schema, planner_context, value, &path)
            }
            _ => not_impl_err!("Unsupported ast node in sqltorel: {sql:?}"),
        }
    }

    fn parse_json_access(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        value: Box<SQLExpr>,
        path: &JsonPath,
    ) -> Result<Expr> {
        let value = self.sql_to_expr(*value, schema, planner_context)?;
        let json_path = path.to_string();
        let json_path = json_path.strip_prefix(":").unwrap_or(&json_path);
        let binary_expr = RawBinaryExpr {
            op: BinaryOperator::Custom(":".to_owned()),
            left: value,
            right: Expr::Literal(ScalarValue::Utf8(Some(json_path.to_owned())), None),
        };
        let binary_expr = match self.try_plan_binary_op(binary_expr, schema)? {
            PlannerResult::Planned(expr) => return Ok(expr),
            PlannerResult::Original(expr) => expr,
        };

        if !path.path.is_empty()
            && matches!(&binary_expr.op, BinaryOperator::Custom(op) if op == ":")
            && is_struct_like(&binary_expr.left.get_type(schema)?)
            && path
                .path
                .iter()
                .all(|element| struct_field_name_from_json_path_elem(element).is_some())
        {
            let mut planned = binary_expr.left.clone();
            let mut all_fields_planned = true;

            for element in &path.path {
                let field_name = struct_field_name_from_json_path_elem(element)
                    .expect("all path elements were checked above");
                let field_access = RawFieldAccessExpr {
                    expr: planned,
                    field_access: GetFieldAccess::NamedStructField {
                        name: ScalarValue::from(field_name),
                    },
                };
                match self.try_plan_field_access(field_access, schema)? {
                    PlannerResult::Planned(expr) => planned = expr,
                    PlannerResult::Original(field_access) => {
                        planned = field_access.expr;
                        all_fields_planned = false;
                        break;
                    }
                }
            }

            if all_fields_planned {
                return Ok(planned);
            }
        }

        let RawBinaryExpr { op, left, right } = binary_expr;
        self.build_binary_expr(&op, left, right)
    }

    fn try_plan_field_access(
        &self,
        mut field_access_expr: RawFieldAccessExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawFieldAccessExpr>> {
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_field_access(field_access_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(PlannerResult::Planned(expr));
                }
                PlannerResult::Original(expr) => field_access_expr = expr,
            }
        }
        Ok(PlannerResult::Original(field_access_expr))
    }

    /// Parses a struct(..) expression and plans it creation
    fn parse_struct(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        values: Vec<SQLExpr>,
        fields: &[StructField],
    ) -> Result<Expr> {
        if !fields.is_empty() {
            return not_impl_err!("Struct fields are not supported yet");
        }
        let is_named_struct = values
            .iter()
            .any(|value| matches!(value, SQLExpr::Named { .. }));

        let mut create_struct_args = if is_named_struct {
            self.create_named_struct_expr(values, schema, planner_context)?
        } else {
            self.create_struct_expr(values, schema, planner_context)?
        };

        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_struct_literal(create_struct_args, is_named_struct)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => create_struct_args = args,
            }
        }
        not_impl_err!("Struct not supported by ExprPlanner: {create_struct_args:?}")
    }

    fn parse_tuple(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        values: Vec<SQLExpr>,
    ) -> Result<Expr> {
        match values.first() {
            Some(SQLExpr::Identifier(_))
            | Some(SQLExpr::Value(_))
            | Some(SQLExpr::CompoundIdentifier(_)) => {
                self.parse_struct(schema, planner_context, values, &[])
            }
            None => not_impl_err!("Empty tuple not supported yet"),
            _ => {
                not_impl_err!("Only identifiers and literals are supported in tuples")
            }
        }
    }

    /// Plan `<timestamp> AT TIME ZONE '<tz>'`.
    ///
    /// The result type depends on whether the input has a timezone *after
    /// type coercion*, and type coercion runs after this planner. So this
    /// method only builds `timezone('<tz>', <timestamp>)` through
    /// [`ExprPlanner::plan_at_time_zone`], and that function decides once the
    /// type is known. See `TimezoneFunc` in `datafusion-functions` for the
    /// semantics.
    ///
    /// [`ExprPlanner::plan_at_time_zone`]: datafusion_expr::planner::ExprPlanner::plan_at_time_zone
    fn sql_at_time_zone_to_expr(
        &self,
        timestamp: SQLExpr,
        time_zone: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let tz: Arc<str> = match time_zone {
            SQLExpr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(s),
                span: _,
            }) => s.into(),
            _ => {
                return not_impl_err!("Unsupported ast node in sqltorel: {time_zone:?}");
            }
        };

        let expr =
            self.sql_expr_to_logical_expr_internal(timestamp, schema, planner_context)?;

        let mut args = vec![lit(tz.as_ref()), expr];
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_at_time_zone(args)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(original) => {
                    args = original;
                }
            }
        }

        not_impl_err!(
            "AT TIME ZONE needs an ExprPlanner that implements `plan_at_time_zone`, \
             such as the `DatetimeFunctionPlanner` of `datafusion-functions`"
        )
    }

    fn sql_position_to_expr(
        &self,
        substr_expr: SQLExpr,
        str_expr: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let substr =
            self.sql_expr_to_logical_expr(substr_expr, schema, planner_context)?;
        let fullstr = self.sql_expr_to_logical_expr(str_expr, schema, planner_context)?;
        let mut position_args = vec![fullstr, substr];
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_position(position_args)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => {
                    position_args = args;
                }
            }
        }

        not_impl_err!("Position not supported by ExprPlanner: {position_args:?}")
    }

    fn try_plan_dictionary_literal(
        &self,
        fields: Vec<DictionaryField>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut keys = Vec::with_capacity(fields.len());
        let mut values = Vec::with_capacity(fields.len());
        for field in fields {
            let key = lit(field.key.value);
            let value =
                self.sql_expr_to_logical_expr(*field.value, schema, planner_context)?;
            keys.push(key);
            values.push(value);
        }

        let mut raw_expr = RawDictionaryExpr { keys, values };

        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_dictionary_literal(raw_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(expr) => raw_expr = expr,
            }
        }
        not_impl_err!("Dictionary not supported by ExprPlanner: {raw_expr:?}")
    }

    fn try_plan_map_literal(
        &self,
        entries: Vec<MapEntry>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut exprs: Vec<_> = entries
            .into_iter()
            .flat_map(|entry| [entry.key, entry.value])
            .map(|expr| self.sql_expr_to_logical_expr(*expr, schema, planner_context))
            .collect::<Result<Vec<_>>>()?;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_make_map(exprs)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(expr) => exprs = expr,
            }
        }
        not_impl_err!("MAP not supported by ExprPlanner: {exprs:?}")
    }

    // Handles a call to struct(...) where the arguments are named. For example
    // `struct (v as foo, v2 as bar)` by creating a call to the `named_struct` function
    fn create_named_struct_expr(
        &self,
        values: Vec<SQLExpr>,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        Ok(values
            .into_iter()
            .enumerate()
            .map(|(i, value)| {
                let args = if let SQLExpr::Named { expr, name } = value {
                    [
                        name.value.lit(),
                        self.sql_expr_to_logical_expr(
                            *expr,
                            input_schema,
                            planner_context,
                        )?,
                    ]
                } else {
                    [
                        format!("c{i}").lit(),
                        self.sql_expr_to_logical_expr(
                            value,
                            input_schema,
                            planner_context,
                        )?,
                    ]
                };

                Ok(args)
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect())
    }

    // Handles a call to struct(...) where the arguments are not named. For example
    // `struct (v, v2)` by creating a call to the `struct` function
    // which will create a struct with fields named `c0`, `c1`, etc.
    fn create_struct_expr(
        &self,
        values: Vec<SQLExpr>,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        values
            .into_iter()
            .map(|value| {
                self.sql_expr_to_logical_expr(value, input_schema, planner_context)
            })
            .collect::<Result<Vec<_>>>()
    }

    fn sql_in_list_to_expr(
        &self,
        expr: SQLExpr,
        list: Vec<SQLExpr>,
        negated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let list_expr = list
            .into_iter()
            .map(|e| self.sql_expr_to_logical_expr(e, schema, planner_context))
            .collect::<Result<Vec<_>>>()?;

        Ok(Expr::InList(InList::new(
            Box::new(self.sql_expr_to_logical_expr(expr, schema, planner_context)?),
            list_expr,
            negated,
        )))
    }

    #[expect(clippy::too_many_arguments)]
    fn sql_like_to_expr(
        &self,
        negated: bool,
        expr: SQLExpr,
        pattern: SQLExpr,
        escape_char: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        case_insensitive: bool,
        any: bool,
    ) -> Result<Expr> {
        let escape_char = match escape_char.map(|e| *e) {
            Some(SQLExpr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(char),
                ..
            })) if char.len() == 1 => Some(char.chars().next().unwrap()),
            Some(expr) => {
                return plan_err!(
                    "Invalid escape character in LIKE expression. Expected a single character wrapped with single quotes, got {expr}"
                );
            }
            None => None,
        };
        if any {
            return self.sql_like_any_to_expr(
                negated,
                expr,
                pattern,
                escape_char,
                schema,
                planner_context,
                case_insensitive,
            );
        }
        let pattern = self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
        Ok(Expr::Like(Like::new(
            negated,
            Box::new(self.sql_expr_to_logical_expr(expr, schema, planner_context)?),
            Box::new(pattern),
            escape_char,
            case_insensitive,
        )))
    }

    /// Plans `expr [NOT] [I]LIKE ANY (p1, ..., pn)` as
    /// `expr [NOT] [I]LIKE p1 OR ... OR expr [NOT] [I]LIKE pn`, as Spark does.
    #[expect(clippy::too_many_arguments)]
    fn sql_like_any_to_expr(
        &self,
        negated: bool,
        expr: SQLExpr,
        pattern: SQLExpr,
        escape_char: Option<char>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        case_insensitive: bool,
    ) -> Result<Expr> {
        let patterns = match pattern {
            SQLExpr::Tuple(patterns) => patterns,
            SQLExpr::Nested(pattern) if !matches!(*pattern, SQLExpr::Array(_)) => {
                vec![*pattern]
            }
            pattern => {
                return not_impl_err!(
                    "ANY in LIKE expression is only supported with a parenthesized list of patterns, got {pattern}"
                );
            }
        };
        let expr = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        // Each pattern gets its own copy of `expr`, so a volatile `expr` could differ per pattern
        if is_volatile_with_subqueries(&expr)? {
            return not_impl_err!(
                "ANY in LIKE expression does not support a volatile left-hand side, got {expr}"
            );
        }
        let mut likes = Vec::with_capacity(patterns.len());
        for pattern in patterns {
            let pattern =
                self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
            if matches!(
                pattern.get_type(schema),
                Ok(DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(..))
            ) {
                return not_impl_err!(
                    "ANY in LIKE expression does not support an array of patterns, got {pattern}"
                );
            }
            likes.push(Expr::Like(Like::new(
                negated,
                Box::new(expr.clone()),
                Box::new(pattern),
                escape_char,
                case_insensitive,
            )));
        }
        // sqlparser rejects an empty pattern list
        disjunction(likes).ok_or_else(|| {
            internal_datafusion_err!(
                "ANY in LIKE expression requires at least one pattern"
            )
        })
    }

    fn sql_similarto_to_expr(
        &self,
        negated: bool,
        expr: SQLExpr,
        pattern: SQLExpr,
        escape_char: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let pattern = self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
        let escape_char = match escape_char.map(|e| *e) {
            Some(SQLExpr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(char),
                ..
            })) if char.len() == 1 => Some(char.chars().next().unwrap()),
            Some(expr) => {
                return plan_err!(
                    "Invalid escape character in SIMILAR TO expression. Expected a single character wrapped with single quotes, got {expr}"
                );
            }
            None => None,
        };
        Ok(Expr::SimilarTo(Like::new(
            negated,
            Box::new(self.sql_expr_to_logical_expr(expr, schema, planner_context)?),
            Box::new(pattern),
            escape_char,
            false,
        )))
    }

    fn sql_trim_to_expr(
        &self,
        expr: SQLExpr,
        trim_where: Option<TrimWhereField>,
        trim_what: Option<Box<SQLExpr>>,
        trim_characters: Option<Vec<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let args = match (trim_what, trim_characters) {
            (Some(to_trim), None) => {
                let to_trim =
                    self.sql_expr_to_logical_expr(*to_trim, schema, planner_context)?;
                Ok(vec![arg, to_trim])
            }
            (None, Some(trim_characters)) => {
                if let Some(first) = trim_characters.first() {
                    let to_trim = self.sql_expr_to_logical_expr(
                        first.clone(),
                        schema,
                        planner_context,
                    )?;
                    Ok(vec![arg, to_trim])
                } else {
                    plan_err!("TRIM CHARACTERS cannot be empty")
                }
            }
            (Some(_), Some(_)) => {
                plan_err!("Both TRIM and TRIM CHARACTERS cannot be specified")
            }
            (None, None) => Ok(vec![arg]),
        }?;

        let fun_name = match trim_where {
            Some(TrimWhereField::Leading) => "ltrim",
            Some(TrimWhereField::Trailing) => "rtrim",
            Some(TrimWhereField::Both) => "btrim",
            None => "trim",
        };
        let fun = self
            .context_provider
            .get_function_meta(fun_name)
            .ok_or_else(|| {
                internal_datafusion_err!("Unable to find expected '{fun_name}' function")
            })?;

        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(fun, args)))
    }

    fn sql_overlay_to_expr(
        &self,
        expr: SQLExpr,
        overlay_what: SQLExpr,
        overlay_from: SQLExpr,
        overlay_for: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let what_arg =
            self.sql_expr_to_logical_expr(overlay_what, schema, planner_context)?;
        let from_arg =
            self.sql_expr_to_logical_expr(overlay_from, schema, planner_context)?;
        let mut overlay_args = match overlay_for {
            Some(for_expr) => {
                let for_expr =
                    self.sql_expr_to_logical_expr(*for_expr, schema, planner_context)?;
                vec![arg, what_arg, from_arg, for_expr]
            }
            None => vec![arg, what_arg, from_arg],
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_overlay(overlay_args)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => overlay_args = args,
            }
        }
        not_impl_err!("Overlay not supported by ExprPlanner: {overlay_args:?}")
    }

    fn sql_cast_to_expr(
        &self,
        expr: SQLExpr,
        data_type: &SQLDataType,
        format: Option<CastFormat>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if let Some(format) = format {
            return not_impl_err!("CAST with format is not supported: {format}");
        }

        let dt = self.convert_data_type_to_field(data_type)?;
        let expr = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;

        // numeric constants are treated as seconds (rather as nanoseconds)
        // to align with postgres / duckdb semantics
        let expr = match dt.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, tz)
                if expr.get_type(schema)? == DataType::Int64 =>
            {
                Expr::Cast(Cast::new(
                    Box::new(expr),
                    DataType::Timestamp(TimeUnit::Second, tz.clone()),
                ))
            }
            _ => expr,
        };

        Ok(Expr::Cast(Cast::new_from_field(Box::new(expr), dt)))
    }

    /// Extracts the root expression and access chain from a compound expression.
    ///
    /// This function attempts to identify if a compound expression (like `a.b.c`) should be treated
    /// as a column reference with a qualifier (like `table.column`) or as a field access expression.
    ///
    /// # Arguments
    ///
    /// * `root` - The root SQL expression (e.g., the first part of `a.b.c`)
    /// * `access_chain` - Vector of access expressions (e.g., `.b` and `.c` parts)
    /// * `schema` - The schema to resolve column references against
    /// * `planner_context` - Context for planning expressions
    ///
    /// # Returns
    ///
    /// A tuple containing:
    /// * The resolved root expression
    /// * The remaining access chain that should be processed as field accesses
    fn extract_root_and_access_chain(
        &self,
        root: SQLExpr,
        mut access_chain: Vec<AccessExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, Vec<AccessExpr>)> {
        let SQLExpr::Identifier(root_ident) = root else {
            let root = self.sql_expr_to_logical_expr(root, schema, planner_context)?;
            return Ok((root, access_chain));
        };

        let mut compound_idents = vec![root_ident];
        let first_non_ident = access_chain
            .iter()
            .position(|access| !matches!(access, AccessExpr::Dot(SQLExpr::Identifier(_))))
            .unwrap_or(access_chain.len());
        for access in access_chain.drain(0..first_non_ident) {
            if let AccessExpr::Dot(SQLExpr::Identifier(ident)) = access {
                compound_idents.push(ident);
            } else {
                return internal_err!("Expected identifier in access chain");
            }
        }

        let root = if compound_idents.len() == 1 {
            self.sql_identifier_to_expr(
                compound_idents.pop().unwrap(),
                schema,
                planner_context,
            )?
        } else {
            self.sql_compound_identifier_to_expr(
                compound_idents,
                schema,
                planner_context,
            )?
        };
        Ok((root, access_chain))
    }

    fn sql_compound_field_access_to_expr(
        &self,
        root: SQLExpr,
        access_chain: Vec<AccessExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let (root, access_chain) = self.extract_root_and_access_chain(
            root,
            access_chain,
            schema,
            planner_context,
        )?;
        let fields = access_chain
            .into_iter()
            .map(|field| match field {
                AccessExpr::Subscript(subscript) => {
                    match subscript {
                        Subscript::Index { index } => {
                            // index can be a name, in which case it is a named field access
                            match index {
                                SQLExpr::Value(ValueWithSpan {
                                    value:
                                        Value::SingleQuotedString(s)
                                        | Value::DoubleQuotedString(s),
                                    span: _,
                                }) => Ok(Some(GetFieldAccess::NamedStructField {
                                    name: ScalarValue::from(s),
                                })),
                                SQLExpr::JsonAccess { .. } => {
                                    not_impl_err!("JsonAccess")
                                }
                                // otherwise treat like a list index
                                _ => Ok(Some(GetFieldAccess::ListIndex {
                                    key: Box::new(self.sql_expr_to_logical_expr(
                                        index,
                                        schema,
                                        planner_context,
                                    )?),
                                })),
                            }
                        }
                        Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        } => {
                            // Means access like [:2]
                            let lower_bound = if let Some(lower_bound) = lower_bound {
                                self.sql_expr_to_logical_expr(
                                    lower_bound,
                                    schema,
                                    planner_context,
                                )
                            } else {
                                not_impl_err!("Slice subscript requires a lower bound")
                            }?;

                            // means access like [2:]
                            let upper_bound = if let Some(upper_bound) = upper_bound {
                                self.sql_expr_to_logical_expr(
                                    upper_bound,
                                    schema,
                                    planner_context,
                                )
                            } else {
                                not_impl_err!("Slice subscript requires an upper bound")
                            }?;

                            // stride, default to 1
                            let stride = if let Some(stride) = stride {
                                self.sql_expr_to_logical_expr(
                                    stride,
                                    schema,
                                    planner_context,
                                )?
                            } else {
                                lit(1i64)
                            };

                            Ok(Some(GetFieldAccess::ListRange {
                                start: Box::new(lower_bound),
                                stop: Box::new(upper_bound),
                                stride: Box::new(stride),
                            }))
                        }
                    }
                }
                AccessExpr::Dot(expr) => match expr {
                    SQLExpr::Value(ValueWithSpan {
                        value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
                        span    : _
                    }) => Ok(Some(GetFieldAccess::NamedStructField {
                        name: ScalarValue::from(s),
                    })),
                    _ => {
                        not_impl_err!(
                            "Dot access not supported for non-string expr: {expr:?}"
                        )
                    }
                },
            })
            .collect::<Result<Vec<_>>>()?;

        fields
            .into_iter()
            .flatten()
            .try_fold(root, |expr, field_access| {
                let field_access_expr = RawFieldAccessExpr { expr, field_access };
                match self.try_plan_field_access(field_access_expr, schema)? {
                    PlannerResult::Planned(expr) => Ok(expr),
                    PlannerResult::Original(field_access_expr) => not_impl_err!(
                        "GetFieldAccess not supported by ExprPlanner: {field_access_expr:?}"
                    ),
                }
            })
    }
}

fn is_struct_like(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Struct(_))
        || matches!(
            data_type,
            DataType::Dictionary(_, value_type)
                if matches!(value_type.as_ref(), DataType::Struct(_))
        )
}

fn struct_field_name_from_json_path_elem(element: &JsonPathElem) -> Option<&str> {
    match element {
        JsonPathElem::Dot { key, .. } => Some(key),
        JsonPathElem::Bracket {
            key:
                SQLExpr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(key) | Value::DoubleQuotedString(key),
                    span: _,
                }),
        }
        | JsonPathElem::ColonBracket {
            key:
                SQLExpr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(key) | Value::DoubleQuotedString(key),
                    span: _,
                }),
        } => Some(key),
        JsonPathElem::Bracket { .. } | JsonPathElem::ColonBracket { .. } => None,
    }
}

/// Builds a CASE expression that handles NULL semantics for `x <op> ANY(arr)`:
///
/// ```text
/// CASE
///   WHEN <min_or_max>(arr) IS NOT NULL THEN <comparison>
///   WHEN arr IS NOT NULL THEN FALSE          -- empty or all-null array
///   ELSE NULL                                -- NULL array
/// END
/// ```
fn any_op_with_null_handling(bound: Expr, comparison: Expr, arr: Expr) -> Result<Expr> {
    when(bound.is_not_null(), comparison)
        .when(arr.is_not_null(), lit(false))
        .otherwise(lit(ScalarValue::Boolean(None)))
}

/// Plans a `<left> <op> ANY(<right>)` expression for non-subquery operands.
fn plan_any_op(
    left_expr: Expr,
    right_expr: Expr,
    compare_op: &BinaryOperator,
) -> Result<Expr> {
    match compare_op {
        BinaryOperator::Eq => Ok(array_has(right_expr, left_expr)),
        BinaryOperator::NotEq => {
            let min = array_min(right_expr.clone());
            let max = array_max(right_expr.clone());
            // NOT EQ is true when either bound differs from left
            let comparison = min
                .not_eq(left_expr.clone())
                .or(max.clone().not_eq(left_expr));
            any_op_with_null_handling(max, comparison, right_expr)
        }
        BinaryOperator::Gt => {
            let min = array_min(right_expr.clone());
            any_op_with_null_handling(min.clone(), min.lt(left_expr), right_expr)
        }
        BinaryOperator::Lt => {
            let max = array_max(right_expr.clone());
            any_op_with_null_handling(max.clone(), max.gt(left_expr), right_expr)
        }
        BinaryOperator::GtEq => {
            let min = array_min(right_expr.clone());
            any_op_with_null_handling(min.clone(), min.lt_eq(left_expr), right_expr)
        }
        BinaryOperator::LtEq => {
            let max = array_max(right_expr.clone());
            any_op_with_null_handling(max.clone(), max.gt_eq(left_expr), right_expr)
        }
        _ => plan_err!(
            "Unsupported AnyOp: '{compare_op}', only '=', '<>', '>', '<', '>=', '<=' are supported"
        ),
    }
}

/// Plans `needle <compare_op> ALL(haystack)` with proper SQL NULL semantics.
///
/// CASE/WHEN structure:
///   WHEN arr IS NULL        → NULL
///   WHEN empty              → TRUE
///   WHEN lhs IS NULL        → NULL
///   WHEN decisive_condition → FALSE
///   WHEN has_nulls          → NULL
///   ELSE                    → TRUE
fn plan_all_op(
    needle: &Expr,
    haystack: &Expr,
    compare_op: &BinaryOperator,
) -> Result<Expr> {
    let null_arr_check = haystack.clone().is_null();
    let empty_check = cardinality(haystack.clone()).eq(lit(0u64));
    let null_lhs_check = needle.clone().is_null();
    // DataFusion's array_position uses is_null() checks internally (not equality),
    // so it can locate NULL elements even though NULL = NULL is NULL in standard SQL.
    let has_nulls =
        array_position(haystack.clone(), lit(ScalarValue::Null), lit(1i64)).is_not_null();

    let decisive_condition = match compare_op {
        BinaryOperator::NotEq => array_has(haystack.clone(), needle.clone()),
        BinaryOperator::Eq => {
            let all_equal = array_min(haystack.clone())
                .eq(needle.clone())
                .and(array_max(haystack.clone()).eq(needle.clone()));
            Expr::Not(Box::new(all_equal))
        }
        BinaryOperator::Gt => {
            Expr::Not(Box::new(needle.clone().gt(array_max(haystack.clone()))))
        }
        BinaryOperator::Lt => {
            Expr::Not(Box::new(needle.clone().lt(array_min(haystack.clone()))))
        }
        BinaryOperator::GtEq => {
            Expr::Not(Box::new(needle.clone().gt_eq(array_max(haystack.clone()))))
        }
        BinaryOperator::LtEq => {
            Expr::Not(Box::new(needle.clone().lt_eq(array_min(haystack.clone()))))
        }
        _ => {
            return plan_err!(
                "Unsupported AllOp: '{compare_op}', only '=', '<>', '>', '<', '>=', '<=' are supported"
            );
        }
    };

    let null_bool = lit(ScalarValue::Boolean(None));
    when(null_arr_check, null_bool.clone())
        .when(empty_check, lit(true))
        .when(null_lhs_check, null_bool.clone())
        .when(decisive_condition, lit(false))
        .when(has_nulls, null_bool)
        .otherwise(lit(true))
}

/// Returns true if `expr` is volatile, including any volatile expression inside
/// the plan of a subquery it contains.
///
/// [`Expr::is_volatile`] treats subqueries as leaves, so it misses a subquery
/// such as `(SELECT random())`.
fn is_volatile_with_subqueries(expr: &Expr) -> Result<bool> {
    expr.exists(|e| match e {
        Expr::Exists(Exists { subquery, .. })
        | Expr::InSubquery(InSubquery { subquery, .. })
        | Expr::SetComparison(SetComparison { subquery, .. })
        | Expr::ScalarSubquery(subquery) => {
            let mut volatile = false;
            subquery.subquery.apply_with_subqueries(|plan| {
                plan.apply_expressions(|e| {
                    volatile = e.is_volatile();
                    Ok(if volatile {
                        TreeNodeRecursion::Stop
                    } else {
                        TreeNodeRecursion::Continue
                    })
                })
            })?;
            Ok(volatile)
        }
        e => Ok(e.is_volatile_node()),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{Field, Schema};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    use datafusion_common::TableReference;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{
        AggregateUDF, HigherOrderUDF, ScalarUDF, TableSource, WindowUDF,
    };

    use super::*;

    struct TestContextProvider {
        options: ConfigOptions,
        tables: HashMap<String, Arc<dyn TableSource>>,
    }

    impl TestContextProvider {
        pub fn new() -> Self {
            let mut tables = HashMap::new();
            tables.insert(
                "table1".to_string(),
                create_table_source(vec![Field::new(
                    "column1".to_string(),
                    DataType::Utf8,
                    false,
                )]),
            );

            Self {
                options: Default::default(),
                tables,
            }
        }
    }

    impl ContextProvider for TestContextProvider {
        fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
            match self.tables.get(name.table()) {
                Some(table) => Ok(Arc::clone(table)),
                _ => plan_err!("Table not found: {}", name.table()),
            }
        }

        fn get_function_meta(&self, _name: &str) -> Option<Arc<ScalarUDF>> {
            None
        }

        fn get_higher_order_meta(&self, _name: &str) -> Option<Arc<HigherOrderUDF>> {
            None
        }

        fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
            match name {
                "sum" => Some(datafusion_functions_aggregate::sum::sum_udaf()),
                _ => None,
            }
        }

        fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
            None
        }

        fn options(&self) -> &ConfigOptions {
            &self.options
        }

        fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
            None
        }

        fn udf_names(&self) -> Vec<String> {
            Vec::new()
        }

        fn higher_order_function_names(&self) -> Vec<String> {
            Vec::new()
        }

        fn udaf_names(&self) -> Vec<String> {
            vec!["sum".to_string()]
        }

        fn udwf_names(&self) -> Vec<String> {
            Vec::new()
        }
    }

    fn create_table_source(fields: Vec<Field>) -> Arc<dyn TableSource> {
        Arc::new(LogicalTableSource::new(Arc::new(
            Schema::new_with_metadata(fields, HashMap::new()),
        )))
    }

    macro_rules! test_stack_overflow {
        ($name:ident, $num_expr:expr) => {
            #[test]
            fn $name() {
                let schema = DFSchema::empty();
                let mut planner_context = PlannerContext::default();

                let expr_str = (0..$num_expr)
                    .map(|i| format!("column1 = 'value{:?}'", i))
                    .collect::<Vec<String>>()
                    .join(" OR ");

                let dialect = GenericDialect {};
                let mut parser = Parser::new(&dialect)
                    .try_with_sql(expr_str.as_str())
                    .unwrap();
                let sql_expr = parser.parse_expr().unwrap();

                let context_provider = TestContextProvider::new();
                let sql_to_rel = SqlToRel::new(&context_provider);

                // Should not stack overflow
                sql_to_rel
                    .sql_expr_to_logical_expr(sql_expr, &schema, &mut planner_context)
                    .unwrap();
            }
        };
    }

    test_stack_overflow!(test_stack_overflow_64, 64);
    test_stack_overflow!(test_stack_overflow_128, 128);
    test_stack_overflow!(test_stack_overflow_256, 256);
    test_stack_overflow!(test_stack_overflow_512, 512);
    test_stack_overflow!(test_stack_overflow_1024, 1024);
    test_stack_overflow!(test_stack_overflow_2048, 2048);
    test_stack_overflow!(test_stack_overflow_4096, 4096);
    test_stack_overflow!(test_stack_overflow_8192, 8192);
    #[test]
    fn test_sql_to_expr_with_alias() {
        let schema = DFSchema::empty();
        let mut planner_context = PlannerContext::default();

        let expr_str = "SUM(int_col) as sum_int_col";

        let dialect = GenericDialect {};
        let mut parser = Parser::new(&dialect).try_with_sql(expr_str).unwrap();
        // from sqlparser
        let sql_expr = parser.parse_expr_with_alias().unwrap();

        let context_provider = TestContextProvider::new();
        let sql_to_rel = SqlToRel::new(&context_provider);

        let expr = sql_to_rel
            .sql_expr_to_logical_expr_with_alias(sql_expr, &schema, &mut planner_context)
            .unwrap();

        assert!(matches!(expr, Expr::Alias(_)));
    }

    #[test]
    fn test_parse_numbers_with_underscores() {
        use datafusion_common::ScalarValue::*;

        let context_provider = TestContextProvider::new();
        let sql_to_rel = SqlToRel::new(&context_provider);

        // (input, positive result, negative result)
        let test_cases = [
            ("1_000", Int64(Some(1000)), Int64(Some(-1000))),
            ("100_000", Int64(Some(100000)), Int64(Some(-100000))),
            ("1_2_3_4", Int64(Some(1234)), Int64(Some(-1234))),
            ("0_0", Int64(Some(0)), Int64(Some(-0))),
            ("1_23.4_56", Float64(Some(123.456)), Float64(Some(-123.456))),
        ];

        for (literal, out_positive, out_negative) in test_cases {
            assert_eq!(
                sql_to_rel.parse_sql_number(literal, false).unwrap(),
                Expr::Literal(out_positive, None)
            );
            assert_eq!(
                sql_to_rel.parse_sql_number(literal, true).unwrap(),
                Expr::Literal(out_negative, None)
            );
        }
    }
}
