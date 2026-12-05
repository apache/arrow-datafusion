// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Utility functions leveraged by the query optimizer rules

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::analyzer::type_coercion::TypeCoercionRewriter;
use arrow::array::{Array, RecordBatch, new_null_array};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::TableReference;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion_expr::expr_rewriter::replace_col;
use datafusion_expr::physical_planning_context::{
    PhysicalPlanningContext, ScalarSubqueryResults, SubqueryIndex,
};
use datafusion_expr::{
    ColumnarValue, DistinctHandling, Expr, GroupingSet, WriteOp,
    logical_plan::LogicalPlan,
};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr, create_physical_expr};
use log::{debug, trace};
use std::sync::Arc;

/// Re-export of `NamesPreserver` for backwards compatibility,
/// as it was initially placed here and then moved elsewhere.
pub use datafusion_expr::expr_rewriter::NamePreserver;

/// Bind the argument fields before a value-preserving rewrite changes the
/// expressions used to compute them. Physical planning supplies the same fields
/// that execution would observe.
pub(crate) fn bind_scalar_function_fields(
    expr: Expr,
    schema: &DFSchema,
    execution_props: Option<&ExecutionProps>,
) -> Result<Expr> {
    match &expr {
        Expr::ScalarFunction(function) if function.func.argument_fields().is_none() => {}
        Expr::HigherOrderFunction(_) => {}
        _ => return Ok(expr),
    }
    let mut indexes = datafusion_common::HashMap::new();
    let mut unbound_functions = 0;
    expr.apply(|node| {
        if let Expr::ScalarSubquery(subquery) = node {
            let index = SubqueryIndex::new(indexes.len());
            indexes.entry(subquery.clone()).or_insert(index);
        } else if let Expr::ScalarFunction(function) = node
            && function.func.argument_fields().is_none()
        {
            unbound_functions += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let results = ScalarSubqueryResults::new(indexes.len());
    let planning_ctx = PhysicalPlanningContext::new(indexes, results);
    let default_props;
    let execution_props = match execution_props {
        Some(props) => props,
        None => {
            default_props = ExecutionProps::new();
            &default_props
        }
    };
    // With at most one nested call, there is no repeated scalar inference to save.
    bind_scalar_function_fields_in_scope(
        expr,
        schema,
        execution_props,
        &planning_ctx,
        unbound_functions > 2,
    )
}

fn bind_scalar_function_fields_in_scope(
    expr: Expr,
    schema: &DFSchema,
    execution_props: &ExecutionProps,
    planning_ctx: &PhysicalPlanningContext,
    capture_nested: bool,
) -> Result<Expr> {
    if let Expr::HigherOrderFunction(mut function) = expr {
        let mut parameters = function.lambda_parameters(schema)?.into_iter();
        let num_lambdas = function
            .args
            .iter()
            .filter(|arg| matches!(arg, Expr::Lambda(_)))
            .count();
        if num_lambdas > parameters.len() {
            return datafusion_common::plan_err!(
                "{} lambda_parameters returned only {} values for {num_lambdas} lambdas",
                function.func.name(),
                parameters.len()
            );
        }
        function.args = function
            .args
            .into_iter()
            .map(|arg| {
                let (schema, context) = if let Expr::Lambda(lambda) = &arg {
                    planning_ctx.with_lambda_scope(
                        schema,
                        &lambda.params,
                        parameters.next().unwrap(),
                    )?
                } else {
                    (schema.clone(), planning_ctx.clone())
                };
                arg.transform_down(|expr| {
                    let recursion = if matches!(expr, Expr::HigherOrderFunction(_)) {
                        TreeNodeRecursion::Jump
                    } else {
                        TreeNodeRecursion::Continue
                    };
                    Ok(Transformed::new(
                        bind_scalar_function_fields_in_scope(
                            expr,
                            &schema,
                            execution_props,
                            &context,
                            capture_nested,
                        )?,
                        false,
                        recursion,
                    ))
                })
                .data()
            })
            .collect::<Result<_>>()?;
        return Ok(Expr::HigherOrderFunction(function));
    }
    let Expr::ScalarFunction(mut function) = expr else {
        return Ok(expr);
    };
    if function.func.argument_fields().is_some() {
        return Ok(Expr::ScalarFunction(function));
    }
    if !capture_nested {
        let fields = function
            .args
            .iter()
            .map(|arg| {
                create_physical_expr(arg, schema, execution_props, planning_ctx)?
                    .return_field(schema.as_arrow())
            })
            .collect::<Result<Vec<_>>>()?;
        function.func = Arc::new(
            Arc::unwrap_or_clone(function.func).with_argument_fields(Some(fields.into())),
        );
        return Ok(Expr::ScalarFunction(function));
    }

    // Functions and aliases retain their child positions during lowering. Other
    // subtrees need distinct call identities to survive shape changes and avoid
    // equating identical expressions from different lambda scopes.
    let mut has_nested_functions = false;
    function.args = function
        .args
        .into_iter()
        .map(|arg| {
            arg.transform_down(|expr| {
                match &expr {
                    Expr::ScalarFunction(function) => {
                        has_nested_functions |= function.func.argument_fields().is_none();
                    }
                    Expr::Alias(_) => {}
                    _ => {
                        let expr = expr
                            .transform_down(|mut expr| {
                                if let Expr::ScalarFunction(function) = &mut expr
                                    && function.func.argument_fields().is_none()
                                {
                                    has_nested_functions = true;
                                    function.func =
                                        Arc::new(function.func.as_ref().clone());
                                }
                                Ok(Transformed::no(expr))
                            })?
                            .data;
                        return Ok(Transformed::new(
                            expr,
                            false,
                            TreeNodeRecursion::Jump,
                        ));
                    }
                }
                Ok(Transformed::no(expr))
            })
            .data()
        })
        .collect::<Result<_>>()?;
    let mut fields = Vec::with_capacity(function.args.len());
    function.args = function
        .args
        .into_iter()
        .map(|arg| {
            let physical =
                create_physical_expr(&arg, schema, execution_props, planning_ctx)?;
            fields.push(physical.return_field(schema.as_arrow())?);
            if has_nested_functions {
                bind_planned_function_fields(arg, &physical)
            } else {
                Ok(arg)
            }
        })
        .collect::<Result<_>>()?;
    function.func = Arc::new(
        Arc::unwrap_or_clone(function.func).with_argument_fields(Some(fields.into())),
    );
    Ok(Expr::ScalarFunction(function))
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn bind_planned_function_fields(
    expr: Expr,
    physical: &Arc<dyn PhysicalExpr>,
) -> Result<Expr> {
    match expr {
        Expr::ScalarFunction(mut function) => {
            let planned = physical.downcast_ref::<ScalarFunctionExpr>().unwrap();
            if function.func.argument_fields().is_none() {
                function.func = Arc::new(
                    Arc::unwrap_or_clone(function.func)
                        .with_argument_fields(Some(planned.arg_fields().unwrap().into())),
                );
            }
            function.args = function
                .args
                .into_iter()
                .zip(planned.args())
                .map(|(arg, physical)| bind_planned_function_fields(arg, physical))
                .collect::<Result<_>>()?;
            return Ok(Expr::ScalarFunction(function));
        }
        Expr::Alias(mut alias) => {
            alias.expr = Box::new(bind_planned_function_fields(*alias.expr, physical)?);
            return Ok(Expr::Alias(alias));
        }
        _ => {}
    }
    if !expr.exists(|node| {
        Ok(matches!(node, Expr::ScalarFunction(function) if function.func.argument_fields().is_none()))
    })? {
        return Ok(expr);
    }

    // Only function arguments and aliases have matching logical/physical child
    // positions. Other nodes can change shape or introduce lambda scopes.
    let mut captured = datafusion_common::HashMap::new();
    let mut visited = datafusion_common::HashSet::new();
    physical.apply(|node| {
        if !visited.insert(Arc::as_ptr(node).cast::<()>() as usize) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Some(function) = node.downcast_ref::<ScalarFunctionExpr>()
            && let Some(fields) = function.arg_fields()
        {
            captured.insert(std::ptr::from_ref(function.fun()) as usize, fields.into());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    expr.transform_down(|expr| {
        let Expr::ScalarFunction(mut function) = expr else {
            return Ok(Transformed::no(expr));
        };
        if function.func.argument_fields().is_none()
            && let Some(fields) = captured.remove(&(Arc::as_ptr(&function.func) as usize))
        {
            function.func = Arc::new(
                Arc::unwrap_or_clone(function.func).with_argument_fields(Some(fields)),
            );
        }
        Ok(Transformed::no(Expr::ScalarFunction(function)))
    })
    .data()
}

/// Whether an expression is free of volatile functions and subqueries.
/// Subqueries are conservative barriers because their plans may contain
/// volatile expressions that [`Expr::is_volatile`] does not visit.
pub(crate) fn is_repeatable(expr: &Expr) -> bool {
    !expr
        .exists(|expr| {
            Ok(expr.is_volatile_node()
                || matches!(
                    expr,
                    Expr::Exists(_)
                        | Expr::InSubquery(_)
                        | Expr::SetComparison(_)
                        | Expr::ScalarSubquery(_)
                ))
        })
        .expect("expression traversal is infallible")
}

/// A global aggregate or an empty grouping set produces a grand total even on empty input.
pub(crate) fn aggregate_emits_on_empty_input(group_expr: &[Expr]) -> bool {
    match group_expr.first() {
        None | Some(Expr::GroupingSet(GroupingSet::Rollup(_) | GroupingSet::Cube(_))) => {
            true
        }
        Some(Expr::GroupingSet(GroupingSet::GroupingSets(groups))) => {
            groups.iter().any(Vec::is_empty)
        }
        _ => false,
    }
}

/// Whether an aggregate can safely ignore repeated input rows. This holds when
/// the function declares [`DistinctHandling::Insensitive`], or when it is
/// called with `DISTINCT` and declares [`DistinctHandling::Sensitive`], so that
/// its accumulator removes the repeated rows itself. Arguments, FILTER, and
/// ORDER BY must also be repeatable: MIN(random()) still observes repetitions.
pub(crate) fn is_duplicate_insensitive_aggregate(mut expr: &Expr) -> bool {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    let Expr::AggregateFunction(aggregate) = expr else {
        return false;
    };
    let ignores_duplicates = match aggregate.func.distinct_handling() {
        DistinctHandling::Insensitive => true,
        DistinctHandling::Sensitive => aggregate.params.distinct,
        // The accumulator does not implement `DISTINCT` and may silently
        // compute the non-distinct answer, so the flag proves nothing.
        // Variants added in the future are treated the same way.
        _ => false,
    };
    ignores_duplicates && is_repeatable(expr)
}

/// Return the expression schema for a MERGE DML node.
pub(crate) fn merge_into_schema(plan: &LogicalPlan) -> Result<Option<DFSchema>> {
    let LogicalPlan::Dml(dml) = plan else {
        return Ok(None);
    };
    let WriteOp::MergeInto(_) = &dml.op else {
        return Ok(None);
    };
    dml.merge_schema().map(Some)
}

/// Invokes `f` with the index, within `schema`, of every column referenced by
/// `expr` — including columns reached through a correlated subquery's outer
/// references. Columns absent from `schema` are skipped.
///
/// A subquery's own plan is intentionally not traversed: its internal columns
/// index into its own schema, not `schema`; only the outer (correlated) columns
/// it references from `schema` are relevant. The comparison expression of an
/// `IN`/set-comparison subquery is reached by the normal expression walk.
///
/// This is the shared primitive behind the top-down "which of a node's output
/// columns does an ancestor still need" analyses, namely
/// [`OptimizeProjections`](crate::optimize_projections::OptimizeProjections)
/// and [`EliminateJoin`](crate::eliminate_join::EliminateJoin). The two keep
/// their own required-index containers (an ordered set vs. a hash set), so this
/// reports indices through a callback rather than populating a shared type.
pub(crate) fn for_each_referenced_index(
    expr: &Expr,
    schema: &DFSchema,
    mut f: impl FnMut(usize),
) -> Result<()> {
    visit_referenced_indices(expr, schema, &mut f)
}

fn visit_referenced_indices(
    expr: &Expr,
    schema: &DFSchema,
    f: &mut dyn FnMut(usize),
) -> Result<()> {
    expr.apply(|expr| {
        match expr {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                if let Some(idx) = schema.maybe_index_of_column(column) {
                    f(idx);
                }
            }
            Expr::Exists(Exists { subquery, .. })
            | Expr::InSubquery(InSubquery { subquery, .. })
            | Expr::SetComparison(SetComparison { subquery, .. })
            | Expr::ScalarSubquery(subquery) => {
                for outer in &subquery.outer_ref_columns {
                    visit_referenced_indices(outer, schema, f)?;
                }
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// Returns true if `expr` contains all columns in `schema_cols`
pub(crate) fn has_all_column_refs(
    expr: &Expr,
    schema_cols: &HashSet<ColumnReference>,
) -> bool {
    let column_refs = expr.column_refs();
    // note can't use HashSet::intersect because of different types (owned vs References)
    column_refs
        .iter()
        .filter(|c| {
            schema_cols.contains(&ColumnReference::new(c.relation.as_ref(), c.name()))
        })
        .count()
        == column_refs.len()
}

pub(crate) fn replace_qualified_name(
    expr: Expr,
    cols: &BTreeSet<Column>,
    subquery_alias: &str,
) -> Result<Expr> {
    let alias_cols: Vec<Column> = cols
        .iter()
        .map(|col| Column::new(Some(subquery_alias), &col.name))
        .collect();
    let replace_map: HashMap<&Column, &Column> =
        cols.iter().zip(alias_cols.iter()).collect();

    replace_col(expr, &replace_map)
}

/// Column reference to avoid copying string around
#[derive(PartialEq, Eq, Hash, Debug)]
pub(crate) struct ColumnReference<'a> {
    pub relation: Option<&'a TableReference>,
    pub name: &'a str,
}

impl<'a> ColumnReference<'a> {
    pub fn new(relation: Option<&'a TableReference>, name: &'a str) -> Self {
        Self { relation, name }
    }

    pub fn new_unqualified(name: &'a str) -> Self {
        Self {
            relation: None,
            name,
        }
    }
}

/// Returns references to all columns in the schema
pub(crate) fn schema_columns(schema: &DFSchema) -> HashSet<ColumnReference<'_>> {
    schema
        .iter()
        .flat_map(|(qualifier, field)| {
            [
                ColumnReference::new(qualifier, field.name()),
                // we need to push down filter using unqualified column as well
                ColumnReference::new_unqualified(field.name()),
            ]
        })
        .collect::<HashSet<_>>()
}

/// Log the plan in debug/tracing mode after some part of the optimizer runs
pub fn log_plan(description: &str, plan: &LogicalPlan) {
    debug!("{description}:\n{}\n", plan.display_indent());
    trace!("{description}::\n{}\n", plan.display_indent_schema());
}

/// Determine whether a predicate can restrict NULLs. e.g.
/// `c0 > 8` return true;
/// `c0 IS NULL` return false.
pub fn is_restrict_null_predicate<'a>(
    predicate: Expr,
    join_cols_of_predicate: impl IntoIterator<Item = &'a Column>,
) -> Result<bool> {
    if matches!(predicate, Expr::Column(_)) {
        return Ok(true);
    }

    // If result is single `true`, return false;
    // If result is single `NULL` or `false`, return true;
    Ok(
        match evaluate_expr_with_null_column(predicate, join_cols_of_predicate)? {
            ColumnarValue::Array(array) => {
                if array.len() == 1 {
                    let boolean_array = as_boolean_array(&array)?;
                    boolean_array.is_null(0) || !boolean_array.value(0)
                } else {
                    false
                }
            }
            ColumnarValue::Scalar(scalar) => matches!(
                scalar,
                ScalarValue::Boolean(None) | ScalarValue::Boolean(Some(false))
            ),
        },
    )
}

/// Determines if an expression will always evaluate to null.
/// `c0 + 8` return true
/// `c0 IS NULL` return false
/// `CASE WHEN c0 > 1 then 0 else 1` return false
pub fn evaluates_to_null<'a>(
    predicate: Expr,
    null_columns: impl IntoIterator<Item = &'a Column>,
) -> Result<bool> {
    if matches!(predicate, Expr::Column(_)) {
        return Ok(true);
    }

    Ok(
        match evaluate_expr_with_null_column(predicate, null_columns)? {
            ColumnarValue::Array(_) => false,
            ColumnarValue::Scalar(scalar) => scalar.is_null(),
        },
    )
}

fn evaluate_expr_with_null_column<'a>(
    predicate: Expr,
    null_columns: impl IntoIterator<Item = &'a Column>,
) -> Result<ColumnarValue> {
    static DUMMY_COL_NAME: &str = "?";
    let schema = Arc::new(Schema::new(vec![Field::new(
        DUMMY_COL_NAME,
        DataType::Null,
        true,
    )]));
    let input_schema = DFSchema::try_from(Arc::clone(&schema))?;
    let column = new_null_array(&DataType::Null, 1);
    let input_batch = RecordBatch::try_new(schema, vec![column])?;
    let execution_props = ExecutionProps::default();
    let null_column = Column::from_name(DUMMY_COL_NAME);

    let join_cols_to_replace = null_columns
        .into_iter()
        .map(|column| (column, &null_column))
        .collect::<HashMap<_, _>>();

    let replaced_predicate = replace_col(predicate, &join_cols_to_replace)?;
    let coerced_predicate = coerce(replaced_predicate, &input_schema)?;
    create_physical_expr(
        &coerced_predicate,
        &input_schema,
        &execution_props,
        &PhysicalPlanningContext::default(),
    )?
    .evaluate(&input_batch)
}

/// No session timezone is threaded in here on purpose. This runs over a plan the
/// `TypeCoercion` analyzer has already coerced, so every binary operand pair
/// already shares a type; the only type this helper introduces is the `Null` of
/// the dummy column in `evaluate_expr_with_null_column`, and `Null` against a
/// timestamp is short-circuited by `null_coercion` before the aware/naive rule.
fn coerce(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    let mut expr_rewrite = TypeCoercionRewriter::new(schema);
    expr.rewrite(&mut expr_rewrite).data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::test_table_scan_with_name;
    use datafusion_common::Spans;
    use datafusion_expr::expr::SetQuantifier;
    use datafusion_expr::logical_plan::builder::LogicalPlanBuilder;
    use datafusion_expr::{
        Operator, Subquery, binary_expr, case, col, in_list, is_null, lit,
    };

    #[test]
    fn set_comparison_is_not_repeatable() {
        let subquery = LogicalPlanBuilder::from(test_table_scan_with_name("t2").unwrap())
            .project(vec![col("b")])
            .unwrap()
            .build()
            .unwrap();
        let expr = Expr::SetComparison(SetComparison::new(
            Box::new(col("a")),
            Subquery {
                subquery: Arc::new(subquery),
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            Operator::Gt,
            SetQuantifier::Any,
        ));

        assert!(!is_repeatable(&expr));
    }

    #[test]
    fn expr_is_restrict_null_predicate() -> Result<()> {
        let test_cases = vec![
            // a
            (col("a"), true),
            // a IS NULL
            (is_null(col("a")), false),
            // a IS NOT NULL
            (Expr::IsNotNull(Box::new(col("a"))), true),
            // a = NULL
            (
                binary_expr(
                    col("a"),
                    Operator::Eq,
                    Expr::Literal(ScalarValue::Null, None),
                ),
                true,
            ),
            // a > 8
            (binary_expr(col("a"), Operator::Gt, lit(8i64)), true),
            // a <= 8
            (binary_expr(col("a"), Operator::LtEq, lit(8i32)), true),
            // CASE a WHEN 1 THEN true WHEN 0 THEN false ELSE NULL END
            (
                case(col("a"))
                    .when(lit(1i64), lit(true))
                    .when(lit(0i64), lit(false))
                    .otherwise(lit(ScalarValue::Null))?,
                true,
            ),
            // CASE a WHEN 1 THEN true ELSE false END
            (
                case(col("a"))
                    .when(lit(1i64), lit(true))
                    .otherwise(lit(false))?,
                true,
            ),
            // CASE a WHEN 0 THEN false ELSE true END
            (
                case(col("a"))
                    .when(lit(0i64), lit(false))
                    .otherwise(lit(true))?,
                false,
            ),
            // (CASE a WHEN 0 THEN false ELSE true END) OR false
            (
                binary_expr(
                    case(col("a"))
                        .when(lit(0i64), lit(false))
                        .otherwise(lit(true))?,
                    Operator::Or,
                    lit(false),
                ),
                false,
            ),
            // (CASE a WHEN 0 THEN true ELSE false END) OR false
            (
                binary_expr(
                    case(col("a"))
                        .when(lit(0i64), lit(true))
                        .otherwise(lit(false))?,
                    Operator::Or,
                    lit(false),
                ),
                true,
            ),
            // a IN (1, 2, 3)
            (
                in_list(col("a"), vec![lit(1i64), lit(2i64), lit(3i64)], false),
                true,
            ),
            // a NOT IN (1, 2, 3)
            (
                in_list(col("a"), vec![lit(1i64), lit(2i64), lit(3i64)], true),
                true,
            ),
            // a IN (NULL)
            (
                in_list(
                    col("a"),
                    vec![Expr::Literal(ScalarValue::Null, None)],
                    false,
                ),
                true,
            ),
            // a NOT IN (NULL)
            (
                in_list(col("a"), vec![Expr::Literal(ScalarValue::Null, None)], true),
                true,
            ),
        ];

        let column_a = Column::from_name("a");
        for (predicate, expected) in test_cases {
            let join_cols_of_predicate = std::iter::once(&column_a);
            let actual =
                is_restrict_null_predicate(predicate.clone(), join_cols_of_predicate)?;
            assert_eq!(actual, expected, "{predicate}");
        }

        Ok(())
    }
}
