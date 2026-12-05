// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::literal::{
    has_struct_literal_value, name_struct_literals_like_first_struct_expr,
};
use crate::logical_plan::consumer::SubstraitConsumerContext;
use crate::logical_plan::consumer::{SubstraitConsumer, from_substrait_func_args};
use datafusion::common::Result;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{
    DFSchema, DataFusionError, ScalarValue, not_impl_err, plan_err, substrait_err,
};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{
    Between, BinaryExpr, Expr, ExprSchemable, Like, Operator, expr,
};
use std::vec::Drain;
use substrait::proto::expression::ScalarFunction;

pub async fn from_scalar_function(
    consumer: &impl SubstraitConsumer,
    f: &ScalarFunction,
    input_schema: &DFSchema,
    context: &SubstraitConsumerContext,
) -> Result<Expr> {
    let Some(fn_signature) = consumer
        .get_extensions()
        .functions
        .get(&f.function_reference)
    else {
        return plan_err!(
            "Scalar function not found: function reference = {:?}",
            f.function_reference
        );
    };

    let fn_name = substrait_fun_name(fn_signature);
    let mut args =
        from_substrait_func_args(consumer, &f.arguments, input_schema, context).await?;

    let higher_order_func = consumer
        .get_function_registry()
        .higher_order_function(fn_name)
        .or_else(|e| {
            if let Some(alt_name) = substrait_to_df_name(fn_name) {
                consumer
                    .get_function_registry()
                    .higher_order_function(alt_name)
                    .or(Err(e))
            } else {
                Err(e)
            }
        });

    let udf_func = consumer.get_function_registry().udf(fn_name).or_else(|e| {
        if let Some(alt_name) = substrait_to_df_name(fn_name) {
            consumer.get_function_registry().udf(alt_name).or(Err(e))
        } else {
            Err(e)
        }
    });

    // try to first match the requested function into registered higher-order functions, then udfs, built-in ops
    // and finally built-in expressions
    if let Ok(func) = higher_order_func {
        let expr = Expr::HigherOrderFunction(expr::HigherOrderFunction::new(
            func.to_owned(),
            args,
        ));
        // Substrait types carry no struct field names, so a lambda parameter over a list
        // of structs is declared as `{c0, c1, ...}`, and a field access in the body such
        // as `get_field(x, 'b')` would not find `b`. Give the parameters the fields the
        // function derives from its arguments instead, which keep the list's field names.
        //
        // A function that uses a parameter of an outer lambda can't be resolved on its
        // own, as only the outer function knows that parameter's type. In
        // `array_transform(s, x -> array_transform([1, 2], i -> get_field(x, 'a') + i))`
        // the inner call uses `x`, so it is resolved when the outer call is.
        if uses_outer_lambda_parameters(&expr, &mut Vec::new())? {
            Ok(expr)
        } else {
            Ok(expr.resolve_lambda_variables(input_schema)?.data)
        }
    } else if let Ok(func) = udf_func {
        let call = expr::ScalarFunction::new_udf(func.to_owned(), args);
        Ok(name_struct_literal_args_if_needed(call, input_schema))
    } else if let Some(op) = name_to_op(fn_name) {
        if args.len() < 2 {
            return not_impl_err!(
                "Expect at least two arguments for binary operator {op:?}, the provided number of operators is {:?}",
                f.arguments.len()
            );
        }
        // an operator always combines its operands, so they need the same field names
        name_struct_literals_like_first_struct_expr(&mut args, input_schema);
        // only associative operators can use a balanced tree of BinaryExprs
        if is_associative(op) {
            arg_list_to_binary_op_tree(op, args)
        } else {
            left_fold_binary_op(op, args)
        }
    } else if let Some(builder) = BuiltinExprBuilder::try_from_name(fn_name) {
        // these combine their arguments too, as in `s BETWEEN low AND high`
        name_struct_literals_like_first_struct_expr(&mut args, input_schema);
        builder.build(consumer, f, args)
    } else {
        not_impl_err!("Unsupported function name: {fn_name:?}")
    }
}

/// Renames the struct literals among the arguments of `call` after a same-shaped
/// argument, only if `call` doesn't type-check without it.
///
/// `coalesce(s, [])` needs one type for `s: List<Struct{a, b}>` and the literal's
/// `List<Struct{c0, c1}>`, so the literal takes `s`'s names. `named_struct('left', s,
/// 'right', {c0: 42})` type-checks as is, and renaming would break a later
/// `get_field(..., 'c0')`, so the literal is left alone. Function signatures can't tell
/// these apart, hence the check; operators always combine their operands and always
/// rename.
fn name_struct_literal_args_if_needed(
    mut call: expr::ScalarFunction,
    input_schema: &DFSchema,
) -> Expr {
    if !call
        .args
        .iter()
        .any(|arg| has_struct_literal_value(arg, input_schema))
    {
        return Expr::ScalarFunction(call);
    }
    // works as is (`get_type` runs the function's own type coercion): keep the names
    let original = Expr::ScalarFunction(call.clone());
    if original.get_type(input_schema).is_ok() {
        return original;
    }
    // doesn't type-check: retry with the literals renamed
    name_struct_literals_like_first_struct_expr(&mut call.args, input_schema);
    let renamed = Expr::ScalarFunction(call);
    // if renaming doesn't help either, keep the original so the error stays the same
    if renamed.get_type(input_schema).is_ok() {
        renamed
    } else {
        original
    }
}

/// Checks whether `expr` uses a lambda parameter that comes from outside of it.
///
/// In `array_transform(s, x -> array_transform([1, 2], i -> get_field(x, 'a') + i))`,
/// the inner `array_transform([1, 2], i -> get_field(x, 'a') + i)` uses its own
/// parameter `i`, but also `x`, which belongs to the outer lambda, so this returns true
/// for it. For the whole expression it returns false: `x` and `i` both belong to
/// lambdas inside it.
///
/// `own_params` collects the parameters of the lambdas we are inside of while walking
/// `expr`.
fn uses_outer_lambda_parameters(
    expr: &Expr,
    own_params: &mut Vec<String>,
) -> Result<bool> {
    match expr {
        // a parameter that wasn't collected on the way down comes from outside `expr`
        Expr::LambdaVariable(var) => Ok(!own_params.contains(&var.name)),
        Expr::Lambda(lambda) => {
            // a lambda's parameters can be used in its body, and only there
            let before = own_params.len();
            own_params.extend(lambda.params.iter().cloned());
            let uses = uses_outer_lambda_parameters(&lambda.body, own_params);
            own_params.truncate(before);
            uses
        }
        // anything else: check its children, stopping at the first one that uses one
        _ => {
            let mut uses = false;
            expr.apply_children(|child| {
                uses = uses_outer_lambda_parameters(child, own_params)?;
                Ok(if uses {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            Ok(uses)
        }
    }
}

pub fn substrait_fun_name(name: &str) -> &str {
    (match name.rsplit_once(':') {
        // Since 0.32.0, Substrait requires the function names to be in a compound format
        // https://substrait.io/extensions/#function-signature-compound-names
        // for example, `add:i8_i8`.
        // On the consumer side, we don't really care about the signature though, just the name.
        Some((name, _)) => name,
        None => name,
    }) as _
}

pub fn name_to_op(name: &str) -> Option<Operator> {
    match name {
        "equal" => Some(Operator::Eq),
        "not_equal" => Some(Operator::NotEq),
        "lt" => Some(Operator::Lt),
        "lte" => Some(Operator::LtEq),
        "gt" => Some(Operator::Gt),
        "gte" => Some(Operator::GtEq),
        "add" => Some(Operator::Plus),
        "subtract" => Some(Operator::Minus),
        "multiply" => Some(Operator::Multiply),
        "divide" => Some(Operator::Divide),
        "mod" => Some(Operator::Modulo),
        "modulus" => Some(Operator::Modulo),
        "and" => Some(Operator::And),
        "or" => Some(Operator::Or),
        "is_distinct_from" => Some(Operator::IsDistinctFrom),
        "is_not_distinct_from" => Some(Operator::IsNotDistinctFrom),
        "regex_match" => Some(Operator::RegexMatch),
        "regex_imatch" => Some(Operator::RegexIMatch),
        "regex_not_match" => Some(Operator::RegexNotMatch),
        "regex_not_imatch" => Some(Operator::RegexNotIMatch),
        "bitwise_and" => Some(Operator::BitwiseAnd),
        "bitwise_or" => Some(Operator::BitwiseOr),
        "str_concat" => Some(Operator::StringConcat),
        "at_arrow" => Some(Operator::AtArrow),
        "arrow_at" => Some(Operator::ArrowAt),
        "overlap" => Some(Operator::Overlap),
        "bitwise_xor" => Some(Operator::BitwiseXor),
        // `shift_left` / `shift_right` are the names used by Substrait's
        // functions_arithmetic.yaml. The `bitwise_*` names are what DataFusion's
        // producer writes and are kept for compatibility with existing plans.
        "shift_right" | "bitwise_shift_right" => Some(Operator::BitwiseShiftRight),
        "shift_left" | "bitwise_shift_left" => Some(Operator::BitwiseShiftLeft),
        _ => None,
    }
}

pub fn substrait_to_df_name(name: &str) -> Option<&str> {
    match name {
        "is_nan" => Some("isnan"),
        _ => None,
    }
}

/// The most arguments [`left_fold_binary_op`] accepts.
/// Used to prevent overflows.
const MAX_LEFT_FOLD_ARGS: usize = 500;

fn is_associative(op: Operator) -> bool {
    matches!(
        op,
        Operator::And
            | Operator::Or
            | Operator::BitwiseAnd
            | Operator::BitwiseOr
            | Operator::BitwiseXor
            | Operator::StringConcat
    )
}

/// Build a left-deep tree of binary operations, evaluated left to right as in SQL.
///
/// For example, `subtract` `(a, b, c, d)` will be converted to: `((a - b) - c) - d`.
///
/// `args` must not be empty.
fn left_fold_binary_op(op: Operator, args: Vec<Expr>) -> Result<Expr> {
    if args.len() > MAX_LEFT_FOLD_ARGS {
        return substrait_err!(
            "Binary operator {op:?} has {} arguments, more than the {MAX_LEFT_FOLD_ARGS} supported",
            args.len()
        );
    }
    let mut args = args.into_iter();
    let Some(first) = args.next() else {
        return substrait_err!("Cannot build binary operation tree with 0 arguments");
    };
    Ok(args.fold(first, |left, right| {
        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
    }))
}

/// Build a balanced tree of binary operations from a binary operator and a list of arguments.
///
/// For example, `OR` `(a, b, c, d, e)` will be converted to: `OR(OR(a, OR(b, c)), OR(d, e))`.
///
/// `args` must not be empty.
fn arg_list_to_binary_op_tree(op: Operator, mut args: Vec<Expr>) -> Result<Expr> {
    let n_args = args.len();
    let mut drained_args = args.drain(..);
    arg_list_to_binary_op_tree_inner(op, &mut drained_args, n_args)
}

/// Helper function for [`arg_list_to_binary_op_tree`] implementation
///
/// `take_len` represents the number of elements to take from `args` before returning.
/// We use `take_len` to avoid recursively building a `Take<Take<Take<...>>>` type.
fn arg_list_to_binary_op_tree_inner(
    op: Operator,
    args: &mut Drain<Expr>,
    take_len: usize,
) -> Result<Expr> {
    if take_len == 1 {
        return args.next().ok_or_else(|| {
            DataFusionError::Substrait(
                "Expected one more available element in iterator, found none".to_string(),
            )
        });
    } else if take_len == 0 {
        return substrait_err!("Cannot build binary operation tree with 0 arguments");
    }
    // Cut argument list in 2 balanced parts
    let left_take = take_len / 2;
    let right_take = take_len - left_take;
    let left = arg_list_to_binary_op_tree_inner(op, args, left_take)?;
    let right = arg_list_to_binary_op_tree_inner(op, args, right_take)?;
    Ok(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }))
}

/// Reads the `case_sensitivity` option of a `like` call.
///
/// Substrait says a consumer must use the first value it supports, and must
/// reject the call when it supports none of them.
fn case_insensitive_option(f: &ScalarFunction) -> Result<bool> {
    let Some(option) = f
        .options
        .iter()
        .find(|option| option.name.eq_ignore_ascii_case("case_sensitivity"))
    else {
        return Ok(false);
    };
    for preference in &option.preference {
        if preference.eq_ignore_ascii_case("CASE_SENSITIVE") {
            return Ok(false);
        }
        if preference.eq_ignore_ascii_case("CASE_INSENSITIVE") {
            return Ok(true);
        }
    }
    not_impl_err!(
        "Unsupported case_sensitivity for `like`: {:?}",
        option.preference
    )
}

/// Build [`Expr`] from its name and required inputs.
struct BuiltinExprBuilder {
    expr_name: String,
}

impl BuiltinExprBuilder {
    pub fn try_from_name(name: &str) -> Option<Self> {
        match name {
            "not" | "like" | "ilike" | "like_match" | "like_imatch"
            | "like_not_match" | "like_not_imatch" | "is_null" | "is_not_null"
            | "is_true" | "is_false" | "is_not_true" | "is_not_false" | "is_unknown"
            | "is_not_unknown" | "negative" | "negate" | "and_not" | "xor"
            | "between" | "logb" => Some(Self {
                expr_name: name.to_string(),
            }),
            _ => None,
        }
    }

    pub fn build(
        self,
        consumer: &impl SubstraitConsumer,
        f: &ScalarFunction,
        args: Vec<Expr>,
    ) -> Result<Expr> {
        match self.expr_name.as_str() {
            // `like` carries case sensitivity as an option. `ilike` is not a
            // Substrait function, but DataFusion used to emit it, so plans
            // written by an older version are still read.
            "like" => Self::build_like_expr(case_insensitive_option(f)?, false, f, args),
            "ilike" => Self::build_like_expr(true, false, f, args),
            "like_match" => Self::build_like_expr(false, false, f, args),
            "like_imatch" => Self::build_like_expr(true, false, f, args),
            "like_not_match" => Self::build_like_expr(false, true, f, args),
            "like_not_imatch" => Self::build_like_expr(true, true, f, args),
            "not" | "negative" | "negate" | "is_null" | "is_not_null" | "is_true"
            | "is_false" | "is_not_true" | "is_not_false" | "is_unknown"
            | "is_not_unknown" => Self::build_unary_expr(&self.expr_name, args),
            "and_not" | "xor" => Self::build_binary_expr(&self.expr_name, args),
            "between" => Self::build_between_expr(&self.expr_name, args),
            "logb" => Self::build_custom_handling_expr(consumer, &self.expr_name, args),
            _ => {
                not_impl_err!("Unsupported builtin expression: {}", self.expr_name)
            }
        }
    }

    fn build_unary_expr(fn_name: &str, args: Vec<Expr>) -> Result<Expr> {
        let Ok([arg]) = <[Expr; 1]>::try_from(args) else {
            return substrait_err!("Expected one argument for {fn_name} expr");
        };
        let arg = Box::new(arg);

        let expr = match fn_name {
            "not" => Expr::Not(arg),
            "negative" | "negate" => Expr::Negative(arg),
            "is_null" => Expr::IsNull(arg),
            "is_not_null" => Expr::IsNotNull(arg),
            "is_true" => Expr::IsTrue(arg),
            "is_false" => Expr::IsFalse(arg),
            "is_not_true" => Expr::IsNotTrue(arg),
            "is_not_false" => Expr::IsNotFalse(arg),
            "is_unknown" => Expr::IsUnknown(arg),
            "is_not_unknown" => Expr::IsNotUnknown(arg),
            _ => return not_impl_err!("Unsupported builtin expression: {}", fn_name),
        };

        Ok(expr)
    }

    fn build_like_expr(
        case_insensitive: bool,
        negated: bool,
        f: &ScalarFunction,
        args: Vec<Expr>,
    ) -> Result<Expr> {
        let fn_name = if case_insensitive { "ILIKE" } else { "LIKE" };
        if args.len() != 2 && args.len() != 3 {
            return substrait_err!("Expect two or three arguments for `{fn_name}` expr");
        }

        let mut args_iter = args.into_iter();
        let Some(expr) = args_iter.next() else {
            return substrait_err!("Missing first argument for {fn_name} expression");
        };
        let Some(pattern) = args_iter.next() else {
            return substrait_err!("Missing second argument for {fn_name} expression");
        };

        // Default case: escape character is Literal(Utf8(None))
        let escape_char = if f.arguments.len() == 3 {
            let Some(escape_char_expr) = args_iter.next() else {
                return substrait_err!("Missing third argument for {fn_name} expression");
            };

            match escape_char_expr {
                Expr::Literal(ScalarValue::Utf8(escape_char_string), _) => {
                    // Convert Option<String> to Option<char>
                    escape_char_string.and_then(|s| s.chars().next())
                }
                _ => {
                    return substrait_err!(
                        "Expect Utf8 literal for escape char, but found {escape_char_expr:?}"
                    );
                }
            }
        } else {
            None
        };

        Ok(Expr::Like(Like {
            negated,
            expr: Box::new(expr),
            pattern: Box::new(pattern),
            escape_char,
            case_insensitive,
        }))
    }

    fn build_binary_expr(fn_name: &str, args: Vec<Expr>) -> Result<Expr> {
        let Ok([a, b]) = <[Expr; 2]>::try_from(args) else {
            return substrait_err!("Expected two arguments for `{fn_name}` expr");
        };
        match fn_name {
            "and_not" => Ok(Self::build_and_not_expr(a, b)),
            "xor" => Ok(Self::build_xor_expr(a, b)),
            _ => not_impl_err!("Unsupported builtin expression: {}", fn_name),
        }
    }

    fn build_and_not_expr(a: Expr, b: Expr) -> Expr {
        a.and(Expr::Not(Box::new(b)))
    }

    fn build_xor_expr(a: Expr, b: Expr) -> Expr {
        let or_expr = a.clone().or(b.clone());
        let and_expr = a.and(b);
        Self::build_and_not_expr(or_expr, and_expr)
    }

    fn build_between_expr(fn_name: &str, args: Vec<Expr>) -> Result<Expr> {
        let Ok([expression, low, high]) = <[Expr; 3]>::try_from(args) else {
            return substrait_err!("Expected three arguments for `{fn_name}` expr");
        };

        Ok(Expr::Between(Between {
            expr: Box::new(expression),
            negated: false,
            low: Box::new(low),
            high: Box::new(high),
        }))
    }

    //This handles any functions that require custom handling
    fn build_custom_handling_expr(
        consumer: &impl SubstraitConsumer,
        fn_name: &str,
        args: Vec<Expr>,
    ) -> Result<Expr> {
        match fn_name {
            "logb" => Self::build_logb_expr(consumer, args),
            _ => not_impl_err!("Unsupported custom handled expression: {}", fn_name),
        }
    }

    fn build_logb_expr(
        consumer: &impl SubstraitConsumer,
        args: Vec<Expr>,
    ) -> Result<Expr> {
        if args.len() != 2 {
            return substrait_err!("Expect two arguments for logb function");
        }

        let mut args = args;
        args.swap(0, 1);

        //The equivalent of logb in DataFusion is the log function (which has its arguments in reverse order)
        if let Ok(func) = consumer.get_function_registry().udf("log") {
            Ok(Expr::ScalarFunction(expr::ScalarFunction::new_udf(
                func.to_owned(),
                args,
            )))
        } else {
            not_impl_err!("Unsupported function name: logb")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_LEFT_FOLD_ARGS, arg_list_to_binary_op_tree, case_insensitive_option,
    };
    use crate::extensions::Extensions;
    use crate::logical_plan::consumer::SubstraitConsumerContext;
    use crate::logical_plan::consumer::tests::TEST_SESSION_STATE;
    use crate::logical_plan::consumer::{DefaultSubstraitConsumer, SubstraitConsumer};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{DFSchema, Result, ScalarValue, assert_contains};
    use datafusion::logical_expr::{Expr, Operator, binary_expr, lit};
    use insta::assert_snapshot;
    use substrait::proto::expression::literal::LiteralType;
    use substrait::proto::expression::{Literal, RexType, ScalarFunction};
    use substrait::proto::function_argument::ArgType;
    use substrait::proto::{Expression, FunctionArgument};

    /// Test that large argument lists for binary operations do not crash the consumer
    #[tokio::test]
    async fn test_binary_op_large_argument_list() -> Result<()> {
        // Build substrait extensions (we are using only one function)
        let mut extensions = Extensions::default();
        extensions.functions.insert(0, String::from("or:bool_bool"));
        // Build substrait consumer
        let consumer = DefaultSubstraitConsumer::new(&extensions, &TEST_SESSION_STATE);

        // Build arguments for the function call, this is basically an OR(true, true, ..., true)
        let arg = FunctionArgument {
            arg_type: Some(ArgType::Value(Expression {
                rex_type: Some(RexType::Literal(Literal {
                    nullable: false,
                    type_variation_reference: 0,
                    literal_type: Some(LiteralType::Boolean(true)),
                })),
            })),
        };
        let arguments = vec![arg; 50000];
        let func = ScalarFunction {
            function_reference: 0,
            arguments,
            ..Default::default()
        };
        // Trivial input schema
        let schema = Schema::new(vec![Field::new("a", DataType::Boolean, false)]);
        let df_schema = DFSchema::try_from(schema).unwrap();

        // Consume the expression and ensure we don't crash
        let _ = consumer
            .consume_scalar_function(
                &func,
                &df_schema,
                &SubstraitConsumerContext::default(),
            )
            .await?;
        Ok(())
    }

    async fn consume_i64_call(name: &str, n_args: usize) -> Result<Expr> {
        let mut extensions = Extensions::default();
        extensions.functions.insert(0, name.to_string());
        let consumer = DefaultSubstraitConsumer::new(&extensions, &TEST_SESSION_STATE);
        let arguments = (1..=n_args as i64)
            .map(|value| FunctionArgument {
                arg_type: Some(ArgType::Value(Expression {
                    rex_type: Some(RexType::Literal(Literal {
                        nullable: false,
                        type_variation_reference: 0,
                        literal_type: Some(LiteralType::I64(value)),
                    })),
                })),
            })
            .collect();
        let func = ScalarFunction {
            function_reference: 0,
            arguments,
            ..Default::default()
        };
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let df_schema = DFSchema::try_from(schema).unwrap();
        consumer
            .consume_scalar_function(
                &func,
                &df_schema,
                &SubstraitConsumerContext::default(),
            )
            .await
    }

    #[tokio::test]
    async fn non_associative_op_is_left_folded() -> Result<()> {
        let expr = consume_i64_call("subtract:i64_i64", 4).await?;
        let expected = (2..=4).fold(lit(1i64), |left, value| left - lit(value as i64));
        assert_eq!(expr, expected);
        Ok(())
    }

    #[tokio::test]
    async fn associative_op_is_balanced() -> Result<()> {
        let expr = consume_i64_call("bitwise_and:i64_i64", 4).await?;
        let expected = binary_expr(
            binary_expr(lit(1i64), Operator::BitwiseAnd, lit(2i64)),
            Operator::BitwiseAnd,
            binary_expr(lit(3i64), Operator::BitwiseAnd, lit(4i64)),
        );
        assert_eq!(expr, expected);
        Ok(())
    }

    #[tokio::test]
    async fn left_fold_accepts_max_args() -> Result<()> {
        consume_i64_call("add:i64_i64", MAX_LEFT_FOLD_ARGS).await?;
        Ok(())
    }

    /// Without the limit, the 50,000-deep chain would overflow the stack
    #[tokio::test]
    async fn left_fold_rejects_too_many_args() {
        for n_args in [MAX_LEFT_FOLD_ARGS + 1, 50000] {
            let err = consume_i64_call("add:i64_i64", n_args).await.unwrap_err();
            assert_contains!(
                err.to_string(),
                format!("Binary operator Plus has {n_args} arguments")
            );
        }
    }

    fn int64_literals(integers: &[i64]) -> Vec<Expr> {
        integers
            .iter()
            .map(|value| Expr::Literal(ScalarValue::Int64(Some(*value)), None))
            .collect()
    }

    #[test]
    fn arg_list_to_binary_op_tree_1_arg() -> Result<()> {
        let expr = arg_list_to_binary_op_tree(Operator::Or, int64_literals(&[1]))?;
        assert_snapshot!(expr.to_string(), @"Int64(1)");
        Ok(())
    }

    #[test]
    fn arg_list_to_binary_op_tree_2_args() -> Result<()> {
        let expr = arg_list_to_binary_op_tree(Operator::Or, int64_literals(&[1, 2]))?;
        assert_snapshot!(expr.to_string(), @"Int64(1) OR Int64(2)");
        Ok(())
    }

    #[test]
    fn arg_list_to_binary_op_tree_3_args() -> Result<()> {
        let expr = arg_list_to_binary_op_tree(Operator::Or, int64_literals(&[1, 2, 3]))?;
        assert_snapshot!(expr.to_string(), @"Int64(1) OR Int64(2) OR Int64(3)");
        Ok(())
    }

    #[test]
    fn arg_list_to_binary_op_tree_4_args() -> Result<()> {
        let expr =
            arg_list_to_binary_op_tree(Operator::Or, int64_literals(&[1, 2, 3, 4]))?;
        assert_snapshot!(expr.to_string(), @"Int64(1) OR Int64(2) OR Int64(3) OR Int64(4)");
        Ok(())
    }

    //Test that DataFusion can consume scalar functions that have a different name in Substrait
    #[tokio::test]
    async fn test_substrait_to_df_name_mapping() -> Result<()> {
        // Build substrait extensions (we are using only one function)
        let mut extensions = Extensions::default();
        //is_nan is one of the functions that has a different name in Substrait (mapping is in substrait_to_df_name())
        extensions.functions.insert(0, String::from("is_nan:fp32"));
        // Build substrait consumer
        let consumer = DefaultSubstraitConsumer::new(&extensions, &TEST_SESSION_STATE);

        // Build arguments for the function call
        let arg = FunctionArgument {
            arg_type: Some(ArgType::Value(Expression {
                rex_type: Some(RexType::Literal(Literal {
                    nullable: false,
                    type_variation_reference: 0,
                    literal_type: Some(LiteralType::Fp32(1.0)),
                })),
            })),
        };
        let arguments = vec![arg];
        let func = ScalarFunction {
            function_reference: 0,
            arguments,
            ..Default::default()
        };
        // Trivial input schema
        let schema = Schema::new(vec![Field::new("a", DataType::Float32, false)]);
        let df_schema = DFSchema::try_from(schema).unwrap();

        // Consume the expression and ensure we don't get an error
        let _ = consumer
            .consume_scalar_function(
                &func,
                &df_schema,
                &SubstraitConsumerContext::default(),
            )
            .await?;
        Ok(())
    }

    /// Substrait's functions_arithmetic.yaml names the shift functions
    /// `shift_left` and `shift_right`; the older `bitwise_*` names must keep working.
    #[tokio::test]
    async fn test_shift_function_names() -> Result<()> {
        let cases = [
            ("shift_left:i32_i32", "Int32(8) << Int32(1)"),
            ("shift_right:i32_i32", "Int32(8) >> Int32(1)"),
            ("bitwise_shift_left:i32_i32", "Int32(8) << Int32(1)"),
            ("bitwise_shift_right:i32_i32", "Int32(8) >> Int32(1)"),
        ];
        let int32_arg = |value| FunctionArgument {
            arg_type: Some(ArgType::Value(Expression {
                rex_type: Some(RexType::Literal(Literal {
                    nullable: false,
                    type_variation_reference: 0,
                    literal_type: Some(LiteralType::I32(value)),
                })),
            })),
        };
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let df_schema = DFSchema::try_from(schema).unwrap();

        for (name, expected) in cases {
            let mut extensions = Extensions::default();
            extensions.functions.insert(0, String::from(name));
            let consumer =
                DefaultSubstraitConsumer::new(&extensions, &TEST_SESSION_STATE);
            let func = ScalarFunction {
                function_reference: 0,
                arguments: vec![int32_arg(8), int32_arg(1)],
                ..Default::default()
            };
            let expr = consumer
                .consume_scalar_function(
                    &func,
                    &df_schema,
                    &SubstraitConsumerContext::default(),
                )
                .await?;
            assert_eq!(expr.to_string(), expected, "function name {name}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_like_match_conversion() -> Result<()> {
        // 1. Setup the consumer with the "like_match" function registered
        let mut extensions = Extensions::default();
        extensions
            .functions
            .insert(0, "like_match:str_str".to_string());
        extensions
            .functions
            .insert(1, "like_not_match:str_str".to_string());
        extensions
            .functions
            .insert(2, "like_imatch:str_str".to_string());

        let consumer = DefaultSubstraitConsumer::new(&extensions, &TEST_SESSION_STATE);

        // 2. Create the arguments (column "a" and pattern "%foo%")
        let schema = Schema::new(vec![Field::new("a", DataType::Utf8, false)]);
        let df_schema = DFSchema::try_from(schema).unwrap();

        let col_arg = FunctionArgument {
            arg_type: Some(ArgType::Value(Expression {
                rex_type: Some(RexType::Selection(Box::new(
                    substrait::proto::expression::FieldReference {
                        reference_type: Some(substrait::proto::expression::field_reference::ReferenceType::DirectReference(
                            substrait::proto::expression::ReferenceSegment {
                                reference_type: Some(substrait::proto::expression::reference_segment::ReferenceType::StructField(
                                    Box::new(substrait::proto::expression::reference_segment::StructField {
                                        field: 0,
                                        child: None,
                                    })
                                )),
                            }
                        )),
                        root_type: Some(substrait::proto::expression::field_reference::RootType::RootReference(
                            substrait::proto::expression::field_reference::RootReference {}
                        )),
                    }
                ))),
            })),
        };

        let pattern_arg = FunctionArgument {
            arg_type: Some(ArgType::Value(Expression {
                rex_type: Some(RexType::Literal(Literal {
                    nullable: false,
                    type_variation_reference: 0,
                    literal_type: Some(LiteralType::String("foo".to_string())),
                })),
            })),
        };

        // 3. Test "like_match" (Standard LIKE)
        let func_like = ScalarFunction {
            function_reference: 0,
            arguments: vec![col_arg.clone(), pattern_arg.clone()],
            ..Default::default()
        };

        let result = consumer
            .consume_scalar_function(
                &func_like,
                &df_schema,
                &SubstraitConsumerContext::default(),
            )
            .await?;

        if let Expr::Like(like) = result {
            assert!(!like.negated);
            assert!(!like.case_insensitive);
            assert_eq!(format!("{}", like.pattern), "Utf8(\"foo\")");
        } else {
            panic!("Expected Expr::Like, got {result:?}");
        }

        // 4. Test "like_not_match" (NOT LIKE)
        let func_not_like = ScalarFunction {
            function_reference: 1,
            arguments: vec![col_arg.clone(), pattern_arg.clone()],
            ..Default::default()
        };

        let result = consumer
            .consume_scalar_function(
                &func_not_like,
                &df_schema,
                &SubstraitConsumerContext::default(),
            )
            .await?;

        if let Expr::Like(like) = result {
            assert!(like.negated);
            assert!(!like.case_insensitive);
        } else {
            panic!("Expected Expr::Like (negated), got {result:?}");
        }

        Ok(())
    }

    fn scalar_function_with_case_sensitivity_preference(
        preference: &[&str],
    ) -> ScalarFunction {
        ScalarFunction {
            options: vec![substrait::proto::FunctionOption {
                name: "case_sensitivity".to_string(),
                preference: preference.iter().map(|s| s.to_string()).collect(),
            }],
            ..Default::default()
        }
    }

    /// Substrait says a consumer must use the first value it supports in the
    /// `case_sensitivity` option's preference list, and must reject the call
    /// when it supports none of them.
    #[test]
    fn case_insensitive_option_cases() -> Result<()> {
        // No `case_sensitivity` option at all defaults to case-sensitive.
        assert!(!case_insensitive_option(&ScalarFunction::default())?);

        // A single supported preference, in either sensitivity.
        assert!(!case_insensitive_option(
            &scalar_function_with_case_sensitivity_preference(&["CASE_SENSITIVE"])
        )?);
        assert!(case_insensitive_option(
            &scalar_function_with_case_sensitivity_preference(&["CASE_INSENSITIVE"])
        )?);

        // The option name and its preference values are matched
        // case-insensitively (ASCII).
        assert!(case_insensitive_option(&ScalarFunction {
            options: vec![substrait::proto::FunctionOption {
                name: "Case_Sensitivity".to_string(),
                preference: vec!["case_insensitive".to_string()],
            }],
            ..Default::default()
        })?);

        // Preference ordering: a consumer must use the first value it
        // supports, not necessarily the first value in the list.
        // `CASE_INSENSITIVE_ASCII` is not a value this consumer supports, so
        // it is skipped in favor of the next, supported preference.
        assert!(case_insensitive_option(
            &scalar_function_with_case_sensitivity_preference(&[
                "CASE_INSENSITIVE_ASCII",
                "CASE_INSENSITIVE"
            ])
        )?);
        assert!(!case_insensitive_option(
            &scalar_function_with_case_sensitivity_preference(&[
                "CASE_INSENSITIVE_ASCII",
                "CASE_SENSITIVE"
            ])
        )?);

        // Rejection: every preference is unsupported.
        let err =
            case_insensitive_option(&scalar_function_with_case_sensitivity_preference(
                &["CASE_INSENSITIVE_ASCII"],
            ))
            .unwrap_err();
        assert!(
            err.to_string().contains("Unsupported case_sensitivity"),
            "unexpected error: {err}"
        );

        // Rejection: an empty preference list supports nothing.
        let err = case_insensitive_option(
            &scalar_function_with_case_sensitivity_preference(&[]),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Unsupported case_sensitivity"),
            "unexpected error: {err}"
        );

        Ok(())
    }
}
