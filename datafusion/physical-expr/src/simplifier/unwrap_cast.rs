// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Unwrap casts in binary comparisons for physical expressions
//!
//! This module provides optimization for physical expressions similar to the logical
//! optimizer's unwrap_cast module. It attempts to remove casts from comparisons to
//! literals by applying the casts to the literals if possible.
//!
//! The optimization improves performance by:
//! 1. Reducing runtime cast operations on column data
//! 2. Enabling better predicate pushdown opportunities
//! 3. Optimizing filter expressions in physical plans
//!
//! # Example
//!
//! Physical expression: `cast(column as INT64) > INT64(10)`
//! Optimized to: `column > INT32(10)` (assuming column is INT32)

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use datafusion_common::{Result, ScalarValue, internal_err, tree_node::Transformed};
use datafusion_expr::Operator;
use datafusion_expr_common::casts::{CastPredicatePreimage, cast_predicate_preimage};

use crate::PhysicalExpr;
use crate::expressions::{
    BinaryExpr, CastExpr, Literal, TryCastExpr, is_not_null, is_null, lit,
};
use datafusion_physical_expr_common::physical_expr::is_volatile;

/// Attempts to unwrap casts in comparison expressions.
pub(crate) fn unwrap_cast_in_comparison(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && let Some(unwrapped) = try_unwrap_cast_binary(binary, schema)?
    {
        return Ok(Transformed::yes(unwrapped));
    }
    Ok(Transformed::no(expr))
}

/// Try to unwrap casts in binary expressions
fn try_unwrap_cast_binary(
    binary: &BinaryExpr,
    schema: &Schema,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    // Case 1: cast(left_expr) op literal
    if let (Some((inner_expr, cast_type, is_try_cast)), Some(literal)) = (
        extract_cast_info(binary.left()),
        binary.right().downcast_ref::<Literal>(),
    ) && binary.op().supports_propagation()
        && !(is_try_cast
            && datafusion_expr_common::casts::try_cast_comparison_can_lose_null(
                &inner_expr.data_type(schema)?,
                cast_type,
            ))
        && let Some(unwrapped) = try_unwrap_cast_comparison(
            Arc::clone(inner_expr),
            cast_type,
            literal.value(),
            *binary.op(),
            schema,
        )?
    {
        return Ok(Some(unwrapped));
    }

    // Case 2: literal op cast(right_expr)
    if let (Some(literal), Some((inner_expr, cast_type, is_try_cast))) = (
        binary.left().downcast_ref::<Literal>(),
        extract_cast_info(binary.right()),
    ) {
        // For literal op cast(expr), we need to swap the operator
        if let Some(swapped_op) = binary.op().swap()
            && binary.op().supports_propagation()
            && !(is_try_cast
                && datafusion_expr_common::casts::try_cast_comparison_can_lose_null(
                    &inner_expr.data_type(schema)?,
                    cast_type,
                ))
            && let Some(unwrapped) = try_unwrap_cast_comparison(
                Arc::clone(inner_expr),
                cast_type,
                literal.value(),
                swapped_op,
                schema,
            )?
        {
            return Ok(Some(unwrapped));
        }
        // If the operator cannot be swapped, we skip this optimization case
        // but don't prevent other optimizations
    }

    Ok(None)
}

/// Extract cast information from a physical expression
///
/// If the expression is a CAST(expr, datatype) or TRY_CAST(expr, datatype),
/// returns the inner expression, target datatype, and whether it is TRY_CAST.
/// Otherwise returns None.
fn extract_cast_info(
    expr: &Arc<dyn PhysicalExpr>,
) -> Option<(&Arc<dyn PhysicalExpr>, &DataType, bool)> {
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        Some((cast.expr(), cast.cast_type(), false))
    } else if let Some(try_cast) = expr.downcast_ref::<TryCastExpr>() {
        Some((try_cast.expr(), try_cast.cast_type(), true))
    } else {
        None
    }
}

/// Try to unwrap a cast in comparison by moving the cast to the literal
fn try_unwrap_cast_comparison(
    inner_expr: Arc<dyn PhysicalExpr>,
    cast_type: &DataType,
    literal_value: &ScalarValue,
    op: Operator,
    schema: &Schema,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    // Get the data type of the inner expression
    let inner_type = inner_expr.data_type(schema)?;

    match cast_predicate_preimage(&inner_type, cast_type, op, literal_value)? {
        Some(CastPredicatePreimage::Exact(casted_literal)) => {
            let literal_expr = lit(casted_literal);
            let binary_expr = BinaryExpr::new(inner_expr, op, literal_expr);
            Ok(Some(Arc::new(binary_expr)))
        }
        Some(CastPredicatePreimage::Range(interval)) => {
            // Equality-like range predicates duplicate their input; do not duplicate
            // volatile expressions.
            if matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) && is_volatile(&inner_expr)
            {
                return Ok(None);
            }
            rewrite_with_preimage(interval, op, inner_expr).map(Some)
        }
        None => Ok(None),
    }
}

fn rewrite_with_preimage(
    interval: datafusion_expr_common::interval_arithmetic::Interval,
    op: Operator,
    expr: Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    let (lower, upper) = interval.into_bounds();
    let (lower, upper) = (lit(lower), lit(upper));

    let rewritten_expr = match op {
        Operator::Lt => binary(Arc::clone(&expr), Operator::Lt, lower),
        Operator::GtEq => binary(Arc::clone(&expr), Operator::GtEq, lower),
        Operator::Gt => binary(Arc::clone(&expr), Operator::GtEq, upper),
        Operator::LtEq => binary(Arc::clone(&expr), Operator::Lt, upper),
        Operator::Eq => binary(
            binary(Arc::clone(&expr), Operator::GtEq, lower),
            Operator::And,
            binary(expr, Operator::Lt, upper),
        ),
        Operator::NotEq => binary(
            binary(Arc::clone(&expr), Operator::Lt, lower),
            Operator::Or,
            binary(expr, Operator::GtEq, upper),
        ),
        Operator::IsNotDistinctFrom => binary(
            binary(
                is_not_null(Arc::clone(&expr))?,
                Operator::And,
                binary(Arc::clone(&expr), Operator::GtEq, lower),
            ),
            Operator::And,
            binary(expr, Operator::Lt, upper),
        ),
        Operator::IsDistinctFrom => binary(
            binary(
                binary(Arc::clone(&expr), Operator::Lt, lower),
                Operator::Or,
                binary(Arc::clone(&expr), Operator::GtEq, upper),
            ),
            Operator::Or,
            is_null(expr)?,
        ),
        _ => return internal_err!("Expect comparison operators, got {op}"),
    };

    Ok(rewritten_expr)
}

fn binary(
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(left, op, right))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::col;
    use arrow::datatypes::{Field, TimeUnit};
    use datafusion_common::tree_node::TreeNode;

    /// Check if an expression is a cast expression
    fn is_cast_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
        expr.downcast_ref::<CastExpr>().is_some()
            || expr.downcast_ref::<TryCastExpr>().is_some()
    }

    /// Check if a binary expression is suitable for cast unwrapping
    fn is_binary_expr_with_cast_and_literal(binary: &BinaryExpr) -> bool {
        // Check if left is cast and right is literal
        let left_cast_right_literal = is_cast_expr(binary.left())
            && binary.right().downcast_ref::<Literal>().is_some();

        // Check if left is literal and right is cast
        let left_literal_right_cast = binary.left().downcast_ref::<Literal>().is_some()
            && is_cast_expr(binary.right());

        left_cast_right_literal || left_literal_right_cast
    }

    fn test_schema() -> Schema {
        Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int64, false),
            Field::new("c3", DataType::Utf8, false),
        ])
    }

    fn timestamp_schema(unit: TimeUnit) -> Schema {
        Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(unit, None),
            false,
        )])
    }

    fn timestamp_cast_comparison(
        schema: &Schema,
        target_unit: TimeUnit,
        op: Operator,
        literal: ScalarValue,
    ) -> Arc<dyn PhysicalExpr> {
        let column_expr = col("ts", schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(
            column_expr,
            DataType::Timestamp(target_unit, None),
            None,
        ));
        Arc::new(BinaryExpr::new(cast_expr, op, lit(literal)))
    }

    fn assert_timestamp_widening_rewrite(
        schema: &Schema,
        binary_expr: Arc<dyn PhysicalExpr>,
        expected_op: Operator,
        expected_value: i64,
    ) {
        let result = unwrap_cast_in_comparison(binary_expr, schema).unwrap();
        assert!(result.transformed);
        let optimized_binary = result.data.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*optimized_binary.op(), expected_op);
        assert!(!is_cast_expr(optimized_binary.left()));
        let right_literal = optimized_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            right_literal.value(),
            &ScalarValue::TimestampMillisecond(Some(expected_value), None)
        );
    }

    #[test]
    fn test_unwrap_cast_in_binary_comparison() {
        let schema = test_schema();

        // Create: cast(c1 as INT64) > INT64(10)
        let column_expr = col("c1", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let literal_expr = lit(10i64);
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should be transformed
        assert!(result.transformed);

        // The result should be: c1 > INT32(10)
        let optimized = result.data;
        let optimized_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();

        // Check that left side is no longer a cast
        assert!(!is_cast_expr(optimized_binary.left()));

        // Check that right side is a literal with the correct type and value
        let right_literal = optimized_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(right_literal.value(), &ScalarValue::Int32(Some(10)));
    }

    #[test]
    fn test_unwrap_cast_with_literal_on_left() {
        let schema = test_schema();

        // Create: INT64(10) < cast(c1 as INT64)
        let column_expr = col("c1", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let literal_expr = lit(10i64);
        let binary_expr =
            Arc::new(BinaryExpr::new(literal_expr, Operator::Lt, cast_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should be transformed
        assert!(result.transformed);

        // The result should be equivalent to: c1 > INT32(10)
        let optimized = result.data;
        let optimized_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();

        // Check the operator was swapped
        assert_eq!(*optimized_binary.op(), Operator::Gt);
    }

    #[test]
    fn test_no_unwrap_date64_to_date32_narrowing() {
        let schema = Schema::new(vec![Field::new("d64", DataType::Date64, false)]);

        // cast(d64 AS Date32) = Date32(20089) must NOT unwrap: narrowing a Date64
        // column to Date32 truncates milliseconds to the day (many-to-one), so the
        // rewritten `d64 = <midnight ms>` would drop sub-day rows.
        let column_expr = col("d64", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Date32, None));
        let literal_expr = lit(ScalarValue::Date32(Some(20089)));
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Eq, literal_expr));

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
        assert!(!result.transformed);
    }

    /// Unit-specific timestamp literal, e.g. `0` in milliseconds or nanoseconds.
    fn timestamp_literal(
        unit: &TimeUnit,
        value: Option<i64>,
        tz: Option<Arc<str>>,
    ) -> ScalarValue {
        match unit {
            TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(value, tz),
            TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(value, tz),
            other => unreachable!("unsupported test time unit {other:?}"),
        }
    }

    #[test]
    fn test_no_unwrap_naive_to_timezone_timestamp() {
        let tz: Option<Arc<str>> = Some("+07:00".into());

        // cast(naive_ts AS Timestamp(unit, "+07:00")) must NOT unwrap for CAST or
        // TRY_CAST: Arrow reads the naive value as local wall-clock time in
        // "+07:00" and shifts it to UTC, which the unit arithmetic does not
        // model. Same unit, widening and narrowing targets are all rejected.
        for (source_unit, target_unit) in [
            (TimeUnit::Nanosecond, TimeUnit::Nanosecond),
            (TimeUnit::Millisecond, TimeUnit::Nanosecond),
            (TimeUnit::Nanosecond, TimeUnit::Millisecond),
        ] {
            let schema = timestamp_schema(source_unit);
            let column_expr = col("ts", &schema).unwrap();
            let target_type = DataType::Timestamp(target_unit, tz.clone());
            let literal = lit(timestamp_literal(&target_unit, Some(0), tz.clone()));

            for try_cast in [false, true] {
                let cast_expr: Arc<dyn PhysicalExpr> = if try_cast {
                    Arc::new(TryCastExpr::new(
                        Arc::clone(&column_expr),
                        target_type.clone(),
                    ))
                } else {
                    Arc::new(CastExpr::new(
                        Arc::clone(&column_expr),
                        target_type.clone(),
                        None,
                    ))
                };
                let binary_expr = Arc::new(BinaryExpr::new(
                    cast_expr,
                    Operator::Eq,
                    Arc::clone(&literal),
                ));

                let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
                assert!(
                    !result.transformed,
                    "unexpected rewrite: {source_unit:?} -> {target_unit:?}, try_cast={try_cast}"
                );
            }
        }

        // Safe control: the same widening to a *naive* target still unwraps.
        let ms_schema = timestamp_schema(TimeUnit::Millisecond);
        let column_expr = col("ts", &ms_schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(
            column_expr,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            None,
        ));
        let literal_expr = lit(ScalarValue::TimestampNanosecond(Some(123_000_000), None));
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::GtEq, literal_expr));

        let result = unwrap_cast_in_comparison(binary_expr, &ms_schema).unwrap();
        assert!(result.transformed);
    }

    #[test]
    fn test_no_unwrap_try_cast_timestamp_widening_overflow() {
        let schema = timestamp_schema(TimeUnit::Millisecond);
        let column_expr = col("ts", &schema).unwrap();
        let cast_expr = Arc::new(TryCastExpr::new(
            column_expr,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ));
        let literal_expr =
            lit(ScalarValue::TimestampNanosecond(Some(1_000_000_000), None));
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
        assert!(!result.transformed);
    }

    #[test]
    fn test_no_unwrap_try_cast_decimal_overflow() {
        let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
        let value_expr = col("value", &schema).unwrap();
        let cast_expr =
            Arc::new(TryCastExpr::new(value_expr, DataType::Decimal128(10, 2)));
        let literal_expr = lit(ScalarValue::Decimal128(Some(400), 10, 2));
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
        assert!(!result.transformed);
    }

    #[test]
    fn test_timestamp_precision_narrowing_typed_null_literal_kept() {
        let schema = timestamp_schema(TimeUnit::Nanosecond);

        // A typed NULL literal has no truncation bucket, so the CAST is kept
        // rather than folded to an unbounded interval.
        for op in [Operator::Eq, Operator::Gt, Operator::IsDistinctFrom] {
            let binary_expr = Arc::new(BinaryExpr::new(
                Arc::new(CastExpr::new(
                    col("ts", &schema).unwrap(),
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    None,
                )),
                op,
                lit(ScalarValue::TimestampMillisecond(None, None)),
            ));
            let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
            assert!(!result.transformed, "unexpected rewrite for {op:?}");
        }
    }

    #[test]
    fn test_timestamp_dictionary_source_keeps_source_type() {
        let key_type = Box::new(DataType::Int32);
        let source_type = DataType::Dictionary(
            key_type.clone(),
            Box::new(DataType::Timestamp(
                TimeUnit::Nanosecond,
                Some("+05:30".into()),
            )),
        );
        let schema = Schema::new(vec![Field::new("ts", source_type.clone(), false)]);

        // Narrowing a dictionary-typed column must keep the source dictionary
        // key, unit and timezone on both bucket bounds.
        let binary_expr = Arc::new(BinaryExpr::new(
            Arc::new(CastExpr::new(
                col("ts", &schema).unwrap(),
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                None,
            )),
            Operator::Eq,
            lit(ScalarValue::TimestampMillisecond(
                Some(-1),
                Some("UTC".into()),
            )),
        ));

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
        assert!(result.transformed);
        let and_binary = result.data.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*and_binary.op(), Operator::And);

        for (binary, expected) in [
            (and_binary.left(), -1_999_999),
            (and_binary.right(), -999_999),
        ] {
            let binary = binary.downcast_ref::<BinaryExpr>().unwrap();
            let literal = binary.right().downcast_ref::<Literal>().unwrap();
            assert_eq!(literal.value().data_type(), source_type);
            assert_eq!(
                literal.value(),
                &ScalarValue::Dictionary(
                    key_type.clone(),
                    Box::new(ScalarValue::TimestampNanosecond(
                        Some(expected),
                        Some("+05:30".into())
                    ))
                )
            );
        }
    }

    #[test]
    fn test_rewrite_with_preimage_rejects_non_comparison_operator() {
        // Range preimages only map onto comparison operators; anything else is
        // an internal error rather than a panic.
        let schema = test_schema();
        let expr = col("c1", &schema).unwrap();
        let interval = datafusion_expr_common::interval_arithmetic::Interval::try_new(
            ScalarValue::Int32(Some(0)),
            ScalarValue::Int32(Some(10)),
        )
        .unwrap();

        let err = rewrite_with_preimage(interval, Operator::Plus, expr).unwrap_err();
        assert!(
            err.to_string()
                .contains("Expect comparison operators, got +"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_no_unwrap_when_types_unsupported() {
        let schema = Schema::new(vec![Field::new("f1", DataType::Float32, false)]);

        // Create: cast(f1 as FLOAT64) > FLOAT64(10.5)
        let column_expr = col("f1", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Float64, None));
        let literal_expr = lit(10.5f64);
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should NOT be transformed (floating point types not supported)
        assert!(!result.transformed);
    }

    #[test]
    fn test_is_binary_expr_with_cast_and_literal() {
        let schema = test_schema();

        let column_expr = col("c1", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let literal_expr = lit(10i64);
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));
        assert!(is_binary_expr_with_cast_and_literal(&binary_expr));
    }

    #[test]
    fn test_unwrap_cast_literal_on_left_side() {
        // Test case for: literal <= cast(column)
        // This was the specific case that caused the bug
        let schema = Schema::new(vec![Field::new(
            "decimal_col",
            DataType::Decimal128(9, 2),
            true,
        )]);

        // Create: Decimal128(400) <= cast(decimal_col as Decimal128(22, 2))
        let column_expr = col("decimal_col", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(
            column_expr,
            DataType::Decimal128(22, 2),
            None,
        ));
        let literal_expr = lit(ScalarValue::Decimal128(Some(400), 22, 2));
        let binary_expr =
            Arc::new(BinaryExpr::new(literal_expr, Operator::LtEq, cast_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should be transformed
        assert!(result.transformed);

        // The result should be: decimal_col >= Decimal128(400, 9, 2)
        let optimized = result.data;
        let optimized_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();

        // Check operator was swapped correctly
        assert_eq!(*optimized_binary.op(), Operator::GtEq);

        // Check that left side is the column without cast
        assert!(!is_cast_expr(optimized_binary.left()));

        // Check that right side is a literal with the correct type
        let right_literal = optimized_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            right_literal.value().data_type(),
            DataType::Decimal128(9, 2)
        );
    }

    #[test]
    fn test_unwrap_cast_with_different_comparison_operators() {
        let schema = Schema::new(vec![Field::new("int_col", DataType::Int32, false)]);

        // Test all comparison operators with literal on the left
        let operators = vec![
            (Operator::Lt, Operator::Gt),
            (Operator::LtEq, Operator::GtEq),
            (Operator::Gt, Operator::Lt),
            (Operator::GtEq, Operator::LtEq),
            (Operator::Eq, Operator::Eq),
            (Operator::NotEq, Operator::NotEq),
        ];

        for (original_op, expected_op) in operators {
            // Create: INT64(100) op cast(int_col as INT64)
            let column_expr = col("int_col", &schema).unwrap();
            let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
            let literal_expr = lit(100i64);
            let binary_expr =
                Arc::new(BinaryExpr::new(literal_expr, original_op, cast_expr));

            // Apply unwrap cast optimization
            let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

            // Should be transformed
            assert!(result.transformed);

            let optimized = result.data;
            let optimized_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();

            // Check the operator was swapped correctly
            assert_eq!(
                *optimized_binary.op(),
                expected_op,
                "Failed for operator {original_op:?} -> {expected_op:?}"
            );

            // Check that left side has no cast
            assert!(!is_cast_expr(optimized_binary.left()));

            // Check that the literal was cast to the column type
            let right_literal =
                optimized_binary.right().downcast_ref::<Literal>().unwrap();
            assert_eq!(right_literal.value(), &ScalarValue::Int32(Some(100)));
        }
    }

    #[test]
    fn test_unwrap_cast_with_decimal_types() {
        // Test various decimal precision/scale combinations
        let test_cases = vec![
            // (column_precision, column_scale, cast_precision, cast_scale, value)
            (9, 2, 22, 2, 400),
            (10, 3, 20, 3, 1000),
            (5, 1, 10, 1, 99),
        ];

        for (col_p, col_s, cast_p, cast_s, value) in test_cases {
            let schema = Schema::new(vec![Field::new(
                "decimal_col",
                DataType::Decimal128(col_p, col_s),
                true,
            )]);

            // Test both: cast(column) op literal AND literal op cast(column)

            // Case 1: cast(column) > literal
            let column_expr = col("decimal_col", &schema).unwrap();
            let cast_expr = Arc::new(CastExpr::new(
                Arc::clone(&column_expr),
                DataType::Decimal128(cast_p, cast_s),
                None,
            ));
            let literal_expr = lit(ScalarValue::Decimal128(Some(value), cast_p, cast_s));
            let binary_expr =
                Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));

            let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
            assert!(result.transformed);

            // Case 2: literal < cast(column)
            let cast_expr = Arc::new(CastExpr::new(
                column_expr,
                DataType::Decimal128(cast_p, cast_s),
                None,
            ));
            let literal_expr = lit(ScalarValue::Decimal128(Some(value), cast_p, cast_s));
            let binary_expr =
                Arc::new(BinaryExpr::new(literal_expr, Operator::Lt, cast_expr));

            let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();
            assert!(result.transformed);
        }
    }

    #[test]
    fn test_unwrap_cast_with_null_literals() {
        // Test with NULL literals to ensure they're handled correctly
        let schema = Schema::new(vec![Field::new("int_col", DataType::Int32, true)]);

        // Create: cast(int_col as INT64) = NULL
        let column_expr = col("int_col", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let null_literal = lit(ScalarValue::Int64(None));
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Eq, null_literal));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should be transformed
        assert!(result.transformed);

        // Verify the NULL was cast to the column type
        let optimized = result.data;
        let optimized_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();
        let right_literal = optimized_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(right_literal.value(), &ScalarValue::Int32(None));
    }

    #[test]
    fn test_unwrap_cast_with_try_cast() {
        // Test that TryCast expressions are also unwrapped correctly
        let schema = Schema::new(vec![Field::new("str_col", DataType::Utf8, true)]);

        // Create: try_cast(str_col as INT64) > INT64(100)
        let column_expr = col("str_col", &schema).unwrap();
        let try_cast_expr = Arc::new(TryCastExpr::new(column_expr, DataType::Int64));
        let literal_expr = lit(100i64);
        let binary_expr =
            Arc::new(BinaryExpr::new(try_cast_expr, Operator::Gt, literal_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should NOT be transformed (string to int cast not supported)
        assert!(!result.transformed);
    }

    #[test]
    fn test_unwrap_cast_preserves_non_comparison_operators() {
        // Test that non-comparison operators in AND/OR expressions are preserved
        let schema = Schema::new(vec![Field::new("int_col", DataType::Int32, false)]);

        // Create: cast(int_col as INT64) > INT64(10) AND cast(int_col as INT64) < INT64(20)
        let column_expr = col("int_col", &schema).unwrap();

        let cast1 = Arc::new(CastExpr::new(
            Arc::clone(&column_expr),
            DataType::Int64,
            None,
        ));
        let lit1 = lit(10i64);
        let compare1 = Arc::new(BinaryExpr::new(cast1, Operator::Gt, lit1));

        let cast2 = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let lit2 = lit(20i64);
        let compare2 = Arc::new(BinaryExpr::new(cast2, Operator::Lt, lit2));

        let and_expr = Arc::new(BinaryExpr::new(compare1, Operator::And, compare2));

        // Apply unwrap cast optimization recursively
        let result = (and_expr as Arc<dyn PhysicalExpr>)
            .transform_down(|node| unwrap_cast_in_comparison(node, &schema))
            .unwrap();

        // Should be transformed
        assert!(result.transformed);

        // Verify the AND operator is preserved
        let optimized = result.data;
        let and_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*and_binary.op(), Operator::And);

        // Both sides should have their casts unwrapped
        let left_binary = and_binary.left().downcast_ref::<BinaryExpr>().unwrap();
        let right_binary = and_binary.right().downcast_ref::<BinaryExpr>().unwrap();

        assert!(!is_cast_expr(left_binary.left()));
        assert!(!is_cast_expr(right_binary.left()));
    }

    #[test]
    fn test_try_cast_unwrapping() {
        let schema = test_schema();

        // Create: try_cast(c1 as INT64) <= INT64(100)
        let column_expr = col("c1", &schema).unwrap();
        let try_cast_expr = Arc::new(TryCastExpr::new(column_expr, DataType::Int64));
        let literal_expr = lit(100i64);
        let binary_expr =
            Arc::new(BinaryExpr::new(try_cast_expr, Operator::LtEq, literal_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should be transformed to: c1 <= INT32(100)
        assert!(result.transformed);

        let optimized = result.data;
        let optimized_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();

        // Verify the try_cast was removed
        assert!(!is_cast_expr(optimized_binary.left()));

        // Verify the literal was converted
        let right_literal = optimized_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(right_literal.value(), &ScalarValue::Int32(Some(100)));
    }

    #[test]
    fn test_non_swappable_operator() {
        // Test case with an operator that cannot be swapped
        let schema = Schema::new(vec![Field::new("int_col", DataType::Int32, false)]);

        // Create: INT64(10) + cast(int_col as INT64)
        // The Plus operator cannot be swapped, so this should not be transformed
        let column_expr = col("int_col", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let literal_expr = lit(10i64);
        let binary_expr =
            Arc::new(BinaryExpr::new(literal_expr, Operator::Plus, cast_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should NOT be transformed because Plus cannot be swapped
        assert!(!result.transformed);
    }

    #[test]
    fn test_cast_that_cannot_be_unwrapped_overflow() {
        // Test case where the literal value would overflow the target type
        let schema = Schema::new(vec![Field::new("small_int", DataType::Int8, false)]);

        // Create: cast(small_int as INT64) > INT64(1000)
        // This should NOT be unwrapped because 1000 cannot fit in Int8 (max value is 127)
        let column_expr = col("small_int", &schema).unwrap();
        let cast_expr = Arc::new(CastExpr::new(column_expr, DataType::Int64, None));
        let literal_expr = lit(1000i64); // Value too large for Int8
        let binary_expr =
            Arc::new(BinaryExpr::new(cast_expr, Operator::Gt, literal_expr));

        // Apply unwrap cast optimization
        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        // Should NOT be transformed due to overflow
        assert!(!result.transformed);
    }

    #[test]
    fn test_timestamp_precision_narrowing_range_preimage_gt() {
        let schema = timestamp_schema(TimeUnit::Nanosecond);
        let binary_expr = timestamp_cast_comparison(
            &schema,
            TimeUnit::Millisecond,
            Operator::Gt,
            ScalarValue::TimestampMillisecond(Some(1000), None),
        );

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        assert!(result.transformed);
        let optimized_binary = result.data.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*optimized_binary.op(), Operator::GtEq);
        assert!(!is_cast_expr(optimized_binary.left()));
        let right_literal = optimized_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            right_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(1_001_000_000), None)
        );
    }

    #[test]
    fn test_timestamp_precision_narrowing_range_preimage_eq() {
        let schema = timestamp_schema(TimeUnit::Nanosecond);
        let binary_expr = timestamp_cast_comparison(
            &schema,
            TimeUnit::Millisecond,
            Operator::Eq,
            ScalarValue::TimestampMillisecond(Some(-1), None),
        );

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        assert!(result.transformed);
        let and_binary = result.data.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*and_binary.op(), Operator::And);

        let lower_binary = and_binary.left().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*lower_binary.op(), Operator::GtEq);
        let lower_literal = lower_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            lower_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(-1_999_999), None)
        );

        let upper_binary = and_binary.right().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*upper_binary.op(), Operator::Lt);
        let upper_literal = upper_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            upper_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(-999_999), None)
        );
    }

    #[test]
    fn test_timestamp_widening_ordered() {
        let schema = timestamp_schema(TimeUnit::Millisecond);
        assert_timestamp_widening_rewrite(
            &schema,
            timestamp_cast_comparison(
                &schema,
                TimeUnit::Nanosecond,
                Operator::GtEq,
                ScalarValue::TimestampNanosecond(Some(123_000_000), None),
            ),
            Operator::GtEq,
            123,
        );

        // A non-aligned widening literal maps from no source value, so the
        // rewrite uses the empty interval `[floor + 1, floor + 1)`.
        for (literal, ceil) in [(123_456_789, 124), (-123_456_789, -123)] {
            for (op, expected_op) in [
                (Operator::GtEq, Operator::GtEq),
                (Operator::Gt, Operator::GtEq),
                (Operator::Lt, Operator::Lt),
                (Operator::LtEq, Operator::Lt),
            ] {
                assert_timestamp_widening_rewrite(
                    &schema,
                    timestamp_cast_comparison(
                        &schema,
                        TimeUnit::Nanosecond,
                        op,
                        ScalarValue::TimestampNanosecond(Some(literal), None),
                    ),
                    expected_op,
                    ceil,
                );
            }
        }

        let try_cast_expr = Arc::new(TryCastExpr::new(
            col("ts", &schema).unwrap(),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ));
        assert_timestamp_widening_rewrite(
            &schema,
            Arc::new(BinaryExpr::new(
                try_cast_expr,
                Operator::GtEq,
                lit(ScalarValue::TimestampNanosecond(Some(123_456_789), None)),
            )),
            Operator::GtEq,
            124,
        );

        let result = unwrap_cast_in_comparison(
            timestamp_cast_comparison(
                &schema,
                TimeUnit::Nanosecond,
                Operator::Eq,
                ScalarValue::TimestampNanosecond(Some(123_456_789), None),
            ),
            &schema,
        )
        .unwrap();
        assert!(!result.transformed);
    }

    #[test]
    fn test_timestamp_widening_literal_left_ordered() {
        let schema = timestamp_schema(TimeUnit::Millisecond);
        for (op, expected_op) in [
            (Operator::Lt, Operator::GtEq),
            (Operator::LtEq, Operator::GtEq),
            (Operator::Gt, Operator::Lt),
            (Operator::GtEq, Operator::Lt),
        ] {
            let cast_expr = Arc::new(CastExpr::new(
                col("ts", &schema).unwrap(),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                None,
            ));
            let binary_expr = Arc::new(BinaryExpr::new(
                lit(ScalarValue::TimestampNanosecond(Some(123_456_789), None)),
                op,
                cast_expr,
            ));
            assert_timestamp_widening_rewrite(&schema, binary_expr, expected_op, 124);
        }

        let try_cast_expr = Arc::new(TryCastExpr::new(
            col("ts", &schema).unwrap(),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ));
        assert_timestamp_widening_rewrite(
            &schema,
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::TimestampNanosecond(Some(-123_456_789), None)),
                Operator::GtEq,
                try_cast_expr,
            )),
            Operator::Lt,
            -123,
        );
    }

    #[test]
    fn test_timestamp_precision_narrowing_range_preimage_is_distinct_from() {
        let schema = timestamp_schema(TimeUnit::Nanosecond);
        let binary_expr = timestamp_cast_comparison(
            &schema,
            TimeUnit::Millisecond,
            Operator::IsDistinctFrom,
            ScalarValue::TimestampMillisecond(Some(1000), None),
        );

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        assert!(result.transformed);

        // Expected: OR( OR(expr < lower, expr >= upper), IS NULL(expr) )
        let outer_or = result.data.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*outer_or.op(), Operator::Or);

        // Right side of outer OR → IS NULL
        assert!(
            outer_or
                .right()
                .downcast_ref::<crate::expressions::IsNullExpr>()
                .is_some()
        );

        // Left side of outer OR → OR(expr < lower, expr >= upper)
        let inner_or = outer_or.left().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*inner_or.op(), Operator::Or);

        // Left-left: expr < lower
        let lt_binary = inner_or.left().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*lt_binary.op(), Operator::Lt);
        let lt_literal = lt_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            lt_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(1_000_000_000), None)
        );

        // Left-right: expr >= upper
        let gte_binary = inner_or.right().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*gte_binary.op(), Operator::GtEq);
        let gte_literal = gte_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            gte_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(1_001_000_000), None)
        );
    }

    #[test]
    fn test_timestamp_precision_narrowing_range_preimage_is_not_distinct_from() {
        let schema = timestamp_schema(TimeUnit::Nanosecond);
        let binary_expr = timestamp_cast_comparison(
            &schema,
            TimeUnit::Millisecond,
            Operator::IsNotDistinctFrom,
            ScalarValue::TimestampMillisecond(Some(1000), None),
        );

        let result = unwrap_cast_in_comparison(binary_expr, &schema).unwrap();

        assert!(result.transformed);

        // Expected: AND( AND(IS NOT NULL(expr), expr >= lower), expr < upper )
        let outer_and = result.data.downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*outer_and.op(), Operator::And);

        // Right side of outer AND → expr < upper
        let upper_binary = outer_and.right().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*upper_binary.op(), Operator::Lt);
        let upper_literal = upper_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            upper_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(1_001_000_000), None)
        );

        // Left side of outer AND → AND(IS NOT NULL(expr), expr >= lower)
        let inner_and = outer_and.left().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*inner_and.op(), Operator::And);

        // Left-left: IS NOT NULL
        assert!(
            inner_and
                .left()
                .downcast_ref::<crate::expressions::IsNotNullExpr>()
                .is_some()
        );

        // Left-right: expr >= lower
        let gte_binary = inner_and.right().downcast_ref::<BinaryExpr>().unwrap();
        assert_eq!(*gte_binary.op(), Operator::GtEq);
        let gte_literal = gte_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(
            gte_literal.value(),
            &ScalarValue::TimestampNanosecond(Some(1_000_000_000), None)
        );
    }

    #[test]
    fn test_complex_nested_expression() {
        let schema = test_schema();

        // Create a more complex expression with nested casts
        // (cast(c1 as INT64) > INT64(10)) AND (cast(c2 as INT32) = INT32(20))
        // c2 is Int64 → the Int64→Int32 cast is narrowing and blocked
        // by the family gate, so only the left side should be unwrapped.
        let c1_expr = col("c1", &schema).unwrap();
        let c1_cast = Arc::new(CastExpr::new(c1_expr, DataType::Int64, None));
        let c1_literal = lit(10i64);
        let c1_binary = Arc::new(BinaryExpr::new(c1_cast, Operator::Gt, c1_literal));

        let c2_expr = col("c2", &schema).unwrap();
        let c2_cast = Arc::new(CastExpr::new(c2_expr, DataType::Int32, None));
        let c2_literal = lit(20i32);
        let c2_binary = Arc::new(BinaryExpr::new(c2_cast, Operator::Eq, c2_literal));

        // Create AND expression
        let and_expr = Arc::new(BinaryExpr::new(c1_binary, Operator::And, c2_binary));

        // Apply unwrap cast optimization recursively
        let result = (and_expr as Arc<dyn PhysicalExpr>)
            .transform_down(|node| unwrap_cast_in_comparison(node, &schema))
            .unwrap();

        // Should be transformed (at least the left side)
        assert!(result.transformed);

        // Verify both sides of the AND
        let optimized = result.data;
        let and_binary = optimized.downcast_ref::<BinaryExpr>().unwrap();

        // Left side should be: c1 > INT32(10)  (Int32→Int64 widening, unwrapped)
        let left_binary = and_binary.left().downcast_ref::<BinaryExpr>().unwrap();
        assert!(!is_cast_expr(left_binary.left()));
        let left_literal = left_binary.right().downcast_ref::<Literal>().unwrap();
        assert_eq!(left_literal.value(), &ScalarValue::Int32(Some(10)));

        // Right side CAST(c2 as INT32) = 20 should stay as-is
        // (Int64→Int32 is narrowing, blocked by the family gate).
        let right_binary = and_binary.right().downcast_ref::<BinaryExpr>().unwrap();
        assert!(is_cast_expr(right_binary.left()));
    }
}
