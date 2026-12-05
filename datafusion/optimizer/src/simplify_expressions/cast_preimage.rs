// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Preimage rewrites for cast comparisons.
//!
//! This module computes source-domain predicates for expressions such as
//! `CAST(expr AS target_type) OP literal`. For casts that are many-to-one, a
//! same-operator unwrap is not equivalent; the correct rewrite is a preimage
//! range over the input expression.

use arrow::datatypes::DataType;
use datafusion_common::{Result, internal_err, tree_node::Transformed};
use datafusion_expr::expr::InList;
use datafusion_expr::{
    BinaryExpr, Cast, Expr, Operator, TryCast, lit, simplify::SimplifyContext,
};
use datafusion_expr_common::casts::{
    CastPredicatePreimage, cast_predicate_preimage, exact_preimage_cast,
};

use super::udf_preimage::rewrite_with_preimage;

pub(super) fn rewrite_cast_predicate_for_binary(
    info: &SimplifyContext,
    cast_expr: Expr,
    literal: Expr,
    op: Operator,
) -> Result<Transformed<Expr>> {
    let Some((expr, target_type)) = cast_input_and_type(cast_expr) else {
        return internal_err!("Expect cast expr");
    };
    let Expr::Literal(lit_value, _) = literal else {
        return internal_err!("Expect literal expr");
    };

    let source_type = info.get_data_type(&expr)?;
    match cast_predicate_preimage(&source_type, &target_type, op, &lit_value)? {
        Some(CastPredicatePreimage::Range(interval)) => {
            rewrite_with_preimage(interval, op, *expr)
        }
        Some(CastPredicatePreimage::Exact(value)) => {
            Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: expr,
                op,
                right: Box::new(lit(value)),
            })))
        }
        None => internal_err!(
            "Can't compute cast predicate preimage for source type {} target type {} literal {:?}",
            source_type,
            target_type,
            lit_value
        ),
    }
}

pub(super) fn supports_cast_predicate_for_binary(
    info: &SimplifyContext,
    expr: &Expr,
    op: Operator,
    literal: &Expr,
) -> bool {
    if !matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    ) {
        return false;
    }

    let Some((inner_expr, target_type, is_try_cast)) = cast_input_and_type_ref(expr)
    else {
        return false;
    };
    let Expr::Literal(lit_value, _) = literal else {
        return false;
    };
    let Ok(source_type) = info.get_data_type(inner_expr) else {
        return false;
    };

    // A comparison rewrite can turn a TRY_CAST NULL into a Boolean for values
    // outside the target type's range.
    if is_try_cast
        && datafusion_expr_common::casts::try_cast_comparison_can_lose_null(
            &source_type,
            target_type,
        )
    {
        return false;
    }

    let Ok(preimage) = cast_predicate_preimage(&source_type, target_type, op, lit_value)
    else {
        return false;
    };
    // Volatile expressions cannot be duplicated.
    preimage.is_some_and(|p| !(p.duplicates_input(op) && inner_expr.is_volatile()))
}

pub(super) fn supports_cast_predicate_for_inlist(
    info: &SimplifyContext,
    expr: &Expr,
    list: &[Expr],
) -> bool {
    let Some((inner_expr, target_type, is_try_cast)) = cast_input_and_type_ref(expr)
    else {
        return false;
    };
    let Ok(source_type) = info.get_data_type(inner_expr) else {
        return false;
    };

    if is_try_cast
        && datafusion_expr_common::casts::try_cast_comparison_can_lose_null(
            &source_type,
            target_type,
        )
    {
        return false;
    }

    // IN-list rewrites only support singleton exact cast preimages. They do
    // not use range preimages (for example timestamp precision narrowing) or
    // binary-operator-only special cases such as integer-to-string equality.
    list.iter().all(|right| match right {
        Expr::Literal(lit_val, _) => {
            exact_preimage_cast(&source_type, target_type, lit_val).is_some()
        }
        _ => false,
    })
}

pub(super) fn rewrite_cast_predicate_for_inlist(
    info: &SimplifyContext,
    expr: Expr,
    list: Vec<Expr>,
    negated: bool,
) -> Result<Transformed<Expr>> {
    let Some((inner_expr, target_type)) = cast_input_and_type(expr) else {
        return internal_err!("Expect cast expr");
    };
    let source_type = info.get_data_type(&inner_expr)?;

    let list = list
        .into_iter()
        .map(|right| match right {
            Expr::Literal(lit_value, _) => {
                let Some(value) =
                    exact_preimage_cast(&source_type, &target_type, &lit_value)
                else {
                    return internal_err!(
                        "Can't cast the list expr {:?} to type {}",
                        lit_value,
                        &source_type
                    );
                };
                Ok(lit(value))
            }
            other_expr => internal_err!(
                "Only support literal expr to optimize, but the expr is {:?}",
                &other_expr
            ),
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Transformed::yes(Expr::InList(InList {
        expr: inner_expr,
        list,
        negated,
    })))
}

fn cast_input_and_type(cast_expr: Expr) -> Option<(Box<Expr>, DataType)> {
    match cast_expr {
        Expr::TryCast(TryCast { expr, field }) | Expr::Cast(Cast { expr, field }) => {
            Some((expr, field.data_type().clone()))
        }
        _ => None,
    }
}

fn cast_input_and_type_ref(cast_expr: &Expr) -> Option<(&Expr, &DataType, bool)> {
    match cast_expr {
        Expr::TryCast(TryCast { expr, field }) => {
            Some((expr.as_ref(), field.data_type(), true))
        }
        Expr::Cast(Cast { expr, field }) => {
            Some((expr.as_ref(), field.data_type(), false))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::simplify_expressions::ExprSimplifier;
    use arrow::datatypes::{Field, TimeUnit};
    use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
    use datafusion_expr::simplify::SimplifyContext;
    use datafusion_expr::{binary_expr, cast, col, in_list, try_cast};

    #[test]
    fn test_exact_preimage_cast_unwrap() {
        let schema = expr_test_schema();

        let expr = cast(col("c1"), DataType::Int64).gt(lit(10_i64));
        let expected = col("c1").gt(lit(10_i32));
        assert_eq!(optimize_test(expr, &schema), expected);

        let expr = lit(10_i64).lt(cast(col("c1"), DataType::Int64));
        let expected = col("c1").gt(lit(10_i32));
        assert_eq!(optimize_test(expr, &schema), expected);
    }

    #[test]
    fn test_cast_predicate_string_integer_round_trip() {
        let schema = expr_test_schema();

        let expr = cast(col("c1"), DataType::Utf8).eq(lit("123"));
        let expected = col("c1").eq(lit(123_i32));
        assert_eq!(optimize_test(expr, &schema), expected);

        let expr = cast(col("c1"), DataType::Utf8).eq(lit("0123"));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);
    }

    #[test]
    fn test_cast_predicate_inlist_exact_unwrap() {
        let schema = expr_test_schema();

        let expr = in_list(
            cast(col("c1"), DataType::Int64),
            vec![lit(0_i64), lit(1_i64), lit(2_i64), lit(3_i64), lit(4_i64)],
            false,
        );
        let expected = in_list(
            col("c1"),
            vec![lit(0_i32), lit(1_i32), lit(2_i32), lit(3_i32), lit(4_i32)],
            false,
        );

        assert_eq!(optimize_test(expr, &schema), expected);
    }

    #[test]
    fn test_no_unwrap_date64_to_date32_narrowing() {
        let schema = Arc::new(
            DFSchema::from_unqualified_fields(
                vec![Field::new("d64", DataType::Date64, false)].into(),
                HashMap::new(),
            )
            .unwrap(),
        );
        let expr =
            cast(col("d64"), DataType::Date32).eq(lit(ScalarValue::Date32(Some(20089))));

        assert_eq!(optimize_test(expr.clone(), &schema), expr);
    }

    #[test]
    fn test_cast_preimage_timestamp_precision_narrowing_eq() {
        let schema = expr_test_schema();

        let expr =
            cast(col("ts_nano"), timestamp_millis_type()).eq(lit_timestamp_millis(1000));
        let expected = col("ts_nano")
            .gt_eq(lit_timestamp_nano(1_000_000_000))
            .and(col("ts_nano").lt(lit_timestamp_nano(1_001_000_000)));
        assert_eq!(optimize_test(expr, &schema), expected);

        let expr =
            cast(col("ts_nano"), timestamp_millis_type()).eq(lit_timestamp_millis(0));
        let expected = col("ts_nano")
            .gt_eq(lit_timestamp_nano(-999_999))
            .and(col("ts_nano").lt(lit_timestamp_nano(1_000_000)));
        assert_eq!(optimize_test(expr, &schema), expected);

        let expr =
            cast(col("ts_nano"), timestamp_millis_type()).eq(lit_timestamp_millis(-1));
        let expected = col("ts_nano")
            .gt_eq(lit_timestamp_nano(-1_999_999))
            .and(col("ts_nano").lt(lit_timestamp_nano(-999_999)));
        assert_eq!(optimize_test(expr, &schema), expected);
    }

    #[test]
    fn test_cast_preimage_timestamp_precision_narrowing_inequality() {
        let schema = expr_test_schema();

        for (op, lit_ms, expected) in [
            (
                Operator::Gt,
                1000,
                col("ts_nano").gt_eq(lit_timestamp_nano(1_001_000_000)),
            ),
            (
                Operator::LtEq,
                -1,
                col("ts_nano").lt(lit_timestamp_nano(-999_999)),
            ),
            (
                Operator::Lt,
                0,
                col("ts_nano").lt(lit_timestamp_nano(-999_999)),
            ),
            (
                Operator::LtEq,
                0,
                col("ts_nano").lt(lit_timestamp_nano(1_000_000)),
            ),
            (
                Operator::Gt,
                0,
                col("ts_nano").gt_eq(lit_timestamp_nano(1_000_000)),
            ),
            (
                Operator::GtEq,
                0,
                col("ts_nano").gt_eq(lit_timestamp_nano(-999_999)),
            ),
            (
                Operator::NotEq,
                0,
                col("ts_nano")
                    .lt(lit_timestamp_nano(-999_999))
                    .or(col("ts_nano").gt_eq(lit_timestamp_nano(1_000_000))),
            ),
        ] {
            let expr = binary_expr(
                cast(col("ts_nano"), timestamp_millis_type()),
                op,
                lit_timestamp_millis(lit_ms),
            );
            assert_eq!(optimize_test(expr, &schema), expected);
        }
    }

    #[test]
    fn test_cast_preimage_timestamp_precision_narrowing_distinctness() {
        let schema = expr_test_schema();

        for (op, expected) in [
            (
                Operator::IsNotDistinctFrom,
                col("ts_nano")
                    .gt_eq(lit_timestamp_nano(-999_999))
                    .and(col("ts_nano").lt(lit_timestamp_nano(1_000_000))),
            ),
            (
                Operator::IsDistinctFrom,
                col("ts_nano")
                    .lt(lit_timestamp_nano(-999_999))
                    .or(col("ts_nano").gt_eq(lit_timestamp_nano(1_000_000))),
            ),
        ] {
            let expr = binary_expr(
                cast(col("ts_nano"), timestamp_millis_type()),
                op,
                lit_timestamp_millis(0),
            );
            assert_eq!(optimize_test(expr, &schema), expected);
        }
    }

    #[test]
    fn test_cast_preimage_timestamp_widening_ordered() {
        let schema = expr_test_schema();

        let expr = cast(col("ts_milli"), timestamp_nano_type())
            .eq(lit_timestamp_nano(123_000_000));
        let expected = col("ts_milli").eq(lit_timestamp_millis(123));
        assert_eq!(optimize_test(expr, &schema), expected);

        // A non-aligned widening literal maps from no source value, so only
        // ordered comparisons are rewritten, and the bound lands on the first
        // source value above the literal: `Gt`/`GtEq` become `GtEq` and
        // `Lt`/`LtEq` become `Lt` against `floor + 1`.
        for (literal, ceil) in [(123_456_789, 124), (-123_456_789, -123)] {
            for (op, expected_op) in [
                (Operator::GtEq, Operator::GtEq),
                (Operator::Gt, Operator::GtEq),
                (Operator::Lt, Operator::Lt),
                (Operator::LtEq, Operator::Lt),
            ] {
                let expr = binary_expr(
                    cast(col("ts_milli"), timestamp_nano_type()),
                    op,
                    lit_timestamp_nano(literal),
                );
                let expected =
                    binary_expr(col("ts_milli"), expected_op, lit_timestamp_millis(ceil));
                assert_eq!(optimize_test(expr, &schema), expected);
            }
        }

        let expr = cast(col("ts_milli"), timestamp_nano_type())
            .gt_eq(lit_timestamp_nano(123_000_000));
        let expected = col("ts_milli").gt_eq(lit_timestamp_millis(123));
        assert_eq!(optimize_test(expr, &schema), expected);

        let expr = try_cast(col("ts_milli"), timestamp_nano_type())
            .gt_eq(lit_timestamp_nano(123_456_789));
        let expected = col("ts_milli").gt_eq(lit_timestamp_millis(124));
        assert_eq!(optimize_test(expr, &schema), expected);

        let expr = cast(col("ts_milli"), timestamp_nano_type())
            .eq(lit_timestamp_nano(123_456_789));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        let expr = in_list(
            cast(col("ts_milli"), timestamp_nano_type()),
            vec![
                lit_timestamp_nano(123_456_789),
                lit_timestamp_nano(987_654_321),
            ],
            false,
        );
        assert_eq!(optimize_test(expr.clone(), &schema), expr);
    }

    #[test]
    fn test_try_cast_timestamp_widening_overflow_kept() {
        let schema = expr_test_schema();
        let expr = try_cast(col("ts_milli"), timestamp_nano_type())
            .gt(lit_timestamp_nano(1_000_000_000));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        let expr = lit_timestamp_nano(1_000_000_000)
            .lt(try_cast(col("ts_milli"), timestamp_nano_type()));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        let expr = in_list(
            try_cast(col("ts_milli"), timestamp_nano_type()),
            vec![lit_timestamp_nano(1_000_000_000)],
            false,
        );
        let optimized = optimize_test(expr, &schema);
        assert!(matches!(optimized, Expr::BinaryExpr(_)));
        assert!(matches!(
            optimized,
            Expr::BinaryExpr(BinaryExpr { left, .. })
                if matches!(*left, Expr::TryCast(_))
        ));
    }

    #[test]
    fn test_try_cast_decimal_overflow_kept() {
        let schema = expr_test_schema();
        let target_type = DataType::Decimal128(10, 2);
        let literal = lit(ScalarValue::Decimal128(Some(400), 10, 2));
        let expr = try_cast(col("c2"), target_type.clone()).gt(literal.clone());
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        let expr = literal.lt(try_cast(col("c2"), target_type));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);
    }

    #[test]
    fn test_cast_preimage_timestamp_widening_literal_left_ordered() {
        let schema = expr_test_schema();

        for (op, expected_op) in [
            (Operator::Lt, Operator::GtEq),
            (Operator::LtEq, Operator::GtEq),
            (Operator::Gt, Operator::Lt),
            (Operator::GtEq, Operator::Lt),
        ] {
            let expr = binary_expr(
                lit_timestamp_nano(123_456_789),
                op,
                cast(col("ts_milli"), timestamp_nano_type()),
            );
            let expected =
                binary_expr(col("ts_milli"), expected_op, lit_timestamp_millis(124));
            assert_eq!(optimize_test(expr, &schema), expected);
        }

        let expr = binary_expr(
            lit_timestamp_nano(-123_456_789),
            Operator::GtEq,
            try_cast(col("ts_milli"), timestamp_nano_type()),
        );
        let expected = col("ts_milli").lt(lit_timestamp_millis(-123));
        assert_eq!(optimize_test(expr, &schema), expected);
    }

    #[test]
    fn test_cast_preimage_timestamp_dictionary_and_naive_aware() {
        let dictionary = |data_type: DataType| {
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(data_type))
        };
        let dict_scalar = |value: ScalarValue| {
            ScalarValue::Dictionary(Box::new(DataType::Int32), Box::new(value))
        };
        let source_tz: Option<Arc<str>> = Some("+05:30".into());
        let schema = Arc::new(
            DFSchema::from_unqualified_fields(
                vec![
                    Field::new(
                        "ts_dict",
                        dictionary(DataType::Timestamp(
                            TimeUnit::Nanosecond,
                            source_tz.clone(),
                        )),
                        false,
                    ),
                    Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        false,
                    ),
                ]
                .into(),
                HashMap::new(),
            )
            .unwrap(),
        );

        // Narrowing a dictionary-wrapped source keeps the source dictionary key,
        // unit and timezone on both bounds. The literal is already in the target
        // unit and timezone, as SQL coercion produces.
        let expr = cast(
            col("ts_dict"),
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        )
        .eq(lit(ScalarValue::TimestampMillisecond(
            Some(1000),
            Some("UTC".into()),
        )));
        let expected =
            col("ts_dict")
                .gt_eq(lit(dict_scalar(ScalarValue::TimestampNanosecond(
                    Some(1_000_000_000),
                    source_tz.clone(),
                ))))
                .and(col("ts_dict").lt(lit(dict_scalar(
                    ScalarValue::TimestampNanosecond(Some(1_001_000_000), source_tz),
                ))));
        assert_eq!(optimize_test(expr, &schema), expected);

        // Naive -> timezone-aware casts stay in place for exact, narrowing and
        // IN-list shapes: Arrow reads the naive value as local wall-clock time in
        // the target timezone and shifts it to UTC, which the unit arithmetic does
        // not model.
        let aware_type = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let aware_literal = ScalarValue::TimestampNanosecond(Some(0), Some("UTC".into()));
        let expr = cast(col("ts"), aware_type.clone()).eq(lit(aware_literal.clone()));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        let expr = cast(col("ts"), aware_type.clone()).gt(lit(aware_literal.clone()));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        let expr = in_list(
            cast(col("ts"), aware_type),
            vec![
                lit(aware_literal.clone()),
                lit(ScalarValue::TimestampNanosecond(
                    Some(1_000_000_000),
                    Some("UTC".into()),
                )),
            ],
            false,
        );
        assert_eq!(optimize_test(expr.clone(), &schema), expr);
    }

    #[test]
    fn test_cast_preimage_timestamp_literal_left_range() {
        let schema = expr_test_schema();

        for (op, expected) in [
            (
                Operator::Lt,
                col("ts_nano").gt_eq(lit_timestamp_nano(1_001_000_000)),
            ),
            (
                Operator::LtEq,
                col("ts_nano").gt_eq(lit_timestamp_nano(1_000_000_000)),
            ),
            (
                Operator::Gt,
                col("ts_nano").lt(lit_timestamp_nano(1_000_000_000)),
            ),
            (
                Operator::Eq,
                col("ts_nano")
                    .gt_eq(lit_timestamp_nano(1_000_000_000))
                    .and(col("ts_nano").lt(lit_timestamp_nano(1_001_000_000))),
            ),
        ] {
            let expr = binary_expr(
                lit_timestamp_millis(1000),
                op,
                cast(col("ts_nano"), timestamp_millis_type()),
            );
            assert_eq!(optimize_test(expr, &schema), expected);
        }
    }

    #[test]
    fn test_cast_predicate_unsafe_narrowing_kept() {
        let schema = expr_test_schema();

        // CAST(c2 AS Int32) = 5  — should NOT be unwrapped because
        // Int64→Int32 is narrowing (blocked by the family gate).
        let expr = cast(col("c2"), DataType::Int32).eq(lit(5_i32));
        assert_eq!(optimize_test(expr.clone(), &schema), expr);

        // CAST(c1 AS Int64) = 5  — should still be unwrapped
        // (Int32→Int64 is widening, safe).
        let expr = cast(col("c1"), DataType::Int64).eq(lit(5_i64));
        let expected = col("c1").eq(lit(5_i32));
        assert_eq!(optimize_test(expr, &schema), expected);
    }

    #[test]
    fn test_cast_predicate_int_to_string_distinctness() {
        let schema = expr_test_schema();

        // CAST(c1 AS Utf8) IS NOT DISTINCT FROM '123'
        let expr = binary_expr(
            cast(col("c1"), DataType::Utf8),
            Operator::IsNotDistinctFrom,
            lit("123"),
        );
        let expected = binary_expr(col("c1"), Operator::IsNotDistinctFrom, lit(123_i32));
        assert_eq!(optimize_test(expr, &schema), expected);

        // CAST(c1 AS Utf8) IS DISTINCT FROM '0123'
        // Round-trip fails (0123 → 123 → "123" ≠ "0123"), so rewrite
        // should NOT happen.
        let expr = binary_expr(
            cast(col("c1"), DataType::Utf8),
            Operator::IsDistinctFrom,
            lit("0123"),
        );
        assert_eq!(optimize_test(expr.clone(), &schema), expr);
    }

    fn optimize_test(expr: Expr, schema: &DFSchemaRef) -> Expr {
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(Arc::clone(schema))
                .build(),
        );

        simplifier.simplify(expr).unwrap()
    }

    fn expr_test_schema() -> DFSchemaRef {
        Arc::new(
            DFSchema::from_unqualified_fields(
                vec![
                    Field::new("c1", DataType::Int32, false),
                    Field::new("c2", DataType::Int64, false),
                    Field::new("ts_milli", timestamp_millis_type(), false),
                    Field::new("ts_nano", timestamp_nano_type(), false),
                ]
                .into(),
                HashMap::new(),
            )
            .unwrap(),
        )
    }

    fn lit_timestamp_nano(ts: i64) -> Expr {
        lit(ScalarValue::TimestampNanosecond(Some(ts), None))
    }

    fn lit_timestamp_millis(ts: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(Some(ts), None))
    }

    fn timestamp_nano_type() -> DataType {
        DataType::Timestamp(TimeUnit::Nanosecond, None)
    }

    fn timestamp_millis_type() -> DataType {
        DataType::Timestamp(TimeUnit::Millisecond, None)
    }
}
