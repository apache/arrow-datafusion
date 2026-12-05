// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;

#[test]
fn test_decimal_binary_comparison_coercion() -> Result<()> {
    let input_decimal = DataType::Decimal128(20, 3);
    let input_types = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Decimal128(38, 10),
        DataType::Decimal128(20, 8),
        DataType::Null,
    ];
    let result_types = [
        DataType::Decimal128(20, 3),
        DataType::Decimal128(20, 3),
        DataType::Decimal128(20, 3),
        DataType::Decimal128(23, 3),
        DataType::Decimal128(24, 7),
        DataType::Decimal128(32, 15),
        DataType::Decimal128(38, 10),
        DataType::Decimal128(25, 8),
        DataType::Decimal128(20, 3),
    ];
    let comparison_op_types = [
        Operator::NotEq,
        Operator::Eq,
        Operator::Gt,
        Operator::GtEq,
        Operator::Lt,
        Operator::LtEq,
    ];
    for (i, input_type) in input_types.iter().enumerate() {
        let expect_type = &result_types[i];
        for op in comparison_op_types {
            let (lhs, rhs) = BinaryTypeCoercer::new(&input_decimal, &op, input_type)
                .get_input_types()?;
            assert_eq!(expect_type, &lhs);
            assert_eq!(expect_type, &rhs);
        }
    }
    // negative test
    let result_type =
        BinaryTypeCoercer::new(&input_decimal, &Operator::Eq, &DataType::Boolean)
            .get_input_types();
    assert!(result_type.is_err());
    Ok(())
}

#[test]
fn test_like_coercion() {
    // string coerce to strings
    test_like_rule!(DataType::Utf8, DataType::Utf8, Some(DataType::Utf8));
    test_like_rule!(
        DataType::LargeUtf8,
        DataType::Utf8,
        Some(DataType::LargeUtf8)
    );
    test_like_rule!(
        DataType::Utf8,
        DataType::LargeUtf8,
        Some(DataType::LargeUtf8)
    );
    test_like_rule!(
        DataType::LargeUtf8,
        DataType::LargeUtf8,
        Some(DataType::LargeUtf8)
    );

    // Also coerce binary to strings
    test_like_rule!(DataType::Binary, DataType::Utf8, Some(DataType::Utf8));
    test_like_rule!(
        DataType::LargeBinary,
        DataType::Utf8,
        Some(DataType::LargeUtf8)
    );
    test_like_rule!(
        DataType::Binary,
        DataType::LargeUtf8,
        Some(DataType::LargeUtf8)
    );
    test_like_rule!(
        DataType::LargeBinary,
        DataType::LargeUtf8,
        Some(DataType::LargeUtf8)
    );
}

#[test]
fn test_type_coercion() -> Result<()> {
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Date32,
        Operator::Eq,
        DataType::Date32
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Date64,
        Operator::Lt,
        DataType::Date64
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Time32(Second),
        Operator::Eq,
        DataType::Time32(Second)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Time32(Millisecond),
        Operator::Eq,
        DataType::Time32(Millisecond)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Time64(Microsecond),
        Operator::Eq,
        DataType::Time64(Microsecond)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Time64(Nanosecond),
        Operator::Eq,
        DataType::Time64(Nanosecond)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Timestamp(Second, None),
        Operator::Lt,
        DataType::Timestamp(Nanosecond, None)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Timestamp(Millisecond, None),
        Operator::Lt,
        DataType::Timestamp(Nanosecond, None)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Timestamp(Microsecond, None),
        Operator::Lt,
        DataType::Timestamp(Nanosecond, None)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Timestamp(Nanosecond, None),
        Operator::Lt,
        DataType::Timestamp(Nanosecond, None)
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8,
        Operator::RegexMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8View,
        Operator::RegexMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8,
        Operator::RegexMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8View,
        Operator::RegexMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8,
        Operator::RegexNotMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8,
        Operator::RegexNotMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8View,
        Operator::RegexNotMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8View,
        Operator::RegexNotMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8,
        Operator::RegexNotIMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8,
        Operator::RegexNotIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8View,
        Operator::RegexNotIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8View,
        Operator::RegexNotIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8,
        Operator::RegexMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8View,
        Operator::RegexMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8,
        Operator::RegexMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8View,
        Operator::RegexMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8,
        Operator::RegexIMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8,
        Operator::RegexIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8View,
        Operator::RegexIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8View,
        Operator::RegexIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8,
        Operator::RegexNotMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8View,
        Operator::RegexNotMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8,
        Operator::RegexNotMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8View,
        Operator::RegexNotMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8,
        Operator::RegexNotIMatch,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8,
        Operator::RegexNotIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        DataType::Utf8View,
        Operator::RegexNotIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Dictionary(DataType::Int32.into(), DataType::Utf8View.into()),
        DataType::Utf8View,
        Operator::RegexNotIMatch,
        DataType::Utf8View
    );
    test_coercion_binary_rule!(
        DataType::Int16,
        DataType::Int64,
        Operator::BitwiseAnd,
        DataType::Int64
    );
    test_coercion_binary_rule!(
        DataType::UInt64,
        DataType::UInt64,
        Operator::BitwiseAnd,
        DataType::UInt64
    );
    test_coercion_binary_rule!(
        DataType::Int8,
        DataType::UInt32,
        Operator::BitwiseAnd,
        DataType::Int64
    );
    test_coercion_binary_rule!(
        DataType::UInt32,
        DataType::Int32,
        Operator::BitwiseAnd,
        DataType::Int64
    );
    test_coercion_binary_rule!(
        DataType::UInt16,
        DataType::Int16,
        Operator::BitwiseAnd,
        DataType::Int32
    );
    test_coercion_binary_rule!(
        DataType::UInt32,
        DataType::UInt32,
        Operator::BitwiseAnd,
        DataType::UInt32
    );
    test_coercion_binary_rule!(
        DataType::UInt16,
        DataType::UInt32,
        Operator::BitwiseAnd,
        DataType::UInt32
    );
    Ok(())
}

#[test]
fn test_type_coercion_compare() -> Result<()> {
    // boolean
    test_coercion_binary_rule!(
        DataType::Boolean,
        DataType::Boolean,
        Operator::Eq,
        DataType::Boolean
    );
    // float
    test_coercion_binary_rule!(
        DataType::Float16,
        DataType::Int64,
        Operator::Eq,
        DataType::Float16
    );
    test_coercion_binary_rule!(
        DataType::Float16,
        DataType::Float64,
        Operator::Eq,
        DataType::Float64
    );
    test_coercion_binary_rule!(
        DataType::Float32,
        DataType::Int64,
        Operator::Eq,
        DataType::Float32
    );
    test_coercion_binary_rule!(
        DataType::Float32,
        DataType::Float64,
        Operator::GtEq,
        DataType::Float64
    );
    // signed integer
    test_coercion_binary_rule!(
        DataType::Int8,
        DataType::Int32,
        Operator::LtEq,
        DataType::Int32
    );
    test_coercion_binary_rule!(
        DataType::Int64,
        DataType::Int32,
        Operator::LtEq,
        DataType::Int64
    );
    // unsigned integer
    test_coercion_binary_rule!(
        DataType::UInt32,
        DataType::UInt8,
        Operator::Gt,
        DataType::UInt32
    );
    test_coercion_binary_rule!(
        DataType::UInt64,
        DataType::UInt8,
        Operator::Eq,
        DataType::UInt64
    );
    test_coercion_binary_rule!(
        DataType::UInt64,
        DataType::Int64,
        Operator::Eq,
        DataType::Decimal128(20, 0)
    );
    // numeric/decimal
    test_coercion_binary_rule!(
        DataType::Int64,
        DataType::Decimal128(10, 0),
        Operator::Eq,
        DataType::Decimal128(20, 0)
    );
    test_coercion_binary_rule!(
        DataType::Int64,
        DataType::Decimal128(10, 2),
        Operator::Lt,
        DataType::Decimal128(22, 2)
    );
    test_coercion_binary_rule!(
        DataType::Float64,
        DataType::Decimal128(10, 3),
        Operator::Gt,
        DataType::Decimal128(30, 15)
    );
    test_coercion_binary_rule!(
        DataType::Int64,
        DataType::Decimal128(10, 0),
        Operator::Eq,
        DataType::Decimal128(20, 0)
    );
    test_coercion_binary_rule!(
        DataType::Decimal128(14, 2),
        DataType::Decimal128(10, 3),
        Operator::GtEq,
        DataType::Decimal128(15, 3)
    );
    test_coercion_binary_rule!(
        DataType::UInt64,
        DataType::Decimal128(20, 0),
        Operator::Eq,
        DataType::Decimal128(20, 0)
    );

    // Binary
    test_coercion_binary_rule!(
        DataType::Binary,
        DataType::Binary,
        Operator::Eq,
        DataType::Binary
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Binary,
        Operator::Eq,
        DataType::Binary
    );
    test_coercion_binary_rule!(
        DataType::Binary,
        DataType::Utf8,
        Operator::Eq,
        DataType::Binary
    );

    // LargeBinary
    test_coercion_binary_rule!(
        DataType::LargeBinary,
        DataType::LargeBinary,
        Operator::Eq,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::Binary,
        DataType::LargeBinary,
        Operator::Eq,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::LargeBinary,
        DataType::Binary,
        Operator::Eq,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::LargeBinary,
        Operator::Eq,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::LargeBinary,
        DataType::Utf8,
        Operator::Eq,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::LargeUtf8,
        DataType::LargeBinary,
        Operator::Eq,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::LargeBinary,
        DataType::LargeUtf8,
        Operator::Eq,
        DataType::LargeBinary
    );

    // Timestamps
    let utc: Option<Arc<str>> = Some("UTC".into());
    test_coercion_binary_rule!(
        DataType::Timestamp(Second, utc.clone()),
        DataType::Timestamp(Second, utc.clone()),
        Operator::Eq,
        DataType::Timestamp(Second, utc.clone())
    );
    test_coercion_binary_rule!(
        DataType::Timestamp(Second, utc.clone()),
        DataType::Timestamp(Second, Some("Europe/Brussels".into())),
        Operator::Eq,
        DataType::Timestamp(Second, utc.clone())
    );
    test_coercion_binary_rule!(
        DataType::Timestamp(Second, Some("America/New_York".into())),
        DataType::Timestamp(Second, Some("Europe/Brussels".into())),
        Operator::Eq,
        DataType::Timestamp(Second, Some("America/New_York".into()))
    );
    test_coercion_binary_rule!(
        DataType::Timestamp(Second, Some("Europe/Brussels".into())),
        DataType::Timestamp(Second, utc),
        Operator::Eq,
        DataType::Timestamp(Second, Some("Europe/Brussels".into()))
    );
    test_coercion_binary_rule!(
        DataType::Timestamp(Second, None),
        DataType::Timestamp(Millisecond, None),
        Operator::Eq,
        DataType::Timestamp(Millisecond, None)
    );
    test_coercion_binary_rule!(
        DataType::Timestamp(Second, Some("America/New_York".into())),
        DataType::Timestamp(Nanosecond, Some("Europe/Brussels".into())),
        Operator::Lt,
        DataType::Timestamp(Nanosecond, Some("America/New_York".into()))
    );
    test_coercion_binary_rule!(
        DataType::Timestamp(Microsecond, None),
        DataType::Timestamp(Nanosecond, None),
        Operator::GtEq,
        DataType::Timestamp(Nanosecond, None)
    );

    // list
    let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
    test_coercion_binary_rule!(
        DataType::List(Arc::clone(&inner_field)),
        DataType::List(Arc::clone(&inner_field)),
        Operator::Eq,
        DataType::List(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::List(Arc::clone(&inner_field)),
        DataType::LargeList(Arc::clone(&inner_field)),
        Operator::Eq,
        DataType::LargeList(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::LargeList(Arc::clone(&inner_field)),
        DataType::List(Arc::clone(&inner_field)),
        Operator::Eq,
        DataType::LargeList(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::LargeList(Arc::clone(&inner_field)),
        DataType::LargeList(Arc::clone(&inner_field)),
        Operator::Eq,
        DataType::LargeList(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeList(Arc::clone(&inner_field), 10),
        DataType::FixedSizeList(Arc::clone(&inner_field), 10),
        Operator::Eq,
        DataType::FixedSizeList(Arc::clone(&inner_field), 10)
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeList(Arc::clone(&inner_field), 10),
        DataType::LargeList(Arc::clone(&inner_field)),
        Operator::Eq,
        DataType::LargeList(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::LargeList(Arc::clone(&inner_field)),
        DataType::FixedSizeList(Arc::clone(&inner_field), 10),
        Operator::Eq,
        DataType::LargeList(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::List(Arc::clone(&inner_field)),
        DataType::FixedSizeList(Arc::clone(&inner_field), 10),
        Operator::Eq,
        DataType::List(Arc::clone(&inner_field))
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeList(Arc::clone(&inner_field), 10),
        DataType::List(Arc::clone(&inner_field)),
        Operator::Eq,
        DataType::List(Arc::clone(&inner_field))
    );

    let inner_timestamp_field = Arc::new(Field::new_list_field(
        DataType::Timestamp(Microsecond, None),
        true,
    ));
    let result_type = BinaryTypeCoercer::new(
        &DataType::List(Arc::clone(&inner_field)),
        &Operator::Eq,
        &DataType::List(Arc::clone(&inner_timestamp_field)),
    )
    .get_input_types();
    assert!(result_type.is_err());

    Ok(())
}

#[test]
fn test_list_coercion() {
    let lhs_type = DataType::List(Arc::new(Field::new("lhs", DataType::Int8, false)));

    let rhs_type = DataType::List(Arc::new(Field::new("rhs", DataType::Int64, true)));

    let coerced_type = list_coercion(&lhs_type, &rhs_type, comparison_coercion).unwrap();
    assert_eq!(
        coerced_type,
        DataType::List(Arc::new(Field::new("lhs", DataType::Int64, true)))
    );
}

#[test]
fn test_map_coercion() -> Result<()> {
    let lhs = Field::new_map(
        "lhs",
        "entries",
        Arc::new(Field::new("keys", DataType::Utf8, false)),
        Arc::new(Field::new("values", DataType::LargeUtf8, false)),
        true,
        false,
    );
    let rhs = Field::new_map(
        "rhs",
        "kvp",
        Arc::new(Field::new("k", DataType::Utf8, false)),
        Arc::new(Field::new("v", DataType::Utf8, true)),
        false,
        true,
    );

    let expected = Field::new_map(
        "expected",
        "entries",
        Arc::new(Field::new("keys", DataType::Utf8, false)),
        Arc::new(Field::new("values", DataType::LargeUtf8, true)),
        false,
        true,
    );

    test_coercion_binary_rule!(
        lhs.data_type(),
        rhs.data_type(),
        Operator::Eq,
        expected.data_type().clone()
    );
    Ok(())
}

#[test]
fn test_decimal_cross_variant_comparison_coercion() -> Result<()> {
    let test_cases = [
        // (lhs, rhs, expected_result)
        (
            DataType::Decimal32(5, 2),
            DataType::Decimal64(10, 3),
            DataType::Decimal64(10, 3),
        ),
        (
            DataType::Decimal32(7, 1),
            DataType::Decimal128(15, 4),
            DataType::Decimal128(15, 4),
        ),
        (
            DataType::Decimal32(9, 0),
            DataType::Decimal256(20, 5),
            DataType::Decimal256(20, 5),
        ),
        (
            DataType::Decimal64(12, 3),
            DataType::Decimal128(18, 2),
            DataType::Decimal128(19, 3),
        ),
        (
            DataType::Decimal64(15, 4),
            DataType::Decimal256(25, 6),
            DataType::Decimal256(25, 6),
        ),
        (
            DataType::Decimal128(20, 5),
            DataType::Decimal256(30, 8),
            DataType::Decimal256(30, 8),
        ),
        // Reverse order cases
        (
            DataType::Decimal64(10, 3),
            DataType::Decimal32(5, 2),
            DataType::Decimal64(10, 3),
        ),
        (
            DataType::Decimal128(15, 4),
            DataType::Decimal32(7, 1),
            DataType::Decimal128(15, 4),
        ),
        (
            DataType::Decimal256(20, 5),
            DataType::Decimal32(9, 0),
            DataType::Decimal256(20, 5),
        ),
        (
            DataType::Decimal128(18, 2),
            DataType::Decimal64(12, 3),
            DataType::Decimal128(19, 3),
        ),
        (
            DataType::Decimal256(25, 6),
            DataType::Decimal64(15, 4),
            DataType::Decimal256(25, 6),
        ),
        (
            DataType::Decimal256(30, 8),
            DataType::Decimal128(20, 5),
            DataType::Decimal256(30, 8),
        ),
    ];

    let comparison_op_types = [
        Operator::NotEq,
        Operator::Eq,
        Operator::Gt,
        Operator::GtEq,
        Operator::Lt,
        Operator::LtEq,
    ];

    for (lhs_type, rhs_type, expected_type) in test_cases {
        for op in comparison_op_types {
            let (lhs, rhs) =
                BinaryTypeCoercer::new(&lhs_type, &op, &rhs_type).get_input_types()?;
            assert_eq!(
                expected_type, lhs,
                "Coercion of type {lhs_type:?} with {rhs_type:?} resulted in unexpected type: {lhs:?}"
            );
            assert_eq!(
                expected_type, rhs,
                "Coercion of type {rhs_type:?} with {lhs_type:?} resulted in unexpected type: {rhs:?}"
            );
        }
    }

    Ok(())
}

/// Tests that `comparison_coercion` prefers the numeric type when one side is
/// numeric and the other is a string (e.g., `numeric_col < '123'`).
#[test]
fn test_comparison_coercion_prefers_numeric() {
    assert_eq!(
        comparison_coercion(&DataType::Int32, &DataType::Utf8),
        Some(DataType::Int32)
    );
    assert_eq!(
        comparison_coercion(&DataType::Utf8, &DataType::Int32),
        Some(DataType::Int32)
    );
    assert_eq!(
        comparison_coercion(&DataType::Utf8, &DataType::Float64),
        Some(DataType::Float64)
    );
    assert_eq!(
        comparison_coercion(&DataType::Float64, &DataType::Utf8),
        Some(DataType::Float64)
    );
    assert_eq!(
        comparison_coercion(&DataType::Int64, &DataType::LargeUtf8),
        Some(DataType::Int64)
    );
    assert_eq!(
        comparison_coercion(&DataType::Utf8View, &DataType::Int16),
        Some(DataType::Int16)
    );
    // String-string stays string
    assert_eq!(
        comparison_coercion(&DataType::Utf8, &DataType::Utf8),
        Some(DataType::Utf8)
    );
    // Numeric-numeric stays numeric
    assert_eq!(
        comparison_coercion(&DataType::Int32, &DataType::Int64),
        Some(DataType::Int64)
    );
}

/// Tests that `type_union_coercion` prefers the string type when unifying
/// numeric and string types (for UNION, CASE THEN/ELSE, etc.).
#[test]
fn test_type_union_coercion_prefers_string() {
    assert_eq!(
        type_union_coercion(&DataType::Int32, &DataType::Utf8),
        Some(DataType::Utf8)
    );
    assert_eq!(
        type_union_coercion(&DataType::Utf8, &DataType::Int32),
        Some(DataType::Utf8)
    );
    assert_eq!(
        type_union_coercion(&DataType::Float64, &DataType::Utf8),
        Some(DataType::Utf8)
    );
    assert_eq!(
        type_union_coercion(&DataType::Utf8, &DataType::Float64),
        Some(DataType::Utf8)
    );
    assert_eq!(
        type_union_coercion(&DataType::Int64, &DataType::LargeUtf8),
        Some(DataType::LargeUtf8)
    );
    assert_eq!(
        type_union_coercion(&DataType::Utf8View, &DataType::Int16),
        Some(DataType::Utf8View)
    );
    // String-string stays string
    assert_eq!(
        type_union_coercion(&DataType::Utf8, &DataType::Utf8),
        Some(DataType::Utf8)
    );
    // Numeric-numeric stays numeric
    assert_eq!(
        type_union_coercion(&DataType::Int32, &DataType::Int64),
        Some(DataType::Int64)
    );
}

#[test]
fn test_type_union_coercion_prefers_finer_timestamp_unit() {
    assert_eq!(
        type_union_coercion(
            &DataType::Timestamp(Second, None),
            &DataType::Timestamp(Millisecond, None),
        ),
        Some(DataType::Timestamp(Millisecond, None))
    );
    assert_eq!(
        type_union_resolution(&[
            DataType::Timestamp(Second, None),
            DataType::Timestamp(Nanosecond, None),
        ]),
        Some(DataType::Timestamp(Nanosecond, None))
    );
}

/// Tests that `type_union_resolution` unifies Map types by recursing into the
/// key/value types, so a Map whose value type is Null (e.g. `MAP {'k': NULL}`)
/// unifies with a concretely-typed Map in a VALUES list.
/// See <https://github.com/apache/datafusion/issues/23474>.
#[test]
fn test_type_union_resolution_map() {
    fn map_type(value_type: DataType) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", value_type, true),
                ])),
                false,
            )),
            false,
        )
    }

    // Null value type unifies with a concrete value type, in both orders
    assert_eq!(
        type_union_resolution(&[map_type(DataType::Int64), map_type(DataType::Null)]),
        Some(map_type(DataType::Int64))
    );
    assert_eq!(
        type_union_resolution(&[map_type(DataType::Null), map_type(DataType::Int64)]),
        Some(map_type(DataType::Int64))
    );

    // Numeric value types widen following the scalar rules
    assert_eq!(
        type_union_resolution(&[
            map_type(DataType::Int64),
            map_type(DataType::Null),
            map_type(DataType::Float64),
        ]),
        Some(map_type(DataType::Float64))
    );

    // Map cannot unify with a non-Map composite type
    assert_eq!(
        type_union_resolution(&[
            map_type(DataType::Int64),
            DataType::Struct(Fields::from(vec![Field::new(
                "key",
                DataType::Utf8,
                false
            )])),
        ]),
        None
    );
}

/// Tests that comparison operators coerce to numeric when comparing
/// numeric and string types.
#[test]
fn test_binary_comparison_string_numeric_coercion() -> Result<()> {
    let comparison_ops = [
        Operator::Eq,
        Operator::NotEq,
        Operator::Lt,
        Operator::LtEq,
        Operator::Gt,
        Operator::GtEq,
    ];
    for op in &comparison_ops {
        let (lhs, rhs) = BinaryTypeCoercer::new(&DataType::Int64, op, &DataType::Utf8)
            .get_input_types()?;
        assert_eq!(lhs, DataType::Int64, "Op {op}: Int64 vs Utf8 -> lhs");
        assert_eq!(rhs, DataType::Int64, "Op {op}: Int64 vs Utf8 -> rhs");

        let (lhs, rhs) = BinaryTypeCoercer::new(&DataType::Utf8, op, &DataType::Float64)
            .get_input_types()?;
        assert_eq!(lhs, DataType::Float64, "Op {op}: Utf8 vs Float64 -> lhs");
        assert_eq!(rhs, DataType::Float64, "Op {op}: Utf8 vs Float64 -> rhs");
    }
    Ok(())
}

#[test]
fn test_string_concat_coercion() -> Result<()> {
    // Binary
    test_coercion_binary_rule!(
        DataType::Binary,
        DataType::Binary,
        Operator::StringConcat,
        DataType::Binary
    );
    test_coercion_binary_rule!(
        DataType::LargeBinary,
        DataType::LargeBinary,
        Operator::StringConcat,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::BinaryView,
        DataType::BinaryView,
        Operator::StringConcat,
        DataType::BinaryView
    );
    test_coercion_binary_rule!(
        DataType::Binary,
        DataType::LargeBinary,
        Operator::StringConcat,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::BinaryView,
        DataType::Binary,
        Operator::StringConcat,
        DataType::BinaryView
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeBinary(4),
        DataType::FixedSizeBinary(16),
        Operator::StringConcat,
        DataType::FixedSizeBinary(4),
        DataType::FixedSizeBinary(16)
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeBinary(4),
        DataType::LargeBinary,
        Operator::StringConcat,
        DataType::LargeBinary
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeBinary(4),
        DataType::BinaryView,
        Operator::StringConcat,
        DataType::BinaryView
    );

    // String
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Utf8,
        Operator::StringConcat,
        DataType::Utf8
    );
    test_coercion_binary_rule!(
        DataType::LargeUtf8,
        DataType::LargeUtf8,
        Operator::StringConcat,
        DataType::LargeUtf8
    );
    test_coercion_binary_rule!(
        DataType::Utf8View,
        DataType::Utf8View,
        Operator::StringConcat,
        DataType::Utf8View
    );

    // Mixed string-binary
    for string_dt in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        for binary_dt in [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ] {
            test_coercion_binary_rule!(
                &binary_dt,
                &string_dt,
                Operator::StringConcat,
                string_dt
            );
            test_coercion_binary_rule!(
                &string_dt,
                &binary_dt,
                Operator::StringConcat,
                string_dt
            );
        }
    }

    // Mixed string-other
    test_coercion_binary_rule!(
        DataType::Utf8,
        DataType::Timestamp(Second, None),
        Operator::StringConcat,
        DataType::Utf8
    );

    Ok(())
}

/// `Decimal256` allows a precision and a scale of up to 76, so the required
/// precision `max(s1, s2) + max(p1 - s1, p2 - s2)` can reach 228 and the
/// intermediate `p - s` can reach 152. Neither fits in the `i8` used for
/// decimal scales, which used to panic with "attempt to add with overflow"
/// (or "attempt to subtract with overflow") in debug builds.
#[test]
fn test_decimal256_comparison_coercion_precision_overflow() -> Result<()> {
    // required precision = max(0, 52) + max(76 - 0, 76 - 52) = 128
    assert_eq!(
        comparison_coercion(&DataType::Decimal256(76, 0), &DataType::Decimal256(76, 52)),
        Some(DataType::Decimal256(76, 52))
    );

    // required precision = max(0, 76) + max(76 - 0, 76 - 76) = 152
    assert_eq!(
        comparison_coercion(&DataType::Decimal256(76, 0), &DataType::Decimal256(76, 76)),
        Some(DataType::Decimal256(76, 76))
    );

    // `p1 - s1` alone is 76 - (-76) = 152 before the sum is even computed
    assert_eq!(
        comparison_coercion(
            &DataType::Decimal256(76, -76),
            &DataType::Decimal256(76, 76)
        ),
        Some(DataType::Decimal256(76, 76))
    );

    Ok(())
}

#[test]
fn test_comparison_coercion_with_session_timezone() {
    fn ree(value_type: DataType) -> DataType {
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", value_type, false)),
        )
    }

    fn list(value_type: DataType) -> DataType {
        DataType::List(Arc::new(Field::new_list_field(value_type, true)))
    }

    fn structure(value_type: DataType) -> DataType {
        DataType::Struct(Fields::from(vec![Field::new("ts", value_type, true)]))
    }

    fn map(value_type: DataType) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", value_type, true),
                ])),
                false,
            )),
            false,
        )
    }

    let aware = DataType::Timestamp(Millisecond, Some("America/New_York".into()));
    let naive = DataType::Timestamp(Nanosecond, None);
    let session = DataType::Timestamp(Nanosecond, Some("+08:00".into()));

    // A mixed pair is read in the session timezone, at the finer unit, in
    // either operand order.
    assert_eq!(
        comparison_coercion_with_session_timezone(&aware, &naive, Some("+08:00")),
        Some(session.clone())
    );
    assert_eq!(
        comparison_coercion_with_session_timezone(&naive, &aware, Some("+08:00")),
        Some(session)
    );

    // Timestamp comparison coercion recurses through encoded and nested types.
    let session = DataType::Timestamp(Nanosecond, Some("+08:00".into()));
    let recursive_cases = [
        (
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(aware.clone())),
            naive.clone(),
            session.clone(),
        ),
        (ree(aware.clone()), naive.clone(), session.clone()),
        (
            list(aware.clone()),
            list(naive.clone()),
            list(session.clone()),
        ),
        (
            structure(aware.clone()),
            structure(naive.clone()),
            structure(session.clone()),
        ),
        (map(aware.clone()), map(naive.clone()), map(session.clone())),
    ];
    for (lhs, rhs, expected) in recursive_cases {
        assert_eq!(
            comparison_coercion_with_session_timezone(&lhs, &rhs, Some("+08:00")),
            Some(expected.clone())
        );
        assert_eq!(
            comparison_coercion_with_session_timezone(&rhs, &lhs, Some("+08:00")),
            Some(expected)
        );
        assert_eq!(
            comparison_coercion_with_session_timezone(&lhs, &rhs, None),
            comparison_coercion(&lhs, &rhs)
        );
        assert_eq!(
            comparison_coercion_with_session_timezone(&rhs, &lhs, None),
            comparison_coercion(&rhs, &lhs)
        );
    }

    // Pairs that are both aware or both naive are left to the ordinary rules.
    for (lhs, rhs) in [(&aware, &aware), (&naive, &naive)] {
        assert_eq!(
            comparison_coercion_with_session_timezone(lhs, rhs, Some("+08:00")),
            comparison_coercion(lhs, rhs)
        );
    }

    // Without a session timezone this matches `comparison_coercion` for
    // everything except the `Null` cases below.
    for (lhs, rhs) in [
        (&aware, &naive),
        (&naive, &aware),
        (&DataType::Int32, &DataType::Int64),
        (&DataType::Utf8, &DataType::Int32),
    ] {
        assert_eq!(
            comparison_coercion_with_session_timezone(lhs, rhs, None),
            comparison_coercion(lhs, rhs)
        );
    }

    // Unlike `comparison_coercion`, `Null` against a dictionary keeps the
    // dictionary encoding, because `=` does.
    let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    assert_eq!(
        comparison_coercion_with_session_timezone(&DataType::Null, &dict, None),
        Some(dict.clone())
    );
    assert_eq!(
        comparison_coercion(&DataType::Null, &dict),
        Some(DataType::Utf8)
    );
}

#[test]
fn union_variants_match_by_type_id_not_position() {
    use arrow::datatypes::{UnionFields, UnionMode};

    // Exercises `struct_field_names_match`, the guard on the
    // `equals_datatype` fast paths. Union variants are identified by type id,
    // not by listing order.
    fn struct_type(name: &str) -> DataType {
        DataType::Struct(Fields::from(vec![Field::new(name, DataType::Utf8, true)]))
    }
    fn union_type(variants: &[(i8, &str, DataType)]) -> DataType {
        DataType::Union(
            UnionFields::try_new(
                variants.iter().map(|(id, _, _)| *id),
                variants.iter().map(|(_, name, data_type)| {
                    Field::new(*name, data_type.clone(), true)
                }),
            )
            .unwrap(),
            UnionMode::Dense,
        )
    }

    // Same child types throughout, so `equals_datatype` holds for every pair
    // below and the guard is what decides.
    let foo = struct_type("foo");
    let bar = struct_type("bar");

    let ordered = union_type(&[(0, "v0", foo.clone()), (1, "v1", bar.clone())]);
    let reordered = union_type(&[(1, "v1", bar.clone()), (0, "v0", foo.clone())]);
    // Same id -> variant mapping, different listing order: a match.
    assert!(struct_field_names_match(&ordered, &reordered));

    // Positions line up by name, but the id-matched variants have swapped
    // struct names: not a match.
    let swapped_ids = union_type(&[(1, "v0", foo.clone()), (0, "v1", bar)]);
    assert!(!struct_field_names_match(&ordered, &swapped_ids));
}

/// An integer too wide for the decimal's variant used to coerce the decimal to
/// an integer and drop its fraction.
#[test]
fn test_integer_decimal_comparison_coercion() -> Result<()> {
    // 2 + max(7, 10) = 12 digits, past Decimal32's 9
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(9, 2), &DataType::Int32),
        Some(DataType::Decimal64(12, 2))
    );

    // 2 + max(7, 20) = 22, past Decimal64's 18
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(9, 2), &DataType::Int64),
        Some(DataType::Decimal128(22, 2))
    );
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(9, 2), &DataType::UInt64),
        Some(DataType::Decimal128(22, 2))
    );
    assert_eq!(
        comparison_coercion(&DataType::Decimal64(18, 2), &DataType::Int64),
        Some(DataType::Decimal128(22, 2))
    );

    // A pair whose required precision still fits leaves the variant alone
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(9, 2), &DataType::Int8),
        Some(DataType::Decimal32(9, 2))
    );
    assert_eq!(
        comparison_coercion(&DataType::Decimal64(18, 2), &DataType::Int32),
        Some(DataType::Decimal64(18, 2))
    );

    // A float that does not fit the variant still compares as a float
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(9, 2), &DataType::Float64),
        Some(DataType::Float64)
    );

    // All nine digits are after the point: 9 + max(0, 3) = 12
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(9, 9), &DataType::Int8),
        Some(DataType::Decimal64(12, 9))
    );

    // A negative scale is more integer digits: 0 + max(7, 10) = 10
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(5, -2), &DataType::Int32),
        Some(DataType::Decimal64(10, 0))
    );
    assert_eq!(
        comparison_coercion(&DataType::Decimal32(5, -2), &DataType::Int64),
        Some(DataType::Decimal128(20, 0))
    );

    Ok(())
}

/// Capping the required precision while keeping the scale leaves the integer's
/// digits no room, so a wider variant takes them.
#[test]
fn test_integer_wide_scale_decimal_comparison_coercion() -> Result<()> {
    // 38 + max(0, 10) = 48, past Decimal128's 38
    assert_eq!(
        comparison_coercion(&DataType::Int32, &DataType::Decimal128(38, 38)),
        Some(DataType::Decimal256(48, 38))
    );

    assert_eq!(
        comparison_coercion(&DataType::Int32, &DataType::Decimal128(38, 30)),
        Some(DataType::Decimal256(40, 30))
    );

    // Not just the wide ones: Int8's three digits make 38 + max(0, 3) = 41
    assert_eq!(
        comparison_coercion(&DataType::Int8, &DataType::Decimal128(38, 38)),
        Some(DataType::Decimal256(41, 38))
    );
    assert_eq!(
        comparison_coercion(&DataType::Int16, &DataType::Decimal128(38, 38)),
        Some(DataType::Decimal256(43, 38))
    );
    assert_eq!(
        comparison_coercion(&DataType::Int64, &DataType::Decimal128(38, 38)),
        Some(DataType::Decimal256(58, 38))
    );
    assert_eq!(
        comparison_coercion(&DataType::UInt64, &DataType::Decimal128(38, 38)),
        Some(DataType::Decimal256(58, 38))
    );

    // 3 + max(17, 10) = 20 fits, so the variant does not change
    assert_eq!(
        comparison_coercion(&DataType::Int32, &DataType::Decimal128(20, 3)),
        Some(DataType::Decimal128(20, 3))
    );

    // 70 + max(6, 20) = 90 is past every variant, so it is capped
    assert_eq!(
        comparison_coercion(&DataType::Decimal256(76, 70), &DataType::Int64),
        Some(DataType::Decimal256(76, 70))
    );

    // A float keeps the capped type
    assert_eq!(
        comparison_coercion(&DataType::Float64, &DataType::Decimal128(38, 38)),
        Some(DataType::Decimal128(38, 38))
    );

    Ok(())
}

#[test]
fn test_overlap_coercion() -> Result<()> {
    let int32_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let int64_field = Arc::new(Field::new_list_field(DataType::Int64, true));
    test_coercion_binary_rule!(
        DataType::List(Arc::clone(&int64_field)),
        DataType::List(Arc::clone(&int64_field)),
        Operator::Overlap,
        DataType::List(Arc::clone(&int64_field))
    );
    test_coercion_binary_rule!(
        DataType::List(Arc::clone(&int32_field)),
        DataType::LargeList(Arc::clone(&int64_field)),
        Operator::Overlap,
        DataType::LargeList(Arc::clone(&int64_field))
    );
    test_coercion_binary_rule!(
        DataType::FixedSizeList(Arc::clone(&int64_field), 2),
        DataType::List(Arc::clone(&int64_field)),
        Operator::Overlap,
        DataType::List(Arc::clone(&int64_field))
    );
    assert_eq!(
        BinaryTypeCoercer::new(
            &DataType::List(Arc::clone(&int64_field)),
            &Operator::Overlap,
            &DataType::List(Arc::clone(&int64_field))
        )
        .get_result_type()?,
        DataType::Boolean
    );

    for (lhs, rhs) in [
        (DataType::Int64, DataType::Int64),
        (DataType::Utf8, DataType::Utf8),
        (DataType::List(Arc::clone(&int64_field)), DataType::Int64),
    ] {
        assert!(
            BinaryTypeCoercer::new(&lhs, &Operator::Overlap, &rhs)
                .get_input_types()
                .is_err()
        );
    }
    Ok(())
}
