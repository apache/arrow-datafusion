// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Coercion rules for matching argument types for binary operators

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use crate::operator::Operator;

use arrow::array::{Array, new_empty_array};
use arrow::compute::can_cast_types;
use arrow::datatypes::IntervalUnit::MonthDayNano;
use arrow::datatypes::TimeUnit::*;
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL32_MAX_SCALE, DECIMAL64_MAX_PRECISION,
    DECIMAL64_MAX_SCALE, DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE,
    DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE, DataType, Field, FieldRef, Fields,
    Metadata, TimeUnit,
};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion_common::metadata::coerced_fields_metadata;
use datafusion_common::{
    Diagnostic, Result, Span, Spans, exec_datafusion_err, internal_datafusion_err,
    not_impl_err, plan_datafusion_err, plan_err,
};

/// The type signature of an instantiation of binary operator expression such as
/// `lhs + rhs`
///
/// Note this is different than [`crate::signature::Signature`] which
/// describes the type signature of a function.
struct Signature {
    /// The type to coerce the left argument to
    lhs: DataType,
    /// The type to coerce the right argument to
    rhs: DataType,
    /// The return type of the expression
    ret: DataType,
}

impl Signature {
    /// A signature where the inputs are the same type as the output
    fn uniform(t: DataType) -> Self {
        Self {
            lhs: t.clone(),
            rhs: t.clone(),
            ret: t,
        }
    }

    /// A signature where the inputs are the same type with a boolean output
    fn comparison(t: DataType) -> Self {
        Self {
            lhs: t.clone(),
            rhs: t,
            ret: DataType::Boolean,
        }
    }
}

/// Provides type information about a binary expression, coercing different
/// input types into a sensible output type.
pub struct BinaryTypeCoercer<'a> {
    lhs: &'a DataType,
    op: &'a Operator,
    rhs: &'a DataType,
    session_time_zone: Option<&'a str>,

    lhs_spans: Spans,
    op_spans: Spans,
    rhs_spans: Spans,
}

impl<'a> BinaryTypeCoercer<'a> {
    /// Creates a new [`BinaryTypeCoercer`], for reasoning about the input
    /// and output types of a binary expression.
    pub fn new(lhs: &'a DataType, op: &'a Operator, rhs: &'a DataType) -> Self {
        Self {
            lhs,
            op,
            rhs,
            session_time_zone: None,
            lhs_spans: Spans::new(),
            op_spans: Spans::new(),
            rhs_spans: Spans::new(),
        }
    }

    /// Sets the session timezone used to coerce mixed timezone-aware and
    /// timezone-naive timestamps for comparisons and subtraction.
    pub fn with_session_time_zone(mut self, session_time_zone: Option<&'a str>) -> Self {
        self.session_time_zone = session_time_zone;
        self
    }

    /// Sets the spans information for the left side of the binary expression,
    /// so better diagnostics can be provided in case of errors.
    pub fn set_lhs_spans(&mut self, spans: Spans) {
        self.lhs_spans = spans;
    }

    /// Sets the spans information for the operator of the binary expression, so
    /// better diagnostics can be provided in case of errors.
    pub fn set_op_spans(&mut self, spans: Spans) {
        self.op_spans = spans;
    }

    /// Sets the spans information for the right side of the binary expression,
    /// so better diagnostics can be provided in case of errors.
    pub fn set_rhs_spans(&mut self, spans: Spans) {
        self.rhs_spans = spans;
    }

    fn span(&self) -> Option<Span> {
        Span::union_iter(
            [self.lhs_spans.first(), self.rhs_spans.first()]
                .iter()
                .copied()
                .flatten(),
        )
    }

    /// Returns a [`Signature`] for applying `op` to arguments of type `lhs` and `rhs`
    fn signature(&'a self) -> Result<Signature> {
        // Special handling for arithmetic operations with both `lhs` and `rhs` NULL:
        // When both operands are NULL, we are providing a concrete numeric type (Int64)
        // to allow the arithmetic operation to proceed. This ensures NULL `op` NULL returns NULL
        // instead of failing during planning.
        if matches!((self.lhs, self.rhs), (DataType::Null, DataType::Null))
            && self.op.is_numerical_operators()
        {
            return Ok(Signature::uniform(DataType::Int64));
        }

        if let Some(coerced) = null_coercion(self.lhs, self.rhs) {
            // Special handling for arithmetic + null coercion:
            // For arithmetic operators on non-temporal types, we must handle the result type here using Arrow's numeric kernel.
            // This is because Arrow expects concrete numeric types, and this ensures the correct result type (e.g., for NULL + Int32, result is Int32).
            // For all other cases (including temporal arithmetic and non-arithmetic operators),
            // we can delegate to signature_inner(&coerced, &coerced), which handles the necessary logic for those operators.
            // In those cases, signature_inner is designed to work with the coerced type, even if it originated from a NULL.
            if self.op.is_numerical_operators() && !coerced.is_temporal() {
                let ret = self.get_result(&coerced, &coerced).map_err(|e| {
                    plan_datafusion_err!(
                        "Cannot get result type for arithmetic operation {coerced} {} {coerced}: {e}",
                        self.op
                    )
                })?;

                return Ok(Signature {
                    lhs: coerced.clone(),
                    rhs: coerced,
                    ret,
                });
            }
            return self.signature_inner(&coerced, &coerced);
        }
        self.signature_inner(self.lhs, self.rhs)
    }

    /// Returns the result type for arithmetic operations
    fn get_result(
        &self,
        lhs: &DataType,
        rhs: &DataType,
    ) -> arrow::error::Result<DataType> {
        use arrow::compute::kernels::numeric::*;
        let l = new_empty_array(lhs);
        let r = new_empty_array(rhs);

        let result = match self.op {
            Operator::Plus => add_wrapping(&l, &r),
            Operator::Minus => sub_wrapping(&l, &r),
            Operator::Multiply => mul_wrapping(&l, &r),
            Operator::Divide => div(&l, &r),
            Operator::Modulo => rem(&l, &r),
            _ => unreachable!(),
        };
        result.map(|x| x.data_type().clone())
    }

    fn signature_inner(&'a self, lhs: &DataType, rhs: &DataType) -> Result<Signature> {
        use Operator::*;
        use arrow::datatypes::DataType::*;
        let result = match self.op {
        Eq |
        NotEq |
        Lt |
        LtEq |
        Gt |
        GtEq |
        IsDistinctFrom |
        IsNotDistinctFrom => {
            comparison_coercion_with_session_timezone_inner(
                lhs,
                rhs,
                self.session_time_zone,
            )
            .map(Signature::comparison)
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common argument type for comparison operation {} {} {}",
                    self.lhs,
                    self.op,
                    self.rhs
                )
            })
        }
        And | Or => if matches!((lhs, rhs), (Boolean | Null, Boolean | Null)) {
            // Logical binary boolean operators can only be evaluated for
            // boolean or null arguments.
            Ok(Signature::uniform(Boolean))
        } else {
            plan_err!(
                "Cannot infer common argument type for logical boolean operation {} {} {}", self.lhs, self.op, self.rhs
            )
        }
        RegexMatch | RegexIMatch | RegexNotMatch | RegexNotIMatch => {
            regex_coercion(lhs, rhs).map(Signature::comparison).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common argument type for regex operation {} {} {}", self.lhs, self.op, self.rhs
                )
            })
        }
        LikeMatch | ILikeMatch | NotLikeMatch | NotILikeMatch => {
            regex_coercion(lhs, rhs).map(Signature::comparison).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common argument type for regex operation {} {} {}", self.lhs, self.op, self.rhs
                )
            })
        }
        BitwiseAnd | BitwiseOr | BitwiseXor | BitwiseShiftRight | BitwiseShiftLeft => {
            bitwise_coercion(lhs, rhs).map(Signature::uniform).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common type for bitwise operation {} {} {}", self.lhs, self.op, self.rhs
                )
            })
        }
        StringConcat => {
            string_concat_coercion(lhs, rhs).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common string type for string concat operation {} {} {}", self.lhs, self.op, self.rhs
                )
            })
        }
        Overlap => {
            list_coercion(lhs, rhs, comparison_coercion).map(Signature::comparison).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common array type for overlap operation {} {} {}", self.lhs, self.op, self.rhs
                )
            })
        }
        AtArrow | ArrowAt => {
            // Array contains or search (similar to LIKE) operation
            array_coercion(lhs, rhs)
                .or_else(|| like_coercion(lhs, rhs)).map(Signature::comparison).ok_or_else(|| {
                    plan_datafusion_err!(
                        "Cannot infer common argument type for operation {} {} {}", self.lhs, self.op, self.rhs
                    )
                })
        }
        AtAt => {
            // text search has similar signature to LIKE
            like_coercion(lhs, rhs).map(Signature::comparison).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common argument type for AtAt operation {} {} {}", self.lhs, self.op, self.rhs
                )
            })
        }
        Minus if is_date_minus_date(lhs, rhs) => {
            return Ok(Signature {
                lhs: lhs.clone(),
                rhs: rhs.clone(),
                ret: Int64,
            });
        }
        Plus | Minus if is_time_interval_arithmetic(lhs, rhs, self.op) => {
            // `time ± interval` yields a `time` wrapped within the 24-hour clock,
            // matching PostgreSQL and DuckDB (e.g. `time '23:30' + interval '2 hours'`
            // is `01:30:00`). The interval is normalized to `MonthDayNano`; the time
            // operand keeps its own unit and is also the result type -- mirroring
            // `timestamp/date + interval`, which preserve their unit and apply the
            // interval at that resolution. So, like `timestamp(s) + interval
            // '1 nanosecond'`, `time(s) + interval '1 nanosecond'` is a no-op rather
            // than widening the type.
            let (lhs, rhs, ret) = match (lhs, rhs) {
                (Interval(_), time) => {
                    (Interval(MonthDayNano), time.clone(), time.clone())
                }
                (time, _) => (time.clone(), Interval(MonthDayNano), time.clone()),
            };
            return Ok(Signature { lhs, rhs, ret });
        }
        Plus | Minus | Multiply | Divide | Modulo  =>  {
            // Interpret the naive operand in the session timezone when set,
            // or in the aware operand's timezone otherwise. Coerce before the
            // Arrow probe so equal units follow the same rule as different units.
            if self.op == &Minus
                && matches!(
                    (lhs, rhs),
                    (Timestamp(_, Some(_)), Timestamp(_, None))
                        | (Timestamp(_, None), Timestamp(_, Some(_)))
                )
                && let Some(coerced) = timestamp_types_with_session_timezone(
                    lhs,
                    rhs,
                    self.session_time_zone,
                )
                .map(|(lhs, _)| lhs)
                .or_else(|| temporal_coercion_strict_timezone(lhs, rhs))
            {
                let ret = self.get_result(&coerced, &coerced).map_err(|e| {
                    plan_datafusion_err!(
                        "Cannot get result type for temporal operation {coerced} {} {coerced}: {e}", self.op
                    )
                })?;
                return Ok(Signature {
                    lhs: coerced.clone(),
                    rhs: coerced,
                    ret,
                });
            }
            if let Ok(ret) = self.get_result(lhs, rhs) {

                // Temporal arithmetic, e.g. Date32 + Interval
                Ok(Signature{
                    lhs: lhs.clone(),
                    rhs: rhs.clone(),
                    ret,
                })
            } else if let Some((lhs, rhs)) = temporal_math_coercion(lhs, rhs) {
                // Temporal arithmetic, e.g. Date32 + int64, Timestamp + duration, etc
                let ret = self.get_result(&lhs, &rhs).map_err(|e| {
                    plan_datafusion_err!(
                        "Cannot get result type for temporal operation {} {} {}: {e}", self.lhs, self.op, self.rhs
                    )
                })?;
                Ok(Signature {
                    lhs,
                    rhs,
                    ret,
                })
            } else if let Some(coerced) = temporal_coercion_strict_timezone(lhs, rhs) {

                // Temporal arithmetic by first coercing to a common time representation
                // e.g. Date32 - Timestamp
                let ret = self.get_result(&coerced, &coerced).map_err(|e| {
                    plan_datafusion_err!(
                        "Cannot get result type for temporal operation {coerced} {} {coerced}: {e}", self.op
                    )
                })?;
                Ok(Signature{
                    lhs: coerced.clone(),
                    rhs: coerced,
                    ret,
                })
            } else if let Some((lhs, rhs)) = math_decimal_coercion(lhs, rhs) {
                // Decimal arithmetic, e.g. Decimal(10, 2) + Decimal(10, 0)
                let ret = self.get_result(&lhs, &rhs).map_err(|e| {
                    plan_datafusion_err!(
                        "Cannot get result type for decimal operation {} {} {}: {e}", self.lhs, self.op, self.rhs
                    )
                })?;
                Ok(Signature{
                    lhs,
                    rhs,
                    ret,
                })
            } else if let Some(numeric) = mathematics_numerical_coercion(lhs, rhs) {
                // Numeric arithmetic, e.g. Int32 + Int32
                Ok(Signature::uniform(numeric))
            } else {
                plan_err!(
                    "Cannot coerce arithmetic expression {} {} {} to valid types", self.lhs, self.op, self.rhs
                )
            }
        },
        Colon => {
            Ok(Signature { lhs: lhs.clone(), rhs: rhs.clone(), ret: lhs.clone() })
        },
        IntegerDivide | Arrow | LongArrow | HashArrow | HashLongArrow
        | HashMinus | AtQuestion | Question | QuestionAnd | QuestionPipe => {
            not_impl_err!("Operator {} is not yet supported", self.op)
        }
    };
        result.map_err(|err| {
            let diagnostic =
                Diagnostic::new_error("expressions have incompatible types", self.span())
                    .with_note(format!("has type {}", self.lhs), self.lhs_spans.first())
                    .with_note(format!("has type {}", self.rhs), self.rhs_spans.first());
            err.with_diagnostic(diagnostic)
        })
    }

    /// Returns the resulting type of a binary expression evaluating the `op` with the left and right hand types
    pub fn get_result_type(&'a self) -> Result<DataType> {
        self.signature().map(|sig| sig.ret)
    }

    /// Returns the coerced input types for a binary expression evaluating the `op` with the left and right hand types
    pub fn get_input_types(&'a self) -> Result<(DataType, DataType)> {
        self.signature().map(|sig| (sig.lhs, sig.rhs))
    }
}

/// Coerces a mixed timezone-aware and timezone-naive timestamp pair to the
/// session timezone and widens both operands to the finer of the two units.
///
/// A timezone-naive timestamp does not identify an instant on its own, so
/// comparing or subtracting it against a timezone-aware one has to read it in
/// some zone. Postgres and DuckDB read it in the session timezone.
fn timestamp_types_with_session_timezone(
    lhs: &DataType,
    rhs: &DataType,
    session_time_zone: Option<&str>,
) -> Option<(DataType, DataType)> {
    use DataType::Timestamp;

    let session_time_zone = session_time_zone?;
    let ((Timestamp(lhs_unit, Some(_)), Timestamp(rhs_unit, None))
    | (Timestamp(lhs_unit, None), Timestamp(rhs_unit, Some(_)))) = (lhs, rhs)
    else {
        return None;
    };
    let data_type = Timestamp(
        timeunit_coercion(lhs_unit, rhs_unit),
        Some(Arc::from(session_time_zone)),
    );

    Some((data_type.clone(), data_type))
}

// TODO Move the rest inside of BinaryTypeCoercer

/// Returns true if both operands are Date types (Date32 or Date64)
/// Used to detect Date - Date operations which should return Int64 (days difference)
fn is_date_minus_date(lhs: &DataType, rhs: &DataType) -> bool {
    matches!(
        (lhs, rhs),
        (DataType::Date32, DataType::Date32) | (DataType::Date64, DataType::Date64)
    )
}

/// Returns true for `time + interval`, `interval + time`, or `time - interval`.
///
/// These follow PostgreSQL/DuckDB semantics where the result is a `time` value
/// wrapped within the 24-hour clock, rather than being widened to an interval.
fn is_time_interval_arithmetic(lhs: &DataType, rhs: &DataType, op: &Operator) -> bool {
    use DataType::{Interval, Time32, Time64};
    match op {
        Operator::Plus => matches!(
            (lhs, rhs),
            (Time32(_) | Time64(_), Interval(_)) | (Interval(_), Time32(_) | Time64(_))
        ),
        // `interval - time` is not meaningful, so only `time - interval` is accepted.
        Operator::Minus => matches!((lhs, rhs), (Time32(_) | Time64(_), Interval(_))),
        _ => false,
    }
}

/// Coercion rules for mathematics operators between decimal and non-decimal types.
fn math_decimal_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<(DataType, DataType)> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Dictionary(_, value_type), _) => {
            let (value_type, rhs_type) = math_decimal_coercion(value_type, rhs_type)?;
            Some((value_type, rhs_type))
        }
        (_, Dictionary(_, value_type)) => {
            let (lhs_type, value_type) = math_decimal_coercion(lhs_type, value_type)?;
            Some((lhs_type, value_type))
        }
        (RunEndEncoded(_, field), _) => {
            let (value_type, rhs_type) =
                math_decimal_coercion(field.data_type(), rhs_type)?;
            Some((value_type, rhs_type))
        }
        (_, RunEndEncoded(_, field)) => {
            let (lhs_type, value_type) =
                math_decimal_coercion(lhs_type, field.data_type())?;
            Some((lhs_type, value_type))
        }
        (
            Null,
            Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _),
        ) => Some((rhs_type.clone(), rhs_type.clone())),
        (
            Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _),
            Null,
        ) => Some((lhs_type.clone(), lhs_type.clone())),
        (Decimal32(_, _), Decimal32(_, _))
        | (Decimal64(_, _), Decimal64(_, _))
        | (Decimal128(_, _), Decimal128(_, _))
        | (Decimal256(_, _), Decimal256(_, _)) => {
            Some((lhs_type.clone(), rhs_type.clone()))
        }
        // Cross-variant decimal coercion - choose larger variant with appropriate precision/scale
        (lhs, rhs)
            if lhs.is_decimal()
                && rhs.is_decimal()
                && std::mem::discriminant(lhs) != std::mem::discriminant(rhs) =>
        {
            let coerced_type = get_wider_decimal_type_cross_variant(lhs_type, rhs_type)?;
            Some((coerced_type.clone(), coerced_type))
        }
        // Unlike with comparison we don't coerce to a decimal in the case of floating point
        // numbers, instead falling back to floating point arithmetic instead
        (decimal, integer) if decimal.is_decimal() && integer.is_integer() => {
            decimal_and_integer_math_types(decimal, integer)
        }
        (integer, decimal) if integer.is_integer() && decimal.is_decimal() => {
            let (decimal, integer) = decimal_and_integer_math_types(decimal, integer)?;
            Some((integer, decimal))
        }
        _ => None,
    }
}

/// The operand types for arithmetic between a decimal and an integer: the
/// narrowest variant that holds both, each side keeping its own precision and
/// scale. Arrow derives the result's precision from both operands' (`decimal_op`
/// in `arrow_arith::numeric`), so one common type for both would cost it.
fn decimal_and_integer_math_types(
    decimal_type: &DataType,
    integer_type: &DataType,
) -> Option<(DataType, DataType)> {
    let (precision, scale) = decimal_precision_and_scale(decimal_type)?;
    let (integer_precision, integer_scale) = integer_decimal_precision(integer_type)?;
    // The decimal's own variant holds its precision, so the integer's decides,
    // unless the decimal's precision is out of range for its variant.
    let variant =
        narrowest_decimal_variant(decimal_type, precision.max(integer_precision))?;
    Some((
        variant(precision, scale),
        variant(integer_precision, integer_scale),
    ))
}

/// Returns the output type of applying bitwise operations such as
/// `&`, `|`, or `xor`to arguments of `lhs_type` and `rhs_type`.
fn bitwise_coercion(left_type: &DataType, right_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    if !both_numeric_or_null_and_numeric(left_type, right_type) {
        return None;
    }

    let is_integer_dictionary =
        matches!(left_type, Dictionary(_, value_type) if value_type.is_integer());
    if left_type == right_type && (left_type.is_integer() || is_integer_dictionary) {
        return Some(left_type.clone());
    }

    match (left_type, right_type) {
        (UInt64, _) | (_, UInt64) => Some(UInt64),
        (Int64, _)
        | (_, Int64)
        | (UInt32, Int8)
        | (Int8, UInt32)
        | (UInt32, Int16)
        | (Int16, UInt32)
        | (UInt32, Int32)
        | (Int32, UInt32) => Some(Int64),
        (Int32, _)
        | (_, Int32)
        | (UInt16, Int16)
        | (Int16, UInt16)
        | (UInt16, Int8)
        | (Int8, UInt16) => Some(Int32),
        (UInt32, _) | (_, UInt32) => Some(UInt32),
        (Int16, _) | (_, Int16) | (Int8, UInt8) | (UInt8, Int8) => Some(Int16),
        (UInt16, _) | (_, UInt16) => Some(UInt16),
        (Int8, _) | (_, Int8) => Some(Int8),
        (UInt8, _) | (_, UInt8) => Some(UInt8),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
enum TypeCategory {
    Array,
    Boolean,
    Numeric,
    // String, well-defined type, but are considered as unknown type.
    DateTime,
    Composite,
    Unknown,
    NotSupported,
}

impl From<&DataType> for TypeCategory {
    fn from(data_type: &DataType) -> Self {
        match data_type {
            // Dict and REE are special types in arrow, we check the value type.
            DataType::Dictionary(_, v) => {
                let v = v.as_ref();
                TypeCategory::from(v)
            }
            DataType::RunEndEncoded(_, v) => TypeCategory::from(v.data_type()),
            _ => {
                if data_type.is_numeric() {
                    return TypeCategory::Numeric;
                }

                if *data_type == DataType::Boolean {
                    return TypeCategory::Boolean;
                }

                if matches!(
                    data_type,
                    DataType::List(_)
                        | DataType::FixedSizeList(_, _)
                        | DataType::LargeList(_)
                ) {
                    return TypeCategory::Array;
                }

                // It is categorized as unknown type because the type will be resolved later on
                if matches!(
                    data_type,
                    DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Null
                ) {
                    return TypeCategory::Unknown;
                }

                if matches!(
                    data_type,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Time32(_)
                        | DataType::Time64(_)
                        | DataType::Timestamp(_, _)
                        | DataType::Interval(_)
                        | DataType::Duration(_)
                ) {
                    return TypeCategory::DateTime;
                }

                if matches!(
                    data_type,
                    DataType::Map(_, _) | DataType::Struct(_) | DataType::Union(_, _)
                ) {
                    return TypeCategory::Composite;
                }

                TypeCategory::NotSupported
            }
        }
    }
}

/// Coerce dissimilar data types to a single data type.
/// ARRAY literals, VALUES, COALESCE, and array concatenation are examples
/// of contexts that use this function.
/// See <https://www.postgresql.org/docs/current/typeconv-union-case.html> for more information.
/// The rules in the document provide a clue, but adhering strictly to them doesn't precisely
/// align with the behavior of Postgres. Therefore, we've made slight adjustments to the rules
/// to better match the behavior of both Postgres and DuckDB. For example, we expect adjusted
/// decimal precision and scale when coercing decimal types.
///
/// This function doesn't preserve correct field name and nullability for the struct type, we only care about data type.
///
/// Returns Option because we might want to continue on the code even if the data types are not coercible to the common type
pub fn type_union_resolution(data_types: &[DataType]) -> Option<DataType> {
    if data_types.is_empty() {
        return None;
    }

    // If all the data_types is the same return first one
    if data_types.iter().all(|t| t == &data_types[0]) {
        return Some(data_types[0].clone());
    }

    // If all the data_types are null, return string
    if data_types.iter().all(|t| t == &DataType::Null) {
        return Some(DataType::Utf8View);
    }

    // Ignore Nulls, if any data_type category is not the same, return None
    let data_types_category: Vec<TypeCategory> = data_types
        .iter()
        .filter(|&t| t != &DataType::Null)
        .map(|t| t.into())
        .collect();

    if data_types_category
        .iter()
        .any(|t| t == &TypeCategory::NotSupported)
    {
        return None;
    }

    // Check if there is only one category excluding Unknown
    let categories: HashSet<TypeCategory> = HashSet::from_iter(
        data_types_category
            .iter()
            .filter(|&c| c != &TypeCategory::Unknown)
            .cloned(),
    );
    if categories.len() > 1 {
        return None;
    }

    // Ignore Nulls
    let mut candidate_type: Option<DataType> = None;
    for data_type in data_types.iter() {
        if data_type == &DataType::Null {
            continue;
        }
        if let Some(ref candidate_t) = candidate_type {
            // Find candidate type that all the data types can be coerced to
            // Follows the behavior of Postgres and DuckDB
            // Coerced type may be different from the candidate and current data type
            // For example,
            //  i64 and decimal(7, 2) are expect to get coerced type decimal(22, 2)
            //  numeric string ('1') and numeric (2) are expect to get coerced type numeric (1, 2)
            let t = type_union_resolution_coercion(data_type, candidate_t)?;
            candidate_type = Some(t);
        } else {
            candidate_type = Some(data_type.clone());
        }
    }

    candidate_type
}

/// Coerce `lhs_type` and `rhs_type` to a common type for [type_union_resolution]
/// See [type_union_resolution] for more information.
fn type_union_resolution_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    if lhs_type == rhs_type {
        return Some(lhs_type.clone());
    }

    match (lhs_type, rhs_type) {
        (
            DataType::Dictionary(lhs_index_type, lhs_value_type),
            DataType::Dictionary(rhs_index_type, rhs_value_type),
        ) => {
            let new_index_type =
                type_union_resolution_coercion(lhs_index_type, rhs_index_type);
            let new_value_type =
                type_union_resolution_coercion(lhs_value_type, rhs_value_type);
            if let (Some(new_index_type), Some(new_value_type)) =
                (new_index_type, new_value_type)
            {
                Some(DataType::Dictionary(
                    Box::new(new_index_type),
                    Box::new(new_value_type),
                ))
            } else {
                None
            }
        }
        (DataType::Dictionary(index_type, value_type), other_type)
        | (other_type, DataType::Dictionary(index_type, value_type)) => {
            match type_union_resolution_coercion(value_type, other_type) {
                // Dict with View type is redundant, use value type instead
                // TODO: Add binary view, list view with tests
                Some(DataType::Utf8View) => Some(DataType::Utf8View),
                Some(new_value_type) => Some(DataType::Dictionary(
                    index_type.clone(),
                    Box::new(new_value_type),
                )),
                None => None,
            }
        }
        (
            DataType::RunEndEncoded(lhs_run, lhs_val),
            DataType::RunEndEncoded(rhs_run, rhs_val),
        ) => {
            let new_run =
                type_union_resolution_coercion(lhs_run.data_type(), rhs_run.data_type())?;
            let new_val =
                type_union_resolution_coercion(lhs_val.data_type(), rhs_val.data_type())?;
            Some(DataType::RunEndEncoded(
                Arc::new(lhs_run.as_ref().clone().with_data_type(new_run)),
                Arc::new(lhs_val.as_ref().clone().with_data_type(new_val)),
            ))
        }
        (DataType::RunEndEncoded(run, val), other)
        | (other, DataType::RunEndEncoded(run, val)) => {
            let new_val = type_union_resolution_coercion(val.data_type(), other)?;
            Some(DataType::RunEndEncoded(
                Arc::clone(run),
                Arc::new(val.as_ref().clone().with_data_type(new_val)),
            ))
        }
        (DataType::Struct(lhs), DataType::Struct(rhs)) => {
            if lhs.len() != rhs.len() {
                return None;
            }

            // Search the field in the right hand side with the SAME field name
            fn search_corresponding_coerced_type(
                lhs_field: &FieldRef,
                rhs: &Fields,
            ) -> Option<DataType> {
                for rhs_field in rhs.iter() {
                    if lhs_field.name() == rhs_field.name() {
                        let t = type_union_resolution_coercion(
                            lhs_field.data_type(),
                            rhs_field.data_type(),
                        )?;
                        return Some(t);
                    }
                }

                None
            }

            let coerced_types = lhs
                .iter()
                .map(|lhs_field| search_corresponding_coerced_type(lhs_field, rhs))
                .collect::<Option<Vec<_>>>()?;

            // preserve the field name and nullability
            let orig_fields = std::iter::zip(lhs.iter(), rhs.iter());

            let fields: Vec<FieldRef> = coerced_types
                .into_iter()
                .zip(orig_fields)
                .map(|(datatype, (lhs, rhs))| coerce_fields(datatype, lhs, rhs))
                .collect();
            Some(DataType::Struct(fields.into()))
        }
        _ => binary_numeric_coercion(lhs_type, rhs_type)
            .or_else(|| list_coercion(lhs_type, rhs_type, type_union_resolution_coercion))
            .or_else(|| map_coercion(lhs_type, rhs_type, type_union_resolution_coercion))
            .or_else(|| temporal_coercion_nonstrict_timezone(lhs_type, rhs_type))
            .or_else(|| string_coercion(lhs_type, rhs_type))
            .or_else(|| null_coercion(lhs_type, rhs_type))
            .or_else(|| string_numeric_coercion(lhs_type, rhs_type))
            .or_else(|| binary_coercion(lhs_type, rhs_type)),
    }
}

/// Handle type union resolution including struct type and others.
pub fn try_type_union_resolution(data_types: &[DataType]) -> Result<Vec<DataType>> {
    let common_type = match common_struct_type(data_types)? {
        Some(data_type) => data_type,
        None => type_union_resolution(data_types).ok_or_else(|| {
            exec_datafusion_err!("Fail to find the coerced type for {data_types:?}")
        })?,
    };
    Ok(vec![common_type; data_types.len()])
}

/// Coerce structs with matching field names to one common type, including
/// child nullability and metadata. Untyped NULL inputs do not contribute fields.
pub fn try_type_union_resolution_with_struct(
    data_types: &[DataType],
) -> Result<Vec<DataType>> {
    let common_type = common_struct_type(data_types)?.ok_or_else(|| {
        exec_datafusion_err!("Expected structs with matching field names")
    })?;
    Ok(vec![common_type; data_types.len()])
}

// None means this is not a compatible set of structs. Metadata conflicts are
// errors and must not fall back to storage-only type resolution.
fn common_struct_type(data_types: &[DataType]) -> Result<Option<DataType>> {
    let Some(structs) = data_types
        .iter()
        .filter(|data_type| !data_type.is_null())
        .map(|data_type| match data_type {
            DataType::Struct(fields) => Some(fields),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(first) = structs.first() else {
        return Ok(None);
    };
    let same_order = structs.iter().all(|fields| {
        fields
            .iter()
            .map(|f| f.name())
            .eq(first.iter().map(|f| f.name()))
    });

    // Preserve the existing storage coercion and field-order choices. Ordered
    // structs fold child types from the first input; reordered structs use
    // type_union_resolution's later-input ordering.
    let ordered_fields = same_order
        .then(|| {
            first
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    let data_type = structs.iter().skip(1).try_fold(
                        field.data_type().clone(),
                        |common, fields| {
                            type_union_resolution_coercion(
                                &common,
                                fields[index].data_type(),
                            )
                        },
                    )?;
                    Some(Arc::new(field.as_ref().clone().with_data_type(data_type)))
                })
                .collect::<Option<Fields>>()
        })
        .flatten();
    let common_fields =
        ordered_fields.or_else(|| match type_union_resolution(data_types) {
            Some(DataType::Struct(fields)) => Some(fields),
            _ => None,
        });
    let Some(common_fields) = common_fields else {
        return Ok(None);
    };
    Ok(Some(DataType::Struct(merge_struct_fields(
        &structs,
        &common_fields,
    )?)))
}

fn merge_struct_fields(structs: &[&Fields], common_fields: &Fields) -> Result<Fields> {
    common_fields
        .iter()
        .enumerate()
        .map(|(index, target)| {
            let inputs = structs
                .iter()
                .map(|fields| {
                    fields
                        .get(index)
                        .filter(|field| field.name() == target.name())
                        .or_else(|| {
                            fields.iter().find(|field| field.name() == target.name())
                        })
                        .map(|field| field.as_ref())
                        .ok_or_else(|| {
                            internal_datafusion_err!(
                                "Struct coercion lost field '{}'",
                                target.name()
                            )
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            let data_type = match target.data_type() {
                DataType::Struct(fields) => {
                    let nested = inputs
                        .iter()
                        .filter_map(|field| match field.data_type() {
                            DataType::Struct(fields) => Some(fields),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    DataType::Struct(merge_struct_fields(&nested, fields)?)
                }
                data_type => data_type.clone(),
            };
            let coerced = inputs
                .iter()
                .filter(|field| !field.data_type().is_null())
                .map(|field| {
                    if field.data_type() == &data_type {
                        Cow::Borrowed(*field)
                    } else {
                        let mut field =
                            (*field).clone().with_data_type(data_type.clone());
                        field.metadata_mut().remove(EXTENSION_TYPE_NAME_KEY);
                        field.metadata_mut().remove(EXTENSION_TYPE_METADATA_KEY);
                        Cow::Owned(field)
                    }
                })
                .collect::<Vec<_>>();
            // Untyped NULL children defer to typed contributors. A child that is
            // NULL in every input has none, so it keeps the NULL inputs' metadata.
            let metadata = if coerced.is_empty() {
                null_fields_metadata(&inputs)
            } else {
                coerced_fields_metadata(coerced.iter().map(|field| field.as_ref()))?
                    .into_inner()
            };
            let nullable = inputs.iter().any(|field| field.is_nullable());
            let field = inputs
                .iter()
                .find(|field| !field.data_type().is_null())
                .copied()
                .unwrap_or_else(|| target.as_ref());
            Ok(Arc::new(
                field
                    .clone()
                    .with_data_type(data_type)
                    .with_nullable(nullable)
                    .with_metadata(metadata),
            ))
        })
        .collect()
}

/// Merge metadata from untyped NULL fields, with earlier fields taking
/// precedence. The extension name and its metadata are taken together from the
/// first field that declares an extension type.
fn null_fields_metadata(fields: &[&Field]) -> Metadata {
    let mut merged = Metadata::new();
    if let Some(field) = fields
        .iter()
        .find(|field| field.metadata().contains_key(EXTENSION_TYPE_NAME_KEY))
    {
        for key in [EXTENSION_TYPE_NAME_KEY, EXTENSION_TYPE_METADATA_KEY] {
            if let Some(value) = field.metadata().get(key) {
                merged.insert(key, value.clone());
            }
        }
    }
    for (key, value) in fields.iter().flat_map(|field| field.metadata()) {
        if key != EXTENSION_TYPE_NAME_KEY
            && key != EXTENSION_TYPE_METADATA_KEY
            && !merged.contains_key(key)
        {
            merged.insert(key.clone(), value.clone());
        }
    }
    merged
}

/// Coerce `lhs_type` and `rhs_type` to a common type for type unification
/// contexts — where two values must be brought to a common type but are not
/// being compared. Examples: UNION, CASE THEN/ELSE branches, NVL2. For other
/// contexts, [`comparison_coercion`] should typically be used instead.
///
/// The intuition is that we try to find the "widest" type that can represent
/// all values from both sides. When one side is a string and the other is
/// numeric, this prefers strings because every number has a textual
/// representation but not every string can be parsed as a number (e.g., `SELECT
/// 1 UNION SELECT 'a'` coerces both sides to a string). This is in contrast to
/// [`comparison_coercion`], which prefers numeric types so that ordering and
/// equality follow numeric semantics.
pub fn type_union_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    if lhs_type.equals_datatype(rhs_type) && struct_field_names_match(lhs_type, rhs_type)
    {
        return Some(lhs_type.clone());
    }
    binary_numeric_coercion(lhs_type, rhs_type)
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, true, type_union_coercion))
        .or_else(|| ree_coercion(lhs_type, rhs_type, true, type_union_coercion))
        .or_else(|| temporal_coercion_nonstrict_timezone(lhs_type, rhs_type))
        .or_else(|| string_coercion(lhs_type, rhs_type))
        .or_else(|| list_coercion(lhs_type, rhs_type, type_union_coercion))
        .or_else(|| null_coercion(lhs_type, rhs_type))
        .or_else(|| string_numeric_union_coercion(lhs_type, rhs_type))
        .or_else(|| string_temporal_coercion(lhs_type, rhs_type))
        .or_else(|| binary_coercion(lhs_type, rhs_type))
        .or_else(|| struct_coercion(lhs_type, rhs_type, type_union_coercion))
        .or_else(|| map_coercion(lhs_type, rhs_type, type_union_coercion))
}

/// Coerce `lhs_type` and `rhs_type` to a common type for comparison
/// contexts — any context where two values are compared rather than
/// unified. This includes binary comparison operators, IN lists,
/// CASE/WHEN conditions, and BETWEEN.
///
/// When the two types differ, this function determines the common type
/// to cast to.
///
/// # Numeric comparisons
///
/// The lower precision type is widened to the higher precision type
/// (e.g., `Int32` vs `Int64` → `Int64`).
///
/// # Numeric / String comparisons
///
/// Prefers the numeric type (e.g., `'2' > 1` where `1` is `Int32` coerces
/// `'2'` to `Int32`).
///
/// For type unification contexts (UNION, CASE THEN/ELSE), use
/// [`type_union_coercion`] instead.
pub fn comparison_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    comparison_coercion_inner(lhs_type, rhs_type, comparison_coercion)
}

fn comparison_coercion_inner<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    if lhs_type.equals_datatype(rhs_type) && struct_field_names_match(lhs_type, rhs_type)
    {
        // same type => equality is possible
        return Some(lhs_type.clone());
    }
    binary_numeric_coercion(lhs_type, rhs_type)
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, true, coerce_fn))
        .or_else(|| ree_coercion(lhs_type, rhs_type, true, coerce_fn))
        .or_else(|| temporal_coercion_nonstrict_timezone(lhs_type, rhs_type))
        .or_else(|| string_coercion(lhs_type, rhs_type))
        .or_else(|| list_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| null_coercion(lhs_type, rhs_type))
        .or_else(|| string_numeric_coercion(lhs_type, rhs_type))
        .or_else(|| string_temporal_coercion(lhs_type, rhs_type))
        .or_else(|| binary_coercion(lhs_type, rhs_type))
        .or_else(|| struct_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| map_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| union_coercion(lhs_type, rhs_type))
}

fn comparison_coercion_with_session_timezone_inner(
    lhs_type: &DataType,
    rhs_type: &DataType,
    session_time_zone: Option<&str>,
) -> Option<DataType> {
    timestamp_types_with_session_timezone(lhs_type, rhs_type, session_time_zone)
        .map(|(lhs_type, _)| lhs_type)
        .or_else(|| {
            comparison_coercion_inner(lhs_type, rhs_type, |lhs_type, rhs_type| {
                comparison_coercion_with_session_timezone_inner(
                    lhs_type,
                    rhs_type,
                    session_time_zone,
                )
            })
        })
}

/// Returns the common type for the non-binary comparison expressions
/// (`IN`, `BETWEEN`, `CASE x WHEN`, `IN (<subquery>)`, `= ANY/ALL`), using the
/// same rules as `=` itself so they cannot disagree with it.
///
/// `session_time_zone` is `datafusion.execution.time_zone`; see
/// [`BinaryTypeCoercer::with_session_time_zone`].
///
/// The session timezone is applied recursively to timestamps inside dictionary,
/// run-end encoded, list, struct, and map types.
pub fn comparison_coercion_with_session_timezone(
    lhs_type: &DataType,
    rhs_type: &DataType,
    session_time_zone: Option<&str>,
) -> Option<DataType> {
    BinaryTypeCoercer::new(lhs_type, &Operator::Eq, rhs_type)
        .with_session_time_zone(session_time_zone)
        .get_input_types()
        .ok()
        .map(|(lhs_type, _)| lhs_type)
}

/// Coerce a numeric/string pair to the numeric type.
///
/// Used by [`comparison_coercion`].
fn string_numeric_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (lhs, Utf8 | LargeUtf8 | Utf8View) if lhs.is_numeric() => Some(lhs.clone()),
        (Utf8 | LargeUtf8 | Utf8View, rhs) if rhs.is_numeric() => Some(rhs.clone()),
        _ => None,
    }
}

/// Coerce a numeric/string pair to the string type.
///
/// Used by [`type_union_coercion`].
fn string_numeric_union_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (lhs @ (Utf8 | LargeUtf8 | Utf8View), _) if rhs_type.is_numeric() => {
            Some(lhs.clone())
        }
        (_, rhs @ (Utf8 | LargeUtf8 | Utf8View)) if lhs_type.is_numeric() => {
            Some(rhs.clone())
        }
        _ => None,
    }
}

/// Coerce `lhs_type` and `rhs_type` to a common type for the purposes of a comparison operation
/// where one is temporal and one is `Utf8View`/`Utf8`/`LargeUtf8`.
///
/// Note this cannot be performed in case of arithmetic as there is insufficient information
/// to correctly determine the type of argument. Consider
///
/// ```sql
/// timestamp > now() - '1 month'
/// interval > now() - '1970-01-2021'
/// ```
///
/// In the absence of a full type inference system, we can't determine the correct type
/// to parse the string argument.
fn string_temporal_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    fn match_rule(l: &DataType, r: &DataType) -> Option<DataType> {
        match (l, r) {
            // Coerce Utf8View/Utf8/LargeUtf8 to Date32/Date64/Time32/Time64/Timestamp
            (Utf8, temporal) | (LargeUtf8, temporal) | (Utf8View, temporal) => {
                match temporal {
                    Date32 | Date64 => Some(temporal.clone()),
                    Time32(_) | Time64(_) => {
                        if is_time_with_valid_unit(temporal) {
                            Some(temporal.to_owned())
                        } else {
                            None
                        }
                    }
                    Timestamp(_, tz) => Some(Timestamp(Nanosecond, tz.clone())),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    match_rule(lhs_type, rhs_type).or_else(|| match_rule(rhs_type, lhs_type))
}

/// Coerce `lhs_type` and `rhs_type` to a common type where both are numeric
pub fn binary_numeric_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    if !lhs_type.is_numeric() || !rhs_type.is_numeric() {
        return None;
    }

    // same type => all good
    if lhs_type == rhs_type {
        return Some(lhs_type.clone());
    }

    if let Some(t) = decimal_coercion(lhs_type, rhs_type) {
        return Some(t);
    }

    numerical_coercion(lhs_type, rhs_type)
}

/// Decimal coercion rules.
pub fn decimal_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    // Prefer decimal data type over floating point for comparison operation
    match (lhs_type, rhs_type) {
        // Same decimal types
        (lhs_type, rhs_type)
            if lhs_type.is_decimal()
                && rhs_type.is_decimal()
                && std::mem::discriminant(lhs_type)
                    == std::mem::discriminant(rhs_type) =>
        {
            get_wider_decimal_type(lhs_type, rhs_type)
        }
        // Mismatched decimal types
        (lhs_type, rhs_type)
            if lhs_type.is_decimal()
                && rhs_type.is_decimal()
                && std::mem::discriminant(lhs_type)
                    != std::mem::discriminant(rhs_type) =>
        {
            get_wider_decimal_type_cross_variant(lhs_type, rhs_type)
        }
        // Decimal + non-decimal types
        (Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _), _) => {
            get_common_decimal_type(lhs_type, rhs_type)
        }
        (_, Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _)) => {
            get_common_decimal_type(rhs_type, lhs_type)
        }
        (_, _) => None,
    }
}
/// Handle cross-variant decimal widening by choosing the larger variant
fn get_wider_decimal_type_cross_variant(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    let (p1, s1) = decimal_precision_and_scale(lhs_type)?;
    let (p2, s2) = decimal_precision_and_scale(rhs_type)?;

    // max(s1, s2) + max(p1-s1, p2-s2), max(s1, s2)
    let s = s1.max(s2);
    let required_precision = required_decimal_precision(p1, s1, p2, s2);

    // Choose the larger variant between the two input types, while making sure we don't overflow the precision.
    match (lhs_type, rhs_type) {
        (Decimal32(_, _), Decimal64(_, _)) | (Decimal64(_, _), Decimal32(_, _))
            if required_precision <= DECIMAL64_MAX_PRECISION =>
        {
            Some(Decimal64(required_precision, s))
        }
        (Decimal32(_, _), Decimal128(_, _))
        | (Decimal128(_, _), Decimal32(_, _))
        | (Decimal64(_, _), Decimal128(_, _))
        | (Decimal128(_, _), Decimal64(_, _))
            if required_precision <= DECIMAL128_MAX_PRECISION =>
        {
            Some(Decimal128(required_precision, s))
        }
        (Decimal32(_, _), Decimal256(_, _))
        | (Decimal256(_, _), Decimal32(_, _))
        | (Decimal64(_, _), Decimal256(_, _))
        | (Decimal256(_, _), Decimal64(_, _))
        | (Decimal128(_, _), Decimal256(_, _))
        | (Decimal256(_, _), Decimal128(_, _))
            if required_precision <= DECIMAL256_MAX_PRECISION =>
        {
            Some(Decimal256(required_precision, s))
        }
        _ => None,
    }
}

/// Coerce `lhs_type` and `rhs_type` to a common type.
fn get_common_decimal_type(
    decimal_type: &DataType,
    other_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    // How many digits an integer needs is known exactly, so a common type with
    // no room for them is one no such value casts into.
    if let Some((integer_precision, integer_scale)) =
        integer_decimal_precision(other_type)
    {
        let (precision, scale) = decimal_precision_and_scale(decimal_type)?;
        let common_precision = required_decimal_precision(
            precision,
            scale,
            integer_precision,
            integer_scale,
        );
        let common_scale = scale.max(integer_scale);
        if let Some(variant) = narrowest_decimal_variant(decimal_type, common_precision) {
            return Some(variant(common_precision, common_scale));
        }
        // Only a Decimal256 with a large scale, of either sign, needs more digits
        // than any variant holds; capping keeps the comparison in decimals.
        return get_wider_decimal_type(
            decimal_type,
            &Decimal256(integer_precision, integer_scale),
        );
    }

    let other_decimal_type = match decimal_type {
        Decimal32(_, _) => coerce_float_type_to_decimal32(other_type)?,
        Decimal64(_, _) => coerce_float_type_to_decimal64(other_type)?,
        Decimal128(_, _) => coerce_float_type_to_decimal128(other_type)?,
        Decimal256(_, _) => coerce_float_type_to_decimal256(other_type)?,
        _ => return None,
    };
    get_wider_decimal_type(decimal_type, &other_decimal_type)
}

/// Returns a decimal [`DataType`] variant that can store any value from either
/// `lhs_decimal_type` and `rhs_decimal_type`
///
/// The result decimal type is `(max(s1, s2) + max(p1-s1, p2-s2), max(s1, s2))`.
fn get_wider_decimal_type(
    lhs_decimal_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    match (lhs_decimal_type, rhs_type) {
        (DataType::Decimal32(p1, s1), DataType::Decimal32(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal32_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (DataType::Decimal64(p1, s1), DataType::Decimal64(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal64_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal128_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (DataType::Decimal256(p1, s1), DataType::Decimal256(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal256_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (_, _) => None,
    }
}

/// Computes `max(s1, s2) + max(p1 - s1, p2 - s2)`: the precision needed to hold
/// any value of either decimal type.
///
/// The intermediate values do not fit in `i8` (the type of a decimal scale):
/// `Decimal256` allows a precision and a scale of up to 76, so `p1 - s1` can
/// reach 152 and the sum can reach 228. Computing this in `i8` panics with
/// "attempt to add with overflow" in debug builds, so widen to `i32` and
/// saturate into `u8` instead. Callers then either clamp the result to the
/// variant's maximum precision (`create_decimal*_type`) or reject it.
fn required_decimal_precision(p1: u8, s1: i8, p2: u8, s2: i8) -> u8 {
    let s = s1.max(s2) as i32;
    let range = (p1 as i32 - s1 as i32).max(p2 as i32 - s2 as i32);
    (range + s).clamp(0, u8::MAX as i32) as u8
}

/// The precision and scale of any decimal [`DataType`].
fn decimal_precision_and_scale(decimal_type: &DataType) -> Option<(u8, i8)> {
    use arrow::datatypes::DataType::*;
    match decimal_type {
        Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) | Decimal256(p, s) => {
            Some((*p, *s))
        }
        _ => None,
    }
}

/// The precision and scale an integer needs as a decimal, independent of which
/// decimal variant holds it. The precisions are the ones spark uses:
/// <https://github.com/apache/spark/blob/1c81ad20296d34f137238dadd67cc6ae405944eb/sql/catalyst/src/main/scala/org/apache/spark/sql/types/DecimalType.scala#L127>
///
/// `Int64` gets a digit more than its values need, so these differ from
/// [`crate::casts::is_lossless_decimal_cast`]'s, which asks whether a cast
/// keeps every value.
fn integer_decimal_precision(integer_type: &DataType) -> Option<(u8, i8)> {
    use arrow::datatypes::DataType::*;
    match integer_type {
        Int8 | UInt8 => Some((3, 0)),
        Int16 | UInt16 => Some((5, 0)),
        Int32 | UInt32 => Some((10, 0)),
        Int64 | UInt64 => Some((20, 0)),
        _ => None,
    }
}

/// The narrowest decimal variant that holds `precision` and is no narrower than
/// `at_least`'s, as a constructor for that variant.
fn narrowest_decimal_variant(
    at_least: &DataType,
    precision: u8,
) -> Option<fn(u8, i8) -> DataType> {
    use arrow::datatypes::DataType::*;

    // A variant's maximum scale equals its maximum precision, and a precision
    // leaves room for its own scale, so the precision alone decides.
    let holds = |max_precision: u8| precision <= max_precision;

    match at_least {
        Decimal32(_, _) if holds(DECIMAL32_MAX_PRECISION) => Some(Decimal32),
        Decimal32(_, _) | Decimal64(_, _) if holds(DECIMAL64_MAX_PRECISION) => {
            Some(Decimal64)
        }
        Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _)
            if holds(DECIMAL128_MAX_PRECISION) =>
        {
            Some(Decimal128)
        }
        Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _)
            if holds(DECIMAL256_MAX_PRECISION) =>
        {
            Some(Decimal256)
        }
        _ => None,
    }
}

/// Convert the floating-point data type to the decimal data type.
///
/// An integer goes through [`integer_decimal_precision`] instead: its digits are
/// known exactly, while the scale a float coerces to is an approximation.
fn coerce_float_type_to_decimal32(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    // This conversion rule is from spark
    // https://github.com/apache/spark/blob/1c81ad20296d34f137238dadd67cc6ae405944eb/sql/catalyst/src/main/scala/org/apache/spark/sql/types/DecimalType.scala#L127
    match numeric_type {
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal32(6, 3)),
        _ => None,
    }
}

/// Like [`coerce_float_type_to_decimal32`], for `Decimal64`.
fn coerce_float_type_to_decimal64(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match numeric_type {
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal64(6, 3)),
        Float32 => Some(Decimal64(14, 7)),
        _ => None,
    }
}

/// Like [`coerce_float_type_to_decimal32`], for `Decimal128`.
fn coerce_float_type_to_decimal128(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match numeric_type {
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal128(6, 3)),
        Float32 => Some(Decimal128(14, 7)),
        Float64 => Some(Decimal128(30, 15)),
        _ => None,
    }
}

/// Like [`coerce_float_type_to_decimal32`], for `Decimal256`.
fn coerce_float_type_to_decimal256(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match numeric_type {
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal256(6, 3)),
        Float32 => Some(Decimal256(14, 7)),
        Float64 => Some(Decimal256(30, 15)),
        _ => None,
    }
}

/// Coerce two struct types by recursively coercing their fields using
/// `coerce_fn` (either [`comparison_coercion`] or [`type_union_coercion`]).
fn struct_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Struct(lhs_fields), Struct(rhs_fields)) => {
            // Field count must match for coercion
            if lhs_fields.len() != rhs_fields.len() {
                return None;
            }

            // Structs coerce only when they have the same set of field names
            // (any order). Field names are part of the struct type, and the
            // cast layer matches fields by name, so no other common type is
            // executable. See docs/source/user-guide/sql/struct_coercion.md.
            if fields_have_same_names(lhs_fields, rhs_fields) {
                return coerce_struct_by_name(lhs_fields, rhs_fields, coerce_fn);
            }

            None
        }
        _ => None,
    }
}

/// Return true if the field names of every nested struct agree.
///
/// Guards the `equals_datatype` fast paths: `equals_datatype` ignores struct
/// field names, but struct casts match fields by name, so types that differ
/// only in struct field names must not count as equal. Container labels
/// (list items, map entries and their key/value fields, union variants) stay
/// ignored because casts do not depend on them.
///
/// Call this only after `equals_datatype` returned true, so the two type
/// trees have the same shape.
fn struct_field_names_match(lhs_type: &DataType, rhs_type: &DataType) -> bool {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Struct(lhs), Struct(rhs)) => {
            lhs.len() == rhs.len()
                && lhs.iter().zip(rhs.iter()).all(|(l, r)| {
                    l.name() == r.name()
                        && struct_field_names_match(l.data_type(), r.data_type())
                })
        }
        (List(l), List(r))
        | (LargeList(l), LargeList(r))
        | (ListView(l), ListView(r))
        | (LargeListView(l), LargeListView(r))
        | (FixedSizeList(l, _), FixedSizeList(r, _)) => {
            struct_field_names_match(l.data_type(), r.data_type())
        }
        // Map entry key/value fields are positional; check only their types.
        (Map(l, _), Map(r, _)) => match (l.data_type(), r.data_type()) {
            (Struct(le), Struct(re)) => {
                le.len() == re.len()
                    && le.iter().zip(re.iter()).all(|(lf, rf)| {
                        struct_field_names_match(lf.data_type(), rf.data_type())
                    })
            }
            _ => true,
        },
        (Dictionary(_, l), Dictionary(_, r)) => struct_field_names_match(l, r),
        (RunEndEncoded(_, l), RunEndEncoded(_, r)) => {
            struct_field_names_match(l.data_type(), r.data_type())
        }
        // Union variants are identified by type id, not by listing order.
        (Union(l, _), Union(r, _)) => l.iter().all(|(lid, lf)| {
            r.iter()
                .find(|(rid, _)| *rid == lid)
                .is_some_and(|(_, rf)| {
                    struct_field_names_match(lf.data_type(), rf.data_type())
                })
        }),
        _ => true,
    }
}

/// Return true if every left-field name exists in the right fields (and lengths are equal).
///
/// # Assumptions
/// **This function assumes field names within each struct are unique.** This assumption is safe
/// because field name uniqueness is enforced at multiple levels:
/// - **Arrow level:** `StructType` construction enforces unique field names at the schema level
/// - **DataFusion level:** SQL parser rejects duplicate field names in `CREATE TABLE` and struct type definitions
/// - **Runtime level:** `StructArray::try_new()` validates field uniqueness
///
/// Therefore, we don't need to handle degenerate cases like:
/// - `struct<c1 int> -> struct<c1 int, c1 int>` (target has duplicate field names)
/// - `struct<c1 int, c1 int> -> struct<c1 int>` (source has duplicate field names)
fn fields_have_same_names(lhs_fields: &Fields, rhs_fields: &Fields) -> bool {
    // Debug assertions: field names should be unique within each struct
    #[cfg(debug_assertions)]
    {
        let lhs_names: HashSet<_> = lhs_fields.iter().map(|f| f.name()).collect();
        assert_eq!(
            lhs_names.len(),
            lhs_fields.len(),
            "Struct has duplicate field names (should be caught by Arrow schema validation)"
        );

        let rhs_names_check: HashSet<_> = rhs_fields.iter().map(|f| f.name()).collect();
        assert_eq!(
            rhs_names_check.len(),
            rhs_fields.len(),
            "Struct has duplicate field names (should be caught by Arrow schema validation)"
        );
    }

    let rhs_names: HashSet<&str> = rhs_fields.iter().map(|f| f.name().as_str()).collect();
    lhs_fields
        .iter()
        .all(|lf| rhs_names.contains(lf.name().as_str()))
}

/// Coerce two structs by matching fields by name using `coerce_fn`.
/// Assumes the name-sets match.
fn coerce_struct_by_name<F>(
    lhs_fields: &Fields,
    rhs_fields: &Fields,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;

    let rhs_by_name: HashMap<&str, &FieldRef> =
        rhs_fields.iter().map(|f| (f.name().as_str(), f)).collect();

    let mut coerced: Vec<FieldRef> = Vec::with_capacity(lhs_fields.len());

    for lhs in lhs_fields.iter() {
        let rhs = rhs_by_name.get(lhs.name().as_str()).unwrap(); // safe: caller ensured names match
        let coerced_type = coerce_fn(lhs.data_type(), rhs.data_type())?;
        let is_nullable = lhs.is_nullable() || rhs.is_nullable();
        coerced.push(Arc::new(Field::new(
            lhs.name().clone(),
            coerced_type,
            is_nullable,
        )));
    }

    Some(Struct(coerced.into()))
}

/// returns the result of coercing two fields to a common type
fn coerce_fields(common_type: DataType, lhs: &FieldRef, rhs: &FieldRef) -> FieldRef {
    let is_nullable = lhs.is_nullable() || rhs.is_nullable();
    let name = lhs.name(); // pick the name from the left field
    Arc::new(Field::new(name, common_type, is_nullable))
}

/// Coerce two Map types by coercing their inner entry fields using
/// `coerce_fn` (either [`comparison_coercion`] or [`type_union_coercion`]).
fn map_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Map(lhs_field, lhs_ordered), Map(rhs_field, rhs_ordered)) => {
            // A map entry struct has exactly two positional fields (key,
            // value) with arbitrary names; coerce their types positionally
            // and keep the left side's names.
            let (Struct(lhs_entry), Struct(rhs_entry)) =
                (lhs_field.data_type(), rhs_field.data_type())
            else {
                return None;
            };
            if lhs_entry.len() != 2 || rhs_entry.len() != 2 {
                return None;
            }
            let entry_fields: Vec<FieldRef> = lhs_entry
                .iter()
                .zip(rhs_entry.iter())
                .map(|(lhs, rhs)| {
                    coerce_fn(lhs.data_type(), rhs.data_type())
                        .map(|common_type| coerce_fields(common_type, lhs, rhs))
                })
                .collect::<Option<Vec<_>>>()?;
            Some(Map(
                Arc::new(
                    (**lhs_field)
                        .clone()
                        .with_data_type(Struct(entry_fields.into())),
                ),
                *lhs_ordered && *rhs_ordered,
            ))
        }
        _ => None,
    }
}

/// Coerce a Union and an "opaque" (non-Union) type for comparison.
///
/// the resulting type is the opaque scalar type whenever any union variant
/// can be cast to it. at execution time, arrow's `cast(Union -> T)` extracts
/// values from the matching variant; rows whose active variant cannot be
/// cast to `T` become NULL.
///
/// Identical union types are already handled by the `equals_datatype` fast path
/// in [`comparison_coercion`]; coercing between two different union types is not
/// supported.
fn union_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Union(fields, _), opaque) | (opaque, Union(fields, _)) => fields
            .iter()
            .any(|(_, f)| can_cast_types(f.data_type(), opaque))
            .then(|| opaque.clone()),
        _ => None,
    }
}

/// Returns the output type of applying mathematics operations such as
/// `+` to arguments of `lhs_type` and `rhs_type`.
fn mathematics_numerical_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    // Error on any non-numeric type
    if !both_numeric_or_null_and_numeric(lhs_type, rhs_type) {
        return None;
    }

    // These are ordered from most informative to least informative so
    // that the coercion removes the least amount of information
    match (lhs_type, rhs_type) {
        (Dictionary(_, lhs_value_type), Dictionary(_, rhs_value_type)) => {
            mathematics_numerical_coercion(lhs_value_type, rhs_value_type)
        }
        (Dictionary(_, value_type), _) => {
            mathematics_numerical_coercion(value_type, rhs_type)
        }
        (_, Dictionary(_, value_type)) => {
            mathematics_numerical_coercion(lhs_type, value_type)
        }
        (RunEndEncoded(_, lhs_field), RunEndEncoded(_, rhs_field)) => {
            mathematics_numerical_coercion(lhs_field.data_type(), rhs_field.data_type())
        }
        (RunEndEncoded(_, field), _) => {
            mathematics_numerical_coercion(field.data_type(), rhs_type)
        }
        (_, RunEndEncoded(_, field)) => {
            mathematics_numerical_coercion(lhs_type, field.data_type())
        }
        _ => numerical_coercion(lhs_type, rhs_type),
    }
}

/// A common set of numerical coercions that are applied for mathematical and binary ops
/// to `lhs_type` and `rhs_type`.
fn numerical_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Float64, _) | (_, Float64) => Some(Float64),
        (_, Float32) | (Float32, _) => Some(Float32),
        (_, Float16) | (Float16, _) => Some(Float16),
        // The following match arms encode the following logic: Given the two
        // integral types, we choose the narrowest possible integral type that
        // accommodates all values of both types. Note that to avoid information
        // loss when combining UInt64 with signed integers we use Decimal128(20, 0).
        (UInt64, Int64 | Int32 | Int16 | Int8)
        | (Int64 | Int32 | Int16 | Int8, UInt64) => Some(Decimal128(20, 0)),
        (UInt64, _) | (_, UInt64) => Some(UInt64),
        (Int64, _)
        | (_, Int64)
        | (UInt32, Int32 | Int16 | Int8)
        | (Int32 | Int16 | Int8, UInt32) => Some(Int64),
        (UInt32, _) | (_, UInt32) => Some(UInt32),
        (Int32, _) | (_, Int32) | (UInt16, Int16 | Int8) | (Int16 | Int8, UInt16) => {
            Some(Int32)
        }
        (UInt16, _) | (_, UInt16) => Some(UInt16),
        (Int16, _) | (_, Int16) | (Int8, UInt8) | (UInt8, Int8) => Some(Int16),
        (Int8, _) | (_, Int8) => Some(Int8),
        (UInt8, _) | (_, UInt8) => Some(UInt8),
        _ => None,
    }
}

fn create_decimal32_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal32(
        DECIMAL32_MAX_PRECISION.min(precision),
        DECIMAL32_MAX_SCALE.min(scale),
    )
}

fn create_decimal64_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal64(
        DECIMAL64_MAX_PRECISION.min(precision),
        DECIMAL64_MAX_SCALE.min(scale),
    )
}

fn create_decimal128_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal128(
        DECIMAL128_MAX_PRECISION.min(precision),
        DECIMAL128_MAX_SCALE.min(scale),
    )
}

fn create_decimal256_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal256(
        DECIMAL256_MAX_PRECISION.min(precision),
        DECIMAL256_MAX_SCALE.min(scale),
    )
}

/// Determine if at least of one of lhs and rhs is numeric, and the other must be NULL or numeric
fn both_numeric_or_null_and_numeric(lhs_type: &DataType, rhs_type: &DataType) -> bool {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (_, Null) => lhs_type.is_numeric(),
        (Null, _) => rhs_type.is_numeric(),
        (Dictionary(_, lhs_value_type), Dictionary(_, rhs_value_type)) => {
            lhs_value_type.is_numeric() && rhs_value_type.is_numeric()
        }
        (Dictionary(_, value_type), _) => {
            value_type.is_numeric() && rhs_type.is_numeric()
        }
        (_, Dictionary(_, value_type)) => {
            lhs_type.is_numeric() && value_type.is_numeric()
        }
        (RunEndEncoded(_, lhs_field), RunEndEncoded(_, rhs_field)) => {
            lhs_field.data_type().is_numeric() && rhs_field.data_type().is_numeric()
        }
        (RunEndEncoded(_, field), _) => {
            field.data_type().is_numeric() && rhs_type.is_numeric()
        }
        (_, RunEndEncoded(_, field)) => {
            lhs_type.is_numeric() && field.data_type().is_numeric()
        }
        _ => lhs_type.is_numeric() && rhs_type.is_numeric(),
    }
}

/// Coerce two Dictionary types by coercing their value types using
/// `coerce_fn` (either [`comparison_coercion`] or [`type_union_coercion`]).
///
/// If `preserve_dictionaries` is true, dictionaries will be preserved
/// when possible.
fn dictionary_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    preserve_dictionaries: bool,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (
            Dictionary(_lhs_index_type, lhs_value_type),
            Dictionary(_rhs_index_type, rhs_value_type),
        ) => coerce_fn(lhs_value_type, rhs_value_type),
        (d @ Dictionary(_, value_type), other_type)
        | (other_type, d @ Dictionary(_, value_type))
            if preserve_dictionaries && value_type.as_ref() == other_type =>
        {
            Some(d.clone())
        }
        (Dictionary(_index_type, value_type), _) => coerce_fn(value_type, rhs_type),
        (_, Dictionary(_index_type, value_type)) => coerce_fn(lhs_type, value_type),
        _ => None,
    }
}

/// Coerce two RunEndEncoded types using `coerce_fn`
/// (either [`comparison_coercion`] or [`type_union_coercion`]).
///
/// If `preserve_ree` is true, REE will be preserved when possible.
fn ree_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    preserve_ree: bool,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (RunEndEncoded(_, lhs_values_field), RunEndEncoded(_, rhs_values_field)) => {
            coerce_fn(lhs_values_field.data_type(), rhs_values_field.data_type())
        }
        (ree @ RunEndEncoded(_, values_field), other_type)
        | (other_type, ree @ RunEndEncoded(_, values_field))
            if preserve_ree && values_field.data_type() == other_type =>
        {
            Some(ree.clone())
        }
        (RunEndEncoded(_, values_field), _) => {
            coerce_fn(values_field.data_type(), rhs_type)
        }
        (_, RunEndEncoded(_, values_field)) => {
            coerce_fn(lhs_type, values_field.data_type())
        }
        _ => None,
    }
}

/// Coercion rules for string concat.
/// This is a union of string coercion rules and specified rules:
/// 1. At least one side of lhs and rhs should be string type (Utf8 / LargeUtf8)
/// 2. Data type of the other side should be able to cast to string type
/// 3. Binary and string types cannot be mixed
fn string_concat_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<Signature> {
    use arrow::datatypes::DataType::*;

    string_coercion(lhs_type, rhs_type)
        .map(Signature::uniform)
        .or_else(|| match (lhs_type, rhs_type) {
            // Allow concatenation of mixed fixed size binary
            (FixedSizeBinary(l), FixedSizeBinary(r)) => Some(Signature {
                lhs: lhs_type.clone(),
                rhs: rhs_type.clone(),
                ret: FixedSizeBinary(l + r),
            }),
            // Allow pure binary + binary
            (
                Binary | LargeBinary | BinaryView | FixedSizeBinary(_),
                Binary | LargeBinary | BinaryView | FixedSizeBinary(_),
            ) => {
                // Coerce fixed-sized binary to variable-sized `Binary` to make uniform signature
                // with the `Binary` result
                let lhs_type = match lhs_type {
                    FixedSizeBinary(_) => &Binary,
                    val => val,
                };
                let rhs_type = match rhs_type {
                    FixedSizeBinary(_) => &Binary,
                    val => val,
                };
                binary_coercion(lhs_type, rhs_type).map(Signature::uniform)
            }
            // Predicate-based coercion rules are following,
            // including mixed binary + string combinations
            (Utf8View, from_type) | (from_type, Utf8View) => {
                string_concat_internal_coercion(from_type, &Utf8View)
                    .map(Signature::uniform)
            }
            (Utf8, from_type) | (from_type, Utf8) => {
                string_concat_internal_coercion(from_type, &Utf8).map(Signature::uniform)
            }
            (LargeUtf8, from_type) | (from_type, LargeUtf8) => {
                string_concat_internal_coercion(from_type, &LargeUtf8)
                    .map(Signature::uniform)
            }
            (Dictionary(_, lhs_value_type), Dictionary(_, rhs_value_type)) => {
                string_coercion(lhs_value_type, rhs_value_type)
                    .or(None)
                    .map(Signature::uniform)
            }
            _ => None,
        })
}

fn array_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    if lhs_type.equals_datatype(rhs_type) && struct_field_names_match(lhs_type, rhs_type)
    {
        Some(lhs_type.to_owned())
    } else {
        None
    }
}

/// If `from_type` can be casted to `to_type`, return `to_type`, otherwise
/// return `None`.
fn string_concat_internal_coercion(
    from_type: &DataType,
    to_type: &DataType,
) -> Option<DataType> {
    if can_cast_types(from_type, to_type) {
        Some(to_type.to_owned())
    } else {
        None
    }
}

/// Coercion rules for string view types (Utf8/LargeUtf8/Utf8View):
/// If at least one argument is a string view, we coerce to string view
/// based on the observation that StringArray to StringViewArray is cheap but not vice versa.
///
/// Between Utf8 and LargeUtf8, we coerce to LargeUtf8.
pub fn string_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        // If Utf8View is in any side, we coerce to Utf8View.
        (Utf8View, Utf8View | Utf8 | LargeUtf8) | (Utf8 | LargeUtf8, Utf8View) => {
            Some(Utf8View)
        }
        // Then, if LargeUtf8 is in any side, we coerce to LargeUtf8.
        (LargeUtf8, Utf8 | LargeUtf8) | (Utf8, LargeUtf8) => Some(LargeUtf8),
        // Utf8 coerces to Utf8
        (Utf8, Utf8) => Some(Utf8),
        _ => None,
    }
}

/// Coerce two list element fields to a common type using the provided
/// coercion function for element types.
fn coerce_list_children<F>(
    lhs_field: &FieldRef,
    rhs_field: &FieldRef,
    coerce_fn: F,
) -> Option<FieldRef>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    Some(Arc::new(
        (**lhs_field)
            .clone()
            .with_data_type(coerce_fn(lhs_field.data_type(), rhs_field.data_type())?)
            .with_nullable(lhs_field.is_nullable() || rhs_field.is_nullable()),
    ))
}

/// Coerce two list types by coercing their element types via `coerce_fn`
/// (either [`comparison_coercion`] or [`type_union_coercion`]).
fn list_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        // Coerce to the left side FixedSizeList type if the list lengths are the same,
        // otherwise coerce to list with the left type for dynamic length
        (FixedSizeList(lhs_field, ls), FixedSizeList(rhs_field, rs)) => {
            if ls == rs {
                Some(FixedSizeList(
                    coerce_list_children(lhs_field, rhs_field, coerce_fn)?,
                    *rs,
                ))
            } else {
                Some(List(coerce_list_children(lhs_field, rhs_field, coerce_fn)?))
            }
        }
        // LargeList on any side
        (
            LargeList(lhs_field),
            List(rhs_field) | LargeList(rhs_field) | FixedSizeList(rhs_field, _),
        )
        | (List(lhs_field) | FixedSizeList(lhs_field, _), LargeList(rhs_field)) => Some(
            LargeList(coerce_list_children(lhs_field, rhs_field, coerce_fn)?),
        ),
        // Lists on both sides
        (List(lhs_field), List(rhs_field) | FixedSizeList(rhs_field, _))
        | (FixedSizeList(lhs_field, _), List(rhs_field)) => {
            Some(List(coerce_list_children(lhs_field, rhs_field, coerce_fn)?))
        }
        _ => None,
    }
}

/// Coercion rules for binary (Binary/LargeBinary) to string (Utf8/LargeUtf8):
/// If one argument is binary and the other is a string then coerce to string
/// (e.g. for `like`)
pub fn binary_to_string_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Binary, Utf8) => Some(Utf8),
        (Binary, LargeUtf8) => Some(LargeUtf8),
        (BinaryView, Utf8) => Some(Utf8View),
        (BinaryView, LargeUtf8) => Some(LargeUtf8),
        (LargeBinary, Utf8) => Some(LargeUtf8),
        (LargeBinary, LargeUtf8) => Some(LargeUtf8),
        (Utf8, Binary) => Some(Utf8),
        (Utf8, LargeBinary) => Some(LargeUtf8),
        (Utf8, BinaryView) => Some(Utf8View),
        (LargeUtf8, Binary) => Some(LargeUtf8),
        (LargeUtf8, LargeBinary) => Some(LargeUtf8),
        (LargeUtf8, BinaryView) => Some(LargeUtf8),
        _ => None,
    }
}

/// Coercion rules for binary types (Binary/LargeBinary/BinaryView): If at least one argument is
/// a binary type and both arguments can be coerced into a binary type, coerce
/// to binary type.
fn binary_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        // Prefer symmetric coercion (in case the function is called directly)
        (Binary, Binary) => Some(Binary),
        (LargeBinary, LargeBinary) => Some(LargeBinary),
        (BinaryView, BinaryView) => Some(BinaryView),
        // If BinaryView is in any side, we coerce to BinaryView.
        (BinaryView, Binary | LargeBinary | Utf8 | LargeUtf8 | Utf8View)
        | (LargeBinary | Binary | Utf8 | LargeUtf8 | Utf8View, BinaryView) => {
            Some(BinaryView)
        }
        // Prefer LargeBinary over Binary
        (Binary | Utf8 | LargeUtf8 | Utf8View, LargeBinary)
        | (LargeBinary, Binary | Utf8 | LargeUtf8 | Utf8View) => Some(LargeBinary),

        // If Utf8View/LargeUtf8 presents need to be large Binary
        (Utf8View | LargeUtf8, Binary) | (Binary, Utf8View | LargeUtf8) => {
            Some(LargeBinary)
        }
        (Binary, Utf8) | (Utf8, Binary) => Some(Binary),

        // Cast FixedSizeBinary to Binary
        (FixedSizeBinary(_), Binary) | (Binary, FixedSizeBinary(_)) => Some(Binary),
        (FixedSizeBinary(_), BinaryView) | (BinaryView, FixedSizeBinary(_)) => {
            Some(BinaryView)
        }

        _ => None,
    }
}

/// Coercion rules for like operations.
/// This is a union of string coercion rules, dictionary coercion rules, and REE coercion rules
/// Note: list_coercion is intentionally NOT included here because LIKE is a string pattern
/// matching operation and is not supported for nested types (List, Struct, etc.)
pub fn like_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    string_coercion(lhs_type, rhs_type)
        .or_else(|| binary_to_string_coercion(lhs_type, rhs_type))
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, false, like_coercion))
        .or_else(|| ree_coercion(lhs_type, rhs_type, false, like_coercion))
        .or_else(|| regex_null_coercion(lhs_type, rhs_type))
        .or_else(|| null_coercion(lhs_type, rhs_type))
}

/// Coercion rules for regular expression comparison operations with NULL input.
fn regex_null_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Null, Utf8View | Utf8 | LargeUtf8) => Some(rhs_type.clone()),
        (Utf8View | Utf8 | LargeUtf8, Null) => Some(lhs_type.clone()),
        (Null, Null) => Some(Utf8),
        _ => None,
    }
}

/// Coercion rules for regular expression comparison operations.
/// This is a union of string coercion rules, dictionary coercion rules, and REE coercion rules.
pub fn regex_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    string_coercion(lhs_type, rhs_type)
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, false, regex_coercion))
        .or_else(|| ree_coercion(lhs_type, rhs_type, false, regex_coercion))
        .or_else(|| regex_null_coercion(lhs_type, rhs_type))
}

/// Checks if the TimeUnit associated with a Time32 or Time64 type is consistent,
/// as Time32 can only be used to Second and Millisecond accuracy, while Time64
/// is exclusively used to Microsecond and Nanosecond accuracy
fn is_time_with_valid_unit(datatype: &DataType) -> bool {
    matches!(
        datatype,
        &DataType::Time32(Second)
            | &DataType::Time32(Millisecond)
            | &DataType::Time64(Microsecond)
            | &DataType::Time64(Nanosecond)
    )
}

/// Non-strict Timezone Coercion is useful in scenarios where we can guarantee
/// a stable relationship between two timestamps of different timezones.
///
/// An example of this is binary comparisons (<, >, ==, etc). Arrow stores timestamps
/// as relative to UTC epoch, and then adds the timezone as an offset. As a result, we can always
/// do a binary comparison between the two times.
///
/// Timezone coercion is handled by the following rules:
/// - If only one has a timezone, coerce the other to match
/// - If both have a timezone, coerce to the left type
/// - "UTC" and "+00:00" are considered equivalent
fn temporal_coercion_nonstrict_timezone(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Timestamp(lhs_unit, lhs_tz), Timestamp(rhs_unit, rhs_tz)) => {
            let tz = match (lhs_tz, rhs_tz) {
                // If both have a timezone, use the left timezone.
                (Some(lhs_tz), Some(_rhs_tz)) => Some(Arc::clone(lhs_tz)),
                (Some(lhs_tz), None) => Some(Arc::clone(lhs_tz)),
                (None, Some(rhs_tz)) => Some(Arc::clone(rhs_tz)),
                (None, None) => None,
            };

            let unit = timeunit_coercion(lhs_unit, rhs_unit);

            Some(Timestamp(unit, tz))
        }
        _ => temporal_coercion(lhs_type, rhs_type),
    }
}

/// Strict Timezone coercion is useful in scenarios where we cannot guarantee a stable relationship
/// between two timestamps with different timezones or do not want implicit coercion between them.
///
/// An example of this when attempting to coerce function arguments. Functions already have a mechanism
/// for defining which timestamp types they want to support, so we do not want to do any further coercion.
///
/// Coercion rules for Temporal columns: the type that both lhs and rhs can be
/// casted to for the purpose of a date computation
/// For interval arithmetic, it doesn't handle datetime type +/- interval
/// Timezone coercion is handled by the following rules:
/// - If only one has a timezone, coerce the other to match
/// - If both have a timezone, throw an error
/// - "UTC" and "+00:00" are considered equivalent
fn temporal_coercion_strict_timezone(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Timestamp(lhs_unit, lhs_tz), Timestamp(rhs_unit, rhs_tz)) => {
            let tz = match (lhs_tz, rhs_tz) {
                (Some(lhs_tz), Some(rhs_tz)) => {
                    match (lhs_tz.as_ref(), rhs_tz.as_ref()) {
                        // UTC and "+00:00" are the same by definition. Most other timezones
                        // do not have a 1-1 mapping between timezone and an offset from UTC
                        ("UTC", "+00:00") | ("+00:00", "UTC") => Some(Arc::clone(lhs_tz)),
                        (lhs, rhs) if lhs == rhs => Some(Arc::clone(lhs_tz)),
                        // can't cast across timezones
                        _ => {
                            return None;
                        }
                    }
                }
                (Some(lhs_tz), None) => Some(Arc::clone(lhs_tz)),
                (None, Some(rhs_tz)) => Some(Arc::clone(rhs_tz)),
                (None, None) => None,
            };

            let unit = timeunit_coercion(lhs_unit, rhs_unit);

            Some(Timestamp(unit, tz))
        }
        _ => temporal_coercion(lhs_type, rhs_type),
    }
}

fn temporal_math_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<(DataType, DataType)> {
    use DataType::*;

    match (lhs_type, rhs_type) {
        // Coerce Date + int -> Date + Interval
        (Date32, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((Date32, Interval(MonthDayNano)))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date32) => {
            Some((Interval(MonthDayNano), Date32))
        }
        (Date64, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((Date64, Interval(MonthDayNano)))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date64) => {
            Some((Interval(MonthDayNano), Date64))
        }
        // Coerce Date + time -> timestamp + Duration
        (Date32, Time32(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time32(_), Date32) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        (Date32, Time64(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time64(_), Date32) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        (Date64, Time32(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time32(_), Date64) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        (Date64, Time64(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time64(_), Date64) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        // Coerce Duration to match Timestamp's unit,
        // e.g. Timestamp(ms) + Duration(s) → Timestamp(ms) + Duration(ms)
        (Timestamp(ts_unit, tz), Duration(_)) => {
            Some((Timestamp(*ts_unit, tz.clone()), Duration(*ts_unit)))
        }
        (Duration(_), Timestamp(ts_unit, tz)) => {
            Some((Duration(*ts_unit), Timestamp(*ts_unit, tz.clone())))
        }
        // time - time -> Interval
        (Time32(_) | Time64(_), Time32(_) | Time64(_)) => {
            Some((Interval(MonthDayNano), Interval(MonthDayNano)))
        }
        // time + interval -> Interval
        (Time32(_) | Time64(_), Interval(_)) => {
            Some((Interval(MonthDayNano), Interval(MonthDayNano)))
        }
        (Interval(_), Time32(_) | Time64(_)) => {
            Some((Interval(MonthDayNano), Interval(MonthDayNano)))
        }
        // Interval * number => Interval
        (
            Interval(_),
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float16
            | Float32 | Float64,
        ) => Some((Interval(MonthDayNano), Interval(MonthDayNano))),
        (
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float16
            | Float32 | Float64,
            Interval(_),
        ) => Some((Interval(MonthDayNano), Interval(MonthDayNano))),
        _ => None,
    }
}

fn temporal_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    use arrow::datatypes::IntervalUnit::*;
    use arrow::datatypes::TimeUnit::*;

    match (lhs_type, rhs_type) {
        (Interval(_) | Duration(_), Interval(_) | Duration(_)) => {
            Some(Interval(MonthDayNano))
        }
        (Date32, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64)
        | (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date32) => {
            Some(Date32)
        }
        (Date64, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64)
        | (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date64) => {
            Some(Date64)
        }
        (Date64, Date32) | (Date32, Date64) => Some(Date64),
        (Date32, Time32(_)) | (Time32(_), Date32) => Some(Timestamp(Nanosecond, None)),
        (Date32, Time64(_)) | (Time64(_), Date32) => Some(Timestamp(Nanosecond, None)),
        (Date64, Time32(_)) | (Time32(_), Date64) => Some(Timestamp(Nanosecond, None)),
        (Date64, Time64(_)) | (Time64(_), Date64) => Some(Timestamp(Nanosecond, None)),
        (Time32(lhs_unit) | Time64(lhs_unit), Time32(rhs_unit) | Time64(rhs_unit)) => {
            match timeunit_coercion(lhs_unit, rhs_unit) {
                unit @ (Second | Millisecond) => Some(Time32(unit)),
                unit @ (Microsecond | Nanosecond) => Some(Time64(unit)),
            }
        }
        (Timestamp(_, None), Date64) | (Date64, Timestamp(_, None)) => {
            Some(Timestamp(Nanosecond, None))
        }
        (Timestamp(_, _tz), Date64) | (Date64, Timestamp(_, _tz)) => {
            Some(Timestamp(Nanosecond, None))
        }
        (Timestamp(_, None), Date32) | (Date32, Timestamp(_, None)) => {
            Some(Timestamp(Nanosecond, None))
        }
        (Timestamp(_, _tz), Date32) | (Date32, Timestamp(_, _tz)) => {
            Some(Timestamp(Nanosecond, None))
        }
        _ => None,
    }
}

fn timeunit_coercion(lhs_unit: &TimeUnit, rhs_unit: &TimeUnit) -> TimeUnit {
    use arrow::datatypes::TimeUnit::*;
    match (lhs_unit, rhs_unit) {
        (Second, Second) => Second,
        (Nanosecond, _) | (_, Nanosecond) => Nanosecond,
        (Microsecond, _) | (_, Microsecond) => Microsecond,
        (Millisecond, _) | (_, Millisecond) => Millisecond,
    }
}

/// Coercion rules from NULL type. Since NULL can be cast to any other type in arrow,
/// either lhs or rhs is NULL, if NULL can be cast to type of the other side, the coercion is valid.
fn null_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    match (lhs_type, rhs_type) {
        (DataType::Null, other_type) | (other_type, DataType::Null) => {
            if can_cast_types(&DataType::Null, other_type) {
                Some(other_type.clone())
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests;
