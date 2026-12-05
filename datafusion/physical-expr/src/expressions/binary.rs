// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod kernels;

use crate::PhysicalExpr;
use crate::expressions::SqlSimilarToPattern;
use crate::expressions::translate_scalar;
use crate::intervals::cp_solver::{propagate_arithmetic, propagate_comparison};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::hash::Hash;
use std::sync::Arc;

use arrow::array::*;
use arrow::buffer::NullBuffer;
use arrow::compute::kernels::boolean::{and_kleene, or_kleene};
use arrow::compute::kernels::concat_elements::concat_elements_dyn;
use arrow::compute::{SlicesIterator, cast, filter, filter_record_batch};
use arrow::datatypes::*;
use arrow::error::ArrowError;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::{Result, ScalarValue, internal_err, not_impl_err};

use datafusion_expr::binary::BinaryTypeCoercer;
use datafusion_expr::interval_arithmetic::{Interval, apply_operator};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
#[expect(deprecated)]
use datafusion_expr::statistics::Distribution::{Bernoulli, Gaussian};
#[expect(deprecated)]
use datafusion_expr::statistics::{
    Distribution, combine_bernoullis, combine_gaussians,
    create_bernoulli_from_comparison, new_generic_from_binary_op,
};
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr_common::datum::{apply, apply_cmp};
use kernels::{
    bitwise_and_dyn, bitwise_and_dyn_scalar, bitwise_or_dyn, bitwise_or_dyn_scalar,
    bitwise_shift_left_dyn, bitwise_shift_left_dyn_scalar, bitwise_shift_right_dyn,
    bitwise_shift_right_dyn_scalar, bitwise_xor_dyn, bitwise_xor_dyn_scalar,
    regex_match_dyn, regex_match_dyn_scalar,
};

/// Binary expression
#[derive(Clone, Eq)]
pub struct BinaryExpr {
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
    /// Specifies whether an error is returned on overflow or not
    fail_on_overflow: bool,
    /// Whether each child is volatile, computed once in [`BinaryExpr::new`]
    /// for `AND` / `OR` so it is not walked for every batch. `None` for other
    /// operators.
    children_volatility: Option<ChildrenVolatility>,
}

/// Whether each child of a [`BinaryExpr`] (or anything under it) is volatile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChildrenVolatility {
    left: bool,
    right: bool,
}

// `children_volatility` is derived from the children, so it is left out
impl std::fmt::Debug for BinaryExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinaryExpr")
            .field("left", &self.left)
            .field("op", &self.op)
            .field("right", &self.right)
            .field("fail_on_overflow", &self.fail_on_overflow)
            .finish()
    }
}

// Manually derive PartialEq and Hash to work around https://github.com/rust-lang/rust/issues/78808
impl PartialEq for BinaryExpr {
    fn eq(&self, other: &Self) -> bool {
        self.left.eq(&other.left)
            && self.op.eq(&other.op)
            && self.right.eq(&other.right)
            && self.fail_on_overflow.eq(&other.fail_on_overflow)
    }
}
impl Hash for BinaryExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.left.hash(state);
        self.op.hash(state);
        self.right.hash(state);
        self.fail_on_overflow.hash(state);
    }
}

impl BinaryExpr {
    /// Create new binary expression
    pub fn new(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
    ) -> Self {
        let children_volatility =
            matches!(op, Operator::And | Operator::Or).then(|| ChildrenVolatility {
                left: subtree_is_volatile(&left),
                right: subtree_is_volatile(&right),
            });
        Self {
            left,
            op,
            right,
            fail_on_overflow: false,
            children_volatility,
        }
    }

    /// Create new binary expression with explicit fail_on_overflow value
    pub fn with_fail_on_overflow(self, fail_on_overflow: bool) -> Self {
        Self {
            left: self.left,
            op: self.op,
            right: self.right,
            fail_on_overflow,
            // Same children, so the volatility is unchanged
            children_volatility: self.children_volatility,
        }
    }

    /// Whether the left child (or anything under it) is volatile
    fn left_is_volatile(&self) -> bool {
        match self.children_volatility {
            Some(v) => v.left,
            None => subtree_is_volatile(&self.left),
        }
    }

    /// Whether the right child (or anything under it) is volatile
    fn right_is_volatile(&self) -> bool {
        match self.children_volatility {
            Some(v) => v.right,
            None => subtree_is_volatile(&self.right),
        }
    }

    /// Get the left side of the binary expression
    pub fn left(&self) -> &Arc<dyn PhysicalExpr> {
        &self.left
    }

    /// Get the right side of the binary expression
    pub fn right(&self) -> &Arc<dyn PhysicalExpr> {
        &self.right
    }

    /// Get the operator for this binary expression
    pub fn op(&self) -> &Operator {
        &self.op
    }

    /// Mathematical intervals do not cover values produced by wrapping arithmetic.
    fn integer_arithmetic_may_wrap(
        &self,
        left: &Interval,
        right: &Interval,
        result: &Interval,
    ) -> bool {
        !self.fail_on_overflow
            && result.data_type().is_integer()
            && matches!(
                self.op,
                Operator::Plus | Operator::Minus | Operator::Multiply
            )
            && (result.is_unbounded()
                || unsigned_subtraction_may_underflow(self.op, left, right, result))
    }

    /// Wrapping on overflow breaks monotonicity (e.g. the sum of two
    /// ascending `UInt8` columns can wrap back to small values), so the
    /// derived ordering is kept only when overflow is impossible. `time ±
    /// interval` wraps around the 24-hour clock even in checked mode, so it
    /// never preserves ordering.
    fn arithmetic_sort_properties(
        &self,
        sort_properties: SortProperties,
        l_range: &Interval,
        r_range: &Interval,
        range: &Interval,
    ) -> SortProperties {
        if sort_properties == SortProperties::Singleton {
            return sort_properties;
        }
        let wraps_in_domain = match self.op {
            Operator::Plus => {
                is_time_plus_interval(&l_range.data_type(), &r_range.data_type())
            }
            Operator::Minus => {
                is_time_minus_interval(&l_range.data_type(), &r_range.data_type())
            }
            _ => false,
        };
        let cannot_overflow = !range.is_unbounded()
            && !unsigned_subtraction_may_underflow(self.op, l_range, r_range, range);
        if !wraps_in_domain && (self.fail_on_overflow || cannot_overflow) {
            sort_properties
        } else {
            SortProperties::Unordered
        }
    }
}

/// Returns `true` unless `l_range - r_range` provably stays within an unsigned
/// domain.
///
/// [`Interval`] standardizes an underflowed (i.e. `null`) lower bound of an
/// unsigned type back to zero, so an apparently bounded result range is not
/// enough to rule out wrapping here -- e.g. `[0, 10] - [0, 10]` over `UInt32`
/// yields `[0, 10]` even though `0 - 10` wraps to `u32::MAX`. Compare the
/// endpoints that produce the smallest difference instead.
fn unsigned_subtraction_may_underflow(
    op: Operator,
    l_range: &Interval,
    r_range: &Interval,
    range: &Interval,
) -> bool {
    if op != Operator::Minus || !range.data_type().is_unsigned_integer() {
        return false;
    }
    let (smallest_lhs, largest_rhs) = (l_range.lower(), r_range.upper());
    if smallest_lhs.is_null() || largest_rhs.is_null() {
        return true;
    }
    // Operands of differing types compare as incomparable, in which case we
    // conservatively assume an underflow is possible.
    !matches!(
        smallest_lhs.partial_cmp(largest_rhs),
        Some(Ordering::Greater | Ordering::Equal)
    )
}

impl std::fmt::Display for BinaryExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // Put parentheses around child binary expressions so that we can see the difference
        // between `(a OR b) AND c` and `a OR (b AND c)`. We only insert parentheses when needed,
        // based on operator precedence. For example, `(a AND b) OR c` and `a AND b OR c` are
        // equivalent and the parentheses are not necessary.

        fn write_child(
            f: &mut std::fmt::Formatter,
            expr: &dyn PhysicalExpr,
            precedence: u8,
        ) -> std::fmt::Result {
            if let Some(child) = expr.downcast_ref::<BinaryExpr>() {
                let p = child.op.precedence();
                if p == 0 || p < precedence {
                    write!(f, "({child})")?;
                } else {
                    write!(f, "{child}")?;
                }
            } else {
                write!(f, "{expr}")?;
            }

            Ok(())
        }

        let precedence = self.op.precedence();
        write_child(f, self.left.as_ref(), precedence)?;
        write!(f, " {} ", self.op)?;
        write_child(f, self.right.as_ref(), precedence)
    }
}

/// Invoke a boolean kernel on a pair of arrays
#[inline]
fn boolean_op(
    left: &dyn Array,
    right: &dyn Array,
    op: impl FnOnce(&BooleanArray, &BooleanArray) -> Result<BooleanArray, ArrowError>,
) -> Result<Arc<dyn Array + 'static>, ArrowError> {
    let ll = as_boolean_array(left).expect("boolean_op failed to downcast left array");
    let rr = as_boolean_array(right).expect("boolean_op failed to downcast right array");
    op(ll, rr).map(|t| Arc::new(t) as _)
}

/// Returns true if both operands are Date types (Date32 or Date64)
/// Used to detect Date - Date operations which should return Int64 (days difference)
fn is_date_minus_date(lhs: &DataType, rhs: &DataType) -> bool {
    matches!(
        (lhs, rhs),
        (DataType::Date32, DataType::Date32) | (DataType::Date64, DataType::Date64)
    )
}

/// Milliseconds per day, used for Date64 subtraction.
const MILLIS_PER_DAY: i64 = 86_400_000;

/// Evaluates `Date32 - Date32` or `Date64 - Date64`, returning the difference in
/// whole days as `Int64`.
///
/// This matches the behavior of PostgreSQL, DuckDB, and MySQL, where
/// `date - date` yields an integer day count rather than an interval.
fn apply_date_subtraction(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
) -> Result<ColumnarValue> {
    match (lhs.data_type(), rhs.data_type()) {
        (DataType::Date32, DataType::Date32) => {
            subtract_date_to_days::<Date32Type>(lhs, rhs, |l, r| l - r)
        }
        (DataType::Date64, DataType::Date64) => {
            subtract_date_to_days::<Date64Type>(lhs, rhs, |l, r| {
                l.wrapping_sub(r) / MILLIS_PER_DAY
            })
        }
        (_, _) => unreachable!("apply_date_subtraction called with non-date types"),
    }
}

/// Generic date subtraction: operates directly on the native primitive values
/// of `T` (i32 for Date32, i64 for Date64), applying `day_diff_fn` to produce
/// an Int64 day count.
fn subtract_date_to_days<T: ArrowPrimitiveType>(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    day_diff_fn: impl Fn(i64, i64) -> i64,
) -> Result<ColumnarValue>
where
    T::Native: Copy + Into<i64>,
{
    /// Extract the date value as `i64`. Returns `None` for null scalars.
    fn date_scalar_to_i64<P: ArrowPrimitiveType>(
        scalar: &ScalarValue,
    ) -> Result<Option<i64>> {
        match scalar {
            ScalarValue::Date32(value) if P::DATA_TYPE == DataType::Date32 => {
                Ok(value.map(i64::from))
            }
            ScalarValue::Date64(value) if P::DATA_TYPE == DataType::Date64 => Ok(*value),
            other => {
                internal_err!(
                    "{} date scalar expected, got: {}",
                    P::DATA_TYPE,
                    other.data_type()
                )
            }
        }
    }

    match (lhs, rhs) {
        (ColumnarValue::Array(left), ColumnarValue::Array(right)) => {
            let left = left.as_primitive::<T>();
            let right = right.as_primitive::<T>();
            let result: Int64Array =
                arrow::compute::binary::<_, _, _, Int64Type>(left, right, |l, r| {
                    day_diff_fn(l.into(), r.into())
                })?;
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        (ColumnarValue::Array(left), ColumnarValue::Scalar(right)) => {
            let left = left.as_primitive::<T>();
            match date_scalar_to_i64::<T>(right)? {
                Some(right_val) => {
                    let result: Int64Array =
                        left.unary(|l| day_diff_fn(l.into(), right_val));
                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                None => Ok(ColumnarValue::Scalar(ScalarValue::Int64(None))),
            }
        }
        (ColumnarValue::Scalar(left), ColumnarValue::Array(right)) => {
            let right = right.as_primitive::<T>();
            match date_scalar_to_i64::<T>(left)? {
                Some(left_val) => {
                    let result: Int64Array =
                        right.unary(|r| day_diff_fn(left_val, r.into()));
                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                None => Ok(ColumnarValue::Scalar(ScalarValue::Int64(None))),
            }
        }
        (ColumnarValue::Scalar(left), ColumnarValue::Scalar(right)) => {
            let left_val = date_scalar_to_i64::<T>(left)?;
            let right_val = date_scalar_to_i64::<T>(right)?;
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(
                left_val.zip(right_val).map(|(l, r)| day_diff_fn(l, r)),
            )))
        }
    }
}

/// Returns true for `time + interval` or `interval + time`.
fn is_time_plus_interval(lhs: &DataType, rhs: &DataType) -> bool {
    matches!(
        (lhs, rhs),
        (
            DataType::Time32(_) | DataType::Time64(_),
            DataType::Interval(_)
        ) | (
            DataType::Interval(_),
            DataType::Time32(_) | DataType::Time64(_)
        )
    )
}

/// Returns true for `time - interval`.
fn is_time_minus_interval(lhs: &DataType, rhs: &DataType) -> bool {
    matches!(
        (lhs, rhs),
        (
            DataType::Time32(_) | DataType::Time64(_),
            DataType::Interval(_)
        )
    )
}

/// Evaluates `time + interval`, `interval + time`, or `time - interval`, returning a
/// `time` wrapped within the 24-hour clock to match PostgreSQL and DuckDB (e.g.
/// `time '23:30' + interval '2 hours'` is `01:30:00`). arrow's arithmetic kernels do
/// not implement time-of-day arithmetic, so it is handled here.
///
/// The result keeps the input time's unit; the interval (normalized to `MonthDayNano`
/// by the coercion layer) is applied at nanosecond precision and floored to that unit,
/// mirroring `timestamp(unit) + interval`. Only the sub-day portion of the interval
/// affects a time-of-day -- whole months and days are ignored, matching PostgreSQL. The
/// floor is applied after the sign, so `time(s) + interval '1 nanosecond'` is a no-op
/// while `time(s) - interval '1 nanosecond'` rolls back a second, exactly as the
/// timestamp case does.
fn apply_time_interval(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    subtract: bool,
) -> Result<ColumnarValue> {
    // The `time` operand determines the result type; the other is the interval.
    let (time, interval) = if matches!(lhs.data_type(), DataType::Interval(_)) {
        (rhs, lhs)
    } else {
        (lhs, rhs)
    };

    // Dispatch on the time unit; `ns_per_unit` converts the interval's nanoseconds to
    // that unit, and the arithmetic is done (and wrapped) at that resolution.
    match time.data_type() {
        DataType::Time32(TimeUnit::Second) => wrap_time_interval::<Time32SecondType>(
            time,
            interval,
            subtract,
            1_000_000_000,
        ),
        DataType::Time32(TimeUnit::Millisecond) => {
            wrap_time_interval::<Time32MillisecondType>(
                time, interval, subtract, 1_000_000,
            )
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            wrap_time_interval::<Time64MicrosecondType>(time, interval, subtract, 1_000)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            wrap_time_interval::<Time64NanosecondType>(time, interval, subtract, 1)
        }
        other => internal_err!("time operand expected, got: {other}"),
    }
}

/// Adds or subtracts an interval to/from a `time` of arrow primitive type `T`, wrapping
/// the result within the 24-hour clock and keeping the type `T`. `ns_per_unit` is the
/// number of nanoseconds in one unit of `T` (e.g. `1_000` for microseconds).
fn wrap_time_interval<T: ArrowPrimitiveType>(
    time: &ColumnarValue,
    interval: &ColumnarValue,
    subtract: bool,
    ns_per_unit: i64,
) -> Result<ColumnarValue>
where
    T::Native: Copy + Into<i64> + TryFrom<i64>,
{
    /// Nanoseconds in a 24-hour day.
    const DAY_NANOS: i64 = 86_400_000_000_000;
    // Units in a 24-hour day, at `T`'s resolution.
    let day_units = DAY_NANOS / ns_per_unit;

    // Wraps `time ± interval` into `[0, day_units)`. The interval is reduced modulo a day
    // (so the sum stays within `i64`), applied at nanosecond precision, then floored to
    // `T`'s unit -- matching `timestamp(unit) ± interval`. Because the floor is applied
    // after the sign, `time(s) - interval '1 nanosecond'` rolls back a full second, just
    // as the timestamp case does, while `time(s) + interval '1 nanosecond'` is a no-op.
    // `div_euclid`/`rem_euclid` floor toward negative infinity, so the wrapped value stays
    // in `[0, day_units)`, which always fits `T::Native`.
    let wrap = |time_unit: i64, iv: IntervalMonthDayNano| -> T::Native {
        let iv_ns = iv.nanoseconds % DAY_NANOS;
        let signed_ns = if subtract { -iv_ns } else { iv_ns };
        let delta = signed_ns.div_euclid(ns_per_unit);
        let wrapped = (time_unit + delta).rem_euclid(day_units);
        T::Native::try_from(wrapped).unwrap_or_default()
    };

    /// Extracts an `Interval(MonthDayNano)` scalar.
    fn interval_scalar(scalar: &ScalarValue) -> Result<Option<IntervalMonthDayNano>> {
        match scalar {
            ScalarValue::IntervalMonthDayNano(value) => Ok(*value),
            other => internal_err!(
                "Interval(MonthDayNano) scalar expected, got: {}",
                other.data_type()
            ),
        }
    }

    /// Extracts a time scalar as its unit count since midnight.
    fn time_scalar_units(scalar: &ScalarValue) -> Result<Option<i64>> {
        match scalar {
            ScalarValue::Time32Second(value) | ScalarValue::Time32Millisecond(value) => {
                Ok(value.map(i64::from))
            }
            ScalarValue::Time64Microsecond(value)
            | ScalarValue::Time64Nanosecond(value) => Ok(*value),
            other => {
                internal_err!("time scalar expected, got: {}", other.data_type())
            }
        }
    }

    /// Builds a time scalar of type `P` from a unit count.
    fn time_scalar<P: ArrowPrimitiveType>(value: Option<i64>) -> ScalarValue {
        match P::DATA_TYPE {
            DataType::Time32(TimeUnit::Second) => {
                ScalarValue::Time32Second(value.map(|v| v as i32))
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                ScalarValue::Time32Millisecond(value.map(|v| v as i32))
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                ScalarValue::Time64Microsecond(value)
            }
            _ => ScalarValue::Time64Nanosecond(value),
        }
    }

    match (time, interval) {
        (ColumnarValue::Array(time), ColumnarValue::Array(interval)) => {
            let time = time.as_primitive::<T>();
            let interval = interval.as_primitive::<IntervalMonthDayNanoType>();
            let result: PrimitiveArray<T> =
                arrow::compute::binary(time, interval, |t, iv| wrap(t.into(), iv))?;
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        (ColumnarValue::Array(time), ColumnarValue::Scalar(interval)) => {
            let time = time.as_primitive::<T>();
            match interval_scalar(interval)? {
                Some(iv) => {
                    let result: PrimitiveArray<T> = time.unary(|t| wrap(t.into(), iv));
                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                None => Ok(ColumnarValue::Scalar(time_scalar::<T>(None))),
            }
        }
        (ColumnarValue::Scalar(time), ColumnarValue::Array(interval)) => {
            let interval = interval.as_primitive::<IntervalMonthDayNanoType>();
            match time_scalar_units(time)? {
                Some(t) => {
                    let result: PrimitiveArray<T> = interval.unary(|iv| wrap(t, iv));
                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                None => Ok(ColumnarValue::Scalar(time_scalar::<T>(None))),
            }
        }
        (ColumnarValue::Scalar(time), ColumnarValue::Scalar(interval)) => {
            let result = time_scalar_units(time)?
                .zip(interval_scalar(interval)?)
                .map(|(t, iv)| wrap(t, iv).into());
            Ok(ColumnarValue::Scalar(time_scalar::<T>(result)))
        }
    }
}

impl PhysicalExpr for BinaryExpr {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        BinaryTypeCoercer::new(
            &self.left.data_type(input_schema)?,
            &self.op,
            &self.right.data_type(input_schema)?,
        )
        .get_result_type()
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        match self.op {
            Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => Ok(false),
            _ => {
                Ok(self.left.nullable(input_schema)?
                    || self.right.nullable(input_schema)?)
            }
        }
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        use arrow::compute::kernels::numeric::*;

        if self.op == Operator::And {
            return self.evaluate_conjunction(batch);
        }

        // Evaluate left-hand side expression.
        let lhs = self.left.evaluate(batch)?;

        // Check if we can apply short-circuit evaluation.
        if self.op == Operator::Or {
            match check_short_circuit_for_or(&lhs, self.right_is_volatile()) {
                ShortCircuitStrategy::None => {}
                ShortCircuitStrategy::ReturnLeft => return Ok(lhs),
                ShortCircuitStrategy::ReturnRight => {
                    let rhs = self.right.evaluate(batch)?;
                    return Ok(rhs);
                }
                ShortCircuitStrategy::PreSelection { mask, fill_value } => {
                    return self.evaluate_pre_selection(batch, lhs, &mask, fill_value);
                }
            }
        }

        let rhs = match self.right.evaluate(batch) {
            Ok(rhs) => rhs,
            // A deterministic RHS may fail on rows the LHS already decided
            // (e.g. `x = 0 OR 1 / x > 1`), so retry on the undecided rows only.
            Err(e) if self.op == Operator::Or => {
                // Treating the RHS as volatile gives `PreSelection` exactly
                // when some rows are decided and some are not.
                return match check_short_circuit_for_or(&lhs, true) {
                    ShortCircuitStrategy::PreSelection { mask, fill_value } => {
                        self.evaluate_pre_selection(batch, lhs, &mask, fill_value)
                    }
                    _ => Err(e),
                };
            }
            Err(e) => return Err(e),
        };
        let left_data_type = lhs.data_type();
        let right_data_type = rhs.data_type();

        match self.op {
            // `time ± interval` returns a wrapped `time` (PostgreSQL/DuckDB
            // semantics); arrow's arithmetic kernels don't implement it.
            Operator::Plus
                if is_time_plus_interval(&left_data_type, &right_data_type) =>
            {
                return apply_time_interval(&lhs, &rhs, false);
            }
            Operator::Minus
                if is_time_minus_interval(&left_data_type, &right_data_type) =>
            {
                return apply_time_interval(&lhs, &rhs, true);
            }
            Operator::Plus if self.fail_on_overflow => return apply(&lhs, &rhs, add),
            Operator::Plus => return apply(&lhs, &rhs, add_wrapping),
            // Special case: Date - Date returns Int64 (days difference)
            // This aligns with PostgreSQL, DuckDB, and MySQL behavior
            Operator::Minus if is_date_minus_date(&left_data_type, &right_data_type) => {
                return apply_date_subtraction(&lhs, &rhs);
            }
            Operator::Minus if self.fail_on_overflow => return apply(&lhs, &rhs, sub),
            Operator::Minus => return apply(&lhs, &rhs, sub_wrapping),
            Operator::Multiply if self.fail_on_overflow => return apply(&lhs, &rhs, mul),
            Operator::Multiply => return apply(&lhs, &rhs, mul_wrapping),
            Operator::Divide => return apply(&lhs, &rhs, div),
            Operator::Modulo => return apply(&lhs, &rhs, rem),

            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::Gt
            | Operator::LtEq
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
            | Operator::LikeMatch
            | Operator::ILikeMatch
            | Operator::NotLikeMatch
            | Operator::NotILikeMatch => {
                return apply_cmp(self.op, &lhs, &rhs);
            }
            _ => {}
        }

        // Derive the result type from the types of the evaluated children, which
        // also rejects invalid operand types. `self.data_type` would recompute the
        // types of the entire subtree, which is quadratic in the depth of AND/OR
        // chains.
        let result_type =
            BinaryTypeCoercer::new(&left_data_type, &self.op, &right_data_type)
                .get_result_type()?;

        // If the left-hand side is an array and the right-hand side is a non-null scalar, try the optimized kernel.
        if let (ColumnarValue::Array(array), ColumnarValue::Scalar(scalar)) = (&lhs, &rhs)
            && !scalar.is_null()
            && let Some(result_array) =
                self.evaluate_array_scalar(array, scalar.clone())?
        {
            let final_array = result_array
                .and_then(|a| to_result_type_array(&self.op, a, &result_type));
            return final_array.map(ColumnarValue::Array);
        }

        // if both arrays or both literals - extract arrays and continue execution
        let (left, right) = (
            lhs.into_array(batch.num_rows())?,
            rhs.into_array(batch.num_rows())?,
        );
        self.evaluate_with_resolved_args(left, &left_data_type, right, &right_data_type)
            .map(ColumnarValue::Array)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(
            BinaryExpr::new(Arc::clone(&children[0]), self.op, Arc::clone(&children[1]))
                .with_fail_on_overflow(self.fail_on_overflow),
        ))
    }

    fn evaluate_bounds(&self, children: &[&Interval]) -> Result<Interval> {
        // Get children intervals:
        let left_interval = children[0];
        let right_interval = children[1];
        // Calculate current node's interval:
        let result = apply_operator(&self.op, left_interval, right_interval)?;
        if self.integer_arithmetic_may_wrap(left_interval, right_interval, &result) {
            Interval::make_unbounded(&result.data_type())
        } else {
            Ok(result)
        }
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        children: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        // Get children intervals.
        let left_interval = children[0];
        let right_interval = children[1];

        if left_interval.data_type().is_integer()
            && right_interval.data_type().is_integer()
            && matches!(
                self.op,
                Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Divide
            )
        {
            // Integer division truncates: a / 2 = 1 permits both 2 and 3.
            // Wrapping arithmetic is likewise not invertible over mathematical
            // intervals. Keep the input domains rather than exclude valid rows.
            let contains_zero = |range: &Interval| -> Result<bool> {
                range.contains_value(ScalarValue::new_zero(&range.data_type())?)
            };
            // If an operand can be zero, a zero product does not constrain
            // the other operand. Dividing the parent interval loses that case.
            let zero_product = self.op == Operator::Multiply
                && contains_zero(interval)?
                && (contains_zero(left_interval)? || contains_zero(right_interval)?);
            if self.op == Operator::Divide
                || zero_product
                || self.integer_arithmetic_may_wrap(
                    left_interval,
                    right_interval,
                    &apply_operator(&self.op, left_interval, right_interval)?,
                )
            {
                return Ok(Some(vec![]));
            }
        }

        if self.op.eq(&Operator::And) {
            if interval.eq(&Interval::TRUE) {
                // A certainly true logical conjunction can only derive from possibly
                // true operands. Otherwise, we prove infeasibility.
                Ok((!left_interval.eq(&Interval::FALSE)
                    && !right_interval.eq(&Interval::FALSE))
                .then(|| vec![Interval::TRUE, Interval::TRUE]))
            } else if interval.eq(&Interval::FALSE) {
                // If the logical conjunction is certainly false, one of the
                // operands must be false. However, it's not always possible to
                // determine which operand is false, leading to different scenarios.

                // If one operand is certainly true and the other one is uncertain,
                // then the latter must be certainly false.
                if left_interval.eq(&Interval::TRUE)
                    && right_interval.eq(&Interval::TRUE_OR_FALSE)
                {
                    Ok(Some(vec![Interval::TRUE, Interval::FALSE]))
                } else if right_interval.eq(&Interval::TRUE)
                    && left_interval.eq(&Interval::TRUE_OR_FALSE)
                {
                    Ok(Some(vec![Interval::FALSE, Interval::TRUE]))
                }
                // If both children are uncertain, or if one is certainly false,
                // we cannot conclusively refine their intervals. In this case,
                // propagation does not result in any interval changes.
                else {
                    Ok(Some(vec![]))
                }
            } else {
                // An uncertain logical conjunction result can not shrink the
                // end-points of its children.
                Ok(Some(vec![]))
            }
        } else if self.op.eq(&Operator::Or) {
            if interval.eq(&Interval::FALSE) {
                // A certainly false logical disjunction can only derive from certainly
                // false operands. Otherwise, we prove infeasibility.
                Ok((!left_interval.eq(&Interval::TRUE)
                    && !right_interval.eq(&Interval::TRUE))
                .then(|| vec![Interval::FALSE, Interval::FALSE]))
            } else if interval.eq(&Interval::TRUE) {
                // If the logical disjunction is certainly true, one of the
                // operands must be true. However, it's not always possible to
                // determine which operand is true, leading to different scenarios.

                // If one operand is certainly false and the other one is uncertain,
                // then the latter must be certainly true.
                if left_interval.eq(&Interval::FALSE)
                    && right_interval.eq(&Interval::TRUE_OR_FALSE)
                {
                    Ok(Some(vec![Interval::FALSE, Interval::TRUE]))
                } else if right_interval.eq(&Interval::FALSE)
                    && left_interval.eq(&Interval::TRUE_OR_FALSE)
                {
                    Ok(Some(vec![Interval::TRUE, Interval::FALSE]))
                }
                // If both children are uncertain, or if one is certainly true,
                // we cannot conclusively refine their intervals. In this case,
                // propagation does not result in any interval changes.
                else {
                    Ok(Some(vec![]))
                }
            } else {
                // An uncertain logical disjunction result can not shrink the
                // end-points of its children.
                Ok(Some(vec![]))
            }
        } else if self.op.supports_propagation() {
            Ok(
                propagate_comparison(&self.op, interval, left_interval, right_interval)?
                    .map(|(left, right)| vec![left, right]),
            )
        } else {
            Ok(
                propagate_arithmetic(&self.op, interval, left_interval, right_interval)?
                    .map(|(left, right)| vec![left, right]),
            )
        }
    }

    #[expect(deprecated)]
    fn evaluate_statistics(&self, children: &[&Distribution]) -> Result<Distribution> {
        let (left, right) = (children[0], children[1]);

        if self.op.is_numerical_operators() {
            // We might be able to construct the output statistics more accurately,
            // without falling back to an unknown distribution, if we are dealing
            // with Gaussian distributions and numerical operations.
            if let (Gaussian(left), Gaussian(right)) = (left, right)
                && let Some(result) = combine_gaussians(&self.op, left, right)?
            {
                return Ok(Gaussian(result));
            }
        } else if self.op.is_logic_operator() {
            // If we are dealing with logical operators, we expect (and can only
            // operate on) Bernoulli distributions.
            return if let (Bernoulli(left), Bernoulli(right)) = (left, right) {
                combine_bernoullis(&self.op, left, right).map(Bernoulli)
            } else {
                internal_err!(
                    "Logical operators are only compatible with `Bernoulli` distributions"
                )
            };
        } else if self.op.supports_propagation() {
            // If we are handling comparison operators, we expect (and can only
            // operate on) numeric distributions.
            return create_bernoulli_from_comparison(&self.op, left, right);
        }
        // Fall back to an unknown distribution with only summary statistics:
        new_generic_from_binary_op(&self.op, left, right)
    }

    /// For each operator, [`BinaryExpr`] has distinct rules.
    /// TODO: There may be rules specific to some data types and expression ranges.
    fn get_properties(&self, children: &[ExprProperties]) -> Result<ExprProperties> {
        let (l_order, l_range) = (children[0].sort_properties, &children[0].range);
        let (r_order, r_range) = (children[1].sort_properties, &children[1].range);
        match self.op() {
            Operator::Plus => {
                let range = self.evaluate_bounds(&[l_range, r_range])?;
                Ok(ExprProperties {
                    sort_properties: self.arithmetic_sort_properties(
                        l_order.add(&r_order),
                        l_range,
                        r_range,
                        &range,
                    ),
                    range,
                    preserves_lex_ordering: false,
                    strictly_order_preserving: false,
                })
            }
            Operator::Minus => {
                let range = self.evaluate_bounds(&[l_range, r_range])?;
                Ok(ExprProperties {
                    sort_properties: self.arithmetic_sort_properties(
                        l_order.sub(&r_order),
                        l_range,
                        r_range,
                        &range,
                    ),
                    range,
                    preserves_lex_ordering: false,
                    strictly_order_preserving: false,
                })
            }
            Operator::Gt => Ok(ExprProperties {
                sort_properties: l_order.gt_or_gteq(&r_order),
                range: l_range.gt(r_range)?,
                preserves_lex_ordering: false,
                strictly_order_preserving: false,
            }),
            Operator::GtEq => Ok(ExprProperties {
                sort_properties: l_order.gt_or_gteq(&r_order),
                range: l_range.gt_eq(r_range)?,
                preserves_lex_ordering: false,
                strictly_order_preserving: false,
            }),
            Operator::Lt => Ok(ExprProperties {
                sort_properties: r_order.gt_or_gteq(&l_order),
                range: l_range.lt(r_range)?,
                preserves_lex_ordering: false,
                strictly_order_preserving: false,
            }),
            Operator::LtEq => Ok(ExprProperties {
                sort_properties: r_order.gt_or_gteq(&l_order),
                range: l_range.lt_eq(r_range)?,
                preserves_lex_ordering: false,
                strictly_order_preserving: false,
            }),
            Operator::And => Ok(ExprProperties {
                sort_properties: l_order.and(&r_order),
                range: l_range.and(r_range)?,
                preserves_lex_ordering: false,
                strictly_order_preserving: false,
            }),
            Operator::Or => Ok(ExprProperties {
                sort_properties: l_order.or(&r_order),
                range: l_range.or(r_range)?,
                preserves_lex_ordering: false,
                strictly_order_preserving: false,
            }),
            _ => Ok(ExprProperties::new_unknown()),
        }
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn write_child(
            f: &mut std::fmt::Formatter,
            expr: &dyn PhysicalExpr,
            precedence: u8,
        ) -> std::fmt::Result {
            if let Some(child) = expr.downcast_ref::<BinaryExpr>() {
                let p = child.op.precedence();
                if p == 0 || p < precedence {
                    write!(f, "(")?;
                    child.fmt_sql(f)?;
                    write!(f, ")")
                } else {
                    child.fmt_sql(f)
                }
            } else {
                expr.fmt_sql(f)
            }
        }

        let precedence = self.op.precedence();
        write_child(f, self.left.as_ref(), precedence)?;
        write!(f, " {} ", self.op)?;
        write_child(f, self.right.as_ref(), precedence)
    }

    fn short_circuits(&self) -> bool {
        matches!(self.op, Operator::And | Operator::Or)
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalExprNode>> {
        use datafusion_proto_models::protobuf;

        let Self {
            left,
            op,
            right,
            fail_on_overflow,
            // Derived from the children, not serialized
            children_volatility: _,
        } = self;

        // Linearize a nested binary expression tree with the same operator and
        // overflow policy into flat operands to avoid deep recursion in proto.
        let mut operand_refs: Vec<&Arc<dyn PhysicalExpr>> = vec![right];
        let mut current_left = left;
        loop {
            match current_left.downcast_ref::<BinaryExpr>() {
                Some(bin)
                    if bin.op == *op && bin.fail_on_overflow == *fail_on_overflow =>
                {
                    operand_refs.push(&bin.right);
                    current_left = &bin.left;
                }
                _ => {
                    operand_refs.push(current_left);
                    break;
                }
            }
        }
        // Reverse so operands are ordered from left innermost to right outermost.
        operand_refs.reverse();

        let operands = ctx.encode_children_expressions(operand_refs)?;

        Ok(Some(protobuf::PhysicalExprNode {
            expr_id: None,
            expr_type: Some(protobuf::physical_expr_node::ExprType::BinaryExpr(
                Box::new(protobuf::PhysicalBinaryExprNode {
                    l: None,
                    r: None,
                    op: format!("{op:?}"),
                    operands,
                    fail_on_overflow: *fail_on_overflow,
                }),
            )),
        }))
    }
}

#[cfg(feature = "proto")]
impl BinaryExpr {
    /// Reconstruct a [`BinaryExpr`] (or a left-deep tree of them when the proto
    /// uses the linearized `operands` form) from its protobuf representation.
    ///
    /// Takes the whole [`PhysicalExprNode`] — the exact inverse of what
    /// [`PhysicalExpr::try_to_proto`] produces — so every expression's
    /// `try_from_proto` shares one signature. The operator string is parsed
    /// via the canonical [`Operator::from_proto_name`] mapping, so no `op`
    /// argument needs to be threaded in by the caller.
    ///
    /// [`PhysicalExprNode`]: datafusion_proto_models::protobuf::PhysicalExprNode
    /// [`PhysicalExpr::try_to_proto`]: datafusion_physical_expr_common::physical_expr::PhysicalExpr::try_to_proto
    /// [`PhysicalExprDecodeCtx::decode`]: datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx::decode
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalExprNode,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        use datafusion_physical_expr_common::expect_expr_variant;
        use datafusion_proto_models::protobuf;
        let node = expect_expr_variant!(
            node,
            protobuf::physical_expr_node::ExprType::BinaryExpr,
            "BinaryExpr",
        );
        let protobuf::PhysicalBinaryExprNode {
            l,
            r,
            op,
            operands,
            fail_on_overflow,
        } = node.as_ref();
        let op = Operator::from_proto_name(op).ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(format!(
                "Unsupported binary operator '{op}'"
            ))
        })?;

        if !operands.is_empty() {
            // New linearized format: reduce the flat operands list back into
            // a nested binary expression tree.
            let operands = ctx.decode_children_expressions(operands)?;

            if operands.len() < 2 {
                return internal_err!(
                    "A binary expression must always have at least 2 operands"
                );
            }

            Ok(operands
                .into_iter()
                .reduce(|left, right| {
                    Arc::new(
                        BinaryExpr::new(left, op, right)
                            .with_fail_on_overflow(*fail_on_overflow),
                    ) as Arc<dyn PhysicalExpr>
                })
                .expect("Binary expression could not be reduced to a single expression."))
        } else {
            // Legacy format with l/r fields.
            let left =
                ctx.decode_required_expression(l.as_deref(), "BinaryExpr", "left")?;
            let right =
                ctx.decode_required_expression(r.as_deref(), "BinaryExpr", "right")?;
            Ok(Arc::new(
                BinaryExpr::new(left, op, right).with_fail_on_overflow(*fail_on_overflow),
            ))
        }
    }
}

/// Casts dictionary array to result type for binary numerical operators. Such operators
/// between array and scalar produce a dictionary array other than primitive array of the
/// same operators between array and array. This leads to inconsistent result types causing
/// errors in the following query execution. For such operators between array and scalar,
/// we cast the dictionary array to primitive array.
fn to_result_type_array(
    op: &Operator,
    array: ArrayRef,
    result_type: &DataType,
) -> Result<ArrayRef> {
    if array.data_type() == result_type {
        Ok(array)
    } else if op.is_numerical_operators() {
        match array.data_type() {
            DataType::Dictionary(_, value_type) => {
                if value_type.as_ref() == result_type {
                    Ok(cast(&array, result_type)?)
                } else {
                    internal_err!(
                        "Incompatible Dictionary value type {value_type} with result type {result_type} of Binary operator {op:?}"
                    )
                }
            }
            _ => Ok(array),
        }
    } else {
        Ok(array)
    }
}

impl BinaryExpr {
    /// Evaluate the expression of the left input is an array and
    /// right is literal - use scalar operations
    fn evaluate_array_scalar(
        &self,
        array: &dyn Array,
        scalar: ScalarValue,
    ) -> Result<Option<Result<ArrayRef>>> {
        use Operator::*;
        let scalar_result = match &self.op {
            RegexMatch => regex_match_dyn_scalar(array, &scalar, false, false),
            RegexIMatch => regex_match_dyn_scalar(array, &scalar, false, true),
            RegexNotMatch => regex_match_dyn_scalar(array, &scalar, true, false),
            RegexNotIMatch => regex_match_dyn_scalar(array, &scalar, true, true),
            BitwiseAnd => bitwise_and_dyn_scalar(array, scalar),
            BitwiseOr => bitwise_or_dyn_scalar(array, scalar),
            BitwiseXor => bitwise_xor_dyn_scalar(array, scalar),
            BitwiseShiftRight => bitwise_shift_right_dyn_scalar(array, scalar),
            BitwiseShiftLeft => bitwise_shift_left_dyn_scalar(array, scalar),
            // if scalar operation is not supported - fallback to array implementation
            _ => None,
        };

        Ok(scalar_result)
    }

    fn evaluate_with_resolved_args(
        &self,
        left: Arc<dyn Array>,
        left_data_type: &DataType,
        right: Arc<dyn Array>,
        right_data_type: &DataType,
    ) -> Result<ArrayRef> {
        use Operator::*;
        match &self.op {
            IsDistinctFrom | IsNotDistinctFrom | Lt | LtEq | Gt | GtEq | Eq | NotEq
            | Plus | Minus | Multiply | Divide | Modulo | LikeMatch | ILikeMatch
            | NotLikeMatch | NotILikeMatch | And => unreachable!(),
            Or => {
                if left_data_type == &DataType::Boolean {
                    Ok(boolean_op(&left, &right, or_kleene)?)
                } else {
                    internal_err!(
                        "Cannot evaluate binary expression {:?} with types {:?} and {:?}",
                        self.op,
                        left_data_type,
                        right_data_type
                    )
                }
            }
            RegexMatch => regex_match_dyn(&left, &right, false, false),
            RegexIMatch => regex_match_dyn(&left, &right, false, true),
            RegexNotMatch => regex_match_dyn(&left, &right, true, false),
            RegexNotIMatch => regex_match_dyn(&left, &right, true, true),
            BitwiseAnd => bitwise_and_dyn(left, right),
            BitwiseOr => bitwise_or_dyn(left, right),
            BitwiseXor => bitwise_xor_dyn(left, right),
            BitwiseShiftRight => bitwise_shift_right_dyn(left, right),
            BitwiseShiftLeft => bitwise_shift_left_dyn(left, right),
            StringConcat => concat_elements_dyn(&left, &right).map_err(|e| e.into()),
            AtArrow | ArrowAt | Arrow | LongArrow | HashArrow | HashLongArrow | AtAt
            | HashMinus | AtQuestion | Question | QuestionAnd | QuestionPipe
            | IntegerDivide | Colon | Overlap => {
                not_impl_err!(
                    "Binary operator '{:?}' is not supported in the physical expr",
                    self.op
                )
            }
        }
    }

    /// Evaluates the RHS of `OR` only on the rows selected by `mask` (the rows
    /// whose result depends on the RHS); the other rows are `fill_value`.
    fn evaluate_pre_selection(
        &self,
        batch: &RecordBatch,
        lhs: ColumnarValue,
        mask: &BooleanArray,
        fill_value: bool,
    ) -> Result<ColumnarValue> {
        // Use `filter_record_batch` directly because `evaluate_selection`
        // scatters the RHS back to the original batch length.
        let selection_batch = filter_record_batch(batch, mask)?;
        let right_ret = self.right.evaluate(&selection_batch)?;

        match &right_ret {
            ColumnarValue::Array(array) => {
                let boolean_array = array.as_boolean();
                // If the RHS is uniform on the selected rows, the whole
                // expression collapses and no scatter is needed.
                if boolean_array.null_count() == 0 {
                    let rhs_value = if !boolean_array.has_false() {
                        Some(true)
                    } else if !boolean_array.has_true() {
                        Some(false)
                    } else {
                        None
                    };
                    if let Some(rhs_value) = rhs_value {
                        return Ok(uniform_pre_selection_result(
                            rhs_value, fill_value, lhs,
                        ));
                    }
                }

                let scattered =
                    pre_selection_scatter(mask, Some(boolean_array), fill_value)?;
                // Selected rows may have a NULL LHS (`NULL OR x`), so combine
                // with the LHS; unselected rows are `fill_value` on both sides.
                if let ColumnarValue::Array(lhs) = &lhs
                    && lhs.null_count() > 0
                {
                    let scattered = scattered.into_array(batch.num_rows())?;
                    return Ok(ColumnarValue::Array(Arc::new(or_kleene(
                        lhs.as_boolean(),
                        scattered.as_boolean(),
                    )?)));
                }
                Ok(scattered)
            }
            ColumnarValue::Scalar(scalar) => {
                if let ScalarValue::Boolean(v) = scalar {
                    // A scalar RHS applies uniformly to all selected rows.
                    if let Some(v) = v {
                        Ok(uniform_pre_selection_result(*v, fill_value, lhs))
                    } else {
                        pre_selection_scatter(mask, None, fill_value)
                    }
                } else {
                    internal_err!("Expected boolean scalar value, found: {right_ret:?}")
                }
            }
        }
    }

    /// Evaluates nested `AND`s together to avoid repeated filtering (#25035).
    ///
    /// Filters out the rows earlier conjuncts already decided before a
    /// conjunct when it is volatile, or when at most [`PRE_SELECTION_THRESHOLD`]
    /// of original rows remain and it may be costly or fail. Otherwise the
    /// conjunct runs without filtering, and if that fails it is retried on the
    /// undecided rows only. `NULL` rows stay for a later `false`.
    fn evaluate_conjunction(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        // Keep each filter mask for the final scatter.
        let mut selections = vec![];
        let mut input = Cow::Borrowed(batch);
        let mut result = ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)));

        // Returns whether to go on to the next conjunct.
        let mut evaluate = |conjunct: &Arc<dyn PhysicalExpr>,
                            is_volatile: bool|
         -> Result<bool> {
            if let Some(undecided) = rows_to_filter_before(
                conjunct,
                is_volatile,
                &result,
                batch.schema_ref(),
                batch.num_rows(),
            ) {
                select_rows(undecided, &mut result, &mut input, &mut selections)?;
            }

            let value = match conjunct.evaluate(&input) {
                Ok(value) => value,
                // A deterministic conjunct may fail on rows an earlier conjunct
                // already decided (e.g. `x != 0 AND 1 / x > 1`), so retry on the
                // undecided rows only.
                Err(e) => match undecided_rows(&result) {
                    Some(undecided) => {
                        select_rows(undecided, &mut result, &mut input, &mut selections)?;
                        conjunct.evaluate(&input)?
                    }
                    None => return Err(e),
                },
            };
            let so_far =
                std::mem::replace(&mut result, ColumnarValue::Scalar(ScalarValue::Null));
            result = and_kleene_columnar(so_far, value, input.num_rows())?;
            Ok(!is_all_false(&result))
        };
        if for_each_conjunct(&self.left, self.left_is_volatile(), &mut evaluate)? {
            for_each_conjunct(&self.right, self.right_is_volatile(), &mut evaluate)?;
        }

        selections
            .into_iter()
            .rev()
            .try_fold(result, |result, selection| unfilter(selection, result))
    }
}

enum ShortCircuitStrategy {
    None,
    ReturnLeft,
    ReturnRight,
    /// Evaluate the RHS where the LHS is not `true`; fill other rows with `true`.
    PreSelection {
        mask: BooleanArray,
        fill_value: bool,
    },
}

/// Maximum share of rows still needing evaluation before filtering.
const PRE_SELECTION_THRESHOLD: f32 = 0.2;

/// Whether `expr` or anything under it is volatile, like
/// [`is_volatile`](datafusion_physical_expr_common::physical_expr::is_volatile),
/// but reuses the volatility already computed for `AND` / `OR` nodes (at any
/// depth) instead of walking their children again, so building a long
/// `AND` / `OR` chain stays linear.
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn subtree_is_volatile(expr: &Arc<dyn PhysicalExpr>) -> bool {
    match expr.downcast_ref::<BinaryExpr>() {
        // `BinaryExpr` itself is never volatile, only its children can be
        Some(BinaryExpr {
            children_volatility: Some(v),
            ..
        }) => v.left || v.right,
        _ => {
            expr.is_volatile_node()
                || expr.children().into_iter().any(subtree_is_volatile)
        }
    }
}

/// Returns the short-circuit strategy for `OR` with a Boolean LHS.
/// All true returns the LHS; all false returns the RHS. Otherwise the RHS is
/// evaluated only on the rows that are not `true` when at most
/// [`PRE_SELECTION_THRESHOLD`] of the rows need it, or when the RHS is volatile
/// (it must never be evaluated on rows that don't need it).
/// `AND` uses [`BinaryExpr::evaluate_conjunction`].
fn check_short_circuit_for_or(
    lhs: &ColumnarValue,
    rhs_is_volatile: bool,
) -> ShortCircuitStrategy {
    // Only Boolean values can short-circuit.
    if lhs.data_type() != DataType::Boolean {
        return ShortCircuitStrategy::None;
    }

    match lhs {
        ColumnarValue::Array(array) => {
            // Check Boolean arrays directly.
            if let Ok(bool_array) = as_boolean_array(array) {
                let len = bool_array.len();
                if len == 0 {
                    return ShortCircuitStrategy::None;
                }

                // `false` and `NULL` rows need the RHS.
                let undecided = len - bool_array.true_count();
                if undecided == 0 {
                    return ShortCircuitStrategy::ReturnLeft;
                }

                if undecided == len {
                    // With NULLs the LHS still matters (`NULL OR false` is NULL).
                    return if bool_array.null_count() == 0 {
                        ShortCircuitStrategy::ReturnRight
                    } else {
                        ShortCircuitStrategy::None
                    };
                }

                if rhs_is_volatile
                    || undecided as f32 / len as f32 <= PRE_SELECTION_THRESHOLD
                {
                    return ShortCircuitStrategy::PreSelection {
                        mask: not_true(bool_array),
                        fill_value: true,
                    };
                }
            }
        }
        ColumnarValue::Scalar(scalar) => {
            // Scalars need no mask.
            if let ScalarValue::Boolean(Some(is_true)) = scalar {
                return if *is_true {
                    ShortCircuitStrategy::ReturnLeft
                } else {
                    ShortCircuitStrategy::ReturnRight
                };
            }
        }
    }

    // Evaluate both sides normally.
    ShortCircuitStrategy::None
}

/// Avoids scattering when the selected RHS rows are uniform.
/// Returns a scalar if they match `fill_value`; otherwise returns the LHS.
fn uniform_pre_selection_result(
    rhs_value: bool,
    fill_value: bool,
    lhs: ColumnarValue,
) -> ColumnarValue {
    if rhs_value == fill_value {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(fill_value)))
    } else {
        lhs
    }
}

/// Scatters compact RHS values where `mask` is true and fills other rows with
/// `fill_value`. If `right_result` is `None`, selected rows become NULL.
fn pre_selection_scatter(
    mask: &BooleanArray,
    right_result: Option<&BooleanArray>,
    fill_value: bool,
) -> Result<ColumnarValue> {
    let result_len = mask.len();

    let mut result_array_builder = BooleanArray::builder(result_len);

    let mut right_array_pos = 0;
    let mut last_end = 0;
    match right_result {
        Some(right_result) => {
            // Borrow the RHS buffers once. `BooleanArray::slice` clones and
            // drops an `Arc` for every run, which dominates this loop when the
            // mask selects many short runs.
            let right_values = right_result.values();
            let right_offset = right_values.offset();
            let right_bytes = right_values.values();
            let right_nulls = right_result.nulls();

            let mut values = BooleanBufferBuilder::new(result_len);
            // Only build a validity bitmap when the RHS has nulls. Otherwise
            // every run pays a second pass to write an all-ones mask that is
            // then discarded.
            let mut validity = right_nulls.map(|_| BooleanBufferBuilder::new(result_len));

            SlicesIterator::new(mask).for_each(|(start, end)| {
                if start > last_end {
                    let gap = start - last_end;
                    values.append_n(gap, fill_value);
                    if let Some(v) = validity.as_mut() {
                        v.append_n(gap, true);
                    }
                }

                // Both sides are bit-packed, so copy the run a word at a
                // time. Iterating the RHS would yield one `Option<bool>` and
                // set one bit per row.
                let len = end - start;
                let from = right_offset + right_array_pos;
                values.append_packed_range(from..from + len, right_bytes);
                if let (Some(v), Some(nulls)) = (validity.as_mut(), right_nulls) {
                    let nb = nulls.inner();
                    let nfrom = nb.offset() + right_array_pos;
                    v.append_packed_range(nfrom..nfrom + len, nb.values());
                }

                right_array_pos += len;
                last_end = end;
            });

            if last_end < result_len {
                let gap = result_len - last_end;
                values.append_n(gap, fill_value);
                if let Some(v) = validity.as_mut() {
                    v.append_n(gap, true);
                }
            }

            let nulls = validity.map(|mut v| NullBuffer::new(v.finish()));
            let boolean_result = BooleanArray::new(values.finish(), nulls);
            return Ok(ColumnarValue::Array(Arc::new(boolean_result)));
        }
        None => SlicesIterator::new(mask).for_each(|(start, end)| {
            if start > last_end {
                result_array_builder.append_n(start - last_end, fill_value);
            }

            let len = end - start;
            result_array_builder.append_nulls(len);

            last_end = end;
        }),
    }

    // Fill the tail.
    if last_end < result_len {
        result_array_builder.append_n(result_len - last_end, fill_value);
    }
    let boolean_result = result_array_builder.finish();

    Ok(ColumnarValue::Array(Arc::new(boolean_result)))
}

/// Selects undecided rows when some are false and either `conjunct` is
/// volatile (it must never be evaluated on rows that don't need it), or at
/// most [`PRE_SELECTION_THRESHOLD`] of the original batch remain and evaluating
/// `conjunct` on all rows is not cheap and infallible.
fn rows_to_filter_before(
    conjunct: &Arc<dyn PhysicalExpr>,
    is_volatile: bool,
    result: &ColumnarValue,
    schema: &Schema,
    num_rows: usize,
) -> Option<BooleanArray> {
    let undecided = undecided_rows(result)?;
    let undecided_count = undecided.true_count();
    // Classify last: it walks the whole conjunct.
    (is_volatile
        || (undecided_count as f32 / num_rows as f32 <= PRE_SELECTION_THRESHOLD
            && !is_cheap_and_infallible(conjunct, schema)))
    .then_some(undecided)
}

/// The rows of the `AND` result so far that are not `false`, if any are `false`.
fn undecided_rows(result: &ColumnarValue) -> Option<BooleanArray> {
    let ColumnarValue::Array(array) = result else {
        return None;
    };
    let array = array.as_boolean();
    array.has_false().then(|| not_false(array))
}

/// Keeps only the `undecided` rows of `input` and `result`, and records the
/// selection for the final scatter.
fn select_rows(
    undecided: BooleanArray,
    result: &mut ColumnarValue,
    input: &mut Cow<'_, RecordBatch>,
    selections: &mut Vec<BooleanArray>,
) -> Result<()> {
    let array = result.to_array(input.num_rows())?;
    // Every kept row is true when there are no NULLs.
    *result = if array.null_count() == 0 {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
    } else {
        ColumnarValue::Array(filter(&array, &undecided)?)
    };
    *input = Cow::Owned(filter_record_batch(input, &undecided)?);
    selections.push(undecided);
    Ok(())
}

/// Whether evaluating `expr` on all rows is cheap and cannot fail.
/// Inspired by `reorder_predicates`' cheap forms, with fallible forms excluded.
fn is_cheap_and_infallible(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    use crate::expressions::{
        CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
    };
    use Operator::*;

    let is_number = |expr: &Arc<dyn PhysicalExpr>| {
        expr.data_type(schema)
            .is_ok_and(|t| t.is_integer() || t.is_floating())
    };
    let is_cheap = if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        match binary.op {
            Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom
            | And | Or => true,
            // Wraps on overflow instead of failing.
            Plus | Minus | Multiply => {
                !binary.fail_on_overflow
                    && is_number(&binary.left)
                    && is_number(&binary.right)
            }
            _ => false,
        }
    } else if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        cast.expr()
            .data_type(schema)
            .is_ok_and(|from| cast.is_bigger_cast(&from))
    } else {
        expr.is::<Column>()
            || expr.is::<Literal>()
            || expr.is::<InListExpr>()
            || expr.is::<NotExpr>()
            || expr.is::<IsNullExpr>()
            || expr.is::<IsNotNullExpr>()
    };
    is_cheap
        && expr
            .children()
            .into_iter()
            .all(|child| is_cheap_and_infallible(child, schema))
}

/// Calls `f` on each conjunct of the `AND` chain under `expr`, left to right,
/// until it returns `false`. Walks the tree in place, so it doesn't allocate.
fn for_each_conjunct(
    expr: &Arc<dyn PhysicalExpr>,
    is_volatile: bool,
    f: &mut impl FnMut(&Arc<dyn PhysicalExpr>, bool) -> Result<bool>,
) -> Result<bool> {
    match expr.downcast_ref::<BinaryExpr>() {
        // Each conjunct's volatility is stored on its parent `AND`.
        Some(binary) if binary.op == Operator::And => {
            Ok(
                for_each_conjunct(&binary.left, binary.left_is_volatile(), f)?
                    && for_each_conjunct(&binary.right, binary.right_is_volatile(), f)?,
            )
        }
        _ => f(expr, is_volatile),
    }
}

/// Whether every row is already `false`.
fn is_all_false(value: &ColumnarValue) -> bool {
    match value {
        ColumnarValue::Array(array) => {
            let array = array.as_boolean();
            array.null_count() == 0 && !array.has_true()
        }
        ColumnarValue::Scalar(scalar) => *scalar == ScalarValue::Boolean(Some(false)),
    }
}

/// Scatters `result` back to all rows of `selection`; dropped rows are `false`.
fn unfilter(selection: BooleanArray, result: ColumnarValue) -> Result<ColumnarValue> {
    let result = result.into_array(selection.true_count())?;
    let result = result.as_boolean();
    if result.null_count() == 0 {
        if !result.has_false() {
            return Ok(ColumnarValue::Array(Arc::new(selection)));
        }
        if !result.has_true() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))));
        }
    }
    pre_selection_scatter(&selection, Some(result), false)
}

/// A null-free mask of the rows of `array` that are `true` or `NULL`.
fn not_false(array: &BooleanArray) -> BooleanArray {
    let values = match array.nulls() {
        Some(nulls) => array.values() | &!nulls.inner(),
        None => array.values().clone(),
    };
    BooleanArray::new(values, None)
}

/// A null-free mask of the rows of `array` that are `false` or `NULL`.
fn not_true(array: &BooleanArray) -> BooleanArray {
    let values = match array.nulls() {
        Some(nulls) => !&(array.values() & nulls.inner()),
        None => !array.values(),
    };
    BooleanArray::new(values, None)
}

/// Kleene `AND` of `lhs` and `rhs` over `num_rows` rows.
fn and_kleene_columnar(
    lhs: ColumnarValue,
    rhs: ColumnarValue,
    num_rows: usize,
) -> Result<ColumnarValue> {
    use ColumnarValue::Scalar;
    use ScalarValue::Boolean;

    if rhs.data_type() != DataType::Boolean {
        return internal_err!("Cannot evaluate AND with a {} operand", rhs.data_type());
    }
    Ok(match (lhs, rhs) {
        (Scalar(Boolean(Some(true))), other) | (other, Scalar(Boolean(Some(true)))) => {
            other
        }
        (Scalar(Boolean(Some(false))), _) | (_, Scalar(Boolean(Some(false)))) => {
            Scalar(Boolean(Some(false)))
        }
        (lhs, rhs) => {
            let lhs = lhs.into_array(num_rows)?;
            let rhs = rhs.into_array(num_rows)?;
            ColumnarValue::Array(Arc::new(and_kleene(
                lhs.as_boolean(),
                rhs.as_boolean(),
            )?))
        }
    })
}

/// Create a binary expression whose arguments are correctly coerced.
/// This function errors if it is not possible to coerce the arguments
/// to computational types supported by the operator.
pub fn binary(
    lhs: Arc<dyn PhysicalExpr>,
    op: Operator,
    rhs: Arc<dyn PhysicalExpr>,
    _input_schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(Arc::new(BinaryExpr::new(lhs, op, rhs)))
}

/// Create a similar to expression
pub fn similar_to(
    negated: bool,
    case_insensitive: bool,
    expr: Arc<dyn PhysicalExpr>,
    pattern: Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    let binary_op = match (negated, case_insensitive) {
        (false, false) => Operator::RegexMatch,
        (false, true) => Operator::RegexIMatch,
        (true, false) => Operator::RegexNotMatch,
        (true, true) => Operator::RegexNotIMatch,
    };

    let translated_pattern = match pattern.downcast_ref::<crate::expressions::Literal>() {
        Some(literal) => Arc::new(crate::expressions::Literal::new(translate_scalar(
            literal.value(),
        )?)) as Arc<dyn PhysicalExpr>,
        None => Arc::new(SqlSimilarToPattern::new(pattern)) as Arc<dyn PhysicalExpr>,
    };

    Ok(Arc::new(BinaryExpr::new(
        expr,
        binary_op,
        translated_pattern,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::{Column, Literal, col, lit, try_cast};
    use datafusion_expr::lit as expr_lit;

    use datafusion_common::{assert_contains, plan_datafusion_err};
    use datafusion_physical_expr_common::physical_expr::fmt_sql;

    use crate::planner::logical2physical;
    use arrow::array::BooleanArray;
    use arrow::compute::SortOptions;
    use datafusion_expr::col as logical_col;

    #[test]
    fn test_arithmetic_ordering_overflow() -> Result<()> {
        let asc = SortProperties::Ordered(Default::default());
        let ordered = |range: Interval| ExprProperties {
            sort_properties: asc,
            range,
            preserves_lex_ordering: false,
            strictly_order_preserving: false,
        };

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let a_plus_b =
            BinaryExpr::new(col("a", &schema)?, Operator::Plus, col("b", &schema)?);
        let unbounded = [
            ordered(Interval::make_unbounded(&DataType::Int32)?),
            ordered(Interval::make_unbounded(&DataType::Int32)?),
        ];
        let bounded = [
            ordered(Interval::make(Some(0), Some(10))?),
            ordered(Interval::make(Some(0), Some(10))?),
        ];

        // Unknown ranges: the sum may overflow and wrap, so it is unordered.
        assert_eq!(
            a_plus_b.get_properties(&unbounded)?.sort_properties,
            SortProperties::Unordered
        );
        // Bounded ranges that cannot overflow keep the ordering, as does
        // checked arithmetic, which errors instead of wrapping.
        assert_eq!(a_plus_b.get_properties(&bounded)?.sort_properties, asc);
        let checked = a_plus_b.with_fail_on_overflow(true);
        assert_eq!(checked.get_properties(&unbounded)?.sort_properties, asc);

        // `time + interval` wraps around the 24-hour clock even in checked
        // mode, so it never preserves ordering.
        let time = DataType::Time64(TimeUnit::Nanosecond);
        let interval = DataType::Interval(IntervalUnit::MonthDayNano);
        let schema = Schema::new(vec![
            Field::new("t", time.clone(), false),
            Field::new("i", interval.clone(), false),
        ]);
        let time_plus_interval =
            BinaryExpr::new(col("t", &schema)?, Operator::Plus, col("i", &schema)?)
                .with_fail_on_overflow(true);
        let time_props = [
            ordered(Interval::make_unbounded(&time)?),
            ordered(Interval::make_unbounded(&interval)?),
        ];
        assert_eq!(
            time_plus_interval
                .get_properties(&time_props)?
                .sort_properties,
            SortProperties::Unordered
        );

        Ok(())
    }

    /// `a - b` only derives an ordering when `a` and `b` are ordered in
    /// opposite directions, so every case below pairs an ascending left-hand
    /// side with a descending right-hand side.
    #[test]
    fn test_subtraction_ordering_overflow() -> Result<()> {
        let asc = SortProperties::Ordered(SortOptions {
            descending: false,
            nulls_first: true,
        });
        let desc = SortProperties::Ordered(SortOptions {
            descending: true,
            nulls_first: true,
        });
        let props = |sort_properties, range| ExprProperties {
            sort_properties,
            range,
            preserves_lex_ordering: false,
            strictly_order_preserving: false,
        };

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let a_minus_b =
            BinaryExpr::new(col("a", &schema)?, Operator::Minus, col("b", &schema)?);

        // Signed minimum: the difference can underflow past `i32::MIN` and
        // wrap around to large positive values.
        let signed_underflow = [
            props(asc, Interval::make(Some(i32::MIN), Some(0))?),
            props(desc, Interval::make(Some(0), Some(i32::MAX))?),
        ];
        assert_eq!(
            a_minus_b.get_properties(&signed_underflow)?.sort_properties,
            SortProperties::Unordered
        );
        // The very same ranges keep the ordering under checked arithmetic,
        // which errors instead of wrapping.
        let checked = a_minus_b.clone().with_fail_on_overflow(true);
        assert_eq!(
            checked.get_properties(&signed_underflow)?.sort_properties,
            asc
        );
        // Ranges whose difference stays inside `Int32` are safe.
        let signed_safe = [
            props(asc, Interval::make(Some(0), Some(10))?),
            props(desc, Interval::make(Some(0), Some(10))?),
        ];
        assert_eq!(a_minus_b.get_properties(&signed_safe)?.sort_properties, asc);

        let schema = Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::UInt32, false),
        ]);
        let a_minus_b =
            BinaryExpr::new(col("a", &schema)?, Operator::Minus, col("b", &schema)?);

        // Unsigned underflow: the ranges overlap, so `0 - 1` wraps to
        // `u32::MAX` even though both operands are bounded.
        let unsigned_underflow = [
            props(asc, Interval::make(Some(0_u32), Some(10_u32))?),
            props(desc, Interval::make(Some(0_u32), Some(10_u32))?),
        ];
        assert_eq!(
            a_minus_b
                .get_properties(&unsigned_underflow)?
                .sort_properties,
            SortProperties::Unordered
        );
        // A left-hand range that always dominates the right-hand one cannot
        // underflow.
        let unsigned_safe = [
            props(asc, Interval::make(Some(10_u32), Some(20_u32))?),
            props(desc, Interval::make(Some(0_u32), Some(5_u32))?),
        ];
        assert_eq!(
            a_minus_b.get_properties(&unsigned_safe)?.sort_properties,
            asc
        );

        // `time - interval` wraps around the 24-hour clock even in checked
        // mode, so it never preserves ordering.
        let time = DataType::Time64(TimeUnit::Nanosecond);
        let interval = DataType::Interval(IntervalUnit::MonthDayNano);
        let schema = Schema::new(vec![
            Field::new("t", time.clone(), false),
            Field::new("i", interval.clone(), false),
        ]);
        let time_minus_interval =
            BinaryExpr::new(col("t", &schema)?, Operator::Minus, col("i", &schema)?)
                .with_fail_on_overflow(true);
        let time_props = [
            props(asc, Interval::make_unbounded(&time)?),
            props(desc, Interval::make_unbounded(&interval)?),
        ];
        assert_eq!(
            time_minus_interval
                .get_properties(&time_props)?
                .sort_properties,
            SortProperties::Unordered
        );

        Ok(())
    }

    /// Performs a binary operation, applying any type coercion necessary
    fn binary_op(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let left_type = left.data_type(schema)?;
        let right_type = right.data_type(schema)?;
        let (lhs, rhs) =
            BinaryTypeCoercer::new(&left_type, &op, &right_type).get_input_types()?;

        let left_expr = try_cast(left, schema, lhs)?;
        let right_expr = try_cast(right, schema, rhs)?;
        binary(left_expr, op, right_expr, schema)
    }

    #[test]
    fn binary_comparison() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);

        // expression: "a < b"
        let lt = binary(
            col("a", &schema)?,
            Operator::Lt,
            col("b", &schema)?,
            &schema,
        )?;
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(a), Arc::new(b)])?;

        let result = lt
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");
        assert_eq!(result.len(), 5);

        let expected = [false, false, true, true, true];
        let result =
            as_boolean_array(&result).expect("failed to downcast to BooleanArray");
        for (i, &expected_item) in expected.iter().enumerate().take(5) {
            assert_eq!(result.value(i), expected_item);
        }

        Ok(())
    }

    #[test]
    fn binary_nested() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let a = Int32Array::from(vec![2, 4, 6, 8, 10]);
        let b = Int32Array::from(vec![2, 5, 4, 8, 8]);

        // expression: "a < b OR a == b"
        let expr = binary(
            binary(
                col("a", &schema)?,
                Operator::Lt,
                col("b", &schema)?,
                &schema,
            )?,
            Operator::Or,
            binary(
                col("a", &schema)?,
                Operator::Eq,
                col("b", &schema)?,
                &schema,
            )?,
            &schema,
        )?;
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(a), Arc::new(b)])?;

        assert_eq!("a@0 < b@1 OR a@0 = b@1", format!("{expr}"));

        let result = expr
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");
        assert_eq!(result.len(), 5);

        let expected = [true, true, false, true, false];
        let result =
            as_boolean_array(&result).expect("failed to downcast to BooleanArray");
        for (i, &expected_item) in expected.iter().enumerate().take(5) {
            assert_eq!(result.value(i), expected_item);
        }

        Ok(())
    }

    // runs an end-to-end test of physical type coercion:
    // 1. construct a record batch with two columns of type A and B
    //  (*_ARRAY is the Rust Arrow array type, and *_TYPE is the DataType of the elements)
    // 2. construct a physical expression of A OP B
    // 3. evaluate the expression
    // 4. verify that the resulting expression is of type C
    // 5. verify that the results of evaluation are $VEC
    macro_rules! test_coercion {
        ($A_ARRAY:ident, $A_TYPE:expr, $A_VEC:expr, $B_ARRAY:ident, $B_TYPE:expr, $B_VEC:expr, $OP:expr, $C_ARRAY:ident, $C_TYPE:expr, $VEC:expr,) => {{
            let schema = Schema::new(vec![
                Field::new("a", $A_TYPE, false),
                Field::new("b", $B_TYPE, false),
            ]);
            let a = $A_ARRAY::from($A_VEC);
            let b = $B_ARRAY::from($B_VEC);
            let (lhs, rhs) =
                BinaryTypeCoercer::new(&$A_TYPE, &$OP, &$B_TYPE).get_input_types()?;

            let left = try_cast(col("a", &schema)?, &schema, lhs)?;
            let right = try_cast(col("b", &schema)?, &schema, rhs)?;

            // verify that we can construct the expression
            let expression = binary(left, $OP, right, &schema)?;
            let batch = RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![Arc::new(a), Arc::new(b)],
            )?;

            // verify that the expression's type is correct
            assert_eq!(expression.data_type(&schema)?, $C_TYPE);

            // compute
            let result = expression
                .evaluate(&batch)?
                .into_array(batch.num_rows())
                .expect("Failed to convert to array");

            // verify that the array's data_type is correct
            assert_eq!(*result.data_type(), $C_TYPE);

            // verify that the data itself is downcastable
            let result = result
                .as_any()
                .downcast_ref::<$C_ARRAY>()
                .expect("failed to downcast");
            // verify that the result itself is correct
            for (i, x) in $VEC.iter().enumerate() {
                let v = result.value(i);
                assert_eq!(
                    v, *x,
                    "Unexpected output at position {i}:\n\nActual:\n{v}\n\nExpected:\n{x}"
                );
            }
        }};
    }

    #[test]
    fn test_type_coercion() -> Result<()> {
        test_coercion!(
            Int32Array,
            DataType::Int32,
            vec![1i32, 2i32],
            UInt32Array,
            DataType::UInt32,
            vec![1u32, 2u32],
            Operator::Plus,
            Int64Array,
            DataType::Int64,
            [2i64, 4i64],
        );
        test_coercion!(
            Int32Array,
            DataType::Int32,
            vec![1i32],
            UInt16Array,
            DataType::UInt16,
            vec![1u16],
            Operator::Plus,
            Int32Array,
            DataType::Int32,
            [2i32],
        );
        test_coercion!(
            Float32Array,
            DataType::Float32,
            vec![1f32],
            UInt16Array,
            DataType::UInt16,
            vec![1u16],
            Operator::Plus,
            Float32Array,
            DataType::Float32,
            [2f32],
        );
        test_coercion!(
            Float32Array,
            DataType::Float32,
            vec![2f32],
            UInt16Array,
            DataType::UInt16,
            vec![1u16],
            Operator::Multiply,
            Float32Array,
            DataType::Float32,
            [2f32],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["1994-12-13", "1995-01-26"],
            Date32Array,
            DataType::Date32,
            vec![9112, 9156],
            Operator::Eq,
            BooleanArray,
            DataType::Boolean,
            [true, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["1994-12-13", "1995-01-26"],
            Date32Array,
            DataType::Date32,
            vec![9113, 9154],
            Operator::Lt,
            BooleanArray,
            DataType::Boolean,
            [true, false],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["1994-12-13T12:34:56", "1995-01-26T01:23:45"],
            Date64Array,
            DataType::Date64,
            vec![787322096000, 791083425000],
            Operator::Eq,
            BooleanArray,
            DataType::Boolean,
            [true, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["1994-12-13T12:34:56", "1995-01-26T01:23:45"],
            Date64Array,
            DataType::Date64,
            vec![787322096001, 791083424999],
            Operator::Lt,
            BooleanArray,
            DataType::Boolean,
            [true, false],
        );
        test_coercion!(
            StringViewArray,
            DataType::Utf8View,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexMatch,
            BooleanArray,
            DataType::Boolean,
            [true, false, true, false, false],
        );
        test_coercion!(
            StringViewArray,
            DataType::Utf8View,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexIMatch,
            BooleanArray,
            DataType::Boolean,
            [true, true, true, true, false],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringViewArray,
            DataType::Utf8View,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexNotMatch,
            BooleanArray,
            DataType::Boolean,
            [false, true, false, true, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringViewArray,
            DataType::Utf8View,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexNotIMatch,
            BooleanArray,
            DataType::Boolean,
            [false, false, false, false, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexMatch,
            BooleanArray,
            DataType::Boolean,
            [true, false, true, false, false],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexIMatch,
            BooleanArray,
            DataType::Boolean,
            [true, true, true, true, false],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexNotMatch,
            BooleanArray,
            DataType::Boolean,
            [false, true, false, true, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexNotIMatch,
            BooleanArray,
            DataType::Boolean,
            [false, false, false, false, true],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexMatch,
            BooleanArray,
            DataType::Boolean,
            [true, false, true, false, false],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexIMatch,
            BooleanArray,
            DataType::Boolean,
            [true, true, true, true, false],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexNotMatch,
            BooleanArray,
            DataType::Boolean,
            [false, true, false, true, true],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["^a", "^A", "(b|d)", "(B|D)", "^(b|c)"],
            Operator::RegexNotIMatch,
            BooleanArray,
            DataType::Boolean,
            [false, false, false, false, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::LikeMatch,
            BooleanArray,
            DataType::Boolean,
            [true, false, false, true, false],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::ILikeMatch,
            BooleanArray,
            DataType::Boolean,
            [true, true, false, true, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::NotLikeMatch,
            BooleanArray,
            DataType::Boolean,
            [false, true, true, false, true],
        );
        test_coercion!(
            StringArray,
            DataType::Utf8,
            vec!["abc"; 5],
            StringArray,
            DataType::Utf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::NotILikeMatch,
            BooleanArray,
            DataType::Boolean,
            [false, false, true, false, false],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::LikeMatch,
            BooleanArray,
            DataType::Boolean,
            [true, false, false, true, false],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::ILikeMatch,
            BooleanArray,
            DataType::Boolean,
            [true, true, false, true, true],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::NotLikeMatch,
            BooleanArray,
            DataType::Boolean,
            [false, true, true, false, true],
        );
        test_coercion!(
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["abc"; 5],
            LargeStringArray,
            DataType::LargeUtf8,
            vec!["a__", "A%BC", "A_BC", "abc", "a%C"],
            Operator::NotILikeMatch,
            BooleanArray,
            DataType::Boolean,
            [false, false, true, false, false],
        );
        test_coercion!(
            Int16Array,
            DataType::Int16,
            vec![1i16, 2i16, 3i16],
            Int64Array,
            DataType::Int64,
            vec![10i64, 4i64, 5i64],
            Operator::BitwiseAnd,
            Int64Array,
            DataType::Int64,
            [0i64, 0i64, 1i64],
        );
        test_coercion!(
            UInt16Array,
            DataType::UInt16,
            vec![1u16, 2u16, 3u16],
            UInt64Array,
            DataType::UInt64,
            vec![10u64, 4u64, 5u64],
            Operator::BitwiseAnd,
            UInt64Array,
            DataType::UInt64,
            [0u64, 0u64, 1u64],
        );
        test_coercion!(
            Int16Array,
            DataType::Int16,
            vec![3i16, 2i16, 3i16],
            Int64Array,
            DataType::Int64,
            vec![10i64, 6i64, 5i64],
            Operator::BitwiseOr,
            Int64Array,
            DataType::Int64,
            [11i64, 6i64, 7i64],
        );
        test_coercion!(
            UInt16Array,
            DataType::UInt16,
            vec![1u16, 2u16, 3u16],
            UInt64Array,
            DataType::UInt64,
            vec![10u64, 4u64, 5u64],
            Operator::BitwiseOr,
            UInt64Array,
            DataType::UInt64,
            [11u64, 6u64, 7u64],
        );
        test_coercion!(
            Int16Array,
            DataType::Int16,
            vec![3i16, 2i16, 3i16],
            Int64Array,
            DataType::Int64,
            vec![10i64, 6i64, 5i64],
            Operator::BitwiseXor,
            Int64Array,
            DataType::Int64,
            [9i64, 4i64, 6i64],
        );
        test_coercion!(
            UInt16Array,
            DataType::UInt16,
            vec![3u16, 2u16, 3u16],
            UInt64Array,
            DataType::UInt64,
            vec![10u64, 6u64, 5u64],
            Operator::BitwiseXor,
            UInt64Array,
            DataType::UInt64,
            [9u64, 4u64, 6u64],
        );
        test_coercion!(
            Int16Array,
            DataType::Int16,
            vec![4i16, 27i16, 35i16],
            Int64Array,
            DataType::Int64,
            vec![2i64, 3i64, 4i64],
            Operator::BitwiseShiftRight,
            Int64Array,
            DataType::Int64,
            [1i64, 3i64, 2i64],
        );
        test_coercion!(
            UInt16Array,
            DataType::UInt16,
            vec![4u16, 27u16, 35u16],
            UInt64Array,
            DataType::UInt64,
            vec![2u64, 3u64, 4u64],
            Operator::BitwiseShiftRight,
            UInt64Array,
            DataType::UInt64,
            [1u64, 3u64, 2u64],
        );
        test_coercion!(
            Int16Array,
            DataType::Int16,
            vec![2i16, 3i16, 4i16],
            Int64Array,
            DataType::Int64,
            vec![4i64, 12i64, 7i64],
            Operator::BitwiseShiftLeft,
            Int64Array,
            DataType::Int64,
            [32i64, 12288i64, 512i64],
        );
        test_coercion!(
            UInt16Array,
            DataType::UInt16,
            vec![2u16, 3u16, 4u16],
            UInt64Array,
            DataType::UInt64,
            vec![4u64, 12u64, 7u64],
            Operator::BitwiseShiftLeft,
            UInt64Array,
            DataType::UInt64,
            [32u64, 12288u64, 512u64],
        );
        Ok(())
    }

    // Note it would be nice to use the same test_coercion macro as
    // above, but sadly the type of the values of the dictionary are
    // not encoded in the rust type of the DictionaryArray. Thus there
    // is no way at the time of this writing to create a dictionary
    // array using the `From` trait
    #[test]
    fn test_dictionary_type_to_array_coercion() -> Result<()> {
        // Test string  a string dictionary
        let dict_type =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let string_type = DataType::Utf8;

        // build dictionary
        let mut dict_builder = StringDictionaryBuilder::<Int32Type>::new();

        dict_builder.append("one")?;
        dict_builder.append_null();
        dict_builder.append("three")?;
        dict_builder.append("four")?;
        let dict_array = Arc::new(dict_builder.finish()) as ArrayRef;

        let str_array = Arc::new(StringArray::from(vec![
            Some("not one"),
            Some("two"),
            None,
            Some("four"),
        ])) as ArrayRef;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", dict_type.clone(), true),
            Field::new("b", string_type.clone(), true),
        ]));

        // Test 1: a = b
        let result = BooleanArray::from(vec![Some(false), None, None, Some(true)]);
        apply_logic_op(&schema, &dict_array, &str_array, Operator::Eq, result)?;

        // Test 2: now test the other direction
        // b = a
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", string_type, true),
            Field::new("b", dict_type, true),
        ]));
        let result = BooleanArray::from(vec![Some(false), None, None, Some(true)]);
        apply_logic_op(&schema, &str_array, &dict_array, Operator::Eq, result)?;

        Ok(())
    }

    #[test]
    fn plus_op() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);

        apply_arithmetic::<Int32Type>(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Plus,
            Int32Array::from(vec![2, 4, 7, 12, 21]),
        )?;

        Ok(())
    }

    #[test]
    fn plus_op_dict() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
        ]);

        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let keys = Int8Array::from(vec![Some(0), None, Some(1), Some(3), None]);
        let a = DictionaryArray::try_new(keys, Arc::new(a))?;

        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);
        let keys = Int8Array::from(vec![0, 1, 1, 2, 1]);
        let b = DictionaryArray::try_new(keys, Arc::new(b))?;

        apply_arithmetic::<Int32Type>(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Plus,
            Int32Array::from(vec![Some(2), None, Some(4), Some(8), None]),
        )?;

        Ok(())
    }

    #[test]
    fn plus_op_dict_decimal() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
        ]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value),
                Some(value + 2),
                Some(value - 1),
                Some(value + 1),
            ],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![Some(0), Some(2), None, Some(3), Some(0)]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let keys = Int8Array::from(vec![Some(0), None, Some(3), Some(2), Some(2)]);
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value + 1),
                Some(value + 3),
                Some(value),
                Some(value + 2),
            ],
            10,
            0,
        ));
        let b = DictionaryArray::try_new(keys, decimal_array)?;

        apply_arithmetic(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Plus,
            create_decimal_array(&[Some(247), None, None, Some(247), Some(246)], 11, 0),
        )?;

        Ok(())
    }

    #[test]
    fn plus_op_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Plus,
            ScalarValue::Int32(Some(1)),
            Arc::new(Int32Array::from(vec![2, 3, 4, 5, 6])),
        )?;

        Ok(())
    }

    #[test]
    fn plus_op_dict_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
            true,
        )]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;

        let a = dict_builder.finish();

        let expected: PrimitiveArray<Int32Type> =
            PrimitiveArray::from(vec![Some(2), None, Some(3), Some(6)]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Plus,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Int32(Some(1))),
            ),
            Arc::new(expected),
        )?;

        Ok(())
    }

    #[test]
    fn plus_op_dict_scalar_decimal() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Decimal128(10, 0)),
            ),
            true,
        )]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[Some(value), None, Some(value - 1), Some(value + 1)],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![0, 2, 1, 3, 0]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value + 1),
                Some(value),
                None,
                Some(value + 2),
                Some(value + 1),
            ],
            11,
            0,
        ));

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Plus,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Decimal128(Some(1), 10, 0)),
            ),
            decimal_array,
        )?;

        Ok(())
    }

    #[test]
    fn minus_op() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let a = Arc::new(Int32Array::from(vec![1, 2, 4, 8, 16]));
        let b = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]));

        apply_arithmetic::<Int32Type>(
            Arc::clone(&schema),
            vec![
                Arc::clone(&a) as Arc<dyn Array>,
                Arc::clone(&b) as Arc<dyn Array>,
            ],
            Operator::Minus,
            Int32Array::from(vec![0, 0, 1, 4, 11]),
        )?;

        // should handle have negative values in result (for signed)
        apply_arithmetic::<Int32Type>(
            schema,
            vec![b, a],
            Operator::Minus,
            Int32Array::from(vec![0, 0, -1, -4, -11]),
        )?;

        Ok(())
    }

    #[test]
    fn date32_minus_date32_returns_int64_days() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Date32, true),
            Field::new("b", DataType::Date32, true),
        ]));
        let a = Arc::new(Date32Array::from(vec![
            Some(18_901),
            Some(18_901),
            None,
            Some(18_900),
        ]));
        let b = Arc::new(Date32Array::from(vec![
            Some(18_898),
            Some(18_904),
            Some(18_900),
            None,
        ]));

        apply_arithmetic::<Int64Type>(
            schema,
            vec![a, b],
            Operator::Minus,
            Int64Array::from(vec![Some(3), Some(-3), None, None]),
        )?;

        Ok(())
    }

    #[test]
    fn date64_minus_date64_returns_int64_days() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Date64, true),
            Field::new("b", DataType::Date64, true),
        ]));
        let a = Arc::new(Date64Array::from(vec![
            Some(18_901 * MILLIS_PER_DAY),
            Some(18_901 * MILLIS_PER_DAY),
            None,
            Some(18_900 * MILLIS_PER_DAY),
        ]));
        let b = Arc::new(Date64Array::from(vec![
            Some(18_898 * MILLIS_PER_DAY),
            Some(18_904 * MILLIS_PER_DAY),
            Some(18_900 * MILLIS_PER_DAY),
            None,
        ]));

        apply_arithmetic::<Int64Type>(
            schema,
            vec![a, b],
            Operator::Minus,
            Int64Array::from(vec![Some(3), Some(-3), None, None]),
        )?;

        Ok(())
    }

    #[test]
    fn date32_minus_null_scalar_returns_int64_null_scalar() -> Result<()> {
        let result = apply_date_subtraction(
            &ColumnarValue::Array(Arc::new(Date32Array::from(vec![
                Some(18_901),
                Some(18_900),
            ]))),
            &ColumnarValue::Scalar(ScalarValue::Date32(None)),
        )?;

        assert!(matches!(
            result,
            ColumnarValue::Scalar(ScalarValue::Int64(None))
        ));

        Ok(())
    }

    #[test]
    fn minus_op_dict() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
        ]);

        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let keys = Int8Array::from(vec![Some(0), None, Some(1), Some(3), None]);
        let a = DictionaryArray::try_new(keys, Arc::new(a))?;

        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);
        let keys = Int8Array::from(vec![0, 1, 1, 2, 1]);
        let b = DictionaryArray::try_new(keys, Arc::new(b))?;

        apply_arithmetic::<Int32Type>(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Minus,
            Int32Array::from(vec![Some(0), None, Some(0), Some(0), None]),
        )?;

        Ok(())
    }

    #[test]
    fn minus_op_dict_decimal() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
        ]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value),
                Some(value + 2),
                Some(value - 1),
                Some(value + 1),
            ],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![Some(0), Some(2), None, Some(3), Some(0)]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let keys = Int8Array::from(vec![Some(0), None, Some(3), Some(2), Some(2)]);
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value + 1),
                Some(value + 3),
                Some(value),
                Some(value + 2),
            ],
            10,
            0,
        ));
        let b = DictionaryArray::try_new(keys, decimal_array)?;

        apply_arithmetic(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Minus,
            create_decimal_array(&[Some(-1), None, None, Some(1), Some(0)], 11, 0),
        )?;

        Ok(())
    }

    #[test]
    fn minus_op_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Minus,
            ScalarValue::Int32(Some(1)),
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4])),
        )?;

        Ok(())
    }

    #[test]
    fn minus_op_dict_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
            true,
        )]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;

        let a = dict_builder.finish();

        let expected: PrimitiveArray<Int32Type> =
            PrimitiveArray::from(vec![Some(0), None, Some(1), Some(4)]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Minus,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Int32(Some(1))),
            ),
            Arc::new(expected),
        )?;

        Ok(())
    }

    #[test]
    fn minus_op_dict_scalar_decimal() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Decimal128(10, 0)),
            ),
            true,
        )]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[Some(value), None, Some(value - 1), Some(value + 1)],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![0, 2, 1, 3, 0]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value - 1),
                Some(value - 2),
                None,
                Some(value),
                Some(value - 1),
            ],
            11,
            0,
        ));

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Minus,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Decimal128(Some(1), 10, 0)),
            ),
            decimal_array,
        )?;

        Ok(())
    }

    #[test]
    fn multiply_op() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let a = Arc::new(Int32Array::from(vec![4, 8, 16, 32, 64]));
        let b = Arc::new(Int32Array::from(vec![2, 4, 8, 16, 32]));

        apply_arithmetic::<Int32Type>(
            schema,
            vec![a, b],
            Operator::Multiply,
            Int32Array::from(vec![8, 32, 128, 512, 2048]),
        )?;

        Ok(())
    }

    #[test]
    fn multiply_op_dict() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
        ]);

        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let keys = Int8Array::from(vec![Some(0), None, Some(1), Some(3), None]);
        let a = DictionaryArray::try_new(keys, Arc::new(a))?;

        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);
        let keys = Int8Array::from(vec![0, 1, 1, 2, 1]);
        let b = DictionaryArray::try_new(keys, Arc::new(b))?;

        apply_arithmetic::<Int32Type>(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Multiply,
            Int32Array::from(vec![Some(1), None, Some(4), Some(16), None]),
        )?;

        Ok(())
    }

    #[test]
    fn multiply_op_dict_decimal() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
        ]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value),
                Some(value + 2),
                Some(value - 1),
                Some(value + 1),
            ],
            10,
            0,
        )) as ArrayRef;

        let keys = Int8Array::from(vec![Some(0), Some(2), None, Some(3), Some(0)]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let keys = Int8Array::from(vec![Some(0), None, Some(3), Some(2), Some(2)]);
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value + 1),
                Some(value + 3),
                Some(value),
                Some(value + 2),
            ],
            10,
            0,
        ));
        let b = DictionaryArray::try_new(keys, decimal_array)?;

        apply_arithmetic(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Multiply,
            create_decimal_array(
                &[Some(15252), None, None, Some(15252), Some(15129)],
                21,
                0,
            ),
        )?;

        Ok(())
    }

    #[test]
    fn multiply_op_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Multiply,
            ScalarValue::Int32(Some(2)),
            Arc::new(Int32Array::from(vec![2, 4, 6, 8, 10])),
        )?;

        Ok(())
    }

    #[test]
    fn multiply_op_dict_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
            true,
        )]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;

        let a = dict_builder.finish();

        let expected: PrimitiveArray<Int32Type> =
            PrimitiveArray::from(vec![Some(2), None, Some(4), Some(10)]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Multiply,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Int32(Some(2))),
            ),
            Arc::new(expected),
        )?;

        Ok(())
    }

    #[test]
    fn multiply_op_dict_scalar_decimal() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Decimal128(10, 0)),
            ),
            true,
        )]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[Some(value), None, Some(value - 1), Some(value + 1)],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![0, 2, 1, 3, 0]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let decimal_array = Arc::new(create_decimal_array(
            &[Some(246), Some(244), None, Some(248), Some(246)],
            21,
            0,
        ));

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Multiply,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Decimal128(Some(2), 10, 0)),
            ),
            decimal_array,
        )?;

        Ok(())
    }

    #[test]
    fn divide_op() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let a = Arc::new(Int32Array::from(vec![8, 32, 128, 512, 2048]));
        let b = Arc::new(Int32Array::from(vec![2, 4, 8, 16, 32]));

        apply_arithmetic::<Int32Type>(
            schema,
            vec![a, b],
            Operator::Divide,
            Int32Array::from(vec![4, 8, 16, 32, 64]),
        )?;

        Ok(())
    }

    #[test]
    fn divide_op_dict() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
        ]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;
        dict_builder.append(0)?;

        let a = dict_builder.finish();

        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);
        let keys = Int8Array::from(vec![0, 1, 1, 2, 1]);
        let b = DictionaryArray::try_new(keys, Arc::new(b))?;

        apply_arithmetic::<Int32Type>(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Divide,
            Int32Array::from(vec![Some(1), None, Some(1), Some(1), Some(0)]),
        )?;

        Ok(())
    }

    #[test]
    fn divide_op_dict_decimal() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
        ]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value),
                Some(value + 2),
                Some(value - 1),
                Some(value + 1),
            ],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![Some(0), Some(2), None, Some(3), Some(0)]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let keys = Int8Array::from(vec![Some(0), None, Some(3), Some(2), Some(2)]);
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value + 1),
                Some(value + 3),
                Some(value),
                Some(value + 2),
            ],
            10,
            0,
        ));
        let b = DictionaryArray::try_new(keys, decimal_array)?;

        apply_arithmetic(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Divide,
            create_decimal_array(
                &[
                    Some(9919), // 0.9919
                    None,
                    None,
                    Some(10081), // 1.0081
                    Some(10000), // 1.0
                ],
                14,
                4,
            ),
        )?;

        Ok(())
    }

    #[test]
    fn divide_op_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Divide,
            ScalarValue::Int32(Some(2)),
            Arc::new(Int32Array::from(vec![0, 1, 1, 2, 2])),
        )?;

        Ok(())
    }

    #[test]
    fn divide_op_dict_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
            true,
        )]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;

        let a = dict_builder.finish();

        let expected: PrimitiveArray<Int32Type> =
            PrimitiveArray::from(vec![Some(0), None, Some(1), Some(2)]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Divide,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Int32(Some(2))),
            ),
            Arc::new(expected),
        )?;

        Ok(())
    }

    #[test]
    fn divide_op_dict_scalar_decimal() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Decimal128(10, 0)),
            ),
            true,
        )]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[Some(value), None, Some(value - 1), Some(value + 1)],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![0, 2, 1, 3, 0]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let decimal_array = Arc::new(create_decimal_array(
            &[Some(615000), Some(610000), None, Some(620000), Some(615000)],
            14,
            4,
        ));

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Divide,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Decimal128(Some(2), 10, 0)),
            ),
            decimal_array,
        )?;

        Ok(())
    }

    #[test]
    fn modulus_op() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let a = Arc::new(Int32Array::from(vec![8, 32, 128, 512, 2048]));
        let b = Arc::new(Int32Array::from(vec![2, 4, 7, 14, 32]));

        apply_arithmetic::<Int32Type>(
            schema,
            vec![a, b],
            Operator::Modulo,
            Int32Array::from(vec![0, 0, 2, 8, 0]),
        )?;

        Ok(())
    }

    #[test]
    fn modulus_op_dict() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
                true,
            ),
        ]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;
        dict_builder.append(0)?;

        let a = dict_builder.finish();

        let b = Int32Array::from(vec![1, 2, 4, 8, 16]);
        let keys = Int8Array::from(vec![0, 1, 1, 2, 1]);
        let b = DictionaryArray::try_new(keys, Arc::new(b))?;

        apply_arithmetic::<Int32Type>(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Modulo,
            Int32Array::from(vec![Some(0), None, Some(0), Some(1), Some(0)]),
        )?;

        Ok(())
    }

    #[test]
    fn modulus_op_dict_decimal() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "a",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 0)),
                ),
                true,
            ),
        ]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value),
                Some(value + 2),
                Some(value - 1),
                Some(value + 1),
            ],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![Some(0), Some(2), None, Some(3), Some(0)]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let keys = Int8Array::from(vec![Some(0), None, Some(3), Some(2), Some(2)]);
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value + 1),
                Some(value + 3),
                Some(value),
                Some(value + 2),
            ],
            10,
            0,
        ));
        let b = DictionaryArray::try_new(keys, decimal_array)?;

        apply_arithmetic(
            Arc::new(schema),
            vec![Arc::new(a), Arc::new(b)],
            Operator::Modulo,
            create_decimal_array(&[Some(123), None, None, Some(1), Some(0)], 10, 0),
        )?;

        Ok(())
    }

    #[test]
    fn modulus_op_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let a = Int32Array::from(vec![1, 2, 3, 4, 5]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Modulo,
            ScalarValue::Int32(Some(2)),
            Arc::new(Int32Array::from(vec![1, 0, 1, 0, 1])),
        )?;

        Ok(())
    }

    #[test]
    fn modules_op_dict_scalar() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
            true,
        )]);

        let mut dict_builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();

        dict_builder.append(1)?;
        dict_builder.append_null();
        dict_builder.append(2)?;
        dict_builder.append(5)?;

        let a = dict_builder.finish();

        let expected: PrimitiveArray<Int32Type> =
            PrimitiveArray::from(vec![Some(1), None, Some(0), Some(1)]);

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Modulo,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Int32(Some(2))),
            ),
            Arc::new(expected),
        )?;

        Ok(())
    }

    #[test]
    fn modulus_op_dict_scalar_decimal() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Decimal128(10, 0)),
            ),
            true,
        )]);

        let value = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[Some(value), None, Some(value - 1), Some(value + 1)],
            10,
            0,
        ));

        let keys = Int8Array::from(vec![0, 2, 1, 3, 0]);
        let a = DictionaryArray::try_new(keys, decimal_array)?;

        let decimal_array = Arc::new(create_decimal_array(
            &[Some(1), Some(0), None, Some(0), Some(1)],
            10,
            0,
        ));

        apply_arithmetic_scalar(
            Arc::new(schema),
            vec![Arc::new(a)],
            Operator::Modulo,
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Decimal128(Some(2), 10, 0)),
            ),
            decimal_array,
        )?;

        Ok(())
    }

    fn apply_arithmetic<T: ArrowNumericType>(
        schema: SchemaRef,
        data: Vec<ArrayRef>,
        op: Operator,
        expected: PrimitiveArray<T>,
    ) -> Result<()> {
        let arithmetic_op =
            binary_op(col("a", &schema)?, op, col("b", &schema)?, &schema)?;
        let batch = RecordBatch::try_new(schema, data)?;
        let result = arithmetic_op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");

        assert_eq!(result.as_ref(), &expected);
        Ok(())
    }

    fn apply_arithmetic_scalar(
        schema: SchemaRef,
        data: Vec<ArrayRef>,
        op: Operator,
        literal: ScalarValue,
        expected: ArrayRef,
    ) -> Result<()> {
        let lit = Arc::new(Literal::new(literal));
        let arithmetic_op = binary_op(col("a", &schema)?, op, lit, &schema)?;
        let batch = RecordBatch::try_new(schema, data)?;
        let result = arithmetic_op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");

        assert_eq!(&result, &expected);
        Ok(())
    }

    fn apply_logic_op(
        schema: &SchemaRef,
        left: &ArrayRef,
        right: &ArrayRef,
        op: Operator,
        expected: BooleanArray,
    ) -> Result<()> {
        let op = binary_op(col("a", schema)?, op, col("b", schema)?, schema)?;
        let data: Vec<ArrayRef> = vec![Arc::clone(left), Arc::clone(right)];
        let batch = RecordBatch::try_new(Arc::clone(schema), data)?;
        let result = op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");

        assert_eq!(result.as_ref(), &expected);
        Ok(())
    }

    // Test `scalar <op> arr` produces expected
    fn apply_logic_op_scalar_arr(
        schema: &SchemaRef,
        scalar: &ScalarValue,
        arr: &ArrayRef,
        op: Operator,
        expected: &BooleanArray,
    ) -> Result<()> {
        let scalar = lit(scalar.clone());
        let op = binary_op(scalar, op, col("a", schema)?, schema)?;
        let batch = RecordBatch::try_new(Arc::clone(schema), vec![Arc::clone(arr)])?;
        let result = op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");
        assert_eq!(result.as_ref(), expected);

        Ok(())
    }

    // Test `arr <op> scalar` produces expected
    fn apply_logic_op_arr_scalar(
        schema: &SchemaRef,
        arr: &ArrayRef,
        scalar: &ScalarValue,
        op: Operator,
        expected: &BooleanArray,
    ) -> Result<()> {
        let scalar = lit(scalar.clone());
        let op = binary_op(col("a", schema)?, op, scalar, schema)?;
        let batch = RecordBatch::try_new(Arc::clone(schema), vec![Arc::clone(arr)])?;
        let result = op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");
        assert_eq!(result.as_ref(), expected);

        Ok(())
    }

    #[test]
    fn and_with_nulls_op() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Boolean, true),
            Field::new("b", DataType::Boolean, true),
        ]);
        let a = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
        ])) as ArrayRef;
        let b = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            None,
            None,
            None,
        ])) as ArrayRef;

        let expected = BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(false),
            Some(false),
            Some(false),
            None,
            Some(false),
            None,
        ]);
        apply_logic_op(&Arc::new(schema), &a, &b, Operator::And, expected)?;

        Ok(())
    }

    #[test]
    fn regex_with_nulls() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let a = Arc::new(StringArray::from(vec![
            Some("abc"),
            None,
            Some("abc"),
            None,
            Some("abc"),
        ])) as ArrayRef;
        let b = Arc::new(StringArray::from(vec![
            Some("^a"),
            Some("^A"),
            None,
            None,
            Some("^(b|c)"),
        ])) as ArrayRef;

        let regex_expected =
            BooleanArray::from(vec![Some(true), None, None, None, Some(false)]);
        let regex_not_expected =
            BooleanArray::from(vec![Some(false), None, None, None, Some(true)]);
        apply_logic_op(
            &Arc::new(schema.clone()),
            &a,
            &b,
            Operator::RegexMatch,
            regex_expected.clone(),
        )?;
        apply_logic_op(
            &Arc::new(schema.clone()),
            &a,
            &b,
            Operator::RegexIMatch,
            regex_expected.clone(),
        )?;
        apply_logic_op(
            &Arc::new(schema.clone()),
            &a,
            &b,
            Operator::RegexNotMatch,
            regex_not_expected.clone(),
        )?;
        apply_logic_op(
            &Arc::new(schema),
            &a,
            &b,
            Operator::RegexNotIMatch,
            regex_not_expected.clone(),
        )?;

        let schema = Schema::new(vec![
            Field::new("a", DataType::LargeUtf8, true),
            Field::new("b", DataType::LargeUtf8, true),
        ]);
        let a = Arc::new(LargeStringArray::from(vec![
            Some("abc"),
            None,
            Some("abc"),
            None,
            Some("abc"),
        ])) as ArrayRef;
        let b = Arc::new(LargeStringArray::from(vec![
            Some("^a"),
            Some("^A"),
            None,
            None,
            Some("^(b|c)"),
        ])) as ArrayRef;

        apply_logic_op(
            &Arc::new(schema.clone()),
            &a,
            &b,
            Operator::RegexMatch,
            regex_expected.clone(),
        )?;
        apply_logic_op(
            &Arc::new(schema.clone()),
            &a,
            &b,
            Operator::RegexIMatch,
            regex_expected,
        )?;
        apply_logic_op(
            &Arc::new(schema.clone()),
            &a,
            &b,
            Operator::RegexNotMatch,
            regex_not_expected.clone(),
        )?;
        apply_logic_op(
            &Arc::new(schema),
            &a,
            &b,
            Operator::RegexNotIMatch,
            regex_not_expected,
        )?;

        Ok(())
    }

    #[test]
    fn regex_scalar_with_dictionary_nulls() -> Result<()> {
        let dictionary_values = Arc::new(StringArray::from(vec![
            Some("abc"),
            None,
            Some("ABC"),
            Some("def"),
        ]));
        let keys = UInt32Array::from(vec![Some(0), None, Some(1), Some(2), Some(3)]);
        let dictionary =
            Arc::new(DictionaryArray::try_new(keys, dictionary_values)?) as ArrayRef;
        let utf8 = cast(&dictionary, &DataType::Utf8)?;
        let pattern = ScalarValue::Utf8(Some("^abc$".to_string()));
        let dictionary_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            dictionary.data_type().clone(),
            true,
        )]));
        let utf8_schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, true)]));

        let evaluate =
            |schema: &SchemaRef, array: &ArrayRef, op: Operator| -> Result<ArrayRef> {
                let expr = binary(col("a", schema)?, op, lit(pattern.clone()), schema)?;
                let batch =
                    RecordBatch::try_new(Arc::clone(schema), vec![Arc::clone(array)])?;
                Ok(expr
                    .evaluate(&batch)?
                    .into_array(batch.num_rows())
                    .expect("Failed to convert to array"))
            };

        for (op, expected) in [
            (
                Operator::RegexMatch,
                BooleanArray::from(vec![
                    Some(true),
                    None,
                    None,
                    Some(false),
                    Some(false),
                ]),
            ),
            (
                Operator::RegexIMatch,
                BooleanArray::from(vec![Some(true), None, None, Some(true), Some(false)]),
            ),
            (
                Operator::RegexNotMatch,
                BooleanArray::from(vec![Some(false), None, None, Some(true), Some(true)]),
            ),
            (
                Operator::RegexNotIMatch,
                BooleanArray::from(vec![
                    Some(false),
                    None,
                    None,
                    Some(false),
                    Some(true),
                ]),
            ),
        ] {
            let dictionary_result = evaluate(&dictionary_schema, &dictionary, op)?;
            let utf8_result = evaluate(&utf8_schema, &utf8, op)?;

            assert_eq!(dictionary_result.as_ref(), &expected);
            assert_eq!(&dictionary_result, &utf8_result);
        }

        Ok(())
    }

    #[test]
    fn regex_mismatched_array_types_error() -> Result<()> {
        // The analyzer coerces both operands of a regex operator to a common
        // string type, but an expression that bypasses it (e.g. constructed
        // directly) must return an error instead of panicking
        // (https://github.com/apache/datafusion/issues/22886)
        let schema = Schema::new(vec![
            Field::new("a", DataType::Utf8View, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let a = Arc::new(StringViewArray::from(vec!["user auth failed"])) as ArrayRef;
        let b = Arc::new(StringArray::from(vec!["(auth|login)"])) as ArrayRef;

        // construct the expression directly, without coercion
        let expr = binary(
            col("a", &schema)?,
            Operator::RegexMatch,
            col("b", &schema)?,
            &schema,
        )?;
        let batch = RecordBatch::try_new(Arc::new(schema), vec![a, b])?;
        let err = expr.evaluate(&batch).unwrap_err();
        assert_contains!(err.to_string(), "failed to downcast array");

        Ok(())
    }

    #[test]
    fn or_with_nulls_op() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Boolean, true),
            Field::new("b", DataType::Boolean, true),
        ]);
        let a = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
        ])) as ArrayRef;
        let b = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            None,
            None,
            None,
        ])) as ArrayRef;

        let expected = BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            None,
            Some(true),
            None,
            None,
        ]);
        apply_logic_op(&Arc::new(schema), &a, &b, Operator::Or, expected)?;

        Ok(())
    }

    /// Returns (schema, a: BooleanArray, b: BooleanArray) with all possible inputs
    ///
    /// a: [true, true, true,  NULL, NULL, NULL,  false, false, false]
    /// b: [true, NULL, false, true, NULL, false, true,  NULL,  false]
    fn bool_test_arrays() -> (SchemaRef, ArrayRef, ArrayRef) {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Boolean, true),
            Field::new("b", DataType::Boolean, true),
        ]);
        let a: BooleanArray = [
            Some(true),
            Some(true),
            Some(true),
            None,
            None,
            None,
            Some(false),
            Some(false),
            Some(false),
        ]
        .iter()
        .collect();
        let b: BooleanArray = [
            Some(true),
            None,
            Some(false),
            Some(true),
            None,
            Some(false),
            Some(true),
            None,
            Some(false),
        ]
        .iter()
        .collect();
        (Arc::new(schema), Arc::new(a), Arc::new(b))
    }

    /// Returns (schema, BooleanArray) with [true, NULL, false]
    fn scalar_bool_test_array() -> (SchemaRef, ArrayRef) {
        let schema = Schema::new(vec![Field::new("a", DataType::Boolean, true)]);
        let a: BooleanArray = [Some(true), None, Some(false)].iter().collect();
        (Arc::new(schema), Arc::new(a))
    }

    #[test]
    fn eq_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(true),
            None,
            Some(false),
            None,
            None,
            None,
            Some(false),
            None,
            Some(true),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::Eq, expected).unwrap();
    }

    #[test]
    fn eq_op_bool_scalar() {
        let (schema, a) = scalar_bool_test_array();
        let expected = [Some(true), None, Some(false)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(true),
            &a,
            Operator::Eq,
            &expected,
        )
        .unwrap();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(true),
            Operator::Eq,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(true)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(false),
            &a,
            Operator::Eq,
            &expected,
        )
        .unwrap();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(false),
            Operator::Eq,
            &expected,
        )
        .unwrap();
    }

    #[test]
    fn neq_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(false),
            None,
            Some(true),
            None,
            None,
            None,
            Some(true),
            None,
            Some(false),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::NotEq, expected).unwrap();
    }

    #[test]
    fn neq_op_bool_scalar() {
        let (schema, a) = scalar_bool_test_array();
        let expected = [Some(false), None, Some(true)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(true),
            &a,
            Operator::NotEq,
            &expected,
        )
        .unwrap();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(true),
            Operator::NotEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(false)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(false),
            &a,
            Operator::NotEq,
            &expected,
        )
        .unwrap();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(false),
            Operator::NotEq,
            &expected,
        )
        .unwrap();
    }

    #[test]
    fn lt_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(false),
            None,
            Some(false),
            None,
            None,
            None,
            Some(true),
            None,
            Some(false),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::Lt, expected).unwrap();
    }

    #[test]
    fn lt_op_bool_scalar() {
        let (schema, a) = scalar_bool_test_array();
        let expected = [Some(false), None, Some(false)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(true),
            &a,
            Operator::Lt,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(true)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(true),
            Operator::Lt,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(false)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(false),
            &a,
            Operator::Lt,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(false)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(false),
            Operator::Lt,
            &expected,
        )
        .unwrap();
    }

    #[test]
    fn lt_eq_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(true),
            None,
            Some(false),
            None,
            None,
            None,
            Some(true),
            None,
            Some(true),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::LtEq, expected).unwrap();
    }

    #[test]
    fn lt_eq_op_bool_scalar() {
        let (schema, a) = scalar_bool_test_array();
        let expected = [Some(true), None, Some(false)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(true),
            &a,
            Operator::LtEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(true)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(true),
            Operator::LtEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(true)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(false),
            &a,
            Operator::LtEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(true)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(false),
            Operator::LtEq,
            &expected,
        )
        .unwrap();
    }

    #[test]
    fn gt_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(false),
            None,
            Some(true),
            None,
            None,
            None,
            Some(false),
            None,
            Some(false),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::Gt, expected).unwrap();
    }

    #[test]
    fn gt_op_bool_scalar() {
        let (schema, a) = scalar_bool_test_array();
        let expected = [Some(false), None, Some(true)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(true),
            &a,
            Operator::Gt,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(false)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(true),
            Operator::Gt,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(false)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(false),
            &a,
            Operator::Gt,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(false)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(false),
            Operator::Gt,
            &expected,
        )
        .unwrap();
    }

    #[test]
    fn gt_eq_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(true),
            None,
            Some(true),
            None,
            None,
            None,
            Some(false),
            None,
            Some(true),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::GtEq, expected).unwrap();
    }

    #[test]
    fn gt_eq_op_bool_scalar() {
        let (schema, a) = scalar_bool_test_array();
        let expected = [Some(true), None, Some(true)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(true),
            &a,
            Operator::GtEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(false)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(true),
            Operator::GtEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(false), None, Some(true)].iter().collect();
        apply_logic_op_scalar_arr(
            &schema,
            &ScalarValue::from(false),
            &a,
            Operator::GtEq,
            &expected,
        )
        .unwrap();

        let expected = [Some(true), None, Some(true)].iter().collect();
        apply_logic_op_arr_scalar(
            &schema,
            &a,
            &ScalarValue::from(false),
            Operator::GtEq,
            &expected,
        )
        .unwrap();
    }

    #[test]
    fn is_distinct_from_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::IsDistinctFrom, expected).unwrap();
    }

    #[test]
    fn distinct_from_op_nullability() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("nullable", DataType::Boolean, true),
            Field::new("non_nullable", DataType::Boolean, false),
        ]);
        let cases = [
            (Operator::IsDistinctFrom, "nullable", false),
            (Operator::IsNotDistinctFrom, "nullable", false),
            (Operator::Eq, "nullable", true),
            (Operator::Eq, "non_nullable", false),
        ];

        for (op, column, expected) in cases {
            let expr = BinaryExpr::new(col(column, &schema)?, op, lit(true));
            assert_eq!(expr.nullable(&schema)?, expected, "{op} with {column}");
        }

        Ok(())
    }

    #[test]
    fn is_not_distinct_from_op_bool() {
        let (schema, a, b) = bool_test_arrays();
        let expected = [
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(true),
        ]
        .iter()
        .collect();
        apply_logic_op(&schema, &a, &b, Operator::IsNotDistinctFrom, expected).unwrap();
    }

    #[test]
    fn relatively_deeply_nested() {
        // Reproducer for https://github.com/apache/datafusion/issues/419

        // where even relatively shallow binary expressions overflowed
        // the stack in debug builds

        let input: Vec<_> = vec![1, 2, 3, 4, 5].into_iter().map(Some).collect();
        let a: Int32Array = input.iter().collect();

        let batch = RecordBatch::try_from_iter(vec![("a", Arc::new(a) as _)]).unwrap();
        let schema = batch.schema();

        // build a left deep tree ((((a + a) + a) + a ....
        let tree_depth: i32 = 100;
        let expr = (0..tree_depth)
            .map(|_| col("a", schema.as_ref()).unwrap())
            .reduce(|l, r| binary(l, Operator::Plus, r, &schema).unwrap())
            .unwrap();

        let result = expr
            .evaluate(&batch)
            .expect("evaluation")
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");

        let expected: Int32Array = input
            .into_iter()
            .map(|i| i.map(|i| i * tree_depth))
            .collect();
        assert_eq!(result.as_ref(), &expected);
    }

    fn create_decimal_array(
        array: &[Option<i128>],
        precision: u8,
        scale: i8,
    ) -> Decimal128Array {
        let mut decimal_builder = Decimal128Builder::with_capacity(array.len());
        for value in array.iter().copied() {
            decimal_builder.append_option(value)
        }
        decimal_builder
            .finish()
            .with_precision_and_scale(precision, scale)
            .unwrap()
    }

    #[test]
    fn comparison_dict_decimal_scalar_expr_test() -> Result<()> {
        // scalar of decimal compare with dictionary decimal array
        let value_i128 = 123;
        let decimal_scalar = ScalarValue::Dictionary(
            Box::new(DataType::Int8),
            Box::new(ScalarValue::Decimal128(Some(value_i128), 25, 3)),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Decimal128(25, 3)),
            ),
            true,
        )]));
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value_i128),
                None,
                Some(value_i128 - 1),
                Some(value_i128 + 1),
            ],
            25,
            3,
        ));

        let keys = Int8Array::from(vec![Some(0), None, Some(2), Some(3)]);
        let dictionary =
            Arc::new(DictionaryArray::try_new(keys, decimal_array)?) as ArrayRef;

        // array = scalar
        apply_logic_op_arr_scalar(
            &schema,
            &dictionary,
            &decimal_scalar,
            Operator::Eq,
            &BooleanArray::from(vec![Some(true), None, Some(false), Some(false)]),
        )
        .unwrap();
        // array != scalar
        apply_logic_op_arr_scalar(
            &schema,
            &dictionary,
            &decimal_scalar,
            Operator::NotEq,
            &BooleanArray::from(vec![Some(false), None, Some(true), Some(true)]),
        )
        .unwrap();
        //  array < scalar
        apply_logic_op_arr_scalar(
            &schema,
            &dictionary,
            &decimal_scalar,
            Operator::Lt,
            &BooleanArray::from(vec![Some(false), None, Some(true), Some(false)]),
        )
        .unwrap();

        //  array <= scalar
        apply_logic_op_arr_scalar(
            &schema,
            &dictionary,
            &decimal_scalar,
            Operator::LtEq,
            &BooleanArray::from(vec![Some(true), None, Some(true), Some(false)]),
        )
        .unwrap();
        // array > scalar
        apply_logic_op_arr_scalar(
            &schema,
            &dictionary,
            &decimal_scalar,
            Operator::Gt,
            &BooleanArray::from(vec![Some(false), None, Some(false), Some(true)]),
        )
        .unwrap();

        // array >= scalar
        apply_logic_op_arr_scalar(
            &schema,
            &dictionary,
            &decimal_scalar,
            Operator::GtEq,
            &BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]),
        )
        .unwrap();

        Ok(())
    }

    #[test]
    fn comparison_decimal_expr_test() -> Result<()> {
        // scalar of decimal compare with decimal array
        let value_i128 = 123;
        let decimal_scalar = ScalarValue::Decimal128(Some(value_i128), 25, 3);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(25, 3),
            true,
        )]));
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value_i128),
                None,
                Some(value_i128 - 1),
                Some(value_i128 + 1),
            ],
            25,
            3,
        )) as ArrayRef;
        // array = scalar
        apply_logic_op_arr_scalar(
            &schema,
            &decimal_array,
            &decimal_scalar,
            Operator::Eq,
            &BooleanArray::from(vec![Some(true), None, Some(false), Some(false)]),
        )
        .unwrap();
        // array != scalar
        apply_logic_op_arr_scalar(
            &schema,
            &decimal_array,
            &decimal_scalar,
            Operator::NotEq,
            &BooleanArray::from(vec![Some(false), None, Some(true), Some(true)]),
        )
        .unwrap();
        //  array < scalar
        apply_logic_op_arr_scalar(
            &schema,
            &decimal_array,
            &decimal_scalar,
            Operator::Lt,
            &BooleanArray::from(vec![Some(false), None, Some(true), Some(false)]),
        )
        .unwrap();

        //  array <= scalar
        apply_logic_op_arr_scalar(
            &schema,
            &decimal_array,
            &decimal_scalar,
            Operator::LtEq,
            &BooleanArray::from(vec![Some(true), None, Some(true), Some(false)]),
        )
        .unwrap();
        // array > scalar
        apply_logic_op_arr_scalar(
            &schema,
            &decimal_array,
            &decimal_scalar,
            Operator::Gt,
            &BooleanArray::from(vec![Some(false), None, Some(false), Some(true)]),
        )
        .unwrap();

        // array >= scalar
        apply_logic_op_arr_scalar(
            &schema,
            &decimal_array,
            &decimal_scalar,
            Operator::GtEq,
            &BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]),
        )
        .unwrap();

        // scalar of different data type with decimal array
        let decimal_scalar = ScalarValue::Decimal128(Some(123_456), 10, 3);
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        // scalar == array
        apply_logic_op_scalar_arr(
            &schema,
            &decimal_scalar,
            &(Arc::new(Int64Array::from(vec![Some(124), None])) as ArrayRef),
            Operator::Eq,
            &BooleanArray::from(vec![Some(false), None]),
        )
        .unwrap();

        // array != scalar
        apply_logic_op_arr_scalar(
            &schema,
            &(Arc::new(Int64Array::from(vec![Some(123), None, Some(1)])) as ArrayRef),
            &decimal_scalar,
            Operator::NotEq,
            &BooleanArray::from(vec![Some(true), None, Some(true)]),
        )
        .unwrap();

        // array < scalar
        apply_logic_op_arr_scalar(
            &schema,
            &(Arc::new(Int64Array::from(vec![Some(123), None, Some(124)])) as ArrayRef),
            &decimal_scalar,
            Operator::Lt,
            &BooleanArray::from(vec![Some(true), None, Some(false)]),
        )
        .unwrap();

        // array > scalar
        apply_logic_op_arr_scalar(
            &schema,
            &(Arc::new(Int64Array::from(vec![Some(123), None, Some(124)])) as ArrayRef),
            &decimal_scalar,
            Operator::Gt,
            &BooleanArray::from(vec![Some(false), None, Some(true)]),
        )
        .unwrap();

        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float64, true)]));
        // array == scalar
        apply_logic_op_arr_scalar(
            &schema,
            &(Arc::new(Float64Array::from(vec![Some(123.456), None, Some(123.457)]))
                as ArrayRef),
            &decimal_scalar,
            Operator::Eq,
            &BooleanArray::from(vec![Some(true), None, Some(false)]),
        )
        .unwrap();

        // array <= scalar
        apply_logic_op_arr_scalar(
            &schema,
            &(Arc::new(Float64Array::from(vec![
                Some(123.456),
                None,
                Some(123.457),
                Some(123.45),
            ])) as ArrayRef),
            &decimal_scalar,
            Operator::LtEq,
            &BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]),
        )
        .unwrap();
        // array >= scalar
        apply_logic_op_arr_scalar(
            &schema,
            &(Arc::new(Float64Array::from(vec![
                Some(123.456),
                None,
                Some(123.457),
                Some(123.45),
            ])) as ArrayRef),
            &decimal_scalar,
            Operator::GtEq,
            &BooleanArray::from(vec![Some(true), None, Some(true), Some(false)]),
        )
        .unwrap();

        let value: i128 = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[Some(value), None, Some(value - 1), Some(value + 1)],
            10,
            0,
        )) as ArrayRef;

        // comparison array op for decimal array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Decimal128(10, 0), true),
            Field::new("b", DataType::Decimal128(10, 0), true),
        ]));
        let right_decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value - 1),
                Some(value),
                Some(value + 1),
                Some(value + 1),
            ],
            10,
            0,
        )) as ArrayRef;

        apply_logic_op(
            &schema,
            &decimal_array,
            &right_decimal_array,
            Operator::Eq,
            BooleanArray::from(vec![Some(false), None, Some(false), Some(true)]),
        )
        .unwrap();

        apply_logic_op(
            &schema,
            &decimal_array,
            &right_decimal_array,
            Operator::NotEq,
            BooleanArray::from(vec![Some(true), None, Some(true), Some(false)]),
        )
        .unwrap();

        apply_logic_op(
            &schema,
            &decimal_array,
            &right_decimal_array,
            Operator::Lt,
            BooleanArray::from(vec![Some(false), None, Some(true), Some(false)]),
        )
        .unwrap();

        apply_logic_op(
            &schema,
            &decimal_array,
            &right_decimal_array,
            Operator::LtEq,
            BooleanArray::from(vec![Some(false), None, Some(true), Some(true)]),
        )
        .unwrap();

        apply_logic_op(
            &schema,
            &decimal_array,
            &right_decimal_array,
            Operator::Gt,
            BooleanArray::from(vec![Some(true), None, Some(false), Some(false)]),
        )
        .unwrap();

        apply_logic_op(
            &schema,
            &decimal_array,
            &right_decimal_array,
            Operator::GtEq,
            BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]),
        )
        .unwrap();

        // compare decimal array with other array type
        let value: i64 = 123;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Decimal128(10, 0), true),
        ]));

        let int64_array = Arc::new(Int64Array::from(vec![
            Some(value),
            Some(value - 1),
            Some(value),
            Some(value + 1),
        ])) as ArrayRef;

        // eq: int64array == decimal array
        apply_logic_op(
            &schema,
            &int64_array,
            &decimal_array,
            Operator::Eq,
            BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]),
        )
        .unwrap();
        // neq: int64array != decimal array
        apply_logic_op(
            &schema,
            &int64_array,
            &decimal_array,
            Operator::NotEq,
            BooleanArray::from(vec![Some(false), None, Some(true), Some(false)]),
        )
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));

        let value: i128 = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value), // 1.23
                None,
                Some(value - 1), // 1.22
                Some(value + 1), // 1.24
            ],
            10,
            2,
        )) as ArrayRef;
        let float64_array = Arc::new(Float64Array::from(vec![
            Some(1.23),
            Some(1.22),
            Some(1.23),
            Some(1.24),
        ])) as ArrayRef;
        // lt: float64array < decimal array
        apply_logic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Lt,
            BooleanArray::from(vec![Some(false), None, Some(false), Some(false)]),
        )
        .unwrap();
        // lt_eq: float64array <= decimal array
        apply_logic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::LtEq,
            BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]),
        )
        .unwrap();
        // gt: float64array > decimal array
        apply_logic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Gt,
            BooleanArray::from(vec![Some(false), None, Some(true), Some(false)]),
        )
        .unwrap();
        apply_logic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::GtEq,
            BooleanArray::from(vec![Some(true), None, Some(true), Some(true)]),
        )
        .unwrap();
        // is distinct: float64array is distinct decimal array
        // TODO: now we do not refactor the `is distinct or is not distinct` rule of coercion.
        // traced by https://github.com/apache/datafusion/issues/1590
        // the decimal array will be casted to float64array
        apply_logic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::IsDistinctFrom,
            BooleanArray::from(vec![Some(false), Some(true), Some(true), Some(false)]),
        )
        .unwrap();
        // is not distinct
        apply_logic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::IsNotDistinctFrom,
            BooleanArray::from(vec![Some(true), Some(false), Some(false), Some(true)]),
        )
        .unwrap();

        Ok(())
    }

    fn apply_decimal_arithmetic_op(
        schema: &SchemaRef,
        left: &ArrayRef,
        right: &ArrayRef,
        op: Operator,
        expected: ArrayRef,
    ) -> Result<()> {
        let arithmetic_op = binary_op(col("a", schema)?, op, col("b", schema)?, schema)?;
        let data: Vec<ArrayRef> = vec![Arc::clone(left), Arc::clone(right)];
        let batch = RecordBatch::try_new(Arc::clone(schema), data)?;
        let result = arithmetic_op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");

        assert_eq!(result.as_ref(), expected.as_ref());
        Ok(())
    }

    #[test]
    fn arithmetic_decimal_expr_test() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let value: i128 = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value), // 1.23
                None,
                Some(value - 1), // 1.22
                Some(value + 1), // 1.24
            ],
            10,
            2,
        )) as ArrayRef;
        let int32_array = Arc::new(Int32Array::from(vec![
            Some(123),
            Some(122),
            Some(123),
            Some(124),
        ])) as ArrayRef;

        // add: Int32array add decimal array
        let expect = Arc::new(create_decimal_array(
            &[Some(12423), None, Some(12422), Some(12524)],
            13,
            2,
        )) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &int32_array,
            &decimal_array,
            Operator::Plus,
            expect,
        )
        .unwrap();

        // subtract: decimal array subtract int32 array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Decimal128(10, 2), true),
            Field::new("b", DataType::Int32, true),
        ]));
        let expect = Arc::new(create_decimal_array(
            &[Some(-12177), None, Some(-12178), Some(-12276)],
            13,
            2,
        )) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &decimal_array,
            &int32_array,
            Operator::Minus,
            expect,
        )
        .unwrap();

        // multiply: decimal array multiply int32 array
        let expect = Arc::new(create_decimal_array(
            &[Some(15129), None, Some(15006), Some(15376)],
            21,
            2,
        )) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &decimal_array,
            &int32_array,
            Operator::Multiply,
            expect,
        )
        .unwrap();

        // divide: int32 array divide decimal array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let expect = Arc::new(create_decimal_array(
            &[Some(1000000), None, Some(1008196), Some(1000000)],
            16,
            4,
        )) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &int32_array,
            &decimal_array,
            Operator::Divide,
            expect,
        )
        .unwrap();

        // modulus: int32 array modulus decimal array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let expect = Arc::new(create_decimal_array(
            &[Some(000), None, Some(100), Some(000)],
            10,
            2,
        )) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &int32_array,
            &decimal_array,
            Operator::Modulo,
            expect,
        )
        .unwrap();

        Ok(())
    }

    #[test]
    fn arithmetic_decimal_float_expr_test() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let value: i128 = 123;
        let decimal_array = Arc::new(create_decimal_array(
            &[
                Some(value), // 1.23
                None,
                Some(value - 1), // 1.22
                Some(value + 1), // 1.24
            ],
            10,
            2,
        )) as ArrayRef;
        let float64_array = Arc::new(Float64Array::from(vec![
            Some(123.0),
            Some(122.0),
            Some(123.0),
            Some(124.0),
        ])) as ArrayRef;

        // add: float64 array add decimal array
        let expect = Arc::new(Float64Array::from(vec![
            Some(124.23),
            None,
            Some(124.22),
            Some(125.24),
        ])) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Plus,
            expect,
        )
        .unwrap();

        // subtract: decimal array subtract float64 array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let expect = Arc::new(Float64Array::from(vec![
            Some(121.77),
            None,
            Some(121.78),
            Some(122.76),
        ])) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Minus,
            expect,
        )
        .unwrap();

        // multiply: decimal array multiply float64 array
        let expect = Arc::new(Float64Array::from(vec![
            Some(151.29),
            None,
            Some(150.06),
            Some(153.76),
        ])) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Multiply,
            expect,
        )
        .unwrap();

        // divide: float64 array divide decimal array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let expect = Arc::new(Float64Array::from(vec![
            Some(100.0),
            None,
            Some(100.81967213114754),
            Some(100.0),
        ])) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Divide,
            expect,
        )
        .unwrap();

        // modulus: float64 array modulus decimal array
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Decimal128(10, 2), true),
        ]));
        let expect = Arc::new(Float64Array::from(vec![
            Some(1.7763568394002505e-15),
            None,
            Some(1.0000000000000027),
            Some(8.881784197001252e-16),
        ])) as ArrayRef;
        apply_decimal_arithmetic_op(
            &schema,
            &float64_array,
            &decimal_array,
            Operator::Modulo,
            expect,
        )
        .unwrap();

        Ok(())
    }

    #[test]
    fn arithmetic_divide_zero() -> Result<()> {
        // other data type
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let a = Arc::new(Int32Array::from(vec![100]));
        let b = Arc::new(Int32Array::from(vec![0]));

        let err = apply_arithmetic::<Int32Type>(
            schema,
            vec![a, b],
            Operator::Divide,
            Int32Array::from(vec![Some(4), Some(8), Some(16), Some(32), Some(64)]),
        )
        .unwrap_err();

        let _expected = plan_datafusion_err!("Divide by zero");

        assert!(matches!(err, ref _expected), "{err}");

        // decimal
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Decimal128(25, 3), true),
            Field::new("b", DataType::Decimal128(25, 3), true),
        ]));
        let left_decimal_array = Arc::new(create_decimal_array(&[Some(1234567)], 25, 3));
        let right_decimal_array = Arc::new(create_decimal_array(&[Some(0)], 25, 3));

        let err = apply_arithmetic::<Decimal128Type>(
            schema,
            vec![left_decimal_array, right_decimal_array],
            Operator::Divide,
            create_decimal_array(
                &[Some(12345670000000000000000000000000000), None],
                38,
                29,
            ),
        )
        .unwrap_err();

        assert!(matches!(err, ref _expected), "{err}");

        Ok(())
    }

    #[test]
    fn bitwise_array_test() -> Result<()> {
        let left = Arc::new(Int32Array::from(vec![Some(12), None, Some(11)])) as ArrayRef;
        let right =
            Arc::new(Int32Array::from(vec![Some(1), Some(3), Some(7)])) as ArrayRef;
        let mut result = bitwise_and_dyn(Arc::clone(&left), Arc::clone(&right))?;
        let expected = Int32Array::from(vec![Some(0), None, Some(3)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_or_dyn(Arc::clone(&left), Arc::clone(&right))?;
        let expected = Int32Array::from(vec![Some(13), None, Some(15)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_xor_dyn(Arc::clone(&left), Arc::clone(&right))?;
        let expected = Int32Array::from(vec![Some(13), None, Some(12)]);
        assert_eq!(result.as_ref(), &expected);

        let left =
            Arc::new(UInt32Array::from(vec![Some(12), None, Some(11)])) as ArrayRef;
        let right =
            Arc::new(UInt32Array::from(vec![Some(1), Some(3), Some(7)])) as ArrayRef;
        let mut result = bitwise_and_dyn(Arc::clone(&left), Arc::clone(&right))?;
        let expected = UInt32Array::from(vec![Some(0), None, Some(3)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_or_dyn(Arc::clone(&left), Arc::clone(&right))?;
        let expected = UInt32Array::from(vec![Some(13), None, Some(15)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_xor_dyn(Arc::clone(&left), Arc::clone(&right))?;
        let expected = UInt32Array::from(vec![Some(13), None, Some(12)]);
        assert_eq!(result.as_ref(), &expected);

        Ok(())
    }

    #[test]
    fn bitwise_shift_array_test() -> Result<()> {
        let input = Arc::new(Int32Array::from(vec![Some(2), None, Some(10)])) as ArrayRef;
        let modules =
            Arc::new(Int32Array::from(vec![Some(2), Some(4), Some(8)])) as ArrayRef;
        let mut result =
            bitwise_shift_left_dyn(Arc::clone(&input), Arc::clone(&modules))?;

        let expected = Int32Array::from(vec![Some(8), None, Some(2560)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_shift_right_dyn(Arc::clone(&result), Arc::clone(&modules))?;
        assert_eq!(result.as_ref(), &input);

        let input =
            Arc::new(UInt32Array::from(vec![Some(2), None, Some(10)])) as ArrayRef;
        let modules =
            Arc::new(UInt32Array::from(vec![Some(2), Some(4), Some(8)])) as ArrayRef;
        let mut result =
            bitwise_shift_left_dyn(Arc::clone(&input), Arc::clone(&modules))?;

        let expected = UInt32Array::from(vec![Some(8), None, Some(2560)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_shift_right_dyn(Arc::clone(&result), Arc::clone(&modules))?;
        assert_eq!(result.as_ref(), &input);
        Ok(())
    }

    #[test]
    fn bitwise_shift_array_overflow_test() -> Result<()> {
        let input = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;
        let modules = Arc::new(Int32Array::from(vec![Some(100)])) as ArrayRef;
        let result = bitwise_shift_left_dyn(Arc::clone(&input), Arc::clone(&modules))?;

        let expected = Int32Array::from(vec![Some(32)]);
        assert_eq!(result.as_ref(), &expected);

        let input = Arc::new(UInt32Array::from(vec![Some(2)])) as ArrayRef;
        let modules = Arc::new(UInt32Array::from(vec![Some(100)])) as ArrayRef;
        let result = bitwise_shift_left_dyn(Arc::clone(&input), Arc::clone(&modules))?;

        let expected = UInt32Array::from(vec![Some(32)]);
        assert_eq!(result.as_ref(), &expected);
        Ok(())
    }

    #[test]
    fn bitwise_scalar_test() -> Result<()> {
        let left = Arc::new(Int32Array::from(vec![Some(12), None, Some(11)])) as ArrayRef;
        let right = ScalarValue::from(3i32);
        let mut result = bitwise_and_dyn_scalar(&left, right.clone()).unwrap()?;
        let expected = Int32Array::from(vec![Some(0), None, Some(3)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_or_dyn_scalar(&left, right.clone()).unwrap()?;
        let expected = Int32Array::from(vec![Some(15), None, Some(11)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_xor_dyn_scalar(&left, right).unwrap()?;
        let expected = Int32Array::from(vec![Some(15), None, Some(8)]);
        assert_eq!(result.as_ref(), &expected);

        let left =
            Arc::new(UInt32Array::from(vec![Some(12), None, Some(11)])) as ArrayRef;
        let right = ScalarValue::from(3u32);
        let mut result = bitwise_and_dyn_scalar(&left, right.clone()).unwrap()?;
        let expected = UInt32Array::from(vec![Some(0), None, Some(3)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_or_dyn_scalar(&left, right.clone()).unwrap()?;
        let expected = UInt32Array::from(vec![Some(15), None, Some(11)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_xor_dyn_scalar(&left, right).unwrap()?;
        let expected = UInt32Array::from(vec![Some(15), None, Some(8)]);
        assert_eq!(result.as_ref(), &expected);
        Ok(())
    }

    #[test]
    fn bitwise_shift_scalar_test() -> Result<()> {
        let input = Arc::new(Int32Array::from(vec![Some(2), None, Some(4)])) as ArrayRef;
        let module = ScalarValue::from(10i32);
        let mut result =
            bitwise_shift_left_dyn_scalar(&input, module.clone()).unwrap()?;

        let expected = Int32Array::from(vec![Some(2048), None, Some(4096)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_shift_right_dyn_scalar(&result, module).unwrap()?;
        assert_eq!(result.as_ref(), &input);

        let input = Arc::new(UInt32Array::from(vec![Some(2), None, Some(4)])) as ArrayRef;
        let module = ScalarValue::from(10u32);
        let mut result =
            bitwise_shift_left_dyn_scalar(&input, module.clone()).unwrap()?;

        let expected = UInt32Array::from(vec![Some(2048), None, Some(4096)]);
        assert_eq!(result.as_ref(), &expected);

        result = bitwise_shift_right_dyn_scalar(&result, module).unwrap()?;
        assert_eq!(result.as_ref(), &input);
        Ok(())
    }

    #[test]
    fn test_display_and_or_combo() {
        let expr = BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(1)),
                Operator::And,
                lit(ScalarValue::from(2)),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(3)),
                Operator::And,
                lit(ScalarValue::from(4)),
            )),
        );
        assert_eq!(expr.to_string(), "1 AND 2 AND 3 AND 4");

        let expr = BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(1)),
                Operator::Or,
                lit(ScalarValue::from(2)),
            )),
            Operator::Or,
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(3)),
                Operator::Or,
                lit(ScalarValue::from(4)),
            )),
        );
        assert_eq!(expr.to_string(), "1 OR 2 OR 3 OR 4");

        let expr = BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(1)),
                Operator::And,
                lit(ScalarValue::from(2)),
            )),
            Operator::Or,
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(3)),
                Operator::And,
                lit(ScalarValue::from(4)),
            )),
        );
        assert_eq!(expr.to_string(), "1 AND 2 OR 3 AND 4");

        let expr = BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(1)),
                Operator::Or,
                lit(ScalarValue::from(2)),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                lit(ScalarValue::from(3)),
                Operator::Or,
                lit(ScalarValue::from(4)),
            )),
        );
        assert_eq!(expr.to_string(), "(1 OR 2) AND (3 OR 4)");
    }

    #[test]
    fn test_to_result_type_array() {
        let values = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let keys = Int8Array::from(vec![Some(0), None, Some(2), Some(3)]);
        let dictionary =
            Arc::new(DictionaryArray::try_new(keys, values).unwrap()) as ArrayRef;

        // Casting Dictionary to Int32
        let casted = to_result_type_array(
            &Operator::Plus,
            Arc::clone(&dictionary),
            &DataType::Int32,
        )
        .unwrap();
        assert_eq!(
            &casted,
            &(Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(4)]))
                as ArrayRef)
        );

        // Array has same datatype as result type, no casting
        let casted = to_result_type_array(
            &Operator::Plus,
            Arc::clone(&dictionary),
            dictionary.data_type(),
        )
        .unwrap();
        assert_eq!(&casted, &dictionary);

        // Not numerical operator, no casting
        let casted = to_result_type_array(
            &Operator::Eq,
            Arc::clone(&dictionary),
            &DataType::Int32,
        )
        .unwrap();
        assert_eq!(&casted, &dictionary);
    }

    #[test]
    fn test_add_with_overflow() -> Result<()> {
        // create test data
        let l = Arc::new(Int32Array::from(vec![1, i32::MAX]));
        let r = Arc::new(Int32Array::from(vec![2, 1]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("l", DataType::Int32, false),
            Field::new("r", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![l, r])?;

        // create expression
        let expr = BinaryExpr::new(
            Arc::new(Column::new("l", 0)),
            Operator::Plus,
            Arc::new(Column::new("r", 1)),
        )
        .with_fail_on_overflow(true);

        // evaluate expression
        let result = expr.evaluate(&batch);
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("Overflow happened on: 2147483647 + 1")
        );
        Ok(())
    }

    #[test]
    fn test_subtract_with_overflow() -> Result<()> {
        // create test data
        let l = Arc::new(Int32Array::from(vec![1, i32::MIN]));
        let r = Arc::new(Int32Array::from(vec![2, 1]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("l", DataType::Int32, false),
            Field::new("r", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![l, r])?;

        // create expression
        let expr = BinaryExpr::new(
            Arc::new(Column::new("l", 0)),
            Operator::Minus,
            Arc::new(Column::new("r", 1)),
        )
        .with_fail_on_overflow(true);

        // evaluate expression
        let result = expr.evaluate(&batch);
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("Overflow happened on: -2147483648 - 1")
        );
        Ok(())
    }

    #[test]
    fn test_mul_with_overflow() -> Result<()> {
        // create test data
        let l = Arc::new(Int32Array::from(vec![1, i32::MAX]));
        let r = Arc::new(Int32Array::from(vec![2, 2]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("l", DataType::Int32, false),
            Field::new("r", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![l, r])?;

        // create expression
        let expr = BinaryExpr::new(
            Arc::new(Column::new("l", 0)),
            Operator::Multiply,
            Arc::new(Column::new("r", 1)),
        )
        .with_fail_on_overflow(true);

        // evaluate expression
        let result = expr.evaluate(&batch);
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("Overflow happened on: 2147483647 * 2")
        );
        Ok(())
    }

    fn apply_similar_to(
        schema: &SchemaRef,
        va: Vec<&str>,
        pattern: &str,
        negated: bool,
        case_insensitive: bool,
        expected: &BooleanArray,
    ) -> Result<()> {
        let a = StringArray::from(va);
        let op = similar_to(negated, case_insensitive, col("a", schema)?, lit(pattern))?;
        let batch = RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(a)])?;
        let result = op
            .evaluate(&batch)?
            .into_array(batch.num_rows())
            .expect("Failed to convert to array");
        assert_eq!(result.as_ref(), expected);

        Ok(())
    }

    #[test]
    fn test_similar_to() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));

        // `%` matches any sequence; case-sensitive
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(
            &schema,
            vec!["hello world", "Hello World"],
            "hello%",
            false,
            false,
            &expected,
        )
        .unwrap();

        // `%` matches any sequence; case-insensitive
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(
            &schema,
            vec!["hello world", "bye"],
            "hello%",
            false,
            true,
            &expected,
        )
        .unwrap();

        // `_` matches exactly one character
        let expected = [Some(true), Some(false), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["x", "xy", ""], "_", false, false, &expected)
            .unwrap();

        // Match must cover the entire string (no implicit substring match)
        let expected = [Some(false), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["abc", "a"], "a", false, false, &expected)
            .unwrap();

        // `%` matches zero or more, so the empty string matches.
        let expected = [Some(true), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["", "anything"], "%", false, false, &expected)
            .unwrap();

        // `_` requires exactly one character, so the empty string does not
        // match.
        let expected = [Some(false), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["", "x"], "_", false, false, &expected).unwrap();

        // `%` at the start of the pattern is still anchored: the string
        // must end where the trailing literal begins.
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["abc", "abd"], "%c", false, false, &expected)
            .unwrap();

        // `%` and `_` together: `%` matches zero or more (including the
        // empty string), `_` matches exactly one character.
        let expected = [Some(true), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["a", "abc"], "a%", false, false, &expected)
            .unwrap();
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["axb", "abc"], "a_b", false, false, &expected)
            .unwrap();
    }

    // Regression: regex metacharacters that are NOT SIMILAR TO metacharacters
    // (`. ^ $ \`) must be treated as SQL literals. Without escaping, `a.`
    // would match any `a` followed by any character (`ab`, `a1`, ...).
    #[test]
    fn test_similar_to_sql_literal_metachars() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));

        // `.` is a literal, not the regex "any character" operator.
        let expected = [Some(true), Some(false), Some(false)].iter().collect();
        apply_similar_to(
            &schema,
            vec!["a.", "ab", "a"],
            "a.",
            false,
            false,
            &expected,
        )
        .unwrap();

        // `^` and `$` are literals and only match the literal `^` and `$`.
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["^x$", "x"], r"^x$", false, false, &expected)
            .unwrap();

        // `\` is a literal backslash (we don't support the ESCAPE clause).
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec![r"a\b", "ab"], r"a\b", false, false, &expected)
            .unwrap();
    }

    // SIMILAR TO borrows POSIX metacharacters from regular expressions:
    // `| * + ? ( ) { } [ ]`. The translator passes them through to the
    // underlying regex engine.
    #[test]
    fn test_similar_to_posix_metachars() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));

        // `|` alternation.
        let expected = [Some(true), Some(false), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["a", "c", "b"], "a|b", false, false, &expected)
            .unwrap();

        // `*` zero or more.
        let expected = [Some(true), Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["", "aa", "ab"], "a*", false, false, &expected)
            .unwrap();

        // `+` one or more.
        let expected = [Some(false), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["", "aa"], "a+", false, false, &expected).unwrap();

        // `?` zero or one.
        let expected = [Some(true), Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["", "a", "aa"], "a?", false, false, &expected)
            .unwrap();

        // `()` grouping.
        let expected = [Some(true), Some(true), Some(false)].iter().collect();
        apply_similar_to(
            &schema,
            vec!["ab", "abc", "ac"],
            "(ab)c?",
            false,
            false,
            &expected,
        )
        .unwrap();

        // `{m}` exact count.
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["aaa", "aa"], "a{3}", false, false, &expected)
            .unwrap();

        // `[...]` character class.
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["a", "c"], "[ab]", false, false, &expected)
            .unwrap();

        // `[^...]` negated character class.
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["c", "a"], "[^ab]", false, false, &expected)
            .unwrap();

        // `[a-z]` range inside a character class.
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["m", "1"], "[a-z]", false, false, &expected)
            .unwrap();
    }

    // Regression: `%` and `_` must match newlines, matching SQL semantics
    // where these wildcards match "any character".
    #[test]
    fn test_similar_to_wildcards_match_newlines() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));

        // `%` crosses a newline. (`%` also matches zero characters, so `ab`
        // matches `a%b` as well.)
        let expected = [Some(true), Some(true)].iter().collect();
        apply_similar_to(&schema, vec!["a\nb", "ab"], "a%b", false, false, &expected)
            .unwrap();

        // `_` matches a single newline. (`_` requires exactly one character,
        // so `ab` does not match `a_b`.)
        let expected = [Some(true), Some(false)].iter().collect();
        apply_similar_to(&schema, vec!["a\nb", "ab"], "a_b", false, false, &expected)
            .unwrap();
    }

    #[test]
    fn test_similar_to_non_literal_pattern_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));
        // Non-string literal patterns still error.
        let err = similar_to(false, false, col("a", &schema).unwrap(), lit(1i32))
            .expect_err("non-string literal pattern should error");
        assert!(
            err.to_string()
                .contains("SIMILAR TO pattern must be a string type, got Int32(1)"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn test_similar_to_dynamic_pattern() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new("pattern", DataType::Utf8, false),
        ]));
        let text = StringArray::from(vec!["abc", "ab", "x"]);
        let pattern = StringArray::from(vec!["a%", "a.", "_"]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(text), Arc::new(pattern)],
        )
        .unwrap();

        let op = similar_to(
            false,
            false,
            col("text", &schema).unwrap(),
            col("pattern", &schema).unwrap(),
        )
        .unwrap();
        let result = op.evaluate(&batch).unwrap();
        let result_array = result.into_array(batch.num_rows()).unwrap();
        let result = as_boolean_array(&result_array).unwrap();
        assert!(result.value(0)); // "abc" ~ ^(?:a(?s:.*))$
        assert!(!result.value(1)); // "ab"  ~ ^(?:a\.)$
        assert!(result.value(2)); // "x"   ~ ^(?:(?s:.))$
    }

    #[test]
    fn test_similar_to_null_pattern() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));
        let a = StringArray::from(vec!["hello"]);
        let op = similar_to(
            false,
            false,
            col("a", &schema).unwrap(),
            lit(ScalarValue::Utf8(None)),
        )
        .unwrap();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(a)]).unwrap();
        let result = op
            .evaluate(&batch)
            .unwrap()
            .into_array(batch.num_rows())
            .unwrap();
        let expected: BooleanArray = std::iter::once(&None).collect();
        assert_eq!(result.as_ref(), &expected);
    }

    pub fn binary_expr(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<BinaryExpr> {
        Ok(binary_op(left, op, right, schema)?
            .downcast_ref::<BinaryExpr>()
            .unwrap()
            .clone())
    }

    /// Test for Uniform-Uniform, Unknown-Uniform, Uniform-Unknown and Unknown-Unknown evaluation.
    #[test]
    #[expect(deprecated)]
    fn test_evaluate_statistics_combination_of_range_holders() -> Result<()> {
        let schema = &Schema::new(vec![Field::new("a", DataType::Float64, false)]);
        let a = Arc::new(Column::new("a", 0)) as _;
        let b = lit(ScalarValue::from(12.0));

        let left_interval = Interval::make(Some(0.0), Some(12.0))?;
        let right_interval = Interval::make(Some(12.0), Some(36.0))?;
        let (left_mean, right_mean) = (ScalarValue::from(6.0), ScalarValue::from(24.0));
        let (left_med, right_med) = (ScalarValue::from(6.0), ScalarValue::from(24.0));

        for children in [
            vec![
                &Distribution::new_uniform(left_interval.clone())?,
                &Distribution::new_uniform(right_interval.clone())?,
            ],
            vec![
                &Distribution::new_generic(
                    left_mean.clone(),
                    left_med.clone(),
                    ScalarValue::Float64(None),
                    left_interval.clone(),
                )?,
                &Distribution::new_uniform(right_interval.clone())?,
            ],
            vec![
                &Distribution::new_uniform(right_interval.clone())?,
                &Distribution::new_generic(
                    right_mean.clone(),
                    right_med.clone(),
                    ScalarValue::Float64(None),
                    right_interval.clone(),
                )?,
            ],
            vec![
                &Distribution::new_generic(
                    left_mean.clone(),
                    left_med.clone(),
                    ScalarValue::Float64(None),
                    left_interval.clone(),
                )?,
                &Distribution::new_generic(
                    right_mean.clone(),
                    right_med.clone(),
                    ScalarValue::Float64(None),
                    right_interval.clone(),
                )?,
            ],
        ] {
            let ops = vec![
                Operator::Plus,
                Operator::Minus,
                Operator::Multiply,
                Operator::Divide,
            ];

            for op in ops {
                let expr = binary_expr(Arc::clone(&a), op, Arc::clone(&b), schema)?;
                assert_eq!(
                    expr.evaluate_statistics(&children)?,
                    new_generic_from_binary_op(&op, children[0], children[1])?
                );
            }
        }
        Ok(())
    }

    #[test]
    #[expect(deprecated)]
    fn test_evaluate_statistics_bernoulli() -> Result<()> {
        let schema = &Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let a = Arc::new(Column::new("a", 0)) as _;
        let b = Arc::new(Column::new("b", 1)) as _;
        let eq = Arc::new(binary_expr(
            Arc::clone(&a),
            Operator::Eq,
            Arc::clone(&b),
            schema,
        )?);
        let neq = Arc::new(binary_expr(a, Operator::NotEq, b, schema)?);

        let left_stat = &Distribution::new_uniform(Interval::make(Some(0), Some(7))?)?;
        let right_stat = &Distribution::new_uniform(Interval::make(Some(4), Some(11))?)?;

        // Intervals: [0, 7], [4, 11].
        // The intersection is [4, 7], so the probability of equality is 4 / 64 = 1 / 16.
        assert_eq!(
            eq.evaluate_statistics(&[left_stat, right_stat])?,
            Distribution::new_bernoulli(ScalarValue::from(1.0 / 16.0))?
        );

        // The probability of being distinct is 1 - 1 / 16 = 15 / 16.
        assert_eq!(
            neq.evaluate_statistics(&[left_stat, right_stat])?,
            Distribution::new_bernoulli(ScalarValue::from(15.0 / 16.0))?
        );

        Ok(())
    }

    #[test]
    #[expect(deprecated)]
    fn test_propagate_statistics_combination_of_range_holders_arithmetic() -> Result<()> {
        let schema = &Schema::new(vec![Field::new("a", DataType::Float64, false)]);
        let a = Arc::new(Column::new("a", 0)) as _;
        let b = lit(ScalarValue::from(12.0));

        let left_interval = Interval::make(Some(0.0), Some(12.0))?;
        let right_interval = Interval::make(Some(12.0), Some(36.0))?;

        let parent = Distribution::new_uniform(Interval::make(Some(-432.), Some(432.))?)?;
        let children = vec![
            vec![
                Distribution::new_uniform(left_interval.clone())?,
                Distribution::new_uniform(right_interval.clone())?,
            ],
            vec![
                Distribution::new_generic(
                    ScalarValue::from(6.),
                    ScalarValue::from(6.),
                    ScalarValue::Float64(None),
                    left_interval.clone(),
                )?,
                Distribution::new_uniform(right_interval.clone())?,
            ],
            vec![
                Distribution::new_uniform(left_interval.clone())?,
                Distribution::new_generic(
                    ScalarValue::from(12.),
                    ScalarValue::from(12.),
                    ScalarValue::Float64(None),
                    right_interval.clone(),
                )?,
            ],
            vec![
                Distribution::new_generic(
                    ScalarValue::from(6.),
                    ScalarValue::from(6.),
                    ScalarValue::Float64(None),
                    left_interval.clone(),
                )?,
                Distribution::new_generic(
                    ScalarValue::from(12.),
                    ScalarValue::from(12.),
                    ScalarValue::Float64(None),
                    right_interval.clone(),
                )?,
            ],
        ];

        let ops = vec![
            Operator::Plus,
            Operator::Minus,
            Operator::Multiply,
            Operator::Divide,
        ];

        for child_view in children {
            let child_refs = child_view.iter().collect::<Vec<_>>();
            for op in &ops {
                let expr = binary_expr(Arc::clone(&a), *op, Arc::clone(&b), schema)?;
                assert_eq!(
                    expr.propagate_statistics(&parent, child_refs.as_slice())?,
                    Some(child_view.clone())
                );
            }
        }
        Ok(())
    }

    #[test]
    #[expect(deprecated)]
    fn test_propagate_statistics_combination_of_range_holders_comparison() -> Result<()> {
        let schema = &Schema::new(vec![Field::new("a", DataType::Float64, false)]);
        let a = Arc::new(Column::new("a", 0)) as _;
        let b = lit(ScalarValue::from(12.0));

        let left_interval = Interval::make(Some(0.0), Some(12.0))?;
        let right_interval = Interval::make(Some(6.0), Some(18.0))?;

        let one = ScalarValue::from(1.0);
        let parent = Distribution::new_bernoulli(one)?;
        let children = vec![
            vec![
                Distribution::new_uniform(left_interval.clone())?,
                Distribution::new_uniform(right_interval.clone())?,
            ],
            vec![
                Distribution::new_generic(
                    ScalarValue::from(6.),
                    ScalarValue::from(6.),
                    ScalarValue::Float64(None),
                    left_interval.clone(),
                )?,
                Distribution::new_uniform(right_interval.clone())?,
            ],
            vec![
                Distribution::new_uniform(left_interval.clone())?,
                Distribution::new_generic(
                    ScalarValue::from(12.),
                    ScalarValue::from(12.),
                    ScalarValue::Float64(None),
                    right_interval.clone(),
                )?,
            ],
            vec![
                Distribution::new_generic(
                    ScalarValue::from(6.),
                    ScalarValue::from(6.),
                    ScalarValue::Float64(None),
                    left_interval.clone(),
                )?,
                Distribution::new_generic(
                    ScalarValue::from(12.),
                    ScalarValue::from(12.),
                    ScalarValue::Float64(None),
                    right_interval.clone(),
                )?,
            ],
        ];

        let ops = vec![
            Operator::Eq,
            Operator::Gt,
            Operator::GtEq,
            Operator::Lt,
            Operator::LtEq,
        ];

        for child_view in children {
            let child_refs = child_view.iter().collect::<Vec<_>>();
            for op in &ops {
                let expr = binary_expr(Arc::clone(&a), *op, Arc::clone(&b), schema)?;
                assert!(
                    expr.propagate_statistics(&parent, child_refs.as_slice())?
                        .is_some()
                );
            }
        }

        Ok(())
    }

    #[test]
    fn test_fmt_sql() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);

        // Test basic binary expressions
        let simple_expr = binary_expr(
            col("a", &schema)?,
            Operator::Plus,
            col("b", &schema)?,
            &schema,
        )?;
        let display_string = simple_expr.to_string();
        assert_eq!(display_string, "a@0 + b@1");
        let sql_string = fmt_sql(&simple_expr).to_string();
        assert_eq!(sql_string, "a + b");

        // Test nested expressions with different operator precedence
        let nested_expr = binary_expr(
            Arc::new(binary_expr(
                col("a", &schema)?,
                Operator::Plus,
                col("b", &schema)?,
                &schema,
            )?),
            Operator::Multiply,
            col("b", &schema)?,
            &schema,
        )?;
        let display_string = nested_expr.to_string();
        assert_eq!(display_string, "(a@0 + b@1) * b@1");
        let sql_string = fmt_sql(&nested_expr).to_string();
        assert_eq!(sql_string, "(a + b) * b");

        // Test nested expressions with same operator precedence
        let nested_same_prec = binary_expr(
            Arc::new(binary_expr(
                col("a", &schema)?,
                Operator::Plus,
                col("b", &schema)?,
                &schema,
            )?),
            Operator::Plus,
            col("b", &schema)?,
            &schema,
        )?;
        let display_string = nested_same_prec.to_string();
        assert_eq!(display_string, "a@0 + b@1 + b@1");
        let sql_string = fmt_sql(&nested_same_prec).to_string();
        assert_eq!(sql_string, "a + b + b");

        // Test with literals
        let lit_expr = binary_expr(
            col("a", &schema)?,
            Operator::Eq,
            lit(ScalarValue::Int32(Some(42))),
            &schema,
        )?;
        let display_string = lit_expr.to_string();
        assert_eq!(display_string, "a@0 = 42");
        let sql_string = fmt_sql(&lit_expr).to_string();
        assert_eq!(sql_string, "a = 42");

        Ok(())
    }

    #[test]
    fn test_check_short_circuit() {
        // A non-volatile RHS (`false`), so only the LHS decides the strategy
        // Test with non-nullable arrays
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let a_array = Int32Array::from(vec![1, 3, 4, 5, 6]);
        let b_array = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(a_array), Arc::new(b_array)],
        )
        .unwrap();

        // op: OR left: all true
        let left_expr = logical2physical(&logical_col("a").gt(expr_lit(0)), &schema);
        let left_value = left_expr.evaluate(&batch).unwrap();
        assert!(matches!(
            check_short_circuit_for_or(&left_value, false),
            ShortCircuitStrategy::ReturnLeft
        ));

        // 20% false: OR can pre-select the false rows.
        let left_expr: Arc<dyn PhysicalExpr> =
            logical2physical(&logical_col("a").gt(expr_lit(2)), &schema);
        let left_value = left_expr.evaluate(&batch).unwrap();
        let ColumnarValue::Array(array) = &left_value else {
            panic!("Expected ColumnarValue::Array");
        };
        let ShortCircuitStrategy::PreSelection { mask, fill_value } =
            check_short_circuit_for_or(&left_value, false)
        else {
            panic!("Expected ShortCircuitStrategy::PreSelection");
        };
        // For OR, the mask selects the rows where the LHS is false (the negation
        // of the LHS) and the unselected rows are filled with `true`.
        assert!(fill_value);
        let negated_lhs: Vec<_> = as_boolean_array(array)
            .unwrap()
            .iter()
            .map(|v| v.map(|b| !b))
            .collect();
        let boolean_arr: Vec<_> = mask.iter().collect();
        assert_eq!(negated_lhs, boolean_arr);

        // 60% false: OR falls back to normal evaluation.
        let left_expr: Arc<dyn PhysicalExpr> =
            logical2physical(&logical_col("a").gt(expr_lit(4)), &schema);
        let left_value = left_expr.evaluate(&batch).unwrap();
        assert!(matches!(
            check_short_circuit_for_or(&left_value, false),
            ShortCircuitStrategy::None
        ));

        // Test with nullable arrays and null values
        let schema_nullable = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Boolean, true),
            Field::new("d", DataType::Boolean, true),
        ]));

        // Create arrays with null values
        let c_array = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            None,
        ])) as ArrayRef;
        let d_array = Arc::new(BooleanArray::from(vec![
            Some(false),
            Some(true),
            Some(false),
            None,
            Some(true),
        ])) as ArrayRef;

        let batch_nullable = RecordBatch::try_new(
            Arc::clone(&schema_nullable),
            vec![Arc::clone(&c_array), Arc::clone(&d_array)],
        )
        .unwrap();

        // Case: Mixed values with nulls, 60% not true: OR falls back to normal evaluation
        let mixed_nulls = logical2physical(&logical_col("c"), &schema_nullable);
        let mixed_nulls_value = mixed_nulls.evaluate(&batch_nullable).unwrap();
        assert!(matches!(
            check_short_circuit_for_or(&mixed_nulls_value, false),
            ShortCircuitStrategy::None
        ));

        // Test with all nulls
        let all_nulls = Arc::new(BooleanArray::from(vec![None, None, None])) as ArrayRef;
        let null_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("e", DataType::Boolean, true)])),
            vec![all_nulls],
        )
        .unwrap();

        let null_expr = logical2physical(&logical_col("e"), &null_batch.schema());
        let null_value = null_expr.evaluate(&null_batch).unwrap();

        // All nulls shouldn't short-circuit for OR
        assert!(matches!(
            check_short_circuit_for_or(&null_value, false),
            ShortCircuitStrategy::None
        ));

        // Test with scalar values
        // Scalar true
        let scalar_true = ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)));
        assert!(matches!(
            check_short_circuit_for_or(&scalar_true, false),
            ShortCircuitStrategy::ReturnLeft
        )); // Should short-circuit OR

        // Scalar false
        let scalar_false = ColumnarValue::Scalar(ScalarValue::Boolean(Some(false)));
        assert!(matches!(
            check_short_circuit_for_or(&scalar_false, false),
            ShortCircuitStrategy::ReturnRight
        )); // Should return the RHS for OR

        // Scalar null
        let scalar_null = ColumnarValue::Scalar(ScalarValue::Boolean(None));
        assert!(matches!(
            check_short_circuit_for_or(&scalar_null, false),
            ShortCircuitStrategy::None
        ));
    }

    /// Tests [`pre_selection_scatter`] with non-empty, null-free, mixed masks.
    #[test]
    fn test_pre_selection_scatter() {
        fn create_bool_array(bools: Vec<bool>) -> BooleanArray {
            BooleanArray::from(bools.into_iter().map(Some).collect::<Vec<_>>())
        }
        // Test sparse left with interleaved true/false
        {
            // Left: [T, F, T, F, T]
            // Right: [F, T, F] (values for 3 true positions)
            let left = create_bool_array(vec![true, false, true, false, true]);
            let right = create_bool_array(vec![false, true, false]);

            let result = pre_selection_scatter(&left, Some(&right), false).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            let expected = create_bool_array(vec![false, false, true, false, false]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
        // Test multiple consecutive true blocks
        {
            // Left: [F, T, T, F, T, T, T]
            // Right: [T, F, F, T, F]
            let left =
                create_bool_array(vec![false, true, true, false, true, true, true]);
            let right = create_bool_array(vec![true, false, false, true, false]);

            let result = pre_selection_scatter(&left, Some(&right), false).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            let expected =
                create_bool_array(vec![false, true, false, false, false, true, false]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
        // Test single true at first position
        {
            // Left: [T, F, F]
            // Right: [F]
            let left = create_bool_array(vec![true, false, false]);
            let right = create_bool_array(vec![false]);

            let result = pre_selection_scatter(&left, Some(&right), false).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            let expected = create_bool_array(vec![false, false, false]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
        // Test single true at last position
        {
            // Left: [F, F, T]
            // Right: [F]
            let left = create_bool_array(vec![false, false, true]);
            let right = create_bool_array(vec![false]);

            let result = pre_selection_scatter(&left, Some(&right), false).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            let expected = create_bool_array(vec![false, false, false]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
        // Test nulls in right array
        {
            // Left: [F, T, F, T]
            // Right: [None, Some(false)] (with null at first position)
            let left = create_bool_array(vec![false, true, false, true]);
            let right = BooleanArray::from(vec![None, Some(false)]);

            let result = pre_selection_scatter(&left, Some(&right), false).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            let expected = BooleanArray::from(vec![
                Some(false),
                None, // null from right
                Some(false),
                Some(false),
            ]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
        // OR semantics: selected rows take the RHS, unselected rows become true.
        {
            // Selection (LHS false rows): [T, F, T, F, T]
            // Right (RHS on those rows): [F, T, F]
            let left = create_bool_array(vec![true, false, true, false, true]);
            let right = create_bool_array(vec![false, true, false]);

            let result = pre_selection_scatter(&left, Some(&right), true).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            // selected rows take the RHS value; unselected rows are `true`
            let expected = create_bool_array(vec![false, true, true, true, false]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
        // OR semantics with nulls in the right array.
        {
            // Selection (LHS false rows): [F, T, F, T]
            // Right: [None, Some(false)]
            let left = create_bool_array(vec![false, true, false, true]);
            let right = BooleanArray::from(vec![None, Some(false)]);

            let result = pre_selection_scatter(&left, Some(&right), true).unwrap();
            let result_arr = result.into_array(left.len()).unwrap();

            let expected = BooleanArray::from(vec![
                Some(true), // unselected => true
                None,       // null from right
                Some(true), // unselected => true
                Some(false),
            ]);
            assert_eq!(&expected, result_arr.as_boolean());
        }
    }

    #[test]
    fn test_and_true_preselection_returns_lhs() {
        let schema =
            Arc::new(Schema::new(vec![Field::new("c", DataType::Boolean, false)]));
        let c_array = Arc::new(BooleanArray::from(vec![false, true, false, false, false]))
            as ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&c_array)])
            .unwrap();

        let expr = logical2physical(&logical_col("c").and(expr_lit(true)), &schema);

        let result = expr.evaluate(&batch).unwrap();
        let ColumnarValue::Array(result_arr) = result else {
            panic!("Expected ColumnarValue::Array");
        };

        let expected: Vec<_> = c_array.as_boolean().iter().collect();
        let actual: Vec<_> = result_arr.as_boolean().iter().collect();
        assert_eq!(
            expected, actual,
            "AND with TRUE must equal LHS even with PreSelection"
        );
    }

    #[test]
    fn test_or_false_preselection_returns_lhs() {
        // `c OR false` over a mostly-true `c` triggers OR pre-selection; the
        // result must equal `c`.
        let schema =
            Arc::new(Schema::new(vec![Field::new("c", DataType::Boolean, false)]));
        let c_array =
            Arc::new(BooleanArray::from(vec![true, false, true, true, true])) as ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&c_array)])
            .unwrap();

        let expr = logical2physical(&logical_col("c").or(expr_lit(false)), &schema);

        let result = expr.evaluate(&batch).unwrap();
        let ColumnarValue::Array(result_arr) = result else {
            panic!("Expected ColumnarValue::Array");
        };

        let expected: Vec<_> = c_array.as_boolean().iter().collect();
        let actual: Vec<_> = result_arr.as_boolean().iter().collect();
        assert_eq!(
            expected, actual,
            "OR with FALSE must equal LHS even with PreSelection"
        );
    }

    #[test]
    fn test_or_preselection_matches_kleene() {
        // The OR pre-selection path must match full-batch Kleene OR.
        use arrow::compute::kernels::boolean::or_kleene;

        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Boolean, true),
            Field::new("d", DataType::Boolean, true),
        ]));

        // `c` is mostly true (2/10 not true => 20% <= threshold) so OR pre-selects.
        let c_cases = vec![
            BooleanArray::from(vec![
                true, true, false, true, true, true, true, false, true, true,
            ]),
            // NULL LHS with a `false` RHS on row 0: `NULL OR false` is NULL.
            BooleanArray::from(vec![
                None,
                Some(true),
                Some(true),
                Some(true),
                Some(true),
                Some(true),
                Some(true),
                Some(false),
                Some(true),
                Some(true),
            ]),
        ];

        let d_cases = vec![
            // Mixed RHS with nulls exercises scatter and null copy.
            BooleanArray::from(vec![
                Some(false),
                Some(true),
                Some(true),
                Some(false),
                Some(false),
                Some(true),
                Some(false),
                None,
                Some(true),
                None,
            ]),
            // RHS true on selected rows exercises the uniform-fill path.
            BooleanArray::from(vec![Some(true); 10]),
            // RHS false on selected rows exercises the return-LHS path.
            BooleanArray::from(vec![Some(false); 10]),
        ];

        for c in &c_cases {
            for d in &d_cases {
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(c.clone()) as ArrayRef,
                        Arc::new(d.clone()) as ArrayRef,
                    ],
                )
                .unwrap();

                let expr =
                    logical2physical(&logical_col("c").or(logical_col("d")), &schema);
                let result = expr.evaluate(&batch).unwrap().into_array(c.len()).unwrap();

                let expected = or_kleene(c, d).unwrap();
                assert_eq!(
                    expected,
                    *result.as_boolean(),
                    "OR pre-selection must match Kleene OR for c = {c:?}, d = {d:?}"
                );
            }
        }
    }

    fn left_deep_and(conjuncts: &[Arc<dyn PhysicalExpr>]) -> Arc<dyn PhysicalExpr> {
        conjuncts
            .iter()
            .cloned()
            .reduce(|l, r| Arc::new(BinaryExpr::new(l, Operator::And, r)))
            .unwrap()
    }

    fn right_deep_and(conjuncts: &[Arc<dyn PhysicalExpr>]) -> Arc<dyn PhysicalExpr> {
        conjuncts
            .iter()
            .cloned()
            .rev()
            .reduce(|r, l| Arc::new(BinaryExpr::new(l, Operator::And, r)))
            .unwrap()
    }

    fn balanced_and(conjuncts: &[Arc<dyn PhysicalExpr>]) -> Arc<dyn PhysicalExpr> {
        if let [conjunct] = conjuncts {
            return Arc::clone(conjunct);
        }
        let (l, r) = conjuncts.split_at(conjuncts.len() / 2);
        Arc::new(BinaryExpr::new(
            balanced_and(l),
            Operator::And,
            balanced_and(r),
        ))
    }

    type RowCountLog = Arc<std::sync::Mutex<Vec<(usize, usize)>>>;

    /// Records rows seen by each conjunct and bypasses the cheap-expression path.
    #[derive(Debug)]
    struct RowCountRecorder {
        id: usize,
        inner: Arc<dyn PhysicalExpr>,
        log: RowCountLog,
    }

    impl RowCountRecorder {
        fn wrap(
            id: usize,
            inner: &Arc<dyn PhysicalExpr>,
            log: &RowCountLog,
        ) -> Arc<dyn PhysicalExpr> {
            Arc::new(Self {
                id,
                inner: Arc::clone(inner),
                log: Arc::clone(log),
            })
        }
    }

    impl PartialEq for RowCountRecorder {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id && self.inner.eq(&other.inner)
        }
    }

    impl Eq for RowCountRecorder {}

    impl Hash for RowCountRecorder {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.id.hash(state);
            self.inner.hash(state);
        }
    }

    impl std::fmt::Display for RowCountRecorder {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "{}", self.inner)
        }
    }

    impl PhysicalExpr for RowCountRecorder {
        fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
            self.inner.data_type(input_schema)
        }

        fn nullable(&self, input_schema: &Schema) -> Result<bool> {
            self.inner.nullable(input_schema)
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            self.log.lock().unwrap().push((self.id, batch.num_rows()));
            self.inner.evaluate(batch)
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.inner]
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Self::wrap(self.id, &children.swap_remove(0), &self.log))
        }

        fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.inner.fmt_sql(f)
        }
    }

    #[test]
    fn test_conjunction_matches_kleene_and() -> Result<()> {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        let log = RowCountLog::default();
        let mut rng = StdRng::seed_from_u64(25035);
        for num_rows in [0, 1, 7, 100, 1000] {
            for _ in 0..50 {
                let mut fields = vec![];
                let mut columns: Vec<ArrayRef> = vec![];
                let mut conjuncts: Vec<Arc<dyn PhysicalExpr>> = vec![];
                let mut expected: Option<BooleanArray> = None;
                for id in 0..rng.random_range(2..=6) {
                    // Mostly nullable columns, sometimes a boolean literal.
                    let (conjunct, values): (Arc<dyn PhysicalExpr>, BooleanArray) = if rng
                        .random_bool(0.15)
                    {
                        let value =
                            [Some(true), Some(false), None][rng.random_range(0..3)];
                        (
                            lit(ScalarValue::Boolean(value)),
                            vec![value; num_rows].into(),
                        )
                    } else {
                        let p_true = [0.05, 0.3, 0.7, 0.95, 1.0][rng.random_range(0..5)];
                        let p_null = [0.0, 0.0, 0.1, 0.5][rng.random_range(0..4)];
                        let values = (0..num_rows)
                            .map(|_| {
                                (!rng.random_bool(p_null))
                                    .then(|| rng.random_bool(p_true))
                            })
                            .collect::<BooleanArray>();
                        let index = columns.len();
                        let name = format!("c{index}");
                        fields.push(Field::new(&name, DataType::Boolean, true));
                        columns.push(Arc::new(values.clone()));
                        (Arc::new(Column::new(&name, index)), values)
                    };
                    // Opaque half the time, so filtering kicks in.
                    let conjunct = if rng.random_bool(0.5) {
                        RowCountRecorder::wrap(id, &conjunct, &log)
                    } else {
                        conjunct
                    };
                    conjuncts.push(conjunct);
                    expected = Some(match expected {
                        None => values,
                        Some(acc) => and_kleene(&acc, &values)?,
                    });
                }
                let expected = expected.unwrap();
                let batch = RecordBatch::try_new_with_options(
                    Arc::new(Schema::new(fields)),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(num_rows)),
                )?;

                for expr in [
                    left_deep_and(&conjuncts),
                    right_deep_and(&conjuncts),
                    balanced_and(&conjuncts),
                ] {
                    let result = expr.evaluate(&batch)?.into_array(num_rows)?;
                    assert_eq!(&expected, result.as_boolean(), "{expr}");
                }
            }
        }
        // Filtering did kick in.
        let log = log.lock().unwrap();
        assert!(log.iter().any(|(_, rows)| (8..100).contains(rows)));
        Ok(())
    }

    /// Compares three tree shapes and records rows seen by each conjunct.
    fn evaluate_recorded_conjunction(
        conjuncts: &[Arc<dyn PhysicalExpr>],
        batch: &RecordBatch,
    ) -> Result<(ArrayRef, Vec<usize>)> {
        let log = RowCountLog::default();
        let recorded: Vec<_> = conjuncts
            .iter()
            .enumerate()
            .map(|(id, conjunct)| RowCountRecorder::wrap(id, conjunct, &log))
            .collect();

        let mut outcomes = vec![];
        for expr in [
            left_deep_and(&recorded),
            right_deep_and(&recorded),
            balanced_and(&recorded),
        ] {
            let result = expr.evaluate(batch)?.into_array(batch.num_rows())?;
            let log = std::mem::take(&mut *log.lock().unwrap());
            let (ids, rows): (Vec<_>, Vec<_>) = log.into_iter().unzip();
            assert_eq!(ids, (0..conjuncts.len()).collect::<Vec<_>>(), "{expr}");
            outcomes.push((result, rows));
        }
        // Tree shape must not change results or row counts.
        assert!(outcomes.windows(2).all(|w| w[0] == w[1]), "{outcomes:?}");
        Ok(outcomes.swap_remove(0))
    }

    #[test]
    fn test_conjunction_filters_to_undecided_rows() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..100))],
        )?;
        let id_lt =
            |n: i32| logical2physical(&logical_col("id").lt(expr_lit(n)), &schema);

        let (result, rows) = evaluate_recorded_conjunction(
            &[
                id_lt(50),
                id_lt(30),
                id_lt(20),
                // Filter when 20% remain.
                id_lt(10),
                // Filter again to the undecided rows.
                logical2physical(&logical_col("id").gt_eq(expr_lit(0)), &schema),
                id_lt(5),
            ],
            &batch,
        )?;
        assert_eq!(rows, vec![100, 100, 100, 20, 10, 10]);
        let expected: BooleanArray = (0..100).map(|id| Some(id < 5)).collect();
        assert_eq!(&expected, result.as_boolean());
        Ok(())
    }

    #[test]
    fn test_conjunction_keeps_null_rows_undecided() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Boolean, true),
        ]));
        // `c` is NULL for ids 0..10, true for 10..15 and false otherwise.
        let c: BooleanArray = (0..100).map(|id| (id >= 10).then_some(id < 15)).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..100)), Arc::new(c)],
        )?;

        let (result, rows) = evaluate_recorded_conjunction(
            &[
                logical2physical(&logical_col("c"), &schema),
                logical2physical(&logical_col("id").gt_eq(expr_lit(5)), &schema),
            ],
            &batch,
        )?;
        // Keep all 10 NULL rows and the 5 true rows.
        assert_eq!(rows, vec![100, 15]);
        // A later false resolves the first 5 NULL rows.
        let expected: BooleanArray = (0..100)
            .map(|id| match id {
                0..5 => Some(false),
                5..10 => None,
                10..15 => Some(true),
                _ => Some(false),
            })
            .collect();
        assert_eq!(&expected, result.as_boolean());
        Ok(())
    }

    #[test]
    fn test_conjunction_filters_before_fallible_conjunct() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("a", DataType::Int32, false),
        ]));
        // `a` is only non-zero where `id < 10`.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from_iter_values(0..100)),
                Arc::new(Int32Array::from_iter_values(
                    (0..100).map(|id| if id < 10 { id + 1 } else { 0 }),
                )),
            ],
        )?;
        let conjuncts = [
            logical2physical(&logical_col("id").gt_eq(expr_lit(0)), &schema),
            logical2physical(&logical_col("id").lt(expr_lit(10)), &schema),
            // Divides by zero on the other 90 rows.
            logical2physical(
                &(expr_lit(100) / logical_col("a")).gt(expr_lit(1)),
                &schema,
            ),
        ];

        let expected: BooleanArray = (0..100).map(|id| Some(id < 10)).collect();
        for expr in [
            left_deep_and(&conjuncts),
            right_deep_and(&conjuncts),
            balanced_and(&conjuncts),
        ] {
            let result = expr.evaluate(&batch)?.into_array(batch.num_rows())?;
            assert_eq!(&expected, result.as_boolean(), "{expr}");
        }
        Ok(())
    }

    #[test]
    fn test_is_cheap_and_infallible() {
        use datafusion_expr::{binary_expr, cast, not};

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Boolean, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let is_cheap = |expr: &datafusion_expr::Expr| {
            is_cheap_and_infallible(&logical2physical(expr, &schema), &schema)
        };
        let (a, b, c, s) = (
            logical_col("a"),
            logical_col("b"),
            logical_col("c"),
            logical_col("s"),
        );

        assert!(is_cheap(&a.clone().lt(expr_lit(5))));
        assert!(is_cheap(&a.clone().eq(b.clone()).and(not(c.clone()))));
        assert!(is_cheap(
            &c.clone().is_null().or(a.clone().gt_eq(expr_lit(1)))
        ));
        assert!(is_cheap(&binary_expr(
            a.clone(),
            Operator::IsDistinctFrom,
            b.clone(),
        )));
        assert!(is_cheap(&s.clone().not_eq(expr_lit("x"))));
        assert!(is_cheap(
            &a.clone().in_list(vec![expr_lit(1), expr_lit(2)], false)
        ));
        // Widening and wrapping arithmetic cannot fail.
        assert!(is_cheap(
            &cast(a.clone(), DataType::Int64).lt(expr_lit(5i64))
        ));
        assert!(is_cheap(
            &(a.clone() * b.clone() - expr_lit(1)).gt(a.clone())
        ));

        // Narrowing, parsing, division, and checked arithmetic can fail.
        let checked_plus = BinaryExpr::new(
            logical2physical(&a, &schema),
            Operator::Plus,
            logical2physical(&b, &schema),
        )
        .with_fail_on_overflow(true);
        assert!(!is_cheap_and_infallible(
            &(Arc::new(checked_plus) as _),
            &schema
        ));
        assert!(!is_cheap(
            &cast(a.clone(), DataType::Int8).lt(expr_lit(5i8))
        ));
        assert!(!is_cheap(&cast(s.clone(), DataType::Int32).gt(a.clone())));
        assert!(!is_cheap(&(expr_lit(10) / a.clone()).gt(expr_lit(1))));
        assert!(!is_cheap(&a.in_list(vec![expr_lit(10) / b.clone()], false)));
        assert!(!is_cheap(&s.clone().like(expr_lit("x%"))));
        assert!(!is_cheap(&binary_expr(
            s,
            Operator::RegexMatch,
            expr_lit("x")
        )));
    }

    #[test]
    fn test_rows_to_filter_before() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let cheap = logical2physical(&logical_col("a").lt(expr_lit(5)), &schema);
        let fallible =
            logical2physical(&(expr_lit(10) / logical_col("a")).gt(expr_lit(1)), &schema);
        // 1 true and 1 NULL row out of 10.
        let few_left = ColumnarValue::Array(Arc::new(BooleanArray::from(
            (0..10)
                .map(|i| (i != 1).then_some(i == 0))
                .collect::<Vec<_>>(),
        )));
        let many_left = ColumnarValue::Array(Arc::new(BooleanArray::from(
            (0..10).map(|i| Some(i < 3)).collect::<Vec<_>>(),
        )));
        let all_true = ColumnarValue::Array(Arc::new(BooleanArray::from(vec![true; 10])));

        // Filter before fallible work when few rows remain; keep NULLs.
        let expected = BooleanArray::from((0..10).map(|i| i < 2).collect::<Vec<_>>());
        assert_eq!(
            rows_to_filter_before(&fallible, false, &few_left, &schema, 10),
            Some(expected)
        );
        assert_eq!(
            rows_to_filter_before(&cheap, false, &few_left, &schema, 10),
            None
        );
        assert_eq!(
            rows_to_filter_before(&fallible, false, &many_left, &schema, 10),
            None
        );
        assert_eq!(
            rows_to_filter_before(&fallible, false, &all_true, &schema, 10),
            None
        );
        let scalar = ColumnarValue::Scalar(ScalarValue::Boolean(None));
        assert_eq!(
            rows_to_filter_before(&fallible, false, &scalar, &schema, 10),
            None
        );
    }

    #[test]
    fn test_conjunction_rejects_non_boolean_operand() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(BooleanArray::from(vec![true, false])),
            ],
        )?;
        let (a, b) = (col("a", &schema)?, col("b", &schema)?);

        for expr in [
            BinaryExpr::new(Arc::clone(&a), Operator::And, Arc::clone(&b)),
            BinaryExpr::new(b, Operator::And, a),
        ] {
            let err = expr.evaluate(&batch).unwrap_err();
            assert_contains!(err.to_string(), "Cannot evaluate AND with a Int32 operand");
        }
        Ok(())
    }

    #[test]
    fn test_integer_interval_propagation_covers_runtime_values() {
        // Enumerate small domains and both ends of Int8, including zero divisors,
        // truncation, signed overflow and checked arithmetic. Every successful
        // runtime evaluation must remain possible after interval propagation.
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        let domains = [
            (-3i8, 3i8),
            (0, 1),
            (1, 3),
            (-3, -1),
            (-128, -127),
            (126, 127),
        ];
        for checked in [false, true] {
            for op in [
                Operator::Plus,
                Operator::Minus,
                Operator::Multiply,
                Operator::Divide,
            ] {
                let expr = BinaryExpr::new(lit(0i8), op, lit(0i8))
                    .with_fail_on_overflow(checked);
                for (lo, hi) in domains {
                    for (rlo, rhi) in
                        domains.into_iter().chain([(-1, -1), (0, 0), (2, 2)])
                    {
                        let left = Interval::make(Some(lo), Some(hi)).unwrap();
                        let right = Interval::make(Some(rlo), Some(rhi)).unwrap();
                        let bounds = expr.evaluate_bounds(&[&left, &right]).unwrap();
                        if matches!(op, Operator::Plus | Operator::Minus) {
                            let children = [left.clone(), right.clone()].map(|range| {
                                ExprProperties {
                                    range,
                                    ..ExprProperties::new_unknown()
                                }
                            });
                            assert_eq!(
                                expr.get_properties(&children).unwrap().range,
                                bounds
                            );
                        }
                        for a in lo..=hi {
                            for b in rlo..=rhi {
                                // Use the execution kernel as the oracle rather than
                                // duplicating its checked and wrapping arithmetic.
                                let runtime = BinaryExpr::new(lit(a), op, lit(b))
                                    .with_fail_on_overflow(checked);
                                let result = match runtime.evaluate(&batch) {
                                    Ok(value) => value.into_array(1).unwrap(),
                                    Err(error) => {
                                        assert!(
                                            checked || op == Operator::Divide,
                                            "wrapping {a} {op} {b} failed: {error}"
                                        );
                                        continue;
                                    }
                                };
                                let result = result.as_primitive::<Int8Type>().value(0);
                                let result =
                                    Interval::make(Some(result), Some(result)).unwrap();
                                assert_eq!(
                                    bounds.contains(&result).unwrap(),
                                    Interval::TRUE,
                                    "forward {a} {op} {b}, checked={checked}, bounds={bounds:?}"
                                );
                                let propagated = expr
                                    .propagate_constraints(&result, &[&left, &right])
                                    .unwrap();
                                let propagated = propagated
                                    .expect("successful runtime result must be feasible");
                                if !propagated.is_empty() {
                                    assert_eq!(
                                        propagated[0]
                                            .contains(
                                                Interval::make(Some(a), Some(a)).unwrap()
                                            )
                                            .unwrap(),
                                        Interval::TRUE,
                                        "left input excluded for {a} {op} {b}, checked={checked}: {propagated:?}"
                                    );
                                    assert_eq!(
                                        propagated[1]
                                            .contains(
                                                Interval::make(Some(b), Some(b)).unwrap()
                                            )
                                            .unwrap(),
                                        Interval::TRUE,
                                        "right input excluded for {a} {op} {b}, checked={checked}: {propagated:?}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_integer_interval_error_propagation() {
        // Compare error messages without backtraces, which differ by call path.
        let integer = Interval::make(Some(1i32), Some(2i32)).unwrap();
        let boolean = Interval::TRUE;
        for op in [Operator::Plus, Operator::Minus] {
            let expr = BinaryExpr::new(lit(1i32), op, lit(true));
            let expected = apply_operator(&op, &integer, &boolean)
                .unwrap_err()
                .strip_backtrace();
            assert_eq!(
                expr.evaluate_bounds(&[&integer, &boolean])
                    .unwrap_err()
                    .strip_backtrace(),
                expected
            );
            let children =
                [integer.clone(), boolean.clone()].map(|range| ExprProperties {
                    range,
                    ..ExprProperties::new_unknown()
                });
            assert_eq!(
                expr.get_properties(&children)
                    .unwrap_err()
                    .strip_backtrace(),
                expected
            );
        }

        // A nonnumeric parent cannot describe an integer product. Preserve
        // the error from constructing zero for its unsupported type.
        let parent = Interval::make_unbounded(&DataType::Utf8).unwrap();
        let expr = BinaryExpr::new(lit(1i32), Operator::Multiply, lit(2i32));
        assert_eq!(
            expr.propagate_constraints(&parent, &[&integer, &integer])
                .unwrap_err()
                .strip_backtrace(),
            ScalarValue::new_zero(&DataType::Utf8)
                .unwrap_err()
                .strip_backtrace()
        );
    }

    #[test]
    fn test_unsigned_subtraction_interval_underflow() {
        let expr = BinaryExpr::new(lit(0u8), Operator::Minus, lit(1u8));
        let left = Interval::make(Some(0u8), Some(2u8)).unwrap();
        let right = Interval::make(Some(1u8), Some(1u8)).unwrap();
        let wrapped = Interval::make(Some(255u8), Some(255u8)).unwrap();
        assert_eq!(
            expr.evaluate_bounds(&[&left, &right])
                .unwrap()
                .contains(&wrapped)
                .unwrap(),
            Interval::TRUE
        );
        assert_eq!(
            expr.propagate_constraints(&wrapped, &[&left, &right])
                .unwrap(),
            Some(vec![])
        );
    }

    #[test]
    fn test_nested_wrapping_arithmetic_properties() {
        let difference = Arc::new(BinaryExpr::new(lit(0u8), Operator::Minus, lit(1u8)));
        let singleton = |value: u8| ExprProperties {
            sort_properties: SortProperties::Singleton,
            range: Interval::make(Some(value), Some(value)).unwrap(),
            ..ExprProperties::new_unknown()
        };
        let difference_props = difference
            .get_properties(&[singleton(0), singleton(1)])
            .unwrap();
        assert_eq!(difference_props.sort_properties, SortProperties::Singleton);
        assert!(
            difference_props
                .range
                .contains_value(ScalarValue::UInt8(Some(255)))
                .unwrap()
        );

        // The inner constant wraps to 255. An incorrect range of [0, 0]
        // would let the outer addition claim to preserve ascending order.
        let expr =
            BinaryExpr::new(Arc::new(Column::new("a", 0)), Operator::Plus, difference);
        let properties = expr
            .get_properties(&[
                ExprProperties {
                    sort_properties: SortProperties::Ordered(SortOptions::default()),
                    range: Interval::make(Some(0u8), Some(1u8)).unwrap(),
                    ..ExprProperties::new_unknown()
                },
                difference_props,
            ])
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::UInt8, false)])),
            vec![Arc::new(UInt8Array::from(vec![0, 1]))],
        )
        .unwrap();
        let actual = expr.evaluate(&batch).unwrap().into_array(2).unwrap();
        assert_eq!(actual.as_ref(), &UInt8Array::from(vec![255, 0]));
        assert_eq!(properties.sort_properties, SortProperties::Unordered);
        for value in [0u8, 255] {
            assert!(
                properties
                    .range
                    .contains_value(ScalarValue::UInt8(Some(value)))
                    .unwrap()
            );
        }
    }

    #[test]
    fn test_integer_comparison_still_propagates() {
        // Integer comparisons must bypass the arithmetic overflow guard and
        // still narrow their inputs: a = 5 restricts a in [0, 10] to [5, 5].
        let expr = BinaryExpr::new(lit(0i32), Operator::Eq, lit(5i32));
        let left = Interval::make(Some(0i32), Some(10i32)).unwrap();
        let right = Interval::make(Some(5i32), Some(5i32)).unwrap();
        assert_eq!(
            expr.propagate_constraints(&Interval::TRUE, &[&left, &right])
                .unwrap(),
            Some(vec![right.clone(), right])
        );
    }

    #[test]
    fn test_safe_integer_multiplication_still_propagates() {
        let expr = BinaryExpr::new(lit(0i32), Operator::Multiply, lit(2i32));
        let left = Interval::make(Some(0i32), Some(10i32)).unwrap();
        let right = Interval::make(Some(2i32), Some(2i32)).unwrap();
        let parent = Interval::make(Some(4i32), Some(4i32)).unwrap();
        assert_eq!(
            expr.propagate_constraints(&parent, &[&left, &right])
                .unwrap(),
            Some(vec![Interval::make(Some(2i32), Some(2i32)).unwrap(), right])
        );
    }

    #[test]
    fn test_evaluate_bounds_int32() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);

        let a = Arc::new(Column::new("a", 0)) as _;
        let b = Arc::new(Column::new("b", 1)) as _;

        // Test addition bounds
        let add_expr =
            binary_expr(Arc::clone(&a), Operator::Plus, Arc::clone(&b), &schema).unwrap();
        let add_bounds = add_expr
            .evaluate_bounds(&[
                &Interval::make(Some(1), Some(10)).unwrap(),
                &Interval::make(Some(5), Some(15)).unwrap(),
            ])
            .unwrap();
        assert_eq!(add_bounds, Interval::make(Some(6), Some(25)).unwrap());

        // Test subtraction bounds
        let sub_expr =
            binary_expr(Arc::clone(&a), Operator::Minus, Arc::clone(&b), &schema)
                .unwrap();
        let sub_bounds = sub_expr
            .evaluate_bounds(&[
                &Interval::make(Some(1), Some(10)).unwrap(),
                &Interval::make(Some(5), Some(15)).unwrap(),
            ])
            .unwrap();
        assert_eq!(sub_bounds, Interval::make(Some(-14), Some(5)).unwrap());

        // Test multiplication bounds
        let mul_expr =
            binary_expr(Arc::clone(&a), Operator::Multiply, Arc::clone(&b), &schema)
                .unwrap();
        let mul_bounds = mul_expr
            .evaluate_bounds(&[
                &Interval::make(Some(1), Some(10)).unwrap(),
                &Interval::make(Some(5), Some(15)).unwrap(),
            ])
            .unwrap();
        assert_eq!(mul_bounds, Interval::make(Some(5), Some(150)).unwrap());

        // Test division bounds
        let div_expr =
            binary_expr(Arc::clone(&a), Operator::Divide, Arc::clone(&b), &schema)
                .unwrap();
        let div_bounds = div_expr
            .evaluate_bounds(&[
                &Interval::make(Some(10), Some(20)).unwrap(),
                &Interval::make(Some(2), Some(5)).unwrap(),
            ])
            .unwrap();
        assert_eq!(div_bounds, Interval::make(Some(2), Some(10)).unwrap());
    }

    #[test]
    fn test_evaluate_bounds_bool() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Boolean, false),
            Field::new("b", DataType::Boolean, false),
        ]);

        let a = Arc::new(Column::new("a", 0)) as _;
        let b = Arc::new(Column::new("b", 1)) as _;

        // Test OR bounds
        let or_expr =
            binary_expr(Arc::clone(&a), Operator::Or, Arc::clone(&b), &schema).unwrap();
        let or_bounds = or_expr
            .evaluate_bounds(&[
                &Interval::make(Some(true), Some(true)).unwrap(),
                &Interval::make(Some(false), Some(false)).unwrap(),
            ])
            .unwrap();
        assert_eq!(or_bounds, Interval::make(Some(true), Some(true)).unwrap());

        // Test AND bounds
        let and_expr =
            binary_expr(Arc::clone(&a), Operator::And, Arc::clone(&b), &schema).unwrap();
        let and_bounds = and_expr
            .evaluate_bounds(&[
                &Interval::make(Some(true), Some(true)).unwrap(),
                &Interval::make(Some(false), Some(false)).unwrap(),
            ])
            .unwrap();
        assert_eq!(
            and_bounds,
            Interval::make(Some(false), Some(false)).unwrap()
        );
    }

    #[test]
    fn test_evaluate_nested_type() {
        let batch_schema = Arc::new(Schema::new(vec![
            Field::new(
                "a",
                DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
                true,
            ),
            Field::new(
                "b",
                DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
                true,
            ),
        ]));

        let mut list_builder_a = ListBuilder::new(Int32Builder::new());

        list_builder_a.append_value([Some(1)]);
        list_builder_a.append_value([Some(2)]);
        list_builder_a.append_value([]);
        list_builder_a.append_value([None]);

        let list_array_a: ArrayRef = Arc::new(list_builder_a.finish());

        let mut list_builder_b = ListBuilder::new(Int32Builder::new());

        list_builder_b.append_value([Some(1)]);
        list_builder_b.append_value([Some(2)]);
        list_builder_b.append_value([]);
        list_builder_b.append_value([None]);

        let list_array_b: ArrayRef = Arc::new(list_builder_b.finish());

        let batch =
            RecordBatch::try_new(batch_schema, vec![list_array_a, list_array_b]).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "a",
                DataType::List(Arc::new(Field::new("foo", DataType::Int32, true))),
                true,
            ),
            Field::new(
                "b",
                DataType::List(Arc::new(Field::new("bar", DataType::Int32, true))),
                true,
            ),
        ]));

        let a = Arc::new(Column::new("a", 0)) as _;
        let b = Arc::new(Column::new("b", 1)) as _;

        let eq_expr =
            binary_expr(Arc::clone(&a), Operator::Eq, Arc::clone(&b), &schema).unwrap();

        let eq_result = eq_expr.evaluate(&batch).unwrap();
        let expected =
            BooleanArray::from_iter(vec![Some(true), Some(true), Some(true), Some(true)]);
        assert_eq!(eq_result.into_array(4).unwrap().as_boolean(), &expected);
    }

    /// Tests that the right side of `AND` / `OR` is only evaluated on the rows
    /// that need it, for every selectivity (not only those that hit the
    /// [`PRE_SELECTION_THRESHOLD`] heuristics).
    ///
    /// The right side is a [`Probe`] that knows which rows it is allowed to see.
    mod short_circuit {
        use super::*;
        use datafusion_common::exec_err;
        use std::fmt::{Display, Formatter};
        use std::hash::Hasher;
        use std::ops::Range;
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

        const N: usize = 1000;

        /// Fraction of rows that need the right side. Covers the extremes and
        /// values around the threshold, so changing [`PRE_SELECTION_THRESHOLD`]
        /// won't make the tests irrelevant.
        const SELECTIVITIES: &[f32] = &[
            0.0,
            0.01,
            0.1,
            0.25,
            0.5,
            0.75,
            0.9,
            0.99,
            1.0,
            PRE_SELECTION_THRESHOLD / 2.0,
            PRE_SELECTION_THRESHOLD,
            PRE_SELECTION_THRESHOLD * 2.0,
            1.0 - PRE_SELECTION_THRESHOLD / 2.0,
            1.0 - PRE_SELECTION_THRESHOLD,
            1.0 - PRE_SELECTION_THRESHOLD * 2.0,
        ];

        // -------------------------------------------------------------------
        // 1. volatile RHS: evaluated exactly once on each needed row
        //    (the probe panics if it sees any other row)
        // -------------------------------------------------------------------

        #[test]
        fn and_volatile_rhs_only_evaluated_on_needed_rows() {
            let batch = batch();
            for &s in SELECTIVITIES {
                // `col_1 < s AND probe`: only rows where col_1 < s need the probe
                let probe = Probe::new(Mode::Volatile, 0.0..s);
                let expr = and(col_1_lt(s), Arc::clone(&probe) as _);

                let result = evaluate(&expr, &batch).unwrap();

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL AND NULL is NULL
                        None => None,
                        Some(v) if v >= s => Some(false),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
                assert_eq!(
                    probe.rows.load(Relaxed),
                    needed_rows(&batch, 0.0..s),
                    "selectivity={s}"
                );
            }
        }

        #[test]
        fn nested_and_volatile_rhs_only_evaluated_on_needed_rows() {
            let batch = batch();
            for &s in SELECTIVITIES {
                // `col_1 < s AND (col_1 >= s/2 AND probe)`:
                // only rows where s/2 <= col_1 < s need the probe
                let probe = Probe::new(Mode::Volatile, s / 2.0..s);
                let expr = and(
                    col_1_lt(s),
                    and(col_1_gt_eq(s / 2.0), Arc::clone(&probe) as _),
                );

                let result = evaluate(&expr, &batch).unwrap();

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL AND NULL is NULL
                        None => None,
                        Some(v) if v >= s || v < s / 2.0 => Some(false),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
                assert_eq!(
                    probe.rows.load(Relaxed),
                    needed_rows(&batch, s / 2.0..s),
                    "selectivity={s}"
                );
            }
        }

        #[test]
        fn nested_and_volatile_inner_lhs_only_evaluated_on_needed_rows() {
            let batch = batch();
            for &s in SELECTIVITIES {
                // `col_1 < s AND (probe AND col_1 >= s/2)`:
                // only rows where col_1 < s need the probe
                let probe = Probe::new(Mode::Volatile, 0.0..s);
                let expr = and(
                    col_1_lt(s),
                    and(Arc::clone(&probe) as _, col_1_gt_eq(s / 2.0)),
                );

                let result = evaluate(&expr, &batch).unwrap();

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL AND NULL is NULL
                        None => None,
                        Some(v) if v >= s || v < s / 2.0 => Some(false),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
                assert_eq!(
                    probe.rows.load(Relaxed),
                    needed_rows(&batch, 0.0..s),
                    "selectivity={s}"
                );
            }
        }

        #[test]
        fn and_volatile_rhs_only_evaluated_on_needed_rows_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    // `col_1 < s AND probe`: only rows where col_1 < s or col_1 is NULL need the probe
                    let probe =
                        Probe::with_null_output(Mode::Volatile, 0.0..s, null_output);
                    let expr = and(col_1_lt(s), Arc::clone(&probe) as _);

                    let result = evaluate(&expr, &batch).unwrap();

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL AND NULL is NULL, NULL AND false is false
                            None => null_output,
                            Some(v) if v >= s => Some(false),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                    assert_eq!(
                        probe.rows.load(Relaxed),
                        needed_rows(&batch, 0.0..s),
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        #[test]
        fn nested_and_volatile_rhs_only_evaluated_on_needed_rows_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    // `col_1 < s AND (col_1 >= s/2 AND probe)`:
                    // only rows where s/2 <= col_1 < s or col_1 is NULL need the probe
                    let probe =
                        Probe::with_null_output(Mode::Volatile, s / 2.0..s, null_output);
                    let expr = and(
                        col_1_lt(s),
                        and(col_1_gt_eq(s / 2.0), Arc::clone(&probe) as _),
                    );

                    let result = evaluate(&expr, &batch).unwrap();

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL AND NULL is NULL, NULL AND false is false
                            None => null_output,
                            Some(v) if v >= s || v < s / 2.0 => Some(false),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                    assert_eq!(
                        probe.rows.load(Relaxed),
                        needed_rows(&batch, s / 2.0..s),
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        #[test]
        fn or_volatile_rhs_only_evaluated_on_needed_rows() {
            let batch = batch();
            for &s in SELECTIVITIES {
                // `col_1 >= s OR probe`: only rows where col_1 < s need the probe
                let probe = Probe::new(Mode::Volatile, 0.0..s);
                let expr = or(col_1_gt_eq(s), Arc::clone(&probe) as _);

                let result = evaluate(&expr, &batch).unwrap();

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL OR NULL is NULL
                        None => None,
                        Some(v) if v >= s => Some(true),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
                assert_eq!(
                    probe.rows.load(Relaxed),
                    needed_rows(&batch, 0.0..s),
                    "selectivity={s}"
                );
            }
        }

        #[test]
        fn nested_or_volatile_rhs_only_evaluated_on_needed_rows() {
            let batch = batch();
            for &s in SELECTIVITIES {
                // `col_1 >= s OR (col_1 < s/2 OR probe)`:
                // only rows where s/2 <= col_1 < s need the probe
                let probe = Probe::new(Mode::Volatile, s / 2.0..s);
                let expr = or(
                    col_1_gt_eq(s),
                    or(col_1_lt(s / 2.0), Arc::clone(&probe) as _),
                );

                let result = evaluate(&expr, &batch).unwrap();

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL OR NULL is NULL
                        None => None,
                        Some(v) if v >= s || v < s / 2.0 => Some(true),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
                assert_eq!(
                    probe.rows.load(Relaxed),
                    needed_rows(&batch, s / 2.0..s),
                    "selectivity={s}"
                );
            }
        }

        #[test]
        fn or_over_and_volatile_inner_lhs_only_evaluated_on_needed_rows() {
            let batch = batch();
            for &s in SELECTIVITIES {
                // `col_1 >= s OR (probe AND col_1 < s/2)`:
                // only rows where col_1 < s need the probe
                let probe = Probe::new(Mode::Volatile, 0.0..s);
                let expr = or(
                    col_1_gt_eq(s),
                    and(Arc::clone(&probe) as _, col_1_lt(s / 2.0)),
                );

                let result = evaluate(&expr, &batch).unwrap();

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL AND NULL is NULL
                        None => None,
                        Some(v) if v >= s => Some(true),
                        Some(v) if v >= s / 2.0 => Some(false),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
                assert_eq!(
                    probe.rows.load(Relaxed),
                    needed_rows(&batch, 0.0..s),
                    "selectivity={s}"
                );
            }
        }

        #[test]
        fn or_volatile_rhs_only_evaluated_on_needed_rows_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    // `col_1 >= s OR probe`: rows where col_1 < s or col_1 is NULL
                    // need the probe (`NULL OR true` is true)
                    let probe =
                        Probe::with_null_output(Mode::Volatile, 0.0..s, null_output);
                    let expr = or(col_1_gt_eq(s), Arc::clone(&probe) as _);

                    let result = evaluate(&expr, &batch).unwrap();

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL OR NULL and NULL OR false are both NULL
                            None => None,
                            Some(v) if v >= s => Some(true),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                    assert_eq!(
                        probe.rows.load(Relaxed),
                        needed_rows(&batch, 0.0..s),
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        #[test]
        fn nested_or_volatile_rhs_only_evaluated_on_needed_rows_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    // `col_1 >= s OR (col_1 < s/2 OR probe)`: rows where
                    // s/2 <= col_1 < s or col_1 is NULL need the probe
                    let probe =
                        Probe::with_null_output(Mode::Volatile, s / 2.0..s, null_output);
                    let expr = or(
                        col_1_gt_eq(s),
                        or(col_1_lt(s / 2.0), Arc::clone(&probe) as _),
                    );

                    let result = evaluate(&expr, &batch).unwrap();

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL OR NULL and NULL OR false are both NULL
                            None => None,
                            Some(v) if v >= s || v < s / 2.0 => Some(true),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                    assert_eq!(
                        probe.rows.load(Relaxed),
                        needed_rows(&batch, s / 2.0..s),
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        // -------------------------------------------------------------------
        // 2. deterministic RHS that returns an error on unneeded rows:
        //    the result is still correct
        //    for example having `x == 0` OR `1 / x > 0.1`
        // -------------------------------------------------------------------

        #[test]
        fn and_failing_rhs_returns_correct_result() {
            let batch = batch();
            for &s in SELECTIVITIES {
                let probe = Probe::new(Mode::FailOnUnneeded, 0.0..s);
                let expr = and(col_1_lt(s), probe);

                let result = evaluate(&expr, &batch)
                    .unwrap_or_else(|e| panic!("selectivity={s}: {e}"));

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL AND NULL is NULL
                        None => None,
                        Some(v) if v >= s => Some(false),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
            }
        }

        #[test]
        fn nested_and_failing_rhs_returns_correct_result() {
            let batch = batch();
            for &s in SELECTIVITIES {
                let probe = Probe::new(Mode::FailOnUnneeded, s / 2.0..s);
                let expr = and(col_1_lt(s), and(col_1_gt_eq(s / 2.0), probe));

                let result = evaluate(&expr, &batch)
                    .unwrap_or_else(|e| panic!("selectivity={s}: {e}"));

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL AND NULL is NULL
                        None => None,
                        Some(v) if v >= s || v < s / 2.0 => Some(false),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
            }
        }

        #[test]
        fn and_failing_rhs_returns_correct_result_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    let probe = Probe::with_null_output(
                        Mode::FailOnUnneeded,
                        0.0..s,
                        null_output,
                    );
                    let expr = and(col_1_lt(s), probe);

                    let result = evaluate(&expr, &batch).unwrap_or_else(|e| {
                        panic!("selectivity={s} null_output={null_output:?}: {e}")
                    });

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL AND NULL is NULL, NULL AND false is false
                            None => null_output,
                            Some(v) if v >= s => Some(false),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        #[test]
        fn nested_and_failing_rhs_returns_correct_result_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    let probe = Probe::with_null_output(
                        Mode::FailOnUnneeded,
                        s / 2.0..s,
                        null_output,
                    );
                    let expr = and(col_1_lt(s), and(col_1_gt_eq(s / 2.0), probe));

                    let result = evaluate(&expr, &batch).unwrap_or_else(|e| {
                        panic!("selectivity={s} null_output={null_output:?}: {e}")
                    });

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL AND NULL is NULL, NULL AND false is false
                            None => null_output,
                            Some(v) if v >= s || v < s / 2.0 => Some(false),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        #[test]
        fn or_failing_rhs_returns_correct_result() {
            let batch = batch();
            for &s in SELECTIVITIES {
                let probe = Probe::new(Mode::FailOnUnneeded, 0.0..s);
                let expr = or(col_1_gt_eq(s), probe);

                let result = evaluate(&expr, &batch)
                    .unwrap_or_else(|e| panic!("selectivity={s}: {e}"));

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL OR NULL is NULL
                        None => None,
                        Some(v) if v >= s => Some(true),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
            }
        }

        #[test]
        fn nested_or_failing_rhs_returns_correct_result() {
            let batch = batch();
            for &s in SELECTIVITIES {
                let probe = Probe::new(Mode::FailOnUnneeded, s / 2.0..s);
                let expr = or(col_1_gt_eq(s), or(col_1_lt(s / 2.0), probe));

                let result = evaluate(&expr, &batch)
                    .unwrap_or_else(|e| panic!("selectivity={s}: {e}"));

                let expected: BooleanArray = col_1(&batch)
                    .iter()
                    .map(|v| match v {
                        // the probe returns NULL for NULL, and NULL OR NULL is NULL
                        None => None,
                        Some(v) if v >= s || v < s / 2.0 => Some(true),
                        Some(v) => probe_value(v),
                    })
                    .collect();
                assert_eq!(result, expected, "selectivity={s}");
            }
        }

        #[test]
        fn or_failing_rhs_returns_correct_result_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    let probe = Probe::with_null_output(
                        Mode::FailOnUnneeded,
                        0.0..s,
                        null_output,
                    );
                    let expr = or(col_1_gt_eq(s), probe);

                    let result = evaluate(&expr, &batch).unwrap_or_else(|e| {
                        panic!("selectivity={s} null_output={null_output:?}: {e}")
                    });

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL OR NULL and NULL OR false are both NULL
                            None => None,
                            Some(v) if v >= s => Some(true),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        #[test]
        fn nested_or_failing_rhs_returns_correct_result_with_null_lhs() {
            // NULL rows count as needed: a NULL LHS does not decide the row
            let batch = batch_with_nulls();
            for &s in SELECTIVITIES {
                for null_output in [None, Some(false)] {
                    let probe = Probe::with_null_output(
                        Mode::FailOnUnneeded,
                        s / 2.0..s,
                        null_output,
                    );
                    let expr = or(col_1_gt_eq(s), or(col_1_lt(s / 2.0), probe));

                    let result = evaluate(&expr, &batch).unwrap_or_else(|e| {
                        panic!("selectivity={s} null_output={null_output:?}: {e}")
                    });

                    let expected: BooleanArray = col_1(&batch)
                        .iter()
                        .map(|v| match v {
                            // NULL OR NULL and NULL OR false are both NULL
                            None => None,
                            Some(v) if v >= s || v < s / 2.0 => Some(true),
                            Some(v) => probe_value(v),
                        })
                        .collect();
                    assert_eq!(
                        result, expected,
                        "selectivity={s} null_output={null_output:?}"
                    );
                }
            }
        }

        // -------------------------------------------------------------------
        // 3. deterministic RHS that does not fail: evaluated at most once
        //    test for the optimization - avoid evaluating more than once expression that are not needed
        // -------------------------------------------------------------------

        #[test]
        fn or_infallible_rhs_evaluated_at_most_once() {
            let batch = batch();
            for &s in SELECTIVITIES {
                let probe = Probe::new(Mode::Infallible, 0.0..s);
                let expr = or(col_1_gt_eq(s), Arc::clone(&probe) as _);

                evaluate(&expr, &batch).unwrap();

                assert!(probe.calls.load(Relaxed) <= 1, "selectivity={s}");
            }
        }

        #[test]
        fn nested_or_infallible_rhs_evaluated_at_most_once() {
            let batch = batch();
            for &s in SELECTIVITIES {
                let probe = Probe::new(Mode::Infallible, s / 2.0..s);
                let expr = or(
                    col_1_gt_eq(s),
                    or(col_1_lt(s / 2.0), Arc::clone(&probe) as _),
                );

                evaluate(&expr, &batch).unwrap();

                assert!(probe.calls.load(Relaxed) <= 1, "selectivity={s}");
            }
        }

        // -------------------------------------------------------------------
        // 4. the LHS decides every row: the RHS is never called
        // -------------------------------------------------------------------

        #[test]
        fn and_rhs_not_evaluated_when_lhs_all_false() {
            let batch = batch();
            let probe = Probe::new(Mode::Infallible, 0.0..0.0);
            // col_1 < 0 is false for every row
            let expr = and(col_1_lt(0.0), Arc::clone(&probe) as _);

            evaluate(&expr, &batch).unwrap();

            assert_eq!(probe.calls.load(Relaxed), 0);
        }

        #[test]
        fn nested_and_rhs_not_evaluated_when_lhs_all_false() {
            let batch = batch();
            let probe = Probe::new(Mode::Infallible, 0.0..0.0);
            // col_1 >= 0 is true for every row, so the inner `AND` runs, and
            // col_1 < 0 is false for every row
            let expr = and(
                col_1_gt_eq(0.0),
                and(col_1_lt(0.0), Arc::clone(&probe) as _),
            );

            evaluate(&expr, &batch).unwrap();

            assert_eq!(probe.calls.load(Relaxed), 0);
        }

        #[test]
        fn or_rhs_not_evaluated_when_lhs_all_true() {
            let batch = batch();
            let probe = Probe::new(Mode::Infallible, 0.0..0.0);
            // col_1 >= 0 is true for every row
            let expr = or(col_1_gt_eq(0.0), Arc::clone(&probe) as _);

            evaluate(&expr, &batch).unwrap();

            assert_eq!(probe.calls.load(Relaxed), 0);
        }

        #[test]
        fn nested_or_rhs_not_evaluated_when_lhs_all_true() {
            let batch = batch();
            let probe = Probe::new(Mode::Infallible, 0.0..0.0);
            // col_1 >= 0 is true for every row
            let expr = or(col_1_gt_eq(0.0), or(col_1_lt(0.0), Arc::clone(&probe) as _));

            evaluate(&expr, &batch).unwrap();

            assert_eq!(probe.calls.load(Relaxed), 0);
        }

        // -------------------------------------------------------------------
        // Helpers
        // -------------------------------------------------------------------

        fn schema() -> Schema {
            Schema::new(vec![Field::new("col_1", DataType::Float32, true)])
        }

        /// `col_1`: `0/N .. (N-1)/N`, interleaved so the needed rows are not
        /// contiguous.
        fn batch() -> RecordBatch {
            make_batch((0..N).map(|i| Some(col_1_value(i))))
        }

        /// Same as [`batch`], but every 7th row of `col_1` is NULL.
        fn batch_with_nulls() -> RecordBatch {
            make_batch((0..N).map(|i| (i % 7 != 0).then(|| col_1_value(i))))
        }

        fn col_1_value(i: usize) -> f32 {
            ((i * 7919) % N) as f32 / N as f32
        }

        fn make_batch(values: impl Iterator<Item = Option<f32>>) -> RecordBatch {
            RecordBatch::try_new(
                Arc::new(schema()),
                vec![Arc::new(Float32Array::from_iter(values))],
            )
            .unwrap()
        }

        fn evaluate(
            expr: &Arc<dyn PhysicalExpr>,
            batch: &RecordBatch,
        ) -> Result<BooleanArray> {
            let result = expr.evaluate(batch)?.into_array(batch.num_rows())?;
            Ok(result.as_boolean().clone())
        }

        /// Rows a probe with `needed` must see: NULL or within `needed`
        fn needed_rows(batch: &RecordBatch, needed: Range<f32>) -> usize {
            col_1(batch)
                .iter()
                .filter(|v| v.is_none_or(|v| needed.contains(&v)))
                .count()
        }

        fn col_1(batch: &RecordBatch) -> &Float32Array {
            batch.column(0).as_primitive::<Float32Type>()
        }

        // Physical expressions under test

        fn and(
            l: Arc<dyn PhysicalExpr>,
            r: Arc<dyn PhysicalExpr>,
        ) -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(l, Operator::And, r))
        }

        fn or(
            l: Arc<dyn PhysicalExpr>,
            r: Arc<dyn PhysicalExpr>,
        ) -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(l, Operator::Or, r))
        }

        fn col_1_lt(v: f32) -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                col("col_1", &schema()).unwrap(),
                Operator::Lt,
                lit(v),
            ))
        }

        fn col_1_gt_eq(v: f32) -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                col("col_1", &schema()).unwrap(),
                Operator::GtEq,
                lit(v),
            ))
        }

        /// Deterministic probe output for a non-NULL value
        fn probe_value(v: f32) -> Option<bool> {
            match (v * N as f32).round() as usize % 3 {
                0 => Some(true),
                1 => None,
                _ => Some(false),
            }
        }

        // -------------------------------------------------------------------
        // Probe
        // -------------------------------------------------------------------

        /// What the probe does when evaluated on a row it does not need
        #[derive(Debug, Clone, Copy)]
        enum Mode {
            /// Panic: a volatile expression must never see unneeded rows
            Volatile,
            /// Return `Err`: the caller must retry on the needed rows only
            FailOnUnneeded,
            /// Compute normally
            Infallible,
        }

        /// Test RHS that reads `col_1` and counts what it was evaluated on.
        /// A row is unneeded if `col_1` is not NULL and outside `needed`.
        #[derive(Debug)]
        struct Probe {
            input: Arc<dyn PhysicalExpr>,
            mode: Mode,
            needed: Range<f32>,
            /// output for a NULL input
            null_output: Option<bool>,
            /// number of successful `evaluate` calls
            calls: AtomicUsize,
            /// total rows across successful `evaluate` calls
            rows: AtomicUsize,
        }

        impl Probe {
            fn new(mode: Mode, needed: Range<f32>) -> Arc<Self> {
                Self::with_null_output(mode, needed, None)
            }

            fn with_null_output(
                mode: Mode,
                needed: Range<f32>,
                null_output: Option<bool>,
            ) -> Arc<Self> {
                Arc::new(Self {
                    input: col("col_1", &schema()).unwrap(),
                    mode,
                    needed,
                    null_output,
                    calls: AtomicUsize::new(0),
                    rows: AtomicUsize::new(0),
                })
            }
        }

        impl PhysicalExpr for Probe {
            fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
                Ok(DataType::Boolean)
            }

            fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
                Ok(true)
            }

            fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
                let input = self.input.evaluate(batch)?.into_array(batch.num_rows())?;
                let input = input.as_primitive::<Float32Type>();
                let unneeded = input
                    .iter()
                    .flatten()
                    .filter(|v| !self.needed.contains(v))
                    .count();
                if unneeded > 0 {
                    match self.mode {
                        Mode::Volatile => {
                            panic!("volatile probe evaluated on {unneeded} unneeded rows")
                        }
                        Mode::FailOnUnneeded => {
                            return exec_err!(
                                "probe evaluated on {unneeded} unneeded rows"
                            );
                        }
                        Mode::Infallible => {}
                    }
                }
                self.calls.fetch_add(1, Relaxed);
                self.rows.fetch_add(batch.num_rows(), Relaxed);
                let output: BooleanArray = input
                    .iter()
                    .map(|v| v.map_or(self.null_output, probe_value))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(output)))
            }

            fn is_volatile_node(&self) -> bool {
                matches!(self.mode, Mode::Volatile)
            }

            fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
                vec![&self.input]
            }

            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn PhysicalExpr>>,
            ) -> Result<Arc<dyn PhysicalExpr>> {
                Ok(self)
            }

            fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                write!(f, "{self}")
            }
        }

        impl Display for Probe {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                write!(f, "probe({})", self.input)
            }
        }

        impl PartialEq for Probe {
            fn eq(&self, other: &Self) -> bool {
                std::ptr::eq(self, other)
            }
        }

        impl Eq for Probe {}

        impl Hash for Probe {
            fn hash<H: Hasher>(&self, state: &mut H) {
                std::ptr::hash(self, state)
            }
        }
    }
}
