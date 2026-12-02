// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cell::Cell;
use std::collections::HashMap;
use std::num::NonZeroI64;
use std::ops::{Add, Sub};
use std::str::FromStr;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use crate::datetime::common::parse_tz;
use arrow::array::temporal_conversions::{
    MICROSECONDS, MILLISECONDS, NANOSECONDS, as_datetime_with_timezone,
    timestamp_ns_to_datetime,
};
use arrow::array::timezone::Tz;
use arrow::array::types::{
    ArrowTimestampType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow::array::{Array, ArrayRef, PrimitiveArray};
use arrow::compute::DatePart;
use arrow::datatypes::DataType::{self, Date32, Date64, Time32, Time64, Timestamp};
use arrow::datatypes::TimeUnit::{self, Microsecond, Millisecond, Nanosecond, Second};
use arrow::datatypes::{Field, FieldRef};
use datafusion_common::cast::as_primitive_array;
use datafusion_common::types::{NativeType, logical_date, logical_string};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    Cast, ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, TypeSignature, Volatility, interval_arithmetic::Interval,
};
use datafusion_expr_common::signature::{Coercion, TypeSignatureClass};
use datafusion_macros::user_doc;

use chrono::{
    DateTime, Datelike, Duration, LocalResult, Months, NaiveDate, NaiveDateTime, Offset,
    TimeDelta, TimeZone, Timelike, Weekday,
};

fn parse_granularity(value: &str) -> Result<DatePart> {
    // DatePart also contains extraction-only fields such as day-of-week, which
    // are not valid truncation granularities.
    match DatePart::from_str(value) {
        Ok(granularity)
            if matches!(
                granularity,
                DatePart::Microsecond
                    | DatePart::Millisecond
                    | DatePart::Second
                    | DatePart::Minute
                    | DatePart::Hour
                    | DatePart::Day
                    | DatePart::Week
                    | DatePart::Month
                    | DatePart::Quarter
                    | DatePart::Year
            ) =>
        {
            Ok(granularity)
        }
        _ => {
            exec_err!(
                "Unsupported date_trunc granularity: '{value}'. Supported granularities are: microsecond, millisecond, second, minute, hour, day, week, month, quarter, year"
            )
        }
    }
}

trait DateTruncGranularityExt {
    fn is_fine_granularity(&self) -> bool;
    fn is_fine_granularity_utc(&self) -> bool;
    fn valid_for_time(&self) -> bool;
    fn has_variable_width_in_tz(&self) -> bool;
}

impl DateTruncGranularityExt for DatePart {
    /// Returns true if this granularity can be handled with simple arithmetic
    /// (fine granularity: second, minute, millisecond, microsecond)
    fn is_fine_granularity(&self) -> bool {
        matches!(
            self,
            DatePart::Second
                | DatePart::Minute
                | DatePart::Millisecond
                | DatePart::Microsecond
        )
    }

    /// Returns true if this granularity can be handled with simple arithmetic in UTC
    /// (hour and day in addition to fine granularities)
    fn is_fine_granularity_utc(&self) -> bool {
        self.is_fine_granularity() || matches!(self, DatePart::Hour | DatePart::Day)
    }

    /// Returns true if this granularity is valid for Time types
    /// Time types don't have date components, so day/week/month/quarter/year are not valid
    fn valid_for_time(&self) -> bool {
        matches!(
            self,
            DatePart::Hour
                | DatePart::Minute
                | DatePart::Second
                | DatePart::Millisecond
                | DatePart::Microsecond
        )
    }

    /// Returns true if `preimage` can not compute the bucket boundaries for
    /// this granularity in a non-UTC timezone.
    ///
    /// * `Day` and `Week`: the bucket is normally a fixed number of hours, but
    ///   can be 23 or 25 hours long on a DST transition day.
    /// * `Month`, `Quarter` and `Year`: the bucket boundary is local midnight on
    ///   for the first instance, but [`next_calendar_boundary_utc`] computes the
    ///   boundary in UTC, which varies across timezones.
    fn has_variable_width_in_tz(&self) -> bool {
        matches!(
            self,
            Self::Day | Self::Week | Self::Month | Self::Quarter | Self::Year
        )
    }
}

#[user_doc(
    doc_section(label = "Time and Date Functions"),
    description = "Truncates a timestamp or time value to a specified precision.",
    syntax_example = "date_trunc(precision, expression)",
    argument(
        name = "precision",
        description = r#"Time precision to truncate to. The following precisions are supported:

    For Timestamp types:
    - year / YEAR
    - quarter / QUARTER
    - month / MONTH
    - week / WEEK
    - day / DAY
    - hour / HOUR
    - minute / MINUTE
    - second / SECOND
    - millisecond / MILLISECOND
    - microsecond / MICROSECOND

    For Time types (hour, minute, second, millisecond, microsecond only):
    - hour / HOUR
    - minute / MINUTE
    - second / SECOND
    - millisecond / MILLISECOND
    - microsecond / MICROSECOND
"#
    ),
    argument(
        name = "expression",
        description = "Timestamp or time expression to operate on. Can be a constant, column, or function."
    ),
    sql_example = r#"```sql
> SELECT date_trunc('month', '2024-05-15T10:30:00');
+-------------------------------------------------------+
| date_trunc(Utf8("month"),Utf8("2024-05-15T10:30:00")) |
+-------------------------------------------------------+
| 2024-05-01T00:00:00                                   |
+-------------------------------------------------------+
> SELECT date_trunc('hour', '2024-05-15T10:30:00');
+------------------------------------------------------+
| date_trunc(Utf8("hour"),Utf8("2024-05-15T10:30:00")) |
+------------------------------------------------------+
| 2024-05-15T10:00:00                                  |
+------------------------------------------------------+
```"#
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateTruncFunc {
    signature: Signature,
    aliases: Vec<String>,
}

impl Default for DateTruncFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DateTruncFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_implicit(
                            TypeSignatureClass::Timestamp,
                            // Allow implicit cast from string and date to timestamp for backward compatibility
                            vec![
                                TypeSignatureClass::Native(logical_string()),
                                TypeSignatureClass::Native(logical_date()),
                            ],
                            NativeType::Timestamp(Nanosecond, None),
                        ),
                    ]),
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Time),
                    ]),
                ],
                Volatility::Immutable,
            ),
            aliases: vec![String::from("datetrunc")],
        }
    }
}

impl ScalarUDFImpl for DateTruncFunc {
    fn name(&self) -> &str {
        "date_trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("return_field_from_args should be called instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = &args.arg_fields[1];
        let return_type = if field.data_type().is_null() {
            Timestamp(Nanosecond, None)
        } else {
            field.data_type().clone()
        };
        Ok(Arc::new(Field::new(
            self.name(),
            return_type,
            field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = args.args;
        let (granularity, array) = (&args[0], &args[1]);

        let granularity_str = if let ColumnarValue::Scalar(ScalarValue::Utf8(Some(v))) =
            granularity
        {
            v.to_lowercase()
        } else if let ColumnarValue::Scalar(ScalarValue::Utf8View(Some(v))) = granularity
        {
            v.to_lowercase()
        } else if let ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(v))) = granularity
        {
            v.to_lowercase()
        } else {
            return exec_err!("Granularity of `date_trunc` must be non-null scalar Utf8");
        };

        let granularity = parse_granularity(&granularity_str)?;

        // Check upfront if granularity is valid for Time types
        let is_time_type = matches!(array.data_type(), Time64(_) | Time32(_));
        if is_time_type && !granularity.valid_for_time() {
            return exec_err!(
                "date_trunc does not support '{}' granularity for Time types. Valid values are: hour, minute, second, millisecond, microsecond",
                granularity_str
            );
        }

        fn process_array<T: ArrowTimestampType>(
            array: &dyn Array,
            granularity: DatePart,
            tz_opt: Option<&Arc<str>>,
        ) -> Result<ColumnarValue> {
            let parsed_tz = parse_tz(tz_opt)?;
            let array = as_primitive_array::<T>(array)?;

            if truncates_in_input_unit(granularity, parsed_tz.as_ref()) {
                let result = general_date_trunc_array_fine_granularity(
                    T::UNIT,
                    array,
                    granularity,
                    tz_opt.cloned(),
                )?;
                return Ok(ColumnarValue::Array(result));
            }

            if let (Some(tz_name), Some(tz)) = (tz_opt, parsed_tz)
                && let Some(spans) = cached_utc_offset_spans(tz_name, tz)
            {
                let array = date_trunc_coarse_with_spans(array, granularity, tz, &spans)?
                    .with_timezone_opt(tz_opt.cloned());
                return Ok(ColumnarValue::Array(Arc::new(array)));
            }

            let array: PrimitiveArray<T> = array
                .try_unary(|x| general_date_trunc(T::UNIT, x, parsed_tz, granularity))?
                .with_timezone_opt(tz_opt.cloned());
            Ok(ColumnarValue::Array(Arc::new(array)))
        }

        fn process_scalar<T: ArrowTimestampType>(
            v: Option<&i64>,
            granularity: DatePart,
            tz_opt: Option<&Arc<str>>,
        ) -> Result<ColumnarValue> {
            let parsed_tz = parse_tz(tz_opt)?;
            let value = match v {
                // Truncate in the input's own unit, as `process_array` does, so a
                // scalar accepts every timestamp a column accepts.
                // `general_date_trunc` converts to nanoseconds first and so rejects
                // values outside the nanosecond range.
                Some(v) if truncates_in_input_unit(granularity, parsed_tz.as_ref()) => {
                    match fine_granularity_unit(T::UNIT, granularity) {
                        Some(unit) => {
                            Some(truncate_to_unit(*v, unit.get(), granularity)?)
                        }
                        // `granularity` is no coarser than the input's unit
                        None => Some(*v),
                    }
                }
                Some(v) => Some(general_date_trunc(T::UNIT, *v, parsed_tz, granularity)?),
                None => None,
            };
            let value = ScalarValue::new_timestamp::<T>(value, tz_opt.cloned());
            Ok(ColumnarValue::Scalar(value))
        }

        Ok(match array {
            ColumnarValue::Scalar(ScalarValue::Null) => {
                // NULL input returns NULL timestamp
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, None))
            }
            ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(v, tz_opt)) => {
                process_scalar::<TimestampNanosecondType>(
                    v.as_ref(),
                    granularity,
                    tz_opt.as_ref(),
                )?
            }
            ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(v, tz_opt)) => {
                process_scalar::<TimestampMicrosecondType>(
                    v.as_ref(),
                    granularity,
                    tz_opt.as_ref(),
                )?
            }
            ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(v, tz_opt)) => {
                process_scalar::<TimestampMillisecondType>(
                    v.as_ref(),
                    granularity,
                    tz_opt.as_ref(),
                )?
            }
            ColumnarValue::Scalar(ScalarValue::TimestampSecond(v, tz_opt)) => {
                process_scalar::<TimestampSecondType>(
                    v.as_ref(),
                    granularity,
                    tz_opt.as_ref(),
                )?
            }
            ColumnarValue::Scalar(ScalarValue::Time64Nanosecond(v)) => {
                let truncated = v.map(|val| truncate_time_nanos(val, granularity));
                ColumnarValue::Scalar(ScalarValue::Time64Nanosecond(truncated))
            }
            ColumnarValue::Scalar(ScalarValue::Time64Microsecond(v)) => {
                let truncated = v.map(|val| truncate_time_micros(val, granularity));
                ColumnarValue::Scalar(ScalarValue::Time64Microsecond(truncated))
            }
            ColumnarValue::Scalar(ScalarValue::Time32Millisecond(v)) => {
                let truncated = v.map(|val| truncate_time_millis(val, granularity));
                ColumnarValue::Scalar(ScalarValue::Time32Millisecond(truncated))
            }
            ColumnarValue::Scalar(ScalarValue::Time32Second(v)) => {
                let truncated = v.map(|val| truncate_time_secs(val, granularity));
                ColumnarValue::Scalar(ScalarValue::Time32Second(truncated))
            }
            ColumnarValue::Array(array) => {
                let array_type = array.data_type();
                match array_type {
                    Timestamp(Second, tz_opt) => process_array::<TimestampSecondType>(
                        array,
                        granularity,
                        tz_opt.as_ref(),
                    )?,
                    Timestamp(Millisecond, tz_opt) => {
                        process_array::<TimestampMillisecondType>(
                            array,
                            granularity,
                            tz_opt.as_ref(),
                        )?
                    }
                    Timestamp(Microsecond, tz_opt) => {
                        process_array::<TimestampMicrosecondType>(
                            array,
                            granularity,
                            tz_opt.as_ref(),
                        )?
                    }
                    Timestamp(Nanosecond, tz_opt) => {
                        process_array::<TimestampNanosecondType>(
                            array,
                            granularity,
                            tz_opt.as_ref(),
                        )?
                    }
                    Time64(Nanosecond) => {
                        let arr = as_primitive_array::<Time64NanosecondType>(array)?;
                        let result: PrimitiveArray<Time64NanosecondType> =
                            arr.unary(|v| truncate_time_nanos(v, granularity));
                        ColumnarValue::Array(Arc::new(result))
                    }
                    Time64(Microsecond) => {
                        let arr = as_primitive_array::<Time64MicrosecondType>(array)?;
                        let result: PrimitiveArray<Time64MicrosecondType> =
                            arr.unary(|v| truncate_time_micros(v, granularity));
                        ColumnarValue::Array(Arc::new(result))
                    }
                    Time32(Millisecond) => {
                        let arr = as_primitive_array::<Time32MillisecondType>(array)?;
                        let result: PrimitiveArray<Time32MillisecondType> =
                            arr.unary(|v| truncate_time_millis(v, granularity));
                        ColumnarValue::Array(Arc::new(result))
                    }
                    Time32(Second) => {
                        let arr = as_primitive_array::<Time32SecondType>(array)?;
                        let result: PrimitiveArray<Time32SecondType> =
                            arr.unary(|v| truncate_time_secs(v, granularity));
                        ColumnarValue::Array(Arc::new(result))
                    }
                    _ => {
                        return exec_err!(
                            "second argument of `date_trunc` is an unsupported array type: {array_type}"
                        );
                    }
                }
            }
            _ => {
                return exec_err!(
                    "second argument of `date_trunc` must be timestamp, time scalar or array"
                );
            }
        })
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    /// Compute the preimage for `date_trunc(granularity, col) = literal`.
    ///
    /// `date_trunc` floors a timestamp to the start of the given period, so
    /// for any aligned literal `L` the preimage is the half-open interval
    /// `[L, L + 1 granularity)`.
    ///
    /// The simplifier turns that interval into a range predicate on `col`,
    /// for example:
    ///
    /// ```text
    /// date_trunc('month', ts) = '2024-05-01'
    ///   --> ts >= '2024-05-01' AND ts < '2024-06-01'
    ///
    /// date_trunc('hour', ts) = '2024-05-01T10:00:00'
    ///   --> ts >= '2024-05-01T10:00:00' AND ts < '2024-05-01T11:00:00'
    ///
    /// date_trunc('day', ts) > '2024-05-01'
    ///   --> ts >= '2024-05-02'
    ///
    /// date_trunc('year', ts) != '2024-01-01'
    ///   --> ts < '2024-01-01' OR ts >= '2025-01-01'
    /// ```
    ///
    /// Returns [`PreimageResult::None`], leaving the predicate unchanged, when
    /// no exact interval exists. See `timestamp_preimage_bounds` for the
    /// conditions.
    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [precision, col_expr] = take_function_args(self.name(), args)?;

        // Granularity literal (e.g. "month").
        let Some(granularity) = precision
            .as_literal()
            .and_then(|sv| sv.try_as_str().flatten())
            .and_then(|s| parse_granularity(s).ok())
        else {
            return Ok(PreimageResult::None);
        };

        // Try to extract bounds for date columns
        if let Some(result) = date_column_preimage(col_expr, lit_expr, granularity, info)
        {
            return Ok(result);
        }

        // Try to extract bounds for time columns
        if let Some(result) = time_column_preimage(col_expr, lit_expr, granularity, info)
        {
            return Ok(result);
        }

        // The bounds must match the column's type
        let target_type = info.get_data_type(col_expr)?;
        let (unit, tz_opt) = match &target_type {
            Timestamp(unit, tz) => (*unit, tz.clone()),
            _ => return Ok(PreimageResult::None),
        };

        // Some buckets in a timezone can not be computed with a fixed step
        // (e.g. DST makes some days 23 or 25 hours long) or with UTC calendar
        // arithmetic (local month boundaries are not UTC month boundaries).
        //
        // Stay conservative for those, unless the timezone is explicitly UTC,
        // where the buckets are the same as without a timezone.
        if tz_opt.as_ref().is_some_and(|tz| !is_utc(tz))
            && granularity.has_variable_width_in_tz()
        {
            return Ok(PreimageResult::None);
        }

        // Extract the literal value and verify it matches the column's type.
        let Some((value, lit_unit, lit_tz)) =
            lit_expr.as_literal().and_then(|lit| lit.try_as_timestamp())
        else {
            return Ok(PreimageResult::None);
        };
        if lit_unit != unit || lit_tz != tz_opt.as_ref() {
            return Ok(PreimageResult::None);
        }

        let Some((lower, upper)) =
            timestamp_preimage_bounds(unit, value, tz_opt.as_ref(), granularity)
        else {
            return Ok(PreimageResult::None);
        };

        Ok(PreimageResult::Range {
            expr: col_expr.clone(),
            interval: Box::new(Interval::try_new(
                timestamp_to_scalar(unit, lower, tz_opt.as_ref()),
                timestamp_to_scalar(unit, upper, tz_opt.as_ref()),
            )?),
        })
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        let precision = &input[0];
        let date_value = &input[1];

        let order_safe_input = match date_value.range.data_type() {
            Timestamp(_, None) | Time32(_) | Time64(_) => true,
            // A timezone transition can reverse the order of timestamps
            // truncated in local time, but not of those truncated on the
            // epoch value.
            Timestamp(_, Some(tz)) => {
                match (constant_granularity(precision), parse_tz(Some(&tz))) {
                    (Some(granularity), Ok(tz)) => {
                        truncates_in_input_unit(granularity, tz.as_ref())
                    }
                    _ => false,
                }
            }
            _ => false,
        };

        if precision.sort_properties == SortProperties::Singleton && order_safe_input {
            Ok(date_value.sort_properties)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    fn supports_range_key_locality_analysis(
        &self,
        argument_types: &[DataType],
        _literal_arguments: &[Option<&ScalarValue>],
    ) -> bool {
        // Across an America/Goose_Bay transition, ascending epoch seconds
        // 562129259 < 562129260 truncate to 562129200 > 562125600.
        // Keep the audited domain to timezone-less timestamp columns.
        let [precision, timestamp] = argument_types else {
            return false;
        };

        precision.is_string() && matches!(timestamp, Timestamp(_, None))
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

const NANOS_PER_MICROSECOND: i64 = NANOSECONDS / MICROSECONDS;
const NANOS_PER_MILLISECOND: i64 = NANOSECONDS / MILLISECONDS;
const NANOS_PER_SECOND: i64 = NANOSECONDS;
const NANOS_PER_MINUTE: i64 = 60 * NANOS_PER_SECOND;
const NANOS_PER_HOUR: i64 = 60 * NANOS_PER_MINUTE;
const NANOS_PER_DAY: i64 = 24 * NANOS_PER_HOUR;

const MICROS_PER_MILLISECOND: i64 = MICROSECONDS / MILLISECONDS;
const MICROS_PER_SECOND: i64 = MICROSECONDS;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;

const MILLIS_PER_SECOND: i32 = MILLISECONDS as i32;
const MILLIS_PER_MINUTE: i32 = 60 * MILLIS_PER_SECOND;
const MILLIS_PER_HOUR: i32 = 60 * MILLIS_PER_MINUTE;

const SECS_PER_MINUTE: i32 = 60;
const SECS_PER_HOUR: i32 = 60 * SECS_PER_MINUTE;

/// Truncate time in nanoseconds to the specified granularity
fn truncate_time_nanos(value: i64, granularity: DatePart) -> i64 {
    match granularity {
        DatePart::Hour => value - (value % NANOS_PER_HOUR),
        DatePart::Minute => value - (value % NANOS_PER_MINUTE),
        DatePart::Second => value - (value % NANOS_PER_SECOND),
        DatePart::Millisecond => value - (value % NANOS_PER_MILLISECOND),
        DatePart::Microsecond => value - (value % NANOS_PER_MICROSECOND),
        // Other granularities are not valid for time - should be caught earlier
        _ => value,
    }
}

/// Truncate time in microseconds to the specified granularity
fn truncate_time_micros(value: i64, granularity: DatePart) -> i64 {
    match granularity {
        DatePart::Hour => value - (value % MICROS_PER_HOUR),
        DatePart::Minute => value - (value % MICROS_PER_MINUTE),
        DatePart::Second => value - (value % MICROS_PER_SECOND),
        DatePart::Millisecond => value - (value % MICROS_PER_MILLISECOND),
        DatePart::Microsecond => value, // Already at microsecond precision
        // Other granularities are not valid for time
        _ => value,
    }
}

/// Truncate time in milliseconds to the specified granularity
fn truncate_time_millis(value: i32, granularity: DatePart) -> i32 {
    match granularity {
        DatePart::Hour => value - (value % MILLIS_PER_HOUR),
        DatePart::Minute => value - (value % MILLIS_PER_MINUTE),
        DatePart::Second => value - (value % MILLIS_PER_SECOND),
        DatePart::Millisecond => value, // Already at millisecond precision
        DatePart::Microsecond => value, // Can't truncate to finer precision
        // Other granularities are not valid for time
        _ => value,
    }
}

/// Truncate time in seconds to the specified granularity
fn truncate_time_secs(value: i32, granularity: DatePart) -> i32 {
    match granularity {
        DatePart::Hour => value - (value % SECS_PER_HOUR),
        DatePart::Minute => value - (value % SECS_PER_MINUTE),
        DatePart::Second => value, // Already at second precision
        DatePart::Millisecond => value, // Can't truncate to finer precision
        DatePart::Microsecond => value, // Can't truncate to finer precision
        // Other granularities are not valid for time
        _ => value,
    }
}

fn _date_trunc_coarse<T>(granularity: DatePart, value: Option<T>) -> Result<Option<T>>
where
    T: Datelike + Timelike + Sub<Duration, Output = T> + Copy,
{
    let value = match granularity {
        DatePart::Millisecond => value,
        DatePart::Microsecond => value,
        DatePart::Second => value.and_then(|d| d.with_nanosecond(0)),
        DatePart::Minute => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0)),
        DatePart::Hour => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0)),
        DatePart::Day => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0))
            .and_then(|d| d.with_hour(0)),
        DatePart::Week => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0))
            .and_then(|d| d.with_hour(0))
            .map(|d| {
                d - TimeDelta::try_seconds(60 * 60 * 24 * d.weekday() as i64).unwrap()
            }),
        DatePart::Month => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0))
            .and_then(|d| d.with_hour(0))
            .and_then(|d| d.with_day0(0)),
        DatePart::Quarter => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0))
            .and_then(|d| d.with_hour(0))
            .and_then(|d| d.with_day0(0))
            .and_then(|d| d.with_month(quarter_month(&d))),
        DatePart::Year => value
            .and_then(|d| d.with_nanosecond(0))
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0))
            .and_then(|d| d.with_hour(0))
            .and_then(|d| d.with_day0(0))
            .and_then(|d| d.with_month0(0)),
        _ => unreachable!("unsupported date_trunc granularity"),
    };
    Ok(value)
}

fn quarter_month<T>(date: &T) -> u32
where
    T: Datelike,
{
    1 + 3 * ((date.month() - 1) / 3)
}

/// The granularity `precision` always evaluates to, if that is known.
fn constant_granularity(precision: &ExprProperties) -> Option<DatePart> {
    let range = &precision.range;
    if range.lower() != range.upper() {
        return None;
    }
    let granularity = range.lower().try_as_str().flatten()?;
    parse_granularity(granularity).ok()
}

/// Returns true if `tz` explicitly names UTC (`"UTC"` or `"+00:00"`)
fn is_utc(tz: &str) -> bool {
    tz.eq_ignore_ascii_case("utc") || tz == "+00:00"
}

/// Extract an `i64` timestamp value from a date literal wrapped in a CAST
/// (e.g. `Cast(date_col, Timestamp(ns))`)
///
/// Needed because `unwrap_cast_in_comparison` doesn't currently support Date
/// targets, see <https://github.com/apache/datafusion/issues/26289>. Without this
/// case, the plan contains a cast which blocks pruning on Date columns.
///
/// Returns `None` if the column isn't a Date wrapped in the expected cast, or
/// if the literal isn't a midnight-UTC value aligned to the granularity
/// boundary.
fn date_column_preimage(
    col_expr: &Expr,
    lit_expr: &Expr,
    granularity: DatePart,
    info: &SimplifyContext,
) -> Option<PreimageResult> {
    // The signature wraps Date columns as exactly Cast(_, Timestamp(Nanosecond, None)).
    let Expr::Cast(Cast { expr: inner, field }) = col_expr else {
        return None;
    };
    if !matches!(field.data_type(), Timestamp(Nanosecond, None)) {
        return None;
    }
    let inner_type = info.get_data_type(inner).ok()?;
    if !matches!(inner_type, Date32 | Date64) {
        return None;
    }

    // The post-coercion literal is Timestamp(ns) with no tz. Anything not at
    // midnight UTC can never equal date_trunc(g, date_col); bail so the
    // unsimplified predicate runs and returns its (empty) result.
    let (ts_ns, Nanosecond, None) = lit_expr.as_literal()?.try_as_timestamp()? else {
        return None;
    };
    let dt = timestamp_ns_to_datetime(ts_ns)?;
    if dt.time() != chrono::NaiveTime::from_hms_opt(0, 0, 0)? {
        return None;
    }
    let lower = dt.date();

    let upper = date_preimage_upper(lower, granularity)?;

    Some(PreimageResult::Range {
        expr: inner.as_ref().clone(),
        interval: Box::new(
            Interval::try_new(
                ScalarValue::try_from_date(lower, &inner_type)?,
                ScalarValue::try_from_date(upper, &inner_type)?,
            )
            .ok()?,
        ),
    })
}

/// Upper bound (exclusive) of the date bucket starting at `lower` for the
/// given granularity. Returns `None` if `lower` isn't aligned to the bucket
/// boundary (e.g. month-granularity with day != 1).
///
/// Date columns have day-level precision, so every value casts to midnight
/// UTC. Since `date_trunc(any_g, midnight)` is still midnight, sub-day
/// granularities collapse to a 1-day interval (same as `Day`).
fn date_preimage_upper(lower: NaiveDate, granularity: DatePart) -> Option<NaiveDate> {
    match granularity {
        DatePart::Microsecond
        | DatePart::Millisecond
        | DatePart::Second
        | DatePart::Minute
        | DatePart::Hour
        | DatePart::Day => lower.succ_opt(),
        DatePart::Week => {
            if lower.weekday() != Weekday::Mon {
                return None;
            }
            lower.checked_add_signed(Duration::days(7))
        }
        DatePart::Month => {
            if lower.day() != 1 {
                return None;
            }
            lower.checked_add_months(Months::new(1))
        }
        DatePart::Quarter => {
            if lower.day() != 1 || !matches!(lower.month(), 1 | 4 | 7 | 10) {
                return None;
            }
            lower.checked_add_months(Months::new(3))
        }
        DatePart::Year => {
            if lower.day() != 1 || lower.month() != 1 {
                return None;
            }
            lower.checked_add_months(Months::new(12))
        }
        // `parse_granularity` rejects every other `DatePart`.
        _ => None,
    }
}

/// Emit constant-step preimage bounds for `date_trunc(g, time_col) = lit` on
/// `Time32`/`Time64` columns. Time has no timezone and no calendar arithmetic,
/// so every supported granularity (Hour and finer) is a fixed-width bucket.
fn time_column_preimage(
    col_expr: &Expr,
    lit_expr: &Expr,
    granularity: DatePart,
    info: &SimplifyContext,
) -> Option<PreimageResult> {
    let target_type = info.get_data_type(col_expr).ok()?;
    let unit = match &target_type {
        Time32(unit) | Time64(unit) => *unit,
        _ => return None,
    };
    if !granularity.valid_for_time() {
        return None;
    }

    let value = lit_expr
        .as_literal()
        .and_then(|lit| time_value(lit, unit))?;
    let step = constant_granularity_step(unit, granularity)?;
    let step = if step == 0 { 1 } else { step };
    // Alignment: literal must already be on a bucket boundary, else the
    // original predicate is unsatisfiable.
    if value % step != 0 {
        return None;
    }
    let upper = value.checked_add(step)?;

    Some(PreimageResult::Range {
        expr: col_expr.clone(),
        interval: Box::new(
            Interval::try_new(time_to_scalar(unit, value), time_to_scalar(unit, upper))
                .ok()?,
        ),
    })
}

/// Extract the underlying i64 representation from a Time scalar of the given
/// unit. Time32 values are sign-extended; valid times fit comfortably.
fn time_value(literal: &ScalarValue, unit: TimeUnit) -> Option<i64> {
    match (unit, literal) {
        (Second, ScalarValue::Time32Second(Some(v))) => Some(*v as i64),
        (Millisecond, ScalarValue::Time32Millisecond(Some(v))) => Some(*v as i64),
        (Microsecond, ScalarValue::Time64Microsecond(Some(v))) => Some(*v),
        (Nanosecond, ScalarValue::Time64Nanosecond(Some(v))) => Some(*v),
        _ => None,
    }
}

/// Wrap an i64 value back into the matching Time scalar. The unit uniquely
/// determines whether the result is `Time32` or `Time64`.
fn time_to_scalar(unit: TimeUnit, value: i64) -> ScalarValue {
    match unit {
        Second => ScalarValue::Time32Second(Some(value as i32)),
        Millisecond => ScalarValue::Time32Millisecond(Some(value as i32)),
        Microsecond => ScalarValue::Time64Microsecond(Some(value)),
        Nanosecond => ScalarValue::Time64Nanosecond(Some(value)),
    }
}

/// Wrap a raw `i64` timestamp value back into the matching `ScalarValue` for
/// the given `(unit, tz)`. Mirrors [`ScalarValue::try_from_date`].
fn timestamp_to_scalar(
    unit: TimeUnit,
    value: i64,
    tz_opt: Option<&Arc<str>>,
) -> ScalarValue {
    match unit {
        Second => ScalarValue::TimestampSecond(Some(value), tz_opt.cloned()),
        Millisecond => ScalarValue::TimestampMillisecond(Some(value), tz_opt.cloned()),
        Microsecond => ScalarValue::TimestampMicrosecond(Some(value), tz_opt.cloned()),
        Nanosecond => ScalarValue::TimestampNanosecond(Some(value), tz_opt.cloned()),
    }
}

/// Returns timestamp preimage bounds `[lower, upper)` for
/// `date_trunc(granularity, expr) = lower`.
///
/// See [`DateTruncFunc::preimage`] for examples of the rewrites these bounds
/// enable.
///
/// Returns `None` when:
///
/// * the literal is not aligned to the granularity. For example
///   `date_trunc('month', ts) = '2024-05-15'` can never be true, since
///   `date_trunc('month', ..)` always returns the first of a month.
/// * the upper bound would overflow the timestamp range.
/// * the bucket starting at `lower` is not the expected width.
///
///
/// As an example of the last condition, the `Australia/Lord_Howe` timezone,
/// moves its clocks by 30 minutes for daylight saving, so `date_trunc('hour',
/// ts)` has a 30 minute bucket starting at `2024-10-05T15:30:00Z`
fn timestamp_preimage_bounds(
    unit: TimeUnit,
    lower: i64,
    tz_opt: Option<&Arc<str>>,
    granularity: DatePart,
) -> Option<(i64, i64)> {
    // Verify the literal is already truncated to this granularity. If it
    // isn't, the original predicate is unsatisfiable; returning None defers to
    // the unsimplified plan rather than producing a bogus interval.
    let tz = parse_tz(tz_opt).ok().flatten();
    if general_date_trunc(unit, lower, tz, granularity).ok()? != lower {
        return None;
    }

    let upper = if let Some(step) = constant_granularity_step(unit, granularity) {
        // step == 0 happens when the granularity is finer than the unit's
        // resolution (e.g. truncating a TimestampSecond to microseconds is a
        // no-op); the preimage is then the singleton `[lower, lower + 1 unit)`.
        let step = if step == 0 { 1 } else { step };
        lower.checked_add(step)?
    } else {
        next_calendar_boundary_utc(unit, lower, granularity)?
    };

    // Verify that `[lower, upper)` is the same bucket starting at `lower` to
    // catch timezones whose buckets are not a fixed number of `unit`s wide,
    // such as an hour bucket that straddles a 30 minute DST shift
    // (Australia/Lord_Howe), or a minute bucket that straddles a historical
    // sub-minute offset change.
    if general_date_trunc(unit, upper.checked_sub(1)?, tz, granularity).ok()? != lower
        || general_date_trunc(unit, upper, tz, granularity).ok()? != upper
    {
        return None;
    }

    Some((lower, upper))
}

/// Width of one bucket for `(unit, granularity)` measured in `unit`s, when
/// that width is constant. Returns `None` for calendar-variable buckets
/// (month/quarter/year), which are handled by `next_calendar_boundary_utc`.
fn constant_granularity_step(unit: TimeUnit, granularity: DatePart) -> Option<i64> {
    match (unit, granularity) {
        (Second, DatePart::Microsecond) => Some(0),
        (Second, DatePart::Millisecond) => Some(0),
        (Second, DatePart::Second) => Some(1),
        (Second, DatePart::Minute) => Some(60),
        (Second, DatePart::Hour) => Some(3_600),
        (Second, DatePart::Day) => Some(86_400),
        (Second, DatePart::Week) => Some(604_800),

        (Millisecond, DatePart::Microsecond) => Some(0),
        (Millisecond, DatePart::Millisecond) => Some(1),
        (Millisecond, DatePart::Second) => Some(1_000),
        (Millisecond, DatePart::Minute) => Some(60_000),
        (Millisecond, DatePart::Hour) => Some(3_600_000),
        (Millisecond, DatePart::Day) => Some(86_400_000),
        (Millisecond, DatePart::Week) => Some(604_800_000),

        (Microsecond, DatePart::Microsecond) => Some(1),
        (Microsecond, DatePart::Millisecond) => Some(1_000),
        (Microsecond, DatePart::Second) => Some(1_000_000),
        (Microsecond, DatePart::Minute) => Some(60_000_000),
        (Microsecond, DatePart::Hour) => Some(3_600_000_000),
        (Microsecond, DatePart::Day) => Some(86_400_000_000),
        (Microsecond, DatePart::Week) => Some(604_800_000_000),

        (Nanosecond, DatePart::Microsecond) => Some(1_000),
        (Nanosecond, DatePart::Millisecond) => Some(1_000_000),
        (Nanosecond, DatePart::Second) => Some(1_000_000_000),
        (Nanosecond, DatePart::Minute) => Some(60_000_000_000),
        (Nanosecond, DatePart::Hour) => Some(3_600_000_000_000),
        (Nanosecond, DatePart::Day) => Some(86_400_000_000_000),
        (Nanosecond, DatePart::Week) => Some(604_800_000_000_000),
        _ => None,
    }
}

/// Compute the next month/quarter/year boundary in UTC and convert it back
/// to the timestamp's `unit`. Uses `chrono::Months` for calendar arithmetic,
/// matching the chrono-first style used in `date_part::preimage`.
fn next_calendar_boundary_utc(
    unit: TimeUnit,
    lower: i64,
    granularity: DatePart,
) -> Option<i64> {
    let scale = timestamp_unit_scale(unit);
    let lower_ns = lower.checked_mul(scale)?;
    let lower_dt = timestamp_ns_to_datetime(lower_ns)?;

    let months = match granularity {
        DatePart::Month => 1,
        DatePart::Quarter => 3,
        DatePart::Year => 12,
        _ => return None,
    };
    let next_dt = lower_dt.checked_add_months(Months::new(months))?;

    let upper_ns = next_dt.and_utc().timestamp_nanos_opt()?;
    if upper_ns % scale != 0 {
        return None;
    }
    Some(upper_ns / scale)
}

fn timestamp_unit_scale(unit: TimeUnit) -> i64 {
    match unit {
        Second => 1_000_000_000,
        Millisecond => 1_000_000,
        Microsecond => 1_000,
        Nanosecond => 1,
    }
}

fn _date_trunc_coarse_with_tz(
    granularity: DatePart,
    value: DateTime<Tz>,
) -> Result<Option<i64>> {
    let local = value.naive_local();
    let truncated = _date_trunc_coarse::<NaiveDateTime>(granularity, Some(local))?;
    let truncated = truncated.and_then(|truncated| {
        match truncated.and_local_timezone(value.timezone()) {
            LocalResult::None => {
                // This can happen if the date_trunc operation moves the time into
                // an hour that doesn't exist due to daylight savings. On known example where
                // this can happen is with historic dates in the America/Sao_Paulo time zone.
                // To account for this adjust the time by a few hours, convert to local time,
                // and then adjust the time back.
                truncated
                    .sub(TimeDelta::try_hours(3).unwrap())
                    .and_local_timezone(value.timezone())
                    .single()
                    .map(|v| v.add(TimeDelta::try_hours(3).unwrap()))
            }
            LocalResult::Single(datetime) => Some(datetime),
            LocalResult::Ambiguous(datetime1, datetime2) => {
                // Because we are truncating from an equally or more specific time
                // the original time must have been within the ambiguous local time
                // period. Therefore the offset of one of these times should match the
                // offset of the original time.
                if datetime1.offset().fix() == value.offset().fix() {
                    Some(datetime1)
                } else {
                    Some(datetime2)
                }
            }
        }
    });
    Ok(truncated.and_then(|value| value.timestamp_nanos_opt()))
}

// The two helpers below duplicate `chrono::NaiveDate::{from_epoch_days,
// to_epoch_days}`. They are kept separate because chrono's versions round trip
// through a validated `NaiveDate`: `from_epoch_days` computes year flags and
// returns an `Option`, and reading the year/month/day back out decodes them from
// its packed representation. These helpers stay in plain integers, which is all
// the truncation below needs.

/// Days from the Unix epoch to 0000-03-01, the epoch used by the civil calendar
/// conversions below.
const DAYS_EPOCH_SHIFT: i64 = 719_468;

/// Days in a 400 year era of the proleptic Gregorian calendar.
const DAYS_PER_ERA: i64 = 146_097;

/// Splits a day count relative to the Unix epoch into a proleptic Gregorian
/// year, month (1-12) and day of month (1-31).
///
/// This is a port of Howard Hinnant's `civil_from_days`, which documents the
/// derivation of the constants and the March-based year used below:
/// <https://howardhinnant.github.io/date_algorithms.html#civil_from_days>
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + DAYS_EPOCH_SHIFT;
    let era = z.div_euclid(DAYS_PER_ERA);
    let day_of_era = z.rem_euclid(DAYS_PER_ERA);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524
        - day_of_era / 146_096)
        / 365;
    let day_of_year =
        day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    // Month index with March as 0, so that the leap day falls at the end of the year.
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Inverse of [`civil_from_days`]: the day count relative to the Unix epoch for
/// the given proleptic Gregorian date.
///
/// This is a port of Howard Hinnant's `days_from_civil`, which documents the
/// derivation of the constants and the March-based year used below:
/// <https://howardhinnant.github.io/date_algorithms.html#days_from_civil>
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let month_index = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * month_index + 2) / 5 + day - 1;
    let day_of_era =
        year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * DAYS_PER_ERA + day_of_era - DAYS_EPOCH_SHIFT
}

/// Truncates a UTC nanosecond timestamp with integer arithmetic. Truncating on
/// the calendar directly avoids converting every value to a `NaiveDateTime` and
/// rebuilding it field by field.
///
/// Returns `None` when the truncated timestamp is no longer representable as
/// nanoseconds since the epoch, which the caller reports as an out of range
/// error.
#[inline]
fn _date_trunc_coarse_without_tz(granularity: DatePart, value: i64) -> Option<i64> {
    let truncate_to = |unit: i64| value.checked_sub(value.rem_euclid(unit));
    let days = || value.div_euclid(NANOS_PER_DAY);
    let nanos_from_days = |days: i64| days.checked_mul(NANOS_PER_DAY);

    match granularity {
        // Sub-second granularities are applied by the caller, which rescales
        // the nanoseconds to the time unit of the array.
        DatePart::Millisecond | DatePart::Microsecond => Some(value),
        DatePart::Second => truncate_to(NANOS_PER_SECOND),
        DatePart::Minute => truncate_to(NANOS_PER_MINUTE),
        DatePart::Hour => truncate_to(NANOS_PER_HOUR),
        DatePart::Day => nanos_from_days(days()),
        DatePart::Week => {
            let days = days();
            // `Weekday::num_days_from_monday` for the epoch (a Thursday) is 3.
            nanos_from_days(days - (days + 3).rem_euclid(7))
        }
        DatePart::Month => {
            let days = days();
            let (_, _, day_of_month) = civil_from_days(days);
            nanos_from_days(days - (day_of_month - 1))
        }
        DatePart::Quarter => {
            let (year, month, _) = civil_from_days(days());
            nanos_from_days(days_from_civil(year, 1 + 3 * ((month - 1) / 3), 1))
        }
        DatePart::Year => {
            let (year, _, _) = civil_from_days(days());
            nanos_from_days(days_from_civil(year, 1, 1))
        }
        _ => unreachable!("unsupported date_trunc granularity"),
    }
}

/// Truncates the single `value`, expressed in nanoseconds since the
/// epoch, for granularities greater than 1 second, in taking into
/// account that some granularities are not uniform durations of time
/// (e.g. months are not always the same lengths, leap seconds, etc)
fn date_trunc_coarse(granularity: DatePart, value: i64, tz: Option<Tz>) -> Result<i64> {
    let input = value;
    let value = match tz {
        Some(tz) => {
            // Use chrono DateTime<Tz> to clear the various fields because need to clear per timezone,
            // and NaiveDateTime (ISO 8601) has no concept of timezones
            let value = as_datetime_with_timezone::<TimestampNanosecondType>(value, tz)
                .ok_or(exec_datafusion_err!("Timestamp {value} out of range"))?;
            _date_trunc_coarse_with_tz(granularity, value)?
        }
        None => _date_trunc_coarse_without_tz(granularity, value),
    };

    value.ok_or_else(|| {
        let granularity = granularity.to_string().to_lowercase();
        exec_datafusion_err!(
            "Timestamp {input} out of range after truncating to {granularity}"
        )
    })
}

/// Fast path for fine granularities (hour and smaller) that can be handled
/// with simple arithmetic operations without calendar complexity.
///
/// This function is timezone-agnostic and should only be used when:
/// - No timezone is specified in the input, OR
/// - The granularity is less than hour as hour can be affected by DST transitions in some cases
fn general_date_trunc_array_fine_granularity<T: ArrowTimestampType>(
    tu: TimeUnit,
    array: &PrimitiveArray<T>,
    granularity: DatePart,
    tz_opt: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let unit = fine_granularity_unit(tu, granularity);

    if let Some(unit) = unit {
        let unit = unit.get();
        // Truncation can only underflow within one `unit` of `i64::MIN`.
        // Track that possibility while computing the common case so the loop
        // remains infallible and can be vectorized.
        let underflow_bound = i64::MIN + unit;
        let mut maybe_underflow = false;
        let values: Vec<i64> = array
            .values()
            .iter()
            .map(|value| {
                maybe_underflow |= *value < underflow_bound;
                value.wrapping_sub(value.rem_euclid(unit))
            })
            .collect();
        let array: PrimitiveArray<T> = if maybe_underflow {
            array.try_unary(|value| truncate_to_unit(value, unit, granularity))?
        } else {
            PrimitiveArray::new(values.into(), array.nulls().cloned())
        }
        .with_timezone_opt(tz_opt);
        Ok(Arc::new(array))
    } else {
        // truncate to the same or smaller unit
        Ok(Arc::new(array.clone()))
    }
}

/// Whether truncating to `granularity` is plain arithmetic in the input's own
/// time unit: rounding down to a multiple of [`fine_granularity_unit`].
///
/// For modern timezones, it's correct to truncate "minute" in this way.
/// Both datafusion and arrow are ignoring historical timezone's non-minute granularity
/// bias (e.g., Asia/Kathmandu before 1919 is UTC+05:41:16).
/// In UTC, "hour" and "day" have uniform durations and can be truncated with simple arithmetic
///
/// Rounding down never reorders values, whatever the timezone, which
/// [`DateTruncFunc::output_ordering`] relies on.
fn truncates_in_input_unit(granularity: DatePart, tz: Option<&Tz>) -> bool {
    granularity.is_fine_granularity()
        || (tz.is_none() && granularity.is_fine_granularity_utc())
}

/// Truncates `array` to a granularity coarser than minute in the local time of
/// `tz`, with integer arithmetic between the UTC offset transitions of `tz`.
///
/// Like [`general_date_trunc`], it returns the instant that has the truncated
/// local time and the input's UTC offset, when one exists. If the instant
/// `truncated local time - offset` lies in the input's offset span, it has that
/// local time and offset, so it is the result. Otherwise a transition falls
/// between the bucket start and the input, and the value takes the chrono path.
/// That result depends only on the offset and the truncated local time, so the
/// last one is reused, which sorted input hits for the rest of the bucket.
fn date_trunc_coarse_with_spans<T: ArrowTimestampType>(
    array: &PrimitiveArray<T>,
    granularity: DatePart,
    tz: Tz,
    spans: &UtcOffsetSpans,
) -> Result<PrimitiveArray<T>> {
    let scale = match T::UNIT {
        Second => NANOS_PER_SECOND,
        Millisecond => NANOS_PER_MILLISECOND,
        Microsecond => NANOS_PER_MICROSECOND,
        Nanosecond => 1,
    };
    // Sorted input stays in one span for long runs, so look it up only on a change.
    let span = Cell::new(UtcOffsetSpan::EMPTY);
    let last_chrono_result = Cell::new(None::<(i32, i64, i64)>);
    array.try_unary(|value| {
        let Some(nanos) = value.checked_mul(scale) else {
            return general_date_trunc(T::UNIT, value, Some(tz), granularity);
        };
        let seconds = nanos.div_euclid(NANOS_PER_SECOND);
        let mut current = span.get();
        if !current.contains(seconds) {
            current = spans.span(seconds);
            span.set(current);
        }
        let offset = i64::from(current.offset) * NANOS_PER_SECOND;
        let Some(local) = nanos
            .checked_add(offset)
            .and_then(|local| _date_trunc_coarse_without_tz(granularity, local))
        else {
            return general_date_trunc(T::UNIT, value, Some(tz), granularity);
        };
        if let Some(truncated) = local.checked_sub(offset)
            && current.start <= truncated.div_euclid(NANOS_PER_SECOND)
        {
            // `truncated` is a whole number of seconds, so dividing is exact.
            return Ok(truncated / scale);
        }
        match last_chrono_result.get() {
            Some((offset, truncated_local, result))
                if offset == current.offset && truncated_local == local =>
            {
                Ok(result)
            }
            _ => {
                let result = general_date_trunc(T::UNIT, value, Some(tz), granularity)?;
                last_chrono_result.set(Some((current.offset, local, result)));
                Ok(result)
            }
        }
    })
}

/// The UTC offsets of a timezone over time: `offsets[i]` holds from
/// `transitions[i - 1]` (inclusive) to `transitions[i]` (exclusive), both in
/// epoch seconds, with the first and last spans unbounded.
#[derive(Debug)]
struct UtcOffsetSpans {
    transitions: Vec<i64>,
    offsets: Vec<i32>,
}

/// The epoch seconds `[start, end)` over which a timezone has `offset`.
#[derive(Clone, Copy, Debug, PartialEq)]
struct UtcOffsetSpan {
    start: i64,
    end: i64,
    offset: i32,
}

impl UtcOffsetSpan {
    const EMPTY: Self = Self {
        start: i64::MAX,
        end: i64::MIN,
        offset: 0,
    };

    fn contains(&self, seconds: i64) -> bool {
        self.start <= seconds && seconds < self.end
    }
}

impl UtcOffsetSpans {
    /// Finds every UTC offset transition of `tz` between 1800 and 2200 by
    /// stepping a day at a time and bisecting to the second. Steps of a day catch
    /// every transition, since tz database transitions are days apart.
    fn new(tz: &Tz) -> Option<Self> {
        let offset_at = |seconds: i64| {
            let utc = DateTime::from_timestamp(seconds, 0)?.naive_utc();
            Some(tz.offset_from_utc_datetime(&utc).fix().local_minus_utc())
        };
        let mut transitions = vec![];
        let mut offsets = vec![offset_at(TRANSITION_SCAN_START)?];
        let mut day = TRANSITION_SCAN_START;
        let mut offset = offsets[0];
        while day < TRANSITION_SCAN_END {
            let next_day = day + SECONDS_PER_DAY;
            if offset_at(next_day)? == offset {
                day = next_day;
                continue;
            }
            let (mut before, mut after) = (day, next_day);
            while after - before > 1 {
                let middle = before + (after - before) / 2;
                if offset_at(middle)? == offset {
                    before = middle;
                } else {
                    after = middle;
                }
            }
            // Continue from the transition, so a second one in the same day is
            // found too.
            offset = offset_at(after)?;
            transitions.push(after);
            offsets.push(offset);
            day = after;
        }
        Some(Self {
            transitions,
            offsets,
        })
    }

    /// The span that contains `seconds`.
    fn span(&self, seconds: i64) -> UtcOffsetSpan {
        let i = self.transitions.partition_point(|&t| t <= seconds);
        UtcOffsetSpan {
            start: i.checked_sub(1).map_or(i64::MIN, |i| self.transitions[i]),
            end: self.transitions.get(i).copied().unwrap_or(i64::MAX),
            offset: self.offsets[i],
        }
    }
}

/// [`UtcOffsetSpans`] of `tz`, computed once per timezone name.
fn cached_utc_offset_spans(tz_name: &str, tz: Tz) -> Option<Arc<UtcOffsetSpans>> {
    if let Some(offset) = constant_utc_offset(tz_name, &tz) {
        return Some(Arc::new(UtcOffsetSpans {
            transitions: vec![],
            offsets: vec![offset],
        }));
    }
    static CACHE: LazyLock<Mutex<HashMap<String, Option<Arc<UtcOffsetSpans>>>>> =
        LazyLock::new(Default::default);
    let lock = || CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(spans) = lock().get(tz_name) {
        return spans.clone();
    }
    // Scan without holding the lock, which takes milliseconds.
    let spans = UtcOffsetSpans::new(&tz).map(Arc::new);
    lock().entry(tz_name.to_owned()).or_insert(spans).clone()
}

/// The UTC offset of `tz` if `tz` is `UTC` or a fixed offset such as `+05:30`,
/// which have no transitions to scan for. Arrow parses a name that starts with
/// `+` or `-` as a fixed offset, and no tz database name starts with either.
fn constant_utc_offset(tz_name: &str, tz: &Tz) -> Option<i32> {
    (is_utc(tz_name) || tz_name.starts_with(['+', '-'])).then(|| {
        tz.offset_from_utc_datetime(&DateTime::UNIX_EPOCH.naive_utc())
            .fix()
            .local_minus_utc()
    })
}

/// 1800-01-01 and 2200-01-01 in epoch seconds; chrono-tz has no transitions
/// outside this window.
const TRANSITION_SCAN_START: i64 = -5_364_662_400;
const TRANSITION_SCAN_END: i64 = 7_258_118_400;
const SECONDS_PER_DAY: i64 = 86_400;

/// The length of `granularity` in `tu`, or `None` when `granularity` is no
/// coarser than `tu`, so a value in `tu` is already truncated to it.
fn fine_granularity_unit(tu: TimeUnit, granularity: DatePart) -> Option<NonZeroI64> {
    match (tu, granularity) {
        (Second, DatePart::Minute) => NonZeroI64::new(60),
        (Second, DatePart::Hour) => NonZeroI64::new(3600),
        (Second, DatePart::Day) => NonZeroI64::new(86400),

        (Millisecond, DatePart::Second) => NonZeroI64::new(1_000),
        (Millisecond, DatePart::Minute) => NonZeroI64::new(60_000),
        (Millisecond, DatePart::Hour) => NonZeroI64::new(3_600_000),
        (Millisecond, DatePart::Day) => NonZeroI64::new(86_400_000),

        (Microsecond, DatePart::Millisecond) => NonZeroI64::new(1_000),
        (Microsecond, DatePart::Second) => NonZeroI64::new(1_000_000),
        (Microsecond, DatePart::Minute) => NonZeroI64::new(60_000_000),
        (Microsecond, DatePart::Hour) => NonZeroI64::new(3_600_000_000),
        (Microsecond, DatePart::Day) => NonZeroI64::new(86_400_000_000),

        (Nanosecond, DatePart::Microsecond) => NonZeroI64::new(1_000),
        (Nanosecond, DatePart::Millisecond) => NonZeroI64::new(1_000_000),
        (Nanosecond, DatePart::Second) => NonZeroI64::new(1_000_000_000),
        (Nanosecond, DatePart::Minute) => NonZeroI64::new(60_000_000_000),
        (Nanosecond, DatePart::Hour) => NonZeroI64::new(3_600_000_000_000),
        (Nanosecond, DatePart::Day) => NonZeroI64::new(86_400_000_000_000),
        _ => None,
    }
}

/// Rounds `value` down to a multiple of `unit`, the length of `granularity` in
/// the value's time unit, or errors if that falls below `i64::MIN`.
fn truncate_to_unit(value: i64, unit: i64, granularity: DatePart) -> Result<i64> {
    value.checked_sub(value.rem_euclid(unit)).ok_or_else(|| {
        exec_datafusion_err!(
            "Timestamp {value} out of range after truncating to {granularity}"
        )
    })
}

// truncates a single value with the given timeunit to the specified granularity
fn general_date_trunc(
    tu: TimeUnit,
    value: i64,
    tz: Option<Tz>,
    granularity: DatePart,
) -> Result<i64, DataFusionError> {
    let scale = match tu {
        Second => 1_000_000_000,
        Millisecond => 1_000_000,
        Microsecond => 1_000,
        Nanosecond => 1,
    };

    // convert to nanoseconds
    let nano = date_trunc_coarse(
        granularity,
        value
            .checked_mul(scale)
            .ok_or_else(|| exec_datafusion_err!("Timestamp {value} out of range"))?,
        tz,
    )?;

    let truncate_to = |value: i64, unit: i64| {
        value
            .checked_sub(value.rem_euclid(unit))
            .ok_or_else(|| exec_datafusion_err!("Timestamp {value} out of range"))
    };
    let result = match tu {
        Second => match granularity {
            DatePart::Minute => nano / 1_000_000_000 / 60 * 60,
            _ => nano / 1_000_000_000,
        },
        Millisecond => match granularity {
            DatePart::Minute => nano / 1_000_000 / 1_000 / 60 * 1_000 * 60,
            DatePart::Second => nano / 1_000_000 / 1_000 * 1_000,
            _ => nano / 1_000_000,
        },
        Microsecond => match granularity {
            DatePart::Minute => nano / 1_000 / 1_000_000 / 60 * 60 * 1_000_000,
            DatePart::Second => nano / 1_000 / 1_000_000 * 1_000_000,
            DatePart::Millisecond => truncate_to(nano / 1_000, 1_000)?,
            _ => nano / 1_000,
        },
        _ => match granularity {
            DatePart::Minute => nano / 1_000_000_000 / 60 * 1_000_000_000 * 60,
            DatePart::Second => nano / 1_000_000_000 * 1_000_000_000,
            DatePart::Millisecond => truncate_to(nano, 1_000_000)?,
            DatePart::Microsecond => truncate_to(nano, 1_000)?,
            _ => nano,
        },
    };
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::datetime::date_trunc::{
        DateTruncFunc, NANOS_PER_MICROSECOND, NANOS_PER_SECOND, SECONDS_PER_DAY,
        TRANSITION_SCAN_END, TRANSITION_SCAN_START, UtcOffsetSpan, UtcOffsetSpans,
        constant_utc_offset, date_trunc_coarse, date_trunc_coarse_with_spans,
        general_date_trunc, general_date_trunc_array_fine_granularity, parse_granularity,
    };

    use arrow::array::cast::as_primitive_array;
    use arrow::array::timezone::Tz;
    use arrow::array::types::{
        ArrowTimestampType, TimestampMicrosecondType, TimestampMillisecondType,
        TimestampNanosecondType, TimestampSecondType,
    };
    use arrow::array::{
        Array, PrimitiveArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow::buffer::NullBuffer;
    use arrow::compute::kernels::cast_utils::string_to_timestamp_nanos;
    use arrow::compute::{DatePart, SortOptions};
    use arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion_common::ScalarValue;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::interval_arithmetic::Interval;
    use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

    use chrono::{DateTime, Offset, TimeZone};

    fn offset_at(tz: &Tz, seconds: i64) -> i32 {
        let utc = DateTime::from_timestamp(seconds, 0).unwrap().naive_utc();
        tz.offset_from_utc_datetime(&utc).fix().local_minus_utc()
    }

    #[test]
    fn utc_offset_spans_find_transitions() {
        let tz: Tz = "America/New_York".parse().unwrap();
        let spans = UtcOffsetSpans::new(&tz).unwrap();
        // 2024-03-10T07:00:00Z and 2024-11-03T06:00:00Z
        for (transition, before, after) in [
            (1_710_054_000, -5 * 3600, -4 * 3600),
            (1_730_613_600, -4 * 3600, -5 * 3600),
        ] {
            assert_eq!(spans.span(transition - 1).offset, before);
            assert_eq!(spans.span(transition - 1).end, transition);
            assert_eq!(spans.span(transition).start, transition);
            assert_eq!(spans.span(transition).offset, after);
        }
        for tz in ["UTC", "+05:30"] {
            let spans = UtcOffsetSpans::new(&tz.parse().unwrap()).unwrap();
            assert!(spans.transitions.is_empty(), "{tz}");
            assert_eq!(
                spans.span(0),
                UtcOffsetSpan {
                    start: i64::MIN,
                    end: i64::MAX,
                    offset: if tz == "UTC" { 0 } else { 19_800 },
                }
            );
        }
    }

    #[test]
    fn constant_utc_offset_matches_transition_scan() {
        for (name, expected) in [
            ("UTC", Some(0)),
            ("+00:00", Some(0)),
            ("+05:30", Some(19_800)),
            ("-0930", Some(-34_200)),
            ("+14", Some(50_400)),
            ("Etc/GMT+5", None),
            ("America/New_York", None),
        ] {
            let tz: Tz = name.parse().unwrap();
            assert_eq!(constant_utc_offset(name, &tz), expected, "{name}");
            if let Some(offset) = expected {
                let spans = UtcOffsetSpans::new(&tz).unwrap();
                assert!(spans.transitions.is_empty(), "{name}");
                assert_eq!(spans.offsets, [offset], "{name}");
            }
        }
    }

    #[test]
    fn timezone_offsets_are_constant_outside_transition_scan_window() {
        const HALF_YEAR: i64 = 183 * SECONDS_PER_DAY;
        for zone in chrono_tz::TZ_VARIANTS {
            let tz: Tz = zone.name().parse().unwrap();
            for step in 1..=2_000 {
                assert_eq!(
                    offset_at(&tz, TRANSITION_SCAN_START - step * HALF_YEAR),
                    offset_at(&tz, TRANSITION_SCAN_START),
                    "{}",
                    zone.name()
                );
                assert_eq!(
                    offset_at(&tz, TRANSITION_SCAN_END + step * HALF_YEAR),
                    offset_at(&tz, TRANSITION_SCAN_END),
                    "{}",
                    zone.name()
                );
            }
        }
    }

    /// The arithmetic kernel agrees with the chrono path around every transition,
    /// for input in ascending and descending order. The zones cover transitions at
    /// and near midnight, a skipped day, sub-hour and sub-minute offsets and
    /// closely spaced transitions; scanning every zone takes too long unoptimized.
    #[test]
    fn date_trunc_with_spans_matches_chrono_path() {
        fn check<T: ArrowTimestampType>(
            zone: &str,
            tz: Tz,
            spans: &UtcOffsetSpans,
            values: &[i64],
        ) {
            for granularity in [
                DatePart::Hour,
                DatePart::Day,
                DatePart::Week,
                DatePart::Month,
                DatePart::Quarter,
                DatePart::Year,
            ] {
                let expected = values
                    .iter()
                    .map(|&value| {
                        general_date_trunc(T::UNIT, value, Some(tz), granularity).unwrap()
                    })
                    .collect::<Vec<_>>();
                for descending in [false, true] {
                    let mut values = values.to_vec();
                    let mut expected = expected.clone();
                    if descending {
                        values.reverse();
                        expected.reverse();
                    }
                    let array = PrimitiveArray::<T>::from_iter_values(values.clone());
                    let actual =
                        date_trunc_coarse_with_spans(&array, granularity, tz, spans)
                            .unwrap();
                    if let Some(i) =
                        (0..values.len()).find(|&i| actual.value(i) != expected[i])
                    {
                        panic!(
                            "{zone} {granularity} {:?} descending={descending}: {} truncated to {} instead of {}",
                            T::UNIT,
                            values[i],
                            actual.value(i),
                            expected[i]
                        );
                    }
                }
            }
        }

        for zone in [
            "UTC",
            "+05:30",
            "-09:30",
            "+14:00",
            "Africa/Cairo",
            "Africa/Casablanca",
            "America/Asuncion",
            "America/Caracas",
            "America/Goose_Bay",
            "America/Havana",
            "America/New_York",
            "America/Santiago",
            "America/Sao_Paulo",
            "America/St_Johns",
            "Antarctica/Troll",
            "Asia/Gaza",
            "Asia/Kathmandu",
            "Asia/Pyongyang",
            "Asia/Tehran",
            "Australia/Lord_Howe",
            "Europe/Dublin",
            "Europe/London",
            "Europe/Moscow",
            "Pacific/Apia",
            "Pacific/Chatham",
            "Pacific/Kiritimati",
        ] {
            let tz: Tz = zone.parse().unwrap();
            let spans = UtcOffsetSpans::new(&tz).unwrap();
            let mut seconds = spans
                .transitions
                .iter()
                .flat_map(|&transition| {
                    [-SECONDS_PER_DAY, -3600, -1, 0, 1, 3600, SECONDS_PER_DAY]
                        .map(|delta| transition + delta)
                })
                .chain([-1, 0, 1_700_000_000])
                .collect::<Vec<_>>();
            seconds.sort_unstable();
            seconds.dedup();
            check::<TimestampSecondType>(zone, tz, &spans, &seconds);
            let nanos = seconds
                .iter()
                .map(|&seconds| seconds * NANOS_PER_SECOND + 123_456_789)
                .collect::<Vec<_>>();
            check::<TimestampNanosecondType>(zone, tz, &spans, &nanos);
        }
    }

    #[test]
    fn date_trunc_with_spans_reports_out_of_range_like_chrono_path() {
        let tz: Tz = "America/New_York".parse().unwrap();
        let spans = UtcOffsetSpans::new(&tz).unwrap();
        for granularity in [DatePart::Hour, DatePart::Day, DatePart::Year] {
            // Beyond the nanosecond range, and truncated below it.
            for value in [i64::MAX / 2, i64::MIN / 1_000_000_000] {
                let array = PrimitiveArray::<TimestampSecondType>::from(vec![value]);
                assert_eq!(
                    date_trunc_coarse_with_spans(&array, granularity, tz, &spans)
                        .unwrap_err()
                        .strip_backtrace(),
                    general_date_trunc(TimeUnit::Second, value, Some(tz), granularity)
                        .unwrap_err()
                        .strip_backtrace(),
                );
            }
            let array = PrimitiveArray::<TimestampNanosecondType>::from(vec![
                Some(i64::MIN + 1),
                None,
            ]);
            assert_eq!(
                date_trunc_coarse_with_spans(&array, granularity, tz, &spans)
                    .map_err(|e| e.strip_backtrace()),
                general_date_trunc(
                    TimeUnit::Nanosecond,
                    i64::MIN + 1,
                    Some(tz),
                    granularity
                )
                .map(|_| array.clone())
                .map_err(|e| e.strip_backtrace()),
            );
        }
    }

    #[test]
    fn output_ordering_respects_timestamp_timezone() {
        let precision_value = ScalarValue::Utf8(Some("hour".into()));
        let precision = ExprProperties::new_unknown()
            .with_order(SortProperties::Singleton)
            .with_range(
                Interval::try_new(precision_value.clone(), precision_value).unwrap(),
            );
        let ordered = SortProperties::Ordered(SortOptions::default());
        let date_value = |data_type| {
            ExprProperties::new_unknown()
                .with_order(ordered)
                .with_range(Interval::make_unbounded(&data_type).unwrap())
        };
        let function = DateTruncFunc::new();

        let timestamp = date_value(DataType::Timestamp(TimeUnit::Second, None));
        assert_eq!(
            function
                .output_ordering(&[precision.clone(), timestamp])
                .unwrap(),
            ordered
        );
        let timestamp_with_timezone = date_value(DataType::Timestamp(
            TimeUnit::Second,
            Some("America/Goose_Bay".into()),
        ));
        assert_eq!(
            function
                .output_ordering(&[precision.clone(), timestamp_with_timezone])
                .unwrap(),
            SortProperties::Unordered
        );
        let unknown = ExprProperties::new_unknown().with_order(ordered);
        assert_eq!(
            function.output_ordering(&[precision, unknown]).unwrap(),
            SortProperties::Unordered
        );
    }

    #[test]
    fn output_ordering_with_timezone_depends_on_granularity() {
        let constant = |value: ScalarValue| {
            ExprProperties::new_unknown()
                .with_order(SortProperties::Singleton)
                .with_range(Interval::try_new(value.clone(), value).unwrap())
        };
        let ordered = SortProperties::Ordered(SortOptions::default());
        let function = DateTruncFunc::new();
        let output_ordering = |precision: ExprProperties, unit| {
            let data_type = DataType::Timestamp(unit, Some("America/Goose_Bay".into()));
            let timestamp = ExprProperties::new_unknown()
                .with_order(ordered)
                .with_range(Interval::make_unbounded(&data_type).unwrap());
            function.output_ordering(&[precision, timestamp]).unwrap()
        };

        for unit in [
            TimeUnit::Second,
            TimeUnit::Millisecond,
            TimeUnit::Microsecond,
            TimeUnit::Nanosecond,
        ] {
            for granularity in ["microsecond", "millisecond", "second", "minute"] {
                assert_eq!(
                    output_ordering(constant(ScalarValue::from(granularity)), unit),
                    ordered,
                    "{granularity} {unit:?}"
                );
            }
            for granularity in ["hour", "day", "week", "month", "quarter", "year"] {
                assert_eq!(
                    output_ordering(constant(ScalarValue::from(granularity)), unit),
                    SortProperties::Unordered,
                    "{granularity} {unit:?}"
                );
            }
        }

        for precision in [
            ScalarValue::Utf8(Some("MINUTE".into())),
            ScalarValue::Utf8View(Some("minute".into())),
            ScalarValue::LargeUtf8(Some("minute".into())),
        ] {
            assert_eq!(
                output_ordering(constant(precision), TimeUnit::Nanosecond),
                ordered
            );
        }

        // A constant whose value is not known, such as a column that holds a
        // single value, may name any granularity.
        let unknown_constant = ExprProperties::new_unknown()
            .with_order(SortProperties::Singleton)
            .with_range(Interval::make_unbounded(&DataType::Utf8).unwrap());
        assert_eq!(
            output_ordering(unknown_constant, TimeUnit::Nanosecond),
            SortProperties::Unordered
        );
        assert_eq!(
            output_ordering(
                constant(ScalarValue::from("not a granularity")),
                TimeUnit::Nanosecond
            ),
            SortProperties::Unordered
        );
    }

    #[test]
    fn range_key_locality_analysis_requires_timezone_less_timestamp() {
        let date_trunc = DateTruncFunc::new();

        assert!(date_trunc.supports_range_key_locality_analysis(
            &[
                DataType::Utf8,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ],
            &[None, None],
        ));
        assert!(!date_trunc.supports_range_key_locality_analysis(
            &[
                DataType::Utf8,
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            ],
            &[None, None],
        ));
        assert!(!date_trunc.supports_range_key_locality_analysis(
            &[
                DataType::Int64,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ],
            &[None, None],
        ));
        assert!(
            !date_trunc.supports_range_key_locality_analysis(&[DataType::Utf8], &[None])
        );
    }

    fn invoke_date_trunc(
        granularity: &str,
        timestamp: ColumnarValue,
        timestamp_type: DataType,
        number_rows: usize,
    ) -> datafusion_common::Result<ColumnarValue> {
        DateTruncFunc::new().invoke_with_args(ScalarFunctionArgs {
            args: vec![ScalarValue::from(granularity).into(), timestamp],
            arg_fields: vec![
                Field::new("granularity", DataType::Utf8, false).into(),
                Field::new("timestamp", timestamp_type.clone(), true).into(),
            ],
            number_rows,
            return_field: Field::new("date_trunc", timestamp_type, true).into(),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    fn assert_timezone_less_date_trunc_preserves_nullness<T: ArrowTimestampType>() {
        let input = PrimitiveArray::<T>::from_iter([Some(0), None]);
        let timestamp_type = DataType::Timestamp(T::UNIT, None);

        for granularity in [
            "microsecond",
            "millisecond",
            "second",
            "minute",
            "hour",
            "day",
            "week",
            "month",
            "quarter",
            "year",
        ] {
            let output = invoke_date_trunc(
                granularity,
                ColumnarValue::Array(Arc::new(input.clone())),
                timestamp_type.clone(),
                input.len(),
            )
            .unwrap();
            let ColumnarValue::Array(output) = output else {
                panic!("expected array output")
            };

            assert_eq!(
                input.nulls(),
                output.nulls(),
                "{granularity} must preserve nullness for {:?}",
                T::UNIT
            );
        }
    }

    /// Verifies the exact null contract required by
    /// [`ScalarUDFImpl::supports_range_key_locality_analysis`] across every
    /// supported granularity and timezone-less timestamp unit. Ordering metadata
    /// and concrete range-split separation are tested separately.
    #[test]
    fn timezone_less_date_trunc_preserves_nullness() {
        assert_timezone_less_date_trunc_preserves_nullness::<TimestampSecondType>();
        assert_timezone_less_date_trunc_preserves_nullness::<TimestampMillisecondType>();
        assert_timezone_less_date_trunc_preserves_nullness::<TimestampMicrosecondType>();
        assert_timezone_less_date_trunc_preserves_nullness::<TimestampNanosecondType>();
    }

    #[test]
    fn date_trunc_test() {
        let cases = vec![
            (
                "2020-09-08T13:42:29.190855Z",
                "second",
                "2020-09-08T13:42:29.000000Z",
            ),
            (
                "2020-09-08T13:42:29.190855Z",
                "minute",
                "2020-09-08T13:42:00.000000Z",
            ),
            (
                "2020-09-08T13:42:29.190855Z",
                "hour",
                "2020-09-08T13:00:00.000000Z",
            ),
            (
                "2020-09-08T13:42:29.190855Z",
                "day",
                "2020-09-08T00:00:00.000000Z",
            ),
            (
                "2020-09-08T13:42:29.190855Z",
                "week",
                "2020-09-07T00:00:00.000000Z",
            ),
            (
                "2020-09-08T13:42:29.190855Z",
                "month",
                "2020-09-01T00:00:00.000000Z",
            ),
            (
                "2020-09-08T13:42:29.190855Z",
                "year",
                "2020-01-01T00:00:00.000000Z",
            ),
            // week
            (
                "2021-01-01T13:42:29.190855Z",
                "week",
                "2020-12-28T00:00:00.000000Z",
            ),
            (
                "2020-01-01T13:42:29.190855Z",
                "week",
                "2019-12-30T00:00:00.000000Z",
            ),
            // quarter
            (
                "2020-01-01T13:42:29.190855Z",
                "quarter",
                "2020-01-01T00:00:00.000000Z",
            ),
            (
                "2020-02-01T13:42:29.190855Z",
                "quarter",
                "2020-01-01T00:00:00.000000Z",
            ),
            (
                "2020-03-01T13:42:29.190855Z",
                "quarter",
                "2020-01-01T00:00:00.000000Z",
            ),
            (
                "2020-04-01T13:42:29.190855Z",
                "quarter",
                "2020-04-01T00:00:00.000000Z",
            ),
            (
                "2020-08-01T13:42:29.190855Z",
                "quarter",
                "2020-07-01T00:00:00.000000Z",
            ),
            (
                "2020-11-01T13:42:29.190855Z",
                "quarter",
                "2020-10-01T00:00:00.000000Z",
            ),
            (
                "2020-12-01T13:42:29.190855Z",
                "quarter",
                "2020-10-01T00:00:00.000000Z",
            ),
        ];

        for (original, granularity, expected) in &cases {
            let left = string_to_timestamp_nanos(original).unwrap();
            let right = string_to_timestamp_nanos(expected).unwrap();
            let granularity_enum = parse_granularity(granularity).unwrap();
            let result = date_trunc_coarse(granularity_enum, left, None).unwrap();
            assert_eq!(result, right, "{original} = {expected}");
        }
    }

    #[test]
    fn date_trunc_out_of_range_lower_bound_returns_error() {
        let timestamp = string_to_timestamp_nanos("1677-09-22T00:00:00Z").unwrap();
        let err = date_trunc_coarse(DatePart::Year, timestamp, None)
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("out of range after truncating to year"),
            "{err}"
        );
    }

    #[test]
    fn test_date_trunc_timezones() {
        let cases = [
            (
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T01:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T03:00:00Z",
                    "2020-09-08T04:00:00Z",
                ],
                Some("+00".into()),
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T01:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T03:00:00Z",
                    "2020-09-08T04:00:00Z",
                ],
                None,
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T00:00:00Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T01:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T03:00:00Z",
                    "2020-09-08T04:00:00Z",
                ],
                Some("-02".into()),
                vec![
                    "2020-09-07T02:00:00Z",
                    "2020-09-07T02:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T02:00:00Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:00:00+05",
                    "2020-09-08T01:00:00+05",
                    "2020-09-08T02:00:00+05",
                    "2020-09-08T03:00:00+05",
                    "2020-09-08T04:00:00+05",
                ],
                Some("+05".into()),
                vec![
                    "2020-09-08T00:00:00+05",
                    "2020-09-08T00:00:00+05",
                    "2020-09-08T00:00:00+05",
                    "2020-09-08T00:00:00+05",
                    "2020-09-08T00:00:00+05",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:00:00+08",
                    "2020-09-08T01:00:00+08",
                    "2020-09-08T02:00:00+08",
                    "2020-09-08T03:00:00+08",
                    "2020-09-08T04:00:00+08",
                ],
                Some("+08".into()),
                vec![
                    "2020-09-08T00:00:00+08",
                    "2020-09-08T00:00:00+08",
                    "2020-09-08T00:00:00+08",
                    "2020-09-08T00:00:00+08",
                    "2020-09-08T00:00:00+08",
                ],
            ),
            (
                vec![
                    "2024-10-26T23:00:00Z",
                    "2024-10-27T00:00:00Z",
                    "2024-10-27T01:00:00Z",
                    "2024-10-27T02:00:00Z",
                ],
                Some("Europe/Berlin".into()),
                vec![
                    "2024-10-27T00:00:00+02",
                    "2024-10-27T00:00:00+02",
                    "2024-10-27T00:00:00+02",
                    "2024-10-27T00:00:00+02",
                ],
            ),
            (
                vec![
                    "2018-02-18T00:00:00Z",
                    "2018-02-18T01:00:00Z",
                    "2018-02-18T02:00:00Z",
                    "2018-02-18T03:00:00Z",
                    "2018-11-04T01:00:00Z",
                    "2018-11-04T02:00:00Z",
                    "2018-11-04T03:00:00Z",
                    "2018-11-04T04:00:00Z",
                ],
                Some("America/Sao_Paulo".into()),
                vec![
                    "2018-02-17T00:00:00-02",
                    "2018-02-17T00:00:00-02",
                    "2018-02-17T00:00:00-02",
                    "2018-02-18T00:00:00-03",
                    "2018-11-03T00:00:00-03",
                    "2018-11-03T00:00:00-03",
                    "2018-11-04T01:00:00-02",
                    "2018-11-04T01:00:00-02",
                ],
            ),
        ];

        for (original, tz_opt, expected) in &cases {
            let input = original
                .iter()
                .map(|s| Some(string_to_timestamp_nanos(s).unwrap()))
                .collect::<TimestampNanosecondArray>()
                .with_timezone_opt(tz_opt.clone());
            let right = expected
                .iter()
                .map(|s| Some(string_to_timestamp_nanos(s).unwrap()))
                .collect::<TimestampNanosecondArray>()
                .with_timezone_opt(tz_opt.clone());
            let batch_len = input.len();
            let arg_fields = vec![
                Field::new("a", DataType::Utf8, false).into(),
                Field::new("b", input.data_type().clone(), false).into(),
            ];
            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Scalar(ScalarValue::from("day")),
                    ColumnarValue::Array(Arc::new(input)),
                ],
                arg_fields,
                number_rows: batch_len,
                return_field: Field::new(
                    "f",
                    DataType::Timestamp(TimeUnit::Nanosecond, tz_opt.clone()),
                    true,
                )
                .into(),
                config_options: Arc::new(ConfigOptions::default()),
            };
            let result = DateTruncFunc::new().invoke_with_args(args).unwrap();
            if let ColumnarValue::Array(result) = result {
                assert_eq!(
                    result.data_type(),
                    &DataType::Timestamp(TimeUnit::Nanosecond, tz_opt.clone())
                );
                let left = as_primitive_array::<TimestampNanosecondType>(&result);
                assert_eq!(left, &right);
            } else {
                panic!("unexpected column type");
            }
        }
    }

    #[test]
    fn test_date_trunc_hour_timezones() {
        let cases = [
            (
                vec![
                    "2020-09-08T00:30:00Z",
                    "2020-09-08T01:30:00Z",
                    "2020-09-08T02:30:00Z",
                    "2020-09-08T03:30:00Z",
                    "2020-09-08T04:30:00Z",
                ],
                Some("+00".into()),
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T01:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T03:00:00Z",
                    "2020-09-08T04:00:00Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:30:00Z",
                    "2020-09-08T01:30:00Z",
                    "2020-09-08T02:30:00Z",
                    "2020-09-08T03:30:00Z",
                    "2020-09-08T04:30:00Z",
                ],
                None,
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T01:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T03:00:00Z",
                    "2020-09-08T04:00:00Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:30:00Z",
                    "2020-09-08T01:30:00Z",
                    "2020-09-08T02:30:00Z",
                    "2020-09-08T03:30:00Z",
                    "2020-09-08T04:30:00Z",
                ],
                Some("-02".into()),
                vec![
                    "2020-09-08T00:00:00Z",
                    "2020-09-08T01:00:00Z",
                    "2020-09-08T02:00:00Z",
                    "2020-09-08T03:00:00Z",
                    "2020-09-08T04:00:00Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:30:00+05",
                    "2020-09-08T01:30:00+05",
                    "2020-09-08T02:30:00+05",
                    "2020-09-08T03:30:00+05",
                    "2020-09-08T04:30:00+05",
                ],
                Some("+05".into()),
                vec![
                    "2020-09-08T00:00:00+05",
                    "2020-09-08T01:00:00+05",
                    "2020-09-08T02:00:00+05",
                    "2020-09-08T03:00:00+05",
                    "2020-09-08T04:00:00+05",
                ],
            ),
            (
                vec![
                    "2020-09-08T00:30:00+08",
                    "2020-09-08T01:30:00+08",
                    "2020-09-08T02:30:00+08",
                    "2020-09-08T03:30:00+08",
                    "2020-09-08T04:30:00+08",
                ],
                Some("+08".into()),
                vec![
                    "2020-09-08T00:00:00+08",
                    "2020-09-08T01:00:00+08",
                    "2020-09-08T02:00:00+08",
                    "2020-09-08T03:00:00+08",
                    "2020-09-08T04:00:00+08",
                ],
            ),
            (
                vec![
                    "2024-10-26T23:30:00Z",
                    "2024-10-27T00:30:00Z",
                    "2024-10-27T01:30:00Z",
                    "2024-10-27T02:30:00Z",
                ],
                Some("Europe/Berlin".into()),
                vec![
                    "2024-10-27T01:00:00+02",
                    "2024-10-27T02:00:00+02",
                    "2024-10-27T02:00:00+01",
                    "2024-10-27T03:00:00+01",
                ],
            ),
            (
                vec![
                    "2018-02-18T00:30:00Z",
                    "2018-02-18T01:30:00Z",
                    "2018-02-18T02:30:00Z",
                    "2018-02-18T03:30:00Z",
                    "2018-11-04T01:00:00Z",
                    "2018-11-04T02:00:00Z",
                    "2018-11-04T03:00:00Z",
                    "2018-11-04T04:00:00Z",
                ],
                Some("America/Sao_Paulo".into()),
                vec![
                    "2018-02-17T22:00:00-02",
                    "2018-02-17T23:00:00-02",
                    "2018-02-17T23:00:00-03",
                    "2018-02-18T00:00:00-03",
                    "2018-11-03T22:00:00-03",
                    "2018-11-03T23:00:00-03",
                    "2018-11-04T01:00:00-02",
                    "2018-11-04T02:00:00-02",
                ],
            ),
            (
                vec![
                    "2024-10-26T23:30:00Z",
                    "2024-10-27T00:30:00Z",
                    "2024-10-27T01:30:00Z",
                    "2024-10-27T02:30:00Z",
                ],
                Some("Asia/Kathmandu".into()), // UTC+5:45
                vec![
                    "2024-10-27T05:00:00+05:45",
                    "2024-10-27T06:00:00+05:45",
                    "2024-10-27T07:00:00+05:45",
                    "2024-10-27T08:00:00+05:45",
                ],
            ),
        ];

        for (original, tz_opt, expected) in &cases {
            let input = original
                .iter()
                .map(|s| Some(string_to_timestamp_nanos(s).unwrap()))
                .collect::<TimestampNanosecondArray>()
                .with_timezone_opt(tz_opt.clone());
            let right = expected
                .iter()
                .map(|s| Some(string_to_timestamp_nanos(s).unwrap()))
                .collect::<TimestampNanosecondArray>()
                .with_timezone_opt(tz_opt.clone());
            let batch_len = input.len();
            let arg_fields = vec![
                Field::new("a", DataType::Utf8, false).into(),
                Field::new("b", input.data_type().clone(), false).into(),
            ];
            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Scalar(ScalarValue::from("hour")),
                    ColumnarValue::Array(Arc::new(input)),
                ],
                arg_fields,
                number_rows: batch_len,
                return_field: Field::new(
                    "f",
                    DataType::Timestamp(TimeUnit::Nanosecond, tz_opt.clone()),
                    true,
                )
                .into(),
                config_options: Arc::new(ConfigOptions::default()),
            };
            let result = DateTruncFunc::new().invoke_with_args(args).unwrap();
            if let ColumnarValue::Array(result) = result {
                assert_eq!(
                    result.data_type(),
                    &DataType::Timestamp(TimeUnit::Nanosecond, tz_opt.clone())
                );
                let left = as_primitive_array::<TimestampNanosecondType>(&result);
                assert_eq!(left, &right);
            } else {
                panic!("unexpected column type");
            }
        }
    }

    #[test]
    fn scalar_fine_granularity_floors_negative_timestamps() {
        for (unit, value, granularity, expected) in [
            (TimeUnit::Microsecond, -999, DatePart::Millisecond, -1_000),
            (TimeUnit::Nanosecond, -999, DatePart::Microsecond, -1_000),
            (
                TimeUnit::Nanosecond,
                -999_999,
                DatePart::Millisecond,
                -1_000_000,
            ),
        ] {
            assert_eq!(
                general_date_trunc(unit, value, None, granularity).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn scalar_fine_granularity_rejects_underflow() {
        for granularity in [DatePart::Microsecond, DatePart::Millisecond] {
            assert!(
                general_date_trunc(TimeUnit::Nanosecond, i64::MIN, None, granularity,)
                    .is_err()
            );
        }
    }

    /// Evaluates `date_trunc(granularity, value)` once on a scalar and once on a
    /// one-row column holding the same value.
    fn date_trunc_scalar_and_array(
        granularity: &str,
        value: ScalarValue,
    ) -> (
        datafusion_common::Result<ScalarValue>,
        datafusion_common::Result<ScalarValue>,
    ) {
        let invoke = |arg: ColumnarValue| {
            let data_type = value.data_type();
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Scalar(ScalarValue::from(granularity)), arg],
                arg_fields: vec![
                    Field::new("a", DataType::Utf8, false).into(),
                    Field::new("b", data_type.clone(), true).into(),
                ],
                number_rows: 1,
                return_field: Field::new("f", data_type, true).into(),
                config_options: Arc::new(ConfigOptions::default()),
            };
            match DateTruncFunc::new().invoke_with_args(args)? {
                ColumnarValue::Scalar(result) => Ok(result),
                ColumnarValue::Array(result) => ScalarValue::try_from_array(&result, 0),
            }
        };
        (
            invoke(ColumnarValue::Scalar(value.clone())),
            invoke(ColumnarValue::Array(value.to_array().unwrap())),
        )
    }

    /// A timestamp beyond the nanosecond range is truncated the same way as a
    /// scalar and as a column: neither converts it to nanoseconds first.
    #[test]
    fn scalar_and_array_accept_timestamps_beyond_nanosecond_range() {
        // 2286-11-20T17:46:40, after the last nanosecond timestamp in 2262
        let seconds = 10_000_000_000;
        let utc: Option<Arc<str>> = Some("UTC".into());
        let cases = [
            // Seconds, truncated to a minute, an hour and a day
            (
                ScalarValue::TimestampSecond(Some(seconds + 59), None),
                "minute",
            ),
            (
                ScalarValue::TimestampSecond(Some(seconds + 1), None),
                "hour",
            ),
            (ScalarValue::TimestampSecond(Some(seconds + 1), None), "day"),
            // The granularity is the input's own unit
            (ScalarValue::TimestampSecond(Some(seconds), None), "second"),
            // With a time zone
            (
                ScalarValue::TimestampSecond(Some(seconds + 59), utc.clone()),
                "minute",
            ),
            // Milliseconds and microseconds, truncated to a coarser unit
            (
                ScalarValue::TimestampMillisecond(Some(seconds * 1_000 + 999), None),
                "second",
            ),
            (
                ScalarValue::TimestampMicrosecond(Some(seconds * 1_000_000 + 999), None),
                "millisecond",
            ),
            // Before the epoch, with a time zone
            (
                ScalarValue::TimestampMicrosecond(Some(-seconds * 1_000_000 - 1), utc),
                "second",
            ),
        ];
        for (value, granularity) in cases {
            let (scalar, array) = date_trunc_scalar_and_array(granularity, value.clone());
            let scalar = scalar.unwrap_or_else(|e| {
                panic!("scalar date_trunc('{granularity}', {value:?}) failed: {e}")
            });
            assert_eq!(
                scalar,
                array.unwrap(),
                "date_trunc('{granularity}', {value:?})"
            );
        }

        // `date_trunc('second', to_timestamp_seconds(10000000000))` returns its input
        // rather than an out of range error.
        // See <https://github.com/apache/datafusion/issues/25432>.
        let (scalar, _) = date_trunc_scalar_and_array(
            "second",
            ScalarValue::TimestampSecond(Some(seconds), None),
        );
        assert_eq!(
            scalar.unwrap(),
            ScalarValue::TimestampSecond(Some(seconds), None)
        );
    }

    /// The scalar fast path shares the same underflow check as the array
    /// path: truncating a value within one unit of `i64::MIN` to a coarser
    /// granularity in its own unit must error rather than wrap around.
    #[test]
    fn scalar_and_array_reject_fine_granularity_underflow() {
        let (scalar, array) = date_trunc_scalar_and_array(
            "minute",
            ScalarValue::TimestampSecond(Some(i64::MIN), None),
        );
        assert!(scalar.is_err(), "expected scalar path to reject underflow");
        assert!(array.is_err(), "expected array path to reject underflow");
    }

    fn assert_fine_granularity_underflow<T: ArrowTimestampType>(
        array: PrimitiveArray<T>,
        granularity: DatePart,
    ) {
        let error =
            general_date_trunc_array_fine_granularity(T::UNIT, &array, granularity, None)
                .unwrap_err();
        assert!(
            error
                .strip_backtrace()
                .contains("Timestamp -9223372036854775808 out of range"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_date_trunc_fine_granularity_underflow_for_each_timestamp_unit() {
        assert_fine_granularity_underflow(
            TimestampSecondArray::from(vec![i64::MIN]),
            DatePart::Minute,
        );
        assert_fine_granularity_underflow(
            TimestampMillisecondArray::from(vec![i64::MIN]),
            DatePart::Second,
        );
        assert_fine_granularity_underflow(
            TimestampMicrosecondArray::from(vec![i64::MIN]),
            DatePart::Millisecond,
        );
        assert_fine_granularity_underflow(
            TimestampNanosecondArray::from(vec![i64::MIN]),
            DatePart::Microsecond,
        );
    }

    #[test]
    fn test_date_trunc_fine_granularity_minimum_safe_input() {
        // The boundary below i64::MIN is unrepresentable. Inputs become safe
        // at the next microsecond boundary.
        let distance_to_next_boundary =
            NANOS_PER_MICROSECOND - i64::MIN.rem_euclid(NANOS_PER_MICROSECOND);
        let minimum_safe_input = i64::MIN + distance_to_next_boundary;
        let unsafe_input = TimestampNanosecondArray::from(vec![minimum_safe_input - 1]);
        assert!(
            general_date_trunc_array_fine_granularity(
                TimeUnit::Nanosecond,
                &unsafe_input,
                DatePart::Microsecond,
                None,
            )
            .is_err()
        );

        let input = TimestampNanosecondArray::from(vec![
            Some(minimum_safe_input),
            Some(minimum_safe_input + 1),
            None,
        ]);
        let result = general_date_trunc_array_fine_granularity(
            TimeUnit::Nanosecond,
            &input,
            DatePart::Microsecond,
            None,
        )
        .unwrap();
        let result = as_primitive_array::<TimestampNanosecondType>(&result);
        let expected = TimestampNanosecondArray::from(vec![
            Some(minimum_safe_input),
            Some(minimum_safe_input),
            None,
        ]);
        assert_eq!(result, &expected);
    }

    #[test]
    fn test_date_trunc_fine_granularity_ignores_null_slot_values() {
        // Physical values behind null slots are arbitrary. An unsafe value in
        // a null slot may trigger the checked fallback, but must not cause an
        // error or alter the null bitmap.
        let input = TimestampNanosecondArray::new(
            vec![i64::MIN, 1].into(),
            Some(NullBuffer::from(vec![false, true])),
        );
        let result = general_date_trunc_array_fine_granularity(
            TimeUnit::Nanosecond,
            &input,
            DatePart::Microsecond,
            None,
        )
        .unwrap();
        let result = as_primitive_array::<TimestampNanosecondType>(&result);
        let expected = TimestampNanosecondArray::from(vec![None, Some(0)]);
        assert_eq!(result, &expected);
    }

    #[test]
    fn test_date_trunc_fine_granularity_timezones() {
        let cases = [
            // Test "second" granularity
            (
                vec![
                    "2020-09-08T13:42:29.190855Z",
                    "2020-09-08T13:42:30.500000Z",
                    "2020-09-08T13:42:31.999999Z",
                ],
                Some("+00".into()),
                "second",
                vec![
                    "2020-09-08T13:42:29.000000Z",
                    "2020-09-08T13:42:30.000000Z",
                    "2020-09-08T13:42:31.000000Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T13:42:29.190855+05",
                    "2020-09-08T13:42:30.500000+05",
                    "2020-09-08T13:42:31.999999+05",
                ],
                Some("+05".into()),
                "second",
                vec![
                    "2020-09-08T13:42:29.000000+05",
                    "2020-09-08T13:42:30.000000+05",
                    "2020-09-08T13:42:31.000000+05",
                ],
            ),
            (
                vec![
                    "2020-09-08T13:42:29.190855Z",
                    "2020-09-08T13:42:30.500000Z",
                    "2020-09-08T13:42:31.999999Z",
                ],
                Some("Europe/Berlin".into()),
                "second",
                vec![
                    "2020-09-08T13:42:29.000000Z",
                    "2020-09-08T13:42:30.000000Z",
                    "2020-09-08T13:42:31.000000Z",
                ],
            ),
            // Test "minute" granularity
            (
                vec![
                    "2020-09-08T13:42:29.190855Z",
                    "2020-09-08T13:43:30.500000Z",
                    "2020-09-08T13:44:31.999999Z",
                ],
                Some("+00".into()),
                "minute",
                vec![
                    "2020-09-08T13:42:00.000000Z",
                    "2020-09-08T13:43:00.000000Z",
                    "2020-09-08T13:44:00.000000Z",
                ],
            ),
            (
                vec![
                    "2020-09-08T13:42:29.190855+08",
                    "2020-09-08T13:43:30.500000+08",
                    "2020-09-08T13:44:31.999999+08",
                ],
                Some("+08".into()),
                "minute",
                vec![
                    "2020-09-08T13:42:00.000000+08",
                    "2020-09-08T13:43:00.000000+08",
                    "2020-09-08T13:44:00.000000+08",
                ],
            ),
            (
                vec![
                    "2020-09-08T13:42:29.190855Z",
                    "2020-09-08T13:43:30.500000Z",
                    "2020-09-08T13:44:31.999999Z",
                ],
                Some("America/Sao_Paulo".into()),
                "minute",
                vec![
                    "2020-09-08T13:42:00.000000Z",
                    "2020-09-08T13:43:00.000000Z",
                    "2020-09-08T13:44:00.000000Z",
                ],
            ),
            // Test with None (no timezone)
            (
                vec![
                    "2020-09-08T13:42:29.190855Z",
                    "2020-09-08T13:43:30.500000Z",
                    "2020-09-08T13:44:31.999999Z",
                ],
                None,
                "minute",
                vec![
                    "2020-09-08T13:42:00.000000Z",
                    "2020-09-08T13:43:00.000000Z",
                    "2020-09-08T13:44:00.000000Z",
                ],
            ),
            // Test millisecond granularity
            (
                vec![
                    "2020-09-08T13:42:29.190855Z",
                    "2020-09-08T13:42:29.191999Z",
                    "2020-09-08T13:42:29.192500Z",
                ],
                Some("Asia/Kolkata".into()),
                "millisecond",
                vec![
                    "2020-09-08T19:12:29.190000+05:30",
                    "2020-09-08T19:12:29.191000+05:30",
                    "2020-09-08T19:12:29.192000+05:30",
                ],
            ),
        ];

        for (original, tz_opt, granularity, expected) in &cases {
            let input = original
                .iter()
                .map(|s| Some(string_to_timestamp_nanos(s).unwrap()))
                .collect::<TimestampNanosecondArray>()
                .with_timezone_opt(tz_opt.clone());
            let right = expected
                .iter()
                .map(|s| Some(string_to_timestamp_nanos(s).unwrap()))
                .collect::<TimestampNanosecondArray>()
                .with_timezone_opt(tz_opt.clone());
            let batch_len = input.len();
            let arg_fields = vec![
                Field::new("a", DataType::Utf8, false).into(),
                Field::new("b", input.data_type().clone(), false).into(),
            ];
            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Scalar(ScalarValue::from(*granularity)),
                    ColumnarValue::Array(Arc::new(input)),
                ],
                arg_fields,
                number_rows: batch_len,
                return_field: Field::new(
                    "f",
                    DataType::Timestamp(TimeUnit::Nanosecond, tz_opt.clone()),
                    true,
                )
                .into(),
                config_options: Arc::new(ConfigOptions::default()),
            };
            let result = DateTruncFunc::new().invoke_with_args(args).unwrap();
            if let ColumnarValue::Array(result) = result {
                assert_eq!(
                    result.data_type(),
                    &DataType::Timestamp(TimeUnit::Nanosecond, tz_opt.clone()),
                    "Failed for granularity: {granularity}, timezone: {tz_opt:?}"
                );
                let left = as_primitive_array::<TimestampNanosecondType>(&result);
                assert_eq!(
                    left, &right,
                    "Failed for granularity: {granularity}, timezone: {tz_opt:?}"
                );
            } else {
                panic!("unexpected column type");
            }
        }
    }
}
