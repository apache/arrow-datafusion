// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `lead` and `lag` window function implementations

use crate::utils::{get_scalar_value_from_args, get_signed_integer};
use arrow::array::{Array, PrimitiveArray, PrimitiveBuilder, UInt64Builder};
use arrow::compute::{interleave, take};
use arrow::datatypes::{
    FieldRef, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::arrow::array::ArrayRef;
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::arrow::datatypes::Field;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, arrow_datafusion_err, internal_err,
};
use datafusion_doc::window_doc_sections::DOC_SECTION_ANALYTICAL;
use datafusion_expr::{
    Documentation, LimitEffect, Literal, PartitionEvaluator, ReversedUDWF, Signature,
    TypeSignature, Volatility, WindowUDFImpl,
};
use datafusion_functions_window_common::expr::ExpressionArgs;
use datafusion_functions_window_common::field::WindowUDFFieldArgs;
use datafusion_functions_window_common::partition::PartitionEvaluatorArgs;
use datafusion_physical_expr::expressions;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use std::cmp::min;
use std::collections::VecDeque;
use std::hash::Hash;
use std::ops::Range;
use std::sync::{Arc, LazyLock};

get_or_init_udwf!(
    Lag,
    lag,
    lag_udwf,
    "Returns the row value that precedes the current row by a specified \
    offset within partition. If no such row exists, then returns the \
    default value.",
    WindowShift::lag
);
get_or_init_udwf!(
    Lead,
    lead,
    lead_udwf,
    "Returns the value from a row that follows the current row by a \
    specified offset within the partition. If no such row exists, then \
    returns the default value.",
    WindowShift::lead
);

/// Create an expression to represent the `lag` window function
///
/// returns value evaluated at the row that is offset rows before the current row within the partition;
/// if there is no such row, instead return default (which must be of the same type as value).
/// Both offset and default are evaluated with respect to the current row.
/// If omitted, offset defaults to 1 and default to null
pub fn lag(
    arg: datafusion_expr::Expr,
    shift_offset: Option<i64>,
    default_value: Option<ScalarValue>,
) -> datafusion_expr::Expr {
    let shift_offset_lit = shift_offset
        .map(|v| v.lit())
        .unwrap_or(ScalarValue::Null.lit());
    let default_lit = default_value.unwrap_or(ScalarValue::Null).lit();

    lag_udwf().call(vec![arg, shift_offset_lit, default_lit])
}

/// Create an expression to represent the `lead` window function
///
/// returns value evaluated at the row that is offset rows after the current row within the partition;
/// if there is no such row, instead return default (which must be of the same type as value).
/// Both offset and default are evaluated with respect to the current row.
/// If omitted, offset defaults to 1 and default to null
pub fn lead(
    arg: datafusion_expr::Expr,
    shift_offset: Option<i64>,
    default_value: Option<ScalarValue>,
) -> datafusion_expr::Expr {
    let shift_offset_lit = shift_offset
        .map(|v| v.lit())
        .unwrap_or(ScalarValue::Null.lit());
    let default_lit = default_value.unwrap_or(ScalarValue::Null).lit();

    lead_udwf().call(vec![arg, shift_offset_lit, default_lit])
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum WindowShiftKind {
    Lag,
    Lead,
}

impl WindowShiftKind {
    fn name(&self) -> &'static str {
        match self {
            WindowShiftKind::Lag => "lag",
            WindowShiftKind::Lead => "lead",
        }
    }

    /// In [`WindowShiftEvaluator`] a positive offset is used to signal
    /// computation of `lag()`. So here we negate the input offset
    /// value when computing `lead()`.
    fn shift_offset(&self, value: Option<i64>) -> i64 {
        match self {
            WindowShiftKind::Lag => value.unwrap_or(1),
            WindowShiftKind::Lead => value.map_or(-1, |v| v.wrapping_neg()),
        }
    }
}

/// window shift expression
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WindowShift {
    signature: Signature,
    kind: WindowShiftKind,
}

impl WindowShift {
    fn new(kind: WindowShiftKind) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Any(1),
                    TypeSignature::Any(2),
                    TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            )
            .with_parameter_names(vec![
                "expr".to_string(),
                "offset".to_string(),
                "default".to_string(),
            ])
            .expect("valid parameter names for lead/lag"),
            kind,
        }
    }

    pub fn lag() -> Self {
        Self::new(WindowShiftKind::Lag)
    }

    pub fn lead() -> Self {
        Self::new(WindowShiftKind::Lead)
    }

    pub fn kind(&self) -> &WindowShiftKind {
        &self.kind
    }
}

static LAG_DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| {
    Documentation::builder(DOC_SECTION_ANALYTICAL, "Returns value evaluated at the row that is offset rows before the \
            current row within the partition; if there is no such row, instead return default \
            (which must be of the same type as value).", "lag(expression, offset, default)")
        .with_argument("expression", "Expression to operate on")
        .with_argument("offset", "Integer. Specifies how many rows back \
        the value of expression should be retrieved. Defaults to 1.")
        .with_argument("default", "The default value if the offset is \
        not within the partition. Must be of the same type as expression.")
        .with_sql_example(r#"
```sql
-- Example usage of the lag window function:
SELECT employee_id,
    salary,
    lag(salary, 1, 0) OVER (ORDER BY employee_id) AS prev_salary
FROM employees;

+-------------+--------+-------------+
| employee_id | salary | prev_salary |
+-------------+--------+-------------+
| 1           | 30000  | 0           |
| 2           | 50000  | 30000       |
| 3           | 70000  | 50000       |
| 4           | 60000  | 70000       |
+-------------+--------+-------------+
```
"#)
        .build()
});

fn get_lag_doc() -> &'static Documentation {
    &LAG_DOCUMENTATION
}

static LEAD_DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| {
    Documentation::builder(DOC_SECTION_ANALYTICAL,
            "Returns value evaluated at the row that is offset rows after the \
            current row within the partition; if there is no such row, instead return default \
            (which must be of the same type as value).",
        "lead(expression, offset, default)")
        .with_argument("expression", "Expression to operate on")
        .with_argument("offset", "Integer. Specifies how many rows \
        forward the value of expression should be retrieved. Defaults to 1.")
        .with_argument("default", "The default value if the offset is \
        not within the partition. Must be of the same type as expression.")
        .with_sql_example(r#"
```sql
-- Example usage of lead window function:
SELECT
    employee_id,
    department,
    salary,
    lead(salary, 1, 0) OVER (PARTITION BY department ORDER BY salary) AS next_salary
FROM employees;

+-------------+-------------+--------+--------------+
| employee_id | department  | salary | next_salary  |
+-------------+-------------+--------+--------------+
| 1           | Sales       | 30000  | 50000        |
| 2           | Sales       | 50000  | 70000        |
| 3           | Sales       | 70000  | 0            |
| 4           | Engineering | 40000  | 60000        |
| 5           | Engineering | 60000  | 0            |
+-------------+-------------+--------+--------------+
```
"#)
        .build()
});

fn get_lead_doc() -> &'static Documentation {
    &LEAD_DOCUMENTATION
}

impl WindowUDFImpl for WindowShift {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// Handles the case where `NULL` expression is passed as an
    /// argument to `lead`/`lag`. The type is refined depending
    /// on the default value argument.
    ///
    /// For more details see: <https://github.com/apache/datafusion/issues/12717>
    fn expressions(&self, expr_args: ExpressionArgs) -> Vec<Arc<dyn PhysicalExpr>> {
        parse_expr(expr_args.input_exprs(), expr_args.input_fields())
            .into_iter()
            .collect::<Vec<_>>()
    }

    fn partition_evaluator(
        &self,
        partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let shift_offset =
            get_scalar_value_from_args(partition_evaluator_args.input_exprs(), 1)?
                .map(|v| get_signed_integer(&v))
                .map_or(Ok(None), |v| v.map(Some))
                .map(|n| self.kind.shift_offset(n))
                .map(|offset| {
                    if partition_evaluator_args.is_reversed() {
                        offset.wrapping_neg()
                    } else {
                        offset
                    }
                })?;
        let default_value = parse_default_value(
            partition_evaluator_args.input_exprs(),
            partition_evaluator_args.input_fields(),
        )?;

        Ok(Box::new(WindowShiftEvaluator {
            shift_offset,
            default_value,
            ignore_nulls: partition_evaluator_args.ignore_nulls(),
            non_null_offsets: VecDeque::new(),
        }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let return_field = parse_expr_field(field_args.input_fields())?;

        Ok(return_field
            .as_ref()
            .clone()
            .with_name(field_args.name())
            .into())
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        match self.kind {
            WindowShiftKind::Lag => ReversedUDWF::Reversed(lag_udwf()),
            WindowShiftKind::Lead => ReversedUDWF::Reversed(lead_udwf()),
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        match self.kind {
            WindowShiftKind::Lag => Some(get_lag_doc()),
            WindowShiftKind::Lead => Some(get_lead_doc()),
        }
    }

    fn limit_effect(&self, args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect {
        let amount = match args {
            [_, expr, ..] => {
                let Some(lit) = expr.downcast_ref::<expressions::Literal>() else {
                    return LimitEffect::Unknown;
                };
                let ScalarValue::Int64(Some(amount)) = lit.value() else {
                    return LimitEffect::Unknown; // we should only get int64 from the parser
                };
                *amount
            }
            [_] => 1,                         // default value
            _ => return LimitEffect::Unknown, // invalid arguments
        };
        let shift_offset = self.kind.shift_offset(Some(amount));
        if shift_offset < 0 {
            LimitEffect::Relative(offset_magnitude(shift_offset))
        } else {
            LimitEffect::None
        }
    }
}

/// When `lead`/`lag` is evaluated on a `NULL` expression we attempt to
/// refine it by matching it with the type of the default value.
///
/// For e.g. in `lead(NULL, 1, false)` the generic `ScalarValue::Null`
/// is refined into `ScalarValue::Boolean(None)`. Only the type is
/// refined, the expression value remains `NULL`.
///
/// When the window function is evaluated with `NULL` expression
/// this guarantees that the type matches with that of the default
/// value.
///
/// For more details see: <https://github.com/apache/datafusion/issues/12717>
fn parse_expr(
    input_exprs: &[Arc<dyn PhysicalExpr>],
    input_fields: &[FieldRef],
) -> Result<Arc<dyn PhysicalExpr>> {
    assert!(!input_exprs.is_empty());
    assert!(!input_fields.is_empty());

    let expr = Arc::clone(input_exprs.first().unwrap());
    let expr_field = input_fields.first().unwrap();

    // Handles the most common case where NULL is unexpected
    if !expr_field.data_type().is_null() {
        return Ok(expr);
    }

    let default_value = get_scalar_value_from_args(input_exprs, 2)?;
    default_value.map_or(Ok(expr), |value| {
        ScalarValue::try_from(&value.data_type())
            .map(|v| Arc::new(expressions::Literal::new(v)) as Arc<dyn PhysicalExpr>)
    })
}

static NULL_FIELD: LazyLock<FieldRef> =
    LazyLock::new(|| Field::new("value", DataType::Null, true).into());

/// Returns the field of the default value(if provided) when the
/// expression is `NULL`.
///
/// Otherwise, returns the expression field unchanged.
fn parse_expr_field(input_fields: &[FieldRef]) -> Result<FieldRef> {
    assert!(!input_fields.is_empty());
    let expr_field = input_fields.first().unwrap_or(&NULL_FIELD);

    // Handles the most common case where NULL is unexpected
    if !expr_field.data_type().is_null() {
        return Ok(expr_field.as_ref().clone().with_nullable(true).into());
    }

    let default_value_field = input_fields.get(2).unwrap_or(&NULL_FIELD);
    Ok(default_value_field
        .as_ref()
        .clone()
        .with_nullable(true)
        .into())
}

/// Handles type coercion and null value refinement for default value
/// argument depending on the data type of the input expression.
fn parse_default_value(
    input_exprs: &[Arc<dyn PhysicalExpr>],
    input_types: &[FieldRef],
) -> Result<ScalarValue> {
    let expr_field = parse_expr_field(input_types)?;
    let unparsed = get_scalar_value_from_args(input_exprs, 2)?;

    unparsed
        .filter(|v| !v.data_type().is_null())
        .map(|v| v.cast_to(expr_field.data_type()))
        .unwrap_or_else(|| ScalarValue::try_from(expr_field.data_type()))
}

#[derive(Debug)]
struct WindowShiftEvaluator {
    shift_offset: i64,
    default_value: ScalarValue,
    ignore_nulls: bool,
    // VecDeque contains offset values that between non-null entries
    non_null_offsets: VecDeque<usize>,
}

fn offset_magnitude(offset: i64) -> usize {
    let offset = offset.unsigned_abs();
    if offset > usize::MAX as u64 {
        usize::MAX
    } else {
        offset as usize
    }
}

enum ShiftIndexBuilder {
    Take(UInt64Builder),
    Interleave(Vec<(usize, usize)>),
}

impl ShiftIndexBuilder {
    fn new(capacity: usize, default_is_null: bool) -> Self {
        if default_is_null {
            Self::Take(UInt64Builder::with_capacity(capacity))
        } else {
            Self::Interleave(Vec::with_capacity(capacity))
        }
    }

    fn append_option(&mut self, index: Option<usize>) {
        match self {
            Self::Take(indices) => {
                indices.append_option(index.map(|index| index as u64));
            }
            Self::Interleave(indices) => {
                // `interleave` receives `[array, default]`.
                indices.push(index.map_or((1, 0), |index| (0, index)));
            }
        }
    }

    fn finish(
        self,
        array: &ArrayRef,
        default_value: &ScalarValue,
    ) -> Result<ArrayRef, DataFusionError> {
        match self {
            Self::Take(mut indices) => {
                let indices = indices.finish();
                take(array.as_ref(), &indices, None)
                    .map_err(|error| arrow_datafusion_err!(error))
            }
            Self::Interleave(indices) => {
                let default = default_value.to_array_of_size(1)?;
                interleave(&[array.as_ref(), default.as_ref()], &indices)
                    .map_err(|error| arrow_datafusion_err!(error))
            }
        }
    }
}

impl WindowShiftEvaluator {
    fn is_lag(&self) -> bool {
        // Mode is LAG, when shift_offset is positive
        self.shift_offset > 0
    }
}

// implement ignore null for evaluate_all
fn evaluate_all_with_ignore_null(
    array: &ArrayRef,
    offset: i64,
    default_value: &ScalarValue,
    is_lag: bool,
) -> Result<ArrayRef, DataFusionError> {
    if offset == 0 {
        return Ok(Arc::clone(array));
    }

    // Arrays without NULLs do not necessarily have a null bitmap.
    let Some(nulls) = array.nulls() else {
        return shift_with_default_value(array, offset, default_value);
    };

    let shift = offset_magnitude(offset);
    if shift >= array.len() {
        return default_value.to_array_of_size(array.len());
    }

    let mut indices = ShiftIndexBuilder::new(array.len(), default_value.is_null());
    if is_lag {
        let mut preceding = VecDeque::new();
        for index in 0..array.len() {
            let result_index = if preceding.len() == shift {
                preceding.front().copied()
            } else {
                None
            };
            indices.append_option(result_index);

            if nulls.is_valid(index) {
                if preceding.len() == shift {
                    preceding.pop_front();
                }
                preceding.push_back(index);
            }
        }
    } else {
        let mut following = VecDeque::new();
        let mut next_index = 0;
        for index in 0..array.len() {
            while following.front().is_some_and(|next| *next <= index) {
                following.pop_front();
            }
            next_index = next_index.max(index.saturating_add(1));
            while following.len() < shift && next_index < array.len() {
                if nulls.is_valid(next_index) {
                    following.push_back(next_index);
                }
                next_index += 1;
            }
            indices.append_option(following.get(shift - 1).copied());
        }
    }

    indices.finish(array, default_value)
}
// TODO: change the original arrow::compute::kernels::window::shift impl to support an optional default value
fn shift_with_default_value(
    array: &ArrayRef,
    offset: i64,
    default_value: &ScalarValue,
) -> Result<ArrayRef> {
    use datafusion_common::arrow::compute::concat;

    let value_len = array.len() as i64;
    if offset == 0 {
        Ok(Arc::clone(array))
    } else if offset == i64::MIN || offset.abs() >= value_len {
        default_value.to_array_of_size(value_len as usize)
    } else {
        let slice_offset = (-offset).clamp(0, value_len) as usize;
        let length = array.len() - offset.unsigned_abs() as usize;
        let slice = array.slice(slice_offset, length);

        // Generate array with remaining `null` items
        let nulls = offset.unsigned_abs() as usize;
        let default_values = default_value.to_array_of_size(nulls)?;

        // Concatenate both arrays, add nulls after if shift > 0 else before
        if offset > 0 {
            concat(&[default_values.as_ref(), slice.as_ref()])
                .map_err(|e| arrow_datafusion_err!(e))
        } else {
            concat(&[slice.as_ref(), default_values.as_ref()])
                .map_err(|e| arrow_datafusion_err!(e))
        }
    }
}

fn shift_timestamp_with_null_default(
    array: &ArrayRef,
    shift_offset: i64,
    output_range: Range<usize>,
) -> Result<ArrayRef> {
    let shift = offset_magnitude(shift_offset);
    macro_rules! shift_timestamp {
        ($timestamp_type:ty) => {{
            let Some(array) = array
                .as_any()
                .downcast_ref::<PrimitiveArray<$timestamp_type>>()
            else {
                return internal_err!(
                    "Failed to downcast {} for stateful LAG/LEAD evaluation",
                    array.data_type()
                );
            };
            let mut builder =
                PrimitiveBuilder::<$timestamp_type>::with_capacity(output_range.len())
                    .with_data_type(array.data_type().clone());
            for idx in output_range {
                let target = if shift_offset > 0 {
                    idx.checked_sub(shift)
                } else {
                    idx.checked_add(shift).filter(|idx| *idx < array.len())
                };
                if let Some(target) = target.filter(|idx| array.is_valid(*idx)) {
                    builder.append_value(array.value(target));
                } else {
                    builder.append_null();
                }
            }
            Ok(Arc::new(builder.finish()) as ArrayRef)
        }};
    }

    match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, Some(_)) => {
            shift_timestamp!(TimestampSecondType)
        }
        DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => {
            shift_timestamp!(TimestampMillisecondType)
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            shift_timestamp!(TimestampMicrosecondType)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => {
            shift_timestamp!(TimestampNanosecondType)
        }
        data_type => internal_err!(
            "Expected a timestamp with timezone for stateful LAG/LEAD evaluation, got {data_type}"
        ),
    }
}

impl PartitionEvaluator for WindowShiftEvaluator {
    fn get_range(&self, idx: usize, n_rows: usize) -> Result<Range<usize>> {
        let offset = offset_magnitude(self.shift_offset);

        if self.is_lag() {
            let start = if self.non_null_offsets.len() == offset {
                // How many rows needed previous than the current row to get necessary lag result
                let offset: usize = self.non_null_offsets.iter().sum();
                idx.saturating_sub(offset)
            } else if !self.ignore_nulls {
                idx.saturating_sub(offset)
            } else {
                0
            };
            let end = idx + 1;
            Ok(Range { start, end })
        } else {
            let end = if self.non_null_offsets.len() == offset {
                // How many rows needed further than the current row to get necessary lead result
                let offset: usize = self.non_null_offsets.iter().sum();
                min(idx.saturating_add(offset).saturating_add(1), n_rows)
            } else if !self.ignore_nulls {
                min(idx.saturating_add(offset), n_rows)
            } else {
                n_rows
            };
            Ok(Range { start: idx, end })
        }
    }

    fn is_causal(&self) -> bool {
        // Lagging windows are causal by definition:
        self.is_lag()
    }

    fn evaluate(
        &mut self,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> Result<ScalarValue> {
        let array = &values[0];
        let len = array.len();

        // LAG mode
        let i = if self.is_lag() {
            range
                .end
                .checked_sub(1)
                .and_then(|end| (end as i64).checked_sub(self.shift_offset))
                .and_then(|value| usize::try_from(value).ok())
        } else {
            // LEAD mode
            (range.start as i64)
                .checked_sub(self.shift_offset)
                .and_then(|value| usize::try_from(value).ok())
        };
        let mut idx: Option<usize> = i.filter(|i| *i < len);

        // LAG with IGNORE NULLS calculated as the current row index - offset, but only for non-NULL rows
        // If current row index points to NULL value the row is NOT counted
        if self.ignore_nulls && self.is_lag() {
            // LAG when NULLS are ignored.
            // Find the nonNULL row index that shifted by offset comparing to current row index
            let shift_offset = offset_magnitude(self.shift_offset);
            idx = if self.non_null_offsets.len() == shift_offset {
                let total_offset: usize = self.non_null_offsets.iter().sum();
                Some(range.end - 1 - total_offset)
            } else {
                None
            };

            // Keep track of offset values between non-null entries
            if array.is_valid(range.end - 1) {
                // Non-null add new offset
                self.non_null_offsets.push_back(1);
                if self.non_null_offsets.len() > shift_offset {
                    // WE do not need to keep track of more than `lag number of offset` values.
                    self.non_null_offsets.pop_front();
                }
            } else if !self.non_null_offsets.is_empty() {
                // Entry is null, increment offset value of the last entry.
                let end_idx = self.non_null_offsets.len() - 1;
                self.non_null_offsets[end_idx] += 1;
            }
        } else if self.ignore_nulls && !self.is_lag() {
            // LEAD when NULLS are ignored.
            // Stores the necessary non-null entry number further than the current row.
            let non_null_row_count = offset_magnitude(self.shift_offset);

            // Resume after the last cached non-null row, even when the cache is
            // non-empty but does not yet contain enough rows for this offset.
            let mut total_offset: usize = self.non_null_offsets.iter().sum();
            for next_idx in range.start + total_offset + 1..range.end {
                if self.non_null_offsets.len() == non_null_row_count {
                    break;
                }
                if array.is_valid(next_idx) {
                    let next_offset = next_idx - range.start;
                    self.non_null_offsets.push_back(next_offset - total_offset);
                    total_offset = next_offset;
                }
            }

            // Find the nonNULL row index that shifted by offset comparing to current row index
            idx = if self.non_null_offsets.len() >= non_null_row_count {
                Some(range.start + total_offset)
            } else {
                None
            };
            // Prune `self.non_null_offsets` from the start. so that at next iteration
            // start of the `self.non_null_offsets` matches with current row.
            if !self.non_null_offsets.is_empty() {
                self.non_null_offsets[0] -= 1;
                if self.non_null_offsets[0] == 0 {
                    // When offset is 0. Remove it.
                    self.non_null_offsets.pop_front();
                }
            }
        }

        // Set the default value if
        // - index is out of window bounds
        // OR
        // - ignore nulls mode and current value is null and is within window bounds
        // .unwrap() is safe here as there is a none check in front
        #[expect(clippy::unnecessary_unwrap)]
        if !(idx.is_none() || (self.ignore_nulls && array.is_null(idx.unwrap()))) {
            ScalarValue::try_from_array(array, idx.unwrap())
        } else {
            Ok(self.default_value.clone())
        }
    }

    fn evaluate_stateful_array(
        &self,
        values: &[ArrayRef],
        start_idx: usize,
        num_rows: usize,
        is_end: bool,
    ) -> Result<Option<(ArrayRef, Range<usize>)>> {
        let value = &values[0];
        debug_assert_eq!(value.len(), num_rows);
        debug_assert!(start_idx <= num_rows);
        if !matches!(value.data_type(), DataType::Timestamp(_, Some(_))) {
            return Ok(None);
        }

        let mut last_range = start_idx..start_idx;
        let shift = offset_magnitude(self.shift_offset);

        if shift == 0 {
            if start_idx < num_rows {
                last_range = num_rows - 1..num_rows;
            }
            if self.ignore_nulls && !self.default_value.is_null() {
                let mut indices = ShiftIndexBuilder::new(num_rows - start_idx, false);
                for idx in start_idx..num_rows {
                    indices.append_option(value.is_valid(idx).then_some(idx));
                }
                return Ok(Some((
                    indices.finish(value, &self.default_value)?,
                    last_range,
                )));
            }
            return Ok(Some((
                value.slice(start_idx, num_rows - start_idx),
                last_range,
            )));
        }

        if !self.ignore_nulls {
            let output_end = if self.is_lag() || is_end {
                num_rows
            } else {
                num_rows.saturating_sub(shift)
            };
            if start_idx < output_end {
                let idx = output_end - 1;
                last_range = if self.is_lag() {
                    idx.saturating_sub(shift)..idx + 1
                } else {
                    idx..min(idx.saturating_add(shift), num_rows)
                };
            }
            if self.default_value.is_null() {
                let output = shift_timestamp_with_null_default(
                    value,
                    self.shift_offset,
                    start_idx..output_end,
                )?;
                return Ok(Some((output, last_range)));
            }
        }

        let mut indices = ShiftIndexBuilder::new(
            num_rows.saturating_sub(start_idx),
            self.default_value.is_null(),
        );
        if !self.ignore_nulls && self.is_lag() {
            for idx in start_idx..num_rows {
                indices.append_option(idx.checked_sub(shift));
                last_range = idx.saturating_sub(shift)..idx + 1;
            }
        } else if !self.ignore_nulls {
            let output_end = if is_end {
                num_rows
            } else {
                num_rows.saturating_sub(shift)
            };
            for idx in start_idx..output_end {
                let target = idx.checked_add(shift).filter(|idx| *idx < num_rows);
                indices.append_option(target);
                last_range = idx..min(idx.saturating_add(shift), num_rows);
            }
        } else if self.is_lag() {
            let mut preceding = VecDeque::new();
            for idx in 0..start_idx {
                if value.is_valid(idx) {
                    if preceding.len() == shift {
                        preceding.pop_front();
                    }
                    preceding.push_back(idx);
                }
            }
            for idx in start_idx..num_rows {
                let target = if preceding.len() == shift {
                    preceding.front().copied()
                } else {
                    None
                };
                indices.append_option(target);
                last_range = target.unwrap_or(0)..idx + 1;

                if value.is_valid(idx) {
                    if preceding.len() == shift {
                        preceding.pop_front();
                    }
                    preceding.push_back(idx);
                }
            }
        } else {
            let mut following = VecDeque::new();
            let mut next_idx = start_idx.saturating_add(1);
            for idx in start_idx..num_rows {
                while following.front().is_some_and(|next| *next <= idx) {
                    following.pop_front();
                }
                next_idx = next_idx.max(idx.saturating_add(1));
                while following.len() < shift && next_idx < num_rows {
                    if value.is_valid(next_idx) {
                        following.push_back(next_idx);
                    }
                    next_idx += 1;
                }
                if following.len() < shift && !is_end {
                    break;
                }

                let target = following.get(shift - 1).copied();
                indices.append_option(target);
                last_range = idx..target.map_or(num_rows, |target| target + 1);
            }
        }

        Ok(Some((
            indices.finish(value, &self.default_value)?,
            last_range,
        )))
    }

    fn evaluate_all(
        &mut self,
        values: &[ArrayRef],
        _num_rows: usize,
    ) -> Result<ArrayRef> {
        // LEAD, LAG window functions take single column, values will have size 1
        let value = &values[0];
        if !self.ignore_nulls {
            shift_with_default_value(value, self.shift_offset, &self.default_value)
        } else {
            evaluate_all_with_ignore_null(
                value,
                self.shift_offset,
                &self.default_value,
                self.is_lag(),
            )
        }
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow::datatypes::Int8Type;
    use datafusion_common::cast::{as_dictionary_array, as_int32_array, as_string_array};
    use datafusion_physical_expr::expressions::{Column, Literal};

    fn test_i32_result(
        expr: WindowShift,
        partition_evaluator_args: PartitionEvaluatorArgs,
        expected: Int32Array,
    ) -> Result<()> {
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![1, -2, 3, -4, 5, -6, 7, 8]));
        let values = vec![arr];
        let num_rows = values.len();
        let result = expr
            .partition_evaluator(partition_evaluator_args)?
            .evaluate_all(&values, num_rows)?;
        let result = as_int32_array(&result)?;
        assert_eq!(expected, *result);
        Ok(())
    }

    #[test]
    fn lead_lag_get_range() -> Result<()> {
        // LAG(2)
        let lag_fn = WindowShiftEvaluator {
            shift_offset: 2,
            default_value: ScalarValue::Null,
            ignore_nulls: false,
            non_null_offsets: Default::default(),
        };
        assert_eq!(lag_fn.get_range(6, 10)?, Range { start: 4, end: 7 });
        assert_eq!(lag_fn.get_range(0, 10)?, Range { start: 0, end: 1 });

        // LAG(2 ignore nulls)
        let lag_fn = WindowShiftEvaluator {
            shift_offset: 2,
            default_value: ScalarValue::Null,
            ignore_nulls: true,
            // models data received [<Some>, <Some>, <Some>, NULL, <Some>, NULL, <current row>, ...]
            non_null_offsets: vec![2, 2].into(), // [1, 1, 2, 2] actually, just last 2 is used
        };
        assert_eq!(lag_fn.get_range(6, 10)?, Range { start: 2, end: 7 });

        // LEAD(2)
        let lead_fn = WindowShiftEvaluator {
            shift_offset: -2,
            default_value: ScalarValue::Null,
            ignore_nulls: false,
            non_null_offsets: Default::default(),
        };
        assert_eq!(lead_fn.get_range(6, 10)?, Range { start: 6, end: 8 });
        assert_eq!(lead_fn.get_range(9, 10)?, Range { start: 9, end: 10 });

        // LEAD(2 ignore nulls)
        let lead_fn = WindowShiftEvaluator {
            shift_offset: -2,
            default_value: ScalarValue::Null,
            ignore_nulls: true,
            // models data received [..., <current row>, NULL, <Some>, NULL, <Some>, ..]
            non_null_offsets: vec![2, 2].into(),
        };
        assert_eq!(lead_fn.get_range(4, 10)?, Range { start: 4, end: 9 });

        Ok(())
    }

    #[test]
    fn test_lead_window_shift() -> Result<()> {
        let expr = Arc::new(Column::new("c3", 0)) as Arc<dyn PhysicalExpr>;

        test_i32_result(
            WindowShift::lead(),
            PartitionEvaluatorArgs::new(
                &[expr],
                &[Field::new("f", DataType::Int32, true).into()],
                false,
                false,
            ),
            [
                Some(-2),
                Some(3),
                Some(-4),
                Some(5),
                Some(-6),
                Some(7),
                Some(8),
                None,
            ]
            .iter()
            .collect::<Int32Array>(),
        )
    }

    #[test]
    fn test_lag_window_shift() -> Result<()> {
        let expr = Arc::new(Column::new("c3", 0)) as Arc<dyn PhysicalExpr>;

        test_i32_result(
            WindowShift::lag(),
            PartitionEvaluatorArgs::new(
                &[expr],
                &[Field::new("f", DataType::Int32, true).into()],
                false,
                false,
            ),
            [
                None,
                Some(1),
                Some(-2),
                Some(3),
                Some(-4),
                Some(5),
                Some(-6),
                Some(7),
            ]
            .iter()
            .collect::<Int32Array>(),
        )
    }

    #[test]
    fn test_lag_with_default() -> Result<()> {
        let expr = Arc::new(Column::new("c3", 0)) as Arc<dyn PhysicalExpr>;
        let shift_offset =
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))) as Arc<dyn PhysicalExpr>;
        let default_value = Arc::new(Literal::new(ScalarValue::Int32(Some(100))))
            as Arc<dyn PhysicalExpr>;

        let input_exprs = &[expr, shift_offset, default_value];
        let input_fields = [DataType::Int32, DataType::Int32, DataType::Int32]
            .into_iter()
            .map(|d| Field::new("f", d, true))
            .map(Arc::new)
            .collect::<Vec<_>>();

        test_i32_result(
            WindowShift::lag(),
            PartitionEvaluatorArgs::new(input_exprs, &input_fields, false, false),
            [
                Some(100),
                Some(1),
                Some(-2),
                Some(3),
                Some(-4),
                Some(5),
                Some(-6),
                Some(7),
            ]
            .iter()
            .collect::<Int32Array>(),
        )
    }

    #[test]
    fn test_evaluate_all_with_ignore_null() -> Result<()> {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![
            None,
            Some(10),
            None,
            Some(20),
            Some(30),
            None,
        ]));

        let cases = [
            (
                1,
                ScalarValue::Int32(None),
                Int32Array::from(vec![
                    None,
                    None,
                    Some(10),
                    Some(10),
                    Some(20),
                    Some(30),
                ]),
            ),
            (
                -1,
                ScalarValue::Int32(None),
                Int32Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(20),
                    Some(30),
                    None,
                    None,
                ]),
            ),
            (
                2,
                ScalarValue::Int32(Some(-1)),
                Int32Array::from(vec![
                    Some(-1),
                    Some(-1),
                    Some(-1),
                    Some(-1),
                    Some(10),
                    Some(20),
                ]),
            ),
            (
                -2,
                ScalarValue::Int32(Some(-1)),
                Int32Array::from(vec![
                    Some(20),
                    Some(30),
                    Some(30),
                    Some(-1),
                    Some(-1),
                    Some(-1),
                ]),
            ),
            (
                0,
                ScalarValue::Int32(Some(-1)),
                Int32Array::from(vec![None, Some(10), None, Some(20), Some(30), None]),
            ),
        ];

        for (offset, default_value, expected) in cases {
            let actual = evaluate_all_with_ignore_null(
                &input,
                offset,
                &default_value,
                offset > 0,
            )?;
            assert_eq!(expected, *as_int32_array(&actual)?);
        }
        Ok(())
    }

    #[test]
    fn test_ignore_nulls_dictionary_with_bounded_keys() -> Result<()> {
        let keys =
            Int8Array::from_iter(std::iter::once(None).chain((0_i8..=127).map(Some)));
        let values =
            StringArray::from_iter_values((0..128).map(|index| format!("value-{index}")));
        let input: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(
            keys,
            Arc::new(values),
        )?);
        let default_value = ScalarValue::Dictionary(
            Box::new(DataType::Int8),
            Box::new(ScalarValue::Utf8(Some("default".to_string()))),
        );

        let actual = evaluate_all_with_ignore_null(&input, 1, &default_value, true)?;
        let actual = as_dictionary_array::<Int8Type>(actual.as_ref())?;
        let values = as_string_array(actual.values().as_ref())?;

        assert_eq!(actual.len(), 129);
        assert_eq!(values.len(), 128);
        for index in 0..2 {
            let key = actual.key(index).expect("non-null default");
            assert_eq!(values.value(key), "default");
        }
        for index in 2..actual.len() {
            let key = actual.key(index).expect("selected value");
            assert_eq!(values.value(key), format!("value-{}", index - 2));
        }
        Ok(())
    }

    #[test]
    fn test_ignore_nulls_without_null_bitmap() -> Result<()> {
        let input = Int32Array::from(vec![1, 2, 3]);
        assert!(input.nulls().is_none());
        let input: ArrayRef = Arc::new(input);

        for (offset, expected) in [
            (1, Int32Array::from(vec![None, Some(1), Some(2)])),
            (-1, Int32Array::from(vec![Some(2), Some(3), None])),
        ] {
            let actual = evaluate_all_with_ignore_null(
                &input,
                offset,
                &ScalarValue::Int32(None),
                offset > 0,
            )?;
            assert_eq!(expected, *as_int32_array(&actual)?);
        }
        Ok(())
    }

    #[test]
    fn test_stateful_array_evaluation_timestamp() -> Result<()> {
        let timezone: Arc<str> = Arc::from("America/Los_Angeles");
        let input: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![
                Some(10),
                None,
                Some(30),
                Some(40),
                None,
                Some(60),
            ])
            .with_timezone(Arc::clone(&timezone)),
        );

        for offset in [i64::MIN, -2, 0, 2, i64::MAX] {
            for ignore_nulls in [false, true] {
                for default_value in [
                    ScalarValue::TimestampMicrosecond(None, Some(Arc::clone(&timezone))),
                    ScalarValue::TimestampMicrosecond(
                        Some(-1),
                        Some(Arc::clone(&timezone)),
                    ),
                ] {
                    // The bounded scalar path uses the default for null input at
                    // offset zero with IGNORE NULLS; evaluate_all does not.
                    if offset == 0 && ignore_nulls && !default_value.is_null() {
                        continue;
                    }
                    let mut expected_evaluator = WindowShiftEvaluator {
                        shift_offset: offset,
                        default_value: default_value.clone(),
                        ignore_nulls,
                        non_null_offsets: VecDeque::new(),
                    };
                    let expected = expected_evaluator
                        .evaluate_all(&[Arc::clone(&input)], input.len())?;

                    // Simulate two input batches. The first call is not the end of
                    // the partition, so LEAD may need to wait for more input.
                    let evaluator = WindowShiftEvaluator {
                        shift_offset: offset,
                        default_value,
                        ignore_nulls,
                        non_null_offsets: VecDeque::new(),
                    };
                    let first_input = input.slice(0, 3);
                    let (first, _) = evaluator
                        .evaluate_stateful_array(&[first_input], 0, 3, false)?
                        .expect("LAG/LEAD implements array evaluation");
                    let (second, _) = evaluator
                        .evaluate_stateful_array(
                            &[Arc::clone(&input)],
                            first.len(),
                            input.len(),
                            true,
                        )?
                        .expect("LAG/LEAD implements array evaluation");
                    let actual =
                        arrow::compute::concat(&[first.as_ref(), second.as_ref()])?;

                    assert_eq!(actual.data_type(), input.data_type());
                    assert_eq!(actual.to_data(), expected.to_data());
                }
            }
        }

        let evaluator = WindowShiftEvaluator {
            shift_offset: 1,
            default_value: ScalarValue::TimestampMicrosecond(
                None,
                Some(Arc::clone(&timezone)),
            ),
            ignore_nulls: false,
            non_null_offsets: VecDeque::new(),
        };
        let empty = input.slice(0, 0);
        let (output, range) = evaluator
            .evaluate_stateful_array(&[empty], 0, 0, true)?
            .expect("timezone timestamps use array evaluation");
        assert!(output.is_empty());
        assert_eq!(output.data_type(), input.data_type());
        assert_eq!(range, 0..0);

        let fallback_input: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        assert!(
            evaluator
                .evaluate_stateful_array(&[fallback_input], 0, 2, true)?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn test_stateful_array_zero_offset_matches_scalar() -> Result<()> {
        let timezone: Arc<str> = Arc::from("America/Los_Angeles");
        let input: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(10), None, Some(30), None])
                .with_timezone(Arc::clone(&timezone)),
        );
        for ignore_nulls in [false, true] {
            for default in [None, Some(-1)] {
                let default_value = ScalarValue::TimestampMicrosecond(
                    default,
                    Some(Arc::clone(&timezone)),
                );
                let mut scalar = WindowShiftEvaluator {
                    shift_offset: 0,
                    default_value: default_value.clone(),
                    ignore_nulls,
                    non_null_offsets: VecDeque::new(),
                };
                let evaluator = WindowShiftEvaluator {
                    shift_offset: 0,
                    default_value,
                    ignore_nulls,
                    non_null_offsets: VecDeque::new(),
                };
                let expected = ScalarValue::iter_to_array(
                    (0..input.len())
                        .map(|idx| {
                            let range = scalar.get_range(idx, input.len())?;
                            scalar.evaluate(&[Arc::clone(&input)], &range)
                        })
                        .collect::<Result<Vec<_>>>()?,
                )?;
                let first_input = input.slice(0, 2);
                let (first, _) = evaluator
                    .evaluate_stateful_array(&[first_input], 0, 2, false)?
                    .unwrap();
                let (second, range) = evaluator
                    .evaluate_stateful_array(
                        &[Arc::clone(&input)],
                        first.len(),
                        input.len(),
                        true,
                    )?
                    .unwrap();
                let actual = arrow::compute::concat(&[first.as_ref(), second.as_ref()])?;
                assert_eq!(actual.to_data(), expected.to_data());
                assert_eq!(range, 3..4);
                if ignore_nulls && default.is_some() {
                    let actual = actual
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap();
                    assert_eq!(actual.value(1), -1);
                    assert_eq!(actual.value(3), -1);
                }
            }
        }
        Ok(())
    }
}
