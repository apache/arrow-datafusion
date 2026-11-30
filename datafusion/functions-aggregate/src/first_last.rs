// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines the FIRST_VALUE/LAST_VALUE aggregations.

use std::fmt::Debug;
use std::hash::Hash;
use std::mem::size_of_val;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, BooleanArray, BooleanBufferBuilder,
    PrimitiveArray, UInt64Array, downcast_dictionary_array, downcast_primitive,
    new_null_array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::{self, LexicographicalComparator, SortColumn, SortOptions};
use arrow::datatypes::{
    ArrowNativeTypeOp, DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type,
    Decimal128Type, Decimal256Type, Field, FieldRef, Float16Type, Float32Type,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow::row::{RowConverter, SortField};
use datafusion_common::cast::{as_boolean_array, as_primitive_array};
use datafusion_common::utils::{
    MAX_DICTIONARY_VALUES_PER_ROW, compact_dictionary, compare_rows,
    extract_row_at_idx_to_buf, get_row_at_idx,
};
use datafusion_common::{
    DataFusionError, Result, ScalarValue, arrow_datafusion_err, internal_datafusion_err,
    internal_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::{
    AggregateOrderSensitivity, format_state_name, ordering_state_fields,
};
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, Documentation, EmitTo, Expr, ExprFunctionExt,
    GroupsAccumulator, ReversedUDAF, Signature, SortExpr, Volatility,
    udaf_return_field_preserving_arg_metadata,
};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::{
    filter_to_nulls, filtered_null_mask,
};
use datafusion_functions_aggregate_common::utils::get_sort_options;
use datafusion_macros::user_doc;
use datafusion_physical_expr_common::sort_expr::LexOrdering;

mod state;

use state::{BytesValueState, GenericValueState, PrimitiveValueState, ValueState};

create_func!(FirstValue, first_value_udaf);
create_func!(LastValue, last_value_udaf);

/// Returns the first value in a group of values.
pub fn first_value(expression: Expr, order_by: Vec<SortExpr>) -> Expr {
    first_value_udaf()
        .call(vec![expression])
        .order_by(order_by)
        .build()
        // guaranteed to be `Expr::AggregateFunction`
        .unwrap()
}

/// Returns the last value in a group of values.
pub fn last_value(expression: Expr, order_by: Vec<SortExpr>) -> Expr {
    last_value_udaf()
        .call(vec![expression])
        .order_by(order_by)
        .build()
        // guaranteed to be `Expr::AggregateFunction`
        .unwrap()
}

fn create_groups_accumulator_helper<S: ValueState + 'static>(
    args: &AccumulatorArgs,
    is_first: bool,
    is_input_pre_ordered: bool,
    state: S,
) -> Result<Box<dyn GroupsAccumulator>> {
    let Some(ordering) = LexOrdering::new(args.order_bys.to_vec()) else {
        if is_first {
            return Ok(Box::new(UnorderedFirstValueGroupsAccumulator::new(
                state,
                args.ignore_nulls,
            )));
        }
        return internal_err!("Groups accumulator must have an ordering.");
    };

    let ordering_dtypes = ordering
        .iter()
        .map(|e| e.expr.data_type(args.schema))
        .collect::<Result<Vec<_>>>()?;

    // A single ORDER BY expression of primitive type gets typed orderings
    if let ([sort_expr], [ordering_dtype]) = (&*ordering, ordering_dtypes.as_slice()) {
        macro_rules! primitive_key_accumulator {
            ($t:ty) => {
                return Ok(Box::new(FirstLastPrimitiveKeyGroupsAccumulator::<$t>::new(
                    Box::new(state),
                    sort_expr.options,
                    ordering_dtype.clone(),
                    args.ignore_nulls,
                    is_first,
                    is_input_pre_ordered,
                )))
            };
        }
        downcast_primitive! {
            ordering_dtype => (primitive_key_accumulator),
            _ => {}
        }
    }

    Ok(Box::new(FirstLastGroupsAccumulator::try_new(
        state,
        ordering,
        args.ignore_nulls,
        &ordering_dtypes,
        is_first,
        is_input_pre_ordered,
    )?))
}

fn create_groups_accumulator(
    args: &AccumulatorArgs,
    is_first: bool,
    is_input_pre_ordered: bool,
    function_name: &str,
) -> Result<Box<dyn GroupsAccumulator>> {
    let data_type = args.return_field.data_type();

    macro_rules! instantiate_primitive {
        ($t:ty) => {
            create_groups_accumulator_helper(
                args,
                is_first,
                is_input_pre_ordered,
                PrimitiveValueState::<$t>::new(data_type.clone()),
            )
        };
    }

    match data_type {
        DataType::Int8 => instantiate_primitive!(Int8Type),
        DataType::Int16 => instantiate_primitive!(Int16Type),
        DataType::Int32 => instantiate_primitive!(Int32Type),
        DataType::Int64 => instantiate_primitive!(Int64Type),
        DataType::UInt8 => instantiate_primitive!(UInt8Type),
        DataType::UInt16 => instantiate_primitive!(UInt16Type),
        DataType::UInt32 => instantiate_primitive!(UInt32Type),
        DataType::UInt64 => instantiate_primitive!(UInt64Type),
        DataType::Float16 => instantiate_primitive!(Float16Type),
        DataType::Float32 => instantiate_primitive!(Float32Type),
        DataType::Float64 => instantiate_primitive!(Float64Type),

        DataType::Decimal32(_, _) => instantiate_primitive!(Decimal32Type),
        DataType::Decimal64(_, _) => instantiate_primitive!(Decimal64Type),
        DataType::Decimal128(_, _) => instantiate_primitive!(Decimal128Type),
        DataType::Decimal256(_, _) => instantiate_primitive!(Decimal256Type),

        DataType::Timestamp(TimeUnit::Second, _) => {
            instantiate_primitive!(TimestampSecondType)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            instantiate_primitive!(TimestampMillisecondType)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            instantiate_primitive!(TimestampMicrosecondType)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            instantiate_primitive!(TimestampNanosecondType)
        }

        DataType::Date32 => instantiate_primitive!(Date32Type),
        DataType::Date64 => instantiate_primitive!(Date64Type),
        DataType::Time32(TimeUnit::Second) => instantiate_primitive!(Time32SecondType),
        DataType::Time32(TimeUnit::Millisecond) => {
            instantiate_primitive!(Time32MillisecondType)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            instantiate_primitive!(Time64MicrosecondType)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            instantiate_primitive!(Time64NanosecondType)
        }

        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => create_groups_accumulator_helper(
            args,
            is_first,
            is_input_pre_ordered,
            BytesValueState::try_new(data_type.clone())?,
        ),

        // Nested / composite types fall through to a generic ScalarValue-backed
        // state. Slower per-batch than the primitive/bytes fast paths but still
        // avoids the per-row ScalarValue churn of the per-group `Accumulator`
        // path: winner extraction happens once per group per batch, not once
        // per candidate row.
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _) => create_groups_accumulator_helper(
            args,
            is_first,
            is_input_pre_ordered,
            GenericValueState::new(data_type.clone()),
        ),

        _ => internal_err!(
            "GroupsAccumulator not supported for {}({})",
            function_name,
            data_type
        ),
    }
}

/// Returns true when a value state exists for the aggregate's return type.
///
/// `LAST_VALUE` also needs an ordering; `FIRST_VALUE` has a grouped
/// accumulator with or without one.
fn groups_accumulator_supported(args: &AccumulatorArgs) -> bool {
    use DataType::*;
    matches!(
        args.return_field.data_type(),
        Int8 | Int16
            | Int32
            | Int64
            | UInt8
            | UInt16
            | UInt32
            | UInt64
            | Float16
            | Float32
            | Float64
            | Decimal32(_, _)
            | Decimal64(_, _)
            | Decimal128(_, _)
            | Decimal256(_, _)
            | Date32
            | Date64
            | Time32(_)
            | Time64(_)
            | Timestamp(_, _)
            | Utf8
            | LargeUtf8
            | Utf8View
            | Binary
            | LargeBinary
            | BinaryView
            | List(_)
            | LargeList(_)
            | ListView(_)
            | LargeListView(_)
            | FixedSizeList(_, _)
            | Struct(_)
            | Map(_, _)
    )
}

#[user_doc(
    doc_section(label = "General Functions"),
    description = "Returns the first element in an aggregation group according to the requested ordering. If no ordering is given, returns an arbitrary element from the group.",
    syntax_example = "first_value(expression [ORDER BY expression])",
    sql_example = r#"```sql
> SELECT first_value(column_name ORDER BY other_column) FROM table_name;
+------------------------------------------------+
| first_value(column_name ORDER BY other_column) |
+------------------------------------------------+
| first_element                                  |
+------------------------------------------------+
```"#,
    standard_argument(name = "expression",)
)]
#[derive(PartialEq, Eq, Hash, Debug)]
pub struct FirstValue {
    signature: Signature,
    is_input_pre_ordered: bool,
}

impl Default for FirstValue {
    fn default() -> Self {
        Self::new()
    }
}

impl FirstValue {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            is_input_pre_ordered: false,
        }
    }
}

impl AggregateUDFImpl for FirstValue {
    fn name(&self) -> &str {
        "first_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        udaf_return_field_preserving_arg_metadata(self, arg_fields)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let Some(ordering) = LexOrdering::new(acc_args.order_bys.to_vec()) else {
            return TrivialFirstValueAccumulator::try_new(
                acc_args.return_field.data_type(),
                acc_args.ignore_nulls,
            )
            .map(|acc| Box::new(acc) as _);
        };
        let ordering_dtypes = ordering
            .iter()
            .map(|e| e.expr.data_type(acc_args.schema))
            .collect::<Result<Vec<_>>>()?;
        Ok(Box::new(FirstValueAccumulator::try_new(
            acc_args.return_field.data_type(),
            &ordering_dtypes,
            ordering,
            self.is_input_pre_ordered,
            acc_args.ignore_nulls,
        )?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let mut fields = vec![
            Field::new(
                format_state_name(args.name, "first_value"),
                args.return_type().clone(),
                true,
            )
            .into(),
        ];
        fields.extend(ordering_state_fields(args.name, args.ordering_fields));
        fields.push(
            Field::new(
                format_state_name(args.name, "first_value_is_set"),
                DataType::Boolean,
                true,
            )
            .into(),
        );
        Ok(fields)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        groups_accumulator_supported(&args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        create_groups_accumulator(&args, true, self.is_input_pre_ordered, self.name())
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial_ordering: bool,
    ) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(Some(Arc::new(Self {
            signature: self.signature.clone(),
            is_input_pre_ordered: beneficial_ordering,
        })))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Beneficial
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Reversed(last_value_udaf())
    }

    fn supports_null_handling_clause(&self) -> bool {
        true
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }

    // TODO: whether this is `DistinctHandling::Insensitive` depends on `ORDER BY`.
    // `first_value(DISTINCT x ORDER BY y)` deduplicates `x` and leaves the `y`
    // ordering meaningless, while `first_value(DISTINCT x ORDER BY x)` is just
    // `min(x)`. Left at the default `Sensitive` until that is settled, even
    // though the accumulator ignores `is_distinct` today.
}

struct FirstLastGroupsAccumulator<S: ValueState> {
    // ================ state ===========
    state: S,
    // Ordering values of each group's winner. Built on first use: the
    // aggregation creates an accumulator per partition, for the partial and
    // the final stage, one after another while the plan starts, and many of
    // them never see a row. Building `OrderingRows` (row converter and null
    // row) costs microseconds, which showed up in short queries.
    orderings: Option<GroupOrderings>,
    // Ordering types as planned, to build `orderings`.
    ordering_dtypes: Vec<DataType>,
    // At the beginning, `is_sets[group_idx]` is false, which means `first` is not seen yet.
    // Once we see the first value, we set the `is_sets[group_idx]` flag
    is_sets: BooleanBufferBuilder,

    // Per-batch scoreboard shared by `get_filtered_extreme_of_each_group`
    // and the pre-ordered fast path:
    // extreme_of_each_group_buf.0[group_idx] -> idx_in_val
    // only valid if extreme_of_each_group_buf.1[group_idx] == true
    extreme_of_each_group_buf: (Vec<usize>, BooleanBufferBuilder),
    // Set by `get_filtered_extreme_of_each_group` (merge_batch /
    // convert_to_state), which clears the scoreboard at its start but leaves
    // its winners' bits set on return. `update_batch_pre_ordered` keeps the
    // scoreboard all-false between its own batches, but the two can
    // interleave on one instance (the aggregation stream calls merge_batch on
    // the same accumulators when replaying spilled state), so the fast path
    // does one full reset when this is set.
    extreme_buf_dirty: bool,
    // Batch-local list of groups touched by `update_batch_pre_ordered`,
    // reused across batches. It lets winner collection and the scoreboard
    // reset run in O(groups touched by the batch) instead of
    // O(total_num_groups): with 1M allocated groups and 64 touched per
    // batch, a full-scoreboard sweep per batch dominates the runtime.
    touched_groups_buf: Vec<usize>,

    // =========== option ============

    // Stores the applicable ordering requirement.
    ordering_req: LexOrdering,
    // true: take first element in an aggregation group according to the requested ordering.
    // false: take last element in an aggregation group according to the requested ordering.
    pick_first_in_group: bool,
    // Ignore null values.
    ignore_nulls: bool,
    // When `true` (set through `with_beneficial_ordering` by the
    // `OptimizeAggregateOrder` physical-optimizer rule), the optimizer has
    // proven that every group's rows already arrive in `ordering_req` order,
    // and `update_batch` takes the comparison-free fast path.
    is_input_pre_ordered: bool,
}

impl<S: ValueState> FirstLastGroupsAccumulator<S> {
    fn try_new(
        state: S,
        ordering_req: LexOrdering,
        ignore_nulls: bool,
        ordering_dtypes: &[DataType],
        pick_first_in_group: bool,
        is_input_pre_ordered: bool,
    ) -> Result<Self> {
        Ok(Self {
            ordering_req,
            ignore_nulls,
            state,
            orderings: None,
            ordering_dtypes: ordering_dtypes.to_vec(),
            is_sets: BooleanBufferBuilder::new(0),
            extreme_of_each_group_buf: (Vec::new(), BooleanBufferBuilder::new(0)),
            extreme_buf_dirty: false,
            touched_groups_buf: Vec::new(),
            pick_first_in_group,
            is_input_pre_ordered,
        })
    }

    /// The orderings, built on first use.
    fn orderings(&mut self) -> Result<&mut GroupOrderings> {
        let orderings = match self.orderings.take() {
            Some(orderings) => orderings,
            None => GroupOrderings::try_new(
                &self.ordering_dtypes,
                &get_sort_options(&self.ordering_req),
            )?,
        };
        Ok(self.orderings.insert(orderings))
    }

    /// The orderings once an update built them (tests).
    #[cfg(test)]
    fn built_orderings(&self) -> &GroupOrderings {
        self.orderings
            .as_ref()
            .expect("orderings are built by the first update")
    }

    fn resize_states(&mut self, new_size: usize) -> Result<()> {
        self.state.resize(new_size);
        self.orderings()?.resize(new_size)?;
        self.is_sets.resize(new_size);

        self.extreme_of_each_group_buf.0.resize(new_size, 0);
        self.extreme_of_each_group_buf.1.resize(new_size);
        Ok(())
    }

    /// Which candidates replace a group's stored winner when the input is
    /// not known to be ordered.
    fn update_if_better(&self) -> Update {
        if self.pick_first_in_group {
            Update::IfEarlier
        } else {
            Update::IfLater
        }
    }

    /// Makes the candidates `(group_idx, idx_in_batch)` (at most one per
    /// group) their groups' winners as `update` says.
    fn update_winners(
        &mut self,
        ordering_cols: &[ArrayRef],
        vals: &ArrayRef,
        candidates: &[(usize, usize)],
        update: Update,
    ) -> Result<()> {
        let Some(orderings) = &mut self.orderings else {
            return internal_err!("FIRST_VALUE/LAST_VALUE: orderings not built");
        };
        let state = &mut self.state;
        orderings.update_winners(
            ordering_cols,
            candidates,
            &mut self.is_sets,
            update,
            |group_idx, idx| state.update(group_idx, vals, idx),
        )
    }

    /// Removes the emitted groups; their orderings are returned (one array
    /// per ORDER BY expression) only when `orderings` is set.
    fn take_state(
        &mut self,
        emit_to: EmitTo,
        orderings: bool,
    ) -> Result<(ArrayRef, Vec<ArrayRef>, BooleanBuffer)> {
        emit_to.take_needed(&mut self.extreme_of_each_group_buf.0);
        self.extreme_of_each_group_buf
            .1
            .truncate(self.extreme_of_each_group_buf.0.len());

        Ok((
            self.state.take(emit_to)?,
            self.orderings()?.take(emit_to, orderings)?,
            state::take_need(&mut self.is_sets, emit_to),
        ))
    }

    /// Returns a vector of tuples `(group_idx, idx_in_val)` representing the index of the
    /// minimum value in `orderings` for each group, using lexicographical comparison.
    /// Values are filtered using `opt_filter` and `is_set_arr` if provided.
    fn get_filtered_extreme_of_each_group(
        &mut self,
        orderings: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        vals: &ArrayRef,
        is_set_arr: Option<&BooleanArray>,
    ) -> Result<Vec<(usize, usize)>> {
        // Set all values in extreme_of_each_group_buf.1 to false.
        self.extreme_of_each_group_buf.1.truncate(0);
        self.extreme_of_each_group_buf
            .1
            .append_n(self.is_sets.len(), false);

        // No need to call `clear` since `self.extreme_of_each_group_buf.0[group_idx]`
        // is only valid when `self.extreme_of_each_group_buf.1[group_idx] == true`.

        let comparator = {
            assert_eq!(orderings.len(), self.ordering_req.len());
            let sort_columns = orderings
                .iter()
                .zip(self.ordering_req.iter())
                .map(|(array, req)| SortColumn {
                    values: Arc::clone(array),
                    options: Some(req.options),
                })
                .collect::<Vec<_>>();

            LexicographicalComparator::try_new(&sort_columns)?
        };

        for (idx_in_val, group_idx) in group_indices.iter().enumerate() {
            let group_idx = *group_idx;

            // A row passes the FILTER clause only when the predicate is
            // `true`; rows whose predicate evaluates to `null` are excluded.
            let passed_filter =
                opt_filter.is_none_or(|x| x.is_valid(idx_in_val) && x.value(idx_in_val));
            // `is_set_arr` carries the user FILTER clause (including its
            // nulls) when the state was produced by `convert_to_state`, so
            // the validity check is required here as well (#22666).
            let is_set =
                is_set_arr.is_none_or(|x| x.is_valid(idx_in_val) && x.value(idx_in_val));

            if !passed_filter || !is_set {
                continue;
            }

            if self.ignore_nulls && vals.is_null(idx_in_val) {
                continue;
            }

            let is_valid = self.extreme_of_each_group_buf.1.get_bit(group_idx);

            if !is_valid {
                self.extreme_of_each_group_buf.1.set_bit(group_idx, true);
                self.extreme_of_each_group_buf.0[group_idx] = idx_in_val;
            } else {
                let ordering = comparator
                    .compare(self.extreme_of_each_group_buf.0[group_idx], idx_in_val);

                if (ordering.is_gt() && self.pick_first_in_group)
                    || (ordering.is_lt() && !self.pick_first_in_group)
                {
                    self.extreme_of_each_group_buf.0[group_idx] = idx_in_val;
                }
            }
        }

        // Winners' bits stay set on return; tell the pre-ordered fast path
        // that the scoreboard needs a reset before it can trust its all-false
        // invariant again.
        self.extreme_buf_dirty = true;

        Ok(self
            .extreme_of_each_group_buf
            .0
            .iter()
            .enumerate()
            .filter(|(group_idx, _)| self.extreme_of_each_group_buf.1.get_bit(*group_idx))
            .map(|(group_idx, idx_in_val)| (group_idx, *idx_in_val))
            .collect::<Vec<_>>())
    }

    /// Comparison-free `update_batch` for pre-ordered input.
    ///
    /// `is_input_pre_ordered` is only set (through `with_beneficial_ordering`,
    /// by the `OptimizeAggregateOrder` physical-optimizer rule) after the
    /// optimizer has proven that the input ordering satisfies the ordered
    /// group-by prefix followed by this aggregate's own ordering requirement.
    /// Under that guarantee each group's rows arrive in `ordering_req` order,
    /// so:
    /// - within a batch, the extreme row of a group is simply its first
    ///   (FIRST_VALUE) or last (LAST_VALUE) qualifying row, and
    /// - across batches, a later batch's winner always beats an earlier one
    ///   for LAST_VALUE, and never does for FIRST_VALUE.
    ///
    /// No lexicographic comparator is built and `compare_rows` never runs.
    /// The winner's ordering values are still materialized into
    /// `self.orderings`: partial state must carry them, because the final
    /// aggregation stage merges states coming from different partitions whose
    /// relative order is not guaranteed, so `merge_batch` keeps comparing.
    ///
    /// Tie handling: among rows whose ordering keys compare equal, this path
    /// picks the physically last qualifying row for LAST_VALUE (and the first
    /// for FIRST_VALUE), matching the single-group pre-ordered accumulator and
    /// `Iterator::max_by`. The tournament path keeps the first-seen row of a
    /// tie instead (its comparisons are strict). Both are valid answers —
    /// which row of a tie wins is unspecified — but results can differ on
    /// tied keys.
    fn update_batch_pre_ordered(
        &mut self,
        values_and_order_cols: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<()> {
        let vals = &values_and_order_cols[0];

        // `extreme_of_each_group_buf.1` is sized by `resize_states` and kept
        // all-false between batches: each batch records the groups it touched
        // in `touched_groups_buf` and clears exactly those bits before
        // returning. Neither the reset nor the winner collection may scan
        // `total_num_groups` -- with 1M allocated groups and 64 touched, a
        // full sweep turns a ~13us batch into ~400us and erases the win.
        debug_assert!(self.touched_groups_buf.is_empty());
        if self.extreme_buf_dirty {
            // A merge (spill replay) ran on this instance and left its
            // winners' bits set; restore the all-false invariant once.
            self.extreme_of_each_group_buf.1.truncate(0);
            self.extreme_of_each_group_buf
                .1
                .append_n(self.is_sets.len(), false);
            self.extreme_buf_dirty = false;
        }

        for (idx_in_val, &group_idx) in group_indices.iter().enumerate() {
            // A row passes the FILTER clause only when the predicate is
            // `true`; rows whose predicate evaluates to `null` are excluded.
            let passed_filter =
                opt_filter.is_none_or(|x| x.is_valid(idx_in_val) && x.value(idx_in_val));
            if !passed_filter {
                continue;
            }
            if self.ignore_nulls && vals.is_null(idx_in_val) {
                continue;
            }

            let touched_this_batch = self.extreme_of_each_group_buf.1.get_bit(group_idx);
            if self.pick_first_in_group
                && (self.is_sets.get_bit(group_idx) || touched_this_batch)
            {
                // The first qualifying row wins; groups decided by an earlier
                // batch (or earlier in this batch) never change again.
                continue;
            }
            if !touched_this_batch {
                self.extreme_of_each_group_buf.1.set_bit(group_idx, true);
                self.touched_groups_buf.push(group_idx);
            }
            // For LAST_VALUE, later qualifying rows unconditionally overwrite.
            self.extreme_of_each_group_buf.0[group_idx] = idx_in_val;
        }

        // Take the buffer to appease the borrow checker; `update_winners`
        // needs `&mut self`.
        let touched = std::mem::take(&mut self.touched_groups_buf);
        let winners: Vec<(usize, usize)> = touched
            .iter()
            .map(|&g| (g, self.extreme_of_each_group_buf.0[g]))
            .collect();
        self.update_winners(&values_and_order_cols[1..], vals, &winners, Update::Always)?;
        // Restore the all-false invariant by clearing only the touched bits.
        for &group_idx in &touched {
            self.extreme_of_each_group_buf.1.set_bit(group_idx, false);
        }
        self.touched_groups_buf = touched;
        self.touched_groups_buf.clear();

        Ok(())
    }
}

impl<S: ValueState + 'static> GroupsAccumulator for FirstLastGroupsAccumulator<S> {
    fn update_batch(
        &mut self,
        // e.g. first_value(a order by b): values_and_order_cols will be [a, b]
        values_and_order_cols: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize_states(total_num_groups)?;

        if self.is_input_pre_ordered {
            return self.update_batch_pre_ordered(
                values_and_order_cols,
                group_indices,
                opt_filter,
            );
        }

        let vals = &values_and_order_cols[0];

        // Only each group's best row of the batch is encoded and compared
        // with the stored winner.
        let winners = self.get_filtered_extreme_of_each_group(
            &values_and_order_cols[1..],
            group_indices,
            opt_filter,
            vals,
            None,
        )?;
        let update = self.update_if_better();
        self.update_winners(&values_and_order_cols[1..], vals, &winners, update)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        Ok(self.take_state(emit_to, false)?.0)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let (val_arr, orderings, is_sets) = self.take_state(emit_to, true)?;
        let mut result = Vec::with_capacity(self.ordering_req.len() + 2);

        result.push(val_arr);
        result.extend(orderings);

        result.push(Arc::new(BooleanArray::new(is_sets, None)));

        Ok(result)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize_states(total_num_groups)?;

        let Some((is_set_arr, val_and_order_cols)) = values.split_last() else {
            return internal_err!("Empty row in FIRST_VALUE");
        };

        let is_set_arr = as_boolean_array(is_set_arr)?;

        let vals = &values[0];
        let winners = self.get_filtered_extreme_of_each_group(
            &val_and_order_cols[1..],
            group_indices,
            None,
            vals,
            Some(is_set_arr),
        )?;
        let update = self.update_if_better();
        self.update_winners(&val_and_order_cols[1..], vals, &winners, update)
    }

    fn size(&self) -> usize {
        self.state.size()
            + self.is_sets.capacity() / 8 // capacity is in bits, so convert to bytes
            + self.orderings.as_ref().map_or(0, GroupOrderings::size)
            + self.extreme_of_each_group_buf.0.capacity() * size_of::<usize>()
            + self.extreme_of_each_group_buf.1.capacity() / 8
    }

    fn shrink_to_fit(&mut self) {
        // `take_state` truncates the per-batch scoreboard, which keeps its
        // capacity for every group seen before the emit. Every user of the
        // scoreboard accepts it all-false, so rebuild it at the current size.
        let num_groups = self.extreme_of_each_group_buf.1.len();
        let mut scoreboard = BooleanBufferBuilder::new(num_groups);
        scoreboard.append_n(num_groups, false);
        self.extreme_of_each_group_buf.1 = scoreboard;
        self.extreme_buf_dirty = false;
        // The orderings of groups emitted with `EmitTo::First` can leave
        // capacity behind as well.
        self.extreme_of_each_group_buf.0.shrink_to_fit();
        if let Some(orderings) = &mut self.orderings {
            orderings.shrink_to_fit();
        }
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        Ok(ordered_convert_to_state(values, opt_filter))
    }
}

/// The ordering values of each group's winner.
enum GroupOrderings {
    /// Arrow row format: comparing two orderings is a byte comparison and no
    /// [`ScalarValue`] is built per group.
    Rows(OrderingRows),
    /// [`ScalarValue`]s compared with `compare_rows`, for the ordering types
    /// [`row_comparable`] rejects.
    Scalars(ScalarOrderings),
}

/// Whether `t` can be stored in the arrow row format: its encoding orders
/// exactly like `compare_rows` over [`ScalarValue`]s (flat types, and
/// dictionaries of them, but not nested or union types), and its rows decode
/// back to `t`.
///
/// Decoding hydrates dictionaries, and `cast` packs the values into a
/// dictionary again, except for `Boolean`, `Duration` and `Interval` values.
/// Such dictionaries are rare, but a pandas `category` column of booleans
/// arrives as `Dictionary(Int8, Boolean)`.
fn row_comparable(t: &DataType) -> bool {
    use DataType::*;
    match t {
        Boolean | Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView
        | FixedSizeBinary(_) => true,
        Dictionary(_, v) => match v.as_ref() {
            Dictionary(_, _) | Boolean | Duration(_) | Interval(_) => false,
            v => row_comparable(v),
        },
        t => t.is_primitive(),
    }
}

/// Which candidates [`GroupOrderings::update_winners`] makes winners. A
/// group without a winner takes any candidate.
#[derive(Clone, Copy)]
enum Update {
    /// Every candidate: the input is ordered, so a later row always wins.
    Always,
    /// A candidate ordered strictly before the stored winner (`FIRST_VALUE`);
    /// ties keep the stored winner.
    IfEarlier,
    /// A candidate ordered strictly after the stored winner (`LAST_VALUE`).
    IfLater,
}

impl Update {
    fn replaces(self, stored_vs_candidate: std::cmp::Ordering) -> bool {
        match self {
            Self::Always => true,
            Self::IfEarlier => stored_vs_candidate.is_gt(),
            Self::IfLater => stored_vs_candidate.is_lt(),
        }
    }
}

impl GroupOrderings {
    fn try_new(dtypes: &[DataType], sort_options: &[SortOptions]) -> Result<Self> {
        if dtypes.iter().all(row_comparable)
            && let Some(rows) = OrderingRows::try_new(dtypes, sort_options)?
        {
            return Ok(Self::Rows(rows));
        }
        Ok(Self::Scalars(ScalarOrderings::try_new(
            dtypes,
            sort_options,
        )?))
    }

    fn resize(&mut self, n: usize) -> Result<()> {
        match self {
            Self::Rows(r) => r.resize(n),
            Self::Scalars(s) => {
                s.resize(n);
                Ok(())
            }
        }
    }

    /// Stores the ordering of each candidate `(group_idx, idx_in_batch)` (at
    /// most one per group) that `update` lets replace its group's winner,
    /// marks the group in `is_sets` and calls `on_win(group_idx,
    /// idx_in_batch)`, which updates the value.
    fn update_winners(
        &mut self,
        ordering_cols: &[ArrayRef],
        candidates: &[(usize, usize)],
        is_sets: &mut BooleanBufferBuilder,
        update: Update,
        mut on_win: impl FnMut(usize, usize) -> Result<()>,
    ) -> Result<()> {
        if candidates.is_empty() {
            return Ok(());
        }
        match self {
            Self::Rows(r) => {
                let rows = r.encode(ordering_cols, candidates)?;
                for (i, &(group_idx, idx)) in candidates.iter().enumerate() {
                    let new = rows.row(i);
                    let new = new.as_ref();
                    if !is_sets.get_bit(group_idx)
                        || update.replaces(r.get(group_idx).cmp(new))
                    {
                        on_win(group_idx, idx)?;
                        is_sets.set_bit(group_idx, true);
                        r.set(group_idx, new)?;
                    }
                }
            }
            Self::Scalars(sc) => {
                let mut buf = Vec::with_capacity(ordering_cols.len());
                for &(group_idx, idx) in candidates {
                    extract_row_at_idx_to_buf(ordering_cols, idx, &mut buf)?;
                    if !is_sets.get_bit(group_idx)
                        || update.replaces(compare_rows(
                            &sc.rows[group_idx],
                            &buf,
                            &sc.sort_options,
                        )?)
                    {
                        on_win(group_idx, idx)?;
                        is_sets.set_bit(group_idx, true);
                        sc.set(group_idx, &buf);
                    }
                }
            }
        }
        Ok(())
    }

    fn take(&mut self, emit_to: EmitTo, decode: bool) -> Result<Vec<ArrayRef>> {
        match self {
            Self::Rows(r) => r.take(emit_to, decode),
            Self::Scalars(s) => s.take(emit_to, decode),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::Rows(r) => r.size(),
            Self::Scalars(s) => s.size(),
        }
    }

    /// Releases capacity the stored groups do not need, such as the rows
    /// of groups emitted with [`EmitTo::First`].
    fn shrink_to_fit(&mut self) {
        match self {
            Self::Rows(r) => r.shrink_to_fit(),
            Self::Scalars(s) => s.rows.shrink_to_fit(),
        }
    }

    /// `size` recomputed from scratch (tests).
    #[cfg(test)]
    fn compute_size(&self) -> usize {
        match self {
            Self::Rows(r) => r.compute_size(),
            Self::Scalars(s) => s.compute_size(),
        }
    }
}

struct ScalarOrderings {
    rows: Vec<Vec<ScalarValue>>,
    /// Typed nulls, the orderings of groups without a winner.
    default: Vec<ScalarValue>,
    sort_options: Vec<SortOptions>,
    /// Cached `ScalarValue::size_of_vec` sum over `rows` (costly to recompute),
    /// including each row's `Vec` header.
    heap: usize,
}

impl ScalarOrderings {
    fn try_new(dtypes: &[DataType], sort_options: &[SortOptions]) -> Result<Self> {
        Ok(Self {
            rows: Vec::new(),
            default: dtypes
                .iter()
                .map(ScalarValue::try_from)
                .collect::<Result<_>>()?,
            sort_options: sort_options.to_vec(),
            heap: 0,
        })
    }

    fn resize(&mut self, n: usize) {
        let len = self.rows.len();
        if n > len {
            self.rows.resize(n, self.default.clone());
            // Measured on a stored copy: a clone's capacity can differ from
            // `default`'s.
            self.heap += (n - len) * ScalarValue::size_of_vec(&self.rows[n - 1]);
        }
    }

    fn set(&mut self, group_idx: usize, ordering: &[ScalarValue]) {
        let row = &mut self.rows[group_idx];
        let old = ScalarValue::size_of_vec(row);
        row.clear();
        row.extend_from_slice(ordering);
        self.heap = self.heap - old + ScalarValue::size_of_vec(row);
    }

    fn take(&mut self, emit_to: EmitTo, decode: bool) -> Result<Vec<ArrayRef>> {
        let taken = emit_to.take_needed(&mut self.rows);
        // `size_of_vec` is costly (nested values), so it is not summed over
        // the taken rows when nothing is left.
        match emit_to {
            EmitTo::All => self.heap = 0,
            EmitTo::First(_) => {
                self.heap -= taken.iter().map(ScalarValue::size_of_vec).sum::<usize>()
            }
        }
        if !decode {
            return Ok(Vec::new());
        }
        let mut cols: Vec<Vec<ScalarValue>> = (0..self.default.len())
            .map(|_| Vec::with_capacity(taken.len()))
            .collect();
        for row in taken {
            for (col, v) in cols.iter_mut().zip(row) {
                col.push(v);
            }
        }
        cols.into_iter().map(ScalarValue::iter_to_array).collect()
    }

    /// `heap` already counts the `Vec` header of each stored row, so only the
    /// spare capacity of `rows` is added.
    fn size(&self) -> usize {
        self.spare_headers() + self.heap
    }

    fn spare_headers(&self) -> usize {
        (self.rows.capacity() - self.rows.len()) * size_of::<Vec<ScalarValue>>()
    }

    #[cfg(test)]
    fn compute_size(&self) -> usize {
        self.spare_headers()
            + self
                .rows
                .iter()
                .map(ScalarValue::size_of_vec)
                .sum::<usize>()
    }
}

/// Orderings in the arrow row format.
struct OrderingRows {
    converter: RowConverter,
    /// Ordering types as planned; decoding hydrates dictionaries, which are
    /// cast back so the state schema does not change.
    dtypes: Vec<DataType>,
    /// Encoding of all-null orderings, stored for groups without a winner.
    null_row: Vec<u8>,
    storage: RowStorage,
}

enum RowStorage {
    /// Every encoded row has the same width (fixed-width ordering types):
    /// the rows lie back to back.
    Fixed { width: usize, data: Vec<u8> },
    /// Rows of different widths (string or binary orderings).
    Var(VarRows),
}

/// Variable-width rows in blocks of bytes, each group's row in its slot.
///
/// A row that outgrows its slot is appended to the last block, and the rows
/// are rewritten into new blocks when more than a quarter of the written bytes
/// hold no row, so a `set` costs amortized O(row length). Blocks never
/// reallocate: a full block is followed by a new one (twice as large, up to
/// [`VAR_ROWS_MAX_BLOCK`]), so growing neither copies the rows nor holds two
/// copies of them, and the spare capacity is at most one block.
#[derive(Default)]
struct VarRows {
    blocks: Vec<Vec<u8>>,
    slots: Vec<Slot>,
    /// Sum of the blocks' capacities.
    block_bytes: usize,
    /// Bytes written to the blocks.
    written: usize,
    /// Bytes of `written` that hold no row.
    unused: usize,
}

/// A group's row: `len` bytes at `offset` in block `block`, which has room
/// for `cap` bytes there.
#[derive(Clone, Copy)]
struct Slot {
    block: u32,
    offset: u32,
    len: u32,
    cap: u32,
}

const VAR_ROWS_MIN_BLOCK: usize = 1 << 10;
const VAR_ROWS_MAX_BLOCK: usize = 1 << 20;

fn row_len_u32(row: &[u8]) -> Result<u32> {
    u32::try_from(row.len()).map_err(|_| {
        internal_datafusion_err!(
            "FIRST_VALUE/LAST_VALUE: ordering row of {} bytes",
            row.len()
        )
    })
}

impl VarRows {
    fn len(&self) -> usize {
        self.slots.len()
    }

    /// Appends `row` (of `len` bytes) to the last block, or to a new one when
    /// it does not fit.
    fn append(&mut self, row: &[u8], len: u32) -> Slot {
        let fits = self
            .blocks
            .last()
            .is_some_and(|b| b.capacity() - b.len() >= row.len());
        if !fits {
            let next = self.blocks.last().map_or(VAR_ROWS_MIN_BLOCK, |b| {
                (b.capacity() * 2).min(VAR_ROWS_MAX_BLOCK)
            });
            let block = Vec::with_capacity(next.max(row.len()));
            self.block_bytes += block.capacity();
            self.blocks.push(block);
        }
        let block = self.blocks.len() - 1;
        let b = &mut self.blocks[block];
        let offset = b.len();
        b.extend_from_slice(row);
        self.written += row.len();
        // A block holds at most `max(VAR_ROWS_MAX_BLOCK, len)` bytes, so the
        // offset of a row that fits in it fits in `u32` as well.
        Slot {
            block: block as u32,
            offset: offset as u32,
            len,
            cap: len,
        }
    }

    fn push_n(&mut self, row: &[u8], n: usize) -> Result<()> {
        let len = row_len_u32(row)?;
        for _ in 0..n {
            let slot = self.append(row, len);
            self.slots.push(slot);
        }
        Ok(())
    }

    fn bytes(&self, s: Slot) -> &[u8] {
        let offset = s.offset as usize;
        &self.blocks[s.block as usize][offset..offset + s.len as usize]
    }

    fn get(&self, i: usize) -> &[u8] {
        self.bytes(self.slots[i])
    }

    fn set(&mut self, i: usize, row: &[u8]) -> Result<()> {
        let len = row_len_u32(row)?;
        let slot = self.slots[i];
        if len <= slot.cap {
            let offset = slot.offset as usize;
            self.blocks[slot.block as usize][offset..offset + row.len()]
                .copy_from_slice(row);
            self.unused = self.unused + slot.len as usize - row.len();
            self.slots[i].len = len;
        } else {
            self.unused += slot.len as usize;
            self.slots[i] = self.append(row, len);
        }
        if self.unused * 4 > self.written {
            self.compact(0);
        }
        Ok(())
    }

    /// The rows of the first `n` groups.
    fn rows(&self, n: usize) -> impl Iterator<Item = &[u8]> {
        self.slots[..n].iter().map(|&s| self.bytes(s))
    }

    /// Drops the first `n` groups and rewrites the other rows back to back
    /// into new blocks.
    fn compact(&mut self, n: usize) {
        let old = std::mem::take(self);
        let mut slots = Vec::with_capacity(old.slots.len() - n);
        for &s in &old.slots[n..] {
            slots.push(self.append(old.bytes(s), s.len));
        }
        self.slots = slots;
    }

    fn size(&self) -> usize {
        self.block_bytes
            + self.blocks.capacity() * size_of::<Vec<u8>>()
            + self.slots.capacity() * size_of::<Slot>()
    }
}

impl OrderingRows {
    /// `None` when arrow's row format does not support `dtypes`.
    fn try_new(
        dtypes: &[DataType],
        sort_options: &[SortOptions],
    ) -> Result<Option<Self>> {
        let fields: Vec<SortField> = dtypes
            .iter()
            .zip(sort_options)
            .map(|(t, o)| SortField::new_with_options(t.clone(), *o))
            .collect();
        if !RowConverter::supports_fields(&fields) {
            return Ok(None);
        }
        let converter = RowConverter::new(fields)?;
        let nulls: Vec<ArrayRef> = dtypes.iter().map(|t| new_null_array(t, 1)).collect();
        let null_row = converter.convert_columns(&nulls)?.row(0).as_ref().to_vec();
        let fixed = dtypes
            .iter()
            .all(|t| t.is_primitive() || matches!(t, DataType::Boolean));
        let storage = if fixed {
            RowStorage::Fixed {
                width: null_row.len(),
                data: Vec::new(),
            }
        } else {
            RowStorage::Var(VarRows::default())
        };
        Ok(Some(Self {
            converter,
            dtypes: dtypes.to_vec(),
            null_row,
            storage,
        }))
    }

    fn len(&self) -> usize {
        match &self.storage {
            RowStorage::Fixed { width, data } => data.len() / width,
            RowStorage::Var(v) => v.len(),
        }
    }

    fn resize(&mut self, n: usize) -> Result<()> {
        let len = self.len();
        if n <= len {
            return Ok(());
        }
        match &mut self.storage {
            RowStorage::Fixed { data, .. } => {
                for _ in len..n {
                    data.extend_from_slice(&self.null_row);
                }
            }
            RowStorage::Var(v) => v.push_n(&self.null_row, n - len)?,
        }
        Ok(())
    }

    fn get(&self, group_idx: usize) -> &[u8] {
        match &self.storage {
            RowStorage::Fixed { width, data } => {
                &data[group_idx * width..(group_idx + 1) * width]
            }
            RowStorage::Var(v) => v.get(group_idx),
        }
    }

    fn set(&mut self, group_idx: usize, row: &[u8]) -> Result<()> {
        match &mut self.storage {
            RowStorage::Fixed { width, data } => {
                if row.len() != *width {
                    return internal_err!(
                        "FIRST_VALUE/LAST_VALUE: ordering row of {} bytes, expected {width}",
                        row.len()
                    );
                }
                data[group_idx * *width..(group_idx + 1) * *width].copy_from_slice(row);
            }
            RowStorage::Var(v) => v.set(group_idx, row)?,
        }
        Ok(())
    }

    /// Encodes the orderings of the rows `winners[..].1` of a batch.
    fn encode(
        &self,
        ordering_cols: &[ArrayRef],
        winners: &[(usize, usize)],
    ) -> Result<arrow::row::Rows> {
        let indices = UInt64Array::from_iter_values(winners.iter().map(|w| w.1 as u64));
        let cols = ordering_cols
            .iter()
            .map(|c| {
                compact_sparse_dictionary(compute::take(c.as_ref(), &indices, None)?)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(self.converter.convert_columns(&cols)?)
    }

    /// Removes the emitted groups; decodes their orderings when `decode`.
    fn take(&mut self, emit_to: EmitTo, decode: bool) -> Result<Vec<ArrayRef>> {
        let n = match emit_to {
            EmitTo::All => self.len(),
            EmitTo::First(n) => n,
        };
        let self_len = self.len();
        let (converter, dtypes) = (&self.converter, &self.dtypes);
        let mut out = Vec::new();
        match &mut self.storage {
            RowStorage::Fixed { width, data } => {
                let w = *width;
                if decode {
                    out = decode_rows(converter, dtypes, data[..n * w].chunks_exact(w))?;
                }
                match emit_to {
                    EmitTo::All => *data = Vec::new(),
                    // Like `EmitTo::take_needed`: when most rows are emitted,
                    // copy the kept rows into a buffer of their size, so the
                    // emitted rows' memory is released; otherwise shift them
                    // down in place.
                    EmitTo::First(_) if n * 2 > self_len => {
                        *data = data[n * w..].to_vec();
                    }
                    EmitTo::First(_) => {
                        data.drain(..n * w);
                    }
                }
            }
            RowStorage::Var(v) => {
                if decode {
                    out = decode_rows(converter, dtypes, v.rows(n))?;
                }
                match emit_to {
                    EmitTo::All => *v = VarRows::default(),
                    EmitTo::First(_) => v.compact(n),
                }
            }
        }
        Ok(out)
    }

    /// Releases the capacity of emitted groups' rows and the unused bytes
    /// between variable-width rows.
    fn shrink_to_fit(&mut self) {
        match &mut self.storage {
            RowStorage::Fixed { data, .. } => data.shrink_to_fit(),
            RowStorage::Var(v) => v.compact(0),
        }
    }

    fn size(&self) -> usize {
        self.converter.size()
            + self.null_row.capacity()
            + self.dtypes.capacity() * size_of::<DataType>()
            + match &self.storage {
                RowStorage::Fixed { data, .. } => data.capacity(),
                RowStorage::Var(v) => v.size(),
            }
    }

    /// `size` recomputed from scratch (tests).
    #[cfg(test)]
    fn compute_size(&self) -> usize {
        self.converter.size()
            + self.null_row.capacity()
            + self.dtypes.capacity() * size_of::<DataType>()
            + match &self.storage {
                RowStorage::Fixed { data, .. } => data.capacity(),
                RowStorage::Var(v) => v.size(),
            }
    }
}

/// `take` keeps the whole values array of a dictionary, and the row converter
/// encodes all of them, so a batch whose dictionary is much larger than its
/// few winners is reduced to the values the winners reference first.
fn compact_sparse_dictionary(array: ArrayRef) -> Result<ArrayRef> {
    let Some(dictionary) = array.as_any_dictionary_opt() else {
        return Ok(array);
    };
    if dictionary.values().len() <= MAX_DICTIONARY_VALUES_PER_ROW * array.len() {
        return Ok(array);
    }
    let array = array.as_ref();
    downcast_dictionary_array! {
        array => Ok(Arc::new(compact_dictionary(array)?)),
        t => internal_err!("expected a dictionary array, got {t}"),
    }
}

/// Decodes rows of `converter`, casting each column back to its planned type
/// (decoding hydrates dictionaries).
fn decode_rows<'a>(
    converter: &RowConverter,
    dtypes: &[DataType],
    rows: impl Iterator<Item = &'a [u8]>,
) -> Result<Vec<ArrayRef>> {
    let parser = converter.parser();
    let arrays = converter.convert_rows(rows.map(|r| parser.parse(r)))?;
    arrays
        .into_iter()
        .zip(dtypes)
        .map(|(a, t)| {
            if a.data_type() == t {
                Ok(a)
            } else {
                Ok(compute::cast(&a, t)?)
            }
        })
        .collect()
}

/// State `[value, orderings.., is_set]` with one row per input row, where
/// `is_set` is the FILTER clause, including its nulls.
fn ordered_convert_to_state(
    values: &[ArrayRef],
    opt_filter: Option<&BooleanArray>,
) -> Vec<ArrayRef> {
    let filter = opt_filter
        .cloned()
        .unwrap_or_else(|| BooleanArray::from(vec![true; values[0].len()]));
    let mut result = values.to_vec();
    result.push(Arc::new(filter));
    result
}

/// [`FirstLastGroupsAccumulator`] for a single ORDER BY expression of primitive
/// type `K`, which keeps the orderings as `K::Native` and compares them directly.
///
/// It picks the same rows: strict comparisons keep the first of tied rows, and
/// pre-ordered input keeps the first (FIRST_VALUE) or last (LAST_VALUE) row.
struct FirstLastPrimitiveKeyGroupsAccumulator<K: ArrowPrimitiveType> {
    /// Value of each group's winner
    state: Box<dyn ValueState>,
    /// Ordering of each group's winner, null where `ordering_nulls` is unset
    orderings: Vec<K::Native>,
    ordering_nulls: BooleanBufferBuilder,
    /// Whether each group has a winner
    is_sets: BooleanBufferBuilder,
    ordering_dtype: DataType,
    /// Sort options under which the winner sorts first: the ORDER BY options
    /// for FIRST_VALUE, reversed for LAST_VALUE
    winner_options: SortOptions,
    pick_first_in_group: bool,
    ignore_nulls: bool,
    is_input_pre_ordered: bool,
    /// `(group_idx, row)` of the latest winning row of each group the current
    /// batch updated
    updates: Vec<(usize, usize)>,
    /// Groups with an entry in `updates`, all-false between batches
    seen: BooleanBufferBuilder,
    /// Position in `updates` of each group in `seen`
    update_pos: Vec<usize>,
}

impl<K: ArrowPrimitiveType> FirstLastPrimitiveKeyGroupsAccumulator<K> {
    fn new(
        state: Box<dyn ValueState>,
        options: SortOptions,
        ordering_dtype: DataType,
        ignore_nulls: bool,
        pick_first_in_group: bool,
        is_input_pre_ordered: bool,
    ) -> Self {
        Self {
            state,
            orderings: Vec::new(),
            ordering_nulls: BooleanBufferBuilder::new(0),
            is_sets: BooleanBufferBuilder::new(0),
            ordering_dtype,
            winner_options: if pick_first_in_group {
                options
            } else {
                !options
            },
            pick_first_in_group,
            ignore_nulls,
            is_input_pre_ordered,
            updates: Vec::new(),
            seen: BooleanBufferBuilder::new(0),
            update_pos: Vec::new(),
        }
    }

    fn resize(&mut self, total_num_groups: usize) {
        self.state.resize(total_num_groups);
        self.orderings.resize(total_num_groups, K::default_value());
        self.ordering_nulls.resize(total_num_groups);
        self.is_sets.resize(total_num_groups);
        self.seen.resize(total_num_groups);
        self.update_pos.resize(total_num_groups, 0);
    }

    /// Rows that pass `filter` and, with IGNORE NULLS, have a non-null value;
    /// `None` when all rows do.
    fn qualifying_rows(
        &self,
        filter: Option<&BooleanArray>,
        vals: &ArrayRef,
    ) -> Option<NullBuffer> {
        let rows = if self.ignore_nulls {
            filtered_null_mask(filter, vals.as_ref())
        } else {
            filter.map(filter_to_nulls)
        };
        rows.filter(|rows| rows.null_count() > 0)
    }

    /// Whether `ordering` (`None` if null) sorts strictly before the ordering
    /// of the winner of group `group_idx`, which must be set.
    #[inline]
    fn sorts_before_winner(&self, ordering: Option<K::Native>, group_idx: usize) -> bool {
        let winner = self
            .ordering_nulls
            .get_bit(group_idx)
            .then(|| self.orderings[group_idx]);
        match (ordering, winner) {
            (Some(ordering), Some(winner)) => {
                let cmp = ordering.compare(winner);
                if self.winner_options.descending {
                    cmp.is_gt()
                } else {
                    cmp.is_lt()
                }
            }
            (None, Some(_)) => self.winner_options.nulls_first,
            (Some(_), None) => !self.winner_options.nulls_first,
            (None, None) => false,
        }
    }

    /// Makes each of `rows` the winner of its group if it beats the current
    /// winner, and records it in `updates`, once per group. Without `compare`,
    /// FIRST_VALUE keeps the first row of each group and LAST_VALUE takes every
    /// row.
    fn find_winners(
        &mut self,
        orderings: &PrimitiveArray<K>,
        group_indices: &[usize],
        rows: impl Iterator<Item = usize>,
        compare: bool,
        updates: &mut Vec<(usize, usize)>,
    ) {
        for row in rows {
            let group_idx = group_indices[row];
            let ordering = orderings.is_valid(row).then(|| orderings.value(row));
            let is_winner = !self.is_sets.get_bit(group_idx)
                || if compare {
                    self.sorts_before_winner(ordering, group_idx)
                } else {
                    !self.pick_first_in_group
                };
            if is_winner {
                self.is_sets.set_bit(group_idx, true);
                self.orderings[group_idx] = ordering.unwrap_or_default();
                self.ordering_nulls.set_bit(group_idx, ordering.is_some());
                if self.seen.get_bit(group_idx) {
                    updates[self.update_pos[group_idx]].1 = row;
                } else {
                    self.seen.set_bit(group_idx, true);
                    self.update_pos[group_idx] = updates.len();
                    updates.push((group_idx, row));
                }
            }
        }
    }

    /// Updates the winners with the `rows` of a batch (all rows if `None`).
    fn update_winners(
        &mut self,
        vals: &ArrayRef,
        orderings: &ArrayRef,
        group_indices: &[usize],
        rows: Option<NullBuffer>,
        compare: bool,
    ) -> Result<()> {
        let orderings = as_primitive_array::<K>(orderings)?;
        // Push to a local: pushing through `self` makes the loop reload its fields.
        let mut updates = std::mem::take(&mut self.updates);
        // Sized once per batch: at most one update per group the batch touches
        let max_updates = group_indices.len().min(self.is_sets.len());
        updates.try_reserve(max_updates).map_err(|e| {
            arrow_datafusion_err!(arrow::error::ArrowError::MemoryError(e.to_string()))
        })?;
        match rows {
            Some(rows) => self.find_winners(
                orderings,
                group_indices,
                rows.valid_indices(),
                compare,
                &mut updates,
            ),
            None => {
                let rows = 0..group_indices.len();
                self.find_winners(orderings, group_indices, rows, compare, &mut updates)
            }
        }
        for &(group_idx, _) in updates.iter() {
            self.seen.set_bit(group_idx, false);
        }
        let result = self.state.update_rows(vals, &updates);
        updates.clear();
        self.updates = updates;
        result
    }

    fn take(&mut self, emit_to: EmitTo) -> Result<(ArrayRef, ArrayRef, BooleanBuffer)> {
        let vals = self.state.take(emit_to)?;
        let orderings = PrimitiveArray::<K>::new(
            emit_to.take_needed(&mut self.orderings).into(),
            Some(NullBuffer::new(state::take_need(
                &mut self.ordering_nulls,
                emit_to,
            ))),
        )
        .with_data_type(self.ordering_dtype.clone());
        let is_sets = state::take_need(&mut self.is_sets, emit_to);
        Ok((vals, Arc::new(orderings), is_sets))
    }
}

impl<K: ArrowPrimitiveType> GroupsAccumulator
    for FirstLastPrimitiveKeyGroupsAccumulator<K>
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let [vals, orderings] = values else {
            return internal_err!("Expected a value and an ordering column");
        };
        self.resize(total_num_groups);
        let rows = self.qualifying_rows(opt_filter, vals);
        let compare = !self.is_input_pre_ordered;
        self.update_winners(vals, orderings, group_indices, rows, compare)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        Ok(self.take(emit_to)?.0)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let (vals, orderings, is_sets) = self.take(emit_to)?;
        Ok(vec![
            vals,
            orderings,
            Arc::new(BooleanArray::new(is_sets, None)),
        ])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let [vals, orderings, is_set] = values else {
            return internal_err!("Expected value, ordering and is_set state columns");
        };
        self.resize(total_num_groups);
        let rows = self.qualifying_rows(Some(as_boolean_array(is_set)?), vals);
        self.update_winners(vals, orderings, group_indices, rows, true)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        Ok(ordered_convert_to_state(values, opt_filter))
    }

    fn size(&self) -> usize {
        self.state.size()
            + self.orderings.capacity() * size_of::<K::Native>()
            + (self.ordering_nulls.capacity()
                + self.is_sets.capacity()
                + self.seen.capacity())
                / 8
            + self.updates.capacity() * size_of::<(usize, usize)>()
            + self.update_pos.capacity() * size_of::<usize>()
    }

    fn shrink_to_fit(&mut self) {
        // `resize` sizes `seen` and `update_pos` again before the next batch
        self.updates = Vec::new();
        self.seen = BooleanBufferBuilder::new(0);
        self.update_pos = Vec::new();
    }
}

/// [`GroupsAccumulator`] for `FIRST_VALUE` without `ORDER BY`.
///
/// Keeps the first qualifying row each group sees, in input order, which is
/// the same row [`TrivialFirstValueAccumulator`] keeps. A group is written at
/// most once, so a batch costs one bit test per row plus one value copy per
/// newly decided group. No step visits groups the batch has no rows for.
///
/// State is `[first_value, is_set]`, the layout of the trivial accumulator.
struct UnorderedFirstValueGroupsAccumulator<S: ValueState> {
    state: S,
    /// `is_sets[group_idx]` is true once the group holds its first value.
    is_sets: BooleanBufferBuilder,
    ignore_nulls: bool,
}

impl<S: ValueState> UnorderedFirstValueGroupsAccumulator<S> {
    fn new(state: S, ignore_nulls: bool) -> Self {
        Self {
            state,
            is_sets: BooleanBufferBuilder::new(0),
            ignore_nulls,
        }
    }

    fn resize(&mut self, total_num_groups: usize) {
        if self.is_sets.len() < total_num_groups {
            self.state.resize(total_num_groups);
            self.is_sets.resize(total_num_groups);
        }
    }

    /// Stores row `idx` of `values` as the group's value unless the group
    /// already has one.
    fn set_if_unset(
        &mut self,
        group_idx: usize,
        values: &ArrayRef,
        idx: usize,
    ) -> Result<()> {
        if !self.is_sets.get_bit(group_idx) {
            self.state.update(group_idx, values, idx)?;
            self.is_sets.set_bit(group_idx, true);
        }
        Ok(())
    }
}

impl<S: ValueState + 'static> GroupsAccumulator
    for UnorderedFirstValueGroupsAccumulator<S>
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize(total_num_groups);
        let values = &values[0];
        for (idx, &group_idx) in group_indices.iter().enumerate() {
            // A row passes the FILTER clause only when the predicate is
            // `true`; rows whose predicate evaluates to `null` are excluded.
            if let Some(filter) = opt_filter
                && !(filter.is_valid(idx) && filter.value(idx))
            {
                continue;
            }
            if self.ignore_nulls && values.is_null(idx) {
                continue;
            }
            self.set_if_unset(group_idx, values, idx)?;
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let values = self.state.take(emit_to)?;
        state::take_need(&mut self.is_sets, emit_to);
        Ok(values)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let values = self.state.take(emit_to)?;
        let is_sets = state::take_need(&mut self.is_sets, emit_to);
        Ok(vec![values, Arc::new(BooleanArray::new(is_sets, None))])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let [values, is_set] = values else {
            return internal_err!(
                "first_value: expected 2 state columns, got {}",
                values.len()
            );
        };
        let is_set = as_boolean_array(is_set)?;
        validate_is_set_flags(is_set, "first_value")?;
        self.resize(total_num_groups);
        for (idx, &group_idx) in group_indices.iter().enumerate() {
            if is_set.value(idx) {
                self.set_if_unset(group_idx, values, idx)?;
            }
        }
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = &values[0];
        let is_set = BooleanArray::from_iter((0..values.len()).map(|idx| {
            let passed_filter =
                opt_filter.is_none_or(|f| f.is_valid(idx) && f.value(idx));
            Some(passed_filter && !(self.ignore_nulls && values.is_null(idx)))
        }));
        Ok(vec![Arc::clone(values), Arc::new(is_set)])
    }

    fn size(&self) -> usize {
        self.state.size() + self.is_sets.capacity() / 8
    }
}

/// This accumulator is used when there is no ordering specified for the
/// `FIRST_VALUE` aggregation. It simply returns the first value it sees
/// according to the pre-existing ordering of the input data, and provides
/// a fast path for this case without needing to maintain any ordering state.
#[derive(Debug)]
pub struct TrivialFirstValueAccumulator {
    first: ScalarValue,
    // Whether we have seen the first value yet.
    is_set: bool,
    // Ignore null values.
    ignore_nulls: bool,
}

impl TrivialFirstValueAccumulator {
    /// Creates a new `TrivialFirstValueAccumulator` for the given `data_type`.
    pub fn try_new(data_type: &DataType, ignore_nulls: bool) -> Result<Self> {
        ScalarValue::try_from(data_type).map(|first| Self {
            first,
            is_set: false,
            ignore_nulls,
        })
    }
}

impl Accumulator for TrivialFirstValueAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.first.clone(), ScalarValue::from(self.is_set)])
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if !self.is_set {
            // Get first entry according to the pre-existing ordering (0th index):
            let value = &values[0];
            let mut first_idx = None;
            if self.ignore_nulls {
                // If ignoring nulls, find the first non-null value.
                for i in 0..value.len() {
                    if !value.is_null(i) {
                        first_idx = Some(i);
                        break;
                    }
                }
            } else if !value.is_empty() {
                // If not ignoring nulls, return the first value if it exists.
                first_idx = Some(0);
            }
            if let Some(first_idx) = first_idx {
                self.first = ScalarValue::try_from_array(&values[0], first_idx)?;
                self.first.compact();
                self.is_set = true;
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // FIRST_VALUE(first1, first2, first3, ...)
        // Second index contains is_set flag.
        if !self.is_set {
            let flags = states[1].as_boolean();
            validate_is_set_flags(flags, "first_value")?;

            let filtered_states =
                filter_states_according_to_is_set(&states[0..1], flags)?;
            if let Some(first) = filtered_states.first()
                && !first.is_empty()
            {
                self.first = ScalarValue::try_from_array(first, 0)?;
                self.first.compact();
                self.is_set = true;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.first.clone())
    }

    fn size(&self) -> usize {
        size_of_val(self) - size_of_val(&self.first) + self.first.size()
    }
}

#[derive(Debug)]
pub struct FirstValueAccumulator {
    first: ScalarValue,
    // Whether we have seen the first value yet.
    is_set: bool,
    // Stores values of the ordering columns corresponding to the first value.
    // These values are used during merging of multiple partitions.
    orderings: Vec<ScalarValue>,
    // Stores the applicable ordering requirement.
    ordering_req: LexOrdering,
    // derived from `ordering_req`.
    sort_options: Vec<SortOptions>,
    // Stores whether incoming data already satisfies the ordering requirement.
    is_input_pre_ordered: bool,
    // Ignore null values.
    ignore_nulls: bool,
}

impl FirstValueAccumulator {
    /// Creates a new `FirstValueAccumulator` for the given `data_type`.
    pub fn try_new(
        data_type: &DataType,
        ordering_dtypes: &[DataType],
        ordering_req: LexOrdering,
        is_input_pre_ordered: bool,
        ignore_nulls: bool,
    ) -> Result<Self> {
        let orderings = ordering_dtypes
            .iter()
            .map(ScalarValue::try_from)
            .collect::<Result<_>>()?;
        let sort_options = get_sort_options(&ordering_req);
        ScalarValue::try_from(data_type).map(|first| Self {
            first,
            is_set: false,
            orderings,
            ordering_req,
            sort_options,
            is_input_pre_ordered,
            ignore_nulls,
        })
    }

    // Updates state with the values in the given row.
    fn update_with_new_row(&mut self, mut row: Vec<ScalarValue>) {
        // Ensure any Array based scalars hold have a single value to reduce memory pressure
        for s in row.iter_mut() {
            s.compact();
        }
        self.first = row.remove(0);
        self.orderings = row;
        self.is_set = true;
    }

    fn get_first_idx(&self, values: &[ArrayRef]) -> Result<Option<usize>> {
        let [value, ordering_values @ ..] = values else {
            return internal_err!("Empty row in FIRST_VALUE");
        };
        if self.is_input_pre_ordered {
            // Get first entry according to the pre-existing ordering (0th index):
            if self.ignore_nulls {
                // If ignoring nulls, find the first non-null value.
                for i in 0..value.len() {
                    if !value.is_null(i) {
                        return Ok(Some(i));
                    }
                }
                return Ok(None);
            } else {
                // If not ignoring nulls, return the first value if it exists.
                return Ok((!value.is_empty()).then_some(0));
            }
        }

        let sort_columns = ordering_values
            .iter()
            .zip(self.ordering_req.iter())
            .map(|(values, req)| SortColumn {
                values: Arc::clone(values),
                options: Some(req.options),
            })
            .collect::<Vec<_>>();

        let comparator = LexicographicalComparator::try_new(&sort_columns)?;

        let min_index = if self.ignore_nulls {
            (0..value.len())
                .filter(|&index| !value.is_null(index))
                .min_by(|&a, &b| comparator.compare(a, b))
        } else {
            (0..value.len()).min_by(|&a, &b| comparator.compare(a, b))
        };

        Ok(min_index)
    }
}

impl Accumulator for FirstValueAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut result = Vec::with_capacity(self.orderings.len() + 2);
        result.push(self.first.clone());
        result.extend(self.orderings.iter().cloned());
        result.push(ScalarValue::from(self.is_set));
        Ok(result)
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(first_idx) = self.get_first_idx(values)? {
            let row = get_row_at_idx(values, first_idx)?;
            if !self.is_set
                || (!self.is_input_pre_ordered
                    && compare_rows(&self.orderings, &row[1..], &self.sort_options)?
                        .is_gt())
            {
                self.update_with_new_row(row);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // FIRST_VALUE(first1, first2, first3, ...)
        // last index contains is_set flag.
        let is_set_idx = states.len() - 1;
        let flags = states[is_set_idx].as_boolean();
        validate_is_set_flags(flags, "first_value")?;

        let filtered_states =
            filter_states_according_to_is_set(&states[0..is_set_idx], flags)?;
        // 1..is_set_idx range corresponds to ordering section
        let sort_columns =
            convert_to_sort_cols(&filtered_states[1..is_set_idx], &self.ordering_req);

        let comparator = LexicographicalComparator::try_new(&sort_columns)?;
        let min = (0..filtered_states[0].len()).min_by(|&a, &b| comparator.compare(a, b));

        if let Some(first_idx) = min {
            let mut first_row = get_row_at_idx(&filtered_states, first_idx)?;
            // When collecting orderings, we exclude the is_set flag from the state.
            let first_ordering = &first_row[1..is_set_idx];
            // Either there is no existing value, or there is an earlier version in new data.
            if !self.is_set
                || compare_rows(&self.orderings, first_ordering, &self.sort_options)?
                    .is_gt()
            {
                // Update with first value in the state. Note that we should exclude the
                // is_set flag from the state. Otherwise, we will end up with a state
                // containing two is_set flags.
                assert!(is_set_idx <= first_row.len());
                first_row.resize(is_set_idx, ScalarValue::Null);
                self.update_with_new_row(first_row);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.first.clone())
    }

    fn size(&self) -> usize {
        size_of_val(self) - size_of_val(&self.first)
            + self.first.size()
            + ScalarValue::size_of_vec(&self.orderings)
            - size_of_val(&self.orderings)
    }
}

#[user_doc(
    doc_section(label = "General Functions"),
    description = "Returns the last element in an aggregation group according to the requested ordering. If no ordering is given, returns an arbitrary element from the group.",
    syntax_example = "last_value(expression [ORDER BY expression])",
    sql_example = r#"```sql
> SELECT last_value(column_name ORDER BY other_column) FROM table_name;
+-----------------------------------------------+
| last_value(column_name ORDER BY other_column) |
+-----------------------------------------------+
| last_element                                  |
+-----------------------------------------------+
```"#,
    standard_argument(name = "expression",)
)]
#[derive(PartialEq, Eq, Hash, Debug)]
pub struct LastValue {
    signature: Signature,
    is_input_pre_ordered: bool,
}

impl Default for LastValue {
    fn default() -> Self {
        Self::new()
    }
}

impl LastValue {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            is_input_pre_ordered: false,
        }
    }
}

impl AggregateUDFImpl for LastValue {
    fn name(&self) -> &str {
        "last_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        udaf_return_field_preserving_arg_metadata(self, arg_fields)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let Some(ordering) = LexOrdering::new(acc_args.order_bys.to_vec()) else {
            return TrivialLastValueAccumulator::try_new(
                acc_args.return_field.data_type(),
                acc_args.ignore_nulls,
            )
            .map(|acc| Box::new(acc) as _);
        };
        let ordering_dtypes = ordering
            .iter()
            .map(|e| e.expr.data_type(acc_args.schema))
            .collect::<Result<Vec<_>>>()?;
        Ok(Box::new(LastValueAccumulator::try_new(
            acc_args.return_field.data_type(),
            &ordering_dtypes,
            ordering,
            self.is_input_pre_ordered,
            acc_args.ignore_nulls,
        )?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let mut fields = vec![
            Field::new(
                format_state_name(args.name, "last_value"),
                args.return_field.data_type().clone(),
                true,
            )
            .into(),
        ];
        fields.extend(ordering_state_fields(args.name, args.ordering_fields));
        fields.push(
            Field::new(
                format_state_name(args.name, "last_value_is_set"),
                DataType::Boolean,
                true,
            )
            .into(),
        );
        Ok(fields)
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial_ordering: bool,
    ) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(Some(Arc::new(Self {
            signature: self.signature.clone(),
            is_input_pre_ordered: beneficial_ordering,
        })))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Beneficial
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Reversed(first_value_udaf())
    }

    fn supports_null_handling_clause(&self) -> bool {
        true
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.order_bys.is_empty() && groups_accumulator_supported(&args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        create_groups_accumulator(&args, false, self.is_input_pre_ordered, self.name())
    }

    // TODO: whether this is `DistinctHandling::Insensitive` depends on `ORDER BY`.
    // `last_value(DISTINCT x ORDER BY y)` deduplicates `x` and leaves the `y`
    // ordering meaningless, while `last_value(DISTINCT x ORDER BY x)` is
    // `max(x)` when `x` has no NULL. Left at the default `Sensitive` until that is settled, even
    // though the accumulator ignores `is_distinct` today.
}

/// This accumulator is used when there is no ordering specified for the
/// `LAST_VALUE` aggregation. It simply updates the last value it sees
/// according to the pre-existing ordering of the input data, and provides
/// a fast path for this case without needing to maintain any ordering state.
#[derive(Debug)]
pub struct TrivialLastValueAccumulator {
    last: ScalarValue,
    // The `is_set` flag keeps track of whether the last value is finalized.
    // This information is used to discriminate genuine NULLs and NULLS that
    // occur due to empty partitions.
    is_set: bool,
    // Ignore null values.
    ignore_nulls: bool,
}

impl TrivialLastValueAccumulator {
    /// Creates a new `TrivialLastValueAccumulator` for the given `data_type`.
    pub fn try_new(data_type: &DataType, ignore_nulls: bool) -> Result<Self> {
        ScalarValue::try_from(data_type).map(|last| Self {
            last,
            is_set: false,
            ignore_nulls,
        })
    }
}

impl Accumulator for TrivialLastValueAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.last.clone(), ScalarValue::from(self.is_set)])
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // Get last entry according to the pre-existing ordering (0th index):
        let value = &values[0];
        let mut last_idx = None;
        if self.ignore_nulls {
            // If ignoring nulls, find the last non-null value.
            for i in (0..value.len()).rev() {
                if !value.is_null(i) {
                    last_idx = Some(i);
                    break;
                }
            }
        } else if !value.is_empty() {
            // If not ignoring nulls, return the last value if it exists.
            last_idx = Some(value.len() - 1);
        }
        if let Some(last_idx) = last_idx {
            self.last = ScalarValue::try_from_array(&values[0], last_idx)?;
            self.last.compact();
            self.is_set = true;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // LAST_VALUE(last1, last2, last3, ...)
        // Second index contains is_set flag.
        let flags = states[1].as_boolean();
        validate_is_set_flags(flags, "last_value")?;

        let filtered_states = filter_states_according_to_is_set(&states[0..1], flags)?;
        if let Some(last) = filtered_states.last()
            && !last.is_empty()
        {
            self.last = ScalarValue::try_from_array(last, last.len() - 1)?;
            self.is_set = true;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.last.clone())
    }

    fn size(&self) -> usize {
        size_of_val(self) - size_of_val(&self.last) + self.last.size()
    }
}

#[derive(Debug)]
struct LastValueAccumulator {
    last: ScalarValue,
    // The `is_set` flag keeps track of whether the last value is finalized.
    // This information is used to discriminate genuine NULLs and NULLS that
    // occur due to empty partitions.
    is_set: bool,
    // Stores values of the ordering columns corresponding to the first value.
    // These values are used during merging of multiple partitions.
    orderings: Vec<ScalarValue>,
    // Stores the applicable ordering requirement.
    ordering_req: LexOrdering,
    // derived from `ordering_req`.
    sort_options: Vec<SortOptions>,
    // Stores whether incoming data already satisfies the ordering requirement.
    is_input_pre_ordered: bool,
    // Ignore null values.
    ignore_nulls: bool,
}

impl LastValueAccumulator {
    /// Creates a new `LastValueAccumulator` for the given `data_type`.
    pub fn try_new(
        data_type: &DataType,
        ordering_dtypes: &[DataType],
        ordering_req: LexOrdering,
        is_input_pre_ordered: bool,
        ignore_nulls: bool,
    ) -> Result<Self> {
        let orderings = ordering_dtypes
            .iter()
            .map(ScalarValue::try_from)
            .collect::<Result<_>>()?;
        let sort_options = get_sort_options(&ordering_req);
        ScalarValue::try_from(data_type).map(|last| Self {
            last,
            is_set: false,
            orderings,
            ordering_req,
            sort_options,
            is_input_pre_ordered,
            ignore_nulls,
        })
    }

    // Updates state with the values in the given row.
    fn update_with_new_row(&mut self, mut row: Vec<ScalarValue>) {
        // Ensure any Array based scalars hold have a single value to reduce memory pressure
        for s in row.iter_mut() {
            s.compact();
        }
        self.last = row.remove(0);
        self.orderings = row;
        self.is_set = true;
    }

    fn get_last_idx(&self, values: &[ArrayRef]) -> Result<Option<usize>> {
        let [value, ordering_values @ ..] = values else {
            return internal_err!("Empty row in LAST_VALUE");
        };
        if self.is_input_pre_ordered {
            // Get last entry according to the order of data:
            if self.ignore_nulls {
                // If ignoring nulls, find the last non-null value.
                for i in (0..value.len()).rev() {
                    if !value.is_null(i) {
                        return Ok(Some(i));
                    }
                }
                return Ok(None);
            } else {
                return Ok((!value.is_empty()).then_some(value.len() - 1));
            }
        }

        let sort_columns = ordering_values
            .iter()
            .zip(self.ordering_req.iter())
            .map(|(values, req)| SortColumn {
                values: Arc::clone(values),
                options: Some(req.options),
            })
            .collect::<Vec<_>>();

        let comparator = LexicographicalComparator::try_new(&sort_columns)?;
        let max_ind = if self.ignore_nulls {
            (0..value.len())
                .filter(|&index| !(value.is_null(index)))
                .max_by(|&a, &b| comparator.compare(a, b))
        } else {
            (0..value.len()).max_by(|&a, &b| comparator.compare(a, b))
        };

        Ok(max_ind)
    }
}

impl Accumulator for LastValueAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut result = Vec::with_capacity(self.orderings.len() + 2);
        result.push(self.last.clone());
        result.extend(self.orderings.iter().cloned());
        result.push(ScalarValue::from(self.is_set));
        Ok(result)
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(last_idx) = self.get_last_idx(values)? {
            let row = get_row_at_idx(values, last_idx)?;
            let orderings = &row[1..];
            // Update when there is a more recent entry
            if !self.is_set
                || self.is_input_pre_ordered
                || compare_rows(&self.orderings, orderings, &self.sort_options)?.is_lt()
            {
                self.update_with_new_row(row);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // LAST_VALUE(last1, last2, last3, ...)
        // last index contains is_set flag.
        let is_set_idx = states.len() - 1;
        let flags = states[is_set_idx].as_boolean();
        validate_is_set_flags(flags, "last_value")?;

        let filtered_states =
            filter_states_according_to_is_set(&states[0..is_set_idx], flags)?;
        // 1..is_set_idx range corresponds to ordering section
        let sort_columns =
            convert_to_sort_cols(&filtered_states[1..is_set_idx], &self.ordering_req);

        let comparator = LexicographicalComparator::try_new(&sort_columns)?;
        let max = (0..filtered_states[0].len()).max_by(|&a, &b| comparator.compare(a, b));

        if let Some(last_idx) = max {
            let mut last_row = get_row_at_idx(&filtered_states, last_idx)?;
            // When collecting orderings, we exclude the is_set flag from the state.
            let last_ordering = &last_row[1..is_set_idx];
            // Either there is no existing value, or there is a newer (latest)
            // version in the new data:
            if !self.is_set
                || self.is_input_pre_ordered
                || compare_rows(&self.orderings, last_ordering, &self.sort_options)?
                    .is_lt()
            {
                // Update with last value in the state. Note that we should exclude the
                // is_set flag from the state. Otherwise, we will end up with a state
                // containing two is_set flags.
                assert!(is_set_idx <= last_row.len());
                last_row.resize(is_set_idx, ScalarValue::Null);
                self.update_with_new_row(last_row);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.last.clone())
    }

    fn size(&self) -> usize {
        size_of_val(self) - size_of_val(&self.last)
            + self.last.size()
            + ScalarValue::size_of_vec(&self.orderings)
            - size_of_val(&self.orderings)
    }
}

/// Validates that `is_set flags` do not contain NULL values.
fn validate_is_set_flags(flags: &BooleanArray, function_name: &str) -> Result<()> {
    if flags.null_count() > 0 {
        return Err(DataFusionError::Internal(format!(
            "{function_name}: is_set flags contain nulls"
        )));
    }
    Ok(())
}

/// Filters states according to the `is_set` flag at the last column and returns
/// the resulting states.
fn filter_states_according_to_is_set(
    states: &[ArrayRef],
    flags: &BooleanArray,
) -> Result<Vec<ArrayRef>> {
    states
        .iter()
        .map(|state| compute::filter(state, flags).map_err(|e| arrow_datafusion_err!(e)))
        .collect()
}

/// Combines array refs and their corresponding orderings to construct `SortColumn`s.
fn convert_to_sort_cols(arrs: &[ArrayRef], sort_exprs: &LexOrdering) -> Vec<SortColumn> {
    arrs.iter()
        .zip(sort_exprs.iter())
        .map(|(item, sort_expr)| SortColumn {
            values: Arc::clone(item),
            options: Some(sort_expr.options),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::iter::repeat_with;

    use arrow::{
        array::{BooleanArray, Int64Array, ListArray, PrimitiveArray, StringArray},
        buffer::NullBuffer,
        compute::SortOptions,
        datatypes::Schema,
    };
    use datafusion_physical_expr::{PhysicalSortExpr, expressions::col};

    use super::*;

    #[test]
    fn test_first_last_value_value() -> Result<()> {
        let mut first_accumulator =
            TrivialFirstValueAccumulator::try_new(&DataType::Int64, false)?;
        let mut last_accumulator =
            TrivialLastValueAccumulator::try_new(&DataType::Int64, false)?;
        // first value in the tuple is start of the range (inclusive),
        // second value in the tuple is end of the range (exclusive)
        let ranges: Vec<(i64, i64)> = vec![(0, 10), (1, 11), (2, 13)];
        // create 3 ArrayRefs between each interval e.g from 0 to 9, 1 to 10, 2 to 12
        let arrs = ranges
            .into_iter()
            .map(|(start, end)| {
                Arc::new(Int64Array::from((start..end).collect::<Vec<_>>())) as ArrayRef
            })
            .collect::<Vec<_>>();
        for arr in arrs {
            // Once first_value is set, accumulator should remember it.
            // It shouldn't update first_value for each new batch
            first_accumulator.update_batch(&[Arc::clone(&arr)])?;
            // last_value should be updated for each new batch.
            last_accumulator.update_batch(&[arr])?;
        }
        // First Value comes from the first value of the first batch which is 0
        assert_eq!(first_accumulator.evaluate()?, ScalarValue::Int64(Some(0)));
        // Last value comes from the last value of the last batch which is 12
        assert_eq!(last_accumulator.evaluate()?, ScalarValue::Int64(Some(12)));
        Ok(())
    }

    #[test]
    fn test_first_last_state_after_merge() -> Result<()> {
        let ranges: Vec<(i64, i64)> = vec![(0, 10), (1, 11), (2, 13)];
        // create 3 ArrayRefs between each interval e.g from 0 to 9, 1 to 10, 2 to 12
        let arrs = ranges
            .into_iter()
            .map(|(start, end)| {
                Arc::new((start..end).collect::<Int64Array>()) as ArrayRef
            })
            .collect::<Vec<_>>();

        // FirstValueAccumulator
        let mut first_accumulator =
            TrivialFirstValueAccumulator::try_new(&DataType::Int64, false)?;

        first_accumulator.update_batch(&[Arc::clone(&arrs[0])])?;
        let state1 = first_accumulator.state()?;

        let mut first_accumulator =
            TrivialFirstValueAccumulator::try_new(&DataType::Int64, false)?;
        first_accumulator.update_batch(&[Arc::clone(&arrs[1])])?;
        let state2 = first_accumulator.state()?;

        assert_eq!(state1.len(), state2.len());

        let mut states = vec![];

        for idx in 0..state1.len() {
            states.push(compute::concat(&[
                &state1[idx].to_array()?,
                &state2[idx].to_array()?,
            ])?);
        }

        let mut first_accumulator =
            TrivialFirstValueAccumulator::try_new(&DataType::Int64, false)?;
        first_accumulator.merge_batch(&states)?;

        let merged_state = first_accumulator.state()?;
        assert_eq!(merged_state.len(), state1.len());

        // LastValueAccumulator
        let mut last_accumulator =
            TrivialLastValueAccumulator::try_new(&DataType::Int64, false)?;

        last_accumulator.update_batch(&[Arc::clone(&arrs[0])])?;
        let state1 = last_accumulator.state()?;

        let mut last_accumulator =
            TrivialLastValueAccumulator::try_new(&DataType::Int64, false)?;
        last_accumulator.update_batch(&[Arc::clone(&arrs[1])])?;
        let state2 = last_accumulator.state()?;

        assert_eq!(state1.len(), state2.len());

        let mut states = vec![];

        for idx in 0..state1.len() {
            states.push(compute::concat(&[
                &state1[idx].to_array()?,
                &state2[idx].to_array()?,
            ])?);
        }

        let mut last_accumulator =
            TrivialLastValueAccumulator::try_new(&DataType::Int64, false)?;
        last_accumulator.merge_batch(&states)?;

        let merged_state = last_accumulator.state()?;
        assert_eq!(merged_state.len(), state1.len());
        assert_eq!(last_accumulator.evaluate()?, ScalarValue::Int64(Some(10)));

        Ok(())
    }

    #[test]
    fn test_trivial_last_value_merge_all_flags_false() -> Result<()> {
        let mut acc = TrivialLastValueAccumulator::try_new(&DataType::Int64, false)?;
        let states: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![None, None])),
            Arc::new(BooleanArray::from(vec![false, false])),
        ];

        acc.merge_batch(&states)?;
        assert_eq!(acc.evaluate()?, ScalarValue::Int64(None));
        Ok(())
    }

    #[test]
    fn test_first_group_acc() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
            Field::new("d", DataType::Int32, true),
            Field::new("e", DataType::Boolean, true),
        ]));

        let sort_keys = [PhysicalSortExpr {
            expr: col("c", &schema).unwrap(),
            options: SortOptions::default(),
        }];

        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_keys.into(),
            true,
            &[DataType::Int64],
            true,
            false,
        )?;

        let mut val_with_orderings = {
            let mut val_with_orderings = Vec::<ArrayRef>::new();

            let vals = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(-6)]));
            let orderings = Arc::new(Int64Array::from(vec![1, -9, 3, -6]));

            val_with_orderings.push(vals);
            val_with_orderings.push(orderings);

            val_with_orderings
        };

        group_acc.update_batch(
            &val_with_orderings,
            &[0, 1, 2, 1],
            Some(&BooleanArray::from(vec![true, true, false, true])),
            3,
        )?;
        assert_eq!(
            group_acc.built_orderings().size(),
            group_acc.built_orderings().compute_size()
        );

        let state = group_acc.state(EmitTo::All)?;

        let expected_state: Vec<Arc<dyn Array>> = vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(-6), None])),
            Arc::new(Int64Array::from(vec![Some(1), Some(-6), None])),
            Arc::new(BooleanArray::from(vec![true, true, false])),
        ];
        assert_eq!(state, expected_state);

        assert_eq!(
            group_acc.built_orderings().size(),
            group_acc.built_orderings().compute_size()
        );

        group_acc.merge_batch(&state, &[0, 1, 2], 3)?;

        assert_eq!(
            group_acc.built_orderings().size(),
            group_acc.built_orderings().compute_size()
        );

        val_with_orderings.clear();
        val_with_orderings.push(Arc::new(Int64Array::from(vec![6, 6])));
        val_with_orderings.push(Arc::new(Int64Array::from(vec![6, 6])));

        group_acc.update_batch(&val_with_orderings, &[1, 2], None, 4)?;

        let binding = group_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_any().downcast_ref::<Int64Array>().unwrap();

        // group 0 keeps merged value=1 (ordering=1).
        // group 1 keeps merged value=-6 (ordering=-6 < 6, so -6 is "first").
        // group 2 had no merged value (is_set=false), so update_batch value=6 wins.
        let expect: PrimitiveArray<Int64Type> =
            Int64Array::from(vec![Some(1), Some(-6), Some(6), None]);

        assert_eq!(eval_result, &expect);

        assert_eq!(
            group_acc.built_orderings().size(),
            group_acc.built_orderings().compute_size()
        );

        Ok(())
    }

    #[test]
    fn test_group_acc_size_of_ordering() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
            Field::new("d", DataType::Int32, true),
            Field::new("e", DataType::Boolean, true),
        ]));

        let sort_keys = [PhysicalSortExpr {
            expr: col("c", &schema).unwrap(),
            options: SortOptions::default(),
        }];

        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_keys.into(),
            true,
            &[DataType::Int64],
            true,
            false,
        )?;

        let val_with_orderings = {
            let mut val_with_orderings = Vec::<ArrayRef>::new();

            let vals = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(-6)]));
            let orderings = Arc::new(Int64Array::from(vec![1, -9, 3, -6]));

            val_with_orderings.push(vals);
            val_with_orderings.push(orderings);

            val_with_orderings
        };

        for _ in 0..10 {
            group_acc.update_batch(
                &val_with_orderings,
                &[0, 1, 2, 1],
                Some(&BooleanArray::from(vec![true, true, false, true])),
                100,
            )?;
            assert_eq!(
                group_acc.built_orderings().size(),
                group_acc.built_orderings().compute_size()
            );

            group_acc.state(EmitTo::First(2))?;
            assert_eq!(
                group_acc.built_orderings().size(),
                group_acc.built_orderings().compute_size()
            );

            let s = group_acc.state(EmitTo::All)?;
            assert_eq!(
                group_acc.built_orderings().size(),
                group_acc.built_orderings().compute_size()
            );

            group_acc.merge_batch(&s, &Vec::from_iter(0..s[0].len()), 100)?;
            assert_eq!(
                group_acc.built_orderings().size(),
                group_acc.built_orderings().compute_size()
            );

            group_acc.evaluate(EmitTo::First(2))?;
            assert_eq!(
                group_acc.built_orderings().size(),
                group_acc.built_orderings().compute_size()
            );

            group_acc.evaluate(EmitTo::All)?;
            assert_eq!(
                group_acc.built_orderings().size(),
                group_acc.built_orderings().compute_size()
            );
        }

        Ok(())
    }

    #[test]
    fn test_last_group_acc() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
            Field::new("d", DataType::Int32, true),
            Field::new("e", DataType::Boolean, true),
        ]));

        let sort_keys = [PhysicalSortExpr {
            expr: col("c", &schema).unwrap(),
            options: SortOptions::default(),
        }];

        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_keys.into(),
            true,
            &[DataType::Int64],
            false,
            false,
        )?;

        let mut val_with_orderings = {
            let mut val_with_orderings = Vec::<ArrayRef>::new();

            let vals = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(-6)]));
            let orderings = Arc::new(Int64Array::from(vec![1, -9, 3, -6]));

            val_with_orderings.push(vals);
            val_with_orderings.push(orderings);

            val_with_orderings
        };

        group_acc.update_batch(
            &val_with_orderings,
            &[0, 1, 2, 1],
            Some(&BooleanArray::from(vec![true, true, false, true])),
            3,
        )?;

        let state = group_acc.state(EmitTo::All)?;

        let expected_state: Vec<Arc<dyn Array>> = vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(-6), None])),
            Arc::new(Int64Array::from(vec![Some(1), Some(-6), None])),
            Arc::new(BooleanArray::from(vec![true, true, false])),
        ];
        assert_eq!(state, expected_state);

        group_acc.merge_batch(&state, &[0, 1, 2], 3)?;

        val_with_orderings.clear();
        val_with_orderings.push(Arc::new(Int64Array::from(vec![66, 6])));
        val_with_orderings.push(Arc::new(Int64Array::from(vec![66, 6])));

        group_acc.update_batch(&val_with_orderings, &[1, 2], None, 4)?;

        let binding = group_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_any().downcast_ref::<Int64Array>().unwrap();

        // group 0: merged value=1 (ordering=1, is_set=true), update not called.
        // group 1: merged value=-6 (ordering=-6, is_set=true); update ordering=66 > -6
        //          → LAST_VALUE keeps the higher ordering, so group 1 becomes 66.
        // group 2: is_set=false after merge; update_batch sets it to 6.
        let expect: PrimitiveArray<Int64Type> =
            Int64Array::from(vec![Some(1), Some(66), Some(6), None]);

        assert_eq!(eval_result, &expect);

        Ok(())
    }

    /// Rows whose FILTER predicate evaluates to `null` must not pass the
    /// filter, even when the underlying value bit at the null slot is `true`
    /// (#22666).
    #[test]
    fn test_group_acc_filter_null_predicate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
        ]));

        let sort_keys = [PhysicalSortExpr {
            expr: col("c", &schema).unwrap(),
            options: SortOptions::default(),
        }];

        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_keys.into(),
            true,
            &[DataType::Int64],
            true,
            false,
        )?;

        let val_with_orderings: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ];

        // Row 0: predicate is null (but its value bit is true, as produced by
        // kernels such as `b < 1` when the null slot's underlying value is 0)
        // Row 1: predicate is false
        // Row 2: predicate is true
        let filter = BooleanArray::new(
            BooleanBuffer::from(vec![false, true, false, true]),
            Some(NullBuffer::from(BooleanBuffer::from(vec![
                true, false, true, true,
            ]))),
        )
        .slice(1, 3);
        assert_eq!(filter.offset(), 1);

        group_acc.update_batch(&val_with_orderings, &[0, 0, 1], Some(&filter), 2)?;

        let binding = group_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_any().downcast_ref::<Int64Array>().unwrap();

        // Group 0 has no row with a `true` predicate, so it must stay unset.
        // Group 1 takes the only row with a `true` predicate.
        let expect: PrimitiveArray<Int64Type> = Int64Array::from(vec![None, Some(30)]);
        assert_eq!(eval_result, &expect);

        Ok(())
    }

    /// `convert_to_state` stores the user FILTER clause (including its nulls)
    /// in the `is_set` state column, so `merge_batch` must not treat a null
    /// `is_set` entry with a set value bit as "is set" (#22666).
    #[test]
    fn test_group_acc_merge_null_is_set() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("c", DataType::Int64, true),
        ]));

        let sort_keys = [PhysicalSortExpr {
            expr: col("c", &schema).unwrap(),
            options: SortOptions::default(),
        }];

        let group_acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_keys.clone().into(),
            true,
            &[DataType::Int64],
            true,
            false,
        )?;

        let val_with_orderings: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ];

        // Same null-with-set-value-bit filter as above, carried into the state
        let filter = BooleanArray::new(
            BooleanBuffer::from(vec![true, true]),
            Some(NullBuffer::from(BooleanBuffer::from(vec![false, true]))),
        );

        let state = group_acc.convert_to_state(&val_with_orderings, Some(&filter))?;
        assert_eq!(state.len(), 3);

        let mut merging_acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_keys.into(),
            true,
            &[DataType::Int64],
            true,
            false,
        )?;

        merging_acc.merge_batch(&state, &[0, 0], 1)?;

        let binding = merging_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_any().downcast_ref::<Int64Array>().unwrap();

        // Only the second row is valid and passes; the null-predicate row must
        // be skipped even though its value bit is true.
        let expect: PrimitiveArray<Int64Type> = Int64Array::from(vec![Some(20)]);
        assert_eq!(eval_result, &expect);

        Ok(())
    }

    #[test]
    fn test_first_list_acc_size() -> Result<()> {
        fn size_after_batch(values: &[ArrayRef]) -> Result<usize> {
            let mut first_accumulator = TrivialFirstValueAccumulator::try_new(
                &DataType::List(Arc::new(Field::new_list_field(DataType::Int64, false))),
                false,
            )?;

            first_accumulator.update_batch(values)?;

            Ok(first_accumulator.size())
        }

        let batch1 = ListArray::from_iter_primitive::<Int32Type, _, _>(
            repeat_with(|| Some(vec![Some(1)])).take(10000),
        );
        let batch2 =
            ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1)])]);

        let size1 = size_after_batch(&[Arc::new(batch1)])?;
        let size2 = size_after_batch(&[Arc::new(batch2)])?;
        assert_eq!(size1, size2);

        Ok(())
    }

    #[test]
    fn test_last_list_acc_size() -> Result<()> {
        fn size_after_batch(values: &[ArrayRef]) -> Result<usize> {
            let mut last_accumulator = TrivialLastValueAccumulator::try_new(
                &DataType::List(Arc::new(Field::new_list_field(DataType::Int64, false))),
                false,
            )?;

            last_accumulator.update_batch(values)?;

            Ok(last_accumulator.size())
        }

        let batch1 = ListArray::from_iter_primitive::<Int32Type, _, _>(
            repeat_with(|| Some(vec![Some(1)])).take(10000),
        );
        let batch2 =
            ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1)])]);

        let size1 = size_after_batch(&[Arc::new(batch1)])?;
        let size2 = size_after_batch(&[Arc::new(batch2)])?;
        assert_eq!(size1, size2);

        Ok(())
    }

    #[test]
    fn test_first_value_merge_with_is_set_nulls() -> Result<()> {
        // Test data with corrupted is_set flag
        let value = Arc::new(StringArray::from(vec![Some("first_string")])) as ArrayRef;
        let corrupted_flag = Arc::new(BooleanArray::from(vec![None])) as ArrayRef;

        // Test TrivialFirstValueAccumulator
        let mut trivial_accumulator =
            TrivialFirstValueAccumulator::try_new(&DataType::Utf8, false)?;
        let trivial_states = vec![Arc::clone(&value), Arc::clone(&corrupted_flag)];
        let result = trivial_accumulator.merge_batch(&trivial_states);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("is_set flags contain nulls")
        );

        // Test FirstValueAccumulator (with ordering)
        let schema = Schema::new(vec![Field::new("ordering", DataType::Int64, false)]);
        let ordering_expr = col("ordering", &schema)?;
        let mut ordered_accumulator = FirstValueAccumulator::try_new(
            &DataType::Utf8,
            &[DataType::Int64],
            LexOrdering::new(vec![PhysicalSortExpr {
                expr: ordering_expr,
                options: SortOptions::default(),
            }])
            .unwrap(),
            false,
            false,
        )?;
        let ordering = Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef;
        let ordered_states = vec![value, ordering, corrupted_flag];
        let result = ordered_accumulator.merge_batch(&ordered_states);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("is_set flags contain nulls")
        );

        Ok(())
    }

    #[test]
    fn test_last_value_merge_with_is_set_nulls() -> Result<()> {
        // Test data with corrupted is_set flag
        let value = Arc::new(StringArray::from(vec![Some("last_string")])) as ArrayRef;
        let corrupted_flag = Arc::new(BooleanArray::from(vec![None])) as ArrayRef;

        // Test TrivialLastValueAccumulator
        let mut trivial_accumulator =
            TrivialLastValueAccumulator::try_new(&DataType::Utf8, false)?;
        let trivial_states = vec![Arc::clone(&value), Arc::clone(&corrupted_flag)];
        let result = trivial_accumulator.merge_batch(&trivial_states);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("is_set flags contain nulls")
        );

        // Test LastValueAccumulator (with ordering)
        let schema = Schema::new(vec![Field::new("ordering", DataType::Int64, false)]);
        let ordering_expr = col("ordering", &schema)?;
        let mut ordered_accumulator = LastValueAccumulator::try_new(
            &DataType::Utf8,
            &[DataType::Int64],
            LexOrdering::new(vec![PhysicalSortExpr {
                expr: ordering_expr,
                options: SortOptions::default(),
            }])
            .unwrap(),
            false,
            false,
        )?;
        let ordering = Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef;
        let ordered_states = vec![value, ordering, corrupted_flag];
        let result = ordered_accumulator.merge_batch(&ordered_states);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("is_set flags contain nulls")
        );

        Ok(())
    }

    /// End-to-end integration test for the nested-type support added to
    /// [`FirstLastGroupsAccumulator`]: build the accumulator directly with a
    /// [`GenericValueState`] for `List<Int32>` and verify that winners are
    /// selected correctly across multiple batches.
    ///
    /// Mirrors the shape produced by SQL like:
    /// ```sql
    /// SELECT first_value(list_col ORDER BY o DESC) FROM t GROUP BY p
    /// ```
    /// which previously fell back to the per-group `Accumulator` path and
    /// blew up on wide payloads.
    #[test]
    fn test_first_group_acc_list_int32() -> Result<()> {
        let value_type =
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let schema = Arc::new(Schema::new(vec![
            Field::new("val", value_type.clone(), true),
            Field::new("ord", DataType::Int64, true),
        ]));
        let sort_keys = [PhysicalSortExpr {
            expr: col("ord", &schema)?,
            options: SortOptions {
                descending: true,
                nulls_first: false,
            },
        }];

        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            GenericValueState::new(value_type.clone()),
            sort_keys.into(),
            false,
            &[DataType::Int64],
            /* pick_first = */ true,
            false,
        )?;

        // Batch 1: four rows across two groups.
        // Winners (largest ord per group with pick_first=true + DESC):
        //   group 0 -> ord=30 -> [3, 3, 3]
        //   group 1 -> ord=40 -> [4, 4, 4, 4]
        let values_1 = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1)]),
            Some(vec![Some(2), Some(2)]),
            Some(vec![Some(3), Some(3), Some(3)]),
            Some(vec![Some(4), Some(4), Some(4), Some(4)]),
        ]);
        let orderings_1 = Int64Array::from(vec![10, 20, 30, 40]);
        group_acc.update_batch(
            &[
                Arc::new(values_1) as ArrayRef,
                Arc::new(orderings_1) as ArrayRef,
            ],
            &[0, 1, 0, 1],
            None,
            2,
        )?;

        // Batch 2: group 0 gets a new winner ord=50 -> [9, 9]; group 1
        // keeps its previous winner (5 < 40).
        let values_2 = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(9), Some(9)]),
            Some(vec![Some(8)]),
        ]);
        let orderings_2 = Int64Array::from(vec![50, 5]);
        group_acc.update_batch(
            &[
                Arc::new(values_2) as ArrayRef,
                Arc::new(orderings_2) as ArrayRef,
            ],
            &[0, 1],
            None,
            2,
        )?;

        let result = group_acc.evaluate(EmitTo::All)?;
        let result = result.as_list::<i32>();
        assert_eq!(result.len(), 2);
        let g0 = result.value(0);
        let g0 = g0.as_primitive::<Int32Type>();
        assert_eq!(g0.len(), 2);
        assert_eq!(g0.value(0), 9);
        assert_eq!(g0.value(1), 9);
        let g1 = result.value(1);
        let g1 = g1.as_primitive::<Int32Type>();
        assert_eq!(g1.len(), 4);
        for i in 0..4 {
            assert_eq!(g1.value(i), 4);
        }
        Ok(())
    }

    /// Regression test for the wide-payload memory blow-up: run the full
    /// aggregate loop over a batch large enough that the per-group
    /// `Accumulator` path would have generated N * batch-worth of state
    /// (via `ScalarValue::List` clones) and verify that the reported
    /// accumulator size stays proportional to `#groups`, not `#rows`.
    #[test]
    fn test_first_group_acc_list_size_bounded_by_groups() -> Result<()> {
        let value_type =
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let schema = Arc::new(Schema::new(vec![
            Field::new("val", value_type.clone(), true),
            Field::new("ord", DataType::Int64, true),
        ]));
        let sort_keys = [PhysicalSortExpr {
            expr: col("ord", &schema)?,
            options: SortOptions {
                descending: true,
                nulls_first: false,
            },
        }];
        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            GenericValueState::new(value_type),
            sort_keys.into(),
            false,
            &[DataType::Int64],
            true,
            false,
        )?;

        // 10 groups × 10_000 candidate rows per group (100_000 total). Each
        // list value has ~10 elements. Under the old per-group `Accumulator`
        // + Arc-slice code path this would pin every batch in memory.
        const GROUPS: usize = 10;
        const ROWS_PER_GROUP: usize = 10_000;
        const N: usize = GROUPS * ROWS_PER_GROUP;
        let values = ListArray::from_iter_primitive::<Int32Type, _, _>(
            repeat_with(|| Some(vec![Some(1_i32); 10])).take(N),
        );
        let orderings = Int64Array::from((0..N as i64).collect::<Vec<_>>());
        let group_indices: Vec<usize> = (0..N).map(|i| i % GROUPS).collect();

        group_acc.update_batch(
            &[
                Arc::new(values) as ArrayRef,
                Arc::new(orderings) as ArrayRef,
            ],
            &group_indices,
            None,
            GROUPS,
        )?;

        // Sanity: the retained size must be small — well under what a single
        // input batch worth of list buffers would occupy. The exact number is
        // implementation-dependent, but should be O(GROUPS * per-list), not
        // O(N * per-list).
        let size = group_acc.size();
        assert!(
            size < 100_000,
            "accumulator size {size} bytes is not bounded by #groups (10 groups × ~10 int32 list elements)"
        );

        // Winner per group is the row with the largest ord — with our layout
        // that's the last row assigned to each group.
        let result = group_acc.evaluate(EmitTo::All)?;
        let result = result.as_list::<i32>();
        assert_eq!(result.len(), GROUPS);
        for g in 0..GROUPS {
            let winner = result.value(g);
            let winner = winner.as_primitive::<Int32Type>();
            assert_eq!(winner.len(), 10);
            for i in 0..10 {
                assert_eq!(winner.value(i), 1);
            }
        }
        Ok(())
    }

    /// End-to-end memory-savings regression test.
    ///
    /// Streams many independent batches of wide `List<Int32>` payload through
    /// the accumulator, dropping each source batch immediately after feeding
    /// it in. The test then verifies three things:
    ///
    ///   1. The accumulator still emits the correct winners after every
    ///      source batch has been dropped (proves that stored values are
    ///      owned copies, not `Arc` slices into batches that no longer
    ///      exist).
    ///   2. No buffer of any past source batch is shared by the emitted
    ///      output — the raw data-buffer pointer of every source batch is
    ///      recorded, and the final output's buffers must not alias any of
    ///      them (proves `compact()` copied the winners into owned memory).
    ///   3. The accumulator's reported `size()` stays bounded by
    ///      `#groups * per-group-cost`, independent of `#batches * #rows`.
    ///
    /// This is the regression test for the wide-payload pinning behaviour
    /// that motivated this PR.
    #[test]
    fn test_first_group_acc_list_no_source_batch_pinning() -> Result<()> {
        let value_type =
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let schema = Arc::new(Schema::new(vec![
            Field::new("val", value_type.clone(), true),
            Field::new("ord", DataType::Int64, true),
        ]));
        let sort_keys = [PhysicalSortExpr {
            expr: col("ord", &schema)?,
            options: SortOptions {
                descending: true,
                nulls_first: false,
            },
        }];
        let mut group_acc = FirstLastGroupsAccumulator::try_new(
            GenericValueState::new(value_type),
            sort_keys.into(),
            false,
            &[DataType::Int64],
            true,
            false,
        )?;

        const GROUPS: usize = 4;
        const BATCHES: usize = 50;
        const ROWS_PER_BATCH: usize = 256;

        // Record the raw pointer of each source batch's Int32 value-data
        // buffer. If `compact()` did its job, the accumulator's final
        // output must not share any of these pointers — every winner
        // value should have been copied into an owned buffer.
        let mut source_value_ptrs: Vec<*const u8> = Vec::with_capacity(BATCHES);

        // Track the running-max ord we have fed to each group so the test's
        // "expected winner" oracle matches the accumulator's choice.
        let mut expected_ord = [i64::MIN; GROUPS];
        let mut expected_val_repeat = [0_i32; GROUPS];

        for batch in 0..BATCHES {
            // Each batch's list values are `[batch as i32; group_idx + 1]`
            // — a distinct payload per (batch, row) so we can verify the
            // winner by content.
            let values = ListArray::from_iter_primitive::<Int32Type, _, _>(
                (0..ROWS_PER_BATCH).map(|i| {
                    let g = i % GROUPS;
                    Some(vec![Some(batch as i32); g + 1])
                }),
            );
            let orderings = Int64Array::from(
                (0..ROWS_PER_BATCH as i64)
                    .map(|i| batch as i64 * ROWS_PER_BATCH as i64 + i)
                    .collect::<Vec<_>>(),
            );
            let group_indices: Vec<usize> =
                (0..ROWS_PER_BATCH).map(|i| i % GROUPS).collect();

            // Update the oracle: the last row in this batch that hits each
            // group has the largest ord for that group in this batch.
            for i in (0..ROWS_PER_BATCH).rev() {
                let g = i % GROUPS;
                let ord = batch as i64 * ROWS_PER_BATCH as i64 + i as i64;
                if ord > expected_ord[g] {
                    expected_ord[g] = ord;
                    expected_val_repeat[g] = batch as i32;
                }
            }

            // Capture the raw pointer of this batch's Int32 value-data
            // buffer *before* handing ownership to the accumulator. Int32
            // arrays have a single value buffer at index 0.
            source_value_ptrs.push(values.values().to_data().buffers()[0].as_ptr());

            let values_arc: Arc<dyn Array> = Arc::new(values);
            let orderings_arc: Arc<dyn Array> = Arc::new(orderings);

            group_acc.update_batch(
                &[values_arc, orderings_arc],
                &group_indices,
                None,
                GROUPS,
            )?;

            // Drop happens implicitly at end of scope.
        }

        // (2) Size is bounded by #groups. The exact number is
        // implementation-dependent but should be orders of magnitude below
        // `BATCHES * ROWS_PER_BATCH * per-list-cost` (the amount that would
        // be retained under the old Arc-slice pinning bug).
        let size = group_acc.size();
        assert!(
            size < 10_000,
            "accumulator size {size} bytes is not bounded by #groups \
             (expected O({GROUPS}) not O({BATCHES} * {ROWS_PER_BATCH}))"
        );

        // (1) Winners are still readable and match the oracle.
        let result = group_acc.evaluate(EmitTo::All)?;
        let result_list = result.as_list::<i32>();
        assert_eq!(result_list.len(), GROUPS);
        for (g, expected_repeat) in expected_val_repeat.iter().enumerate().take(GROUPS) {
            let winner = result_list.value(g);
            let winner = winner.as_primitive::<Int32Type>();
            assert_eq!(winner.len(), g + 1, "winner list length for group {g}");
            for i in 0..winner.len() {
                assert_eq!(
                    winner.value(i),
                    *expected_repeat,
                    "winner payload mismatch for group {g}"
                );
            }
        }

        // (3) The critical byte-level check: the emitted output's Int32
        // value-data buffer must NOT share a raw pointer with any of the
        // source batches. If `compact()` were omitted, `list_array.value(i)`
        // would yield a slice whose backing buffer points into the source
        // batch — the accumulator would then either pin the batch or emit
        // an output that shares its buffer.
        let result_values_ptr = result_list.values().to_data().buffers()[0].as_ptr();
        for (i, src_ptr) in source_value_ptrs.iter().enumerate() {
            assert_ne!(
                *src_ptr, result_values_ptr,
                "emitted result's Int32 value buffer aliases source batch \
                 {i}'s buffer; compact() is not making an owned copy"
            );
        }
        Ok(())
    }

    // ==================== pre-ordered fast path (#24771) ====================

    use arrow::datatypes::{Field, Int64Type};

    /// Builds a grouped first/last accumulator over Int64 values with a
    /// two-column Int64 ordering requirement `(o1, o2)`.
    #[expect(clippy::fn_params_excessive_bools)]
    fn grouped_acc(
        pick_first: bool,
        ignore_nulls: bool,
        pre_ordered: bool,
        descending: bool,
    ) -> Result<FirstLastGroupsAccumulator<PrimitiveValueState<Int64Type>>> {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("o1", DataType::Int64, true),
            Field::new("o2", DataType::Int64, true),
        ]);
        let options = SortOptions {
            descending,
            nulls_first: false,
        };
        let ordering = LexOrdering::new(vec![
            PhysicalSortExpr::new(col("o1", &schema)?, options),
            PhysicalSortExpr::new(col("o2", &schema)?, options),
        ])
        .unwrap();
        FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            ordering,
            ignore_nulls,
            &[DataType::Int64, DataType::Int64],
            pick_first,
            pre_ordered,
        )
    }

    /// `[value, o1, o2]` columns for one batch.
    fn vo_batch(vals: &[Option<i64>], o1: &[i64], o2: &[i64]) -> Vec<ArrayRef> {
        assert_eq!(vals.len(), o1.len());
        assert_eq!(vals.len(), o2.len());
        vec![
            Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef,
            Arc::new(Int64Array::from(o1.to_vec())) as ArrayRef,
            Arc::new(Int64Array::from(o2.to_vec())) as ArrayRef,
        ]
    }

    type PreOrderedBatch = (Vec<ArrayRef>, Vec<usize>, Option<BooleanArray>, usize);

    /// Feeds identical batches through the tournament path and the pre-ordered
    /// fast path, then asserts that every emitted state column (value,
    /// ordering columns, and the is_set flags) is identical.
    fn assert_matches_tournament(
        pick_first: bool,
        ignore_nulls: bool,
        descending: bool,
        batches: &[PreOrderedBatch],
    ) -> Result<()> {
        let mut slow = grouped_acc(pick_first, ignore_nulls, false, descending)?;
        let mut fast = grouped_acc(pick_first, ignore_nulls, true, descending)?;
        for (cols, group_indices, filter, total_num_groups) in batches {
            slow.update_batch(cols, group_indices, filter.as_ref(), *total_num_groups)?;
            fast.update_batch(cols, group_indices, filter.as_ref(), *total_num_groups)?;
        }
        let slow_state = slow.state(EmitTo::All)?;
        let fast_state = fast.state(EmitTo::All)?;
        assert_eq!(slow_state.len(), fast_state.len());
        for (col_idx, (s, f)) in slow_state.iter().zip(fast_state.iter()).enumerate() {
            assert_eq!(
                s.to_data(),
                f.to_data(),
                "state column {col_idx} differs between tournament and \
                 pre-ordered fast path"
            );
        }
        Ok(())
    }

    fn int64_values(arr: &ArrayRef) -> Vec<Option<i64>> {
        let arr = arr.as_primitive::<Int64Type>();
        (0..arr.len())
            .map(|i| arr.is_valid(i).then(|| arr.value(i)))
            .collect()
    }

    /// LAST_VALUE, ascending, groups interleaved (PartiallySorted-style shape:
    /// each group's own rows are ordered even though groups mix), duplicate
    /// `o1` broken by `o2`, one group appearing only in the second batch.
    #[test]
    fn pre_ordered_last_value_matches_tournament() -> Result<()> {
        let batches: Vec<PreOrderedBatch> = vec![
            (
                vo_batch(
                    &[Some(10), Some(20), Some(11), Some(12), Some(21)],
                    &[1, 1, 2, 2, 3],
                    &[1, 1, 1, 2, 1],
                ),
                vec![0, 1, 0, 0, 1],
                None,
                2,
            ),
            (
                vo_batch(&[Some(13), Some(30), Some(22)], &[4, 1, 5], &[1, 1, 1]),
                vec![0, 2, 1],
                None,
                3,
            ),
        ];
        assert_matches_tournament(false, false, false, &batches)?;

        // Explicit expected values, so both paths being wrong together is
        // caught too: group 0 last row is (o=4,1)->13, group 1 is (5,1)->22,
        // group 2 only saw (1,1)->30.
        let mut fast = grouped_acc(false, false, true, false)?;
        for (cols, gids, filter, total) in &batches {
            fast.update_batch(cols, gids, filter.as_ref(), *total)?;
        }
        let out = fast.evaluate(EmitTo::All)?;
        assert_eq!(int64_values(&out), vec![Some(13), Some(22), Some(30)]);
        Ok(())
    }

    /// FIRST_VALUE, ascending: the first batch decides every group it saw;
    /// later batches must not overwrite.
    #[test]
    fn pre_ordered_first_value_locks_after_first_qualifying_row() -> Result<()> {
        let batches: Vec<PreOrderedBatch> = vec![
            (
                vo_batch(&[Some(10), Some(20)], &[1, 1], &[1, 2]),
                vec![0, 1],
                None,
                2,
            ),
            (
                vo_batch(&[Some(99), Some(98), Some(30)], &[2, 3, 1], &[1, 1, 1]),
                vec![0, 1, 2],
                None,
                3,
            ),
        ];
        assert_matches_tournament(true, false, false, &batches)?;

        let mut fast = grouped_acc(true, false, true, false)?;
        for (cols, gids, filter, total) in &batches {
            fast.update_batch(cols, gids, filter.as_ref(), *total)?;
        }
        let out = fast.evaluate(EmitTo::All)?;
        assert_eq!(int64_values(&out), vec![Some(10), Some(20), Some(30)]);
        Ok(())
    }

    /// Descending ordering requirement with input laid out descending: the
    /// physically-last row is still the requirement's extreme.
    #[test]
    fn pre_ordered_descending_matches_tournament() -> Result<()> {
        let batches: Vec<PreOrderedBatch> = vec![
            (
                vo_batch(
                    &[Some(1), Some(2), Some(3), Some(4)],
                    &[9, 9, 7, 5],
                    &[5, 3, 1, 1],
                ),
                vec![0, 0, 1, 0],
                None,
                2,
            ),
            (
                vo_batch(&[Some(5), Some(6)], &[4, 2], &[9, 9]),
                vec![0, 1],
                None,
                2,
            ),
        ];
        assert_matches_tournament(false, false, true, &batches)?;
        assert_matches_tournament(true, false, true, &batches)?;
        Ok(())
    }

    /// FILTER interaction: a row with a `null` predicate is excluded; a group
    /// whose rows are all filtered in the last batch keeps its earlier winner;
    /// a group filtered everywhere stays unset (emits null + is_set=false).
    #[test]
    fn pre_ordered_respects_filter() -> Result<()> {
        let batches: Vec<PreOrderedBatch> = vec![
            (
                vo_batch(
                    &[Some(10), Some(11), Some(20), Some(30)],
                    &[1, 2, 1, 1],
                    &[1, 1, 1, 1],
                ),
                vec![0, 0, 1, 2],
                Some(BooleanArray::from(vec![
                    Some(true),
                    Some(true),
                    Some(true),
                    Some(false),
                ])),
                3,
            ),
            (
                vo_batch(&[Some(12), Some(21), Some(31)], &[3, 2, 2], &[1, 1, 1]),
                vec![0, 1, 2],
                Some(BooleanArray::from(vec![Some(false), None, Some(false)])),
                3,
            ),
        ];
        assert_matches_tournament(false, false, false, &batches)?;

        let mut fast = grouped_acc(false, false, true, false)?;
        for (cols, gids, filter, total) in &batches {
            fast.update_batch(cols, gids, filter.as_ref(), *total)?;
        }
        let state = fast.state(EmitTo::All)?;
        // value column: group 0 keeps batch-1 winner 11 (batch 2 filtered),
        // group 1 keeps 20 (null predicate excluded), group 2 never set.
        assert_eq!(int64_values(&state[0]), vec![Some(11), Some(20), None]);
        let is_sets = state.last().unwrap().as_boolean();
        assert_eq!(
            (0..3).map(|i| is_sets.value(i)).collect::<Vec<_>>(),
            vec![true, true, false]
        );
        Ok(())
    }

    /// IGNORE NULLS: null values are skipped, so the winner is the last
    /// non-null row; an all-null group stays unset.
    #[test]
    fn pre_ordered_respects_ignore_nulls() -> Result<()> {
        let batches: Vec<PreOrderedBatch> = vec![
            (
                vo_batch(
                    &[Some(10), None, None, Some(20)],
                    &[1, 2, 1, 1],
                    &[1, 1, 1, 2],
                ),
                vec![0, 0, 1, 1],
                None,
                2,
            ),
            (
                vo_batch(&[None, None], &[3, 2], &[1, 1]),
                vec![0, 2],
                None,
                3,
            ),
        ];
        assert_matches_tournament(false, true, false, &batches)?;
        assert_matches_tournament(true, true, false, &batches)?;

        let mut fast = grouped_acc(false, true, true, false)?;
        for (cols, gids, filter, total) in &batches {
            fast.update_batch(cols, gids, filter.as_ref(), *total)?;
        }
        let state = fast.state(EmitTo::All)?;
        assert_eq!(int64_values(&state[0]), vec![Some(10), Some(20), None]);
        Ok(())
    }

    /// Ties: among rows with equal ordering keys the fast path picks the
    /// physically last row for LAST_VALUE / first row for FIRST_VALUE,
    /// matching the single-group pre-ordered accumulator. (The tournament
    /// path keeps the first-seen row of a tie, so the two paths may pick
    /// different — equally valid — rows; this test pins the fast path's
    /// choice rather than asserting equivalence.)
    #[test]
    fn pre_ordered_tie_picks_positional_extreme() -> Result<()> {
        let cols = vo_batch(&[Some(10), Some(11), Some(12)], &[1, 1, 1], &[1, 1, 1]);
        let mut last = grouped_acc(false, false, true, false)?;
        last.update_batch(&cols, &[0, 0, 0], None, 1)?;
        assert_eq!(int64_values(&last.evaluate(EmitTo::All)?), vec![Some(12)]);

        let mut first = grouped_acc(true, false, true, false)?;
        first.update_batch(&cols, &[0, 0, 0], None, 1)?;
        assert_eq!(int64_values(&first.evaluate(EmitTo::All)?), vec![Some(10)]);
        Ok(())
    }

    /// RESPECT NULLS (the default): a null value can itself be the winner;
    /// the fast path must not treat value-nulls specially.
    #[test]
    fn pre_ordered_respect_nulls_null_can_win() -> Result<()> {
        let batches: Vec<PreOrderedBatch> = vec![
            (
                vo_batch(&[Some(10), None], &[1, 2], &[1, 1]),
                vec![0, 0],
                None,
                1,
            ),
            (
                vo_batch(&[None, Some(7)], &[1, 2], &[1, 1]),
                vec![1, 1],
                None,
                2,
            ),
        ];
        assert_matches_tournament(false, false, false, &batches)?;
        assert_matches_tournament(true, false, false, &batches)?;

        let mut fast = grouped_acc(false, false, true, false)?;
        for (cols, gids, filter, total) in &batches {
            fast.update_batch(cols, gids, filter.as_ref(), *total)?;
        }
        // Group 0's last row is the null; it wins under RESPECT NULLS.
        let out = fast.evaluate(EmitTo::All)?;
        assert_eq!(int64_values(&out), vec![None, Some(7)]);
        Ok(())
    }

    /// Draining with `EmitTo::First(n)` mid-stream shifts group indices; the
    /// fast path must stay in lockstep with the tournament path across the
    /// shift.
    #[test]
    fn pre_ordered_survives_partial_emit() -> Result<()> {
        let mut slow = grouped_acc(false, false, false, false)?;
        let mut fast = grouped_acc(false, false, true, false)?;

        let b1 = vo_batch(&[Some(10), Some(20), Some(30)], &[1, 1, 1], &[1, 1, 1]);
        for acc in [&mut slow, &mut fast] {
            acc.update_batch(&b1, &[0, 1, 2], None, 3)?;
        }

        // Emit the first two groups; group 2 shifts down to index 0.
        let s1 = slow.state(EmitTo::First(2))?;
        let f1 = fast.state(EmitTo::First(2))?;
        for (s, f) in s1.iter().zip(f1.iter()) {
            assert_eq!(s.to_data(), f.to_data());
        }
        assert_eq!(int64_values(&f1[0]), vec![Some(10), Some(20)]);

        // Keep feeding the surviving group (now index 0) plus a new group.
        let b2 = vo_batch(&[Some(31), Some(40)], &[2, 1], &[1, 1]);
        for acc in [&mut slow, &mut fast] {
            acc.update_batch(&b2, &[0, 1], None, 2)?;
        }
        let s2 = slow.state(EmitTo::All)?;
        let f2 = fast.state(EmitTo::All)?;
        for (s, f) in s2.iter().zip(f2.iter()) {
            assert_eq!(s.to_data(), f.to_data());
        }
        assert_eq!(int64_values(&f2[0]), vec![Some(31), Some(40)]);
        Ok(())
    }

    /// End-to-end partial→final: states produced by the fast path carry the
    /// winning ordering values, so a (never pre-ordered) final-stage
    /// accumulator merging two partitions in either arrival order picks the
    /// true global extreme.
    #[test]
    fn pre_ordered_partial_states_merge_correctly() -> Result<()> {
        let make_partition_state = |o1: i64, val: i64| -> Result<Vec<ArrayRef>> {
            let mut partial = grouped_acc(false, false, true, false)?;
            partial.update_batch(&vo_batch(&[Some(val)], &[o1], &[1]), &[0], None, 1)?;
            partial.state(EmitTo::All)
        };
        // Partition A saw the later row (o1=9), partition B the earlier one.
        let a = make_partition_state(9, 900)?;
        let b = make_partition_state(3, 300)?;

        for order in [[&a, &b], [&b, &a]] {
            let mut final_acc = grouped_acc(false, false, false, false)?;
            for state in order {
                final_acc.merge_batch(state, &[0], 1)?;
            }
            let out = final_acc.evaluate(EmitTo::All)?;
            assert_eq!(int64_values(&out), vec![Some(900)]);
        }
        Ok(())
    }

    /// Winner collection and scoreboard reset must scale with the groups a
    /// batch touches, not with `total_num_groups`. Correctness side of that:
    /// sparse high group indices against a large total still resolve.
    #[test]
    fn pre_ordered_sparse_groups_large_total() -> Result<()> {
        let total = 100_000;
        let mut fast = grouped_acc(false, false, true, false)?;
        fast.update_batch(
            &vo_batch(&[Some(10), Some(20)], &[1, 1], &[1, 1]),
            &[7, 42_000],
            None,
            total,
        )?;
        fast.update_batch(
            &vo_batch(&[Some(11), Some(30)], &[2, 1], &[1, 1]),
            &[7, 99_999],
            None,
            total,
        )?;
        let out = fast.evaluate(EmitTo::All)?;
        let vals = int64_values(&out);
        assert_eq!(vals.len(), total);
        assert_eq!(vals[7], Some(11));
        assert_eq!(vals[42_000], Some(20));
        assert_eq!(vals[99_999], Some(30));
        assert_eq!(vals[0], None);
        Ok(())
    }

    /// The aggregation stream calls `merge_batch` on the same accumulators
    /// when replaying spilled state, and the tournament helper leaves its
    /// winners' scoreboard bits set. A later pre-ordered `update_batch` must
    /// not mistake those for "touched in this batch", or a merged group's
    /// newer row is dropped from the winner list.
    #[test]
    fn pre_ordered_update_after_merge_interleave() -> Result<()> {
        let merged_state = {
            let mut partial = grouped_acc(false, false, true, false)?;
            partial.update_batch(&vo_batch(&[Some(100)], &[1], &[1]), &[0], None, 1)?;
            partial.state(EmitTo::All)?
        };

        let mut acc = grouped_acc(false, false, true, false)?;
        acc.merge_batch(&merged_state, &[0], 1)?;
        // A newer row (higher ordering key) for the merged group arrives
        // through the fast path afterwards.
        acc.update_batch(&vo_batch(&[Some(500)], &[5], &[1]), &[0], None, 1)?;
        let out = acc.evaluate(EmitTo::All)?;
        assert_eq!(int64_values(&out), vec![Some(500)]);
        Ok(())
    }

    #[test]
    fn test_first_value_merge_compacts_list_state() -> Result<()> {
        let values: ArrayRef =
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
                repeat_with(|| Some(vec![Some(1)])).take(10_000),
            ));

        let mut updated =
            TrivialFirstValueAccumulator::try_new(values.data_type(), false)?;
        let mut merged =
            TrivialFirstValueAccumulator::try_new(values.data_type(), false)?;

        updated.update_batch(&[Arc::clone(&values)])?;

        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true; values.len()]));
        merged.merge_batch(&[values, flags])?;

        assert_eq!(merged.evaluate()?, updated.evaluate()?);
        assert_eq!(merged.size(), updated.size());
        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc() -> Result<()> {
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            false,
        );

        let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(1), Some(2)]));
        group_acc.update_batch(&[values], &[0, 0, 1], None, 3)?;

        let values: ArrayRef = Arc::new(Int64Array::from(vec![5, 6, 7]));
        group_acc.update_batch(&[values], &[0, 1, 2], None, 4)?;

        // RESPECT NULLS keeps the leading null as group 0's first value.
        // Groups 0 and 1 already have a first value, so only group 2 changes.
        let state = group_acc.state(EmitTo::All)?;
        let expected_state: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![None, Some(2), Some(7), None])),
            Arc::new(BooleanArray::from(vec![true, true, true, false])),
        ];
        assert_eq!(state, expected_state);

        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc_ignore_nulls() -> Result<()> {
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            true,
        );

        let values: ArrayRef =
            Arc::new(Int64Array::from(vec![None, Some(1), None, Some(3)]));
        group_acc.update_batch(&[values], &[0, 0, 1, 0], None, 2)?;

        // Group 1 only saw a null, so it stays unset.
        let state = group_acc.state(EmitTo::All)?;
        let expected_state: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![Some(1), None])),
            Arc::new(BooleanArray::from(vec![true, false])),
        ];
        assert_eq!(state, expected_state);

        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc_filter_null_predicate() -> Result<()> {
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            false,
        );

        let values: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));

        // Row 0: predicate is null with its value bit set
        // Row 1: predicate is false
        // Row 2: predicate is true
        let filter = BooleanArray::new(
            BooleanBuffer::from(vec![false, true, false, true]),
            Some(NullBuffer::from(BooleanBuffer::from(vec![
                true, false, true, true,
            ]))),
        )
        .slice(1, 3);
        assert_eq!(filter.offset(), 1);

        group_acc.update_batch(&[values], &[0, 0, 1], Some(&filter), 2)?;

        let binding = group_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_primitive::<Int64Type>();

        // Group 0 has no row with a `true` predicate, so it must stay unset.
        let expect = Int64Array::from(vec![None, Some(30)]);
        assert_eq!(eval_result, &expect);

        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc_merge() -> Result<()> {
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            false,
        );

        let values: ArrayRef = Arc::new(Int64Array::from(vec![5]));
        group_acc.update_batch(&[values], &[0], None, 1)?;

        let state: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![100, 200, 300, 400])),
            Arc::new(BooleanArray::from(vec![true, true, false, true])),
        ];
        group_acc.merge_batch(&state, &[2, 0, 1, 1], 3)?;

        let binding = group_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_primitive::<Int64Type>();

        // group 0 keeps its value from update_batch.
        // group 1 skips 300 (is_set=false) and takes 400.
        // group 2 takes 100.
        let expect = Int64Array::from(vec![5, 400, 100]);
        assert_eq!(eval_result, &expect);

        Ok(())
    }

    /// `convert_to_state` folds the FILTER clause and IGNORE NULLS into
    /// `is_set`, so `merge_batch` keeps only rows `update_batch` would keep.
    #[test]
    fn test_unordered_first_group_acc_convert_to_state() -> Result<()> {
        let group_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            true,
        );

        let values: ArrayRef =
            Arc::new(Int64Array::from(vec![None, Some(10), Some(20), Some(30)]));

        // Row 0: null value, skipped by IGNORE NULLS
        // Row 1: predicate is null with its value bit set
        // Row 2: predicate is false
        // Row 3: predicate is true
        let filter = BooleanArray::new(
            BooleanBuffer::from(vec![true, true, false, true]),
            Some(NullBuffer::from(BooleanBuffer::from(vec![
                true, false, true, true,
            ]))),
        );

        let state = group_acc.convert_to_state(&[values], Some(&filter))?;
        assert_eq!(state.len(), 2);
        assert_eq!(
            state[1].as_boolean(),
            &BooleanArray::from(vec![false, false, false, true])
        );

        let mut merging_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            true,
        );
        merging_acc.merge_batch(&state, &[0, 0, 0, 0], 1)?;

        let binding = merging_acc.evaluate(EmitTo::All)?;
        let eval_result = binding.as_primitive::<Int64Type>();
        let expect = Int64Array::from(vec![Some(30)]);
        assert_eq!(eval_result, &expect);

        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc_emit_first() -> Result<()> {
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            false,
        );

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        group_acc.update_batch(&[values], &[0, 1, 2], None, 3)?;

        let binding = group_acc.evaluate(EmitTo::First(2))?;
        assert_eq!(
            binding.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![1, 2])
        );

        // Old group 2 is now group 0 and keeps its value; group 1 is new.
        let values: ArrayRef = Arc::new(Int64Array::from(vec![9, 8]));
        group_acc.update_batch(&[values], &[0, 1], None, 2)?;

        let binding = group_acc.evaluate(EmitTo::All)?;
        assert_eq!(
            binding.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![3, 8])
        );

        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc_utf8() -> Result<()> {
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            BytesValueState::try_new(DataType::Utf8)?,
            false,
        );

        let values: ArrayRef = Arc::new(StringArray::from(vec![
            "first",
            "late",
            "group-one",
            "group-two",
        ]));
        group_acc.update_batch(&[values], &[0, 0, 1, 2], None, 4)?;

        let state = group_acc.state(EmitTo::All)?;
        assert_eq!(state.len(), 2);
        assert_eq!(
            state[0].as_string::<i32>(),
            &StringArray::from(vec![
                Some("first"),
                Some("group-one"),
                Some("group-two"),
                None,
            ])
        );
        assert_eq!(
            state[1].as_boolean(),
            &BooleanArray::from(vec![true, true, true, false])
        );

        Ok(())
    }

    #[test]
    fn test_unordered_first_group_acc_list() -> Result<()> {
        let value_type =
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let mut group_acc = UnorderedFirstValueGroupsAccumulator::new(
            GenericValueState::new(value_type),
            false,
        );

        let values = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(9)]),
            Some(vec![Some(3)]),
            Some(vec![Some(4), Some(5)]),
        ]);
        group_acc.update_batch(&[Arc::new(values)], &[0, 0, 1, 2], None, 4)?;

        let state = group_acc.state(EmitTo::All)?;
        assert_eq!(state.len(), 2);
        assert_eq!(
            state[0].as_list::<i32>(),
            &ListArray::from_iter_primitive::<Int32Type, _, _>([
                Some(vec![Some(1), Some(2)]),
                Some(vec![Some(3)]),
                Some(vec![Some(4), Some(5)]),
                None,
            ])
        );
        assert_eq!(
            state[1].as_boolean(),
            &BooleanArray::from(vec![true, true, true, false])
        );

        Ok(())
    }

    #[test]
    fn test_first_value_unordered_groups_accumulator() -> Result<()> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        let exprs = [col("a", &schema)?];
        let expr_fields = [Arc::new(Field::new("a", DataType::Int64, true))];
        let args = || AccumulatorArgs {
            return_field: Arc::new(Field::new("f", DataType::Int64, true)),
            schema: &schema,
            expr_fields: &expr_fields,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "first_value(a)",
            is_distinct: false,
            exprs: &exprs,
        };

        // Without ORDER BY, FIRST_VALUE uses its own grouped accumulator
        // rather than falling back to `GroupsAccumulatorAdapter`.
        let first_value = FirstValue::new();
        assert!(first_value.groups_accumulator_supported(args()));
        let group_acc = first_value.create_groups_accumulator(args())?;
        let group_acc: &dyn std::any::Any = group_acc.as_ref();
        assert!(
            group_acc
                .is::<UnorderedFirstValueGroupsAccumulator<PrimitiveValueState<Int64Type>>>()
        );

        // LAST_VALUE still requires an ordering.
        assert!(!LastValue::new().groups_accumulator_supported(args()));

        Ok(())
    }

    /// A single primitive ORDER BY expression reaches the typed accumulator,
    /// other orderings the generic one.
    #[test]
    fn primitive_key_routing() -> Result<()> {
        let ts = DataType::Timestamp(TimeUnit::Nanosecond, Some("+05:00".into()));
        let schema = Schema::new(vec![
            Field::new("v", DataType::Utf8, true),
            Field::new("k", ts, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let exprs = [col("v", &schema)?];
        let expr_fields = [Arc::new(schema.field(0).clone())];
        let is_typed = |udaf: &dyn AggregateUDFImpl, order_by: &[&str]| -> Result<bool> {
            let order_bys = order_by
                .iter()
                .map(|name| Ok(PhysicalSortExpr::new_default(col(name, &schema)?)))
                .collect::<Result<Vec<_>>>()?;
            let args = || AccumulatorArgs {
                return_field: Arc::clone(&expr_fields[0]),
                schema: &schema,
                expr_fields: &expr_fields,
                ignore_nulls: false,
                order_bys: &order_bys,
                is_reversed: false,
                name: "acc",
                is_distinct: false,
                exprs: &exprs,
            };
            assert!(udaf.groups_accumulator_supported(args()));
            let acc = udaf.create_groups_accumulator(args())?;
            let acc: &dyn std::any::Any = acc.as_ref();
            let typed = acc
                .is::<FirstLastPrimitiveKeyGroupsAccumulator<TimestampNanosecondType>>();
            assert_ne!(
                typed,
                acc.is::<FirstLastGroupsAccumulator<BytesValueState>>()
            );
            Ok(typed)
        };

        assert!(is_typed(&FirstValue::new(), &["k"])?);
        assert!(is_typed(&LastValue::new(), &["k"])?);
        assert!(!is_typed(&FirstValue::new(), &["k", "s"])?);
        assert!(!is_typed(&LastValue::new(), &["s"])?);
        Ok(())
    }

    /// On tied keys the typed accumulator picks the same rows as the generic one,
    /// within a batch, across batches and when merging.
    #[test]
    fn primitive_key_ties_match_generic() -> Result<()> {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let sort = PhysicalSortExpr::new_default(col("k", &schema)?);
        let ordering = LexOrdering::new(vec![sort]).unwrap();
        let accs = |pick_first, pre_ordered| -> Result<[Box<dyn GroupsAccumulator>; 2]> {
            let state = || PrimitiveValueState::<Int64Type>::new(DataType::Int64);
            Ok([
                Box::new(FirstLastGroupsAccumulator::try_new(
                    state(),
                    ordering.clone(),
                    false,
                    &[DataType::Int64],
                    pick_first,
                    pre_ordered,
                )?),
                Box::new(FirstLastPrimitiveKeyGroupsAccumulator::<Int64Type>::new(
                    Box::new(state()),
                    SortOptions::default(),
                    DataType::Int64,
                    false,
                    pick_first,
                    pre_ordered,
                )),
            ])
        };
        // Two groups whose rows all have key 7, over two batches.
        let batch = |vals: Vec<i64>| -> Vec<ArrayRef> {
            let keys = Int64Array::from(vec![7; vals.len()]);
            vec![Arc::new(Int64Array::from(vals)), Arc::new(keys)]
        };
        let batches: [(Vec<ArrayRef>, &[usize]); 2] = [
            (batch(vec![1, 2, 3, 4]), &[0, 1, 0, 1]),
            (batch(vec![5, 6]), &[0, 1]),
        ];

        for pick_first in [true, false] {
            for pre_ordered in [false, true] {
                // Comparisons are strict, so the first row seen wins; pre-ordered
                // LAST_VALUE takes the last row.
                let expected = if pre_ordered && !pick_first {
                    vec![Some(5), Some(6)]
                } else {
                    vec![Some(1), Some(2)]
                };
                for mut acc in accs(pick_first, pre_ordered)? {
                    for (cols, groups) in &batches {
                        acc.update_batch(cols, groups, None, 2)?;
                    }
                    assert_eq!(int64_values(&acc.evaluate(EmitTo::All)?), expected);
                }

                // Merging one state per batch keeps the first state's rows.
                for mut acc in accs(pick_first, pre_ordered)? {
                    for (cols, groups) in &batches {
                        let [mut partial, _] = accs(pick_first, pre_ordered)?;
                        partial.update_batch(cols, groups, None, 2)?;
                        acc.merge_batch(&partial.state(EmitTo::All)?, &[0, 1], 2)?;
                    }
                    let first_batch_rows = match (pre_ordered, pick_first) {
                        (true, false) => vec![Some(3), Some(4)],
                        _ => vec![Some(1), Some(2)],
                    };
                    assert_eq!(
                        int64_values(&acc.evaluate(EmitTo::All)?),
                        first_batch_rows
                    );
                }
            }
        }
        Ok(())
    }

    fn sort_exprs(schema: &Schema, names: &[(&str, SortOptions)]) -> LexOrdering {
        LexOrdering::new(names.iter().map(|(n, options)| PhysicalSortExpr {
            expr: col(n, schema).unwrap(),
            options: *options,
        }))
        .unwrap()
    }

    #[test]
    fn test_group_orderings_storage_by_type() -> Result<()> {
        use arrow::datatypes::{Fields, UnionFields, UnionMode};
        let rows = |dtypes: &[DataType]| -> Result<bool> {
            let opts = vec![SortOptions::default(); dtypes.len()];
            Ok(matches!(
                GroupOrderings::try_new(dtypes, &opts)?,
                GroupOrderings::Rows(_)
            ))
        };
        let dict =
            |v: DataType| DataType::Dictionary(Box::new(DataType::Int32), Box::new(v));
        let tz = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        // Flat types and dictionaries of them use the row format.
        assert!(rows(&[tz, DataType::Int64])?);
        assert!(rows(&[DataType::Utf8, DataType::Float64])?);
        assert!(rows(&[DataType::Utf8View, DataType::Boolean])?);
        assert!(rows(&[dict(DataType::Utf8)])?);
        assert!(rows(&[DataType::Decimal128(20, 2)])?);
        // Types whose encoding orders unlike `compare_rows` keep ScalarValues.
        let struct_t =
            DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)]));
        assert!(!rows(&[struct_t, DataType::Int64])?);
        assert!(!rows(&[DataType::new_list(DataType::Int64, true)])?);
        let union_t = DataType::Union(
            UnionFields::try_new(vec![0], vec![Field::new("a", DataType::Int32, true)])?,
            UnionMode::Dense,
        );
        assert!(!rows(&[union_t])?);
        // Encodes, but `cast` cannot pack Boolean values into a dictionary again.
        assert!(!rows(&[dict(DataType::Boolean)])?);
        Ok(())
    }

    /// Two ORDER BY keys with a time zone: the row-format path, ties keep the
    /// stored winner, partial emission, and the state keeps the time zone.
    #[test]
    fn test_group_acc_row_orderings_time_zone() -> Result<()> {
        let tz = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("ts", tz.clone(), true),
            Field::new("o", DataType::Int64, true),
        ]);
        let ordering = sort_exprs(
            &schema,
            &[
                ("ts", SortOptions::default()),
                ("o", SortOptions::default()),
            ],
        );
        let mut acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            ordering,
            false,
            &[tz.clone(), DataType::Int64],
            true,
            false,
        )?;
        assert!(matches!(acc.orderings()?, GroupOrderings::Rows(_)));
        let ts = |v: Vec<i64>| -> ArrayRef {
            Arc::new(
                PrimitiveArray::<TimestampMicrosecondType>::from(v).with_timezone("UTC"),
            )
        };
        let i64s = |v: Vec<i64>| -> ArrayRef { Arc::new(Int64Array::from(v)) };

        acc.update_batch(
            &[
                i64s(vec![1, 2, 3]),
                ts(vec![30, 10, 20]),
                i64s(vec![0, 0, 0]),
            ],
            &[0, 1, 0],
            None,
            3,
        )?;
        // Group 0: ts 5 beats 20; group 1: (10, 0) ties and keeps value 2.
        acc.update_batch(
            &[i64s(vec![4, 5]), ts(vec![5, 10]), i64s(vec![0, 0])],
            &[0, 1],
            None,
            3,
        )?;
        assert_eq!(
            acc.built_orderings().size(),
            acc.built_orderings().compute_size()
        );

        let state = acc.state(EmitTo::First(2))?;
        assert_eq!(
            state[0].as_ref(),
            &Int64Array::from(vec![4, 2]) as &dyn Array
        );
        assert_eq!(state[1].data_type(), &tz);
        assert_eq!(&state[1], &ts(vec![5, 10]));
        assert_eq!(&state[2], &i64s(vec![0, 0]));
        assert_eq!(
            state[3].as_ref(),
            &BooleanArray::from(vec![true, true]) as &dyn Array
        );
        assert_eq!(
            acc.built_orderings().size(),
            acc.built_orderings().compute_size()
        );

        // The group that had no winner is now group 0.
        acc.update_batch(&[i64s(vec![7]), ts(vec![1]), i64s(vec![0])], &[0], None, 2)?;
        let result = acc.evaluate(EmitTo::All)?;
        assert_eq!(
            result.as_ref(),
            &Int64Array::from(vec![Some(7), None]) as &dyn Array
        );
        assert_eq!(
            acc.built_orderings().size(),
            acc.built_orderings().compute_size()
        );
        Ok(())
    }

    /// Variable-width orderings (strings, DESC NULLS LAST) in LAST_VALUE, and a
    /// dictionary type that falls back to ScalarValues and still round-trips.
    #[test]
    fn test_group_acc_string_and_dictionary_orderings() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let desc = SortOptions {
            descending: true,
            nulls_first: false,
        };
        let mut acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_exprs(&schema, &[("s", desc)]),
            false,
            &[DataType::Utf8],
            false,
            false,
        )?;
        assert!(matches!(acc.orderings()?, GroupOrderings::Rows(_)));
        let strs = |v: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(v)) };
        let i64s = |v: Vec<i64>| -> ArrayRef { Arc::new(Int64Array::from(v)) };
        // LAST_VALUE under DESC NULLS LAST: the smallest string, NULL last of all.
        acc.update_batch(
            &[
                i64s(vec![1, 2, 3]),
                strs(vec![Some("b"), None, Some("a long string")]),
            ],
            &[0, 1, 1],
            None,
            2,
        )?;
        acc.update_batch(
            &[i64s(vec![4, 5]), strs(vec![Some("a"), Some("c")])],
            &[0, 1],
            None,
            2,
        )?;
        assert_eq!(
            acc.built_orderings().size(),
            acc.built_orderings().compute_size()
        );
        let state = acc.state(EmitTo::All)?;
        assert_eq!(
            state[0].as_ref(),
            &Int64Array::from(vec![4, 2]) as &dyn Array
        );
        assert_eq!(&state[1], &strs(vec![Some("a"), None]));
        assert_eq!(
            acc.built_orderings().size(),
            acc.built_orderings().compute_size()
        );

        let dict_t =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Boolean));
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("d", dict_t.clone(), true),
        ]);
        let mut acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_exprs(&schema, &[("d", SortOptions::default())]),
            false,
            std::slice::from_ref(&dict_t),
            true,
            false,
        )?;
        assert!(matches!(acc.orderings()?, GroupOrderings::Scalars(_)));
        let dict: ArrayRef =
            Arc::new(arrow::array::DictionaryArray::<Int32Type>::try_new(
                arrow::array::Int32Array::from(vec![1, 0]),
                Arc::new(BooleanArray::from(vec![false, true])),
            )?);
        acc.update_batch(&[i64s(vec![1, 2]), dict], &[0, 0], None, 1)?;
        let state = acc.state(EmitTo::All)?;
        assert_eq!(state[0].as_ref(), &Int64Array::from(vec![2]) as &dyn Array);
        assert_eq!(state[1].data_type(), &dict_t);
        Ok(())
    }

    /// After a partial emit (of nearly all groups, or of a quarter, which
    /// shifts the kept rows in place), `shrink_to_fit` leaves about the memory
    /// a fresh accumulator needs for the kept groups, for fixed-width rows,
    /// variable-width rows and ScalarValues alike.
    #[test]
    fn test_group_acc_shrink_after_partial_emit() -> Result<()> {
        let n = 10_000;
        let i64s: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n as i64));
        let strs: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..n).map(|i| format!("a string of some length {i}")),
        ));
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..n as i64).map(|i| Some(vec![Some(i)])),
        ));
        for (ordering_cols, emit) in [
            vec![Arc::clone(&i64s), Arc::clone(&i64s)],
            vec![Arc::clone(&strs), Arc::clone(&i64s)],
            vec![Arc::clone(&list)],
        ]
        .into_iter()
        .flat_map(|cols| [(cols.clone(), n - 1), (cols, n / 4)])
        {
            let mut fields = vec![Field::new("v", DataType::Int64, true)];
            for (i, c) in ordering_cols.iter().enumerate() {
                fields.push(Field::new(format!("o{i}"), c.data_type().clone(), true));
            }
            let schema = Schema::new(fields);
            let names: Vec<String> =
                (0..ordering_cols.len()).map(|i| format!("o{i}")).collect();
            let keys: Vec<_> = names
                .iter()
                .map(|n| (n.as_str(), SortOptions::default()))
                .collect();
            let dtypes: Vec<_> = ordering_cols
                .iter()
                .map(|c| c.data_type().clone())
                .collect();
            let new_acc = || {
                FirstLastGroupsAccumulator::try_new(
                    PrimitiveValueState::<Int64Type>::new(DataType::Int64),
                    sort_exprs(&schema, &keys),
                    false,
                    &dtypes,
                    true,
                    false,
                )
            };
            let mut values = vec![Arc::clone(&i64s)];
            values.extend(ordering_cols);
            let mut acc = new_acc()?;
            acc.update_batch(&values, &Vec::from_iter(0..n), None, n)?;
            let full = acc.built_orderings().size();
            acc.state(EmitTo::First(emit))?;
            acc.shrink_to_fit();
            let kept = acc.built_orderings().size();
            assert_eq!(kept, acc.built_orderings().compute_size());

            // A fresh accumulator holding only the kept groups.
            let mut fresh = new_acc()?;
            let rest: Vec<ArrayRef> =
                values.iter().map(|c| c.slice(emit, n - emit)).collect();
            fresh.update_batch(&rest, &Vec::from_iter(0..n - emit), None, n - emit)?;
            fresh.shrink_to_fit();
            let ctx = format!("{dtypes:?} emit {emit}: full {full}, kept {kept}");
            assert!(kept <= fresh.built_orderings().size() + 64, "{ctx}");
            assert!(kept < full, "{ctx}");
            if emit == n - 1 {
                // The value state keeps its capacity when it shifts its kept
                // values in place, so the total is compared only here.
                assert!(acc.size() <= fresh.size() + 1024, "{ctx}");
            }
            assert_eq!(
                acc.evaluate(EmitTo::All)?.as_ref(),
                &Int64Array::from_iter_values(emit as i64..n as i64) as &dyn Array
            );
        }
        Ok(())
    }

    /// `ScalarOrderings::size` counts each row's `Vec` header once.
    #[test]
    fn test_scalar_orderings_size_counts_headers_once() -> Result<()> {
        let mut o = ScalarOrderings::try_new(
            &[DataType::Int64, DataType::Int64],
            &[SortOptions::default(); 2],
        )?;
        o.resize(100);
        o.set(
            7,
            &[ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(2))],
        );
        // Int64 scalars own no heap memory, so the allocations are the outer
        // headers plus each row's scalar slots.
        let expected = o.rows.capacity() * size_of::<Vec<ScalarValue>>()
            + o.rows
                .iter()
                .map(|r| r.capacity() * size_of::<ScalarValue>())
                .sum::<usize>();
        assert_eq!(o.size(), expected);
        assert_eq!(o.compute_size(), expected);
        Ok(())
    }

    /// The bytes of a variable-width row that held a longer winner are
    /// released once they are most of the buffer.
    #[test]
    fn test_group_acc_shrink_var_rows() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let mut acc = FirstLastGroupsAccumulator::try_new(
            PrimitiveValueState::<Int64Type>::new(DataType::Int64),
            sort_exprs(&schema, &[("s", SortOptions::default())]),
            false,
            &[DataType::Utf8],
            true,
            false,
        )?;
        let long = "z".repeat(4096);
        for (v, s) in [(1, long.as_str()), (2, "a")] {
            acc.update_batch(
                &[
                    Arc::new(Int64Array::from(vec![v])),
                    Arc::new(StringArray::from(vec![s])),
                ],
                &[0],
                None,
                1,
            )?;
        }
        assert!(acc.built_orderings().size() < 4096);
        acc.shrink_to_fit();
        assert_eq!(
            acc.built_orderings().size(),
            acc.built_orderings().compute_size()
        );
        let state = acc.state(EmitTo::All)?;
        assert_eq!(state[0].as_ref(), &Int64Array::from(vec![2]) as &dyn Array);
        assert_eq!(
            &state[1],
            &(Arc::new(StringArray::from(vec!["a"])) as ArrayRef)
        );
        Ok(())
    }

    /// FIRST_VALUE / LAST_VALUE over `col` for all four sort options, with each
    /// row in its own batch so every row is compared with the stored winner,
    /// checked against `compare_rows` over ScalarValues (strict, so ties keep
    /// the stored winner). Also checks the state's type and value, and merging
    /// the state. Returns whether the orderings use the row format.
    fn check_orderings_like_scalars(col: &ArrayRef) -> Result<bool> {
        let dtype = col.data_type().clone();
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("o", dtype.clone(), true),
        ]);
        let scalars: Vec<ScalarValue> = (0..col.len())
            .map(|i| ScalarValue::try_from_array(col, i))
            .collect::<Result<_>>()?;
        let new_acc = |options, pick_first| {
            FirstLastGroupsAccumulator::try_new(
                PrimitiveValueState::<Int64Type>::new(DataType::Int64),
                sort_exprs(&schema, &[("o", options)]),
                false,
                std::slice::from_ref(&dtype),
                pick_first,
                false,
            )
        };
        let row = |i: usize| -> Vec<ArrayRef> {
            vec![Arc::new(Int64Array::from(vec![i as i64])), col.slice(i, 1)]
        };
        let mut uses_rows = false;
        for (descending, nulls_first, pick_first) in
            (0..8).map(|b| (b & 1 == 1, b & 2 == 2, b & 4 == 4))
        {
            let options = SortOptions {
                descending,
                nulls_first,
            };
            let ctx = format!("{dtype} {options:?} pick_first={pick_first}");
            let beats = |cur: usize, new: usize| -> Result<bool> {
                let ord =
                    compare_rows(&scalars[cur..=cur], &scalars[new..=new], &[options])?;
                Ok(if pick_first { ord.is_gt() } else { ord.is_lt() })
            };
            let mut acc = new_acc(options, pick_first)?;
            uses_rows = matches!(acc.orderings()?, GroupOrderings::Rows(_));
            let mut expected = 0;
            for i in 0..col.len() {
                acc.update_batch(&row(i), &[0], None, 1)?;
                if i > 0 && beats(expected, i)? {
                    expected = i;
                }
            }
            let state = acc.state(EmitTo::All)?;
            assert_eq!(
                state[0].as_ref(),
                &Int64Array::from(vec![expected as i64]) as &dyn Array,
                "{ctx}"
            );
            assert_eq!(state[1].data_type(), &dtype, "{ctx}");
            let stored = ScalarValue::try_from_array(&state[1], 0)?;
            assert_eq!(
                compare_rows(&[stored], &scalars[expected..=expected], &[options])?,
                std::cmp::Ordering::Equal,
                "{ctx}"
            );
            // Merge the state into an accumulator that holds row 0.
            let mut merged = new_acc(options, pick_first)?;
            merged.update_batch(&row(0), &[0], None, 1)?;
            merged.merge_batch(&state, &[0], 1)?;
            let expected = if beats(0, expected)? { expected } else { 0 };
            assert_eq!(
                merged.evaluate(EmitTo::All)?.as_ref(),
                &Int64Array::from(vec![expected as i64]) as &dyn Array,
                "{ctx} merged"
            );
        }
        Ok(uses_rows)
    }

    #[test]
    fn test_row_orderings_compare_like_scalars() -> Result<()> {
        use arrow::array::*;
        use arrow::datatypes::{IntervalDayTime, IntervalMonthDayNano, i256};
        macro_rules! ints {
            ($($a:ty: $t:ty),* $(,)?) => {
                vec![$(Arc::new(<$a>::from(vec![
                    Some(<$t>::MAX), None, Some(0), Some(<$t>::MIN), Some(1),
                    Some(0), None, Some(<$t>::MAX), Some(<$t>::MIN),
                ])) as ArrayRef),*]
            };
        }
        let mut cases = ints!(
            Int8Array: i8, Int16Array: i16, Int32Array: i32, Int64Array: i64,
            UInt8Array: u8, UInt16Array: u16, UInt32Array: u32, UInt64Array: u64,
            Date32Array: i32, Date64Array: i64, Time32SecondArray: i32,
            Time64NanosecondArray: i64, TimestampNanosecondArray: i64,
            DurationMillisecondArray: i64, IntervalYearMonthArray: i32,
        );
        cases.push(Arc::new(
            TimestampMicrosecondArray::from(vec![
                Some(5),
                None,
                Some(-3),
                Some(5),
                Some(0),
            ])
            .with_timezone("+05:00"),
        ));
        macro_rules! floats {
            ($($a:ty: $t:ident),*) => {
                $(cases.push(Arc::new(<$a>::from(vec![
                    Some(0.0), Some(-0.0), Some($t::NAN), None, Some(-$t::NAN),
                    Some($t::INFINITY), Some(-1.5), Some($t::NEG_INFINITY),
                    Some(-0.0), Some($t::NAN), Some(0.0),
                ]))));*
            };
        }
        floats!(Float32Array: f32, Float64Array: f64);
        let decimals = [
            Some(-5),
            None,
            Some(12345),
            Some(-5),
            Some(0),
            Some(i64::MAX),
        ];
        cases.push(Arc::new(
            Decimal128Array::from(
                decimals
                    .iter()
                    .map(|d| d.map(i128::from))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(20, 2)?,
        ));
        cases.push(Arc::new(
            Decimal256Array::from(
                decimals
                    .iter()
                    .map(|d| d.map(|d| i256::from_i128(d.into())))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(40, 2)?,
        ));
        let dt = IntervalDayTime::new;
        cases.push(Arc::new(IntervalDayTimeArray::from(vec![
            Some(dt(1, -5)),
            Some(dt(0, 100)),
            None,
            Some(dt(1, -5)),
            Some(dt(-1, 0)),
        ])));
        let mdn = IntervalMonthDayNano::new;
        cases.push(Arc::new(IntervalMonthDayNanoArray::from(vec![
            Some(mdn(1, -5, 0)),
            Some(mdn(0, 40, 7)),
            None,
            Some(mdn(1, -5, 0)),
            Some(mdn(0, 40, -7)),
            Some(mdn(-1, 0, 0)),
        ])));
        let strs = vec![
            Some("b"),
            None,
            Some("a long string beyond twelve bytes"),
            Some(""),
            Some("a"),
            Some("b"),
            Some("a long string beyond twelve bytez"),
            None,
            Some("\u{ff}"),
        ];
        cases.push(Arc::new(StringArray::from(strs.clone())));
        cases.push(Arc::new(LargeStringArray::from(strs.clone())));
        cases.push(Arc::new(StringViewArray::from(strs.clone())));
        let bins: Vec<Option<&[u8]>> = strs
            .iter()
            .map(|s| s.map(str::as_bytes))
            .chain([Some(&[0u8][..]), Some(&[0xff, 0][..])])
            .collect();
        cases.push(Arc::new(BinaryArray::from(bins.clone())));
        cases.push(Arc::new(LargeBinaryArray::from(bins.clone())));
        cases.push(Arc::new(BinaryViewArray::from(bins)));
        cases.push(Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [
                    Some([1u8, 2, 3]),
                    None,
                    Some([0, 0, 0]),
                    Some([1, 2, 3]),
                    Some([255, 0, 0]),
                ]
                .into_iter(),
                3,
            )?,
        ));
        cases.push(Arc::new(BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(false),
            None,
        ])));
        // Dictionaries, including a null value and keys pointing to it.
        cases.push(Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![
                Some(2),
                None,
                Some(0),
                Some(1),
                Some(2),
                Some(0),
                Some(3),
            ]),
            Arc::new(StringArray::from(vec![
                Some("b"),
                None,
                Some("a"),
                Some("c"),
            ])),
        )?));
        cases.push(Arc::new(DictionaryArray::<UInt16Type>::try_new(
            UInt16Array::from(vec![Some(1), Some(0), None, Some(1), Some(2)]),
            Arc::new(Int64Array::from(vec![7, -7, 0])),
        )?));
        cases.push(Arc::new(DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), None, Some(0)]),
            Arc::new(StringViewArray::from(vec![
                "a long string beyond twelve bytes",
                "a",
            ])),
        )?));
        for col in &cases {
            assert!(check_orderings_like_scalars(col)?, "{}", col.data_type());
        }
        Ok(())
    }

    /// Ordering types that keep ScalarValues (the earlier blockers of the row
    /// format) give the ScalarValue semantics: unions under DESC, dictionaries
    /// whose values `cast` cannot pack again, and lists with NULL elements.
    #[test]
    fn test_scalar_orderings_fallbacks() -> Result<()> {
        use arrow::array::DurationSecondArray;
        use arrow::array::{
            DictionaryArray, Int32Array, IntervalMonthDayNanoArray, UnionArray,
        };
        use arrow::datatypes::{IntervalMonthDayNano, UnionFields};
        let mut cases: Vec<ArrayRef> = vec![];
        // A dense union, mostly the same variant.
        cases.push(Arc::new(UnionArray::try_new(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("i", DataType::Int32, true),
                    Field::new("s", DataType::Utf8, true),
                ],
            )?,
            vec![0, 0, 0, 1, 0, 0].into(),
            Some(vec![0, 1, 2, 0, 3, 4].into()),
            vec![
                Arc::new(Int32Array::from(vec![5, 1, 9, 7, 9])),
                Arc::new(StringArray::from(vec!["x"])),
            ],
        )?));
        let keys = || Int32Array::from(vec![Some(1), Some(0), None, Some(2), Some(1)]);
        cases.push(Arc::new(DictionaryArray::<Int32Type>::try_new(
            keys(),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        )?));
        cases.push(Arc::new(DictionaryArray::<Int32Type>::try_new(
            keys(),
            Arc::new(DurationSecondArray::from(vec![3, -3, 0])),
        )?));
        let mdn = IntervalMonthDayNano::new;
        cases.push(Arc::new(DictionaryArray::<Int32Type>::try_new(
            keys(),
            Arc::new(IntervalMonthDayNanoArray::from(vec![
                mdn(1, 0, 0),
                mdn(0, 31, 0),
                mdn(0, 0, -1),
            ])),
        )?));
        cases.push(Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            vec![
                Some(vec![Some(1), None]),
                Some(vec![None]),
                Some(vec![Some(1)]),
                None,
                Some(vec![None, Some(2)]),
                Some(vec![]),
                Some(vec![Some(1), None]),
            ],
        )));
        for col in &cases {
            assert!(!check_orderings_like_scalars(col)?, "{}", col.data_type());
        }
        Ok(())
    }

    /// Every type `row_comparable` accepts decodes back to itself, also as
    /// dictionary values with any key type; the dictionaries it rejects
    /// because `cast` cannot pack their values do fail to decode.
    #[test]
    fn test_row_comparable_types_round_trip() -> Result<()> {
        use DataType::*;
        use arrow::datatypes::{IntervalUnit, TimeUnit};
        let units = [
            TimeUnit::Second,
            TimeUnit::Millisecond,
            TimeUnit::Microsecond,
            TimeUnit::Nanosecond,
        ];
        let mut values = vec![
            Boolean,
            Int8,
            Int16,
            Int32,
            Int64,
            UInt8,
            UInt16,
            UInt32,
            UInt64,
            Float16,
            Float32,
            Float64,
            Date32,
            Date64,
            Time32(TimeUnit::Second),
            Time32(TimeUnit::Millisecond),
            Time64(TimeUnit::Microsecond),
            Time64(TimeUnit::Nanosecond),
            Decimal32(9, 2),
            Decimal64(18, 2),
            Decimal128(38, 2),
            Decimal256(76, 2),
            Utf8,
            LargeUtf8,
            Utf8View,
            Binary,
            LargeBinary,
            BinaryView,
            FixedSizeBinary(3),
            Interval(IntervalUnit::YearMonth),
            Interval(IntervalUnit::DayTime),
            Interval(IntervalUnit::MonthDayNano),
        ];
        for unit in units {
            values.push(Timestamp(unit, None));
            values.push(Timestamp(unit, Some("+01:00".into())));
            values.push(Duration(unit));
        }
        let keys = [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64];
        let mut types = values.clone();
        for k in &keys {
            for v in &values {
                types.push(Dictionary(Box::new(k.clone()), Box::new(v.clone())));
            }
        }
        for t in &types {
            let decoded = OrderingRows::try_new(
                std::slice::from_ref(t),
                &[SortOptions::default()],
            )?
            .ok_or_else(|| internal_datafusion_err!("{t} not supported"))
            .and_then(|r| {
                decode_rows(&r.converter, &r.dtypes, [r.null_row.as_slice()].into_iter())
            });
            if row_comparable(t) {
                assert_eq!(decoded?[0].data_type(), t);
            } else {
                assert!(decoded.is_err(), "{t}");
            }
        }
        Ok(())
    }

    /// Rows that shrink, grow within their slot and outgrow it, emits of the
    /// first groups and compaction keep every group's row.
    #[test]
    fn test_var_rows() -> Result<()> {
        let mut v = VarRows::default();
        let mut model: Vec<Vec<u8>> = vec![];
        let check = |v: &VarRows, model: &[Vec<u8>]| {
            assert_eq!(v.len(), model.len());
            for (i, m) in model.iter().enumerate() {
                assert_eq!(v.get(i), m.as_slice());
            }
            let used: usize = v.slots.iter().map(|s| s.len as usize).sum();
            assert_eq!(v.written - v.unused, used);
            assert!(v.unused * 4 <= v.written);
            assert_eq!(
                v.block_bytes,
                v.blocks.iter().map(Vec::capacity).sum::<usize>()
            );
        };
        v.push_n(b"null", 5)?;
        model.resize(5, b"null".to_vec());
        check(&v, &model);
        // Deterministic mix of lengths, so rows shrink, regrow and move; one
        // row larger than a block gets a block of its own.
        for step in 0..2000usize {
            let i = (step * 7) % model.len();
            let len = if step == 1000 {
                VAR_ROWS_MAX_BLOCK + 3
            } else {
                (step * 13) % 300
            };
            let row: Vec<u8> = (0..len).map(|b| (b + step) as u8).collect();
            v.set(i, &row)?;
            model[i] = row;
            check(&v, &model);
            if step % 100 == 99 {
                v.push_n(b"null", 3)?;
                model.extend([b"null".to_vec(), b"null".to_vec(), b"null".to_vec()]);
                v.compact(2);
                model.drain(..2);
                check(&v, &model);
                assert_eq!(v.unused, 0);
            }
        }
        // Blocks never reallocate, so their capacity stays within one block
        // (and the large row) of the bytes written.
        assert!(v.block_bytes <= v.written + 2 * VAR_ROWS_MAX_BLOCK + 3);
        Ok(())
    }

    /// A batch whose dictionary is much larger than its winners only encodes
    /// the referenced values, with the same results.
    #[test]
    fn test_row_orderings_sparse_dictionary() -> Result<()> {
        use arrow::array::{DictionaryArray, Int32Array};
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..1000).map(|i| format!("value {i:04}")),
        ));
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(900), None, Some(3), Some(900)]),
            values,
        )?);
        let compacted = compact_sparse_dictionary(compute::take(
            dict.as_ref(),
            &UInt64Array::from(vec![0, 2]),
            None,
        )?)?;
        assert_eq!(compacted.as_any_dictionary().values().len(), 2);
        let GroupOrderings::Rows(r) = GroupOrderings::try_new(
            &[dict.data_type().clone()],
            &[SortOptions::default()],
        )?
        else {
            unreachable!("dictionaries of strings use the row format")
        };
        let rows = r.encode(&[Arc::clone(&dict)], &[(0, 0), (1, 2)])?;
        let all = r.converter.convert_columns(&[Arc::clone(&dict)])?;
        assert_eq!(rows.row(0), all.row(0));
        assert_eq!(rows.row(1), all.row(2));
        check_orderings_like_scalars(&dict)?;
        Ok(())
    }

    /// The orderings are built by the first update, not by `try_new`; an
    /// accumulator that never sees a row still emits typed, empty state.
    #[test]
    fn test_group_acc_orderings_built_on_first_use() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("o", DataType::Int64, true),
        ]);
        let keys = [("s", SortOptions::default()), ("o", SortOptions::default())];
        let dtypes = [DataType::Utf8, DataType::Int64];
        let new_acc = || {
            FirstLastGroupsAccumulator::try_new(
                PrimitiveValueState::<Int64Type>::new(DataType::Int64),
                sort_exprs(&schema, &keys),
                false,
                &dtypes,
                true,
                false,
            )
        };

        let mut acc = new_acc()?;
        assert!(acc.orderings.is_none());
        let state = acc.state(EmitTo::All)?;
        let types: Vec<_> = state.iter().map(|a| a.data_type().clone()).collect();
        assert_eq!(
            types,
            vec![
                DataType::Int64,
                DataType::Utf8,
                DataType::Int64,
                DataType::Boolean
            ]
        );
        assert!(state.iter().all(|a| a.is_empty()));

        let mut acc = new_acc()?;
        let values: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["b", "a"])),
            Arc::new(Int64Array::from(vec![1, 2])),
        ];
        acc.update_batch(&values, &[0, 0], None, 1)?;
        assert!(matches!(acc.orderings, Some(GroupOrderings::Rows(_))));
        let value = acc.evaluate(EmitTo::All)?;
        assert_eq!(value.as_ref(), &Int64Array::from(vec![2]) as &dyn Array);
        Ok(())
    }
}
