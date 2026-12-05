// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BinaryViewBuilder, BooleanArray,
    LargeBinaryBuilder, LargeStringBuilder, StringBuilder, StringViewBuilder,
};
use arrow::datatypes::DataType;
use datafusion_common::{Result, internal_err};
use datafusion_expr::{EmitTo, GroupSelection, GroupsAccumulator};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::apply_filter_as_nulls;
use std::mem::size_of;
use std::sync::Arc;

use datafusion_common::utils::split_vec_min_alloc;

/// Implements fast Min/Max [`GroupsAccumulator`] for "bytes" types ([`StringArray`],
/// [`BinaryArray`], [`StringViewArray`], etc)
///
/// This implementation dispatches to the appropriate specialized code in
/// [`MinMaxBytesState`] based on data type and comparison function
///
/// [`StringArray`]: arrow::array::StringArray
/// [`BinaryArray`]: arrow::array::BinaryArray
/// [`StringViewArray`]: arrow::array::StringViewArray
#[derive(Debug)]
pub(crate) struct MinMaxBytesAccumulator {
    /// Inner data storage.
    inner: MinMaxBytesState,
    /// if true, is `MIN` otherwise is `MAX`
    is_min: bool,
}

impl MinMaxBytesAccumulator {
    /// Create a new accumulator for computing `min(val)`
    pub fn new_min(data_type: DataType) -> Self {
        Self {
            inner: MinMaxBytesState::new(data_type),
            is_min: true,
        }
    }

    /// Create a new accumulator fo computing `max(val)`
    pub fn new_max(data_type: DataType) -> Self {
        Self {
            inner: MinMaxBytesState::new(data_type),
            is_min: false,
        }
    }

    fn build_array<'a>(
        &self,
        min_maxes: impl Iterator<Item = Option<&'a [u8]>>,
        num_values: usize,
        data_capacity: usize,
    ) -> Result<ArrayRef> {
        let result: ArrayRef = match self.inner.data_type {
            DataType::Utf8 => {
                let mut builder = StringBuilder::with_capacity(num_values, data_capacity);
                for value in min_maxes {
                    match value {
                        None => builder.append_null(),
                        // SAFETY: update_batch only accepts the configured input type.
                        Some(value) => builder.append_value(unsafe {
                            std::str::from_utf8_unchecked(value)
                        }),
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::LargeUtf8 => {
                let mut builder =
                    LargeStringBuilder::with_capacity(num_values, data_capacity);
                for value in min_maxes {
                    match value {
                        None => builder.append_null(),
                        // SAFETY: update_batch only accepts the configured input type.
                        Some(value) => builder.append_value(unsafe {
                            std::str::from_utf8_unchecked(value)
                        }),
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Utf8View => {
                let block_size = capacity_to_view_block_size(data_capacity);
                let mut builder = StringViewBuilder::with_capacity(num_values)
                    .with_fixed_block_size(block_size);
                for value in min_maxes {
                    match value {
                        None => builder.append_null(),
                        // SAFETY: update_batch only accepts the configured input type.
                        Some(value) => builder.append_value(unsafe {
                            std::str::from_utf8_unchecked(value)
                        }),
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Binary => {
                let mut builder = BinaryBuilder::with_capacity(num_values, data_capacity);
                for value in min_maxes {
                    match value {
                        None => builder.append_null(),
                        Some(value) => builder.append_value(value),
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::LargeBinary => {
                let mut builder =
                    LargeBinaryBuilder::with_capacity(num_values, data_capacity);
                for value in min_maxes {
                    match value {
                        None => builder.append_null(),
                        Some(value) => builder.append_value(value),
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::BinaryView => {
                let block_size = capacity_to_view_block_size(data_capacity);
                let mut builder = BinaryViewBuilder::with_capacity(num_values)
                    .with_fixed_block_size(block_size);
                for value in min_maxes {
                    match value {
                        None => builder.append_null(),
                        Some(value) => builder.append_value(value),
                    }
                }
                Arc::new(builder.finish())
            }
            _ => {
                return internal_err!(
                    "Unexpected data type for MinMaxBytesAccumulator: {:?}",
                    self.inner.data_type
                );
            }
        };

        assert_eq!(&self.inner.data_type, result.data_type());
        Ok(result)
    }
}

impl GroupsAccumulator for MinMaxBytesAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let array = &values[0];
        assert_eq!(array.len(), group_indices.len());
        assert_eq!(array.data_type(), &self.inner.data_type);

        // apply filter if needed
        let array = apply_filter_as_nulls(array, opt_filter)?;

        // dispatch to appropriate kernel / specialized implementation
        fn string_min(a: &[u8], b: &[u8]) -> bool {
            // safety: only called from this function, which ensures a and b come
            // from an array with valid utf8 data
            unsafe {
                let a = std::str::from_utf8_unchecked(a);
                let b = std::str::from_utf8_unchecked(b);
                a < b
            }
        }
        fn string_max(a: &[u8], b: &[u8]) -> bool {
            // safety: only called from this function, which ensures a and b come
            // from an array with valid utf8 data
            unsafe {
                let a = std::str::from_utf8_unchecked(a);
                let b = std::str::from_utf8_unchecked(b);
                a > b
            }
        }
        fn binary_min(a: &[u8], b: &[u8]) -> bool {
            a < b
        }

        fn binary_max(a: &[u8], b: &[u8]) -> bool {
            a > b
        }

        fn str_to_bytes<'a>(
            it: impl Iterator<Item = Option<&'a str>>,
        ) -> impl Iterator<Item = Option<&'a [u8]>> {
            it.map(|s| s.map(|s| s.as_bytes()))
        }

        match (self.is_min, &self.inner.data_type) {
            // Utf8/LargeUtf8/Utf8View Min
            (true, &DataType::Utf8) => self.inner.update_batch(
                str_to_bytes(array.as_string::<i32>().iter()),
                group_indices,
                total_num_groups,
                string_min,
            ),
            (true, &DataType::LargeUtf8) => self.inner.update_batch(
                str_to_bytes(array.as_string::<i64>().iter()),
                group_indices,
                total_num_groups,
                string_min,
            ),
            (true, &DataType::Utf8View) => self.inner.update_batch(
                str_to_bytes(array.as_string_view().iter()),
                group_indices,
                total_num_groups,
                string_min,
            ),

            // Utf8/LargeUtf8/Utf8View Max
            (false, &DataType::Utf8) => self.inner.update_batch(
                str_to_bytes(array.as_string::<i32>().iter()),
                group_indices,
                total_num_groups,
                string_max,
            ),
            (false, &DataType::LargeUtf8) => self.inner.update_batch(
                str_to_bytes(array.as_string::<i64>().iter()),
                group_indices,
                total_num_groups,
                string_max,
            ),
            (false, &DataType::Utf8View) => self.inner.update_batch(
                str_to_bytes(array.as_string_view().iter()),
                group_indices,
                total_num_groups,
                string_max,
            ),

            // Binary/LargeBinary/BinaryView Min
            (true, &DataType::Binary) => self.inner.update_batch(
                array.as_binary::<i32>().iter(),
                group_indices,
                total_num_groups,
                binary_min,
            ),
            (true, &DataType::LargeBinary) => self.inner.update_batch(
                array.as_binary::<i64>().iter(),
                group_indices,
                total_num_groups,
                binary_min,
            ),
            (true, &DataType::BinaryView) => self.inner.update_batch(
                array.as_binary_view().iter(),
                group_indices,
                total_num_groups,
                binary_min,
            ),

            // Binary/LargeBinary/BinaryView Max
            (false, &DataType::Binary) => self.inner.update_batch(
                array.as_binary::<i32>().iter(),
                group_indices,
                total_num_groups,
                binary_max,
            ),
            (false, &DataType::LargeBinary) => self.inner.update_batch(
                array.as_binary::<i64>().iter(),
                group_indices,
                total_num_groups,
                binary_max,
            ),
            (false, &DataType::BinaryView) => self.inner.update_batch(
                array.as_binary_view().iter(),
                group_indices,
                total_num_groups,
                binary_max,
            ),

            _ => internal_err!(
                "Unexpected combination for MinMaxBytesAccumulator: ({:?}, {:?})",
                self.is_min,
                self.inner.data_type
            ),
        }
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let (data_capacity, min_maxes) = self.inner.emit_to(emit_to);
        self.build_array(
            min_maxes.iter().map(|value| value.as_deref()),
            min_maxes.len(),
            data_capacity,
        )
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        let num_groups = self.inner.min_max.len();
        selection.validate_num_groups(num_groups)?;
        let num_values = selection.len();
        let data_capacity = selection
            .iter()
            .filter_map(|index| self.inner.min_max[index].as_ref().map(Vec::len))
            .sum();
        let min_maxes = selection
            .iter()
            .map(|index| self.inner.min_max[index].as_deref());
        self.build_array(min_maxes, num_values, data_capacity)
    }

    fn supports_evaluate_preserving(&self) -> bool {
        true
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        // min/max are their own states (no transition needed)
        self.evaluate(emit_to).map(|arr| vec![arr])
    }

    fn state_preserving(
        &mut self,
        selection: GroupSelection<'_>,
    ) -> Result<Vec<ArrayRef>> {
        self.evaluate_preserving(selection).map(|array| vec![array])
    }

    fn supports_state_preserving(&self) -> bool {
        true
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        // min/max are their own states (no transition needed)
        self.update_batch(values, group_indices, None, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        // Min/max do not change the values as they are their own states
        // apply the filter by combining with the null mask, if any
        let output = apply_filter_as_nulls(&values[0], opt_filter)?;
        Ok(vec![output])
    }
    fn size(&self) -> usize {
        self.inner.size()
    }
}

/// Returns the block size in (contiguous buffer size) to use
/// for a given data capacity (total string length)
///
/// This is a heuristic to avoid allocating too many small buffers
fn capacity_to_view_block_size(data_capacity: usize) -> u32 {
    let max_block_size = 2 * 1024 * 1024;
    // Avoid block size equal to zero when calling `with_fixed_block_size()`.
    if data_capacity == 0 {
        return 1;
    }
    if let Ok(block_size) = u32::try_from(data_capacity) {
        block_size.min(max_block_size)
    } else {
        max_block_size
    }
}

/// Stores internal Min/Max state for "bytes" types.
///
/// This implementation is general and stores the minimum/maximum for each
/// groups in an individual byte array, which balances allocations and memory
/// fragmentation (aka garbage).
///
/// ```text
///                    ┌─────────────────────────────────┐
///   ┌─────┐    ┌────▶│Option<Vec<u8>> (["A"])          │───────────▶   "A"
///   │  0  │────┘     └─────────────────────────────────┘
///   ├─────┤          ┌─────────────────────────────────┐
///   │  1  │─────────▶│Option<Vec<u8>> (["Z"])          │───────────▶   "Z"
///   └─────┘          └─────────────────────────────────┘               ...
///     ...               ...
///   ┌─────┐          ┌────────────────────────────────┐
///   │ N-2 │─────────▶│Option<Vec<u8>> (["A"])         │────────────▶   "A"
///   ├─────┤          └────────────────────────────────┘
///   │ N-1 │────┐     ┌────────────────────────────────┐
///   └─────┘    └────▶│Option<Vec<u8>> (["Q"])         │────────────▶   "Q"
///                    └────────────────────────────────┘
///
///                      min_max: Vec<Option<Vec<u8>>
/// ```
///
/// Note that for `StringViewArray` and `BinaryViewArray`, there are potentially
/// more efficient implementations (e.g. by managing a string data buffer
/// directly), but then garbage collection, memory management, and final array
/// construction becomes more complex.
///
/// See discussion on <https://github.com/apache/datafusion/issues/6906>
#[derive(Debug)]
struct MinMaxBytesState {
    /// The minimum/maximum value for each group
    min_max: Vec<Option<Vec<u8>>>,
    /// The data type of the array
    data_type: DataType,
    /// The total length of the string data, for pre-allocating the final array.
    total_data_bytes: usize,
    /// The retained inner vector capacities, cached to keep `size()` O(1).
    total_data_capacity: usize,
    /// Scratch for `update_batch`, reused across batches: for each group, the row of the
    /// current batch holding its best new value, or [`NO_ROW`].
    batch_best_row: Vec<u32>,
    /// Scratch for `update_batch`: the groups whose entry in `batch_best_row` is set.
    batch_groups: Vec<usize>,
}

/// An entry of `MinMaxBytesState::batch_best_row` for a group with no new value in the batch.
const NO_ROW: u32 = u32::MAX;

/// Implement the MinMaxBytesAccumulator with a comparison function
/// for comparing strings
impl MinMaxBytesState {
    /// Create a new MinMaxBytesAccumulator
    ///
    /// # Arguments:
    /// * `data_type`: The data type of the arrays that will be passed to this accumulator
    fn new(data_type: DataType) -> Self {
        Self {
            min_max: vec![],
            data_type,
            total_data_bytes: 0,
            total_data_capacity: 0,
            batch_best_row: vec![],
            batch_groups: vec![],
        }
    }

    /// Set the specified group to the given value, updating memory usage appropriately
    fn set_value(&mut self, group_index: usize, new_val: &[u8]) {
        match self.min_max[group_index].as_mut() {
            None => {
                let value = new_val.to_vec();
                self.total_data_capacity += value.capacity();
                self.min_max[group_index] = Some(value);
                self.total_data_bytes += new_val.len();
            }
            Some(existing_val) => {
                // Copy data over to avoid re-allocating
                self.total_data_bytes -= existing_val.len();
                self.total_data_bytes += new_val.len();
                self.total_data_capacity -= existing_val.capacity();
                existing_val.clear();
                existing_val.extend_from_slice(new_val);
                self.total_data_capacity += existing_val.capacity();
            }
        }
    }

    /// Updates the min/max values for the given string values
    ///
    /// `cmp` is the  comparison function to use, called like `cmp(new_val, existing_val)`
    /// returns true if the `new_val` should replace `existing_val`
    fn update_batch<'a, F, I>(
        &mut self,
        iter: I,
        group_indices: &[usize],
        total_num_groups: usize,
        mut cmp: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> bool + Send + Sync,
        I: IntoIterator<Item = Option<&'a [u8]>>,
    {
        self.min_max.resize(total_num_groups, None);
        if self.batch_best_row.len() < total_num_groups {
            self.batch_best_row.resize(total_num_groups, NO_ROW);
        }
        let values: Vec<Option<&[u8]>> = iter.into_iter().collect();
        if values.len() >= NO_ROW as usize {
            return internal_err!(
                "MinMaxBytesAccumulator batch of {} rows",
                values.len()
            );
        }

        // Find the new min/max of each group in this batch, the existing value or a row of the
        // batch, so that each group's owned value is replaced at most once. Unlike a hash map
        // keyed by group, the scratch is indexed directly and only the entries this batch set
        // are reset, so each batch costs time in its own rows, not in the number of groups.
        for (row, (new_val, &group_index)) in values.iter().zip(group_indices).enumerate()
        {
            let Some(new_val) = new_val else {
                continue; // skip nulls
            };
            let best_row = self.batch_best_row[group_index];
            let replaces = if best_row != NO_ROW {
                // A row earlier in the batch already beat the existing value.
                values[best_row as usize].is_some_and(|best| cmp(new_val, best))
            } else {
                match self.min_max[group_index].as_ref() {
                    Some(old_val) => cmp(new_val, old_val),
                    None => true,
                }
            };
            if replaces {
                if best_row == NO_ROW {
                    self.batch_groups.push(group_index);
                }
                self.batch_best_row[group_index] = row as u32;
            }
        }

        // Update self.min_max with any new min/max values we found in the input
        let mut batch_groups = std::mem::take(&mut self.batch_groups);
        for &group_index in &batch_groups {
            let best_row =
                std::mem::replace(&mut self.batch_best_row[group_index], NO_ROW);
            if let Some(best) = values[best_row as usize] {
                self.set_value(group_index, best);
            }
        }
        batch_groups.clear();
        self.batch_groups = batch_groups;

        Ok(())
    }

    /// Emits the specified min_max values
    ///
    /// Returns (data_bytes, min_maxes), updating the current value of total_data_bytes
    ///
    /// - `data_bytes`: the total byte length of the emitted values,
    /// - `min_maxes`: the actual min/max values for each group
    fn emit_to(&mut self, emit_to: EmitTo) -> (usize, Vec<Option<Vec<u8>>>) {
        match emit_to {
            EmitTo::All => {
                self.total_data_capacity = 0;
                self.batch_best_row = vec![];
                self.batch_groups = vec![];
                (
                    std::mem::take(&mut self.total_data_bytes), // reset total bytes and min_max
                    std::mem::take(&mut self.min_max),
                )
            }
            EmitTo::First(n) => {
                let first_min_maxes = split_vec_min_alloc(&mut self.min_max, n);
                // Every entry is `NO_ROW` between batches, so drop the emitted groups' entries.
                self.batch_best_row
                    .truncate(self.batch_best_row.len().saturating_sub(n));
                let (first_data_bytes, first_data_capacity) = first_min_maxes
                    .iter()
                    .flatten()
                    .fold((0, 0), |(bytes, capacity), value| {
                        (bytes + value.len(), capacity + value.capacity())
                    });
                self.total_data_bytes -= first_data_bytes;
                self.total_data_capacity -= first_data_capacity;
                (first_data_bytes, first_min_maxes)
            }
        }
    }

    fn size(&self) -> usize {
        // Only retained heap allocations: the outer slots already include the
        // inline Option<Vec<u8>> descriptors.
        self.total_data_capacity
            + self.min_max.capacity() * size_of::<Option<Vec<u8>>>()
            + self.batch_best_row.capacity() * size_of::<u32>()
            + self.batch_groups.capacity() * size_of::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;

    fn expected_size(state: &MinMaxBytesState) -> usize {
        state.min_max.capacity() * size_of::<Option<Vec<u8>>>()
            + state
                .min_max
                .iter()
                .flatten()
                .map(Vec::capacity)
                .sum::<usize>()
            + state.batch_best_row.capacity() * size_of::<u32>()
            + state.batch_groups.capacity() * size_of::<usize>()
    }

    #[test]
    fn size_tracks_growth_and_emit_reuse() -> Result<()> {
        let mut state = MinMaxBytesState::new(DataType::Binary);
        assert_eq!(state.size(), 0);

        state.min_max = Vec::with_capacity(16);
        assert_eq!(state.size(), expected_size(&state));
        state.min_max.resize(4, None);
        assert_eq!(state.size(), expected_size(&state));

        state.set_value(0, b"a");
        state.set_value(0, &[b'z'; 128]);
        state.set_value(1, b"b");
        state.set_value(2, b"c");
        state.set_value(3, b"d");
        assert_eq!(state.size(), expected_size(&state));
        let size_before_replacement = state.size();

        state.set_value(0, b"x");
        assert_eq!(state.size(), size_before_replacement);
        assert!(state.min_max[0].as_ref().unwrap().capacity() >= 128);
        assert_eq!(state.total_data_bytes, 4);
        assert_eq!(state.size(), expected_size(&state));

        let (bytes, emitted) = state.emit_to(EmitTo::First(1));
        assert_eq!(emitted[0].as_deref(), Some(b"x".as_slice()));
        assert_eq!(bytes, 1);
        assert_eq!(state.size(), expected_size(&state));
        assert_eq!(state.total_data_bytes, 3);

        let (bytes, emitted) = state.emit_to(EmitTo::First(2));
        assert_eq!(emitted[0].as_deref(), Some(b"b".as_slice()));
        assert_eq!(emitted[1].as_deref(), Some(b"c".as_slice()));
        assert_eq!(bytes, 2);
        assert_eq!(state.size(), expected_size(&state));
        assert_eq!(state.total_data_bytes, 1);

        let (bytes, emitted) = state.emit_to(EmitTo::All);
        assert_eq!(emitted[0].as_deref(), Some(b"d".as_slice()));
        assert_eq!(bytes, 1);
        assert_eq!(state.size(), 0);
        assert_eq!(state.total_data_bytes, 0);

        state.update_batch([Some(b"x".as_slice())], &[0], 1, |a, b| a < b)?;
        assert_eq!(state.min_max[0].as_deref(), Some(b"x".as_slice()));
        assert_eq!(state.total_data_bytes, 1);
        assert_eq!(state.size(), expected_size(&state));
        Ok(())
    }

    /// Drives `MinMaxBytesState` with random batches, in which a group can appear several times
    /// or only as nulls, and random `EmitTo::First` calls between them, and checks every emitted
    /// value against a plain per-group min/max.
    #[test]
    fn update_batch_matches_reference() -> Result<()> {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        let mut rng = StdRng::seed_from_u64(7);
        for is_min in [true, false] {
            let cmp = move |a: &[u8], b: &[u8]| if is_min { a < b } else { a > b };
            let mut state = MinMaxBytesState::new(DataType::Binary);
            let mut reference: Vec<Option<Vec<u8>>> = vec![];
            for _ in 0..200 {
                let num_groups = reference.len() + rng.random_range(0..4);
                reference.resize(num_groups, None);
                if num_groups == 0 {
                    continue;
                }
                let len = rng.random_range(0..40);
                let values: Vec<Option<Vec<u8>>> = (0..len)
                    .map(|_| {
                        rng.random_bool(0.8).then(|| {
                            let n = rng.random_range(0..4);
                            (0..n).map(|_| rng.random_range(b'a'..=b'd')).collect()
                        })
                    })
                    .collect();
                let groups: Vec<usize> =
                    (0..len).map(|_| rng.random_range(0..num_groups)).collect();
                state.update_batch(
                    values.iter().map(|v| v.as_deref()),
                    &groups,
                    num_groups,
                    cmp,
                )?;
                for (value, &group) in values.iter().zip(&groups) {
                    if let Some(value) = value {
                        let current = &mut reference[group];
                        if current.as_ref().is_none_or(|c| cmp(value, c)) {
                            *current = Some(value.clone());
                        }
                    }
                }
                if rng.random_bool(0.3) {
                    let n = rng.random_range(0..=num_groups);
                    let (_, emitted) = state.emit_to(EmitTo::First(n));
                    let expected: Vec<_> = reference.drain(..n).collect();
                    assert_eq!(emitted, expected);
                }
                assert_eq!(state.size(), expected_size(&state));
            }
            let (_, emitted) = state.emit_to(EmitTo::All);
            assert_eq!(emitted, reference);
        }
        Ok(())
    }

    /// Every string and binary type, through the `GroupsAccumulator` entry point: two batches in
    /// which groups repeat, values are null, and a filter excludes rows.
    #[test]
    fn update_batch_for_each_bytes_type() -> Result<()> {
        use arrow::array::{BooleanArray, StringArray};
        use arrow::compute::cast;

        // (values, group of each value, filter)
        type Batch = (Vec<Option<&'static str>>, Vec<usize>, Vec<Option<bool>>);
        let batches: [Batch; 2] = [
            (
                vec![Some("m"), Some("c"), None, Some("x"), Some("a"), Some("q")],
                vec![0, 0, 1, 2, 2, 0],
                vec![
                    Some(true),
                    Some(true),
                    Some(true),
                    Some(true),
                    Some(false),
                    None,
                ],
            ),
            (
                vec![Some("b"), Some("zz"), Some("k"), None],
                vec![1, 0, 3, 3],
                vec![Some(true); 4],
            ),
        ];
        let expected_min = [Some("c"), Some("b"), Some("x"), Some("k")];
        let expected_max = [Some("zz"), Some("b"), Some("x"), Some("k")];

        for data_type in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ] {
            for (is_min, expected) in [(true, expected_min), (false, expected_max)] {
                let mut accumulator = if is_min {
                    MinMaxBytesAccumulator::new_min(data_type.clone())
                } else {
                    MinMaxBytesAccumulator::new_max(data_type.clone())
                };
                let mut num_groups = 0;
                for (values, groups, filter) in &batches {
                    num_groups = num_groups.max(groups.iter().max().unwrap() + 1);
                    let values: ArrayRef =
                        cast(&StringArray::from(values.clone()), &data_type)?;
                    let filter = BooleanArray::from(filter.clone());
                    accumulator.update_batch(
                        &[values],
                        groups,
                        Some(&filter),
                        num_groups,
                    )?;
                }
                let result = accumulator.evaluate(EmitTo::All)?;
                let result = cast(&result, &DataType::Utf8)?;
                let expected = StringArray::from(expected.to_vec());
                assert_eq!(
                    result.as_string::<i32>(),
                    &expected,
                    "{data_type} is_min={is_min}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn preserving_selected_min_values() -> Result<()> {
        let mut accumulator = MinMaxBytesAccumulator::new_min(DataType::Utf8);
        let values = Arc::new(StringArray::from(vec![
            Some("z"),
            Some("b"),
            None,
            Some("c"),
            Some("a"),
            Some("x"),
        ]));
        accumulator.update_batch(&[values], &[0, 0, 1, 2, 2, 3], None, 4)?;

        let selection = GroupSelection::try_from_indices(&[3, 0, 1, 2, 3], 4)?;
        let expected =
            StringArray::from(vec![Some("x"), Some("b"), None, Some("a"), Some("x")]);
        for _ in 0..2 {
            assert_eq!(
                accumulator
                    .evaluate_preserving(selection)?
                    .as_string::<i32>(),
                &expected
            );
        }

        let values = Arc::new(StringArray::from(vec!["aa", "w"]));
        accumulator.update_batch(&[values], &[0, 3], None, 4)?;
        let expected = StringArray::from(vec![Some("aa"), None, Some("a"), Some("w")]);
        assert_eq!(
            accumulator
                .evaluate_preserving(GroupSelection::all(4))?
                .as_string::<i32>(),
            &expected
        );
        Ok(())
    }
}
