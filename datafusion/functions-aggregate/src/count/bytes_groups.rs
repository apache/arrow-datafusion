// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::mem;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, UInt64Array,
    new_empty_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{cast, filter, take};
use arrow::datatypes::{DataType, Field};
use datafusion_common::{HashMap, HashSet, Result, exec_datafusion_err, exec_err};
use datafusion_expr::{EmitTo, GroupSelection, GroupsAccumulator};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::filtered_null_mask;
use datafusion_physical_expr_common::binary_map::{ArrowBytesMap, OutputType};
use datafusion_physical_expr_common::binary_view_map::ArrowBytesViewMap;

// A single List row may contain many more children than an execution batch.
const MERGE_BATCH_SIZE: usize = 8192;

enum Dictionary {
    Offsets(ArrowBytesMap<i64, usize>),
    Views(ArrowBytesViewMap<usize>),
}

impl Dictionary {
    fn new(dtype: &DataType) -> Self {
        match dtype {
            DataType::Utf8 | DataType::LargeUtf8 => {
                Self::Offsets(ArrowBytesMap::new(OutputType::Utf8))
            }
            DataType::Binary | DataType::LargeBinary => {
                Self::Offsets(ArrowBytesMap::new(OutputType::Binary))
            }
            DataType::Utf8View => {
                Self::Views(ArrowBytesViewMap::new(OutputType::Utf8View))
            }
            DataType::BinaryView => {
                Self::Views(ArrowBytesViewMap::new(OutputType::BinaryView))
            }
            _ => unreachable!("COUNT byte dictionary for {dtype}"),
        }
    }

    fn intern(&mut self, values: &ArrayRef, observe: impl FnMut(usize)) {
        let mut ids = self.len()..;
        let make = |_: Option<&[u8]>| ids.next().unwrap();
        match self {
            Self::Offsets(map) => map.insert_if_new(values, make, observe),
            Self::Views(map) => map.insert_if_new(values, make, observe),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Offsets(map) => map.len(),
            Self::Views(map) => map.len(),
        }
    }

    fn keys(&self, ids: &[usize]) -> Result<ArrayRef> {
        match self {
            Self::Offsets(map) => map.keys(ids.iter().copied()),
            Self::Views(map) => map.keys(ids.iter().copied()),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::Offsets(map) => map.size(),
            Self::Views(map) => map.size(),
        }
    }
}

// Each (group, id) appears exactly once: first_groups[id] owns the first
// occurrence; additional groups use inline[group] for ids 0..64 and
// overflow for all other ids.
#[derive(Default)]
struct Membership {
    first_groups: Vec<usize>,
    inline: Vec<u64>,
    overflow: HashSet<(usize, usize)>,
}

impl Membership {
    #[inline]
    fn insert(&mut self, group: usize, id: usize) -> bool {
        if id >= u64::BITS as usize {
            return self.insert_overflow(group, id);
        }
        let bit = 1u64 << id;
        let word = &mut self.inline[group];
        if *word & bit == 0 {
            *word |= bit;
            true
        } else {
            false
        }
    }

    #[inline(never)]
    fn insert_overflow(&mut self, group: usize, id: usize) -> bool {
        self.overflow.insert((group, id))
    }

    #[inline(always)]
    fn observe(&mut self, group: usize, id: usize) -> bool {
        match self.first_groups.get(id) {
            None => {
                self.first_groups.push(group);
                true
            }
            Some(&first) if first == group => false,
            Some(_) => self.insert(group, id),
        }
    }

    fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let inline = self.inline.iter().enumerate().flat_map(|(g, &word)| {
            let mut bits = word;
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let id = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some((g, id))
            })
        });
        self.first_groups
            .iter()
            .enumerate()
            .map(|(id, &g)| (g, id))
            .chain(inline)
            .chain(self.overflow.iter().copied())
    }
}

pub(super) struct BytesDistinctGroupsAccumulator {
    dtype: DataType,
    dictionary: Option<Dictionary>,
    pairs: Membership,
    counts: Vec<i64>,
}

impl BytesDistinctGroupsAccumulator {
    pub(super) fn new(dtype: DataType) -> Self {
        Self {
            dtype,
            dictionary: None,
            pairs: Membership::default(),
            counts: Vec::new(),
        }
    }

    fn insert(&mut self, values: &ArrayRef, group_at: impl Fn(usize) -> usize) {
        if values.is_empty() {
            return;
        }
        let dict = self
            .dictionary
            .get_or_insert_with(|| Dictionary::new(&self.dtype));
        let mut row = 0;
        let pairs = &mut self.pairs;
        let counts = &mut self.counts;
        dict.intern(
            values,
            #[inline(always)]
            |id| {
                let group = group_at(row);
                row += 1;
                if pairs.observe(group, id) {
                    counts[group] += 1;
                }
            },
        );
    }

    fn insert_selected(
        &mut self,
        values: &ArrayRef,
        mask: Option<BooleanArray>,
        groups: &[usize],
    ) {
        let selected;
        let groups = if let Some(mask) = mask {
            selected = mask
                .values()
                .set_indices()
                .map(|i| groups[i])
                .collect::<Vec<_>>();
            selected.as_slice()
        } else {
            groups
        };
        self.insert(values, |i| groups[i]);
    }

    // Offsets delimit contiguous, valid List rows; the child may still contain NULLs.
    fn merge_valid_lists(
        &mut self,
        child: &ArrayRef,
        offsets: &[i32],
        groups: &[usize],
    ) -> Result<()> {
        let end = offsets[groups.len()] as usize;
        let mut group_ids = offsets
            .windows(2)
            .zip(groups)
            .flat_map(|(w, &g)| std::iter::repeat_n(g, (w[1] - w[0]) as usize));
        let mut expanded = Vec::new();
        for start in (offsets[0] as usize..end).step_by(MERGE_BATCH_SIZE) {
            let len = MERGE_BATCH_SIZE.min(end - start);
            let slice = child.slice(start, len);
            let mask = selection(&slice, None);
            let values = selected_values(&slice, mask.as_ref())?;
            if let &[group] = groups {
                self.insert(&values, |_| group);
            } else {
                expanded.clear();
                expanded.extend(group_ids.by_ref().take(len));
                self.insert_selected(&values, mask, &expanded);
            }
        }
        Ok(())
    }

    fn remove_prefix(&mut self, n: usize) -> Result<()> {
        if n == self.counts.len() {
            *self = Self::new(self.dtype.clone());
            return Ok(());
        }
        if n == 0 {
            return Ok(());
        }
        let mut remaining = Self::new(self.dtype.clone());
        remaining.counts = self.counts[n..].to_vec();
        remaining.pairs.inline.resize(remaining.counts.len(), 0);
        if let Some(old) = &self.dictionary {
            // Re-intern each surviving value once, including values shared with
            // the removed prefix. The new dictionary owns only the live bytes.
            let mut remap = vec![usize::MAX; old.len()];
            let mut live = Vec::new();
            for (group, id) in self.pairs.iter().filter(|&(group, _)| group >= n) {
                if remap[id] == usize::MAX {
                    remap[id] = live.len();
                    live.push(id);
                }
                remaining.pairs.observe(group - n, remap[id]);
            }
            for chunk in live.chunks(MERGE_BATCH_SIZE) {
                remaining
                    .dictionary
                    .get_or_insert_with(|| Dictionary::new(&self.dtype))
                    .intern(&old.keys(chunk)?, |_| {});
            }
        }
        *self = remaining;
        Ok(())
    }

    fn state_values(&mut self, mut ids: Vec<usize>, all: bool) -> Result<ArrayRef> {
        let Some(dictionary) = &mut self.dictionary else {
            return Ok(new_empty_array(&self.dtype));
        };
        let keys = match dictionary {
            Dictionary::Offsets(map) => {
                // keys() copies repeated values before cast() can check narrow offsets.
                if matches!(self.dtype, DataType::Utf8 | DataType::Binary)
                    && ids.iter().map(|&id| map.key_len(id) as u64).sum::<u64>()
                        > i32::MAX as u64
                {
                    return exec_err!(
                        "COUNT(DISTINCT) state exceeds the i32 byte offset limit for {}",
                        self.dtype
                    );
                }
                return Ok(cast(&map.keys(ids)?, &self.dtype)?);
            }
            Dictionary::Views(map) if all => map.take().into_state(),
            Dictionary::Views(map) => {
                // A prefix should retain only its distinct out-of-line values.
                let mut distinct = HashMap::new();
                let mut keys = Vec::new();
                for id in &mut ids {
                    *id = *distinct.entry(*id).or_insert_with(|| {
                        keys.push(*id);
                        keys.len() - 1
                    });
                }
                map.keys(keys)?
            }
        };
        let indices = UInt64Array::from_iter_values(ids.into_iter().map(|id| id as u64));
        Ok(take(keys.as_ref(), &indices, None)?)
    }
}

fn list_count(count: i64) -> Result<i32> {
    i32::try_from(count).map_err(|_| {
        exec_datafusion_err!("COUNT(DISTINCT) state exceeds the i32 List offset limit")
    })
}

fn selection(
    values: &ArrayRef,
    opt_filter: Option<&BooleanArray>,
) -> Option<BooleanArray> {
    filtered_null_mask(opt_filter, values.as_ref())
        .filter(|nulls| nulls.null_count() != 0)
        .map(|nulls| BooleanArray::new(nulls.into_inner(), None))
}

fn selected_values(values: &ArrayRef, mask: Option<&BooleanArray>) -> Result<ArrayRef> {
    Ok(match mask {
        Some(mask) => filter(values.as_ref(), mask)?,
        None => Arc::clone(values),
    })
}

impl GroupsAccumulator for BytesDistinctGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter_mask: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        self.counts.resize(total, 0);
        self.pairs.inline.resize(total, 0);
        let mask = selection(&values[0], filter_mask);
        let values = selected_values(&values[0], mask.as_ref())?;
        self.insert_selected(&values, mask, groups);
        Ok(())
    }

    fn merge_batch(
        &mut self,
        states: &[ArrayRef],
        groups: &[usize],
        total: usize,
    ) -> Result<()> {
        self.counts.resize(total, 0);
        self.pairs.inline.resize(total, 0);
        let lists = states[0].as_list::<i32>();
        let offsets = lists.value_offsets();
        if let Some(nulls) = lists.nulls() {
            for (start, end) in nulls.valid_slices() {
                self.merge_valid_lists(
                    lists.values(),
                    &offsets[start..=end],
                    &groups[start..end],
                )?;
            }
            Ok(())
        } else {
            self.merge_valid_lists(lists.values(), offsets, groups)
        }
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        match emit {
            EmitTo::All => {
                let counts = mem::take(&mut self.counts);
                *self = Self::new(self.dtype.clone());
                Ok(Arc::new(Int64Array::from(counts)))
            }
            EmitTo::First(n) => {
                let counts = self.counts[..n].to_vec();
                self.remove_prefix(n)?;
                Ok(Arc::new(Int64Array::from(counts)))
            }
        }
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        selection.validate_num_groups(self.counts.len())?;
        Ok(Arc::new(Int64Array::from_iter_values(
            selection.iter().map(|g| self.counts[g]),
        )))
    }

    fn supports_evaluate_preserving(&self) -> bool {
        true
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let n = match emit {
            EmitTo::All => self.counts.len(),
            EmitTo::First(n) => n,
        };
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0);
        let mut total = 0;
        for &count in &self.counts[..n] {
            total = list_count(i64::from(total) + count)?;
            offsets.push(total);
        }
        let mut ids = vec![0; total as usize];
        if !ids.is_empty() {
            let mut cursors = offsets[..n].to_vec();
            for (g, id) in self.pairs.iter() {
                if g < n {
                    ids[cursors[g] as usize] = id;
                    cursors[g] += 1;
                }
            }
        }
        let values = self.state_values(ids, n == self.counts.len())?;
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(self.dtype.clone(), true)),
            OffsetBuffer::new(offsets.into()),
            values,
            None,
        )?;
        self.remove_prefix(n)?;
        Ok(vec![Arc::new(list)])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter_mask: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let input = &values[0];
        let mask = selection(input, filter_mask);
        let len = mask
            .as_ref()
            .map_or_else(|| input.len(), BooleanArray::true_count);
        list_count(len as i64)?;
        let offsets = match &mask {
            Some(mask) => {
                OffsetBuffer::from_lengths(mask.values().iter().map(usize::from))
            }
            None => OffsetBuffer::from_lengths(std::iter::repeat_n(1, input.len())),
        };
        let child = selected_values(input, mask.as_ref())?;
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(self.dtype.clone(), true)),
            offsets,
            child,
            None,
        )?;
        Ok(vec![Arc::new(list)])
    }

    fn size(&self) -> usize {
        self.pairs.overflow.allocation_size()
            + self.pairs.first_groups.capacity() * size_of::<usize>()
            + self.pairs.inline.capacity() * size_of::<u64>()
            + self.counts.capacity() * size_of::<i64>()
            + self.dictionary.as_ref().map_or(0, Dictionary::size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, StringArray, StringViewArray};
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::Int64Type;
    use datafusion_common::ScalarValue;

    #[test]
    fn roundtrip_bytes_and_emit_prefix() -> Result<()> {
        use DataType::{Binary, BinaryView, LargeBinary, LargeUtf8, Utf8, Utf8View};
        let raw: ArrayRef = Arc::new(StringArray::from(vec![
            Some("dead prefix value"),
            Some("shared across groups"),
            Some("shared across groups"),
            Some(""),
            None,
            Some("filtered out"),
            Some("false"),
            Some("suffix"),
        ]));
        let groups = [0, 0, 1, 1, 2, 2, 1, 3];
        let mask = BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            None,
            Some(false),
            Some(true),
        ]);
        for dtype in [Utf8, LargeUtf8, Utf8View, Binary, LargeBinary, BinaryView] {
            let input = [cast(&raw, &dtype)?];
            let mut acc = BytesDistinctGroupsAccumulator::new(dtype.clone());
            acc.update_batch(&input, &groups, Some(&mask), 4)?;
            let converted = acc.convert_to_state(&input, Some(&mask))?;
            let lists = converted[0].as_list::<i32>();
            assert_eq!(
                lists.data_type(),
                &DataType::List(Arc::new(Field::new_list_field(dtype.clone(), true)))
            );
            assert_eq!(lists.value_offsets(), &[0, 1, 2, 3, 4, 4, 4, 4, 5]);
            assert_eq!(lists.null_count(), 0);
            acc.merge_batch(&converted, &groups, 4)?;
            let selection = GroupSelection::try_from_indices(&[3, 1, 2, 1, 0], 4)?;
            for _ in 0..2 {
                assert_eq!(
                    acc.evaluate_preserving(selection)?
                        .as_primitive::<Int64Type>()
                        .values()
                        .as_ref(),
                    &[1, 2, 0, 2, 2]
                );
            }
            assert_eq!(acc.state(EmitTo::First(0))?[0].len(), 0);
            let prefix = acc.state(EmitTo::First(1))?;
            let mut scalar = super::super::get_count_accumulator(&dtype);
            scalar.merge_batch(&prefix)?;
            assert_eq!(scalar.evaluate()?, ScalarValue::Int64(Some(2)));
            assert_eq!(acc.dictionary.as_ref().unwrap().len(), 3);
            let scalar_state = scalar.state()?[0].to_array()?;
            acc.merge_batch(&[scalar_state], &[0], 3)?;
            assert_eq!(
                acc.evaluate(EmitTo::First(1))?
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[3]
            );
            let suffix = acc.state(EmitTo::All)?;
            assert_eq!(suffix[0].as_list::<i32>().value_offsets(), &[0, 0, 1]);
            assert_eq!(acc.size(), 0);
            acc.merge_batch(&suffix, &[0, 1], 2)?;
            assert_eq!(
                acc.evaluate(EmitTo::All)?
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[0, 1]
            );
            assert_eq!(acc.size(), 0);
        }
        Ok(())
    }

    #[test]
    fn sliced_lists_with_nulls_and_non_utf8_bytes() -> Result<()> {
        let raw: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(&b"skip"[..]),
            Some(&[0xff, 0][..]),
            None,
            Some(&b"hidden"[..]),
            Some(&b"hidden2"[..]),
            Some(&b""[..]),
        ]));
        for dtype in [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ] {
            let lists = ListArray::new(
                Arc::new(Field::new_list_field(dtype.clone(), true)),
                OffsetBuffer::new(vec![0, 1, 3, 5, 6].into()),
                cast(&raw, &dtype)?,
                Some(NullBuffer::from(vec![true, true, false, true])),
            );
            let mut acc = BytesDistinctGroupsAccumulator::new(dtype);
            acc.merge_batch(&[Arc::new(lists.slice(1, 3))], &[0, 1, 0], 2)?;
            assert_eq!(
                acc.evaluate(EmitTo::All)?
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[2, 0]
            );
        }
        Ok(())
    }

    #[test]
    fn view_state_shares_repeated_long_values_and_releases_dead_buffers() -> Result<()> {
        let shared = "s".repeat(128);
        let dead = "d".repeat(128 * 1024);
        for emit in [EmitTo::All, EmitTo::First(32)] {
            let mut acc = BytesDistinctGroupsAccumulator::new(DataType::Utf8View);
            let values = StringViewArray::from_iter_values(
                std::iter::repeat_n(shared.as_str(), 32).chain([dead.as_str()]),
            );
            acc.update_batch(
                &[Arc::new(values)],
                &(0..33).collect::<Vec<_>>(),
                None,
                33,
            )?;
            let output = acc.state(emit)?;
            let view = output[0].as_list::<i32>().values().as_string_view();
            let bytes: usize = view.data_buffers().iter().map(|b| b.len()).sum();
            if emit == EmitTo::All {
                assert_eq!(bytes, shared.len() + dead.len());
            } else {
                assert_eq!(bytes, shared.len());
                assert_eq!(acc.dictionary.as_ref().unwrap().len(), 1);
                assert_eq!(acc.evaluate(EmitTo::First(1))?.len(), 1);
            }
            assert_eq!(acc.size(), 0);
        }
        Ok(())
    }

    #[test]
    fn narrow_state_checks_offsets_before_materializing() -> Result<()> {
        let mut acc = BytesDistinctGroupsAccumulator::new(DataType::Utf8);
        let value = "a".repeat(65536);
        acc.update_batch(
            &[Arc::new(StringArray::from(vec![value]))],
            &[0],
            None,
            32768,
        )?;
        // A legal shared dictionary expands to exactly 2 GiB in a Utf8 child.
        for group in 1..32768 {
            acc.pairs.insert(group, 0);
            acc.counts[group] = 1;
        }
        assert!(
            acc.state(EmitTo::All)
                .unwrap_err()
                .to_string()
                .contains("byte offset")
        );
        let counts = acc.evaluate(EmitTo::All)?;
        assert_eq!(counts.len(), 32768);
        assert!(
            counts
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .all(|&n| n == 1)
        );
        assert!(list_count(i64::from(i32::MAX) + 1).is_err());
        Ok(())
    }

    #[test]
    fn surviving_group_drops_dead_long_values() -> Result<()> {
        let dead = "x".repeat(256 * 1024);
        let values: ArrayRef = Arc::new(StringViewArray::from_iter_values([
            dead.as_str(),
            "shared with the suffix",
            "shared with the suffix",
        ]));
        let mut acc = BytesDistinctGroupsAccumulator::new(DataType::Utf8View);
        acc.update_batch(&[values], &[0, 0, 1], None, 2)?;
        let before = acc.size();
        acc.evaluate(EmitTo::First(1))?;
        assert!(before - acc.size() >= dead.len());
        let value: ArrayRef = Arc::new(StringViewArray::from_iter_values([
            "shared with the suffix",
        ]));
        acc.update_batch(&[value], &[0], None, 1)?;
        assert_eq!(
            acc.evaluate(EmitTo::All)?
                .as_primitive::<Int64Type>()
                .value(0),
            1
        );
        Ok(())
    }

    #[test]
    fn first_owner_needs_no_second_membership() {
        let mut pairs = Membership::default();
        pairs.inline.resize(2, 0);
        let wide_group = u32::MAX as usize;
        for id in 0..130 {
            assert!(pairs.observe(wide_group, id));
            assert!(!pairs.observe(wide_group, id));
        }
        assert!(pairs.overflow.is_empty());
        assert_eq!(pairs.inline, [0, 0]);
        for id in [63, 64, 129] {
            assert!(pairs.observe(1, id));
            assert!(!pairs.observe(1, id));
        }
        assert_eq!(pairs.iter().count(), 133);
    }

    #[test]
    fn shared_and_sparse_membership_survive_prefix_emission() -> Result<()> {
        let keys: Vec<_> = (0..130).map(|i| format!("key-{i}")).collect();
        let mut acc = BytesDistinctGroupsAccumulator::new(DataType::Utf8View);
        let all: ArrayRef = Arc::new(StringViewArray::from_iter_values(&keys));
        let suffix: ArrayRef = Arc::new(StringViewArray::from_iter_values(&keys[60..]));
        acc.update_batch(&[all], &[0; 130], None, 2)?;
        acc.update_batch(&[Arc::clone(&suffix)], &[1; 70], None, 2)?;
        assert_eq!(
            acc.state(EmitTo::First(1))?[0]
                .as_list::<i32>()
                .value_length(0),
            130
        );
        acc.update_batch(&[suffix], &[0; 70], None, 1)?;
        let result = acc.state(EmitTo::All)?;
        let values = result[0].as_list::<i32>().value(0);
        let actual: HashSet<_> = values.as_string_view().iter().flatten().collect();
        assert_eq!(values.len(), 70);
        assert_eq!(actual, keys[60..].iter().map(String::as_str).collect());
        Ok(())
    }

    #[test]
    fn merge_across_child_chunk_boundaries() -> Result<()> {
        let lengths = [MERGE_BATCH_SIZE - 1, 0, MERGE_BATCH_SIZE + 2, 4];
        let child = StringViewArray::from_iter_values(
            (0..lengths.iter().sum()).map(|i| ["first", "second"][i % 2]),
        );
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Utf8View, true)),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(child),
            None,
        );
        let mut acc = BytesDistinctGroupsAccumulator::new(DataType::Utf8View);
        acc.merge_batch(&[Arc::new(lists)], &[0, 1, 2, 0], 3)?;
        assert_eq!(
            acc.evaluate(EmitTo::All)?
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[2, 0, 2]
        );
        Ok(())
    }
}
