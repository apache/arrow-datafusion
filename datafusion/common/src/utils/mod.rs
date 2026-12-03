// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! This module provides the bisect function, which implements binary search.

pub(crate) mod aggregate;
pub mod expr;
pub mod hex;
pub mod memory;
pub mod proxy;
pub mod string_utils;

use crate::assert_or_internal_err;
use crate::error::{
    _exec_datafusion_err, _exec_err, _internal_datafusion_err, _internal_err,
    _plan_datafusion_err,
};
use crate::hash_utils::RandomState;
use crate::{Result, ScalarValue};
use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, OffsetSizeTrait,
    cast::AsArray,
};
use arrow::array::{
    ArrowPrimitiveType, BooleanArray, Datum, DictionaryArray, GenericListArray,
    Int32Array, Int64Array, MutableArrayData, PrimitiveArray, layout, make_array,
};
use arrow::array::{LargeListViewArray, ListViewArray, MapArray, StructArray};
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::kernels::cmp::eq;
use arrow::compute::kernels::length::length;
use arrow::compute::{SortColumn, SortOptions, nullif, partition, take};
use arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, DataType, Field, Int32Type, Int64Type,
    Metadata, SchemaRef,
};
use arrow::downcast_dictionary_array;
use arrow_select::dictionary::garbage_collect_any_dictionary;
#[cfg(feature = "sql")]
use sqlparser::{ast::Ident, dialect::GenericDialect, parser::Parser};
use std::borrow::{Borrow, Cow};
use std::cmp::{Ordering, min};
use std::collections::{HashMap, HashSet};
use std::iter::repeat_n;
use std::num::NonZero;
use std::ops::Range;
use std::sync::{Arc, LazyLock};
use std::thread::available_parallelism;

/// Applies an optional projection to a [`SchemaRef`], returning the
/// projected schema
///
/// Example:
/// ```
/// use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
/// use datafusion_common::project_schema;
///
/// // Schema with columns 'a', 'b', and 'c'
/// let schema = SchemaRef::new(Schema::new(vec![
///     Field::new("a", DataType::Int32, true),
///     Field::new("b", DataType::Int64, true),
///     Field::new("c", DataType::Utf8, true),
/// ]));
///
/// // Pick columns 'c' and 'b'
/// let projection = Some(vec![2, 1]);
/// let projected_schema = project_schema(&schema, projection.as_ref()).unwrap();
///
/// let expected_schema = SchemaRef::new(Schema::new(vec![
///     Field::new("c", DataType::Utf8, true),
///     Field::new("b", DataType::Int64, true),
/// ]));
///
/// assert_eq!(projected_schema, expected_schema);
/// ```
pub fn project_schema<T: AsRef<[usize]> + ?Sized>(
    schema: &SchemaRef,
    projection: Option<&T>,
) -> Result<SchemaRef> {
    let schema = match projection {
        Some(columns) => Arc::new(schema.project(columns.as_ref())?),
        None => Arc::clone(schema),
    };
    Ok(schema)
}

/// Extracts a row at the specified index from a set of columns and stores it in the provided buffer.
pub fn extract_row_at_idx_to_buf(
    columns: &[ArrayRef],
    idx: usize,
    buf: &mut Vec<ScalarValue>,
) -> Result<()> {
    buf.clear();

    let iter = columns
        .iter()
        .map(|arr| ScalarValue::try_from_array(arr, idx));
    for v in iter.into_iter() {
        buf.push(v?);
    }

    Ok(())
}
/// Given column vectors, returns row at `idx`.
pub fn get_row_at_idx(columns: &[ArrayRef], idx: usize) -> Result<Vec<ScalarValue>> {
    columns
        .iter()
        .map(|arr| ScalarValue::try_from_array(arr, idx))
        .collect()
}

/// This function compares two tuples depending on the given sort options.
pub fn compare_rows(
    x: &[ScalarValue],
    y: &[ScalarValue],
    sort_options: &[SortOptions],
) -> Result<Ordering> {
    let zip_it = x.iter().zip(y.iter()).zip(sort_options.iter());
    // Preserving lexical ordering.
    for ((lhs, rhs), sort_options) in zip_it {
        // Consider all combinations of NULLS FIRST/LAST and ASC/DESC configurations.
        let result = match (lhs.is_null(), rhs.is_null(), sort_options.nulls_first) {
            (true, false, false) | (false, true, true) => Ordering::Greater,
            (true, false, true) | (false, true, false) => Ordering::Less,
            (false, false, _) => {
                if sort_options.descending {
                    rhs.try_cmp(lhs)?
                } else {
                    lhs.try_cmp(rhs)?
                }
            }
            (true, true, _) => continue,
        };
        if result != Ordering::Equal {
            return Ok(result);
        }
    }
    Ok(Ordering::Equal)
}

/// This function searches for a tuple of given values (`target`) among the given
/// rows (`item_columns`) using the bisection algorithm. It assumes that `item_columns`
/// is sorted according to `sort_options` and returns the insertion index of `target`.
/// Template argument `SIDE` being `true`/`false` means left/right insertion.
pub fn bisect<const SIDE: bool>(
    item_columns: &[ArrayRef],
    target: &[ScalarValue],
    sort_options: &[SortOptions],
) -> Result<usize> {
    let low: usize = 0;
    let high: usize = item_columns
        .first()
        .ok_or_else(|| _internal_datafusion_err!("Column array shouldn't be empty"))?
        .len();
    let compare_fn = |current: &[ScalarValue], target: &[ScalarValue]| {
        let cmp = compare_rows(current, target, sort_options)?;
        Ok(if SIDE { cmp.is_lt() } else { cmp.is_le() })
    };
    find_bisect_point(item_columns, target, compare_fn, low, high)
}

/// This function searches for a tuple of given values (`target`) among a slice of
/// the given rows (`item_columns`) using the bisection algorithm. The slice starts
/// at the index `low` and ends at the index `high`. The boolean-valued function
/// `compare_fn` specifies whether we bisect on the left (by returning `false`),
/// or on the right (by returning `true`) when we compare the target value with
/// the current value as we iteratively bisect the input.
pub fn find_bisect_point<F>(
    item_columns: &[ArrayRef],
    target: &[ScalarValue],
    compare_fn: F,
    mut low: usize,
    mut high: usize,
) -> Result<usize>
where
    F: Fn(&[ScalarValue], &[ScalarValue]) -> Result<bool>,
{
    let mut val = Vec::with_capacity(item_columns.len());
    while low < high {
        let mid = ((high - low) / 2) + low;
        extract_row_at_idx_to_buf(item_columns, mid, &mut val)?;
        if compare_fn(&val, target)? {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

/// This function searches for a tuple of given values (`target`) among the given
/// rows (`item_columns`) via a linear scan. It assumes that `item_columns` is sorted
/// according to `sort_options` and returns the insertion index of `target`.
/// Template argument `SIDE` being `true`/`false` means left/right insertion.
pub fn linear_search<const SIDE: bool>(
    item_columns: &[ArrayRef],
    target: &[ScalarValue],
    sort_options: &[SortOptions],
) -> Result<usize> {
    let low: usize = 0;
    let high: usize = item_columns
        .first()
        .ok_or_else(|| _internal_datafusion_err!("Column array shouldn't be empty"))?
        .len();
    let compare_fn = |current: &[ScalarValue], target: &[ScalarValue]| {
        let cmp = compare_rows(current, target, sort_options)?;
        Ok(if SIDE { cmp.is_lt() } else { cmp.is_le() })
    };
    search_in_slice(item_columns, target, compare_fn, low, high)
}

/// This function searches for a tuple of given values (`target`) among a slice of
/// the given rows (`item_columns`) via a linear scan. The slice starts at the index
/// `low` and ends at the index `high`. The boolean-valued function `compare_fn`
/// specifies the stopping criterion.
pub fn search_in_slice<F>(
    item_columns: &[ArrayRef],
    target: &[ScalarValue],
    compare_fn: F,
    mut low: usize,
    high: usize,
) -> Result<usize>
where
    F: Fn(&[ScalarValue], &[ScalarValue]) -> Result<bool>,
{
    let mut val = Vec::new();
    while low < high {
        extract_row_at_idx_to_buf(item_columns, low, &mut val)?;
        if !compare_fn(&val, target)? {
            break;
        }
        low += 1;
    }
    Ok(low)
}

/// Given a list of 0 or more already sorted columns, finds the
/// partition ranges that would partition equally across columns.
///
/// See [`partition`] for more details.
pub fn evaluate_partition_ranges(
    num_rows: usize,
    partition_columns: &[SortColumn],
) -> Result<Vec<Range<usize>>> {
    Ok(if partition_columns.is_empty() {
        vec![Range {
            start: 0,
            end: num_rows,
        }]
    } else {
        let cols: Vec<_> = partition_columns
            .iter()
            .map(|x| Arc::clone(&x.values))
            .collect();
        partition(&cols)?.ranges()
    })
}

/// Wraps identifier string in double quotes, escaping any double quotes in
/// the identifier by replacing it with two double quotes
///
/// e.g. identifier `tab.le"name` becomes `"tab.le""name"`
pub fn quote_identifier(s: &str) -> Cow<'_, str> {
    if needs_quotes(s) {
        Cow::Owned(format!("\"{}\"", s.replace('"', "\"\"")))
    } else {
        Cow::Borrowed(s)
    }
}

/// returns true if this identifier needs quotes
fn needs_quotes(s: &str) -> bool {
    let mut chars = s.chars();

    // first char can not be a number unless escaped
    if let Some(first_char) = chars.next()
        && !(first_char.is_ascii_lowercase() || first_char == '_')
    {
        return true;
    }

    !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

#[cfg(feature = "sql")]
pub(crate) fn parse_identifiers(s: &str) -> Result<Vec<Ident>> {
    let dialect = GenericDialect;
    let mut parser = Parser::new(&dialect).try_with_sql(s)?;
    let idents = parser.parse_multipart_identifier()?;
    Ok(idents)
}

/// Parse a string into a vector of identifiers.
///
/// Note: If ignore_case is false, the string will be normalized to lowercase.
#[cfg(feature = "sql")]
pub(crate) fn parse_identifiers_normalized(s: &str, ignore_case: bool) -> Vec<String> {
    parse_identifiers(s)
        .unwrap_or_default()
        .into_iter()
        .map(|id| match id.quote_style {
            Some(_) => id.value,
            None if ignore_case => id.value,
            _ => id.value.to_ascii_lowercase(),
        })
        .collect::<Vec<_>>()
}

#[cfg(not(feature = "sql"))]
pub(crate) fn parse_identifiers(s: &str) -> Result<Vec<String>> {
    let mut result = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;

    for ch in s.chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
                current.push(ch);
            }
            '.' if !in_quotes => {
                result.push(current.clone());
                current.clear();
            }
            _ => {
                current.push(ch);
            }
        }
    }

    // Push the last part if it's not empty
    if !current.is_empty() {
        result.push(current);
    }

    Ok(result)
}

#[cfg(not(feature = "sql"))]
pub(crate) fn parse_identifiers_normalized(s: &str, ignore_case: bool) -> Vec<String> {
    parse_identifiers(s)
        .unwrap_or_default()
        .into_iter()
        .map(|id| {
            let is_double_quoted = if id.len() > 2 {
                let mut chars = id.chars();
                chars.next() == Some('"') && chars.last() == Some('"')
            } else {
                false
            };
            if is_double_quoted {
                id[1..id.len() - 1].replace("\"\"", "\"")
            } else if ignore_case {
                id
            } else {
                id.to_ascii_lowercase()
            }
        })
        .collect::<Vec<_>>()
}

/// This function "takes" the elements at `indices` from the slice `items`.
pub fn get_at_indices<T: Clone, I: Borrow<usize>>(
    items: &[T],
    indices: impl IntoIterator<Item = I>,
) -> Result<Vec<T>> {
    indices
        .into_iter()
        .map(|idx| items.get(*idx.borrow()).cloned())
        .collect::<Option<Vec<T>>>()
        .ok_or_else(|| {
            _exec_datafusion_err!("Expects indices to be in the range of searched vector")
        })
}

/// This function finds the longest prefix of the form 0, 1, 2, ... within the
/// collection `sequence`. Examples:
/// - For 0, 1, 2, 4, 5; we would produce 3, meaning 0, 1, 2 is the longest satisfying
///   prefix.
/// - For 1, 2, 3, 4; we would produce 0, meaning there is no such prefix.
pub fn longest_consecutive_prefix<T: Borrow<usize>>(
    sequence: impl IntoIterator<Item = T>,
) -> usize {
    let mut count = 0;
    for item in sequence {
        if !count.eq(item.borrow()) {
            break;
        }
        count += 1;
    }
    count
}

/// Splits `vec` at index `n`, returning the first `n` elements and leaving the
/// remaining `vec.len() - n` elements in `vec`.
///
/// Allocates for whichever side is smaller, so the new allocation is
/// `min(n, vec.len() - n)` rather than always `n` (as `vec.drain(0..n).collect()`
/// would). This matters when the split emits a prefix under memory pressure,
/// where `n` can be close to `vec.len()`.
pub fn split_vec_min_alloc<T>(vec: &mut Vec<T>, n: usize) -> Vec<T> {
    if n * 2 <= vec.len() {
        vec.drain(0..n).collect()
    } else {
        let remaining = vec.split_off(n);
        std::mem::replace(vec, remaining)
    }
}

/// Applies `f` to the values of the dictionary `array` and keeps its keys.
///
/// Slices, filters and repartitioned batches keep the whole values array of
/// the dictionary they came from, so running `f` on every value can cost far
/// more than the batch has rows. `f` never runs on more than
/// [`MAX_DICTIONARY_VALUES_PER_ROW`] values per row: past that, it runs on the
/// values the rows reference instead.
///
/// `f` can also see values that no row references. If it fails, it runs once
/// more on only the referenced values, so it fails only when running it on
/// each row would.
pub fn map_dictionary_values<F>(array: &ArrayRef, mut f: F) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef) -> Result<ArrayRef>,
{
    let compacted = downcast_dictionary_array! {
        array => compact_oversized_dictionary(array)?.map(|d| Arc::new(d) as ArrayRef),
        dt => return _internal_err!("expected a dictionary array, got {dt}"),
    };
    let mut dictionary = compacted.unwrap_or_else(|| Arc::clone(array));
    let values = match f(dictionary.as_any_dictionary().values()) {
        Ok(values) => values,
        Err(e) => {
            let referenced =
                garbage_collect_any_dictionary(dictionary.as_any_dictionary())?;
            if referenced.as_any_dictionary().values().len()
                == dictionary.as_any_dictionary().values().len()
            {
                return Err(e);
            }
            dictionary = referenced;
            f(dictionary.as_any_dictionary().values())?
        }
    };
    #[expect(clippy::disallowed_methods)] // the values are bounded above
    Ok(dictionary.as_any_dictionary().with_values(values))
}

/// The most dictionary values per row that code processing every value of a
/// dictionary should handle. Past this, it first reduces the dictionary to the
/// values its rows reference. This is a bound, not a tuned break-even: too high
/// only gives up an improvement, while too low can make cheap per-value work
/// slower than processing every value.
pub const MAX_DICTIONARY_VALUES_PER_ROW: usize = 64;

/// Returns `None` when `array` has at most [`MAX_DICTIONARY_VALUES_PER_ROW`]
/// values per row, and otherwise [`compact_dictionary`] of it.
pub(crate) fn compact_oversized_dictionary<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
) -> Result<Option<DictionaryArray<K>>> {
    if array.values().len() <= MAX_DICTIONARY_VALUES_PER_ROW * array.len() {
        return Ok(None);
    }
    compact_dictionary(array).map(Some)
}

/// Returns a copy of `array` that holds each value its rows reference once.
/// This costs O(rows), and work over its values never covers more than the
/// values of `array`, however long they are or often they repeat.
pub fn compact_dictionary<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
) -> Result<DictionaryArray<K>> {
    let keys = array.keys();
    let mut new_keys =
        HashMap::with_capacity_and_hasher(keys.len(), RandomState::default());
    let mut referenced = Vec::with_capacity(keys.len());
    let remapped: ScalarBuffer<K::Native> = keys
        .iter()
        .map(|key| match key {
            Some(key) => *new_keys.entry(key.as_usize()).or_insert_with(|| {
                referenced.push(key);
                // There are at most as many distinct keys as `K` can hold
                K::Native::usize_as(referenced.len() - 1)
            }),
            None => K::Native::default(),
        })
        .collect();
    let values = take(
        array.values().as_ref(),
        &PrimitiveArray::<K>::from_iter_values(referenced),
        None,
    )?;
    let keys = PrimitiveArray::<K>::new(remapped, keys.nulls().cloned());
    Ok(DictionaryArray::try_new(keys, values)?)
}

/// Recursively compacts the backing buffers of any [`StringViewArray`] or
/// [`BinaryViewArray`] nested within `array`.
///
/// View-typed arrays keep an `Arc` reference to their original backing
/// buffers, so a single scalar extracted from a large batch still retains
/// the entire buffer.  Calling [`.gc()`][StringViewArray::gc] copies only
/// the bytes that are actually referenced by the surviving views, releasing
/// the rest.
///
/// Container types (`List`, `LargeList`, `FixedSizeList`, `ListView`,
/// `LargeListView`, `Struct`, `Map`) are handled by recursing into their
/// child / values arrays and reconstructing the parent with the compacted
/// children.  All other types are returned unchanged.
///
/// `gc` copies the bytes of each view separately. Views that share bytes,
/// such as the output of `take` with repeated indices, each get their own
/// copy, so the result can be larger than the input.
///
/// [`has_view_types`] tells whether a data type has anything to compact.
///
/// [`StringViewArray`]: arrow::array::StringViewArray
/// [`BinaryViewArray`]: arrow::array::BinaryViewArray
/// [StringViewArray::gc]: arrow::array::StringViewArray::gc
pub fn compact_view_buffers(array: ArrayRef) -> ArrayRef {
    // Macro for the i32/i64-offset list pair (List / LargeList).
    macro_rules! gc_list {
        ($field:expr, $offset_type:ty, $array_type:ty) => {{
            let list = array.as_list::<$offset_type>();
            Arc::new(<$array_type>::new(
                Arc::clone($field),
                list.offsets().clone(),
                compact_view_buffers(Arc::clone(list.values())),
                list.nulls().cloned(),
            )) as ArrayRef
        }};
    }
    // Macro for the i32/i64-offset list-view pair (ListView / LargeListView).
    macro_rules! gc_list_view {
        ($field:expr, $offset_type:ty, $array_type:ty) => {{
            let list = array.as_list_view::<$offset_type>();
            Arc::new(<$array_type>::new(
                Arc::clone($field),
                list.offsets().clone(),
                list.sizes().clone(),
                compact_view_buffers(Arc::clone(list.values())),
                list.nulls().cloned(),
            )) as ArrayRef
        }};
    }

    match array.data_type() {
        DataType::Utf8View => Arc::new(array.as_string_view().gc()),
        DataType::BinaryView => Arc::new(array.as_binary_view().gc()),
        DataType::Struct(_) => {
            let s = array.as_struct();
            if s.fields().is_empty() {
                // Zero-field structs carry no child buffers to compact, so
                // return the input array unchanged.
                array
            } else {
                let columns = s
                    .columns()
                    .iter()
                    .map(|c| compact_view_buffers(Arc::clone(c)))
                    .collect();
                Arc::new(StructArray::new(
                    s.fields().clone(),
                    columns,
                    s.nulls().cloned(),
                ))
            }
        }
        DataType::List(field) => gc_list!(field, i32, ListArray),
        DataType::LargeList(field) => gc_list!(field, i64, LargeListArray),
        DataType::FixedSizeList(field, size) => {
            let list = array.as_fixed_size_list();
            Arc::new(FixedSizeListArray::new(
                Arc::clone(field),
                *size,
                compact_view_buffers(Arc::clone(list.values())),
                list.nulls().cloned(),
            ))
        }
        DataType::ListView(field) => gc_list_view!(field, i32, ListViewArray),
        DataType::LargeListView(field) => {
            gc_list_view!(field, i64, LargeListViewArray)
        }
        DataType::Map(field, ordered) => {
            let map = array.as_map();
            let entries =
                compact_view_buffers(Arc::new(map.entries().clone()) as ArrayRef);
            Arc::new(MapArray::new(
                Arc::clone(field),
                map.offsets().clone(),
                entries.as_struct().clone(),
                map.nulls().cloned(),
                *ordered,
            ))
        }
        _ => array,
    }
}

/// Returns true if `data_type` is or contains a type whose data buffers
/// [`compact_view_buffers`] compacts.
pub fn has_view_types(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_view_types(f.data_type())),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => has_view_types(field.data_type()),
        _ => false,
    }
}

#[cfg(test)]
mod split_vec_min_alloc_tests {
    use super::split_vec_min_alloc;

    #[test]
    fn drain_branch() {
        // n * 2 <= len  ->  drain+collect branch (allocates n elements)
        let mut v = vec![1, 2, 3, 4, 5, 6];
        let first = split_vec_min_alloc(&mut v, 2);
        assert_eq!(first, vec![1, 2]);
        assert_eq!(v, vec![3, 4, 5, 6]);
    }

    #[test]
    fn split_off_branch() {
        // remaining < n  ->  split_off+replace branch (allocates remaining elements)
        let mut v = vec![1, 2, 3, 4, 5, 6];
        let first = split_vec_min_alloc(&mut v, 4);
        assert_eq!(first, vec![1, 2, 3, 4]);
        assert_eq!(v, vec![5, 6]);
    }

    #[test]
    fn exactly_half() {
        // n * 2 == len  ->  drain branch (boundary)
        let mut v = vec![1, 2, 3, 4];
        let first = split_vec_min_alloc(&mut v, 2);
        assert_eq!(first, vec![1, 2]);
        assert_eq!(v, vec![3, 4]);
    }

    #[test]
    fn take_all() {
        let mut v = vec![1, 2, 3];
        let first = split_vec_min_alloc(&mut v, 3);
        assert_eq!(first, vec![1, 2, 3]);
        assert!(v.is_empty());
    }

    #[test]
    fn take_none() {
        let mut v = vec![1, 2, 3];
        let first = split_vec_min_alloc(&mut v, 0);
        assert!(first.is_empty());
        assert_eq!(v, vec![1, 2, 3]);
    }

    #[test]
    fn emitted_prefix_does_not_realloc_on_push() {
        // Demonstrates *why* the split-off branch must NOT call `shrink_to_fit`.
        //
        // Downstream callers (e.g. `multi_group_by/bytes.rs`, which does
        // `first_n_offsets.push(offset_n)` right after the split) push onto the
        // emitted prefix immediately. The split-off branch hands the original
        // backing allocation to that prefix, so the prefix already has spare
        // capacity for the very next push.
        //
        // If we shrank the prefix to fit, that next push would have to
        // reallocate, and Vec's growth strategy would land it at a *larger*
        // capacity than the original allocation we started with -- the opposite
        // of the memory saving `shrink_to_fit` was meant to deliver.

        // A Vec with a known, deliberately large capacity. n*2 > len, so this
        // takes the split-off branch.
        let mut v: Vec<u32> = Vec::with_capacity(64);
        v.extend(0..10);
        let original_capacity = v.capacity();
        assert!(original_capacity >= 64);

        // Emit a prefix that is most of the Vec (n = 8, remaining = 2).
        let mut prefix = split_vec_min_alloc(&mut v, 8);
        assert_eq!(prefix, vec![0, 1, 2, 3, 4, 5, 6, 7]);

        // The split-off branch moved the original backing store into `prefix`,
        // so it keeps the original (large) capacity -- no shrink happened.
        assert_eq!(
            prefix.capacity(),
            original_capacity,
            "split-off branch must hand the original allocation to the prefix"
        );

        // The caller's very next operation: push one element onto the prefix.
        prefix.push(99);

        // Because the capacity was preserved, the push reused the existing
        // allocation: post-push capacity is unchanged and still <= original.
        // This is the realloc that `shrink_to_fit` would have forced.
        assert_eq!(
            prefix.capacity(),
            original_capacity,
            "push must reuse the preserved allocation (no realloc)"
        );
        assert!(prefix.capacity() <= original_capacity);

        // Counter-demonstration: had we shrunk the prefix to fit (capacity 8),
        // the same push would have reallocated. Vec doubles on growth, so the
        // post-push capacity (16) ends up LARGER than where a length-8 prefix
        // started -- and we paid a realloc for it.
        let mut shrunk: Vec<u32> = prefix[..8].to_vec();
        shrunk.shrink_to_fit();
        let shrunk_capacity = shrink_then_push_capacity(&mut shrunk);
        assert!(
            shrunk_capacity > 8,
            "shrink-to-fit then push reallocates to a larger capacity"
        );
    }

    /// Helper for the counter-demonstration above: push one element and report
    /// the resulting capacity.
    fn shrink_then_push_capacity(v: &mut Vec<u32>) -> usize {
        v.push(99);
        v.capacity()
    }
}

/// Creates single element [`ListArray`], [`LargeListArray`] and
/// [`FixedSizeListArray`] from other arrays
///
/// For example this builder can convert `[1, 2, 3]` into `[[1, 2, 3]]`
///
/// # Example
/// ```
/// # use std::sync::Arc;
/// # use arrow::array::{Array, ListArray};
/// # use arrow::array::types::Int64Type;
/// # use datafusion_common::utils::SingleRowListArrayBuilder;
/// // Array is [1, 2, 3]
/// let arr = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![
///     Some(1),
///     Some(2),
///     Some(3),
/// ])]);
/// // Wrap as a list array: [[1, 2, 3]]
/// let list_arr = SingleRowListArrayBuilder::new(Arc::new(arr)).build_list_array();
/// assert_eq!(list_arr.len(), 1);
/// ```
#[derive(Debug, Clone)]
pub struct SingleRowListArrayBuilder {
    /// array to be wrapped
    arr: ArrayRef,
    /// Should the resulting array be nullable? Defaults to `true`.
    nullable: bool,
    /// Specify the field name for the resulting array. Defaults to value used in
    /// [`Field::new_list_field`]
    field_name: Option<String>,
    field_metadata: Metadata,
}

impl SingleRowListArrayBuilder {
    /// Create a new instance of [`SingleRowListArrayBuilder`]
    pub fn new(arr: ArrayRef) -> Self {
        Self {
            arr,
            nullable: true,
            field_name: None,
            field_metadata: Metadata::default(),
        }
    }

    /// Set the nullable flag
    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    /// sets the field name for the resulting array
    pub fn with_field_name(mut self, field_name: Option<String>) -> Self {
        self.field_name = field_name;
        self
    }

    /// Copies field name, nullability, and metadata from the specified field
    pub fn with_field(mut self, field: &Field) -> Self {
        self.field_name = Some(field.name().to_owned());
        self.nullable = field.is_nullable();
        self.field_metadata = field.metadata().clone();
        self
    }

    /// Build a single element [`ListArray`]
    pub fn build_list_array(self) -> ListArray {
        let (field, arr) = self.into_field_and_arr();
        let offsets = OffsetBuffer::from_lengths([arr.len()]);
        ListArray::new(field, offsets, arr, None)
    }

    /// Build a single element [`ListArray`] and wrap as [`ScalarValue::List`]
    pub fn build_list_scalar(self) -> ScalarValue {
        ScalarValue::List(Arc::new(self.build_list_array()))
    }

    /// Build a single element [`LargeListArray`]
    pub fn build_large_list_array(self) -> LargeListArray {
        let (field, arr) = self.into_field_and_arr();
        let offsets = OffsetBuffer::from_lengths([arr.len()]);
        LargeListArray::new(field, offsets, arr, None)
    }

    /// Build a single element [`LargeListArray`] and wrap as [`ScalarValue::LargeList`]
    pub fn build_large_list_scalar(self) -> ScalarValue {
        ScalarValue::LargeList(Arc::new(self.build_large_list_array()))
    }

    /// Build a single element [`FixedSizeListArray`]
    pub fn build_fixed_size_list_array(self, list_size: usize) -> FixedSizeListArray {
        let (field, arr) = self.into_field_and_arr();
        FixedSizeListArray::try_new_with_length(field, list_size as i32, arr, None, 1)
            .unwrap()
    }

    /// Build a single element [`FixedSizeListArray`] and wrap as [`ScalarValue::FixedSizeList`]
    pub fn build_fixed_size_list_scalar(self, list_size: usize) -> ScalarValue {
        ScalarValue::FixedSizeList(Arc::new(self.build_fixed_size_list_array(list_size)))
    }

    /// Build a single element [`ListViewArray`]
    pub fn build_list_view_array(self) -> ListViewArray {
        let (field, arr) = self.into_field_and_arr();
        let offsets = ScalarBuffer::from(vec![0]);
        let sizes = ScalarBuffer::from(vec![i32::try_from(arr.len()).expect(
            "Trying to construct a ListView where element length exceeds i32::MAX",
        )]);
        ListViewArray::new(field, offsets, sizes, arr, None)
    }

    /// Build a single element [`ListViewArray`] and wrap as [`ScalarValue::ListView`]
    pub fn build_list_view_scalar(self) -> ScalarValue {
        ScalarValue::ListView(Arc::new(self.build_list_view_array()))
    }

    /// Build a single element [`LargeListViewArray`]
    pub fn build_large_list_view_array(self) -> LargeListViewArray {
        let (field, arr) = self.into_field_and_arr();
        let offsets = ScalarBuffer::from(vec![0]);
        let sizes = ScalarBuffer::from(vec![arr.len() as i64]);
        LargeListViewArray::new(field, offsets, sizes, arr, None)
    }

    /// Build a single element [`LargeListViewArray`] and wrap as [`ScalarValue::LargeListView`]
    pub fn build_large_list_view_scalar(self) -> ScalarValue {
        ScalarValue::LargeListView(Arc::new(self.build_large_list_view_array()))
    }

    /// Helper function: convert this builder into a tuple of field and array
    fn into_field_and_arr(self) -> (Arc<Field>, ArrayRef) {
        let Self {
            arr,
            nullable,
            field_name,
            field_metadata,
        } = self;
        let data_type = arr.data_type().to_owned();
        let field = match field_name {
            Some(name) => Field::new(name, data_type, nullable),
            None => Field::new_list_field(data_type, nullable),
        };
        (Arc::new(field.with_metadata(field_metadata)), arr)
    }
}

/// Wrap arrays into a single element `ListArray`.
///
/// Example:
/// ```
/// use arrow::array::{Int32Array, ListArray, ArrayRef};
/// use arrow::datatypes::{Int32Type, Field};
/// use std::sync::Arc;
///
/// let arr1 = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
/// let arr2 = Arc::new(Int32Array::from(vec![4, 5, 6])) as ArrayRef;
///
/// let list_arr = datafusion_common::utils::arrays_into_list_array([arr1, arr2]).unwrap();
///
/// let expected = ListArray::from_iter_primitive::<Int32Type, _, _>(
///    vec![
///     Some(vec![Some(1), Some(2), Some(3)]),
///     Some(vec![Some(4), Some(5), Some(6)]),
///    ]
/// );
///
/// assert_eq!(list_arr, expected);
/// ```
pub fn arrays_into_list_array(
    arr: impl IntoIterator<Item = ArrayRef>,
) -> Result<ListArray> {
    let arr = arr.into_iter().collect::<Vec<_>>();
    assert_or_internal_err!(!arr.is_empty(), "Cannot wrap empty array into list array");

    let lens = arr.iter().map(|x| x.len()).collect::<Vec<_>>();
    // Assume data type is consistent
    let data_type = arr[0].data_type().to_owned();
    let values = arr.iter().map(|x| x.as_ref()).collect::<Vec<_>>();
    Ok(ListArray::new(
        Arc::new(Field::new_list_field(data_type, true)),
        OffsetBuffer::from_lengths(lens),
        arrow::compute::concat(values.as_slice())?,
        None,
    ))
}

/// Helper function to convert a ListArray into a vector of ArrayRefs.
pub fn list_to_arrays<O: OffsetSizeTrait>(a: &ArrayRef) -> Vec<ArrayRef> {
    a.as_list::<O>().iter().flatten().collect::<Vec<_>>()
}

/// Helper function to convert a FixedSizeListArray into a vector of ArrayRefs.
pub fn fixed_size_list_to_arrays(a: &ArrayRef) -> Vec<ArrayRef> {
    a.as_fixed_size_list().iter().flatten().collect::<Vec<_>>()
}

/// Get the base type of a data type.
///
/// Example
/// ```
/// use arrow::datatypes::{DataType, Field};
/// use datafusion_common::utils::base_type;
/// use std::sync::Arc;
///
/// let data_type =
///     DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true)));
/// assert_eq!(base_type(&data_type), DataType::Int32);
///
/// let data_type = DataType::Int32;
/// assert_eq!(base_type(&data_type), DataType::Int32);
/// ```
pub fn base_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => base_type(field.data_type()),
        _ => data_type.to_owned(),
    }
}

// TODO: Modify this to also allow specifying how listviews should be treated.
//       For example if cast to List (default) or maintain as ListView (requires
//       function to implement support for ListViews)
//       https://github.com/apache/datafusion/issues/21777
/// Information about how to coerce lists.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum ListCoercion {
    /// [`DataType::FixedSizeList`] should be coerced to [`DataType::List`].
    FixedSizedListToList,
}

/// A helper function to coerce base type in List.
///
/// Example
/// ```
/// use arrow::datatypes::{DataType, Field};
/// use datafusion_common::utils::coerced_type_with_base_type_only;
/// use std::sync::Arc;
///
/// let data_type = DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true)));
/// let base_type = DataType::Float64;
/// let coerced_type = coerced_type_with_base_type_only(&data_type, &base_type, None);
/// assert_eq!(coerced_type, DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true))));
/// ```
pub fn coerced_type_with_base_type_only(
    data_type: &DataType,
    base_type: &DataType,
    array_coercion: Option<&ListCoercion>,
) -> DataType {
    match (data_type, array_coercion) {
        (DataType::List(field), _)
        | (DataType::FixedSizeList(field, _), Some(ListCoercion::FixedSizedListToList)) =>
        {
            let field_type = coerced_type_with_base_type_only(
                field.data_type(),
                base_type,
                array_coercion,
            );

            DataType::List(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }
        (DataType::FixedSizeList(field, len), _) => {
            let field_type = coerced_type_with_base_type_only(
                field.data_type(),
                base_type,
                array_coercion,
            );

            DataType::FixedSizeList(
                Arc::new(Field::new(field.name(), field_type, field.is_nullable())),
                *len,
            )
        }
        (DataType::ListView(field), _) => {
            let field_type = coerced_type_with_base_type_only(
                field.data_type(),
                base_type,
                array_coercion,
            );

            DataType::ListView(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }
        (DataType::LargeList(field), _) => {
            let field_type = coerced_type_with_base_type_only(
                field.data_type(),
                base_type,
                array_coercion,
            );

            DataType::LargeList(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }
        (DataType::LargeListView(field), _) => {
            let field_type = coerced_type_with_base_type_only(
                field.data_type(),
                base_type,
                array_coercion,
            );

            DataType::LargeListView(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }

        _ => base_type.clone(),
    }
}

/// Recursively coerce and `FixedSizeList` elements to `List`
pub fn coerced_fixed_size_list_to_list(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) | DataType::FixedSizeList(field, _) => {
            let field_type = coerced_fixed_size_list_to_list(field.data_type());

            DataType::List(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }
        DataType::ListView(field) => {
            let field_type = coerced_fixed_size_list_to_list(field.data_type());

            DataType::ListView(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }
        DataType::LargeList(field) => {
            let field_type = coerced_fixed_size_list_to_list(field.data_type());

            DataType::LargeList(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }
        DataType::LargeListView(field) => {
            let field_type = coerced_fixed_size_list_to_list(field.data_type());

            DataType::LargeListView(Arc::new(Field::new(
                field.name(),
                field_type,
                field.is_nullable(),
            )))
        }

        _ => data_type.clone(),
    }
}

/// Compute the number of dimensions in a list data type.
pub fn list_ndims(data_type: &DataType) -> u64 {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => 1 + list_ndims(field.data_type()),
        _ => 0,
    }
}

/// Adopted from strsim-rs for string similarity metrics
pub mod datafusion_strsim {
    // Source: https://github.com/dguo/strsim-rs/blob/master/src/lib.rs
    // License: https://github.com/dguo/strsim-rs/blob/master/LICENSE
    use std::cmp::min;
    use std::str::Chars;

    struct StringWrapper<'a>(&'a str);

    impl<'b> IntoIterator for &StringWrapper<'b> {
        type Item = char;
        type IntoIter = Chars<'b>;

        fn into_iter(self) -> Self::IntoIter {
            self.0.chars()
        }
    }

    /// Calculates the minimum number of insertions, deletions, and substitutions
    /// required to change one sequence into the other, using a reusable cache buffer.
    ///
    /// This is the generic implementation that works with any iterator types.
    /// The `cache` buffer will be resized as needed and reused across calls.
    fn generic_levenshtein_with_buffer<'a, 'b, Iter1, Iter2, Elem1, Elem2>(
        a: &'a Iter1,
        b: &'b Iter2,
        cache: &mut Vec<usize>,
    ) -> usize
    where
        &'a Iter1: IntoIterator<Item = Elem1>,
        &'b Iter2: IntoIterator<Item = Elem2>,
        Elem1: PartialEq<Elem2>,
    {
        let b_len = b.into_iter().count();

        if a.into_iter().next().is_none() {
            return b_len;
        }

        // Resize cache to fit b_len elements
        cache.clear();
        cache.extend(1..=b_len);

        let mut result = 0;

        for (i, a_elem) in a.into_iter().enumerate() {
            result = i + 1;
            let mut distance_b = i;

            for (j, b_elem) in b.into_iter().enumerate() {
                let cost = usize::from(a_elem != b_elem);
                let distance_a = distance_b + cost;
                distance_b = cache[j];
                result = min(result + 1, min(distance_a, distance_b + 1));
                cache[j] = result;
            }
        }

        result
    }

    /// Calculates the minimum number of insertions, deletions, and substitutions
    /// required to change one sequence into the other.
    fn generic_levenshtein<'a, 'b, Iter1, Iter2, Elem1, Elem2>(
        a: &'a Iter1,
        b: &'b Iter2,
    ) -> usize
    where
        &'a Iter1: IntoIterator<Item = Elem1>,
        &'b Iter2: IntoIterator<Item = Elem2>,
        Elem1: PartialEq<Elem2>,
    {
        let mut cache = Vec::new();
        generic_levenshtein_with_buffer(a, b, &mut cache)
    }

    /// Calculates the minimum number of insertions, deletions, and substitutions
    /// required to change one string into the other.
    ///
    /// ```
    /// use datafusion_common::utils::datafusion_strsim::levenshtein;
    ///
    /// assert_eq!(3, levenshtein("kitten", "sitting"));
    /// ```
    pub fn levenshtein(a: &str, b: &str) -> usize {
        generic_levenshtein(&StringWrapper(a), &StringWrapper(b))
    }

    /// Calculates the Levenshtein distance using a reusable cache buffer.
    /// This avoids allocating a new Vec for each call, improving performance
    /// when computing many distances.
    ///
    /// The `cache` buffer will be resized as needed and reused across calls.
    pub fn levenshtein_with_buffer(a: &str, b: &str, cache: &mut Vec<usize>) -> usize {
        generic_levenshtein_with_buffer(&StringWrapper(a), &StringWrapper(b), cache)
    }

    /// Calculates the normalized Levenshtein distance between two strings.
    /// The normalized distance is a value between 0.0 and 1.0, where 1.0 indicates
    /// that the strings are identical and 0.0 indicates no similarity.
    ///
    /// ```
    /// use datafusion_common::utils::datafusion_strsim::normalized_levenshtein;
    ///
    /// assert!((normalized_levenshtein("kitten", "sitting") - 0.57142).abs() < 0.00001);
    ///
    /// assert!(normalized_levenshtein("", "second").abs() < 0.00001);
    ///
    /// assert!((normalized_levenshtein("kitten", "sitten") - 0.833).abs() < 0.001);
    /// ```
    pub fn normalized_levenshtein(a: &str, b: &str) -> f64 {
        if a.is_empty() && b.is_empty() {
            return 1.0;
        }
        1.0 - (levenshtein(a, b) as f64)
            / (a.chars().count().max(b.chars().count()) as f64)
    }
}

/// Merges collections `first` and `second`, removes duplicates and sorts the
/// result, returning it as a [`Vec`].
pub fn merge_and_order_indices<T: Borrow<usize>, S: Borrow<usize>>(
    first: impl IntoIterator<Item = T>,
    second: impl IntoIterator<Item = S>,
) -> Vec<usize> {
    let mut result: Vec<_> = first
        .into_iter()
        .map(|e| *e.borrow())
        .chain(second.into_iter().map(|e| *e.borrow()))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    result.sort_unstable();
    result
}

/// Calculates the set difference between sequences `first` and `second`,
/// returning the result as a [`Vec`]. Preserves the ordering of `first`.
pub fn set_difference<T: Borrow<usize>, S: Borrow<usize>>(
    first: impl IntoIterator<Item = T>,
    second: impl IntoIterator<Item = S>,
) -> Vec<usize> {
    let set: HashSet<_> = second.into_iter().map(|e| *e.borrow()).collect();
    first
        .into_iter()
        .map(|e| *e.borrow())
        .filter(|e| !set.contains(e))
        .collect()
}

/// Find indices of each element in `targets` inside `items`. If one of the
/// elements is absent in `items`, returns an error.
pub fn find_indices<T: PartialEq, S: Borrow<T>>(
    items: &[T],
    targets: impl IntoIterator<Item = S>,
) -> Result<Vec<usize>> {
    targets
        .into_iter()
        .map(|target| items.iter().position(|e| target.borrow().eq(e)))
        .collect::<Option<_>>()
        .ok_or_else(|| _exec_datafusion_err!("Target not found"))
}

/// Transposes the given vector of vectors.
pub fn transpose<T>(original: Vec<Vec<T>>) -> Vec<Vec<T>> {
    match original.as_slice() {
        [] => vec![],
        [first, ..] => {
            let mut result = (0..first.len())
                .map(|_| Vec::with_capacity(original.len()))
                .collect::<Vec<_>>();
            for row in original {
                for (item, transposed_row) in row.into_iter().zip(&mut result) {
                    transposed_row.push(item);
                }
            }
            result
        }
    }
}

/// Computes the `skip` and `fetch` parameters of a single limit that would be
/// equivalent to two consecutive limits with the given `skip`/`fetch` parameters.
///
/// There are multiple cases to consider:
///
/// # Case 0: Parent and child are disjoint (`child_fetch <= skip`).
///
/// ```text
///   Before merging:
///                     |........skip........|---fetch-->|     Parent limit
///    |...child_skip...|---child_fetch-->|                    Child limit
/// ```
///
///   After merging:
/// ```text
///    |.........(child_skip + skip).........|
/// ```
///
/// # Case 1: Parent is beyond child's range (`skip < child_fetch <= skip + fetch`).
///
///   Before merging:
/// ```text
///                     |...skip...|------------fetch------------>|   Parent limit
///    |...child_skip...|-------------child_fetch------------>|       Child limit
/// ```
///
///   After merging:
/// ```text
///    |....(child_skip + skip)....|---(child_fetch - skip)-->|
/// ```
///
///  # Case 2: Parent is within child's range (`skip + fetch < child_fetch`).
///
///   Before merging:
/// ```text
///                     |...skip...|---fetch-->|                   Parent limit
///    |...child_skip...|-------------child_fetch------------>|    Child limit
/// ```
///
///   After merging:
/// ```text
///    |....(child_skip + skip)....|---fetch-->|
/// ```
pub fn combine_limit(
    parent_skip: usize,
    parent_fetch: Option<usize>,
    child_skip: usize,
    child_fetch: Option<usize>,
) -> (usize, Option<usize>) {
    let combined_skip = child_skip.saturating_add(parent_skip);

    let combined_fetch = match (parent_fetch, child_fetch) {
        (Some(parent_fetch), Some(child_fetch)) => {
            Some(min(parent_fetch, child_fetch.saturating_sub(parent_skip)))
        }
        (Some(parent_fetch), None) => Some(parent_fetch),
        (None, Some(child_fetch)) => Some(child_fetch.saturating_sub(parent_skip)),
        (None, None) => None,
    };

    (combined_skip, combined_fetch)
}

/// Converts a wire integer to `usize`, rejecting out-of-range values.
/// `context` and `field` identify the value in the error message.
pub fn usize_from_wire<T>(value: T, context: &str, field: &str) -> Result<usize>
where
    T: TryInto<usize> + std::fmt::Display + Copy,
{
    value.try_into().map_err(|_| {
        _plan_datafusion_err!(
            "{context}: {field} wire value {value} is out of range for usize"
        )
    })
}

/// Converts a `usize` to a wire integer, rejecting out-of-range values.
pub fn usize_to_wire<T: TryFrom<usize>>(
    value: usize,
    context: &str,
    field: &str,
) -> Result<T> {
    T::try_from(value).map_err(|_| {
        _plan_datafusion_err!(
            "{context}: {field} value {value} is out of range for the plan wire format"
        )
    })
}

/// Returns the estimated number of threads available for parallel execution.
///
/// This is a wrapper around `std::thread::available_parallelism`, providing a default value
/// of `1` if the system's parallelism cannot be determined.
///
/// The result is cached after the first call.
pub fn get_available_parallelism() -> usize {
    static PARALLELISM: LazyLock<usize> = LazyLock::new(|| {
        available_parallelism()
            .unwrap_or(NonZero::new(1).expect("literal value `1` shouldn't be zero"))
            .get()
    });
    *PARALLELISM
}

/// Returns the number of physical CPU cores the process may run on, or
/// [`get_available_parallelism`] when that cannot be determined.
///
/// With simultaneous multithreading (SMT), two partitions running on sibling
/// hardware threads share one core's caches, which slows cache-sensitive
/// operators such as hash aggregation and hash join.
///
/// Physical cores are only counted on Linux, and only when the process is not
/// limited by a CPU quota, as `available_parallelism` then counts the quota
/// rather than the CPUs.
pub(crate) fn get_physical_parallelism() -> usize {
    static PARALLELISM: LazyLock<usize> = LazyLock::new(|| {
        let available = get_available_parallelism();
        match allowed_cpus_and_cores() {
            Some((cpus, cores)) if cpus == available && cores > 0 => cores,
            _ => available,
        }
    });
    *PARALLELISM
}

/// Returns the number of CPUs in this process's affinity mask and the number
/// of distinct physical cores they belong to.
#[cfg(target_os = "linux")]
fn allowed_cpus_and_cores() -> Option<(usize, usize)> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let allowed = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))?;
    let cpus = parse_cpu_list(allowed)?;
    let mut cores = HashSet::new();
    for cpu in &cpus {
        let topology = format!("/sys/devices/system/cpu/cpu{cpu}/topology");
        let read = |name: &str| {
            std::fs::read_to_string(format!("{topology}/{name}"))
                .ok()
                .map(|s| s.trim().to_string())
        };
        cores.insert((read("physical_package_id")?, read("core_id")?));
    }
    Some((cpus.len(), cores.len()))
}

#[cfg(not(target_os = "linux"))]
fn allowed_cpus_and_cores() -> Option<(usize, usize)> {
    None
}

/// Parses a Linux CPU list such as `0-3,8,10-11`.
#[cfg(any(target_os = "linux", test))]
fn parse_cpu_list(list: &str) -> Option<Vec<usize>> {
    let mut cpus = vec![];
    for part in list.trim().split(',') {
        match part.split_once('-') {
            Some((start, end)) => {
                let (start, end): (usize, usize) =
                    (start.parse().ok()?, end.parse().ok()?);
                if start > end {
                    return None;
                }
                cpus.extend(start..=end);
            }
            None => cpus.push(part.parse().ok()?),
        }
    }
    Some(cpus)
}

/// Converts a collection of function arguments into a fixed-size array of length N
/// producing a reasonable error message in case of unexpected number of arguments.
///
/// # Example
/// ```
/// # use datafusion_common::Result;
/// # use datafusion_common::utils::take_function_args;
/// # use datafusion_common::ScalarValue;
/// fn my_function(args: &[ScalarValue]) -> Result<()> {
///     // function expects 2 args, so create a 2-element array
///     let [arg1, arg2] = take_function_args("my_function", args)?;
///     // ... do stuff..
///     Ok(())
/// }
///
/// // Calling the function with 1 argument produces an error:
/// let args = vec![ScalarValue::Int32(Some(10))];
/// let err = my_function(&args).unwrap_err();
/// assert_eq!(
///     err.to_string(),
///     "Execution error: my_function function requires 2 arguments, got 1"
/// );
/// // Calling the function with 2 arguments works great
/// let args = vec![ScalarValue::Int32(Some(10)), ScalarValue::Int32(Some(20))];
/// my_function(&args).unwrap();
/// ```
pub fn take_function_args<const N: usize, T>(
    function_name: &str,
    args: impl IntoIterator<Item = T>,
) -> Result<[T; N]> {
    let args = args.into_iter().collect::<Vec<_>>();
    args.try_into().map_err(|v: Vec<T>| {
        _exec_datafusion_err!(
            "{} function requires {} {}, got {}",
            function_name,
            N,
            if N == 1 { "argument" } else { "arguments" },
            v.len()
        )
    })
}

/// Returns the number of values covered by an offset buffer.
///
/// Slicing a variable-length array narrows its offsets but retains its entire
/// values buffer. Use this span to size output buffers: it counts child elements
/// for lists and bytes for strings/binary arrays, including values in null rows.
/// An empty array still has one offset and therefore a span of zero.
#[inline]
pub fn offset_span_len<O: ArrowNativeType>(offsets: &OffsetBuffer<O>) -> usize {
    offset_span(offsets).1
}

/// Returns the start and length of the values covered by an offset buffer.
///
/// The returned pair can be passed to [`Array::slice`] to select the visible
/// child values of a sliced list or map. For strings/binary arrays, the start
/// and length are measured in bytes. Values in null rows are included.
/// An empty array has a length of zero but may have a nonzero start.
///
/// ```
/// # use arrow::buffer::OffsetBuffer;
/// # use datafusion_common::utils::offset_span;
/// let offsets = OffsetBuffer::new(vec![100_i32, 103, 108].into());
/// assert_eq!(offset_span(&offsets), (100, 8));
/// ```
#[inline]
pub fn offset_span<O: ArrowNativeType>(offsets: &OffsetBuffer<O>) -> (usize, usize) {
    let start = offsets.first().as_usize();
    (start, offsets.last().as_usize() - start)
}

/// Returns the inner values of a list, or an error otherwise
/// For [`ListArray`] and [`LargeListArray`], if it's sliced, it returns a
/// sliced array too. Therefore, too reconstruct a list using it,
/// you must adjust the offsets using [`adjust_offsets_for_slice`]
pub fn list_values(array: &dyn Array) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::List(_) => Ok(sliced_list_values(array.as_list::<i32>())),
        DataType::LargeList(_) => Ok(sliced_list_values(array.as_list::<i64>())),
        DataType::FixedSizeList(_, _) => {
            Ok(Arc::clone(array.as_fixed_size_list().values()))
        }
        other => _exec_err!("expected list, got {other}"),
    }
}

fn sliced_list_values<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> ArrayRef {
    let values = list.values();
    let (start, len) = offset_span(list.offsets());

    if start != 0 || len != values.len() {
        return values.slice(start, len);
    }

    Arc::clone(values)
}

/// If `list` is sliced, returns an adjusted offset buffer so that
/// it points to the sliced portion of the list values, and not the whole list values
pub fn adjust_offsets_for_slice<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
) -> OffsetBuffer<O> {
    let offsets = list.offsets();

    offsets.clone().subtract(offsets[0])
}

/// For lists and large lists, truncates the sublist of null values
/// Otherwise returns an error
pub fn remove_list_null_values(array: &ArrayRef) -> Result<ArrayRef> {
    // todo: handle list view and map
    match array.data_type() {
        DataType::List(_) => Ok(Arc::new(truncate_list_nulls(array.as_list::<i32>())?)),
        DataType::LargeList(_) => {
            Ok(Arc::new(truncate_list_nulls(array.as_list::<i64>())?))
        }
        dt => _exec_err!("expected List or LargeList, got {dt}"),
    }
}

/// Create a new list array where all the nulls point to empty lists
fn truncate_list_nulls<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
) -> Result<GenericListArray<O>> {
    if let Some(nulls) = list.nulls()
        && nulls.null_count() > 0
    {
        let lengths = length(list)?;
        let zero: &dyn Datum = if lengths.data_type() == &DataType::Int32 {
            &Int32Array::new_scalar(0)
        } else {
            &Int64Array::new_scalar(0)
        };

        let (mut valid_or_empty, _nulls) = eq(&lengths, zero)?.into_parts();
        valid_or_empty |= nulls.inner();
        let valid_or_empty = BooleanArray::from(valid_or_empty);

        if valid_or_empty.has_false() {
            let array_data = list.values().to_data();
            let offsets = list.offsets();
            let capacity = offset_span_len(offsets);
            let mut mutable_array_data =
                MutableArrayData::new(vec![&array_data], false, capacity);

            let (valid_or_empty, _nulls) = valid_or_empty.into_parts();

            for (start, end) in valid_or_empty.set_slices() {
                mutable_array_data.try_extend(
                    0,
                    offsets[start].as_usize(),
                    offsets[end].as_usize(),
                )?;
            }

            let lengths = std::iter::zip(offsets.lengths(), nulls)
                .map(|(length, is_valid)| if is_valid { length } else { 0 });

            let offsets = OffsetBuffer::from_lengths(lengths);
            let values = make_array(mutable_array_data.freeze());

            return Ok(GenericListArray::try_new(
                Arc::clone(list.value_field()),
                offsets,
                values,
                list.nulls().cloned(),
            )?);
        }
    }
    Ok(list.clone())
}

/// If `array` is a list or a map, returns a new array of the same length as it's inner values
/// where each value is the 1-based index of the sublist it's contained. Example:
///
/// `[[1], [2, 3], [4, 5, 6]] =>  [1, 2, 2, 3, 3, 3]`
///
/// Otherwise returns an error
pub fn list_values_row_number(array: &dyn Array) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::List(_) => Ok(Arc::new(variable_size_list_values_row_number::<
            Int32Type,
        >(array.as_list().offsets()))),
        DataType::LargeList(_) => Ok(Arc::new(variable_size_list_values_row_number::<
            Int64Type,
        >(array.as_list().offsets()))),
        DataType::ListView(_) => Ok(Arc::new(variable_size_list_values_row_number::<
            Int32Type,
        >(array.as_list_view().offsets()))),
        DataType::LargeListView(_) => {
            Ok(Arc::new(variable_size_list_values_row_number::<Int64Type>(
                array.as_list_view().offsets(),
            )))
        }
        DataType::FixedSizeList(_, _) => {
            let fixed_size_list = array.as_fixed_size_list();

            Ok(Arc::new(fsl_values_row_number(
                fixed_size_list.value_length(),
                fixed_size_list.len(),
            )?))
        }
        DataType::Map(_, _) => Ok(Arc::new(variable_size_list_values_row_number::<
            Int32Type,
        >(array.as_map().offsets()))),
        other => _exec_err!("expected list, got {other}"),
    }
}

/// [0, 2, 2, 5, 6] -> [0, 0, 2, 2, 2, 3]
fn variable_size_list_values_row_number<T: ArrowPrimitiveType>(
    offsets: &[T::Native],
) -> PrimitiveArray<T> {
    let mut rows_number = Vec::with_capacity(
        offsets[offsets.len() - 1].to_usize().unwrap() - offsets[0].to_usize().unwrap(),
    );

    for (i, w) in offsets.windows(2).enumerate() {
        let len = w[1].as_usize() - w[0].as_usize();
        rows_number.extend(repeat_n(T::Native::usize_as(i), len));
    }

    PrimitiveArray::new(rows_number.into(), None)
}

/// (2, 3) -> [0, 0, 1, 1, 2, 2]
fn fsl_values_row_number(list_size: i32, array_len: usize) -> Result<Int32Array> {
    let list_size = list_size.to_usize().ok_or_else(|| {
        _exec_datafusion_err!("fsl_values_index: invalid list_size {list_size}")
    })?;

    let mut rows_number = Vec::with_capacity(list_size * array_len);

    for i in 0..array_len {
        rows_number.extend(repeat_n(i as i32, list_size));
    }

    Ok(PrimitiveArray::new(rows_number.into(), None))
}

/// Replace `-0.0` with `+0.0` in any `Float16`, `Float32`, or `Float64` array.
#[deprecated(
    since = "56.0.0",
    note = "use `datafusion_common::float_semantics::normalize` instead"
)]
pub fn normalize_float_zero(array: &ArrayRef) -> ArrayRef {
    crate::float_semantics::normalize(Arc::clone(array))
}

pub use crate::float_semantics::has_float_leaf;

/// Replace `-0.0` with `+0.0` in `Float16`, `Float32`, or `Float64` scalar
/// values.
#[deprecated(since = "56.0.0", note = "use `ScalarValue::normalize` instead")]
pub fn normalize_float_zero_scalar(scalar: ScalarValue) -> ScalarValue {
    scalar.normalize()
}

/// Apply a struct's nulls to one of its fields.
///
/// Arrays with validity bitmaps share their value buffers; unions and
/// run-end encoded arrays are rebuilt.
pub fn apply_parent_nulls(
    col: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let Some(parent_nulls) = parent_nulls else {
        // If there are no parent nulls to apply, we can just return
        return Ok(Arc::clone(col));
    };

    // NullArray is already entirely null and cannot have a validity bitmap.
    // If we have 0 parent nulls, we can also avoid extra work.
    if col.data_type().is_null() || parent_nulls.null_count() == 0 {
        return Ok(Arc::clone(col));
    }

    if layout(col.data_type()).can_contain_null_mask {
        // `nullif` marks a row null where the mask is true and keeps the
        // field's own nulls. Only the validity bitmap is rebuilt; the value
        // buffers and child arrays are shared with `col`.
        let null_parents = BooleanArray::new(!parent_nulls.inner(), None);
        return Ok(nullif(col.as_ref(), &null_parents)?);
    }

    // Unions and run-end encoded arrays have no validity bitmap of their own
    // and represent nulls in their children. Rebuild the array so null parents
    // become null values in those children.
    let data = col.to_data();
    let mut mutable = MutableArrayData::new(vec![&data], true, data.len());
    let mut end = 0;
    for (start, valid_end) in parent_nulls.valid_slices() {
        mutable.try_extend_nulls(start - end)?;
        mutable.try_extend(0, start, valid_end)?;
        end = valid_end;
    }
    mutable.try_extend_nulls(data.len() - end)?;

    Ok(make_array(mutable.freeze()))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::ScalarValue::Null;
    use arrow::{
        array::{Float64Array, Int32Array, NullArray, StringArray},
        datatypes::{Int8Type, Int32Type, UInt8Type},
    };
    #[cfg(feature = "sql")]
    use sqlparser::ast::Ident;

    #[test]
    fn test_list_scalar_cast_preserves_target_element_metadata() -> Result<()> {
        let input =
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)])]);
        let item = Field::new("item", DataType::Int32, true)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())]));
        let target = DataType::List(Arc::new(item));

        let casted = ScalarValue::List(Arc::new(input)).cast_to(&target)?;
        assert_eq!(casted.data_type(), target);
        assert_eq!(casted.to_array_of_size(2)?.data_type(), &target);
        Ok(())
    }

    #[test]
    fn test_apply_parent_nulls_sliced() -> Result<()> {
        let child = Arc::new(
            Int32Array::from(vec![Some(1), None, Some(3), Some(4), Some(5)]).slice(1, 3),
        ) as ArrayRef;
        let parent_nulls =
            NullBuffer::from(vec![true, true, true, false, true]).slice(1, 3);
        let result = apply_parent_nulls(&child, Some(&parent_nulls))?;
        assert_eq!(
            result.as_ref(),
            &Int32Array::from(vec![None, Some(3), None])
        );
        assert!(result.to_data().buffers()[0].ptr_eq(&child.to_data().buffers()[0]));
        Ok(())
    }

    #[test]
    fn test_apply_parent_nulls_noop() -> Result<()> {
        let child = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef;
        for parent_nulls in [None, Some(NullBuffer::new_valid(3))] {
            assert!(Arc::ptr_eq(
                &apply_parent_nulls(&child, parent_nulls.as_ref())?,
                &child,
            ));
        }
        let child = Arc::new(NullArray::new(3)) as ArrayRef;
        assert!(Arc::ptr_eq(
            &apply_parent_nulls(&child, Some(&NullBuffer::new_null(3)))?,
            &child,
        ));
        let empty = child.slice(0, 0);
        assert!(Arc::ptr_eq(
            &apply_parent_nulls(&empty, Some(&NullBuffer::new_valid(0)))?,
            &empty,
        ));
        Ok(())
    }

    #[test]
    fn test_offset_span() {
        let offsets = OffsetBuffer::new(vec![0_i32, 5, 8, 8, 12].into());
        assert_eq!(offset_span(&offsets), (0, 12));
        assert_eq!(offset_span(&offsets.slice(1, 2)), (5, 3));
        assert_eq!(offset_span_len(&offsets.slice(1, 2)), 3);
        assert_eq!(offset_span(&offsets.slice(2, 1)), (8, 0));
        assert_eq!(offset_span(&offsets.slice(4, 0)), (12, 0));
        assert_eq!(offset_span(&OffsetBuffer::<i64>::new_empty()), (0, 0));
        let large = OffsetBuffer::new(vec![i64::MAX - 10, i64::MAX].into());
        assert_eq!(offset_span(&large), ((i64::MAX - 10) as usize, 10));
    }

    #[test]
    fn test_usize_wire_conversions() {
        assert_eq!(usize_from_wire(42_u64, "SomeExec", "fetch").unwrap(), 42);
        let err = usize_from_wire(-1_i64, "SomeExec", "skip").unwrap_err();
        assert_eq!(
            err.strip_backtrace(),
            "Error during planning: SomeExec: skip wire value -1 is out of range for usize"
        );

        assert_eq!(usize_to_wire::<u32>(42, "SomeExec", "fetch").unwrap(), 42);
        let err = usize_to_wire::<u8>(256, "SomeExec", "fetch").unwrap_err();
        assert_eq!(
            err.strip_backtrace(),
            "Error during planning: SomeExec: fetch value 256 is out of range for the plan wire format"
        );

        let max = usize_from_wire(u64::MAX, "SomeExec", "fetch");
        if usize::BITS >= u64::BITS {
            assert_eq!(max.unwrap(), usize::MAX);
        } else {
            assert!(max.is_err());
        }
    }

    #[test]
    fn test_bisect_linear_left_and_right() -> Result<()> {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Float64Array::from(vec![5.0, 7.0, 8.0, 9., 10.])),
            Arc::new(Float64Array::from(vec![2.0, 3.0, 3.0, 4.0, 5.0])),
            Arc::new(Float64Array::from(vec![5.0, 7.0, 8.0, 10., 11.0])),
            Arc::new(Float64Array::from(vec![15.0, 13.0, 8.0, 5., 0.0])),
        ];
        let search_tuple: Vec<ScalarValue> = vec![
            ScalarValue::Float64(Some(8.0)),
            ScalarValue::Float64(Some(3.0)),
            ScalarValue::Float64(Some(8.0)),
            ScalarValue::Float64(Some(8.0)),
        ];
        let ords = [
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            SortOptions {
                descending: true,
                nulls_first: true,
            },
        ];
        let res = bisect::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 2);
        let res = bisect::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 3);
        let res = linear_search::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 2);
        let res = linear_search::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 3);
        Ok(())
    }

    #[test]
    fn vector_ord() {
        assert!(vec![1, 0, 0, 0, 0, 0, 0, 1] < vec![1, 0, 0, 0, 0, 0, 0, 2]);
        assert!(vec![1, 0, 0, 0, 0, 0, 1, 1] > vec![1, 0, 0, 0, 0, 0, 0, 2]);
        assert!(
            vec![
                ScalarValue::Int32(Some(2)),
                Null,
                ScalarValue::Int32(Some(0)),
            ] < vec![
                ScalarValue::Int32(Some(2)),
                Null,
                ScalarValue::Int32(Some(1)),
            ]
        );
        assert!(
            vec![
                ScalarValue::Int32(Some(2)),
                ScalarValue::Int32(None),
                ScalarValue::Int32(Some(0)),
            ] < vec![
                ScalarValue::Int32(Some(2)),
                ScalarValue::Int32(None),
                ScalarValue::Int32(Some(1)),
            ]
        );
    }

    #[test]
    fn ord_same_type() {
        assert!((ScalarValue::Int32(Some(2)) < ScalarValue::Int32(Some(3))));
    }

    #[test]
    fn test_bisect_linear_left_and_right_diff_sort() -> Result<()> {
        // Descending, left
        let arrays: Vec<ArrayRef> =
            vec![Arc::new(Float64Array::from(vec![4.0, 3.0, 2.0, 1.0, 0.0]))];
        let search_tuple: Vec<ScalarValue> = vec![ScalarValue::Float64(Some(4.0))];
        let ords = [SortOptions {
            descending: true,
            nulls_first: true,
        }];
        let res = bisect::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 0);
        let res = linear_search::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 0);

        // Descending, right
        let arrays: Vec<ArrayRef> =
            vec![Arc::new(Float64Array::from(vec![4.0, 3.0, 2.0, 1.0, 0.0]))];
        let search_tuple: Vec<ScalarValue> = vec![ScalarValue::Float64(Some(4.0))];
        let ords = [SortOptions {
            descending: true,
            nulls_first: true,
        }];
        let res = bisect::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 1);
        let res = linear_search::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 1);

        // Ascending, left
        let arrays: Vec<ArrayRef> =
            vec![Arc::new(Float64Array::from(vec![5.0, 7.0, 8.0, 9., 10.]))];
        let search_tuple: Vec<ScalarValue> = vec![ScalarValue::Float64(Some(7.0))];
        let ords = [SortOptions {
            descending: false,
            nulls_first: true,
        }];
        let res = bisect::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 1);
        let res = linear_search::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 1);

        // Ascending, right
        let arrays: Vec<ArrayRef> =
            vec![Arc::new(Float64Array::from(vec![5.0, 7.0, 8.0, 9., 10.]))];
        let search_tuple: Vec<ScalarValue> = vec![ScalarValue::Float64(Some(7.0))];
        let ords = [SortOptions {
            descending: false,
            nulls_first: true,
        }];
        let res = bisect::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 2);
        let res = linear_search::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 2);

        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Float64Array::from(vec![5.0, 7.0, 8.0, 8.0, 9., 10.])),
            Arc::new(Float64Array::from(vec![10.0, 9.0, 8.0, 7.5, 7., 6.])),
        ];
        let search_tuple: Vec<ScalarValue> = vec![
            ScalarValue::Float64(Some(8.0)),
            ScalarValue::Float64(Some(8.0)),
        ];
        let ords = [
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            SortOptions {
                descending: true,
                nulls_first: true,
            },
        ];
        let res = bisect::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 3);
        let res = linear_search::<false>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 3);

        let res = bisect::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 2);
        let res = linear_search::<true>(&arrays, &search_tuple, &ords)?;
        assert_eq!(res, 2);
        Ok(())
    }

    #[test]
    fn test_evaluate_partition_ranges() -> Result<()> {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Float64Array::from(vec![1.0, 1.0, 1.0, 2.0, 2.0, 2.0])),
            Arc::new(Float64Array::from(vec![4.0, 4.0, 3.0, 2.0, 1.0, 1.0])),
        ];
        let n_row = arrays[0].len();
        let options: Vec<SortOptions> = vec![
            SortOptions {
                descending: false,
                nulls_first: false,
            },
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        ];
        let sort_columns = arrays
            .into_iter()
            .zip(options)
            .map(|(values, options)| SortColumn {
                values,
                options: Some(options),
            })
            .collect::<Vec<_>>();
        let ranges = evaluate_partition_ranges(n_row, &sort_columns)?;
        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges[0], Range { start: 0, end: 2 });
        assert_eq!(ranges[1], Range { start: 2, end: 3 });
        assert_eq!(ranges[2], Range { start: 3, end: 4 });
        assert_eq!(ranges[3], Range { start: 4, end: 6 });
        Ok(())
    }

    #[cfg(feature = "sql")]
    #[test]
    fn test_quote_identifier() -> Result<()> {
        let cases = vec![
            ("foo", r#"foo"#),
            ("_foo", r#"_foo"#),
            ("foo_bar", r#"foo_bar"#),
            ("foo-bar", r#""foo-bar""#),
            // name itself has a period, needs to be quoted
            ("foo.bar", r#""foo.bar""#),
            ("Foo", r#""Foo""#),
            ("Foo.Bar", r#""Foo.Bar""#),
            // name starting with a number needs to be quoted
            ("test1", r#"test1"#),
            ("1test", r#""1test""#),
        ];

        for (identifier, quoted_identifier) in cases {
            println!("input: \n{identifier}\nquoted_identifier:\n{quoted_identifier}");

            assert_eq!(quote_identifier(identifier), quoted_identifier);

            // When parsing the quoted identifier, it should be a
            // a single identifier without normalization, and not in multiple parts
            let quote_style = if quoted_identifier.starts_with('"') {
                Some('"')
            } else {
                None
            };

            let expected_parsed = vec![Ident {
                value: identifier.to_string(),
                quote_style,
                span: sqlparser::tokenizer::Span::empty(),
            }];

            assert_eq!(
                parse_identifiers(quoted_identifier).unwrap(),
                expected_parsed
            );
        }

        Ok(())
    }

    #[test]
    fn test_get_at_indices() -> Result<()> {
        let in_vec = vec![1, 2, 3, 4, 5, 6, 7];
        assert_eq!(get_at_indices(&in_vec, [0, 2])?, vec![1, 3]);
        assert_eq!(get_at_indices(&in_vec, [4, 2])?, vec![5, 3]);
        // 7 is outside the range
        assert!(get_at_indices(&in_vec, [7]).is_err());
        Ok(())
    }

    #[test]
    fn test_longest_consecutive_prefix() {
        assert_eq!(longest_consecutive_prefix([0, 3, 4]), 1);
        assert_eq!(longest_consecutive_prefix([0, 1, 3, 4]), 2);
        assert_eq!(longest_consecutive_prefix([0, 1, 2, 3, 4]), 5);
        assert_eq!(longest_consecutive_prefix([1, 2, 3, 4]), 0);
    }

    #[test]
    fn test_merge_and_order_indices() {
        assert_eq!(
            merge_and_order_indices([0, 3, 4], [1, 3, 5]),
            vec![0, 1, 3, 4, 5]
        );
        // Result should be ordered, even if inputs are not
        assert_eq!(
            merge_and_order_indices([3, 0, 4], [5, 1, 3]),
            vec![0, 1, 3, 4, 5]
        );
    }

    #[test]
    fn test_set_difference() {
        assert_eq!(set_difference([0, 3, 4], [1, 2]), vec![0, 3, 4]);
        assert_eq!(set_difference([0, 3, 4], [1, 2, 4]), vec![0, 3]);
        // return value should have same ordering with the in1
        assert_eq!(set_difference([3, 4, 0], [1, 2, 4]), vec![3, 0]);
        assert_eq!(set_difference([0, 3, 4], [4, 1, 2]), vec![0, 3]);
        assert_eq!(set_difference([3, 4, 0], [4, 1, 2]), vec![3, 0]);
    }

    #[test]
    fn test_find_indices() -> Result<()> {
        assert_eq!(find_indices(&[0, 3, 4], [0, 3, 4])?, vec![0, 1, 2]);
        assert_eq!(find_indices(&[0, 3, 4], [0, 4, 3])?, vec![0, 2, 1]);
        assert_eq!(find_indices(&[3, 0, 4], [0, 3])?, vec![1, 0]);
        assert!(find_indices(&[0, 3], [0, 3, 4]).is_err());
        assert!(find_indices(&[0, 3, 4], [0, 2]).is_err());
        Ok(())
    }

    #[test]
    fn test_transpose() -> Result<()> {
        let in_data = vec![vec![1, 2, 3], vec![4, 5, 6]];
        let transposed = transpose(in_data);
        let expected = vec![vec![1, 4], vec![2, 5], vec![3, 6]];
        assert_eq!(expected, transposed);
        Ok(())
    }

    #[test]
    fn test_sliced_list_values() {
        let data = vec![
            Some(vec![Some(0), Some(1), Some(2)]),
            None,
            Some(vec![Some(3), None, Some(5)]),
            Some(vec![Some(6), Some(7)]),
        ];

        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(data);

        assert_eq!(
            sliced_list_values(&list).as_primitive(),
            &Int32Array::from(vec![
                Some(0),
                Some(1),
                Some(2),
                Some(3),
                None,
                Some(5),
                Some(6),
                Some(7)
            ])
        );

        assert_eq!(
            sliced_list_values(&list.slice(0, 1)).as_primitive(),
            &Int32Array::from(vec![Some(0), Some(1), Some(2)])
        );

        assert_eq!(
            sliced_list_values(&list.slice(2, 1)).as_primitive(),
            &Int32Array::from(vec![Some(3), None, Some(5)])
        );

        assert_eq!(
            sliced_list_values(&list.slice(3, 1)).as_primitive(),
            &Int32Array::from(vec![Some(6), Some(7)])
        );

        assert!(sliced_list_values(&list.slice(0, 0)).is_empty());
        assert!(sliced_list_values(&list.slice(1, 0)).is_empty());
        assert!(sliced_list_values(&list.slice(3, 0)).is_empty());
    }

    #[test]
    fn test_adjust_offsets() {
        let data = vec![
            Some(vec![Some(0), Some(1), Some(2)]),
            None,
            Some(vec![Some(3), None, Some(5)]),
            Some(vec![Some(6), Some(7)]),
        ];
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(data);

        assert_eq!(
            adjust_offsets_for_slice(&list),
            OffsetBuffer::from_lengths([3, 0, 3, 2])
        );

        assert_eq!(
            adjust_offsets_for_slice(&list.slice(0, 1)),
            OffsetBuffer::from_lengths([3])
        );

        assert_eq!(
            adjust_offsets_for_slice(&list.slice(1, 2)),
            OffsetBuffer::from_lengths([0, 3])
        );

        assert_eq!(
            adjust_offsets_for_slice(&list.slice(1, 3)),
            OffsetBuffer::from_lengths([0, 3, 2])
        );

        assert_eq!(
            adjust_offsets_for_slice(&list.slice(0, 0)),
            OffsetBuffer::from_lengths([])
        );

        assert_eq!(
            adjust_offsets_for_slice(&list.slice(1, 0)),
            OffsetBuffer::from_lengths([])
        );

        assert_eq!(
            adjust_offsets_for_slice(&list.slice(3, 0)),
            OffsetBuffer::from_lengths([])
        );
    }

    fn create_i32_list(
        values: impl Into<Int32Array>,
        offsets: OffsetBuffer<i32>,
        nulls: Option<NullBuffer>,
    ) -> ListArray {
        let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));

        ListArray::new(list_field, offsets, Arc::new(values.into()), nulls)
    }

    #[test]
    fn test_remove_list_null_values_list() {
        let list = Arc::new(create_i32_list(
            vec![100, 20, 10, 0, 0, 0, 0, 1, 50],
            OffsetBuffer::<i32>::from_lengths(vec![3, 4, 0, 2, 0]),
            Some(NullBuffer::from(vec![true, false, false, true, false])),
        )) as ArrayRef;

        let res = remove_list_null_values(&list).unwrap();
        let res = res.as_list::<i32>();

        let expected = Arc::new(create_i32_list(
            vec![100, 20, 10, 1, 50],
            OffsetBuffer::<i32>::from_lengths(vec![3, 0, 0, 2, 0]),
            Some(NullBuffer::from(vec![true, false, false, true, false])),
        )) as ArrayRef;
        let expected = expected.as_list::<i32>();

        assert_eq!(res, expected);
        // check above skips inner value of nulls
        assert_eq!(res.values(), expected.values());
        assert_eq!(res.offsets(), expected.offsets());
    }

    #[test]
    fn test_list_array_values_row_number() {
        assert_eq!(
            variable_size_list_values_row_number::<Int32Type>(
                &OffsetBuffer::from_lengths([1, 3, 0, 2,])
            ),
            Int32Array::from(vec![0, 1, 1, 1, 3, 3])
        );

        assert_eq!(
            variable_size_list_values_row_number::<Int32Type>(
                &OffsetBuffer::from_lengths([])
            ),
            Int32Array::new_null(0)
        );

        assert_eq!(
            variable_size_list_values_row_number::<Int32Type>(
                &OffsetBuffer::from_lengths([0])
            ),
            Int32Array::new_null(0)
        );

        assert_eq!(
            variable_size_list_values_row_number::<Int32Type>(
                &OffsetBuffer::from_lengths([0, 0])
            ),
            Int32Array::new_null(0)
        );

        assert_eq!(
            variable_size_list_values_row_number::<Int32Type>(
                &OffsetBuffer::from_lengths([1])
            ),
            Int32Array::from(vec![0])
        );

        assert_eq!(
            variable_size_list_values_row_number::<Int32Type>(
                &OffsetBuffer::from_lengths([2])
            ),
            Int32Array::from(vec![0, 0])
        );
    }

    #[test]
    fn test_fsl_values_row_number() {
        assert_eq!(
            fsl_values_row_number(2, 3).unwrap(),
            Int32Array::from(vec![0, 0, 1, 1, 2, 2])
        );

        assert_eq!(
            fsl_values_row_number(1, 3).unwrap(),
            Int32Array::from(vec![0, 1, 2])
        );

        assert_eq!(
            fsl_values_row_number(2, 1).unwrap(),
            Int32Array::from(vec![0, 0])
        );

        assert_eq!(
            fsl_values_row_number(2, 0).unwrap(),
            Int32Array::new_null(0),
        );

        assert_eq!(
            fsl_values_row_number(0, 2).unwrap(),
            Int32Array::new_null(0),
        );

        assert_eq!(
            fsl_values_row_number(0, 0).unwrap(),
            Int32Array::new_null(0),
        );

        fsl_values_row_number(-1, 2).unwrap_err();
        fsl_values_row_number(-1, 0).unwrap_err();
    }

    #[test]
    fn map_dictionary_values_bounds_values_per_row() -> Result<()> {
        let strings = (0..100)
            .map(|i| (i % 5 != 1).then(|| "x".repeat(i)))
            .collect::<Vec<_>>();
        let dict: DictionaryArray<Int32Type> =
            strings.iter().map(|s| s.as_deref()).collect();
        let dict: ArrayRef = Arc::new(dict);
        for (offset, len) in [(0, 100), (1, 1), (6, 1), (2, 1)] {
            let slice = dict.slice(offset, len);
            let mut seen = 0;
            let mapped = map_dictionary_values(&slice, |values| {
                seen = values.len();
                Ok(length(values)?)
            })?;
            assert!(
                seen <= MAX_DICTIONARY_VALUES_PER_ROW * len,
                "{seen} values for {len} rows"
            );
            let expected = length(&arrow::compute::cast(&slice, &DataType::Utf8)?)?;
            assert_eq!(&arrow::compute::cast(&mapped, &DataType::Int32)?, &expected);
        }
        Ok(())
    }

    #[test]
    fn map_dictionary_values_fails_only_on_referenced_values() -> Result<()> {
        let calls = Cell::new(0);
        let fail_on_bad = |values: &ArrayRef| {
            calls.set(calls.get() + 1);
            if values.as_string::<i32>().iter().any(|v| v == Some("bad")) {
                return _exec_err!("bad value");
            }
            Ok(length(values)?)
        };
        let values: ArrayRef =
            Arc::new(StringArray::from(vec!["ok", "bad", "fine", "bad"]));

        // "bad" at 1 is behind null keys only, and at 3 has no key. There are
        // more rows than Int8 keys can index, so the retry can't give each row
        // its own key.
        let keys = (0..200)
            .map(|i| [1, 0, 2][i % 3])
            .collect::<ScalarBuffer<i8>>();
        let nulls = NullBuffer::from_iter((0..200).map(|i| i % 3 != 0));
        let keys = PrimitiveArray::<Int8Type>::new(keys, Some(nulls));
        let dict: ArrayRef =
            Arc::new(DictionaryArray::try_new(keys, Arc::clone(&values))?);
        let mapped = map_dictionary_values(&dict, fail_on_bad)?;
        assert_eq!(
            mapped.data_type(),
            &DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32))
        );
        let expected = length(&arrow::compute::cast(&dict, &DataType::Utf8)?)?;
        assert_eq!(&arrow::compute::cast(&mapped, &DataType::Int32)?, &expected);
        assert_eq!(calls.get(), 2);

        // A row references "bad", so `f` must still fail, without a retry when
        // every value is referenced
        calls.set(0);
        let keys = PrimitiveArray::<Int8Type>::from(vec![0, 1, 2, 3]);
        let dict: ArrayRef = Arc::new(DictionaryArray::try_new(keys, values)?);
        map_dictionary_values(&dict, fail_on_bad).unwrap_err();
        assert_eq!(calls.get(), 1);
        Ok(())
    }

    #[test]
    fn map_dictionary_values_runs_on_each_referenced_value_once() -> Result<()> {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..1000).map(|i| "x".repeat(i % 7)),
        ));
        let keys = Int32Array::from(vec![
            Some(7),
            Some(900),
            None,
            Some(7),
            Some(42),
            Some(900),
            Some(7),
            None,
        ]);
        let dict: ArrayRef = Arc::new(DictionaryArray::try_new(keys, values)?);
        let mut seen = 0;
        let mapped = map_dictionary_values(&dict, |values| {
            seen = values.len();
            Ok(length(values)?)
        })?;
        assert_eq!(seen, 3);
        let expected = length(&arrow::compute::cast(&dict, &DataType::Utf8)?)?;
        assert_eq!(&arrow::compute::cast(&mapped, &DataType::Int32)?, &expected);

        // No row references a value
        let all_null = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![None; 8]),
            Arc::clone(dict.as_any_dictionary().values()),
        )) as ArrayRef;
        let mapped = map_dictionary_values(&all_null, |values| {
            seen = values.len();
            Ok(length(values)?)
        })?;
        assert_eq!(seen, 0);
        assert_eq!(mapped.null_count(), 8);
        Ok(())
    }

    // Arrow doesn't require the key type to be able to index every value, so
    // the row count can exceed what the key type holds.
    #[test]
    fn map_dictionary_values_with_more_rows_than_the_key_type_holds() -> Result<()> {
        fn check<K: ArrowDictionaryKeyType>(distinct_keys: usize) -> Result<()> {
            let values: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..20_000).map(|i| format!("v{i}")),
            ));
            let keys: ScalarBuffer<K::Native> = (0..300)
                .map(|i| K::Native::usize_as(i % distinct_keys))
                .collect();
            let keys = PrimitiveArray::<K>::new(keys, None);
            let dict: ArrayRef = Arc::new(DictionaryArray::try_new(keys, values)?);
            let mapped = map_dictionary_values(&dict, |values| Ok(Arc::clone(values)))?;
            assert_eq!(
                &arrow::compute::cast(&mapped, &DataType::Utf8)?,
                &arrow::compute::cast(&dict, &DataType::Utf8)?,
            );
            Ok(())
        }
        check::<UInt8Type>(250)?;
        check::<Int8Type>(120)
    }

    #[test]
    fn map_dictionary_values_does_not_copy_a_value_per_row() -> Result<()> {
        // 64 copies of this value wouldn't fit in `i32` offsets
        const LONG: usize = 34 * 1024 * 1024;
        let long = "x".repeat(LONG);
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..5000).map(|i| if i == 0 { long.as_str() } else { "short" }),
        ));
        let dict: ArrayRef = Arc::new(DictionaryArray::try_new(
            Int32Array::from(vec![0; 64]),
            values,
        )?);
        let mapped = map_dictionary_values(&dict, |values| Ok(length(values)?))?;
        assert_eq!(
            arrow::compute::cast(&mapped, &DataType::Int32)?
                .as_primitive::<Int32Type>()
                .values(),
            &[LONG as i32; 64]
        );
        Ok(())
    }

    #[test]
    fn test_parse_cpu_list() {
        assert_eq!(parse_cpu_list("0"), Some(vec![0]));
        assert_eq!(parse_cpu_list("0-3\n"), Some(vec![0, 1, 2, 3]));
        assert_eq!(parse_cpu_list("0,16"), Some(vec![0, 16]));
        assert_eq!(parse_cpu_list("0-1,8,10-11"), Some(vec![0, 1, 8, 10, 11]));
        assert_eq!(parse_cpu_list(""), None);
        assert_eq!(parse_cpu_list("3-1"), None);
        assert_eq!(parse_cpu_list("a"), None);
    }

    #[test]
    fn test_physical_parallelism() {
        let physical = get_physical_parallelism();
        assert!(physical >= 1);
        assert!(physical <= get_available_parallelism());
    }
}
