// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Sort-Merge Join execution
//!
//! This module implements the Sort-Merge Join operator as an async
//! generator running a merge scan: it drives two sorted input streams (the
//! *streamed* side and the *buffered* side), compares join keys, and
//! produces joined `RecordBatch`es.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::mem::{size_of, take};
use std::ops::Range;
use std::sync::Arc;

use crate::joins::sort_merge_join::filter::{
    FilterMetadata, filter_record_batch_by_join_type, get_corrected_filter_mask,
    get_filter_columns, needs_deferred_filtering,
};
use crate::joins::sort_merge_join::metrics::SortMergeJoinMetrics;
use crate::joins::utils::{
    ColumnIndex, JoinFilter, JoinKeyComparator, boolean_mask_from_filter,
};
use crate::metrics::Time;
use crate::spill::spill_manager::SpillManager;
use crate::stream::{EmptyRecordBatchStream, ObservedStream, RecordBatchStreamAdapter};
use crate::{PhysicalExpr, SendableRecordBatchStream};

use arrow::array::types::{
    BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, UInt64Type, Utf8Type,
};
use arrow::array::*;
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::{
    self, BatchCoalescer, FilterBuilder, FilterPredicate, SortOptions, concat_batches,
    filter_record_batch, interleave,
};
use arrow::datatypes::ArrowNativeType;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::RecordBatchOptions;
use datafusion_common::cast::{as_boolean_array, as_uint64_array};
use datafusion_common::instant::Instant;
use datafusion_common::{
    DataFusionError, JoinSide, JoinType, NullEquality, Result, exec_err,
    internal_datafusion_err, internal_err,
};
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_execution::{SpillFile, TryEmitter, async_try_stream};
use datafusion_physical_expr_common::physical_expr::PhysicalExprRef;

use futures::StreamExt;

/// A streamed row paired with `len` consecutive rows of one buffered batch,
/// from `buffered_row` on. A streamed row that no buffered row matches makes a
/// single null-joined pair, which has no `buffered_batch`.
///
/// Pairs are recorded as runs and expanded only at the freeze, where a run of
/// buffered rows is copied as a range rather than gathered row by row.
#[derive(Clone, Copy, Debug)]
pub(super) struct PairRun {
    /// The streamed row
    streamed_row: usize,
    /// Index in `buffered_data` of the batch that the buffered rows come from
    buffered_batch: Option<usize>,
    /// The first buffered row, 0 for a null-joined pair
    buffered_row: usize,
    /// The number of pairs
    len: usize,
}

impl PairRun {
    /// Where a run that continues this one starts. Null-joined pairs continue
    /// each other.
    fn buffered_end(&self) -> usize {
        match self.buffered_batch {
            Some(_) => self.buffered_row + self.len,
            None => 0,
        }
    }
}

/// Runs of fewer pairs than this on average are gathered row by row, since
/// copying a range of buffered rows, or repeating a streamed row, costs more per
/// run than gathering its rows. Measured on joins of `Int64` columns, copying
/// breaks even at runs of 12 rows, and earlier with a string column.
const MIN_COPIED_RUN_LEN: usize = 12;

/// What a freeze needs to know about its runs, found in one pass.
struct RunsSummary {
    /// The number of ranges of buffered rows, merging runs that continue each
    /// other (see [`buffered_ranges`])
    num_ranges: usize,
    /// The least and the greatest index of a buffered batch that a run reads
    batches: Option<(usize, usize)>,
    /// Whether a pair has no buffered row
    nulls: bool,
    /// Whether the streamed rows form a range, one per pair
    streamed_range: bool,
}

impl RunsSummary {
    fn new(runs: &[PairRun], num_pairs: usize) -> Self {
        let first_row = runs[0].streamed_row;
        let mut summary = Self {
            num_ranges: 0,
            batches: None,
            nulls: false,
            streamed_range: runs.len() == num_pairs,
        };
        // Where the last range ends, as a batch (`usize::MAX` for null rows) and a
        // row, starting at a position that no run continues.
        let mut range_end = (usize::MAX, usize::MAX);
        let (mut lo, mut hi) = (usize::MAX, 0);
        for (i, run) in runs.iter().enumerate() {
            summary.streamed_range &= run.streamed_row == first_row + i;
            let batch = run.buffered_batch.unwrap_or(usize::MAX);
            summary.num_ranges += usize::from(range_end != (batch, run.buffered_row));
            range_end = (batch, run.buffered_end());
            if batch == usize::MAX {
                summary.nulls = true;
            } else {
                lo = lo.min(batch);
                hi = hi.max(batch);
            }
        }
        summary.batches = (lo <= hi).then_some((lo, hi));
        summary
    }
}

/// Where the streamed rows of a freeze's pairs are.
enum StreamedRows {
    /// A range of rows, one per pair, whose columns are slices
    Range(Range<usize>),
    /// Rows repeated for runs of pairs, each a `(row, count)`, `num_rows` in all
    Repeated {
        repeats: Vec<(usize, usize)>,
        num_rows: usize,
    },
    /// The row of each pair
    Indices(UInt64Array),
}

impl StreamedRows {
    fn new(runs: &[PairRun], num_pairs: usize, summary: &RunsSummary) -> Self {
        if summary.streamed_range {
            let first = runs[0].streamed_row;
            return Self::Range(first..first + num_pairs);
        }
        if num_pairs >= runs.len() * MIN_COPIED_RUN_LEN {
            let mut repeats: Vec<(usize, usize)> = Vec::with_capacity(runs.len());
            for run in runs {
                match repeats.last_mut() {
                    Some((row, count)) if *row == run.streamed_row => *count += run.len,
                    _ => repeats.push((run.streamed_row, run.len)),
                }
            }
            return Self::repeated(repeats, num_pairs);
        }
        let indices: Vec<u64> = if runs.len() == num_pairs {
            runs.iter().map(|run| run.streamed_row as u64).collect()
        } else {
            let mut indices = Vec::with_capacity(num_pairs);
            for run in runs {
                indices.resize(indices.len() + run.len, run.streamed_row as u64);
            }
            indices
        };
        Self::Indices(UInt64Array::new(indices.into(), None))
    }

    /// The rows of `repeats`, which hold `num_rows` rows, repeated, or gathered
    /// row by row when the repeats are short.
    fn repeated(repeats: Vec<(usize, usize)>, num_rows: usize) -> Self {
        let rows = Self::Repeated { repeats, num_rows };
        match &rows {
            Self::Repeated { repeats, .. }
                if num_rows < repeats.len() * MIN_COPIED_RUN_LEN =>
            {
                Self::Indices(rows.indices())
            }
            _ => rows,
        }
    }

    fn is_range(&self) -> bool {
        matches!(self, Self::Range(_))
    }

    /// The rows of the pairs at which `kept` is set. `predicate` is built from
    /// `kept`.
    fn filter(self, predicate: &FilterPredicate, kept: &BooleanArray) -> Result<Self> {
        let indices = match self {
            Self::Range(range) => range_indices(range),
            Self::Repeated { repeats, .. } => {
                let kept = kept.values();
                let mut start = 0;
                let mut kept_repeats = Vec::with_capacity(repeats.len());
                for (row, count) in repeats {
                    let kept_count = kept
                        .inner()
                        .count_set_bits_offset(kept.offset() + start, count);
                    if kept_count > 0 {
                        kept_repeats.push((row, kept_count));
                    }
                    start += count;
                }
                return Ok(Self::repeated(kept_repeats, predicate.count()));
            }
            Self::Indices(indices) => indices,
        };
        Ok(Self::Indices(
            as_uint64_array(&predicate.filter(&indices)?)?.clone(),
        ))
    }

    /// The row of each pair, for the deferred filter's metadata
    fn indices(&self) -> UInt64Array {
        match self {
            Self::Range(range) => range_indices(range.clone()),
            Self::Repeated { repeats, num_rows } => {
                let mut indices = Vec::with_capacity(*num_rows);
                for &(row, count) in repeats {
                    indices.resize(indices.len() + count, row as u64);
                }
                UInt64Array::new(indices.into(), None)
            }
            Self::Indices(indices) => indices.clone(),
        }
    }

    /// The `columns` of `batch` at the rows.
    fn columns(&self, batch: &RecordBatch, columns: &[usize]) -> Result<Vec<ArrayRef>> {
        let arrays = columns.iter().map(|&c| batch.column(c));
        match self {
            Self::Range(range) => {
                Ok(arrays.map(|a| a.slice(range.start, range.len())).collect())
            }
            Self::Repeated { repeats, num_rows } => {
                // Gathered for the columns that cannot be repeated directly
                let mut indices = None;
                arrays
                    .map(|a| {
                        match repeat_primitive_rows(a.as_ref(), repeats, *num_rows) {
                            Some(repeated) => Ok(repeated),
                            None => {
                                let indices =
                                    indices.get_or_insert_with(|| self.indices());
                                Ok(compute::take(a.as_ref(), indices, None)?)
                            }
                        }
                    })
                    .collect()
            }
            Self::Indices(indices) => arrays
                .map(|a| Ok(compute::take(a.as_ref(), indices, None)?))
                .collect(),
        }
    }
}

/// The rows of `array` each repeated, as `(row, count)` runs that hold
/// `num_rows` rows, or `None` unless `array` is a primitive array.
fn repeat_primitive_rows(
    array: &dyn Array,
    repeats: &[(usize, usize)],
    num_rows: usize,
) -> Option<ArrayRef> {
    fn repeat<T: ArrowPrimitiveType>(
        array: &PrimitiveArray<T>,
        repeats: &[(usize, usize)],
        num_rows: usize,
    ) -> ArrayRef {
        let values = array.values();
        let mut repeated = Vec::with_capacity(num_rows);
        for &(row, count) in repeats {
            repeated.resize(repeated.len() + count, values[row]);
        }
        let nulls = array.nulls().filter(|n| n.null_count() > 0).map(|nulls| {
            let mut validity = BooleanBufferBuilder::new(num_rows);
            for &(row, count) in repeats {
                validity.append_n(count, nulls.is_valid(row));
            }
            NullBuffer::new(validity.finish())
        });
        Arc::new(
            PrimitiveArray::<T>::new(repeated.into(), nulls)
                .with_data_type(array.data_type().clone()),
        )
    }
    downcast_primitive_array!(
        array => Some(repeat(array, repeats, num_rows)),
        _ => None
    )
}

/// The indices of the rows of `range`.
fn range_indices(range: Range<usize>) -> UInt64Array {
    UInt64Array::from_iter_values(range.start as u64..range.end as u64)
}

/// Rows of the buffered batches that a freeze copies as a range. A range
/// without a source is null rows.
#[derive(Clone, Copy)]
struct CopiedRange {
    source: Option<usize>,
    start: usize,
    len: usize,
}

/// Where the buffered rows of a freeze's pairs are (see
/// [`MaterializingSortMergeJoinStream::buffered_rows`]).
enum BufferedRows<'a> {
    /// A range of rows of one buffered batch, whose columns are slices
    Range(&'a RecordBatch, Range<usize>),
    /// Ranges of rows of the `batches`, copied in turn
    Ranges {
        batches: Vec<&'a RecordBatch>,
        ranges: Vec<CopiedRange>,
        num_rows: usize,
    },
    /// The rows of one buffered batch at these indices, null where a pair has no
    /// buffered row
    Batch(&'a RecordBatch, UInt64Array),
    /// Rows of several buffered batches, each a `(source, row)` pair for
    /// `interleave`. When `nulls` is set, source 0 is a null row and the batches
    /// follow it.
    Interleaved {
        batches: Vec<&'a RecordBatch>,
        nulls: bool,
        indices: Vec<(usize, usize)>,
    },
    /// Null rows of the buffered schema
    Nulls(&'a Schema, usize),
}

impl BufferedRows<'_> {
    fn is_range(&self) -> bool {
        matches!(self, Self::Range(..))
    }

    /// The rows of the pairs at which `kept` is set. `predicate` is built from
    /// `kept`.
    fn filter(self, predicate: &FilterPredicate, kept: &BooleanArray) -> Result<Self> {
        let num_kept = predicate.count();
        Ok(match self {
            Self::Range(batch, range) => Self::Batch(
                batch,
                as_uint64_array(&predicate.filter(&range_indices(range))?)?.clone(),
            ),
            Self::Ranges {
                batches, ranges, ..
            } => {
                let kept_ranges = filter_ranges(&ranges, kept);
                let nulls = kept_ranges.iter().any(|r| r.source.is_none());
                ranges_or_gathered(batches, kept_ranges, nulls, num_kept)
            }
            Self::Batch(batch, indices) => Self::Batch(
                batch,
                as_uint64_array(&predicate.filter(&indices)?)?.clone(),
            ),
            Self::Interleaved {
                batches,
                nulls,
                indices,
            } => {
                // Copy runs of kept pairs, which is cheap when most are kept.
                let mut kept_indices = Vec::with_capacity(num_kept);
                for (start, end) in kept.values().set_slices() {
                    kept_indices.extend_from_slice(&indices[start..end]);
                }
                Self::Interleaved {
                    batches,
                    nulls,
                    indices: kept_indices,
                }
            }
            Self::Nulls(schema, _) => Self::Nulls(schema, num_kept),
        })
    }

    /// The `columns` of the rows.
    fn columns(&self, columns: &[usize]) -> Result<Vec<ArrayRef>> {
        let (batches, nulls, indices) = match self {
            Self::Range(batch, range) => {
                return Ok(columns
                    .iter()
                    .map(|&c| batch.column(c).slice(range.start, range.len()))
                    .collect());
            }
            Self::Ranges {
                batches,
                ranges,
                num_rows,
            } => {
                // Copying the ranges of several batches would concatenate their
                // dictionaries, which `interleave` merges instead.
                let mut gathered = None;
                return columns
                    .iter()
                    .map(|&c| {
                        if batches.len() > 1
                            && matches!(
                                batches[0].schema_ref().field(c).data_type(),
                                DataType::Dictionary(..)
                            )
                        {
                            let rows = gathered.get_or_insert_with(|| {
                                let nulls = ranges.iter().any(|r| r.source.is_none());
                                gather_ranges(
                                    batches.clone(),
                                    ranges.iter().copied(),
                                    nulls,
                                    *num_rows,
                                )
                            });
                            Ok(rows.columns(&[c])?.remove(0))
                        } else {
                            copy_ranges(batches, c, ranges, *num_rows)
                        }
                    })
                    .collect();
            }
            Self::Batch(batch, indices) => {
                return columns
                    .iter()
                    .map(|&c| Ok(compute::take(batch.column(c), indices, None)?))
                    .collect();
            }
            Self::Nulls(schema, num_rows) => {
                return Ok(create_unmatched_columns(schema, columns, *num_rows));
            }
            Self::Interleaved {
                batches,
                nulls,
                indices,
            } => (batches, *nulls, indices),
        };
        // One single-row null array per selected column, built up front so the
        // per-column `source_arrays` can borrow them.
        let null_arrays = if nulls {
            create_unmatched_columns(&batches[0].schema(), columns, 1)
        } else {
            vec![]
        };
        let mut source_arrays: Vec<&dyn Array> =
            Vec::with_capacity(batches.len() + usize::from(nulls));
        let mut arrays = Vec::with_capacity(columns.len());
        for (position, &column) in columns.iter().enumerate() {
            source_arrays.clear();
            source_arrays.extend(null_arrays.get(position).map(|a| a.as_ref()));
            source_arrays.extend(batches.iter().map(|b| b.column(column).as_ref()));
            arrays.push(interleave(&source_arrays, indices)?);
        }
        Ok(arrays)
    }
}

/// Copies `ranges` of the `column` of `batches` into one array of `num_rows`.
/// Primitive and byte arrays are copied from their buffers, and other types
/// with `MutableArrayData`.
fn copy_ranges(
    batches: &[&RecordBatch],
    column: usize,
    ranges: &[CopiedRange],
    num_rows: usize,
) -> Result<ArrayRef> {
    let arrays: Vec<&ArrayRef> = batches.iter().map(|b| b.column(column)).collect();
    let array = arrays[0];
    downcast_primitive_array!(
        array => Ok(copy_primitive_ranges(array, &arrays, ranges, num_rows)),
        DataType::Utf8 => copy_byte_ranges::<Utf8Type>(&arrays, ranges, num_rows),
        DataType::LargeUtf8 => copy_byte_ranges::<LargeUtf8Type>(&arrays, ranges, num_rows),
        DataType::Binary => copy_byte_ranges::<BinaryType>(&arrays, ranges, num_rows),
        DataType::LargeBinary => {
            copy_byte_ranges::<LargeBinaryType>(&arrays, ranges, num_rows)
        }
        _ => {
            let data: Vec<ArrayData> = arrays.iter().map(|a| a.to_data()).collect();
            let nulls = ranges.iter().any(|r| r.source.is_none());
            let mut copied =
                MutableArrayData::try_new(data.iter().collect(), nulls, num_rows)?;
            for range in ranges {
                match range.source {
                    Some(source) => {
                        copied.try_extend(source, range.start, range.start + range.len)?
                    }
                    None => copied.try_extend_nulls(range.len)?,
                }
            }
            Ok(make_array(copied.freeze()))
        }
    )
}

/// [`copy_ranges`] for the primitive `arrays`, of which `first` is the first.
fn copy_primitive_ranges<T: ArrowPrimitiveType>(
    first: &PrimitiveArray<T>,
    arrays: &[&ArrayRef],
    ranges: &[CopiedRange],
    num_rows: usize,
) -> ArrayRef {
    let arrays: Vec<&PrimitiveArray<T>> =
        arrays.iter().map(|a| a.as_primitive::<T>()).collect();
    let mut values = Vec::with_capacity(num_rows);
    for range in ranges {
        match range.source {
            Some(source) => values.extend_from_slice(
                &arrays[source].values()[range.start..range.start + range.len],
            ),
            None => values.resize(values.len() + range.len, T::Native::default()),
        }
    }
    let nulls: Vec<_> = arrays.iter().map(|a| a.nulls()).collect();
    Arc::new(
        PrimitiveArray::<T>::new(
            values.into(),
            copy_range_nulls(&nulls, ranges, num_rows),
        )
        .with_data_type(first.data_type().clone()),
    )
}

/// [`copy_ranges`] for the byte `arrays`, which copies whole values and rebases
/// their offsets.
fn copy_byte_ranges<T: ByteArrayType>(
    arrays: &[&ArrayRef],
    ranges: &[CopiedRange],
    num_rows: usize,
) -> Result<ArrayRef> {
    let arrays: Vec<&GenericByteArray<T>> =
        arrays.iter().map(|a| a.as_bytes::<T>()).collect();
    let value_offsets = |range: &CopiedRange| {
        range.source.map(|source| {
            &arrays[source].value_offsets()[range.start..=range.start + range.len]
        })
    };
    let num_bytes: usize = ranges
        .iter()
        .filter_map(value_offsets)
        .map(|offsets| (offsets[offsets.len() - 1] - offsets[0]).as_usize())
        .sum();
    if T::Offset::from_usize(num_bytes).is_none() {
        return exec_err!("{num_bytes} bytes overflow the offsets of {}", T::DATA_TYPE);
    }
    let mut values: Vec<u8> = Vec::with_capacity(num_bytes);
    let mut offsets: Vec<T::Offset> = Vec::with_capacity(num_rows + 1);
    offsets.push(T::Offset::default());
    let mut end = T::Offset::default();
    for range in ranges {
        match (range.source, value_offsets(range)) {
            (Some(source), Some(source_offsets)) => {
                let base = source_offsets[0];
                offsets.extend(source_offsets[1..].iter().map(|&o| end + (o - base)));
                let last = source_offsets[range.len];
                values.extend_from_slice(
                    &arrays[source].value_data()[base.as_usize()..last.as_usize()],
                );
                end += last - base;
            }
            _ => offsets.resize(offsets.len() + range.len, end),
        }
    }
    let nulls: Vec<_> = arrays.iter().map(|a| a.nulls()).collect();
    let nulls = copy_range_nulls(&nulls, ranges, num_rows);
    // SAFETY: the offsets start at 0 and grow by the length of each copied
    // value, up to `num_bytes`, which fits the offset type. The values are whole
    // values of arrays of the same type, so they are valid (e.g. UTF-8).
    let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };
    Ok(Arc::new(unsafe {
        GenericByteArray::<T>::new_unchecked(offsets, values.into(), nulls)
    }))
}

/// The validity of the rows of `ranges` from sources with the validity `nulls`,
/// in which a range without a source is null, or `None` if every row is valid.
fn copy_range_nulls(
    nulls: &[Option<&NullBuffer>],
    ranges: &[CopiedRange],
    num_rows: usize,
) -> Option<NullBuffer> {
    let source_nulls = |range: &CopiedRange| range.source.map(|s| nulls[s]);
    if ranges.iter().all(|range| {
        source_nulls(range).is_some_and(|n| n.is_none_or(|n| n.null_count() == 0))
    }) {
        return None;
    }
    let mut validity = BooleanBufferBuilder::new(num_rows);
    for range in ranges {
        match source_nulls(range) {
            None => validity.append_n(range.len, false),
            Some(None) => validity.append_n(range.len, true),
            Some(Some(source)) => {
                let bits = source.inner();
                let start = bits.offset() + range.start;
                validity.append_packed_range(start..start + range.len, bits.values());
            }
        }
    }
    Some(NullBuffer::new(validity.finish()))
}

/// The rows of `ranges` at which `mask` is set, as ranges.
fn filter_ranges(ranges: &[CopiedRange], mask: &BooleanArray) -> Vec<CopiedRange> {
    let mut kept = Vec::new();
    let mut ranges = ranges.iter();
    let (mut range, mut range_start) = (ranges.next(), 0);
    for (start, end) in mask.values().set_slices() {
        let mut start = start;
        while let Some(r) = range {
            let range_end = range_start + r.len;
            if range_end <= start {
                (range, range_start) = (ranges.next(), range_end);
                continue;
            }
            kept.push(CopiedRange {
                source: r.source,
                start: r.start + (start - range_start),
                len: end.min(range_end) - start,
            });
            if end <= range_end {
                break;
            }
            start = range_end;
            (range, range_start) = (ranges.next(), range_end);
        }
    }
    kept
}

/// `num_rows` rows of `batches`, in `ranges` whose sources index `batches`:
/// copied as ranges when they are long, and otherwise gathered row by row.
fn ranges_or_gathered(
    batches: Vec<&RecordBatch>,
    ranges: Vec<CopiedRange>,
    nulls: bool,
    num_rows: usize,
) -> BufferedRows<'_> {
    if num_rows >= ranges.len() * MIN_COPIED_RUN_LEN {
        return BufferedRows::Ranges {
            batches,
            ranges,
            num_rows,
        };
    }
    gather_ranges(batches, ranges.iter().copied(), nulls, num_rows)
}

/// `num_rows` rows of `batches`, in `ranges` whose sources index `batches`,
/// gathered row by row. `nulls` tells whether a range has no source.
fn gather_ranges(
    batches: Vec<&RecordBatch>,
    ranges: impl ExactSizeIterator<Item = CopiedRange> + Clone,
    nulls: bool,
    num_rows: usize,
) -> BufferedRows<'_> {
    if let [batch] = batches[..] {
        let indices: Vec<u64> = if ranges.len() == num_rows {
            // One row per range, as in a 1:1 or n:1 join
            ranges.clone().map(|range| range.start as u64).collect()
        } else {
            let mut indices = Vec::with_capacity(num_rows);
            for range in ranges.clone() {
                indices.extend(range.start as u64..(range.start + range.len) as u64);
            }
            indices
        };
        let validity = nulls.then(|| {
            let mut validity = BooleanBufferBuilder::new(num_rows);
            for range in ranges {
                validity.append_n(range.len, range.source.is_some());
            }
            NullBuffer::new(validity.finish())
        });
        return BufferedRows::Batch(batch, UInt64Array::new(indices.into(), validity));
    }
    // A null-row sentinel at source index 0 handles rows without a source, only
    // when there are some: `interleave` walks a null buffer for *every* output
    // row as soon as any input is nullable.
    let offset = usize::from(nulls);
    let mut indices = Vec::with_capacity(num_rows);
    for range in ranges {
        match range.source {
            Some(source) => indices.extend(
                (range.start..range.start + range.len).map(|row| (source + offset, row)),
            ),
            None => indices.resize(indices.len() + range.len, (0, 0)),
        }
    }
    BufferedRows::Interleaved {
        batches,
        nulls,
        indices,
    }
}

/// The buffered rows of `runs` as ranges, merging runs that continue each
/// other. A range's source is the index of its buffered batch.
fn buffered_ranges(runs: &[PairRun]) -> impl Iterator<Item = CopiedRange> + '_ {
    let mut runs = runs.iter().peekable();
    std::iter::from_fn(move || {
        let first = runs.next()?;
        let mut range = CopiedRange {
            source: first.buffered_batch,
            start: first.buffered_row,
            len: first.len,
        };
        let mut end = first.buffered_end();
        while let Some(next) = runs
            .next_if(|run| run.buffered_batch == range.source && run.buffered_row == end)
        {
            range.len += next.len;
            end = next.buffered_end();
        }
        Some(range)
    })
}

/// `passed`, plus the first pair of each streamed row of `runs` whose pairs all
/// failed.
fn passed_or_first_of_row(runs: &[PairRun], passed: &BooleanArray) -> BooleanArray {
    let values = passed.values();
    let mut kept: Option<BooleanBufferBuilder> = None;
    let (mut start, mut i) = (0, 0);
    while i < runs.len() {
        let row = runs[i].streamed_row;
        let mut end = start;
        while i < runs.len() && runs[i].streamed_row == row {
            end += runs[i].len;
            i += 1;
        }
        let none_passed = if end - start == 1 {
            !values.value(start)
        } else {
            values
                .inner()
                .count_set_bits_offset(values.offset() + start, end - start)
                == 0
        };
        if none_passed {
            kept.get_or_insert_with(|| {
                let mut kept = BooleanBufferBuilder::new(values.len());
                kept.append_buffer(values);
                kept
            })
            .set_bit(start, true);
        }
        start = end;
    }
    match kept {
        Some(mut kept) => BooleanArray::new(kept.finish(), None),
        None => passed.clone(),
    }
}

/// What a freeze stages for output.
struct FrozenPairs {
    batch: RecordBatch,
    /// For the deferred filter: the streamed row of each output row, and whether
    /// its pair passed the filter
    metadata: Option<(UInt64Array, BooleanArray)>,
    /// Whether each pair of the freeze passed the filter
    passed: Option<BooleanArray>,
}

/// Represents a record batch from streamed input.
///
/// Also stores information of matching rows from buffered batches.
pub(super) struct StreamedBatch {
    /// The streamed record batch
    pub batch: RecordBatch,
    /// The index of row in the streamed batch to compare with buffered batches
    pub idx: usize,
    /// The join key arrays of streamed batch which are used to compare with buffered batches
    /// and to produce output. They are produced by evaluating `on` expressions.
    pub join_arrays: Vec<ArrayRef>,
    /// The pairs not frozen yet, in output order
    pub runs: Vec<PairRun>,
    /// Total number of pairs in `runs`
    pub num_output_rows: usize,
}

impl StreamedBatch {
    /// The streamed `batch`, which records its pairs in `runs`, an empty vector
    /// whose capacity is reused.
    fn try_new(
        batch: RecordBatch,
        on_column: &[Arc<dyn PhysicalExpr>],
        runs: Vec<PairRun>,
    ) -> Result<Self> {
        debug_assert!(runs.is_empty(), "pairs left unfrozen");
        let join_arrays = join_arrays(&batch, on_column)?;
        Ok(StreamedBatch {
            batch,
            idx: 0,
            join_arrays,
            runs,
            num_output_rows: 0,
        })
    }

    fn new_empty(schema: SchemaRef) -> Self {
        StreamedBatch {
            batch: RecordBatch::new_empty(schema),
            idx: 0,
            join_arrays: vec![],
            runs: vec![],
            num_output_rows: 0,
        }
    }

    /// Number of unfrozen output pairs in this streamed batch
    fn num_output_rows(&self) -> usize {
        self.num_output_rows
    }

    /// Appends a null-joined pair for the current streamed row, which no
    /// buffered row matches.
    fn append_null_joined_pair(&mut self) {
        self.runs.push(PairRun {
            streamed_row: self.idx,
            buffered_batch: None,
            buffered_row: 0,
            len: 1,
        });
        self.num_output_rows += 1;
    }

    /// Appends the pairs of the current streamed row with each of the `len`
    /// rows from `buffered_row` on in the buffered batch at `buffered_batch`.
    fn append_output_pairs(
        &mut self,
        buffered_batch: usize,
        buffered_row: usize,
        len: usize,
    ) {
        debug_assert!(len > 0, "appending an empty run");
        self.runs.push(PairRun {
            streamed_row: self.idx,
            buffered_batch: Some(buffered_batch),
            buffered_row,
            len,
        });
        self.num_output_rows += len;
    }
}

/// Per-row filter outcome tracking for full outer joins.
///
/// In a full outer join with a filter, buffered rows that match on join
/// keys but fail every filter evaluation must be emitted with NULLs on
/// the streamed side. Three states are needed because a simple boolean
/// cannot distinguish "never matched" (handled by [`BufferedBatch::null_joined`])
/// from "matched but all filters failed" (must be emitted as null-joined).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FilterState {
    /// Row never appeared in a matched pair.
    Unvisited = 0,
    /// Row matched streamed rows, but all filter evaluations failed.
    AllFailed = 1,
    /// Row matched and at least one filter evaluation passed.
    SomePassed = 2,
}

/// A buffered batch that contains contiguous rows with same join key
///
/// `BufferedBatch` can exist as either an in-memory `RecordBatch` or a `SpillFile`.
#[derive(Debug)]
pub(super) struct BufferedBatch {
    /// Represents in memory or spilled record batch
    pub batch: BufferedBatchState,
    /// The range in which the rows share the same join key
    pub range: Range<usize>,
    /// Array refs of the join key
    pub join_arrays: Vec<ArrayRef>,
    /// Buffered joined index (null joining buffered)
    pub null_joined: Vec<usize>,
    /// Size estimation used for reserving / releasing memory
    pub size_estimation: usize,
    /// Memory footprint of `join_arrays` cached at construction time.
    /// Used during spill to track the residual memory that remains after
    /// the main batch is written to disk.
    pub join_arrays_mem: usize,
    /// Actual amount tracked in the memory reservation for this batch.
    ///
    /// - `InMemory`: equals `size_estimation` (full batch + join_arrays + metadata)
    /// - `Spilled`: equals `join_arrays_mem` (join key arrays stay in memory)
    ///
    /// Invariant: `free_reservation()` shrinks by exactly this amount, so we never
    /// shrink by more than we grew.
    pub reserved_amount: usize,
    /// Tracks filter outcomes for buffered rows in full outer joins.
    /// Indexed by absolute row position within the batch. See [`FilterState`].
    pub join_filter_status: Vec<FilterState>,
    /// Current buffered batch number of rows. Equal to batch.num_rows()
    /// but if batch is spilled to disk this property is preferable
    /// and less expensive
    pub num_rows: usize,
}

impl BufferedBatch {
    /// The batch, which must be in memory to read its rows
    fn in_memory(&self) -> Result<&RecordBatch> {
        match &self.batch {
            BufferedBatchState::InMemory(batch) => Ok(batch),
            BufferedBatchState::Spilled(_) => internal_err!(
                "Buffered batch should have been unspilled before fetching columns"
            ),
        }
    }

    /// The buffered `batch`, reduced to the columns of `projection`, if any,
    /// once its join keys are computed.
    fn try_new(
        batch: RecordBatch,
        range: Range<usize>,
        on_column: &[PhysicalExprRef],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        let join_arrays = join_arrays(&batch, on_column)?;
        let batch = match projection {
            Some(projection) => batch.project(projection)?,
            None => batch,
        };

        // Estimation is calculated as
        //   inner batch size
        // + join keys size
        // + worst case null_joined (as vector capacity * element size)
        // + Range size
        // + size of this estimation
        let join_arrays_mem: usize = join_arrays
            .iter()
            .map(|arr| arr.get_array_memory_size())
            .sum();

        let size_estimation = batch.get_array_memory_size()
            + join_arrays_mem
            + batch.num_rows().next_power_of_two() * size_of::<usize>()
            + size_of::<Range<usize>>()
            + size_of::<usize>();

        let num_rows = batch.num_rows();
        Ok(BufferedBatch {
            batch: BufferedBatchState::InMemory(batch),
            range,
            join_arrays,
            null_joined: vec![],
            size_estimation,
            join_arrays_mem,
            reserved_amount: 0,
            join_filter_status: vec![FilterState::Unvisited; num_rows],
            num_rows,
        })
    }
}

// TODO: Spill join arrays (https://github.com/apache/datafusion/pull/17429)
// Used to represent whether the buffered data is currently in memory or written to disk
pub(super) enum BufferedBatchState {
    // In memory record batch
    InMemory(RecordBatch),
    // Spilled temp file
    Spilled(Arc<dyn SpillFile>),
}

impl Debug for BufferedBatchState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InMemory(batch) => f.debug_tuple("InMemory").field(batch).finish(),
            Self::Spilled(_) => {
                write!(f, "Spilled(Custom_Backend)")
            }
        }
    }
}
/// Sort-Merge join stream for Inner/Left/Right/Full joins.
///
/// Named "materializing" because it builds explicit `(streamed, buffered)` row
/// pairs in [`JoinedRecordBatches`] to produce output columns from both sides
/// of the join.
pub(super) struct MaterializingSortMergeJoinStream {
    // ========================================================================
    // PROPERTIES:
    // These fields are initialized at the start and remain constant throughout
    // the execution.
    // ========================================================================
    /// Output schema
    pub schema: SchemaRef,
    /// Defines the null equality for the join.
    pub null_equality: NullEquality,
    /// Sort options of join columns used to sort streamed and buffered data stream
    pub sort_options: Vec<SortOptions>,
    /// optional join filter, whose column indices address `*_gathered_columns`
    pub filter: Option<JoinFilter>,
    /// How the join is performed
    pub join_type: JoinType,
    /// Cached `needs_deferred_filtering(filter, join_type)` — both inputs
    /// are fixed at construction time.
    pub deferred_filtering: bool,
    /// The join filter's schema with buffered-side fields marked nullable,
    /// since NULL-padded rows reach filter evaluation. `None` unless
    /// `deferred_filtering`.
    pub filter_schema: Option<SchemaRef>,
    /// The streamed and buffered columns that the join emits, sorted. `schema`
    /// holds them in the join schema's order.
    pub streamed_columns: Vec<usize>,
    pub buffered_columns: Vec<usize>,
    /// The columns that a freeze materializing whole batches gathers: the
    /// emitted ones, then the others that the filter reads. `filter` addresses
    /// them.
    pub streamed_gathered_columns: Vec<usize>,
    pub buffered_gathered_columns: Vec<usize>,
    /// The streamed and buffered columns that the join filter reads, each in the
    /// filter's order (see [`Self::materialize_pairs`]).
    pub streamed_filter_columns: Vec<usize>,
    pub buffered_filter_columns: Vec<usize>,
    /// The buffered input's columns that buffered batches keep, when they drop
    /// some. The buffered column indices above address the kept columns.
    pub buffered_projection: Option<Vec<usize>>,
    /// Whether this join filters the pairs of a freeze before it materializes
    /// them (see [`Self::materialize_pairs`]). An outer join always does, which
    /// also spares the deferred filter the pairs that fail.
    ///
    /// For an Inner join, filtering first gathers the filter's columns for every pair, filters them
    /// and the pairs' index arrays, and gathers the `u` emitted columns that the
    /// filter does not read for the share `p` of pairs that pass. The other way
    /// gathers all of these columns for every pair and copies the share `p` of
    /// the emitted ones. Counting a gathered value as 1 and a copied one as 1/2,
    /// filtering first is cheaper while `u·(2 - p) > 2`, which holds for every
    /// `p < 1` once `u >= 2`. When every pair passes, both ways gather the same
    /// columns, so `p` drops out and the join filters first when `u >= 2`. The
    /// model counts columns rather than bytes.
    pub filter_first: bool,
    /// Target output batch size
    pub batch_size: usize,

    // ========================================================================
    // STREAMED FIELDS:
    // These fields manage the properties and state of the streamed input.
    // ========================================================================
    /// Input schema of streamed
    pub streamed_schema: SchemaRef,
    /// Streamed data stream
    pub streamed: SendableRecordBatchStream,
    /// Current processing record batch of streamed
    pub streamed_batch: StreamedBatch,
    /// True once the streamed input has no more rows
    pub streamed_exhausted: bool,
    /// Join key columns of streamed
    pub on_streamed: Vec<PhysicalExprRef>,

    // ========================================================================
    // BUFFERED FIELDS:
    // These fields manage the properties and state of the buffered input.
    // ========================================================================
    /// Input schema of buffered
    pub buffered_schema: SchemaRef,
    /// Buffered data stream
    pub buffered: SendableRecordBatchStream,
    /// Current buffered data
    pub buffered_data: BufferedData,
    /// Has any streamed row matched the current buffered key group?
    /// (FULL join: an unmatched group is emitted null-joined when passed.)
    pub buffered_group_matched: bool,
    /// True once the buffered input has no more rows and no group remains
    pub buffered_exhausted: bool,
    /// Join key columns of buffered
    pub on_buffered: Vec<PhysicalExprRef>,

    // ========================================================================
    // MERGE JOIN STATES:
    // These fields track the execution state of merge join and are updated
    // during the execution.
    // ========================================================================
    /// Staging output array builders
    pub joined_record_batches: JoinedRecordBatches,
    /// Output buffer. Currently used by filtering as it requires double buffering
    /// to avoid small/empty batches. Non-filtered joins output directly from
    /// `joined_record_batches.joined_batches`
    pub output: BatchCoalescer,
    /// Manages the process of spilling and reading back intermediate data
    pub spill_manager: SpillManager,

    /// Tracks the number of batches currently spilled
    pub spilled_batch_count: usize,

    /// Time spent doing the join's own work (including spill write and
    /// read-back). The clock is stopped while awaiting the child inputs or
    /// the consumer taking an emitted batch — see [`Self::stop_join_time`].
    pub join_time: Time,
    /// Start of the currently running `join_time` span; `None` while the
    /// clock is stopped.
    pub join_time_start: Option<Instant>,

    // ========================================================================
    // CACHED COMPARATORS:
    // Pre-built comparators to avoid per-row type dispatch in hot loops.
    // ========================================================================
    /// Comparator for streamed vs buffered head batch key comparison
    pub streamed_buffered_cmp: Option<JoinKeyComparator>,
    /// Comparator for buffered head vs tail batch equality check
    pub buffered_equality_cmp: Option<JoinKeyComparator>,

    // ========================================================================
    // EXECUTION RESOURCES:
    // Fields related to managing execution resources and monitoring performance.
    // ========================================================================
    /// Metrics
    pub join_metrics: SortMergeJoinMetrics,
    /// Memory reservation
    pub reservation: MemoryReservation,
    /// Runtime env
    pub runtime_env: Arc<RuntimeEnv>,
    /// A unique id per streamed batch, tagging deferred-filter metadata so
    /// `get_corrected_filter_mask` can group output rows by input batch.
    pub streamed_batch_counter: usize,
}

/// Staging area for joined data before output
///
/// Accumulates joined rows until either:
/// - Target batch size reached (for efficiency)
/// - Stream exhausted (flush remaining data)
pub(super) struct JoinedRecordBatches {
    /// Joined batches. Each batch is already joined columns from left and right sources
    pub(super) joined_batches: BatchCoalescer,
    /// Filter metadata for deferred filtering
    pub(super) filter_metadata: FilterMetadata,
}

impl JoinedRecordBatches {
    /// Concatenates all accumulated batches into a single RecordBatch
    ///
    /// Must drain ALL batches from BatchCoalescer for filtered joins to ensure
    /// metadata alignment when applying get_corrected_filter_mask().
    pub(super) fn concat_batches(&mut self, schema: &SchemaRef) -> Result<RecordBatch> {
        self.joined_batches.finish_buffered_batch()?;

        let mut all_batches = vec![];
        while let Some(batch) = self.joined_batches.next_completed_batch() {
            all_batches.push(batch);
        }

        match all_batches.as_slice() {
            [] => unreachable!("concat_batches called with empty BatchCoalescer"),
            [single_batch] => Ok(single_batch.clone()),
            multiple_batches => Ok(concat_batches(schema, multiple_batches)?),
        }
    }

    /// Clears batches without touching metadata (for early return when no filtering needed)
    fn clear_batches(&mut self, schema: &SchemaRef, batch_size: usize) {
        self.joined_batches = new_output_coalescer(Arc::clone(schema), batch_size);
    }

    /// Asserts that if batches is empty, metadata is also empty
    #[inline]
    fn debug_assert_empty_consistency(&self) {
        if self.joined_batches.is_empty() {
            debug_assert_eq!(
                self.filter_metadata.filter_mask.len(),
                0,
                "filter_mask should be empty when batches is empty"
            );
            debug_assert_eq!(
                self.filter_metadata.row_indices.len(),
                0,
                "row_indices should be empty when batches is empty"
            );
            debug_assert_eq!(
                self.filter_metadata.batch_ids.len(),
                0,
                "batch_ids should be empty when batches is empty"
            );
        }
    }

    /// Pushes a batch with null metadata (rows that need no filter correction)
    ///
    /// Used for: (1) Full join buffered rows with no streamed match, and
    /// (2) outer join streamed rows with no buffered match. These rows are
    /// already in final form but must flow through the deferred filtering
    /// pipeline to preserve output ordering. Null metadata causes
    /// get_corrected_filter_mask() to pass them through unchanged.
    ///
    /// Maintains invariant: N rows → N metadata entries (nulls)
    fn push_batch_with_null_metadata(&mut self, batch: RecordBatch, join_type: JoinType) {
        debug_assert!(
            matches!(join_type, JoinType::Left | JoinType::Right | JoinType::Full),
            "push_batch_with_null_metadata should only be called for deferred-filtered joins"
        );

        let num_rows = batch.num_rows();

        self.filter_metadata.append_nulls(num_rows);

        self.filter_metadata.debug_assert_metadata_aligned();
        self.joined_batches
            .push_batch(batch)
            .expect("Failed to push batch to BatchCoalescer");
    }

    /// Pushes a batch with filter metadata (filtered outer joins)
    ///
    /// Deferred filtering: An input row may join with multiple buffered rows, but we
    /// don't know yet if all matches failed the filter. We track metadata so
    /// `get_corrected_filter_mask()` can later group by input row and decide:
    /// - If any match passed: emit passing rows
    /// - If all matches failed: emit null-joined row
    ///
    /// Maintains invariant: N rows → N metadata entries
    fn push_batch_with_filter_metadata(
        &mut self,
        batch: RecordBatch,
        row_indices: &UInt64Array,
        filter_mask: &BooleanArray,
        streamed_batch_id: usize,
        join_type: JoinType,
    ) {
        debug_assert!(
            matches!(join_type, JoinType::Left | JoinType::Right | JoinType::Full),
            "push_batch_with_filter_metadata should only be called for outer joins that need deferred filtering"
        );

        debug_assert_eq!(
            row_indices.len(),
            filter_mask.len(),
            "row_indices and filter_mask must have same length"
        );

        self.filter_metadata.append_filter_metadata(
            row_indices,
            filter_mask,
            streamed_batch_id,
        );

        self.filter_metadata.debug_assert_metadata_aligned();
        self.joined_batches
            .push_batch(batch)
            .expect("Failed to push batch to BatchCoalescer");
    }

    /// Pushes a batch without metadata (non-filtered joins)
    ///
    /// No deferred filtering needed. Either every join match is output (Inner),
    /// or null-joined rows are handled separately. No need to track which input
    /// row produced which output row.
    fn push_batch_without_metadata(&mut self, batch: RecordBatch) {
        self.joined_batches
            .push_batch(batch)
            .expect("Failed to push batch to BatchCoalescer");
    }

    fn clear(&mut self, schema: &SchemaRef, batch_size: usize) {
        self.joined_batches = new_output_coalescer(Arc::clone(schema), batch_size);
        self.filter_metadata = FilterMetadata::new();
        self.debug_assert_empty_consistency();
    }
}

impl MaterializingSortMergeJoinStream {
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        schema: SchemaRef,
        streamed_columns: Vec<usize>,
        mut buffered_columns: Vec<usize>,
        sort_options: Vec<SortOptions>,
        null_equality: NullEquality,
        streamed: SendableRecordBatchStream,
        buffered: SendableRecordBatchStream,
        on_streamed: Vec<Arc<dyn PhysicalExpr>>,
        on_buffered: Vec<Arc<dyn PhysicalExpr>>,
        filter: Option<JoinFilter>,
        join_type: JoinType,
        batch_size: usize,
        join_metrics: SortMergeJoinMetrics,
        reservation: MemoryReservation,
        mut spill_manager: SpillManager,
        runtime_env: Arc<RuntimeEnv>,
    ) -> Result<SendableRecordBatchStream> {
        let streamed_schema = streamed.schema();
        let mut buffered_schema = buffered.schema();
        debug_assert!(
            matches!(
                join_type,
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
            ),
            "MaterializingSortMergeJoinStream does not handle {join_type:?}; \
             semi/anti/mark joins use BitwiseSortMergeJoinStream"
        );
        let join_time = join_metrics.join_time();
        let (streamed_side, buffered_side) = if join_type == JoinType::Right {
            (JoinSide::Right, JoinSide::Left)
        } else {
            (JoinSide::Left, JoinSide::Right)
        };
        let deferred_filtering = needs_deferred_filtering(filter.as_ref(), join_type);
        let filter_columns = |side| {
            filter
                .iter()
                .flat_map(|f| f.column_indices())
                .filter(|c| c.side == side)
                .map(|c| c.index)
                .collect::<Vec<_>>()
        };
        let streamed_filter_columns = filter_columns(streamed_side);
        let mut buffered_filter_columns = filter_columns(buffered_side);
        let mut streamed_gathered_columns = streamed_columns.clone();
        let mut buffered_gathered_columns = buffered_columns.clone();
        let filter = filter.map(|f| {
            let column_indices = f
                .column_indices()
                .iter()
                .map(|c| {
                    let gathered = if c.side == buffered_side {
                        &mut buffered_gathered_columns
                    } else {
                        &mut streamed_gathered_columns
                    };
                    let index = gathered.iter().position(|&g| g == c.index);
                    let index = index.unwrap_or_else(|| {
                        gathered.push(c.index);
                        gathered.len() - 1
                    });
                    ColumnIndex {
                        index,
                        side: c.side,
                    }
                })
                .collect();
            JoinFilter::new(
                Arc::clone(f.expression()),
                column_indices,
                Arc::clone(f.schema()),
            )
        });
        let unread = |emitted: &[usize], read: &[usize]| {
            emitted.iter().filter(|c| !read.contains(c)).count()
        };
        let filter_first = filter.is_some()
            && (join_type != JoinType::Inner
                || unread(&streamed_columns, &streamed_filter_columns)
                    + unread(&buffered_columns, &buffered_filter_columns)
                    >= 2);
        // Buffered batches keep only the gathered columns, in their order, once
        // their join keys are computed, so the columns are renumbered.
        let buffered_projection = (!buffered_gathered_columns
            .iter()
            .copied()
            .eq(0..buffered_schema.fields().len()))
        .then(|| {
            let projection = take(&mut buffered_gathered_columns);
            let position = |c: &usize| projection.iter().position(|p| p == c).unwrap();
            buffered_filter_columns =
                buffered_filter_columns.iter().map(position).collect();
            buffered_columns = (0..buffered_columns.len()).collect();
            buffered_gathered_columns = (0..projection.len()).collect();
            projection
        });
        if let Some(projection) = &buffered_projection {
            buffered_schema = Arc::new(buffered_schema.project(projection)?);
            spill_manager = spill_manager.with_schema(Arc::clone(&buffered_schema));
        }
        let filter_schema = if deferred_filtering && let Some(f) = &filter {
            let mut fields = Vec::with_capacity(f.schema().fields().len());
            for (column_index, field) in
                f.column_indices().iter().zip(f.schema().fields().iter())
            {
                if column_index.side == buffered_side {
                    fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                } else {
                    fields.push(Arc::clone(field));
                }
            }
            Some(Arc::new(Schema::new_with_metadata(
                fields,
                f.schema().metadata().clone(),
            )))
        } else {
            None
        };
        let mut this = Self {
            sort_options,
            null_equality,
            schema: Arc::clone(&schema),
            streamed_schema: Arc::clone(&streamed_schema),
            buffered_schema,
            streamed,
            buffered,
            streamed_batch: StreamedBatch::new_empty(streamed_schema),
            buffered_data: BufferedData::default(),
            buffered_group_matched: false,
            streamed_exhausted: false,
            buffered_exhausted: false,
            on_streamed,
            on_buffered,
            deferred_filtering,
            filter_schema,
            streamed_columns,
            buffered_columns,
            streamed_gathered_columns,
            buffered_gathered_columns,
            streamed_filter_columns,
            buffered_filter_columns,
            buffered_projection,
            filter_first,
            filter,
            joined_record_batches: JoinedRecordBatches {
                joined_batches: new_output_coalescer(Arc::clone(&schema), batch_size),
                filter_metadata: FilterMetadata::new(),
            },
            output: new_output_coalescer(schema, batch_size),
            batch_size,
            join_type,
            join_metrics,
            reservation,
            runtime_env,
            spill_manager,
            spilled_batch_count: 0,
            join_time,
            join_time_start: None,
            streamed_buffered_cmp: None,
            buffered_equality_cmp: None,
            streamed_batch_counter: 0,
        };

        let schema = Arc::clone(&this.schema);
        let baseline_metrics = this.join_metrics.baseline_metrics();

        let stream = async_try_stream(|mut emitter| async move {
            this.start_join_time();
            let result = this.join(&mut emitter).await;
            this.stop_join_time();
            result
        });
        // ObservedStream records the baseline metrics (output rows/batches,
        // end time).
        Ok(Box::pin(ObservedStream::new(
            Box::pin(RecordBatchStreamAdapter::new(schema, stream)),
            baseline_metrics,
            None,
        )))
    }

    /// Main loop: the textbook sort-merge join.
    ///
    /// Both inputs arrive sorted on the join keys. The streamed side is
    /// consumed one row at a time; the buffered side one key *group* (all
    /// contiguous rows sharing a key) at a time
    async fn join(
        &mut self,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        // 1. Load the first streamed row and the first buffered key group.
        self.load_next_streamed_batch().await?;
        if !self.finished() {
            self.advance_buffered_group().await?;
        }

        // 2. Merge-scan while the join can still produce output.
        while !self.finished() {
            // Flush the deferred-filtering pipeline once a full batch of
            // rows accumulated (filtered outer joins output through it).
            if self.deferred_filtering
                && self.deferred_rows_accumulated() >= self.batch_size
            {
                self.emit_deferred_output(emitter).await?;
            }

            // 3. Compare the join keys at both cursors. An exhausted side
            //    compares as the larger one, so the other side keeps
            //    draining through its own arm.
            match self.compare_streamed_buffered()? {
                // 3a. The streamed row can never match: null-join it (outer
                //     joins emit it; inner joins drop it), then advance.
                Ordering::Less => {
                    self.null_join_streamed_row();
                    if self.num_unfrozen_pairs() >= self.batch_size {
                        self.freeze_and_emit(emitter).await?;
                    }
                    if !self.try_advance_streamed_row() {
                        self.load_next_streamed_batch().await?;
                    }
                }
                // 3b. The buffered group can never match again: null-join
                //     it if nothing matched it (FULL join), then advance to
                //     the next key group.
                Ordering::Greater => {
                    self.null_join_buffered_group();
                    if !self.try_advance_buffered_group()? {
                        self.advance_buffered_group().await?;
                    }
                }
                // 3c. Match: pair the streamed row with the whole group —
                //     materializing ("freezing") mid-scan whenever a full
                //     batch of pairs accumulates — then advance streamed.
                //     The group stays for the next streamed row.
                Ordering::Equal => {
                    while !self.pair_streamed_row_with_group() {
                        self.freeze_and_emit(emitter).await?;
                    }
                    if !self.try_advance_streamed_row() {
                        self.load_next_streamed_batch().await?;
                    }
                }
            }

            // 4. Emit completed output batches (filtered joins emit
            //    through the deferred-filtering pipeline above instead).
            if !self.deferred_filtering
                && self
                    .joined_record_batches
                    .joined_batches
                    .has_completed_batch()
            {
                self.emit_completed_joined_batches(emitter).await;
            }
        }

        // 5. Flush everything that remains.
        self.on_children_exhausted(emitter).await
    }

    /// `Equal`: pair the current streamed row with every row of the
    /// buffered key group, and mark the group as matched.
    ///
    /// Returns false when a full batch of pairs has accumulated (the scan
    /// may or may not be complete): the caller must materialize
    /// (`freeze_and_emit`) and call again, which resumes the scan where it
    /// paused. Returns true when the group scan is complete and there is
    /// room for more pairs.
    fn pair_streamed_row_with_group(&mut self) -> bool {
        let mut room = self.batch_size.saturating_sub(self.num_unfrozen_pairs());
        while !self.buffered_data.scanning_finished() && room > 0 {
            let rows = self.buffered_data.scanning_remaining();
            let len = rows.len().min(room);
            self.streamed_batch.append_output_pairs(
                self.buffered_data.scanning_batch_idx,
                rows.start,
                len,
            );
            self.buffered_data.scanning_advance_by(len);
            room -= len;
        }
        if room == 0 {
            return false;
        }

        self.buffered_group_matched = true;
        self.buffered_data.scanning_reset();
        true
    }

    /// `Less` (outer joins): no buffered row matches the current streamed
    /// row — emit it joined to NULLs. Inner joins emit nothing.
    fn null_join_streamed_row(&mut self) {
        if matches!(
            self.join_type,
            JoinType::Left | JoinType::Right | JoinType::Full
        ) {
            self.streamed_batch.append_null_joined_pair();
        }
        self.buffered_data.scanning_reset();
    }

    /// `Greater` (FULL join): the buffered group can never match a streamed
    /// row anymore — if nothing matched it, mark all its rows for
    /// null-joined output (produced when the group's batches are dequeued).
    fn null_join_buffered_group(&mut self) {
        if self.join_type == JoinType::Full && !self.buffered_group_matched {
            while !self.buffered_data.scanning_finished() {
                let scanning_idx = self.buffered_data.scanning_idx();
                self.buffered_data
                    .scanning_batch_mut()
                    .null_joined
                    .push(scanning_idx);
                self.buffered_data.scanning_advance_by(1);
            }
        }
        self.buffered_data.scanning_reset();
    }

    /// Start (resume) the `join_time` clock.
    fn start_join_time(&mut self) {
        debug_assert!(self.join_time_start.is_none(), "join_time already running");
        self.join_time_start = Some(Instant::now());
    }

    /// Stop (pause) the `join_time` clock, accumulating the elapsed span.
    ///
    /// Called around awaits whose duration is not the join's own work: the
    /// child input streams' `next()` and `emitter.emit()` (where the
    /// consumer processes the batch). The join's own spill write and
    /// read-back are NOT excluded — that time is join work.
    fn stop_join_time(&mut self) {
        if let Some(start) = self.join_time_start.take() {
            self.join_time.add_elapsed(start);
        }
    }

    /// Number of rows currently waiting in the deferred-filtering pipeline.
    ///
    /// Typically bounded to ~2*batch_size: one batch_size worth from
    /// freeze_dequeuing_buffered() (when an input batch is fully consumed),
    /// plus up to batch_size pairs accumulating toward the next freeze. A
    /// single streamed row matching a very large key group can exceed that
    /// (its pairs freeze into the pipeline before the gate runs again — same
    /// as the pre-generator design). This does not reintroduce the unbounded
    /// buffering fixed by PR #20482; `on_children_exhausted` flushes the
    /// remainder.
    fn deferred_rows_accumulated(&self) -> usize {
        self.num_unfrozen_pairs()
            + self.joined_record_batches.filter_metadata.filter_mask.len()
    }

    /// Run the deferred-filtering pipeline over everything accumulated so
    /// far and emit its completed output, if any. Clears the accumulation
    /// it processed.
    ///
    /// The caller gates this on `deferred_rows_accumulated() >= batch_size`:
    /// running the pipeline per row instead (concat + correct_mask +
    /// filter_by_type) would dominate runtime for unique keys.
    async fn emit_deferred_output(
        &mut self,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        // Ensure required spilled batches are restored to memory before
        // processing, as this path invokes freeze_all().
        self.restore_spilled_batches_for_freeze().await?;
        self.stage_filtered_output()?;
        self.emit_completed_output(emitter).await;
        Ok(())
    }

    /// Emit every completed batch of the deferred-filtering output buffer.
    ///
    /// All deferred-filtered output must leave through this single buffer:
    /// emitting a batch around it would reorder it ahead of rows still
    /// buffered here, breaking the streamed-side ordering the operator
    /// advertises via `maintains_input_order`.
    async fn emit_completed_output(
        &mut self,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) {
        while let Some(record_batch) = self.output.next_completed_batch() {
            // While the emitted batch is in the consumer's hands the join
            // isn't doing any work.
            self.stop_join_time();
            emitter.emit(record_batch).await;
            self.start_join_time();
        }
    }

    /// Restore every spilled buffered batch that the next freeze needs.
    async fn restore_spilled_batches_for_freeze(&mut self) -> Result<()> {
        let needed = self.get_required_batch_indices(self.buffered_data.batches.len());
        self.restore_spilled_batches(&needed).await
    }

    /// Emit all completed joined batches to the stream consumer.
    async fn emit_completed_joined_batches(
        &mut self,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) {
        while let Some(record_batch) = self
            .joined_record_batches
            .joined_batches
            .next_completed_batch()
        {
            // While the emitted batch is in the consumer's hands the join
            // isn't doing any work.
            self.stop_join_time();
            emitter.emit(record_batch).await;
            self.start_join_time();
        }
    }

    /// Whether the join can produce no further output. Besides both inputs being exhausted,
    /// an exhausted streamed side ends every join but Full, the only one that emits buffered
    /// rows without a streamed match, and an exhausted buffered side (which leaves no key
    /// group behind) ends an Inner join, which has nothing to match the remaining streamed
    /// rows against. Spark's SortMergeJoinExec stops at the same points; an empty streamed
    /// partition therefore never polls the buffered side.
    fn finished(&self) -> bool {
        (self.streamed_exhausted
            && (self.buffered_exhausted || self.join_type != JoinType::Full))
            || (self.buffered_exhausted && self.join_type == JoinType::Inner)
    }

    /// Drops both inputs and every buffered key group once nothing more can be joined, so the
    /// memory they reserve is back in the pool before the final output batches are emitted
    /// rather than when the stream is dropped.
    fn release_inputs(&mut self) {
        while self.pop_front_buffered_batch().is_some() {}
        self.streamed_buffered_cmp = None;
        self.buffered_equality_cmp = None;
        self.streamed = Box::pin(EmptyRecordBatchStream::new(self.streamed.schema()));
        self.buffered = Box::pin(EmptyRecordBatchStream::new(self.buffered.schema()));
        self.streamed_exhausted = true;
        self.buffered_exhausted = true;
    }

    /// Flush everything that remains once the join is finished.
    async fn on_children_exhausted(
        &mut self,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        // Freeze the remaining pairs, restoring any spilled batches needed, then release
        // the inputs they came from.
        self.restore_spilled_batches_for_freeze().await?;
        self.freeze_all()?;
        self.release_inputs();

        // Verify metadata alignment before final output
        self.joined_record_batches
            .filter_metadata
            .debug_assert_metadata_aligned();

        if self.deferred_filtering {
            // Filtered joins must concat and filter ALL remaining data at
            // once. The result is staged in `output` rather than emitted
            // directly: `output` may still hold rows from earlier flushes,
            // and those precede these on the streamed side.
            if !self.joined_record_batches.joined_batches.is_empty() {
                let record_batch = self.filter_joined_batch()?;
                self.output
                    .push_batch(record_batch)
                    .expect("Failed to push output batch");
            }
        } else if !self.joined_record_batches.joined_batches.is_empty() {
            // For non-filtered joins, finish buffered data first, then emit
            // every completed batch.
            self.joined_record_batches
                .joined_batches
                .finish_buffered_batch()?;
            self.emit_completed_joined_batches(emitter).await;
        }

        // Drain the double-buffering coalescer used by filtered joins.
        if !self.output.is_empty() {
            self.output.finish_buffered_batch()?;
            self.emit_completed_output(emitter).await;
        }

        Ok(())
    }

    /// Build a comparator for streamed vs buffered head batch keys.
    fn rebuild_streamed_buffered_cmp(&mut self) -> Result<()> {
        if self.streamed_batch.join_arrays.is_empty()
            || !self.buffered_data.has_buffered_rows()
        {
            self.streamed_buffered_cmp = None;
            return Ok(());
        }
        self.streamed_buffered_cmp = Some(JoinKeyComparator::new(
            &self.streamed_batch.join_arrays,
            &self.buffered_data.head_batch().join_arrays,
            &self.sort_options,
            self.null_equality,
        )?);
        Ok(())
    }

    /// Build a comparator for buffered head vs tail batch equality.
    fn rebuild_buffered_equality_cmp(&mut self) -> Result<()> {
        if self.buffered_data.batches.is_empty() {
            self.buffered_equality_cmp = None;
            return Ok(());
        }
        self.buffered_equality_cmp = Some(JoinKeyComparator::new(
            &self.buffered_data.head_batch().join_arrays,
            &self.buffered_data.tail_batch().join_arrays,
            &self.sort_options,
            // is_join_arrays_equal treats both-null as equal
            NullEquality::NullEqualsNull,
        )?);
        Ok(())
    }

    /// Number of unfrozen output pairs (used to decide when to freeze + output)
    fn num_unfrozen_pairs(&self) -> usize {
        self.streamed_batch.num_output_rows()
    }

    /// Process accumulated batches for filtered joins.
    ///
    /// Freezes unfrozen pairs, applies deferred filtering and stages the
    /// result in [`Self::output`]. Completed batches are emitted separately
    /// by [`Self::emit_completed_output`].
    fn stage_filtered_output(&mut self) -> Result<()> {
        self.freeze_all()?;

        self.joined_record_batches
            .filter_metadata
            .debug_assert_metadata_aligned();

        if !self.joined_record_batches.joined_batches.is_empty() {
            let out_filtered_batch = self.filter_joined_batch()?;
            self.output
                .push_batch(out_filtered_batch)
                .expect("Failed to push output batch");
        }

        Ok(())
    }

    /// Identifies which buffered batches are needed for the upcoming freeze operation
    fn get_required_batch_indices(&self, buffered_freeze_count: usize) -> Vec<usize> {
        let mut needed = vec![];
        // Avoid scanning if no spilled batches exist
        if self.spilled_batch_count == 0 {
            return needed;
        }
        // We need all batches that matched with streamed rows
        for run in &self.streamed_batch.runs {
            if let Some(idx) = run.buffered_batch
                && needed.last() != Some(&idx)
            {
                needed.push(idx);
            }
        }

        // Full Joins need to emit null-joined rows, so we need batches up to freeze_count
        if self.join_type == JoinType::Full {
            needed.extend(0..buffered_freeze_count);
        }

        needed.sort_unstable();
        needed.dedup();
        needed
    }

    /// Asynchronously reads spilled batches back into memory.
    /// Only processes the required indices to avoid OOMs.
    async fn restore_spilled_batches(
        &mut self,
        required_indices: &[usize],
    ) -> Result<()> {
        for &idx in required_indices {
            // Guard against indices that might be out of bounds if the queue was cleared
            if idx >= self.buffered_data.batches.len() {
                continue;
            }

            let bb = &mut self.buffered_data.batches[idx];

            if let BufferedBatchState::Spilled(spill_file) = &bb.batch {
                let mut spill_stream = self
                    .spill_manager
                    .read_spill_as_stream(Arc::clone(spill_file), None)?;

                match spill_stream.next().await.transpose()? {
                    Some(batch) => {
                        // Transition the batch back to InMemory
                        bb.batch = BufferedBatchState::InMemory(batch);
                        self.spilled_batch_count -= 1;
                        // The batch is back in memory, so we must account for its size.
                        let newly_allocated =
                            bb.size_estimation.saturating_sub(bb.reserved_amount);
                        self.reservation.grow(newly_allocated);
                        bb.reserved_amount = bb.size_estimation;

                        self.join_metrics
                            .peak_mem_used()
                            .set_max(self.reservation.size());
                    }
                    None => {
                        return internal_err!("Spill file was empty");
                    }
                }
            }
        }

        Ok(())
    }

    /// Sync fast path of advancing the streamed cursor: move to the next row
    /// of the current batch. Returns false at the batch boundary, where the
    /// caller must load the next batch via
    /// [`Self::load_next_streamed_batch`].
    fn try_advance_streamed_row(&mut self) -> bool {
        if self.streamed_batch.idx + 1 < self.streamed_batch.batch.num_rows() {
            self.streamed_batch.idx += 1;
            return true;
        }
        false
    }

    /// Load the next streamed batch (freezing the finished one) and point
    /// the streamed cursor at its first row. Sets `streamed_exhausted` when
    /// the streamed input has no more rows.
    async fn load_next_streamed_batch(&mut self) -> Result<()> {
        loop {
            // Loading a new streamed batch freezes the current one, which
            // materializes buffered columns — restore any spilled buffered
            // batches it needs first.
            self.restore_spilled_batches_for_freeze().await?;

            // The child's execution time is its own, not join_time.
            self.stop_join_time();
            let item = self.streamed.next().await.transpose();
            self.start_join_time();
            match item? {
                None => {
                    // Release the streamed input pipeline's resources.
                    let streamed_schema = self.streamed.schema();
                    self.streamed =
                        Box::pin(EmptyRecordBatchStream::new(streamed_schema));
                    self.streamed_exhausted = true;
                    return Ok(());
                }
                Some(batch) => {
                    if batch.num_rows() > 0 {
                        self.freeze_streamed()?;
                        self.join_metrics.input_batches().add(1);
                        self.join_metrics.input_rows().add(batch.num_rows());
                        let runs = take(&mut self.streamed_batch.runs);
                        self.streamed_batch =
                            StreamedBatch::try_new(batch, &self.on_streamed, runs)?;
                        self.rebuild_streamed_buffered_cmp()?;
                        // Every incoming streamed batch gets a unique id.
                        self.streamed_batch_counter += 1;
                        return Ok(());
                    }
                }
            }
        }
    }

    fn free_reservation(&mut self, buffered_batch: &BufferedBatch) {
        if buffered_batch.reserved_amount > 0 {
            self.reservation.shrink(buffered_batch.reserved_amount);
        }
    }

    /// Dequeue the head buffered batch, releasing its reservation and its share of the
    /// spilled-batch count. The only way to drop a buffered batch without leaking either.
    fn pop_front_buffered_batch(&mut self) -> Option<BufferedBatch> {
        let buffered_batch = self.buffered_data.batches.pop_front()?;
        self.free_reservation(&buffered_batch);
        if matches!(buffered_batch.batch, BufferedBatchState::Spilled(_)) {
            self.spilled_batch_count -= 1;
        }
        Some(buffered_batch)
    }

    fn allocate_reservation(&mut self, mut buffered_batch: BufferedBatch) -> Result<()> {
        match self.reservation.try_grow(buffered_batch.size_estimation) {
            Ok(_) => {
                buffered_batch.reserved_amount = buffered_batch.size_estimation;
                self.join_metrics
                    .peak_mem_used()
                    .set_max(self.reservation.size());
                Ok(())
            }
            Err(_) if self.runtime_env.disk_manager.tmp_files_enabled() => {
                // Spill buffered batch to disk

                match buffered_batch.batch {
                    BufferedBatchState::InMemory(batch) => {
                        let spill_file = self
                            .spill_manager
                            .spill_record_batch_and_finish(
                                &[batch],
                                "sort_merge_join_buffered_spill",
                            )?
                            .unwrap(); // Operation only return None if no batches are spilled, here we ensure that at least one batch is spilled

                        buffered_batch.batch = BufferedBatchState::Spilled(spill_file);
                        self.spilled_batch_count += 1;

                        // Join key arrays remain in memory after the batch is
                        // spilled — the comparator needs them for key boundary
                        // detection. Force-grow the reservation so the pool
                        // reflects actual memory usage even if this pushes
                        // pool.reserved() above the configured limit. This is
                        // safe because the memory is physically consumed and
                        // not tracking it would let other operators over-allocate
                        // against a stale pool view.
                        let join_arrays_mem = buffered_batch.join_arrays_mem;
                        self.reservation.grow(join_arrays_mem);
                        buffered_batch.reserved_amount = join_arrays_mem;
                        self.join_metrics
                            .peak_mem_used()
                            .set_max(self.reservation.size());

                        Ok(())
                    }
                    _ => internal_err!("Buffered batch has empty body"),
                }
            }
            Err(e) => exec_err!("{}. Disk spilling disabled.", e.message()),
        }?;

        self.buffered_data.batches.push_back(buffered_batch);
        Ok(())
    }

    /// Sync fast path of [`Self::advance_buffered_group`]: when the next
    /// group starts in the single remaining buffered batch and provably ends
    /// within it (the common case — a group only reaches a batch boundary
    /// once per batch), advance entirely synchronously. Returns false —
    /// leaving all state unchanged — when the async path must run instead.
    fn try_advance_buffered_group(&mut self) -> Result<bool> {
        if self.buffered_data.batches.len() != 1 {
            return Ok(false);
        }
        let head_batch = self.buffered_data.head_batch();
        if head_batch.range.end == head_batch.num_rows {
            // Fully consumed — needs dequeuing (and loading the next batch).
            return Ok(false);
        }

        if self.buffered_equality_cmp.is_none() {
            self.rebuild_buffered_equality_cmp()?;
        }
        let cmp = self.buffered_equality_cmp.as_ref().unwrap();

        // Scan the next group's extent before committing any state, so a
        // bail-out (the group may span into the next batch) leaves
        // everything untouched for the async path.
        let batch = self.buffered_data.head_batch();
        let group_start = batch.range.end;
        let mut group_end = group_start + 1;
        while group_end < batch.num_rows && cmp.is_equal(group_start, group_end) {
            group_end += 1;
        }
        if group_end == batch.num_rows {
            return Ok(false);
        }

        let batch = self.buffered_data.tail_batch_mut();
        batch.range.start = group_start;
        batch.range.end = group_end;
        self.buffered_group_matched = false;
        Ok(true)
    }

    /// Advance the buffered side to the next key group: dequeue batches
    /// fully consumed by the previous group, then collect all contiguous
    /// rows sharing the next join key (the group may span multiple buffered
    /// batches). Sets `buffered_exhausted` when no group remains.
    async fn advance_buffered_group(&mut self) -> Result<()> {
        self.buffered_group_matched = false;
        self.dequeue_consumed_buffered_batches().await?;

        if self.buffered_data.batches.is_empty() {
            // Load the batch holding the first row of the next group.
            if !self.load_next_buffered_batch().await? {
                self.buffered_exhausted = true;
                return Ok(());
            }
        } else {
            // Seed the next group at the first unconsumed row of the
            // remaining batch.
            let tail_batch = self.buffered_data.tail_batch_mut();
            tail_batch.range.start = tail_batch.range.end;
            tail_batch.range.end += 1;
        }

        self.extend_buffered_group().await
    }

    /// Dequeue buffered batches fully consumed by the previous group,
    /// producing their pending output (e.g. Full-join null-joined rows).
    async fn dequeue_consumed_buffered_batches(&mut self) -> Result<()> {
        let mut head_changed = false;
        while !self.buffered_data.batches.is_empty() {
            let head_batch = self.buffered_data.head_batch();
            if head_batch.range.end != head_batch.num_rows {
                // The next group starts within the head batch: streamed rows
                // will be joined with the head batch in the next step.
                break;
            }
            // load the spilled head batch before dequeuing
            let needed = self.get_required_batch_indices(1);
            self.restore_spilled_batches(&needed).await?;

            self.freeze_dequeuing_buffered()?;
            if let Some(mut buffered_batch) = self.pop_front_buffered_batch() {
                self.produce_buffered_not_matched(&mut buffered_batch)?;
                head_changed = true;
            }
        }
        if head_changed {
            self.streamed_buffered_cmp = None;
            self.buffered_equality_cmp = None;
        }
        Ok(())
    }

    /// Load the next non-empty buffered batch and seed a new group with its
    /// first row. Returns false when the buffered input is exhausted.
    async fn load_next_buffered_batch(&mut self) -> Result<bool> {
        loop {
            // The child's execution time is its own, not join_time.
            self.stop_join_time();
            let item = self.buffered.next().await.transpose();
            self.start_join_time();
            match item? {
                None => {
                    // Release the buffered input pipeline's resources.
                    let buffered_schema = self.buffered.schema();
                    self.buffered =
                        Box::pin(EmptyRecordBatchStream::new(buffered_schema));
                    return Ok(false);
                }
                Some(batch) => {
                    self.join_metrics.input_batches().add(1);
                    self.join_metrics.input_rows().add(batch.num_rows());

                    if batch.num_rows() > 0 {
                        let buffered_batch = BufferedBatch::try_new(
                            batch,
                            0..1,
                            &self.on_buffered,
                            self.buffered_projection.as_deref(),
                        )?;
                        self.allocate_reservation(buffered_batch)?;
                        self.streamed_buffered_cmp = None;
                        return Ok(true);
                    }
                }
            }
        }
    }

    /// Extend the current group with every following row that shares its
    /// key, loading more buffered batches as needed.
    async fn extend_buffered_group(&mut self) -> Result<()> {
        loop {
            if self.buffered_data.tail_batch().range.end
                < self.buffered_data.tail_batch().num_rows
            {
                if self.buffered_equality_cmp.is_none() {
                    self.rebuild_buffered_equality_cmp()?;
                }
                while self.buffered_data.tail_batch().range.end
                    < self.buffered_data.tail_batch().num_rows
                {
                    if self.buffered_equality_cmp.as_ref().unwrap().is_equal(
                        self.buffered_data.head_batch().range.start,
                        self.buffered_data.tail_batch().range.end,
                    ) {
                        self.buffered_data.tail_batch_mut().range.end += 1;
                    } else {
                        // Group complete within the current batch.
                        return Ok(());
                    }
                }
            } else {
                // The child's execution time is its own, not join_time.
                self.stop_join_time();
                let item = self.buffered.next().await.transpose();
                self.start_join_time();
                match item? {
                    None => {
                        // Group complete; the input is done but the group is
                        // still valid — `buffered_exhausted` is only set once
                        // it has been fully consumed and dequeued.
                        // Release the buffered input pipeline's resources.
                        let buffered_schema = self.buffered.schema();
                        self.buffered =
                            Box::pin(EmptyRecordBatchStream::new(buffered_schema));
                        return Ok(());
                    }
                    Some(batch) => {
                        // Polling batches coming concurrently as multiple partitions
                        self.join_metrics.input_batches().add(1);
                        self.join_metrics.input_rows().add(batch.num_rows());
                        if batch.num_rows() > 0 {
                            let buffered_batch = BufferedBatch::try_new(
                                batch,
                                0..0,
                                &self.on_buffered,
                                self.buffered_projection.as_deref(),
                            )?;
                            self.allocate_reservation(buffered_batch)?;
                            self.buffered_equality_cmp = None;
                        }
                    }
                }
            }
        }
    }

    /// Get comparison result of streamed row and buffered batches
    fn compare_streamed_buffered(&mut self) -> Result<Ordering> {
        if self.streamed_exhausted {
            return Ok(Ordering::Greater);
        }
        if !self.buffered_data.has_buffered_rows() {
            return Ok(Ordering::Less);
        }

        if self.streamed_buffered_cmp.is_none() {
            self.rebuild_streamed_buffered_cmp()?;
        }
        Ok(self.streamed_buffered_cmp.as_ref().unwrap().compare(
            self.streamed_batch.idx,
            self.buffered_data.head_batch().range.start,
        ))
    }

    /// Materialize ("freeze") the accumulated pairs — restoring any spilled
    /// batches they reference first — and emit completed output batches
    /// (filtered joins emit through the deferred-filtering gate instead).
    async fn freeze_and_emit(
        &mut self,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        self.restore_spilled_batches_for_freeze().await?;
        self.freeze_all()?;

        if !self.deferred_filtering
            && self
                .joined_record_batches
                .joined_batches
                .has_completed_batch()
        {
            self.emit_completed_joined_batches(emitter).await;
        }
        Ok(())
    }

    fn freeze_all(&mut self) -> Result<()> {
        self.freeze_buffered(self.buffered_data.batches.len())?;
        self.freeze_streamed()?;

        // After freezing, metadata should be aligned
        self.joined_record_batches
            .filter_metadata
            .debug_assert_metadata_aligned();

        Ok(())
    }

    // Produces and stages record batches to ensure dequeued buffered batch
    // no longer needed:
    //   1. freezes all indices joined to streamed side
    //   2. freezes NULLs joined to dequeued buffered batch to "release" it
    fn freeze_dequeuing_buffered(&mut self) -> Result<()> {
        self.freeze_streamed()?;
        // Only freeze and produce the first batch in buffered_data as the batch is fully processed
        self.freeze_buffered(1)?;

        // After freezing, metadata should be aligned
        self.joined_record_batches
            .filter_metadata
            .debug_assert_metadata_aligned();

        Ok(())
    }

    // Produces and stages record batch from buffered indices with corresponding
    // NULLs on streamed side.
    //
    // Applicable only in case of Full join.
    //
    fn freeze_buffered(&mut self, batch_count: usize) -> Result<()> {
        if self.join_type != JoinType::Full {
            return Ok(());
        }
        for buffered_batch in self.buffered_data.batches.range_mut(..batch_count) {
            let buffered_indices = UInt64Array::from_iter_values(
                buffered_batch.null_joined.iter().map(|&index| index as u64),
            );
            if let Some(record_batch) = produce_buffered_null_batch(
                &self.schema,
                &self.streamed_schema,
                &self.streamed_columns,
                &buffered_indices,
                buffered_batch,
                &self.buffered_columns,
            )? {
                self.joined_record_batches
                    .push_batch_with_null_metadata(record_batch, self.join_type);
            }
            buffered_batch.null_joined.clear();
        }
        Ok(())
    }

    fn produce_buffered_not_matched(
        &mut self,
        buffered_batch: &mut BufferedBatch,
    ) -> Result<()> {
        if self.join_type != JoinType::Full {
            return Ok(());
        }

        // Collect buffered rows that matched on join keys but had every
        // filter evaluation fail — these must be emitted with NULLs on
        // the streamed side to satisfy full outer join semantics.
        let not_matched_buffered_indices = buffered_batch
            .join_filter_status
            .iter()
            .enumerate()
            .filter_map(|(i, state)| {
                matches!(state, FilterState::AllFailed).then_some(i as u64)
            })
            .collect::<Vec<_>>();

        let buffered_indices = UInt64Array::from(not_matched_buffered_indices);

        if let Some(record_batch) = produce_buffered_null_batch(
            &self.schema,
            &self.streamed_schema,
            &self.streamed_columns,
            &buffered_indices,
            buffered_batch,
            &self.buffered_columns,
        )? {
            self.joined_record_batches
                .push_batch_with_null_metadata(record_batch, self.join_type);
        }
        buffered_batch
            .join_filter_status
            .fill(FilterState::Unvisited);

        Ok(())
    }

    /// Materializes the pairs of the streamed batch that are not frozen yet and
    /// stages them for output.
    fn freeze_streamed(&mut self) -> Result<()> {
        if self.streamed_batch.runs.is_empty() {
            return Ok(());
        }
        let mut runs = take(&mut self.streamed_batch.runs);
        let num_pairs = take(&mut self.streamed_batch.num_output_rows);
        let frozen = self.freeze_runs(&runs, num_pairs);
        // Keep the vector, whose capacity the next pairs reuse.
        runs.clear();
        self.streamed_batch.runs = runs;
        frozen
    }

    /// Materializes the `num_pairs` pairs of `runs`, evaluates the join filter on
    /// them, and stages the result for output.
    fn freeze_runs(&mut self, runs: &[PairRun], num_pairs: usize) -> Result<()> {
        let summary = RunsSummary::new(runs, num_pairs);
        if summary.batches.is_none() {
            // Streamed rows that no buffered row matches. They need no filter
            // correction, but go through the deferred pipeline when there is one,
            // which keeps the output order.
            let streamed_columns = StreamedRows::new(runs, num_pairs, &summary)
                .columns(&self.streamed_batch.batch, &self.streamed_columns)?;
            let buffered_columns = create_unmatched_columns(
                &self.buffered_schema,
                &self.buffered_columns,
                num_pairs,
            );
            let batch = new_batch(
                &self.schema,
                self.join_columns(streamed_columns, buffered_columns),
                num_pairs,
            )?;
            if self.deferred_filtering {
                self.joined_record_batches
                    .push_batch_with_null_metadata(batch, self.join_type);
            } else {
                self.joined_record_batches
                    .push_batch_without_metadata(batch);
            }
            return Ok(());
        }

        let frozen = self.materialize_pairs(runs, num_pairs, &summary)?;
        // Track which buffered rows had all filter matches fail, so full join can
        // emit them as null-joined later.
        if self.join_type == JoinType::Full
            && let Some(passed) = &frozen.passed
        {
            let mut offset = 0;
            for run in runs {
                if let Some(batch) = run.buffered_batch {
                    let status = &mut self.buffered_data.batches[batch]
                        .join_filter_status[run.buffered_row..run.buffered_row + run.len];
                    for (i, state) in status.iter_mut().enumerate() {
                        if *state != FilterState::SomePassed {
                            *state = if passed.value(offset + i) {
                                FilterState::SomePassed
                            } else {
                                FilterState::AllFailed
                            };
                        }
                    }
                }
                offset += run.len;
            }
        }
        match frozen.metadata {
            Some((streamed_rows, passed)) => {
                self.joined_record_batches.push_batch_with_filter_metadata(
                    frozen.batch,
                    &streamed_rows,
                    &passed,
                    self.streamed_batch_counter,
                    self.join_type,
                )
            }
            None if frozen.batch.num_rows() > 0 => self
                .joined_record_batches
                .push_batch_without_metadata(frozen.batch),
            None => {}
        }
        Ok(())
    }

    /// Materializes the `num_pairs` pairs of `runs`, of which some have a
    /// buffered row, and evaluates the join filter on them.
    ///
    /// When the join filters first (see [`Self::filter_first`]), the filter runs
    /// on just the columns it reads, and only the pairs that pass are
    /// materialized. That saves most of the freeze when the filter rejects most
    /// pairs of a many-to-many join. An outer join also keeps the first pair of
    /// each streamed row whose pairs all fail, which the deferred filter
    /// null-joins unless another freeze passes one of the row's pairs.
    ///
    /// Otherwise, and when both sides' rows form ranges, as in a 1:1 join, so
    /// that the columns materialize as slices, it materializes every pair and
    /// then filters them.
    fn materialize_pairs(
        &self,
        runs: &[PairRun],
        num_pairs: usize,
        summary: &RunsSummary,
    ) -> Result<FrozenPairs> {
        let streamed_rows = StreamedRows::new(runs, num_pairs, summary);
        let buffered_rows = self.buffered_rows(runs, num_pairs, summary)?;
        let filter = match &self.filter {
            // An outer join keeps a pair of each streamed row, so filtering first
            // saves nothing when every row has one pair.
            Some(filter)
                if self.filter_first
                    && !(streamed_rows.is_range() && buffered_rows.is_range())
                    && (!self.deferred_filtering || num_pairs > runs.len()) =>
            {
                filter
            }
            filter => {
                return self.materialize_all_pairs(
                    filter.as_ref(),
                    &streamed_rows,
                    &buffered_rows,
                    num_pairs,
                );
            }
        };

        let streamed_batch = &self.streamed_batch.batch;
        let streamed_filter_arrays =
            streamed_rows.columns(streamed_batch, &self.streamed_filter_columns)?;
        let buffered_filter_arrays =
            buffered_rows.columns(&self.buffered_filter_columns)?;
        let mut streamed_arrays = streamed_filter_arrays.iter().cloned();
        let mut buffered_arrays = buffered_filter_arrays.iter().cloned();
        let columns = filter
            .column_indices()
            .iter()
            .map(|column_index| {
                if column_index.side == self.streamed_side() {
                    streamed_arrays.next().ok_or_else(|| {
                        internal_datafusion_err!("missing streamed filter column")
                    })
                } else {
                    buffered_arrays.next().ok_or_else(|| {
                        internal_datafusion_err!("missing buffered filter column")
                    })
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = self
            .filter_schema
            .as_ref()
            .unwrap_or_else(|| filter.schema());
        let passed = evaluate_join_filter(filter, schema, columns, num_pairs)?;
        let kept = if self.deferred_filtering {
            passed_or_first_of_row(runs, &passed)
        } else {
            passed.clone()
        };
        let num_kept = kept.true_count();
        if num_kept == 0 {
            return Ok(FrozenPairs {
                batch: RecordBatch::new_empty(Arc::clone(&self.schema)),
                metadata: None,
                passed: Some(passed),
            });
        }

        // Filter the filter's columns once, and gather the other emitted columns
        // for the pairs that are kept.
        let predicate = FilterBuilder::new(&kept).optimize().build();
        let all_kept = num_kept == num_pairs;
        let kept_streamed = if all_kept {
            streamed_rows
        } else {
            streamed_rows.filter(&predicate, &kept)?
        };
        let streamed_columns = output_columns(
            &self.streamed_columns,
            &self.streamed_filter_columns,
            &streamed_filter_arrays,
            &predicate,
            |others| kept_streamed.columns(streamed_batch, others),
        )?;
        let buffered_columns = output_columns(
            &self.buffered_columns,
            &self.buffered_filter_columns,
            &buffered_filter_arrays,
            &predicate,
            |others| {
                if all_kept {
                    buffered_rows.columns(others)
                } else {
                    buffered_rows.filter(&predicate, &kept)?.columns(others)
                }
            },
        )?;
        let batch = new_batch(
            &self.schema,
            self.join_columns(streamed_columns, buffered_columns),
            num_kept,
        )?;
        let metadata = if self.deferred_filtering {
            let passed = predicate.filter(&passed)?;
            Some((kept_streamed.indices(), as_boolean_array(&passed)?.clone()))
        } else {
            None
        };
        Ok(FrozenPairs {
            batch,
            metadata,
            passed: Some(passed),
        })
    }

    /// Materializes every pair, then evaluates `filter`, if any, on them.
    fn materialize_all_pairs(
        &self,
        filter: Option<&JoinFilter>,
        streamed_rows: &StreamedRows,
        buffered_rows: &BufferedRows,
        num_pairs: usize,
    ) -> Result<FrozenPairs> {
        let mut streamed_columns = streamed_rows
            .columns(&self.streamed_batch.batch, &self.streamed_gathered_columns)?;
        let mut buffered_columns =
            buffered_rows.columns(&self.buffered_gathered_columns)?;

        // `get_filter_columns` takes arrays in join-side order. For a Right join
        // the streamed side is the join's right input, hence the swap.
        let filter_columns = if self.join_type == JoinType::Right {
            get_filter_columns(filter, &buffered_columns, &streamed_columns)?
        } else {
            get_filter_columns(filter, &streamed_columns, &buffered_columns)?
        };
        streamed_columns.truncate(self.streamed_columns.len());
        buffered_columns.truncate(self.buffered_columns.len());
        let batch = new_batch(
            &self.schema,
            self.join_columns(streamed_columns, buffered_columns),
            num_pairs,
        )?;

        // A filter that reads no columns (e.g. a bound parameter or a volatile
        // function) still has to be evaluated, so key on the filter itself.
        let Some(filter) = filter else {
            return Ok(FrozenPairs {
                batch,
                metadata: None,
                passed: None,
            });
        };
        let schema = self
            .filter_schema
            .as_ref()
            .unwrap_or_else(|| filter.schema());
        let passed = evaluate_join_filter(filter, schema, filter_columns, num_pairs)?;
        Ok(if self.deferred_filtering {
            FrozenPairs {
                batch,
                metadata: Some((streamed_rows.indices(), passed.clone())),
                passed: Some(passed),
            }
        } else {
            FrozenPairs {
                batch: filter_record_batch(&batch, &passed)?,
                metadata: None,
                passed: Some(passed),
            }
        })
    }

    /// The side of the join's filter that the streamed input is on.
    fn streamed_side(&self) -> JoinSide {
        if self.join_type == JoinType::Right {
            JoinSide::Right
        } else {
            JoinSide::Left
        }
    }

    /// The output columns, given the streamed and the buffered ones.
    fn join_columns(
        &self,
        streamed_columns: Vec<ArrayRef>,
        buffered_columns: Vec<ArrayRef>,
    ) -> Vec<ArrayRef> {
        if self.join_type == JoinType::Right {
            [buffered_columns, streamed_columns].concat()
        } else {
            [streamed_columns, buffered_columns].concat()
        }
    }

    /// Where the buffered rows of `runs`, which hold `num_pairs` pairs, are: a
    /// range of one batch, ranges of several batches when the runs are long,
    /// and otherwise a row per pair, of one batch or, with a source for
    /// `interleave`, of several. Nulls stand for pairs without a buffered row.
    fn buffered_rows(
        &self,
        runs: &[PairRun],
        num_pairs: usize,
        summary: &RunsSummary,
    ) -> Result<BufferedRows<'_>> {
        let RunsSummary {
            num_ranges,
            batches: Some((min_batch_idx, max_batch_idx)),
            nulls,
            ..
        } = *summary
        else {
            return Ok(BufferedRows::Nulls(&self.buffered_schema, num_pairs));
        };
        if num_ranges == 1 {
            let start = runs[0].buffered_row;
            return Ok(BufferedRows::Range(
                self.buffered_data.batches[min_batch_idx].in_memory()?,
                start..start + num_pairs,
            ));
        }

        // Map each distinct buffered batch to a contiguous source index for
        // `interleave` or the copied ranges. The keys are not opaque: they are
        // positions in `self.buffered_data.batches`, so the key space is dense
        // and bounded by the deque length. A direct-addressed table over
        // `min..=max` resolves every run in O(1), with no hashing and no key
        // comparison.
        //
        // The keys a freeze sees are usually a contiguous run, since
        // `scanning_advance_by` walks the deque in order. The exception is a
        // freeze that straddles a `scanning_reset`: its window wraps (the tail of
        // one streamed row's pass, then the head of the next) and leaves a gap,
        // so the table is sized by the whole group rather than by the sources
        // present. That costs O(group) for O(batch_size) of work -- but only once
        // per pass, against the O(group) of useful work the rest of the pass
        // does, so it stays O(1) amortized per pair. Measured over a
        // 524288-batch group at `batch_size` 8192, a full pass costs 1.17 ms
        // here against 11.25 ms for a hashmap.
        //
        // A linear `position()` scan over `source_batches` is not enough here,
        // even though a freeze holds at most `batch_size` pairs.
        // `pair_streamed_row_with_group` restarts the buffered scan at batch 0
        // for *every* streamed row of the key group (`scanning_reset`), so the
        // run sequence cycles `0,1,..,S-1,0,1,..` and the run count is not
        // bounded by the distinct-source count `S`. The scan is then
        // O(runs * S), and nothing bounds `S`: `SortMergeJoinExec` accepts
        // arbitrary `ExecutionPlan` children, so one emitting tiny batches pushes
        // `S` towards `batch_size`.
        //
        // Measured over 8192 rows in 2048 runs, against a
        // `HashMap<usize, usize>` built in one pass and read back in a second:
        //
        //   distinct sources |  hashmap  |  linear scan  |  direct table
        //   -----------------+-----------+---------------+--------------
        //                  4 |   19.7 us |       4.5 us  |      4.8 us
        //                 32 |   20.7 us |      13.0 us  |      5.0 us
        //                128 |   23.5 us |      42.7 us  |      5.1 us
        //               1024 |   48.1 us |     281.7 us  |      5.8 us
        //               8192 |  293.3 us |    8347.6 us  |     16.9 us
        //
        // The last row is the degenerate shape a one-row-per-batch child
        // produces: 8192 runs of a single row each, all from distinct buffered
        // batches. 8.3 ms of index construction, in one freeze.
        //
        // The table ties the scan where the scan is at its best (a handful of
        // sources): both stay in L1 and neither hashes, whereas
        // `std::collections::HashMap` uses SipHash-1-3 and pays several ns of
        // serial latency before each probe begins. Unlike the scan, it stays
        // flat. `source_batches` has to be built regardless (`source_data` is
        // gathered from it), so the table is the only added state, and it is
        // transient: sized to the span this freeze touches rather than held
        // across freezes.
        //
        // Every key indexes the live buffered deque -- this is what keeps the key
        // space dense, and what makes `source_data` below safe.
        debug_assert!(
            max_batch_idx < self.buffered_data.batches.len(),
            "buffered batch index {max_batch_idx} outside the buffered deque"
        );
        // Sentinel for "no source index assigned to this buffered batch yet".
        const UNSEEN: usize = usize::MAX;
        let mut source_of_batch = vec![UNSEEN; max_batch_idx - min_batch_idx + 1];
        let mut source_batches: Vec<usize> = vec![];
        if min_batch_idx == max_batch_idx {
            source_of_batch[0] = 0;
            source_batches.push(min_batch_idx);
        } else {
            for batch_idx in runs.iter().filter_map(|run| run.buffered_batch) {
                let slot = &mut source_of_batch[batch_idx - min_batch_idx];
                if *slot == UNSEEN {
                    *slot = source_batches.len();
                    source_batches.push(batch_idx);
                }
            }
        }
        // Read each source batch once (spilled batches require disk I/O).
        let batches = source_batches
            .iter()
            .map(|&idx| self.buffered_data.batches[idx].in_memory())
            .collect::<Result<Vec<_>>>()?;
        let source = |range: CopiedRange| CopiedRange {
            source: range
                .source
                .map(|batch_idx| source_of_batch[batch_idx - min_batch_idx]),
            ..range
        };
        Ok(if num_pairs >= num_ranges * MIN_COPIED_RUN_LEN {
            BufferedRows::Ranges {
                batches,
                ranges: buffered_ranges(runs).map(source).collect(),
                num_rows: num_pairs,
            }
        } else {
            // Gathering row by row needs no merged ranges.
            let ranges = runs.iter().map(|run| {
                source(CopiedRange {
                    source: run.buffered_batch,
                    start: run.buffered_row,
                    len: run.len,
                })
            });
            gather_ranges(batches, ranges, nulls, num_pairs)
        })
    }

    fn filter_joined_batch(&mut self) -> Result<RecordBatch> {
        // Metadata should be aligned before processing
        self.joined_record_batches
            .filter_metadata
            .debug_assert_metadata_aligned();

        let record_batch = self.joined_record_batches.concat_batches(&self.schema)?;
        let (mut out_indices, mut out_mask, mut batch_ids) =
            self.joined_record_batches.filter_metadata.finish_metadata();
        let default_batch_ids: Vec<usize>;

        // If only nulls come in and indices sizes doesn't match with expected record batch count
        // generate missing indices
        // Happens for null joined batches for Full Join
        if out_indices.null_count() == out_indices.len()
            && out_indices.len() != record_batch.num_rows()
        {
            out_mask = BooleanArray::from(vec![None; record_batch.num_rows()]);
            out_indices = UInt64Array::from(vec![None; record_batch.num_rows()]);
            default_batch_ids = vec![0; record_batch.num_rows()];
            batch_ids = &default_batch_ids;
        }

        // After potential reconstruction, metadata should align with batch row count
        debug_assert_eq!(
            out_indices.len(),
            record_batch.num_rows(),
            "out_indices length should match record_batch row count"
        );
        debug_assert_eq!(
            out_mask.len(),
            record_batch.num_rows(),
            "out_mask length should match record_batch row count (unless empty)"
        );
        debug_assert_eq!(
            batch_ids.len(),
            record_batch.num_rows(),
            "batch_ids length should match record_batch row count"
        );

        if out_mask.is_empty() {
            self.joined_record_batches
                .clear_batches(&self.schema, self.batch_size);
            return Ok(record_batch);
        }

        // Validate inputs to get_corrected_filter_mask
        debug_assert_eq!(
            out_indices.len(),
            out_mask.len(),
            "out_indices and out_mask must have same length for get_corrected_filter_mask"
        );
        debug_assert_eq!(
            batch_ids.len(),
            out_mask.len(),
            "batch_ids and out_mask must have same length for get_corrected_filter_mask"
        );

        let maybe_corrected_mask = get_corrected_filter_mask(
            self.join_type,
            &out_indices,
            batch_ids,
            &out_mask,
            record_batch.num_rows(),
        );

        let corrected_mask = if let Some(ref filtered_join_mask) = maybe_corrected_mask {
            filtered_join_mask
        } else {
            &out_mask
        };

        self.filter_record_batch_by_join_type(&record_batch, corrected_mask)
    }

    fn filter_record_batch_by_join_type(
        &mut self,
        record_batch: &RecordBatch,
        corrected_mask: &BooleanArray,
    ) -> Result<RecordBatch> {
        let filtered_record_batch = filter_record_batch_by_join_type(
            record_batch,
            corrected_mask,
            self.join_type,
            &self.schema,
            self.buffered_columns.len(),
        )?;

        self.joined_record_batches
            .clear(&self.schema, self.batch_size);

        Ok(filtered_record_batch)
    }
}

/// Materializes the `columns` of `batch` at `indices`, as slices when the
/// indices form a range.
fn materialize_columns(
    batch: &RecordBatch,
    indices: &UInt64Array,
    columns: &[usize],
) -> Result<Vec<ArrayRef>> {
    if columns.is_empty() {
        return Ok(vec![]);
    }
    let arrays = columns.iter().map(|&c| batch.column(c));
    if let Some(range) = is_contiguous_range(indices) {
        Ok(arrays.map(|a| a.slice(range.start, range.len())).collect())
    } else {
        arrays
            .map(|a| Ok(compute::take(a.as_ref(), indices, None)?))
            .collect()
    }
}

/// Null `columns` of `schema`, `size` rows long.
fn create_unmatched_columns(
    schema: &Schema,
    columns: &[usize],
    size: usize,
) -> Vec<ArrayRef> {
    columns
        .iter()
        .map(|&c| new_null_array(schema.field(c).data_type(), size))
        .collect()
}

/// A batch of `num_rows` rows, which may have no columns.
fn new_batch(
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
    num_rows: usize,
) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )?)
}

fn produce_buffered_null_batch(
    schema: &SchemaRef,
    streamed_schema: &SchemaRef,
    streamed_columns: &[usize],
    buffered_indices: &PrimitiveArray<UInt64Type>,
    buffered_batch: &BufferedBatch,
    buffered_columns: &[usize],
) -> Result<Option<RecordBatch>> {
    if buffered_indices.is_empty() {
        return Ok(None);
    }

    // Take buffered (right) columns
    let right_columns = materialize_columns(
        buffered_batch.in_memory()?,
        buffered_indices,
        buffered_columns,
    )?;

    // Create null streamed (left) columns
    let mut left_columns = create_unmatched_columns(
        streamed_schema,
        streamed_columns,
        buffered_indices.len(),
    );

    left_columns.extend(right_columns);

    Ok(Some(new_batch(
        schema,
        left_columns,
        buffered_indices.len(),
    )?))
}

/// Checks if a `UInt64Array` contains a contiguous ascending range (e.g. \[3,4,5,6\]).
/// Returns `Some(start..start+len)` if so, `None` otherwise.
/// This allows replacing an O(n) `take` with an O(1) `slice`.
#[inline]
fn is_contiguous_range(indices: &UInt64Array) -> Option<Range<usize>> {
    if indices.is_empty() || indices.null_count() > 0 {
        return None;
    }
    let values = indices.values();
    let start = values[0];
    let len = values.len() as u64;
    // Quick rejection: if last element doesn't match expected, not contiguous
    if values[values.len() - 1] != start + len - 1 {
        return None;
    }
    // Verify every element is sequential (handles duplicates and gaps)
    for i in 1..values.len() {
        if values[i] != start + i as u64 {
            return None;
        }
    }
    Some(start as usize..(start + len) as usize)
}

/// One side's emitted `columns` for the pairs that passed the filter. The
/// filter's columns are already gathered for every pair in `filter_arrays`, so
/// `predicate` filters them, and `gather` materializes the other columns.
fn output_columns(
    columns: &[usize],
    filter_columns: &[usize],
    filter_arrays: &[ArrayRef],
    predicate: &FilterPredicate,
    gather: impl FnOnce(&[usize]) -> Result<Vec<ArrayRef>>,
) -> Result<Vec<ArrayRef>> {
    let others: Vec<usize> = columns
        .iter()
        .copied()
        .filter(|c| !filter_columns.contains(c))
        .collect();
    let mut gathered = if others.is_empty() {
        vec![]
    } else {
        gather(&others)?
    }
    .into_iter();
    columns
        .iter()
        .map(|&c| match filter_columns.iter().position(|&f| f == c) {
            Some(i) => Ok(predicate.filter(filter_arrays[i].as_ref())?),
            None => gathered
                .next()
                .ok_or_else(|| internal_datafusion_err!("missing output column")),
        })
        .collect()
}

/// Evaluates `filter` over `num_rows` pairs whose `columns` follow the filter's
/// intermediate `schema`, and returns which pairs pass. A NULL result does not
/// pass, as in SQL.
fn evaluate_join_filter(
    filter: &JoinFilter,
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
    num_rows: usize,
) -> Result<BooleanArray> {
    // A filter that reads no columns (e.g. a bound parameter or a volatile
    // function) still has to be evaluated, so the batch carries its row count.
    let batch = new_batch(schema, columns, num_rows)?;
    let result = filter.expression().evaluate(&batch)?.into_array(num_rows)?;
    Ok(boolean_mask_from_filter(as_boolean_array(&result)?))
}

/// Buffered data contains all buffered batches with one unique join key
#[derive(Debug, Default)]
pub(super) struct BufferedData {
    /// Buffered batches with the same key
    pub batches: VecDeque<BufferedBatch>,
    /// current scanning batch index used by the group-scan phase
    pub scanning_batch_idx: usize,
    /// current scanning offset used by the group-scan phase
    pub scanning_offset: usize,
}

impl BufferedData {
    pub fn head_batch(&self) -> &BufferedBatch {
        self.batches.front().unwrap()
    }

    pub fn tail_batch(&self) -> &BufferedBatch {
        self.batches.back().unwrap()
    }

    pub fn tail_batch_mut(&mut self) -> &mut BufferedBatch {
        self.batches.back_mut().unwrap()
    }

    pub fn has_buffered_rows(&self) -> bool {
        self.batches.iter().any(|batch| !batch.range.is_empty())
    }

    pub fn scanning_reset(&mut self) {
        self.scanning_batch_idx = 0;
        self.scanning_offset = 0;
    }

    /// Advances the scan by `n` rows, which must not pass the end of the scanning
    /// batch, then skips to the next batch that has rows left.
    pub fn scanning_advance_by(&mut self, n: usize) {
        self.scanning_offset += n;
        debug_assert!(self.scanning_offset <= self.scanning_batch().range.len());
        while !self.scanning_finished() && self.scanning_batch_finished() {
            self.scanning_batch_idx += 1;
            self.scanning_offset = 0;
        }
    }

    pub fn scanning_batch(&self) -> &BufferedBatch {
        &self.batches[self.scanning_batch_idx]
    }

    pub fn scanning_batch_mut(&mut self) -> &mut BufferedBatch {
        &mut self.batches[self.scanning_batch_idx]
    }

    pub fn scanning_idx(&self) -> usize {
        self.scanning_batch().range.start + self.scanning_offset
    }

    /// The rows of the scanning batch that the scan has not reached yet.
    pub fn scanning_remaining(&self) -> Range<usize> {
        let range = &self.scanning_batch().range;
        range.start + self.scanning_offset..range.end
    }

    pub fn scanning_batch_finished(&self) -> bool {
        self.scanning_offset == self.scanning_batch().range.len()
    }

    pub fn scanning_finished(&self) -> bool {
        self.scanning_batch_idx == self.batches.len()
    }
}

/// Build the `BatchCoalescer` used for staging join output.
///
/// `biggest_coalesce_batch_size` lets batches larger than half the target
/// pass through without being copied into the coalescer's buffer.
fn new_output_coalescer(schema: SchemaRef, batch_size: usize) -> BatchCoalescer {
    BatchCoalescer::new(schema, batch_size)
        .with_biggest_coalesce_batch_size(Some(batch_size / 2))
}

/// Evaluate the join key expressions against `batch`.
fn join_arrays(
    batch: &RecordBatch,
    on_column: &[PhysicalExprRef],
) -> Result<Vec<ArrayRef>> {
    let num_rows = batch.num_rows();
    on_column
        .iter()
        .map(|c| c.evaluate(batch)?.into_array(num_rows))
        .collect()
}
