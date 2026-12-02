// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Bloom filter membership test over the build side keys of a hash join, for
//! the join's dynamic filter.
//!
//! The filter is sized for the number of keys of all build partitions, so no
//! task fills a filter before every partition has reported its number of keys.
//! Then the tasks of the partitions fill it together (see
//! [`BloomFilterBuilder`]):
//!
//! ```text
//! partition 0: build map ─ report ┐                  ┌ fill ─┐
//! partition 1: build map ─ report ┼ size the filter ─┼ fill ─┼ publish
//! partition 2: build map ─ report ┘                  └ fill ─┘
//! ```

use std::fmt::{self, Display};
use std::hash::Hash;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use datafusion_common::hash_utils::create_hashes;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion_expr::ColumnarValue;
use datafusion_expr_common::dyn_eq::DynHash;
use datafusion_physical_expr_common::physical_expr::{PhysicalExpr, PhysicalExprRef};
use parking_lot::Mutex;
use parquet::bloom_filter::Sbbf;

use crate::joins::hash_join::exec::HASH_JOIN_SEED;
use crate::joins::key_range_bitmap::KeyRangeBitmap;

/// Sizing options of a [`BloomFilterExpr`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct BloomFilterOptions {
    /// Target false positive probability.
    pub(crate) fpp: f64,
    /// Largest filter, in bytes. A build side that needs a larger filter at
    /// `fpp` gets no bloom filter.
    pub(crate) max_bytes: usize,
    /// Do not use the filter when its estimated false positive probability is
    /// above this value.
    pub(crate) max_fpp: f64,
}

impl BloomFilterOptions {
    /// Bytes that [`Sbbf::new_with_num_of_bytes`] allocates for `num_distinct`
    /// keys at `fpp`, or `None` when that is more than `max_bytes`.
    fn bytes(&self, num_distinct: usize) -> Option<usize> {
        let bits = -8.0 * num_distinct as f64 / (1.0 - self.fpp.powf(1.0 / 8.0)).ln();
        let bytes = ((bits / 8.0) as usize)
            .max(32)
            .checked_next_power_of_two()?;
        (bytes <= self.max_bytes).then_some(bytes)
    }
}

fn parquet_err(e: parquet::errors::ParquetError) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// Rows hashed at a time when filling a filter.
pub(crate) const HASH_BATCH_SIZE: usize = 8192;

/// Hashes `keys` like the hash join and calls `f` with the hashes of each
/// batch of rows. A row with a NULL key gets no hash.
pub(crate) fn for_each_hash_batch(
    keys: &[ArrayRef],
    f: &mut dyn FnMut(&[u64]),
) -> Result<()> {
    let num_rows = keys.first().map_or(0, |k| k.len());
    let mut hashes = Vec::with_capacity(HASH_BATCH_SIZE.min(num_rows));
    for offset in (0..num_rows).step_by(HASH_BATCH_SIZE) {
        let len = HASH_BATCH_SIZE.min(num_rows - offset);
        let batch: Vec<ArrayRef> = keys.iter().map(|k| k.slice(offset, len)).collect();
        hashes.clear();
        hashes.resize(len, 0);
        create_hashes(&batch, HASH_JOIN_SEED.random_state(), &mut hashes)?;
        if let Some(valid) = valid_rows(&batch) {
            let mut num_valid = 0;
            for i in valid.valid_indices() {
                hashes[num_valid] = hashes[i];
                num_valid += 1;
            }
            hashes.truncate(num_valid);
        }
        f(&hashes);
    }
    Ok(())
}

/// The rows where no key is NULL, or `None` when no key has NULLs.
fn valid_rows(keys: &[ArrayRef]) -> Option<NullBuffer> {
    let nulls: Vec<_> = keys.iter().map(|k| k.logical_nulls()).collect();
    NullBuffer::union_many(nulls.iter().map(Option::as_ref))
}

/// Passes the hash of each distinct key of one build partition to a function.
pub(crate) type BuildKeys =
    Arc<dyn Fn(&mut dyn FnMut(&[u64])) -> Result<()> + Send + Sync>;

/// Builds one bloom filter of the keys of all build partitions, from concurrent
/// tasks that each call [`Self::fill`].
///
/// Each task fills its own filter, and the tasks OR their filters. A task takes
/// partitions until none is left, so the number of filters is at most the number
/// of worker threads, and a task that the runtime polls late delays nobody.
pub(crate) struct BloomFilterBuilder {
    state: Mutex<BuilderState>,
    bytes: usize,
    options: BloomFilterOptions,
    pool: Arc<dyn MemoryPool>,
}

struct BuilderState {
    /// Partitions that no task has taken
    partitions: Vec<BuildKeys>,
    /// Filters that no task is filling. One is here or with a task until the
    /// last task takes the result.
    filters: Vec<Filter>,
    /// Tasks that are filling or merging a filter
    tasks: usize,
    /// The keys of some partition are missing
    error: Option<DataFusionError>,
}

impl BloomFilterBuilder {
    /// A builder for the keys of `partitions`, which have `num_distinct` keys
    /// together. `None` when there is no partition, or when the filter is too
    /// large or `pool` cannot hold it.
    pub(crate) fn try_new(
        partitions: Vec<BuildKeys>,
        num_distinct: usize,
        options: BloomFilterOptions,
        pool: Arc<dyn MemoryPool>,
    ) -> Option<Self> {
        if partitions.is_empty() {
            return None;
        }
        let bytes = options.bytes(num_distinct)?;
        let filter = Filter::try_new(bytes, &pool)?;
        Some(Self {
            state: Mutex::new(BuilderState {
                partitions,
                filters: vec![filter],
                tasks: 0,
                error: None,
            }),
            bytes,
            options,
            pool,
        })
    }

    /// Adds the keys of partitions until every partition is taken. The call that
    /// completes the filter returns it, or an inner `None` when it is saturated.
    /// Every other call returns `None`.
    pub(crate) fn fill(&self) -> Option<Result<Option<Filter>>> {
        let (mut partition, spare) = {
            let mut state = self.state.lock();
            let partition = state.partitions.pop()?;
            state.tasks += 1;
            (partition, state.filters.pop())
        };
        let mut filter = match spare.or_else(|| Filter::try_new(self.bytes, &self.pool)) {
            Some(filter) => filter,
            None => {
                let mut state = self.state.lock();
                match state.filters.pop() {
                    Some(filter) => filter,
                    // The other tasks hold all filters. They look for another
                    // partition before they leave.
                    None => {
                        state.partitions.push(partition);
                        state.tasks -= 1;
                        return None;
                    }
                }
            }
        };
        loop {
            let result = partition(&mut |hashes| {
                for &hash in hashes {
                    filter.filter.insert_hash(hash);
                }
            });
            // Release the build data of the partition without the lock
            drop(partition);
            let mut state = self.state.lock();
            if let Err(e) = result {
                state.error = Some(e);
            }
            partition = loop {
                if let Some(partition) = state.partitions.pop() {
                    break partition;
                }
                if let Some(other) = state.filters.pop() {
                    drop(state);
                    let result = filter.filter.union(&other.filter);
                    drop(other);
                    state = self.state.lock();
                    if let Err(e) = result {
                        state.error = Some(parquet_err(e));
                    }
                    continue;
                }
                state.tasks -= 1;
                if state.tasks > 0 {
                    state.filters.push(filter);
                    return None;
                }
                return Some(match state.error.take() {
                    Some(e) => Err(e),
                    None => Ok(filter.finish(self.options)),
                });
            };
        }
    }
}

/// The bloom filter of a [`BloomFilterExpr`] and the reservation for its
/// memory, which is released when the filter is dropped.
pub(crate) struct Filter {
    filter: Sbbf,
    reservation: MemoryReservation,
}

impl Filter {
    /// An empty filter. `None` when `pool` cannot hold it.
    fn try_new(bytes: usize, pool: &Arc<dyn MemoryPool>) -> Option<Self> {
        let reservation = MemoryConsumer::new("HashJoinBloomFilter").register(pool);
        reservation.try_grow(bytes).ok()?;
        Some(Self {
            filter: Sbbf::new_with_num_of_bytes(bytes),
            reservation,
        })
    }

    /// Folds the filter. `None` when it is saturated.
    fn finish(mut self, options: BloomFilterOptions) -> Option<Self> {
        self.filter.fold_to_target_fpp(options.fpp);
        // A saturated filter costs CPU time and removes almost no rows
        if self.filter.estimated_fpp() > options.max_fpp {
            return None;
        }
        self.reservation.resize(self.filter.num_blocks() * 32);
        Some(self)
    }
}

/// Physical expression that tests join keys against a bloom filter of the
/// build side keys of a hash join.
///
/// The result is `true` for a row whose keys may be on the build side, and
/// `false` for a row whose keys are definitely not on the build side (or are
/// NULL). The filter holds the hash join hashes of the keys (all key columns
/// together), so it supports every key type that the hash join supports.
pub struct BloomFilterExpr {
    /// Probe side join key expressions
    on_columns: Vec<PhysicalExprRef>,
    /// `None` when no bloom filter was built
    filter: Option<Arc<Filter>>,
    /// Which parts of the build side's key range hold keys, for container pruning
    pruning_bitmap: Option<Arc<KeyRangeBitmap>>,
}

impl BloomFilterExpr {
    /// An expression that tests rows against `filter`. Without a filter, it is
    /// `true` for every row and only carries `pruning_bitmap` (see
    /// [`Self::has_filter`]).
    pub(crate) fn new(
        on_columns: Vec<PhysicalExprRef>,
        filter: Option<Filter>,
        pruning_bitmap: Option<Arc<KeyRangeBitmap>>,
    ) -> Self {
        Self {
            on_columns,
            filter: filter.map(Arc::new),
            pruning_bitmap,
        }
    }

    /// Returns `true` if the expression tests rows against a bloom filter.
    /// Without a filter it only carries the pruning bitmap.
    pub fn has_filter(&self) -> bool {
        self.filter.is_some()
    }

    /// Which parts of the build side's key range hold keys, for container pruning.
    pub fn pruning_bitmap(&self) -> Option<&Arc<KeyRangeBitmap>> {
        self.pruning_bitmap.as_ref()
    }

    /// Bytes of the bloom filter, 0 without a filter.
    #[cfg(test)]
    pub(crate) fn filter_bytes(&self) -> usize {
        self.filter
            .as_ref()
            .map_or(0, |filter| filter.filter.num_blocks() * 32)
    }

    /// The probe side key expressions.
    pub fn on_columns(&self) -> &[PhysicalExprRef] {
        &self.on_columns
    }
}

impl fmt::Debug for BloomFilterExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cols = self
            .on_columns
            .iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        write!(f, "bloom_filter({cols})")
    }
}

impl Hash for BloomFilterExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.on_columns.dyn_hash(state);
        self.filter.as_ref().map(Arc::as_ptr).hash(state);
    }
}

impl PartialEq for BloomFilterExpr {
    fn eq(&self, other: &Self) -> bool {
        self.on_columns == other.on_columns
            && match (&self.filter, &other.filter) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }
}

impl Eq for BloomFilterExpr {}

impl Display for BloomFilterExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.has_filter() {
            write!(f, "bloom_filter")
        } else {
            write!(f, "key_range_pruning")
        }
    }
}

impl PhysicalExpr for BloomFilterExpr {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.on_columns.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            on_columns: children,
            filter: self.filter.clone(),
            pruning_bitmap: self.pruning_bitmap.clone(),
        }))
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let Some(filter) = &self.filter else {
            // No filter: only the pruning bitmap, which is not tested per row
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))));
        };
        let num_rows = batch.num_rows();
        let keys = self
            .on_columns
            .iter()
            .map(|c| c.evaluate(batch)?.into_array(num_rows))
            .collect::<Result<Vec<_>>>()?;
        let mut hashes = vec![0; num_rows];
        create_hashes(&keys, HASH_JOIN_SEED.random_state(), &mut hashes)?;
        let matches = filter.filter.check_hashes(&hashes);
        // A NULL key matches no build key
        let matches = match valid_rows(&keys) {
            Some(valid) => &matches & valid.inner(),
            None => matches,
        };
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            matches, None,
        ))))
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        _ctx: &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalExprNode>> {
        use datafusion_proto_models::protobuf;
        use datafusion_proto_models::protobuf::physical_expr_node::ExprType;

        // The expression holds runtime build side
        // state that is not serialized. It is replaced with lit(true), which
        // keeps every row: the dynamic filter is only an optimization. A plan
        // that is executed again calls reset_state(), and the join builds a new
        // dynamic filter at runtime.
        let Self {
            on_columns: _,
            filter: _,
            pruning_bitmap: _,
        } = self;
        let value = datafusion_proto_common::ScalarValue {
            value: Some(datafusion_proto_common::scalar_value::Value::BoolValue(
                true,
            )),
        };
        Ok(Some(protobuf::PhysicalExprNode {
            expr_id: None,
            expr_type: Some(ExprType::Literal(value)),
        }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray};
    use arrow::datatypes::Field;
    use datafusion_execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
    use datafusion_physical_expr::expressions::Column;

    const OPTIONS: BloomFilterOptions = BloomFilterOptions {
        fpp: 0.01,
        max_bytes: 8 * 1024 * 1024,
        max_fpp: 0.15,
    };

    fn unbounded() -> Arc<dyn MemoryPool> {
        Arc::new(UnboundedMemoryPool::default())
    }

    fn expr_with(
        columns: Vec<PhysicalExprRef>,
        partitions: &[Vec<ArrayRef>],
        options: BloomFilterOptions,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<BloomFilterExpr> {
        let num_distinct = partitions.iter().map(|p| p[0].len()).sum();
        let partitions = partitions.iter().cloned().map(build_keys).collect();
        let builder = BloomFilterBuilder::try_new(
            partitions,
            num_distinct,
            options,
            Arc::clone(pool),
        )?;
        let filter = builder.fill().unwrap().unwrap()?;
        Some(BloomFilterExpr::new(columns, Some(filter), None))
    }

    fn build_keys(keys: Vec<ArrayRef>) -> BuildKeys {
        Arc::new(move |f| for_each_hash_batch(&keys, f))
    }

    fn filter_of(keys: &[ArrayRef], num_distinct: usize) -> Sbbf {
        let bytes = OPTIONS.bytes(num_distinct).unwrap();
        let mut filter = Filter::try_new(bytes, &unbounded()).unwrap().filter;
        for_each_hash_batch(keys, &mut |hashes| {
            for &hash in hashes {
                filter.insert_hash(hash);
            }
        })
        .unwrap();
        filter
    }

    fn int_keys(keys: Vec<i64>) -> Vec<ArrayRef> {
        vec![Arc::new(Int64Array::from(keys))]
    }

    fn int_expr_with(
        partitions: Vec<Vec<i64>>,
        options: BloomFilterOptions,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<BloomFilterExpr> {
        let partitions: Vec<_> = partitions.into_iter().map(int_keys).collect();
        expr_with(
            vec![Arc::new(Column::new("k", 0))],
            &partitions,
            options,
            pool,
        )
    }

    fn int_expr(partitions: Vec<Vec<i64>>) -> BloomFilterExpr {
        int_expr_with(partitions, OPTIONS, &unbounded()).unwrap()
    }

    fn int_batch(keys: Vec<Option<i64>>) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(keys))])
            .unwrap()
    }

    fn eval(expr: &BloomFilterExpr, batch: &RecordBatch) -> Vec<bool> {
        let result = expr
            .evaluate(batch)
            .unwrap()
            .into_array(batch.num_rows())
            .unwrap();
        let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        result.iter().map(|v| v.unwrap()).collect()
    }

    #[test]
    fn finds_build_keys_and_rejects_others() {
        let expr = int_expr(vec![(0..1000).collect(), (5000..6000).collect()]);
        let batch = int_batch((0..10_000).map(Some).collect());
        let result = eval(&expr, &batch);
        // No false negatives
        for k in (0..1000).chain(5000..6000) {
            assert!(result[k], "key {k} dropped");
        }
        if cfg!(feature = "force_hash_collisions") {
            return;
        }
        // Few false positives
        let false_positives = result.iter().filter(|v| **v).count() - 2000;
        assert!(false_positives < 200, "{false_positives} false positives");
    }

    #[test]
    fn null_keys_do_not_match() {
        // A NULL build key is not inserted, a NULL probe key does not match
        let build: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
        let expr = expr_with(
            vec![Arc::new(Column::new("k", 0))],
            &[vec![build]],
            OPTIONS,
            &unbounded(),
        )
        .unwrap();
        let batch = int_batch(vec![Some(1), None, Some(3)]);
        assert_eq!(eval(&expr, &batch), vec![true, false, true]);
    }

    /// ORing the partition filters gives the filter of all keys.
    #[test]
    fn keys_with_null_buffers_but_no_nulls() {
        // A null buffer can have no NULLs, e.g. after slicing off the NULL rows
        let key: ArrayRef =
            Arc::new(Int64Array::from(vec![None, Some(1), Some(2)]).slice(1, 2));
        assert!(key.logical_nulls().is_some());
        assert_eq!(valid_rows(&[Arc::clone(&key), Arc::clone(&key)]), None);
    }

    #[test]
    fn merged_filter_matches_one_filter_of_all_keys() {
        let partitions: Vec<Vec<i64>> = (0..8)
            .map(|p| (0..10_000).map(|i| (i * 7919 + p) % 1_000_000).collect())
            .collect();
        let expr = int_expr(partitions.clone());
        let all: Vec<i64> = partitions.into_iter().flatten().collect();
        let mut expected = filter_of(&int_keys(all.clone()), all.len());
        expected.fold_to_target_fpp(OPTIONS.fpp);
        let filter = &expr.filter.as_ref().unwrap().filter;
        assert_eq!(bitset(filter), bitset(&expected));
    }

    fn bitset(filter: &Sbbf) -> Vec<u8> {
        let mut bytes = vec![];
        filter.write_bitset(&mut bytes).unwrap();
        bytes
    }

    /// The published filter does not depend on how the keys are spread over the
    /// partitions, on the order of the partitions, or on the number of tasks.
    #[test]
    fn filter_does_not_depend_on_skew_or_order() {
        // (partitions, keys of one partition, keys of each other partition)
        let shapes = [
            (128, 200_000, 8),
            (128, 60_000, 2000),
            (128, 1025, 30_000),
            (128, 1, 1025),
            (1024, 10_000, 100),
            (12, 700_000, 10_000),
            (12, 1100, 100_000),
        ];
        for (n, one, rest) in shapes {
            let total = one + (n - 1) * rest;
            let expected = {
                let all = int_keys((0..total as i64).collect());
                let mut expected = filter_of(&all, total);
                expected.fold_to_target_fpp(OPTIONS.fpp);
                bitset(&expected)
            };
            for position in [0, n / 2, n - 1] {
                let mut start = 0;
                let partitions: Vec<_> = (0..n)
                    .map(|p| {
                        let len = if p == position { one } else { rest } as i64;
                        start += len;
                        build_keys(int_keys((start - len..start).collect()))
                    })
                    .collect();
                for tasks in [1, 8] {
                    let pool = unbounded();
                    let builder = BloomFilterBuilder::try_new(
                        partitions.clone(),
                        total,
                        OPTIONS,
                        Arc::clone(&pool),
                    )
                    .unwrap();
                    let filter = fill_with_tasks(&builder, tasks).unwrap().unwrap();
                    assert_eq!(
                        bitset(&filter.filter),
                        expected,
                        "{n} {one} {rest} {position} {tasks}"
                    );
                    assert_eq!(pool.reserved(), filter.filter.num_blocks() * 32);
                }
            }
        }
    }

    /// Calls `fill` from `tasks` threads. Exactly one call returns the result.
    fn fill_with_tasks(
        builder: &BloomFilterBuilder,
        tasks: usize,
    ) -> Result<Option<Filter>> {
        let results: Vec<_> = std::thread::scope(|s| {
            let tasks: Vec<_> = (0..tasks).map(|_| s.spawn(|| builder.fill())).collect();
            tasks
                .into_iter()
                .filter_map(|t| t.join().unwrap())
                .collect()
        });
        assert_eq!(results.len(), 1);
        results.into_iter().next().unwrap()
    }

    /// A pool that holds one filter is enough for any number of tasks.
    #[test]
    fn tasks_share_the_filters_that_fit_the_pool() {
        let bytes = OPTIONS.bytes(128 * 2000).unwrap();
        let all = int_keys((0..128 * 2000).collect());
        let mut expected = filter_of(&all, 128 * 2000);
        expected.fold_to_target_fpp(OPTIONS.fpp);
        for filters in [1, 2] {
            for _ in 0..20 {
                let pool: Arc<dyn MemoryPool> =
                    Arc::new(GreedyMemoryPool::new(bytes * filters));
                let partitions = (0..128)
                    .map(|p| build_keys(int_keys((p * 2000..(p + 1) * 2000).collect())))
                    .collect();
                let builder = BloomFilterBuilder::try_new(
                    partitions,
                    128 * 2000,
                    OPTIONS,
                    Arc::clone(&pool),
                )
                .unwrap();
                let filter = fill_with_tasks(&builder, 8).unwrap().unwrap();
                assert_eq!(bitset(&filter.filter), bitset(&expected));
                drop((filter, builder));
                assert_eq!(pool.reserved(), 0);
            }
        }
    }

    /// A build side that is too large reads no key and reserves no memory.
    #[test]
    fn too_large_build_side_does_no_work() {
        let pool = unbounded();
        let keys: BuildKeys = Arc::new(|_| panic!("reads keys"));
        let total = 8 * 1024 * 1024;
        assert_eq!(OPTIONS.bytes(total), None);
        let partitions = vec![keys; 128];
        assert!(
            BloomFilterBuilder::try_new(partitions, total, OPTIONS, Arc::clone(&pool))
                .is_none()
        );
        assert_eq!(pool.reserved(), 0);
    }

    /// A filter that misses the keys of a partition is never used.
    #[test]
    fn error_in_one_partition_is_returned() {
        for tasks in [1, 8] {
            let mut partitions: Vec<_> = (0..64)
                .map(|p| build_keys(int_keys((p * 100..(p + 1) * 100).collect())))
                .collect();
            partitions[20] =
                Arc::new(|_| datafusion_common::exec_err!("cannot read keys"));
            let pool = unbounded();
            let builder =
                BloomFilterBuilder::try_new(partitions, 6400, OPTIONS, Arc::clone(&pool))
                    .unwrap();
            let error = fill_with_tasks(&builder, tasks).err().unwrap();
            assert!(error.to_string().contains("cannot read keys"), "{error}");
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// The limit applies to the allocated size, which is a power of two.
    #[test]
    fn rounded_size_respects_the_limit() {
        let options = |max_bytes| BloomFilterOptions {
            max_bytes,
            ..OPTIONS
        };
        assert_eq!(options(1000).bytes(800), None);
        assert_eq!(options(1024).bytes(800), Some(1024));
    }

    /// A build side that needs a filter larger than `max_bytes` at the target
    /// fpp gets no bloom filter: it is too big to be useful.
    #[test]
    fn too_big_build_side_has_no_filter() {
        let options = BloomFilterOptions {
            max_bytes: 1024,
            ..OPTIONS
        };
        assert!(
            int_expr_with(vec![(0..10_000).collect()], options, &unbounded()).is_none()
        );
        assert!(int_expr_with(vec![(0..100).collect()], options, &unbounded()).is_some());
    }

    /// A saturated filter is not used.
    #[cfg(not(feature = "force_hash_collisions"))]
    #[test]
    fn saturated_filter_is_not_used() {
        // Sized for 2k keys, filled with 100k keys
        let keys = build_keys(int_keys((0..100_000).collect()));
        let builder =
            BloomFilterBuilder::try_new(vec![keys], 2000, OPTIONS, unbounded()).unwrap();
        let filter = builder.fill().unwrap().unwrap();
        let expr =
            BloomFilterExpr::new(vec![Arc::new(Column::new("k", 0))], filter, None);
        assert!(!expr.has_filter());
        assert_eq!(expr.to_string(), "key_range_pruning");
        let batch = int_batch(vec![Some(-1)]);
        assert_eq!(eval(&expr, &batch), vec![true]);
    }

    /// The filter memory is charged to the pool and released on drop.
    #[test]
    fn memory_is_reserved_and_released() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let expr = int_expr_with(vec![(0..100_000).collect()], OPTIONS, &pool).unwrap();
        let built = &expr.filter.as_ref().unwrap().filter;
        assert_eq!(pool.reserved(), built.num_blocks() * 32);
        drop(expr);
        assert_eq!(pool.reserved(), 0);
    }

    /// When the pool cannot hold the filter, no filter is built. The query
    /// does not fail.
    #[test]
    fn small_memory_pool_skips_the_filter() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        assert!(int_expr_with(vec![(0..100_000).collect()], OPTIONS, &pool).is_none());
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn multi_column_keys() {
        let keys = vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
        ];
        let expr = expr_with(
            vec![Arc::new(Column::new("k", 0)), Arc::new(Column::new("s", 1))],
            &[keys],
            OPTIONS,
            &unbounded(),
        )
        .unwrap();
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 1, 99])),
                Arc::new(StringArray::from(vec!["a", "b", "zzz", "a"])),
            ],
        )
        .unwrap();
        let miss = cfg!(feature = "force_hash_collisions");
        assert_eq!(eval(&expr, &batch), vec![true, true, miss, miss]);
    }

    /// Any key type the hash join hashes is supported, floats included.
    #[test]
    fn float_keys() {
        let keys: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5]));
        let expr = expr_with(
            vec![Arc::new(Column::new("f", 0))],
            &[vec![keys]],
            OPTIONS,
            &unbounded(),
        )
        .unwrap();
        let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5]))],
        )
        .unwrap();
        let miss = cfg!(feature = "force_hash_collisions");
        assert_eq!(eval(&expr, &batch), vec![true, true, miss]);
    }

    /// The filter holds runtime build side state, so it serializes as lit(true).
    #[cfg(feature = "proto")]
    #[test]
    fn serializes_as_literal_true() {
        use datafusion_common::internal_datafusion_err;
        use datafusion_physical_expr_common::physical_expr::proto_encode::{
            PhysicalExprEncode, PhysicalExprEncodeCtx,
        };
        use datafusion_proto_models::protobuf;

        struct TestEncoder;
        impl PhysicalExprEncode for TestEncoder {
            fn encode(
                &self,
                expr: &Arc<dyn PhysicalExpr>,
            ) -> Result<protobuf::PhysicalExprNode> {
                let ctx = PhysicalExprEncodeCtx::new(self);
                expr.try_to_proto(&ctx)?
                    .ok_or_else(|| internal_datafusion_err!("cannot encode {expr:?}"))
            }
        }

        let expr: Arc<dyn PhysicalExpr> = Arc::new(int_expr(vec![(0..1000).collect()]));
        let proto = TestEncoder.encode(&expr).unwrap();
        let Some(protobuf::physical_expr_node::ExprType::Literal(value)) =
            proto.expr_type
        else {
            panic!("expected a literal, got {proto:?}");
        };
        assert_eq!(
            value.value,
            Some(datafusion_proto_common::scalar_value::Value::BoolValue(
                true
            ))
        );
    }
}
