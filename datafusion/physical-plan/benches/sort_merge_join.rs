// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Criterion benchmarks for Sort Merge Join
//!
//! These benchmarks measure the join kernel in isolation by feeding
//! pre-sorted RecordBatches directly into SortMergeJoinExec, avoiding
//! sort / scan overhead.

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::{JoinSide, NullEquality};
use datafusion_execution::TaskContext;
use datafusion_expr::Operator;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, col};
use datafusion_physical_plan::collect;
use datafusion_physical_plan::joins::SortMergeJoinExec;
use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter, JoinOn};
use datafusion_physical_plan::test::TestMemoryExec;
use tokio::runtime::Runtime;

/// Build pre-sorted RecordBatches (split into ~8192-row chunks).
///
/// Schema: (key: Int64, data: Int64, payload: Utf8)
///
/// `key_mod` controls distinct key count: key = row_index % key_mod.
fn build_sorted_batches(
    num_rows: usize,
    key_mod: usize,
    schema: &SchemaRef,
) -> Vec<RecordBatch> {
    build_sorted_batches_with_size(num_rows, key_mod, 8192, schema)
}

/// Like [`build_sorted_batches`], but with an explicit output batch size.
///
/// `SortMergeJoinExec` takes arbitrary children, so the buffered side is not
/// guaranteed to arrive in `batch_size`-sized batches. Small `batch_size`
/// values make a single key group span many buffered batches, which is what
/// drives `buffered_rows` onto its multi-source `interleave` path.
fn build_sorted_batches_with_size(
    num_rows: usize,
    key_mod: usize,
    batch_size: usize,
    schema: &SchemaRef,
) -> Vec<RecordBatch> {
    let mut rows: Vec<(i64, i64)> = (0..num_rows)
        .map(|i| ((i % key_mod) as i64, i as i64))
        .collect();
    rows.sort_unstable();

    let keys: Vec<i64> = rows.iter().map(|(k, _)| *k).collect();
    let data: Vec<i64> = rows.iter().map(|(_, d)| *d).collect();
    let payload: Vec<String> = data.iter().map(|d| format!("val_{d}")).collect();

    let batch = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(Int64Array::from(data)),
            Arc::new(StringArray::from(payload)),
        ],
    )
    .unwrap();

    let mut batches = Vec::new();
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(batch_size);
        batches.push(batch.slice(offset, len));
        offset += len;
    }
    batches
}

fn make_exec(
    batches: &[RecordBatch],
    schema: &SchemaRef,
) -> Arc<dyn datafusion_physical_plan::ExecutionPlan> {
    TestMemoryExec::try_new_exec(&[batches.to_vec()], Arc::clone(schema), None).unwrap()
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("data", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

/// Build pre-sorted batches of 8192 rows shaped like TPC-H `lineitem` rows
/// per order: every key has 1 to 7 rows, of which about `keep_percent` are
/// kept, and `data` is a pseudo-random value below 10,000.
///
/// The generator is deterministic and draws the same rows whatever
/// `keep_percent` is, so a smaller percentage keeps a subset of the rows of a
/// larger one, like two filters over one table in a self-join.
fn build_small_group_batches(
    num_keys: usize,
    keep_percent: u64,
    schema: &SchemaRef,
) -> Vec<RecordBatch> {
    // SplitMix64: enough randomness for benchmark data without a dependency.
    let mut state = 0u64;
    let mut next = move || {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    let mut keys = Vec::new();
    let mut data = Vec::new();
    for key in 0..num_keys {
        let group_rows = 1 + next() % 7;
        for _ in 0..group_rows {
            let value = (next() % 10_000) as i64;
            if next() % 100 < keep_percent {
                keys.push(key as i64);
                data.push(value);
            }
        }
    }
    let payload: Vec<String> = data.iter().map(|d| format!("val_{d}")).collect();

    let batch = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(Int64Array::from(data)),
            Arc::new(StringArray::from(payload)),
        ],
    )
    .unwrap();

    let mut batches = Vec::new();
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = (batch.num_rows() - offset).min(8192);
        batches.push(batch.slice(offset, len));
        offset += len;
    }
    batches
}

/// The join filter `left.data < right.data`.
fn data_lt_filter() -> JoinFilter {
    data_filter(Operator::Lt)
}

/// The join filter `left.data <op> right.data`.
fn data_filter(op: Operator) -> JoinFilter {
    let column_indices = vec![
        ColumnIndex {
            index: 1,
            side: JoinSide::Left,
        },
        ColumnIndex {
            index: 1,
            side: JoinSide::Right,
        },
    ];
    let intermediate_schema = Schema::new(vec![
        Field::new("left_data", DataType::Int64, false),
        Field::new("right_data", DataType::Int64, false),
    ]);
    let expression = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("left_data", 0)),
        op,
        Arc::new(Column::new("right_data", 1)),
    ));
    JoinFilter::new(expression, column_indices, Arc::new(intermediate_schema))
}

fn do_join(
    left: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    right: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    join_type: datafusion_common::JoinType,
    rt: &Runtime,
) -> usize {
    do_join_with_filter(left, right, join_type, None, rt)
}

fn do_join_with_filter(
    left: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    right: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    join_type: datafusion_common::JoinType,
    filter: Option<JoinFilter>,
    rt: &Runtime,
) -> usize {
    let on: JoinOn = vec![(
        col("key", &left.schema()).unwrap(),
        col("key", &right.schema()).unwrap(),
    )];
    let join = SortMergeJoinExec::try_new(
        left,
        right,
        on,
        filter,
        join_type,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )
    .unwrap();

    let task_ctx = Arc::new(TaskContext::default());
    rt.block_on(async {
        let batches = collect(Arc::new(join), task_ctx).await.unwrap();
        batches.iter().map(|b| b.num_rows()).sum()
    })
}

fn bench_smj(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let s = schema();

    let mut group = c.benchmark_group("sort_merge_join");

    // 1:1 Inner Join — 100K rows each, unique keys
    // Best case for contiguous-range optimization: every index array is [0,1,2,...].
    {
        let n = 100_000;
        let left_batches = build_sorted_batches(n, n, &s);
        let right_batches = build_sorted_batches(n, n, &s);
        group.bench_function(BenchmarkId::new("inner_1to1", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join(left, right, datafusion_common::JoinType::Inner, &rt)
            })
        });
        // `left.data <= right.data` keeps every pair, and the indices of each
        // freeze still form ranges, so the columns materialize as slices.
        group.bench_function(BenchmarkId::new("inner_1to1_filtered", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join_with_filter(
                    left,
                    right,
                    datafusion_common::JoinType::Inner,
                    Some(data_filter(Operator::LtEq)),
                    &rt,
                )
            })
        });
    }

    // 1:10 Inner Join — 100K left, 100K right, 10K distinct keys
    {
        let n = 100_000;
        let key_mod = 10_000;
        let left_batches = build_sorted_batches(n, key_mod, &s);
        let right_batches = build_sorted_batches(n, key_mod, &s);
        group.bench_function(BenchmarkId::new("inner_1to10", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join(left, right, datafusion_common::JoinType::Inner, &rt)
            })
        });
    }

    // 1:100 Inner Join — 20K left, 20K right, 200 distinct keys
    // Every streamed row matches 100 buffered rows, so the join emits 2M rows.
    {
        let n = 20_000;
        let key_mod = 200;
        let left_batches = build_sorted_batches(n, key_mod, &s);
        let right_batches = build_sorted_batches(n, key_mod, &s);
        group.bench_function(BenchmarkId::new("inner_1to100", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join(left, right, datafusion_common::JoinType::Inner, &rt)
            })
        });
    }

    // 1:100 Left Join with a filter — 20K left, 20K right, 200 distinct keys
    // As in `inner_1to100`, every streamed row matches 100 buffered rows on the key,
    // but here the pairs go through deferred filtering. `left.data < right.data`
    // keeps about half of them, and none of the last streamed row of each key, which
    // is null-joined.
    {
        let n = 20_000;
        let key_mod = 200;
        let left_batches = build_sorted_batches(n, key_mod, &s);
        let right_batches = build_sorted_batches(n, key_mod, &s);
        group.bench_function(BenchmarkId::new("left_1to100_filtered", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join_with_filter(
                    left,
                    right,
                    datafusion_common::JoinType::Left,
                    Some(data_lt_filter()),
                    &rt,
                )
            })
        });
    }

    // 1:10 and 1:100 Inner Joins with a filter. `left.data < right.data` keeps
    // about half of the pairs. A streamed row meets a run of 10 or 100 buffered
    // rows.
    for (n, key_mod, name) in [
        (100_000, 10_000, "inner_1to10_filtered"),
        (20_000, 200, "inner_1to100_filtered"),
    ] {
        let left_batches = build_sorted_batches(n, key_mod, &s);
        let right_batches = build_sorted_batches(n, key_mod, &s);
        group.bench_function(BenchmarkId::new(name, n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join_with_filter(
                    left,
                    right,
                    datafusion_common::JoinType::Inner,
                    Some(data_lt_filter()),
                    &rt,
                )
            })
        });
    }

    // 1:10 Inner Joins with a filter that keeps most pairs — 100K left, 100K right,
    // 10K distinct keys. `left.data <> right.data` drops only the pair of a row with
    // itself, keeping 90% of the pairs. The narrow case joins just `key` and `data`,
    // so the filter reads half of the output columns.
    {
        let n = 100_000;
        let key_mod = 10_000;
        let left_batches = build_sorted_batches(n, key_mod, &s);
        let right_batches = build_sorted_batches(n, key_mod, &s);
        group.bench_function(
            BenchmarkId::new("inner_1to10_high_pass_filtered", n),
            |b| {
                b.iter(|| {
                    let left = make_exec(&left_batches, &s);
                    let right = make_exec(&right_batches, &s);
                    do_join_with_filter(
                        left,
                        right,
                        datafusion_common::JoinType::Inner,
                        Some(data_filter(Operator::NotEq)),
                        &rt,
                    )
                })
            },
        );
        let key_and_data = |batches: &[RecordBatch]| -> Vec<RecordBatch> {
            batches
                .iter()
                .map(|b| b.project(&[0, 1]).unwrap())
                .collect()
        };
        let left_batches = key_and_data(&left_batches);
        let right_batches = key_and_data(&right_batches);
        let narrow = left_batches[0].schema();
        group.bench_function(
            BenchmarkId::new("inner_1to10_high_pass_filtered_narrow", n),
            |b| {
                b.iter(|| {
                    let left = make_exec(&left_batches, &narrow);
                    let right = make_exec(&right_batches, &narrow);
                    do_join_with_filter(
                        left,
                        right,
                        datafusion_common::JoinType::Inner,
                        Some(data_filter(Operator::NotEq)),
                        &rt,
                    )
                })
            },
        );
    }

    // 1:1000 Inner Join with a selective filter — 2K left, 20K right, 20 keys
    // Every streamed row meets a run of 1000 buffered rows, the shape of TPC-DS
    // q72's `catalog_sales` to `inventory` join. Each key's 100 streamed rows take
    // the smallest of its `data` values, so `left.data > right.data` keeps about
    // 5% of the 2M pairs.
    {
        let keys = 20;
        let left_batches = build_sorted_batches(keys * 100, keys, &s);
        let right_batches = build_sorted_batches(keys * 1000, keys, &s);
        group.bench_function(
            BenchmarkId::new("inner_1to1000_selective_filtered", keys * 1000),
            |b| {
                b.iter(|| {
                    let left = make_exec(&left_batches, &s);
                    let right = make_exec(&right_batches, &s);
                    do_join_with_filter(
                        left,
                        right,
                        datafusion_common::JoinType::Inner,
                        Some(data_filter(Operator::Gt)),
                        &rt,
                    )
                })
            },
        );
    }

    // Left Join — 100K each, ~5% unmatched on left
    {
        let n = 100_000;
        let left_batches = build_sorted_batches(n, n + n / 20, &s);
        let right_batches = build_sorted_batches(n, n, &s);
        group.bench_function(BenchmarkId::new("left_1to1_unmatched", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join(left, right, datafusion_common::JoinType::Left, &rt)
            })
        });
    }

    // Left Semi Join — 100K left, 100K right, 10K keys
    {
        let n = 100_000;
        let key_mod = 10_000;
        let left_batches = build_sorted_batches(n, key_mod, &s);
        let right_batches = build_sorted_batches(n, key_mod, &s);
        group.bench_function(BenchmarkId::new("left_semi_1to10", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join(left, right, datafusion_common::JoinType::LeftSemi, &rt)
            })
        });
    }

    // Left Anti Join — 100K left, 100K right, partial match
    {
        let n = 100_000;
        let left_batches = build_sorted_batches(n, n + n / 5, &s);
        let right_batches = build_sorted_batches(n, n, &s);
        group.bench_function(BenchmarkId::new("left_anti_partial", n), |b| {
            b.iter(|| {
                let left = make_exec(&left_batches, &s);
                let right = make_exec(&right_batches, &s);
                do_join(left, right, datafusion_common::JoinType::LeftAnti, &rt)
            })
        });
    }

    // Filtered semi/anti joins over small key groups — 100K keys with 1 to 7
    // rows per key on each side and the filter `left.data <> right.data`.
    //
    // This is the shape of the correlated `EXISTS` / `NOT EXISTS` subqueries
    // of TPC-H q21, which join `lineitem` to itself on the order key. The
    // outer side keeps 60% of the rows; the inner side keeps all of them for
    // the semi join and the same 60% for the anti join.
    {
        let num_keys = 100_000;
        let outer_batches = build_small_group_batches(num_keys, 60, &s);
        for (name, join_type, inner_keep_percent) in [
            (
                "left_semi_small_groups_filtered",
                datafusion_common::JoinType::LeftSemi,
                100,
            ),
            (
                "left_anti_small_groups_filtered",
                datafusion_common::JoinType::LeftAnti,
                60,
            ),
        ] {
            let inner_batches =
                build_small_group_batches(num_keys, inner_keep_percent, &s);
            group.bench_function(BenchmarkId::new(name, num_keys), |b| {
                b.iter(|| {
                    let left = make_exec(&outer_batches, &s);
                    let right = make_exec(&inner_batches, &s);
                    do_join_with_filter(
                        left,
                        right,
                        join_type,
                        Some(data_filter(Operator::NotEq)),
                        &rt,
                    )
                })
            });
        }
    }

    // Filtered semi join over square key groups — 80K rows per side with
    // `group_rows` rows per key, so a key group forms `group_rows²` row pairs.
    //
    // These two sizes sit on either side of the largest group whose filter is
    // evaluated from queued row pairs (64 pairs); the 81 pairs of the larger
    // one go through the inner key buffer. `left.data <> right.data` passes
    // for all but one inner row of every outer row, the best case for the
    // buffered path: it settles a group after two inner rows.
    {
        let n = 80_000;
        for group_rows in [8, 9] {
            let left_batches = build_sorted_batches(n, n / group_rows, &s);
            let right_batches = build_sorted_batches(n, n / group_rows, &s);
            group.bench_function(
                BenchmarkId::new("left_semi_square_groups_filtered", group_rows),
                |b| {
                    b.iter(|| {
                        let left = make_exec(&left_batches, &s);
                        let right = make_exec(&right_batches, &s);
                        do_join_with_filter(
                            left,
                            right,
                            datafusion_common::JoinType::LeftSemi,
                            Some(data_filter(Operator::NotEq)),
                            &rt,
                        )
                    })
                },
            );
        }
    }

    // Multi-source interleave path — one buffered key group spanning many
    // small buffered batches.
    //
    // Every other case here keeps a key group inside a single buffered batch,
    // so `buffered_rows` takes its single-source `take` fast path
    // and never reaches `interleave`. Shrinking the buffered batch size makes
    // a group span `group_rows / rows_per_batch` batches, which is what the
    // source-index mapping is actually paid for. Four streamed rows share each
    // key, so the buffered scan is re-walked per streamed row and freezes wrap
    // mid-group.
    {
        let keys = 8;
        let group_rows = 8192;
        let left_batches = build_sorted_batches(keys * 4, keys, &s);
        for rows_per_batch in [512, 64, 8] {
            let right_batches = build_sorted_batches_with_size(
                keys * group_rows,
                keys,
                rows_per_batch,
                &s,
            );
            group.bench_function(
                BenchmarkId::new("inner_group_spans_buffered_batches", rows_per_batch),
                |b| {
                    b.iter(|| {
                        let left = make_exec(&left_batches, &s);
                        let right = make_exec(&right_batches, &s);
                        do_join(left, right, datafusion_common::JoinType::Inner, &rt)
                    })
                },
            );
        }
    }

    group.finish();
}

criterion_group!(benches, bench_smj);
criterion_main!(benches);
