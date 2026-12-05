// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

// A minimal benchmark of the min_max accumulator for byte-like data types.
//
// The benchmark simulates the insertion of NUM_BATCHES batches into an aggregation,
// where every row belongs to a distinct group. The data generated beforehand to
// ensure that (mostly) the cost of the update_batch method is measured.
//
// The throughput value describes the rows per second that are ingested.

use std::sync::Arc;

use arrow::compute::cast;
use arrow::{
    array::{ArrayRef, StringArray},
    datatypes::{DataType, Field, Schema},
};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datafusion_expr::{EmitTo, GroupsAccumulator, function::AccumulatorArgs};
use datafusion_functions_aggregate::min_max;
use datafusion_physical_expr::expressions::col;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const BATCH_SIZE: usize = 8192;

fn create_max_bytes_accumulator() -> Box<dyn GroupsAccumulator> {
    create_bytes_accumulator(DataType::Utf8, false)
}

fn create_bytes_accumulator(
    data_type: DataType,
    is_min: bool,
) -> Box<dyn GroupsAccumulator> {
    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        data_type.clone(),
        true,
    )]));

    let udaf = if is_min {
        min_max::min_udaf()
    } else {
        min_max::max_udaf()
    };
    udaf.create_groups_accumulator(AccumulatorArgs {
        return_field: Arc::new(Field::new("value", data_type.clone(), true)),
        schema: &input_schema,
        expr_fields: &[Field::new("value", data_type, true).into()],
        ignore_nulls: true,
        order_bys: &[],
        is_reversed: false,
        name: "max_utf8",
        is_distinct: true,
        exprs: &[col("value", &input_schema).unwrap()],
    })
    .unwrap()
}

fn bench_min_max_bytes(c: &mut Criterion) {
    let mut group = c.benchmark_group("min_max_bytes");

    for num_batches in [10, 20, 50, 100, 150, 200, 300, 400, 500] {
        let id = BenchmarkId::from_parameter(num_batches);
        group.throughput(Throughput::Elements((num_batches * BATCH_SIZE) as u64));
        group.bench_with_input(id, &num_batches, |bencher, num_batches| {
            bencher.iter_with_large_drop(|| {
                let mut accumulator = create_max_bytes_accumulator();
                let mut group_indices = Vec::with_capacity(BATCH_SIZE);
                let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
                    (0..BATCH_SIZE).map(|i| i.to_string()),
                ));

                for batch_idx in 0..*num_batches {
                    group_indices.clear();
                    group_indices
                        .extend((batch_idx * BATCH_SIZE)..(batch_idx + 1) * BATCH_SIZE);
                    let total_num_groups = (batch_idx + 1) * BATCH_SIZE;

                    accumulator
                        .update_batch(
                            &[Arc::clone(&strings)],
                            &group_indices,
                            None,
                            total_num_groups,
                        )
                        .unwrap()
                }
            });
        });
    }
}

/// Inputs that a hash aggregate feeds the accumulator: each row's key is random, and groups
/// are numbered in the order their keys first appear, so every batch mixes new groups with
/// earlier ones in no particular order.
struct HashAggregateInput {
    strings: Vec<ArrayRef>,
    group_indices: Vec<Vec<usize>>,
    total_num_groups: Vec<usize>,
}

fn hash_aggregate_input(num_rows: usize, num_keys: usize) -> HashAggregateInput {
    let mut rng = StdRng::seed_from_u64(42);
    let mut group_of_key = vec![usize::MAX; num_keys];
    let mut num_groups = 0;
    let mut input = HashAggregateInput {
        strings: vec![],
        group_indices: vec![],
        total_num_groups: vec![],
    };
    for start in (0..num_rows).step_by(BATCH_SIZE) {
        let len = BATCH_SIZE.min(num_rows - start);
        let mut indices = Vec::with_capacity(len);
        let mut values = Vec::with_capacity(len);
        for _ in 0..len {
            let key = rng.random_range(0..num_keys);
            if group_of_key[key] == usize::MAX {
                group_of_key[key] = num_groups;
                num_groups += 1;
            }
            indices.push(group_of_key[key]);
            values.push(format!(
                "payload-{}-xxxxxxxxxxxxxxxx",
                rng.random_range(0..100_000)
            ));
        }
        input.strings.push(Arc::new(StringArray::from(values)));
        input.group_indices.push(indices);
        input.total_num_groups.push(num_groups);
    }
    input
}

fn bench_min_max_bytes_hash_aggregate(c: &mut Criterion) {
    let mut group = c.benchmark_group("min_max_bytes_hash_aggregate");
    group.sample_size(10);
    let num_rows = 4 * 1024 * 1024;
    for num_keys in [100, 10_000, 100_000, 1_000_000, 4_000_000] {
        let input = hash_aggregate_input(num_rows, num_keys);
        for data_type in [DataType::Utf8, DataType::Utf8View] {
            let strings: Vec<ArrayRef> = input
                .strings
                .iter()
                .map(|s| cast(s, &data_type).unwrap())
                .collect();
            for (name, is_min) in [("min", true), ("max", false)] {
                group.throughput(Throughput::Elements(num_rows as u64));
                group.bench_with_input(
                    BenchmarkId::new(format!("{name}_{data_type}"), num_keys),
                    &strings,
                    |bencher, strings| {
                        bencher.iter_with_large_drop(|| {
                            let mut accumulator =
                                create_bytes_accumulator(data_type.clone(), is_min);
                            for ((strings, indices), total) in strings
                                .iter()
                                .zip(&input.group_indices)
                                .zip(&input.total_num_groups)
                            {
                                accumulator
                                    .update_batch(
                                        &[Arc::clone(strings)],
                                        indices,
                                        None,
                                        *total,
                                    )
                                    .unwrap();
                            }
                            accumulator.evaluate(EmitTo::All).unwrap()
                        });
                    },
                );
            }
        }
    }
}

criterion_group!(
    benches,
    bench_min_max_bytes,
    bench_min_max_bytes_hash_aggregate
);
criterion_main!(benches);
