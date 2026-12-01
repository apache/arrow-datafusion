// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmark for `validate_struct_compatibility` on wide structs.

use std::hint::black_box;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::nested_struct::validate_struct_compatibility;

fn fields(names: impl Iterator<Item = usize>) -> Vec<FieldRef> {
    names
        .map(|i| {
            Arc::new(Field::new(
                format!("attribute.key.number.{i}"),
                DataType::Utf8,
                true,
            ))
        })
        .collect()
}

fn bench_validate_struct_compatibility(c: &mut Criterion) {
    let mut group = c.benchmark_group("validate_struct_compatibility");
    for width in [100, 1_000, 10_000] {
        let target = fields(0..width);
        // A file usually holds a subset of the table's struct fields.
        let source = fields((0..width).step_by(2));
        group.bench_with_input(
            BenchmarkId::new("subset", width),
            &(source, target),
            |b, (source, target)| {
                b.iter(|| {
                    validate_struct_compatibility(black_box(source), black_box(target))
                        .unwrap()
                })
            },
        );
    }
    group.finish();
}

criterion_group!(benches, bench_validate_struct_compatibility);
criterion_main!(benches);
