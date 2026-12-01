// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks for struct compatibility checks and runtime casts.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StructArray};
use arrow::compute::CastOptions;
use arrow::datatypes::{DataType, Field, FieldRef};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::nested_struct::{cast_column, validate_struct_compatibility};

fn fields(names: impl Iterator<Item = usize>, data_type: &DataType) -> Vec<FieldRef> {
    names
        .map(|i| {
            Arc::new(Field::new(
                format!("attribute.key.number.{i}"),
                data_type.clone(),
                true,
            ))
        })
        .collect()
}

fn bench_validate_struct_compatibility(c: &mut Criterion) {
    let mut group = c.benchmark_group("validate_struct_compatibility");
    for width in [100, 1_000, 10_000] {
        let target = fields(0..width, &DataType::Utf8);
        // A file usually holds a subset of the table's struct fields.
        let source = fields((0..width).step_by(2), &DataType::Utf8);
        validate_struct_compatibility(&source, &target).unwrap();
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
    for width in [1, 8, 32, 33] {
        for (name, reversed) in [("aligned", false), ("reversed", true)] {
            let source = fields(0..width, &DataType::Int32);
            let mut target = fields(0..width, &DataType::Int32);
            if reversed {
                target.reverse();
            }
            validate_struct_compatibility(&source, &target).unwrap();
            group.bench_with_input(
                BenchmarkId::new(name, width),
                &(source, target),
                |b, (source, target)| {
                    b.iter(|| {
                        validate_struct_compatibility(
                            black_box(source),
                            black_box(target),
                        )
                        .unwrap()
                    })
                },
            );
        }
    }
    let width = 10_000;
    let source = fields(0..width, &DataType::Int32);
    for (name, position) in [("first", 0), ("last", width - 1), ("absent", width)] {
        let target = fields(position..=position, &DataType::Int32);
        assert_eq!(
            validate_struct_compatibility(&source, &target).is_ok(),
            position < width
        );
        group.bench_with_input(
            BenchmarkId::new(format!("single_target_{name}"), width),
            &target,
            |b, target| {
                b.iter(|| {
                    black_box(validate_struct_compatibility(
                        black_box(&source),
                        black_box(target),
                    ))
                })
            },
        );
    }
    group.finish();
}

fn bench_cast_column(c: &mut Criterion) {
    let options = CastOptions::default();
    let width = 8;
    let rows = 16;
    let source_fields = fields(0..width, &DataType::Int32);
    let arrays: Vec<ArrayRef> = (0..width)
        .map(|col| {
            Arc::new(Int32Array::from_iter(
                (0..rows).map(|row| (row % 5 != 0).then_some((col * 100 + row) as i32)),
            )) as ArrayRef
        })
        .collect();
    let input: ArrayRef = Arc::new(StructArray::new(source_fields.into(), arrays, None));
    let target = DataType::Struct(fields((0..width).rev(), &DataType::Int32).into());
    let result = cast_column(&input, &target, &options).unwrap();
    let result = result.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(result.data_type(), &target);
    assert_eq!(result.len(), rows);
    for col in 0..width {
        let values = result
            .column(col)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..rows {
            assert_eq!(values.is_null(row), row % 5 == 0);
            if !values.is_null(row) {
                assert_eq!(values.value(row), ((width - 1 - col) * 100 + row) as i32);
            }
        }
    }
    c.bench_function("cast_column/reversed_struct_8_fields_16_rows", |b| {
        b.iter(|| cast_column(black_box(&input), black_box(&target), &options).unwrap())
    });

    let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None, Some(-11)]));
    let result = cast_column(&input, &DataType::Int64, &options).unwrap();
    assert_eq!(
        result.as_any().downcast_ref::<Int64Array>().unwrap(),
        &Int64Array::from(vec![Some(7), None, Some(-11)])
    );
    c.bench_function("cast_column/primitive_control", |b| {
        b.iter(|| {
            cast_column(black_box(&input), black_box(&DataType::Int64), &options).unwrap()
        })
    });
}

criterion_group!(
    benches,
    bench_validate_struct_compatibility,
    bench_cast_column
);
criterion_main!(benches);
