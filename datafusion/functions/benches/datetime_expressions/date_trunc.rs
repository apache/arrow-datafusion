// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::Field;
use criterion::{Criterion, criterion_group};
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs};
use datafusion_functions::datetime::date_trunc;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const NUM_ROWS: usize = 1000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
/// Roughly 30 years, so that values span many months, quarters and years.
const RANGE_SECONDS: i64 = 30 * 365 * 24 * 60 * 60;
/// 400 years, a whole number of days and weeks, in microseconds.
const MICROS_400_YEARS: i64 = 146_097 * 24 * 60 * 60 * 1_000_000;

fn seedable_rng() -> StdRng {
    StdRng::seed_from_u64(42)
}

fn second_timestamps() -> TimestampSecondArray {
    let mut rng = seedable_rng();
    (0..NUM_ROWS)
        .map(|_| Some(rng.random_range(0..1_000_000i64)))
        .collect()
}

/// Timestamps within [`RANGE_SECONDS`] of the epoch, in units of which there
/// are `per_second` in a second.
fn timestamps(per_second: i64) -> Vec<i64> {
    let mut rng = seedable_rng();
    (0..NUM_ROWS)
        .map(|_| {
            let seconds = rng.random_range(-RANGE_SECONDS..RANGE_SECONDS);
            seconds * per_second + rng.random_range(0..per_second)
        })
        .collect()
}

/// [`timestamps`] in each time unit, in `tz`.
fn timestamps_in_each_unit(tz: Option<&str>) -> [(&'static str, ArrayRef); 4] {
    [
        (
            "nanos",
            Arc::new(
                TimestampNanosecondArray::from(timestamps(NANOS_PER_SECOND))
                    .with_timezone_opt(tz),
            ),
        ),
        (
            "micros",
            Arc::new(
                TimestampMicrosecondArray::from(timestamps(1_000_000))
                    .with_timezone_opt(tz),
            ),
        ),
        (
            "millis",
            Arc::new(
                TimestampMillisecondArray::from(timestamps(1_000)).with_timezone_opt(tz),
            ),
        ),
        (
            "seconds",
            Arc::new(TimestampSecondArray::from(timestamps(1)).with_timezone_opt(tz)),
        ),
    ]
}

fn run_benchmark(c: &mut Criterion, name: &str, granularity: &str, array: ArrayRef) {
    let batch_len = array.len();
    let precision =
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(granularity.to_string())));
    let udf = date_trunc();
    let args = vec![precision, ColumnarValue::Array(array)];
    let arg_fields = args
        .iter()
        .enumerate()
        .map(|(idx, arg)| Field::new(format!("arg_{idx}"), arg.data_type(), true).into())
        .collect::<Vec<_>>();

    let scalar_arguments = vec![None; arg_fields.len()];
    let return_field = udf
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        })
        .unwrap();
    let config_options = Arc::new(ConfigOptions::default());

    c.bench_function(name, |b| {
        b.iter(|| {
            black_box(
                udf.invoke_with_args(ScalarFunctionArgs {
                    args: args.clone(),
                    arg_fields: arg_fields.clone(),
                    number_rows: batch_len,
                    return_field: Arc::clone(&return_field),
                    config_options: Arc::clone(&config_options),
                })
                .expect("date_trunc should work on valid values"),
            )
        })
    });
}

fn criterion_benchmark(c: &mut Criterion) {
    let seconds: ArrayRef = Arc::new(second_timestamps());
    run_benchmark(c, "date_trunc_minute_1000", "minute", Arc::clone(&seconds));
    run_benchmark(c, "date_trunc_month_second_1000", "month", seconds);

    // Each time unit, with and without a timezone. Without one, granularities
    // from a week up need calendar arithmetic rather than a plain division;
    // with one, those from an hour up are truncated in local time.
    for (tz, suffix) in [(None, ""), (Some("America/New_York"), "_tz")] {
        for (unit, array) in timestamps_in_each_unit(tz) {
            for granularity in
                ["second", "hour", "day", "week", "month", "quarter", "year"]
            {
                run_benchmark(
                    c,
                    &format!("date_trunc_{granularity}_{unit}{suffix}_1000"),
                    granularity,
                    Arc::clone(&array),
                );
            }
        }

        // Before the range of a nanosecond timestamp: around 1570
        let before_1677: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from_iter_values(
                timestamps(1_000_000)
                    .into_iter()
                    .map(|value| value - MICROS_400_YEARS),
            )
            .with_timezone_opt(tz),
        );
        for granularity in ["day", "month", "year"] {
            run_benchmark(
                c,
                &format!("date_trunc_{granularity}_micros_before_1677{suffix}_1000"),
                granularity,
                Arc::clone(&before_1677),
            );
        }
    }
}

criterion_group!(benches, criterion_benchmark);
