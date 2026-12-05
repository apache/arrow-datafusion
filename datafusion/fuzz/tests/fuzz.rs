// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Central registration for DataFusion's fuzzing unit tests.
//!
//! See [`FuzzTest`] for how to implement a fuzzing unit test and how the framework works.
//!
//! # Running the tests
//!
//! Run all fuzz tests with:
//!     `cargo xtask ci step test fuzz [--explain]`.
//!
//! Add `--explain` to print the command without running the tests.
//!
//! # Implementation Notes
//!
//! Migration of the remaining fuzz tests is tracked in [#27082].
//!
//! [#27082]: https://github.com/apache/datafusion/issues/27082

use std::time::Duration;

use datafusion_common::Result;
use test_utils::fuzz::{FuzzTest, RunConfig, run};

mod suites;

// Fuzz test runners.
//
// Each suite is a separate test so the test runner can schedule suites in parallel.
#[tokio::test(flavor = "multi_thread")]
async fn spill_pool_scenario() -> Result<()> {
    run_suite(
        &suites::spill_pool::SpillPoolFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(10)),
            cases_per_dataset: 1000,
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn float_zero() -> Result<()> {
    run_suite(
        &suites::float_zero::FloatZeroFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(10)),
            cases_per_dataset: 100,
        },
    )
    .await
}

#[tokio::test]
async fn lru_queue() -> Result<()> {
    run_suite(
        &suites::lru_queue::LruQueueFuzzer,
        RunConfig {
            run_seed: Some(0),
            max_cases: Some(100),
            time_limit: None,
            cases_per_dataset: 100,
        },
    )
    .await
}

#[tokio::test]
async fn key_range_bitmap_union() -> Result<()> {
    run_suite(
        &suites::key_range_bitmap::KeyRangeBitmapFuzzer,
        RunConfig {
            run_seed: Some(0),
            max_cases: None,
            time_limit: Some(Duration::from_secs(5)),
            cases_per_dataset: 10000,
        },
    )
    .await
}

#[tokio::test]
async fn sort_topk() -> Result<()> {
    run_suite(
        &suites::limit::LimitFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: Some(100),
            time_limit: None,
            cases_per_dataset: 100,
        },
    )
    .await
}

#[tokio::test]
async fn record_batch_memory_tracker() -> Result<()> {
    run_suite(
        &suites::memory::RecordBatchMemoryFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(1)),
            cases_per_dataset: 100,
        },
    )
    .await
}

#[tokio::test]
async fn timestamp_arithmetic() -> Result<()> {
    run_suite(
        &suites::timestamp::TimestampArithmeticFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(1)),
            cases_per_dataset: 1000,
        },
    )
    .await
}

#[tokio::test]
async fn merge() -> Result<()> {
    run_suite(
        &suites::merge::MergeFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(4)),
            cases_per_dataset: 7,
        },
    )
    .await
}

#[tokio::test]
async fn equivalence_ordering_satisfy() -> Result<()> {
    run_suite(
        &suites::equivalence::OrderingSatisfyFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(2)),
            cases_per_dataset: 64,
        },
    )
    .await
}

#[tokio::test]
async fn equivalence_projection() -> Result<()> {
    run_suite(
        &suites::equivalence::ProjectionEquivalenceFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(2)),
            cases_per_dataset: 64,
        },
    )
    .await
}

#[tokio::test]
async fn equivalence_find_longest_permutation() -> Result<()> {
    run_suite(
        &suites::equivalence::FindLongestPermutationFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(2)),
            cases_per_dataset: 64,
        },
    )
    .await
}

#[tokio::test]
async fn equivalence_casts_and_windows() -> Result<()> {
    run_suite(
        &suites::equivalence::CastsAndWindowsEquivalenceFuzzer,
        RunConfig {
            run_seed: None,
            max_cases: None,
            time_limit: Some(Duration::from_secs(2)),
            // Multiple of 11 so consecutive case seeds cover all 11 provable
            // orderings on each dataset.
            cases_per_dataset: 33,
        },
    )
    .await
}

async fn run_suite<T: FuzzTest>(test: &T, config: RunConfig) -> Result<()> {
    let stats = run(test, config).await?;
    eprintln!(
        "Fuzz suite {}: {} cases, {} datasets, {:?}",
        test.name(),
        stats.cases_passed,
        stats.datasets_prepared,
        stats.elapsed
    );
    Ok(())
}
