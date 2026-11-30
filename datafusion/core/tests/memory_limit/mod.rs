// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! This module contains tests for limiting memory at runtime in DataFusion

use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock};

mod nlj_spill_unmatched;
mod repartition_mem_limit;
mod union_nullable_spill;
mod view_spill_compaction;
use arrow::array::{
    ArrayRef, DictionaryArray, Int32Array, Int64Array, Int64Builder, ListBuilder,
    RecordBatch, StringArray, StringViewArray, StructArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::SortOptions;
use arrow::datatypes::{Fields, Int32Type, SchemaRef};
use arrow_schema::{DataType, Field, Schema};
use datafusion::assert_batches_eq;
use datafusion::config::SpillCompression;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_catalog::Session;
use datafusion_catalog::streaming::StreamingTable;
use datafusion_common::test_util::batches_to_sort_string;
use datafusion_common::{Result, assert_contains};
use datafusion_execution::TaskContext;
use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion_execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryPool, TrackConsumersPool,
};
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_expr::{Expr, TableType};
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::join_selection::JoinSelection;
use datafusion_physical_plan::collect as collect_batches;
use datafusion_physical_plan::common::collect;
use datafusion_physical_plan::spill::get_record_batch_memory_size;
use rand::Rng;
use test_utils::AccessLogGenerator;

use async_trait::async_trait;
use futures::StreamExt;
use tokio::fs::File;

use crate::helper::plan_metrics::{plan_spill_count, plan_spilled_bytes};

#[cfg(test)]
#[ctor::ctor(unsafe)]
fn init() {
    // Enable RUST_LOG logging configuration for test
    let _ = env_logger::try_init();
}

#[tokio::test]
async fn window_agg_reserves_buffered_input() {
    // Each 8 KiB input batch fits on its own. Together they need 128 KiB.
    TestCase::new()
        .with_query("SELECT sum(v) OVER () FROM generate_series(1, 16384) AS t(v)")
        .with_config(
            SessionConfig::new()
                .with_batch_size(1024)
                .with_target_partitions(1),
        )
        .with_memory_limit(32 * 1024)
        .with_expected_errors(vec!["Resources exhausted", "for WindowAggStream[0]"])
        .run()
        .await
}

#[tokio::test]
async fn window_agg_reserves_shared_input_buffers_once() -> Result<()> {
    let rows = 8192;
    let batch = RecordBatch::try_from_iter([(
        "v",
        Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef,
    )])?;
    // The 16 slices share one 64 KiB values buffer.
    let slices = (0..rows)
        .step_by(512)
        .map(|i| batch.slice(i, 512))
        .collect();
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(256 * 1024, 1.0)
        .build_arc()?;
    let config = SessionConfig::new()
        .with_batch_size(512)
        .with_target_partitions(1);
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(batch.schema(), vec![slices])?),
    )?;
    let result = ctx
        .sql("SELECT sum(v) OVER () FROM t")
        .await?
        .collect()
        .await?;
    assert_eq!(
        result.iter().map(RecordBatch::num_rows).sum::<usize>(),
        rows
    );
    Ok(())
}

#[tokio::test]
async fn oom_sort() {
    TestCase::new()
        .with_query("select * from t order by host DESC")
        .with_expected_errors(vec![
            "Resources exhausted: Memory Exhausted while Sorting (DiskManager is disabled)",
        ])
        .with_memory_limit(500_000)
        .run()
        .await
}

#[tokio::test]
async fn group_by_none() {
    TestCase::new()
        .with_query("select median(request_bytes) from t")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "with top memory consumers (across reservations) as:\n  AggregateStream",
        ])
        .with_memory_limit(2_000)
        .run()
        .await
}

#[tokio::test]
async fn group_by_row_hash() {
    TestCase::new()
        .with_query("select count(*) from t GROUP BY response_bytes")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "for FinalHashAggregateStream[0]",
        ])
        // Every aggregate stream reserves its initial table (~4 KB) when created, so
        // pin the partition count and fit the two partial and two final tables.
        .with_config(SessionConfig::new().with_target_partitions(2))
        .with_memory_limit(20_000)
        .run()
        .await
}

#[tokio::test]
async fn group_by_hash() {
    TestCase::new()
        // group by dict column
        .with_query("select count(*) from t GROUP BY service, host, pod, container")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "for PartialHashAggregateStream[0]",
        ])
        .with_memory_limit(1_000)
        .run()
        .await
}

/// With `force_hash_collisions` every key hashes alike, so the hash
/// repartitioning sends all groups to a single final stage, whose table then
/// does not fit the limit however well memory is released. The limit is sized
/// for the real distribution across four final stages, so this test is skipped
/// under that feature.
#[cfg(not(feature = "force_hash_collisions"))]
mod count_distinct_spill {
    use super::*;
    use datafusion::assert_batches_sorted_eq;

    /// `count(distinct)` over integers under a memory limit.
    ///
    /// The integer distinct-count groups accumulator reports the capacity of its
    /// buffers in `size()`. After an aggregate stream emits all groups, either to
    /// emit partial state early or to spill, it resizes its reservation to the
    /// table's reported size and expects it to have shrunk. If the accumulator
    /// keeps its capacity, that resize is a grow against an exhausted pool and the
    /// query fails although everything was already written out.
    const COUNT_DISTINCT_ROWS: usize = 200_000;
    const COUNT_DISTINCT_GROUPS: i64 = 64;
    const COUNT_DISTINCT_BATCH_ROWS: usize = 8_192;

    /// Far below the distinct sets (200k values, several megabytes across the
    /// partial and final tables), far above the fixed cost of the stages. With the
    /// accumulator releasing its buffers the query passes from 2 MB upwards;
    /// without, it fails up to 4 MB with "Decreasing allocation after spilling
    /// should succeed" in the final stage or a failed emit in the partial stage.
    const COUNT_DISTINCT_MEMORY_LIMIT: usize = 4 * 1024 * 1024;

    /// `g` has 64 groups, `v` is unique, so every group holds 3125 distinct values.
    fn count_distinct_table() -> MemTable {
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batches = (0..COUNT_DISTINCT_ROWS)
            .step_by(COUNT_DISTINCT_BATCH_ROWS)
            .map(|start| {
                let rows =
                    start..(start + COUNT_DISTINCT_BATCH_ROWS).min(COUNT_DISTINCT_ROWS);
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from_iter_values(
                            rows.clone().map(|row| row as i64 % COUNT_DISTINCT_GROUPS),
                        )),
                        Arc::new(Int64Array::from_iter_values(
                            rows.map(|row| row as i64),
                        )),
                    ],
                )
                .unwrap()
            })
            .collect();
        MemTable::try_new(schema, vec![batches]).unwrap()
    }

    /// Four partial stages emit their state early and four hash-partitioned final
    /// stages spill; every one of them must see the accumulator memory drop after
    /// emitting all groups.
    #[tokio::test]
    async fn count_distinct_releases_memory_after_emitting_all() {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(COUNT_DISTINCT_MEMORY_LIMIT, 1.0)
            .with_disk_manager_builder(DiskManagerBuilder::default())
            .build_arc()
            .unwrap();
        let config = SessionConfig::new().with_target_partitions(4);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        ctx.register_table("t", Arc::new(count_distinct_table()))
            .unwrap();

        let batches = ctx
            .sql("select count(distinct v) as d, count(*) as n from t group by g")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_or_else(|error| {
                panic!("query failed under the memory limit: {error}")
            });

        let per_group = (COUNT_DISTINCT_ROWS as i64 / COUNT_DISTINCT_GROUPS).to_string();
        let row = format!("| {per_group} | {per_group} |");
        let mut expected = vec!["+------+------+", "| d    | n    |", "+------+------+"];
        expected.extend(std::iter::repeat_n(
            row.as_str(),
            COUNT_DISTINCT_GROUPS as usize,
        ));
        expected.push("+------+------+");
        assert_batches_sorted_eq!(expected, &batches);
    }
}

/// `GROUP BY` on a single nested key must not emit duplicate groups after spilling.
#[tokio::test]
async fn nested_key_spill_keeps_groups_unique() {
    const NESTED_KEY_ROWS: usize = 200_000;
    const NESTED_KEY_GROUPS: i64 = 16;
    const NESTED_KEY_BATCH_ROWS: usize = 8_192;

    /// Small enough that the final stage must spill its `count(distinct)` state.
    const MEMORY_LIMIT: usize = 2 * 1024 * 1024;

    /// A `FairSpillPool` splits the limit evenly between the spillable consumers
    /// registered at the time of each allocation, so what a stream may hold
    /// depends on which other streams are still alive.
    ///
    /// The final stream replays the merged spill through an ordered
    /// table that accounts for every group of a merged batch before emitting
    /// the completed ones, and one group's `count(distinct)` state here is
    /// ~675 KiB. With 64 row batches over 4 partitions that reached ~2.7 MiB,
    /// which only fit once the other partitions had finished and released
    /// their share, so the run depended on scheduling. It therefore runs a
    /// single final stream (no hash repartition), which is the only spillable
    /// consumer left once the partials are done, with 8 row batches so a
    /// merged batch holds one or two groups.
    fn nested_key_session_config() -> SessionConfig {
        SessionConfig::new()
            .with_target_partitions(4)
            .with_batch_size(8)
            .set_bool("datafusion.optimizer.repartition_aggregations", false)
    }

    fn nested_key_struct_fields() -> Fields {
        Fields::from(vec![
            Field::new("list", DataType::new_list(DataType::Int64, true), true),
            Field::new("num", DataType::Int64, true),
        ])
    }

    fn nested_key_table() -> MemTable {
        let schema = Arc::new(Schema::new(vec![
            Field::new_struct("st", nested_key_struct_fields(), true),
            Field::new("v", DataType::Int64, false),
        ]));
        let batches = (0..NESTED_KEY_ROWS)
            .step_by(NESTED_KEY_BATCH_ROWS)
            .map(|start| {
                let rows = start..(start + NESTED_KEY_BATCH_ROWS).min(NESTED_KEY_ROWS);
                let mut list = ListBuilder::new(Int64Builder::new());
                let mut num = Vec::with_capacity(rows.len());
                let mut valid = Vec::with_capacity(rows.len());
                for row in rows.clone() {
                    let group = row as i64 % NESTED_KEY_GROUPS;
                    match row % 37 {
                        0 => list.append_null(),
                        1 => list.append(true),
                        _ => {
                            list.values().append_value(group);
                            list.values().append_value(group + 1);
                            list.append(true);
                        }
                    }
                    num.push((row % 41 != 0).then_some(group));
                    valid.push(row % 43 != 0);
                }
                let st = StructArray::new(
                    nested_key_struct_fields(),
                    vec![Arc::new(list.finish()), Arc::new(Int64Array::from(num))],
                    Some(NullBuffer::from(valid)),
                );
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(st),
                        Arc::new(Int64Array::from_iter_values(
                            rows.map(|row| row as i64),
                        )),
                    ],
                )
                .unwrap()
            })
            .collect();
        MemTable::try_new(schema, vec![batches]).unwrap()
    }

    async fn run_nested_key_query(memory_limit: Option<usize>) -> String {
        let mut runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(DiskManagerBuilder::default());
        if let Some(limit) = memory_limit {
            runtime = runtime.with_memory_pool(Arc::new(FairSpillPool::new(limit)));
        }
        let ctx = SessionContext::new_with_config_rt(
            nested_key_session_config(),
            runtime.build_arc().unwrap(),
        );
        ctx.register_table("t", Arc::new(nested_key_table()))
            .unwrap();

        let df = ctx
            .sql(
                "select st, count(v), count(distinct v), sum(v), avg(v), min(v), max(v) \
                                 from t group by st",
            )
            .await
            .unwrap();
        let plan = df.create_physical_plan().await.unwrap();

        let task_ctx = ctx.task_ctx();
        let batches = collect_batches(Arc::clone(&plan), task_ctx)
            .await
            .expect("Query execution failed");

        let spill_count = plan_spill_count(plan.as_ref());
        match memory_limit {
            Some(_) => assert_ne!(spill_count, 0, "must have spilled"),
            None => assert_eq!(spill_count, 0, "must not spill on unbounded memory"),
        }

        batches_to_sort_string(&batches)
    }

    let expected = run_nested_key_query(None).await;
    assert_eq!(
        run_nested_key_query(Some(MEMORY_LIMIT)).await,
        expected,
        "spilling"
    );
}

/// A grouped `COUNT(DISTINCT <string>)` gets one accumulator per group, and
/// each of those owns a hash set of the distinct values it has seen. Those
/// sets used to be created pre-allocated, which costs far more than the
/// handful of values a group typically holds, so the query's memory use
/// tracked the number of groups rather than the amount of data.
///
/// With 4,000 groups holding 2 distinct values each, this query needed about
/// 35.5 MB of budget before the per group pre-allocation was removed and
/// about 1.9 MB after, so an 8 MB limit is a failure before the change and a
/// success after it. Spilling is disabled, so completing means the query
/// genuinely fit in the budget.
///
/// The `avg(payload)` is load bearing, and `avg` specifically. Without a
/// second aggregate, `single_distinct_aggregation_to_group_by` rewrites the
/// distinct aggregate into a plain two stage `GROUP BY` that does not use
/// these accumulators at all. That rule tolerates a non-distinct `sum`, `min`
/// or `max` beside the distinct aggregate, because it re-aggregates its own
/// partial results over the deduplicated inner group by, and those three
/// compose with themselves. `avg` does not: averaging per group averages of
/// different sizes gives the wrong answer, so the rule can never accept it.
/// That is why ClickBench Q9 keeps its distinct aggregate. Do not replace
/// this with `count(*)`: `count` is only incidentally rejected today, and
/// <https://github.com/apache/datafusion/pull/24859> proposes accepting it,
/// which would rewrite the query and leave this test passing by construction.
#[tokio::test]
async fn group_by_count_distinct_utf8() {
    TestCase::new()
        .with_query(
            "select group_key, count(distinct value), avg(payload) from t group by group_key",
        )
        .with_scenario(Scenario::GroupedDistinctStrings {
            groups: 4_000,
            string_view: false,
        })
        .with_config(SessionConfig::new().with_target_partitions(1))
        .with_memory_limit(8_000_000)
        .with_expected_success()
        .run()
        .await
}

/// The `Utf8View` counterpart of [`group_by_count_distinct_utf8`], covering
/// the separate view flavoured hash set. The same query over a `Utf8View`
/// column needed about 123 MB of budget before the change and about 2.5 MB
/// after, so 16 MB separates the two.
#[tokio::test]
async fn group_by_count_distinct_utf8_view() {
    TestCase::new()
        .with_query(
            "select group_key, count(distinct value), avg(payload) from t group by group_key",
        )
        .with_scenario(Scenario::GroupedDistinctStrings {
            groups: 4_000,
            string_view: true,
        })
        .with_config(SessionConfig::new().with_target_partitions(1))
        .with_memory_limit(16_000_000)
        .with_expected_success()
        .run()
        .await
}

/// TopK keeps its input batches as they are, so zero-copy slices of one batch
/// share its buffers and must reserve them once rather than once per slice.
/// The 2,000 one-row slices below retain one ~280 KB batch, but reserving it
/// per slice needs ~560 MB.
#[tokio::test]
async fn topk_reserves_shared_input_buffers_once() -> Result<()> {
    let num_rows = 2_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..num_rows as i64)),
            Arc::new(StringArray::from_iter_values(
                (0..num_rows).map(|i| format!("{i:0>100}")),
            )),
        ],
    )?;
    let slices = (0..num_rows).map(|i| batch.slice(i, 1)).collect();

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(16 * 1024 * 1024, 1.0)
        .build_arc()?;
    let config = SessionConfig::new().with_target_partitions(1);
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![slices])?))?;

    // The limit is larger than the input, so TopK retains every slice
    let batches = ctx
        .sql("SELECT k, v FROM t ORDER BY k DESC LIMIT 100000")
        .await?
        .collect()
        .await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, num_rows);
    Ok(())
}

/// A grouped aggregate emits its output as zero-copy slices of one batch, and
/// the sort that buffers them must reserve their shared buffers once rather
/// than once per slice. For 100,000 groups that needs about 6 MB instead of
/// about 24 MB, so 12 MB separates the two. The two orderings cover both ways
/// the buffered slices are sorted: coalesced into runs for a single sort key,
/// and one run per slice otherwise. The in-place threshold is below the slice
/// size, so that coalescing keeps the slices as separate runs.
///
/// Skipped under `force_hash_collisions`, where the 100,000 colliding group
/// keys make the aggregate quadratic and the test take many minutes.
#[cfg(not(feature = "force_hash_collisions"))]
#[tokio::test]
async fn sort_after_group_by_reserves_shared_output_once() {
    for order_by in ["group_key", "s desc, group_key"] {
        TestCase::new()
            .with_query(format!(
                "select group_key, sum(payload) as s from t group by group_key order by {order_by}"
            ))
            .with_scenario(Scenario::GroupedDistinctStrings {
                groups: 100_000,
                string_view: false,
            })
            .with_config(
                SessionConfig::new()
                    .with_target_partitions(1)
                    .with_sort_in_place_threshold_bytes(64 * 1024),
            )
            .with_memory_limit(12_000_000)
            .with_expected_success()
            .run()
            .await
    }
}

#[tokio::test]
async fn join_by_key_multiple_partitions() {
    let config = SessionConfig::new().with_target_partitions(2);
    TestCase::new()
        .with_query("select t1.* from t t1 JOIN t t2 ON t1.service = t2.service")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "with top memory consumers (across reservations) as:\n  HashJoinInput",
        ])
        .with_memory_limit(1_000)
        .with_config(config)
        .run()
        .await
}

#[tokio::test]
async fn join_by_key_single_partition() {
    let config = SessionConfig::new().with_target_partitions(1);
    TestCase::new()
        .with_query("select t1.* from t t1 JOIN t t2 ON t1.service = t2.service")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "with top memory consumers (across reservations) as:\n  HashJoinInput",
        ])
        .with_memory_limit(1_000)
        .with_config(config)
        .run()
        .await
}

#[tokio::test]
async fn join_by_expression() {
    TestCase::new()
        .with_query("select t1.* from t t1 JOIN t t2 ON t1.service != t2.service")
        .with_expected_errors(vec![
           "Resources exhausted: Additional allocation failed", "with top memory consumers (across reservations) as:\n  NestedLoopJoinLoad[0]",
        ])
        .with_memory_limit(1_000)
        .run()
        .await
}

#[tokio::test]
async fn cross_join() {
    TestCase::new()
        .with_query("select t1.*, t2.* from t t1 CROSS JOIN t t2")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "with top memory consumers (across reservations) as:\n  CrossJoinExec",
        ])
        .with_memory_limit(1_000)
        .run()
        .await
}

#[tokio::test]
async fn sort_merge_join_no_spill() {
    // Planner chooses MergeJoin only if number of partitions > 1
    let config = SessionConfig::new()
        .with_target_partitions(2)
        .set_bool("datafusion.optimizer.prefer_hash_join", false);

    TestCase::new()
        .with_query(
            "select t1.* from t t1 JOIN t t2 ON t1.pod = t2.pod AND t1.time = t2.time",
        )
        .with_expected_errors(vec![
            "Failed to allocate additional",
            "SMJStream",
            "Disk spilling disabled",
        ])
        .with_memory_limit(1_000)
        .with_config(config)
        .with_scenario(Scenario::AccessLogStreamingByPodTime)
        .run()
        .await
}

#[tokio::test]
async fn sort_merge_join_spill() {
    // Planner chooses MergeJoin only if number of partitions > 1
    let config = SessionConfig::new()
        .with_target_partitions(2)
        .set_bool("datafusion.optimizer.prefer_hash_join", false);

    TestCase::new()
        .with_query(
            "select t1.* from t t1 JOIN t t2 ON t1.pod = t2.pod AND t1.time = t2.time",
        )
        .with_memory_limit(1_000)
        .with_config(config)
        .with_disk_manager_builder(DiskManagerBuilder::default())
        .with_scenario(Scenario::AccessLogStreamingByPodTime)
        .with_expected_success()
        .run()
        .await
}

#[tokio::test]
async fn symmetric_hash_join() {
    TestCase::new()
        .with_query(
            "select t1.* from t t1 JOIN t t2 ON t1.pod = t2.pod AND t1.time = t2.time",
        )
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed", "with top memory consumers (across reservations) as:\n  SymmetricHashJoinStream",
        ])
        .with_memory_limit(1_000)
        .with_scenario(Scenario::AccessLogStreaming)
        .run()
        .await
}

#[tokio::test]
async fn sort_preserving_merge() {
    let scenario = Scenario::new_dictionary_strings(2);
    let partition_size = scenario.partition_size();

    TestCase::new()
    // This query uses the exact same ordering as the input table
    // so only a merge is needed
        .with_query("select * from t ORDER BY a ASC NULLS LAST, b ASC NULLS LAST LIMIT 10")
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed", "with top memory consumers (across reservations) as:\n  SortPreservingMergeExec",
        ])
        // provide insufficient memory to merge
        .with_memory_limit(partition_size / 2)
        // two partitions of data, so a merge is required
        .with_scenario(scenario)
        .with_expected_plan(
            // It is important that this plan only has
            // SortPreservingMergeExec (not a Sort which would compete
            // with the SortPreservingMergeExec for memory)
            &[
                "+---------------+--------------------------------------------------------------------------------------------------------------------------+",
                "| plan_type     | plan                                                                                                                     |",
                "+---------------+--------------------------------------------------------------------------------------------------------------------------+",
                "| logical_plan  | Sort: t.a ASC NULLS LAST, t.b ASC NULLS LAST, fetch=10                                                                   |",
                "|               |   TableScan: t projection=[a, b]                                                                                         |",
                "| physical_plan | SortPreservingMergeExec: [a@0 ASC NULLS LAST, b@1 ASC NULLS LAST], fetch=10                                              |",
                "|               |   DataSourceExec: partitions=2, partition_sizes=[5, 5], fetch=10, output_ordering=a@0 ASC NULLS LAST, b@1 ASC NULLS LAST |",
                "|               |                                                                                                                          |",
                "+---------------+--------------------------------------------------------------------------------------------------------------------------+"
            ]
        )
        .run()
        .await
}

#[tokio::test]
async fn sort_spill_reservation() {
    let scenario = Scenario::new_dictionary_strings(1);
    let partition_size = scenario.partition_size();

    let base_config = SessionConfig::new()
        // do not allow the sort to use the 'concat in place' path
        .with_sort_in_place_threshold_bytes(10);

    // This test case shows how sort_spill_reservation works by
    // purposely sorting data that requires non trivial memory to
    // sort/merge.

    // Merge operation needs extra memory to do row conversion, so make the
    // memory limit larger.
    let mem_limit =
        ((partition_size * 2 + 1024) as f64 / MEMORY_FRACTION).ceil() as usize;
    let test = TestCase::new()
    // This query uses a different order than the input table to
    // force a sort. It also needs to have multiple columns to
    // force RowFormat / interner that makes merge require
    // substantial memory
        .with_query("select * from t ORDER BY a , b DESC")
    // enough memory to sort if we don't try to merge it all at once
        .with_memory_limit(mem_limit)
    // use a single partition so only a sort is needed
        .with_scenario(scenario)
        .with_disk_manager_builder(DiskManagerBuilder::default())
        .with_expected_plan(
            // It is important that this plan only has a SortExec, not
            // also merge, so we can ensure the sort could finish
            // given enough merging memory
            &[
                "+---------------+-------------------------------------------------------------------------------------------------------------+",
                "| plan_type     | plan                                                                                                        |",
                "+---------------+-------------------------------------------------------------------------------------------------------------+",
                "| logical_plan  | Sort: t.a ASC NULLS LAST, t.b DESC NULLS FIRST                                                              |",
                "|               |   TableScan: t projection=[a, b]                                                                            |",
                "| physical_plan | SortExec: expr=[a@0 ASC NULLS LAST, b@1 DESC], preserve_partitioning=[false]                                |",
                "|               |   DataSourceExec: partitions=1, partition_sizes=[5], output_ordering=a@0 ASC NULLS LAST, b@1 ASC NULLS LAST |",
                "|               |                                                                                                             |",
                "+---------------+-------------------------------------------------------------------------------------------------------------+",
            ]
        );

    let config = base_config
        .clone()
        // provide insufficient reserved space for merging,
        // the sort will fail while trying to merge
        .with_sort_spill_reservation_bytes(1024);

    test.clone()
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "with top memory consumers (across reservations) as:",
            "B for ExternalSorterMerge",
        ])
        .with_config(config)
        .run()
        .await;

    let config = base_config
        // reserve sufficient space up front for merge and this time,
        // which will force the spills to happen with less buffered
        // input and thus with enough to merge.
        .with_sort_spill_reservation_bytes(mem_limit / 2);

    test.with_config(config).with_expected_success().run().await;
}

#[tokio::test]
async fn oom_recursive_cte() {
    TestCase::new()
        .with_query(
            "WITH RECURSIVE nodes AS (
            SELECT 1 as id
            UNION ALL
            SELECT UNNEST(RANGE(id+1, id+1000)) as id
            FROM nodes
            WHERE id < 10
        )
        SELECT * FROM nodes;",
        )
        .with_expected_errors(vec![
            "Resources exhausted: Additional allocation failed",
            "with top memory consumers (across reservations) as:\n  RecursiveQuery",
        ])
        .with_memory_limit(2_000)
        .run()
        .await
}

#[tokio::test]
async fn oom_parquet_sink() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.parquet");
    let _ = File::create(path.clone()).await.unwrap();

    TestCase::new()
        .with_query(format!(
            "
            COPY (select * from t)
            TO '{}'
            STORED AS PARQUET OPTIONS (compression 'uncompressed');
        ",
            path.to_string_lossy()
        ))
        .with_expected_errors(vec![
            "Failed to allocate additional",
            "for ParquetSink(ArrowColumnWriter)",
        ])
        .with_memory_limit(200_000)
        .run()
        .await
}

#[tokio::test]
async fn oom_with_tracked_consumer_pool() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.parquet");
    let _ = File::create(path.clone()).await.unwrap();

    TestCase::new()
        .with_config(
            SessionConfig::new()
        )
        .with_query(format!(
            "
            COPY (select * from t)
            TO '{}'
            STORED AS PARQUET OPTIONS (compression 'uncompressed');
        ",
            path.to_string_lossy()
        ))
        .with_expected_errors(vec![
            "Failed to allocate additional",
            "for ParquetSink(ArrowColumnWriter)",
            "Additional allocation failed", "with top memory consumers (across reservations) as:\n  ParquetSink(ArrowColumnWriter)"
        ])
        .with_memory_pool(Arc::new(
            TrackConsumersPool::new(
                GreedyMemoryPool::new(200_000),
                NonZeroUsize::new(1).unwrap()
            )
        ))
        .run()
        .await
}

#[tokio::test]
async fn oom_grouped_hash_aggregate() {
    TestCase::new()
        .with_query("SELECT COUNT(*), SUM(request_bytes) FROM t GROUP BY host")
        .with_expected_errors(vec![
            "Failed to allocate additional",
            "for PartialHashAggregateStream[0]",
        ])
        .with_memory_limit(1_000)
        .run()
        .await
}

/// For regression case: if spilled `StringViewArray`'s buffer will be referenced by
/// other batches which are also need to be spilled, then the spill writer will
/// repeatedly write out the same buffer, and after reading back, each batch's size
/// will explode.
///
/// This test setup will cause 10 spills, each spill will sort around 20 batches.
/// If there is memory explosion for spilled record batch, this test will fail.
#[tokio::test]
async fn test_stringview_external_sort() {
    let mut rng = rand::rng();
    let array_length = 1000;
    let num_batches = 200;
    // Batches contain two columns: random 100-byte string, and random i32
    let mut batches = Vec::with_capacity(num_batches);

    for _ in 0..num_batches {
        let strings: Vec<String> = (0..array_length)
            .map(|_| {
                let mut bytes = [0_u8; 100];
                rng.fill(&mut bytes);
                bytes.into_iter().map(char::from).collect()
            })
            .collect();

        let string_array = StringViewArray::from(strings);
        let array_ref: ArrayRef = Arc::new(string_array);

        let random_numbers: Vec<i32> = (0..array_length)
            .map(|_| rng.random_range(0..=1000))
            .collect();
        let int_array = Int32Array::from(random_numbers);
        let int_array_ref: ArrayRef = Arc::new(int_array);

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("strings", DataType::Utf8View, false),
                Field::new("random_numbers", DataType::Int32, false),
            ])),
            vec![array_ref, int_array_ref],
        )
        .unwrap();
        batches.push(batch);
    }

    // Run a sql query that sorts the batches by the int column
    let schema = batches[0].schema();
    let table = MemTable::try_new(schema, vec![batches]).unwrap();
    let builder = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(60 * 1024 * 1024)));
    let runtime = builder.build_arc().unwrap();

    let config = SessionConfig::new()
        .with_sort_spill_reservation_bytes(40 * 1024 * 1024)
        .with_repartition_file_scans(false);

    let ctx = SessionContext::new_with_config_rt(config, runtime);
    ctx.register_table("t", Arc::new(table)).unwrap();

    let df = ctx
        .sql("explain analyze SELECT * FROM t ORDER BY random_numbers")
        .await
        .unwrap();

    let _ = df.collect().await.expect("Query execution failed");
}

/// This test case is for a previously detected bug:
/// When `ExternalSorter` has read all input batches
/// - It has spilled many sorted runs to disk
/// - Its in-memory buffer for batches is almost full
/// The previous implementation will try to merge the spills and in-memory batches
/// together, without spilling the in-memory batches first, causing OOM.
#[tokio::test]
async fn test_in_mem_buffer_almost_full() {
    let config = SessionConfig::new()
        .with_sort_spill_reservation_bytes(3000000)
        .with_target_partitions(1);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(10 * 1024 * 1024)))
        .build_arc()
        .unwrap();

    let ctx = SessionContext::new_with_config_rt(config, runtime);

    let query = "select * from generate_series(1,9000000) as t1(v1) order by v1 desc;";
    let df = ctx.sql(query).await.unwrap();

    // Check not fail
    let _ = df.collect().await.unwrap();
}

/// External sort should be able to run if there is very little pre-reserved memory
/// for merge (set configuration sort_spill_reservation_bytes to 0).
#[tokio::test]
async fn test_external_sort_zero_merge_reservation() {
    let config = SessionConfig::new()
        .with_sort_spill_reservation_bytes(0)
        .with_target_partitions(14);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(10 * 1024 * 1024)))
        .build_arc()
        .unwrap();

    let ctx = SessionContext::new_with_config_rt(config, runtime);

    // The input and its sorted copy exceed the 10 MiB pool.
    let query = "select * from generate_series(1,1048576) as t1(v1) order by v1 desc;";
    let df = ctx.sql(query).await.unwrap();

    let physical_plan = df.create_physical_plan().await.unwrap();
    let task_ctx = Arc::new(TaskContext::from(&ctx.state()));
    let stream = physical_plan.execute(0, task_ctx).unwrap();

    let result = collect(stream).await.unwrap();
    assert_eq!(
        result.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1_048_576
    );

    // Ensures the query spilled during execution
    let spill_count = plan_spill_count(physical_plan.as_ref());
    assert!(spill_count > 0);
}

/// End-to-end (SQL-level) reproducer for the skewed-batch multi-level merge bug.
///
/// The workload is a sort over wide rows under a tight memory budget. Each spilled
/// run's largest record batch is so wide that two merge streams cannot both be
/// reserved at once (`~4 * max_batch > pool`), yet a single stream still fits
/// (`~2 * max_batch < pool`). Reducing the read-ahead buffer therefore cannot help.
///
/// Before the fix the multi-level merge gave up here with `ResourcesExhausted`; now
/// it re-spills the blocking run with a smaller batch size and the query completes.
///
/// This complements the low-level unit tests in `multi_level_merge.rs`: it drives the
/// whole sort -> spill -> multi-level-merge pipeline from a SQL query, so the coverage
/// survives refactors of the merge internals.
#[tokio::test]
async fn test_sort_skewed_batches_spill() {
    let pool_size = 2 * 1024 * 1024; // 2MB
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(pool_size)))
        .build_arc()
        .unwrap();

    let config = SessionConfig::new()
        .with_sort_spill_reservation_bytes(1)
        .with_batch_size(8192)
        .with_target_partitions(1);

    let ctx = SessionContext::new_with_config_rt(config, runtime);

    // Each row carries a ~100-byte string payload, so a full 8192-row batch is
    // ~0.9MB. Reserving two such streams needs ~4 * 0.9MB > 2MB and cannot fit,
    // while a single stream (~1.8MB) still fits - exactly the skew the fix handles.
    // Sorting by the narrow `v` key forces the wide payload to be carried through
    // the spill/merge path.
    let row_count = 131072;
    let query = "SELECT v, repeat('a', 100) AS payload \
                 FROM generate_series(1, 131072) AS t(v) \
                 ORDER BY v DESC";
    let df = ctx.sql(query).await.unwrap();

    let physical_plan = df.create_physical_plan().await.unwrap();
    let task_ctx = Arc::new(TaskContext::from(&ctx.state()));
    let stream = physical_plan.execute(0, task_ctx).unwrap();
    let batches = collect(stream)
        .await
        .expect("skewed sort should re-spill and complete, not exhaust memory");

    // Every input row must come out of the merge.
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, row_count);

    // The query must actually spill, otherwise it never reaches the merge path
    // this test is meant to cover.
    assert!(
        plan_spill_count(physical_plan.as_ref()) > 0,
        "expected the sort to spill to disk"
    );
}

// Tests for disk limit (`max_temp_directory_size` in `DiskManager`)
// ------------------------------------------------------------------

// Create a new `SessionContext` with specified disk limit, memory pool limit, and spill compression codec
fn setup_context(
    disk_limit: u64,
    memory_pool_limit: usize,
    spill_compression: SpillCompression,
) -> Result<SessionContext> {
    let disk_manager = DiskManagerBuilder::default()
        .with_mode(DiskManagerMode::OsTmpDirectory)
        .with_max_temp_directory_size(disk_limit)
        .build()?;

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(memory_pool_limit)))
        .build_arc()
        .unwrap();

    let runtime = Arc::new(RuntimeEnv {
        memory_pool: runtime.memory_pool.clone(),
        disk_manager: Arc::new(disk_manager),
        cache_manager: runtime.cache_manager.clone(),
        object_store_registry: runtime.object_store_registry.clone(),
        #[cfg(feature = "parquet_encryption")]
        parquet_encryption_factory_registry: runtime
            .parquet_encryption_factory_registry
            .clone(),
    });

    let config = SessionConfig::new()
        .with_sort_spill_reservation_bytes(64 * 1024) // 256KB
        .with_sort_in_place_threshold_bytes(0)
        .with_spill_compression(spill_compression)
        .with_batch_size(64) // To reduce test memory usage
        .with_target_partitions(1);

    Ok(SessionContext::new_with_config_rt(config, runtime))
}

/// If the spilled bytes exceed the disk limit, the query should fail
/// (specified by `max_temp_directory_size` in `DiskManager`)
#[tokio::test]
async fn test_disk_spill_limit_reached() -> Result<()> {
    let spill_compression = SpillCompression::Uncompressed;
    let ctx = setup_context(1024 * 1024, 1024 * 1024, spill_compression)?; // 1MB disk limit, 1MB memory limit

    let df = ctx
        .sql("select * from generate_series(1, 1000000000000) as t1(v1) order by v1 desc")
        .await
        .unwrap();

    let error_message = df.collect().await.unwrap_err().to_string();
    for expected in [
        "The used disk space during the spilling process has exceeded the allowable limit",
        "datafusion.runtime.max_temp_directory_size",
    ] {
        assert!(
            error_message.contains(expected),
            "'{expected}' is not contained by '{error_message}'"
        );
    }

    Ok(())
}

/// External query should succeed, if the spilled bytes is less than the disk limit
/// Also verify that after the query is finished, all the disk usage accounted by
/// tempfiles are cleaned up.
#[tokio::test]
async fn test_disk_spill_limit_not_reached() -> Result<()> {
    let disk_spill_limit = 1024 * 1024; // 1MB
    let spill_compression = SpillCompression::Uncompressed;
    let ctx = setup_context(disk_spill_limit, 128 * 1024, spill_compression)?; // 1MB disk limit, 128KB memory limit

    let df = ctx
        .sql("select * from generate_series(1, 10000) as t1(v1) order by v1 desc")
        .await
        .unwrap();
    let plan = df.create_physical_plan().await.unwrap();

    let task_ctx = ctx.task_ctx();
    let _ = collect_batches(Arc::clone(&plan), task_ctx)
        .await
        .expect("Query execution failed");

    let spill_count = plan_spill_count(plan.as_ref());
    let spilled_bytes = plan_spilled_bytes(plan.as_ref());

    println!("spill count {spill_count}, spill bytes {spilled_bytes}");
    assert!(spill_count > 0);
    assert!((spilled_bytes as u64) < disk_spill_limit);

    // Verify that all temporary files have been properly cleaned up by checking
    // that the total disk usage tracked by the disk manager is zero
    let current_disk_usage = ctx.runtime_env().disk_manager.used_disk_space();
    assert_eq!(current_disk_usage, 0);

    Ok(())
}

/// External query should succeed using zstd as spill compression codec and
/// and all temporary spill files are properly cleaned up after execution.
/// Note: This test does not inspect file contents (e.g. magic number),
/// as spill files are automatically deleted on drop.
#[tokio::test]
async fn test_spill_file_compressed_with_zstd() -> Result<()> {
    let disk_spill_limit = 1024 * 1024; // 1MB
    let spill_compression = SpillCompression::Zstd;
    let ctx = setup_context(disk_spill_limit, 128 * 1024, spill_compression)?; // 1MB disk limit, 128KB memory limit, zstd

    let df = ctx
        .sql("select * from generate_series(1, 100000) as t1(v1) order by v1 desc")
        .await
        .unwrap();
    let plan = df.create_physical_plan().await.unwrap();

    let task_ctx = ctx.task_ctx();
    let _ = collect_batches(Arc::clone(&plan), task_ctx)
        .await
        .expect("Query execution failed");

    let spill_count = plan_spill_count(plan.as_ref());
    let spilled_bytes = plan_spilled_bytes(plan.as_ref());

    println!("spill count {spill_count}");
    assert!(spill_count > 0);
    assert!((spilled_bytes as u64) < disk_spill_limit);

    // Verify that all temporary files have been properly cleaned up by checking
    // that the total disk usage tracked by the disk manager is zero
    let current_disk_usage = ctx.runtime_env().disk_manager.used_disk_space();
    assert_eq!(current_disk_usage, 0);

    Ok(())
}

/// External query should succeed using lz4_frame as spill compression codec and
/// and all temporary spill files are properly cleaned up after execution.
/// Note: This test does not inspect file contents (e.g. magic number),
/// as spill files are automatically deleted on drop.
#[tokio::test]
async fn test_spill_file_compressed_with_lz4_frame() -> Result<()> {
    let disk_spill_limit = 1024 * 1024; // 1MB
    let spill_compression = SpillCompression::Lz4Frame;
    let ctx = setup_context(disk_spill_limit, 128 * 1024, spill_compression)?; // 1MB disk limit, 128KB memory limit, lz4_frame

    let df = ctx
        .sql("select * from generate_series(1, 100000) as t1(v1) order by v1 desc")
        .await
        .unwrap();
    let plan = df.create_physical_plan().await.unwrap();

    let task_ctx = ctx.task_ctx();
    let _ = collect_batches(Arc::clone(&plan), task_ctx)
        .await
        .expect("Query execution failed");

    let spill_count = plan_spill_count(plan.as_ref());
    let spilled_bytes = plan_spilled_bytes(plan.as_ref());

    println!("spill count {spill_count}");
    assert!(spill_count > 0);
    assert!((spilled_bytes as u64) < disk_spill_limit);

    // Verify that all temporary files have been properly cleaned up by checking
    // that the total disk usage tracked by the disk manager is zero
    let current_disk_usage = ctx.runtime_env().disk_manager.used_disk_space();
    assert_eq!(current_disk_usage, 0);

    Ok(())
}

/// Number of groups the `covar_samp` queries below produce.
const ADAPTER_GROUPS: i64 = 128;
/// Rows per input batch for the `covar_samp` queries below.
const ADAPTER_BATCH_SIZE: i64 = 8192;
/// Bytes of scratch row indices `GroupsAccumulatorAdapter` retains for the
/// `covar_samp` queries below: one `u32` per row of the largest batch each
/// group has ever received, kept for the lifetime of the group.
const ADAPTER_RETAINED_BYTES: usize =
    (ADAPTER_GROUPS * ADAPTER_BATCH_SIZE) as usize * size_of::<u32>();

/// Runs a `GROUP BY` `covar_samp` query under `memory_limit` and returns the
/// executed plan so the caller can inspect its metrics.
///
/// `covar_samp` has no native [`GroupsAccumulator`], so its per-group state is
/// held by `GroupsAccumulatorAdapter`. The adapter keeps one scratch `Vec<u32>`
/// of row indices per group, grown to the largest number of rows that group
/// has ever taken from a single input batch and retained (cleared, but not
/// deallocated) for the lifetime of the group.
///
/// The query hands each of the [`ADAPTER_GROUPS`] groups `batches_per_group`
/// consecutive full batches of [`ADAPTER_BATCH_SIZE`] rows, so the adapter
/// retains [`ADAPTER_RETAINED_BYTES`] (4 MiB) of scratch capacity however many
/// batches each group receives. Everything else the aggregate holds is two
/// orders of magnitude smaller.
///
/// `target_partitions = 1` puts the aggregate in `Single` mode, which spills
/// under memory pressure instead of emitting groups early, so the accounting
/// is observable as a spill.
///
/// [`GroupsAccumulator`]: datafusion_expr::GroupsAccumulator
async fn run_adapter_query(
    memory_limit: usize,
    batches_per_group: i64,
) -> Result<Arc<dyn ExecutionPlan>> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(memory_limit)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(ADAPTER_BATCH_SIZE as usize);
    let ctx = SessionContext::new_with_config_rt(config, runtime);

    let rows_per_group = ADAPTER_BATCH_SIZE * batches_per_group;
    let sql = format!(
        "SELECT v / {rows_per_group} AS g, covar_samp(v, v) AS c \
         FROM generate_series(0, {}) AS t(v) \
         GROUP BY v / {rows_per_group}",
        ADAPTER_GROUPS * rows_per_group - 1
    );

    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let batches = collect_batches(Arc::clone(&plan), ctx.task_ctx()).await?;

    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, ADAPTER_GROUPS as usize);

    Ok(plan)
}

/// The scratch capacity `GroupsAccumulatorAdapter` retains is four times the
/// memory limit, so the aggregate must spill. Without the capacity everything
/// the aggregate reports is far under the limit, and the query runs to
/// completion without ever asking the pool for what it is really using.
#[tokio::test]
async fn aggregate_adapter_spills_on_retained_indices() -> Result<()> {
    let plan = run_adapter_query(ADAPTER_RETAINED_BYTES / 4, 1).await?;

    let spill_count = plan_spill_count(plan.as_ref());
    assert!(
        spill_count > 0,
        "the aggregate retains {ADAPTER_RETAINED_BYTES} bytes of scratch indices \
         against a limit of a quarter of that, so it must spill, \
         but spill_count was {spill_count}"
    );

    Ok(())
}

/// The retained scratch capacity is charged once, not once per batch. Every
/// group receives four batches, so charging the capacity per batch would
/// report four times the retained bytes, and the memory limit of twice the
/// retained bytes fits the aggregate only if it is charged once.
#[tokio::test]
async fn aggregate_adapter_charges_retained_indices_once() -> Result<()> {
    let plan = run_adapter_query(ADAPTER_RETAINED_BYTES * 2, 4).await?;

    let spill_count = plan_spill_count(plan.as_ref());
    assert_eq!(
        spill_count, 0,
        "the aggregate retains {ADAPTER_RETAINED_BYTES} bytes of scratch indices \
         under a limit of twice that, so it must not spill"
    );

    Ok(())
}

/// Run the query with the specified memory limit,
/// and verifies the expected errors are returned
#[derive(Clone, Debug)]
struct TestCase {
    query: Option<String>,
    expected_errors: Vec<String>,
    memory_limit: usize,
    memory_pool: Option<Arc<dyn MemoryPool>>,
    config: SessionConfig,
    scenario: Scenario,
    /// How should the disk manager (that allows spilling) be
    /// configured? Defaults to `Disabled`
    disk_manager_builder: DiskManagerBuilder,
    /// Expected explain plan, if non-empty
    expected_plan: Vec<String>,
    /// Is the plan expected to pass? Defaults to false
    expected_success: bool,
}

impl TestCase {
    fn new() -> Self {
        Self {
            query: None,
            expected_errors: vec![],
            memory_limit: 0,
            config: SessionConfig::new(),
            memory_pool: None,
            scenario: Scenario::AccessLog,
            disk_manager_builder: DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Disabled),
            expected_plan: vec![],
            expected_success: false,
        }
    }

    /// Set the query to run
    fn with_query(mut self, query: impl Into<String>) -> Self {
        self.query = Some(query.into());
        self
    }

    /// Set a list of expected strings that must appear in any errors
    fn with_expected_errors<'a>(
        mut self,
        expected_errors: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        self.expected_errors =
            expected_errors.into_iter().map(|s| s.to_string()).collect();
        self
    }

    /// Set the amount of memory that can be used
    fn with_memory_limit(mut self, memory_limit: usize) -> Self {
        self.memory_limit = memory_limit;
        self
    }

    /// Set the memory pool to be used
    ///
    /// This will override the memory_limit requested,
    /// as the memory pool includes the limit.
    fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = Some(memory_pool);
        self
    }

    /// Specify the configuration to use
    pub fn with_config(mut self, config: SessionConfig) -> Self {
        self.config = config;
        self
    }

    /// Mark that the test expects the query to run successfully
    pub fn with_expected_success(mut self) -> Self {
        self.expected_success = true;
        self
    }

    /// Specify the scenario to run
    pub fn with_scenario(mut self, scenario: Scenario) -> Self {
        self.scenario = scenario;
        self
    }

    /// Specify if the disk manager should be enabled. If true,
    /// operators that support it can spill
    pub fn with_disk_manager_builder(
        mut self,
        disk_manager_builder: DiskManagerBuilder,
    ) -> Self {
        self.disk_manager_builder = disk_manager_builder;
        self
    }

    /// Specify an expected plan to review
    pub fn with_expected_plan(mut self, expected_plan: &[&str]) -> Self {
        self.expected_plan = expected_plan.iter().map(|s| (*s).to_string()).collect();
        self
    }

    /// Run the test, panic'ing on error
    async fn run(self) {
        let Self {
            query,
            expected_errors,
            memory_limit,
            memory_pool,
            config,
            scenario,
            disk_manager_builder,
            expected_plan,
            expected_success,
        } = self;

        let table = scenario.table();

        let mut builder = RuntimeEnvBuilder::new()
            // disk manager setting controls the spilling
            .with_disk_manager_builder(disk_manager_builder)
            .with_memory_limit(memory_limit, MEMORY_FRACTION);

        if let Some(pool) = memory_pool {
            builder = builder.with_memory_pool(pool);
        }
        let runtime = builder.build_arc().unwrap();

        // Configure execution
        let builder = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features();
        let builder = match scenario.rules() {
            Some(rules) => builder.with_physical_optimizer_rules(rules),
            None => builder,
        };

        let ctx = SessionContext::new_with_state(builder.build());
        ctx.register_table("t", table).expect("registering table");

        let query = query.expect("Test error: query not specified");
        let df = ctx.sql(&query).await.expect("Planning query");

        if !expected_plan.is_empty() {
            let expected_plan: Vec<_> =
                expected_plan.iter().map(|s| s.as_str()).collect();
            let actual_plan = df
                .clone()
                .explain(false, false)
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_batches_eq!(expected_plan, &actual_plan);
        }

        match df.collect().await {
            Ok(_batches) => {
                assert!(
                    expected_success,
                    "Unexpected success when running, expected memory limit failure"
                );
            }
            Err(e) => {
                if expected_success {
                    panic!(
                        "Unexpected failure when running, expected success but got: {e}"
                    )
                } else {
                    for error_substring in expected_errors {
                        assert_contains!(e.to_string(), error_substring);
                    }
                }
            }
        }
    }
}

/// 50 byte memory limit
const MEMORY_FRACTION: f64 = 0.95;

/// Different data scenarios
#[derive(Clone, Debug)]
enum Scenario {
    /// 1000 rows of access log data with batches of 50 rows
    AccessLog,

    /// 1000 rows of access log data with batches of 50 rows in a
    /// [`StreamingTable`]
    AccessLogStreaming,

    /// [`Self::AccessLogStreaming`], sorted by `pod, time`, with a
    /// [`StreamingTable`] that declares that order. A sort merge join on
    /// `pod, time` then needs no sort.
    AccessLogStreamingByPodTime,

    /// N partitions of sorted, dictionary encoded strings.
    DictionaryStrings {
        partitions: usize,
        /// If true, splits all input batches into 1 row each
        single_row_batches: bool,
    },

    /// `groups` distinct integer keys paired with a short string value, for
    /// grouped aggregates that build one accumulator per group.
    GroupedDistinctStrings {
        groups: usize,
        /// If true, the value column is `Utf8View` rather than `Utf8`
        string_view: bool,
    },
}

impl Scenario {
    /// Create a new DictionaryStrings scenario with the number of partitions
    fn new_dictionary_strings(partitions: usize) -> Self {
        Self::DictionaryStrings {
            partitions,
            single_row_batches: false,
        }
    }

    /// return the size, in bytes, of each partition
    fn partition_size(&self) -> usize {
        if let Self::DictionaryStrings {
            single_row_batches, ..
        } = self
        {
            batches_byte_size(&maybe_split_batches(dict_batches(), *single_row_batches))
        } else {
            panic!("Scenario does not support partition size");
        }
    }

    /// return a TableProvider with data for the test
    fn table(&self) -> Arc<dyn TableProvider> {
        match self {
            Self::AccessLog => {
                let batches = access_log_batches();
                let table =
                    MemTable::try_new(batches[0].schema(), vec![batches]).unwrap();
                Arc::new(table)
            }
            Self::AccessLogStreaming => {
                let batches = access_log_batches();

                // Create a new streaming table with the generated schema and batches
                let table = StreamingTable::try_new(
                    batches[0].schema(),
                    vec![Arc::new(DummyStreamPartition {
                        schema: batches[0].schema(),
                        batches: batches.clone(),
                    })],
                )
                .unwrap()
                .with_infinite_table(true);
                Arc::new(table)
            }
            Self::AccessLogStreamingByPodTime => {
                let batches = access_log_batches_by_pod_time();
                let table = StreamingTable::try_new(
                    batches[0].schema(),
                    vec![Arc::new(DummyStreamPartition {
                        schema: batches[0].schema(),
                        batches,
                    })],
                )
                .unwrap()
                .with_infinite_table(true)
                .with_sort_order(vec![
                    datafusion_expr::col("pod").sort(true, true),
                    datafusion_expr::col("time").sort(true, true),
                ]);
                Arc::new(table)
            }
            Self::DictionaryStrings {
                partitions,
                single_row_batches,
            } => {
                use datafusion::physical_expr::expressions::col;
                let batches: Vec<Vec<_>> = std::iter::repeat_n(
                    maybe_split_batches(dict_batches(), *single_row_batches),
                    *partitions,
                )
                .collect();

                let schema = batches[0][0].schema();
                let options = SortOptions {
                    descending: false,
                    nulls_first: false,
                };
                let sort_information = vec![
                    [
                        PhysicalSortExpr::new(col("a", &schema).unwrap(), options),
                        PhysicalSortExpr::new(col("b", &schema).unwrap(), options),
                    ]
                    .into(),
                ];

                let table = SortedTableProvider::new(batches, sort_information);
                Arc::new(table)
            }
            Self::GroupedDistinctStrings {
                groups,
                string_view,
            } => {
                let batches = grouped_distinct_string_batches(*groups, *string_view);
                let table =
                    MemTable::try_new(batches[0].schema(), vec![batches]).unwrap();
                Arc::new(table)
            }
        }
    }

    /// return specific physical optimizer rules to use
    fn rules(&self) -> Option<Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>> {
        match self {
            Self::AccessLog => {
                // Disabling physical optimizer rules to avoid sorts /
                // repartitions (since RepartitionExec / SortExec also
                // has a memory budget which we'll likely hit first)
                Some(vec![Arc::new(JoinSelection::new())])
            }
            Self::AccessLogStreaming | Self::AccessLogStreamingByPodTime => {
                // Disable all physical optimizer rules except the
                // JoinSelection rule to avoid sorts or repartition,
                // as they also have memory budgets that may be hit
                // first
                Some(vec![Arc::new(JoinSelection::new())])
            }
            Self::DictionaryStrings { .. } => {
                // Use default rules
                None
            }
            Self::GroupedDistinctStrings { .. } => {
                // Disable the rules that would add a repartition, so the test
                // measures the aggregate's budget rather than a repartition's
                Some(vec![Arc::new(JoinSelection::new())])
            }
        }
    }
}

/// Number of distinct string values held by every group produced by
/// [`grouped_distinct_string_batches`]
const DISTINCT_VALUES_PER_GROUP: usize = 2;

/// Returns batches of 1024 rows with `groups` distinct keys in `group_key`,
/// each key paired with [`DISTINCT_VALUES_PER_GROUP`] distinct short strings
/// in `value` and an `Int64` `payload` to aggregate over. The values are
/// `Utf8View` if `string_view` is set, `Utf8` otherwise.
fn grouped_distinct_string_batches(groups: usize, string_view: bool) -> Vec<RecordBatch> {
    let value_type = if string_view {
        DataType::Utf8View
    } else {
        DataType::Utf8
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("group_key", DataType::Int32, false),
        Field::new("value", value_type, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    const ROWS_PER_BATCH: usize = 1024;

    let rows = groups * DISTINCT_VALUES_PER_GROUP;
    let mut keys = Vec::with_capacity(rows);
    let mut values = Vec::with_capacity(rows);
    for value in 0..DISTINCT_VALUES_PER_GROUP {
        for group in 0..groups {
            keys.push(group as i32);
            values.push(format!("value-{value}"));
        }
    }

    keys.chunks(ROWS_PER_BATCH)
        .zip(values.chunks(ROWS_PER_BATCH))
        .map(|(keys, values)| {
            let payloads: ArrayRef =
                Arc::new(Int64Array::from_iter_values(keys.iter().map(|k| *k as i64)));
            let keys: ArrayRef = Arc::new(Int32Array::from(keys.to_vec()));
            let values: ArrayRef = if string_view {
                Arc::new(StringViewArray::from_iter_values(values))
            } else {
                Arc::new(StringArray::from_iter_values(values))
            };
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, values, payloads])
                .unwrap()
        })
        .collect()
}

fn access_log_batches() -> Vec<RecordBatch> {
    AccessLogGenerator::new()
        .with_row_limit(1000)
        .with_max_batch_size(50)
        .collect()
}

/// [`access_log_batches`] sorted by `pod, time`, in batches of 50 rows
fn access_log_batches_by_pod_time() -> Vec<RecordBatch> {
    let batches = access_log_batches();
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let sort_column = |name: &str| arrow::compute::SortColumn {
        values: Arc::clone(batch.column_by_name(name).unwrap()),
        options: Some(SortOptions::default()),
    };
    let indices = arrow::compute::lexsort_to_indices(
        &[sort_column("pod"), sort_column("time")],
        None,
    )
    .unwrap();
    let batch = arrow::compute::take_record_batch(&batch, &indices).unwrap();
    (0..batch.num_rows())
        .step_by(50)
        .map(|offset| batch.slice(offset, 50.min(batch.num_rows() - offset)))
        .collect()
}

/// If `one_row_batches` is true, then returns new record batches that
/// are one row in size
fn maybe_split_batches(
    batches: Vec<RecordBatch>,
    one_row_batches: bool,
) -> Vec<RecordBatch> {
    if !one_row_batches {
        return batches;
    }

    batches
        .into_iter()
        .flat_map(|mut batch| {
            let mut batches = vec![];
            while batch.num_rows() > 1 {
                batches.push(batch.slice(0, 1));
                batch = batch.slice(1, batch.num_rows() - 1);
            }
            batches
        })
        .collect()
}

/// Returns 5 sorted string dictionary batches each with 50 rows with
/// this schema.
///
/// a: Dictionary<Utf8, Int32>,
/// b: Dictionary<Utf8, Int32>,
fn dict_batches() -> Vec<RecordBatch> {
    static DICT_BATCHES: LazyLock<Vec<RecordBatch>> = LazyLock::new(make_dict_batches);
    DICT_BATCHES.clone()
}

fn make_dict_batches() -> Vec<RecordBatch> {
    let batch_size = 50;

    let mut i = 0;
    let batch_gen = std::iter::from_fn(move || {
        // create values like
        // 0000000001
        // 0000000002
        // ...
        // 0000000002

        let values: Vec<_> = (i..i + batch_size)
            .map(|x| format!("{:010}", x / 16))
            .collect();
        //println!("values: \n{values:?}");
        let array: DictionaryArray<Int32Type> =
            values.iter().map(|s| s.as_str()).collect();
        let array = Arc::new(array) as ArrayRef;
        let batch =
            RecordBatch::try_from_iter(vec![("a", array.clone()), ("b", array)]).unwrap();

        i += batch_size;
        Some(batch)
    });

    let num_batches = 5;

    let batches: Vec<_> = batch_gen.take(num_batches).collect();

    batches.iter().enumerate().for_each(|(i, batch)| {
        println!("Dict batch[{i}] size is: {}", batch.get_array_memory_size());
    });

    batches
}

// How many bytes does the memory from dict_batches consume?
fn batches_byte_size(batches: &[RecordBatch]) -> usize {
    batches.iter().map(get_record_batch_memory_size).sum()
}

#[derive(Debug)]
pub(crate) struct DummyStreamPartition {
    pub(crate) schema: SchemaRef,
    pub(crate) batches: Vec<RecordBatch>,
}

impl PartitionStream for DummyStreamPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        // We create an iterator from the record batches and map them into Ok values,
        // converting the iterator into a futures::stream::Stream
        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            futures::stream::iter(self.batches.clone()).map(Ok),
        ))
    }
}

///  Wrapper over a TableProvider that can provide ordering information
#[derive(Debug)]
struct SortedTableProvider {
    schema: SchemaRef,
    batches: Vec<Vec<RecordBatch>>,
    sort_information: Vec<LexOrdering>,
}

impl SortedTableProvider {
    fn new(batches: Vec<Vec<RecordBatch>>, sort_information: Vec<LexOrdering>) -> Self {
        let schema = batches[0][0].schema();
        Self {
            schema,
            batches,
            sort_information,
        }
    }
}

#[async_trait]
impl TableProvider for SortedTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mem_conf = MemorySourceConfig::try_new(
            &self.batches,
            self.schema(),
            projection.map(|p| p.to_vec()),
        )?
        .try_with_sort_information(self.sort_information.clone())?;

        Ok(DataSourceExec::from_data_source(mem_conf))
    }
}
