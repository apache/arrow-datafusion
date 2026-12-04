// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests for sort pushdown optimizer rule (Phase 1)
//!
//! Phase 1 tests verify that:
//! 1. Reverse scan is enabled (reverse_row_groups=true)
//! 2. SortExec is kept (because ordering is inexact)
//! 3. output_ordering remains unchanged
//! 4. Early termination is enabled for TopK queries
//! 5. Prefix matching works correctly

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, assert_batches_eq};
use datafusion_physical_expr::expressions;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion_physical_optimizer::pushdown_sort::PushdownSort;
use datafusion_physical_plan::coop::CooperativeExec;
use datafusion_physical_plan::limit::GlobalLimitExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::{ExecutionPlan, collect};
use std::sync::Arc;

use crate::physical_optimizer::test_utils::{
    OptimizationTest, TestScan, coalesce_partitions_exec, exact_memory_exec, filter_exec,
    inexact_memory_exec, parquet_exec, parquet_exec_with_sort, projection_exec,
    projection_exec_with_alias, repartition_exec, schema, simple_projection_exec,
    sort_exec, sort_exec_with_fetch, sort_exec_with_fetch_and_preserve_partitioning,
    sort_expr, sort_expr_named, sort_preserving_merge_exec_with_fetch,
    test_scan_with_ordering, union_exec,
};

#[test]
fn test_sort_pushdown_disabled() {
    // When pushdown is disabled, plan should remain unchanged
    let schema = schema();
    let source = parquet_exec(schema.clone());
    let sort_exprs = LexOrdering::new(vec![sort_expr("a", &schema)]).unwrap();
    let plan = sort_exec(sort_exprs, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), false),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
}

#[test]
fn test_sort_pushdown_basic_phase1() {
    // Phase 1: Reverse scan enabled, Sort kept, output_ordering unchanged
    let schema = schema();

    // Source has ASC NULLS LAST ordering (default)
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request DESC NULLS LAST ordering (exact reverse)
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_sort_with_limit_phase1() {
    // Phase 1: Sort with fetch enables early termination but keeps Sort
    let schema = schema();

    // Source has ASC ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request DESC ordering with limit
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec_with_fetch(desc_ordering, Some(10), source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_standalone_inexact_partitioned_topk_adds_global_merge() {
    // Inexact pushdown keeps the SortExec. If that SortExec is a
    // partition-preserving TopK, it still needs a final merge across partitions
    // to preserve the global ORDER BY ... LIMIT semantics.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source = Arc::new(TestScan::new(schema.clone(), vec![]).with_partition_count(2));

    let ordering = LexOrdering::new(vec![a]).unwrap();
    let plan = sort_exec_with_fetch_and_preserve_partitioning(ordering, Some(10), source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 ASC], preserve_partitioning=[true]
        -   TestScan
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 ASC], fetch=10
          -   SortExec: TopK(fetch=10), expr=[a@0 ASC], preserve_partitioning=[true]
          -     TestScan: requested_ordering=[a@0 ASC]
    "
    );
}

#[test]
fn test_standalone_inexact_single_partition_topk_no_global_merge() {
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source = Arc::new(TestScan::new(schema.clone(), vec![]).with_partition_count(1));

    let ordering = LexOrdering::new(vec![a]).unwrap();
    let plan = sort_exec_with_fetch_and_preserve_partitioning(ordering, Some(10), source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 ASC], preserve_partitioning=[true]
        -   TestScan
      output:
        Ok:
          - SortExec: TopK(fetch=10), expr=[a@0 ASC], preserve_partitioning=[true]
          -   TestScan: requested_ordering=[a@0 ASC]
    "
    );
}

#[tokio::test]
async fn test_standalone_inexact_partitioned_topk_returns_global_limit() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let partition_0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 100])) as ArrayRef],
    )?;
    let partition_1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![2, 3])) as ArrayRef],
    )?;
    let source = inexact_memory_exec(
        &[vec![partition_0], vec![partition_1]],
        Arc::clone(&schema),
    )?;

    let ordering = LexOrdering::new(vec![sort_expr("a", &schema)]).unwrap();
    let plan = sort_exec_with_fetch_and_preserve_partitioning(ordering, Some(3), source);

    let mut config = ConfigOptions::new();
    config.optimizer.enable_sort_pushdown = true;
    let optimized = PushdownSort::new().optimize(plan, &config)?;

    let ctx = SessionContext::new();
    let batches = collect(optimized, ctx.task_ctx()).await?;

    let expected = [
        "+---+", "| a |", "+---+", "| 1 |", "| 2 |", "| 3 |", "+---+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[test]
fn test_sort_multiple_columns_phase1() {
    // Phase 1: Sort on multiple columns - reverse multi-column ordering
    let schema = schema();

    // Source has [a DESC NULLS LAST, b ASC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone().reverse(), b.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request [a ASC NULLS FIRST, b DESC] ordering (exact reverse)
    let reverse_ordering =
        LexOrdering::new(vec![a.clone().asc().nulls_first(), b.reverse()]).unwrap();
    let plan = sort_exec(reverse_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 DESC NULLS LAST, b@1 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 ASC, b@1 DESC NULLS LAST]
    "
    );
}

// ============================================================================
// PREFIX MATCHING TESTS
// ============================================================================

#[test]
fn test_prefix_match_single_column() {
    // Test prefix matching: source has [a DESC, b ASC], query needs [a ASC]
    // After reverse: [a ASC, b DESC] which satisfies [a ASC] prefix
    let schema = schema();

    // Source has [a DESC NULLS LAST, b ASC NULLS LAST] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone().reverse(), b]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request only [a ASC NULLS FIRST] - a prefix of the reversed ordering
    let prefix_ordering = LexOrdering::new(vec![a.clone().asc().nulls_first()]).unwrap();
    let plan = sort_exec(prefix_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 DESC NULLS LAST, b@1 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 ASC]
    "
    );
}

#[test]
fn test_prefix_match_with_limit() {
    // Test prefix matching with LIMIT - important for TopK optimization
    let schema = schema();

    // Source has [a ASC, b DESC, c ASC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let c = sort_expr("c", &schema);
    let source_ordering =
        LexOrdering::new(vec![a.clone(), b.clone().reverse(), c]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request [a DESC NULLS LAST, b ASC NULLS FIRST] with LIMIT 100
    // This is a prefix (2 columns) of the reversed 3-column ordering
    let prefix_ordering =
        LexOrdering::new(vec![a.reverse(), b.clone().asc().nulls_first()]).unwrap();
    let plan = sort_exec_with_fetch(prefix_ordering, Some(100), source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=100), expr=[a@0 DESC NULLS LAST, b@1 ASC], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC, b@1 DESC NULLS LAST, c@2 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: TopK(fetch=100), expr=[a@0 DESC NULLS LAST, b@1 ASC], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST, b@1 ASC], reverse_row_groups=true
    "
    );
}

#[test]
fn test_prefix_match_through_transparent_nodes() {
    // Test prefix matching works through transparent nodes
    let schema = schema();

    // Source has [a DESC NULLS LAST, b ASC, c DESC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let c = sort_expr("c", &schema);
    let source_ordering =
        LexOrdering::new(vec![a.clone().reverse(), b, c.reverse()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);
    let repartition = repartition_exec(source);

    // Request only [a ASC NULLS FIRST] - prefix of reversed ordering
    let prefix_ordering = LexOrdering::new(vec![a.clone().asc().nulls_first()]).unwrap();
    let plan = sort_exec(prefix_ordering, repartition);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
        -   RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 DESC NULLS LAST, b@1 ASC, c@2 DESC NULLS LAST], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          -   RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 ASC]
    "
    );
}

#[test]
fn test_exact_prefix_match_same_direction() {
    // Test that when the requested sort [a DESC] matches a prefix of the source's
    // natural ordering [a DESC, b ASC], the Sort is eliminated (Exact pushdown).
    let schema = schema();

    // Source has [a DESC, b ASC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone().reverse(), b]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request [a DESC] - same direction as source prefix, Sort should be eliminated
    let same_direction = LexOrdering::new(vec![a.clone().reverse()]).unwrap();
    let plan = sort_exec(same_direction, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 DESC NULLS LAST, b@1 ASC], file_type=parquet
      output:
        Ok:
          - DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 DESC NULLS LAST, b@1 ASC], file_type=parquet
    "
    );
}

#[test]
fn test_inexact_pushdown_when_prefix_longer_than_source() {
    // Source has [a DESC] ordering, request is [a ASC, b DESC] — longer
    // than the source ordering so the prefix can't be matched. The
    // primary sort column 'a' is in the file schema, so sort pushdown
    // returns `Inexact` with `sort_order_for_reorder` set, drops the
    // source's `output_ordering` (the runtime reorder invalidates it),
    // and leaves the outer `SortExec` to enforce the full ordering.
    let schema = schema();

    // Source has [a DESC] ordering (single column)
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone().reverse()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request [a ASC, b DESC] - longer than source, can't be a prefix
    let longer_ordering =
        LexOrdering::new(vec![a.clone().asc().nulls_first(), b.reverse()]).unwrap();
    let plan = sort_exec(longer_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 DESC NULLS LAST], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 ASC, b@1 DESC NULLS LAST]
    "
    );
}

// ============================================================================
// ORIGINAL TESTS
// ============================================================================

#[test]
fn test_sort_through_repartition() {
    // Sort should push through RepartitionExec
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);
    let repartition = repartition_exec(source);

    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, repartition);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_nested_sorts() {
    // Nested sort operations - only innermost can be optimized
    let schema = schema();
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let inner_sort = sort_exec(desc_ordering, source);

    let sort_exprs2 = LexOrdering::new(vec![b]).unwrap();
    let plan = sort_exec(sort_exprs2, inner_sort);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
        -   SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
          -   SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_non_sort_plans_unchanged() {
    // Plans without SortExec should pass through unchanged
    let schema = schema();
    let plan = parquet_exec(schema.clone());

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      output:
        Ok:
          - DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
}

#[test]
fn test_optimizer_properties() {
    // Test optimizer metadata
    let optimizer = PushdownSort::new();

    assert_eq!(optimizer.name(), "PushdownSort");
    assert!(optimizer.schema_check());
}

#[test]
fn test_sort_through_coalesce_partitions() {
    // Sort should push through CoalescePartitionsExec
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);
    let repartition = repartition_exec(source);
    let coalesce_parts = coalesce_partitions_exec(repartition);

    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, coalesce_parts);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   CoalescePartitionsExec
        -     RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   CoalescePartitionsExec
          -     RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_complex_plan_with_multiple_operators() {
    // Test a complex plan with multiple operators between sort and source
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);
    let repartition = repartition_exec(source);
    let coalesce_parts = coalesce_partitions_exec(repartition);

    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, coalesce_parts);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   CoalescePartitionsExec
        -     RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   CoalescePartitionsExec
          -     RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_multiple_sorts_different_columns() {
    // Test nested sorts on different columns - only innermost can optimize
    let schema = schema();
    let a = sort_expr("a", &schema);
    let c = sort_expr("c", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // First sort by column 'a' DESC (reverse of source)
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort1 = sort_exec(desc_ordering, source);

    // Then sort by column 'c' (different column, can't optimize)
    let sort_exprs2 = LexOrdering::new(vec![c]).unwrap();
    let plan = sort_exec(sort_exprs2, sort1);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
        -   SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
          -   SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_inexact_pushdown_for_unordered_source() {
    // Source has no declared `output_ordering`, request is `[a ASC]`.
    // The reversed-equivalence check can't fire (nothing to reverse),
    // but 'a' is in the file schema — sort pushdown returns `Inexact`
    // with `sort_order_for_reorder` set so the opener can sort row
    // groups by `min(a)` at scan time. The surrounding `SortExec`
    // stays in place to enforce the full ordering.
    let schema = schema();
    let source = parquet_exec(schema.clone()); // No output_ordering
    let sort_exprs = LexOrdering::new(vec![sort_expr("a", &schema)]).unwrap();
    let plan = sort_exec(sort_exprs, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 ASC]
    "
    );
}

#[test]
fn test_inexact_pushdown_when_request_doesnt_match_source_ordering() {
    // The requested sort column ('b') doesn't match the source's natural
    // ordering ('a' ASC). Neither natural nor reversed satisfies the
    // request, but 'b' is in the file schema — so sort pushdown returns
    // `Inexact` with `sort_order_for_reorder` set, drops the source's
    // claimed `output_ordering` (the runtime row-group reorder
    // invalidates it), and keeps the surrounding `SortExec` for
    // correctness.
    let schema = schema();

    // Source sorted by 'a' ASC
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Request sort by 'b' (different column)
    let sort_exprs = LexOrdering::new(vec![b]).unwrap();
    let plan = sort_exec(sort_exprs, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
        -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
          -   DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[b@1 ASC]
    "
    );
}

#[test]
fn test_pushdown_through_blocking_node() {
    // Test that pushdown works for inner sort even when outer sort is blocked
    // Structure: Sort -> Aggregate (blocks pushdown) -> Sort -> Scan
    // The outer sort can't push through aggregate, but the inner sort should still optimize
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_plan::aggregates::{
        AggregateExec, AggregateMode, PhysicalGroupBy,
    };
    use std::sync::Arc;

    let schema = schema();

    // Bottom: DataSource with [a ASC NULLS LAST] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Inner Sort: [a DESC NULLS FIRST] - exact reverse, CAN push down to source
    let inner_sort_ordering = LexOrdering::new(vec![a.clone().reverse()]).unwrap();
    let inner_sort = sort_exec(inner_sort_ordering, source);

    // Middle: Aggregate (blocks pushdown from outer sort)
    // GROUP BY a, COUNT(b)
    let group_by = PhysicalGroupBy::new_single(vec![(
        Arc::new(expressions::Column::new("a", 0)) as _,
        "a".to_string(),
    )]);

    let count_expr = Arc::new(
        AggregateExprBuilder::new(
            count_udaf(),
            vec![Arc::new(expressions::Column::new("b", 1)) as _],
        )
        .schema(Arc::clone(&schema))
        .alias("COUNT(b)")
        .build()
        .unwrap(),
    );

    let aggregate = Arc::new(
        AggregateExec::try_new(
            AggregateMode::Final,
            group_by,
            vec![count_expr],
            vec![None],
            inner_sort,
            Arc::clone(&schema),
        )
        .unwrap(),
    );

    // Outer Sort: [a ASC] - this CANNOT push down through aggregate
    let outer_sort_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let plan = sort_exec(outer_sort_ordering, aggregate);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
        -   AggregateExec: mode=Final, gby=[a@0 as a], aggr=[COUNT(b)], group_clustering_mode=Full
        -     SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          -   AggregateExec: mode=Final, gby=[a@0 as a], aggr=[COUNT(b)], group_clustering_mode=Full
          -     SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

// ============================================================================
// PROJECTION TESTS
// ============================================================================

#[test]
fn test_sort_pushdown_through_simple_projection() {
    // Sort pushes through projection with simple column references
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT a, b (simple column references)
    let projection = simple_projection_exec(source, vec![0, 1]); // columns a, b

    // Request [a DESC] - should push through projection to source
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[a@0 as a, b@1 as b]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_sort_pushdown_through_projection_with_alias() {
    // Sort pushes through projection with column aliases
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT a AS id, b AS value
    let projection = projection_exec_with_alias(source, vec![(0, "id"), (1, "value")]);

    // Request [id DESC] - should map to [a DESC] and push down
    let id_expr = sort_expr_named("id", 0);
    let desc_ordering = LexOrdering::new(vec![id_expr.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[id@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as id, b@1 as value]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[id@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[a@0 as id, b@1 as value]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_no_sort_pushdown_through_computed_projection() {
    use datafusion_expr::Operator;

    // Sort should NOT push through projection with computed columns
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT a+b as sum, c
    let projection = projection_exec(
        vec![
            (
                Arc::new(expressions::BinaryExpr::new(
                    Arc::new(expressions::Column::new("a", 0)),
                    Operator::Plus,
                    Arc::new(expressions::Column::new("b", 1)),
                )) as Arc<dyn PhysicalExpr>,
                "sum".to_string(),
            ),
            (
                Arc::new(expressions::Column::new("c", 2)) as Arc<dyn PhysicalExpr>,
                "c".to_string(),
            ),
        ],
        source,
    )
    .unwrap();

    // Request [sum DESC] - should NOT push down (sum is computed)
    let sum_expr = sort_expr_named("sum", 0);
    let desc_ordering = LexOrdering::new(vec![sum_expr.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[sum@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 + b@1 as sum, c@2 as c]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[sum@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[a@0 + b@1 as sum, c@2 as c]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    "
    );
}

#[test]
fn test_sort_pushdown_projection_reordered_columns() {
    // Sort pushes through projection that reorders columns
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT c, b, a (columns reordered)
    let projection = simple_projection_exec(source, vec![2, 1, 0]); // c, b, a

    // Request [a DESC] where a is now at index 2 in projection output
    let a_expr_at_2 = sort_expr_named("a", 2);
    let desc_ordering = LexOrdering::new(vec![a_expr_at_2.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@2 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[c@2 as c, b@1 as b, a@0 as a]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@2 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[c@2 as c, b@1 as b, a@0 as a]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_sort_pushdown_projection_with_limit() {
    // Sort with LIMIT pushes through simple projection
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT a, b
    let projection = simple_projection_exec(source, vec![0, 1]);

    // Request [a DESC] with LIMIT 10
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec_with_fetch(desc_ordering, Some(10), projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[a@0 as a, b@1 as b]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_sort_pushdown_through_projection() {
    // Sort pushes through both projection and coalesce batches
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT a, b
    let projection = simple_projection_exec(source, vec![0, 1]);

    // Request [a DESC]
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[a@0 as a, b@1 as b]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

#[test]
fn test_sort_pushdown_projection_subset_of_columns() {
    // Sort pushes through projection that selects subset of columns
    let schema = schema();

    // Source has [a ASC, b ASC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone(), b.clone()]).unwrap();
    let source = parquet_exec_with_sort(schema.clone(), vec![source_ordering]);

    // Projection: SELECT a (subset of columns)
    let projection = simple_projection_exec(source, vec![0]);

    // Request [a DESC]
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a]
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC, b@1 ASC], file_type=parquet
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   ProjectionExec: expr=[a@0 as a]
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet, sort_order_for_reorder=[a@0 DESC NULLS LAST], reverse_row_groups=true
    "
    );
}

// ============================================================================
// TESTSCAN DEMONSTRATION TESTS
// ============================================================================
// These tests use TestScan to demonstrate how sort pushdown works more clearly
// than ParquetExec. TestScan can accept ANY ordering (not just reverse) and
// displays the requested ordering explicitly in the output.

#[test]
fn test_sort_pushdown_with_test_scan_basic() {
    // Demonstrates TestScan showing requested ordering clearly
    let schema = schema();

    // Source has [a ASC] ordering
    let a = sort_expr("a", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone()]).unwrap();
    let source = test_scan_with_ordering(schema.clone(), source_ordering);

    // Request [a DESC] ordering
    let desc_ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(desc_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   TestScan: output_ordering=[a@0 ASC]
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   TestScan: output_ordering=[a@0 ASC], requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_sort_pushdown_with_test_scan_multi_column() {
    // Demonstrates TestScan with multi-column ordering
    let schema = schema();

    // Source has [a ASC, b DESC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone(), b.clone().reverse()]).unwrap();
    let source = test_scan_with_ordering(schema.clone(), source_ordering);

    // Request [a DESC, b ASC] ordering (reverse of source)
    let reverse_ordering = LexOrdering::new(vec![a.reverse(), b]).unwrap();
    let plan = sort_exec(reverse_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST, b@1 ASC], preserve_partitioning=[false]
        -   TestScan: output_ordering=[a@0 ASC, b@1 DESC NULLS LAST]
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST, b@1 ASC], preserve_partitioning=[false]
          -   TestScan: output_ordering=[a@0 ASC, b@1 DESC NULLS LAST], requested_ordering=[a@0 DESC NULLS LAST, b@1 ASC]
    "
    );
}

#[test]
fn test_sort_pushdown_with_test_scan_arbitrary_ordering() {
    // Demonstrates that TestScan can accept ANY ordering (not just reverse)
    // This is different from ParquetExec which only supports reverse scans
    let schema = schema();

    // Source has [a ASC, b ASC] ordering
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source_ordering = LexOrdering::new(vec![a.clone(), b.clone()]).unwrap();
    let source = test_scan_with_ordering(schema.clone(), source_ordering);

    // Request [a ASC, b DESC] - NOT a simple reverse, but TestScan accepts it
    let mixed_ordering = LexOrdering::new(vec![a, b.reverse()]).unwrap();
    let plan = sort_exec(mixed_ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
        -   TestScan: output_ordering=[a@0 ASC, b@1 ASC]
      output:
        Ok:
          - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
          -   TestScan: output_ordering=[a@0 ASC, b@1 ASC], requested_ordering=[a@0 ASC, b@1 DESC NULLS LAST]
    "
    );
}

// ============================================================================
// EXACT PUSHDOWN TESTS (source guarantees ordering, SortExec removed)
// ============================================================================

#[test]
fn test_sort_pushdown_exact_no_fetch_no_limit() {
    // When a source returns Exact (without fetch), the SortExec should be
    // removed entirely with no GlobalLimitExec wrapper.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let b = sort_expr("b", &schema);
    let source =
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true));

    let ordering = LexOrdering::new(vec![a, b.reverse()]).unwrap();
    let plan = sort_exec(ordering, source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 ASC, b@1 DESC NULLS LAST], preserve_partitioning=[false]
        -   TestScan
      output:
        Ok:
          - TestScan: requested_ordering=[a@0 ASC, b@1 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_custom_plan_with_fetch_keeps_outer_sort() -> Result<()> {
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source = TestScan::new(schema.clone(), vec![[a.clone()].into()])
        .with_supports_fetch(true)
        .with_fetch(Some(10))
        .unwrap();
    let ordering = LexOrdering::new(vec![a, sort_expr("b", &schema)]).unwrap();
    let plan = sort_exec(ordering.clone(), source);

    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 1;
    let optimized = EnsureRequirements::new().optimize(plan, &config)?;
    let sort = optimized
        .downcast_ref::<SortExec>()
        .expect("a fetched custom plan must retain the requested outer sort");
    assert_eq!(sort.expr(), &ordering);
    assert!(sort.input().is::<TestScan>());
    assert_eq!(sort.input().fetch(), Some(10));
    Ok(())
}

#[test]
fn test_sort_pushdown_exact_preserves_fetch_with_global_limit() {
    // When a source returns Exact but does NOT support with_fetch(),
    // the optimizer must wrap the result with GlobalLimitExec to preserve
    // the LIMIT from the eliminated SortExec.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source =
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true));

    let ordering = LexOrdering::new(vec![a]).unwrap();
    let plan = sort_exec_with_fetch(ordering, Some(10), source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 ASC], preserve_partitioning=[false]
        -   TestScan
      output:
        Ok:
          - GlobalLimitExec: skip=0, fetch=10
          -   TestScan: requested_ordering=[a@0 ASC]
    "
    );
}

#[test]
fn test_sort_pushdown_exact_preserves_fetch_with_source_support() {
    // When a source returns Exact AND supports with_fetch(),
    // the limit should be pushed into the source directly (no GlobalLimitExec).
    let schema = schema();
    let a = sort_expr("a", &schema);
    let source = Arc::new(
        TestScan::new(schema.clone(), vec![])
            .with_exact_pushdown(true)
            .with_supports_fetch(true),
    );

    let ordering = LexOrdering::new(vec![a]).unwrap();
    let plan = sort_exec_with_fetch(ordering, Some(10), source);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 ASC], preserve_partitioning=[false]
        -   TestScan
      output:
        Ok:
          - TestScan: requested_ordering=[a@0 ASC], fetch=10
    "
    );
}

/// A scan that answers `Exact` for any ordering, with `partitions` output
/// partitions, that takes a fetch when `supports_fetch`.
fn exact_scan(partitions: usize, supports_fetch: bool) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        TestScan::new(schema(), vec![])
            .with_exact_pushdown(true)
            .with_supports_fetch(supports_fetch)
            .with_partition_count(partitions),
    )
}

#[test]
fn test_sort_pushdown_exact_pushes_fetch_through_projection() {
    // The limit of the eliminated SortExec passes the projection and goes
    // into the source.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(1, true), vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec_with_fetch(ordering, Some(10), projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     TestScan
      output:
        Ok:
          - ProjectionExec: expr=[a@0 as a, b@1 as b]
          -   TestScan: requested_ordering=[a@0 DESC NULLS LAST], fetch=10
    "
    );
}

#[test]
fn test_sort_pushdown_exact_pushes_fetch_through_cooperative_and_projection() {
    let schema = schema();
    let a = sort_expr("a", &schema);
    let cooperative = Arc::new(CooperativeExec::new(exact_scan(1, true)));
    let projection = simple_projection_exec(cooperative, vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec_with_fetch(ordering, Some(10), projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     CooperativeExec
        -       TestScan
      output:
        Ok:
          - ProjectionExec: expr=[a@0 as a, b@1 as b]
          -   CooperativeExec
          -     TestScan: requested_ordering=[a@0 DESC NULLS LAST], fetch=10
    "
    );
}

#[test]
fn test_sort_pushdown_exact_places_limit_below_projection() {
    // The source can't take a fetch: the limit goes right above it, so the
    // projection only sees the rows that are kept.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(1, false), vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec_with_fetch(ordering, Some(10), projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     TestScan
      output:
        Ok:
          - ProjectionExec: expr=[a@0 as a, b@1 as b]
          -   GlobalLimitExec: skip=0, fetch=10
          -     TestScan: requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_sort_pushdown_exact_keeps_offset_above_pushed_fetch() {
    // `OFFSET 5 LIMIT 10`: the outer limit stays, the sort's fetch of 15 goes
    // into the source.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(1, true), vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort = sort_exec_with_fetch(ordering, Some(15), projection);
    let plan = Arc::new(GlobalLimitExec::new(sort, 5, Some(10)));

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - GlobalLimitExec: skip=5, fetch=10
        -   SortExec: TopK(fetch=15), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -     ProjectionExec: expr=[a@0 as a, b@1 as b]
        -       TestScan
      output:
        Ok:
          - GlobalLimitExec: skip=5, fetch=10
          -   ProjectionExec: expr=[a@0 as a, b@1 as b]
          -     TestScan: requested_ordering=[a@0 DESC NULLS LAST], fetch=15
    "
    );
}

#[test]
fn test_sort_pushdown_exact_partitioned_pushes_fetch_through_projection() {
    // SPM -> SortExec(preserve_partitioning): each partition keeps its own
    // fetch, in the source below the projection.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(4, true), vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort = sort_exec_with_fetch_and_preserve_partitioning(
        ordering.clone(),
        Some(10),
        projection,
    );
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     ProjectionExec: expr=[a@0 as a, b@1 as b]
        -       TestScan
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   BufferExec: capacity=1073741824
          -     ProjectionExec: expr=[a@0 as a, b@1 as b]
          -       TestScan: requested_ordering=[a@0 DESC NULLS LAST], fetch=10
    "
    );
}

#[test]
fn test_sort_pushdown_exact_partitioned_places_local_limit_below_projection() {
    // The source can't take a fetch: a per-partition limit, not a global one,
    // goes right above it.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(4, false), vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort = sort_exec_with_fetch_and_preserve_partitioning(
        ordering.clone(),
        Some(10),
        projection,
    );
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     ProjectionExec: expr=[a@0 as a, b@1 as b]
        -       TestScan
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   BufferExec: capacity=1073741824
          -     ProjectionExec: expr=[a@0 as a, b@1 as b]
          -       LocalLimitExec: fetch=10
          -         TestScan: requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_sort_pushdown_standalone_partitioned_exact_places_local_limit_below_projection() {
    // A standalone SortExec(preserve_partitioning) keeps a per-partition fetch.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(4, false), vec![0, 1]);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan =
        sort_exec_with_fetch_and_preserve_partitioning(ordering, Some(10), projection);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -   ProjectionExec: expr=[a@0 as a, b@1 as b]
        -     TestScan
      output:
        Ok:
          - ProjectionExec: expr=[a@0 as a, b@1 as b]
          -   LocalLimitExec: fetch=10
          -     TestScan: requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_sort_pushdown_exact_keeps_limit_above_repartition() {
    // A round robin repartition splits one input partition into several, so a
    // per-partition limit can't go below it.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let projection = simple_projection_exec(exact_scan(1, true), vec![0, 1]);
    let repartition = repartition_exec(projection);

    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort = sort_exec_with_fetch_and_preserve_partitioning(
        ordering.clone(),
        Some(10),
        repartition,
    );
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
        -       ProjectionExec: expr=[a@0 as a, b@1 as b]
        -         TestScan
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   BufferExec: capacity=1073741824
          -     LocalLimitExec: fetch=10
          -       RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
          -         ProjectionExec: expr=[a@0 as a, b@1 as b]
          -           TestScan: requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

/// One batch with column `a`.
fn batch_of(schema: &Arc<Schema>, values: Vec<i64>) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(Int64Array::from(values)) as ArrayRef],
    )?)
}

/// Runs `PushdownSort` on `plan`, checks that a scan below a projection holds
/// `scan_fetch`, and returns the rows of the optimized plan.
async fn optimize_and_collect(
    plan: Arc<dyn ExecutionPlan>,
    scan_fetch: usize,
) -> Result<Vec<RecordBatch>> {
    let mut config = ConfigOptions::new();
    config.optimizer.enable_sort_pushdown = true;
    let optimized = PushdownSort::new().optimize(plan, &config)?;

    let mut fetch_below_projection = None;
    optimized.apply(|node| {
        if node.name() == "ProjectionExec" {
            fetch_below_projection = node.children()[0].fetch();
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(fetch_below_projection, Some(scan_fetch));

    let ctx = SessionContext::new();
    collect(optimized, ctx.task_ctx()).await
}

#[tokio::test]
async fn test_sort_pushdown_exact_fetch_through_projection_returns_top_rows() -> Result<()>
{
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let source = exact_memory_exec(
        &[vec![
            batch_of(&schema, vec![9, 8, 7])?,
            batch_of(&schema, vec![6, 5, 4])?,
        ]],
        Arc::clone(&schema),
    )?;
    let projection = simple_projection_exec(source, vec![0]);
    let ordering = LexOrdering::new(vec![sort_expr("a", &schema).reverse()]).unwrap();
    let sort = sort_exec_with_fetch(ordering, Some(4), projection);
    let plan = Arc::new(GlobalLimitExec::new(sort, 1, Some(3)));

    let batches = optimize_and_collect(plan, 4).await?;
    let expected = [
        "+---+", "| a |", "+---+", "| 8 |", "| 7 |", "| 6 |", "+---+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn test_sort_pushdown_exact_partitioned_fetch_through_projection_returns_top_rows()
-> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let source = exact_memory_exec(
        &[
            vec![batch_of(&schema, vec![9, 7, 5, 3])?],
            vec![batch_of(&schema, vec![8, 6, 4, 2])?],
        ],
        Arc::clone(&schema),
    )?;
    let projection = simple_projection_exec(source, vec![0]);
    let ordering = LexOrdering::new(vec![sort_expr("a", &schema).reverse()]).unwrap();
    let sort = sort_exec_with_fetch_and_preserve_partitioning(
        ordering.clone(),
        Some(3),
        projection,
    );
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 3);

    let batches = optimize_and_collect(plan, 3).await?;
    let expected = [
        "+---+", "| a |", "+---+", "| 9 |", "| 8 |", "| 7 |", "+---+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

// ============================================================================
// UNION TESTS
// ============================================================================

#[test]
fn test_sort_pushdown_through_union_exact() {
    // Every input of the union is exact, so the per-partition sort is removed
    // and the merge above the union combines the inputs.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let union = union_exec(vec![
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true)),
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true)),
    ]);
    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort =
        sort_exec_with_fetch_and_preserve_partitioning(ordering.clone(), Some(10), union);
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     UnionExec
        -       TestScan
        -       TestScan
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   BufferExec: capacity=1073741824
          -     UnionExec
          -       GlobalLimitExec: skip=0, fetch=10
          -         TestScan: requested_ordering=[a@0 DESC NULLS LAST]
          -       GlobalLimitExec: skip=0, fetch=10
          -         TestScan: requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_sort_pushdown_through_union_inexact_input_keeps_sort() {
    // One input is only inexact, so the sort stays. Only the inexact input is
    // rewritten: an exact rewrite pays off only when it replaces the sort.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let union = union_exec(vec![
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true)),
        Arc::new(TestScan::new(schema.clone(), vec![])),
    ]);
    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort =
        sort_exec_with_fetch_and_preserve_partitioning(ordering.clone(), Some(10), union);
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     UnionExec
        -       TestScan
        -       TestScan
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
          -     UnionExec
          -       TestScan
          -       TestScan: requested_ordering=[a@0 DESC NULLS LAST]
    "
    );
}

#[test]
fn test_sort_pushdown_through_union_under_coalesce_unchanged() {
    // Every input is exact, but the coalesce above the union keeps the sort,
    // so the exact rewrites would not pay off and the plan is unchanged.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let union = union_exec(vec![
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true)),
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true)),
    ]);
    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec(ordering, coalesce_partitions_exec(union));

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
        -   CoalescePartitionsExec
        -     UnionExec
        -       TestScan
        -       TestScan
      output:
        Ok:
          - SortExec: expr=[a@0 DESC NULLS LAST], preserve_partitioning=[false]
          -   CoalescePartitionsExec
          -     UnionExec
          -       TestScan
          -       TestScan
    "
    );
}

#[test]
fn test_sort_pushdown_through_union_unsupported_input_keeps_sort() {
    // A `FilterExec` input can't take the ordering, so the sort stays. No input
    // is inexact, so the plan is unchanged.
    let schema = schema();
    let a = sort_expr("a", &schema);
    let union = union_exec(vec![
        Arc::new(TestScan::new(schema.clone(), vec![]).with_exact_pushdown(true)),
        filter_exec(expressions::lit(true), parquet_exec(schema.clone())),
    ]);
    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort =
        sort_exec_with_fetch_and_preserve_partitioning(ordering.clone(), Some(10), union);
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     UnionExec
        -       TestScan
        -       FilterExec: true
        -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
          -     UnionExec
          -       TestScan
          -       FilterExec: true
          -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
}

#[test]
fn test_sort_pushdown_through_union_all_unsupported_unchanged() {
    let schema = schema();
    let a = sort_expr("a", &schema);
    let union = union_exec(vec![
        filter_exec(expressions::lit(true), parquet_exec(schema.clone())),
        filter_exec(expressions::lit(true), parquet_exec(schema)),
    ]);
    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let sort =
        sort_exec_with_fetch_and_preserve_partitioning(ordering.clone(), Some(10), union);
    let plan = sort_preserving_merge_exec_with_fetch(ordering, sort, 10);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
        -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -     UnionExec
        -       FilterExec: true
        -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        -       FilterExec: true
        -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      output:
        Ok:
          - SortPreservingMergeExec: [a@0 DESC NULLS LAST], fetch=10
          -   SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
          -     UnionExec
          -       FilterExec: true
          -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          -       FilterExec: true
          -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
}

#[test]
fn test_sort_pushdown_through_union_all_unsupported_standalone_topk_unchanged() {
    let schema = schema();
    let a = sort_expr("a", &schema);
    let union = union_exec(vec![
        filter_exec(expressions::lit(true), parquet_exec(schema.clone())),
        filter_exec(expressions::lit(true), parquet_exec(schema)),
    ]);
    let ordering = LexOrdering::new(vec![a.reverse()]).unwrap();
    let plan = sort_exec_with_fetch_and_preserve_partitioning(ordering, Some(10), union);

    insta::assert_snapshot!(
        OptimizationTest::new(plan, PushdownSort::new(), true),
        @r"
    OptimizationTest:
      input:
        - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
        -   UnionExec
        -     FilterExec: true
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        -     FilterExec: true
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      output:
        Ok:
          - SortExec: TopK(fetch=10), expr=[a@0 DESC NULLS LAST], preserve_partitioning=[true]
          -   UnionExec
          -     FilterExec: true
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          -     FilterExec: true
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
}
