// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use insta::assert_snapshot;
use std::sync::Arc;
use std::{
    pin::Pin,
    task::{Context, Poll},
};

use arrow::array::{ArrayRef, Int32Array, record_batch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::config::ConfigOptions;
use datafusion_common::test_util::batches_to_string;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{ColumnStatistics, JoinType, ScalarValue, stats::Precision};
use datafusion_common::{JoinSide, NullEquality};
use datafusion_common::{Result, Statistics};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::col;
use datafusion_physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, NegativeExpr, lit,
};
use datafusion_physical_expr::intervals::utils::check_support;
use datafusion_physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, RangePartitioning, SplitPoint,
};
use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;
use datafusion_physical_optimizer::PhysicalOptimizerContext;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion_physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion_physical_optimizer::join_selection::JoinSelection;
use datafusion_physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::collect;
use datafusion_physical_plan::displayable;
use datafusion_physical_plan::joins::utils::ColumnIndex;
use datafusion_physical_plan::joins::utils::JoinFilter;
use datafusion_physical_plan::joins::{
    CrossJoinExec, HashJoinExec, HashJoinExecBuilder, NestedLoopJoinExec, PartitionMode,
};
use datafusion_physical_plan::operator_statistics::{
    ClosureStatisticsProvider, StatisticsRegistry, StatisticsResult,
};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::{
    ChildrenPropertiesMode, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, StatisticsArgs,
    StatisticsContext,
    execution_plan::{Boundedness, EmissionType},
};

use futures::Stream;
use object_store::memory::InMemory;
use rstest::rstest;

use super::pushdown_utils::TestScanBuilder;

/// Return statistics for empty table
fn empty_statistics() -> Statistics {
    Statistics {
        num_rows: Precision::Absent,
        total_byte_size: Precision::Absent,
        column_statistics: vec![ColumnStatistics::new_unknown()],
    }
}

/// Get table thresholds: (num_rows, byte_size)
fn get_thresholds() -> (usize, usize) {
    let optimizer_options = ConfigOptions::new().optimizer;
    (
        optimizer_options.hash_join_single_partition_threshold_rows,
        optimizer_options.hash_join_single_partition_threshold,
    )
}

/// The byte size [`small_statistics`] derives from the configured threshold.
fn small_byte_size() -> usize {
    get_thresholds().1 / 128
}

/// The byte size [`big_statistics`] derives from the configured threshold.
fn big_byte_size() -> usize {
    get_thresholds().1 * 2
}

/// Return statistics for small table
fn small_statistics() -> Statistics {
    let (threshold_num_rows, threshold_byte_size) = get_thresholds();
    Statistics {
        num_rows: Precision::Inexact(threshold_num_rows / 128),
        total_byte_size: Precision::Inexact(threshold_byte_size / 128),
        column_statistics: vec![ColumnStatistics::new_unknown()],
    }
}

/// Return statistics for big table
fn big_statistics() -> Statistics {
    let (threshold_num_rows, threshold_byte_size) = get_thresholds();
    Statistics {
        num_rows: Precision::Inexact(threshold_num_rows * 2),
        total_byte_size: Precision::Inexact(threshold_byte_size * 2),
        column_statistics: vec![ColumnStatistics::new_unknown()],
    }
}

/// Return statistics for big table
fn bigger_statistics() -> Statistics {
    let (threshold_num_rows, threshold_byte_size) = get_thresholds();
    Statistics {
        num_rows: Precision::Inexact(threshold_num_rows * 4),
        total_byte_size: Precision::Inexact(threshold_byte_size * 4),
        column_statistics: vec![ColumnStatistics::new_unknown()],
    }
}

fn create_big_and_small() -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
    let big = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("big_col", DataType::Int32, false)]),
    ));

    let small = Arc::new(StatisticsExec::new(
        small_statistics(),
        Schema::new(vec![Field::new("small_col", DataType::Int32, false)]),
    ));
    (big, small)
}

/// Create a column statistics vector for a single column
/// that has the given min/max/distinct_count properties.
///
/// Given min/max will be mapped to a [`ScalarValue`] if
/// they are not `None`.
fn create_column_stats(
    min: Option<u64>,
    max: Option<u64>,
    distinct_count: Option<usize>,
) -> Vec<ColumnStatistics> {
    vec![ColumnStatistics {
        distinct_count: distinct_count
            .map(Precision::Inexact)
            .unwrap_or(Precision::Absent),
        min_value: min
            .map(|size| Precision::Inexact(ScalarValue::UInt64(Some(size))))
            .unwrap_or(Precision::Absent),
        max_value: max
            .map(|size| Precision::Inexact(ScalarValue::UInt64(Some(size))))
            .unwrap_or(Precision::Absent),
        ..Default::default()
    }]
}

/// Create join filter for NLJoinExec with expression `big_col > small_col`
/// where both columns are 0-indexed and come from left and right inputs respectively
fn nl_join_filter() -> Option<JoinFilter> {
    let column_indices = vec![
        ColumnIndex {
            index: 0,
            side: JoinSide::Left,
        },
        ColumnIndex {
            index: 0,
            side: JoinSide::Right,
        },
    ];
    let intermediate_schema = Schema::new(vec![
        Field::new("big_col", DataType::Int32, false),
        Field::new("small_col", DataType::Int32, false),
    ]);
    let expression = Arc::new(BinaryExpr::new(
        Arc::new(Column::new_with_schema("big_col", &intermediate_schema).unwrap()),
        Operator::Gt,
        Arc::new(Column::new_with_schema("small_col", &intermediate_schema).unwrap()),
    )) as _;
    Some(JoinFilter::new(
        expression,
        column_indices,
        Arc::new(intermediate_schema),
    ))
}

/// Returns three plans with statistics of (min, max, distinct_count)
/// * big 100K rows @ (0, 50k, 50k)
/// * medium 10K rows @ (1k, 5k, 1k)
/// * small 1K rows @ (0, 100k, 1k)
fn create_nested_with_min_max() -> (
    Arc<dyn ExecutionPlan>,
    Arc<dyn ExecutionPlan>,
    Arc<dyn ExecutionPlan>,
) {
    let big = Arc::new(StatisticsExec::new(
        Statistics {
            num_rows: Precision::Inexact(100_000),
            column_statistics: create_column_stats(Some(0), Some(50_000), Some(50_000)),
            total_byte_size: Precision::Absent,
        },
        Schema::new(vec![Field::new("big_col", DataType::Int32, false)]),
    ));

    let medium = Arc::new(StatisticsExec::new(
        Statistics {
            num_rows: Precision::Inexact(10_000),
            column_statistics: create_column_stats(Some(1000), Some(5000), Some(1000)),
            total_byte_size: Precision::Absent,
        },
        Schema::new(vec![Field::new("medium_col", DataType::Int32, false)]),
    ));

    let small = Arc::new(StatisticsExec::new(
        Statistics {
            num_rows: Precision::Inexact(1000),
            column_statistics: create_column_stats(Some(0), Some(100_000), Some(1000)),
            total_byte_size: Precision::Absent,
        },
        Schema::new(vec![Field::new("small_col", DataType::Int32, false)]),
    ));

    (big, medium, small)
}

#[tokio::test]
async fn test_join_with_swap() {
    let (big, small) = create_big_and_small();

    let join = Arc::new(
        HashJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            vec![(
                Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()),
                Arc::new(Column::new_with_schema("small_col", &small.schema()).unwrap()),
            )],
            None,
            &JoinType::Left,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );

    let optimized_join = JoinSelection::new()
        .optimize(join, &ConfigOptions::new())
        .unwrap();

    let swapping_projection = optimized_join
        .downcast_ref::<ProjectionExec>()
        .expect("A proj is required to swap columns back to their original order");

    assert_eq!(swapping_projection.expr().len(), 2);
    let proj_expr = &swapping_projection.expr()[0];
    assert_eq!(proj_expr.alias, "big_col");
    assert_col_expr(&proj_expr.expr, "big_col", 1);
    let proj_expr = &swapping_projection.expr()[1];
    assert_eq!(proj_expr.alias, "small_col");
    assert_col_expr(&proj_expr.expr, "small_col", 0);

    let swapped_join = swapping_projection
        .input()
        .downcast_ref::<HashJoinExec>()
        .expect("The type of the plan should not be changed");

    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(small_byte_size())
    );
    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(big_byte_size())
    );
}

#[tokio::test]
async fn test_join_with_swap_to_sort_preserving_merge_fetch_side() {
    let (big, _) = create_big_and_small();
    let top1_input = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("top_col", DataType::Int32, false)]),
    ));
    let top1 = Arc::new(
        SortPreservingMergeExec::new(
            [PhysicalSortExpr::new_default(Arc::new(Column::new(
                "top_col", 0,
            )))]
            .into(),
            top1_input,
        )
        .with_fetch(Some(1)),
    );

    let join = Arc::new(
        HashJoinExec::try_new(
            Arc::clone(&big),
            top1,
            vec![(
                Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()),
                Arc::new(Column::new("top_col", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );

    let optimized_join = JoinSelection::new()
        .optimize(join, &ConfigOptions::new())
        .unwrap();
    let optimized_join = optimized_join
        .downcast_ref::<ProjectionExec>()
        .map(|projection| projection.input())
        .unwrap_or(&optimized_join);
    let swapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("optimized plan should contain a hash join");

    let left_spm = swapped_join
        .left()
        .downcast_ref::<SortPreservingMergeExec>()
        .expect("SPM fetch side should become the left/build input");
    assert_eq!(left_spm.fetch(), Some(1));
    let statistics_context = StatisticsContext::new();
    assert_eq!(
        statistics_context
            .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        Precision::Inexact(1)
    );
    let left_byte_size = statistics_context
        .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
        .unwrap()
        .total_byte_size;
    let right_byte_size = big_statistics().total_byte_size;
    assert!(
        left_byte_size.get_value() < right_byte_size.get_value(),
        "SPM fetch side should be estimated smaller than the big side"
    );
    assert_eq!(
        statistics_context
            .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        big_statistics().num_rows
    );
}

#[tokio::test]
async fn test_left_join_no_swap() {
    let (big, small) = create_big_and_small();

    let join = Arc::new(
        HashJoinExec::try_new(
            Arc::clone(&small),
            Arc::clone(&big),
            vec![(
                Arc::new(Column::new_with_schema("small_col", &small.schema()).unwrap()),
                Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()),
            )],
            None,
            &JoinType::Left,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );

    let optimized_join = JoinSelection::new()
        .optimize(join, &ConfigOptions::new())
        .unwrap();

    let swapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("The type of the plan should not be changed");

    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(small_byte_size())
    );
    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(big_byte_size())
    );
}

#[tokio::test]
async fn test_join_with_swap_semi() {
    let join_types = [JoinType::LeftSemi, JoinType::LeftAnti];
    for join_type in join_types {
        let (big, small) = create_big_and_small();

        let join = HashJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            vec![(
                Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()),
                Arc::new(Column::new_with_schema("small_col", &small.schema()).unwrap()),
            )],
            None,
            &join_type,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap();

        let original_schema = join.schema();

        let optimized_join = JoinSelection::new()
            .optimize(Arc::new(join), &ConfigOptions::new())
            .unwrap();

        let swapped_join = optimized_join.downcast_ref::<HashJoinExec>().expect(
            "A proj is not required to swap columns back to their original order",
        );

        assert_eq!(swapped_join.schema().fields().len(), 1);
        assert_eq!(
            StatisticsContext::new()
                .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
                .unwrap()
                .total_byte_size,
            Precision::Inexact(small_byte_size())
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
                .unwrap()
                .total_byte_size,
            Precision::Inexact(big_byte_size())
        );
        assert_eq!(original_schema, swapped_join.schema());
    }
}

/// A null-aware `LeftAnti` swaps to a null-aware `RightAnti` that builds on
/// the smaller subquery side. Besides the scalar `NOT IN`, this covers a
/// multi-key one (a multi-column `NOT IN`, correlation scope keys, or both),
/// which keeps the number of `NOT IN` value keys and the key order, and a
/// filtered one (a decorrelated correlated `NOT IN`), whose filter sides are
/// swapped with the inputs.
///
/// `PartitionMode::Partitioned` is deliberately not a case here: a null-aware
/// `LeftAnti` cannot be constructed in that mode at all, so there is no input
/// plan to optimize. See
/// `HashJoinExec::not_in`/`NotIn::try_new`.
#[rstest]
#[case::collect_left(PartitionMode::CollectLeft, 1, 1, false)]
#[case::auto(PartitionMode::Auto, 1, 1, false)]
#[case::filter(PartitionMode::CollectLeft, 1, 1, true)]
#[case::scope_key(PartitionMode::CollectLeft, 2, 1, false)]
#[case::multi_column(PartitionMode::CollectLeft, 2, 2, false)]
#[tokio::test]
async fn test_null_aware_left_anti_swaps_to_right_anti(
    #[case] partition_mode: PartitionMode,
    #[case] num_keys: usize,
    #[case] value_keys: usize,
    #[case] with_filter: bool,
) -> Result<()> {
    let (big, small) = create_big_and_small();
    let big_col = Arc::new(Column::new_with_schema("big_col", &big.schema())?) as _;
    let small_col = Arc::new(Column::new_with_schema("small_col", &small.schema())?) as _;
    let on = vec![(big_col, small_col); num_keys];
    let join = HashJoinExecBuilder::new(
        Arc::clone(&big),
        Arc::clone(&small),
        on,
        JoinType::LeftAnti,
    )
    .with_filter(if with_filter { nl_join_filter() } else { None })
    .with_partition_mode(partition_mode)
    .with_null_aware(true)
    .with_null_aware_value_keys(value_keys)
    .build()?;
    let original_schema = join.schema();

    let optimized_join =
        JoinSelection::new().optimize(Arc::new(join), &ConfigOptions::new())?;
    let swapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("anti join swap should not require a projection");

    assert_eq!(*swapped_join.join_type(), JoinType::RightAnti);
    assert_eq!(*swapped_join.partition_mode(), PartitionMode::CollectLeft);
    assert!(swapped_join.null_aware);
    assert_eq!(swapped_join.null_aware_value_keys, value_keys);
    assert_eq!(swapped_join.on().len(), num_keys);
    assert_eq!(swapped_join.left().schema().field(0).name(), "small_col");
    assert_eq!(swapped_join.right().schema().field(0).name(), "big_col");
    assert_eq!(swapped_join.schema(), original_schema);
    let filter_sides = swapped_join
        .filter()
        .map(|filter| filter.column_indices().iter().map(|c| c.side).collect());
    assert_eq!(
        filter_sides,
        with_filter.then(|| vec![JoinSide::Right, JoinSide::Left])
    );

    Ok(())
}

#[tokio::test]
async fn test_null_aware_auto_large_inputs_swaps_to_collect_left() -> Result<()> {
    let bigger: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
        bigger_statistics(),
        Schema::new(vec![Field::new("bigger_col", DataType::Int32, false)]),
    ));
    let big: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("big_col", DataType::Int32, false)]),
    ));
    let join = HashJoinExec::try_new(
        Arc::clone(&bigger),
        Arc::clone(&big),
        vec![(
            Arc::new(Column::new_with_schema("bigger_col", &bigger.schema())?),
            Arc::new(Column::new_with_schema("big_col", &big.schema())?),
        )],
        None,
        &JoinType::LeftAnti,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        true,
    )?;

    let optimized_join =
        JoinSelection::new().optimize(Arc::new(join), &ConfigOptions::new())?;
    let swapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("anti join swap should not require a projection");

    assert_eq!(*swapped_join.join_type(), JoinType::RightAnti);
    assert_eq!(*swapped_join.partition_mode(), PartitionMode::CollectLeft);
    assert!(swapped_join.null_aware);
    assert_eq!(swapped_join.left().schema().field(0).name(), "big_col");
    assert_eq!(swapped_join.right().schema().field(0).name(), "bigger_col");

    Ok(())
}

#[tokio::test]
async fn test_null_aware_left_anti_does_not_swap_when_left_is_smaller() -> Result<()> {
    let (big, small) = create_big_and_small();
    let join = HashJoinExec::try_new(
        Arc::clone(&small),
        Arc::clone(&big),
        vec![(
            Arc::new(Column::new_with_schema("small_col", &small.schema())?),
            Arc::new(Column::new_with_schema("big_col", &big.schema())?),
        )],
        None,
        &JoinType::LeftAnti,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        true,
    )?;

    let optimized_join =
        JoinSelection::new().optimize(Arc::new(join), &ConfigOptions::new())?;
    let unswapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("join type should remain unchanged");

    assert_eq!(*unswapped_join.join_type(), JoinType::LeftAnti);
    assert_eq!(*unswapped_join.partition_mode(), PartitionMode::CollectLeft);
    assert!(unswapped_join.null_aware);
    assert_eq!(unswapped_join.left().schema().field(0).name(), "small_col");
    assert_eq!(unswapped_join.right().schema().field(0).name(), "big_col");

    Ok(())
}

#[tokio::test]
async fn test_null_aware_left_anti_respects_disabled_join_reordering() -> Result<()> {
    let (big, small) = create_big_and_small();
    let join = HashJoinExec::try_new(
        Arc::clone(&big),
        Arc::clone(&small),
        vec![(
            Arc::new(Column::new_with_schema("big_col", &big.schema())?),
            Arc::new(Column::new_with_schema("small_col", &small.schema())?),
        )],
        None,
        &JoinType::LeftAnti,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        true,
    )?;
    let mut config = ConfigOptions::new();
    config.optimizer.join_reordering = false;

    let optimized_join = JoinSelection::new().optimize(Arc::new(join), &config)?;
    let unswapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("join type should remain unchanged");

    assert_eq!(*unswapped_join.join_type(), JoinType::LeftAnti);
    assert_eq!(*unswapped_join.partition_mode(), PartitionMode::CollectLeft);
    assert!(unswapped_join.null_aware);
    assert_eq!(unswapped_join.left().schema().field(0).name(), "big_col");
    assert_eq!(unswapped_join.right().schema().field(0).name(), "small_col");

    Ok(())
}

#[tokio::test]
async fn test_join_swap_uses_context_statistics_registry() -> Result<()> {
    let left: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("left_col", DataType::Int32, false)]),
    ));
    let right: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("right_col", DataType::Int32, false)]),
    ));
    let join = HashJoinExec::try_new(
        Arc::clone(&left),
        Arc::clone(&right),
        vec![(
            Arc::new(Column::new_with_schema("left_col", &left.schema())?),
            Arc::new(Column::new_with_schema("right_col", &right.schema())?),
        )],
        None,
        &JoinType::LeftAnti,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?;

    // Reports `right` as much smaller than its real stats: the swap below only
    // happens if `context`'s registry is actually threaded through.
    let mut registry = StatisticsRegistry::new();
    registry.register(Arc::new(ClosureStatisticsProvider::with_matches(
        |plan| plan.schema().field(0).name() == "right_col",
        |_plan, _child_stats| Ok(StatisticsResult::Computed(small_statistics().into())),
    )));

    struct ContextWithRegistry {
        config: ConfigOptions,
        registry: StatisticsRegistry,
    }

    impl PhysicalOptimizerContext for ContextWithRegistry {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
            Some(&self.registry)
        }
    }

    let context = ContextWithRegistry {
        config: ConfigOptions::new(),
        registry,
    };

    let optimized_join =
        JoinSelection::new().optimize_with_context(Arc::new(join), &context)?;
    let swapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("optimize_with_context should return a HashJoinExec");

    assert_eq!(*swapped_join.join_type(), JoinType::RightAnti);
    assert_eq!(swapped_join.left().schema().field(0).name(), "right_col");
    assert_eq!(swapped_join.right().schema().field(0).name(), "left_col");

    Ok(())
}

#[tokio::test]
async fn test_join_with_swap_mark() {
    let join_types = [JoinType::LeftMark, JoinType::RightMark];
    for join_type in join_types {
        let (big, small) = create_big_and_small();

        let join = HashJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            vec![(
                Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()),
                Arc::new(Column::new_with_schema("small_col", &small.schema()).unwrap()),
            )],
            None,
            &join_type,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap();

        let original_schema = join.schema();

        let optimized_join = JoinSelection::new()
            .optimize(Arc::new(join), &ConfigOptions::new())
            .unwrap();

        let swapped_join = optimized_join.downcast_ref::<HashJoinExec>().expect(
            "A proj is not required to swap columns back to their original order",
        );

        assert_eq!(swapped_join.schema().fields().len(), 2);
        assert_eq!(
            StatisticsContext::new()
                .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
                .unwrap()
                .total_byte_size,
            Precision::Inexact(small_byte_size())
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
                .unwrap()
                .total_byte_size,
            Precision::Inexact(big_byte_size())
        );
        assert_eq!(original_schema, swapped_join.schema());
    }
}

/// Compare the input plan with the plan after running the probe order optimizer.
macro_rules! assert_optimized {
    ($PLAN: expr, @$EXPECTED_LINES: literal $(,)?) => {

        let plan = Arc::new($PLAN);
        let optimized = JoinSelection::new()
            .optimize(plan.clone(), &ConfigOptions::new())
            .unwrap();

        let plan_string = displayable(optimized.as_ref()).indent(true).to_string();
        let actual = plan_string.trim();

        assert_snapshot!(
            actual,
            @$EXPECTED_LINES
        );
    };
}

#[tokio::test]
async fn test_nested_join_swap() {
    let (big, medium, small) = create_nested_with_min_max();

    // Form the inner join: big JOIN small
    let child_join = HashJoinExec::try_new(
        Arc::clone(&big),
        Arc::clone(&small),
        vec![(
            col("big_col", &big.schema()).unwrap(),
            col("small_col", &small.schema()).unwrap(),
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap();
    let child_schema = child_join.schema();

    // Form join tree `medium LEFT JOIN (big JOIN small)`
    let join = HashJoinExec::try_new(
        Arc::clone(&medium),
        Arc::new(child_join),
        vec![(
            col("medium_col", &medium.schema()).unwrap(),
            col("small_col", &child_schema).unwrap(),
        )],
        None,
        &JoinType::Left,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap();

    // Hash join uses the left side to build the hash table, and right side to probe it. We want
    // to keep left as small as possible, so if we can estimate (with a reasonable margin of error)
    // that the left side is smaller than the right side, we should swap the sides.
    //
    // The first hash join's left is 'small' table (with 1000 rows), and the second hash join's
    // left is the F(small IJ big) which has an estimated cardinality of 2000 rows (vs medium which
    // has an exact cardinality of 10_000 rows).
    assert_optimized!(
        join,
        @r"
    ProjectionExec: expr=[medium_col@2 as medium_col, big_col@0 as big_col, small_col@1 as small_col]
      HashJoinExec: mode=CollectLeft, join_type=Right, on=[(small_col@1, medium_col@0)]
        ProjectionExec: expr=[big_col@1 as big_col, small_col@0 as small_col]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(small_col@0, big_col@0)]
            StatisticsExec: col_count=1, row_count=Inexact(1000)
            StatisticsExec: col_count=1, row_count=Inexact(100000)
        StatisticsExec: col_count=1, row_count=Inexact(10000)
    "
    );
}

#[tokio::test]
async fn test_join_no_swap() {
    let (big, small) = create_big_and_small();
    let join = Arc::new(
        HashJoinExec::try_new(
            Arc::clone(&small),
            Arc::clone(&big),
            vec![(
                Arc::new(Column::new_with_schema("small_col", &small.schema()).unwrap()),
                Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );

    let optimized_join = JoinSelection::new()
        .optimize(join, &ConfigOptions::new())
        .unwrap();

    let swapped_join = optimized_join
        .downcast_ref::<HashJoinExec>()
        .expect("The type of the plan should not be changed");

    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(small_byte_size())
    );
    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(big_byte_size())
    );
}

#[rstest(
    join_type,
    case::inner(JoinType::Inner),
    case::left(JoinType::Left),
    case::right(JoinType::Right),
    case::full(JoinType::Full)
)]
#[tokio::test]
async fn test_nl_join_with_swap(join_type: JoinType) {
    let (big, small) = create_big_and_small();

    let join = Arc::new(
        NestedLoopJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            nl_join_filter(),
            &join_type,
            None,
        )
        .unwrap(),
    );

    let optimized_join = JoinSelection::new()
        .optimize(join, &ConfigOptions::new())
        .unwrap();

    let swapping_projection = optimized_join
        .downcast_ref::<ProjectionExec>()
        .expect("A proj is required to swap columns back to their original order");

    assert_eq!(swapping_projection.expr().len(), 2);
    let proj_expr = &swapping_projection.expr()[0];
    assert_eq!(proj_expr.alias, "big_col");
    assert_col_expr(&proj_expr.expr, "big_col", 1);
    let proj_expr = &swapping_projection.expr()[1];
    assert_eq!(proj_expr.alias, "small_col");
    assert_col_expr(&proj_expr.expr, "small_col", 0);

    let swapped_join = swapping_projection
        .input()
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("The type of the plan should not be changed");

    // Assert join side of big_col swapped in filter expression
    let swapped_filter = swapped_join.filter().unwrap();
    let swapped_big_col_idx = swapped_filter.schema().index_of("big_col").unwrap();
    let swapped_big_col_side = swapped_filter
        .column_indices()
        .get(swapped_big_col_idx)
        .unwrap()
        .side;
    assert_eq!(
        swapped_big_col_side,
        JoinSide::Right,
        "Filter column side should be swapped"
    );

    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(small_byte_size())
    );
    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(big_byte_size())
    );
}

#[rstest(
    join_type,
    case::left_semi(JoinType::LeftSemi),
    case::left_anti(JoinType::LeftAnti),
    case::right_semi(JoinType::RightSemi),
    case::right_anti(JoinType::RightAnti),
    case::right_mark(JoinType::RightMark)
)]
#[tokio::test]
async fn test_nl_join_with_swap_no_proj(join_type: JoinType) {
    let (big, small) = create_big_and_small();

    let join = Arc::new(
        NestedLoopJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            nl_join_filter(),
            &join_type,
            None,
        )
        .unwrap(),
    );

    let optimized_join = JoinSelection::new()
        .optimize(
            Arc::<NestedLoopJoinExec>::clone(&join),
            &ConfigOptions::new(),
        )
        .unwrap();

    let swapped_join = optimized_join
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("The type of the plan should not be changed");

    // Assert before/after schemas are equal
    assert_eq!(
        join.schema(),
        swapped_join.schema(),
        "Join schema should not be modified while optimization"
    );

    // Assert join side of big_col swapped in filter expression
    let swapped_filter = swapped_join.filter().unwrap();
    let swapped_big_col_idx = swapped_filter.schema().index_of("big_col").unwrap();
    let swapped_big_col_side = swapped_filter
        .column_indices()
        .get(swapped_big_col_idx)
        .unwrap()
        .side;
    assert_eq!(
        swapped_big_col_side,
        JoinSide::Right,
        "Filter column side should be swapped"
    );

    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.left().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(small_byte_size())
    );
    assert_eq!(
        StatisticsContext::new()
            .compute(swapped_join.right().as_ref(), &StatisticsArgs::new())
            .unwrap()
            .total_byte_size,
        Precision::Inexact(big_byte_size())
    );
}

#[rstest(
        join_type, projection, small_on_right,
        case::inner(JoinType::Inner, vec![1], true),
        case::left(JoinType::Left, vec![1], true),
        case::right(JoinType::Right, vec![1], true),
        case::full(JoinType::Full, vec![1], true),
        case::left_anti(JoinType::LeftAnti, vec![0], false),
        case::left_semi(JoinType::LeftSemi, vec![0], false),
        case::right_anti(JoinType::RightAnti, vec![0], true),
        case::right_semi(JoinType::RightSemi, vec![0], true),
    )]
#[tokio::test]
async fn test_hash_join_swap_on_joins_with_projections(
    join_type: JoinType,
    projection: Vec<usize>,
    small_on_right: bool,
) -> Result<()> {
    let (big, small) = create_big_and_small();

    let left = if small_on_right { &big } else { &small };
    let right = if small_on_right { &small } else { &big };

    let left_on = if small_on_right {
        "big_col"
    } else {
        "small_col"
    };
    let right_on = if small_on_right {
        "small_col"
    } else {
        "big_col"
    };

    let join = Arc::new(HashJoinExec::try_new(
        Arc::clone(left),
        Arc::clone(right),
        vec![(
            Arc::new(Column::new_with_schema(left_on, &left.schema())?),
            Arc::new(Column::new_with_schema(right_on, &right.schema())?),
        )],
        None,
        &join_type,
        Some(projection),
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    let swapped = join
        .swap_inputs(PartitionMode::Partitioned)
        .expect("swap_hash_join must support joins with projections");
    let swapped_join = swapped
        .downcast_ref::<HashJoinExec>()
        .expect(
            "ProjectionExec won't be added above if HashJoinExec contains embedded projection",
        );

    assert_eq!(swapped_join.projection.as_deref().unwrap(), &[0_usize]);
    assert_eq!(swapped.schema().fields.len(), 1);
    assert_eq!(swapped.schema().fields[0].name(), "small_col");
    Ok(())
}

fn assert_col_expr(expr: &Arc<dyn PhysicalExpr>, name: &str, index: usize) {
    let col = expr
        .downcast_ref::<Column>()
        .expect("Projection items should be Column expression");
    assert_eq!(col.name(), name);
    assert_eq!(col.index(), index);
}

#[tokio::test]
async fn test_join_selection_collect_left() {
    let big = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("big_col", DataType::Int32, false)]),
    ));

    let small = Arc::new(StatisticsExec::new(
        small_statistics(),
        Schema::new(vec![Field::new("small_col", DataType::Int32, false)]),
    ));

    let empty = Arc::new(StatisticsExec::new(
        empty_statistics(),
        Schema::new(vec![Field::new("empty_col", DataType::Int32, false)]),
    ));

    let join_on = vec![(
        col("small_col", &small.schema()).unwrap(),
        col("big_col", &big.schema()).unwrap(),
    )];
    check_join_partition_mode(
        Arc::<StatisticsExec>::clone(&small),
        Arc::<StatisticsExec>::clone(&big),
        join_on,
        false,
        PartitionMode::CollectLeft,
    );

    let join_on = vec![(
        col("big_col", &big.schema()).unwrap(),
        col("small_col", &small.schema()).unwrap(),
    )];
    check_join_partition_mode(
        big,
        Arc::<StatisticsExec>::clone(&small),
        join_on,
        true,
        PartitionMode::CollectLeft,
    );

    let join_on = vec![(
        col("small_col", &small.schema()).unwrap(),
        col("empty_col", &empty.schema()).unwrap(),
    )];
    check_join_partition_mode(
        Arc::<StatisticsExec>::clone(&small),
        Arc::<StatisticsExec>::clone(&empty),
        join_on,
        false,
        PartitionMode::CollectLeft,
    );

    let join_on = vec![(
        col("empty_col", &empty.schema()).unwrap(),
        col("small_col", &small.schema()).unwrap(),
    )];
    check_join_partition_mode(empty, small, join_on, true, PartitionMode::CollectLeft);
}

#[tokio::test]
async fn test_join_selection_partitioned() {
    let bigger = Arc::new(StatisticsExec::new(
        bigger_statistics(),
        Schema::new(vec![Field::new("bigger_col", DataType::Int32, false)]),
    ));

    let big = Arc::new(StatisticsExec::new(
        big_statistics(),
        Schema::new(vec![Field::new("big_col", DataType::Int32, false)]),
    ));

    let empty = Arc::new(StatisticsExec::new(
        empty_statistics(),
        Schema::new(vec![Field::new("empty_col", DataType::Int32, false)]),
    ));

    let join_on = vec![(
        Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("bigger_col", &bigger.schema()).unwrap()) as _,
    )];
    check_join_partition_mode(
        Arc::<StatisticsExec>::clone(&big),
        Arc::<StatisticsExec>::clone(&bigger),
        join_on,
        false,
        PartitionMode::Partitioned,
    );

    let join_on = vec![(
        Arc::new(Column::new_with_schema("bigger_col", &bigger.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()) as _,
    )];
    check_join_partition_mode(
        bigger,
        Arc::<StatisticsExec>::clone(&big),
        join_on,
        true,
        PartitionMode::Partitioned,
    );

    let join_on = vec![(
        Arc::new(Column::new_with_schema("empty_col", &empty.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()) as _,
    )];
    check_join_partition_mode(
        Arc::<StatisticsExec>::clone(&empty),
        Arc::<StatisticsExec>::clone(&big),
        join_on,
        false,
        PartitionMode::Partitioned,
    );

    let join_on = vec![(
        Arc::new(Column::new_with_schema("big_col", &big.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("empty_col", &empty.schema()).unwrap()) as _,
    )];
    check_join_partition_mode(big, empty, join_on, false, PartitionMode::Partitioned);
}

#[derive(Clone, Copy, Debug)]
enum PartitionCase {
    CoPartitionedHash,
    CoPartitionedRange,
    MismatchedRange,
    NonJoinKeyHash,
    SinglePartition,
}

struct PartitionedTestInputs {
    left: Arc<StatisticsExec>,
    right: Arc<StatisticsExec>,
    on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
}

fn create_partitioned_test_inputs(
    case: PartitionCase,
    left_stats: Statistics,
    right_stats: Statistics,
) -> Result<PartitionedTestInputs> {
    let schema_left = Schema::new(vec![
        Field::new("k1", DataType::Int32, false),
        Field::new("other1", DataType::Int32, false),
    ]);
    let schema_right = Schema::new(vec![
        Field::new("k2", DataType::Int32, false),
        Field::new("other2", DataType::Int32, false),
    ]);

    let key_left = col("k1", &schema_left)?;
    let key_right = col("k2", &schema_right)?;
    let other_left = col("other1", &schema_left)?;
    let other_right = col("other2", &schema_right)?;

    let (left_part, right_part) = match case {
        PartitionCase::CoPartitionedHash => (
            Partitioning::Hash(vec![Arc::clone(&key_left)], 2),
            Partitioning::Hash(vec![Arc::clone(&key_right)], 2),
        ),
        PartitionCase::CoPartitionedRange => {
            let split_points = vec![SplitPoint::new(vec![ScalarValue::Int32(Some(100))])];
            (
                Partitioning::Range(RangePartitioning::try_new(
                    [PhysicalSortExpr::new_default(Arc::clone(&key_left))].into(),
                    split_points.clone(),
                )?),
                Partitioning::Range(RangePartitioning::try_new(
                    [PhysicalSortExpr::new_default(Arc::clone(&key_right))].into(),
                    split_points,
                )?),
            )
        }
        PartitionCase::MismatchedRange => (
            Partitioning::Range(RangePartitioning::try_new(
                [PhysicalSortExpr::new_default(Arc::clone(&key_left))].into(),
                vec![SplitPoint::new(vec![ScalarValue::Int32(Some(100))])],
            )?),
            Partitioning::Range(RangePartitioning::try_new(
                [PhysicalSortExpr::new_default(Arc::clone(&key_right))].into(),
                vec![SplitPoint::new(vec![ScalarValue::Int32(Some(200))])],
            )?),
        ),
        PartitionCase::NonJoinKeyHash => (
            Partitioning::Hash(vec![other_left], 2),
            Partitioning::Hash(vec![other_right], 2),
        ),
        PartitionCase::SinglePartition => (
            Partitioning::Hash(vec![Arc::clone(&key_left)], 1),
            Partitioning::Hash(vec![Arc::clone(&key_right)], 1),
        ),
    };

    let make_stats = |base: Statistics| Statistics {
        num_rows: base.num_rows,
        total_byte_size: base.total_byte_size,
        column_statistics: vec![
            ColumnStatistics::new_unknown(),
            ColumnStatistics::new_unknown(),
        ],
    };

    let left = Arc::new(
        StatisticsExec::new(make_stats(left_stats), schema_left)
            .with_partitioning(left_part),
    );
    let right = Arc::new(
        StatisticsExec::new(make_stats(right_stats), schema_right)
            .with_partitioning(right_part),
    );
    let on = vec![(key_left, key_right)];

    Ok(PartitionedTestInputs { left, right, on })
}

#[rstest(
    case,
    expected_mode,
    case::co_partitioned_hash(
        PartitionCase::CoPartitionedHash,
        PartitionMode::Partitioned
    ),
    case::co_partitioned_range(
        PartitionCase::CoPartitionedRange,
        PartitionMode::Partitioned
    ),
    case::mismatched_range(PartitionCase::MismatchedRange, PartitionMode::CollectLeft),
    case::non_join_key_hash(PartitionCase::NonJoinKeyHash, PartitionMode::CollectLeft),
    case::single_partition(PartitionCase::SinglePartition, PartitionMode::CollectLeft)
)]
#[tokio::test]
async fn test_join_selection_co_partitioned_scenarios(
    case: PartitionCase,
    expected_mode: PartitionMode,
) -> Result<()> {
    let inputs =
        create_partitioned_test_inputs(case, small_statistics(), small_statistics())?;
    check_join_partition_mode(inputs.left, inputs.right, inputs.on, false, expected_mode);
    Ok(())
}

#[tokio::test]
async fn test_join_selection_co_partitioned_initial_collect_left_switches_to_partitioned()
-> Result<()> {
    let inputs = create_partitioned_test_inputs(
        PartitionCase::CoPartitionedHash,
        small_statistics(),
        small_statistics(),
    )?;
    let join = Arc::new(HashJoinExec::try_new(
        inputs.left,
        inputs.right,
        inputs.on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    check_hash_join_mode(join, false, PartitionMode::Partitioned);
    Ok(())
}

#[tokio::test]
async fn test_join_selection_co_partitioned_swaps_smaller_side_to_build() -> Result<()> {
    let inputs = create_partitioned_test_inputs(
        PartitionCase::CoPartitionedHash,
        big_statistics(),
        small_statistics(),
    )?;
    let join = Arc::new(HashJoinExec::try_new(
        inputs.left,
        inputs.right,
        inputs.on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    let optimized = check_hash_join_mode(join, true, PartitionMode::Partitioned);
    let swapped_join = optimized
        .downcast_ref::<ProjectionExec>()
        .unwrap()
        .input()
        .downcast_ref::<HashJoinExec>()
        .unwrap();
    // Right (smaller) became the left (build) child
    assert_eq!(swapped_join.left().schema().field(0).name(), "k2");
    assert_eq!(swapped_join.right().schema().field(0).name(), "k1");
    Ok(())
}

#[tokio::test]
async fn test_join_selection_co_partitioned_null_aware_remains_collect_left() -> Result<()>
{
    let inputs = create_partitioned_test_inputs(
        PartitionCase::CoPartitionedHash,
        small_statistics(),
        small_statistics(),
    )?;
    let join = Arc::new(HashJoinExec::try_new(
        inputs.left,
        inputs.right,
        inputs.on,
        None,
        &JoinType::LeftAnti,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        true,
    )?);
    check_hash_join_mode(join, false, PartitionMode::CollectLeft);
    Ok(())
}

fn check_hash_join_mode(
    join: Arc<HashJoinExec>,
    is_swapped: bool,
    expected_mode: PartitionMode,
) -> Arc<dyn ExecutionPlan> {
    let optimized_join = JoinSelection::new()
        .optimize(join, &ConfigOptions::new())
        .unwrap();

    let hash_join = if !is_swapped {
        optimized_join
            .downcast_ref::<HashJoinExec>()
            .expect("The type of the plan should not be changed")
    } else {
        let swapping_projection = optimized_join
            .downcast_ref::<ProjectionExec>()
            .expect("A proj is required to swap columns back to their original order");
        swapping_projection
            .input()
            .downcast_ref::<HashJoinExec>()
            .expect("The type of the plan should not be changed")
    };

    assert_eq!(*hash_join.partition_mode(), expected_mode);
    optimized_join
}

fn check_join_partition_mode(
    left: Arc<StatisticsExec>,
    right: Arc<StatisticsExec>,
    on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
    is_swapped: bool,
    expected_mode: PartitionMode,
) {
    let join = Arc::new(
        HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );
    check_hash_join_mode(join, is_swapped, expected_mode);
}

#[derive(Debug)]
struct UnboundedStream {
    batch_produce: Option<usize>,
    count: usize,
    batch: RecordBatch,
}

impl Stream for UnboundedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if let Some(val) = self.batch_produce
            && val <= self.count
        {
            return Poll::Ready(None);
        }
        self.count += 1;
        Poll::Ready(Some(Ok(self.batch.clone())))
    }
}

impl RecordBatchStream for UnboundedStream {
    fn schema(&self) -> SchemaRef {
        self.batch.schema()
    }
}

/// A mock execution plan that simply returns the provided data source characteristic
#[derive(Debug, Clone)]
pub struct UnboundedExec {
    batch_produce: Option<usize>,
    batch: RecordBatch,
    cache: Arc<PlanProperties>,
}

impl UnboundedExec {
    /// Create new exec that clones the given record batch to its output.
    ///
    /// Set `batch_produce` to `Some(n)` to emit exactly `n` batches per partition.
    pub fn new(
        batch_produce: Option<usize>,
        batch: RecordBatch,
        partitions: usize,
    ) -> Self {
        let cache = Self::compute_properties(batch.schema(), batch_produce, partitions);
        Self {
            batch_produce,
            batch,
            cache: Arc::new(cache),
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        schema: SchemaRef,
        batch_produce: Option<usize>,
        n_partitions: usize,
    ) -> PlanProperties {
        let boundedness = if batch_produce.is_none() {
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            }
        } else {
            Boundedness::Bounded
        };
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(n_partitions),
            EmissionType::Incremental,
            boundedness,
        )
    }
}

impl DisplayAs for UnboundedExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "UnboundedExec: unbounded={}",
                    self.batch_produce.is_none(),
                )
            }
            DisplayFormatType::TreeRender => {
                // TODO: collect info
                write!(f, "")
            }
        }
    }
}

impl ExecutionPlan for UnboundedExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(UnboundedStream {
            batch_produce: self.batch_produce,
            count: 0,
            batch: self.batch.clone(),
        }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

#[derive(Eq, PartialEq, Debug)]
pub enum SourceType {
    Unbounded,
    Bounded,
}

/// A mock execution plan that simply returns the provided statistics
#[derive(Debug, Clone)]
pub struct StatisticsExec {
    stats: Statistics,
    schema: Arc<Schema>,
    cache: Arc<PlanProperties>,
}

impl StatisticsExec {
    pub fn new(stats: Statistics, schema: Schema) -> Self {
        assert_eq!(
            stats.column_statistics.len(),
            schema.fields().len(),
            "if defined, the column statistics vector length should be the number of fields"
        );
        let cache = Self::compute_properties(Arc::new(schema.clone()));
        Self {
            stats,
            schema: Arc::new(schema),
            cache: Arc::new(cache),
        }
    }

    pub fn with_partitioning(mut self, partitioning: Partitioning) -> Self {
        self.cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&self.schema)),
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        self
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(schema: SchemaRef) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(2),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
    }
}

impl DisplayAs for StatisticsExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "StatisticsExec: col_count={}, row_count={:?}",
                    self.schema.fields().len(),
                    self.stats.num_rows,
                )
            }

            DisplayFormatType::TreeRender => {
                // TODO: collect info
                write!(f, "")
            }
        }
    }
}

impl ExecutionPlan for StatisticsExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("This plan only serves for testing statistics")
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::new(if args.partition().is_some() {
            Statistics::new_unknown(&self.schema)
        } else {
            self.stats.clone()
        }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

#[test]
fn check_expr_supported() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Utf8, false),
    ]));
    let supported_expr = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::Plus,
        Arc::new(Column::new("a", 0)),
    )) as Arc<dyn PhysicalExpr>;
    assert!(check_support(&supported_expr, &schema));
    let supported_expr_2 = Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>;
    assert!(check_support(&supported_expr_2, &schema));
    let unsupported_expr = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::Or,
        Arc::new(Column::new("a", 0)),
    )) as Arc<dyn PhysicalExpr>;
    assert!(!check_support(&unsupported_expr, &schema));
    let unsupported_expr_2 = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::Or,
        Arc::new(NegativeExpr::new(Arc::new(Column::new("a", 0)))),
    )) as Arc<dyn PhysicalExpr>;
    assert!(!check_support(&unsupported_expr_2, &schema));
}

struct TestCase {
    case: String,
    initial_sources_unbounded: (SourceType, SourceType),
    initial_join_type: JoinType,
    initial_mode: PartitionMode,
    expected_sources_unbounded: (SourceType, SourceType),
    expected_join_type: JoinType,
    expected_mode: PartitionMode,
    expecting_swap: bool,
}

#[test]
fn test_join_with_swap_full() -> Result<()> {
    // NOTE: Currently, some initial conditions are not viable after join order selection.
    //       For example, full join always comes in partitioned mode. See the warning in
    //       function "swap". If this changes in the future, we should update these tests.
    let cases = vec![
        TestCase {
            case: "Bounded - Unbounded 1".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            initial_join_type: JoinType::Full,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: JoinType::Full,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        },
        TestCase {
            case: "Unbounded - Bounded 2".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            initial_join_type: JoinType::Full,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            expected_join_type: JoinType::Full,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        },
        TestCase {
            case: "Bounded - Bounded 3".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            initial_join_type: JoinType::Full,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            expected_join_type: JoinType::Full,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        },
        TestCase {
            case: "Unbounded - Unbounded 4".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            initial_join_type: JoinType::Full,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            expected_join_type: JoinType::Full,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        },
    ];
    for case in cases.into_iter() {
        test_join_with_maybe_swap_unbounded_case(case)?
    }
    Ok(())
}

#[test]
fn test_cases_without_collect_left_check() -> Result<()> {
    let mut cases = vec![];
    let join_types = vec![JoinType::LeftSemi, JoinType::Inner];
    for join_type in join_types {
        cases.push(TestCase {
            case: "Unbounded - Bounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type.swap(),
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: true,
        });
        cases.push(TestCase {
            case: "Bounded - Unbounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Unbounded - Unbounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Bounded - Bounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Unbounded - Bounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type.swap(),
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: true,
        });
        cases.push(TestCase {
            case: "Bounded - Unbounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Bounded - Bounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Unbounded - Unbounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
    }

    for case in cases.into_iter() {
        test_join_with_maybe_swap_unbounded_case(case)?
    }
    Ok(())
}

#[test]
fn test_not_support_collect_left() -> Result<()> {
    let mut cases = vec![];
    // After [JoinSelection] optimization, these join types cannot run in CollectLeft mode except
    // [JoinType::LeftSemi]
    let the_ones_not_support_collect_left = vec![JoinType::Left, JoinType::LeftAnti];
    for join_type in the_ones_not_support_collect_left {
        cases.push(TestCase {
            case: "Unbounded - Bounded".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type.swap(),
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: true,
        });
        cases.push(TestCase {
            case: "Bounded - Unbounded".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Bounded - Bounded".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Unbounded - Unbounded".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
    }

    for case in cases.into_iter() {
        test_join_with_maybe_swap_unbounded_case(case)?
    }
    Ok(())
}

#[test]
fn test_not_supporting_swaps_possible_collect_left() -> Result<()> {
    let mut cases = vec![];
    let the_ones_not_support_collect_left =
        vec![JoinType::Right, JoinType::RightAnti, JoinType::RightSemi];
    for join_type in the_ones_not_support_collect_left {
        // We expect that (SourceType::Unbounded, SourceType::Bounded) will change, regardless of the
        // statistics.
        cases.push(TestCase {
            case: "Unbounded - Bounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        // We expect that (SourceType::Bounded, SourceType::Unbounded) will stay same, regardless of the
        // statistics.
        cases.push(TestCase {
            case: "Bounded - Unbounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Unbounded - Unbounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        //
        cases.push(TestCase {
            case: "Bounded - Bounded / CollectLeft".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::CollectLeft,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::CollectLeft,
            expecting_swap: false,
        });
        // If cases are partitioned, only unbounded & bounded check will affect the order.
        cases.push(TestCase {
            case: "Unbounded - Bounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Bounded - Unbounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Bounded - Bounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Bounded, SourceType::Bounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
        cases.push(TestCase {
            case: "Unbounded - Unbounded / Partitioned".to_string(),
            initial_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            initial_join_type: join_type,
            initial_mode: PartitionMode::Partitioned,
            expected_sources_unbounded: (SourceType::Unbounded, SourceType::Unbounded),
            expected_join_type: join_type,
            expected_mode: PartitionMode::Partitioned,
            expecting_swap: false,
        });
    }

    for case in cases.into_iter() {
        test_join_with_maybe_swap_unbounded_case(case)?
    }
    Ok(())
}

fn test_join_with_maybe_swap_unbounded_case(t: TestCase) -> Result<()> {
    let left_unbounded = t.initial_sources_unbounded.0 == SourceType::Unbounded;
    let right_unbounded = t.initial_sources_unbounded.1 == SourceType::Unbounded;
    let left_exec = Arc::new(UnboundedExec::new(
        (!left_unbounded).then_some(1),
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Int32,
            false,
        )]))),
        2,
    )) as _;
    let right_exec = Arc::new(UnboundedExec::new(
        (!right_unbounded).then_some(1),
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "b",
            DataType::Int32,
            false,
        )]))),
        2,
    )) as _;

    let join = Arc::new(HashJoinExec::try_new(
        Arc::clone(&left_exec),
        Arc::clone(&right_exec),
        vec![(
            col("a", &left_exec.schema())?,
            col("b", &right_exec.schema())?,
        )],
        None,
        &t.initial_join_type,
        None,
        t.initial_mode,
        NullEquality::NullEqualsNothing,
        false,
    )?) as _;

    let optimized_join_plan =
        JoinSelection::new().optimize(Arc::clone(&join), &ConfigOptions::new())?;

    // If swap did happen
    let projection_added = optimized_join_plan.is::<ProjectionExec>();
    let plan = if projection_added {
        let proj = optimized_join_plan
            .downcast_ref::<ProjectionExec>()
            .expect("A proj is required to swap columns back to their original order");
        Arc::<dyn ExecutionPlan>::clone(proj.input())
    } else {
        optimized_join_plan
    };

    if let Some(HashJoinExec {
        left,
        right,
        join_type,
        mode,
        ..
    }) = plan.downcast_ref::<HashJoinExec>()
    {
        let left_changed = Arc::ptr_eq(left, &right_exec);
        let right_changed = Arc::ptr_eq(right, &left_exec);
        // If this is not equal, we have a bigger problem.
        assert_eq!(left_changed, right_changed);
        assert_eq!(
            (
                t.case.as_str(),
                if left.boundedness().is_unbounded() {
                    SourceType::Unbounded
                } else {
                    SourceType::Bounded
                },
                if right.boundedness().is_unbounded() {
                    SourceType::Unbounded
                } else {
                    SourceType::Bounded
                },
                join_type,
                mode,
                left_changed && right_changed
            ),
            (
                t.case.as_str(),
                t.expected_sources_unbounded.0,
                t.expected_sources_unbounded.1,
                &t.expected_join_type,
                &t.expected_mode,
                t.expecting_swap
            )
        );
    }
    Ok(())
}

#[rstest]
#[case(PartitionMode::CollectLeft)]
#[case(PartitionMode::Partitioned)]
#[tokio::test]
async fn test_join_selection_skips_hash_join_with_dynamic_filter(
    #[case] partition_mode: PartitionMode,
) -> Result<()> {
    // Left has larger statistics than right, which would normally trigger swap
    let (big, small) = create_big_and_small();
    let on = vec![(
        Arc::new(Column::new_with_schema("big_col", &big.schema())?) as PhysicalExprRef,
        Arc::new(Column::new_with_schema("small_col", &small.schema())?)
            as PhysicalExprRef,
    )];

    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&on[0].1)],
        lit(true),
    ));

    #[expect(deprecated)]
    let join = Arc::new(
        HashJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            on,
            None,
            &JoinType::Inner,
            None,
            partition_mode,
            NullEquality::NullEqualsNothing,
            false,
        )?
        .with_dynamic_filter_expr(dynamic_filter)?,
    );

    let original_schema = join.schema();

    // JoinSelection must not fail and must leave the join unchanged
    let optimized = JoinSelection::new().optimize(join, &ConfigOptions::new())?;
    let optimized_join = optimized
        .downcast_ref::<HashJoinExec>()
        .expect("join should remain HashJoinExec without wrapping projection");

    assert_eq!(*optimized_join.partition_mode(), partition_mode);
    assert_eq!(*optimized_join.join_type(), JoinType::Inner);
    assert!(Arc::ptr_eq(optimized_join.left(), &big));
    assert!(Arc::ptr_eq(optimized_join.right(), &small));
    assert_eq!(optimized_join.schema(), original_schema);
    assert_eq!(optimized_join.dynamic_expressions_produced().len(), 1);

    Ok(())
}

#[tokio::test]
async fn test_join_selection_skips_unbounded_hash_join_with_dynamic_filter() -> Result<()>
{
    let left_exec: Arc<dyn ExecutionPlan> = Arc::new(UnboundedExec::new(
        None,
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Int32,
            false,
        )]))),
        2,
    ));
    let right_exec: Arc<dyn ExecutionPlan> = Arc::new(UnboundedExec::new(
        Some(1),
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "b",
            DataType::Int32,
            false,
        )]))),
        2,
    ));

    let on = vec![(
        col("a", &left_exec.schema())?,
        col("b", &right_exec.schema())?,
    )];

    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&on[0].1)],
        lit(true),
    ));

    #[expect(deprecated)]
    let join = Arc::new(
        HashJoinExec::try_new(
            Arc::clone(&left_exec),
            Arc::clone(&right_exec),
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?
        .with_dynamic_filter_expr(dynamic_filter)?,
    );

    let original_schema = join.schema();

    // hash_join_swap_subrule would normally swap unbounded left with bounded right,
    // but must skip this join because it has a dynamic filter.
    let optimized = JoinSelection::new().optimize(join, &ConfigOptions::new())?;
    let optimized_join = optimized
        .downcast_ref::<HashJoinExec>()
        .expect("join should remain HashJoinExec without wrapping projection");

    assert_eq!(*optimized_join.partition_mode(), PartitionMode::Partitioned);
    assert_eq!(*optimized_join.join_type(), JoinType::Inner);
    assert!(Arc::ptr_eq(optimized_join.left(), &left_exec));
    assert!(Arc::ptr_eq(optimized_join.right(), &right_exec));
    assert_eq!(optimized_join.schema(), original_schema);
    assert_eq!(optimized_join.dynamic_expressions_produced().len(), 1);

    Ok(())
}

/// End-to-end regression for #26106: let `FilterPushdown::new_post_optimization()`
/// wire up a real dynamic filter, then ensure `JoinSelection` leaves the join
/// untouched and the plan still executes with correct results.
///
/// The build side reports larger statistics than the probe side so that
/// `should_swap_join_order` returns true: without the dynamic-filter guard,
/// `JoinSelection` would attempt `swap_inputs` and fail.
#[tokio::test]
async fn test_join_selection_skips_real_dynamic_filter_pushdown() -> Result<()> {
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("build_a", DataType::Utf8, false),
        Field::new("build_b", DataType::Utf8, false),
    ]));
    let build_scan = TestScanBuilder::new(Arc::clone(&build_schema))
        .with_support(true)
        .with_batches(vec![
            record_batch!(
                ("build_a", Utf8, ["aa", "ab"]),
                ("build_b", Utf8, ["ba", "bb"])
            )
            .unwrap(),
        ])
        .build();

    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("probe_a", DataType::Utf8, false),
        Field::new("probe_b", DataType::Utf8, false),
    ]));
    let probe_scan = TestScanBuilder::new(Arc::clone(&probe_schema))
        .with_support(true)
        .with_batches(vec![
            record_batch!(
                ("probe_a", Utf8, ["aa", "ab", "ac"]),
                ("probe_b", Utf8, ["ba", "bb", "bc"])
            )
            .unwrap(),
        ])
        .build();

    let partition_count = 4;
    let build_repartition = Arc::new(
        RepartitionExec::try_new(
            build_scan,
            Partitioning::Hash(
                vec![
                    col("build_a", &build_schema)?,
                    col("build_b", &build_schema)?,
                ],
                partition_count,
            ),
        )
        .unwrap(),
    );
    let probe_repartition = Arc::new(
        RepartitionExec::try_new(
            probe_scan,
            Partitioning::Hash(
                vec![
                    col("probe_a", &probe_schema)?,
                    col("probe_b", &probe_schema)?,
                ],
                partition_count,
            ),
        )
        .unwrap(),
    );

    let on = vec![
        (
            col("build_a", &build_schema)?,
            col("probe_a", &probe_schema)?,
        ),
        (
            col("build_b", &build_schema)?,
            col("probe_b", &probe_schema)?,
        ),
    ];
    let join = Arc::new(
        HashJoinExec::try_new(
            build_repartition,
            probe_repartition,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    ) as Arc<dyn ExecutionPlan>;

    let mut config = ConfigOptions::new();
    config.execution.parquet.pushdown_filters = true;

    // Real optimizer wiring (not manual `with_dynamic_filter_expr`)
    let with_filter = FilterPushdown::new_post_optimization().optimize(join, &config)?;
    let join_with_filter = with_filter
        .downcast_ref::<HashJoinExec>()
        .expect("plan should still be a HashJoinExec after pushdown");
    assert!(
        !join_with_filter.dynamic_expressions_produced().is_empty(),
        "FilterPushdown should have created a dynamic filter"
    );
    let orig_left = Arc::clone(join_with_filter.left());
    let orig_right = Arc::clone(join_with_filter.right());

    // Both `TestScanBuilder` inputs report the same 123-byte size, and after
    // `FilterPushdown` wires the dynamic filter the probe side reports Absent
    // stats, so force both sides: build looks larger than probe. Without the
    // dynamic-filter guard this makes `JoinSelection` attempt the swap and
    // fail in `swap_inputs`.
    let mut registry = StatisticsRegistry::new();
    registry.register(Arc::new(ClosureStatisticsProvider::with_matches(
        |plan| {
            plan.schema()
                .fields()
                .iter()
                .any(|f| f.name().starts_with("build_"))
        },
        |_plan, _child_stats| Ok(StatisticsResult::Computed(big_statistics().into())),
    )));
    registry.register(Arc::new(ClosureStatisticsProvider::with_matches(
        |plan| {
            plan.schema()
                .fields()
                .iter()
                .any(|f| f.name().starts_with("probe_"))
        },
        |_plan, _child_stats| Ok(StatisticsResult::Computed(small_statistics().into())),
    )));

    struct ContextWithRegistry {
        config: ConfigOptions,
        registry: StatisticsRegistry,
    }

    impl PhysicalOptimizerContext for ContextWithRegistry {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
            Some(&self.registry)
        }
    }

    let context = ContextWithRegistry {
        config: config.clone(),
        registry,
    };

    // JoinSelection must not fail in `swap_inputs` and must leave the join as-is
    let after_selection =
        JoinSelection::new().optimize_with_context(with_filter, &context)?;
    let final_join = after_selection
        .downcast_ref::<HashJoinExec>()
        .expect("JoinSelection must leave dynamic-filter join as HashJoinExec");
    assert!(!final_join.dynamic_expressions_produced().is_empty());
    assert_eq!(*final_join.partition_mode(), PartitionMode::Partitioned);
    assert!(
        Arc::ptr_eq(final_join.left(), &orig_left),
        "build side must not be swapped"
    );
    assert!(
        Arc::ptr_eq(final_join.right(), &orig_right),
        "probe side must not be swapped"
    );

    // The wired plan must still execute and return the 2 matching rows
    let session_config = SessionConfig::new();
    let session_ctx = SessionContext::new_with_config(session_config);
    session_ctx.register_object_store(
        ObjectStoreUrl::parse("test://").unwrap().as_ref(),
        Arc::new(InMemory::new()),
    );
    let task_ctx = session_ctx.task_ctx();
    let batches = collect(after_selection, task_ctx).await?;
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows, 2,
        "expected 2 inner-join matches, got {batches:?}"
    );

    Ok(())
}

/// A session whose physical optimizer runs [`JoinSelection`] right after
/// [`EnsureRequirements`] instead of before it. `JoinSelection` must then leave
/// a valid plan by itself, because no later `EnsureRequirements` pass repairs
/// the requirements it breaks.
fn session_with_join_selection_after_enforcement() -> SessionContext {
    let mut rules = PhysicalOptimizer::new().rules;
    let position = |rules: &[Arc<dyn PhysicalOptimizerRule + Send + Sync>],
                    name: &str| {
        rules.iter().position(|rule| rule.name() == name).unwrap()
    };
    let join_selection = rules.remove(position(&rules, JoinSelection::new().name()));
    let enforcement = position(&rules, EnsureRequirements::new().name());
    rules.insert(enforcement + 1, join_selection);
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(2))
        .with_default_features()
        .with_physical_optimizer_rules(rules)
        .build();
    SessionContext::new_with_state(state)
}

/// `EnsureRequirements` merges the larger input of the cross join into one
/// partition for the build side. Swapping the inputs afterwards would build on
/// the smaller input's two partitions, which nothing merges again.
#[tokio::test]
async fn join_selection_after_enforcement_keeps_merged_build_side() -> Result<()> {
    let ctx = session_with_join_selection_after_enforcement();
    let big = [
        record_batch!(("a", Int32, [1, 2]))?,
        record_batch!(("a", Int32, [3, 4]))?,
    ];
    let small = [
        record_batch!(("b", Int32, [10]))?,
        record_batch!(("b", Int32, [20]))?,
    ];
    for (name, batches) in [("big", big), ("small", small)] {
        let schema = batches[0].schema();
        let partitions = batches.into_iter().map(|batch| vec![batch]).collect();
        ctx.register_table(name, Arc::new(MemTable::try_new(schema, partitions)?))?;
    }

    let batches = ctx
        .sql("SELECT a, b FROM big, small ORDER BY a, b")
        .await?
        .collect()
        .await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +---+----+
    | a | b  |
    +---+----+
    | 1 | 10 |
    | 1 | 20 |
    | 2 | 10 |
    | 2 | 20 |
    | 3 | 10 |
    | 3 | 20 |
    | 4 | 10 |
    | 4 | 20 |
    +---+----+
    ");
    Ok(())
}

/// Before `EnsureRequirements` runs, the larger input of a cross join can have
/// one partition only because it is one batch, and `JoinSelection` still moves it
/// to the probe side so the smaller input is built.
#[tokio::test]
async fn join_selection_swaps_larger_single_partition_input() -> Result<()> {
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let big = RecordBatch::try_from_iter([(
        "a",
        Arc::new(Int32Array::from_iter_values(0..10_000)) as ArrayRef,
    )])?;
    let small = [
        record_batch!(("b", Int32, [10]))?,
        record_batch!(("b", Int32, [20]))?,
    ];
    ctx.register_table(
        "big",
        Arc::new(MemTable::try_new(big.schema(), vec![vec![big]])?),
    )?;
    let schema = small[0].schema();
    let partitions = small.into_iter().map(|batch| vec![batch]).collect();
    ctx.register_table("small", Arc::new(MemTable::try_new(schema, partitions)?))?;

    let plan = ctx
        .sql("SELECT a, b FROM big, small")
        .await?
        .create_physical_plan()
        .await?;
    assert_snapshot!(displayable(plan.as_ref()).indent(true), @r"
    ProjectionExec: expr=[a@1 as a, b@0 as b]
      CrossJoinExec
        CoalescePartitionsExec
          DataSourceExec: partitions=2, partition_sizes=[1, 1]
        RepartitionExec: partitioning=RoundRobinBatch(2), input_partitions=1
          DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    Ok(())
}

/// A cross join as `EnsureRequirements` leaves it: the larger input, merged into
/// one partition, is the build side of the smaller input `probe`.
fn enforced_cross_join(
    big: Arc<dyn ExecutionPlan>,
    probe: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    Arc::new(CrossJoinExec::new(
        Arc::new(CoalescePartitionsExec::new(big)),
        probe,
    ))
}

/// The join's output had two partitions without a key, which nothing above it
/// can rely on, so after the swap the larger input is probed in its own two
/// partitions instead of one.
#[test]
fn join_selection_after_enforcement_drops_merge_from_probe_side() -> Result<()> {
    let (big, small) = create_big_and_small();
    let join = enforced_cross_join(big, small);

    let optimized = JoinSelection::new().optimize(join, &ConfigOptions::new())?;
    assert_snapshot!(displayable(optimized.as_ref()).indent(true), @r"
    ProjectionExec: expr=[big_col@1 as big_col, small_col@0 as small_col]
      CrossJoinExec
        CoalescePartitionsExec
          StatisticsExec: col_count=1, row_count=Inexact(1024)
        StatisticsExec: col_count=1, row_count=Inexact(262144)
    ");
    Ok(())
}

/// The join's output was hash partitioned, which something above it, such as a
/// partitioned join, can rely on. A swap would give the output the larger
/// input's partitioning, so the join is kept.
#[test]
fn join_selection_after_enforcement_keeps_join_with_hash_partitioned_output() -> Result<()>
{
    let (big, small) = create_big_and_small();
    let key = col("small_col", &small.schema())?;
    let small = Arc::new(RepartitionExec::try_new(
        small,
        Partitioning::Hash(vec![key], 2),
    )?);
    let join = enforced_cross_join(big, small);

    let optimized = JoinSelection::new().optimize(join, &ConfigOptions::new())?;
    assert_snapshot!(displayable(optimized.as_ref()).indent(true), @r"
    CrossJoinExec
      CoalescePartitionsExec
        StatisticsExec: col_count=1, row_count=Inexact(262144)
      RepartitionExec: partitioning=Hash([small_col@0], 2), input_partitions=2
        StatisticsExec: col_count=1, row_count=Inexact(1024)
    ");
    Ok(())
}

/// The cross join's output is hash partitioned like the aggregate it probes,
/// and the partitioned join above relies on that. Swapping the cross join would
/// give its output the other input's partitioning, so it is kept.
#[tokio::test]
async fn join_selection_after_enforcement_keeps_output_key_for_partitioned_parent()
-> Result<()> {
    let ctx = session_with_join_selection_after_enforcement();
    for threshold in ["", "_rows"] {
        ctx.sql(&format!(
            "SET datafusion.optimizer.hash_join_single_partition_threshold{threshold} = 0"
        ))
        .await?
        .collect()
        .await?;
    }
    let tables = [
        (
            "big",
            [
                record_batch!(("a", Int32, [1, 2]))?,
                record_batch!(("a", Int32, [3, 4]))?,
            ],
        ),
        (
            "small",
            [
                record_batch!(("k", Int32, [1]))?,
                record_batch!(("k", Int32, [2]))?,
            ],
        ),
        (
            "t",
            [
                record_batch!(("k", Int32, [1]))?,
                record_batch!(("k", Int32, [2]))?,
            ],
        ),
    ];
    for (name, batches) in tables {
        let schema = batches[0].schema();
        let partitions = batches.into_iter().map(|batch| vec![batch]).collect();
        ctx.register_table(name, Arc::new(MemTable::try_new(schema, partitions)?))?;
    }

    let batches = ctx
        .sql(
            "SELECT x.a, x.k \
             FROM (SELECT a, s.k FROM big, (SELECT k FROM small GROUP BY k) s) x \
             JOIN t ON x.k = t.k \
             ORDER BY x.a, x.k",
        )
        .await?
        .collect()
        .await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +---+---+
    | a | k |
    +---+---+
    | 1 | 1 |
    | 1 | 2 |
    | 2 | 1 |
    | 2 | 2 |
    | 3 | 1 |
    | 3 | 2 |
    | 4 | 1 |
    | 4 | 2 |
    +---+---+
    ");
    Ok(())
}
