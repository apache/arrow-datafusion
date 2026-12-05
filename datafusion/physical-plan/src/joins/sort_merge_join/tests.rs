// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! SortMergeJoin Testing Module
//!
//! This module currently contains the following test types in this order:
//!  - Join behaviour (left, right, full, inner, semi, anti, mark)
//!  - Batch spilling
//!  - Filter mask
//!
//! Add relevant tests under the specified sections.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use super::bitwise_stream::{BitwiseSortMergeJoinStream, MAX_DEFERRED_PAIRS_PER_GROUP};
use crate::joins::utils::{ColumnIndex, JoinFilter, JoinOn};
use crate::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use crate::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use crate::projection::{ProjectionExec, ProjectionExpr};
use crate::sorts::sort::SortExec;
use crate::spill::spill_manager::SpillManager;
use crate::test::TestMemoryExec;
use crate::test::build_table_i32;
use crate::test::exec::{BarrierExec, PanicExec};
use crate::{ExecutionPlan, RecordBatchStream, common};
use crate::{
    expressions::Column, joins::sort_merge_join::filter::get_corrected_filter_mask,
    joins::sort_merge_join::materializing_stream::JoinedRecordBatches,
};
use arrow::array::{
    ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Date64Array,
    DictionaryArray, FixedSizeBinaryArray, Int32Array, RecordBatch, UInt64Array,
};
use arrow::compute::{BatchCoalescer, SortOptions, filter_record_batch};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow_ord::sort::SortColumn;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use datafusion_common::JoinType::*;
use datafusion_common::instant::Instant;
use datafusion_common::{
    DataFusionError, JoinType, NullEquality, Result, ScalarValue, assert_batches_eq,
    assert_contains,
};
use datafusion_common::{
    JoinSide, internal_err,
    test_util::{batches_to_sort_string, batches_to_string},
};
use datafusion_common_runtime::JoinSet;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::disk_manager::{
    DiskManager, DiskManagerBuilder, DiskManagerMode,
};
use datafusion_execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};
use datafusion_execution::runtime_env::RuntimeEnvBuilder;
use datafusion_execution::spill_file::{SpillFile, SpillWriter, TempFileFactory};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::Operator;
use datafusion_physical_expr::expressions::BinaryExpr;
use datafusion_physical_expr::expressions::Literal;
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_physical_expr_common::physical_expr::PhysicalExprRef;
use futures::{Stream, StreamExt};
use insta::assert_snapshot;
use itertools::Itertools;
use std::collections::VecDeque;

fn build_table(
    a: (&str, &Vec<i32>),
    b: (&str, &Vec<i32>),
    c: (&str, &Vec<i32>),
) -> Arc<dyn ExecutionPlan> {
    let batch = build_table_i32(a, b, c);
    let schema = batch.schema();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

fn build_table_from_batches(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
    let schema = batches.first().unwrap().schema();
    TestMemoryExec::try_new_exec(&[batches], schema, None).unwrap()
}

fn build_date_table(
    a: (&str, &Vec<i32>),
    b: (&str, &Vec<i32>),
    c: (&str, &Vec<i32>),
) -> Arc<dyn ExecutionPlan> {
    let schema = Schema::new(vec![
        Field::new(a.0, DataType::Date32, false),
        Field::new(b.0, DataType::Date32, false),
        Field::new(c.0, DataType::Date32, false),
    ]);

    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Date32Array::from(a.1.clone())),
            Arc::new(Date32Array::from(b.1.clone())),
            Arc::new(Date32Array::from(c.1.clone())),
        ],
    )
    .unwrap();

    let schema = batch.schema();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

fn build_date64_table(
    a: (&str, &Vec<i64>),
    b: (&str, &Vec<i64>),
    c: (&str, &Vec<i64>),
) -> Arc<dyn ExecutionPlan> {
    let schema = Schema::new(vec![
        Field::new(a.0, DataType::Date64, false),
        Field::new(b.0, DataType::Date64, false),
        Field::new(c.0, DataType::Date64, false),
    ]);

    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Date64Array::from(a.1.clone())),
            Arc::new(Date64Array::from(b.1.clone())),
            Arc::new(Date64Array::from(c.1.clone())),
        ],
    )
    .unwrap();

    let schema = batch.schema();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

fn build_binary_table(
    a: (&str, &Vec<&[u8]>),
    b: (&str, &Vec<i32>),
    c: (&str, &Vec<i32>),
) -> Arc<dyn ExecutionPlan> {
    let schema = Schema::new(vec![
        Field::new(a.0, DataType::Binary, false),
        Field::new(b.0, DataType::Int32, false),
        Field::new(c.0, DataType::Int32, false),
    ]);

    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(BinaryArray::from(a.1.clone())),
            Arc::new(Int32Array::from(b.1.clone())),
            Arc::new(Int32Array::from(c.1.clone())),
        ],
    )
    .unwrap();

    let schema = batch.schema();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

fn build_fixed_size_binary_table(
    a: (&str, &Vec<&[u8]>),
    b: (&str, &Vec<i32>),
    c: (&str, &Vec<i32>),
) -> Arc<dyn ExecutionPlan> {
    let schema = Schema::new(vec![
        Field::new(a.0, DataType::FixedSizeBinary(3), false),
        Field::new(b.0, DataType::Int32, false),
        Field::new(c.0, DataType::Int32, false),
    ]);

    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(FixedSizeBinaryArray::try_from_iter(a.1.iter().copied()).unwrap()),
            Arc::new(Int32Array::from(b.1.clone())),
            Arc::new(Int32Array::from(c.1.clone())),
        ],
    )
    .unwrap();

    let schema = batch.schema();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

/// returns a table with 3 columns of i32 in memory
pub fn build_table_i32_nullable(
    a: (&str, &Vec<Option<i32>>),
    b: (&str, &Vec<Option<i32>>),
    c: (&str, &Vec<Option<i32>>),
) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new(a.0, DataType::Int32, true),
        Field::new(b.0, DataType::Int32, true),
        Field::new(c.0, DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(a.1.clone())),
            Arc::new(Int32Array::from(b.1.clone())),
            Arc::new(Int32Array::from(c.1.clone())),
        ],
    )
    .unwrap();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

/// Builds a record batch with two nullable columns.
fn build_batch_two_cols(a: (&str, ArrayRef), b: (&str, ArrayRef)) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new(a.0, a.1.data_type().clone(), true),
        Field::new(b.0, b.1.data_type().clone(), true),
    ]));
    Ok(RecordBatch::try_new(schema, vec![a.1, b.1])?)
}

/// Builds a two-column batch whose join key is a dictionary.
///
/// All dictionary indices are physically valid. NULL dictionary values
/// exercise logical NULL handling.
fn build_batch_dict_key(
    key_name: &str,
    dict_values: Vec<Option<i32>>,
    keys: Vec<i32>,
    row_id_name: &str,
    row_ids: Vec<i32>,
) -> Result<RecordBatch> {
    let dict = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(keys),
        Arc::new(Int32Array::from(dict_values)),
    )?;

    build_batch_two_cols(
        (key_name, Arc::new(dict)),
        (row_id_name, Arc::new(Int32Array::from(row_ids))),
    )
}

/// Builds a single-batch table with two nullable Int32 columns.
fn build_table_two_cols(
    a: (&str, &[Option<i32>]),
    b: (&str, &[Option<i32>]),
) -> Arc<dyn ExecutionPlan> {
    let batch = build_batch_two_cols(
        (a.0, Arc::new(Int32Array::from(a.1.to_vec()))),
        (b.0, Arc::new(Int32Array::from(b.1.to_vec()))),
    )
    .unwrap();
    let schema = batch.schema();
    TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

fn join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
) -> Result<SortMergeJoinExec> {
    let sort_options = vec![SortOptions::default(); on.len()];
    SortMergeJoinExec::try_new(
        left,
        right,
        on,
        None,
        join_type,
        sort_options,
        NullEquality::NullEqualsNothing,
    )
}

fn join_with_options(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
    sort_options: Vec<SortOptions>,
    null_equality: NullEquality,
) -> Result<SortMergeJoinExec> {
    SortMergeJoinExec::try_new(
        left,
        right,
        on,
        None,
        join_type,
        sort_options,
        null_equality,
    )
}

fn join_with_filter(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    filter: JoinFilter,
    join_type: JoinType,
    sort_options: Vec<SortOptions>,
    null_equality: NullEquality,
) -> Result<SortMergeJoinExec> {
    SortMergeJoinExec::try_new(
        left,
        right,
        on,
        Some(filter),
        join_type,
        sort_options,
        null_equality,
    )
}

async fn join_collect(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
) -> Result<(Vec<String>, Vec<RecordBatch>)> {
    let sort_options = vec![SortOptions::default(); on.len()];
    join_collect_with_options(
        left,
        right,
        on,
        join_type,
        sort_options,
        NullEquality::NullEqualsNothing,
    )
    .await
}

async fn join_collect_with_filter(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    filter: JoinFilter,
    join_type: JoinType,
) -> Result<(Vec<String>, Vec<RecordBatch>)> {
    let sort_options = vec![SortOptions::default(); on.len()];

    let task_ctx = Arc::new(TaskContext::default());
    let join = join_with_filter(
        left,
        right,
        on,
        filter,
        join_type,
        sort_options,
        NullEquality::NullEqualsNothing,
    )?;
    let columns = columns(&join.schema());

    let stream = join.execute(0, task_ctx)?;
    let batches = common::collect(stream).await?;
    Ok((columns, batches))
}

async fn join_collect_with_options(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
    sort_options: Vec<SortOptions>,
    null_equality: NullEquality,
) -> Result<(Vec<String>, Vec<RecordBatch>)> {
    let task_ctx = Arc::new(TaskContext::default());
    let join =
        join_with_options(left, right, on, join_type, sort_options, null_equality)?;
    let columns = columns(&join.schema());

    let stream = join.execute(0, task_ctx)?;
    let batches = common::collect(stream).await?;
    Ok((columns, batches))
}

async fn join_collect_batch_size_equals_two(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
) -> Result<(Vec<String>, Vec<RecordBatch>)> {
    let task_ctx = TaskContext::default()
        .with_session_config(SessionConfig::new().with_batch_size(2));
    let task_ctx = Arc::new(task_ctx);
    let join = join(left, right, on, join_type)?;
    let columns = columns(&join.schema());

    let stream = join.execute(0, task_ctx)?;
    let batches = common::collect(stream).await?;
    Ok((columns, batches))
}

fn join_and_projection_for_pushdown(
    filter: Option<JoinFilter>,
) -> Result<(Arc<SortMergeJoinExec>, ProjectionExec)> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b2", &vec![4, 5, 5]),
        ("c2", &vec![70, 8, 90]),
    );
    let on = vec![(
        Arc::new(Column::new("b1", 1)) as _,
        Arc::new(Column::new("b2", 1)) as _,
    )];
    let join = Arc::new(SortMergeJoinExec::try_new(
        left,
        right,
        on,
        filter,
        Inner,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?);
    let input: Arc<dyn ExecutionPlan> = Arc::clone(&join) as _;
    let projection = ProjectionExec::try_new(
        [
            ProjectionExpr {
                expr: Arc::new(Column::new("c1", 2)),
                alias: "c1".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(Column::new("b1", 1)),
                alias: "b1".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(Column::new("c2", 5)),
                alias: "c2".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(Column::new("b2", 4)),
                alias: "b2".to_string(),
            },
        ],
        input,
    )?;

    Ok((join, projection))
}

/// `c1 < c2`, referencing the last column of each child.
fn filter_for_pushdown() -> JoinFilter {
    JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::Lt,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ])),
    )
}

#[test]
fn projection_pushdown_remaps_filter() -> Result<()> {
    let (join, projection) =
        join_and_projection_for_pushdown(Some(filter_for_pushdown()))?;

    let swapped = join
        .try_swapping_with_projection(&projection)?
        .expect("projection should be pushed below the join");
    let swapped = swapped
        .downcast_ref::<SortMergeJoinExec>()
        .expect("swapped plan should be a SortMergeJoinExec");

    let (left_on, right_on) = &swapped.on()[0];
    assert_eq!(left_on.downcast_ref::<Column>().unwrap().index(), 1);
    assert_eq!(right_on.downcast_ref::<Column>().unwrap().index(), 1);
    assert_eq!(
        swapped.filter().as_ref().unwrap().column_indices(),
        &[
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ]
    );

    Ok(())
}

#[tokio::test]
async fn projection_pushdown_remaps_filter_execute() -> Result<()> {
    let (join, projection) =
        join_and_projection_for_pushdown(Some(filter_for_pushdown()))?;
    let expected_schema = projection.schema();

    let swapped = join
        .try_swapping_with_projection(&projection)?
        .expect("projection should be pushed below the join");
    assert!(
        swapped.downcast_ref::<SortMergeJoinExec>().is_some(),
        "projection should not be embedded in the join"
    );
    assert_eq!(swapped.schema(), expected_schema);

    // The pushed-down children keep only `c*` and `b*`, so the filter must run
    // against the remapped indices: `c1 < c2` filters out the (8, 8) and (9, 8)
    // pairs of the `b1 = b2 = 5` group.
    let batches =
        common::collect(swapped.execute(0, Arc::new(TaskContext::default()))?).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+
    | c1 | b1 | c2 | b2 |
    +----+----+----+----+
    | 7  | 4  | 70 | 4  |
    | 8  | 5  | 90 | 5  |
    | 9  | 5  | 90 | 5  |
    +----+----+----+----+
    ");

    Ok(())
}

#[test]
fn projection_pushdown_without_filter() -> Result<()> {
    let (join, projection) = join_and_projection_for_pushdown(None)?;

    let swapped = join
        .try_swapping_with_projection(&projection)?
        .expect("projection should be pushed below the join");
    let swapped = swapped
        .downcast_ref::<SortMergeJoinExec>()
        .expect("swapped plan should be a SortMergeJoinExec");

    assert!(swapped.filter().is_none());

    Ok(())
}

/// The buffered side panics when polled, so these pass only if an empty streamed
/// partition ends the join before the buffered input is touched.
fn empty_left_and_panicking_right() -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
    let left = build_table(
        ("a1", &Vec::<i32>::new()),
        ("b1", &Vec::<i32>::new()),
        ("c1", &Vec::<i32>::new()),
    );
    let right_schema =
        build_table(("a2", &vec![1]), ("b1", &vec![1]), ("c2", &vec![1])).schema();
    let right: Arc<dyn ExecutionPlan> = Arc::new(PanicExec::new(right_schema, 1));
    (left, right)
}

fn on_b1(
    left: &Arc<dyn ExecutionPlan>,
    right: &Arc<dyn ExecutionPlan>,
) -> Result<JoinOn> {
    Ok(vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )])
}

#[tokio::test]
async fn join_empty_streamed_side_never_polls_buffered_side() -> Result<()> {
    // Left-probing joins stream the left side; the right side must stay untouched.
    for join_type in [Inner, Left, LeftSemi, LeftAnti, LeftMark] {
        let (left, right) = empty_left_and_panicking_right();
        let on = on_b1(&left, &right)?;
        let (_, batches) = join_collect(left, right, on, join_type).await?;
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            0,
            "{join_type:?}"
        );
    }
    // Right-probing joins stream the right side; the left side must stay untouched.
    for join_type in [Right, RightSemi, RightAnti] {
        let (empty, panicking) = empty_left_and_panicking_right();
        let on = on_b1(&panicking, &empty)?;
        let (_, batches) = join_collect(panicking, empty, on, join_type).await?;
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            0,
            "{join_type:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn join_full_empty_left_still_emits_buffered_rows() -> Result<()> {
    let left = build_table(
        ("a1", &Vec::<i32>::new()),
        ("b1", &Vec::<i32>::new()),
        ("c1", &Vec::<i32>::new()),
    );
    let right = build_table(
        ("a2", &vec![10, 20]),
        ("b1", &vec![4, 5]),
        ("c2", &vec![70, 80]),
    );
    let on = on_b1(&left, &right)?;
    let (_, batches) = join_collect(left, right, on, Full).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b1 | c2 |
    +----+----+----+----+----+----+
    |    |    |    | 10 | 4  | 70 |
    |    |    |    | 20 | 5  | 80 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_inner_and_semi_finish_once_buffered_side_is_exhausted() -> Result<()> {
    let right = build_table(
        ("a2", &Vec::<i32>::new()),
        ("b1", &Vec::<i32>::new()),
        ("c2", &Vec::<i32>::new()),
    );
    for join_type in [Inner, LeftSemi] {
        let left = build_table(
            ("a1", &vec![1, 2, 3]),
            ("b1", &vec![4, 5, 6]),
            ("c1", &vec![7, 8, 9]),
        );
        let on = on_b1(&left, &right)?;
        let (_, batches) = join_collect(left, Arc::clone(&right), on, join_type).await?;
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            0,
            "{join_type:?}"
        );
    }
    // Anti and mark joins still emit every unmatched streamed row.
    let left = build_table(
        ("a1", &vec![1, 2]),
        ("b1", &vec![4, 5]),
        ("c1", &vec![7, 8]),
    );
    let on = on_b1(&left, &right)?;
    let (_, batches) = join_collect(left, right, on, LeftAnti).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c1 |
    +----+----+----+
    | 1  | 4  | 7  |
    | 2  | 5  | 8  |
    +----+----+----+
    ");
    Ok(())
}

/// One streamed row below a large buffered key group: the streamed side is exhausted
/// after the first comparison, and the join must give the group's reservation back before
/// it hands out its final batch, not when the stream is dropped.
#[tokio::test]
async fn join_left_releases_buffered_reservation_before_final_batch() -> Result<()> {
    let left = build_table(("a1", &vec![1]), ("b1", &vec![1]), ("c1", &vec![1]));
    let right = build_table_from_batches(
        (0..16)
            .map(|_| {
                build_table_i32(
                    ("a2", &vec![2; 4096]),
                    ("b1", &vec![2; 4096]),
                    ("c2", &vec![2; 4096]),
                )
            })
            .collect(),
    );
    let on = on_b1(&left, &right)?;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(2_000_000, 1.0)
        .build_arc()?;
    let ctx = Arc::new(TaskContext::default().with_runtime(Arc::clone(&runtime)));
    let mut stream = join(left, right, on, Left)?.execute(0, ctx)?;
    let batch = stream.next().await.unwrap()?;
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        runtime.memory_pool.reserved(),
        0,
        "reservation held at the final batch"
    );
    assert!(stream.next().await.is_none());
    assert_eq!(
        runtime.memory_pool.reserved(),
        0,
        "reservation held after EOF"
    );
    Ok(())
}

/// The parent join consumes the child's final batch while the child stream is still alive,
/// with spilling disabled so a reservation the child failed to release surfaces as an error.
#[tokio::test]
async fn join_chain_reuses_memory_released_by_completed_child() -> Result<()> {
    let left = build_table(("a1", &vec![1]), ("b1", &vec![1]), ("c1", &vec![1]));
    let right = build_table_from_batches(
        (0..16)
            .map(|_| {
                build_table_i32(
                    ("a2", &vec![2; 4096]),
                    ("b1", &vec![2; 4096]),
                    ("c2", &vec![2; 4096]),
                )
            })
            .collect(),
    );
    let on = on_b1(&left, &right)?;
    let child: Arc<dyn ExecutionPlan> = Arc::new(join(left, right, on, Left)?);
    let parent_right = build_table_from_batches(
        (0..10)
            .map(|_| {
                build_table_i32(
                    ("a3", &vec![1; 4096]),
                    ("b3", &vec![1; 4096]),
                    ("c3", &vec![1; 4096]),
                )
            })
            .collect(),
    );
    let on = vec![(
        Arc::new(Column::new("a1", 0)) as _,
        Arc::new(Column::new("a3", 0)) as _,
    )];
    let parent = join(child, parent_right, on, Inner)?;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(2_000_000, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let ctx = Arc::new(TaskContext::default().with_runtime(runtime));
    let batches = common::collect(parent.execute(0, ctx)?).await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 40_960);
    Ok(())
}

/// A 2 MB pool with spilling disabled, so a reservation a join fails to release shows up in
/// `reserved()` or as an allocation failure rather than as a spill.
fn small_pool_no_spill_ctx() -> Result<Arc<TaskContext>> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(2_000_000, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    Ok(Arc::new(TaskContext::default().with_runtime(runtime)))
}

/// Drains `stream`, returning its row count and the pool's reservation while each output
/// batch is in hand, before the stream ends and is dropped.
async fn rows_and_reserved_per_batch(
    mut stream: SendableRecordBatchStream,
    ctx: &TaskContext,
) -> Result<(usize, Vec<usize>)> {
    let mut rows = 0;
    let mut reserved = vec![];
    while let Some(batch) = stream.next().await {
        rows += batch?.num_rows();
        reserved.push(ctx.memory_pool().reserved());
    }
    Ok((rows, reserved))
}

/// A semi/anti/mark join whose filter (`c1 < c2`) buffers a large inner key group (32 x 4096
/// rows with key 2) and rejects all of it. The outer row with key 1 passes against the one
/// inner row with key 1, so every join type has output with `a1 = 1`. Without
/// `inner_runs_out_first` the outer side ends inside the large group. With it, 3 x 4096
/// outer rows with key 3 and `a1 = 2` follow, which the join drains after the inner side
/// ends, emitting a full output batch before the final one.
fn bitwise_large_inner_key_group_join(
    inner_runs_out_first: bool,
    join_type: JoinType,
) -> Result<SortMergeJoinExec> {
    let mut outer = vec![build_table_i32(
        ("a1", &vec![1, 1]),
        ("b1", &vec![1, 2]),
        ("c1", &vec![0, 9]),
    )];
    if inner_runs_out_first {
        outer.extend((0..3).map(|_| {
            build_table_i32(
                ("a1", &vec![2; 4096]),
                ("b1", &vec![3; 4096]),
                ("c1", &vec![9; 4096]),
            )
        }));
    }
    let left = build_table_from_batches(outer);
    let right = build_table_from_batches(
        std::iter::once(build_table_i32(
            ("a2", &vec![1]),
            ("b1", &vec![1]),
            ("c2", &vec![1]),
        ))
        .chain((0..32).map(|_| {
            build_table_i32(
                ("a2", &vec![2; 4096]),
                ("b1", &vec![2; 4096]),
                ("c2", &vec![2; 4096]),
            )
        }))
        .collect(),
    );
    let on = on_b1(&left, &right)?;
    let filter = build_c1_lt_c2_filter(&left.schema(), &right.schema());
    join_with_filter(
        left,
        right,
        on,
        filter,
        join_type,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )
}

/// Output rows with `a1 = 1`: semi keeps the outer row with key 1, anti the one with key 2,
/// mark both.
fn bitwise_large_inner_key_group_a1_rows(join_type: JoinType) -> usize {
    if join_type == LeftMark { 2 } else { 1 }
}

/// Once either input runs out, the join must give the last inner key group's reservation back
/// before it emits anything else, not when the stream is dropped.
#[tokio::test]
async fn bitwise_join_releases_inner_key_group_reservation_before_output() -> Result<()> {
    for inner_runs_out_first in [false, true] {
        for join_type in [LeftSemi, LeftAnti, LeftMark] {
            let join =
                bitwise_large_inner_key_group_join(inner_runs_out_first, join_type)?;
            let ctx = small_pool_no_spill_ctx()?;
            let stream = join.execute(0, Arc::clone(&ctx))?;
            let (rows, reserved) = rows_and_reserved_per_batch(stream, &ctx).await?;
            let drained = if inner_runs_out_first && join_type != LeftSemi {
                3 * 4096
            } else {
                0
            };
            let case =
                format!("{join_type:?}, inner_runs_out_first={inner_runs_out_first}");
            assert_eq!(
                rows,
                bitwise_large_inner_key_group_a1_rows(join_type) + drained,
                "{case}"
            );
            assert!(
                reserved.iter().all(|&r| r == 0),
                "{case}: reservation held while emitting output: {reserved:?}"
            );
        }
    }
    Ok(())
}

/// The parent join consumes the child's output while the child stream is still alive, with
/// spilling disabled, so an inner key group reservation the child failed to release surfaces
/// as an allocation failure in the parent.
#[tokio::test]
async fn bitwise_join_chain_reuses_memory_released_by_completed_child() -> Result<()> {
    for inner_runs_out_first in [false, true] {
        for join_type in [LeftSemi, LeftAnti, LeftMark] {
            let child: Arc<dyn ExecutionPlan> = Arc::new(
                bitwise_large_inner_key_group_join(inner_runs_out_first, join_type)?,
            );
            let parent_right = build_table_from_batches(
                (0..10)
                    .map(|_| {
                        build_table_i32(
                            ("a3", &vec![1; 4096]),
                            ("b3", &vec![1; 4096]),
                            ("c3", &vec![1; 4096]),
                        )
                    })
                    .collect(),
            );
            let on = vec![(
                Arc::new(Column::new("a1", 0)) as _,
                Arc::new(Column::new("a3", 0)) as _,
            )];
            let parent = join(child, parent_right, on, Inner)?;
            let case =
                format!("{join_type:?}, inner_runs_out_first={inner_runs_out_first}");
            let batches = common::collect(parent.execute(0, small_pool_no_spill_ctx()?)?)
                .await
                .map_err(|e| e.context(case.clone()))?;
            assert_eq!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                bitwise_large_inner_key_group_a1_rows(join_type) * 40_960,
                "{case}"
            );
        }
    }
    Ok(())
}

/// A sorted input that sorts into two batches: key 1 first, then 16,383 rows with key 5.
fn sorted_key_1_then_key_5(names: [&str; 3]) -> Result<Arc<dyn ExecutionPlan>> {
    let mut keys = vec![5; 16_384];
    keys[16_383] = 1;
    let input = build_table((names[0], &keys), (names[1], &keys), (names[2], &keys));
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
        Column::new_with_schema("b1", &input.schema())?,
    ))])
    .unwrap();
    Ok(Arc::new(SortExec::new(ordering, input)))
}

/// A sorted input keeps its unread sorted batches reserved until it is read to the end or
/// dropped. Once the join cannot use an input's remaining rows, it must drop that input
/// before its final batch: the outer input of a semi join whose inner side ran out, and the
/// inner input of any join whose outer side ran out.
#[tokio::test]
async fn bitwise_join_releases_unread_input_before_final_batch() -> Result<()> {
    let one_row = build_table(("a2", &vec![1]), ("b1", &vec![1]), ("c2", &vec![1]));
    let two_rows = build_table(
        ("a1", &vec![0, 1]),
        ("b1", &vec![0, 1]),
        ("c1", &vec![0, 1]),
    );
    let cases = [
        (
            "inner runs out first",
            sorted_key_1_then_key_5(["a1", "b1", "c1"])?,
            one_row,
            [1, 16_383, 16_384],
        ),
        (
            "outer runs out first",
            two_rows,
            sorted_key_1_then_key_5(["a2", "b1", "c2"])?,
            [1, 1, 2],
        ),
    ];
    for (shape, left, right, semi_anti_mark_rows) in cases {
        for (join_type, expected_rows) in [LeftSemi, LeftAnti, LeftMark]
            .into_iter()
            .zip(semi_anti_mark_rows)
        {
            let on = on_b1(&left, &right)?;
            let join = join(Arc::clone(&left), Arc::clone(&right), on, join_type)?;
            let ctx = small_pool_no_spill_ctx()?;
            let stream = join.execute(0, Arc::clone(&ctx))?;
            let (rows, reserved) = rows_and_reserved_per_batch(stream, &ctx).await?;
            assert_eq!(rows, expected_rows, "{join_type:?}, {shape}");
            assert_eq!(
                reserved.last(),
                Some(&0),
                "{join_type:?}, {shape}: unread input held at the final batch"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn join_inner_one() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 5]), // this has a repetition
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b1 | c2 |
    +----+----+----+----+----+----+
    | 1  | 4  | 7  | 10 | 4  | 70 |
    | 2  | 5  | 8  | 20 | 5  | 80 |
    | 3  | 5  | 9  | 20 | 5  | 80 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_inner_two() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b2", &vec![1, 2, 2]),
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b2", &vec![1, 2, 2]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b2", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
        ),
    ];

    let (_columns, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b2 | c1 | a1 | b2 | c2 |
    +----+----+----+----+----+----+
    | 1  | 1  | 7  | 1  | 1  | 70 |
    | 2  | 2  | 8  | 2  | 2  | 80 |
    | 2  | 2  | 9  | 2  | 2  | 80 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_inner_two_two() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 1, 2]),
        ("b2", &vec![1, 1, 2]),
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a1", &vec![1, 1, 3]),
        ("b2", &vec![1, 1, 2]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b2", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
        ),
    ];

    let (_columns, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b2 | c1 | a1 | b2 | c2 |
    +----+----+----+----+----+----+
    | 1  | 1  | 7  | 1  | 1  | 70 |
    | 1  | 1  | 7  | 1  | 1  | 80 |
    | 1  | 1  | 8  | 1  | 1  | 70 |
    | 1  | 1  | 8  | 1  | 1  | 80 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_inner_with_nulls() -> Result<()> {
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(1), Some(1), Some(2), Some(2)]),
        ("b2", &vec![None, Some(1), Some(2), Some(2)]), // null in key field
        ("c1", &vec![Some(1), None, Some(8), Some(9)]), // null in non-key field
    );
    let right = build_table_i32_nullable(
        ("a1", &vec![Some(1), Some(1), Some(2), Some(3)]),
        ("b2", &vec![None, Some(1), Some(2), Some(2)]),
        ("c2", &vec![Some(10), Some(70), Some(80), Some(90)]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b2", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect(left, right, on, Inner).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b2 | c1 | a1 | b2 | c2 |
    +----+----+----+----+----+----+
    | 1  | 1  |    | 1  | 1  | 70 |
    | 2  | 2  | 8  | 2  | 2  | 80 |
    | 2  | 2  | 9  | 2  | 2  | 80 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_inner_with_nulls_with_options() -> Result<()> {
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(2), Some(2), Some(1), Some(1)]),
        ("b2", &vec![Some(2), Some(2), Some(1), None]), // null in key field
        ("c1", &vec![Some(9), Some(8), None, Some(1)]), // null in non-key field
    );
    let right = build_table_i32_nullable(
        ("a1", &vec![Some(3), Some(2), Some(1), Some(1)]),
        ("b2", &vec![Some(2), Some(2), Some(1), None]),
        ("c2", &vec![Some(90), Some(80), Some(70), Some(10)]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b2", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
        ),
    ];
    let (_, batches) = join_collect_with_options(
        left,
        right,
        on,
        Inner,
        vec![
            SortOptions {
                descending: true,
                nulls_first: false,
            };
            2
        ],
        NullEquality::NullEqualsNull,
    )
    .await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b2 | c1 | a1 | b2 | c2 |
    +----+----+----+----+----+----+
    | 2  | 2  | 9  | 2  | 2  | 80 |
    | 2  | 2  | 8  | 2  | 2  | 80 |
    | 1  | 1  |    | 1  | 1  | 70 |
    | 1  |    | 1  | 1  |    | 10 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_inner_output_two_batches() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b2", &vec![1, 2, 2]),
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b2", &vec![1, 2, 2]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b2", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect_batch_size_equals_two(left, right, on, Inner).await?;
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].num_rows(), 2);
    assert_eq!(batches[1].num_rows(), 1);
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b2 | c1 | a1 | b2 | c2 |
    +----+----+----+----+----+----+
    | 1  | 1  | 7  | 1  | 1  | 70 |
    | 2  | 2  | 8  | 2  | 2  | 80 |
    | 2  | 2  | 9  | 2  | 2  | 80 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_one() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 7]), // 7 does not exist on the right
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Left).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b1 | c2 |
    +----+----+----+----+----+----+
    | 1  | 4  | 7  | 10 | 4  | 70 |
    | 2  | 5  | 8  | 20 | 5  | 80 |
    | 3  | 7  | 9  |    |    |    |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_one() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 7]),
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]), // 6 does not exist on the left
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Right).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b1 | c2 |
    +----+----+----+----+----+----+
    | 1  | 4  | 7  | 10 | 4  | 70 |
    | 2  | 5  | 8  | 20 | 5  | 80 |
    |    |    |    | 30 | 6  | 90 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_different_columns_count_with_filter() -> Result<()> {
    // select *
    // from t1
    // right join t2 on t1.b1 = t2.b1 and t1.a1 > t2.a2

    let left = build_table(
        ("a1", &vec![1, 21, 3]), // 21(t1.a1) > 20(t2.a2)
        ("b1", &vec![4, 5, 7]),
        ("c1", &vec![7, 8, 9]),
    );

    let right = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]), // 6 does not exist on the left
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a1", 0)),
            Operator::Gt,
            Arc::new(Column::new("a2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a1", DataType::Int32, true),
            Field::new("a2", DataType::Int32, true),
        ])),
    );

    let (_, batches) = join_collect_with_filter(left, right, on, filter, Right).await?;

    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b1 |
    +----+----+----+----+----+
    |    |    |    | 10 | 4  |
    | 21 | 5  | 8  | 20 | 5  |
    |    |    |    | 30 | 6  |
    +----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_different_columns_count_with_filter() -> Result<()> {
    // select *
    // from t2
    // left join t1 on t2.b1 = t1.b1 and t2.a2 > t1.a1

    let left = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]), // 6 does not exist on the right
    );

    let right = build_table(
        ("a1", &vec![1, 21, 3]), // 20(t2.a2) > 1(t1.a1)
        ("b1", &vec![4, 5, 7]),
        ("c1", &vec![7, 8, 9]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a2", 0)),
            Operator::Gt,
            Arc::new(Column::new("a1", 1)),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a2", DataType::Int32, true),
            Field::new("a1", DataType::Int32, true),
        ])),
    );

    let (_, batches) = join_collect_with_filter(left, right, on, filter, Left).await?;

    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+
    | a2 | b1 | a1 | b1 | c1 |
    +----+----+----+----+----+
    | 10 | 4  | 1  | 4  | 7  |
    | 20 | 5  |    |    |    |
    | 30 | 6  |    |    |    |
    +----+----+----+----+----+
    ");
    Ok(())
}

/// A filter whose intermediate schema lists a right column before a left one
/// (the layout `JoinFilter::swap` produces when a join's inputs are swapped)
#[tokio::test]
async fn join_left_with_filter_columns_right_before_left() -> Result<()> {
    // select *
    // from t2
    // left join t1 on t2.b1 = t1.b1 and t2.a2 > t1.a1

    let left = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]), // 6 does not exist on the right
    );

    let right = build_table(
        ("a1", &vec![1, 21, 3]), // 20(t2.a2) > 1(t1.a1)
        ("b1", &vec![4, 5, 7]),
        ("c1", &vec![7, 8, 9]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a2", 1)),
            Operator::Gt,
            Arc::new(Column::new("a1", 0)),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a1", DataType::Int32, true),
            Field::new("a2", DataType::Int32, true),
        ])),
    );

    let (_, batches) = join_collect_with_filter(left, right, on, filter, Left).await?;

    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+
    | a2 | b1 | a1 | b1 | c1 |
    +----+----+----+----+----+
    | 10 | 4  | 1  | 4  | 7  |
    | 20 | 5  |    |    |    |
    | 30 | 6  |    |    |    |
    +----+----+----+----+----+
    ");
    Ok(())
}

/// Same filter layout for a right join, whose streamed side is the join's
/// right input, so the streamed/buffered arrays reach `get_filter_columns`
/// swapped back into join-side order
#[tokio::test]
async fn join_right_with_filter_columns_right_before_left() -> Result<()> {
    // select *
    // from t2
    // right join t1 on t2.b1 = t1.b1 and t2.a2 > t1.a1

    let left = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]),
    );

    let right = build_table(
        ("a1", &vec![1, 21, 3]), // 20(t2.a2) > 21(t1.a1) is false
        ("b1", &vec![4, 5, 7]),  // 7 does not exist on the left
        ("c1", &vec![7, 8, 9]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a2", 1)),
            Operator::Gt,
            Arc::new(Column::new("a1", 0)),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a1", DataType::Int32, true),
            Field::new("a2", DataType::Int32, true),
        ])),
    );

    let (_, batches) = join_collect_with_filter(left, right, on, filter, Right).await?;

    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +----+----+----+----+----+
    | a2 | b1 | a1 | b1 | c1 |
    +----+----+----+----+----+
    |    |    | 21 | 5  | 8  |
    |    |    | 3  | 7  | 9  |
    | 10 | 4  | 1  | 4  | 7  |
    +----+----+----+----+----+
    ");
    Ok(())
}

/// A filter whose intermediate schema interleaves the two sides (Left, Right,
/// Left), which neither "left columns first" nor "right columns first" produces
#[tokio::test]
async fn join_left_with_filter_columns_interleaved() -> Result<()> {
    // select *
    // from t1
    // left join t2 on t1.b1 = t2.b1 and t1.a1 < t2.a2 and t2.a2 < t1.c1

    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 6]), // 6 does not exist on the right
        ("c1", &vec![10, 3, 30]),
    );

    // Grouping the filter columns by side would evaluate `a1 < c1 and c1 < a2`,
    // which is false for b1 = 4 and true for b1 = 5: the opposite of the filter.
    let right = build_table(
        ("a2", &vec![5, 20, 7]), // 1 < 5 < 10, but 2 < 20 < 3 is false
        ("b1", &vec![4, 5, 7]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a1", 0)),
                Operator::Lt,
                Arc::new(Column::new("a2", 1)),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a2", 1)),
                Operator::Lt,
                Arc::new(Column::new("c1", 2)),
            )),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a1", DataType::Int32, true),
            Field::new("a2", DataType::Int32, true),
            Field::new("c1", DataType::Int32, true),
        ])),
    );

    let (_, batches) = join_collect_with_filter(left, right, on, filter, Left).await?;

    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b1 | c2 |
    +----+----+----+----+----+----+
    | 1  | 4  | 10 | 5  | 4  | 70 |
    | 2  | 5  | 3  |    |    |    |
    | 3  | 6  | 30 |    |    |    |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_mark_different_columns_count_with_filter() -> Result<()> {
    // select *
    // from t2
    // left mark join t1 on t2.b1 = t1.b1 and t2.a2 > t1.a1

    let left = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]), // 6 does not exist on the right
    );

    let right = build_table(
        ("a1", &vec![1, 21, 3]), // 20(t2.a2) > 1(t1.a1)
        ("b1", &vec![4, 5, 7]),
        ("c1", &vec![7, 8, 9]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a2", 0)),
            Operator::Gt,
            Arc::new(Column::new("a1", 1)),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a2", DataType::Int32, true),
            Field::new("a1", DataType::Int32, true),
        ])),
    );

    let (_, batches) =
        join_collect_with_filter(left, right, on, filter, LeftMark).await?;

    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+-------+
    | a2 | b1 | mark  |
    +----+----+-------+
    | 10 | 4  | true  |
    | 20 | 5  | false |
    | 30 | 6  | false |
    +----+----+-------+
    ");
    Ok(())
}

#[tokio::test]
async fn join_semi_anti_mark_column_free_filter() -> Result<()> {
    for join_type in [
        LeftSemi, LeftAnti, LeftMark, RightSemi, RightAnti, RightMark,
    ] {
        let left = build_table(
            ("a1", &vec![1, 2, 3]),
            ("b1", &vec![4, 5, 7]),
            ("c1", &vec![7, 8, 9]),
        );
        let right = build_table(
            ("a2", &vec![10, 20, 30]),
            ("b1", &vec![4, 5, 6]),
            ("c2", &vec![70, 80, 90]),
        );
        let on = vec![(
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        )];
        // A filter that reads no columns and rejects every pair.
        let filter = JoinFilter::new(
            Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
            vec![],
            Arc::new(Schema::empty()),
        );
        let (_, batches) =
            join_collect_with_filter(left, right, on, filter, join_type).await?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let expected = match join_type {
            LeftSemi | RightSemi => 0,
            _ => 3,
        };
        assert_eq!(rows, expected, "{join_type:?}");
    }
    Ok(())
}

#[tokio::test]
async fn join_right_mark_different_columns_count_with_filter() -> Result<()> {
    // select *
    // from t1
    // right mark join t2 on t1.b1 = t2.b1 and t1.a1 > t2.a2

    let left = build_table(
        ("a1", &vec![1, 21, 3]), // 21(t1.a1) > 20(t2.a2)
        ("b1", &vec![4, 5, 7]),
        ("c1", &vec![7, 8, 9]),
    );

    let right = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]), // 6 does not exist on the left
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a1", 0)),
            Operator::Gt,
            Arc::new(Column::new("a2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("a1", DataType::Int32, true),
            Field::new("a2", DataType::Int32, true),
        ])),
    );

    let (_, batches) =
        join_collect_with_filter(left, right, on, filter, RightMark).await?;

    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+-------+
    | a2 | b1 | mark  |
    +----+----+-------+
    | 10 | 4  | false |
    | 20 | 5  | true  |
    | 30 | 6  | false |
    +----+----+-------+
    ");
    Ok(())
}

#[tokio::test]
async fn join_full_one() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 7]), // 7 does not exist on the right
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b2", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema()).unwrap()) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Full).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b2 | c2 |
    +----+----+----+----+----+----+
    |    |    |    | 30 | 6  | 90 |
    | 1  | 4  | 7  | 10 | 4  | 70 |
    | 2  | 5  | 8  | 20 | 5  | 80 |
    | 3  | 7  | 9  |    |    |    |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_anti() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2, 3, 5]),
        ("b1", &vec![4, 5, 5, 7, 7]), // 7 does not exist on the right
        ("c1", &vec![7, 8, 8, 9, 11]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, LeftAnti).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c1 |
    +----+----+----+
    | 3  | 7  | 9  |
    | 5  | 7  | 11 |
    +----+----+----+
    ");
    Ok(())
}

mod null_aware_tests {
    use super::*;
    use arrow::array::Array;

    /// Runs a null-aware LeftAnti join and collects the surviving left-side row IDs.
    /// Expects `key` as the first column and `row_id` as the second column.
    async fn collect_left_anti_ids(
        left_batches: Vec<RecordBatch>,
        right_batches: Vec<RecordBatch>,
        batch_size: usize,
    ) -> Result<Vec<i32>> {
        let left = build_table_from_batches(left_batches);
        // Unlike build_table_from_batches, this must also accept zero batches.
        let right = TestMemoryExec::try_new_exec(&[right_batches], left.schema(), None)?;
        let on: JoinOn = vec![(
            Arc::new(Column::new("key", 0)),
            Arc::new(Column::new("key", 0)),
        )];
        // Direct execution does not insert sorts. Fixtures are globally sorted
        // ASC NULLS FIRST, including across batch boundaries.
        let join = SortMergeJoinExec::try_new(
            left,
            right,
            on,
            None,
            LeftAnti,
            vec![SortOptions::new(false, true)],
            NullEquality::NullEqualsNothing,
        )?
        .with_null_aware(true)?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size)),
        );
        let batches = common::collect(join.execute(0, context)?).await?;
        let mut row_ids = Vec::new();
        for batch in batches {
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32 row IDs");
            row_ids.extend(ids.values().iter().copied());
        }
        Ok(row_ids)
    }

    #[tokio::test]
    async fn empty_rhs_keeps_nulls_and_duplicates() -> Result<()> {
        let left = vec![
            build_batch_two_cols(
                (
                    "key",
                    Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
                ),
                ("row_id", Arc::new(Int32Array::from(vec![0, 1, 2]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(3), Some(3)]))),
                ("row_id", Arc::new(Int32Array::from(vec![3, 4]))),
            )?,
        ];
        // EOF without any batch and EOF after empty batches are both empty RHS.
        for right in [
            vec![],
            vec![
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                    ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                    ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
                )?,
            ],
        ] {
            let actual = collect_left_anti_ids(left.clone(), right, 2).await?;
            assert_eq!(actual, vec![0, 1, 2, 3, 4]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn rhs_null_after_empty_batch_with_null_lhs_returns_no_rows() -> Result<()> {
        let left = vec![build_batch_two_cols(
            (
                "key",
                Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
            ),
            ("row_id", Arc::new(Int32Array::from(vec![0, 1, 2]))),
        )?];
        // Cover an all-NULL RHS and a NULL followed by a non-NULL batch.
        for right in [
            vec![
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                    ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(vec![None]))),
                    ("row_id", Arc::new(Int32Array::from(vec![10]))),
                )?,
            ],
            vec![
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                    ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(vec![None]))),
                    ("row_id", Arc::new(Int32Array::from(vec![10]))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(vec![Some(2)]))),
                    ("row_id", Arc::new(Int32Array::from(vec![11]))),
                )?,
            ],
        ] {
            let actual = collect_left_anti_ids(left.clone(), right, 2).await?;
            assert!(actual.is_empty(), "unexpected rows: {actual:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn rhs_null_after_empty_batch_without_null_lhs_returns_no_rows() -> Result<()> {
        let left = vec![build_batch_two_cols(
            ("key", Arc::new(Int32Array::from(vec![Some(1), Some(2)]))),
            ("row_id", Arc::new(Int32Array::from(vec![0, 1]))),
        )?];
        // Cover an all-NULL RHS and a NULL followed by a non-NULL batch.
        for right in [
            vec![
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                    ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(vec![None]))),
                    ("row_id", Arc::new(Int32Array::from(vec![10]))),
                )?,
            ],
            vec![
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                    ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(vec![None]))),
                    ("row_id", Arc::new(Int32Array::from(vec![10]))),
                )?,
                build_batch_two_cols(
                    ("key", Arc::new(Int32Array::from(vec![Some(2)]))),
                    ("row_id", Arc::new(Int32Array::from(vec![11]))),
                )?,
            ],
        ] {
            let actual = collect_left_anti_ids(left.clone(), right, 2).await?;
            assert!(actual.is_empty(), "unexpected rows: {actual:?}");
        }
        Ok(())
    }

    // Initialization reads the first nonempty RHS batch to check for NULL keys.
    // The merge scan must reuse that batch: skipping its sole key (2) would
    // incorrectly retain both left rows with key 2.
    //
    // Left key 2 and right key 4 span batch boundaries, with empty batches
    // interspersed to exercise skipping them without treating them as EOF.
    // Both left rows with key 3 must survive. Run with batch sizes 1 and 2 to
    // verify the same result when output is emitted in small batches.
    //
    // Also covers a nonempty RHS without NULL keys: retain only unmatched,
    // non-NULL left keys, preserving duplicate rows.
    #[tokio::test]
    async fn startup_preserves_first_rhs_batch_across_key_groups() -> Result<()> {
        let left = vec![
            build_batch_two_cols(
                (
                    "key",
                    Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
                ),
                ("row_id", Arc::new(Int32Array::from(vec![0, 1, 2]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
            )?,
            build_batch_two_cols(
                (
                    "key",
                    Arc::new(Int32Array::from(vec![Some(2), Some(3), Some(3)])),
                ),
                ("row_id", Arc::new(Int32Array::from(vec![3, 4, 5]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(4), Some(5)]))),
                ("row_id", Arc::new(Int32Array::from(vec![6, 7]))),
            )?,
        ];
        let right = vec![
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(2)]))),
                ("row_id", Arc::new(Int32Array::from(vec![10]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(Vec::<Option<i32>>::new()))),
                ("row_id", Arc::new(Int32Array::from(Vec::<i32>::new()))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(4)]))),
                ("row_id", Arc::new(Int32Array::from(vec![11]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(4)]))),
                ("row_id", Arc::new(Int32Array::from(vec![12]))),
            )?,
        ];
        for batch_size in [1, 2] {
            let actual =
                collect_left_anti_ids(left.clone(), right.clone(), batch_size).await?;
            // Keep 1, 3, 3, 5; both occurrences of 2 must match the first RHS batch.
            assert_eq!(actual, vec![1, 4, 5, 7], "batch size {batch_size}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn exhausted_rhs_drains_remaining_left_batches() -> Result<()> {
        let left = vec![
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![None, Some(1)]))),
                ("row_id", Arc::new(Int32Array::from(vec![0, 1]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(2)]))),
                ("row_id", Arc::new(Int32Array::from(vec![2]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(3), Some(3)]))),
                ("row_id", Arc::new(Int32Array::from(vec![3, 4]))),
            )?,
            build_batch_two_cols(
                ("key", Arc::new(Int32Array::from(vec![Some(4), Some(5)]))),
                ("row_id", Arc::new(Int32Array::from(vec![5, 6]))),
            )?,
        ];
        let right = vec![build_batch_two_cols(
            ("key", Arc::new(Int32Array::from(vec![Some(2)]))),
            ("row_id", Arc::new(Int32Array::from(vec![10]))),
        )?];
        let actual = collect_left_anti_ids(left, right, 2).await?;
        // Exclude the initial NULL and retain unmatched rows after RHS EOF,
        // including duplicates and the final partial output batch.
        assert_eq!(actual, vec![1, 3, 4, 5, 6]);
        Ok(())
    }

    #[tokio::test]
    async fn dictionary_value_nulls_follow_not_in_semantics() -> Result<()> {
        let left = build_batch_dict_key(
            "key",
            vec![None, Some(1), Some(2), Some(3)],
            vec![0, 1, 2, 3, 3],
            "row_id",
            vec![0, 1, 2, 3, 4],
        )?;
        assert_eq!(left.column(0).null_count(), 0);
        assert_eq!(left.column(0).logical_null_count(), 1);

        // The same logical key (2) has a different dictionary index on each side.
        let rhs_with_null = build_batch_dict_key(
            "key",
            vec![None, Some(2)],
            vec![0, 1],
            "row_id",
            vec![10, 11],
        )?;
        assert_eq!(rhs_with_null.column(0).null_count(), 0);
        assert_eq!(rhs_with_null.column(0).logical_null_count(), 1);

        let cases = [
            (vec![], vec![0, 1, 2, 3, 4]),
            (
                vec![build_batch_dict_key(
                    "key",
                    vec![Some(2)],
                    vec![0],
                    "row_id",
                    vec![10],
                )?],
                vec![1, 3, 4],
            ),
            (vec![rhs_with_null], vec![]),
        ];
        for (right, expected) in cases {
            let actual = collect_left_anti_ids(vec![left.clone()], right, 2).await?;
            assert_eq!(actual, expected);
        }
        Ok(())
    }
}

#[tokio::test]
async fn join_right_anti_one_one() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 8]),
    );
    let right = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, RightAnti).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+
    | a2 | b1 |
    +----+----+
    | 30 | 6  |
    +----+----+
    ");

    let left2 = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 8]),
    );
    let right2 = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left2.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right2.schema())?) as _,
    )];

    let (_, batches2) = join_collect(left2, right2, on, RightAnti).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches2), @r"
    +----+----+----+
    | a2 | b1 | c2 |
    +----+----+----+
    | 30 | 6  | 90 |
    +----+----+----+
    ");

    Ok(())
}

#[tokio::test]
async fn join_right_anti_two_two() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 8]),
    );
    let right = build_table_two_cols(
        ("a2", &[Some(10), Some(20), Some(30)]),
        ("b1", &[Some(4), Some(5), Some(6)]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a2", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect(left, right, on, RightAnti).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+
    | a2 | b1 |
    +----+----+
    | 10 | 4  |
    | 20 | 5  |
    | 30 | 6  |
    +----+----+
    ");

    let left = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 8]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a2", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect(left, right, on, RightAnti).await?;
    let expected = [
        "+----+----+----+",
        "| a2 | b1 | c2 |",
        "+----+----+----+",
        "| 10 | 4  | 70 |",
        "| 20 | 5  | 80 |",
        "| 30 | 6  | 90 |",
        "+----+----+----+",
    ];
    // The output order is important as SMJ preserves sortedness
    assert_batches_eq!(expected, &batches);

    Ok(())
}

#[tokio::test]
async fn join_right_anti_two_with_filter() -> Result<()> {
    let left = build_table(("a1", &vec![1]), ("b1", &vec![10]), ("c1", &vec![30]));
    let right = build_table(("a1", &vec![1]), ("b1", &vec![10]), ("c2", &vec![20]));
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c2", 1)),
            Operator::Gt,
            Arc::new(Column::new("c1", 0)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", DataType::Int32, true),
        ])),
    );
    let (_, batches) =
        join_collect_with_filter(left, right, on, filter, RightAnti).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c2 |
    +----+----+----+
    | 1  | 10 | 20 |
    +----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_anti_filtered_with_mismatched_columns() -> Result<()> {
    let left = build_table_two_cols(
        ("a1", &[Some(31), Some(31)]),
        ("b1", &[Some(32), Some(33)]),
    );
    let right = build_table(
        ("a2", &vec![31, 31]),
        ("b2", &vec![32, 35]),
        ("c2", &vec![108, 109]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a2", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
        ),
    ];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b1", 0)),
            Operator::LtEq,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("b1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ])),
    );

    let (_, batches) =
        join_collect_with_filter(left, right, on, filter, RightAnti).await?;

    let expected = [
        "+----+----+-----+",
        "| a2 | b2 | c2  |",
        "+----+----+-----+",
        "| 31 | 35 | 109 |",
        "+----+----+-----+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_right_anti_with_nulls() -> Result<()> {
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(0), Some(1), Some(2), Some(2), Some(3)]),
        ("b1", &vec![Some(3), Some(4), Some(5), None, Some(6)]),
        ("c2", &vec![Some(60), None, Some(80), Some(85), Some(90)]),
    );
    let right = build_table_i32_nullable(
        ("a1", &vec![Some(1), Some(2), Some(2), Some(3)]),
        ("b1", &vec![Some(4), Some(5), None, Some(6)]), // null in key field
        ("c2", &vec![Some(7), Some(8), Some(8), None]), // null in non-key field
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect(left, right, on, RightAnti).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c2 |
    +----+----+----+
    | 2  |    | 8  |
    +----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_anti_with_nulls_with_options() -> Result<()> {
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(1), Some(2), Some(1), Some(0), Some(2)]),
        ("b1", &vec![Some(4), Some(5), Some(5), None, Some(5)]),
        ("c1", &vec![Some(7), Some(8), Some(8), Some(60), None]),
    );
    let right = build_table_i32_nullable(
        ("a1", &vec![Some(3), Some(2), Some(2), Some(1)]),
        ("b1", &vec![None, Some(5), Some(5), Some(4)]), // null in key field
        ("c2", &vec![Some(9), None, Some(8), Some(7)]), // null in non-key field
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect_with_options(
        left,
        right,
        on,
        RightAnti,
        vec![
            SortOptions {
                descending: true,
                nulls_first: false,
            };
            2
        ],
        NullEquality::NullEqualsNull,
    )
    .await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c2 |
    +----+----+----+
    | 3  |    | 9  |
    | 2  | 5  |    |
    | 2  | 5  | 8  |
    +----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_anti_output_two_batches() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 8]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a2", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) =
        join_collect_batch_size_equals_two(left, right, on, LeftAnti).await?;
    // BitwiseSortMergeJoinStream uses a coalescer, so batch boundaries differ
    // from the old stream. Only assert data correctness.
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c1 |
    +----+----+----+
    | 1  | 4  | 7  |
    | 2  | 5  | 8  |
    | 2  | 5  | 8  |
    +----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_semi() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 7]), // 7 does not exist on the right
        ("c1", &vec![7, 8, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]), // 5 is double on the right
        ("c2", &vec![70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, LeftSemi).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+
    | a1 | b1 | c1 |
    +----+----+----+
    | 1  | 4  | 7  |
    | 2  | 5  | 8  |
    | 2  | 5  | 8  |
    +----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_semi_one() -> Result<()> {
    let left = build_table(
        ("a1", &vec![10, 20, 30, 40]),
        ("b1", &vec![4, 5, 5, 6]),
        ("c1", &vec![70, 80, 90, 100]),
    );
    let right = build_table(
        ("a2", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 7]),
        ("c2", &vec![7, 8, 8, 9]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, RightSemi).await?;
    let expected = [
        "+----+----+----+",
        "| a2 | b1 | c2 |",
        "+----+----+----+",
        "| 1  | 4  | 7  |",
        "| 2  | 5  | 8  |",
        "| 2  | 5  | 8  |",
        "+----+----+----+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_right_semi_two() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 6]),
        ("c1", &vec![70, 80, 90, 100]),
    );
    let right = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 7]),
        ("c2", &vec![7, 8, 8, 9]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect(left, right, on, RightSemi).await?;
    let expected = [
        "+----+----+----+",
        "| a1 | b1 | c2 |",
        "+----+----+----+",
        "| 1  | 4  | 7  |",
        "| 2  | 5  | 8  |",
        "| 2  | 5  | 8  |",
        "+----+----+----+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_right_semi_two_with_filter() -> Result<()> {
    let left = build_table(("a1", &vec![1]), ("b1", &vec![10]), ("c1", &vec![30]));
    let right = build_table(("a1", &vec![1]), ("b1", &vec![10]), ("c2", &vec![20]));
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c2", 1)),
            Operator::Lt,
            Arc::new(Column::new("c1", 0)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", DataType::Int32, true),
        ])),
    );
    let (_, batches) =
        join_collect_with_filter(left, right, on, filter, RightSemi).await?;
    let expected = [
        "+----+----+----+",
        "| a1 | b1 | c2 |",
        "+----+----+----+",
        "| 1  | 10 | 20 |",
        "+----+----+----+",
    ];
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_right_semi_with_nulls() -> Result<()> {
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(0), Some(1), Some(2), Some(2), Some(3)]),
        ("b1", &vec![Some(3), Some(4), Some(5), None, Some(6)]),
        ("c2", &vec![Some(60), None, Some(80), Some(85), Some(90)]),
    );
    let right = build_table_i32_nullable(
        ("a1", &vec![Some(1), Some(2), Some(2), Some(3)]),
        ("b1", &vec![Some(4), Some(5), None, Some(6)]), // null in key field
        ("c2", &vec![Some(7), Some(8), Some(8), None]), // null in non-key field
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect(left, right, on, RightSemi).await?;
    let expected = [
        "+----+----+----+",
        "| a1 | b1 | c2 |",
        "+----+----+----+",
        "| 1  | 4  | 7  |",
        "| 2  | 5  | 8  |",
        "| 3  | 6  |    |",
        "+----+----+----+",
    ];
    // The output order is important as SMJ preserves sortedness
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_right_semi_with_nulls_with_options() -> Result<()> {
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(3), Some(2), Some(1), Some(0), Some(2)]),
        ("b1", &vec![None, Some(5), Some(4), None, Some(5)]),
        ("c2", &vec![Some(90), Some(80), Some(70), Some(60), None]),
    );
    let right = build_table_i32_nullable(
        ("a1", &vec![Some(3), Some(2), Some(2), Some(1)]),
        ("b1", &vec![None, Some(5), Some(5), Some(4)]), // null in key field
        ("c2", &vec![Some(9), None, Some(8), Some(7)]), // null in non-key field
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) = join_collect_with_options(
        left,
        right,
        on,
        RightSemi,
        vec![
            SortOptions {
                descending: true,
                nulls_first: false,
            };
            2
        ],
        NullEquality::NullEqualsNull,
    )
    .await?;

    let expected = [
        "+----+----+----+",
        "| a1 | b1 | c2 |",
        "+----+----+----+",
        "| 3  |    | 9  |",
        "| 2  | 5  |    |",
        "| 2  | 5  | 8  |",
        "| 1  | 4  | 7  |",
        "+----+----+----+",
    ];
    // The output order is important as SMJ preserves sortedness
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_right_semi_output_two_batches() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 6]),
        ("c1", &vec![70, 80, 90, 100]),
    );
    let right = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 7]),
        ("c2", &vec![7, 8, 8, 9]),
    );
    let on = vec![
        (
            Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
        ),
    ];

    let (_, batches) =
        join_collect_batch_size_equals_two(left, right, on, RightSemi).await?;
    let expected = [
        "+----+----+----+",
        "| a1 | b1 | c2 |",
        "+----+----+----+",
        "| 1  | 4  | 7  |",
        "| 2  | 5  | 8  |",
        "| 2  | 5  | 8  |",
        "+----+----+----+",
    ];
    // BitwiseSortMergeJoinStream uses a coalescer, so batch boundaries differ
    // from the old stream. Only assert data correctness.
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
    assert_batches_eq!(expected, &batches);
    Ok(())
}

#[tokio::test]
async fn join_left_mark() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 7]), // 7 does not exist on the right
        ("c1", &vec![7, 8, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30, 40]),
        ("b1", &vec![4, 4, 5, 6]), // 5 is double on the right
        ("c2", &vec![60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, LeftMark).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+-------+
    | a1 | b1 | c1 | mark  |
    +----+----+----+-------+
    | 1  | 4  | 7  | true  |
    | 2  | 5  | 8  | true  |
    | 2  | 5  | 8  | true  |
    | 3  | 7  | 9  | false |
    +----+----+----+-------+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_mark() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 2, 3]),
        ("b1", &vec![4, 5, 5, 7]), // 7 does not exist on the right
        ("c1", &vec![7, 8, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30, 40]),
        ("b1", &vec![4, 4, 5, 6]), // 5 is double on the left
        ("c2", &vec![60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, RightMark).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+-------+
    | a2 | b1 | c2 | mark  |
    +----+----+----+-------+
    | 10 | 4  | 60 | true  |
    | 20 | 4  | 70 | true  |
    | 30 | 5  | 80 | true  |
    | 40 | 6  | 90 | false |
    +----+----+----+-------+
    ");
    Ok(())
}

#[tokio::test]
async fn join_with_duplicated_column_names() -> Result<()> {
    let left = build_table(
        ("a", &vec![1, 2, 3]),
        ("b", &vec![4, 5, 7]),
        ("c", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a", &vec![10, 20, 30]),
        ("b", &vec![1, 2, 7]),
        ("c", &vec![70, 80, 90]),
    );
    let on = vec![(
        // join on a=b so there are duplicate column names on unjoined columns
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Inner).await?;
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +---+---+---+----+---+----+
    | a | b | c | a  | b | c  |
    +---+---+---+----+---+----+
    | 1 | 4 | 7 | 10 | 1 | 70 |
    | 2 | 5 | 8 | 20 | 2 | 80 |
    +---+---+---+----+---+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_date32() -> Result<()> {
    let left = build_date_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![19107, 19108, 19108]), // this has a repetition
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_date_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![19107, 19108, 19109]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +------------+------------+------------+------------+------------+------------+
    | a1         | b1         | c1         | a2         | b1         | c2         |
    +------------+------------+------------+------------+------------+------------+
    | 1970-01-02 | 2022-04-25 | 1970-01-08 | 1970-01-11 | 2022-04-25 | 1970-03-12 |
    | 1970-01-03 | 2022-04-26 | 1970-01-09 | 1970-01-21 | 2022-04-26 | 1970-03-22 |
    | 1970-01-04 | 2022-04-26 | 1970-01-10 | 1970-01-21 | 2022-04-26 | 1970-03-22 |
    +------------+------------+------------+------------+------------+------------+
    ");
    Ok(())
}

#[tokio::test]
async fn join_date64() -> Result<()> {
    let left = build_date64_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![1650703441000, 1650903441000, 1650903441000]), // this has a repetition
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_date64_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![1650703441000, 1650503441000, 1650903441000]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +-------------------------+---------------------+-------------------------+-------------------------+---------------------+-------------------------+
    | a1                      | b1                  | c1                      | a2                      | b1                  | c2                      |
    +-------------------------+---------------------+-------------------------+-------------------------+---------------------+-------------------------+
    | 1970-01-01T00:00:00.001 | 2022-04-23T08:44:01 | 1970-01-01T00:00:00.007 | 1970-01-01T00:00:00.010 | 2022-04-23T08:44:01 | 1970-01-01T00:00:00.070 |
    | 1970-01-01T00:00:00.002 | 2022-04-25T16:17:21 | 1970-01-01T00:00:00.008 | 1970-01-01T00:00:00.030 | 2022-04-25T16:17:21 | 1970-01-01T00:00:00.090 |
    | 1970-01-01T00:00:00.003 | 2022-04-25T16:17:21 | 1970-01-01T00:00:00.009 | 1970-01-01T00:00:00.030 | 2022-04-25T16:17:21 | 1970-01-01T00:00:00.090 |
    +-------------------------+---------------------+-------------------------+-------------------------+---------------------+-------------------------+
    ");
    Ok(())
}

#[tokio::test]
async fn join_binary() -> Result<()> {
    let left = build_binary_table(
        (
            "a1",
            &vec![
                &[0xc0, 0xff, 0xee],
                &[0xde, 0xca, 0xde],
                &[0xfa, 0xca, 0xde],
            ],
        ),
        ("b1", &vec![5, 10, 15]), // this has a repetition
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_binary_table(
        (
            "a1",
            &vec![
                &[0xc0, 0xff, 0xee],
                &[0xde, 0xca, 0xde],
                &[0xfa, 0xca, 0xde],
            ],
        ),
        ("b2", &vec![105, 110, 115]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +--------+----+----+--------+-----+----+
    | a1     | b1 | c1 | a1     | b2  | c2 |
    +--------+----+----+--------+-----+----+
    | c0ffee | 5  | 7  | c0ffee | 105 | 70 |
    | decade | 10 | 8  | decade | 110 | 80 |
    | facade | 15 | 9  | facade | 115 | 90 |
    +--------+----+----+--------+-----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_fixed_size_binary() -> Result<()> {
    let left = build_fixed_size_binary_table(
        (
            "a1",
            &vec![
                &[0xc0, 0xff, 0xee],
                &[0xde, 0xca, 0xde],
                &[0xfa, 0xca, 0xde],
            ],
        ),
        ("b1", &vec![5, 10, 15]), // this has a repetition
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_fixed_size_binary_table(
        (
            "a1",
            &vec![
                &[0xc0, 0xff, 0xee],
                &[0xde, 0xca, 0xde],
                &[0xfa, 0xca, 0xde],
            ],
        ),
        ("b2", &vec![105, 110, 115]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Inner).await?;

    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +--------+----+----+--------+-----+----+
    | a1     | b1 | c1 | a1     | b2  | c2 |
    +--------+----+----+--------+-----+----+
    | c0ffee | 5  | 7  | c0ffee | 105 | 70 |
    | decade | 10 | 8  | decade | 110 | 80 |
    | facade | 15 | 9  | facade | 115 | 90 |
    +--------+----+----+--------+-----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_sort_order() -> Result<()> {
    let left = build_table(
        ("a1", &vec![0, 1, 2, 3, 4, 5]),
        ("b1", &vec![3, 4, 5, 6, 6, 7]),
        ("c1", &vec![4, 5, 6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![0, 10, 20, 30, 40]),
        ("b2", &vec![2, 4, 6, 6, 8]),
        ("c2", &vec![50, 60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Left).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b2 | c2 |
    +----+----+----+----+----+----+
    | 0  | 3  | 4  |    |    |    |
    | 1  | 4  | 5  | 10 | 4  | 60 |
    | 2  | 5  | 6  |    |    |    |
    | 3  | 6  | 7  | 20 | 6  | 70 |
    | 3  | 6  | 7  | 30 | 6  | 80 |
    | 4  | 6  | 8  | 20 | 6  | 70 |
    | 4  | 6  | 8  | 30 | 6  | 80 |
    | 5  | 7  | 9  |    |    |    |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_sort_order() -> Result<()> {
    let left = build_table(
        ("a1", &vec![0, 1, 2, 3]),
        ("b1", &vec![3, 4, 5, 7]),
        ("c1", &vec![6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![0, 10, 20, 30]),
        ("b2", &vec![2, 4, 5, 6]),
        ("c2", &vec![60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Right).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b2 | c2 |
    +----+----+----+----+----+----+
    |    |    |    | 0  | 2  | 60 |
    | 1  | 4  | 7  | 10 | 4  | 70 |
    | 2  | 5  | 8  | 20 | 5  | 80 |
    |    |    |    | 30 | 6  | 90 |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_left_multiple_batches() -> Result<()> {
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 1, 2]),
        ("b1", &vec![3, 4, 5]),
        ("c1", &vec![4, 5, 6]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![3, 4, 5, 6]),
        ("b1", &vec![6, 6, 7, 9]),
        ("c1", &vec![7, 8, 9, 9]),
    );
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 10, 20]),
        ("b2", &vec![2, 4, 6]),
        ("c2", &vec![50, 60, 70]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![30, 40]),
        ("b2", &vec![6, 8]),
        ("c2", &vec![80, 90]),
    );
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2]);
    let right = build_table_from_batches(vec![right_batch_1, right_batch_2]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Left).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b2 | c2 |
    +----+----+----+----+----+----+
    | 0  | 3  | 4  |    |    |    |
    | 1  | 4  | 5  | 10 | 4  | 60 |
    | 2  | 5  | 6  |    |    |    |
    | 3  | 6  | 7  | 20 | 6  | 70 |
    | 3  | 6  | 7  | 30 | 6  | 80 |
    | 4  | 6  | 8  | 20 | 6  | 70 |
    | 4  | 6  | 8  | 30 | 6  | 80 |
    | 5  | 7  | 9  |    |    |    |
    | 6  | 9  | 9  |    |    |    |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_right_multiple_batches() -> Result<()> {
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 1, 2]),
        ("b2", &vec![3, 4, 5]),
        ("c2", &vec![4, 5, 6]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![3, 4, 5, 6]),
        ("b2", &vec![6, 6, 7, 9]),
        ("c2", &vec![7, 8, 9, 9]),
    );
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 10, 20]),
        ("b1", &vec![2, 4, 6]),
        ("c1", &vec![50, 60, 70]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![30, 40]),
        ("b1", &vec![6, 8]),
        ("c1", &vec![80, 90]),
    );
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2]);
    let right = build_table_from_batches(vec![right_batch_1, right_batch_2]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Right).await?;
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b2 | c2 |
    +----+----+----+----+----+----+
    |    |    |    | 0  | 3  | 4  |
    | 10 | 4  | 60 | 1  | 4  | 5  |
    |    |    |    | 2  | 5  | 6  |
    | 20 | 6  | 70 | 3  | 6  | 7  |
    | 30 | 6  | 80 | 3  | 6  | 7  |
    | 20 | 6  | 70 | 4  | 6  | 8  |
    | 30 | 6  | 80 | 4  | 6  | 8  |
    |    |    |    | 5  | 7  | 9  |
    |    |    |    | 6  | 9  | 9  |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn join_full_multiple_batches() -> Result<()> {
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 1, 2]),
        ("b1", &vec![3, 4, 5]),
        ("c1", &vec![4, 5, 6]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![3, 4, 5, 6]),
        ("b1", &vec![6, 6, 7, 9]),
        ("c1", &vec![7, 8, 9, 9]),
    );
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 10, 20]),
        ("b2", &vec![2, 4, 6]),
        ("c2", &vec![50, 60, 70]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![30, 40]),
        ("b2", &vec![6, 8]),
        ("c2", &vec![80, 90]),
    );
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2]);
    let right = build_table_from_batches(vec![right_batch_1, right_batch_2]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Full).await?;
    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +----+----+----+----+----+----+
    | a1 | b1 | c1 | a2 | b2 | c2 |
    +----+----+----+----+----+----+
    |    |    |    | 0  | 2  | 50 |
    |    |    |    | 40 | 8  | 90 |
    | 0  | 3  | 4  |    |    |    |
    | 1  | 4  | 5  | 10 | 4  | 60 |
    | 2  | 5  | 6  |    |    |    |
    | 3  | 6  | 7  | 20 | 6  | 70 |
    | 3  | 6  | 7  | 30 | 6  | 80 |
    | 4  | 6  | 8  | 20 | 6  | 70 |
    | 4  | 6  | 8  | 30 | 6  | 80 |
    | 5  | 7  | 9  |    |    |    |
    | 6  | 9  | 9  |    |    |    |
    +----+----+----+----+----+----+
    ");
    Ok(())
}

/// Full outer join where the filter evaluates to NULL due to a nullable column.
/// NULL filter results must be treated as unmatched, not matched.
/// Reproducer for SPARK-43113.
#[tokio::test]
async fn join_full_null_filter_result() -> Result<()> {
    // Left: (a, b) all non-null, sorted on a
    let left = build_table_two_cols(
        (
            "a1",
            &[Some(1), Some(1), Some(2), Some(2), Some(3), Some(3)],
        ),
        (
            "b1",
            &[Some(1), Some(2), Some(1), Some(2), Some(1), Some(2)],
        ),
    );

    // Right: (a, b) with b nullable, sorted on a
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, false),
        Field::new("b2", DataType::Int32, true),
    ]));
    let right_batch = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![None, Some(2)])),
        ],
    )?;
    let right =
        TestMemoryExec::try_new_exec(&[vec![right_batch]], right_schema, None).unwrap();

    let on = vec![(
        Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a2", &right.schema())?) as _,
    )];

    // Filter: b1 < (b2 + 1) AND b1 < (a2 + 1)
    // When b2 is NULL, (b2 + 1) is NULL, so b1 < NULL is NULL → unmatched.
    let lit_1: PhysicalExprRef = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
    let b1_lt_b2_plus_1: PhysicalExprRef = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("b1", 0)),
        Operator::Lt,
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b2", 1)),
            Operator::Plus,
            Arc::clone(&lit_1),
        )),
    ));
    let b1_lt_a2_plus_1: PhysicalExprRef = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("b1", 0)),
        Operator::Lt,
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a2", 2)),
            Operator::Plus,
            Arc::clone(&lit_1),
        )),
    ));
    let filter_expr: PhysicalExprRef = Arc::new(BinaryExpr::new(
        b1_lt_b2_plus_1,
        Operator::And,
        b1_lt_a2_plus_1,
    ));

    let filter = JoinFilter::new(
        filter_expr,
        vec![
            ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 1,
                side: JoinSide::Right,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("b1", DataType::Int32, true),
            Field::new("b2", DataType::Int32, true),
            Field::new("a2", DataType::Int32, true),
        ])),
    );

    let (_, batches) = join_collect_with_filter(left, right, on, filter, Full).await?;

    // r=(1,NULL): b2 is NULL → b1 < (NULL+1) is NULL → all a=1 rows unmatched
    // r=(2,2): b1 < 3 AND b1 < 3 → both l=(2,1) and l=(2,2) match
    // l=(3,*): no right row with a=3 → unmatched
    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +----+----+----+----+
    | a1 | b1 | a2 | b2 |
    +----+----+----+----+
    |    |    | 1  |    |
    | 1  | 1  |    |    |
    | 1  | 2  |    |    |
    | 2  | 1  | 2  | 2  |
    | 2  | 2  | 2  | 2  |
    | 3  | 1  |    |    |
    | 3  | 2  |    |    |
    +----+----+----+----+
    ");
    Ok(())
}

#[tokio::test]
async fn overallocation_single_batch_no_spill() -> Result<()> {
    let left = build_table(
        ("a1", &vec![0, 1, 2, 3, 4, 5]),
        ("b1", &vec![1, 2, 3, 4, 5, 6]),
        ("c1", &vec![4, 5, 6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![0, 10, 20, 30, 40]),
        ("b2", &vec![1, 3, 4, 6, 8]),
        ("c2", &vec![50, 60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let join_types = vec![
        // Semi/anti/mark joins use BitwiseSortMergeJoinStream which only tracks
        // inner key buffer memory; tested in bitwise_sort_merge_join/tests.rs.
        Inner, Left, Right, Full,
    ];

    // Disable DiskManager to prevent spilling
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(100, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let session_config = SessionConfig::default().with_batch_size(50);

    for join_type in join_types {
        let task_ctx = TaskContext::default()
            .with_session_config(session_config.clone())
            .with_runtime(Arc::clone(&runtime));
        let task_ctx = Arc::new(task_ctx);

        let join = join_with_options(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;

        let stream = join.execute(0, task_ctx)?;
        let err = common::collect(stream).await.unwrap_err();

        assert_contains!(err.to_string(), "Failed to allocate additional");
        assert_contains!(err.to_string(), "SMJStream[0]");
        assert_contains!(err.to_string(), "Disk spilling disabled");
        assert!(join.metrics().is_some());
        assert_eq!(join.metrics().unwrap().spill_count(), Some(0));
        assert_eq!(join.metrics().unwrap().spilled_bytes(), Some(0));
        assert_eq!(join.metrics().unwrap().spilled_rows(), Some(0));
    }

    Ok(())
}

#[tokio::test]
async fn overallocation_multi_batch_no_spill() -> Result<()> {
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![2, 3]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![6, 7]),
    );
    let left_batch_3 = build_table_i32(
        ("a1", &vec![4, 5]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![8, 9]),
    );
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 10]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![50, 60]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![20, 30]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![70, 80]),
    );
    let right_batch_3 =
        build_table_i32(("a2", &vec![40]), ("b2", &vec![1]), ("c2", &vec![90]));
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2, left_batch_3]);
    let right =
        build_table_from_batches(vec![right_batch_1, right_batch_2, right_batch_3]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let join_types = vec![
        // Semi/anti/mark joins use BitwiseSortMergeJoinStream which only tracks
        // inner key buffer memory; tested in bitwise_sort_merge_join/tests.rs.
        Inner, Left, Right, Full,
    ];

    // Disable DiskManager to prevent spilling
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(100, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let session_config = SessionConfig::default().with_batch_size(50);

    for join_type in join_types {
        let task_ctx = TaskContext::default()
            .with_session_config(session_config.clone())
            .with_runtime(Arc::clone(&runtime));
        let task_ctx = Arc::new(task_ctx);
        let join = join_with_options(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;

        let stream = join.execute(0, task_ctx)?;
        let err = common::collect(stream).await.unwrap_err();

        assert_contains!(err.to_string(), "Failed to allocate additional");
        assert_contains!(err.to_string(), "SMJStream[0]");
        assert_contains!(err.to_string(), "Disk spilling disabled");
        assert!(join.metrics().is_some());
        assert_eq!(join.metrics().unwrap().spill_count(), Some(0));
        assert_eq!(join.metrics().unwrap().spilled_bytes(), Some(0));
        assert_eq!(join.metrics().unwrap().spilled_rows(), Some(0));
    }

    Ok(())
}

/// The stream spills its buffered side when it cannot grow, so it has to be
/// registered as a consumer that can spill. A `FairSpillPool` otherwise treats
/// it as unspillable: it is left out of the fair share the spillable consumers
/// split, and may take everything they have not yet claimed, starving the
/// sorts the join usually runs on top of.
#[tokio::test]
async fn stream_registers_as_a_spillable_consumer() -> Result<()> {
    /// Records how each consumer registered, and otherwise never limits anything.
    #[derive(Debug, Default)]
    struct RecordingPool {
        inner: UnboundedMemoryPool,
        registered: std::sync::Mutex<Vec<(String, bool)>>,
    }
    impl std::fmt::Display for RecordingPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RecordingPool")
        }
    }
    impl MemoryPool for RecordingPool {
        fn name(&self) -> &str {
            "RecordingPool"
        }
        fn register(&self, consumer: &MemoryConsumer) {
            self.registered
                .lock()
                .unwrap()
                .push((consumer.name().to_string(), consumer.can_spill()));
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional)
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink)
        }
        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> Result<()> {
            self.inner.try_grow(reservation, additional)
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }

    let pool = Arc::new(RecordingPool::default());
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

    let left = build_table(
        ("a1", &vec![1, 2]),
        ("b1", &vec![1, 2]),
        ("c1", &vec![7, 8]),
    );
    let right = build_table(
        ("a2", &vec![1, 2]),
        ("b2", &vec![1, 2]),
        ("c2", &vec![9, 10]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let join = join(left, right, on, Inner)?;
    common::collect(join.execute(0, task_ctx)?).await?;

    let registered = pool.registered.lock().unwrap();
    let (_, can_spill) = registered
        .iter()
        .find(|(name, _)| name == "SMJStream[0]")
        .expect("the stream registers a reservation under its own name");
    assert!(
        can_spill,
        "the sort-merge join stream must register as able to spill"
    );
    Ok(())
}

/// Runs the join under a `FairSpillPool` too small for its buffered side, on
/// top of a sort that competes with it for that pool.
///
/// The buffered side is a single equal-key group larger than the pool, so the
/// join spills part of it and holds the rest while it drains the streamed
/// side. The streamed side is an in-memory sort of several batches whose merge
/// asks the pool for every chunk it pulls in. Registered as unspillable, the
/// join would take every byte the sort has not claimed before it starts
/// spilling, and that merge would fail to allocate. As a spillable consumer
/// it is held to its fair share and both finish.
#[tokio::test]
async fn fair_spill_pool_leaves_room_for_the_streamed_sort() -> Result<()> {
    // Measured window: the join passes as a spillable consumer from 240 KB
    // up, and still starves the sort as an unspillable one up to 704 KB.
    const POOL_SIZE: usize = 384 * 1024;
    const GROUP_KEY: i32 = i32::MAX;
    const STREAMED_BATCHES: usize = 2;
    const STREAMED_ROWS: usize = 512;
    const BUFFERED_BATCHES: usize = 32;
    const BUFFERED_ROWS: usize = 1024;

    // Unsorted: every batch carries one row of the buffered group's key, which
    // the sort moves to the end, so the join holds the whole buffered group
    // while it pulls the streamed side through the sort's merge.
    let streamed = build_table_from_batches(
        (0..STREAMED_BATCHES)
            .map(|batch| {
                let base = (batch * STREAMED_ROWS) as i32;
                let a: Vec<i32> = (0..STREAMED_ROWS as i32).map(|i| base + i).collect();
                let b: Vec<i32> = (0..STREAMED_ROWS as i32)
                    .map(|i| {
                        if i == 0 {
                            GROUP_KEY
                        } else {
                            STREAMED_ROWS as i32 - i
                        }
                    })
                    .collect();
                let c: Vec<i32> =
                    (0..STREAMED_ROWS as i32).map(|i| base + i + 1).collect();
                build_table_i32(("a1", &a), ("b1", &b), ("c1", &c))
            })
            .collect(),
    );
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
        Column::new_with_schema("b1", &streamed.schema())?,
    ))])
    .unwrap();
    let streamed = Arc::new(SortExec::new(ordering, streamed)) as Arc<dyn ExecutionPlan>;

    // Already sorted: one group, larger than the pool.
    let buffered = build_table_from_batches(
        (0..BUFFERED_BATCHES)
            .map(|batch| {
                let base = (batch * BUFFERED_ROWS) as i32;
                let a: Vec<i32> = (0..BUFFERED_ROWS as i32).map(|i| base + i).collect();
                let b = vec![GROUP_KEY; BUFFERED_ROWS];
                let c: Vec<i32> = (0..BUFFERED_ROWS as i32).map(|i| base - i).collect();
                build_table_i32(("a2", &a), ("b2", &b), ("c2", &c))
            })
            .collect(),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &streamed.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &buffered.schema())?) as _,
    )];
    let session_config = SessionConfig::default()
        .with_batch_size(128)
        // Keep the sort in memory and merging chunk by chunk rather than
        // sorting one concatenated batch in place.
        .with_sort_in_place_threshold_bytes(0)
        .with_sort_spill_reservation_bytes(0);

    let run = |runtime| async {
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config.clone())
                .with_runtime(runtime),
        );
        let join = join(
            Arc::clone(&streamed),
            Arc::clone(&buffered),
            on.clone(),
            Inner,
        )?;
        let batches = common::collect(join.execute(0, task_ctx)?).await?;
        let metrics = join.metrics().unwrap();
        Ok::<_, DataFusionError>((batches, metrics.spill_count().unwrap()))
    };

    let fair = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(POOL_SIZE)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;
    let (spilled, spill_count) = run(fair).await?;
    assert!(
        spill_count > 0,
        "the join must have spilled its buffered side"
    );
    assert_eq!(
        spilled.iter().map(|b| b.num_rows()).sum::<usize>(),
        STREAMED_BATCHES * BUFFERED_BATCHES * BUFFERED_ROWS
    );

    let (unbounded, spill_count) = run(RuntimeEnvBuilder::new().build_arc()?).await?;
    assert_eq!(spill_count, 0);
    assert_eq!(
        batches_to_sort_string(&spilled),
        batches_to_sort_string(&unbounded)
    );
    Ok(())
}

#[tokio::test]
async fn overallocation_single_batch_spill() -> Result<()> {
    let left = build_table(
        ("a1", &vec![0, 1, 2, 3, 4, 5]),
        ("b1", &vec![1, 2, 3, 4, 5, 6]),
        ("c1", &vec![4, 5, 6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![0, 10, 20, 30, 40]),
        ("b2", &vec![1, 3, 4, 6, 8]),
        ("c2", &vec![50, 60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let join_types = [
        // Semi/anti/mark joins use BitwiseSortMergeJoinStream which only tracks
        // inner key buffer memory; tested in bitwise_sort_merge_join/tests.rs.
        Inner, Left, Right, Full,
    ];

    // Enable DiskManager to allow spilling
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(100, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for batch_size in [1, 50] {
        let session_config = SessionConfig::default().with_batch_size(batch_size);

        for join_type in &join_types {
            let task_ctx = TaskContext::default()
                .with_session_config(session_config.clone())
                .with_runtime(Arc::clone(&runtime));
            let task_ctx = Arc::new(task_ctx);

            let join = join_with_options(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;

            let stream = join.execute(0, task_ctx)?;
            let spilled_join_result = common::collect(stream).await.unwrap();

            assert!(join.metrics().is_some());
            assert!(join.metrics().unwrap().spill_count().unwrap() > 0);
            assert!(join.metrics().unwrap().spilled_bytes().unwrap() > 0);
            assert!(join.metrics().unwrap().spilled_rows().unwrap() > 0);

            // Run the test with no spill configuration as
            let task_ctx_no_spill =
                TaskContext::default().with_session_config(session_config.clone());
            let task_ctx_no_spill = Arc::new(task_ctx_no_spill);

            let join = join_with_options(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join.execute(0, task_ctx_no_spill)?;
            let no_spilled_join_result = common::collect(stream).await.unwrap();

            assert!(join.metrics().is_some());
            assert_eq!(join.metrics().unwrap().spill_count(), Some(0));
            assert_eq!(join.metrics().unwrap().spilled_bytes(), Some(0));
            assert_eq!(join.metrics().unwrap().spilled_rows(), Some(0));
            // Compare spilled and non spilled data to check spill logic doesn't corrupt the data
            assert_eq!(spilled_join_result, no_spilled_join_result);
        }
    }

    Ok(())
}

#[tokio::test]
async fn overallocation_multi_batch_spill() -> Result<()> {
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![2, 3]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![6, 7]),
    );
    let left_batch_3 = build_table_i32(
        ("a1", &vec![4, 5]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![8, 9]),
    );
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 10]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![50, 60]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![20, 30]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![70, 80]),
    );
    let right_batch_3 =
        build_table_i32(("a2", &vec![40]), ("b2", &vec![1]), ("c2", &vec![90]));
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2, left_batch_3]);
    let right =
        build_table_from_batches(vec![right_batch_1, right_batch_2, right_batch_3]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let join_types = [
        // Semi/anti/mark joins use BitwiseSortMergeJoinStream which only tracks
        // inner key buffer memory; tested in bitwise_sort_merge_join/tests.rs.
        Inner, Left, Right, Full,
    ];

    // Enable DiskManager to allow spilling
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(500, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for batch_size in [1, 50] {
        let session_config = SessionConfig::default().with_batch_size(batch_size);

        for join_type in &join_types {
            let task_ctx = TaskContext::default()
                .with_session_config(session_config.clone())
                .with_runtime(Arc::clone(&runtime));
            let task_ctx = Arc::new(task_ctx);
            let join = join_with_options(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;

            let stream = join.execute(0, task_ctx)?;
            let spilled_join_result = common::collect(stream).await.unwrap();
            assert!(join.metrics().is_some());
            assert!(join.metrics().unwrap().spill_count().unwrap() > 0);
            assert!(join.metrics().unwrap().spilled_bytes().unwrap() > 0);
            assert!(join.metrics().unwrap().spilled_rows().unwrap() > 0);

            // For Full joins, get_required_batch_indices extends 0..batches.len(), so
            // poll_spilled_batches can restore all spilled batches at once via infallible
            // grow(). Verify accounting tracked the transient spike and cleaned up.
            let peak_mem = join
                .metrics()
                .and_then(|m| m.sum_by_name("peak_mem_used"))
                .map(|m| m.as_usize())
                .unwrap_or(0);
            assert!(
                peak_mem > 0,
                "peak_mem_used should be > 0 for {join_type:?} batch_size={batch_size}"
            );
            assert_eq!(
                runtime.memory_pool.reserved(),
                0,
                "memory should be fully released after {join_type:?} completes 
                (batch_size={batch_size}): infallible grow during restore must be balanced"
            );
            // Run the test with no spill configuration as
            let task_ctx_no_spill =
                TaskContext::default().with_session_config(session_config.clone());
            let task_ctx_no_spill = Arc::new(task_ctx_no_spill);

            let join = join_with_options(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join.execute(0, task_ctx_no_spill)?;
            let no_spilled_join_result = common::collect(stream).await.unwrap();

            assert!(join.metrics().is_some());
            assert_eq!(join.metrics().unwrap().spill_count(), Some(0));
            assert_eq!(join.metrics().unwrap().spilled_bytes(), Some(0));
            assert_eq!(join.metrics().unwrap().spilled_rows(), Some(0));
            // Compare spilled and non spilled data to check spill logic doesn't corrupt the data
            assert_eq!(spilled_join_result, no_spilled_join_result);
        }
    }

    Ok(())
}

/// Verifies that `peak_mem_used` reflects join_arrays memory on the spill path.
///
/// Uses a memory limit smaller than a single batch's `size_estimation` so that
/// every batch spills — the `Ok` arm of `allocate_reservation` is never hit.
/// Before the fix, `peak_mem_used` would stay 0 because `set_max` was only
/// called in the `Ok` arm. After the fix, the spill path calls
/// `grow(join_arrays_mem)` + `set_max`, so `peak_mem_used > 0`.
#[tokio::test]
async fn spill_join_arrays_memory_accounting() -> Result<()> {
    use arrow::array::Array;

    let left_batch = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let size_estimation = left_batch.get_array_memory_size()
        + Int32Array::from(vec![1, 1]).get_array_memory_size()
        + 2usize.next_power_of_two() * size_of::<usize>()
        + size_of::<std::ops::Range<usize>>()
        + size_of::<usize>();
    let join_arrays_mem = Int32Array::from(vec![1, 1]).get_array_memory_size();

    // Memory limit: too small for a full batch, large enough for join_arrays.
    // Every batch hits the Err arm → spills → grow(join_arrays_mem).
    let memory_limit = usize::midpoint(size_estimation, join_arrays_mem);
    assert!(
        memory_limit < size_estimation && memory_limit > join_arrays_mem,
        "limit {memory_limit} must be between join_arrays_mem {join_arrays_mem} \
         and size_estimation {size_estimation}"
    );

    let left_batches: Vec<RecordBatch> = (0..4)
        .map(|i| {
            build_table_i32(
                ("a1", &vec![i * 2, i * 2 + 1]),
                ("b1", &vec![1, 1]),
                ("c1", &vec![100 + i, 101 + i]),
            )
        })
        .collect();
    let left = build_table_from_batches(left_batches);

    let right_batches: Vec<RecordBatch> = (0..2)
        .map(|i| {
            build_table_i32(
                ("a2", &vec![i * 2, i * 2 + 1]),
                ("b2", &vec![1, 1]),
                ("c2", &vec![200 + i, 201 + i]),
            )
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(memory_limit, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    let session_config = SessionConfig::default().with_batch_size(50);
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(session_config)
            .with_runtime(Arc::clone(&runtime)),
    );

    let join = join_with_options(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        Inner,
        sort_options,
        NullEquality::NullEqualsNothing,
    )?;

    let stream = join.execute(0, task_ctx)?;
    let result = common::collect(stream).await.unwrap();

    assert!(!result.is_empty(), "Expected non-empty join result");

    let metrics = join.metrics().unwrap();
    assert!(
        metrics.spill_count().unwrap() > 0,
        "Expected spilling to occur"
    );

    // Before the fix, peak_mem_used was 0 here because set_max was only
    // called in the Ok arm of allocate_reservation, which is never reached
    // when every batch spills. After the fix, the spill path calls
    // grow(join_arrays_mem) + set_max unconditionally.
    let peak_mem = metrics
        .sum_by_name("peak_mem_used")
        .map(|m| m.as_usize())
        .unwrap_or(0);
    assert!(
        peak_mem >= join_arrays_mem,
        "peak_mem_used ({peak_mem}) should be >= join_arrays_mem ({join_arrays_mem})"
    );

    // All memory must be released (grow/shrink balanced, no underflow)
    assert_eq!(
        runtime.memory_pool.reserved(),
        0,
        "All memory should be released after join completes"
    );

    Ok(())
}

/// Test the no-headroom scenario: pool is so tight that even
/// join_arrays_mem exceeds the pool limit. With force-grow, the
/// reservation still tracks the join_arrays unconditionally so the
/// pool reflects actual memory usage.
#[tokio::test]
async fn spill_join_arrays_no_headroom() -> Result<()> {
    use arrow::array::Array;

    let join_arrays_mem = Int32Array::from(vec![1, 1]).get_array_memory_size();

    // Pool smaller than join_arrays_mem: try_grow(size_estimation) fails → spill.
    // Force-grow(join_arrays_mem) succeeds unconditionally → reserved_amount > 0.
    let memory_limit = join_arrays_mem / 2;
    assert!(
        memory_limit < join_arrays_mem,
        "limit {memory_limit} must be smaller than join_arrays_mem {join_arrays_mem}"
    );

    let left_batches: Vec<RecordBatch> = (0..4)
        .map(|i| {
            build_table_i32(
                ("a1", &vec![i * 2, i * 2 + 1]),
                ("b1", &vec![1, 1]),
                ("c1", &vec![100 + i, 101 + i]),
            )
        })
        .collect();
    let left = build_table_from_batches(left_batches);

    let right_batches: Vec<RecordBatch> = (0..2)
        .map(|i| {
            build_table_i32(
                ("a2", &vec![i * 2, i * 2 + 1]),
                ("b2", &vec![1, 1]),
                ("c2", &vec![200 + i, 201 + i]),
            )
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(memory_limit, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    let session_config = SessionConfig::default().with_batch_size(50);
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(session_config)
            .with_runtime(Arc::clone(&runtime)),
    );

    let join = join_with_options(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        Inner,
        sort_options,
        NullEquality::NullEqualsNothing,
    )?;

    let stream = join.execute(0, task_ctx)?;
    let result = common::collect(stream).await.unwrap();

    assert!(!result.is_empty(), "Expected non-empty join result");

    let metrics = join.metrics().unwrap();
    assert!(
        metrics.spill_count().unwrap() > 0,
        "Expected spilling to occur"
    );

    // Force-grow means peak_mem_used is always tracked, even when pool is tight.
    let peak_mem = metrics
        .sum_by_name("peak_mem_used")
        .map(|m| m.as_usize())
        .unwrap_or(0);
    assert!(
        peak_mem >= join_arrays_mem,
        "peak_mem_used ({peak_mem}) should be >= join_arrays_mem ({join_arrays_mem})"
    );

    // Pool should be fully released (grow/shrink balanced)
    assert_eq!(
        runtime.memory_pool.reserved(),
        0,
        "All memory should be released after join completes"
    );

    Ok(())
}

/// Build a c1 < c2 filter on the third column of each side.
fn build_c1_lt_c2_filter(left_schema: &Schema, right_schema: &Schema) -> JoinFilter {
    JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::Lt,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            left_schema
                .field_with_name("c1")
                .unwrap()
                .clone()
                .with_nullable(true),
            right_schema
                .field_with_name("c2")
                .unwrap()
                .clone()
                .with_nullable(true),
        ])),
    )
}

#[tokio::test]
async fn spill_with_filter_deferred() -> Result<()> {
    let left = build_table(
        ("a1", &vec![0, 1, 2, 3, 4, 5]),
        ("b1", &vec![1, 2, 3, 4, 5, 6]),
        ("c1", &vec![4, 5, 6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![0, 10, 20, 30, 40]),
        ("b2", &vec![1, 3, 4, 6, 8]),
        ("c2", &vec![50, 60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let filter = build_c1_lt_c2_filter(&left.schema(), &right.schema());

    // Deferred filtering join types handled by the main MaterializingSortMergeJoinStream
    let join_types = [Left, Right, Full];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(100, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for batch_size in [1, 50] {
        let session_config = SessionConfig::default().with_batch_size(batch_size);

        for join_type in &join_types {
            // Run with spilling
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_session_config(session_config.clone())
                    .with_runtime(Arc::clone(&runtime)),
            );
            let join = join_with_filter(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                filter.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join.execute(0, task_ctx)?;
            let spilled_result = common::collect(stream).await.unwrap();

            assert!(join.metrics().is_some());
            assert!(
                join.metrics().unwrap().spill_count().unwrap() > 0,
                "Expected spilling for {join_type:?} batch_size={batch_size}"
            );

            // Run without spilling
            let task_ctx_no_spill = Arc::new(
                TaskContext::default().with_session_config(session_config.clone()),
            );
            let join_no_spill = join_with_filter(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                filter.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join_no_spill.execute(0, task_ctx_no_spill)?;
            let no_spill_result = common::collect(stream).await.unwrap();

            let spilled_str = batches_to_sort_string(&spilled_result);
            let no_spill_str = batches_to_sort_string(&no_spill_result);
            assert_eq!(
                spilled_str, no_spill_str,
                "Spill vs no-spill mismatch for {join_type:?} batch_size={batch_size}"
            );
        }
    }

    Ok(())
}

#[tokio::test]
async fn spill_with_filter_multi_batch() -> Result<()> {
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![2, 3]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![6, 7]),
    );
    let left_batch_3 = build_table_i32(
        ("a1", &vec![4, 5]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![8, 9]),
    );
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 10]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![50, 60]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![20, 30]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![70, 80]),
    );
    let right_batch_3 =
        build_table_i32(("a2", &vec![40]), ("b2", &vec![1]), ("c2", &vec![90]));
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2, left_batch_3]);
    let right =
        build_table_from_batches(vec![right_batch_1, right_batch_2, right_batch_3]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let filter = build_c1_lt_c2_filter(&left.schema(), &right.schema());

    let join_types = [Inner, Left, Right, Full];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(500, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for batch_size in [1, 50] {
        let session_config = SessionConfig::default().with_batch_size(batch_size);

        for join_type in &join_types {
            // Run with spilling
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_session_config(session_config.clone())
                    .with_runtime(Arc::clone(&runtime)),
            );
            let join = join_with_filter(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                filter.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join.execute(0, task_ctx)?;
            let spilled_result = common::collect(stream).await.unwrap();

            assert!(join.metrics().is_some());
            assert!(
                join.metrics().unwrap().spill_count().unwrap() > 0,
                "Expected spilling for {join_type:?} batch_size={batch_size}"
            );

            // Run without spilling
            let task_ctx_no_spill = Arc::new(
                TaskContext::default().with_session_config(session_config.clone()),
            );
            let join_no_spill = join_with_filter(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                filter.clone(),
                *join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join_no_spill.execute(0, task_ctx_no_spill)?;
            let no_spill_result = common::collect(stream).await.unwrap();

            let spilled_str = batches_to_sort_string(&spilled_result);
            let no_spill_str = batches_to_sort_string(&no_spill_result);
            assert_eq!(
                spilled_str, no_spill_str,
                "Spill vs no-spill mismatch for {join_type:?} batch_size={batch_size}"
            );
        }
    }

    Ok(())
}

/// FULL join where all buffered rows match on key but fail the filter.
/// Verifies produce_buffered_not_matched emits null-joined rows under spill.
#[tokio::test]
async fn spill_full_join_filter_not_matched() -> Result<()> {
    // c1 values (100..105) are always > c2 values (1..5), so c1 < c2 always fails
    let left = build_table(
        ("a1", &vec![0, 1, 2, 3, 4]),
        ("b1", &vec![1, 1, 1, 1, 1]),
        ("c1", &vec![100, 101, 102, 103, 104]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30, 40, 50]),
        ("b2", &vec![1, 1, 1, 1, 1]),
        ("c2", &vec![1, 2, 3, 4, 5]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let filter = build_c1_lt_c2_filter(&left.schema(), &right.schema());

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(100, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for batch_size in [1, 50] {
        let session_config = SessionConfig::default().with_batch_size(batch_size);

        // Run with spilling
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config.clone())
                .with_runtime(Arc::clone(&runtime)),
        );
        let join = join_with_filter(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            filter.clone(),
            Full,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join.execute(0, task_ctx)?;
        let spilled_result = common::collect(stream).await.unwrap();

        assert!(
            join.metrics().unwrap().spill_count().unwrap() > 0,
            "Expected spilling for FULL batch_size={batch_size}"
        );

        // Run without spilling
        let task_ctx_no_spill =
            Arc::new(TaskContext::default().with_session_config(session_config.clone()));
        let join_no_spill = join_with_filter(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            filter.clone(),
            Full,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join_no_spill.execute(0, task_ctx_no_spill)?;
        let no_spill_result = common::collect(stream).await.unwrap();

        // All filter evaluations fail, so FULL join should produce:
        // - 5 rows with left columns + null right columns (unmatched left)
        // - 5 rows with null left columns + right columns (unmatched right)
        let total_rows: usize = no_spill_result.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 10,
            "FULL join with all-failing filter should produce 10 rows, got {total_rows}"
        );

        let spilled_str = batches_to_sort_string(&spilled_result);
        let no_spill_str = batches_to_sort_string(&no_spill_result);
        assert_eq!(
            spilled_str, no_spill_str,
            "Spill vs no-spill mismatch for FULL join batch_size={batch_size}"
        );
    }

    Ok(())
}

fn build_joined_record_batches() -> Result<JoinedRecordBatches> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("x", DataType::Int32, true),
        Field::new("y", DataType::Int32, true),
    ]));

    let mut batches = JoinedRecordBatches {
        joined_batches: BatchCoalescer::new(Arc::clone(&schema), 8192),
        filter_metadata: crate::joins::sort_merge_join::filter::FilterMetadata::new(),
    };

    // Insert already prejoined non-filtered rows
    batches.joined_batches.push_batch(RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![10, 10])),
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![11, 9])),
        ],
    )?)?;

    batches.joined_batches.push_batch(RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![11])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![12])),
        ],
    )?)?;

    batches.joined_batches.push_batch(RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![12, 12])),
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![11, 13])),
        ],
    )?)?;

    batches.joined_batches.push_batch(RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![13])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![12])),
        ],
    )?)?;

    batches.joined_batches.push_batch(RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![14, 14])),
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![12, 11])),
        ],
    )?)?;

    let streamed_indices = vec![0, 0];
    batches
        .filter_metadata
        .batch_ids
        .extend(vec![0; streamed_indices.len()]);
    batches
        .filter_metadata
        .row_indices
        .extend(&UInt64Array::from(streamed_indices));

    let streamed_indices = vec![1];
    batches
        .filter_metadata
        .batch_ids
        .extend(vec![0; streamed_indices.len()]);
    batches
        .filter_metadata
        .row_indices
        .extend(&UInt64Array::from(streamed_indices));

    let streamed_indices = vec![0, 0];
    batches
        .filter_metadata
        .batch_ids
        .extend(vec![1; streamed_indices.len()]);
    batches
        .filter_metadata
        .row_indices
        .extend(&UInt64Array::from(streamed_indices));

    let streamed_indices = vec![0];
    batches
        .filter_metadata
        .batch_ids
        .extend(vec![2; streamed_indices.len()]);
    batches
        .filter_metadata
        .row_indices
        .extend(&UInt64Array::from(streamed_indices));

    let streamed_indices = vec![0, 0];
    batches
        .filter_metadata
        .batch_ids
        .extend(vec![3; streamed_indices.len()]);
    batches
        .filter_metadata
        .row_indices
        .extend(&UInt64Array::from(streamed_indices));

    batches
        .filter_metadata
        .filter_mask
        .extend(&BooleanArray::from(vec![true, false]));
    batches
        .filter_metadata
        .filter_mask
        .extend(&BooleanArray::from(vec![true]));
    batches
        .filter_metadata
        .filter_mask
        .extend(&BooleanArray::from(vec![false, true]));
    batches
        .filter_metadata
        .filter_mask
        .extend(&BooleanArray::from(vec![false]));
    batches
        .filter_metadata
        .filter_mask
        .extend(&BooleanArray::from(vec![false, false]));

    Ok(batches)
}

#[tokio::test]
async fn test_left_outer_join_filtered_mask() -> Result<()> {
    let mut joined_batches = build_joined_record_batches()?;
    let schema = joined_batches.joined_batches.schema();

    let output = joined_batches.concat_batches(&schema)?;
    let out_mask = joined_batches.filter_metadata.filter_mask.finish();
    let out_indices = joined_batches.filter_metadata.row_indices.finish();

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0]),
            &[0usize],
            &BooleanArray::from(vec![true]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![true, false, false, false, false, false, false, false])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0]),
            &[0usize],
            &BooleanArray::from(vec![false]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![false, false, false, false, false, false, false, false])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0, 0]),
            &[0usize; 2],
            &BooleanArray::from(vec![true, true]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![true, true, false, false, false, false, false, false])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0, 0, 0]),
            &[0usize; 3],
            &BooleanArray::from(vec![true, true, true]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![true, true, true, false, false, false, false, false])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0, 0, 0]),
            &[0usize; 3],
            &BooleanArray::from(vec![true, false, true]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![
            Some(true),
            None,
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false)
        ])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0, 0, 0]),
            &[0usize; 3],
            &BooleanArray::from(vec![false, false, true]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![
            None,
            None,
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false)
        ])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0, 0, 0]),
            &[0usize; 3],
            &BooleanArray::from(vec![false, true, true]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![
            None,
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false)
        ])
    );

    assert_eq!(
        get_corrected_filter_mask(
            Left,
            &UInt64Array::from(vec![0, 0, 0]),
            &[0usize; 3],
            &BooleanArray::from(vec![false, false, false]),
            output.num_rows()
        )
        .unwrap(),
        BooleanArray::from(vec![
            None,
            None,
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false)
        ])
    );

    let corrected_mask = get_corrected_filter_mask(
        Left,
        &out_indices,
        &joined_batches.filter_metadata.batch_ids,
        &out_mask,
        output.num_rows(),
    )
    .unwrap();

    assert_eq!(
        corrected_mask,
        BooleanArray::from(vec![
            Some(true),
            None,
            Some(true),
            None,
            Some(true),
            Some(false),
            None,
            Some(false)
        ])
    );

    let filtered_rb = filter_record_batch(&output, &corrected_mask)?;

    assert_snapshot!(batches_to_string(&[filtered_rb]), @r"
    +---+----+---+----+
    | a | b  | x | y  |
    +---+----+---+----+
    | 1 | 10 | 1 | 11 |
    | 1 | 11 | 1 | 12 |
    | 1 | 12 | 1 | 13 |
    +---+----+---+----+
    ");

    // output null rows

    let null_mask = arrow::compute::not(&corrected_mask)?;
    assert_eq!(
        null_mask,
        BooleanArray::from(vec![
            Some(false),
            None,
            Some(false),
            None,
            Some(false),
            Some(true),
            None,
            Some(true)
        ])
    );

    let null_joined_batch = filter_record_batch(&output, &null_mask)?;

    assert_snapshot!(batches_to_string(&[null_joined_batch]), @r"
    +---+----+---+----+
    | a | b  | x | y  |
    +---+----+---+----+
    | 1 | 13 | 1 | 12 |
    | 1 | 14 | 1 | 11 |
    +---+----+---+----+
    ");
    Ok(())
}

#[test]
fn test_partition_statistics() -> Result<()> {
    use crate::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion_common::stats::Precision;

    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![4, 5, 5]),
        ("c1", &vec![7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30]),
        ("b1", &vec![4, 5, 6]),
        ("c2", &vec![70, 80, 90]),
    );

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];

    // Test different join types to ensure partition_statistics works correctly for all
    let join_types = vec![
        (Inner, 6),     // left cols + right cols
        (Left, 6),      // left cols + right cols
        (Right, 6),     // left cols + right cols
        (Full, 6),      // left cols + right cols
        (LeftSemi, 3),  // only left cols
        (LeftAnti, 3),  // only left cols
        (RightSemi, 3), // only right cols
        (RightAnti, 3), // only right cols
    ];

    for (join_type, expected_cols) in join_types {
        let join_exec =
            join(Arc::clone(&left), Arc::clone(&right), on.clone(), join_type)?;

        // Test aggregate statistics (partition = None)
        // Should return meaningful statistics computed from both inputs
        let stats =
            StatisticsContext::new().compute(&join_exec, &StatisticsArgs::new())?;
        assert_eq!(
            stats.column_statistics.len(),
            expected_cols,
            "Aggregate stats column count failed for {join_type:?}"
        );
        // Verify that aggregate statistics have a meaningful num_rows (not Absent)
        assert!(
            stats.num_rows != Precision::Absent,
            "Aggregate stats should have meaningful num_rows for {join_type:?}, got {:?}",
            stats.num_rows
        );

        // Test partition-specific statistics (partition = Some(0))
        // The implementation correctly passes `partition` to children.
        // Since the child TestMemoryExec returns unknown stats for specific partitions,
        // the join output will also have Absent num_rows. This is expected behavior
        // as the statistics depend on what the children can provide.
        let partition_stats = StatisticsContext::new()
            .compute(&join_exec, &StatisticsArgs::new().with_partition(Some(0)))?;
        assert_eq!(
            partition_stats.column_statistics.len(),
            expected_cols,
            "Partition stats column count failed for {join_type:?}"
        );
        // When children return unknown stats, the join's partition stats will be Absent
        assert!(
            partition_stats.num_rows == Precision::Absent,
            "Partition stats should have Absent num_rows when children return unknown for {join_type:?}, got {:?}",
            partition_stats.num_rows
        );
    }

    Ok(())
}

fn build_batches(
    a: (&str, &[Vec<bool>]),
    b: (&str, &[Vec<i32>]),
    c: (&str, &[Vec<i32>]),
) -> (Vec<RecordBatch>, SchemaRef) {
    assert_eq!(a.1.len(), b.1.len());
    let mut batches = vec![];

    let schema = Arc::new(Schema::new(vec![
        Field::new(a.0, DataType::Boolean, false),
        Field::new(b.0, DataType::Int32, false),
        Field::new(c.0, DataType::Int32, false),
    ]));

    for i in 0..a.1.len() {
        batches.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(BooleanArray::from(a.1[i].clone())),
                    Arc::new(Int32Array::from(b.1[i].clone())),
                    Arc::new(Int32Array::from(c.1[i].clone())),
                ],
            )
            .unwrap(),
        );
    }
    let schema = batches[0].schema();
    (batches, schema)
}

fn build_batched_finish_barrier_table(
    a: (&str, &[Vec<bool>]),
    b: (&str, &[Vec<i32>]),
    c: (&str, &[Vec<i32>]),
) -> (Arc<BarrierExec>, Arc<TestMemoryExec>) {
    let (batches, schema) = build_batches(a, b, c);

    let memory_exec = TestMemoryExec::try_new_exec(
        std::slice::from_ref(&batches),
        Arc::clone(&schema),
        None,
    )
    .unwrap();

    let barrier_exec = Arc::new(
        BarrierExec::new(vec![batches], schema)
            .with_log(false)
            .without_start_barrier()
            .with_finish_barrier(),
    );

    (barrier_exec, memory_exec)
}

/// Concat and sort batches by all the columns to make sure we can compare them with different join
fn prepare_record_batches_for_cmp(
    schema: &SchemaRef,
    output: Vec<RecordBatch>,
) -> RecordBatch {
    let output_batch = arrow::compute::concat_batches(schema, &output)
        .expect("failed to concat batches");

    // Sort on all columns to make sure we have a deterministic order for the assertion
    let sort_columns = output_batch
        .columns()
        .iter()
        .map(|c| SortColumn {
            values: Arc::clone(c),
            options: None,
        })
        .collect::<Vec<_>>();

    let sorted_columns =
        arrow::compute::lexsort(&sort_columns, None).expect("failed to sort");

    RecordBatch::try_new(output_batch.schema(), sorted_columns)
        .expect("failed to create batch")
}

#[expect(clippy::too_many_arguments)]
async fn join_get_stream_and_get_expected(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    oracle_left: Arc<dyn ExecutionPlan>,
    oracle_right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
    filter: Option<JoinFilter>,
    batch_size: usize,
) -> Result<(SendableRecordBatchStream, RecordBatch)> {
    let sort_options = vec![SortOptions::default(); on.len()];
    let null_equality = NullEquality::NullEqualsNothing;
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::default().with_batch_size(batch_size)),
    );

    let expected_output = {
        let oracle = HashJoinExec::try_new(
            oracle_left,
            oracle_right,
            on.clone(),
            filter.clone(),
            &join_type,
            None,
            PartitionMode::Partitioned,
            null_equality,
            false,
        )?;

        let stream = oracle.execute(0, Arc::clone(&task_ctx))?;

        let batches = common::collect(stream).await?;

        prepare_record_batches_for_cmp(&oracle.schema(), batches)
    };

    let join = SortMergeJoinExec::try_new(
        left,
        right,
        on,
        filter,
        join_type,
        sort_options,
        null_equality,
    )?;

    let stream = join.execute(0, task_ctx)?;

    Ok((stream, expected_output))
}

fn generate_data_for_emit_early_test(
    batch_size: usize,
    number_of_batches: usize,
    join_type: JoinType,
) -> (
    Arc<BarrierExec>,
    Arc<BarrierExec>,
    Arc<TestMemoryExec>,
    Arc<TestMemoryExec>,
) {
    let number_of_rows_per_batch = number_of_batches * batch_size;
    // Prepare data
    let left_a1 = (0..number_of_rows_per_batch as i32)
        .chunks(batch_size)
        .into_iter()
        .map(|chunk| chunk.collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let left_b1 = (0..1000000)
        .filter(|item| {
            match join_type {
                LeftAnti | RightAnti => {
                    let remainder = item % (batch_size as i32);

                    // Make sure to have one that match and one that don't
                    remainder == 0 || remainder == 1
                }
                // Have at least 1 that is not matching
                _ => item % batch_size as i32 != 0,
            }
        })
        .take(number_of_rows_per_batch)
        .chunks(batch_size)
        .into_iter()
        .map(|chunk| chunk.collect::<Vec<_>>())
        .collect::<Vec<_>>();

    let left_bool_col1 = left_a1
        .clone()
        .into_iter()
        .map(|b| {
            b.into_iter()
                // Mostly true but have some false that not overlap with the right column
                .map(|a| a % (batch_size as i32) != (batch_size as i32) - 2)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    let (left, left_memory) = build_batched_finish_barrier_table(
        ("bool_col1", left_bool_col1.as_slice()),
        ("b1", left_b1.as_slice()),
        ("a1", left_a1.as_slice()),
    );

    let right_a2 = (0..number_of_rows_per_batch as i32)
        .map(|item| item * 11)
        .chunks(batch_size)
        .into_iter()
        .map(|chunk| chunk.collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let right_b1 = (0..1000000)
        .filter(|item| {
            match join_type {
                LeftAnti | RightAnti => {
                    let remainder = item % (batch_size as i32);

                    // Make sure to have one that match and one that don't
                    remainder == 1 || remainder == 2
                }
                // Have at least 1 that is not matching
                _ => item % batch_size as i32 != 1,
            }
        })
        .take(number_of_rows_per_batch)
        .chunks(batch_size)
        .into_iter()
        .map(|chunk| chunk.collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let right_bool_col2 = right_a2
        .clone()
        .into_iter()
        .map(|b| {
            b.into_iter()
                // Mostly true but have some false that not overlap with the left column
                .map(|a| a % (batch_size as i32) != (batch_size as i32) - 1)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    let (right, right_memory) = build_batched_finish_barrier_table(
        ("bool_col2", right_bool_col2.as_slice()),
        ("b1", right_b1.as_slice()),
        ("a2", right_a2.as_slice()),
    );

    (left, right, left_memory, right_memory)
}

#[tokio::test]
async fn test_should_emit_early_when_have_enough_data_to_emit() -> Result<()> {
    for with_filtering in [false, true] {
        let join_types = vec![
            Inner, Left, Right, RightSemi, Full, LeftSemi, LeftAnti, LeftMark, RightMark,
        ];
        const BATCH_SIZE: usize = 10;
        for join_type in join_types {
            for output_batch_size in [
                BATCH_SIZE / 3,
                BATCH_SIZE / 2,
                BATCH_SIZE,
                BATCH_SIZE * 2,
                BATCH_SIZE * 3,
            ] {
                // Make sure the number of batches is enough for all join type to emit some output
                let number_of_batches = if output_batch_size <= BATCH_SIZE {
                    100
                } else {
                    // Have enough batches
                    (output_batch_size * 100) / BATCH_SIZE
                };

                let (left, right, left_memory, right_memory) =
                    generate_data_for_emit_early_test(
                        BATCH_SIZE,
                        number_of_batches,
                        join_type,
                    );

                let on = vec![(
                    Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
                    Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
                )];

                let join_filter = if with_filtering {
                    let filter = JoinFilter::new(
                        Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("bool_col1", 0)),
                            Operator::And,
                            Arc::new(Column::new("bool_col2", 1)),
                        )),
                        vec![
                            ColumnIndex {
                                index: 0,
                                side: JoinSide::Left,
                            },
                            ColumnIndex {
                                index: 0,
                                side: JoinSide::Right,
                            },
                        ],
                        Arc::new(Schema::new(vec![
                            Field::new("bool_col1", DataType::Boolean, true),
                            Field::new("bool_col2", DataType::Boolean, true),
                        ])),
                    );
                    Some(filter)
                } else {
                    None
                };

                // select *
                // from t1
                // right join t2 on t1.b1 = t2.b1 and t1.bool_col1 AND t2.bool_col2
                let (mut output_stream, expected) = join_get_stream_and_get_expected(
                    Arc::clone(&left) as Arc<dyn ExecutionPlan>,
                    Arc::clone(&right) as Arc<dyn ExecutionPlan>,
                    left_memory as Arc<dyn ExecutionPlan>,
                    right_memory as Arc<dyn ExecutionPlan>,
                    on,
                    join_type,
                    join_filter,
                    output_batch_size,
                )
                .await?;

                let (output_batched, output_batches_after_finish) =
                  consume_stream_until_finish_barrier_reached(left, right, &mut output_stream).await.unwrap_or_else(|e| panic!("Failed to consume stream for join type: '{join_type}' and with filtering '{with_filtering}': {e:?}"));

                // It should emit more than that, but we are being generous
                // and to make sure the test pass for all
                const MINIMUM_OUTPUT_BATCHES: usize = 5;
                assert!(
                    MINIMUM_OUTPUT_BATCHES <= number_of_batches / 5,
                    "Make sure that the minimum output batches is realistic"
                );
                // Test to make sure that we are not waiting for input to be fully consumed to emit some output
                assert!(
                    output_batched.len() >= MINIMUM_OUTPUT_BATCHES,
                    "[Sort Merge Join {join_type}] Stream must have at least emit {} batches, but only got {} batches",
                    MINIMUM_OUTPUT_BATCHES,
                    output_batched.len()
                );

                // Just sanity test to make sure we are still producing valid output
                {
                    let output = [output_batched, output_batches_after_finish].concat();
                    let actual_prepared =
                        prepare_record_batches_for_cmp(&expected.schema(), output);

                    assert_eq!(actual_prepared.columns(), expected.columns());
                }
            }
        }
    }
    Ok(())
}

/// Polls the stream until both barriers are reached,
/// collecting the emitted batches along the way.
///
/// If the stream is pending for too long (5s) without emitting any batches,
/// it panics to avoid hanging the test indefinitely.
///
/// Note: The left and right BarrierExec might be the input of the output stream
async fn consume_stream_until_finish_barrier_reached(
    left: Arc<BarrierExec>,
    right: Arc<BarrierExec>,
    output_stream: &mut SendableRecordBatchStream,
) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let mut switch_to_finish_barrier = false;
    let mut output_batched = vec![];
    let mut after_finish_barrier_reached = vec![];
    let mut background_task = JoinSet::new();

    let mut start_time_since_last_ready = Instant::now();
    loop {
        let next_item = output_stream.next();

        // Manual polling
        let poll_output = futures::poll!(next_item);

        // Wake up the stream to make sure it makes progress
        tokio::task::yield_now().await;

        match poll_output {
            Poll::Ready(Some(Ok(batch))) => {
                if batch.num_rows() == 0 {
                    return internal_err!("join stream should not emit empty batch");
                }
                if switch_to_finish_barrier {
                    after_finish_barrier_reached.push(batch);
                } else {
                    output_batched.push(batch);
                }
                start_time_since_last_ready = Instant::now();
            }
            Poll::Ready(Some(Err(e))) => return Err(e),
            Poll::Ready(None) if !switch_to_finish_barrier => {
                unreachable!("Stream should not end before manually finishing it")
            }
            Poll::Ready(None) => {
                break;
            }
            Poll::Pending => {
                if right.is_finish_barrier_reached()
                    && left.is_finish_barrier_reached()
                    && !switch_to_finish_barrier
                {
                    switch_to_finish_barrier = true;

                    let right = Arc::clone(&right);
                    background_task.spawn(async move {
                        right.wait_finish().await;
                    });
                    let left = Arc::clone(&left);
                    background_task.spawn(async move {
                        left.wait_finish().await;
                    });
                }

                // Make sure the test doesn't run forever
                if start_time_since_last_ready.elapsed() > Duration::from_secs(5) {
                    return internal_err!(
                        "Stream should have emitted data by now, but it's still pending. Output batches so far: {}",
                        output_batched.len()
                    );
                }
            }
        }
    }

    Ok((output_batched, after_finish_barrier_reached))
}

/// Exercises the multi-source interleave path in `buffered_rows`.
///
/// When the right (buffered) side is split into many small batches with unique
/// keys, a single `freeze_streamed()` call references multiple `BufferedBatch`es.
/// This forces the `interleave` kernel instead of the single-source `take` path.
/// Without this test, the interleave path has zero coverage from unit tests
/// (fuzz tests use ~100 unique keys across 1000 rows, so all keys fit in one
/// buffered batch).
#[tokio::test]
async fn join_filtered_with_multiple_buffered_batches() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("val_l", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("val_r", DataType::Int32, false),
    ]));

    // Left: single batch, keys 1..=6
    let left_batch = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60])),
        ],
    )?;
    let left = build_table_from_batches(vec![left_batch]);

    // Right: one row per batch so each key lives in a separate BufferedBatch
    let right_batches: Vec<RecordBatch> = (1..=6)
        .map(|k| {
            RecordBatch::try_new(
                Arc::clone(&right_schema),
                vec![
                    Arc::new(Int32Array::from(vec![k])),
                    Arc::new(Int32Array::from(vec![k * 100])),
                ],
            )
            .unwrap()
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("key", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("key", &right.schema())?) as _,
    )];

    // Filter: val_l + val_r < 350 — passes for keys 1-3, fails for 4-6
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("val_l", 0)),
                Operator::Plus,
                Arc::new(Column::new("val_r", 1)),
            )),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(350)))),
        )),
        vec![
            ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 1,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("val_l", DataType::Int32, true),
            Field::new("val_r", DataType::Int32, true),
        ])),
    );

    // Inner: only rows passing the filter
    let (_, batches) = join_collect_with_filter(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        filter.clone(),
        Inner,
    )
    .await?;
    let result = batches_to_sort_string(&batches);
    assert_snapshot!(result, @r"
    +-----+-------+-----+-------+
    | key | val_l | key | val_r |
    +-----+-------+-----+-------+
    | 1   | 10    | 1   | 100   |
    | 2   | 20    | 2   | 200   |
    | 3   | 30    | 3   | 300   |
    +-----+-------+-----+-------+
    ");

    // Left: unmatched left rows get null right columns
    let (_, batches) = join_collect_with_filter(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        filter.clone(),
        Left,
    )
    .await?;
    let result = batches_to_sort_string(&batches);
    assert_snapshot!(result, @r"
    +-----+-------+-----+-------+
    | key | val_l | key | val_r |
    +-----+-------+-----+-------+
    | 1   | 10    | 1   | 100   |
    | 2   | 20    | 2   | 200   |
    | 3   | 30    | 3   | 300   |
    | 4   | 40    |     |       |
    | 5   | 50    |     |       |
    | 6   | 60    |     |       |
    +-----+-------+-----+-------+
    ");

    // Full: unmatched rows on both sides get null columns
    let (_, batches) = join_collect_with_filter(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        filter.clone(),
        Full,
    )
    .await?;
    let result = batches_to_sort_string(&batches);
    assert_snapshot!(result, @r"
    +-----+-------+-----+-------+
    | key | val_l | key | val_r |
    +-----+-------+-----+-------+
    |     |       | 4   | 400   |
    |     |       | 5   | 500   |
    |     |       | 6   | 600   |
    | 1   | 10    | 1   | 100   |
    | 2   | 20    | 2   | 200   |
    | 3   | 30    | 3   | 300   |
    | 4   | 40    |     |       |
    | 5   | 50    |     |       |
    | 6   | 60    |     |       |
    +-----+-------+-----+-------+
    ");

    Ok(())
}

/// A single key group spanning many buffered batches, re-scanned once per
/// streamed row.
///
/// `pair_streamed_row_with_group` walks the group from buffered batch 0 for
/// *every* streamed row (`scanning_reset`), and freezes whenever `batch_size`
/// pairs have accumulated -- which happens mid-scan when `batch_size` is not a
/// multiple of the group size. So one `freeze_streamed()` can see chunks whose
/// `buffered_batch_idx` wraps (`.. 4, 5, 0, 1 ..`) or never reaches 0 at all,
/// rather than a single ascending run. `buffered_rows` maps those
/// indices to `interleave` source slots, so it must not assume either.
///
/// 6 one-row buffered batches x 2 streamed rows at `batch_size` 5 produces
/// freezes covering batches `[0,1,2,3,4]`, `[5,0,1,2,3]` (wrapped) and
/// `[4,5]` (no zero).
#[tokio::test]
async fn join_with_group_spanning_batches_rescanned_per_streamed_row() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("val_l", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("val_r", DataType::Int32, false),
    ]));

    // Two streamed rows sharing one key, so the buffered group is scanned twice.
    let left = build_table_from_batches(vec![RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 1])),
            Arc::new(Int32Array::from(vec![10, 20])),
        ],
    )?]);

    // One row per batch, all the same key: the group spans all 6 batches.
    let right_batches: Vec<RecordBatch> = (1..=6)
        .map(|i| {
            RecordBatch::try_new(
                Arc::clone(&right_schema),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(Int32Array::from(vec![i * 100])),
                ],
            )
            .unwrap()
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("key", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("key", &right.schema())?) as _,
    )];

    // 5 does not divide the 6-row group, so freezes land mid-scan.
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(5)),
    );
    let join = join(left, right, on, Inner)?;
    let batches = common::collect(join.execute(0, task_ctx)?).await?;

    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +-----+-------+-----+-------+
    | key | val_l | key | val_r |
    +-----+-------+-----+-------+
    | 1   | 10    | 1   | 100   |
    | 1   | 10    | 1   | 200   |
    | 1   | 10    | 1   | 300   |
    | 1   | 10    | 1   | 400   |
    | 1   | 10    | 1   | 500   |
    | 1   | 10    | 1   | 600   |
    | 1   | 20    | 1   | 100   |
    | 1   | 20    | 1   | 200   |
    | 1   | 20    | 1   | 300   |
    | 1   | 20    | 1   | 400   |
    | 1   | 20    | 1   | 500   |
    | 1   | 20    | 1   | 600   |
    +-----+-------+-----+-------+
    ");

    Ok(())
}

/// A streamed row is paired with its buffered key group in runs, each ending where its
/// buffered batch ends or where the output batch fills. The test above uses one-row buffered
/// batches, so its runs have one row. Here the group of key 1 spans buffered batches of 3, 2
/// and 1 rows and the batch size is 4, so runs of several rows are cut both ways. Every pair
/// must come out once, in the order of the buffered rows.
#[tokio::test]
async fn join_inner_group_spans_buffered_and_output_batches() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 1, 2]),
        ("b1", &vec![0, 0, 0]),
        ("c1", &vec![10, 11, 20]),
    );
    let right = build_table_from_batches(vec![
        build_table_i32(
            ("a2", &vec![1, 1, 1]),
            ("b2", &vec![0, 0, 0]),
            ("c2", &vec![100, 101, 102]),
        ),
        build_table_i32(
            ("a2", &vec![1, 1]),
            ("b2", &vec![0, 0]),
            ("c2", &vec![103, 104]),
        ),
        build_table_i32(
            ("a2", &vec![1, 2]),
            ("b2", &vec![0, 0]),
            ("c2", &vec![105, 200]),
        ),
    ]);
    let on = vec![(
        Arc::new(Column::new_with_schema("a1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a2", &right.schema())?) as _,
    )];
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(4)),
    );
    let stream = join(left, right, on, Inner)?.execute(0, task_ctx)?;
    let batches = common::collect(stream).await?;

    assert!(batches.iter().all(|batch| batch.num_rows() <= 4));
    // The output order is important as SMJ preserves sortedness
    assert_snapshot!(batches_to_string(&batches), @r"
    +----+----+----+----+----+-----+
    | a1 | b1 | c1 | a2 | b2 | c2  |
    +----+----+----+----+----+-----+
    | 1  | 0  | 10 | 1  | 0  | 100 |
    | 1  | 0  | 10 | 1  | 0  | 101 |
    | 1  | 0  | 10 | 1  | 0  | 102 |
    | 1  | 0  | 10 | 1  | 0  | 103 |
    | 1  | 0  | 10 | 1  | 0  | 104 |
    | 1  | 0  | 10 | 1  | 0  | 105 |
    | 1  | 0  | 11 | 1  | 0  | 100 |
    | 1  | 0  | 11 | 1  | 0  | 101 |
    | 1  | 0  | 11 | 1  | 0  | 102 |
    | 1  | 0  | 11 | 1  | 0  | 103 |
    | 1  | 0  | 11 | 1  | 0  | 104 |
    | 1  | 0  | 11 | 1  | 0  | 105 |
    | 2  | 0  | 20 | 2  | 0  | 200 |
    +----+----+----+----+----+-----+
    ");
    Ok(())
}

/// A wrapped multi-source freeze that also carries a null buffered index.
///
/// `buffered_rows` has two independent offsets in play on the
/// interleave path: `batch_idx - min_batch_idx` addresses the source table,
/// and `+ source_offset` shifts past the null sentinel that occupies
/// `interleave` slot 0. Only their combination is interesting, and the two
/// halves are awkward to get into the same freeze: `freeze_dequeuing_buffered`
/// freezes before popping consumed batches, so a null-joined streamed row
/// normally lands in its own single-source freeze.
///
/// The one shape that combines them puts the unmatched streamed row *before*
/// a key group spanning several batches, with two streamed rows matching that
/// group so the scan wraps:
///
///   chunk sequence [0, 1, 2, 0, 1, 2], chunk 0 carrying the null
///
/// Streamed key 5 finds no buffered match, so `null_join_streamed_row` appends
/// a null pair at scan position 0; the two streamed 10s then each re-walk
/// batches 0..2 (`scanning_reset`), wrapping inside the same freeze.
#[tokio::test]
async fn join_wrapped_multi_source_freeze_with_null_buffered_index() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("val_l", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("val_r", DataType::Int32, false),
    ]));

    // Key 5 has no buffered match; the two 10s share one group.
    let left = build_table_from_batches(vec![RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![5, 10, 10])),
            Arc::new(Int32Array::from(vec![50, 101, 102])),
        ],
    )?]);

    // One row per batch, all key 10: the group spans all three batches.
    let right_batches: Vec<RecordBatch> = [1000, 2000, 3000]
        .into_iter()
        .map(|v| {
            RecordBatch::try_new(
                Arc::clone(&right_schema),
                vec![
                    Arc::new(Int32Array::from(vec![10])),
                    Arc::new(Int32Array::from(vec![v])),
                ],
            )
            .unwrap()
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("key", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("key", &right.schema())?) as _,
    )];

    let (_, batches) = join_collect(left, right, on, Left).await?;

    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +-----+-------+-----+-------+
    | key | val_l | key | val_r |
    +-----+-------+-----+-------+
    | 10  | 101   | 10  | 1000  |
    | 10  | 101   | 10  | 2000  |
    | 10  | 101   | 10  | 3000  |
    | 10  | 102   | 10  | 1000  |
    | 10  | 102   | 10  | 2000  |
    | 10  | 102   | 10  | 3000  |
    | 5   | 50    |     |       |
    +-----+-------+-----+-------+
    ");

    Ok(())
}

/// Returns the column names on the schema
fn columns(schema: &Schema) -> Vec<String> {
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

// Floating-point key groups must compare consistently within and across batches.
#[rstest::rstest]
#[tokio::test]
async fn join_float_key_batch_boundaries(
    #[values(DataType::Float16, DataType::Float32, DataType::Float64)] key_type: DataType,
    #[values(LeftMark, RightMark, LeftSemi, RightSemi, LeftAnti, RightAnti)]
    join_type: JoinType,
    #[values(NullEquality::NullEqualsNothing, NullEquality::NullEqualsNull)]
    null_equality: NullEquality,
    #[values(false, true)] descending: bool,
    #[values(1, 2)] input_batch_size: usize,
) -> Result<()> {
    let keys = |unmatched_key| {
        arrow::compute::cast(
            &arrow::array::Float64Array::from(vec![
                None,
                Some(f64::NEG_INFINITY),
                Some(-0.0),
                Some(0.0),
                Some(unmatched_key),
                Some(f64::INFINITY),
                Some(f64::NAN),
                Some(f64::NAN),
                Some(f64::NAN),
            ]),
            &key_type,
        )
    };
    assert_key_batch_boundaries(
        keys(1.0)?,
        keys(2.0)?,
        join_type,
        null_equality,
        descending,
        input_batch_size,
    )
    .await
}

// Key types `compare_join_arrays` did not support (#26003) must also compare
// across batches.
#[rstest::rstest]
#[tokio::test]
async fn join_key_type_batch_boundaries(
    #[values(
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        DataType::Decimal256(40, 2),
        DataType::Time32(arrow::datatypes::TimeUnit::Second),
        DataType::Time64(arrow::datatypes::TimeUnit::Nanosecond)
    )]
    key_type: DataType,
    #[values(LeftMark, RightMark, LeftSemi, RightSemi, LeftAnti, RightAnti)]
    join_type: JoinType,
    #[values(NullEquality::NullEqualsNothing, NullEquality::NullEqualsNull)]
    null_equality: NullEquality,
    #[values(false, true)] descending: bool,
    #[values(1, 2)] input_batch_size: usize,
) -> Result<()> {
    // Single-digit keys so Utf8 dictionary values sort like the integers.
    let keys = |unmatched_key| -> Result<ArrayRef> {
        let keys = arrow::array::Int64Array::from(vec![
            None,
            Some(1),
            Some(2),
            Some(3),
            Some(unmatched_key),
            Some(6),
            Some(7),
            Some(7),
            Some(7),
        ]);
        // Int64 cannot be cast to Time32 directly.
        let keys = match key_type {
            DataType::Time32(_) => arrow::compute::cast(&keys, &DataType::Int32)?,
            _ => Arc::new(keys),
        };
        Ok(arrow::compute::cast(&keys, &key_type)?)
    };
    assert_key_batch_boundaries(
        keys(4)?,
        keys(5)?,
        join_type,
        null_equality,
        descending,
        input_batch_size,
    )
    .await
}

/// Joins two inputs of nine ascending keys split into `input_batch_size`-row
/// batches. Row 0 must be null, row 4 must differ between the sides, and all
/// remaining rows must match.
async fn assert_key_batch_boundaries(
    left_keys: ArrayRef,
    right_keys: ArrayRef,
    join_type: JoinType,
    null_equality: NullEquality,
    descending: bool,
    input_batch_size: usize,
) -> Result<()> {
    let key_type = left_keys.data_type().clone();
    let input = |mut keys: ArrayRef| -> Result<Arc<dyn ExecutionPlan>> {
        let mut ids: Vec<i32> = (0..keys.len() as i32).collect();
        if descending {
            ids.reverse();
            keys = arrow::compute::take(
                &keys,
                &arrow::array::UInt32Array::from_iter_values(
                    (0..keys.len() as u32).rev(),
                ),
                None,
            )?;
        }
        let batch = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
            ("key", keys),
        ])?;
        Ok(build_table_from_batches(
            (0..batch.num_rows())
                .step_by(input_batch_size)
                .map(|offset| {
                    batch.slice(offset, input_batch_size.min(batch.num_rows() - offset))
                })
                .collect(),
        ))
    };
    let on: JoinOn = vec![(
        Arc::new(Column::new("key", 1)),
        Arc::new(Column::new("key", 1)),
    )];
    let (_, output) = join_collect_with_options(
        input(left_keys)?,
        input(right_keys)?,
        on,
        join_type,
        vec![SortOptions {
            descending,
            nulls_first: !descending,
        }],
        null_equality,
    )
    .await?;

    let is_mark = matches!(join_type, LeftMark | RightMark);
    let is_anti = matches!(join_type, LeftAnti | RightAnti);
    let mut expected: Vec<_> = (0..9)
        .map(|id| {
            let matched =
                id != 4 && (id != 0 || null_equality == NullEquality::NullEqualsNull);
            (id, matched)
        })
        .filter(|(_, matched)| is_mark || *matched != is_anti)
        .collect();
    if descending {
        expected.reverse();
    }
    let mut ids = vec![];
    let mut marks = vec![];
    for batch in output {
        assert_eq!(batch.schema().field(1).data_type(), &key_type);
        ids.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
        );
        if is_mark {
            marks.extend(
                batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .iter(),
            );
        }
    }
    assert_eq!(ids, expected.iter().map(|(id, _)| *id).collect::<Vec<_>>());
    if is_mark {
        assert_eq!(
            marks,
            expected
                .iter()
                .map(|(_, matched)| Some(*matched))
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

// ==================== BitwiseSortMergeJoinStream direct tests ====================
//
// These tests construct a BitwiseSortMergeJoinStream directly (bypassing exec)
// to exercise waiting on inputs and spill edge cases using PendingStream.

/// Create test memory/spill resources for stream-level tests.
fn test_stream_resources(
    inner_schema: SchemaRef,
    metrics: &ExecutionPlanMetricsSet,
) -> (
    MemoryReservation,
    SpillManager,
    Arc<datafusion_execution::runtime_env::RuntimeEnv>,
) {
    let ctx = TaskContext::default();
    let runtime_env = ctx.runtime_env();
    let reservation = MemoryConsumer::new("test").register(ctx.memory_pool());
    let spill_manager = SpillManager::new(
        Arc::clone(&runtime_env),
        SpillMetrics::new(metrics, 0),
        inner_schema,
    );
    (reservation, spill_manager, runtime_env)
}

/// A RecordBatch stream that yields Poll::Pending once before delivering
/// each batch at a specified index. This simulates the behavior of
/// repartitioned tokio::sync::mpsc channels where data isn't immediately
/// available.
struct PendingStream {
    batches: Vec<RecordBatch>,
    index: usize,
    /// If pending_before[i] is true, yield Pending once before delivering
    /// the batch at index i.
    pending_before: Vec<bool>,
    /// True if we've already yielded Pending for the current index.
    yielded_pending: bool,
    schema: SchemaRef,
}

impl PendingStream {
    fn new(batches: Vec<RecordBatch>, pending_before: Vec<bool>) -> Self {
        assert_eq!(batches.len(), pending_before.len());
        let schema = batches[0].schema();
        Self {
            batches,
            index: 0,
            pending_before,
            yielded_pending: false,
            schema,
        }
    }
}

impl Stream for PendingStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.index >= self.batches.len() {
            return Poll::Ready(None);
        }
        if self.pending_before[self.index] && !self.yielded_pending {
            self.yielded_pending = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.yielded_pending = false;
        let batch = self.batches[self.index].clone();
        self.index += 1;
        Poll::Ready(Some(Ok(batch)))
    }
}

impl RecordBatchStream for PendingStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Helper: collect all output from a BitwiseSortMergeJoinStream.
async fn collect_stream(stream: SendableRecordBatchStream) -> Result<Vec<RecordBatch>> {
    common::collect(stream).await
}

#[rstest::rstest]
#[case::empty_inner(true, false)]
#[case::matching_key(false, false)]
#[case::matching_key_with_filter(false, true)]
#[tokio::test]
async fn bitwise_emits_completed_batches_before_pending_outer(
    #[values(LeftMark, RightMark)] join_type: JoinType,
    #[case] empty_inner: bool,
    #[case] with_filter: bool,
) -> Result<()> {
    let outer_batches = vec![
        build_table_i32(
            ("id", &vec![0, 1]),
            ("key", &vec![1, 1]),
            ("value", &vec![10, 20]),
        ),
        build_table_i32(
            ("id", &vec![2, 3]),
            ("key", &vec![1, 1]),
            ("value", &vec![10, 20]),
        ),
    ];
    let inner_batch = if empty_inner {
        RecordBatch::new_empty(outer_batches[0].schema())
    } else {
        build_table_i32(("id", &vec![0]), ("key", &vec![1]), ("value", &vec![10]))
    };
    let outer = Box::pin(PendingStream::new(outer_batches.clone(), vec![false, true]));
    let inner = Box::pin(PendingStream::new(vec![inner_batch], vec![false]));
    let filter = with_filter.then(|| {
        JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("left_value", 0)),
                Operator::Eq,
                Arc::new(Column::new("right_value", 1)),
            )),
            vec![
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Right,
                },
            ],
            Arc::new(Schema::new(vec![
                Field::new("left_value", DataType::Int32, false),
                Field::new("right_value", DataType::Int32, false),
            ])),
        )
    });
    let mut fields = outer.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("mark", DataType::Boolean, false)));
    let schema = Arc::new(Schema::new(fields));
    let metrics = ExecutionPlanMetricsSet::new();
    let (reservation, spill_manager, runtime_env) =
        test_stream_resources(inner.schema(), &metrics);
    let mut stream = BitwiseSortMergeJoinStream::try_new(
        Arc::clone(&schema),
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
        None,
        outer,
        inner,
        vec![Arc::new(Column::new("key", 1))],
        vec![Arc::new(Column::new("key", 1))],
        filter,
        join_type,
        2,
        0,
        &metrics,
        reservation,
        spill_manager,
        runtime_env,
    )?;

    // The first outer batch already fills an output batch. Do not wait for the next
    // outer batch, even when draining unmatched rows or continuing the same key group.
    let first = match futures::poll!(stream.next()) {
        Poll::Ready(Some(batch)) => batch?,
        other => panic!("Completed output must precede pending outer input: {other:?}"),
    };
    let mut output = vec![first];
    output.extend(collect_stream(stream).await?);

    let expected = outer_batches
        .iter()
        .map(|batch| {
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(BooleanArray::from(vec![
                !empty_inner,
                !empty_inner && !with_filter,
            ])));
            RecordBatch::try_new(Arc::clone(&schema), columns)
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(
        arrow::compute::concat_batches(&schema, &output)?,
        arrow::compute::concat_batches(&schema, &expected)?,
    );
    Ok(())
}

// ==================== join_time metric tests ====================
//
// These verify that `join_time` measures only the join's own work: waiting
// for either child input or for the consumer to take an emitted batch must
// not be counted.

/// Stream that sleeps `delay` before yielding each batch, to simulate a
/// slow input.
fn delayed_stream(
    batches: Vec<RecordBatch>,
    delay: Duration,
) -> SendableRecordBatchStream {
    let schema = batches[0].schema();
    Box::pin(crate::stream::RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter(batches.into_iter().map(Ok)).then(move |item| async move {
            tokio::time::sleep(delay).await;
            item
        }),
    ))
}

/// Three 2-row batches with unique matching keys.
fn join_time_batches() -> Vec<RecordBatch> {
    vec![
        build_table_i32(
            ("a1", &vec![0, 1]),
            ("b1", &vec![1, 2]),
            ("c1", &vec![7, 8]),
        ),
        build_table_i32(
            ("a1", &vec![2, 3]),
            ("b1", &vec![3, 4]),
            ("c1", &vec![7, 8]),
        ),
        build_table_i32(
            ("a1", &vec![4, 5]),
            ("b1", &vec![5, 6]),
            ("c1", &vec![7, 8]),
        ),
    ]
}

/// Build a no-filter LeftSemi bitwise stream over the given input streams.
/// The small batch size makes each outer batch surface as its own output
/// batch, so a slow consumer test sees multiple emits.
fn join_time_test_join(
    outer: SendableRecordBatchStream,
    inner: SendableRecordBatchStream,
) -> (SendableRecordBatchStream, ExecutionPlanMetricsSet) {
    let metrics = ExecutionPlanMetricsSet::new();
    let outer_schema = outer.schema();
    let (reservation, spill_manager, runtime_env) =
        test_stream_resources(inner.schema(), &metrics);
    let stream = BitwiseSortMergeJoinStream::try_new(
        outer_schema,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
        None,
        outer,
        inner,
        vec![Arc::new(Column::new("b1", 1)) as PhysicalExprRef],
        vec![Arc::new(Column::new("b1", 1)) as PhysicalExprRef],
        None,
        LeftSemi,
        2,
        0,
        &metrics,
        reservation,
        spill_manager,
        runtime_env,
    )
    .unwrap();
    (stream, metrics)
}

fn join_time_of(metrics: &ExecutionPlanMetricsSet) -> Duration {
    Duration::from_nanos(
        metrics
            .clone_inner()
            .sum_by_name("join_time")
            .map(|m| m.as_usize())
            .unwrap_or(0) as u64,
    )
}

/// Run a join with the given injected `delay`, retrying with 4x the delay
/// (up to 3 attempts) when `join_time < delay` fails.
///
/// This de-flakes the check without masking real bugs: a genuine exclusion
/// bug makes `join_time` absorb the injected waits, so it scales with the
/// delay and fails at every escalation level. Only a fixed-size disturbance
/// (e.g. the OS preempting the test thread while the join_time clock is
/// running) is filtered out, since it cannot grow 4x with the delay.
///
/// `run` returns `(join_time, wall)` for one join execution. Deterministic
/// invariants (row counts, wall-time lower bounds) stay as asserts inside
/// `run` — deliberately: a panic there fails the test immediately without
/// retrying, since those cannot flake and escalation would only mask a real
/// bug. Likewise `Err` from `run` (join execution failure) propagates
/// immediately. Only the preemption-sensitive `join_time` check is retried.
async fn check_join_time_excluded<F, Fut>(mut run: F) -> Result<()>
where
    F: FnMut(Duration) -> Fut,
    Fut: Future<Output = Result<(Duration, Duration)>>,
{
    let mut delay = Duration::from_millis(50);
    for attempt in 0..3 {
        let (join_time, wall) = run(delay).await?;
        if join_time < delay {
            return Ok(());
        }
        assert!(
            attempt < 2,
            "join_time ({join_time:?}) should be well below the injected \
             delay ({delay:?}) even after escalating retries; wall {wall:?}"
        );
        delay *= 4;
    }
    unreachable!()
}

/// join_time must not include time spent waiting for the outer input.
#[tokio::test]
async fn join_time_excludes_outer_input_wait() -> Result<()> {
    check_join_time_excluded(|delay| async move {
        let outer = delayed_stream(join_time_batches(), delay);
        let inner = delayed_stream(join_time_batches(), Duration::ZERO);
        let (stream, metrics) = join_time_test_join(outer, inner);

        let start = Instant::now();
        let batches = collect_stream(stream).await?;
        let wall = start.elapsed();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 6, "all outer rows should match");
        assert!(
            wall >= delay * 3,
            "outer delays should dominate wall time, got {wall:?}"
        );
        Ok((join_time_of(&metrics), wall))
    })
    .await
}

/// join_time must not include time spent waiting for the inner input.
#[tokio::test]
async fn join_time_excludes_inner_input_wait() -> Result<()> {
    check_join_time_excluded(|delay| async move {
        let outer = delayed_stream(join_time_batches(), Duration::ZERO);
        let inner = delayed_stream(join_time_batches(), delay);
        let (stream, metrics) = join_time_test_join(outer, inner);

        let start = Instant::now();
        let batches = collect_stream(stream).await?;
        let wall = start.elapsed();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 6, "all outer rows should match");
        assert!(
            wall >= delay * 3,
            "inner delays should dominate wall time, got {wall:?}"
        );
        Ok((join_time_of(&metrics), wall))
    })
    .await
}

/// join_time must not include time the consumer spends holding an emitted
/// batch (the generator is suspended inside `emitter.emit` meanwhile).
#[tokio::test]
async fn join_time_excludes_consumer_wait() -> Result<()> {
    check_join_time_excluded(|delay| async move {
        let outer = delayed_stream(join_time_batches(), Duration::ZERO);
        let inner = delayed_stream(join_time_batches(), Duration::ZERO);
        let (mut stream, metrics) = join_time_test_join(outer, inner);

        let start = Instant::now();
        let mut output_batches = 0u32;
        while let Some(batch) = stream.next().await {
            batch?;
            output_batches += 1;
            // Simulate a slow consumer between emitted batches.
            tokio::time::sleep(delay).await;
        }
        let wall = start.elapsed();

        assert!(
            output_batches >= 3,
            "expected multiple emitted batches, got {output_batches}"
        );
        assert!(
            wall >= delay * output_batches,
            "consumer delays should dominate wall time, got {wall:?}"
        );
        Ok((join_time_of(&metrics), wall))
    })
    .await
}

/// Three 2-row batches with unique matching keys, right-side column names.
fn join_time_batches_right() -> Vec<RecordBatch> {
    vec![
        build_table_i32(
            ("a2", &vec![0, 1]),
            ("b2", &vec![1, 2]),
            ("c2", &vec![7, 8]),
        ),
        build_table_i32(
            ("a2", &vec![2, 3]),
            ("b2", &vec![3, 4]),
            ("c2", &vec![7, 8]),
        ),
        build_table_i32(
            ("a2", &vec![4, 5]),
            ("b2", &vec![5, 6]),
            ("c2", &vec![7, 8]),
        ),
    ]
}

/// Build a no-filter Inner materializing join over the given input streams.
/// The small batch size makes the output surface as multiple batches, so a
/// slow consumer test sees multiple emits.
fn materializing_join_time_test_join(
    streamed: SendableRecordBatchStream,
    buffered: SendableRecordBatchStream,
) -> (SendableRecordBatchStream, ExecutionPlanMetricsSet) {
    use crate::joins::sort_merge_join::materializing_stream::MaterializingSortMergeJoinStream;
    use crate::joins::sort_merge_join::metrics::SortMergeJoinMetrics;

    let metrics = ExecutionPlanMetricsSet::new();
    let out_schema = Arc::new(Schema::new(
        streamed
            .schema()
            .fields()
            .iter()
            .chain(buffered.schema().fields().iter())
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>(),
    ));
    let (reservation, spill_manager, runtime_env) =
        test_stream_resources(buffered.schema(), &metrics);
    let stream = MaterializingSortMergeJoinStream::try_new(
        out_schema,
        (0..streamed.schema().fields().len()).collect(),
        (0..buffered.schema().fields().len()).collect(),
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
        streamed,
        buffered,
        vec![Arc::new(Column::new("b1", 1)) as _],
        vec![Arc::new(Column::new("b2", 1)) as _],
        None,
        Inner,
        2,
        SortMergeJoinMetrics::new(0, &metrics),
        reservation,
        spill_manager,
        runtime_env,
    )
    .unwrap();
    (stream, metrics)
}

/// join_time must not include time spent waiting for the streamed input.
#[tokio::test]
async fn materializing_join_time_excludes_streamed_input_wait() -> Result<()> {
    check_join_time_excluded(|delay| async move {
        let streamed = delayed_stream(join_time_batches(), delay);
        let buffered = delayed_stream(join_time_batches_right(), Duration::ZERO);
        let (stream, metrics) = materializing_join_time_test_join(streamed, buffered);

        let start = Instant::now();
        let batches = collect_stream(stream).await?;
        let wall = start.elapsed();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 6, "all rows should match");
        assert!(
            wall >= delay * 3,
            "streamed delays should dominate wall time, got {wall:?}"
        );
        Ok((join_time_of(&metrics), wall))
    })
    .await
}

/// join_time must not include time spent waiting for the buffered input.
#[tokio::test]
async fn materializing_join_time_excludes_buffered_input_wait() -> Result<()> {
    check_join_time_excluded(|delay| async move {
        let streamed = delayed_stream(join_time_batches(), Duration::ZERO);
        let buffered = delayed_stream(join_time_batches_right(), delay);
        let (stream, metrics) = materializing_join_time_test_join(streamed, buffered);

        let start = Instant::now();
        let batches = collect_stream(stream).await?;
        let wall = start.elapsed();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 6, "all rows should match");
        assert!(
            wall >= delay * 3,
            "buffered delays should dominate wall time, got {wall:?}"
        );
        Ok((join_time_of(&metrics), wall))
    })
    .await
}

/// join_time must not include time the consumer spends holding an emitted
/// batch (the generator is suspended inside `emitter.emit` meanwhile).
#[tokio::test]
async fn materializing_join_time_excludes_consumer_wait() -> Result<()> {
    check_join_time_excluded(|delay| async move {
        let streamed = delayed_stream(join_time_batches(), Duration::ZERO);
        let buffered = delayed_stream(join_time_batches_right(), Duration::ZERO);
        let (mut stream, metrics) = materializing_join_time_test_join(streamed, buffered);

        let start = Instant::now();
        let mut output_batches = 0u32;
        while let Some(batch) = stream.next().await {
            batch?;
            output_batches += 1;
            // Simulate a slow consumer between emitted batches.
            tokio::time::sleep(delay).await;
        }
        let wall = start.elapsed();

        assert!(
            output_batches >= 3,
            "expected multiple emitted batches, got {output_batches}"
        );
        assert!(
            wall >= delay * output_batches,
            "consumer delays should dominate wall time, got {wall:?}"
        );
        Ok((join_time_of(&metrics), wall))
    })
    .await
}

/// An inner key group spanning multiple inner batches must survive the inner
/// input returning Pending mid-way: inner rows delivered before the Pending
/// still take part in the filter evaluation.
///
/// Setup:
/// - Inner: 3 single-row batches, all with key=1, filter values c2=[10, 20, 30]
/// - Outer: 1 row, key=1, filter value c1=10
/// - Filter: c1 == c2 (only first inner row c2=10 matches)
/// - Pending injected before 3rd inner batch
///
/// Expected: outer row emitted (match via c2=10)
#[tokio::test]
async fn filter_buffer_pending_loses_inner_rows() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c1", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c2", DataType::Int32, false),
    ]));

    // Outer: 1 row, key=1, c1=10
    let outer_batch = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![1])), // join key
            Arc::new(Int32Array::from(vec![10])), // filter value
        ],
    )?;

    // Inner: 3 single-row batches, key=1, c2=[10, 20, 30]
    let inner_batch1 = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![100])),
            Arc::new(Int32Array::from(vec![1])), // join key
            Arc::new(Int32Array::from(vec![10])), // matches filter
        ],
    )?;
    let inner_batch2 = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![200])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![20])), // doesn't match
        ],
    )?;
    let inner_batch3 = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![300])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![30])), // doesn't match
        ],
    )?;

    let outer: SendableRecordBatchStream = Box::pin(PendingStream::new(
        vec![outer_batch],
        vec![false], // outer delivers immediately
    ));
    let inner: SendableRecordBatchStream = Box::pin(PendingStream::new(
        vec![inner_batch1, inner_batch2, inner_batch3],
        vec![false, false, true], // Pending before 3rd batch
    ));

    // Filter: c1 == c2
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::Eq,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ])),
    );

    let on_outer: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];
    let on_inner: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];

    let metrics = ExecutionPlanMetricsSet::new();
    let inner_schema = inner.schema();
    let (reservation, spill_manager, runtime_env) =
        test_stream_resources(inner_schema, &metrics);
    let stream = BitwiseSortMergeJoinStream::try_new(
        left_schema, // output schema = outer schema for semi
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
        None,
        outer,
        inner,
        on_outer,
        on_inner,
        Some(filter),
        LeftSemi,
        8192,
        0,
        &metrics,
        reservation,
        spill_manager,
        runtime_env,
    )?;

    let batches = collect_stream(stream).await?;
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 1,
        "LeftSemi with filter: outer row should be emitted because \
         inner row c2=10 matches filter c1==c2. Got {total} rows."
    );
    Ok(())
}

/// A matched outer key group spanning a batch boundary must survive the outer
/// input returning Pending at that boundary: the rows continuing the key group
/// still count as matched, even though the inner side has already advanced
/// past the key.
///
/// Setup:
/// - Outer: 2 single-row batches, both with key=1 (key group spans boundary)
/// - Inner: 1 row with key=1
/// - Pending injected on outer before 2nd batch
///
/// Expected: both outer rows emitted
#[tokio::test]
async fn no_filter_boundary_pending_loses_outer_rows() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c1", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c2", DataType::Int32, false),
    ]));

    // Outer: 2 single-row batches, both key=1
    let outer_batch1 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![10])),
        ],
    )?;
    let outer_batch2 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![1])), // same key
            Arc::new(Int32Array::from(vec![20])),
        ],
    )?;

    // Inner: 1 row, key=1
    let inner_batch = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![100])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![50])),
        ],
    )?;

    let outer: SendableRecordBatchStream = Box::pin(PendingStream::new(
        vec![outer_batch1, outer_batch2],
        vec![false, true], // Pending before 2nd outer batch
    ));
    let inner: SendableRecordBatchStream =
        Box::pin(PendingStream::new(vec![inner_batch], vec![false]));

    let on_outer: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];
    let on_inner: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];

    let metrics = ExecutionPlanMetricsSet::new();
    let inner_schema = inner.schema();
    let (reservation, spill_manager, runtime_env) =
        test_stream_resources(inner_schema, &metrics);
    let stream = BitwiseSortMergeJoinStream::try_new(
        left_schema,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
        None,
        outer,
        inner,
        on_outer,
        on_inner,
        None, // no filter
        LeftSemi,
        8192,
        0,
        &metrics,
        reservation,
        spill_manager,
        runtime_env,
    )?;

    let batches = collect_stream(stream).await?;
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 2,
        "LeftSemi no filter: both outer rows (key=1) should be emitted \
         because inner has key=1. Got {total} rows."
    );
    Ok(())
}

/// Verifies no-filter semi/anti joins when a matching outer key group spans
/// multiple batches and the next outer batch is temporarily unavailable.
///
/// The outer input has an unmatched prefix row followed by a matching key
/// group that continues in the next batch. Both rows with key=1 should be
/// treated as matched. Returning `Pending` before the second batch makes the
/// join wait for the continuation while the key group is still open.
#[tokio::test]
async fn no_filter_boundary_pending_with_unmatched_prefix() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c1", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c2", DataType::Int32, false),
    ]));

    // Key=0 is unmatched. Key=1 matches inner and spans the batch boundary.
    let outer_batch1 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(Int32Array::from(vec![0, 10])),
        ],
    )?;
    let outer_batch2 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![1])), // same key
            Arc::new(Int32Array::from(vec![20])),
        ],
    )?;

    // Key=1 matches two outer rows. Key=2 keeps the inner input non-exhausted.
    let inner_batch = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![100, 200])),
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![50, 60])),
        ],
    )?;

    let on_outer: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];
    let on_inner: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];

    for (join_type, expected_a1) in [(LeftSemi, vec![1, 2]), (LeftAnti, vec![0])] {
        let outer: SendableRecordBatchStream = Box::pin(PendingStream::new(
            vec![outer_batch1.clone(), outer_batch2.clone()],
            vec![false, true], // Pending before 2nd outer batch
        ));
        let inner: SendableRecordBatchStream =
            Box::pin(PendingStream::new(vec![inner_batch.clone()], vec![false]));

        let metrics = ExecutionPlanMetricsSet::new();
        let inner_schema = inner.schema();
        let (reservation, spill_manager, runtime_env) =
            test_stream_resources(inner_schema, &metrics);
        let stream = BitwiseSortMergeJoinStream::try_new(
            Arc::clone(&left_schema),
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
            None,
            outer,
            inner,
            on_outer.clone(),
            on_inner.clone(),
            None, // no filter
            join_type,
            8192,
            0,
            &metrics,
            reservation,
            spill_manager,
            runtime_env,
        )?;

        let batches = collect_stream(stream).await?;
        let actual_a1 = batches
            .iter()
            .flat_map(|batch| {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                (0..batch.num_rows()).map(|row| values.value(row))
            })
            .collect::<Vec<_>>();
        assert_eq!(actual_a1, expected_a1, "{join_type:?}");
    }
    Ok(())
}

/// Same as the no-filter boundary case, with a filter: the outer key group
/// spans batches and the outer input returns Pending at the boundary.
///
/// Setup:
/// - Outer: 2 single-row batches, both key=1, c1=[10, 20]
/// - Inner: 1 row, key=1, c2=10
/// - Filter: c1 == c2 (first outer row matches, second doesn't)
/// - Pending before 2nd outer batch
///
/// Expected: 1 row (only the first outer row c1=10 passes the filter)
#[tokio::test]
async fn filtered_boundary_pending_outer_rows() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c1", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c2", DataType::Int32, false),
    ]));

    let outer_batch1 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![10])), // matches filter
        ],
    )?;
    let outer_batch2 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![1])), // same key
            Arc::new(Int32Array::from(vec![20])), // doesn't match
        ],
    )?;

    let inner_batch = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(vec![100])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![10])),
        ],
    )?;

    let outer: SendableRecordBatchStream = Box::pin(PendingStream::new(
        vec![outer_batch1, outer_batch2],
        vec![false, true], // Pending before 2nd outer batch
    ));
    let inner: SendableRecordBatchStream =
        Box::pin(PendingStream::new(vec![inner_batch], vec![false]));

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::Eq,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ])),
    );

    let on_outer: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];
    let on_inner: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];

    let metrics = ExecutionPlanMetricsSet::new();
    let inner_schema = inner.schema();
    let (reservation, spill_manager, runtime_env) =
        test_stream_resources(inner_schema, &metrics);
    let stream = BitwiseSortMergeJoinStream::try_new(
        left_schema,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
        None,
        outer,
        inner,
        on_outer,
        on_inner,
        Some(filter),
        LeftSemi,
        8192,
        0,
        &metrics,
        reservation,
        spill_manager,
        runtime_env,
    )?;

    let batches = collect_stream(stream).await?;
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 1,
        "LeftSemi filtered boundary: only first outer row (c1=10) matches \
         filter c1==c2. Got {total} rows."
    );
    Ok(())
}

// ── Bitwise stream spill tests ─────────────────────────────────────────────

struct FilteredBitwiseSpillFixture {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    sort_options: Vec<SortOptions>,
    filter: JoinFilter,
}

fn filtered_bitwise_spill_fixture() -> Result<FilteredBitwiseSpillFixture> {
    let left = build_table(
        ("a1", &vec![1, 2, 3, 4, 5, 6]),
        ("b1", &vec![1, 2, 3, 4, 5, 6]),
        ("c1", &vec![4, 5, 6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30, 40, 50]),
        ("b1", &vec![1, 3, 4, 6, 8]),
        ("c2", &vec![50, 60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];
    let filter = build_c1_lt_c2_filter(left.schema().as_ref(), right.schema().as_ref());

    Ok(FilteredBitwiseSpillFixture {
        left,
        right,
        on,
        sort_options,
        filter,
    })
}

/// Exercises inner key group spilling under memory pressure.
///
/// Uses a 1-byte memory limit, below the size of any buffered slice, with
/// disk spilling enabled. Since our operator only buffers inner rows when a
/// filter is present, this test includes a filter (c1 < c2, always true).
/// Verifies:
/// 1. Spill metrics are recorded (spill_count, spilled_bytes, spilled_rows > 0)
/// 2. Results match a non-spilled run
#[tokio::test]
async fn bitwise_spill_with_filter() -> Result<()> {
    let FilteredBitwiseSpillFixture {
        left,
        right,
        on,
        sort_options,
        filter,
    } = filtered_bitwise_spill_fixture()?;

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for batch_size in [1, 50] {
        let session_config = SessionConfig::default().with_batch_size(batch_size);

        for join_type in [LeftSemi, LeftAnti, RightSemi, RightAnti] {
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_session_config(session_config.clone())
                    .with_runtime(Arc::clone(&runtime)),
            );

            let join = SortMergeJoinExec::try_new(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                Some(filter.clone()),
                join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join.execute(0, task_ctx)?;
            let spilled_result = common::collect(stream).await.unwrap();

            assert!(
                join.metrics().is_some(),
                "metrics missing for {join_type:?}"
            );
            let metrics = join.metrics().unwrap();
            assert!(
                metrics.spill_count().unwrap() > 0,
                "expected spill_count > 0 for {join_type:?}, batch_size={batch_size}"
            );
            assert!(
                metrics.spilled_bytes().unwrap() > 0,
                "expected spilled_bytes > 0 for {join_type:?}, batch_size={batch_size}"
            );
            assert!(
                metrics.spilled_rows().unwrap() > 0,
                "expected spilled_rows > 0 for {join_type:?}, batch_size={batch_size}"
            );
            let join_time = metrics
                .sum_by_name("join_time")
                .map(|m| m.as_usize())
                .unwrap_or(0);
            assert!(
                join_time > 0,
                "expected join_time > 0 for {join_type:?}, batch_size={batch_size}"
            );
            let output_rows = metrics.output_rows().unwrap_or(0);
            let collected_rows: usize = spilled_result.iter().map(|b| b.num_rows()).sum();
            assert_eq!(
                output_rows, collected_rows,
                "output_rows metric should match collected rows for \
                 {join_type:?}, batch_size={batch_size}"
            );

            // Run without spilling and compare results
            let task_ctx_no_spill = Arc::new(
                TaskContext::default().with_session_config(session_config.clone()),
            );
            let join_no_spill = SortMergeJoinExec::try_new(
                Arc::clone(&left),
                Arc::clone(&right),
                on.clone(),
                Some(filter.clone()),
                join_type,
                sort_options.clone(),
                NullEquality::NullEqualsNothing,
            )?;
            let stream = join_no_spill.execute(0, task_ctx_no_spill)?;
            let no_spill_result = common::collect(stream).await.unwrap();

            let no_spill_metrics = join_no_spill.metrics().unwrap();
            assert_eq!(
                no_spill_metrics.spill_count(),
                Some(0),
                "unexpected spill for {join_type:?} without memory limit"
            );

            assert_eq!(
                spilled_result, no_spill_result,
                "spilled vs non-spilled results differ for {join_type:?}, batch_size={batch_size}"
            );
        }
    }

    Ok(())
}

/// Semi/anti/mark joins use `BitwiseSortMergeJoinStream`, which buffers the
/// inner key group for filter evaluation. When that buffer exhausts the memory
/// pool and the `DiskManager` has spilling disabled, the stream must surface a
/// clear "Disk spilling disabled" error instead of spilling or panicking.
#[tokio::test]
async fn bitwise_filtered_no_spill() -> Result<()> {
    let FilteredBitwiseSpillFixture {
        left,
        right,
        on,
        sort_options,
        filter,
    } = filtered_bitwise_spill_fixture()?;

    // Tiny memory pool with the DiskManager disabled: spilling is impossible.
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let session_config = SessionConfig::default().with_batch_size(1);

    for join_type in [
        LeftSemi, LeftAnti, RightSemi, RightAnti, LeftMark, RightMark,
    ] {
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config.clone())
                .with_runtime(Arc::clone(&runtime)),
        );

        let join = SortMergeJoinExec::try_new(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            Some(filter.clone()),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join.execute(0, task_ctx)?;
        let err = common::collect(stream).await.unwrap_err();

        assert_contains!(err.to_string(), "Failed to allocate additional");
        assert_contains!(err.to_string(), "SMJStream[0]");
        assert_contains!(err.to_string(), "Disk spilling disabled");
        let metrics = join
            .metrics()
            .unwrap_or_else(|| panic!("metrics missing for {join_type:?}"));
        assert_eq!(
            metrics.spill_count(),
            Some(0),
            "unexpected spill for {join_type:?} with disk disabled",
        );
        assert_eq!(
            metrics.spilled_bytes(),
            Some(0),
            "unexpected spilled bytes for {join_type:?} with disk disabled",
        );
        assert_eq!(
            metrics.spilled_rows(),
            Some(0),
            "unexpected spilled rows for {join_type:?} with disk disabled",
        );
    }

    Ok(())
}

/// Builds `num_batches` batches of `rows_per_batch` rows each. Row `i`
/// (counted across batches) holds `(i, i / group_size, i * c_step % 10)`, so
/// every join key covers `group_size` consecutive rows.
fn small_key_group_batches(
    names: (&str, &str, &str),
    num_batches: i32,
    rows_per_batch: i32,
    group_size: i32,
    c_step: i32,
) -> Vec<RecordBatch> {
    (0..num_batches)
        .map(|b| {
            let rows: Vec<i32> = (b * rows_per_batch..(b + 1) * rows_per_batch).collect();
            build_table_i32(
                (names.0, &rows),
                (names.1, &rows.iter().map(|i| i / group_size).collect()),
                (names.2, &rows.iter().map(|i| i * c_step % 10).collect()),
            )
        })
        .collect()
}

/// A buffered inner key group of a few rows is a slice of a much larger
/// inner batch. A group ending inside its batch must be charged its row
/// share of the parent batch, not the parent's full buffers, so a pool that
/// fits any one small group but not a whole inner batch spills at most once
/// per inner batch (for the group reaching that batch's end).
#[tokio::test]
async fn bitwise_small_key_groups_charged_by_row_share() -> Result<()> {
    const NUM_BATCHES: i32 = 2;
    const ROWS_PER_BATCH: i32 = 1024;
    const LEFT_GROUP_ROWS: i32 = 8;
    const RIGHT_GROUP_ROWS: i32 = 12;
    // Key groups forming fewer row pairs skip the inner key buffer, and so
    // would not be charged at all.
    const {
        assert!(
            (LEFT_GROUP_ROWS * RIGHT_GROUP_ROWS) as usize > MAX_DEFERRED_PAIRS_PER_GROUP
        )
    };

    // Left key groups hold 8 rows, right key groups hold 12. Left keys past
    // the right side's last key have no match, and c1 < c2 holds for only
    // some rows within matching keys, so every join type returns some but
    // not all of its outer rows.
    let left_batches = small_key_group_batches(
        ("a1", "b1", "c1"),
        NUM_BATCHES,
        ROWS_PER_BATCH,
        LEFT_GROUP_ROWS,
        1,
    );
    let right_batches = small_key_group_batches(
        ("a2", "b1", "c2"),
        NUM_BATCHES,
        ROWS_PER_BATCH,
        RIGHT_GROUP_ROWS,
        7,
    );

    // Half of the smallest input batch: far above the row share charged to
    // any key group ending inside its batch, but below what one whole parent
    // batch reports.
    let parent_batch_size = left_batches
        .iter()
        .chain(&right_batches)
        .map(|b| b.get_array_memory_size())
        .min()
        .unwrap();
    let memory_limit = parent_batch_size / 2;
    // The largest group holds 12 rows, charged at the per-row share of the
    // largest parent batch, matching how the stream charges it.
    let largest_group_size = left_batches
        .iter()
        .chain(&right_batches)
        .map(|b| {
            b.get_array_memory_size().div_ceil(b.num_rows()) * RIGHT_GROUP_ROWS as usize
        })
        .max()
        .unwrap();
    // Keep 10x headroom over a group's rows so the test turns on how a
    // group is charged, not on landing near the limit.
    assert!(
        memory_limit > 10 * largest_group_size,
        "memory limit {memory_limit} too close to group size {largest_group_size}"
    );

    let left = build_table_from_batches(left_batches);
    let right = build_table_from_batches(right_batches);
    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];
    let filter = build_c1_lt_c2_filter(left.schema().as_ref(), right.schema().as_ref());
    let num_outer_rows = (NUM_BATCHES * ROWS_PER_BATCH) as usize;

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(memory_limit, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for join_type in [LeftSemi, LeftAnti, RightSemi, RightAnti] {
        let bounded_ctx =
            Arc::new(TaskContext::default().with_runtime(Arc::clone(&runtime)));
        let join = join_with_filter(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            filter.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let bounded_result = common::collect(join.execute(0, bounded_ctx)?).await?;
        let metrics = join
            .metrics()
            .unwrap_or_else(|| panic!("metrics missing for {join_type:?}"));
        let spill_count = metrics.spill_count().unwrap();
        assert!(
            spill_count <= NUM_BATCHES as usize,
            "{spill_count} spills under a {memory_limit} byte pool for {join_type:?}"
        );

        let unbounded_join = join_with_filter(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            filter.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let unbounded_result =
            common::collect(unbounded_join.execute(0, Arc::new(TaskContext::default()))?)
                .await?;
        assert_eq!(
            bounded_result, unbounded_result,
            "bounded and unbounded results differ for {join_type:?}"
        );

        let rows: usize = bounded_result.iter().map(|b| b.num_rows()).sum();
        assert!(
            rows > 0 && rows < num_outer_rows,
            "expected some but not all outer rows for {join_type:?}, got {rows}"
        );
    }

    Ok(())
}

/// A buffered inner key group that reaches the end of its inner batch is
/// the only thing keeping that batch alive once the cursor moves to the
/// next one, so it must be charged the whole parent batch, not just its
/// rows. Every key here is unique, so the last row of each inner batch is
/// such a group.
#[tokio::test]
async fn bitwise_key_group_at_inner_batch_end_charged_full_parent() -> Result<()> {
    let left_batches = small_key_group_batches(("a1", "b1", "c1"), 2, 1024, 1, 1);
    let right_batches = small_key_group_batches(("a2", "b1", "c2"), 2, 1024, 1, 7);
    let parent_batch_size = left_batches
        .iter()
        .chain(&right_batches)
        .map(|b| b.get_array_memory_size())
        .min()
        .unwrap();

    let left = build_table_from_batches(left_batches);
    let right = build_table_from_batches(right_batches);
    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];
    let filter = build_c1_lt_c2_filter(left.schema().as_ref(), right.schema().as_ref());

    for join_type in [LeftSemi, LeftAnti, RightSemi, RightAnti] {
        let join = join_with_filter(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            filter.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        common::collect(join.execute(0, Arc::new(TaskContext::default()))?).await?;

        let peak_mem = join
            .metrics()
            .and_then(|m| m.sum_by_name("peak_mem_used"))
            .map(|m| m.as_usize())
            .unwrap_or(0);
        assert!(
            peak_mem >= parent_batch_size,
            "peak_mem_used ({peak_mem}) below one inner batch ({parent_batch_size}) for {join_type:?}"
        );
    }

    Ok(())
}

/// One input row of the deferred filter tests: `(row id, join key, c)`.
type DeferredFilterRow = (i32, i32, Option<i32>);

/// Sorted rows for one side of the deferred filter tests.
///
/// Key `10 * k` gets `group_rows(k)` rows, for each `k` below `num_keys`.
/// Every `keys_per_run` keys, and after the last one, a single row with key
/// `10 * k + side_only_offset` follows; with a different offset per side
/// that key never has a match. `c` cycles through `0..5` with an occasional
/// NULL.
fn deferred_filter_rows(
    num_keys: i32,
    keys_per_run: i32,
    side_only_offset: i32,
    group_rows: impl Fn(i32) -> i32,
) -> Vec<DeferredFilterRow> {
    let mut rows: Vec<DeferredFilterRow> = vec![];
    let mut push = |key: i32, c_step: i32| {
        let id = rows.len() as i32;
        let c = (id % 11 != 5).then_some(id * c_step % 5);
        rows.push((id, key, c));
    };
    for k in 0..num_keys {
        for _ in 0..group_rows(k) {
            push(10 * k, 2 + side_only_offset);
        }
        if (k + 1) % keys_per_run == 0 || k + 1 == num_keys {
            push(10 * k + side_only_offset, 1);
        }
    }
    rows
}

/// Splits `rows` into batches named `names`, starting a new batch after
/// every row for which `ends_batch(row index, row)` holds.
fn deferred_filter_batches(
    rows: &[DeferredFilterRow],
    names: [&str; 3],
    ends_batch: impl Fn(usize, &DeferredFilterRow) -> bool,
) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new(names[0], DataType::Int32, false),
        Field::new(names[1], DataType::Int32, false),
        Field::new(names[2], DataType::Int32, true),
    ]));
    let mut batches = vec![];
    let mut start = 0;
    for (i, row) in rows.iter().enumerate() {
        if ends_batch(i, row) || i + 1 == rows.len() {
            let chunk = &rows[start..=i];
            batches.push(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int32Array::from_iter_values(chunk.iter().map(|r| r.0))),
                        Arc::new(Int32Array::from_iter_values(chunk.iter().map(|r| r.1))),
                        Arc::new(Int32Array::from_iter(chunk.iter().map(|r| r.2))),
                    ],
                )
                .unwrap(),
            );
            start = i + 1;
        }
    }
    batches
}

/// Runs a semi, anti or mark join of `left` and `right` on `b1` with the
/// filter `c1 < c2` and checks its output against a nested-loop evaluation
/// of the same join over the input rows.
async fn assert_deferred_filter_join(
    left: (&[DeferredFilterRow], &[RecordBatch]),
    right: (&[DeferredFilterRow], &[RecordBatch]),
    join_type: JoinType,
    task_ctx: Arc<TaskContext>,
    context: &str,
) -> Result<()> {
    let left_exec = build_table_from_batches(left.1.to_vec());
    let right_exec = build_table_from_batches(right.1.to_vec());
    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left_exec.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right_exec.schema())?) as _,
    )];
    let filter =
        build_c1_lt_c2_filter(left_exec.schema().as_ref(), right_exec.schema().as_ref());
    let join = join_with_filter(
        left_exec,
        right_exec,
        on,
        filter,
        join_type,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?;
    let batches = common::collect(join.execute(0, task_ctx)?).await?;

    // (outer row id, whether some inner row with the same key passes c1 < c2)
    let outer_is_left = matches!(join_type, LeftSemi | LeftAnti | LeftMark);
    let (outer, inner) = if outer_is_left {
        (left.0, right.0)
    } else {
        (right.0, left.0)
    };
    let matched = outer.iter().map(|&(id, key, outer_c)| {
        let matched = inner.iter().any(|&(_, inner_key, inner_c)| {
            let (c1, c2) = if outer_is_left {
                (outer_c, inner_c)
            } else {
                (inner_c, outer_c)
            };
            // A NULL comparison is not a match.
            inner_key == key && c1.zip(c2).is_some_and(|(c1, c2)| c1 < c2)
        });
        (id, matched)
    });
    let expected: Vec<(i32, bool)> = match join_type {
        LeftSemi | RightSemi => matched.filter(|(_, matched)| *matched).collect(),
        LeftAnti | RightAnti => matched.filter(|(_, matched)| !*matched).collect(),
        LeftMark | RightMark => matched.collect(),
        other => panic!("unexpected join type {other:?}"),
    };

    let mut actual: Vec<(i32, bool)> = vec![];
    for batch in &batches {
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let marks = matches!(join_type, LeftMark | RightMark)
            .then(|| batch.column(batch.num_columns() - 1).as_boolean());
        for row in 0..batch.num_rows() {
            let matched = match (marks, join_type) {
                (Some(marks), _) => marks.value(row),
                (None, LeftSemi | RightSemi) => true,
                (None, _) => false,
            };
            actual.push((ids.value(row), matched));
        }
    }
    assert_eq!(actual, expected, "{join_type:?}, {context}");
    Ok(())
}

/// A filtered key group that ends inside its batches on both sides and
/// forms at most `MAX_DEFERRED_PAIRS_PER_GROUP` row pairs is evaluated from
/// queued row pairs, without buffering its inner rows. Here the last key of
/// every batch has no match, so no matching group reaches a batch end, and a
/// 1-byte pool with spilling disabled fails the join as soon as any inner
/// key group is buffered.
#[tokio::test]
async fn bitwise_small_key_groups_skip_inner_key_buffer() -> Result<()> {
    // 1 to 4 rows per key on the left and 1 to 5 on the right: at most 20
    // row pairs per key group.
    let left_rows = deferred_filter_rows(60, 7, 1, |k| 1 + k % 4);
    let right_rows = deferred_filter_rows(60, 9, 2, |k| 1 + k * 3 % 5);
    // Batches end right after the rows whose keys have no match.
    let left_batches =
        deferred_filter_batches(&left_rows, ["a1", "b1", "c1"], |_, r| r.1 % 10 != 0);
    let right_batches =
        deferred_filter_batches(&right_rows, ["a2", "b1", "c2"], |_, r| r.1 % 10 != 0);
    assert!(left_batches.len() > 1 && right_batches.len() > 1);

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;

    // The batch size is also the number of queued pairs that triggers an
    // evaluation: after every key group, mid-batch, and only at batch ends.
    for batch_size in [1, 16, 8192] {
        for join_type in [
            LeftSemi, LeftAnti, RightSemi, RightAnti, LeftMark, RightMark,
        ] {
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_session_config(
                        SessionConfig::default().with_batch_size(batch_size),
                    )
                    .with_runtime(Arc::clone(&runtime)),
            );
            assert_deferred_filter_join(
                (&left_rows, &left_batches),
                (&right_rows, &right_batches),
                join_type,
                task_ctx,
                &format!("batch_size={batch_size}"),
            )
            .await?;
        }
    }
    Ok(())
}

/// Small filtered key groups that reach a batch end, or continue into the
/// next batch, take the buffered path, while the groups between them are
/// evaluated from queued row pairs. Both must settle on the same matches
/// wherever the batch boundaries fall.
#[tokio::test]
async fn bitwise_small_key_groups_across_batch_boundaries() -> Result<()> {
    let left_rows = deferred_filter_rows(60, 7, 1, |k| 1 + k % 4);
    let right_rows = deferred_filter_rows(60, 9, 2, |k| 1 + k * 3 % 5);

    for (left_batch_rows, right_batch_rows) in [(1, 1), (3, 5), (7, 4), (64, 50)] {
        let left_batches =
            deferred_filter_batches(&left_rows, ["a1", "b1", "c1"], |i, _| {
                (i + 1) % left_batch_rows == 0
            });
        let right_batches =
            deferred_filter_batches(&right_rows, ["a2", "b1", "c2"], |i, _| {
                (i + 1) % right_batch_rows == 0
            });
        for batch_size in [2, 8192] {
            for join_type in [
                LeftSemi, LeftAnti, RightSemi, RightAnti, LeftMark, RightMark,
            ] {
                let task_ctx = Arc::new(TaskContext::default().with_session_config(
                    SessionConfig::default().with_batch_size(batch_size),
                ));
                assert_deferred_filter_join(
                    (&left_rows, &left_batches),
                    (&right_rows, &right_batches),
                    join_type,
                    task_ctx,
                    &format!(
                        "batch_size={batch_size}, input batches of \
                         {left_batch_rows} and {right_batch_rows} rows"
                    ),
                )
                .await?;
            }
        }
    }
    Ok(())
}

/// A filtered key group forming exactly `MAX_DEFERRED_PAIRS_PER_GROUP` row
/// pairs is evaluated from queued pairs; one more pair sends it to the inner
/// key buffer, which a 1-byte pool with spilling disabled refuses.
#[tokio::test]
async fn bitwise_key_group_above_deferred_pair_limit_is_buffered() -> Result<()> {
    const { assert!(MAX_DEFERRED_PAIRS_PER_GROUP == 64) };

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;

    // One key group per side, followed by a row whose key has no match so
    // that the group ends inside its batch.
    for (left_group_rows, right_group_rows, deferred) in
        [(8, 8, true), (1, 64, true), (5, 13, false), (65, 1, false)]
    {
        let left_rows = deferred_filter_rows(1, 1, 1, |_| left_group_rows);
        let right_rows = deferred_filter_rows(1, 1, 2, |_| right_group_rows);
        let left_batches =
            deferred_filter_batches(&left_rows, ["a1", "b1", "c1"], |_, _| false);
        let right_batches =
            deferred_filter_batches(&right_rows, ["a2", "b1", "c2"], |_, _| false);

        for join_type in [LeftSemi, RightAnti, LeftMark] {
            let task_ctx =
                Arc::new(TaskContext::default().with_runtime(Arc::clone(&runtime)));
            let result = assert_deferred_filter_join(
                (&left_rows, &left_batches),
                (&right_rows, &right_batches),
                join_type,
                task_ctx,
                &format!("{left_group_rows} x {right_group_rows} rows"),
            )
            .await;
            if deferred {
                result?;
            } else {
                assert_contains!(
                    result.unwrap_err().to_string(),
                    "Disk spilling disabled"
                );
            }
        }
    }
    Ok(())
}

/// A join filter over columns `c1` (left) and `c2` (right) of the given
/// types, each the third column of its side.
fn c1_c2_filter(
    expression: PhysicalExprRef,
    c1_type: DataType,
    c2_type: DataType,
) -> JoinFilter {
    JoinFilter::new(
        expression,
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", c1_type, true),
            Field::new("c2", c2_type, true),
        ])),
    )
}

/// Only filters that compare fixed-width columns are evaluated from queued
/// row pairs: gathering a variable-width or run-end encoded column once per
/// pair can overflow it, and an expression that can fail must not be
/// evaluated for pairs the buffered path would have stopped before.
#[test]
fn bitwise_can_defer_filter() {
    use super::bitwise_stream::can_defer_filter;
    use datafusion_physical_expr::expressions::{
        CastExpr, IsNotNullExpr, IsNullExpr, NotExpr,
    };

    let c1 = || Arc::new(Column::new("c1", 0)) as PhysicalExprRef;
    let c2 = || Arc::new(Column::new("c2", 1)) as PhysicalExprRef;
    let binary = |left: PhysicalExprRef, op: Operator, right: PhysicalExprRef| {
        Arc::new(BinaryExpr::new(left, op, right)) as PhysicalExprRef
    };
    let zero = || Arc::new(Literal::new(ScalarValue::Int32(Some(0)))) as PhysicalExprRef;
    let int_filter = |expression| {
        can_defer_filter(&c1_c2_filter(expression, DataType::Int32, DataType::Int32))
    };

    // Comparisons, and what combines or negates them
    for op in [
        Operator::Eq,
        Operator::NotEq,
        Operator::Lt,
        Operator::LtEq,
        Operator::Gt,
        Operator::GtEq,
        Operator::IsDistinctFrom,
        Operator::IsNotDistinctFrom,
    ] {
        assert!(int_filter(binary(c1(), op, c2())), "{op}");
    }
    assert!(int_filter(binary(
        binary(c1(), Operator::Lt, c2()),
        Operator::And,
        binary(c2(), Operator::NotEq, zero()),
    )));
    assert!(int_filter(binary(
        Arc::new(NotExpr::new(binary(c1(), Operator::Eq, c2()))),
        Operator::Or,
        Arc::new(IsNullExpr::new(c1())),
    )));
    assert!(int_filter(Arc::new(IsNotNullExpr::new(c2()))));

    // Expressions that can fail on the data of a pair
    for op in [
        Operator::Plus,
        Operator::Minus,
        Operator::Multiply,
        Operator::Divide,
        Operator::Modulo,
    ] {
        assert!(
            !int_filter(binary(binary(c1(), op, c2()), Operator::Gt, zero())),
            "{op}"
        );
    }
    assert!(!int_filter(binary(
        Arc::new(CastExpr::new(c1(), DataType::Int8, None)),
        Operator::Lt,
        c2(),
    )));

    // Fixed-width columns only
    let run_end_encoded = DataType::RunEndEncoded(
        Arc::new(Field::new("run_ends", DataType::Int16, false)),
        Arc::new(Field::new("values", DataType::Int32, true)),
    );
    let dictionary =
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32));
    for (data_type, deferred) in [
        (DataType::Int64, true),
        (DataType::Float64, true),
        (DataType::Boolean, true),
        (DataType::Date32, true),
        (DataType::Decimal128(12, 2), true),
        (DataType::Utf8, false),
        (DataType::Utf8View, false),
        (DataType::Binary, false),
        (run_end_encoded, false),
        (dictionary, false),
    ] {
        // One side at a time: either column makes the filter ineligible.
        for (c1_type, c2_type) in [
            (data_type.clone(), DataType::Int64),
            (DataType::Int64, data_type.clone()),
        ] {
            let filter =
                c1_c2_filter(binary(c1(), Operator::NotEq, c2()), c1_type, c2_type);
            assert_eq!(can_defer_filter(&filter), deferred, "{data_type}");
        }
    }
}

/// A filter that can fail keeps the buffered path, which stops at the first
/// inner row matching every outer row of the group. Here `8 / 2 > 0` settles
/// the key group before `8 / 0` is evaluated; the key group ends inside both
/// batches, so it would otherwise be evaluated from queued row pairs, all of
/// them.
#[tokio::test]
async fn bitwise_filter_that_can_fail_stops_at_first_match() -> Result<()> {
    // Key 1 matches; keys 2 and 3 are on one side only.
    let left = build_table(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 2]),
        ("c1", &vec![8, 1]),
    );
    let right = build_table(
        ("a2", &vec![0, 1, 2]),
        ("b1", &vec![1, 1, 3]),
        ("c2", &vec![2, 0, 1]),
    );
    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];
    // c1 / c2 > 0
    let filter = c1_c2_filter(
        Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c1", 0)),
                Operator::Divide,
                Arc::new(Column::new("c2", 1)),
            )),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        )),
        DataType::Int32,
        DataType::Int32,
    );

    for (join_type, expected_a1) in [(LeftSemi, vec![0]), (LeftAnti, vec![1])] {
        let join = join_with_filter(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            filter.clone(),
            join_type,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?;
        let batches =
            common::collect(join.execute(0, Arc::new(TaskContext::default()))?).await?;
        let a1: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(a1, expected_a1, "{join_type:?}");
    }
    Ok(())
}

/// A filter over a variable-width column keeps the buffered path even for a
/// small key group that ends inside both batches: a 1-byte pool with
/// spilling disabled refuses to buffer the inner key group.
#[tokio::test]
async fn bitwise_variable_width_filter_keeps_buffered_path() -> Result<()> {
    use arrow::array::StringArray;

    let table = |names: [&str; 3], keys: Vec<i32>, strings: Vec<&str>| {
        let schema = Arc::new(Schema::new(vec![
            Field::new(names[0], DataType::Int32, false),
            Field::new(names[1], DataType::Int32, false),
            Field::new(names[2], DataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..keys.len() as i32).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(keys)),
                Arc::new(StringArray::from(strings)),
            ],
        )
        .unwrap();
        TestMemoryExec::try_new_exec(&[vec![batch]], schema, None).unwrap()
    };
    // Key 1 matches; keys 2 and 3 are on one side only.
    let left = table(["a1", "b1", "c1"], vec![1, 2], vec!["x", "y"]);
    let right = table(["a2", "b1", "c2"], vec![1, 3], vec!["z", "w"]);
    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];
    let filter = c1_c2_filter(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::NotEq,
            Arc::new(Column::new("c2", 1)),
        )),
        DataType::Utf8,
        DataType::Utf8,
    );

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let join = join_with_filter(
        left,
        right,
        on,
        filter,
        LeftSemi,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?;
    let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
    let err = common::collect(join.execute(0, task_ctx)?)
        .await
        .unwrap_err();
    assert_contains!(err.to_string(), "Disk spilling disabled");
    Ok(())
}

/// A single inner key group spanning several inner batches can spill more
/// than once under memory pressure. Every spilled slice must still be
/// evaluated against the outer rows — an earlier spill file must not be
/// dropped when a later slice of the same group spills. A dropped slice
/// surfaces differently per join type: semi loses its row, anti resurrects
/// it, and mark flips to `false`.
#[tokio::test]
async fn bitwise_multi_spill_inner_key_group() -> Result<()> {
    // Outer: one row with key 1, c1 = 5.
    let left = build_table(("a1", &vec![1]), ("b1", &vec![1]), ("c1", &vec![5]));

    // Inner: one key group (b2 = 1) spanning two batches. Only the first
    // batch satisfies the filter c1 < c2 (5 < 10); the second (5 < 0) does
    // not, so the outcome depends on the group's first spilled slice.
    let right = build_table_from_batches(vec![
        build_table_i32(("a2", &vec![10]), ("b2", &vec![1]), ("c2", &vec![10])),
        build_table_i32(("a2", &vec![20]), ("b2", &vec![1]), ("c2", &vec![0])),
    ]);

    // Right variants stream right and buffer left, so mirror the two-batch
    // key group onto left. Again, only its first slice satisfies c1 < c2.
    let mirrored_left = build_table_from_batches(vec![
        build_table_i32(("a1", &vec![10]), ("b1", &vec![1]), ("c1", &vec![0])),
        build_table_i32(("a1", &vec![20]), ("b1", &vec![1]), ("c1", &vec![10])),
    ]);
    let mirrored_right =
        build_table(("a2", &vec![1]), ("b2", &vec![1]), ("c2", &vec![5]));

    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];
    let filter = build_c1_lt_c2_filter(left.schema().as_ref(), right.schema().as_ref());

    // 1-byte pool: every buffered slice fails its reservation, so each
    // inner batch of the key group spills separately.
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    for (join_type, expected_rows) in [
        (LeftSemi, 1),
        (LeftAnti, 0),
        (LeftMark, 1),
        (RightSemi, 1),
        (RightAnti, 0),
        (RightMark, 1),
    ] {
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::default().with_batch_size(1))
                .with_runtime(Arc::clone(&runtime)),
        );
        let (join_left, join_right) =
            if matches!(join_type, RightSemi | RightAnti | RightMark) {
                (&mirrored_left, &mirrored_right)
            } else {
                (&left, &right)
            };

        let join = SortMergeJoinExec::try_new(
            Arc::clone(join_left),
            Arc::clone(join_right),
            on.clone(),
            Some(filter.clone()),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let output_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            output_rows, expected_rows,
            "unexpected output rows for {join_type:?}",
        );
        if matches!(join_type, LeftMark | RightMark) {
            let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
            let mark = batch
                .column_by_name("mark")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap();
            assert!(
                mark.value(0),
                "mark must be true: the row matches the group's first spilled slice",
            );
        }

        let metrics = join.metrics().expect("must have metrics");
        assert_eq!(
            metrics.spill_count(),
            Some(1),
            "all overflows of one key group must share a single spill file for {join_type:?}",
        );
        assert_eq!(
            metrics.spilled_rows(),
            Some(2),
            "both inner slices of the group must be spilled for {join_type:?}",
        );
    }
    Ok(())
}

/// Under `NullEqualsNull`, a NULL-key inner group spanning a batch boundary
/// must behave like any equal-key group through the spill path: one group,
/// one spill file, matched by a NULL-key outer row.
#[tokio::test]
async fn bitwise_spill_null_key_group() -> Result<()> {
    // Outer: one row whose join key is NULL, c1 = 5.
    let left = build_table_i32_nullable(
        ("a1", &vec![Some(1)]),
        ("b1", &vec![None]),
        ("c1", &vec![Some(5)]),
    );

    // Inner: one NULL-key group spanning two batches; only the first batch
    // satisfies the filter (5 < 10), so the result depends on the group's
    // first spilled slice.
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, true),
        Field::new("b2", DataType::Int32, true),
        Field::new("c2", DataType::Int32, true),
    ]));
    let right_batches = vec![
        RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(10)])),
                Arc::new(Int32Array::from(vec![None::<i32>])),
                Arc::new(Int32Array::from(vec![Some(10)])),
            ],
        )?,
        RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(20)])),
                Arc::new(Int32Array::from(vec![None::<i32>])),
                Arc::new(Int32Array::from(vec![Some(0)])),
            ],
        )?,
    ];
    let right = build_table_from_batches(right_batches);

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];
    let filter = build_c1_lt_c2_filter(left.schema().as_ref(), right.schema().as_ref());

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::default().with_batch_size(1))
            .with_runtime(runtime),
    );

    let join = SortMergeJoinExec::try_new(
        left,
        right,
        on,
        Some(filter),
        LeftSemi,
        sort_options,
        NullEquality::NullEqualsNull,
    )?;
    let stream = join.execute(0, task_ctx)?;
    let batches = common::collect(stream).await?;

    let output_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        output_rows, 1,
        "NULL-key outer row must match the spilled NULL-key group under NullEqualsNull",
    );

    let metrics = join.metrics().expect("must have metrics");
    assert_eq!(
        metrics.spill_count(),
        Some(1),
        "the NULL-key group must span the batch boundary as one group with one spill file",
    );
    assert_eq!(
        metrics.spilled_rows(),
        Some(2),
        "both NULL-key slices must be spilled",
    );
    Ok(())
}

/// Once the inner key group has spilled, an outer key group spanning a batch
/// boundary must still be evaluated against the spilled inner rows — the
/// second outer batch's rows must not be treated as having no inner group to
/// match against.
///
/// Setup:
/// - Outer: 2 single-row batches, both key=1, c1=[10, 10]
/// - Inner: 1 batch with many rows all key=1 (enough to trigger spill)
/// - Filter: c1 == c2 (matches when c2=10)
/// - Memory limit: tiny (100 bytes) to force spilling
/// - Pending before 2nd outer batch, while the key group is still open
///
/// Expected: both outer rows match (semi=2 rows, anti=0 rows)
#[tokio::test]
async fn spill_filtered_boundary_loses_outer_rows() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c1", DataType::Int32, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("a2", DataType::Int32, false),
        Field::new("b1", DataType::Int32, false),
        Field::new("c2", DataType::Int32, false),
    ]));

    // Two single-row outer batches with the same key -- key group spans boundary
    let outer_batch1 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![1])), // key=1
            Arc::new(Int32Array::from(vec![10])), // matches filter
        ],
    )?;
    let outer_batch2 = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![1])), // same key=1
            Arc::new(Int32Array::from(vec![10])), // also matches filter
        ],
    )?;

    // Inner: many rows with key=1 to force spilling, followed by key=2.
    // c2=10 so the filter c1==c2 passes for both outer rows.
    // The key=2 row ensures the inner cursor advances past the key group
    // (buffer_inner_key_group returns Ok(false) instead of Ok(true)).
    let n_inner = 200;
    let mut inner_a = vec![100; n_inner];
    inner_a.push(101);
    let mut inner_b = vec![1; n_inner];
    inner_b.push(2); // different key -- forces inner cursor past key=1
    let mut inner_c = vec![10; n_inner];
    inner_c.push(10);
    let inner_batch = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int32Array::from(inner_a)),
            Arc::new(Int32Array::from(inner_b)),
            Arc::new(Int32Array::from(inner_c)),
        ],
    )?;

    // Filter: c1 == c2
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::Eq,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ])),
    );

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(100, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    let on_outer: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];
    let on_inner: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("b1", 1))];

    for join_type in [LeftSemi, LeftAnti] {
        let outer: SendableRecordBatchStream = Box::pin(PendingStream::new(
            vec![outer_batch1.clone(), outer_batch2.clone()],
            vec![false, true], // Pending before 2nd outer batch
        ));
        let inner: SendableRecordBatchStream =
            Box::pin(PendingStream::new(vec![inner_batch.clone()], vec![false]));

        let metrics = ExecutionPlanMetricsSet::new();
        let reservation = MemoryConsumer::new("test").register(&runtime.memory_pool);
        let spill_manager = SpillManager::new(
            Arc::clone(&runtime),
            SpillMetrics::new(&metrics, 0),
            Arc::clone(&right_schema),
        );

        let stream = BitwiseSortMergeJoinStream::try_new(
            Arc::clone(&left_schema),
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
            None,
            outer,
            inner,
            on_outer.clone(),
            on_inner.clone(),
            Some(filter.clone()),
            join_type,
            8192,
            0,
            &metrics,
            reservation,
            spill_manager,
            Arc::clone(&runtime),
        )?;

        let batches = collect_stream(stream).await?;
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();

        match join_type {
            LeftSemi => {
                assert_eq!(
                    total, 2,
                    "LeftSemi spill+boundary: both outer rows match filter, \
                     expected 2 rows, got {total}"
                );
            }
            LeftAnti => {
                assert_eq!(
                    total, 0,
                    "LeftAnti spill+boundary: both outer rows match filter, \
                     expected 0 rows, got {total}"
                );
            }
            _ => unreachable!(),
        }
    }

    Ok(())
}

/// Verifies that `peak_mem_used` reflects spill read-back memory during
/// output materialization (multi-source path).
///
/// When spilled buffered batches are read back from disk to produce join
/// output, a scoped `MemoryReservation` (via `new_empty()`) tracks the
/// transient memory. Its `Drop` guarantees the pool is balanced on every
/// exit path — normal return or early `?` error.
#[tokio::test]
async fn spill_read_back_memory_accounting() -> Result<()> {
    use arrow::array::Array;

    let left_batch = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let size_estimation = left_batch.get_array_memory_size()
        + Int32Array::from(vec![1, 1]).get_array_memory_size()
        + 2usize.next_power_of_two() * size_of::<usize>()
        + size_of::<std::ops::Range<usize>>()
        + size_of::<usize>();

    // Memory limit too small for a full batch — forces spilling.
    let memory_limit = size_estimation / 2;

    // All rows share the same join key (b=1) to force multiple buffered
    // batches in the same key group — triggering spill read-back during
    // output materialization.
    let left_batches: Vec<RecordBatch> = (0..4)
        .map(|i| {
            build_table_i32(
                ("a1", &vec![i * 2, i * 2 + 1]),
                ("b1", &vec![1, 1]),
                ("c1", &vec![100 + i, 101 + i]),
            )
        })
        .collect();
    let left = build_table_from_batches(left_batches);

    let right_batches: Vec<RecordBatch> = (0..4)
        .map(|i| {
            build_table_i32(
                ("a2", &vec![i * 2, i * 2 + 1]),
                ("b2", &vec![1, 1]),
                ("c2", &vec![200 + i, 201 + i]),
            )
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(memory_limit, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    let session_config = SessionConfig::default().with_batch_size(50);
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(session_config)
            .with_runtime(Arc::clone(&runtime)),
    );

    let join = join_with_options(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        Inner,
        sort_options,
        NullEquality::NullEqualsNothing,
    )?;

    let stream = join.execute(0, task_ctx)?;
    let result = common::collect(stream).await.unwrap();

    assert!(!result.is_empty(), "Expected non-empty join result");

    let metrics = join.metrics().unwrap();
    assert!(
        metrics.spill_count().unwrap() > 0,
        "Expected spilling to occur"
    );

    // peak_mem_used should reflect the spill read-back: when buffered
    // batches are read from disk during output materialization, grow()
    // temporarily reserves size_estimation. This pushes peak above what
    // join_arrays_mem alone would show.
    let peak_mem = metrics
        .sum_by_name("peak_mem_used")
        .map(|m| m.as_usize())
        .unwrap_or(0);
    assert!(
        peak_mem >= size_estimation,
        "peak_mem_used ({peak_mem}) should be >= size_estimation ({size_estimation}) \
         because spill read-back temporarily loads full batch into memory"
    );

    // All memory must be released (grow/shrink balanced)
    assert_eq!(
        runtime.memory_pool.reserved(),
        0,
        "All memory should be released after join completes"
    );

    Ok(())
}

/// Verifies spill read-back memory tracking for the single-source path.
///
/// When only ONE buffered batch exists for a key group and it's spilled,
/// `buffered_rows` reads it back. A scoped `MemoryReservation`
/// (via `new_empty()`) tracks the transient memory and releases it on drop.
#[tokio::test]
async fn spill_read_back_single_source() -> Result<()> {
    use arrow::array::Array;

    let left_batch = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let size_estimation = left_batch.get_array_memory_size()
        + Int32Array::from(vec![1, 1]).get_array_memory_size()
        + 2usize.next_power_of_two() * size_of::<usize>()
        + size_of::<std::ops::Range<usize>>()
        + size_of::<usize>();

    // Memory limit too small for a full batch — forces spilling.
    let memory_limit = size_estimation / 2;

    // Multiple distinct keys so each key group has exactly ONE buffered batch.
    // This ensures the single-source path is exercised.
    let left_batches: Vec<RecordBatch> = (0..4)
        .map(|i| {
            build_table_i32(
                ("a1", &vec![i * 2, i * 2 + 1]),
                ("b1", &vec![i, i]),
                ("c1", &vec![100 + i, 101 + i]),
            )
        })
        .collect();
    let left = build_table_from_batches(left_batches);

    // One batch per key — each key group has single source
    let right_batches: Vec<RecordBatch> = (0..4)
        .map(|i| {
            build_table_i32(
                ("a2", &vec![i * 2, i * 2 + 1]),
                ("b2", &vec![i, i]),
                ("c2", &vec![200 + i, 201 + i]),
            )
        })
        .collect();
    let right = build_table_from_batches(right_batches);

    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(memory_limit, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .build_arc()?;

    let session_config = SessionConfig::default().with_batch_size(50);
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(session_config)
            .with_runtime(Arc::clone(&runtime)),
    );

    let join = join_with_options(
        Arc::clone(&left),
        Arc::clone(&right),
        on.clone(),
        Inner,
        sort_options,
        NullEquality::NullEqualsNothing,
    )?;

    let stream = join.execute(0, task_ctx)?;
    let result = common::collect(stream).await.unwrap();

    assert!(!result.is_empty(), "Expected non-empty join result");

    let metrics = join.metrics().unwrap();
    assert!(
        metrics.spill_count().unwrap() > 0,
        "Expected spilling to occur"
    );

    // peak_mem_used should reflect the single-batch read-back
    let peak_mem = metrics
        .sum_by_name("peak_mem_used")
        .map(|m| m.as_usize())
        .unwrap_or(0);
    assert!(
        peak_mem >= size_estimation,
        "peak_mem_used ({peak_mem}) should be >= size_estimation ({size_estimation}) \
         because single-source spill read-back loads full batch"
    );

    // All memory must be released
    assert_eq!(
        runtime.memory_pool.reserved(),
        0,
        "All memory should be released after join completes"
    );

    Ok(())
}

/// Small chunk size so even tiny test spill files are split into several
/// pieces, forcing multiple genuine suspend/resume cycles instead of one.
const PENDING_CHUNK_SIZE: usize = 16;

/// Splits real spill bytes into fixed-size chunks and yields `Poll::Pending`
/// before every chunk
struct PendingChunkedStream {
    chunks: VecDeque<Bytes>,
    yield_pending: bool,
}

impl PendingChunkedStream {
    fn new(bytes: Bytes) -> Self {
        let mut chunks = VecDeque::new();
        if bytes.is_empty() {
            chunks.push_back(bytes);
        } else {
            let mut remaining = bytes;
            while !remaining.is_empty() {
                let take = PENDING_CHUNK_SIZE.min(remaining.len());
                chunks.push_back(remaining.split_to(take));
            }
        }
        Self {
            chunks,
            yield_pending: true,
        }
    }
}

impl Stream for PendingChunkedStream {
    type Item = Result<Bytes>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.yield_pending {
            self.yield_pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        // Pending before every subsequent chunk as well.
        self.yield_pending = true;
        match self.chunks.pop_front() {
            Some(chunk) => Poll::Ready(Some(Ok(chunk))),
            None => Poll::Ready(None),
        }
    }
}

/// A `SpillFile` that delegates everything to a real local spill file,
/// except `read_stream`, which is forced through `PendingChunkedStream`.
struct PendingSpillFile {
    inner: Arc<dyn SpillFile>,
}

impl SpillFile for PendingSpillFile {
    fn path(&self) -> Option<&std::path::Path> {
        self.inner.path()
    }

    fn size(&self) -> Option<u64> {
        self.inner.size()
    }

    fn read_stream(&self) -> Result<Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>> {
        let path = self
            .inner
            .path()
            .expect("PendingSpillFile only wraps local files")
            .to_owned();

        let stream = futures::stream::once(async move {
            tokio::fs::read(&path)
                .await
                .map(Bytes::from)
                .map_err(DataFusionError::IoError)
        })
        .flat_map(
            |read_result| -> Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>> {
                match read_result {
                    Ok(bytes) => Box::pin(PendingChunkedStream::new(bytes)),
                    Err(e) => Box::pin(futures::stream::once(async move { Err(e) })),
                }
            },
        );

        Ok(Box::pin(stream))
    }

    fn open_writer(&self) -> Result<Box<dyn SpillWriter>> {
        self.inner.open_writer()
    }
}

/// Wraps the default `OsTmpDirectory` factory so every spill file it
/// creates is a [`PendingSpillFile`].
struct PendingTempFileFactory {
    inner: Arc<DiskManager>,
}

impl TempFileFactory for PendingTempFileFactory {
    fn create_temp_file(&self, description: &str) -> Result<Arc<dyn SpillFile>> {
        Ok(Arc::new(PendingSpillFile {
            inner: self.inner.create_tmp_file(description)?,
        }))
    }
}

fn pending_disk_manager_builder() -> DiskManagerBuilder {
    let inner = Arc::new(
        DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::OsTmpDirectory)
            .build()
            .unwrap(),
    );
    DiskManagerBuilder::default().with_mode(DiskManagerMode::Custom(Arc::new(
        PendingTempFileFactory { inner },
    )))
}

/// Materializing-side (Inner/Left/Right/Full) coverage: identical to
/// `overallocation_multi_batch_spill`, but every spill read goes through
/// `PendingSpillFile`, so `poll_spilled_batches` must actually hit and
/// recover from `Poll::Pending` mid-read.
#[tokio::test]
async fn materializing_spill_pending_stream() -> Result<()> {
    let left_batch_1 = build_table_i32(
        ("a1", &vec![0, 1]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![4, 5]),
    );
    let left_batch_2 = build_table_i32(
        ("a1", &vec![2, 3]),
        ("b1", &vec![1, 1]),
        ("c1", &vec![6, 7]),
    );
    let right_batch_1 = build_table_i32(
        ("a2", &vec![0, 10]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![50, 60]),
    );
    let right_batch_2 = build_table_i32(
        ("a2", &vec![20, 30]),
        ("b2", &vec![1, 1]),
        ("c2", &vec![70, 80]),
    );
    let left = build_table_from_batches(vec![left_batch_1, left_batch_2]);
    let right = build_table_from_batches(vec![right_batch_1, right_batch_2]);
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(500, 1.0)
        .with_disk_manager_builder(pending_disk_manager_builder())
        .build_arc()?;

    for join_type in [Inner, Left, Right, Full] {
        let task_ctx =
            Arc::new(TaskContext::default().with_runtime(Arc::clone(&runtime)));
        let join = join_with_options(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join.execute(0, task_ctx)?;
        let spilled_result = common::collect(stream).await.unwrap();

        let metrics = join.metrics().unwrap();
        assert!(
            metrics.spill_count().unwrap() > 0,
            "expected spill_count > 0 for {join_type:?}"
        );

        // Compare against a no-spill run to make sure waiting on the
        // spill reads didn't corrupt or drop any data.
        let task_ctx_no_spill = Arc::new(TaskContext::default());
        let join_no_spill = join_with_options(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join_no_spill.execute(0, task_ctx_no_spill)?;
        let no_spill_result = common::collect(stream).await.unwrap();

        assert_eq!(
            spilled_result, no_spill_result,
            "Pending-forced spill read produced different results for {join_type:?}"
        );
    }

    Ok(())
}

/// Bitwise-side (Semi/Anti) coverage: identical to `bitwise_spill_with_filter`,
/// but every spill read goes through `PendingSpillFile`, so reading the
/// spilled inner rows back must actually hit and recover from `Poll::Pending`
/// mid-read.
#[tokio::test]
async fn bitwise_spill_pending_stream() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3, 4, 5, 6]),
        ("b1", &vec![1, 2, 3, 4, 5, 6]),
        ("c1", &vec![4, 5, 6, 7, 8, 9]),
    );
    let right = build_table(
        ("a2", &vec![10, 20, 30, 40, 50]),
        ("b1", &vec![1, 3, 4, 6, 8]),
        ("c2", &vec![50, 60, 70, 80, 90]),
    );
    let on = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema())?) as _,
    )];
    let sort_options = vec![SortOptions::default(); on.len()];

    // c1 < c2 is always true for matching keys — same filter as
    // bitwise_spill_with_filter, so the inner key group is buffered
    // (and spilled) rather than short-circuited.
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c1", 0)),
            Operator::Lt,
            Arc::new(Column::new("c2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, false),
            Field::new("c2", DataType::Int32, false),
        ])),
    );

    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1, 1.0)
        .with_disk_manager_builder(pending_disk_manager_builder())
        .build_arc()?;

    for join_type in [LeftSemi, LeftAnti, RightSemi, RightAnti] {
        let task_ctx =
            Arc::new(TaskContext::default().with_runtime(Arc::clone(&runtime)));
        let join = SortMergeJoinExec::try_new(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            Some(filter.clone()),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join.execute(0, task_ctx)?;
        let spilled_result = common::collect(stream).await.unwrap();

        let metrics = join.metrics().unwrap();
        assert!(
            metrics.spill_count().unwrap() > 0,
            "expected spill_count > 0 for {join_type:?}"
        );

        let task_ctx_no_spill = Arc::new(TaskContext::default());
        let join_no_spill = SortMergeJoinExec::try_new(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            Some(filter.clone()),
            join_type,
            sort_options.clone(),
            NullEquality::NullEqualsNothing,
        )?;
        let stream = join_no_spill.execute(0, task_ctx_no_spill)?;
        let no_spill_result = common::collect(stream).await.unwrap();

        assert_eq!(
            spilled_result, no_spill_result,
            "Pending-forced spill read produced different results for {join_type:?}"
        );
    }

    Ok(())
}

/// A projection names the columns to emit, so swapping the inputs must renumber it
/// rather than leave it pointing at the columns the other side now occupies.
#[tokio::test]
async fn swap_inputs_swaps_the_projection() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![10, 20, 30]),
        ("c1", &vec![100, 200, 300]),
    );
    let right = build_table(
        ("a2", &vec![1, 2, 3]),
        ("b2", &vec![11, 22, 33]),
        ("c2", &vec![111, 222, 333]),
    );
    let on: JoinOn = vec![(
        Arc::new(Column::new("a1", 0)) as _,
        Arc::new(Column::new("a2", 0)) as _,
    )];
    // One column from each side, in an order that tells the two sides apart.
    let join = SortMergeJoinExec::try_new(
        left,
        right,
        on,
        None,
        Inner,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?
    .with_projection(Some(vec![4, 2]))?;

    let swapped = join.swap_inputs()?;
    assert_eq!(
        swapped.schema().fields(),
        join.schema().fields(),
        "swapping must not change what the join emits"
    );

    let task_ctx = Arc::new(TaskContext::default());
    let expected = common::collect(join.execute(0, Arc::clone(&task_ctx))?).await?;
    let actual = common::collect(swapped.execute(0, task_ctx)?).await?;
    assert_eq!(expected, actual);

    Ok(())
}

/// Swapping the inputs swaps the filter too, which lists its right columns before
/// its left ones afterwards. The swapped join must still evaluate the same predicate.
#[tokio::test]
async fn swap_inputs_swaps_the_filter() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3, 4]), // 4 does not exist on the right
        ("b1", &vec![10, 20, 30, 40]),
        ("c1", &vec![100, 200, 300, 400]),
    );
    let right = build_table(
        ("a2", &vec![1, 2, 3, 5]), // 5 does not exist on the left
        ("b2", &vec![11, 15, 33, 55]),
        ("c2", &vec![111, 222, 333, 555]),
    );
    let on: JoinOn = vec![(
        Arc::new(Column::new("a1", 0)) as _,
        Arc::new(Column::new("a2", 0)) as _,
    )];
    // b1 > b2 holds for key 2 alone, and b2 > b1 for keys 1 and 3, so reading the
    // two columns from the wrong sides changes the result.
    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b1", 0)),
            Operator::Gt,
            Arc::new(Column::new("b2", 1)),
        )),
        vec![
            ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 1,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("b1", DataType::Int32, true),
            Field::new("b2", DataType::Int32, true),
        ])),
    );

    for join_type in [
        Inner, Left, Right, Full, LeftSemi, LeftAnti, RightSemi, RightAnti,
    ] {
        let join = SortMergeJoinExec::try_new(
            Arc::clone(&left),
            Arc::clone(&right),
            on.clone(),
            Some(filter.clone()),
            join_type,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?;

        let swapped = join.swap_inputs()?;
        assert_eq!(
            swapped.schema().fields(),
            join.schema().fields(),
            "swapping must not change what the {join_type:?} join emits"
        );

        let task_ctx = Arc::new(TaskContext::default());
        let expected = common::collect(join.execute(0, Arc::clone(&task_ctx))?).await?;
        let actual = common::collect(swapped.execute(0, task_ctx)?).await?;
        // Swapping changes which side is streamed, and with it the row order.
        assert_eq!(
            batches_to_sort_string(&expected),
            batches_to_sort_string(&actual),
            "swapping must not change the result of the {join_type:?} join"
        );
    }

    Ok(())
}

/// An empty projection still changes the output schema, and the row count has to
/// survive it: `SELECT count(1)` over a join needs the rows but none of the columns.
#[tokio::test]
async fn an_empty_projection_keeps_the_rows() -> Result<()> {
    let left = build_table(
        ("a1", &vec![1, 2, 3]),
        ("b1", &vec![10, 20, 30]),
        ("c1", &vec![100, 200, 300]),
    );
    let right = build_table(
        ("a2", &vec![1, 2, 3]),
        ("b2", &vec![11, 22, 33]),
        ("c2", &vec![111, 222, 333]),
    );
    let on: JoinOn = vec![(
        Arc::new(Column::new("a1", 0)) as _,
        Arc::new(Column::new("a2", 0)) as _,
    )];
    let join = SortMergeJoinExec::try_new(
        left,
        right,
        on,
        None,
        Inner,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?
    .with_projection(Some(vec![]))?;

    assert_eq!(join.schema().fields().len(), 0);
    let batches =
        common::collect(join.execute(0, Arc::new(TaskContext::default()))?).await?;
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 3);

    Ok(())
}

/// Number of distinct join keys used by the streamed-order regression tests.
const ORDER_KEYS: i32 = 7;

/// Streamed side of the streamed-order tests: one row per key, ascending.
fn order_unique_side(names: [&str; 3]) -> RecordBatch {
    let keys: Vec<i32> = (0..ORDER_KEYS).collect();
    build_table_i32((names[0], &keys), (names[1], &keys), (names[2], &keys))
}

/// Buffered side of the streamed-order tests.
///
/// Keys 0..5 carry 20 rows each — wide enough that the deferred-filter gate
/// fires once per key and leaves a partial batch sitting in `output` — while
/// keys 5 and 6 carry a single row each, so their output only ever leaves
/// through the final flush. Mixing the two paths is what exposes reordering
/// between them.
fn order_skewed_side(names: [&str; 3]) -> RecordBatch {
    let (mut a, mut b, mut c) = (vec![], vec![], vec![]);
    for k in 0..ORDER_KEYS {
        for j in 0..if k < 5 { 20 } else { 1 } {
            a.push(k * 100 + j);
            b.push(k);
            c.push(j);
        }
    }
    build_table_i32((names[0], &a), (names[1], &b), (names[2], &c))
}

/// Run a deferred-filtered outer join over the skew shape above and return
/// the streamed key column of the output, concatenated across batches.
///
/// The filter is `<filter_column> < filter_lt` over the intermediate schema.
async fn collect_streamed_keys(
    join_type: JoinType,
    filter_column: ColumnIndex,
    filter_lt: i32,
) -> Result<Vec<i32>> {
    // RIGHT streams its *right* input (`maintains_input_order = [false, true]`),
    // so the duplicate groups always belong on whichever side is buffered.
    let (left, right) = if join_type == Right {
        (
            order_skewed_side(["a1", "b1", "c1"]),
            order_unique_side(["a2", "b2", "c2"]),
        )
    } else {
        (
            order_unique_side(["a1", "b1", "c1"]),
            order_skewed_side(["a2", "b2", "c2"]),
        )
    };

    let (left_schema, right_schema) = (left.schema(), right.schema());
    let left = TestMemoryExec::try_new_exec(&[vec![left]], left_schema, None)?;
    let right = TestMemoryExec::try_new_exec(&[vec![right]], right_schema, None)?;

    let on: JoinOn = vec![(
        Arc::new(Column::new_with_schema("b1", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("b2", &right.schema())?) as _,
    )];

    let filter = JoinFilter::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("x", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(filter_lt)))),
        )) as PhysicalExprRef,
        vec![filter_column],
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)])),
    );

    let join = SortMergeJoinExec::try_new(
        left,
        right,
        on,
        Some(filter),
        join_type,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?;

    // A small batch size keeps the gate firing often enough to interleave the
    // two output paths.
    let task_ctx = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::default().with_batch_size(8)),
    );
    let batches = common::collect(join.execute(0, task_ctx)?).await?;

    // Output is always [left cols.., right cols..], so the streamed key is
    // `a2` at index 3 for RIGHT and `a1` at index 0 otherwise.
    let key_col = if join_type == Right { 3 } else { 0 };
    Ok(batches
        .iter()
        .flat_map(|b| {
            b.column(key_col)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect())
}

/// `a1 < 0`, which never passes — so every streamed row is emitted
/// null-joined by the deferred-filtering pipeline.
fn never_passing_filter() -> (ColumnIndex, i32) {
    (
        ColumnIndex {
            index: 0,
            side: JoinSide::Left,
        },
        0,
    )
}

/// Regression test: deferred-filtered outer joins must not reorder their
/// output.
///
/// `LEFT JOIN` advertises `maintains_input_order = [true, false]`, so the
/// output must stay ordered on the streamed side. The final flush used to
/// emit its batch directly instead of through the `output` coalescer, so any
/// rows still buffered there from an earlier flush were emitted *after* it.
#[tokio::test]
async fn left_join_with_filter_preserves_streamed_order() -> Result<()> {
    let (filter_column, filter_lt) = never_passing_filter();
    let streamed_keys = collect_streamed_keys(Left, filter_column, filter_lt).await?;

    assert_eq!(
        streamed_keys,
        (0..ORDER_KEYS).collect::<Vec<_>>(),
        "LEFT JOIN output must stay ordered on the streamed side"
    );
    Ok(())
}

/// Mirror of [`left_join_with_filter_preserves_streamed_order`] for
/// `RIGHT JOIN`, which advertises `maintains_input_order = [false, true]` and
/// therefore streams its *right* input.
#[tokio::test]
async fn right_join_with_filter_preserves_streamed_order() -> Result<()> {
    let (filter_column, filter_lt) = never_passing_filter();
    let streamed_keys = collect_streamed_keys(Right, filter_column, filter_lt).await?;

    assert_eq!(
        streamed_keys,
        (0..ORDER_KEYS).collect::<Vec<_>>(),
        "RIGHT JOIN output must stay ordered on the streamed side"
    );
    Ok(())
}

/// Same shape, but with a filter that passes for *some* rows. The all-fail
/// cases above only exercise the null-joined path; here matched rows survive
/// the filter too, so the output mixes filter-passing and null-joined rows.
#[tokio::test]
async fn left_join_with_partial_filter_preserves_streamed_order() -> Result<()> {
    // `c2 < 3`: keys 0..5 keep three of their twenty buffered rows, keys 5
    // and 6 keep their single row.
    let filter_column = ColumnIndex {
        index: 2,
        side: JoinSide::Right,
    };
    let streamed_keys = collect_streamed_keys(Left, filter_column, 3).await?;

    let expected: Vec<i32> = (0..ORDER_KEYS)
        .flat_map(|k| std::iter::repeat_n(k, if k < 5 { 3 } else { 1 }))
        .collect();
    assert_eq!(
        streamed_keys, expected,
        "LEFT JOIN output must stay ordered on the streamed side, \
         with every surviving match present exactly once"
    );
    Ok(())
}

// ============================================================================
// Early filtering of Inner joins
// ============================================================================

/// Rows for the early-filtering tests, sorted by the key column `names[0]`: key
/// `k` of `0..keys` has `rows_per_key(k)` rows. `names[1]` is the row number and
/// `names[2]` a pseudo-random value in `0..1000` that is NULL in every 37th row.
/// The rows are split into batches of `rows_per_batch`.
fn early_filtering_batches(
    names: [&str; 3],
    keys: i32,
    rows_per_key: impl Fn(i32) -> usize,
    seed: u64,
    rows_per_batch: usize,
) -> (Vec<RecordBatch>, SchemaRef) {
    let mut key_values = vec![];
    let mut row_numbers = vec![];
    let mut values = vec![];
    let mut state = seed;
    for key in 0..keys {
        for _ in 0..rows_per_key(key) {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let row = key_values.len() as i32;
            key_values.push(key);
            row_numbers.push(row);
            values.push((row % 37 != 0).then_some(((state >> 33) % 1000) as i32));
        }
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new(names[0], DataType::Int32, false),
        Field::new(names[1], DataType::Int32, false),
        Field::new(names[2], DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(key_values)),
            Arc::new(Int32Array::from(row_numbers)),
            Arc::new(Int32Array::from(values)),
        ],
    )
    .unwrap();
    let batches = (0..batch.num_rows())
        .step_by(rows_per_batch)
        .map(|offset| batch.slice(offset, rows_per_batch.min(batch.num_rows() - offset)))
        .collect();
    (batches, schema)
}

/// Inputs for the early-filtering tests. Every third key has a group of 600
/// buffered rows, which the 250-row buffered batches split, so that a freeze
/// gathers its pairs from several buffered batches. The other keys have groups of
/// one or two buffered rows. Keys repeat up to four times on the streamed side.
/// Only the left side has keys 40 to 43, which follow the right side's last key,
/// and only the right side has every seventh key from 3, so that outer joins also
/// emit rows without a match.
fn early_filtering_inputs()
-> ((Vec<RecordBatch>, SchemaRef), (Vec<RecordBatch>, SchemaRef)) {
    let left = early_filtering_batches(
        ["a1", "b1", "c1"],
        44,
        |k| if k % 7 == 3 { 0 } else { 1 + (k % 4) as usize },
        1,
        7,
    );
    let right = early_filtering_batches(
        ["a2", "b2", "c2"],
        40,
        |k| if k % 3 == 0 { 600 } else { (k % 3) as usize },
        2,
        250,
    );
    (left, right)
}

/// A join with an embedded projection materializes only the columns that the
/// projection keeps. It must return the same rows, in the same order, as the
/// join without it followed by the projection, for every join type that
/// materializes pairs, with and without a filter, and for projections that
/// reorder the columns, repeat one, drop the filter's columns, or keep none.
#[tokio::test]
async fn join_with_projection_matches_projected_join() -> Result<()> {
    let ((left_batches, left_schema), (right_batches, right_schema)) =
        early_filtering_inputs();
    let on = early_filtering_on(&left_schema, &right_schema)?;
    let filters = [
        None,
        Some(interleaved_early_filter(&left_schema, &right_schema)),
    ];
    // Columns of the join schema `a1, b1, c1, a2, b2, c2`
    let projections: [&[usize]; 4] = [&[5, 1], &[2, 2, 4], &[0, 3], &[]];
    for join_type in [Inner, Left, Right, Full] {
        for filter in &filters {
            let join = SortMergeJoinExec::try_new(
                build_table_from_batches(left_batches.clone()),
                build_table_from_batches(right_batches.clone()),
                on.clone(),
                filter.clone(),
                join_type,
                vec![SortOptions::default()],
                NullEquality::NullEqualsNothing,
            )?;
            for batch_size in [7, 8192] {
                let task_ctx = Arc::new(TaskContext::default().with_session_config(
                    SessionConfig::new().with_batch_size(batch_size),
                ));
                let unprojected =
                    common::collect(join.execute(0, Arc::clone(&task_ctx))?).await?;
                let unprojected =
                    arrow::compute::concat_batches(&join.schema(), &unprojected)?;
                assert_eq!(
                    [0, 3].map(|c| unprojected.column(c).null_count() > 0),
                    [
                        matches!(join_type, Right | Full),
                        matches!(join_type, Left | Full)
                    ],
                    "which sides of the {join_type} join emit rows without a match"
                );
                for projection in projections {
                    let projected = join.with_projection(Some(projection.to_vec()))?;
                    let output =
                        common::collect(projected.execute(0, Arc::clone(&task_ctx))?)
                            .await?;
                    assert_eq!(
                        arrow::compute::concat_batches(&projected.schema(), &output)?,
                        unprojected.project(projection)?,
                        "{join_type} join, filter {filter:?}, projection {projection:?}, \
                         batch_size {batch_size}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A filter whose intermediate columns are the named columns of the two inputs,
/// in order. Each name belongs to one of the schemas.
fn early_filter(
    expression: PhysicalExprRef,
    names: &[&str],
    left_schema: &Schema,
    right_schema: &Schema,
) -> JoinFilter {
    let (column_indices, fields): (Vec<_>, Vec<_>) = names
        .iter()
        .map(|&name| {
            let (side, (index, field)) = match left_schema.column_with_name(name) {
                Some(column) => (JoinSide::Left, column),
                None => (
                    JoinSide::Right,
                    right_schema.column_with_name(name).unwrap(),
                ),
            };
            (ColumnIndex { index, side }, field.clone())
        })
        .unzip();
    JoinFilter::new(expression, column_indices, Arc::new(Schema::new(fields)))
}

/// The filter `c2 > c1 AND b1 % 2 = b2 % 2`, whose intermediate columns are in
/// the order `c2, c1, b1, b2`, so that they alternate between the join sides.
fn interleaved_early_filter(left_schema: &Schema, right_schema: &Schema) -> JoinFilter {
    let parity = |name: &str, index: usize| -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new(name, index)),
            Operator::Modulo,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
        ))
    };
    let expression = Arc::new(BinaryExpr::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("c2", 0)),
            Operator::Gt,
            Arc::new(Column::new("c1", 1)),
        )),
        Operator::And,
        Arc::new(BinaryExpr::new(
            parity("b1", 2),
            Operator::Eq,
            parity("b2", 3),
        )),
    ));
    early_filter(
        expression,
        &["c2", "c1", "b1", "b2"],
        left_schema,
        right_schema,
    )
}

/// The filter `a2 = a1 AND (c2 <> c1 OR b2 < b1)`, with its intermediate columns
/// in the order `b2, b1, c2, c1, a2, a1`. The join keys are always equal, so it
/// rejects only the few pairs with a NULL or equal `c` and keeps most pairs. It
/// reads all six output columns, so the join materializes whole batches and
/// filters them (see `filter_first`).
fn high_pass_early_filter(left_schema: &Schema, right_schema: &Schema) -> JoinFilter {
    let expression = Arc::new(BinaryExpr::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a2", 4)),
            Operator::Eq,
            Arc::new(Column::new("a1", 5)),
        )),
        Operator::And,
        Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c2", 2)),
                Operator::NotEq,
                Arc::new(Column::new("c1", 3)),
            )),
            Operator::Or,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("b2", 0)),
                Operator::Lt,
                Arc::new(Column::new("b1", 1)),
            )),
        )),
    ));
    early_filter(
        expression,
        &["b2", "b1", "c2", "c1", "a2", "a1"],
        left_schema,
        right_schema,
    )
}

/// A filter that reads no columns and always evaluates to `value`.
fn column_free_early_filter(value: bool) -> JoinFilter {
    JoinFilter::new(
        Arc::new(Literal::new(ScalarValue::Boolean(Some(value)))),
        vec![],
        Arc::new(Schema::empty()),
    )
}

fn early_filtering_on(left_schema: &Schema, right_schema: &Schema) -> Result<JoinOn> {
    Ok(vec![(
        Arc::new(Column::new_with_schema("a1", left_schema)?) as _,
        Arc::new(Column::new_with_schema("a2", right_schema)?) as _,
    )])
}

/// Asserts that the pairs of `batches` ascend on `(b1, b2)`, the row numbers of
/// the two inputs: an Inner join keeps the streamed order, and the buffered order
/// within each streamed row.
fn assert_streamed_order(batches: &[RecordBatch]) {
    let column = |b: &RecordBatch, i: usize| {
        b.column(i)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    };
    let pairs: Vec<(i32, i32)> = batches
        .iter()
        .flat_map(|b| column(b, 1).into_iter().zip(column(b, 4)))
        .collect();
    assert!(
        pairs.is_sorted(),
        "Inner join output must keep the order of both inputs"
    );
}

/// An Inner join with a filter filters the pairs of each freeze before it
/// materializes them. It must keep the same pairs as a hash join whatever the
/// batch size, which decides where a freeze cuts a group, and whatever the order
/// of the filter's columns. The pseudo-random values pass `c2 > c1` for about
/// half of the pairs, and their NULLs pass for none. Freezes that materialize
/// whole batches are covered by the high-pass filter and by the single pairs of
/// `batch_size` 1, whose indices form ranges. A filter that reads no columns must
/// still run for every pair.
#[tokio::test]
async fn join_inner_early_filtering_matches_hash_join() -> Result<()> {
    let ((left_batches, left_schema), (right_batches, right_schema)) =
        early_filtering_inputs();
    let on = early_filtering_on(&left_schema, &right_schema)?;
    // Each filter with whether it keeps any pair of these inputs.
    let filters = [
        (interleaved_early_filter(&left_schema, &right_schema), true),
        (high_pass_early_filter(&left_schema, &right_schema), true),
        (column_free_early_filter(true), true),
        (column_free_early_filter(false), false),
    ];
    for (filter, keeps_pairs) in filters {
        for batch_size in [1, 7, 300, 8192] {
            let (stream, expected) = join_get_stream_and_get_expected(
                build_table_from_batches(left_batches.clone()),
                build_table_from_batches(right_batches.clone()),
                build_table_from_batches(left_batches.clone()),
                build_table_from_batches(right_batches.clone()),
                on.clone(),
                Inner,
                Some(filter.clone()),
                batch_size,
            )
            .await?;
            let output = common::collect(stream).await?;
            assert_eq!(expected.num_rows() > 0, keeps_pairs, "filter {filter}");
            assert_streamed_order(&output);
            assert_eq!(
                prepare_record_batches_for_cmp(&expected.schema(), output),
                expected,
                "filter {filter} with batch_size {batch_size}"
            );
        }
    }
    Ok(())
}
