// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, StringArray};
use arrow::compute::{SortColumn, SortOptions, concat_batches, lexsort_to_indices, take};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::physical_plan::InputOrderMode::{Linear, PartiallySorted, Sorted};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::{
    BoundedWindowAggExec, WindowAggExec, create_window_expr, schema_add_window_field,
};
use datafusion::physical_plan::{InputOrderMode, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::HashMap;
use datafusion_common::{Result, ScalarValue};
use datafusion_common_runtime::SpawnedTask;
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_expr::{
    Operator, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
};
use datafusion_functions_aggregate::average::avg_udaf;
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_functions_window::lead_lag::{lag_udwf, lead_udwf};
use datafusion_functions_window::nth_value::{
    first_value_udwf, last_value_udwf, nth_value_udwf,
};
use datafusion_functions_window::rank::{dense_rank_udwf, rank_udwf};
use datafusion_physical_expr::expressions::{binary, cast, col, lit};
use datafusion_physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion_physical_expr_common::sort_expr::LexOrdering;

use rand::distr::Alphanumeric;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use test_utils::add_empty_batches;

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn window_bounded_window_random_comparison() -> Result<()> {
    // make_staggered_batches gives result sorted according to a, b, c
    // In the test cases first entry represents partition by columns
    // Second entry represents order by columns.
    // Third entry represents search mode.
    // In sorted mode physical plans are in the form for WindowAggExec
    //```
    // WindowAggExec
    //   DataSourceExec]
    // ```
    // and in the form for BoundedWindowAggExec
    // ```
    // BoundedWindowAggExec
    //   DataSourceExec
    // ```
    // In Linear and PartiallySorted mode physical plans are in the form for WindowAggExec
    //```
    // WindowAggExec
    //   SortExec(required by window function)
    //     DataSourceExec]
    // ```
    // and in the form for BoundedWindowAggExec
    // ```
    // BoundedWindowAggExec
    //   DataSourceExec
    // ```
    let test_cases = vec![
        (vec!["a"], vec!["a"], Sorted),
        (vec!["a"], vec!["b"], Sorted),
        (vec!["a"], vec!["a", "b"], Sorted),
        (vec!["a"], vec!["b", "c"], Sorted),
        (vec!["a"], vec!["a", "b", "c"], Sorted),
        (vec!["b"], vec!["a"], Linear),
        (vec!["b"], vec!["a", "b"], Linear),
        (vec!["b"], vec!["a", "c"], Linear),
        (vec!["b"], vec!["a", "b", "c"], Linear),
        (vec!["c"], vec!["a"], Linear),
        (vec!["c"], vec!["a", "b"], Linear),
        (vec!["c"], vec!["a", "c"], Linear),
        (vec!["c"], vec!["a", "b", "c"], Linear),
        (vec!["b", "a"], vec!["a"], Sorted),
        (vec!["b", "a"], vec!["b"], Sorted),
        (vec!["b", "a"], vec!["c"], Sorted),
        (vec!["b", "a"], vec!["a", "b"], Sorted),
        (vec!["b", "a"], vec!["b", "c"], Sorted),
        (vec!["b", "a"], vec!["a", "c"], Sorted),
        (vec!["b", "a"], vec!["a", "b", "c"], Sorted),
        (vec!["c", "b"], vec!["a"], Linear),
        (vec!["c", "b"], vec!["a", "b"], Linear),
        (vec!["c", "b"], vec!["a", "c"], Linear),
        (vec!["c", "b"], vec!["a", "b", "c"], Linear),
        (vec!["c", "a"], vec!["a"], PartiallySorted(vec![1])),
        (vec!["c", "a"], vec!["b"], PartiallySorted(vec![1])),
        (vec!["c", "a"], vec!["c"], PartiallySorted(vec![1])),
        (vec!["c", "a"], vec!["a", "b"], PartiallySorted(vec![1])),
        (vec!["c", "a"], vec!["b", "c"], PartiallySorted(vec![1])),
        (vec!["c", "a"], vec!["a", "c"], PartiallySorted(vec![1])),
        (
            vec!["c", "a"],
            vec!["a", "b", "c"],
            PartiallySorted(vec![1]),
        ),
        (vec!["c", "b", "a"], vec!["a"], Sorted),
        (vec!["c", "b", "a"], vec!["b"], Sorted),
        (vec!["c", "b", "a"], vec!["c"], Sorted),
        (vec!["c", "b", "a"], vec!["a", "b"], Sorted),
        (vec!["c", "b", "a"], vec!["b", "c"], Sorted),
        (vec!["c", "b", "a"], vec!["a", "c"], Sorted),
        (vec!["c", "b", "a"], vec!["a", "b", "c"], Sorted),
    ];
    let n = 300;
    let n_distincts = vec![10, 20];
    for n_distinct in n_distincts {
        let mut handles = Vec::new();
        for i in 0..n {
            let idx = i % test_cases.len();
            // Change the NULL rate after each pass through `test_cases`, so that
            // each test case runs with each NULL rate.
            let null_pct = NULL_PCTS[(i / test_cases.len()) % NULL_PCTS.len()];
            let sort_options = random_sort_options(i as u64);
            let (pb_cols, ob_cols, search_mode) = test_cases[idx].clone();
            let job = SpawnedTask::spawn(run_window_test(
                make_staggered_batches::<true>(
                    1000,
                    n_distinct,
                    null_pct,
                    sort_options,
                    i as u64,
                ),
                i as u64,
                null_pct,
                sort_options,
                pb_cols,
                ob_cols,
                search_mode,
            ));
            handles.push(job);
        }
        for job in handles {
            job.join().await.unwrap()?;
        }
    }
    Ok(())
}

// This tests whether we can generate bounded window results for each input
// batch immediately for causal window frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn bounded_window_causal_non_causal() -> Result<()> {
    let session_config = SessionConfig::new();
    let ctx = SessionContext::new_with_config(session_config);
    // This test examines only the output batch sizes and has no ORDER BY.
    // NULL values do not change the result of this test.
    let mut batches = make_staggered_batches::<true>(
        1000,
        10,
        0.0,
        [SortOptions::default(); 3],
        23_u64,
    );
    // Remove empty batches:
    batches.retain(|batch| batch.num_rows() > 0);
    let schema = batches[0].schema();
    let memory_exec =
        MemorySourceConfig::try_new_exec(&[batches.clone()], schema.clone(), None)?;

    // Different window functions to test causality
    let window_functions = vec![
        // Simulate cases of the following form:
        // COUNT(x) OVER (
        //     ROWS BETWEEN UNBOUNDED PRECEDING AND <end_bound> PRECEDING/FOLLOWING
        // )
        (
            // Window function
            WindowFunctionDefinition::AggregateUDF(count_udaf()),
            // its name
            "count",
            // window function argument
            vec![col("x", &schema)?],
            // Expected causality, for None cases causality will be determined from window frame boundaries
            None,
        ),
        // Simulate cases of the following form:
        // ROW_NUMBER() OVER (
        //     ROWS BETWEEN UNBOUNDED PRECEDING AND <end_bound> PRECEDING/FOLLOWING
        // )
        (
            // user-defined window function
            WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            // its name
            "row_number",
            // no argument
            vec![],
            // Expected causality, for None cases causality will be determined from window frame boundaries
            Some(true),
        ),
        // Simulate cases of the following form:
        // LAG(x) OVER (
        //     ROWS BETWEEN UNBOUNDED PRECEDING AND <end_bound> PRECEDING/FOLLOWING
        // )
        (
            // Window function
            WindowFunctionDefinition::WindowUDF(lag_udwf()),
            // its name
            "LAG",
            // no argument
            vec![col("x", &schema)?],
            // Expected causality, for None cases causality will be determined from window frame boundaries
            Some(true),
        ),
        // Simulate cases of the following form:
        // LEAD(x) OVER (
        //     ROWS BETWEEN UNBOUNDED PRECEDING AND <end_bound> PRECEDING/FOLLOWING
        // )
        (
            // Window function
            WindowFunctionDefinition::WindowUDF(lead_udwf()),
            // its name
            "LEAD",
            // no argument
            vec![col("x", &schema)?],
            // Expected causality, for None cases causality will be determined from window frame boundaries
            Some(false),
        ),
        // Simulate cases of the following form:
        // RANK() OVER (
        //     ROWS BETWEEN UNBOUNDED PRECEDING AND <end_bound> PRECEDING/FOLLOWING
        // )
        (
            // Window function
            WindowFunctionDefinition::WindowUDF(rank_udwf()),
            // its name
            "rank",
            // no argument
            vec![],
            // Expected causality, for None cases causality will be determined from window frame boundaries
            Some(true),
        ),
        // Simulate cases of the following form:
        // DENSE_RANK() OVER (
        //     ROWS BETWEEN UNBOUNDED PRECEDING AND <end_bound> PRECEDING/FOLLOWING
        // )
        (
            // Window function
            WindowFunctionDefinition::WindowUDF(dense_rank_udwf()),
            // its name
            "dense_rank",
            // no argument
            vec![],
            // Expected causality, for None cases causality will be determined from window frame boundaries
            Some(true),
        ),
    ];

    let partitionby_exprs = vec![];
    // Window frame starts with "UNBOUNDED PRECEDING":
    let start_bound = WindowFrameBound::Preceding(ScalarValue::UInt64(None));

    for (window_fn, fn_name, args, expected_causal) in window_functions {
        for is_preceding in [false, true] {
            for end_bound in [0, 1, 2, 3] {
                let end_bound = if is_preceding {
                    WindowFrameBound::Preceding(ScalarValue::UInt64(Some(end_bound)))
                } else {
                    WindowFrameBound::Following(ScalarValue::UInt64(Some(end_bound)))
                };
                let window_frame = WindowFrame::new_bounds(
                    WindowFrameUnits::Rows,
                    start_bound.clone(),
                    end_bound,
                );
                let causal = if let Some(expected_causal) = expected_causal {
                    expected_causal
                } else {
                    // If there is no expected causality
                    // calculate it from window frame
                    window_frame.is_causal()
                };

                let extended_schema =
                    schema_add_window_field(&args, &schema, &window_fn, fn_name)?;

                let window_expr = create_window_expr(
                    &window_fn,
                    fn_name.to_string(),
                    &args,
                    &partitionby_exprs,
                    &[],
                    Arc::new(window_frame),
                    extended_schema,
                    false,
                    false,
                    None,
                )?;
                let running_window_exec = Arc::new(BoundedWindowAggExec::try_new(
                    vec![window_expr],
                    memory_exec.clone(),
                    Linear,
                    false,
                )?);
                let task_ctx = ctx.task_ctx();
                let collected_results = collect(running_window_exec, task_ctx).await?;
                let input_batch_sizes = batches
                    .iter()
                    .map(|batch| batch.num_rows())
                    .collect::<Vec<_>>();
                let result_batch_sizes = collected_results
                    .iter()
                    .map(|batch| batch.num_rows())
                    .collect::<Vec<_>>();
                // There should be no empty batches at results
                assert!(result_batch_sizes.iter().all(|e| *e > 0));
                if causal {
                    // For causal window frames, we can generate results immediately
                    // for each input batch. Hence, batch sizes should match.
                    assert_eq!(input_batch_sizes, result_batch_sizes);
                } else {
                    // For non-causal window frames, we cannot generate results
                    // immediately for each input batch. Hence, batch sizes shouldn't
                    // match.
                    assert_ne!(input_batch_sizes, result_batch_sizes);
                }
            }
        }
    }

    Ok(())
}

fn get_random_function(
    schema: &SchemaRef,
    rng: &mut StdRng,
    is_linear: bool,
) -> (WindowFunctionDefinition, Vec<Arc<dyn PhysicalExpr>>, String) {
    let arg = if is_linear {
        // In linear test for the test version with WindowAggExec we use insert SortExecs to the plan to be able to generate
        // same result with BoundedWindowAggExec which doesn't use any SortExec. To make result
        // non-dependent on table order. We should use column a in the window function
        // (Given that we do not use ROWS for the window frame. ROWS also introduces dependency to the table order.).
        col("a", schema).unwrap()
    } else {
        col("x", schema).unwrap()
    };
    let mut window_fn_map = HashMap::new();
    // HashMap values consists of tuple first element is WindowFunction, second is additional argument
    // window function requires if any. For most of the window functions additional argument is empty
    window_fn_map.insert(
        "sum",
        (
            WindowFunctionDefinition::AggregateUDF(sum_udaf()),
            vec![arg.clone()],
        ),
    );
    window_fn_map.insert(
        "count",
        (
            WindowFunctionDefinition::AggregateUDF(count_udaf()),
            vec![arg.clone()],
        ),
    );
    window_fn_map.insert(
        "min",
        (
            WindowFunctionDefinition::AggregateUDF(min_udaf()),
            vec![arg.clone()],
        ),
    );
    window_fn_map.insert(
        "max",
        (
            WindowFunctionDefinition::AggregateUDF(max_udaf()),
            vec![arg.clone()],
        ),
    );
    if !is_linear {
        // row_number, rank, lead, lag doesn't use its window frame to calculate result. Their results are calculated
        // according to table scan order. This adds the dependency to table order. Hence do not use these functions in
        // Partition by linear test.
        window_fn_map.insert(
            "row_number",
            (
                WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                vec![],
            ),
        );
        window_fn_map.insert(
            "rank",
            (WindowFunctionDefinition::WindowUDF(rank_udwf()), vec![]),
        );
        window_fn_map.insert(
            "dense_rank",
            (
                WindowFunctionDefinition::WindowUDF(dense_rank_udwf()),
                vec![],
            ),
        );
        window_fn_map.insert(
            "lead",
            (
                WindowFunctionDefinition::WindowUDF(lead_udwf()),
                vec![
                    arg.clone(),
                    lit(ScalarValue::Int64(Some(rng.random_range(1..10)))),
                    lit(ScalarValue::Int64(Some(rng.random_range(1..1000)))),
                ],
            ),
        );
        window_fn_map.insert(
            "lag",
            (
                WindowFunctionDefinition::WindowUDF(lag_udwf()),
                vec![
                    arg.clone(),
                    lit(ScalarValue::Int64(Some(rng.random_range(1..10)))),
                    lit(ScalarValue::Int64(Some(rng.random_range(1..1000)))),
                ],
            ),
        );
    }
    window_fn_map.insert(
        "first_value",
        (
            WindowFunctionDefinition::WindowUDF(first_value_udwf()),
            vec![arg.clone()],
        ),
    );
    window_fn_map.insert(
        "last_value",
        (
            WindowFunctionDefinition::WindowUDF(last_value_udwf()),
            vec![arg.clone()],
        ),
    );
    window_fn_map.insert(
        "nth_value",
        (
            WindowFunctionDefinition::WindowUDF(nth_value_udwf()),
            vec![
                arg.clone(),
                lit(ScalarValue::Int64(Some(rng.random_range(1..10)))),
            ],
        ),
    );

    let rand_fn_idx = rng.random_range(0..window_fn_map.len());
    let fn_name = window_fn_map.keys().collect::<Vec<_>>()[rand_fn_idx];
    let (window_fn, args) = window_fn_map.values().collect::<Vec<_>>()[rand_fn_idx];
    let mut args = args.clone();
    if let WindowFunctionDefinition::AggregateUDF(udf) = window_fn
        && !args.is_empty()
    {
        // Do type coercion first argument
        let a = args[0].clone();
        let dt = a.return_field(schema.as_ref()).unwrap();
        let coerced = fields_with_udf(&[dt], udf.as_ref()).unwrap();
        args[0] = cast(a, schema, coerced[0].data_type().clone()).unwrap();
    }

    (window_fn.clone(), args, (*fn_name).to_string())
}

fn get_random_window_frame(rng: &mut StdRng, is_linear: bool) -> WindowFrame {
    struct Utils {
        val: i32,
        is_preceding: bool,
    }
    let first_bound = Utils {
        val: rng.random_range(0..10),
        is_preceding: rng.random_range(0..2) == 0,
    };
    let second_bound = Utils {
        val: rng.random_range(0..10),
        is_preceding: rng.random_range(0..2) == 0,
    };
    let (start_bound, end_bound) =
        if first_bound.is_preceding == second_bound.is_preceding {
            if (first_bound.val > second_bound.val && first_bound.is_preceding)
                || (first_bound.val < second_bound.val && !first_bound.is_preceding)
            {
                (first_bound, second_bound)
            } else {
                (second_bound, first_bound)
            }
        } else if first_bound.is_preceding {
            (first_bound, second_bound)
        } else {
            (second_bound, first_bound)
        };
    // 0 means Range, 1 means Rows, 2 means GROUPS
    let rand_num = rng.random_range(0..3);
    let units = if rand_num < 1 {
        WindowFrameUnits::Range
    } else if rand_num < 2 {
        if is_linear {
            // In linear test we sort data for WindowAggExec
            // However, we do not sort data for BoundedWindowExec
            // Since sorting is unstable, to make sure final result are comparable after sorting
            // We shouldn't use Rows. This would add dependency to the table order.
            WindowFrameUnits::Range
        } else {
            WindowFrameUnits::Rows
        }
    } else {
        WindowFrameUnits::Groups
    };

    let mut window_frame = match units {
        // In range queries window frame boundaries should match column type
        WindowFrameUnits::Range => {
            let start_bound = if start_bound.is_preceding {
                WindowFrameBound::Preceding(ScalarValue::Int32(Some(start_bound.val)))
            } else {
                WindowFrameBound::Following(ScalarValue::Int32(Some(start_bound.val)))
            };
            let end_bound = if end_bound.is_preceding {
                WindowFrameBound::Preceding(ScalarValue::Int32(Some(end_bound.val)))
            } else {
                WindowFrameBound::Following(ScalarValue::Int32(Some(end_bound.val)))
            };
            let mut window_frame = WindowFrame::new_bounds(units, start_bound, end_bound);
            // with 10% use unbounded preceding in tests
            if rng.random_range(0..10) == 0 {
                window_frame.start_bound =
                    WindowFrameBound::Preceding(ScalarValue::Int32(None));
            }
            window_frame
        }
        // Window frame boundary should be UInt64 for both ROWS and GROUPS frames:
        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
            let start_bound = if start_bound.is_preceding {
                WindowFrameBound::Preceding(ScalarValue::UInt64(Some(
                    start_bound.val as u64,
                )))
            } else {
                WindowFrameBound::Following(ScalarValue::UInt64(Some(
                    start_bound.val as u64,
                )))
            };
            let end_bound = if end_bound.is_preceding {
                WindowFrameBound::Preceding(ScalarValue::UInt64(Some(
                    end_bound.val as u64,
                )))
            } else {
                WindowFrameBound::Following(ScalarValue::UInt64(Some(
                    end_bound.val as u64,
                )))
            };
            let mut window_frame = WindowFrame::new_bounds(units, start_bound, end_bound);
            // with 10% use unbounded preceding in tests
            if rng.random_range(0..10) == 0 {
                window_frame.start_bound =
                    WindowFrameBound::Preceding(ScalarValue::UInt64(None));
            }
            // We never use UNBOUNDED FOLLOWING in test. Because that case is not prunable and
            // should work only with WindowAggExec
            window_frame
        }
    };
    convert_bound_to_current_row_if_applicable(rng, &mut window_frame.start_bound);
    convert_bound_to_current_row_if_applicable(rng, &mut window_frame.end_bound);
    window_frame
}

/// This utility converts `PRECEDING(0)` or `FOLLOWING(0)` specifiers in window
/// frame bounds to `CURRENT ROW` with 50% probability. This enables us to test
/// behaviour of the system in the `CURRENT ROW` mode.
fn convert_bound_to_current_row_if_applicable(
    rng: &mut StdRng,
    bound: &mut WindowFrameBound,
) {
    match bound {
        WindowFrameBound::Preceding(value) | WindowFrameBound::Following(value) => {
            if let Ok(zero) = ScalarValue::new_zero(&value.data_type())
                && value == &zero
                && rng.random_range(0..2) == 0
            {
                *bound = WindowFrameBound::CurrentRow;
            }
        }
        _ => {}
    }
}

/// Perform batch and running window same input
/// and verify outputs of `WindowAggExec` and `BoundedWindowAggExec` are equal
async fn run_window_test(
    input1: Vec<RecordBatch>,
    random_seed: u64,
    null_pct: f64,
    sort_options: [SortOptions; 3],
    partition_by_columns: Vec<&str>,
    orderby_columns: Vec<&str>,
    search_mode: InputOrderMode,
) -> Result<()> {
    let is_linear = search_mode != Sorted;
    let mut rng = StdRng::seed_from_u64(random_seed);
    let schema = input1[0].schema();
    let session_config = SessionConfig::new().with_batch_size(50);
    let ctx = SessionContext::new_with_config(session_config);
    let (window_fn, args, fn_name) = get_random_function(&schema, &mut rng, is_linear);
    let window_frame = get_random_window_frame(&mut rng, is_linear);
    // Use the sort options of the input for each column. Then the input
    // satisfies the ordering of the `Sorted` and `PartiallySorted` modes.
    let sort_expr = |column: &str| -> Result<PhysicalSortExpr> {
        let idx = ["a", "b", "c"].iter().position(|c| *c == column).unwrap();
        Ok(PhysicalSortExpr {
            expr: col(column, &schema)?,
            options: sort_options[idx],
        })
    };
    let mut orderby_exprs = vec![];
    for column in &orderby_columns {
        orderby_exprs.push(sort_expr(column)?)
    }
    if orderby_exprs.len() > 1 && !window_frame.can_accept_multi_orderby() {
        orderby_exprs.truncate(1);
    }
    let mut partitionby_exprs = vec![];
    for column in &partition_by_columns {
        partitionby_exprs.push(col(column, &schema)?);
    }
    let mut sort_keys = vec![];
    for column in &partition_by_columns {
        sort_keys.push(sort_expr(column)?)
    }
    for order_by_expr in &orderby_exprs {
        if !sort_keys.contains(order_by_expr) {
            sort_keys.push(order_by_expr.clone())
        }
    }

    let concat_input_record = concat_batches(&schema, &input1)?;
    let source_sort_keys: LexOrdering =
        [sort_expr("a")?, sort_expr("b")?, sort_expr("c")?].into();
    let mut exec1 = DataSourceExec::from_data_source(
        MemorySourceConfig::try_new(&[vec![concat_input_record]], schema.clone(), None)?
            .try_with_sort_information(vec![source_sort_keys.clone()])?,
    ) as _;
    // Table is ordered according to ORDER BY a, b, c In linear test we use PARTITION BY b, ORDER BY a
    // For WindowAggExec  to produce correct result it need table to be ordered by b,a. Hence add a sort.
    if is_linear && let Some(ordering) = LexOrdering::new(sort_keys) {
        exec1 = Arc::new(SortExec::new(ordering, exec1)) as _;
    }

    let extended_schema = schema_add_window_field(&args, &schema, &window_fn, &fn_name)?;

    let usual_window_exec = Arc::new(WindowAggExec::try_new(
        vec![create_window_expr(
            &window_fn,
            fn_name.clone(),
            &args,
            &partitionby_exprs,
            &orderby_exprs.clone(),
            Arc::new(window_frame.clone()),
            Arc::clone(&extended_schema),
            false,
            false,
            None,
        )?],
        exec1,
        false,
    )?) as _;
    let exec2 = DataSourceExec::from_data_source(
        MemorySourceConfig::try_new(&[input1], schema, None)?
            .try_with_sort_information(vec![source_sort_keys])?,
    );
    let running_window_exec = Arc::new(BoundedWindowAggExec::try_new(
        vec![create_window_expr(
            &window_fn,
            fn_name,
            &args,
            &partitionby_exprs,
            &orderby_exprs,
            Arc::new(window_frame.clone()),
            extended_schema,
            false,
            false,
            None,
        )?],
        exec2,
        search_mode.clone(),
        false,
    )?) as _;
    let task_ctx = ctx.task_ctx();
    let collected_usual = collect(usual_window_exec, task_ctx.clone()).await?;
    let collected_running = collect(running_window_exec, task_ctx)
        .await?
        .into_iter()
        .collect::<Vec<_>>();
    assert!(collected_running.iter().all(|rb| rb.num_rows() > 0));

    // BoundedWindowAggExec should produce more chunk than the usual WindowAggExec.
    // Otherwise it means that we cannot generate result in running mode.
    let err_msg = format!(
        "Inconsistent result for window_frame: {window_frame:?}, window_fn: {window_fn:?}, args:{args:?}, random_seed: {random_seed:?}, null_pct: {null_pct:?}, sort_options: {sort_options:?}, search_mode: {search_mode:?}, partition_by_columns:{partition_by_columns:?}, orderby_columns: {orderby_columns:?}"
    );
    // Below check makes sure that, streaming execution generates more chunks than the bulk execution.
    // Since algorithms and operators works on sliding windows in the streaming execution.
    // However, in the current test setup for some random generated window frame clauses: It is not guaranteed
    // for streaming execution to generate more chunk than its non-streaming counter part in the Linear mode.
    // As an example window frame `OVER(PARTITION BY d ORDER BY a RANGE BETWEEN CURRENT ROW AND 9 FOLLOWING)`
    // needs to receive a=10 to generate result for the rows where a=0. If the input data generated is between the range [0, 9].
    // even in streaming mode, generated result will be single bulk as in the non-streaming version.
    if search_mode != Linear {
        assert!(
            collected_running.len() > collected_usual.len(),
            "{}",
            err_msg
        );
    }

    // compare
    let usual_formatted = pretty_format_batches(&collected_usual)?.to_string();
    let running_formatted = pretty_format_batches(&collected_running)?.to_string();

    let mut usual_formatted_sorted: Vec<&str> = usual_formatted.trim().lines().collect();
    usual_formatted_sorted.sort_unstable();

    let mut running_formatted_sorted: Vec<&str> =
        running_formatted.trim().lines().collect();
    running_formatted_sorted.sort_unstable();
    for (i, (usual_line, running_line)) in usual_formatted_sorted
        .iter()
        .zip(&running_formatted_sorted)
        .enumerate()
    {
        if !usual_line.eq(running_line) {
            println!(
                "Inconsistent result for window_frame at line:{i:?}: {window_frame:?}, window_fn: {window_fn:?}, args:{args:?}, random_seed: {random_seed:?}, null_pct: {null_pct:?}, sort_options: {sort_options:?}, pb_cols:{partition_by_columns:?}, ob_cols:{orderby_columns:?}, search_mode:{search_mode:?}"
            );
            println!(
                "--------usual_formatted_sorted----------------running_formatted_sorted--------"
            );
            for (line1, line2) in
                usual_formatted_sorted.iter().zip(running_formatted_sorted)
            {
                println!("{line1:?}   ---   {line2:?}");
            }
            unreachable!();
        }
    }
    Ok(())
}

/// Window aggregates whose frame ends at `UNBOUNDED FOLLOWING`, such as
/// `max(x) OVER (PARTITION BY a)`, run only in `WindowAggExec`, so
/// [`window_bounded_window_random_comparison`] never reaches them. At
/// `batch_size = 1`, `WindowAggExec` evaluates every partition on its own, and
/// at larger batch sizes it evaluates runs of partitions in one call. Both must
/// give the same result.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn window_unbounded_following_batch_size_comparison() -> Result<()> {
    let mut handles = Vec::new();
    for i in 0..300 {
        let null_pct = NULL_PCTS[i % NULL_PCTS.len()];
        // From about one row to a few hundred rows per partition
        let n_distinct = [3, 10, 30][(i / NULL_PCTS.len()) % 3];
        let sort_options = random_sort_options(i as u64);
        let input = make_staggered_batches::<true>(
            1000,
            n_distinct,
            null_pct,
            sort_options,
            i as u64,
        );
        handles.push(SpawnedTask::spawn(run_unbounded_following_test(
            input,
            sort_options,
            i as u64,
        )));
    }
    for job in handles {
        job.join().await.unwrap()?;
    }
    Ok(())
}

async fn run_unbounded_following_test(
    input: Vec<RecordBatch>,
    sort_options: [SortOptions; 3],
    random_seed: u64,
) -> Result<()> {
    let mut rng = StdRng::seed_from_u64(random_seed);
    let schema = input[0].schema();
    // The input is sorted on 'a', 'b', 'c', so it is also sorted on a prefix of
    // them as PARTITION BY and the next one as ORDER BY
    let columns = ["a", "b", "c"];
    let n_partition_by = rng.random_range(1..=3);
    let partition_by = columns[..n_partition_by]
        .iter()
        .map(|c| col(c, &schema))
        .collect::<Result<Vec<_>>>()?;
    let order_by = if n_partition_by < 3 && rng.random_bool(0.5) {
        vec![PhysicalSortExpr {
            expr: col(columns[n_partition_by], &schema)?,
            options: sort_options[n_partition_by],
        }]
    } else {
        vec![]
    };
    let window_frame = Arc::new(get_random_unbounded_following_frame(
        &mut rng,
        !order_by.is_empty(),
    ));

    let aggregates = [
        ("sum", sum_udaf()),
        ("count", count_udaf()),
        ("min", min_udaf()),
        ("max", max_udaf()),
        ("avg", avg_udaf()),
    ];
    let mut window_exprs = vec![];
    let mut descriptions = vec![];
    for idx in 0..rng.random_range(1..=3) {
        let (fn_name, udaf) = &aggregates[rng.random_range(0..aggregates.len())];
        let x = col("x", &schema)?;
        let coerced = fields_with_udf(&[x.return_field(&schema)?], udaf.as_ref())?;
        let arg = cast(x, &schema, coerced[0].data_type().clone())?;
        let filter = if rng.random_bool(0.5) {
            let threshold = lit(ScalarValue::Int32(Some(rng.random())));
            Some(binary(
                col("x", &schema)?,
                Operator::Gt,
                threshold,
                &schema,
            )?)
        } else {
            None
        };
        descriptions.push(match &filter {
            Some(filter) => format!("{fn_name}(x) FILTER (WHERE {filter})"),
            None => format!("{fn_name}(x)"),
        });
        window_exprs.push(create_window_expr(
            &WindowFunctionDefinition::AggregateUDF(Arc::clone(udaf)),
            format!("{fn_name}_{idx}"),
            &[arg],
            &partition_by,
            &order_by,
            Arc::clone(&window_frame),
            Arc::clone(&schema),
            false,
            false,
            filter,
        )?);
    }

    let source_ordering = LexOrdering::new(
        columns
            .iter()
            .zip(sort_options)
            .map(|(c, options)| {
                Ok(PhysicalSortExpr {
                    expr: col(c, &schema)?,
                    options,
                })
            })
            .collect::<Result<Vec<_>>>()?,
    )
    .unwrap();
    let batch_sizes = [1, [2, 7, 50, 1024][rng.random_range(0..4)]];
    let mut results = vec![];
    for batch_size in batch_sizes {
        let source = DataSourceExec::from_data_source(
            MemorySourceConfig::try_new(
                std::slice::from_ref(&input),
                Arc::clone(&schema),
                None,
            )?
            .try_with_sort_information(vec![source_ordering.clone()])?,
        );
        let exec = Arc::new(WindowAggExec::try_new(window_exprs.clone(), source, false)?);
        let config = SessionConfig::new().with_batch_size(batch_size);
        let task_ctx = SessionContext::new_with_config(config).task_ctx();
        let batches = collect(exec, task_ctx).await?;
        results.push(pretty_format_batches(&batches)?.to_string());
    }
    let order_by = order_by
        .first()
        .map(|e| format!("ORDER BY {e}"))
        .unwrap_or_default();
    if let Some((line, (expected, actual))) = results[0]
        .lines()
        .zip(results[1].lines())
        .enumerate()
        .find(|(_, (expected, actual))| expected != actual)
    {
        panic!(
            "Inconsistent result at line {line} for {descriptions:?} OVER (PARTITION BY \
            {:?} {order_by} {window_frame}), batch_sizes: {batch_sizes:?}, \
            random_seed: {random_seed}, sort_options: {sort_options:?}\n\
            expected: {expected}\nactual:   {actual}",
            &columns[..n_partition_by],
        );
    }
    assert_eq!(results[0].lines().count(), results[1].lines().count());
    Ok(())
}

/// Return a random window frame that ends at `UNBOUNDED FOLLOWING`. Without
/// ORDER BY, only ROWS frames, and RANGE frames without an offset, are valid.
fn get_random_unbounded_following_frame(
    rng: &mut StdRng,
    has_order_by: bool,
) -> WindowFrame {
    let units = match rng.random_range(0..if has_order_by { 3 } else { 2 }) {
        0 => WindowFrameUnits::Rows,
        1 => WindowFrameUnits::Range,
        _ => WindowFrameUnits::Groups,
    };
    // A RANGE offset has the type of the ORDER BY column, 'a', 'b' or 'c'
    let offset = |value: Option<u64>| match units {
        WindowFrameUnits::Range => ScalarValue::Int32(value.map(|v| v as i32)),
        _ => ScalarValue::UInt64(value),
    };
    let start_kinds = if units == WindowFrameUnits::Range && !has_order_by {
        &[0, 2][..]
    } else {
        &[0, 1, 2, 3][..]
    };
    let n = rng.random_range(0..10);
    let start_bound = match start_kinds[rng.random_range(0..start_kinds.len())] {
        0 => WindowFrameBound::Preceding(offset(None)),
        1 => WindowFrameBound::Preceding(offset(Some(n))),
        2 => WindowFrameBound::CurrentRow,
        _ => WindowFrameBound::Following(offset(Some(n))),
    };
    WindowFrame::new_bounds(
        units,
        start_bound,
        WindowFrameBound::Following(offset(None)),
    )
}

/// NULL rates for the random window tests
const NULL_PCTS: [f64; 4] = [0.0, 0.01, 0.1, 0.5];

/// Return a random sort direction and NULL position for 'a', 'b' and 'c'
fn random_sort_options(seed: u64) -> [SortOptions; 3] {
    let mut rng = StdRng::seed_from_u64(seed);
    std::array::from_fn(|_| SortOptions::new(rng.random_bool(0.5), rng.random_bool(0.5)))
}

fn generate_random_string(rng: &mut StdRng, length: usize) -> String {
    rng.sample_iter(&Alphanumeric)
        .take(length)
        .map(char::from)
        .collect()
}

/// Return randomly sized record batches with:
/// three sorted int32 columns 'a', 'b', 'c' ranged from 0..DISTINCT as columns
/// one random int32 column x
///
/// `sort_options` sets the sort order of 'a', 'b' and 'c', in this sequence.
/// Each value in 'a', 'b', 'c' and 'x' is NULL with the probability `null_pct`.
pub(crate) fn make_staggered_batches<const STREAM: bool>(
    len: usize,
    n_distinct: usize,
    null_pct: f64,
    sort_options: [SortOptions; 3],
    random_seed: u64,
) -> Vec<RecordBatch> {
    // use a random number generator to pick a random sized output
    let mut rng = StdRng::seed_from_u64(random_seed);
    let mut input4: Vec<Option<i32>> = vec![None; len];
    let mut input5: Vec<String> = vec!["".to_string(); len];
    let random_key = |rng: &mut StdRng| {
        let value = rng.random_range(0..n_distinct) as i32;
        (!rng.random_bool(null_pct)).then_some(value)
    };
    let keys: [ArrayRef; 3] = std::array::from_fn(|_| {
        Arc::new(Int32Array::from_iter(
            (0..len).map(|_| random_key(&mut rng)),
        )) as _
    });
    for v in &mut input4 {
        let value = rng.random();
        *v = (!rng.random_bool(null_pct)).then_some(value);
    }
    for v in &mut input5 {
        *v = generate_random_string(&mut rng, 1);
    }
    input5.sort();
    let sort_columns: Vec<SortColumn> = keys
        .iter()
        .zip(sort_options)
        .map(|(values, options)| SortColumn {
            values: Arc::clone(values),
            options: Some(options),
        })
        .collect();
    let indices = lexsort_to_indices(&sort_columns, None).unwrap();
    let [input1, input2, input3] =
        keys.map(|values| take(values.as_ref(), &indices, None).unwrap());
    let input4 = Int32Array::from_iter(input4);
    let input5 = StringArray::from_iter_values(input5);

    // split into several record batches
    let mut remainder = RecordBatch::try_from_iter(vec![
        ("a", input1),
        ("b", input2),
        ("c", input3),
        ("x", Arc::new(input4) as ArrayRef),
        ("string_field", Arc::new(input5) as ArrayRef),
    ])
    .unwrap();

    let mut batches = vec![];
    if STREAM {
        while remainder.num_rows() > 0 {
            let batch_size = rng.random_range(0..50);
            if remainder.num_rows() < batch_size {
                batches.push(remainder);
                break;
            }
            batches.push(remainder.slice(0, batch_size));
            remainder = remainder.slice(batch_size, remainder.num_rows() - batch_size);
        }
    } else {
        while remainder.num_rows() > 0 {
            let batch_size = rng.random_range(0..remainder.num_rows() + 1);
            batches.push(remainder.slice(0, batch_size));
            remainder = remainder.slice(batch_size, remainder.num_rows() - batch_size);
        }
    }
    add_empty_batches(batches, &mut rng)
}
