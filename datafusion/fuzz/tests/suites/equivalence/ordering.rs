// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, RecordBatch, new_null_array};
use arrow::compute::{SortOptions, sort};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::Operator;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_expr::equivalence::{
    convert_to_orderings, convert_to_sort_exprs,
};
use datafusion_physical_expr::expressions::{BinaryExpr, col, lit};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use rand::rngs::StdRng;
use rand::seq::index::sample;
use rand::{Rng, SeedableRng};
use test_utils::fuzz::FuzzTest;

use super::RandomEquivalenceTable;
use super::utils::{
    ALL_SORT_OPTIONS, assert_random_ordering_satisfy_is_sound, create_test_params,
    create_test_schema_2, generate_table_for_eq_properties, generate_table_for_orderings,
    is_table_same_after_sort,
};

/// Checks `ordering_satisfy` against actual batch ordering on random schemas.
pub(crate) struct OrderingSatisfyFuzzer;

impl FuzzTest for OrderingSatisfyFuzzer {
    type Dataset = RandomEquivalenceTable;

    fn name(&self) -> &str {
        "equivalence_ordering_satisfy"
    }

    fn prepare_dataset(
        &self,
        dataset_seed: u64,
    ) -> impl Future<Output = Result<Self::Dataset>> {
        std::future::ready(RandomEquivalenceTable::new(dataset_seed))
    }

    fn run_case(
        &self,
        dataset: &Self::Dataset,
        case_seed: u64,
    ) -> impl Future<Output = Result<()>> {
        std::future::ready(check_ordering_satisfy(dataset, case_seed))
    }
}

fn check_ordering_satisfy(
    dataset: &RandomEquivalenceTable,
    case_seed: u64,
) -> Result<()> {
    let mut rng = StdRng::seed_from_u64(case_seed);
    let context = format!(
        "null_pct: {}, eq_properties: {}",
        dataset.null_pct, dataset.eq_properties
    );

    let orderings: Vec<_> = dataset.eq_properties.oeq_class().iter().collect();
    if !orderings.is_empty() {
        let base = orderings[(case_seed as usize) % orderings.len()];
        let prefix_len = rng.random_range(1..=base.len());
        let col_a = &dataset.complex_exprs[0];
        let col_e = &dataset.complex_exprs[4];
        let col_f = &dataset.complex_exprs[5];
        let mut derived: Vec<PhysicalSortExpr> = base
            .iter()
            .take(prefix_len)
            .map(|sort_expr| {
                if sort_expr.expr.eq(col_a) && rng.random_bool(0.5) {
                    PhysicalSortExpr::new(Arc::clone(col_f), sort_expr.options)
                } else {
                    sort_expr.clone()
                }
            })
            .collect();
        if rng.random_bool(0.5) {
            let insert_pos = rng.random_range(0..=derived.len());
            derived.insert(
                insert_pos,
                PhysicalSortExpr::new(Arc::clone(col_e), SortOptions::default()),
            );
        }
        let derived = LexOrdering::new(derived).unwrap();
        assert!(
            is_table_same_after_sort(derived.clone(), &dataset.batch)?,
            "{context}, derived ordering does not hold: {derived}"
        );
        assert!(
            dataset.eq_properties.ordering_satisfy(derived.clone())?,
            "{context}, derived ordering not proven: {derived}"
        );
    }

    // Rotate across three pools so pure columns, the 8 core expressions
    // (a..=f, floor(a), a+b), and all 11 complex expressions all get balanced
    // coverage.
    let (pool, max_len) = match case_seed % 3 {
        0 => (&dataset.complex_exprs[..6], 6),
        1 => (&dataset.complex_exprs[..8], 8),
        _ => {
            // Bias half of complex cases toward short combinations where
            // comparisons and AND/OR are most likely to be ordered.
            let cap = if rng.random_bool(0.5) {
                4
            } else {
                dataset.complex_exprs.len()
            };
            (&dataset.complex_exprs[..], cap)
        }
    };

    let n_req = rng.random_range(1..=max_len);
    let exprs: Vec<&Arc<dyn PhysicalExpr>> = sample(&mut rng, pool.len(), n_req)
        .into_iter()
        .map(|idx| &pool[idx])
        .collect();

    assert_random_ordering_satisfy_is_sound(
        &dataset.eq_properties,
        &exprs,
        &dataset.batch,
        &mut rng,
        &context,
    )?;

    let sort_exprs = exprs
        .into_iter()
        .map(|expr| PhysicalSortExpr::new(Arc::clone(expr), SortOptions::default()));
    let ordering = LexOrdering::new(sort_exprs).unwrap();
    if dataset.eq_properties.ordering_satisfy(ordering.clone())? {
        assert!(
            is_table_same_after_sort(ordering.clone(), &dataset.batch)?,
            "Error in test case {context}, claimed requirement: {ordering:?}"
        );
    }

    Ok(())
}

/// Returns `0.0..=5.0` and `n_nulls` NULLs, sorted with `options`.
fn sorted_f64_array(options: SortOptions, n_nulls: usize) -> Result<ArrayRef> {
    let values = (0..6)
        .map(|v| Some(v as f64))
        .chain(std::iter::repeat_n(None, n_nulls))
        .collect::<Float64Array>();
    Ok(sort(&values, Some(options))?)
}

/// Returns whether `eq_properties` claims the ordering of `exprs` with
/// `options`, and asserts that `batch` has every claimed ordering.
fn assert_claim_is_sound(
    eq_properties: &EquivalenceProperties,
    exprs: &[&Arc<dyn PhysicalExpr>],
    options: SortOptions,
    batch: &RecordBatch,
) -> Result<bool> {
    let sort_exprs = exprs
        .iter()
        .map(|expr| PhysicalSortExpr::new(Arc::clone(expr), options));
    let Some(ordering) = LexOrdering::new(sort_exprs) else {
        unreachable!("Test should always produce non-degenerate orderings");
    };
    let claimed = eq_properties.ordering_satisfy(ordering.clone())?;
    if claimed {
        assert!(
            is_table_same_after_sort(ordering.clone(), batch)?,
            "requirement: {ordering:?}, eq_properties: {eq_properties}"
        );
    }
    Ok(claimed)
}

#[test]
fn test_ordering_satisfy_all_null_ordered_column() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Float64, true),
        Field::new("b", DataType::Float64, true),
    ]));
    let col_a = &col("a", &schema)?;
    let col_b = &col("b", &schema)?;
    for options in ALL_SORT_OPTIONS {
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&schema));
        eq_properties.add_ordering([
            PhysicalSortExpr::new(Arc::clone(col_a), options),
            PhysicalSortExpr::new(Arc::clone(col_b), options),
        ]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                new_null_array(&DataType::Float64, 6),
                sorted_f64_array(options, 0)?,
            ],
        )?;
        for required in ALL_SORT_OPTIONS {
            for exprs in [
                vec![col_a],
                vec![col_b],
                vec![col_a, col_b],
                vec![col_b, col_a],
            ] {
                assert_claim_is_sound(&eq_properties, &exprs, required, &batch)?;
            }
        }
        for exprs in [vec![col_a], vec![col_a, col_b]] {
            assert!(
                assert_claim_is_sound(&eq_properties, &exprs, options, &batch)?,
                "requirement: {exprs:?} {options:?}, eq_properties: {eq_properties}"
            );
        }
    }
    Ok(())
}

#[test]
fn test_ordering_satisfy_null_constant_operand() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Float64, true)]));
    let col_a = col("a", &schema)?;
    // `x` has the ordering of `a`.
    let x =
        Arc::new(BinaryExpr::new(col_a, Operator::Gt, lit(2.0))) as Arc<dyn PhysicalExpr>;
    let null = lit(ScalarValue::Boolean(None));
    let x_and_null = Arc::new(BinaryExpr::new(
        Arc::clone(&x),
        Operator::And,
        Arc::clone(&null),
    )) as Arc<dyn PhysicalExpr>;
    let x_or_null = Arc::new(BinaryExpr::new(Arc::clone(&x), Operator::Or, null))
        as Arc<dyn PhysicalExpr>;
    for options in ALL_SORT_OPTIONS {
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&schema));
        eq_properties.add_ordering([PhysicalSortExpr::new(col("a", &schema)?, options)]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![sorted_f64_array(options, 2)?],
        )?;
        assert!(
            assert_claim_is_sound(&eq_properties, &[&x], options, &batch)?,
            "requirement: {x} {options:?}, eq_properties: {eq_properties}"
        );
        // A NULL operand moves rows to the NULL position, so `AND` and `OR`
        // keep the ordering only for some NULL positions.
        let mut n_claimed = 0;
        for expr in [&x_and_null, &x_or_null] {
            for required in ALL_SORT_OPTIONS {
                if assert_claim_is_sound(&eq_properties, &[expr], required, &batch)? {
                    n_claimed += 1;
                }
            }
        }
        assert!(n_claimed > 0, "no claim with {options:?}");
    }
    Ok(())
}

#[test]
fn test_ordering_satisfy_with_equivalence() -> Result<()> {
    // Schema satisfies following orderings:
    // [a ASC], [d ASC, b ASC], [e DESC, f ASC, g ASC]
    // and
    // Column [a=c] (e.g they are aliases).
    let (test_schema, eq_properties) = create_test_params()?;
    let col_a = &col("a", &test_schema)?;
    let col_b = &col("b", &test_schema)?;
    let col_c = &col("c", &test_schema)?;
    let col_d = &col("d", &test_schema)?;
    let col_e = &col("e", &test_schema)?;
    let col_f = &col("f", &test_schema)?;
    let col_g = &col("g", &test_schema)?;

    let option_asc = SortOptions {
        descending: false,
        nulls_first: false,
    };

    let option_desc = SortOptions {
        descending: true,
        nulls_first: true,
    };
    let table_data_with_properties =
        generate_table_for_eq_properties(&eq_properties, 625, 5, 0.0)?;

    // First element in the tuple stores vector of requirement, second element is the expected return value for ordering_satisfy function
    let requirements = vec![
        // `a ASC NULLS LAST`, expects `ordering_satisfy` to be `true`, since existing ordering `a ASC NULLS LAST, b ASC NULLS LAST` satisfies it
        (vec![(col_a, option_asc)], true),
        (vec![(col_a, option_desc)], false),
        // Test whether equivalence works as expected
        (vec![(col_c, option_asc)], true),
        (vec![(col_c, option_desc)], false),
        // Test whether ordering equivalence works as expected
        (vec![(col_d, option_asc)], true),
        (vec![(col_d, option_asc), (col_b, option_asc)], true),
        (vec![(col_d, option_desc), (col_b, option_asc)], false),
        (
            vec![
                (col_e, option_desc),
                (col_f, option_asc),
                (col_g, option_asc),
            ],
            true,
        ),
        (vec![(col_e, option_desc), (col_f, option_asc)], true),
        (vec![(col_e, option_asc), (col_f, option_asc)], false),
        (vec![(col_e, option_desc), (col_b, option_asc)], false),
        (vec![(col_e, option_asc), (col_b, option_asc)], false),
        (
            vec![
                (col_d, option_asc),
                (col_b, option_asc),
                (col_d, option_asc),
                (col_b, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_b, option_asc),
                (col_e, option_desc),
                (col_f, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_b, option_asc),
                (col_e, option_desc),
                (col_b, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_b, option_asc),
                (col_d, option_desc),
                (col_b, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_b, option_asc),
                (col_e, option_asc),
                (col_f, option_asc),
            ],
            false,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_b, option_asc),
                (col_e, option_asc),
                (col_b, option_asc),
            ],
            false,
        ),
        (vec![(col_d, option_asc), (col_e, option_desc)], true),
        (
            vec![
                (col_d, option_asc),
                (col_c, option_asc),
                (col_b, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_e, option_desc),
                (col_f, option_asc),
                (col_b, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_e, option_desc),
                (col_c, option_asc),
                (col_b, option_asc),
            ],
            true,
        ),
        (
            vec![
                (col_d, option_asc),
                (col_e, option_desc),
                (col_b, option_asc),
                (col_f, option_asc),
            ],
            true,
        ),
    ];

    for (cols, expected) in requirements {
        let err_msg = format!("Error in test case: {cols:?}");
        let sort_exprs = convert_to_sort_exprs(&cols);
        let Some(ordering) = LexOrdering::new(sort_exprs) else {
            unreachable!("Test should always produce non-degenerate orderings");
        };

        // Check expected result with experimental result.
        assert_eq!(
            is_table_same_after_sort(ordering.clone(), &table_data_with_properties)?,
            expected
        );
        assert_eq!(
            eq_properties.ordering_satisfy(ordering)?,
            expected,
            "{err_msg}"
        );
    }

    Ok(())
}

// This test checks given a table is ordered with `[a ASC, b ASC, c ASC, d ASC]` and `[a ASC, c ASC, b ASC, d ASC]`
// whether the table is also ordered with `[a ASC, b ASC, d ASC]` and `[a ASC, c ASC, d ASC]`
// Since these orderings cannot be deduced, these orderings shouldn't be satisfied by the table generated.
// For background see discussion: https://github.com/apache/datafusion/issues/12700#issuecomment-2411134296
#[test]
fn test_ordering_satisfy_on_data() -> Result<()> {
    let schema = create_test_schema_2()?;
    let col_a = &col("a", &schema)?;
    let col_b = &col("b", &schema)?;
    let col_c = &col("c", &schema)?;
    let col_d = &col("d", &schema)?;

    let option_asc = SortOptions {
        descending: false,
        nulls_first: false,
    };

    let orderings = vec![
        // [a ASC, b ASC, c ASC, d ASC]
        vec![
            (col_a, option_asc),
            (col_b, option_asc),
            (col_c, option_asc),
            (col_d, option_asc),
        ],
        // [a ASC, c ASC, b ASC, d ASC]
        vec![
            (col_a, option_asc),
            (col_c, option_asc),
            (col_b, option_asc),
            (col_d, option_asc),
        ],
    ];
    let orderings = convert_to_orderings(&orderings);

    let batch = generate_table_for_orderings(orderings, schema, 1000, 10, 0.0)?;

    // [a ASC, c ASC, d ASC] cannot be deduced
    let ordering = vec![
        (col_a, option_asc),
        (col_c, option_asc),
        (col_d, option_asc),
    ];
    let ordering = convert_to_orderings(&[ordering])[0].clone();
    assert!(!is_table_same_after_sort(ordering, &batch)?);

    // [a ASC, b ASC, d ASC] cannot be deduced
    let ordering = vec![
        (col_a, option_asc),
        (col_b, option_asc),
        (col_d, option_asc),
    ];
    let ordering = convert_to_orderings(&[ordering])[0].clone();
    assert!(!is_table_same_after_sort(ordering, &batch)?);

    // [a ASC, b ASC] can be deduced
    let ordering = vec![(col_a, option_asc), (col_b, option_asc)];
    let ordering = convert_to_orderings(&[ordering])[0].clone();
    assert!(is_table_same_after_sort(ordering, &batch)?);

    Ok(())
}
