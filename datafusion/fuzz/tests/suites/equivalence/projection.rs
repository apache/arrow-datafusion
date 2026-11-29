// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::compute::SortOptions;
use datafusion_common::Result;
use datafusion_physical_expr::equivalence::ProjectionMapping;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use rand::rngs::StdRng;
use rand::seq::index::sample;
use rand::{Rng, SeedableRng};
use test_utils::fuzz::FuzzTest;

use super::RandomEquivalenceTable;
use super::utils::{
    apply_projection, assert_random_ordering_satisfy_is_sound, is_table_same_after_sort,
};

/// Checks that projecting `EquivalenceProperties` produces valid output
/// orderings and sound `ordering_satisfy` results on the projected batch.
pub(crate) struct ProjectionEquivalenceFuzzer;

impl FuzzTest for ProjectionEquivalenceFuzzer {
    type Dataset = RandomEquivalenceTable;

    fn name(&self) -> &str {
        "equivalence_projection"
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
        std::future::ready(check_projection_equivalence(dataset, case_seed))
    }
}

fn check_projection_equivalence(
    dataset: &RandomEquivalenceTable,
    case_seed: u64,
) -> Result<()> {
    let mut rng = StdRng::seed_from_u64(case_seed);
    let n_proj = rng.random_range(0..=dataset.proj_exprs.len());
    let proj_exprs: Vec<_> = sample(&mut rng, dataset.proj_exprs.len(), n_proj)
        .into_iter()
        .map(|idx| {
            let (expr, name) = &dataset.proj_exprs[idx];
            (Arc::clone(expr), (*name).to_string())
        })
        .collect();

    let (projected_batch, projected_eq) =
        apply_projection(proj_exprs.clone(), &dataset.batch, &dataset.eq_properties)?;

    for ordering in projected_eq.oeq_class().iter() {
        assert!(
            is_table_same_after_sort(ordering.clone(), &projected_batch)?,
            "Error in test case null_pct: {}, ordering: {ordering:?}, eq_properties: {}, proj_exprs: {proj_exprs:?}",
            dataset.null_pct,
            dataset.eq_properties
        );
    }

    let projection_mapping = ProjectionMapping::try_new(proj_exprs, &dataset.schema)?;
    let projected_exprs: Vec<_> = projection_mapping
        .iter()
        .flat_map(|(_, targets)| targets.iter().map(|(target, _)| Arc::clone(target)))
        .collect();
    if projected_exprs.is_empty() {
        return Ok(());
    }

    let n_req = rng.random_range(1..=projected_exprs.len());
    let exprs: Vec<_> = sample(&mut rng, projected_exprs.len(), n_req)
        .into_iter()
        .map(|idx| &projected_exprs[idx])
        .collect();

    let context = format!("null_pct: {}", dataset.null_pct);
    assert_random_ordering_satisfy_is_sound(
        &projected_eq,
        &exprs,
        &projected_batch,
        &mut rng,
        &context,
    )?;

    let sort_exprs = exprs
        .into_iter()
        .map(|expr| PhysicalSortExpr::new(Arc::clone(expr), SortOptions::default()));
    let ordering = LexOrdering::new(sort_exprs).unwrap();
    if projected_eq.ordering_satisfy(ordering.clone())? {
        assert!(
            is_table_same_after_sort(ordering.clone(), &projected_batch)?,
            "Error in test case {context}, claimed requirement: {ordering:?}, eq_properties: {}, projected_eq: {projected_eq}, projection_mapping: {projection_mapping:?}",
            dataset.eq_properties
        );
    }

    Ok(())
}
