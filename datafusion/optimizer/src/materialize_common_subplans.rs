// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`MaterializeCommonSubplans`] computes a subplan that a query repeats once.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::logical_plan::{
    LogicalPlan, MaterializedCte, MaterializedCteId, MaterializedCtePlan,
    MaterializedCteScan,
};

use crate::optimizer::ApplyOrder;
use crate::{OptimizerConfig, OptimizerRule};

/// Computes a subplan that occurs more than once in a query, for example a
/// view referenced twice, only once and reads its buffered result everywhere
/// it occurs.
///
/// Only subplans that aggregate or join are shared: rereading a scan is
/// cheaper than buffering it.
#[derive(Default, Debug)]
pub struct MaterializeCommonSubplans;

impl MaterializeCommonSubplans {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

fn enabled() -> bool {
    std::env::var("DF_AUTO_CTE").map_or(true, |v| v != "0")
}

fn plan_hash(plan: &LogicalPlan) -> u64 {
    let mut hasher = DefaultHasher::new();
    plan.hash(&mut hasher);
    hasher.finish()
}

fn is_expensive(plan: &LogicalPlan) -> bool {
    plan.exists(|node| {
        Ok(matches!(
            node,
            LogicalPlan::Aggregate(_) | LogicalPlan::Join(_)
        ))
    })
    .unwrap_or(false)
}

fn has_materialized_cte(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        found = matches!(node, LogicalPlan::MaterializedCte(_));
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

impl OptimizerRule for MaterializeCommonSubplans {
    fn name(&self) -> &str {
        "materialize_common_subplans"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !enabled() || has_materialized_cte(&plan) {
            return Ok(Transformed::no(plan));
        }

        let mut counts: HashMap<u64, usize> = HashMap::new();
        plan.apply_with_subqueries(|node| {
            *counts.entry(plan_hash(node)).or_default() += 1;
            Ok(TreeNodeRecursion::Continue)
        })?;

        // The largest repeated subplans, outermost first.
        let mut shared: Vec<LogicalPlan> = vec![];
        plan.apply_with_subqueries(|node| {
            if !matches!(node, LogicalPlan::Subquery(_))
                && counts.get(&plan_hash(node)).copied().unwrap_or(0) >= 2
                && is_expensive(node)
                && node.all_out_ref_exprs().is_empty()
            {
                if !shared.contains(node) {
                    shared.push(node.clone());
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        drop(counts);
        if shared.is_empty() {
            return Ok(Transformed::no(plan));
        }

        let ctes: Vec<(MaterializedCteId, String, LogicalPlan)> = shared
            .into_iter()
            .enumerate()
            .map(|(i, body)| (MaterializedCteId::next(), format!("__common_{i}"), body))
            .collect();

        let mut continuation = plan
            .transform_down_with_subqueries(|node| {
                if matches!(node, LogicalPlan::Subquery(_)) {
                    return Ok(Transformed::no(node));
                }
                match ctes.iter().find(|(_, _, body)| *body == node) {
                    Some((id, name, body)) => Ok(Transformed::new(
                        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
                            MaterializedCteScan::new(
                                *id,
                                name.clone(),
                                Arc::clone(body.schema()),
                            ),
                        )),
                        true,
                        TreeNodeRecursion::Jump,
                    )),
                    None => Ok(Transformed::no(node)),
                }
            })?
            .data;

        for (id, name, body) in ctes.into_iter().rev() {
            continuation = LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                MaterializedCte::try_new(
                    id,
                    name,
                    Arc::new(body),
                    Arc::new(continuation),
                )?,
            ));
        }
        Ok(Transformed::yes(continuation))
    }
}
