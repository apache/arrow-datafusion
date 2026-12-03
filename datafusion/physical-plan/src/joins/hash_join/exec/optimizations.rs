// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Optimizer hooks for [`HashJoinExec`].

use super::*;
use crate::statistics::StatisticsContext;
use datafusion_common::config::OptimizerOptions;

impl HashJoinExec {
    /// Uses statistics to choose the smaller input as the build side.
    ///
    /// Returns `Some` with the swapped plan if swapping is allowed and beneficial,
    /// or `None` otherwise.
    ///
    /// # Implementation
    ///
    /// Compare sizes first. If one side is known-small, another side has unknown
    /// stat, put the known-small to the left side.
    ///
    /// ## Example
    ///
    /// Both sizes are known, swap since right side is smaller:
    ///
    /// ```text
    /// left: 10 MB
    /// right: 5 MB
    /// result: swap
    /// ```
    ///
    /// Only the right size is known, swap since it's below threshold:
    ///
    /// ```text
    /// left: unknown size
    /// right: 1 MB, below the configured broadcast threshold
    /// result: swap
    /// ```
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn swap_inputs_if_beneficial(
        &self,
        config: &ConfigOptions,
        statistics: &StatisticsContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if !config.optimizer.join_reordering
            || !self.join_type.supports_swap()
            || (self.null_aware && self.join_type != JoinType::LeftAnti)
            || self.dynamic_filter.is_some()
            || self.prepared_build.is_some()
            || self.left.boundedness().is_unbounded()
            || self.right.boundedness().is_unbounded()
        {
            return Ok(None);
        }

        let left = statistics.compute_arc(&self.left, &StatisticsArgs::new())?;
        let right = statistics.compute_arc(&self.right, &StatisticsArgs::new())?;

        // See the `Implementation` section above.
        let should_swap = left_is_larger(&left, &right).unwrap_or_else(|| {
            !can_collect(&left, &config.optimizer)
                && can_collect(&right, &config.optimizer)
        });

        should_swap.then(|| self.swap_inputs()).transpose()
    }

    /// Resolves [`PartitionMode::Auto`] partition mode.
    ///
    /// Assumes the input order is final and will not be swapped afterward.
    /// [JoinSelection] first traverses the plan only to swap inputs, then runs
    /// a second traversal to choose partition modes with this method.
    ///
    /// The implementation follows:
    /// 1. Choose `CollectLeft` if
    ///   - Required (e.g. from configuration)
    ///   - Left side statistics is below configured size threshold, unless there is
    ///     existing co-partitioning
    /// 2. Otherwise use `Partitioned`
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [JoinSelection]: https://docs.rs/datafusion-physical-optimizer/latest/datafusion_physical_optimizer/join_selection/index.html
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn choose_partition_mode(
        &self,
        config: &ConfigOptions,
        statistics: &StatisticsContext,
    ) -> Result<Option<Self>> {
        if self.mode != PartitionMode::Auto {
            return Ok(None);
        }

        let builder = self.builder();
        if config.execution.target_partitions <= 1
            || !config.optimizer.repartition_joins
            || self.null_aware
        {
            return builder
                .with_partition_mode(PartitionMode::CollectLeft)
                .build()
                .map(Some);
        }

        if self.inputs_satisfy_partitioned_requirements()? {
            return builder
                .with_partition_mode(PartitionMode::Partitioned)
                .build()
                .map(Some);
        }

        let collect_left = statistics
            .compute_arc(&self.left, &StatisticsArgs::new())
            .is_ok_and(|stats| can_collect(&stats, &config.optimizer));
        let mode = if collect_left {
            PartitionMode::CollectLeft
        } else {
            PartitionMode::Partitioned
        };
        builder.with_partition_mode(mode).build().map(Some)
    }

    fn inputs_satisfy_partitioned_requirements(&self) -> Result<bool> {
        let partitions = self.left.output_partitioning().partition_count();
        if partitions <= 1 {
            return Ok(false);
        }

        Ok(self
            .partitioned_input_distribution_requirements()
            .unsatisfied_co_partitioned_children(
                self.name(),
                &[self.left.as_ref(), self.right.as_ref()],
            )?
            .is_empty())
    }
}

fn can_collect(stats: &Statistics, config: &OptimizerOptions) -> bool {
    if let Some(bytes) = stats.total_byte_size.get_value() {
        *bytes < config.hash_join_single_partition_threshold
    } else {
        stats
            .num_rows
            .get_value()
            .is_some_and(|rows| *rows < config.hash_join_single_partition_threshold_rows)
    }
}

fn left_is_larger(left: &Statistics, right: &Statistics) -> Option<bool> {
    match (
        left.total_byte_size.get_value(),
        right.total_byte_size.get_value(),
    ) {
        (Some(left), Some(right)) => Some(left > right),
        _ => match (left.num_rows.get_value(), right.num_rows.get_value()) {
            (Some(left), Some(right)) => Some(left > right),
            _ => None,
        },
    }
}
