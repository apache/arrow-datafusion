// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt::Debug;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::physical_optimizer::test_utils::{
    RequirementsTestExec, TestStreamPartition, bounded_window_exec_with_can_repartition,
    check_integrity, coalesce_partitions_exec, parquet_exec_with_sort,
    parquet_exec_with_stats, repartition_exec, schema, sort_exec,
    sort_exec_with_preserve_partitioning, sort_merge_join_exec,
    sort_preserving_merge_exec, union_exec,
};

use arrow::array::{
    Int64Array, RecordBatch, TimestampNanosecondArray, UInt8Array, UInt64Array,
};
use arrow::compute::SortOptions;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::assert_batches_sorted_eq;
use datafusion::config::ConfigOptions;
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{CsvSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::NullEquality;
use datafusion_common::ScalarValue;
use datafusion_common::Statistics;
use datafusion_common::config::CsvOptions;
use datafusion_common::error::Result;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_expr::{JoinType, Operator};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal, binary, lit};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::sort_expr::{
    LexOrdering, OrderingRequirements, PhysicalSortExpr,
};
use datafusion_physical_optimizer::PhysicalOptimizerContext;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::enforce_distribution::*;
use datafusion_physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion_physical_optimizer::join_selection::JoinSelection;
use datafusion_physical_optimizer::output_requirements::OutputRequirements;
use datafusion_physical_optimizer::sanity_checker::check_plan_tree_sanity;
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion_physical_plan::operator_statistics::{
    ClosureStatisticsProvider, StatisticsRegistry, StatisticsResult,
};

use datafusion_physical_expr::{
    AcrossPartitions, ConstExpr, Distribution, Partitioning, RangePartitioning,
    ScalarFunctionExpr, SplitPoint,
};
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::execution_plan::ExecutionPlan;
use datafusion_physical_plan::expressions::col;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::SortMergeJoinExec;
use datafusion_physical_plan::joins::utils::JoinOn;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::streaming::StreamingTableExec;
use datafusion_physical_plan::union::{InterleaveExec, UnionExec};
use datafusion_physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions, collect, displayable,
};
use insta::Settings;

/// Helper function to replace only the first occurrence of a regex pattern in a plan
/// Returns (captured_group_1, modified_string)
fn hide_first(
    plan: &dyn ExecutionPlan,
    regex: &str,
    replacement: &str,
) -> (String, String) {
    let plan_str = displayable(plan).indent(true).to_string();
    let pattern = regex::Regex::new(regex).unwrap();

    if let Some(captures) = pattern.captures(&plan_str) {
        let full_match = captures.get(0).unwrap();
        let captured_value = captures
            .get(1)
            .map(|m| m.as_str().to_string())
            .unwrap_or_default();
        let pos = full_match.start();
        let end_pos = full_match.end();
        let mut result = String::with_capacity(plan_str.len());
        result.push_str(&plan_str[..pos]);
        result.push_str(replacement);
        result.push_str(&plan_str[end_pos..]);
        (captured_value, result)
    } else {
        (String::new(), plan_str)
    }
}

macro_rules! assert_plan {
    ($plan: expr, @ $expected:literal) => {
        insta::assert_snapshot!(
            displayable($plan.as_ref()).indent(true).to_string(),
            @ $expected
        )
    };
    ($plan: expr, $another_plan: expr) => {
        let plan1 = displayable($plan.as_ref()).indent(true).to_string();
        let plan2 = displayable($another_plan.as_ref()).indent(true).to_string();
        assert_eq!(plan1, plan2);
    }
}

/// Models operators like BoundedWindowExec that require an input
/// ordering but is easy to construct
#[derive(Debug)]
struct SortRequiredExec {
    input: Arc<dyn ExecutionPlan>,
    expr: LexOrdering,
    cache: Arc<PlanProperties>,
}

impl SortRequiredExec {
    fn new_with_requirement(
        input: Arc<dyn ExecutionPlan>,
        requirement: LexOrdering,
    ) -> Self {
        let cache = Self::compute_properties(&input);
        Self {
            input,
            expr: requirement,
            cache: Arc::new(cache),
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(input: &Arc<dyn ExecutionPlan>) -> PlanProperties {
        PlanProperties::new(
            input.equivalence_properties().clone(), // Equivalence Properties
            input.output_partitioning().clone(),    // Output Partitioning
            input.pipeline_behavior(),              // Pipeline Behavior
            input.boundedness(),                    // Boundedness
        )
    }
}

impl DisplayAs for SortRequiredExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "SortRequiredExec: [{}]", self.expr)
            }
            DisplayFormatType::TreeRender => {
                // TODO: collect info
                write!(f, "")
            }
        }
    }
}

impl ExecutionPlan for SortRequiredExec {
    fn name(&self) -> &'static str {
        "SortRequiredExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    // model that it requires the output ordering of its input
    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![Some(OrderingRequirements::from(self.expr.clone()))]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        let child = children.pop().unwrap();
        Ok(Arc::new(Self::new_with_requirement(
            child,
            self.expr.clone(),
        )))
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

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::context::TaskContext>,
    ) -> Result<datafusion_physical_plan::SendableRecordBatchStream> {
        unreachable!();
    }
}

#[derive(Debug)]
struct SinglePartitionMaintainsOrderExec {
    input: Arc<dyn ExecutionPlan>,
    cache: Arc<PlanProperties>,
}

impl SinglePartitionMaintainsOrderExec {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let cache = Self::compute_properties(&input);
        Self {
            input,
            cache: Arc::new(cache),
        }
    }

    fn compute_properties(input: &Arc<dyn ExecutionPlan>) -> PlanProperties {
        PlanProperties::new(
            input.equivalence_properties().clone(),
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        )
    }
}

impl DisplayAs for SinglePartitionMaintainsOrderExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "SinglePartitionMaintainsOrderExec")
            }
            DisplayFormatType::TreeRender => write!(f, ""),
        }
    }
}

impl ExecutionPlan for SinglePartitionMaintainsOrderExec {
    fn name(&self) -> &'static str {
        "SinglePartitionMaintainsOrderExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn input_distribution_requirements(
        &self,
    ) -> datafusion_physical_plan::InputDistributionRequirements {
        datafusion_physical_plan::InputDistributionRequirements::new(vec![
            Distribution::SinglePartition,
        ])
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        let child = children.pop().unwrap();
        Ok(Arc::new(Self::new(child)))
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

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::context::TaskContext>,
    ) -> Result<datafusion_physical_plan::SendableRecordBatchStream> {
        unreachable!();
    }
}

fn single_partition_maintains_order_exec(
    input: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    Arc::new(SinglePartitionMaintainsOrderExec::new(input))
}

fn parquet_exec() -> Arc<DataSourceExec> {
    parquet_exec_with_sort(schema(), vec![])
}

fn parquet_exec_multiple() -> Arc<DataSourceExec> {
    parquet_exec_multiple_sorted(vec![])
}

/// Created a sorted parquet exec with multiple files
fn parquet_exec_multiple_sorted(
    output_ordering: Vec<LexOrdering>,
) -> Arc<DataSourceExec> {
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("test:///").unwrap(),
        Arc::new(ParquetSource::new(schema())),
    )
    .with_file_groups(vec![
        FileGroup::new(vec![PartitionedFile::new("x".to_string(), 100)]),
        FileGroup::new(vec![PartitionedFile::new("y".to_string(), 100)]),
    ])
    .with_output_ordering(output_ordering)
    .build();

    DataSourceExec::from_data_source(config)
}

fn parquet_exec_with_output_partitioning(
    output_partitioning: Partitioning,
) -> Arc<DataSourceExec> {
    parquet_exec_with_partitioning_and_size(
        output_partitioning,
        Precision::Absent,
        Precision::Absent,
    )
}

fn parquet_exec_with_partitioning_and_size(
    output_partitioning: Partitioning,
    num_rows: Precision<usize>,
    total_byte_size: Precision<usize>,
) -> Arc<DataSourceExec> {
    let mut statistics = Statistics::new_unknown(&schema());
    statistics.num_rows = num_rows;
    statistics.total_byte_size = total_byte_size;

    let file_groups = (0..output_partitioning.partition_count())
        .map(|partition| {
            FileGroup::new(vec![PartitionedFile::new(format!("p{partition}"), 100)])
        })
        .collect::<Vec<_>>();

    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("test:///").unwrap(),
        Arc::new(ParquetSource::new(schema())),
    )
    .with_file_groups(file_groups)
    .with_output_partitioning(Some(output_partitioning))
    .with_statistics(statistics)
    .build();

    DataSourceExec::from_data_source(config)
}

fn range_partitioning(
    column: &str,
    split_values: impl IntoIterator<Item = i64>,
    options: SortOptions,
) -> Result<Partitioning> {
    let ordering: LexOrdering = [PhysicalSortExpr {
        expr: col(column, &schema())?,
        options,
    }]
    .into();
    let split_points = split_values
        .into_iter()
        .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
        .collect::<Vec<_>>();

    Ok(Partitioning::Range(RangePartitioning::try_new(
        ordering,
        split_points,
    )?))
}

fn range_partitioning_multi(
    keys: &[(&str, SortOptions)],
    split_rows: &[&[i64]],
) -> Result<Partitioning> {
    let sort_exprs = keys
        .iter()
        .map(|(name, options)| Ok(PhysicalSortExpr::new(col(name, &schema())?, *options)))
        .collect::<Result<Vec<_>>>()?;

    let ordering = LexOrdering::new(sort_exprs).expect("range keys must not be empty");

    let split_points = split_rows
        .iter()
        .map(|row| {
            SplitPoint::new(
                row.iter()
                    .map(|value| ScalarValue::Int64(Some(*value)))
                    .collect(),
            )
        })
        .collect();

    Ok(Partitioning::Range(RangePartitioning::try_new(
        ordering,
        split_points,
    )?))
}

fn csv_exec() -> Arc<DataSourceExec> {
    csv_exec_with_sort(vec![])
}

fn csv_exec_with_sort(output_ordering: Vec<LexOrdering>) -> Arc<DataSourceExec> {
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::parse("test:///").unwrap(), {
            let options = CsvOptions {
                has_header: Some(false),
                delimiter: b',',
                quote: b'"',
                ..Default::default()
            };
            Arc::new(CsvSource::new(schema()).with_csv_options(options))
        })
        .with_file(PartitionedFile::new("x".to_string(), 100))
        .with_output_ordering(output_ordering)
        .build();

    DataSourceExec::from_data_source(config)
}

fn csv_exec_multiple() -> Arc<DataSourceExec> {
    csv_exec_multiple_sorted(vec![])
}

// Created a sorted parquet exec with multiple files
fn csv_exec_multiple_sorted(output_ordering: Vec<LexOrdering>) -> Arc<DataSourceExec> {
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::parse("test:///").unwrap(), {
            let options = CsvOptions {
                has_header: Some(false),
                delimiter: b',',
                quote: b'"',
                ..Default::default()
            };
            Arc::new(CsvSource::new(schema()).with_csv_options(options))
        })
        .with_file_groups(vec![
            FileGroup::new(vec![PartitionedFile::new("x".to_string(), 100)]),
            FileGroup::new(vec![PartitionedFile::new("y".to_string(), 100)]),
        ])
        .with_output_ordering(output_ordering)
        .build();

    DataSourceExec::from_data_source(config)
}

fn projection_exec_with_alias(
    input: Arc<dyn ExecutionPlan>,
    alias_pairs: Vec<(String, String)>,
) -> Arc<dyn ExecutionPlan> {
    let mut exprs = vec![];
    for (column, alias) in alias_pairs.iter() {
        exprs.push(ProjectionExpr {
            expr: col(column, &input.schema()).unwrap(),
            alias: alias.to_string(),
        });
    }
    Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
}

fn aggregate_exec_with_alias(
    input: Arc<dyn ExecutionPlan>,
    alias_pairs: Vec<(String, String)>,
) -> Arc<dyn ExecutionPlan> {
    let schema = schema();
    let mut group_by_expr: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![];
    for (column, alias) in alias_pairs.iter() {
        group_by_expr.push((col(column, &input.schema()).unwrap(), alias.to_string()));
    }
    let group_by = PhysicalGroupBy::new_single(group_by_expr.clone());

    let final_group_by_expr = group_by_expr
        .iter()
        .enumerate()
        .map(|(index, (_col, name))| {
            (
                Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>,
                name.clone(),
            )
        })
        .collect::<Vec<_>>();
    let final_grouping = PhysicalGroupBy::new_single(final_group_by_expr);

    Arc::new(
        AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            final_grouping,
            vec![],
            vec![],
            Arc::new(
                AggregateExec::try_new(
                    AggregateMode::Partial,
                    group_by,
                    vec![],
                    vec![],
                    input,
                    schema.clone(),
                )
                .unwrap(),
            ),
            schema,
        )
        .unwrap(),
    )
}

fn partitioned_count_aggregate_exec(
    input: Arc<dyn ExecutionPlan>,
    group_alias_pairs: Vec<(String, String)>,
    count_column: &str,
) -> Arc<dyn ExecutionPlan> {
    let input_schema = input.schema();
    let group_by_expr = group_alias_pairs
        .iter()
        .map(|(column, alias)| {
            (
                col(column, &input_schema).unwrap() as Arc<dyn PhysicalExpr>,
                alias.clone(),
            )
        })
        .collect::<Vec<_>>();
    let partial_group_by = PhysicalGroupBy::new_single(group_by_expr.clone());
    let final_group_by = PhysicalGroupBy::new_single(
        group_by_expr
            .iter()
            .enumerate()
            .map(|(idx, (_expr, alias))| {
                (
                    Arc::new(Column::new(alias, idx)) as Arc<dyn PhysicalExpr>,
                    alias.clone(),
                )
            })
            .collect::<Vec<_>>(),
    );

    let aggr_expr = vec![Arc::new(
        AggregateExprBuilder::new(
            count_udaf(),
            vec![col(count_column, &input_schema).unwrap()],
        )
        .schema(Arc::clone(&input_schema))
        .alias(format!("COUNT({count_column})"))
        .build()
        .unwrap(),
    )];

    let partial = Arc::new(
        AggregateExec::try_new(
            AggregateMode::Partial,
            partial_group_by,
            aggr_expr.clone(),
            vec![None],
            input,
            Arc::clone(&input_schema),
        )
        .unwrap(),
    );

    Arc::new(
        AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            final_group_by,
            aggr_expr,
            vec![None],
            Arc::clone(&partial) as _,
            partial.schema(),
        )
        .unwrap(),
    )
}

fn hash_join_exec(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    join_on: &JoinOn,
    join_type: &JoinType,
) -> Arc<dyn ExecutionPlan> {
    crate::physical_optimizer::test_utils::hash_join_exec(
        left,
        right,
        join_on.clone(),
        None,
        join_type,
    )
    .unwrap()
}

fn filter_exec(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let predicate = Arc::new(BinaryExpr::new(
        col("c", &schema()).unwrap(),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int64(Some(0)))),
    ));
    Arc::new(FilterExec::try_new(predicate, input).unwrap())
}

fn limit_exec(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(GlobalLimitExec::new(
        Arc::new(LocalLimitExec::new(input, 100)),
        0,
        Some(100),
    ))
}

fn sort_required_exec_with_req(
    input: Arc<dyn ExecutionPlan>,
    sort_exprs: LexOrdering,
) -> Arc<dyn ExecutionPlan> {
    Arc::new(SortRequiredExec::new_with_requirement(input, sort_exprs))
}

fn ensure_distribution_helper(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
    prefer_existing_sort: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let distribution_context = DistributionContext::new_default(plan);
    let mut config = ConfigOptions::new();
    config.execution.target_partitions = target_partitions;
    config.optimizer.enable_round_robin_repartition = true;
    config.optimizer.repartition_file_scans = false;
    config.optimizer.repartition_file_min_size = 1024;
    config.optimizer.prefer_existing_sort = prefer_existing_sort;
    ensure_distribution_with_stats(
        distribution_context,
        &config,
        &datafusion_physical_plan::statistics::StatisticsContext::new(),
    )
    .map(|item| item.data.plan)
}

fn test_suite_default_config_options() -> ConfigOptions {
    let mut config = ConfigOptions::new();

    // By default, will not repartition / resort data if it is already sorted.
    config.optimizer.prefer_existing_sort = false;

    // By default, will attempt to convert Union to Interleave.
    config.optimizer.prefer_existing_union = false;

    // By default, will not repartition file scans.
    config.optimizer.repartition_file_scans = false;
    config.optimizer.repartition_file_min_size = 1024;

    // By default, set query execution concurrency to 10.
    config.execution.target_partitions = 10;

    // Use a small batch size, to trigger RoundRobin in tests
    config.execution.batch_size =
        datafusion_common::config::ConfigNonZeroUsize::try_new(1)
            .expect("test batch size must be greater than zero");

    config
}

#[derive(PartialEq, Clone)]
enum Run {
    Distribution,
    Sorting,
}

/// Standard sets of the series of optimizer runs:
const DISTRIB_DISTRIB_SORT: [Run; 3] =
    [Run::Distribution, Run::Distribution, Run::Sorting];
const SORT_DISTRIB_DISTRIB: [Run; 3] =
    [Run::Sorting, Run::Distribution, Run::Distribution];

#[derive(Clone)]
struct TestConfig {
    config: ConfigOptions,
}

impl Default for TestConfig {
    fn default() -> Self {
        Self {
            config: test_suite_default_config_options(),
        }
    }
}

impl TestConfig {
    /// If preferred, will not repartition / resort data if it is already sorted.
    fn with_prefer_existing_sort(mut self) -> Self {
        self.config.optimizer.prefer_existing_sort = true;
        self
    }

    /// If preferred, will not attempt to convert Union to Interleave.
    fn with_prefer_existing_union(mut self) -> Self {
        self.config.optimizer.prefer_existing_union = true;
        self
    }

    /// If preferred, will repartition file scans.
    /// Accepts a minimum file size to repartition.
    fn with_prefer_repartition_file_scans(mut self, file_min_size: usize) -> Self {
        self.config.optimizer.repartition_file_scans = true;
        self.config.optimizer.repartition_file_min_size = file_min_size;
        self
    }

    /// Set the preferred target partitions for query execution concurrency.
    fn with_query_execution_partitions(mut self, target_partitions: usize) -> Self {
        self.config.execution.target_partitions = target_partitions;
        self
    }

    /// Perform a series of runs using the current [`TestConfig`],
    /// assert the expected plan result,
    /// and return the result plan (for potential subsequent runs).
    fn try_to_plan(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        optimizers_to_run: &[Run],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Add the ancillary output requirements operator at the start:
        let optimizer = OutputRequirements::new_add_mode();
        let mut optimized = optimizer.optimize(plan.clone(), &self.config)?;

        // This file has 2 rules that use tree node, apply these rules to original plan consecutively
        // After these operations tree nodes should be in a consistent state.
        // This code block makes sure that these rules doesn't violate tree node integrity.
        {
            // Mirror `EnsureRequirements`: interleaves are normalized to
            // unions before distribution is enforced.
            let plan = plan
                .clone()
                .transform_down(replace_interleave_with_union)
                .data()?;
            let adjusted = if self.config.optimizer.top_down_join_key_reordering {
                // Run adjust_input_keys_ordering rule
                let plan_requirements =
                    PlanWithKeyRequirements::new_default(plan.clone());
                let adjusted = plan_requirements
                    .transform_down(adjust_input_keys_ordering)
                    .data()
                    .and_then(check_integrity)?;
                // TODO: End state payloads will be checked here.
                adjusted.plan
            } else {
                // Run reorder_join_keys_to_inputs rule
                plan.clone()
                    .transform_up(|plan| {
                        Ok(Transformed::yes(reorder_join_keys_to_inputs(plan)?))
                    })
                    .data()?
            };

            // Then run ensure_distribution rule
            DistributionContext::new_default(adjusted)
                .transform_up(|distribution_context| {
                    ensure_distribution_with_stats(
                        distribution_context,
                        &self.config,
                        &datafusion_physical_plan::statistics::StatisticsContext::new(),
                    )
                })
                .data()
                .and_then(check_integrity)?;
            // TODO: End state payloads will be checked here.
        }

        // With `EnsureRequirements`, distribution and sorting enforcement are
        // composed into a single idempotent pass, so the historical sequence
        // of `Run::Distribution` / `Run::Sorting` collapses to repeated calls
        // of the same rule. The sequences are preserved so existing test
        // assertions (which encode legacy run orders) remain stable.
        for _run in optimizers_to_run {
            let optimizer = EnsureRequirements::new();
            optimized = optimizer.optimize(optimized, &self.config)?;
        }

        // Remove the ancillary output requirements operator when done:
        let optimizer = OutputRequirements::new_remove_mode();
        let optimized = optimizer.optimize(optimized, &self.config)?;

        Ok(optimized)
    }

    fn to_plan(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        optimizers_to_run: &[Run],
    ) -> Arc<dyn ExecutionPlan> {
        self.try_to_plan(plan, optimizers_to_run).unwrap()
    }
}

#[derive(Debug, Clone, Copy)]
enum ExpectedPlan {
    Reuse,
    Hash,
}

#[test]
fn range_satisfaction_config_matrix() -> Result<()> {
    const INPUT_PARTITIONS: usize = 4;
    const MET: usize = INPUT_PARTITIONS;
    const NOT_MET: usize = INPUT_PARTITIONS + 1;
    const DISABLED: usize = 0;
    const EQUAL: usize = INPUT_PARTITIONS;
    const GREATER: usize = INPUT_PARTITIONS + 1;
    use ExpectedPlan::{Hash, Reuse};

    let config_cases = [
        // subset  preserve  target   exact  subset  incompatible
        (NOT_MET, DISABLED, EQUAL, [Reuse, Hash, Hash]),
        (NOT_MET, DISABLED, GREATER, [Hash, Hash, Hash]),
        (NOT_MET, NOT_MET, EQUAL, [Reuse, Hash, Hash]),
        (NOT_MET, NOT_MET, GREATER, [Hash, Hash, Hash]),
        (NOT_MET, MET, EQUAL, [Reuse, Hash, Hash]),
        (NOT_MET, MET, GREATER, [Reuse, Reuse, Hash]),
        (MET, DISABLED, EQUAL, [Reuse, Reuse, Hash]),
        (MET, DISABLED, GREATER, [Reuse, Reuse, Hash]),
        (MET, NOT_MET, EQUAL, [Reuse, Reuse, Hash]),
        (MET, NOT_MET, GREATER, [Reuse, Reuse, Hash]),
        (MET, MET, EQUAL, [Reuse, Reuse, Hash]),
        (MET, MET, GREATER, [Reuse, Reuse, Hash]),
    ];
    for (subset_threshold, preserve_file_partitions, target_partitions, expected) in
        config_cases
    {
        let key_cases = [
            ("exact", vec![col("a", &schema())?], expected[0]),
            (
                "subset",
                vec![col("a", &schema())?, col("b", &schema())?],
                expected[1],
            ),
            ("incompatible", vec![col("b", &schema())?], expected[2]),
        ];
        for (key_match, partition_keys, expected_plan) in key_cases {
            let input = parquet_exec_with_output_partitioning(range_partitioning(
                "a",
                [10, 20, 30],
                SortOptions::default(),
            )?);
            let requirement = RequirementsTestExec::new(input)
                .with_required_input_distribution(Distribution::KeyPartitioned(
                    partition_keys,
                ))
                .into_arc();

            let mut config =
                TestConfig::default().with_query_execution_partitions(target_partitions);
            config.config.optimizer.subset_repartition_threshold = subset_threshold;
            config.config.optimizer.preserve_file_partitions = preserve_file_partitions;

            let plan = config.to_plan(requirement, &DISTRIB_DISTRIB_SORT);
            let plan = displayable(plan.as_ref()).indent(true).to_string();
            let repartitions = plan
                .lines()
                .filter(|line| line.contains("RepartitionExec:"))
                .collect::<Vec<_>>();

            let matches_expected = match expected_plan {
                Reuse => repartitions.is_empty(),
                Hash => matches!(
                    repartitions.as_slice(),
                    [repartition] if repartition.contains("partitioning=Hash")
                ),
            };
            assert!(
                matches_expected,
                "unexpected optimized plan for key_match={key_match}, \
                 subset_threshold={subset_threshold}, \
                 preserve_file_partitions={preserve_file_partitions}, \
                 target_partitions={target_partitions}:\n{plan}"
            );
        }
    }

    Ok(())
}

#[test]
fn range_aggregate_reuses_range_partitioning() -> Result<()> {
    let input = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let aggregate =
        aggregate_exec_with_alias(input, vec![("a".to_string(), "a".to_string())]);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(aggregate, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

fn timestamp_range_input(split: i64) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "timestamp",
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        false,
    )]));
    let hour = 3_600_000_000_000;
    let (before_split, after_split): (Vec<_>, Vec<_>) =
        [0, 1, hour, hour + 1, 2 * hour, 2 * hour + 1]
            .into_iter()
            .partition(|timestamp| *timestamp < split);
    let partitions = [before_split, after_split]
        .into_iter()
        .map(|values| -> Result<_> {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(TimestampNanosecondArray::from(values))],
            )?;
            Ok(vec![batch])
        })
        .collect::<Result<Vec<_>>>()?;
    let range = RangePartitioning::try_new(
        [PhysicalSortExpr::new_default(col("timestamp", &schema)?)].into(),
        vec![SplitPoint::new(vec![ScalarValue::TimestampNanosecond(
            Some(split),
            None,
        )])],
    )?;
    let source = MemorySourceConfig::try_new_exec(&partitions, schema, None)?;
    Ok(Arc::new(
        source
            .as_ref()
            .clone()
            .with_partitioning(Partitioning::Range(range)),
    ))
}

fn date_trunc_expr(
    input: &dyn ExecutionPlan,
    precision: &str,
) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(Arc::new(ScalarFunctionExpr::new(
        "date_trunc",
        datafusion_functions::datetime::date_trunc(),
        vec![lit(precision), col("timestamp", &input.schema())?],
        Field::new(
            "bucket",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )
        .into(),
        Arc::new(ConfigOptions::default()),
    )))
}

/// Builds separate Partial and Final stages without projected range metadata.
/// This exercises checking group locality through the partial stage's input.
fn partial_final_date_trunc_count(
    input: Arc<dyn ExecutionPlan>,
    precision: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let group_by = PhysicalGroupBy::new_single(vec![(
        date_trunc_expr(input.as_ref(), precision)?,
        "bucket".to_string(),
    )]);
    let count = Arc::new(
        AggregateExprBuilder::new(count_udaf(), vec![col("timestamp", &input_schema)?])
            .schema(Arc::clone(&input_schema))
            .alias("count")
            .build()?,
    );
    let partial = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by.clone(),
        vec![Arc::clone(&count)],
        vec![None],
        input,
        Arc::clone(&input_schema),
    )?);
    assert!(matches!(
        partial.properties().output_partitioning(),
        Partitioning::UnknownPartitioning(2)
    ));

    Ok(Arc::new(AggregateExec::try_new(
        AggregateMode::FinalPartitioned,
        group_by.as_final(),
        vec![count],
        vec![None],
        partial,
        input_schema,
    )?))
}

#[tokio::test]
async fn aligned_hour_groups_avoid_shuffle_through_partial_aggregate() -> Result<()> {
    let hour = 3_600_000_000_000;
    let input = timestamp_range_input(hour)?;
    let aggregate = partial_final_date_trunc_count(input, "hour")?;
    let config = TestConfig::default()
        .with_query_execution_partitions(2)
        .config;
    let optimized = EnsureRequirements::new().optimize(aggregate, &config)?;
    check_plan_tree_sanity(&optimized, &config.optimizer)?;

    assert_plan!(
        optimized,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[bucket@0 as bucket], aggr=[count]
      AggregateExec: mode=Partial, gby=[date_trunc(hour, timestamp@0) as bucket], aggr=[count]
        DataSourceExec: partitions=2, partition_sizes=[1, 1]
    "
    );

    let batches = collect(optimized, SessionContext::new().task_ctx()).await?;
    assert_batches_sorted_eq!(
        [
            "+---------------------+-------+",
            "| bucket              | count |",
            "+---------------------+-------+",
            "| 1970-01-01T00:00:00 | 2     |",
            "| 1970-01-01T01:00:00 | 2     |",
            "| 1970-01-01T02:00:00 | 2     |",
            "+---------------------+-------+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn crossing_day_groups_keep_shuffle_through_partial_aggregate() -> Result<()> {
    let hour = 3_600_000_000_000;
    let input = timestamp_range_input(hour)?;
    let aggregate = partial_final_date_trunc_count(input, "day")?;
    let config = TestConfig::default()
        .with_query_execution_partitions(2)
        .config;
    let optimized = EnsureRequirements::new().optimize(aggregate, &config)?;
    check_plan_tree_sanity(&optimized, &config.optimizer)?;

    assert_plan!(
        optimized,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[bucket@0 as bucket], aggr=[count]
      RepartitionExec: partitioning=Hash([bucket@0], 2), input_partitions=2
        AggregateExec: mode=Partial, gby=[date_trunc(day, timestamp@0) as bucket], aggr=[count]
          DataSourceExec: partitions=2, partition_sizes=[1, 1]
    "
    );

    let batches = collect(optimized, SessionContext::new().task_ctx()).await?;
    assert_batches_sorted_eq!(
        [
            "+---------------------+-------+",
            "| bucket              | count |",
            "+---------------------+-------+",
            "| 1970-01-01T00:00:00 | 6     |",
            "+---------------------+-------+",
        ],
        &batches
    );
    Ok(())
}

#[test]
fn range_transform_aggregate_optimization_is_idempotent() -> Result<()> {
    let hour = 3_600_000_000_000;
    let config = TestConfig::default()
        .with_query_execution_partitions(2)
        .config;

    for precision in ["hour", "day"] {
        let input = timestamp_range_input(hour)?;
        let aggregate = partial_final_date_trunc_count(input, precision)?;
        let optimized = EnsureRequirements::new().optimize(aggregate, &config)?;
        check_plan_tree_sanity(&optimized, &config.optimizer)?;
        let reoptimized =
            EnsureRequirements::new().optimize(Arc::clone(&optimized), &config)?;
        check_plan_tree_sanity(&reoptimized, &config.optimizer)?;
        assert_plan!(optimized, reoptimized);
    }
    Ok(())
}

#[tokio::test]
async fn range_transform_locality_does_not_satisfy_join_distribution() -> Result<()> {
    let hour = 3_600_000_000_000;
    let left = timestamp_range_input(hour)?;
    let right = timestamp_range_input(2 * hour)?;
    let left_key = date_trunc_expr(left.as_ref(), "hour")?;
    let right_key = date_trunc_expr(right.as_ref(), "hour")?;
    for (input, key) in [(&left, &left_key), (&right, &right_key)] {
        assert!(input.output_partitioning().keeps_keys_local(
            &[Arc::clone(key)],
            input.equivalence_properties(),
            false,
        ));
    }
    let join =
        hash_join_exec(left, right, &vec![(left_key, right_key)], &JoinType::Inner);
    let config = TestConfig::default()
        .with_query_execution_partitions(2)
        .config;
    let optimized = EnsureRequirements::new().optimize(join, &config)?;
    check_plan_tree_sanity(&optimized, &config.optimizer)?;
    assert_plan!(
        optimized,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(date_trunc(hour, timestamp@0), date_trunc(hour, timestamp@0))]
      RepartitionExec: partitioning=Hash([date_trunc(hour, timestamp@0)], 2), input_partitions=2
        DataSourceExec: partitions=2, partition_sizes=[1, 1]
      RepartitionExec: partitioning=Hash([date_trunc(hour, timestamp@0)], 2), input_partitions=2
        DataSourceExec: partitions=2, partition_sizes=[1, 1]
    "
    );

    let batches = collect(optimized, SessionContext::new().task_ctx()).await?;
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3 * 2 * 2,
        "three hour buckets, each joining two left rows with two right rows"
    );
    Ok(())
}

#[test]
fn range_grouping_set_aggregate_rehashes_with_grouping_id() -> Result<()> {
    let input = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20],
        SortOptions::default(),
    )?);
    let input_schema = input.schema();
    let group_by = PhysicalGroupBy::new(
        vec![
            (col("a", &input_schema)?, "a".to_string()),
            (col("b", &input_schema)?, "b".to_string()),
        ],
        vec![
            (lit(ScalarValue::Int64(None)), "a".to_string()),
            (lit(ScalarValue::Int64(None)), "b".to_string()),
        ],
        vec![vec![false, true], vec![false, false]],
        true,
    );
    let partial = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by.clone(),
        vec![],
        vec![],
        input,
        Arc::clone(&input_schema),
    )?);
    let aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::FinalPartitioned,
        group_by.as_final(),
        vec![],
        vec![],
        Arc::clone(&partial) as _,
        partial.schema(),
    )?);

    let plan = TestConfig::default()
        .with_query_execution_partitions(3)
        .to_plan(aggregate, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a, b@1 as b, __grouping_id@2 as __grouping_id], aggr=[]
      RepartitionExec: partitioning=Hash([a@0, b@1, __grouping_id@2], 3), input_partitions=3
        AggregateExec: mode=Partial, gby=[(a@0 as a, NULL as b), (a@0 as a, b@1 as b)], aggr=[]
          DataSourceExec: file_groups={3 groups: [[p0], [p1], [p2]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20)], 3), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_inner_hash_join_rehashes_incompatible_range_partitioning() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let right = projection_exec_with_alias(
        parquet_exec_with_output_partitioning(range_partitioning(
            "a",
            [10, 30, 40],
            SortOptions::default(),
        )?),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a1@0)]
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
      RepartitionExec: partitioning=Hash([a1@0], 4), input_partitions=4
        ProjectionExec: expr=[a@0 as a1, b@1 as b1]
          DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (30), (40)], 4), file_type=parquet
    "
    );

    Ok(())
}

/// Optimizes `plan` under both `top_down_join_key_reordering` settings with
/// round-robin and file-scan repartitioning disabled. Checks the expected plan,
/// validates it with [`check_plan_tree_sanity`], and verifies that a second
/// [`EnsureRequirements`] pass leaves it unchanged.
fn check_range_join_key_alignment(
    plan: Arc<dyn ExecutionPlan>,
    check: impl Fn(&Arc<dyn ExecutionPlan>),
) -> Result<()> {
    check_range_join_key_alignment_with_partitions(4, plan, check)
}

/// [`check_range_join_key_alignment`] with `target_partitions` target partitions.
fn check_range_join_key_alignment_with_partitions(
    target_partitions: usize,
    plan: Arc<dyn ExecutionPlan>,
    check: impl Fn(&Arc<dyn ExecutionPlan>),
) -> Result<()> {
    for top_down in [true, false] {
        let mut config =
            TestConfig::default().with_query_execution_partitions(target_partitions);
        config.config.optimizer.top_down_join_key_reordering = top_down;
        config.config.optimizer.enable_round_robin_repartition = false;
        config.config.optimizer.repartition_file_scans = false;

        let optimized = config.try_to_plan(Arc::clone(&plan), &[Run::Distribution])?;
        check(&optimized);
        check_plan_tree_sanity(&optimized, &config.config.optimizer)?;

        let second = config.try_to_plan(Arc::clone(&optimized), &[Run::Distribution])?;
        assert_eq!(
            displayable(optimized.as_ref()).indent(true).to_string(),
            displayable(second.as_ref()).indent(true).to_string(),
            "plan changed on the second pass; top_down={top_down}"
        );
        check_plan_tree_sanity(&second, &config.config.optimizer)?;
    }
    Ok(())
}

#[test]
fn range_join_key_alignment_reversed_keys() -> Result<()> {
    let partitioning = range_partitioning_multi(
        &[("a", SortOptions::default()), ("b", SortOptions::default())],
        &[&[10, 0], &[20, 0], &[30, 0]],
    )?;

    let left = parquet_exec_with_output_partitioning(partitioning.clone());
    let right = projection_exec_with_alias(
        parquet_exec_with_output_partitioning(partitioning),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );

    // Written in the opposite order of the range keys.
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b1", &right.schema())?),
        (col("a", &left.schema())?, col("a1", &right.schema())?),
    ];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a1@0), (b@1, b1@1)]
              DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
              ProjectionExec: expr=[a@0 as a1, b@1 as b1]
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_crossed_keys() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning_multi(
        &[("a", SortOptions::default()), ("b", SortOptions::default())],
        &[&[10, 0], &[20, 0], &[30, 0]],
    )?);

    let right = parquet_exec_with_output_partitioning(range_partitioning_multi(
        &[("b", SortOptions::default()), ("a", SortOptions::default())],
        &[&[10, 0], &[20, 0], &[30, 0]],
    )?);

    // Unaliased columns crossed: left.b = right.a, left.a = right.b. The
    // left range key list equals the *right* key list, so matching must be
    // done per input or the permutation is missed.
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("a", &right.schema())?),
        (col("a", &left.schema())?, col("b", &right.schema())?),
    ];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, b@1), (b@1, a@0)]
              DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
              DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([b@1 ASC, a@0 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_sort_merge_join() -> Result<()> {
    let asc = SortOptions::default();
    let desc = SortOptions {
        descending: true,
        nulls_first: true,
    };
    let partitioning = range_partitioning_multi(
        &[("a", asc), ("b", desc)],
        &[&[10, 0], &[20, 0], &[30, 0]],
    )?;
    let left = parquet_exec_with_output_partitioning(partitioning.clone());
    let right = parquet_exec_with_output_partitioning(partitioning);
    let on = vec![
        (col("b", &left.schema())?, col("b", &right.schema())?),
        (col("a", &left.schema())?, col("a", &right.schema())?),
    ];
    // `sort_options` are per key pair and must be permuted with `on`; the
    // projection must survive the rebuild.
    let join: Arc<dyn ExecutionPlan> = Arc::new(
        SortMergeJoinExec::try_new(
            left,
            right,
            on,
            None,
            JoinType::Inner,
            vec![desc, asc],
            NullEquality::NullEqualsNothing,
        )?
        .with_projection(Some(vec![0, 5]))?,
    );

    check_range_join_key_alignment(join, |plan| {
        let smj = plan.downcast_ref::<SortMergeJoinExec>().unwrap();
        assert_eq!(smj.sort_options, vec![asc, desc]);
        assert_eq!(smj.projection, Some(vec![0, 5]));
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            SortMergeJoinExec: join_type=Inner, on=[(a@0, a@0), (b@1, b@1)], projection=[a@0, a@5]
              SortExec: expr=[a@0 ASC, b@1 DESC], preserve_partitioning=[true]
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 DESC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
              SortExec: expr=[a@0 ASC, b@1 DESC], preserve_partitioning=[true]
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 DESC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
            "
            );
        }
    })
}

/// Four unbounded partitions declared as `Range([a, b])` whose rows are
/// ordered by each of `orderings` within each partition: partition membership
/// and row order are independent.
fn unbounded_range_stream(orderings: &[[&str; 2]]) -> Result<Arc<dyn ExecutionPlan>> {
    ordered_stream(
        range_partitioning_multi(
            &[("a", SortOptions::default()), ("b", SortOptions::default())],
            &[&[10, 0], &[20, 0], &[30, 0]],
        )?,
        orderings,
        true,
    )
}

/// A stream table with `partitioning` whose rows are ordered by each of
/// `orderings` within each partition.
fn ordered_stream(
    partitioning: Partitioning,
    orderings: &[[&str; 2]],
    infinite: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = schema();
    let orderings = orderings
        .iter()
        .map(|[first, second]| {
            Ok([
                PhysicalSortExpr::new(col(first, &schema)?, SortOptions::default()),
                PhysicalSortExpr::new(col(second, &schema)?, SortOptions::default()),
            ]
            .into())
        })
        .collect::<Result<Vec<LexOrdering>>>()?;
    let partitions = (0..partitioning.partition_count())
        .map(|_| {
            Arc::new(TestStreamPartition {
                schema: Arc::clone(&schema),
            }) as _
        })
        .collect();
    let exec = StreamingTableExec::try_new(
        Arc::clone(&schema),
        partitions,
        None,
        orderings,
        infinite,
        None,
    )?
    .with_output_partitioning(partitioning)?;
    Ok(Arc::new(exec))
}

/// Passes its input through and additionally declares `column` constant
/// within each partition, with values that may differ across partitions.
#[derive(Debug)]
struct PerPartitionConstantExec {
    input: Arc<dyn ExecutionPlan>,
    column: String,
    cache: Arc<PlanProperties>,
}

impl PerPartitionConstantExec {
    fn try_new(input: Arc<dyn ExecutionPlan>, column: &str) -> Result<Self> {
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.add_constants([ConstExpr::new(
            col(column, &input.schema())?,
            AcrossPartitions::Heterogeneous,
        )])?;
        let cache = PlanProperties::new(
            eq_properties,
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        );
        Ok(Self {
            input,
            column: column.to_string(),
            cache: Arc::new(cache),
        })
    }
}

impl DisplayAs for PerPartitionConstantExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "PerPartitionConstantExec: {}", self.column)
            }
            DisplayFormatType::TreeRender => write!(f, ""),
        }
    }
}

impl ExecutionPlan for PerPartitionConstantExec {
    fn name(&self) -> &'static str {
        "PerPartitionConstantExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(Self::try_new(
            children.pop().unwrap(),
            &self.column,
        )?))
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

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::context::TaskContext>,
    ) -> Result<datafusion_physical_plan::SendableRecordBatchStream> {
        unreachable!();
    }
}

#[test]
fn range_join_key_alignment_keeps_streamable_sort_merge_join_keys() -> Result<()> {
    // A sort-merge join on (b, a) over unbounded Range([a, b]) inputs whose
    // rows are ordered by `ordered_by`.
    let smj_on_b_a = |ordered_by: [&str; 2]| -> Result<Arc<dyn ExecutionPlan>> {
        let left = unbounded_range_stream(&[ordered_by])?;
        let right = unbounded_range_stream(&[ordered_by])?;
        let on = vec![
            (col("b", &left.schema())?, col("b", &right.schema())?),
            (col("a", &left.schema())?, col("a", &right.schema())?),
        ];
        Ok(Arc::new(SortMergeJoinExec::try_new(
            left,
            right,
            on,
            None,
            JoinType::Inner,
            vec![SortOptions::default(); 2],
            NullEquality::NullEqualsNothing,
        )?))
    };

    // Rows are sorted by the keys as written, (b, a). Realigning the keys to
    // the range order (a, b) would require a full sort of each unbounded
    // input, which is pipeline breaking, so the keys stay as written and the
    // inputs are repartitioned with an order-preserving exchange instead.
    check_range_join_key_alignment(smj_on_b_a(["b", "a"])?, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            SortMergeJoinExec: join_type=Inner, on=[(b@1, b@1), (a@0, a@0)]
              RepartitionExec: partitioning=Hash([b@1, a@0], 4), input_partitions=4, preserve_order=true, sort_exprs=b@1 ASC, a@0 ASC
                StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_ordering=[b@1 ASC, a@0 ASC]
              RepartitionExec: partitioning=Hash([b@1, a@0], 4), input_partitions=4, preserve_order=true, sort_exprs=b@1 ASC, a@0 ASC
                StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_ordering=[b@1 ASC, a@0 ASC]
            "
            );
        }
    })?;

    // Rows are already sorted by the range order (a, b), so realigning the
    // keys adds no sort: the join is aligned and runs without any exchange.
    check_range_join_key_alignment(smj_on_b_a(["a", "b"])?, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            SortMergeJoinExec: join_type=Inner, on=[(a@0, a@0), (b@1, b@1)]
              StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_ordering=[a@0 ASC, b@1 ASC]
              StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_ordering=[a@0 ASC, b@1 ASC]
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_ignores_per_partition_constants() -> Result<()> {
    // `a` is constant within each partition of the unbounded right input, so
    // its (b, a) row order also satisfies (a, b) locally. Realigning the keys
    // to the left Range([a, b]) would repartition the right input, which
    // drops that constant and forces a blocking sort, so the keys are kept.
    let left = ordered_stream(
        range_partitioning_multi(
            &[("a", SortOptions::default()), ("b", SortOptions::default())],
            &[&[10, 0], &[20, 0], &[30, 0]],
        )?,
        &[["b", "a"]],
        false,
    )?;
    let right: Arc<dyn ExecutionPlan> = Arc::new(PerPartitionConstantExec::try_new(
        ordered_stream(Partitioning::UnknownPartitioning(4), &[["b", "a"]], true)?,
        "a",
    )?);
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b", &right.schema())?),
        (col("a", &left.schema())?, col("a", &right.schema())?),
    ];
    let join = sort_merge_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            SortMergeJoinExec: join_type=Inner, on=[(b@1, b@1), (a@0, a@0)]
              RepartitionExec: partitioning=Hash([b@1, a@0], 4), input_partitions=4, preserve_order=true, sort_exprs=b@1 ASC, a@0 ASC
                StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_ordering=[b@1 ASC, a@0 ASC]
              RepartitionExec: partitioning=Hash([b@1, a@0], 4), input_partitions=4, preserve_order=true, sort_exprs=b@1 ASC, a@0 ASC
                PerPartitionConstantExec: a
                  StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_ordering=[b@1 ASC, a@0 ASC]
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_sees_every_ordering_of_an_unbounded_input() -> Result<()> {
    // Unbounded Range([a, b]) inputs sorted by (c, d) and, separately, by
    // (a, b). The second ordering satisfies the range order, so realigning
    // the keys from (b, a) to (a, b) adds no sort and needs no exchange.
    let left = unbounded_range_stream(&[["c", "d"], ["a", "b"]])?;
    let right = unbounded_range_stream(&[["c", "d"], ["a", "b"]])?;
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b", &right.schema())?),
        (col("a", &left.schema())?, col("a", &right.schema())?),
    ];
    let join = sort_merge_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            SortMergeJoinExec: join_type=Inner, on=[(a@0, a@0), (b@1, b@1)]
              StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_orderings=[[c@2 ASC, d@3 ASC], [a@0 ASC, b@1 ASC]]
              StreamingTableExec: partition_sizes=4, projection=[a, b, c, d, e], infinite_source=true, output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), output_orderings=[[c@2 ASC, d@3 ASC], [a@0 ASC, b@1 ASC]]
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_skips_single_partition_range() -> Result<()> {
    // A single-partition Range layout has nothing to co-partition with, so
    // realigning the keys would only replace the existing (b, a) order with
    // two sorts.
    let input = || {
        ordered_stream(
            range_partitioning_multi(
                &[("a", SortOptions::default()), ("b", SortOptions::default())],
                &[],
            )?,
            &[["b", "a"]],
            false,
        )
    };
    let left = input()?;
    let right = input()?;
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b", &right.schema())?),
        (col("a", &left.schema())?, col("a", &right.schema())?),
    ];
    let join = sort_merge_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment_with_partitions(1, join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            SortMergeJoinExec: join_type=Inner, on=[(b@1, b@1), (a@0, a@0)]
              StreamingTableExec: partition_sizes=1, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [], 1), output_ordering=[b@1 ASC, a@0 ASC]
              StreamingTableExec: partition_sizes=1, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [], 1), output_ordering=[b@1 ASC, a@0 ASC]
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_right_input_only() -> Result<()> {
    // The left input has no Range layout, so the keys follow the right input
    // and only the left input is repartitioned.
    let left =
        parquet_exec_with_output_partitioning(Partitioning::UnknownPartitioning(4));
    let right = projection_exec_with_alias(
        parquet_exec_with_output_partitioning(range_partitioning_multi(
            &[("a", SortOptions::default()), ("b", SortOptions::default())],
            &[&[10, 0], &[20, 0], &[30, 0]],
        )?),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b1", &right.schema())?),
        (col("a", &left.schema())?, col("a1", &right.schema())?),
    ];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a1@0), (b@1, b1@1)]
              RepartitionExec: partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), input_partitions=4
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=UnknownPartitioning(4), file_type=parquet
              ProjectionExec: expr=[a@0 as a1, b@1 as b1]
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_equivalent_keys() -> Result<()> {
    // `a = c` holds on the left, so the join key `c` matches the range key `a`
    // only through the input's equivalence classes. The right input has no
    // Range layout, so the alignment can only come from the left.
    let predicate = Arc::new(BinaryExpr::new(
        col("a", &schema())?,
        Operator::Eq,
        col("c", &schema())?,
    ));
    let left: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
        predicate,
        parquet_exec_with_output_partitioning(range_partitioning_multi(
            &[("a", SortOptions::default()), ("b", SortOptions::default())],
            &[&[10, 0], &[20, 0], &[30, 0]],
        )?),
    )?);
    let right = projection_exec_with_alias(
        parquet_exec_with_output_partitioning(Partitioning::UnknownPartitioning(4)),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b1", &right.schema())?),
        (col("c", &left.schema())?, col("a1", &right.schema())?),
    ];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c@2, a1@0), (b@1, b1@1)]
              FilterExec: a@0 = c@2
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
              RepartitionExec: partitioning=Range([a1@0 ASC, b1@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), input_partitions=4
                ProjectionExec: expr=[a@0 as a1, b@1 as b1]
                  DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=UnknownPartitioning(4), file_type=parquet
            "
            );
        }
    })
}

#[test]
fn range_join_key_alignment_swapped_range_keys_still_repartition() -> Result<()> {
    // Same inputs as the crossed-key test, but joined b = b and a = a. The
    // layouts share split values yet are not co-partitioned for these pairs:
    // a row with a = 10, b = 20 is in partition 1 under Range([a, b]) and in
    // partition 2 under Range([b, a]). Aligning the keys to the left input
    // must leave the right input unsatisfied so it is still repartitioned.
    let left = parquet_exec_with_output_partitioning(range_partitioning_multi(
        &[("a", SortOptions::default()), ("b", SortOptions::default())],
        &[&[10, 0], &[20, 0], &[30, 0]],
    )?);

    let right = parquet_exec_with_output_partitioning(range_partitioning_multi(
        &[("b", SortOptions::default()), ("a", SortOptions::default())],
        &[&[10, 0], &[20, 0], &[30, 0]],
    )?);

    let join_on: JoinOn = vec![
        (col("b", &left.schema())?, col("b", &right.schema())?),
        (col("a", &left.schema())?, col("a", &right.schema())?),
    ];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    check_range_join_key_alignment(join, |plan| {
        insta::allow_duplicates! {
            assert_plan!(
                plan,
                @r"
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a@0), (b@1, b@1)]
              DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
              RepartitionExec: partitioning=Range([a@0 ASC, b@1 ASC], [(10, 0), (20, 0), (30, 0)], 4), input_partitions=4
                DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([b@1 ASC, a@0 ASC], [(10, 0), (20, 0), (30, 0)], 4), file_type=parquet
            "
            );
        }
    })
}

#[test]
fn range_right_mark_hash_join_reuses_range_partitioning() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::RightMark);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=RightMark, on=[(a@0, a@0)]
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_hash_join_repartitions_unsatisfied_side_to_match_range() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "b",
        [100, 200, 300],
        SortOptions::default(),
    )?);
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a@0)]
      RepartitionExec: partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), input_partitions=4
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([b@1 ASC], [(100), (200), (300)], 4), file_type=parquet
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_hash_join_repartitions_unpartitioned_side_to_match_range() -> Result<()> {
    let left = parquet_exec();
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a@0)]
      RepartitionExec: partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_join_reference_size_gate() -> Result<()> {
    let optimizer = TestConfig::default().config.optimizer;
    let bytes = optimizer.hash_join_single_partition_threshold;
    let rows = optimizer.hash_join_single_partition_threshold_rows;
    let known = |n: usize| Precision::Inexact(n);
    let absent = Precision::Absent;

    // (name, other (rows, bytes), reference (rows, bytes), expect hash fallback)
    let cases = [
        (
            "bytes: straddle",
            (absent, known(bytes)),
            (absent, known(bytes - 1)),
            true,
        ),
        (
            "bytes: both at or above",
            (absent, known(bytes + 1)),
            (absent, known(bytes)),
            false,
        ),
        (
            "bytes: both below",
            (absent, known(100)),
            (absent, known(100)),
            false,
        ),
        (
            "rows: straddle",
            (known(rows), absent),
            (known(rows - 1), absent),
            true,
        ),
        (
            "rows: both at or above",
            (known(rows + 1), absent),
            (known(rows), absent),
            false,
        ),
        (
            "bytes win over rows",
            (known(rows * 10), known(100)),
            (known(1), known(100)),
            false,
        ),
        (
            "other unknown",
            (absent, absent),
            (known(1), known(100)),
            false,
        ),
        (
            "reference unknown",
            (known(rows * 10), known(bytes * 10)),
            (absent, absent),
            false,
        ),
    ];

    type MakeJoin = fn(
        Arc<dyn ExecutionPlan>,
        Arc<dyn ExecutionPlan>,
        &JoinOn,
        &JoinType,
    ) -> Arc<dyn ExecutionPlan>;
    let joins: [(&str, MakeJoin); 2] = [
        ("hash", hash_join_exec),
        ("sort-merge", sort_merge_join_exec),
    ];

    for (join_name, make_join) in joins {
        for (name, other, reference, expect_hash) in cases {
            let left = parquet_exec_with_partitioning_and_size(
                Partitioning::UnknownPartitioning(4),
                other.0,
                other.1,
            );
            let right = parquet_exec_with_partitioning_and_size(
                range_partitioning("a", [10, 20, 30], SortOptions::default())?,
                reference.0,
                reference.1,
            );
            let join_on = vec![(
                Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
                Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
            )];
            let join = make_join(left, right, &join_on, &JoinType::Inner);

            let plan = TestConfig::default()
                .with_query_execution_partitions(4)
                .to_plan(join, &DISTRIB_DISTRIB_SORT);

            for child in plan.children() {
                let is_hash =
                    matches!(child.output_partitioning(), Partitioning::Hash(_, 4));
                let is_range =
                    matches!(child.output_partitioning(), Partitioning::Range(_));
                assert!(
                    if expect_hash { is_hash } else { is_range },
                    "{join_name}, {name}: got {:?}",
                    child.output_partitioning(),
                );
            }
        }
    }

    Ok(())
}

#[test]
fn hash_join_reference_kept_below_thresholds() -> Result<()> {
    let bytes = TestConfig::default()
        .config
        .optimizer
        .hash_join_single_partition_threshold;
    let left = parquet_exec_with_partitioning_and_size(
        Partitioning::UnknownPartitioning(4),
        Precision::Absent,
        Precision::Inexact(bytes * 10),
    );
    // More partitions than `target_partitions`, so keeping the reference and
    // falling back to hash partitioning give different plans.
    let right = parquet_exec_with_partitioning_and_size(
        Partitioning::Hash(vec![col("a", &schema())?], 8),
        Precision::Absent,
        Precision::Inexact(100),
    );
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    // The small hash reference is not repartitioned; the large input adopts it.
    assert!(plan.children()[1].is::<DataSourceExec>());
    for child in plan.children() {
        assert!(
            matches!(child.output_partitioning(), Partitioning::Hash(_, 8)),
            "got {:?}",
            child.output_partitioning(),
        );
    }

    Ok(())
}

#[test]
fn range_requirement_scales_within_sample_resolution() -> Result<()> {
    let ordering = [PhysicalSortExpr::new_default(col("a", &schema())?)].into();
    let samples = (10..=50)
        .step_by(10)
        .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
        .collect();
    let range = RangePartitioning::try_new_with_samples(ordering, samples, 3)?;
    for target in [2, 3, 5, 6, 7] {
        let input =
            parquet_exec_with_output_partitioning(Partitioning::Range(range.clone()));
        let requirement = RequirementsTestExec::new(input)
            .with_required_input_distribution(Distribution::KeyPartitioned(vec![col(
                "a",
                &schema(),
            )?]))
            .into_arc();
        let plan = TestConfig::default()
            .with_query_execution_partitions(target)
            .to_plan(requirement, &DISTRIB_DISTRIB_SORT);
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        let child = Arc::clone(plan.children()[0]);
        if target <= range.max_partition_count() {
            let Partitioning::Range(actual) = child.output_partitioning() else {
                panic!("range partitioning lost for target {target}: {rendered}");
            };
            let expected_count = if (4..=6).contains(&target) { target } else { 3 };
            assert_eq!(actual.partition_count(), expected_count, "{rendered}");
            assert_eq!(actual.samples(), range.samples());
            assert_eq!(
                actual.split_points(),
                range.scale(expected_count).unwrap().split_points()
            );
        } else {
            let Partitioning::Hash(_, actual_count) = child.output_partitioning() else {
                panic!("insufficient samples must fall back to hash: {rendered}");
            };
            assert_eq!(*actual_count, target, "{rendered}");
        }
        assert_eq!(
            rendered.matches("RepartitionExec:").count(),
            usize::from(target > 3)
        );
    }
    Ok(())
}

#[test]
fn range_singleton_scaling_respects_required_keys() -> Result<()> {
    let ordering = [PhysicalSortExpr::new_default(col("a", &schema())?)].into();
    let samples = (10..=50)
        .step_by(10)
        .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
        .collect();
    let range = RangePartitioning::try_new_with_samples(ordering, samples, 1)?;
    for key in ["a", "b"] {
        let input =
            parquet_exec_with_output_partitioning(Partitioning::Range(range.clone()));
        let required = Distribution::KeyPartitioned(vec![col(key, &schema())?]);
        let requirement = RequirementsTestExec::new(input)
            .with_required_input_distribution(required.clone())
            .into_arc();
        let plan = TestConfig::default()
            .with_query_execution_partitions(5)
            .to_plan(requirement, &DISTRIB_DISTRIB_SORT);
        let child = Arc::clone(plan.children()[0]);
        assert_eq!(child.output_partitioning().partition_count(), 5);
        assert!(
            child
                .output_partitioning()
                .satisfaction(&required, child.equivalence_properties(), false)
                .is_satisfied()
        );
        assert_eq!(
            matches!(child.output_partitioning(), Partitioning::Range(_)),
            key == "a"
        );
    }
    Ok(())
}

#[test]
fn range_join_accepts_matching_layouts_with_different_sample_capacity() -> Result<()> {
    let ordering = [PhysicalSortExpr::new_default(col("a", &schema())?)].into();
    let sampled = RangePartitioning::try_new_with_samples(
        ordering,
        (10..=50)
            .step_by(10)
            .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
            .collect(),
        3,
    )?;
    let exact = RangePartitioning::try_new_with_samples(
        sampled.ordering().clone(),
        sampled.split_points().to_vec(),
        3,
    )?;

    for swap in [false, true] {
        let (left_range, right_range) = if swap {
            (exact.clone(), sampled.clone())
        } else {
            (sampled.clone(), exact.clone())
        };
        let left = parquet_exec_with_output_partitioning(Partitioning::Range(left_range));
        let right =
            parquet_exec_with_output_partitioning(Partitioning::Range(right_range));
        let join_on = vec![(col("a", &schema())?, col("a", &schema())?)];
        let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
        let plan = TestConfig::default()
            .with_query_execution_partitions(3)
            .to_plan(join, &DISTRIB_DISTRIB_SORT);
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(
            rendered.matches("RepartitionExec:").count(),
            0,
            "{rendered}"
        );
        let capacities = plan
            .children()
            .into_iter()
            .map(|child| {
                let Partitioning::Range(range) = child.output_partitioning() else {
                    panic!("expected range partitioning: {rendered}");
                };
                range.max_partition_count()
            })
            .collect::<Vec<_>>();
        assert_eq!(capacities, if swap { vec![3, 6] } else { vec![6, 3] });
    }
    Ok(())
}

#[test]
fn range_preservation_keeps_existing_native_reference() -> Result<()> {
    for (first_count, second_count, target, expected_range_count) in [
        (4, 3, 4, Some(4)),
        (5, 3, 4, Some(5)),
        (4, 4, 4, None),
        (3, 2, 4, None),
    ] {
        for swap in [false, true] {
            let first = parquet_exec_with_output_partitioning(range_partitioning(
                "a",
                (1..first_count).map(|i| i * 10),
                SortOptions::default(),
            )?);
            let second = parquet_exec_with_output_partitioning(range_partitioning(
                "a",
                (1..second_count).map(|i| i * 10 + 5),
                SortOptions::default(),
            )?);
            let (left, right) = if swap {
                (second, first)
            } else {
                (first, second)
            };
            let join_on = vec![(col("a", &schema())?, col("a", &schema())?)];
            let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
            let plan = TestConfig::default()
                .with_query_execution_partitions(target)
                .to_plan(join, &DISTRIB_DISTRIB_SORT);
            let rendered = displayable(plan.as_ref()).indent(true).to_string();
            for child in plan.children() {
                match (expected_range_count, child.output_partitioning()) {
                    (Some(count), Partitioning::Range(range)) => {
                        assert_eq!(range.partition_count(), count, "{rendered}")
                    }
                    (None, Partitioning::Hash(_, count)) => {
                        assert_eq!(*count, target, "{rendered}")
                    }
                    _ => panic!("unexpected reference choice: {rendered}"),
                }
            }
        }
    }
    Ok(())
}

#[test]
fn scaled_range_does_not_replace_native_hash_reference() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let ordering = [PhysicalSortExpr::new_default(col("a", &schema)?)].into();
    let samples = (10..=50)
        .step_by(10)
        .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
        .collect();
    let range = Partitioning::Range(RangePartitioning::try_new_with_samples(
        ordering, samples, 3,
    )?);
    let hash = Partitioning::Hash(vec![col("a", &schema)?], 4);

    let source = |partitioning: Partitioning,
                  rows_per_partition: usize|
     -> Result<Arc<dyn ExecutionPlan>> {
        let partitions = (0..partitioning.partition_count())
            .map(|index| {
                Ok(vec![RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![
                        index as i64 * 20 + 5;
                        rows_per_partition
                    ]))],
                )?])
            })
            .collect::<Result<Vec<_>>>()?;
        let source =
            MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        Ok(Arc::new(
            source.as_ref().clone().with_partitioning(partitioning),
        ))
    };

    for swap in [false, true] {
        // The larger input must not make a newly scaled range exchange look
        // more native than a source that already provides the required hash layout.
        let range_source = source(range.clone(), 100)?;
        let hash_source = source(hash.clone(), 1)?;
        let (left, right) = if swap {
            (hash_source, range_source)
        } else {
            (range_source, hash_source)
        };
        let join_on = vec![(col("a", &schema)?, col("a", &schema)?)];
        let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
        let plan = TestConfig::default()
            .with_query_execution_partitions(4)
            .to_plan(join, &DISTRIB_DISTRIB_SORT);
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        let children = plan.children();
        for child in &children {
            assert!(
                matches!(child.output_partitioning(), Partitioning::Hash(_, 4)),
                "{rendered}"
            );
        }
        let native_hash = usize::from(!swap);
        assert!(children[native_hash].is::<DataSourceExec>(), "{rendered}");
        assert!(
            children[1 - native_hash].is::<RepartitionExec>(),
            "{rendered}"
        );
    }
    Ok(())
}

#[test]
fn range_fallback_preserves_target_parallelism() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let input =
        |count: usize, rows_per_partition: usize| -> Result<Arc<dyn ExecutionPlan>> {
            let partitions = (0..count)
                .map(|partition| {
                    Ok(vec![RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![Arc::new(Int64Array::from(vec![
                            partition as i64 * 10;
                            rows_per_partition
                        ]))],
                    )?])
                })
                .collect::<Result<Vec<_>>>()?;
            let source =
                MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
            Ok(Arc::new(source.as_ref().clone().with_partitioning(
                range_partitioning(
                    "a",
                    (1..count).map(|i| i as i64 * 10),
                    SortOptions::default(),
                )?,
            )))
        };
    for swap in [false, true] {
        let first = input(4, 1)?;
        let second = input(3, 100)?;
        let (left, right) = if swap {
            (second, first)
        } else {
            (first, second)
        };
        let join_on = vec![(col("a", &schema)?, col("a", &schema)?)];
        let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
        let plan = TestConfig::default()
            .with_query_execution_partitions(4)
            .to_plan(join, &DISTRIB_DISTRIB_SORT);
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        for child in plan.children() {
            let Partitioning::Range(range) = child.output_partitioning() else {
                panic!("{rendered}")
            };
            assert_eq!(range.partition_count(), 4, "{rendered}");
        }
    }
    Ok(())
}

#[test]
fn range_hash_join_falls_back_above_max_partitions() -> Result<()> {
    let left = parquet_exec();
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let join_on = vec![(col("a", &left.schema())?, col("a", &right.schema())?)];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
    let plan = TestConfig::default()
        .with_query_execution_partitions(8)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(
        rendered.matches("partitioning=Hash([a@0], 8)").count(),
        2,
        "{rendered}"
    );
    assert_eq!(
        rendered.matches("RepartitionExec:").count(),
        2,
        "{rendered}"
    );
    Ok(())
}

#[tokio::test]
async fn range_singleton_scaling_preserves_aggregate_groups() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0, 10, 20, 30, 40, 50])),
            Arc::new(Int64Array::from(vec![1, 2, 1, 2, 1, 2])),
        ],
    )?;
    let range = RangePartitioning::try_new_with_samples(
        [PhysicalSortExpr::new_default(col("a", &schema)?)].into(),
        (10..=50)
            .step_by(10)
            .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
            .collect(),
        1,
    )?;
    let source =
        MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
    let source = Arc::new(
        source
            .as_ref()
            .clone()
            .with_partitioning(Partitioning::Range(range)),
    );
    // The input represents partial groups. Repeated b values must be combined,
    // even though they lie on opposite sides of the retained a boundaries.
    let aggregate = Arc::new(AggregateExec::try_new(
        AggregateMode::FinalPartitioned,
        PhysicalGroupBy::new_single(vec![(col("b", &schema)?, "b".to_string())]),
        vec![],
        vec![],
        source,
        schema,
    )?);
    let plan = TestConfig::default()
        .with_query_execution_partitions(5)
        .to_plan(aggregate, &DISTRIB_DISTRIB_SORT);
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        rendered.contains("partitioning=Hash([b@1], 5)"),
        "{rendered}"
    );
    let batches = collect(plan, SessionContext::new().task_ctx()).await?;
    let mut groups = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    groups.sort_unstable();
    assert_eq!(groups, vec![1, 2]);
    Ok(())
}

#[tokio::test]
async fn grouped_file_scan_hash_join_aligns_inputs() -> Result<()> {
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion_common::test_util::batches_to_sort_string;
    use datafusion_physical_expr::GroupedPartitioning;
    use datafusion_physical_plan::collect_partitioned;
    use std::fs::File;

    let dir = tempfile::tempdir()?;
    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
    let key = col("key", &schema)?;
    let batch = |keys: Vec<i64>| {
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(keys))])
    };
    let write_groups = |prefix: &str, partitions: Vec<Vec<RecordBatch>>| {
        partitions
            .into_iter()
            .enumerate()
            .map(|(i, batches)| {
                let path = dir.path().join(format!("{prefix}-{i}.parquet"));
                let mut writer = ArrowWriter::try_new(
                    File::create(&path)?,
                    Arc::clone(&schema),
                    None,
                )?;
                for batch in &batches {
                    writer.write(batch)?;
                }
                writer.close()?;
                Ok(FileGroup::new(vec![PartitionedFile::from_path(
                    path.to_str().unwrap().to_owned(),
                )?]))
            })
            .collect::<Result<Vec<_>>>()
    };
    let files = write_groups(
        "modulo",
        vec![
            vec![batch((0..16).step_by(2).collect())?],
            vec![batch((1..16).step_by(2).collect())?],
        ],
    )?;
    let scan = |files, partitioning| {
        DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(files)
            .with_output_partitioning(partitioning)
            .build(),
        ) as Arc<dyn ExecutionPlan>
    };
    let grouped = |ids: [u8; 2]| {
        GroupedPartitioning::try_new(
            vec![Arc::clone(&key)],
            "test:int64:modulo:2".into(),
            ids.into_iter().map(|id| vec![id]).collect(),
        )
        .map(Partitioning::Grouped)
    };
    let native = Partitioning::Hash(vec![Arc::clone(&key)], 2);
    let ctx = SessionContext::new();
    // Materialize the native layout using the same router a hash exchange uses.
    let native_files = write_groups(
        "native",
        collect_partitioned(
            Arc::new(RepartitionExec::try_new(
                scan(files.clone(), None),
                native.clone(),
            )?),
            ctx.task_ctx(),
        )
        .await?,
    )?;
    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 8;
    let join_on = vec![(Arc::clone(&key), Arc::clone(&key))];
    let optimize = |left, right| {
        let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
        EnsureRequirements::new().optimize(join, &config)
    };
    let baseline = optimize(scan(files.clone(), None), scan(files.clone(), None))?;
    let baseline = collect(baseline, ctx.task_ctx()).await?;
    assert_eq!(
        baseline.iter().map(RecordBatch::num_rows).sum::<usize>(),
        16
    );
    let expected = batches_to_sort_string(&baseline);

    let reordered = files.iter().rev().cloned().collect();
    for (name, right, expected_shuffle) in [
        (
            "matching",
            scan(files.clone(), Some(grouped([0, 1])?)),
            false,
        ),
        ("reordered", scan(reordered, Some(grouped([1, 0])?)), true),
        ("native hash", scan(native_files, Some(native)), true),
    ] {
        let plan = optimize(scan(files.clone(), Some(grouped([0, 1])?)), right)?;
        assert_eq!(
            plan.exists(|node| Ok(node.is::<RepartitionExec>()))?,
            expected_shuffle,
            "{name}: {}",
            displayable(plan.as_ref()).indent(false)
        );
        assert_eq!(
            batches_to_sort_string(&collect(plan, ctx.task_ctx()).await?),
            expected,
            "{name}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn range_hash_join_scaling_preserves_rows() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let batch = |values: Vec<Option<i64>>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values))],
        )
    };
    for descending in [false, true] {
        // Physical rows must match the declared boundaries in each sort direction.
        let partitions = if descending {
            vec![
                vec![batch(vec![Some(99), Some(50)])?],
                vec![batch(vec![Some(40), Some(39), Some(30)])?],
                vec![batch(vec![Some(20), Some(19), Some(10), Some(0), None])?],
            ]
        } else {
            vec![
                vec![batch(vec![None, Some(0), Some(10), Some(19)])?],
                vec![batch(vec![Some(20), Some(30), Some(39)])?],
                vec![batch(vec![Some(40), Some(50), Some(99)])?],
            ]
        };
        let ordering = [PhysicalSortExpr::new(
            col("a", &schema)?,
            SortOptions::new(descending, !descending),
        )]
        .into();
        let samples = (1..=5)
            .map(|index| {
                if descending {
                    60 - index * 10
                } else {
                    index * 10
                }
            })
            .map(|value| SplitPoint::new(vec![ScalarValue::Int64(Some(value))]))
            .collect();
        let range = RangePartitioning::try_new_with_samples(ordering, samples, 3)?;
        for target in [3, 5, 6, 8] {
            let source =
                MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
            let right: Arc<dyn ExecutionPlan> = Arc::new(
                source
                    .as_ref()
                    .clone()
                    .with_partitioning(Partitioning::Range(range.clone())),
            );
            let left = MemorySourceConfig::try_new_exec(
                &[partitions.iter().flatten().cloned().collect()],
                Arc::clone(&schema),
                None,
            )?;
            let join_on = vec![(col("a", &schema)?, col("a", &schema)?)];
            let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);
            let plan = TestConfig::default()
                .with_query_execution_partitions(target)
                .to_plan(join, &DISTRIB_DISTRIB_SORT);
            let rendered = displayable(plan.as_ref()).indent(true).to_string();
            let expected_count = target;
            for child in plan.children() {
                if target == range.partition_count() {
                    let Partitioning::Range(actual) = child.output_partitioning() else {
                        panic!("target {target}: {rendered}");
                    };
                    assert_eq!(actual.partition_count(), expected_count, "{rendered}");
                    assert_eq!(
                        actual.split_points(),
                        range.scale(expected_count).unwrap().split_points()
                    );
                } else {
                    // No native reference exists at this count. Both sides use
                    // hash partitioning; above sample capacity, range scaling
                    // is unavailable as well.
                    let Partitioning::Hash(_, actual_count) = child.output_partitioning()
                    else {
                        panic!("target {target}: {rendered}");
                    };
                    assert_eq!(*actual_count, expected_count, "{rendered}");
                }
            }
            let batches = collect(plan, SessionContext::new().task_ctx()).await?;
            let mut rows = vec![];
            for batch in &batches {
                let left = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let right = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                rows.extend(left.iter().zip(right.iter()));
            }
            rows.sort();
            let expected = [0, 10, 19, 20, 30, 39, 40, 50, 99]
                .into_iter()
                .map(|value| (Some(value), Some(value)))
                .collect::<Vec<_>>();
            assert_eq!(rows, expected, "target {target}: {rendered}");
        }
    }
    Ok(())
}

#[test]
fn range_hash_join_rehashes_incompatible_data_type() -> Result<()> {
    let left = parquet_exec();
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("d", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Inner);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(d@3, a@0)]
      RepartitionExec: partitioning=Hash([d@3], 4), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_right_semi_hash_join_rehashes_incompatible_sort_options() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [20],
        SortOptions::default(),
    )?);
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [20],
        SortOptions {
            descending: true,
            nulls_first: true,
        },
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::RightSemi);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=RightSemi, on=[(a@0, a@0)]
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=2
        DataSourceExec: file_groups={2 groups: [[p0], [p1]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(20)], 2), file_type=parquet
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=2
        DataSourceExec: file_groups={2 groups: [[p0], [p1]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 DESC], [(20)], 2), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_window_reuses_range_partitioning() -> Result<()> {
    let input = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let window = bounded_window_exec_with_can_repartition(
        "a",
        vec![],
        &[col("a", &schema())?],
        input,
        true,
    );

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(window, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r#"
    BoundedWindowAggExec: wdw=[count: Field { "count": Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
      SortExec: expr=[a@0 ASC NULLS LAST], preserve_partitioning=[true]
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "#
    );

    Ok(())
}

#[test]
fn range_window_rehashes_incompatible_range_partitioning() -> Result<()> {
    let input = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let window = bounded_window_exec_with_can_repartition(
        "b",
        vec![],
        &[col("b", &schema())?],
        input,
        true,
    );

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(window, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r#"
    BoundedWindowAggExec: wdw=[count: Field { "count": Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
      SortExec: expr=[b@1 ASC NULLS LAST], preserve_partitioning=[true]
        RepartitionExec: partitioning=Hash([b@1], 4), input_partitions=4
          DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "#
    );

    Ok(())
}

#[test]
fn range_full_hash_join_reuses_compatible_range_partitioning() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let right = projection_exec_with_alias(
        parquet_exec_with_output_partitioning(range_partitioning(
            "a",
            [10, 20, 30],
            SortOptions::default(),
        )?),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Full);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Full, on=[(a@0, a1@0)]
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
      ProjectionExec: expr=[a@0 as a1, b@1 as b1]
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_full_hash_join_rehashes_incompatible_range_partitioning() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let right = projection_exec_with_alias(
        parquet_exec_with_output_partitioning(range_partitioning(
            "a",
            [10, 30, 40],
            SortOptions::default(),
        )?),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a1", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::Full);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Full, on=[(a@0, a1@0)]
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
      RepartitionExec: partitioning=Hash([a1@0], 4), input_partitions=4
        ProjectionExec: expr=[a@0 as a1, b@1 as b1]
          DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (30), (40)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_left_mark_hash_join_reuses_range_partitioning() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::LeftMark);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=LeftMark, on=[(a@0, a@0)]
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
      DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn range_left_anti_hash_join_rehashes_incompatible_null_options() -> Result<()> {
    let left = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions::default(),
    )?);
    let right = parquet_exec_with_output_partitioning(range_partitioning(
        "a",
        [10, 20, 30],
        SortOptions {
            descending: false,
            nulls_first: false,
        },
    )?);
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &left.schema())?) as _,
        Arc::new(Column::new_with_schema("a", &right.schema())?) as _,
    )];
    let join = hash_join_exec(left, right, &join_on, &JoinType::LeftAnti);

    let plan = TestConfig::default()
        .with_query_execution_partitions(4)
        .to_plan(join, &DISTRIB_DISTRIB_SORT);

    assert_plan!(
        plan,
        @r"
    HashJoinExec: mode=Partitioned, join_type=LeftAnti, on=[(a@0, a@0)]
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC], [(10), (20), (30)], 4), file_type=parquet
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        DataSourceExec: file_groups={4 groups: [[p0], [p1], [p2], [p3]]}, projection=[a, b, c, d, e], output_partitioning=Range([a@0 ASC NULLS LAST], [(10), (20), (30)], 4), file_type=parquet
    "
    );

    Ok(())
}

#[test]
fn multi_hash_joins() -> Result<()> {
    let left = parquet_exec();
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a1".to_string()),
        ("b".to_string(), "b1".to_string()),
        ("c".to_string(), "c1".to_string()),
        ("d".to_string(), "d1".to_string()),
        ("e".to_string(), "e1".to_string()),
    ];
    let right = projection_exec_with_alias(parquet_exec(), alias_pairs);
    let join_types = vec![
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::LeftMark,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ];

    let settings = Settings::clone_current();

    // Join on (a == b1)
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
    )];

    for join_type in join_types {
        let join = hash_join_exec(left.clone(), right.clone(), &join_on, &join_type);

        let mut settings = settings.clone();
        settings.add_filter(
            // join_type={} replace with join_type=... to avoid snapshot name issue
            format!("join_type={join_type}").as_str(),
            "join_type=...",
        );

        insta::allow_duplicates! {
            settings.bind( || {


        match join_type {
            JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark => {
                // Join on (a == c)
                let top_join_on = vec![(
                    Arc::new(Column::new_with_schema("a", &join.schema()).unwrap()) as _,
                    Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
                )];
                let top_join = hash_join_exec(
                    join.clone(),
                    parquet_exec(),
                    &top_join_on,
                    &join_type,
                );

                let test_config = TestConfig::default();
                let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);

                match join_type {
                    // Should include 3 RepartitionExecs
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {

                                assert_plan!(plan_distrib, @r"
                                HashJoinExec: mode=Partitioned, join_type=..., on=[(a@0, c@2)]
                                  HashJoinExec: mode=Partitioned, join_type=..., on=[(a@0, b1@1)]
                                    RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                    RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1
                                      ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
                                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                ");
                            },
                    // Should include 4 RepartitionExecs
                    _ => {
                                assert_plan!(plan_distrib, @r"
                                HashJoinExec: mode=Partitioned, join_type=..., on=[(a@0, c@2)]
                                  RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
                                    HashJoinExec: mode=Partitioned, join_type=..., on=[(a@0, b1@1)]
                                      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
                                        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                      RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1
                                        ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
                                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                ");
                            },
                }


                let plan_sort = test_config.to_plan(top_join, &SORT_DISTRIB_DISTRIB);
                assert_plan!(plan_distrib, plan_sort);
            }
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {}
        }



        match join_type {
            JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark => {
                // This time we use (b1 == c) for top join
                // Join on (b1 == c)
                let top_join_on = vec![(
                    Arc::new(Column::new_with_schema("b1", &join.schema()).unwrap()) as _,
                    Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
                )];

                let top_join =
                    hash_join_exec(join, parquet_exec(), &top_join_on, &join_type);

                let test_config = TestConfig::default();
                let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);

                match join_type {
                    // Should include 3 RepartitionExecs
                    JoinType::Inner | JoinType::Right => {
                            assert_plan!(parquet_exec(), @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet");
                            },
                    // Should include 3 RepartitionExecs but have a different "on"
                            JoinType::RightSemi | JoinType::RightAnti => {
                            assert_plan!(plan_distrib, @r"
                            HashJoinExec: mode=Partitioned, join_type=..., on=[(b1@1, c@2)]
                              HashJoinExec: mode=Partitioned, join_type=..., on=[(a@0, b1@1)]
                                RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
                                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1
                                  ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                              RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
                                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                            ");

                            }

                    // Should include 4 RepartitionExecs
                    _ => {
                            assert_plan!(plan_distrib, @r"
                            HashJoinExec: mode=Partitioned, join_type=..., on=[(b1@6, c@2)]
                              RepartitionExec: partitioning=Hash([b1@6], 10), input_partitions=10
                                HashJoinExec: mode=Partitioned, join_type=..., on=[(a@0, b1@1)]
                                  RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
                                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1
                                    ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                              RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
                                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                            ");

                            },
                }


                let plan_sort = test_config.to_plan(top_join, &SORT_DISTRIB_DISTRIB);
                        assert_plan!(plan_distrib, plan_sort);
            }
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {}
        }

                });
            }
    }

    Ok(())
}

#[test]
fn multi_joins_after_alias() -> Result<()> {
    let left = parquet_exec();
    let right = parquet_exec();

    // Join on (a == b)
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
    )];
    let join = hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner);

    // Projection(a as a1, a as a2)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a1".to_string()),
        ("a".to_string(), "a2".to_string()),
    ];
    let projection = projection_exec_with_alias(join, alias_pairs);

    // Join on (a1 == c)
    let top_join_on = vec![(
        Arc::new(Column::new_with_schema("a1", &projection.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
    )];

    let top_join = hash_join_exec(
        projection.clone(),
        right.clone(),
        &top_join_on,
        &JoinType::Inner,
    );

    // Output partition need to respect the Alias and should not introduce additional RepartitionExec
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(
        plan_distrib,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a1@0, c@2)]
      ProjectionExec: expr=[a@0 as a1, a@0 as a2]
        HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, b@1)]
          RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          RepartitionExec: partitioning=Hash([b@1], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
    let plan_sort = test_config.to_plan(top_join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    // Join on (a2 == c)
    let top_join_on = vec![(
        Arc::new(Column::new_with_schema("a2", &projection.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
    )];

    let top_join = hash_join_exec(projection, right, &top_join_on, &JoinType::Inner);

    // Output partition need to respect the Alias and should not introduce additional RepartitionExec
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(
        plan_distrib,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a2@1, c@2)]
      ProjectionExec: expr=[a@0 as a1, a@0 as a2]
        HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, b@1)]
          RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          RepartitionExec: partitioning=Hash([b@1], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
    let plan_sort = test_config.to_plan(top_join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn multi_joins_after_multi_alias() -> Result<()> {
    let left = parquet_exec();
    let right = parquet_exec();

    // Join on (a == b)
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
    )];

    let join = hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner);

    // Projection(c as c1)
    let alias_pairs: Vec<(String, String)> = vec![("c".to_string(), "c1".to_string())];
    let projection = projection_exec_with_alias(join, alias_pairs);

    // Projection(c1 as a)
    let alias_pairs: Vec<(String, String)> = vec![("c1".to_string(), "a".to_string())];
    let projection2 = projection_exec_with_alias(projection, alias_pairs);

    // Join on (a == c)
    let top_join_on = vec![(
        Arc::new(Column::new_with_schema("a", &projection2.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
    )];

    let top_join = hash_join_exec(projection2, right, &top_join_on, &JoinType::Inner);

    // The Column 'a' has different meaning now after the two Projections
    // The original Output partition can not satisfy the Join requirements and need to add an additional RepartitionExec
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(
        plan_distrib,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, c@2)]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        ProjectionExec: expr=[c1@0 as a]
          ProjectionExec: expr=[c@2 as c1]
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, b@1)]
              RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
              RepartitionExec: partitioning=Hash([b@1], 10), input_partitions=1
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
    let plan_sort = test_config.to_plan(top_join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn join_after_agg_alias() -> Result<()> {
    // group by (a as a1)
    let left = aggregate_exec_with_alias(
        parquet_exec(),
        vec![("a".to_string(), "a1".to_string())],
    );
    // group by (a as a2)
    let right = aggregate_exec_with_alias(
        parquet_exec(),
        vec![("a".to_string(), "a2".to_string())],
    );

    // Join on (a1 == a2)
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a1", &left.schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("a2", &right.schema()).unwrap()) as _,
    )];
    let join = hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner);

    // Only two RepartitionExecs added
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(
        plan_distrib,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a1@0, a2@0)]
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      AggregateExec: mode=FinalPartitioned, gby=[a2@0 as a2], aggr=[]
        RepartitionExec: partitioning=Hash([a2@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a2], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
    let plan_sort = test_config.to_plan(join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn hash_join_key_ordering() -> Result<()> {
    // group by (a as a1, b as b1)
    let left = aggregate_exec_with_alias(
        parquet_exec(),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    // group by (b, a)
    let right = aggregate_exec_with_alias(
        parquet_exec(),
        vec![
            ("b".to_string(), "b".to_string()),
            ("a".to_string(), "a".to_string()),
        ],
    );

    // Join on (b1 == b && a1 == a)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("b1", &left.schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("a1", &left.schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a", &right.schema()).unwrap()) as _,
        ),
    ];
    let join = hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner);

    // Only two RepartitionExecs added
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(
        plan_distrib,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(b1@1, b@0), (a1@0, a@1)]
      ProjectionExec: expr=[a1@1 as a1, b1@0 as b1]
        AggregateExec: mode=FinalPartitioned, gby=[b1@0 as b1, a1@1 as a1], aggr=[]
          RepartitionExec: partitioning=Hash([b1@0, a1@1], 10), input_partitions=10
            AggregateExec: mode=Partial, gby=[b@1 as b1, a@0 as a1], aggr=[]
              RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      AggregateExec: mode=FinalPartitioned, gby=[b@0 as b, a@1 as a], aggr=[]
        RepartitionExec: partitioning=Hash([b@0, a@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[b@1 as b, a@0 as a], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
    let plan_sort = test_config.to_plan(join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn multi_hash_join_key_ordering() -> Result<()> {
    let left = parquet_exec();
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a1".to_string()),
        ("b".to_string(), "b1".to_string()),
        ("c".to_string(), "c1".to_string()),
    ];
    let right = projection_exec_with_alias(parquet_exec(), alias_pairs);

    // Join on (a == a1 and b == b1 and c == c1)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("c1", &right.schema()).unwrap()) as _,
        ),
    ];
    let bottom_left_join =
        hash_join_exec(left.clone(), right.clone(), &join_on, &JoinType::Inner);

    // Projection(a as A, a as AA, b as B, c as C)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "A".to_string()),
        ("a".to_string(), "AA".to_string()),
        ("b".to_string(), "B".to_string()),
        ("c".to_string(), "C".to_string()),
    ];
    let bottom_left_projection =
        projection_exec_with_alias(bottom_left_join, alias_pairs);

    // Join on (c == c1 and b == b1 and a == a1)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("c1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema()).unwrap()) as _,
        ),
    ];
    let bottom_right_join =
        hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner);

    // Join on (B == b1 and C == c and AA = a1)
    let top_join_on = vec![
        (
            Arc::new(
                Column::new_with_schema("B", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("b1", &bottom_right_join.schema()).unwrap())
                as _,
        ),
        (
            Arc::new(
                Column::new_with_schema("C", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("c", &bottom_right_join.schema()).unwrap())
                as _,
        ),
        (
            Arc::new(
                Column::new_with_schema("AA", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("a1", &bottom_right_join.schema()).unwrap())
                as _,
        ),
    ];

    let top_join = hash_join_exec(
        bottom_left_projection.clone(),
        bottom_right_join,
        &top_join_on,
        &JoinType::Inner,
    );

    let predicate: Arc<dyn PhysicalExpr> = binary(
        col("c", top_join.schema().deref())?,
        Operator::Gt,
        lit(1i64),
        top_join.schema().deref(),
    )?;

    let filter_top_join: Arc<dyn ExecutionPlan> =
        Arc::new(FilterExec::try_new(predicate, top_join)?);

    // The bottom joins' join key ordering is adjusted based on the top join. And the top join should not introduce additional RepartitionExec
    let test_config = TestConfig::default();
    let plan_distrib =
        test_config.to_plan(filter_top_join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(
        plan_distrib,
        @r"
    FilterExec: c@6 > 1
      HashJoinExec: mode=Partitioned, join_type=Inner, on=[(B@2, b1@6), (C@3, c@2), (AA@1, a1@5)]
        ProjectionExec: expr=[a@0 as A, a@0 as AA, b@1 as B, c@2 as C]
          HashJoinExec: mode=Partitioned, join_type=Inner, on=[(b@1, b1@1), (c@2, c1@2), (a@0, a1@0)]
            RepartitionExec: partitioning=Hash([b@1, c@2, a@0], 10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
            RepartitionExec: partitioning=Hash([b1@1, c1@2, a1@0], 10), input_partitions=1
              ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1]
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        HashJoinExec: mode=Partitioned, join_type=Inner, on=[(b@1, b1@1), (c@2, c1@2), (a@0, a1@0)]
          RepartitionExec: partitioning=Hash([b@1, c@2, a@0], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          RepartitionExec: partitioning=Hash([b1@1, c1@2, a1@0], 10), input_partitions=1
            ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1]
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    "
    );
    let plan_sort = test_config.to_plan(filter_top_join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn reorder_join_keys_to_left_input() -> Result<()> {
    let left = parquet_exec();
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a1".to_string()),
        ("b".to_string(), "b1".to_string()),
        ("c".to_string(), "c1".to_string()),
    ];
    let right = projection_exec_with_alias(parquet_exec(), alias_pairs);

    // Join on (a == a1 and b == b1 and c == c1)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("c1", &right.schema()).unwrap()) as _,
        ),
    ];

    let bottom_left_join = ensure_distribution_helper(
        hash_join_exec(left.clone(), right.clone(), &join_on, &JoinType::Inner),
        10,
        true,
    )?;

    // Projection(a as A, a as AA, b as B, c as C)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "A".to_string()),
        ("a".to_string(), "AA".to_string()),
        ("b".to_string(), "B".to_string()),
        ("c".to_string(), "C".to_string()),
    ];
    let bottom_left_projection =
        projection_exec_with_alias(bottom_left_join, alias_pairs);

    // Join on (c == c1 and b == b1 and a == a1)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("c1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema()).unwrap()) as _,
        ),
    ];
    let bottom_right_join = ensure_distribution_helper(
        hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner),
        10,
        true,
    )?;

    // Join on (B == b1 and C == c and AA = a1)
    let top_join_on = vec![
        (
            Arc::new(
                Column::new_with_schema("B", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("b1", &bottom_right_join.schema()).unwrap())
                as _,
        ),
        (
            Arc::new(
                Column::new_with_schema("C", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("c", &bottom_right_join.schema()).unwrap())
                as _,
        ),
        (
            Arc::new(
                Column::new_with_schema("AA", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("a1", &bottom_right_join.schema()).unwrap())
                as _,
        ),
    ];

    let join_types = vec![
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ];

    for join_type in join_types {
        let top_join = hash_join_exec(
            bottom_left_projection.clone(),
            bottom_right_join.clone(),
            &top_join_on,
            &join_type,
        );

        let reordered = reorder_join_keys_to_inputs(top_join).unwrap();

        // The top joins' join key ordering is adjusted based on the children inputs.
        let (captured_join_type, modified_plan) =
            hide_first(reordered.as_ref(), r"join_type=(\w+)", "join_type=...");
        assert_eq!(captured_join_type, join_type.to_string());

        insta::allow_duplicates! {insta::assert_snapshot!(modified_plan, @r"
        HashJoinExec: mode=Partitioned, join_type=..., on=[(AA@1, a1@5), (B@2, b1@6), (C@3, c@2)]
          ProjectionExec: expr=[a@0 as A, a@0 as AA, b@1 as B, c@2 as C]
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a1@0), (b@1, b1@1), (c@2, c1@2)]
              RepartitionExec: partitioning=Hash([a@0, b@1, c@2], 10), input_partitions=1
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
              RepartitionExec: partitioning=Hash([a1@0, b1@1, c1@2], 10), input_partitions=1
                ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1]
                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c@2, c1@2), (b@1, b1@1), (a@0, a1@0)]
            RepartitionExec: partitioning=Hash([c@2, b@1, a@0], 10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
            RepartitionExec: partitioning=Hash([c1@2, b1@1, a1@0], 10), input_partitions=1
              ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1]
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        ");}
    }

    Ok(())
}

#[test]
fn reorder_join_keys_to_right_input() -> Result<()> {
    let left = parquet_exec();
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a1".to_string()),
        ("b".to_string(), "b1".to_string()),
        ("c".to_string(), "c1".to_string()),
    ];
    let right = projection_exec_with_alias(parquet_exec(), alias_pairs);

    // Join on (a == a1 and b == b1)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
        ),
    ];
    let bottom_left_join = ensure_distribution_helper(
        hash_join_exec(left.clone(), right.clone(), &join_on, &JoinType::Inner),
        10,
        true,
    )?;

    // Projection(a as A, a as AA, b as B, c as C)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "A".to_string()),
        ("a".to_string(), "AA".to_string()),
        ("b".to_string(), "B".to_string()),
        ("c".to_string(), "C".to_string()),
    ];
    let bottom_left_projection =
        projection_exec_with_alias(bottom_left_join, alias_pairs);

    // Join on (c == c1 and b == b1 and a == a1)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("c1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("b", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a1", &right.schema()).unwrap()) as _,
        ),
    ];
    let bottom_right_join = ensure_distribution_helper(
        hash_join_exec(left, right.clone(), &join_on, &JoinType::Inner),
        10,
        true,
    )?;

    // Join on (B == b1 and C == c and AA = a1)
    let top_join_on = vec![
        (
            Arc::new(
                Column::new_with_schema("B", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("b1", &bottom_right_join.schema()).unwrap())
                as _,
        ),
        (
            Arc::new(
                Column::new_with_schema("C", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("c", &bottom_right_join.schema()).unwrap())
                as _,
        ),
        (
            Arc::new(
                Column::new_with_schema("AA", &bottom_left_projection.schema()).unwrap(),
            ) as _,
            Arc::new(Column::new_with_schema("a1", &bottom_right_join.schema()).unwrap())
                as _,
        ),
    ];

    let join_types = vec![
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ];

    for join_type in join_types {
        let top_join = hash_join_exec(
            bottom_left_projection.clone(),
            bottom_right_join.clone(),
            &top_join_on,
            &join_type,
        );

        let reordered = reorder_join_keys_to_inputs(top_join).unwrap();

        // The top joins' join key ordering is adjusted based on the children inputs.
        let (_, plan_str) =
            hide_first(reordered.as_ref(), r"join_type=(\w+)", "join_type=...");
        insta::allow_duplicates! {insta::assert_snapshot!(plan_str, @r"
        HashJoinExec: mode=Partitioned, join_type=..., on=[(C@3, c@2), (B@2, b1@6), (AA@1, a1@5)]
          ProjectionExec: expr=[a@0 as A, a@0 as AA, b@1 as B, c@2 as C]
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a1@0), (b@1, b1@1)]
              RepartitionExec: partitioning=Hash([a@0, b@1], 10), input_partitions=1
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
              RepartitionExec: partitioning=Hash([a1@0, b1@1], 10), input_partitions=1
                ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1]
                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c@2, c1@2), (b@1, b1@1), (a@0, a1@0)]
            RepartitionExec: partitioning=Hash([c@2, b@1, a@0], 10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
            RepartitionExec: partitioning=Hash([c1@2, b1@1, a1@0], 10), input_partitions=1
              ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1]
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        ");}
    }

    Ok(())
}

/// These test cases use [`TestConfig::with_prefer_existing_sort`].
#[test]
fn multi_smj_joins() -> Result<()> {
    let test_config = TestConfig::default().with_prefer_existing_sort();

    let left = parquet_exec();
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a1".to_string()),
        ("b".to_string(), "b1".to_string()),
        ("c".to_string(), "c1".to_string()),
        ("d".to_string(), "d1".to_string()),
        ("e".to_string(), "e1".to_string()),
    ];
    let right = projection_exec_with_alias(parquet_exec(), alias_pairs);

    // SortMergeJoin does not support RightSemi and RightAnti join now
    let join_types = vec![
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ];

    // Join on (a == b1)
    let join_on = vec![(
        Arc::new(Column::new_with_schema("a", &schema()).unwrap()) as _,
        Arc::new(Column::new_with_schema("b1", &right.schema()).unwrap()) as _,
    )];

    for join_type in join_types {
        let join =
            sort_merge_join_exec(left.clone(), right.clone(), &join_on, &join_type);

        // Top join on (a == c)
        let top_join_on = vec![(
            Arc::new(Column::new_with_schema("a", &join.schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
        )];
        let top_join =
            sort_merge_join_exec(join.clone(), parquet_exec(), &top_join_on, &join_type);

        let mut settings = Settings::clone_current();
        settings.add_filter(&format!("join_type={join_type}"), "join_type=...");

        #[rustfmt::skip]
        insta::allow_duplicates! {
            settings.bind(|| {
                let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);

                match join_type {
                    // Should include 6 RepartitionExecs (3 hash, 3 round-robin), 3 SortExecs
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => {
                        assert_plan!(plan_distrib, @r"
                        SortMergeJoinExec: join_type=..., on=[(a@0, c@2)]
                          SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                            RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                              SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                            RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                              ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                          RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                            SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                        ");
                    }
                    // Should include 7 RepartitionExecs (4 hash, 3 round-robin), 4 SortExecs
                    // Since ordering of the left child is not preserved after SortMergeJoinExec
                    // when mode is Right, RightSemi, RightAnti, Full
                    // - We need to add one additional SortExec after SortMergeJoinExec in contrast the test cases
                    //   when mode is Inner, Left, LeftSemi, LeftAnti
                    // Similarly, since partitioning of the left side is not preserved
                    // when mode is Right, RightSemi, RightAnti, Full
                    // - We need to add one additional Hash Repartition after SortMergeJoinExec in contrast the test
                    //   cases when mode is Inner, Left, LeftSemi, LeftAnti
                    _ => {
                        assert_plan!(plan_distrib, @r"
                        SortMergeJoinExec: join_type=..., on=[(a@0, c@2)]
                          RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10, preserve_order=true, sort_exprs=a@0 ASC
                            SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
                              SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                                RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                                  SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                                  ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                    SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                          RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                            SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                        ");
                    }
                }

                let plan_sort = test_config.to_plan(top_join.clone(), &SORT_DISTRIB_DISTRIB);

                match join_type {
                    // Should include 6 RepartitionExecs (3 hash, 3 round-robin), 3 SortExecs
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => {
                        // TODO(wiedld): show different test result if enforce distribution first.
                        assert_plan!(plan_sort, @r"
                        SortMergeJoinExec: join_type=..., on=[(a@0, c@2)]
                          SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                            RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                              SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                            RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                              ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                          RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                            SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                        ");
                    }
                    // Should include 8 RepartitionExecs (4 hash, 8 round-robin), 4 SortExecs
                    // Since ordering of the left child is not preserved after SortMergeJoinExec
                    // when mode is Right, RightSemi, RightAnti, Full
                    // - We need to add one additional SortExec after SortMergeJoinExec in contrast the test cases
                    //   when mode is Inner, Left, LeftSemi, LeftAnti
                    // Similarly, since partitioning of the left side is not preserved
                    // when mode is Right, RightSemi, RightAnti, Full
                    // - We need to add one additional Hash Repartition and Roundrobin repartition after
                    //   SortMergeJoinExec in contrast the test cases when mode is Inner, Left, LeftSemi, LeftAnti
                    _ => {
                        // TODO(wiedld): show different test result if enforce distribution first.
                        assert_plan!(plan_sort, @r"
                        SortMergeJoinExec: join_type=..., on=[(a@0, c@2)]
                          RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10, preserve_order=true, sort_exprs=a@0 ASC
                            SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
                              SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                                RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                                  SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                                  ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                    SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                          RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                            SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                        ");
                    }
                }

                match join_type {
                    JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                        // This time we use (b1 == c) for top join
                        // Join on (b1 == c)
                        let top_join_on = vec![(
                            Arc::new(Column::new_with_schema("b1", &join.schema()).unwrap()) as _,
                            Arc::new(Column::new_with_schema("c", &schema()).unwrap()) as _,
                        )];
                        let top_join = sort_merge_join_exec(join, parquet_exec(), &top_join_on, &join_type);

                        let plan_distrib = test_config.to_plan(top_join.clone(), &DISTRIB_DISTRIB_SORT);

                        match join_type {
                            // Should include 6 RepartitionExecs(3 hash, 3 round-robin) and 3 SortExecs
                            JoinType::Inner | JoinType::Right => {
                                // TODO(wiedld): show different test result if enforce sorting first.
                                assert_plan!(plan_distrib, @r"
                                SortMergeJoinExec: join_type=..., on=[(b1@6, c@2)]
                                  SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                                    RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                                      SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                    RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                                      ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                        SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                                    SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                ");
                            }
                            // Should include 7 RepartitionExecs (4 hash, 3 round-robin) and 4 SortExecs
                            JoinType::Left | JoinType::Full => {
                                // TODO(wiedld): show different test result if enforce sorting first.
                                assert_plan!(plan_distrib, @r"
                                SortMergeJoinExec: join_type=..., on=[(b1@6, c@2)]
                                  RepartitionExec: partitioning=Hash([b1@6], 10), input_partitions=10, preserve_order=true, sort_exprs=b1@6 ASC
                                    SortExec: expr=[b1@6 ASC], preserve_partitioning=[true]
                                      SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                                        RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                                          SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                        RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                                          ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                            SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                                    SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                ");
                            }
                            // this match arm cannot be reached
                            _ => unreachable!()
                        }

                        let plan_sort = test_config.to_plan(top_join, &SORT_DISTRIB_DISTRIB);

                        match join_type {
                            // Should include 6 RepartitionExecs (3 of them preserves order) and 3 SortExecs
                            JoinType::Inner | JoinType::Right => {
                                // TODO(wiedld): show different test result if enforce distribution first.
                                assert_plan!(plan_sort, @r"
                                SortMergeJoinExec: join_type=..., on=[(b1@6, c@2)]
                                  SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                                    RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                                      SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                    RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                                      ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                        SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                                    SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                ");
                            }
                            // Should include 8 RepartitionExecs (4 of them preserves order) and 4 SortExecs
                            JoinType::Left | JoinType::Full => {
                                // TODO(wiedld): show different test result if enforce distribution first.
                                assert_plan!(plan_sort, @r"
                                SortMergeJoinExec: join_type=..., on=[(b1@6, c@2)]
                                  RepartitionExec: partitioning=Hash([b1@6], 10), input_partitions=10, preserve_order=true, sort_exprs=b1@6 ASC
                                    SortExec: expr=[b1@6 ASC], preserve_partitioning=[true]
                                      SortMergeJoinExec: join_type=..., on=[(a@0, b1@1)]
                                        RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1, maintains_sort_order=true
                                          SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
                                            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                        RepartitionExec: partitioning=Hash([b1@1], 10), input_partitions=1, maintains_sort_order=true
                                          ProjectionExec: expr=[a@0 as a1, b@1 as b1, c@2 as c1, d@3 as d1, e@4 as e1]
                                            SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
                                              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                  RepartitionExec: partitioning=Hash([c@2], 10), input_partitions=1, maintains_sort_order=true
                                    SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                                      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
                                ");
                            }
                            // this match arm cannot be reached
                            _ => unreachable!()
                        }
                    }
                    _ => {}
                }
            });
        }
    }
    Ok(())
}

/// These test cases use [`TestConfig::with_prefer_existing_sort`].
#[test]
fn smj_join_key_ordering() -> Result<()> {
    // group by (a as a1, b as b1)
    let left = aggregate_exec_with_alias(
        parquet_exec(),
        vec![
            ("a".to_string(), "a1".to_string()),
            ("b".to_string(), "b1".to_string()),
        ],
    );
    //Projection(a1 as a3, b1 as b3)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a1".to_string(), "a3".to_string()),
        ("b1".to_string(), "b3".to_string()),
    ];
    let left = projection_exec_with_alias(left, alias_pairs);

    // group by (b, a)
    let right = aggregate_exec_with_alias(
        parquet_exec(),
        vec![
            ("b".to_string(), "b".to_string()),
            ("a".to_string(), "a".to_string()),
        ],
    );

    //Projection(a as a2, b as b2)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a2".to_string()),
        ("b".to_string(), "b2".to_string()),
    ];
    let right = projection_exec_with_alias(right, alias_pairs);

    // Join on (b3 == b2 && a3 == a2)
    let join_on = vec![
        (
            Arc::new(Column::new_with_schema("b3", &left.schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("b2", &right.schema()).unwrap()) as _,
        ),
        (
            Arc::new(Column::new_with_schema("a3", &left.schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema("a2", &right.schema()).unwrap()) as _,
        ),
    ];
    let join = sort_merge_join_exec(left, right.clone(), &join_on, &JoinType::Inner);

    // TestConfig: Prefer existing sort.
    let test_config = TestConfig::default().with_prefer_existing_sort();

    // Test: run EnforceDistribution, then EnforceSort.
    // Only two RepartitionExecs added
    let plan_distrib = test_config.to_plan(join.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib, @r"
    SortMergeJoinExec: join_type=Inner, on=[(b3@1, b2@1), (a3@0, a2@0)]
      ProjectionExec: expr=[a1@0 as a3, b1@1 as b3]
        ProjectionExec: expr=[a1@1 as a1, b1@0 as b1]
          SortExec: expr=[b1@0 ASC, a1@1 ASC], preserve_partitioning=[true]
            AggregateExec: mode=FinalPartitioned, gby=[b1@0 as b1, a1@1 as a1], aggr=[]
              RepartitionExec: partitioning=Hash([b1@0, a1@1], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[b@1 as b1, a@0 as a1], aggr=[]
                  RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      ProjectionExec: expr=[a@1 as a2, b@0 as b2]
        SortExec: expr=[b@0 ASC, a@1 ASC], preserve_partitioning=[true]
          AggregateExec: mode=FinalPartitioned, gby=[b@0 as b, a@1 as a], aggr=[]
            RepartitionExec: partitioning=Hash([b@0, a@1], 10), input_partitions=10
              AggregateExec: mode=Partial, gby=[b@1 as b, a@0 as a], aggr=[]
                RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(join, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort, @r"
    SortMergeJoinExec: join_type=Inner, on=[(b3@1, b2@1), (a3@0, a2@0)]
      ProjectionExec: expr=[a1@0 as a3, b1@1 as b3]
        ProjectionExec: expr=[a1@1 as a1, b1@0 as b1]
          SortExec: expr=[b1@0 ASC, a1@1 ASC], preserve_partitioning=[true]
            AggregateExec: mode=FinalPartitioned, gby=[b1@0 as b1, a1@1 as a1], aggr=[]
              RepartitionExec: partitioning=Hash([b1@0, a1@1], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[b@1 as b1, a@0 as a1], aggr=[]
                  RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      ProjectionExec: expr=[a@1 as a2, b@0 as b2]
        SortExec: expr=[b@0 ASC, a@1 ASC], preserve_partitioning=[true]
          AggregateExec: mode=FinalPartitioned, gby=[b@0 as b, a@1 as a], aggr=[]
            RepartitionExec: partitioning=Hash([b@0, a@1], 10), input_partitions=10
              AggregateExec: mode=Partial, gby=[b@1 as b, a@0 as a], aggr=[]
                RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    Ok(())
}

#[test]
fn merge_does_not_need_sort() -> Result<()> {
    // see https://github.com/apache/datafusion/issues/4331
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    // Scan some sorted parquet files
    let exec = parquet_exec_multiple_sorted(vec![sort_key.clone()]);

    // Merge from multiple parquet files and keep the data sorted
    let exec: Arc<dyn ExecutionPlan> =
        Arc::new(SortPreservingMergeExec::new(sort_key, exec));

    // Test: run EnforceDistribution, then EnforceSort.
    //
    // The optimizer should not add an additional SortExec as the
    // data is already sorted
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(exec.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                    @r"
    SortPreservingMergeExec: [a@0 ASC]
      DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    //
    // In this case preserving ordering through order preserving operators is not desirable
    // (according to flag: PREFER_EXISTING_SORT)
    // hence in this case ordering lost during CoalescePartitionsExec and re-introduced with
    // SortExec at the top.
    let plan_sort = test_config.to_plan(exec, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                    @r"
    SortPreservingMergeExec: [a@0 ASC]
      DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    Ok(())
}

#[test]
fn union_to_interleave() -> Result<()> {
    // group by (a as a1)
    let left = aggregate_exec_with_alias(
        parquet_exec(),
        vec![("a".to_string(), "a1".to_string())],
    );
    // group by (a as a2)
    let right = aggregate_exec_with_alias(
        parquet_exec(),
        vec![("a".to_string(), "a1".to_string())],
    );

    //  Union
    let plan = UnionExec::try_new(vec![left, right])?;

    // final agg
    let plan =
        aggregate_exec_with_alias(plan, vec![("a1".to_string(), "a2".to_string())]);

    // Only two RepartitionExecs added, no final RepartitionExec required
    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a2@0 as a2], aggr=[]
      AggregateExec: mode=Partial, gby=[a1@0 as a2], aggr=[]
        InterleaveExec
          AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
            RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
              AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
                RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
            RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
              AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
                RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                  DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn union_not_to_interleave() -> Result<()> {
    // group by (a as a1)
    let left = aggregate_exec_with_alias(
        parquet_exec(),
        vec![("a".to_string(), "a1".to_string())],
    );
    // group by (a as a2)
    let right = aggregate_exec_with_alias(
        parquet_exec(),
        vec![("a".to_string(), "a1".to_string())],
    );

    //  Union
    let plan = UnionExec::try_new(vec![left, right])?;

    // final agg
    let plan =
        aggregate_exec_with_alias(plan, vec![("a1".to_string(), "a2".to_string())]);

    // Only two RepartitionExecs added, no final RepartitionExec required
    // TestConfig: Prefer existing union.
    let test_config = TestConfig::default().with_prefer_existing_union();

    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a2@0 as a2], aggr=[]
      RepartitionExec: partitioning=Hash([a2@0], 10), input_partitions=20
        AggregateExec: mode=Partial, gby=[a1@0 as a2], aggr=[]
          UnionExec
            AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
              RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
                  RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
            AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
              RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
                  RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                    DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

/// Builds `RepartitionExec(Hash([a], 10))` over a single-partition parquet scan.
fn hash_repartitioned_parquet_exec() -> Result<Arc<dyn ExecutionPlan>> {
    let schema = schema();
    Ok(Arc::new(RepartitionExec::try_new(
        parquet_exec(),
        Partitioning::Hash(vec![col("a", &schema)?], 10),
    )?))
}

/// Builds `FinalPartitioned <- RepartitionExec(Hash([alias], 10)) <- Partial <- input`,
/// i.e. an aggregate whose output is natively hash partitioned on its group key.
fn hash_partitioned_aggregate_exec(
    input: Arc<dyn ExecutionPlan>,
    column: &str,
    alias: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = schema();
    let group_by = PhysicalGroupBy::new_single(vec![(
        col(column, &input.schema())?,
        alias.to_string(),
    )]);
    let partial = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        group_by,
        vec![],
        vec![],
        input,
        schema.clone(),
    )?);
    let hash_expr = col(alias, &partial.schema())?;
    let repartition = Arc::new(RepartitionExec::try_new(
        partial,
        Partitioning::Hash(vec![hash_expr], 10),
    )?);
    let final_grouping = PhysicalGroupBy::new_single(vec![(
        Arc::new(Column::new(alias, 0)) as Arc<dyn PhysicalExpr>,
        alias.to_string(),
    )]);
    Ok(Arc::new(AggregateExec::try_new(
        AggregateMode::FinalPartitioned,
        final_grouping,
        vec![],
        vec![],
        repartition,
        schema,
    )?))
}

#[test]
fn interleave_falls_back_to_union_when_children_lose_partitioning() -> Result<()> {
    // An `InterleaveExec` whose children are hash partitioned only by
    // `RepartitionExec`s that nothing requires. The rule removes those
    // repartitions, after which the children can no longer be interleaved,
    // so the node must degrade to a `UnionExec` instead of failing
    // (https://github.com/apache/datafusion/issues/21826).
    let plan: Arc<dyn ExecutionPlan> = Arc::new(InterleaveExec::try_new(vec![
        hash_repartitioned_parquet_exec()?,
        hash_repartitioned_parquet_exec()?,
    ])?);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    UnionExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn interleave_fallback_still_satisfies_parent_hash_requirement() -> Result<()> {
    // Same as above, but a parent requires hash partitioning. After the
    // interleave degrades to a union, the parent's requirement is enforced
    // with a single repartition above the union.
    let interleave: Arc<dyn ExecutionPlan> = Arc::new(InterleaveExec::try_new(vec![
        hash_repartitioned_parquet_exec()?,
        hash_repartitioned_parquet_exec()?,
    ])?);
    let plan =
        aggregate_exec_with_alias(interleave, vec![("a".to_string(), "a".to_string())]);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
            UnionExec
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn existing_interleave_is_kept_when_children_stay_interleavable() -> Result<()> {
    // An `InterleaveExec` over hash-partitioned aggregates. The aggregates
    // require the hash partitioning, so the children stay interleavable and
    // the interleave is re-derived.
    let plan: Arc<dyn ExecutionPlan> = Arc::new(InterleaveExec::try_new(vec![
        hash_partitioned_aggregate_exec(parquet_exec(), "a", "a1")?,
        hash_partitioned_aggregate_exec(parquet_exec(), "a", "a1")?,
    ])?);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    InterleaveExec
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan.clone(), &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    // Interleaves are re-derived from unions, so with `prefer_existing_union`
    // the rule keeps the union it normalized the input interleave to.
    let test_config = TestConfig::default().with_prefer_existing_union();
    let plan_prefer_union = test_config.to_plan(plan, &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_prefer_union,
        @r"
    UnionExec
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    Ok(())
}

#[test]
fn interleave_broken_by_later_rewrite_is_repaired_on_next_pass() -> Result<()> {
    // The chain reported in https://github.com/apache/datafusion/issues/21826:
    // a distribution pass builds an interleave, a later rule changes one
    // child's partitioning while rebuilding the tree, and another distribution
    // pass runs afterwards.
    let alias = vec![("a".to_string(), "a1".to_string())];
    let union = union_exec(vec![
        aggregate_exec_with_alias(parquet_exec(), alias.clone()),
        aggregate_exec_with_alias(parquet_exec(), alias),
    ]);
    let config = TestConfig::default().config;
    let pass1 = EnsureRequirements::new().optimize(union, &config)?;
    assert!(pass1.is::<InterleaveExec>());

    // Stand-in for the later rewrite: one child loses its hash partitioning.
    // Rebuilding the interleave over it used to fail here.
    let children = pass1.children();
    let coalesced: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(Arc::clone(children[1])));
    let rewritten = Arc::clone(&pass1).replace_children(
        vec![Arc::clone(children[0]), coalesced],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    assert!(matches!(
        rewritten.output_partitioning(),
        Partitioning::UnknownPartitioning(10)
    ));
    // Without a repair, the plan is rejected rather than executed.
    assert!(check_plan_tree_sanity(&rewritten, &config.optimizer).is_err());

    // The next distribution pass restores a valid interleave.
    let pass2 = EnsureRequirements::new().optimize(rewritten, &config)?;
    check_plan_tree_sanity(&pass2, &config.optimizer)?;
    assert_plan!(pass2,
        @r"
    InterleaveExec
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      AggregateExec: mode=FinalPartitioned, gby=[a1@0 as a1], aggr=[]
        RepartitionExec: partitioning=Hash([a1@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[a@0 as a1], aggr=[]
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    Ok(())
}

/// A single-partition parquet scan with the given (inexact) row and byte
/// statistics, so `JoinSelection` can compare build and probe sizes.
fn parquet_exec_with_size(
    num_rows: usize,
    total_byte_size: usize,
) -> Arc<dyn ExecutionPlan> {
    let mut statistics = Statistics::new_unknown(&schema());
    statistics.num_rows = Precision::Inexact(num_rows);
    statistics.total_byte_size = Precision::Inexact(total_byte_size);
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("test:///").unwrap(),
        Arc::new(ParquetSource::new(schema())),
    )
    .with_file(PartitionedFile::new(
        "x".to_string(),
        total_byte_size as u64,
    ))
    .with_statistics(statistics)
    .build();
    DataSourceExec::from_data_source(config)
}

#[test]
fn issue_21826_join_selection_after_distribution_pass() -> Result<()> {
    // The exact chain from https://github.com/apache/datafusion/issues/21826:
    // a distribution pass turns a union of hash joins into an interleave,
    // `JoinSelection` then swaps the sides of one join, which changes that
    // child's output partitioning, and a second distribution pass follows.
    let schema = schema();
    let on: JoinOn = vec![(col("a", &schema)?, col("a", &schema)?)];
    let big = || parquet_exec_with_size(100_000, 8_000_000);
    let small = || parquet_exec_with_size(10, 800);
    let union = union_exec(vec![
        // Build side is the bigger input: JoinSelection swaps this join.
        hash_join_exec(big(), small(), &on, &JoinType::Inner),
        // Already the right way around: left as is.
        hash_join_exec(small(), big(), &on, &JoinType::Inner),
    ]);
    let config = TestConfig::default().config;

    let pass1 = EnsureRequirements::new().optimize(union, &config)?;
    assert!(pass1.is::<InterleaveExec>());

    // Rebuilding the interleave over the swapped join used to fail here with
    // "Can not create InterleaveExec: new children can not be interleaved".
    let reordered = JoinSelection::new().optimize(pass1, &config)?;
    assert!(matches!(
        reordered.output_partitioning(),
        Partitioning::UnknownPartitioning(10)
    ));
    // Without a repair, the plan is rejected rather than executed.
    assert!(check_plan_tree_sanity(&reordered, &config.optimizer).is_err());

    // The second distribution pass repairs it. The two joins no longer share
    // a partitioning, so the result is a plain union.
    let pass2 = EnsureRequirements::new().optimize(reordered, &config)?;
    check_plan_tree_sanity(&pass2, &config.optimizer)?;
    assert_plan!(pass2,
        @r"
    UnionExec
      ProjectionExec: expr=[a@5 as a, b@6 as b, c@7 as c, d@8 as d, e@9 as e, a@0 as a, b@1 as b, c@2 as c, d@3 as d, e@4 as e]
        HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a@0)]
          RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
          RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      HashJoinExec: mode=Partitioned, join_type=Inner, on=[(a@0, a@0)]
        RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=1
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    Ok(())
}

#[test]
fn added_repartition_to_single_partition() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan = aggregate_exec_with_alias(parquet_exec(), alias);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_deepest_node() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan = aggregate_exec_with_alias(filter_exec(parquet_exec()), alias);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_unsorted_limit() -> Result<()> {
    let plan = limit_exec(filter_exec(parquet_exec()));

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    GlobalLimitExec: skip=0, fetch=100
      CoalescePartitionsExec
        LocalLimitExec: fetch=100
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // nothing sorts the data, so the local limit doesn't require sorted data either
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_sorted_limit() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = limit_exec(sort_exec(sort_key, parquet_exec()));

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    GlobalLimitExec: skip=0, fetch=100
      LocalLimitExec: fetch=100
        SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // data is sorted so can't repartition here
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_sorted_limit_with_filter() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_required_exec_with_req(
        filter_exec(sort_exec(sort_key.clone(), parquet_exec())),
        sort_key,
    );

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortRequiredExec: [c@2 ASC]
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
          SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // We can use repartition here, ordering requirement by SortRequiredExec
    // is still satisfied.
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_ignores_limit() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan = aggregate_exec_with_alias(
        limit_exec(filter_exec(limit_exec(parquet_exec()))),
        alias,
    );

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            GlobalLimitExec: skip=0, fetch=100
              CoalescePartitionsExec
                LocalLimitExec: fetch=100
                  FilterExec: c@2 = 0
                    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                      GlobalLimitExec: skip=0, fetch=100
                        LocalLimitExec: fetch=100
                          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // repartition should happen prior to the filter to maximize parallelism
    // Expect no repartition to happen for local limit (DataSourceExec)

    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_ignores_union() -> Result<()> {
    let plan = union_exec(vec![parquet_exec(); 5]);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    UnionExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Expect no repartition of DataSourceExec
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_through_sort_preserving_merge() -> Result<()> {
    // sort preserving merge with non-sorted input
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_preserving_merge_exec(sort_key, parquet_exec());

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_ignores_sort_preserving_merge() -> Result<()> {
    // sort preserving merge already sorted input,
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_preserving_merge_exec(
        sort_key.clone(),
        parquet_exec_multiple_sorted(vec![sort_key]),
    );

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    // Test: run EnforceDistribution, then EnforceSort
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [c@2 ASC]
      DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    // should not sort (as the data was already sorted)
    // should not repartition, since increased parallelism is not beneficial for SortPReservingMerge

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [c@2 ASC]
      DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    Ok(())
}

#[test]
fn repartition_ignores_sort_preserving_merge_with_union() -> Result<()> {
    // 2 sorted parquet files unioned (partitions are concatenated, sort is preserved)
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = union_exec(vec![
        parquet_exec_with_sort(schema, vec![sort_key.clone()]);
        2
    ]);
    let plan = sort_preserving_merge_exec(sort_key, input);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    // Test: run EnforceDistribution, then EnforceSort.
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [c@2 ASC]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    //
    // should not repartition / sort (as the data was already sorted)

    // test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [c@2 ASC]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    Ok(())
}

/// These test cases use [`TestConfig::with_prefer_existing_sort`].
#[test]
fn repartition_does_not_destroy_sort() -> Result<()> {
    //  SortRequired
    //    Parquet(sorted)
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("d", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_required_exec_with_req(
        filter_exec(parquet_exec_with_sort(schema, vec![sort_key.clone()])),
        sort_key,
    );

    // TestConfig: Prefer existing sort.
    let test_config = TestConfig::default().with_prefer_existing_sort();

    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortRequiredExec: [d@3 ASC]
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[d@3 ASC], file_type=parquet
    ");
    // during repartitioning ordering is preserved
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_does_not_destroy_sort_more_complex() -> Result<()> {
    // model a more complicated scenario where one child of a union can be repartitioned for performance
    // but the other can not be
    //
    // Union
    //  SortRequired
    //    Parquet(sorted)
    //  Filter
    //    Parquet(unsorted)

    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input1 = sort_required_exec_with_req(
        parquet_exec_with_sort(schema, vec![sort_key.clone()]),
        sort_key,
    );
    let input2 = filter_exec(parquet_exec());
    let plan = union_exec(vec![input1, input2]);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    UnionExec
      SortRequiredExec: [c@2 ASC]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // union input 1: no repartitioning
    // union input 2: should repartition
    //
    // should not repartition below the SortRequired as that
    // branch doesn't benefit from increased parallelism

    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_transitively_with_projection() -> Result<()> {
    let schema = schema();
    let proj_exprs = vec![ProjectionExpr {
        expr: Arc::new(BinaryExpr::new(
            col("a", &schema)?,
            Operator::Plus,
            col("b", &schema)?,
        )) as _,
        alias: "sum".to_string(),
    }];
    // non sorted input
    let proj = Arc::new(ProjectionExec::try_new(proj_exprs, parquet_exec())?);
    let sort_key = [PhysicalSortExpr {
        expr: col("sum", &proj.schema())?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_preserving_merge_exec(sort_key, proj);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [sum@0 ASC]
      SortExec: expr=[sum@0 ASC], preserve_partitioning=[true]
        ProjectionExec: expr=[a@0 + b@1 as sum]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [sum@0 ASC]
      SortExec: expr=[sum@0 ASC], preserve_partitioning=[true]
        ProjectionExec: expr=[a@0 + b@1 as sum]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Since this projection is not trivial, increasing parallelism is beneficial

    Ok(())
}

#[test]
fn repartition_ignores_transitively_with_projection() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let alias = vec![
        ("a".to_string(), "a".to_string()),
        ("b".to_string(), "b".to_string()),
        ("c".to_string(), "c".to_string()),
    ];
    // sorted input
    let plan = sort_required_exec_with_req(
        projection_exec_with_alias(
            parquet_exec_multiple_sorted(vec![sort_key.clone()]),
            alias,
        ),
        sort_key,
    );

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortRequiredExec: [c@2 ASC]
      ProjectionExec: expr=[a@0 as a, b@1 as b, c@2 as c]
        DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    // Since this projection is trivial, increasing parallelism is not beneficial

    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_transitively_past_sort_with_projection() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let alias = vec![
        ("a".to_string(), "a".to_string()),
        ("b".to_string(), "b".to_string()),
        ("c".to_string(), "c".to_string()),
    ];
    let plan = sort_preserving_merge_exec(
        sort_key.clone(),
        sort_exec_with_preserve_partitioning(
            sort_key,
            projection_exec_with_alias(parquet_exec(), alias),
        ),
    );

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    ProjectionExec: expr=[a@0 as a, b@1 as b, c@2 as c]
      SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Since this projection is trivial, increasing parallelism is not beneficial
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn repartition_transitively_past_sort_with_filter() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_exec(sort_key, filter_exec(parquet_exec()));

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    // Expect repartition on the input to the sort (as it can benefit from additional parallelism)

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Expect repartition on the input of the filter (as it can benefit from additional parallelism)

    Ok(())
}

#[test]
#[cfg(feature = "parquet")]
fn repartition_transitively_past_sort_with_projection_and_filter() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan = sort_exec(
        sort_key,
        projection_exec_with_alias(
            filter_exec(parquet_exec()),
            vec![
                ("a".to_string(), "a".to_string()),
                ("b".to_string(), "b".to_string()),
                ("c".to_string(), "c".to_string()),
            ],
        ),
    );

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      ProjectionExec: expr=[a@0 as a, b@1 as b, c@2 as c]
        SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    // Expect repartition on the input to the sort (as it can benefit from additional parallelism)
    // repartition is lowest down

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      ProjectionExec: expr=[a@0 as a, b@1 as b, c@2 as c]
        SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    Ok(())
}

#[test]
fn parallelization_single_partition() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan_parquet = aggregate_exec_with_alias(parquet_exec(), alias.clone());
    let plan_csv = aggregate_exec_with_alias(csv_exec(), alias);

    let test_config = TestConfig::default()
        .with_prefer_repartition_file_scans(10)
        .with_query_execution_partitions(2);

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
                                                                                        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={2 groups: [[x:0..50], [x:50..100]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
                                                                                        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={2 groups: [[x:0..50], [x:50..100]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_multiple_files() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    let plan = filter_exec(parquet_exec_multiple_sorted(vec![sort_key.clone()]));
    let plan = sort_required_exec_with_req(plan, sort_key);

    let test_config = TestConfig::default()
        .with_prefer_existing_sort()
        .with_prefer_repartition_file_scans(1);

    // The groups must have only contiguous ranges of rows from the same file
    // if any group has rows from multiple files, the data is no longer sorted destroyed
    // https://github.com/apache/datafusion/issues/8451
    let test_config_concurrency_3 =
        test_config.clone().with_query_execution_partitions(3);
    let plan_3_distrib =
        test_config_concurrency_3.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_3_distrib,
                                                                                        @r"
    SortRequiredExec: [a@0 ASC]
      FilterExec: c@2 = 0
        DataSourceExec: file_groups={3 groups: [[x:0..50], [y:0..100], [x:50..100]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");
    let plan_3_sort =
        test_config_concurrency_3.to_plan(plan.clone(), &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_3_distrib, plan_3_sort);

    let test_config_concurrency_8 = test_config.with_query_execution_partitions(8);
    let plan_8_distrib =
        test_config_concurrency_8.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_8_distrib,
                                                                                        @r"
    SortRequiredExec: [a@0 ASC]
      FilterExec: c@2 = 0
        DataSourceExec: file_groups={8 groups: [[x:0..25], [x:25..50], [x:50..75], [x:75..100], [y:0..25], [y:25..50], [y:50..75], [y:75..100]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");
    let plan_8_sort = test_config_concurrency_8.to_plan(plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_8_distrib, plan_8_sort);

    Ok(())
}

#[test]
/// DataSourceExec on compressed csv file will not be partitioned
/// (Not able to decompress chunked csv file)
fn parallelization_compressed_csv() -> Result<()> {
    let compression_types = [
        FileCompressionType::GZIP,
        FileCompressionType::BZIP2,
        FileCompressionType::XZ,
        FileCompressionType::ZSTD,
        FileCompressionType::UNCOMPRESSED,
    ];

    #[rustfmt::skip]
    insta::allow_duplicates! {
        for compression_type in compression_types {
            let plan = aggregate_exec_with_alias(
                DataSourceExec::from_data_source(
                    FileScanConfigBuilder::new(ObjectStoreUrl::parse("test:///").unwrap(), {
                        let options = CsvOptions {
                            has_header: Some(false),
                            delimiter: b',',
                            quote: b'"',
                            ..Default::default()
                        };
                        Arc::new(CsvSource::new(schema()).with_csv_options(options))
                    })
                    .with_file(PartitionedFile::new("x".to_string(), 100))
                    .with_file_compression_type(compression_type)
                    .build(),
                ),
                vec![("a".to_string(), "a".to_string())],
            );
            let test_config = TestConfig::default()
                .with_query_execution_partitions(2)
                .with_prefer_repartition_file_scans(10);

            let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
            if compression_type.is_compressed() {
                // Compressed files cannot be partitioned
                assert_plan!(plan_distrib,
                    @r"
                AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
                  RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2
                    AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
                      RepartitionExec: partitioning=RoundRobinBatch(2), input_partitions=1
                        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
                ");
            } else {
                // Uncompressed files can be partitioned
                assert_plan!(plan_distrib,
                    @r"
                AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
                  RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2
                    AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
                      DataSourceExec: file_groups={2 groups: [[x:0..50], [x:50..100]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
                ");
            }

            let plan_sort = test_config.to_plan(plan, &SORT_DISTRIB_DISTRIB);
            assert_plan!(plan_distrib, plan_sort);
        }
    }
    Ok(())
}

#[test]
fn parallelization_two_partitions() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan_parquet = aggregate_exec_with_alias(parquet_exec_multiple(), alias.clone());
    let plan_csv = aggregate_exec_with_alias(csv_exec_multiple(), alias);

    let test_config = TestConfig::default()
        .with_query_execution_partitions(2)
        .with_prefer_repartition_file_scans(10);

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
                                                                                    @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={2 groups: [[x:0..100], [y:0..100]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Plan already has two partitions
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib, @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={2 groups: [[x:0..100], [y:0..100]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    // Plan already has two partitions
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_two_partitions_into_four() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan_parquet = aggregate_exec_with_alias(parquet_exec_multiple(), alias.clone());
    let plan_csv = aggregate_exec_with_alias(csv_exec_multiple(), alias);

    let test_config = TestConfig::default()
        .with_query_execution_partitions(4)
        .with_prefer_repartition_file_scans(10);

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    // Multiple source files split across partitions
    assert_plan!(plan_parquet_distrib,
                                                                                    @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={4 groups: [[x:0..50], [x:50..100], [y:0..50], [y:50..100]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Multiple source files split across partitions
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    // Multiple source files split across partitions
    assert_plan!(plan_csv_distrib, @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={4 groups: [[x:0..50], [x:50..100], [y:0..50], [y:50..100]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    // Multiple source files split across partitions
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_sorted_limit() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan_parquet = limit_exec(sort_exec(sort_key.clone(), parquet_exec()));
    let plan_csv = limit_exec(sort_exec(sort_key, csv_exec()));

    let test_config = TestConfig::default();

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib, @r"
    GlobalLimitExec: skip=0, fetch=100
      LocalLimitExec: fetch=100
        SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // data is sorted so can't repartition here
    // Doesn't parallelize for SortExec without preserve_partitioning
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
        @r"
    GlobalLimitExec: skip=0, fetch=100
      LocalLimitExec: fetch=100
        SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    // data is sorted so can't repartition here
    // Doesn't parallelize for SortExec without preserve_partitioning
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_limit_with_filter() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let plan_parquet =
        limit_exec(filter_exec(sort_exec(sort_key.clone(), parquet_exec())));
    let plan_csv = limit_exec(filter_exec(sort_exec(sort_key, csv_exec())));

    let test_config = TestConfig::default();

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    // even though data is sorted, we can use repartition here. Since
    // ordering is not used in subsequent stages anyway.
    // SortExec doesn't benefit from input partitioning
    assert_plan!(plan_parquet_distrib,
        @r"
    GlobalLimitExec: skip=0, fetch=100
      CoalescePartitionsExec
        LocalLimitExec: fetch=100
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
              SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    // even though data is sorted, we can use repartition here. Since
    // ordering is not used in subsequent stages anyway.
    // SortExec doesn't benefit from input partitioning
    assert_plan!(plan_csv_distrib,
                                                                                    @r"
    GlobalLimitExec: skip=0, fetch=100
      CoalescePartitionsExec
        LocalLimitExec: fetch=100
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1, maintains_sort_order=true
              SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
                DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_ignores_limit() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan_parquet = aggregate_exec_with_alias(
        limit_exec(filter_exec(limit_exec(parquet_exec()))),
        alias.clone(),
    );
    let plan_csv =
        aggregate_exec_with_alias(limit_exec(filter_exec(limit_exec(csv_exec()))), alias);

    let test_config = TestConfig::default();

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            GlobalLimitExec: skip=0, fetch=100
              CoalescePartitionsExec
                LocalLimitExec: fetch=100
                  FilterExec: c@2 = 0
                    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                      GlobalLimitExec: skip=0, fetch=100
                        LocalLimitExec: fetch=100
                          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // repartition should happen prior to the filter to maximize parallelism
    // Limit doesn't benefit from input partitioning - no parallelism
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      RepartitionExec: partitioning=Hash([a@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            GlobalLimitExec: skip=0, fetch=100
              CoalescePartitionsExec
                LocalLimitExec: fetch=100
                  FilterExec: c@2 = 0
                    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                      GlobalLimitExec: skip=0, fetch=100
                        LocalLimitExec: fetch=100
                          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    // repartition should happen prior to the filter to maximize parallelism
    // Limit doesn't benefit from input partitioning - no parallelism
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_union_inputs() -> Result<()> {
    let plan_parquet = union_exec(vec![parquet_exec(); 5]);
    let plan_csv = union_exec(vec![csv_exec(); 5]);

    let test_config = TestConfig::default();

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
                                                                                    @r"
    UnionExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    // Union doesn't benefit from input partitioning - no parallelism
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
                                                                                    @r"
    UnionExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    ");
    // Union doesn't benefit from input partitioning - no parallelism
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_prior_to_sort_preserving_merge() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    // sort preserving merge already sorted input,
    let plan_parquet = sort_preserving_merge_exec(
        sort_key.clone(),
        parquet_exec_with_sort(schema, vec![sort_key.clone()]),
    );
    let plan_csv =
        sort_preserving_merge_exec(sort_key.clone(), csv_exec_with_sort(vec![sort_key]));

    let test_config = TestConfig::default();

    // Expected Outcome:
    // parallelization is not beneficial for SortPreservingMerge

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet"
    );
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false"
    );
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_sort_preserving_merge_with_union() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    // 2 sorted parquet files unioned (partitions are concatenated, sort is preserved)
    let input_parquet =
        union_exec(vec![
            parquet_exec_with_sort(schema, vec![sort_key.clone()]);
            2
        ]);
    let input_csv = union_exec(vec![csv_exec_with_sort(vec![sort_key.clone()]); 2]);
    let plan_parquet = sort_preserving_merge_exec(sort_key.clone(), input_parquet);
    let plan_csv = sort_preserving_merge_exec(sort_key, input_csv);

    let test_config = TestConfig::default();

    // Expected Outcome:
    // should not repartition (union doesn't benefit from increased parallelism)
    // should not sort (as the data was already sorted)

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
        @r"
    SortPreservingMergeExec: [c@2 ASC]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_sort,
        @r"
    SortPreservingMergeExec: [c@2 ASC]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    // no SPM
    // has coalesce

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
        @r"
    SortPreservingMergeExec: [c@2 ASC]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
    ");
    let plan_csv_sort = test_config.to_plan(plan_csv.clone(), &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_sort,
        @r"
    SortPreservingMergeExec: [c@2 ASC]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
    ");
    // no SPM
    // has coalesce

    Ok(())
}

#[test]
fn parallelization_does_not_benefit() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    //  SortRequired
    //    Parquet(sorted)
    let plan_parquet = sort_required_exec_with_req(
        parquet_exec_with_sort(schema, vec![sort_key.clone()]),
        sort_key.clone(),
    );
    let plan_csv =
        sort_required_exec_with_req(csv_exec_with_sort(vec![sort_key.clone()]), sort_key);

    let test_config = TestConfig::default();

    // Expected Outcome:
    // no parallelization, because SortRequiredExec doesn't benefit from increased parallelism

    // Test: with parquet
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_parquet_distrib,
        @r"
    SortRequiredExec: [c@2 ASC]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    // Test: with csv
    let plan_csv_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_csv_distrib,
        @r"
    SortRequiredExec: [c@2 ASC]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
    ");
    let plan_csv_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_csv_distrib, plan_csv_sort);

    Ok(())
}

#[test]
fn parallelization_ignores_transitively_with_projection_parquet() -> Result<()> {
    // sorted input
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    //Projection(a as a2, b as b2)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a2".to_string()),
        ("c".to_string(), "c2".to_string()),
    ];
    let proj_parquet = projection_exec_with_alias(
        parquet_exec_with_sort(schema, vec![sort_key]),
        alias_pairs,
    );
    let sort_key_after_projection = [PhysicalSortExpr {
        expr: col("c2", &proj_parquet.schema())?,
        options: SortOptions::default(),
    }]
    .into();
    let plan_parquet =
        sort_preserving_merge_exec(sort_key_after_projection, proj_parquet);

    assert_plan!(plan_parquet,
        @r"
    SortPreservingMergeExec: [c2@1 ASC]
      ProjectionExec: expr=[a@0 as a2, c@2 as c2]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    let test_config = TestConfig::default();
    let plan_parquet_distrib =
        test_config.to_plan(plan_parquet.clone(), &DISTRIB_DISTRIB_SORT);
    // Expected Outcome:
    // data should not be repartitioned / resorted
    assert_plan!(plan_parquet_distrib,
                                                                                    @r"
    ProjectionExec: expr=[a@0 as a2, c@2 as c2]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_parquet_sort = test_config.to_plan(plan_parquet, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_parquet_distrib, plan_parquet_sort);

    Ok(())
}

#[test]
fn parallelization_ignores_transitively_with_projection_csv() -> Result<()> {
    // sorted input
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    //Projection(a as a2, b as b2)
    let alias_pairs: Vec<(String, String)> = vec![
        ("a".to_string(), "a2".to_string()),
        ("c".to_string(), "c2".to_string()),
    ];

    let proj_csv =
        projection_exec_with_alias(csv_exec_with_sort(vec![sort_key]), alias_pairs);
    let sort_key_after_projection = [PhysicalSortExpr {
        expr: col("c2", &proj_csv.schema())?,
        options: SortOptions::default(),
    }]
    .into();
    let plan_csv = sort_preserving_merge_exec(sort_key_after_projection, proj_csv);
    assert_plan!(plan_csv,
                                                                                        @r"
    SortPreservingMergeExec: [c2@1 ASC]
      ProjectionExec: expr=[a@0 as a2, c@2 as c2]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
    ");

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(plan_csv.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    ProjectionExec: expr=[a@0 as a2, c@2 as c2]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=csv, has_header=false
    ");
    // Expected Outcome:
    // data should not be repartitioned / resorted
    let plan_sort = test_config.to_plan(plan_csv, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn remove_redundant_roundrobins() -> Result<()> {
    let input = parquet_exec();
    let repartition = repartition_exec(repartition_exec(input));
    let physical_plan = repartition_exec(filter_exec(repartition));
    assert_plan!(physical_plan,
                                                                                        @r"
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=10
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=10
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    FilterExec: c@2 = 0
      RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

/// This test case uses [`TestConfig::with_prefer_existing_sort`].
#[test]
fn remove_unnecessary_spm_after_filter() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key.clone()]);
    let physical_plan = sort_preserving_merge_exec(sort_key, filter_exec(input));

    // TestConfig: Prefer existing sort.
    let test_config = TestConfig::default().with_prefer_existing_sort();

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    // Expected Outcome:
    // Original plan expects its output to be ordered by c@2 ASC.
    // This is still satisfied since, after filter that column is constant.
    assert_plan!(plan_distrib,
                                                                                        @r"
    CoalescePartitionsExec
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2, preserve_order=true, sort_exprs=c@2 ASC
          DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

/// This test case uses [`TestConfig::with_prefer_existing_sort`].
#[test]
fn preserve_ordering_through_repartition() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("d", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key.clone()]);
    let physical_plan = sort_preserving_merge_exec(sort_key, filter_exec(input));

    // TestConfig: Prefer existing sort.
    let test_config = TestConfig::default().with_prefer_existing_sort();

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [d@3 ASC]
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2, preserve_order=true, sort_exprs=d@3 ASC
          DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[d@3 ASC], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn preserve_ordering_for_streaming_sorted_aggregate() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key]);
    let physical_plan = partitioned_count_aggregate_exec(
        input,
        vec![("a".to_string(), "a".to_string())],
        "b",
    );

    let test_config = TestConfig::default().with_query_execution_partitions(2);

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib, @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[COUNT(b)], group_clustering_mode=Full
      RepartitionExec: partitioning=Hash([a@0], 2), input_partitions=2, preserve_order=true, sort_exprs=a@0 ASC
        AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[COUNT(b)], group_clustering_mode=Full
          DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn preserve_ordering_for_streaming_partially_sorted_aggregate() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key]);
    let physical_plan = partitioned_count_aggregate_exec(
        input,
        vec![
            ("a".to_string(), "a".to_string()),
            ("b".to_string(), "b".to_string()),
        ],
        "c",
    );

    let test_config = TestConfig::default().with_query_execution_partitions(2);

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib, @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a, b@1 as b], aggr=[COUNT(c)], group_clustering_mode=Partial([0])
      RepartitionExec: partitioning=Hash([a@0, b@1], 2), input_partitions=2, preserve_order=true, sort_exprs=a@0 ASC
        AggregateExec: mode=Partial, gby=[a@0 as a, b@1 as b], aggr=[COUNT(c)], group_clustering_mode=Partial([0])
          DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn do_not_preserve_ordering_through_repartition() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key.clone()]);
    let physical_plan = sort_preserving_merge_exec(sort_key, filter_exec(input));

    let test_config = TestConfig::default();

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    // Test: run EnforceDistribution, then EnforceSort.
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
            DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
            DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    Ok(())
}

#[test]
fn no_need_for_sort_after_filter() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key.clone()]);
    let physical_plan = sort_preserving_merge_exec(sort_key, filter_exec(input));

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib, @r"
    CoalescePartitionsExec
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
          DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);
    // After CoalescePartitionsExec c is still constant. Hence c@2 ASC ordering is already satisfied.
    // Since after this stage c is constant. c@2 ASC ordering is already satisfied.

    Ok(())
}

#[test]
fn do_not_preserve_ordering_through_repartition2() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key]);

    let sort_req = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let physical_plan = sort_preserving_merge_exec(sort_req, filter_exec(input));

    let test_config = TestConfig::default();

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    // Test: run EnforceDistribution, then EnforceSort.
    assert_plan!(plan_distrib,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
            DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    // Test: result IS DIFFERENT, if EnforceSorting is run first:
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_sort,
                                                                                        @r"
    SortPreservingMergeExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
            DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    Ok(())
}

#[test]
fn do_not_preserve_ordering_through_repartition3() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key]);
    let physical_plan = filter_exec(input);

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    FilterExec: c@2 = 0
      RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
        DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn do_not_put_sort_when_input_is_invalid() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec();
    let physical_plan = sort_required_exec_with_req(filter_exec(input), sort_key);
    // Ordering requirement of sort required exec is NOT satisfied
    // by existing ordering at the source.
    assert_plan!(physical_plan, @r"
    SortRequiredExec: [a@0 ASC]
      FilterExec: c@2 = 0
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 10;
    config.optimizer.enable_round_robin_repartition = true;
    config.optimizer.prefer_existing_sort = false;
    let dist_plan = EnsureRequirements::new().optimize(physical_plan, &config)?;
    // Since at the start of the rule ordering requirement is not satisfied
    // EnforceDistribution rule doesn't satisfy this requirement either.
    assert_plan!(dist_plan, @r"
    SortRequiredExec: [a@0 ASC]
      SortExec: expr=[a@0 ASC], preserve_partitioning=[true]
        FilterExec: c@2 = 0
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    Ok(())
}

#[test]
fn put_sort_when_input_is_valid() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("a", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let input = parquet_exec_multiple_sorted(vec![sort_key.clone()]);
    let physical_plan = sort_required_exec_with_req(filter_exec(input), sort_key);

    // Ordering requirement of sort required exec is satisfied
    // by existing ordering at the source.
    assert_plan!(physical_plan, @r"
    SortRequiredExec: [a@0 ASC]
      FilterExec: c@2 = 0
        DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 10;
    config.optimizer.enable_round_robin_repartition = true;
    config.optimizer.prefer_existing_sort = false;
    let dist_plan = EnsureRequirements::new().optimize(physical_plan, &config)?;
    // Since at the start of the rule ordering requirement is satisfied
    // EnforceDistribution rule satisfy this requirement also.
    assert_plan!(dist_plan, @r"
    SortRequiredExec: [a@0 ASC]
      FilterExec: c@2 = 0
        DataSourceExec: file_groups={10 groups: [[x:0..20], [y:0..20], [x:20..40], [y:20..40], [x:40..60], [y:40..60], [x:60..80], [y:60..80], [x:80..100], [y:80..100]]}, projection=[a, b, c, d, e], output_ordering=[a@0 ASC], file_type=parquet
    ");

    Ok(())
}

#[test]
fn do_not_add_unnecessary_hash() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let alias = vec![("a".to_string(), "a".to_string())];
    let input = parquet_exec_with_sort(schema, vec![sort_key]);
    let physical_plan = aggregate_exec_with_alias(input, alias);

    // TestConfig:
    // Make sure target partition number is 1. In this case hash repartition is unnecessary.
    let test_config = TestConfig::default().with_query_execution_partitions(1);

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn do_not_add_unnecessary_hash2() -> Result<()> {
    let schema = schema();
    let sort_key = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let alias = vec![("a".to_string(), "a".to_string())];
    let input = parquet_exec_multiple_sorted(vec![sort_key]);
    let aggregate = aggregate_exec_with_alias(input, alias.clone());
    let physical_plan = aggregate_exec_with_alias(aggregate, alias);

    // TestConfig:
    // Make sure target partition number is larger than 2 (e.g partition number at the source).
    let test_config = TestConfig::default().with_query_execution_partitions(4);

    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
      AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
        AggregateExec: mode=FinalPartitioned, gby=[a@0 as a], aggr=[]
          RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=4
            AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[]
              RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=2
                DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");
    // Since hash requirements of this operator is satisfied. There shouldn't be
    // a hash repartition here
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn optimize_away_unnecessary_repartition() -> Result<()> {
    let physical_plan = coalesce_partitions_exec(repartition_exec(parquet_exec()));
    assert_plan!(physical_plan,
                                                                                        @r"
    CoalescePartitionsExec
      RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

#[test]
fn optimize_away_unnecessary_repartition2() -> Result<()> {
    let physical_plan = filter_exec(repartition_exec(coalesce_partitions_exec(
        filter_exec(repartition_exec(parquet_exec())),
    )));
    assert_plan!(physical_plan,
                                                                                        @r"
    FilterExec: c@2 = 0
      RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
        CoalescePartitionsExec
          FilterExec: c@2 = 0
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    let test_config = TestConfig::default();
    let plan_distrib = test_config.to_plan(physical_plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
                                                                                        @r"
    FilterExec: c@2 = 0
      FilterExec: c@2 = 0
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    let plan_sort = test_config.to_plan(physical_plan, &SORT_DISTRIB_DISTRIB);
    assert_plan!(plan_distrib, plan_sort);

    Ok(())
}

/// Ensures that `DataSourceExec` has been repartitioned into `target_partitions` file groups
#[tokio::test]
async fn test_distribute_sort_parquet() -> Result<()> {
    let test_config: TestConfig =
        TestConfig::default().with_prefer_repartition_file_scans(1000);
    assert!(
        test_config.config.optimizer.repartition_file_scans,
        "should enable scans to be repartitioned"
    );

    let schema = schema();
    let sort_key = [PhysicalSortExpr::new_default(col("c", &schema)?)].into();
    let physical_plan = sort_exec(sort_key, parquet_exec_with_stats(10000 * 8192));

    // prior to optimization, this is the starting plan
    assert_plan!(physical_plan,
                                                                                        @r"
    SortExec: expr=[c@2 ASC], preserve_partitioning=[false]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    // what the enforce distribution run does.
    let plan_distribution =
        test_config.to_plan(physical_plan.clone(), &[Run::Distribution]);
    assert_plan!(plan_distribution,
                                                                                        @r"
    SortPreservingMergeExec: [c@2 ASC]
      SortExec: expr=[c@2 ASC], preserve_partitioning=[true]
        DataSourceExec: file_groups={10 groups: [[x:0..8192000], [x:8192000..16384000], [x:16384000..24576000], [x:24576000..32768000], [x:32768000..40960000], [x:40960000..49152000], [x:49152000..57344000], [x:57344000..65536000], [x:65536000..73728000], [x:73728000..81920000]]}, projection=[a, b, c, d, e], file_type=parquet
    ");

    // what the sort parallelization (in enforce sorting), does after the enforce distribution changes
    let plan_both =
        test_config.to_plan(physical_plan, &[Run::Distribution, Run::Sorting]);
    assert_plan!(plan_both,
                                                                                        @r"
    SortPreservingMergeExec: [c@2 ASC]
      SortExec: expr=[c@2 ASC], preserve_partitioning=[true]
        DataSourceExec: file_groups={10 groups: [[x:0..8192000], [x:8192000..16384000], [x:16384000..24576000], [x:24576000..32768000], [x:32768000..40960000], [x:40960000..49152000], [x:49152000..57344000], [x:57344000..65536000], [x:65536000..73728000], [x:73728000..81920000]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    Ok(())
}

/// Ensures that `DataSourceExec` has been repartitioned into `target_partitions` memtable groups
#[tokio::test]
async fn test_distribute_sort_memtable() -> Result<()> {
    let test_config: TestConfig =
        TestConfig::default().with_prefer_repartition_file_scans(1000);
    assert!(
        test_config.config.optimizer.repartition_file_scans,
        "should enable scans to be repartitioned"
    );

    let mem_table = create_memtable()?;
    let session_config = SessionConfig::new()
        .with_repartition_file_min_size(1000)
        .with_target_partitions(3);
    let ctx = SessionContext::new_with_config(session_config);
    ctx.register_table("users", Arc::new(mem_table))?;

    let dataframe = ctx.sql("SELECT * FROM users order by id;").await?;
    let physical_plan = dataframe.create_physical_plan().await?;

    // this is the final, optimized plan
    assert_plan!(physical_plan,
                                                                                        @r"
    SortPreservingMergeExec: [id@0 ASC NULLS LAST]
      SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
        DataSourceExec: partitions=3, partition_sizes=[34, 33, 33]
    ");

    Ok(())
}

/// Create a [`MemTable`] with 100 batches of 8192 rows each, in 1 partition
fn create_memtable() -> Result<MemTable> {
    let mut batches = Vec::with_capacity(100);
    for _ in 0..100 {
        batches.push(create_record_batch()?);
    }
    let partitions = vec![batches];
    MemTable::try_new(get_schema(), partitions)
}

fn create_record_batch() -> Result<RecordBatch> {
    let id_array = UInt8Array::from(vec![1; 8192]);
    let account_array = UInt64Array::from(vec![9000; 8192]);

    Ok(RecordBatch::try_new(
        get_schema(),
        vec![Arc::new(id_array), Arc::new(account_array)],
    )
    .unwrap())
}

fn get_schema() -> SchemaRef {
    SchemaRef::new(Schema::new(vec![
        Field::new("id", DataType::UInt8, false),
        Field::new("bank_account", DataType::UInt64, true),
    ]))
}
#[test]
fn test_replace_order_preserving_variants_with_fetch() -> Result<()> {
    // Create a base plan
    let parquet_exec = parquet_exec();

    let sort_expr = PhysicalSortExpr::new_default(Arc::new(Column::new("id", 0)));

    // Create a SortPreservingMergeExec with fetch=5
    let spm_exec = Arc::new(
        SortPreservingMergeExec::new([sort_expr].into(), parquet_exec.clone())
            .with_fetch(Some(5)),
    );

    // Create distribution context
    let dist_context = DistributionContext::new(
        spm_exec,
        true,
        vec![DistributionContext::new(parquet_exec, false, vec![])],
    );

    // Apply the function
    let result = replace_order_preserving_variants(dist_context)?;

    // A fetched ordered merge must still select the TopK rows.
    let result = check_integrity(result)?;
    result
        .plan
        .downcast_ref::<SortExec>()
        .expect("Expected a TopK SortExec");

    // Verify fetch was preserved
    assert_eq!(
        result.plan.fetch(),
        Some(5),
        "Fetch value was not preserved after transformation"
    );

    Ok(())
}

#[test]
fn preserve_fetch_when_reoptimizing_ordered_merge() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering =
        [PhysicalSortExpr::new_default(col("c", &schema)?)].into();
    let input = parquet_exec_multiple_sorted(vec![sort_key.clone()]);
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(SortPreservingMergeExec::new(sort_key, input).with_fetch(Some(5)));

    let optimized =
        EnsureRequirements::new().optimize(plan, &test_suite_default_config_options())?;
    let plan = displayable(optimized.as_ref()).indent(true).to_string();

    assert!(
        plan.contains("SortPreservingMergeExec: [c@2 ASC], fetch=5"),
        "expected the optimizer to preserve fetch:\n{plan}"
    );

    Ok(())
}

#[test]
fn preserve_fetch_when_reoptimizing_coalesce_partitions() -> Result<()> {
    let input = parquet_exec_multiple();
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(input).with_fetch(Some(5)));

    let optimized =
        EnsureRequirements::new().optimize(plan, &test_suite_default_config_options())?;

    assert_eq!(optimized.fetch(), Some(5));
    optimized
        .downcast_ref::<CoalescePartitionsExec>()
        .expect("expected CoalescePartitionsExec");

    Ok(())
}

#[tokio::test]
async fn move_fetch_to_replacement_sort() -> Result<()> {
    for (options, partitions, expected) in [
        (
            SortOptions::default(),
            [
                vec![None, Some(1), Some(1), Some(6)],
                vec![None, Some(1), Some(2), Some(7)],
            ],
            vec![None, None, Some(1), Some(1), Some(1)],
        ),
        (
            SortOptions {
                descending: true,
                nulls_first: false,
            },
            [vec![Some(7), Some(1), None], vec![Some(6), Some(1), None]],
            vec![Some(7), Some(6), Some(1), Some(1), None],
        ),
    ] {
        let (input, sort_key) = sorted_memory_input(partitions, options)?;
        let merge: Arc<dyn ExecutionPlan> = Arc::new(
            SortPreservingMergeExec::new(sort_key.clone(), input).with_fetch(Some(5)),
        );
        assert_eq!(fetch_test_values(Arc::clone(&merge)).await?, expected);
        let plan = sort_required_exec_with_req(merge, sort_key);
        let optimized = ensure_distribution_helper(plan, 10, false)?;
        let replacement = Arc::clone(optimized.children()[0]);
        let sort = replacement
            .downcast_ref::<SortExec>()
            .expect("expected a replacement sort");
        assert_eq!(sort.fetch(), Some(5));
        assert_eq!(fetch_test_values(replacement).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn preserve_fetch_in_nested_distribution_operators() -> Result<()> {
    for outer_fetch in [0, 3, 10] {
        let (input, sort_key) = sorted_memory_input(
            [0, 1].map(|start| (start..10).step_by(2).map(Some).collect()),
            SortOptions::default(),
        )?;
        let merge: Arc<dyn ExecutionPlan> =
            Arc::new(SortPreservingMergeExec::new(sort_key, input).with_fetch(Some(5)));
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(merge).with_fetch(Some(outer_fetch)));
        let expected = (0..outer_fetch.min(5))
            .map(|value| Some(value as i64))
            .collect::<Vec<_>>();
        assert_reoptimized_fetch_values(plan, &expected).await?;
    }
    Ok(())
}

#[tokio::test]
async fn preserve_topk_when_parent_changes_ordering() -> Result<()> {
    let (input, sort_key) = sorted_memory_input(
        [0, 1].map(|start| (start..10).step_by(2).map(Some).collect()),
        SortOptions::default(),
    )?;
    let descending = [PhysicalSortExpr::new(
        col("c", &input.schema())?,
        SortOptions {
            descending: true,
            nulls_first: false,
        },
    )]
    .into();
    let merge: Arc<dyn ExecutionPlan> =
        Arc::new(SortPreservingMergeExec::new(sort_key, input).with_fetch(Some(5)));
    let plan: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(descending, merge));
    assert_reoptimized_fetch_values(plan, &[Some(4), Some(3), Some(2), Some(1), Some(0)])
        .await
}

#[tokio::test]
async fn preserve_fetch_when_parallelizing_sort_above_filter() -> Result<()> {
    let (input, sort_key) = sorted_memory_input(
        [
            vec![Some(-4), Some(-2), Some(2), Some(4), Some(6)],
            vec![Some(-3), Some(-1), Some(3), Some(5), Some(7)],
        ],
        SortOptions::default(),
    )?;
    let predicate = Arc::new(BinaryExpr::new(
        col("c", &input.schema())?,
        Operator::Gt,
        lit(0_i64),
    ));
    let coalesce: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(input).with_fetch(Some(5)));
    let filter: Arc<dyn ExecutionPlan> =
        Arc::new(FilterExec::try_new(predicate, coalesce)?);
    let mut plan: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(sort_key, filter));
    let mut config = test_suite_default_config_options();
    config.optimizer.enable_round_robin_repartition = false;
    config.optimizer.repartition_sorts = true;
    for iteration in 0..3 {
        if iteration > 0 {
            plan = EnsureRequirements::new().optimize(plan, &config)?;
        }
        // Either input batch can arrive first. Both contain three positive
        // rows, so keeping the limit below the filter always returns three.
        assert_eq!(
            fetch_test_values(Arc::clone(&plan)).await?.len(),
            3,
            "iteration {iteration}:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
    }
    Ok(())
}

fn sorted_memory_input(
    partitions: [Vec<Option<i64>>; 2],
    options: SortOptions,
) -> Result<(Arc<dyn ExecutionPlan>, LexOrdering)> {
    let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, true)]));
    let order: LexOrdering = [PhysicalSortExpr::new(col("c", &schema)?, options)].into();
    let partitions = partitions
        .into_iter()
        .map(|values| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )
            .map(|batch| vec![batch])
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let source = MemorySourceConfig::try_new(&partitions, schema, None)?
        .try_with_sort_information(vec![order.clone()])?;
    Ok((DataSourceExec::from_data_source(source), order))
}

async fn fetch_test_values(plan: Arc<dyn ExecutionPlan>) -> Result<Vec<Option<i64>>> {
    let batches = collect(plan, SessionContext::new().task_ctx()).await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect())
}

async fn assert_reoptimized_fetch_values(
    plan: Arc<dyn ExecutionPlan>,
    expected: &[Option<i64>],
) -> Result<()> {
    for repartition_sorts in [false, true] {
        let mut optimized = Arc::clone(&plan);
        let mut config = test_suite_default_config_options();
        config.optimizer.enable_round_robin_repartition = false;
        config.optimizer.repartition_sorts = repartition_sorts;
        for iteration in 0..3 {
            if iteration > 0 {
                let distribution =
                    DistributionContext::new_default(Arc::clone(&optimized))
                        .transform_up(|context| {
                            ensure_distribution_with_stats(
                        context,
                        &config,
                        &datafusion_physical_plan::statistics::StatisticsContext::new(),
                    )
                        })?
                        .data;
                check_integrity(distribution)?;
                optimized = EnsureRequirements::new().optimize(optimized, &config)?;
            }
            assert_eq!(
                fetch_test_values(Arc::clone(&optimized)).await?,
                expected,
                "iteration {iteration}, repartition_sorts={repartition_sorts}:\n{}",
                displayable(optimized.as_ref()).indent(true)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn preserve_fetch_below_filter_when_reoptimizing() -> Result<()> {
    check_fetch_below_filter(
        Operator::Gt,
        [vec![-2, 0, 2, 4], vec![-1, 1, 3, 5]],
        &[1, 2],
    )
    .await
}

#[tokio::test]
async fn preserve_fetch_below_filter_with_constant_ordering() -> Result<()> {
    check_fetch_below_filter(
        Operator::Eq,
        [vec![-2, 0, 0, 0], vec![-1, 0, 0, 0]],
        &[0, 0, 0],
    )
    .await
}

async fn check_fetch_below_filter(
    op: Operator,
    partitions: [Vec<i64>; 2],
    expected: &[i64],
) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, false)]));
    let sort_key: LexOrdering =
        [PhysicalSortExpr::new_default(col("c", &schema)?)].into();
    let partitions = partitions
        .into_iter()
        .map(|values| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )
            .map(|batch| vec![batch])
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let source = MemorySourceConfig::try_new(&partitions, Arc::clone(&schema), None)?
        .try_with_sort_information(vec![sort_key.clone()])?;
    let merge: Arc<dyn ExecutionPlan> = Arc::new(
        SortPreservingMergeExec::new(
            sort_key.clone(),
            DataSourceExec::from_data_source(source),
        )
        .with_fetch(Some(5)),
    );
    let predicate = Arc::new(BinaryExpr::new(col("c", &schema)?, op, lit(0_i64)));
    let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, merge)?);
    let mut plan = sort_required_exec_with_req(filter, sort_key);
    let mut config = test_suite_default_config_options();
    config.optimizer.enable_round_robin_repartition = false;
    let task_context = SessionContext::new().task_ctx();

    // The test operator only declares ordering requirements. Execute its child
    // to compare query results before optimization and after repeated passes.
    for iteration in 0..3 {
        if iteration > 0 {
            let distribution = DistributionContext::new_default(Arc::clone(&plan))
                .transform_up(|context| {
                    ensure_distribution_with_stats(
                        context,
                        &config,
                        &datafusion_physical_plan::statistics::StatisticsContext::new(),
                    )
                })?
                .data;
            check_integrity(distribution)?;
            plan = EnsureRequirements::new().optimize(plan, &config)?;
        }
        let input = Arc::clone(plan.children()[0]);
        let batches = collect(input, Arc::clone(&task_context)).await?;
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            expected,
            "iteration {iteration}:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        assert!(
            plan.children()[0].is::<FilterExec>(),
            "fetch must stay below the filter:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
    }
    Ok(())
}

/// When a parent requires SinglePartition and maintains input order, order-preserving
/// variants (e.g. SortPreservingMergeExec) should be kept so that ordering can
/// propagate to ancestors. Replacing them with CoalescePartitionsExec would destroy
/// ordering and force unnecessary sorts later.
#[test]
fn maintains_order_preserves_spm_for_single_partition() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    // GlobalLimitExec -> LocalLimitExec -> sorted multi-partition parquet
    let plan: Arc<dyn ExecutionPlan> =
        limit_exec(parquet_exec_multiple_sorted(vec![sort_key.clone()]));

    // Test EnforceDistribution in isolation: SPM should be preserved because
    // GlobalLimitExec maintains input order.
    let result = ensure_distribution_helper(plan, 10, false)?;
    assert_plan!(result,
        @r"
    GlobalLimitExec: skip=0, fetch=100
      SortPreservingMergeExec: [c@2 ASC]
        LocalLimitExec: fetch=100
          DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    Ok(())
}

/// Tests the cascading effect through a UnionExec with the full optimizer
/// pipeline and `prefer_existing_sort=true`. Each Union branch has an operator
/// that requires SinglePartition and maintains input order. SortPreservingMergeExec
/// should be preserved in each branch, allowing ordering to flow through to the
/// ancestor SortRequiredExec.
#[test]
fn maintains_order_preserves_spm_through_union_with_prefer_existing_sort() -> Result<()> {
    let schema = schema();
    let sort_key: LexOrdering = [PhysicalSortExpr {
        expr: col("c", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    let branch1 =
        single_partition_maintains_order_exec(parquet_exec_multiple_sorted(vec![
            sort_key.clone(),
        ]));
    let branch2 =
        single_partition_maintains_order_exec(parquet_exec_multiple_sorted(vec![
            sort_key.clone(),
        ]));
    let plan = sort_required_exec_with_req(union_exec(vec![branch1, branch2]), sort_key);

    let test_config = TestConfig::default().with_prefer_existing_sort();

    let plan_distrib = test_config.to_plan(plan.clone(), &DISTRIB_DISTRIB_SORT);
    assert_plan!(plan_distrib,
        @r"
    SortRequiredExec: [c@2 ASC]
      UnionExec
        SinglePartitionMaintainsOrderExec
          SortPreservingMergeExec: [c@2 ASC]
            DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
        SinglePartitionMaintainsOrderExec
          SortPreservingMergeExec: [c@2 ASC]
            DataSourceExec: file_groups={2 groups: [[x], [y]]}, projection=[a, b, c, d, e], output_ordering=[c@2 ASC], file_type=parquet
    ");

    Ok(())
}

/// Verifies that `adjust_input_keys_ordering` returns `Transformed::no`
/// for a simple scan plan with no key requirements, avoiding an
/// unnecessary plan rebuild.
#[test]
fn adjust_input_keys_ordering_no_transform_for_scan() -> Result<()> {
    let plan: Arc<dyn ExecutionPlan> = parquet_exec();
    let requirements = PlanWithKeyRequirements::new_default(plan);
    let result = adjust_input_keys_ordering(requirements)?;
    assert!(
        !result.transformed,
        "expected Transformed::no for a scan plan with empty requirements"
    );
    Ok(())
}

/// Verifies that `adjust_input_keys_ordering` applied via `transform_down`
/// over a filter -> scan tree returns `Transformed::no` when there are no
/// join/aggregate key requirements.
#[test]
fn adjust_input_keys_ordering_no_transform_for_filter_scan() -> Result<()> {
    let plan: Arc<dyn ExecutionPlan> = filter_exec(parquet_exec());
    let requirements = PlanWithKeyRequirements::new_default(plan);
    let result = requirements.transform_down(adjust_input_keys_ordering)?;
    assert!(
        !result.transformed,
        "expected Transformed::no for a filter->scan tree with no key requirements"
    );
    Ok(())
}

/// Verifies the `ensure_distribution` fast path: when no child of a node is
/// replaced (no `RepartitionExec` or `SortExec` injection is required),
/// the rule must reuse the input `Arc<dyn ExecutionPlan>` unchanged instead
/// of calling `with_new_children`. For a deep `ProjectionExec` chain over a
/// single-partition scan with `target_partitions = 1`, every node hits this
/// fast path, so the root returned by `ensure_distribution` must be the
/// same `Arc` as the input.
///
/// Regression test for the optimization that avoids
/// `ProjectionExec::with_new_children` (which recomputes schema, equivalence
/// properties, output ordering, and partitioning) on the common point-query
/// plan shape.
#[test]
fn ensure_distribution_reuses_plan_arc_when_no_redistribution_needed() -> Result<()> {
    let scan = parquet_exec();
    let proj1 = projection_exec_with_alias(
        scan,
        vec![
            ("a".to_string(), "a".to_string()),
            ("b".to_string(), "b".to_string()),
        ],
    );
    let proj2 =
        projection_exec_with_alias(proj1, vec![("a".to_string(), "a".to_string())]);
    let plan: Arc<dyn ExecutionPlan> = proj2;

    let result = ensure_distribution_helper(Arc::clone(&plan), 1, false)?;

    assert!(
        Arc::ptr_eq(&result, &plan),
        "ensure_distribution must reuse the input Arc when no children require redistribution"
    );
    Ok(())
}

/// Single-child pass-through whose `statistics_from_inputs` increments a counter
/// every time it is actually computed (i.e. on a statistics-cache miss). Used to
/// observe how often `ensure_distribution` recomputes a node's statistics.
#[derive(Debug)]
struct CountingStatsExec {
    input: Arc<dyn ExecutionPlan>,
    cache: Arc<PlanProperties>,
    calls: Arc<AtomicUsize>,
}

impl CountingStatsExec {
    fn new(input: Arc<dyn ExecutionPlan>, calls: Arc<AtomicUsize>) -> Self {
        let cache = PlanProperties::new(
            input.equivalence_properties().clone(),
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        );
        Self {
            input,
            cache: Arc::new(cache),
            calls,
        }
    }
}

impl DisplayAs for CountingStatsExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "CountingStatsExec")
    }
}

impl ExecutionPlan for CountingStatsExec {
    fn name(&self) -> &'static str {
        "CountingStatsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(Self::new(
            children.pop().unwrap(),
            Arc::clone(&self.calls),
        )))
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

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::context::TaskContext>,
    ) -> Result<datafusion_physical_plan::SendableRecordBatchStream> {
        unreachable!();
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &datafusion_physical_plan::statistics::StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(Statistics::new_unknown(
            self.input.schema().as_ref(),
        )))
    }
}

/// Regression test for the shared statistics cache in `ensure_distribution`.
///
/// A deep stack of pass-through operators sits over a counting leaf. Each
/// ancestor's distribution enforcement inspects its child's statistics, which
/// recurse to the leaf. With one `StatisticsContext` shared across the pass the
/// leaf is computed once; with a fresh context per node it is recomputed once
/// per ancestor. This directly detects a regression where the cache is not
/// actually shared (for example, by allocating a context per node), which no
/// plan-output assertion can catch because the optimized plan is identical either
/// way.
#[test]
fn ensure_distribution_shares_statistics_cache() -> Result<()> {
    // Count how many times a leaf's statistics are computed over a stack of
    // `depth` pass-through operators sitting on top of it. Each ancestor's
    // distribution enforcement inspects its child's statistics, which recurse to
    // the leaf.
    fn deep_plan(depth: usize, calls: &Arc<AtomicUsize>) -> Arc<dyn ExecutionPlan> {
        let mut plan: Arc<dyn ExecutionPlan> =
            Arc::new(CountingStatsExec::new(parquet_exec(), Arc::clone(calls)));
        for _ in 0..depth {
            plan = filter_exec(plan);
        }
        plan
    }

    fn config() -> ConfigOptions {
        let mut config = ConfigOptions::new();
        config.execution.target_partitions = 10;
        // Keep the plan a fixpoint; statistics are still computed for the
        // round-robin decision.
        config.optimizer.enable_round_robin_repartition = false;
        config
    }

    /// Leaf statistics computations performed by the real rule.
    fn via_rule(depth: usize) -> Result<usize> {
        let calls = Arc::new(AtomicUsize::new(0));
        EnsureRequirements::new().optimize(deep_plan(depth, &calls), &config())?;
        Ok(calls.load(Ordering::Relaxed))
    }

    /// Leaf statistics computations with a fresh context per node.
    fn per_node_context(depth: usize) -> Result<usize> {
        let calls = Arc::new(AtomicUsize::new(0));
        let config = config();
        DistributionContext::new_default(deep_plan(depth, &calls)).transform_up(
            |ctx| {
                ensure_distribution_with_stats(
                    ctx,
                    &config,
                    &datafusion_physical_plan::statistics::StatisticsContext::new(),
                )
            },
        )?;
        Ok(calls.load(Ordering::Relaxed))
    }

    let (shared_shallow, fresh_shallow) = (via_rule(4)?, per_node_context(4)?);
    let (shared_deep, fresh_deep) = (via_rule(12)?, per_node_context(12)?);

    // Sharing strictly reduces statistics recomputation at any depth. A rule
    // that stopped sharing would make these equal.
    assert!(
        shared_shallow < fresh_shallow && shared_deep < fresh_deep,
        "shared cache must recompute less: shallow {shared_shallow} vs {fresh_shallow}, \
         deep {shared_deep} vs {fresh_deep}"
    );

    // Without sharing, each extra ancestor recomputes the leaf's subtree, so the
    // gap widens as the plan gets deeper. That is the depth-scaling recomputation
    // the shared cache removes.
    let saved_shallow = fresh_shallow - shared_shallow;
    let saved_deep = fresh_deep - shared_deep;
    assert!(
        saved_deep > saved_shallow,
        "the shared cache should save more on deeper plans: \
         saved {saved_shallow} at depth 4, {saved_deep} at depth 12"
    );

    Ok(())
}

/// `EnsureRequirements::optimize_with_context` must thread the session's
/// statistics registry into the distribution pass, so registered providers can
/// influence cost-based decisions (here, whether a round-robin repartition is
/// worthwhile). A tiny single-partition scan does not warrant round-robin on its
/// real statistics; a provider that reports it as large flips that decision, but
/// only if the registry is actually threaded through.
#[test]
fn ensure_distribution_uses_context_statistics_registry() -> Result<()> {
    let alias = vec![("a".to_string(), "a".to_string())];
    let plan = aggregate_exec_with_alias(parquet_exec_with_size(1, 100), alias);

    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 10;
    // Make the round-robin decision actually depend on the estimated row count.
    config
        .execution
        .use_row_number_estimates_to_optimize_partitioning = true;

    // Default context: no registry, so the scan's real (tiny) statistics apply.
    let plan_default = EnsureRequirements::new().optimize(plan.clone(), &config)?;

    // A provider that reports the scan as large.
    let mut registry = StatisticsRegistry::new();
    registry.register(Arc::new(ClosureStatisticsProvider::with_matches(
        |p| p.name() == "DataSourceExec",
        |p, _child_stats| {
            let mut stats = Statistics::new_unknown(&p.schema());
            stats.num_rows = Precision::Inexact(10_000_000);
            Ok(StatisticsResult::Computed(stats.into()))
        },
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

    let plan_registry = EnsureRequirements::new()
        .optimize_with_context(plan, &ContextWithRegistry { config, registry })?;

    let s_default = displayable(plan_default.as_ref()).indent(true).to_string();
    let s_registry = displayable(plan_registry.as_ref()).indent(true).to_string();

    // With the scan's tiny real stats, a round-robin repartition is not worth it.
    assert!(
        !s_default.contains("RoundRobinBatch"),
        "default context (tiny stats) should not add a round-robin repartition:\n{s_default}"
    );
    // The registry reports the scan as large, so the same rule now parallelizes
    // it — proving the registry was threaded through `optimize_with_context`.
    assert!(
        s_registry.contains("RoundRobinBatch"),
        "registry-reported large stats should add a round-robin repartition:\n{s_registry}"
    );
    Ok(())
}
