// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Aggregate functionality
//!
//! # Physical design for vectorization
//!
//! See [`aggregate_hash_table`] for details on the physical design of group-key
//! and accumulator storage.
//!
//! # Aggregate planning
//!
//! DataFusion selects different aggregate implementations (streams) based on the
//! query shape and configuration. This section provides an overview of the
//! available stream variants.
//!
//! See each stream's documentation for details.
//!
//! ## 1. Two-stage hash aggregation
//!
//! Two-stage hash aggregation is used for regular parallel execution.
//!
//! The input passes through three execution operators to produce the final
//! aggregation result:
//!
//! 1. Partial aggregation reads the input and produces partial states. It
//!    aggregates independently within each partition, which usually reduces
//!    cardinality before the later shuffle.
//! 2. Hash repartitioning on the group keys sends all partial states for each
//!    group to the same output partition for final aggregation.
//! 3. Final aggregation reads the partial states, combines them, and emits the
//!    final results.
//!
//! ```text
//! AggregateExec (final)
//!   RepartitionExec (hash by group keys)
//!     AggregateExec (partial)
//! ```
//!
//! See [`PartialHashAggregateStream`] and [`FinalHashAggregateStream`] for details.
//!
//! ### Group clustering optimization
//!
//! When the input is ordered by group keys, or its equivalence properties declare
//! them grouped, rows are clustered by those keys. The clustered paths use this
//! guarantee to emit completed groups early.
//!
//! ```text
//! AggregateExec (final, clustered)
//!   RepartitionExec (hash by group keys, order-preserving)
//!     AggregateExec (partial, clustered)
//! ```
//!
//! See [`ClusteredPartialAggregateStream`], [`ClusteredFinalAggregateStream`], and
//! [`ClusteredSingleAggregateStream`] for details.
//!
//! Related configuration:
//!
//! - [`datafusion.execution.target_partitions`](datafusion_common::config::ExecutionOptions::target_partitions)
//! - [`datafusion.optimizer.repartition_aggregations`](datafusion_common::config::OptimizerOptions::repartition_aggregations)
//! - [`datafusion.optimizer.prefer_existing_sort`](datafusion_common::config::OptimizerOptions::prefer_existing_sort)
//!
//! ## 2. Single-stage hash aggregation
//!
//! When there is a single partition, or the aggregation input is already
//! key-partitioned (e.g., a data source has existing range partitioning),
//! `Single` mode aggregation is used.
//!
//! It takes raw input and directly produces the final result.
//!
//! ```text
//! AggregateExec (mode=Single or SinglePartitioned)
//!   input
//! ```
//!
//! See [`SingleHashAggregateStream`] and [`ClusteredSingleAggregateStream`] for
//! details.
//!
//! Related configuration:
//!
//! - [`datafusion.execution.target_partitions`](datafusion_common::config::ExecutionOptions::target_partitions)
//! - [`datafusion.optimizer.repartition_aggregations`](datafusion_common::config::OptimizerOptions::repartition_aggregations)
//!
//! ## 3. Aggregation without grouping expressions
//!
//! A global aggregate maintains one accumulator set per input partition rather
//! than a hash table of groups. Partial stages compute local states and a final
//! stage combines them into one output row:
//!
//! ```text
//! AggregateExec (final, no-grouping)
//!   CoalescePartitionsExec
//!     AggregateExec (partial, no-grouping)
//! ```
//!
//! Every stage without grouping expressions uses [`AggregateStream`]. This path
//! is selected before any of the grouped streams are considered.
//!
//! ## 4. Grouped TopK aggregation
//!
//! When a query only needs the best `N` groups, retaining every group in a hash
//! table and sorting them afterward does unnecessary work. The optimizer pushes
//! the sort limit and direction into the aggregate:
//!
//! ```text
//! SortExec (fetch=N)
//!   AggregateExec (limit=N, order=...)
//!     input
//! ```
//!
//! `GroupedTopKAggregateStream` keeps a bounded priority map for a single group
//! key. It supports group-by-only queries and compatible `MIN` or `MAX`
//! aggregates. An unordered group-by-only soft limit instead stays on the normal
//! hash aggregation path.
//!
//! Related configuration:
//!
//! - [`datafusion.optimizer.enable_topk_aggregation`](datafusion_common::config::OptimizerOptions::enable_topk_aggregation)
//! - [`datafusion.optimizer.enable_distinct_aggregation_soft_limit`](datafusion_common::config::OptimizerOptions::enable_distinct_aggregation_soft_limit)
//!
//! ## 5. Partial-reduce hash aggregation
//!
//! This implementation will not be planned by DataFusion SQL interface, it must be
//! manually constructed at [`ExecutionPlan`] level.
//!
//! This mode is useful in a distributed setting.
//!
//! See [`PartialReduceHashAggregateStream`] for details.
#![expect(rustdoc::private_intra_doc_links)]

use std::borrow::Cow;
use std::sync::Arc;

use super::{DisplayAs, ExecutionPlanProperties, PlanProperties};
use crate::aggregates::{
    aggregate_stream::AggregateStream,
    clustered_final_stream::ClusteredFinalAggregateStream,
    clustered_partial_stream::ClusteredPartialAggregateStream,
    clustered_single_stream::ClusteredSingleAggregateStream,
    grouped_topk_stream::GroupedTopKAggregateStream,
    hash_stream::{FinalHashAggregateStream, PartialHashAggregateStream},
    partial_reduce_stream::PartialReduceHashAggregateStream,
    single_stream::SingleHashAggregateStream,
};
use crate::execution_plan::{
    CardinalityEffect, EmissionType, plan_contains_expression_id,
};
use crate::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation,
};
use crate::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::{ChildrenPropertiesMode, ReplaceChildrenOptions, validate_child_count};
use crate::{
    DisplayFormatType, Distribution, ExecutionPlan, InputDistributionRequirements,
    Partitioning, SendableRecordBatchStream, Statistics,
};
use datafusion_common::config::ConfigOptions;
use futures::StreamExt;
use parking_lot::Mutex;
use std::collections::HashMap;

use arrow::array::{
    Array, ArrayRef, AsArray, GenericByteArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::SortOptions;
use arrow::datatypes::{
    BinaryType, ByteArrayType, DataType, Field, Schema, SchemaRef, Utf8Type,
};
use arrow::record_batch::RecordBatch;
use arrow_schema::FieldRef;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    ColumnStatistics, Constraint, Constraints, Result, ScalarValue,
    assert_eq_or_internal_err, internal_err, not_impl_err,
};
use datafusion_execution::{TaskContext, async_try_stream};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::{Accumulator, Aggregate, AggregateMetrics};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::equivalence::ProjectionMapping;
use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion_physical_expr::projection::expr_column_statistics;
use datafusion_physical_expr::{
    ConstExpr, EquivalenceProperties, physical_exprs_contains,
};
use datafusion_physical_expr_common::physical_expr::{PhysicalExpr, fmt_sql};
use datafusion_physical_expr_common::sort_expr::{
    LexOrdering, LexRequirement, OrderingRequirements, PhysicalSortRequirement,
};

use datafusion_expr::utils::AggregateOrderSensitivity;
use datafusion_physical_expr_common::utils::evaluate_expressions_to_arrays;
use itertools::Itertools;
pub use optimizations::topk_types_supported;
pub use order::GroupClusteringMode;

mod aggregate_argument;
mod aggregate_hash_table;
mod aggregate_stream;
mod clustered_final_stream;
mod clustered_partial_stream;
mod clustered_single_stream;
#[cfg(test)]
mod clustered_test_util;
pub mod group_values;
mod grouped_topk_stream;
mod hash_stream;
mod optimizations;
pub mod order;
mod partial_reduce_stream;
mod single_stream;
mod skip_partial;
mod spill;
mod topk;

/// Batches passing between operators are bounded by `batch_size` rows and are
/// not charged to the memory pool. A partial-state batch is charged only when
/// its rows carry more than this many bytes on average, which means a row holds
/// many input values (`median`, `array_agg`), so its size follows the input.
const MAX_IN_FLIGHT_STATE_BYTES_PER_ROW: usize = 1024;

/// Below this size a batch is never charged, whatever its row count.
const MIN_CHARGED_STATE_BATCH_BYTES: usize = 64 * 1024;

fn incoming_state_batch_reservation_bytes(batch: &RecordBatch) -> usize {
    let in_flight_bytes = batch
        .num_rows()
        .saturating_mul(MAX_IN_FLIGHT_STATE_BYTES_PER_ROW)
        .max(MIN_CHARGED_STATE_BATCH_BYTES);
    let buffer_bytes =
        datafusion_common::utils::memory::get_record_batch_memory_size(batch);
    if buffer_bytes <= in_flight_bytes {
        return 0;
    }
    // A zero-copy slice of a larger output shares buffers that its producer
    // still reserves, so charge only the bytes its rows reference.
    let sizes = crate::spill::spilled_row_sizes::SpilledRowSizes::new(batch);
    let bytes = (0..batch.num_rows())
        .map(|row| sizes.row(row))
        .fold(0usize, usize::saturating_add);
    if bytes > in_flight_bytes { bytes } else { 0 }
}

/// Hard-coded seed for aggregations to ensure hash values differ from `RepartitionExec`, avoiding collisions.
const AGGREGATION_HASH_SEED: datafusion_common::hash_utils::RandomState =
    // This seed is chosen to be a large 64-bit number
    datafusion_common::hash_utils::RandomState::with_seed(15395726432021054657);

/// Whether an aggregate stage consumes raw input data or intermediate
/// accumulator state from a previous aggregation stage.
///
/// See the [table on `AggregateMode`](AggregateMode#variants-and-their-inputoutput-modes)
/// for how this relates to aggregate modes.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum AggregateInputMode {
    /// The stage consumes raw, unaggregated input data and calls
    /// [`Accumulator::update_batch`].
    Raw,
    /// The stage consumes intermediate accumulator state from a previous
    /// aggregation stage and calls [`Accumulator::merge_batch`].
    Partial,
}

/// Whether an aggregate stage produces intermediate accumulator state
/// or final output values.
///
/// See the [table on `AggregateMode`](AggregateMode#variants-and-their-inputoutput-modes)
/// for how this relates to aggregate modes.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum AggregateOutputMode {
    /// The stage produces intermediate accumulator state, serialized via
    /// [`Accumulator::state`].
    Partial,
    /// The stage produces final output values via
    /// [`Accumulator::evaluate`].
    Final,
}

/// Aggregation modes
///
/// See [`Accumulator::state`] for background information on multi-phase
/// aggregation and how these modes are used.
///
/// # Variants and their input/output modes
///
/// Each variant can be characterized by its [`AggregateInputMode`] and
/// [`AggregateOutputMode`]:
///
/// ```text
///                       | Input: Raw data           | Input: Partial state
/// Output: Final values  | Single, SinglePartitioned | Final, FinalPartitioned
/// Output: Partial state | Partial                   | PartialReduce
/// ```
///
/// Use [`AggregateMode::input_mode`] and [`AggregateMode::output_mode`]
/// to query these properties.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum AggregateMode {
    /// One of multiple layers of aggregation, any input partitioning
    ///
    /// Partial aggregate that can be applied in parallel across input
    /// partitions.
    ///
    /// This is the first phase of a multi-phase aggregation.
    Partial,
    /// *Final* of multiple layers of aggregation, in exactly one partition
    ///
    /// Final aggregate that produces a single partition of output by combining
    /// the output of multiple partial aggregates.
    ///
    /// This is the second phase of a multi-phase aggregation.
    ///
    /// This mode requires that the input is a single partition
    ///
    /// Note: Adjacent `Partial` and `Final` mode aggregation is equivalent to a `Single`
    /// mode aggregation node. The `Final` mode is required since this is used in an
    /// intermediate step. The [`CombinePartialFinalAggregate`] physical optimizer rule
    /// will replace this combination with `Single` mode for more efficient execution.
    ///
    /// [`CombinePartialFinalAggregate`]: https://docs.rs/datafusion/latest/datafusion/physical_optimizer/combine_partial_final_agg/struct.CombinePartialFinalAggregate.html
    Final,
    /// *Final* of multiple layers of aggregation, input is *Partitioned*
    ///
    /// Final aggregate that works on pre-partitioned data.
    ///
    /// This mode requires that all rows with a particular grouping key are in
    /// the same partitions, such as is the case with Hash repartitioning on the
    /// group keys. If a group key is duplicated, duplicate groups would be
    /// produced
    FinalPartitioned,
    /// *Single* layer of Aggregation, input is exactly one partition
    ///
    /// Applies the entire logical aggregation operation in a single operator,
    /// as opposed to Partial / Final modes which apply the logical aggregation using
    /// two operators.
    ///
    /// This mode requires that the input is a single partition (like Final)
    Single,
    /// *Single* layer of Aggregation, input is *Partitioned*
    ///
    /// Applies the entire logical aggregation operation in a single operator,
    /// as opposed to Partial / Final modes which apply the logical aggregation
    /// using two operators.
    ///
    /// This mode requires that the input has more than one partition, and is
    /// partitioned by group key (like FinalPartitioned).
    SinglePartitioned,
    /// Combine multiple partial aggregations to produce a new partial
    /// aggregation.
    ///
    /// Input is intermediate accumulator state (like Final), but output is
    /// also intermediate accumulator state (like Partial). This enables
    /// tree-reduce aggregation strategies where partial results from
    /// multiple workers are combined in multiple stages before a final
    /// evaluation.
    ///
    /// ```text
    ///               Final
    ///            /        \
    ///     PartialReduce   PartialReduce
    ///     /         \      /         \
    ///  Partial   Partial  Partial   Partial
    /// ```
    ///
    /// # Motivation
    ///
    /// This reduces shuffling traffic in a distributed setting. See
    /// <https://github.com/datafusion-contrib/datafusion-distributed/issues/360>
    /// for details.
    ///
    /// # Best-Effort Reduction
    ///
    /// `PartialReduce` is meant as an optimization: it reduces the volume of
    /// intermediate state (for example, before sending it over the network),
    /// and thus its output may not be fully reduced. In particular, an
    /// implementation may emit partially merged state, or pass its input
    /// through unchanged (for example, under memory pressure), so the same
    /// group key may appear in multiple output batches. Consumers must merge
    /// the output of a `PartialReduce` aggregation exactly as they would
    /// merge the output of a `Partial` aggregation.
    PartialReduce,
}

impl AggregateMode {
    /// Returns the [`AggregateInputMode`] for this mode: whether this
    /// stage consumes raw input data or intermediate accumulator state.
    ///
    /// See the [table above](AggregateMode#variants-and-their-inputoutput-modes)
    /// for details.
    pub fn input_mode(&self) -> AggregateInputMode {
        match self {
            AggregateMode::Partial
            | AggregateMode::Single
            | AggregateMode::SinglePartitioned => AggregateInputMode::Raw,
            AggregateMode::Final
            | AggregateMode::FinalPartitioned
            | AggregateMode::PartialReduce => AggregateInputMode::Partial,
        }
    }

    /// Returns the [`AggregateOutputMode`] for this mode: whether this
    /// stage produces intermediate accumulator state or final output values.
    ///
    /// See the [table above](AggregateMode#variants-and-their-inputoutput-modes)
    /// for details.
    pub fn output_mode(&self) -> AggregateOutputMode {
        match self {
            AggregateMode::Final
            | AggregateMode::FinalPartitioned
            | AggregateMode::Single
            | AggregateMode::SinglePartitioned => AggregateOutputMode::Final,
            AggregateMode::Partial | AggregateMode::PartialReduce => {
                AggregateOutputMode::Partial
            }
        }
    }
}

/// Represents `GROUP BY` clause in the plan (including the more general GROUPING SET)
/// In the case of a simple `GROUP BY a, b` clause, this will contain the expression [a, b]
/// and a single group [false, false].
/// In the case of `GROUP BY GROUPING SETS/CUBE/ROLLUP` the planner will expand the expression
/// into multiple groups, using null expressions to align each group.
/// For example, with a group by clause `GROUP BY GROUPING SETS ((a,b),(a),(b))` the planner should
/// create a `PhysicalGroupBy` like
/// ```text
/// PhysicalGroupBy {
///     expr: [(col(a), a), (col(b), b)],
///     null_expr: [(NULL, a), (NULL, b)],
///     groups: [
///         [false, false], // (a,b)
///         [false, true],  // (a) <=> (a, NULL)
///         [true, false]   // (b) <=> (NULL, b)
///     ]
/// }
/// ```
#[derive(Clone, Debug, Default)]
pub struct PhysicalGroupBy {
    /// Distinct (Physical Expr, Alias) in the grouping set
    expr: Vec<(Arc<dyn PhysicalExpr>, String)>,
    /// Corresponding NULL expressions for expr
    null_expr: Vec<(Arc<dyn PhysicalExpr>, String)>,
    /// Null mask for each group in this grouping set. Each group is
    /// composed of either one of the group expressions in expr or a null
    /// expression in null_expr. If `groups[i][j]` is true, then the
    /// j-th expression in the i-th group is NULL, otherwise it is `expr[j]`.
    groups: Vec<Vec<bool>>,
    /// True when GROUPING SETS/CUBE/ROLLUP are used so `__grouping_id` should
    /// be included in the output schema.
    has_grouping_set: bool,
}

impl PhysicalGroupBy {
    /// Create a new `PhysicalGroupBy`
    pub fn new(
        expr: Vec<(Arc<dyn PhysicalExpr>, String)>,
        null_expr: Vec<(Arc<dyn PhysicalExpr>, String)>,
        groups: Vec<Vec<bool>>,
        has_grouping_set: bool,
    ) -> Self {
        Self {
            expr,
            null_expr,
            groups,
            has_grouping_set,
        }
    }

    /// Create a GROUPING SET with only a single group. This is the "standard"
    /// case when building a plan from an expression such as `GROUP BY a,b,c`
    pub fn new_single(expr: Vec<(Arc<dyn PhysicalExpr>, String)>) -> Self {
        let num_exprs = expr.len();
        Self {
            expr,
            null_expr: vec![],
            groups: vec![vec![false; num_exprs]],
            has_grouping_set: false,
        }
    }

    /// Calculate GROUP BY expressions nullable
    pub fn exprs_nullable(&self) -> Vec<bool> {
        let mut exprs_nullable = vec![false; self.expr.len()];
        for group in self.groups.iter() {
            group.iter().enumerate().for_each(|(index, is_null)| {
                if *is_null {
                    exprs_nullable[index] = true;
                }
            })
        }
        exprs_nullable
    }

    /// Returns true if this has no grouping at all (including no GROUPING SETS)
    pub fn is_true_no_grouping(&self) -> bool {
        self.is_empty() && !self.has_grouping_set
    }

    /// Returns the group expressions
    pub fn expr(&self) -> &[(Arc<dyn PhysicalExpr>, String)] {
        &self.expr
    }

    /// Returns the null expressions
    pub fn null_expr(&self) -> &[(Arc<dyn PhysicalExpr>, String)] {
        &self.null_expr
    }

    /// Returns the group null masks
    pub fn groups(&self) -> &[Vec<bool>] {
        &self.groups
    }

    /// Returns true if this grouping uses GROUPING SETS, CUBE or ROLLUP.
    pub fn has_grouping_set(&self) -> bool {
        self.has_grouping_set
    }

    /// Returns true if this `PhysicalGroupBy` has no group expressions
    pub fn is_empty(&self) -> bool {
        self.expr.is_empty()
    }

    /// Returns true if this is a "simple" GROUP BY (not using GROUPING SETS/CUBE/ROLLUP).
    /// This determines whether the `__grouping_id` column is included in the output schema.
    pub fn is_single(&self) -> bool {
        !self.has_grouping_set
    }

    /// Calculate GROUP BY expressions according to input schema.
    pub fn input_exprs(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.expr
            .iter()
            .map(|(expr, _alias)| Arc::clone(expr))
            .collect()
    }

    /// The number of expressions in the output schema.
    fn num_output_exprs(&self) -> usize {
        let mut num_exprs = self.expr.len();
        if self.has_grouping_set {
            num_exprs += 1
        }
        num_exprs
    }

    /// Return grouping expressions as they occur in the output schema.
    pub fn output_exprs(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        let num_output_exprs = self.num_output_exprs();
        let mut output_exprs = Vec::with_capacity(num_output_exprs);
        output_exprs.extend(
            self.expr
                .iter()
                .enumerate()
                .take(num_output_exprs)
                .map(|(index, (_, name))| Arc::new(Column::new(name, index)) as _),
        );
        if self.has_grouping_set {
            output_exprs.push(Arc::new(Column::new(
                Aggregate::INTERNAL_GROUPING_ID,
                self.expr.len(),
            )) as _);
        }
        output_exprs
    }

    /// Returns the number expression as grouping keys.
    pub fn num_group_exprs(&self) -> usize {
        self.expr.len() + usize::from(self.has_grouping_set)
    }

    /// Returns the Arrow data type of the `__grouping_id` column.
    ///
    /// The type is chosen to be wide enough to hold both the semantic bitmask
    /// (in the low `n` bits, where `n` is the number of grouping expressions)
    /// and the duplicate ordinal (in the high bits).
    fn grouping_id_data_type(&self) -> DataType {
        Aggregate::grouping_id_type(self.expr.len(), max_duplicate_ordinal(&self.groups))
    }

    /// Returns the schema for stored group keys.
    ///
    /// [`DataType::Utf8`] and [`DataType::Binary`] keys use 64-bit offsets to
    /// allow more than 2 GiB of key data. Output batches use the declared types.
    pub fn group_schema(&self, schema: &Schema) -> Result<SchemaRef> {
        let schema = Arc::new(Schema::new(self.group_fields(schema)?));
        Ok(group_schema_with_large_offsets(
            &schema,
            schema.fields().len(),
        ))
    }

    /// Returns the fields that are used as the grouping keys.
    fn group_fields(&self, input_schema: &Schema) -> Result<Vec<FieldRef>> {
        let mut fields = Vec::with_capacity(self.num_group_exprs());
        for ((expr, name), group_expr_nullable) in
            self.expr.iter().zip(self.exprs_nullable())
        {
            fields.push(
                Field::new(
                    name,
                    expr.data_type(input_schema)?,
                    group_expr_nullable || expr.nullable(input_schema)?,
                )
                .with_metadata(expr.return_field(input_schema)?.metadata().clone())
                .into(),
            );
        }
        if self.has_grouping_set {
            fields.push(
                Field::new(
                    Aggregate::INTERNAL_GROUPING_ID,
                    self.grouping_id_data_type(),
                    false,
                )
                .into(),
            );
        }
        Ok(fields)
    }

    /// Returns the output fields of the group by.
    ///
    /// This might be different from the `group_fields` that might contain internal expressions that
    /// should not be part of the output schema.
    fn output_fields(&self, input_schema: &Schema) -> Result<Vec<FieldRef>> {
        let mut fields = self.group_fields(input_schema)?;
        fields.truncate(self.num_output_exprs());
        Ok(fields)
    }

    /// Returns the `PhysicalGroupBy` for a final aggregation if `self` is used for a partial
    /// aggregation.
    pub fn as_final(&self) -> PhysicalGroupBy {
        let expr: Vec<_> =
            self.output_exprs()
                .into_iter()
                .zip(
                    self.expr.iter().map(|t| t.1.clone()).chain(std::iter::once(
                        Aggregate::INTERNAL_GROUPING_ID.to_owned(),
                    )),
                )
                .collect();
        let num_exprs = expr.len();
        let groups = if self.expr.is_empty() && !self.has_grouping_set {
            // No GROUP BY expressions - should have no groups
            vec![]
        } else {
            vec![vec![false; num_exprs]]
        };
        Self {
            expr,
            null_expr: vec![],
            groups,
            has_grouping_set: false,
        }
    }
}

impl PartialEq for PhysicalGroupBy {
    fn eq(&self, other: &PhysicalGroupBy) -> bool {
        self.expr.len() == other.expr.len()
            && self
                .expr
                .iter()
                .zip(other.expr.iter())
                .all(|((expr1, name1), (expr2, name2))| expr1.eq(expr2) && name1 == name2)
            && self.null_expr.len() == other.null_expr.len()
            && self
                .null_expr
                .iter()
                .zip(other.null_expr.iter())
                .all(|((expr1, name1), (expr2, name2))| expr1.eq(expr2) && name1 == name2)
            && self.groups == other.groups
            && self.has_grouping_set == other.has_grouping_set
    }
}

/// Streams used by [`AggregateExec`].
///
/// # Stream Variant Schema Notation
/// For example, `SELECT g, AVG(x) FROM t GROUP BY g` uses these schemas:
///
/// ```text
/// initial input:              [g, x]
/// partial state:              [g, AVG(x) state columns, e.g. sum/count]
/// final result:               [g, AVG(x)]
/// ```
enum StreamType {
    /// Single group (no group by) aggregate stream.
    /// Input output scheme: initial input -> final result
    AggregateStream(AggregateStream),
    /// Partial stage of the hash aggregation
    /// Input output scheme: initial input -> partial state
    PartialHash(PartialHashAggregateStream),
    /// Partial-reduce stage of the hash aggregation
    /// Input output scheme: partial state -> partial state
    PartialReduceHash(PartialReduceHashAggregateStream),
    /// Final stage of the hash aggregation
    /// Input output scheme: partial state -> final result
    FinalHash(FinalHashAggregateStream),
    /// Single stage of the hash aggregation
    /// Input output scheme: initial input -> final result
    SingleHash(SingleHashAggregateStream),
    /// Partial stage of aggregation for clustered input.
    ClusteredPartialAggregate(ClusteredPartialAggregateStream),
    /// Final stage of aggregation for clustered input.
    ClusteredFinalAggregate(ClusteredFinalAggregateStream),
    /// Single stage of aggregation for clustered input.
    ClusteredSingleAggregate(ClusteredSingleAggregateStream),
    /// Grouped TopK aggregate stream.
    /// Input output scheme: initial input -> final result
    ///
    /// Used for grouped aggregation with LIMIT / ordering, where the stream keeps
    /// only the top groups required by the query.
    GroupedPriorityQueue(GroupedTopKAggregateStream),
}

impl From<StreamType> for SendableRecordBatchStream {
    fn from(stream: StreamType) -> Self {
        match stream {
            StreamType::AggregateStream(stream) => Box::pin(stream),
            StreamType::PartialHash(stream) => stream.into_stream(),
            StreamType::PartialReduceHash(stream) => stream.into_stream(),
            StreamType::FinalHash(stream) => stream.into_stream(),
            StreamType::SingleHash(stream) => stream.into_stream(),
            StreamType::ClusteredPartialAggregate(stream) => stream.into_stream(),
            StreamType::ClusteredFinalAggregate(stream) => stream.into_stream(),
            StreamType::ClusteredSingleAggregate(stream) => stream.into_stream(),
            StreamType::GroupedPriorityQueue(stream) => stream.into_stream(),
        }
    }
}

/// # Aggregate Dynamic Filter Pushdown Overview
///
/// For queries like
///   -- `example_table(type TEXT, val INT)`
///   SELECT min(val)
///   FROM example_table
///   WHERE type='A';
///
/// And `example_table`'s physical representation is a partitioned parquet file with
/// column statistics
/// - part-0.parquet: val {min=0, max=100}
/// - part-1.parquet: val {min=100, max=200}
/// - ...
/// - part-100.parquet: val {min=10000, max=10100}
///
/// After scanning the 1st file, we know we only have to read files if their minimal
/// value on `val` column is less than 0, the minimal `val` value in the 1st file.
///
/// We can skip scanning the remaining file by implementing dynamic filter, the
/// intuition is we keep a shared data structure for current min in both `AggregateExec`
/// and `DataSourceExec`, and let it update during execution, so the scanner can
/// know during execution if it's possible to skip scanning certain files. See
/// physical optimizer rule `FilterPushdown` for details.
///
/// # Implementation
///
/// ## Enable Condition
/// - No grouping (no `GROUP BY` clause in the sql, only a single global group to aggregate)
/// - Every aggregate expression must be `min`/`max`, and evaluate directly on a
///   column. If any aggregate expression is unsupported, dynamic filtering is
///   disabled for the entire [`AggregateExec`]. Multiple supported aggregate
///   expressions are combined into one dynamic filter. See the following example
///   with a dynamic filter on multiple columns.
///
/// ## Filter Construction
/// The filter is kept in the `DataSourceExec`, and it will gets update during execution,
/// the reader will interpret it as "the upstream only needs rows that such filter
/// predicate is evaluated to true", and certain scanner implementation like `parquet`
/// can evaluate column statistics on those dynamic filters, to decide if they can
/// prune a whole range.
///
/// ### Examples
/// - Expr: `min(a)`, Dynamic Filter: `a < a_cur_min`
/// - Expr: `min(a), max(a), min(b)`, Dynamic Filter: `(a < a_cur_min) OR (a > a_cur_max) OR (b < b_cur_min)`
#[derive(Debug, Clone)]
struct AggrDynFilter {
    /// The physical expr for the dynamic filter shared between the `AggregateExec`
    /// and the parquet scanner.
    filter: Arc<DynamicFilterPhysicalExpr>,
    /// The current bounds for the dynamic filter, updates during the execution to
    /// tighten the bound for more effective pruning.
    ///
    /// Each vector element corresponds to one aggregate expression. Dynamic filtering
    /// is enabled only when every aggregate expression is supported, so this vector
    /// contains an entry for every accumulator. For example, `min(a), max(b)` produces
    /// entries for `min(a)` and `max(b)`.
    accumulator_dyn_filter_info: Vec<PerAccumulatorDynFilter>,
}

// ---- Aggregate Dynamic Filter Utility Structs ----

/// Aggregate expressions that support the dynamic filter pushdown in aggregation.
/// See comments in [`AggrDynFilter`] for conditions.
#[derive(Debug, Clone)]
struct PerAccumulatorDynFilter {
    aggr_type: DynamicFilterAggregateType,
    /// During planning and optimization, the parent structure is kept in `AggregateExec`,
    /// this index is into `aggr_expr` vec inside `AggregateExec`.
    /// During execution, the parent struct is moved into `AggregateStream` (stream
    /// for no grouping aggregate execution), and this index is into    `aggregate_expressions`
    /// vec inside `AggregateStreamInner`
    aggr_index: usize,
    // The current bound. Shared among all streams.
    shared_bound: Arc<Mutex<ScalarValue>>,
}

/// Aggregate types that are supported for dynamic filter in `AggregateExec`
#[derive(Debug, Clone)]
enum DynamicFilterAggregateType {
    Min,
    Max,
}

/// Configuration for limit-based optimizations in aggregation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitOptions {
    /// The maximum number of rows to return
    pub limit: usize,
    /// Optional ordering direction (true = descending, false = ascending)
    /// This is used for TopK aggregation to maintain a priority queue with the correct ordering
    pub descending: Option<bool>,
}

impl LimitOptions {
    /// Create a new LimitOptions with a limit and no specific ordering
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            descending: None,
        }
    }

    /// Create a new LimitOptions with a limit and ordering direction
    pub fn new_with_order(limit: usize, descending: bool) -> Self {
        Self {
            limit,
            descending: Some(descending),
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn descending(&self) -> Option<bool> {
        self.descending
    }
}

/// Mutually exclusive aggregation implementations and their configuration.
#[derive(Debug, Clone)]
enum AggregateKind {
    /// Ordinary aggregation, with no limit on the groups retained.
    General {
        group_by: Arc<PhysicalGroupBy>,
        aggr_expr: Arc<[Arc<AggregateFunctionExpr>]>,
        filter_expr: Arc<[Option<Arc<dyn PhysicalExpr>>]>,
    },
    /// `SELECT DISTINCT k FROM t LIMIT n`: eligible streams may stop after n groups.
    /// Other streams consume all input; the parent LIMIT enforces the row count.
    DistinctLimit {
        group_by: Arc<PhysicalGroupBy>,
        limit: usize,
    },
    /// See [`AggregateExec::try_optimize_topk`] for details.
    TopKMinMax {
        group_by: Arc<PhysicalGroupBy>,
        aggr_expr: Arc<AggregateFunctionExpr>,
        limit: usize,
        descending: bool,
        nulls_first: bool,
    },
    /// See [`AggregateExec::try_optimize_topk`] for details.
    TopKDistinct {
        group_by: Arc<PhysicalGroupBy>,
        limit: usize,
        descending: bool,
    },
}

/// Hash aggregate execution plan
#[derive(Debug, Clone)]
pub struct AggregateExec {
    /// Aggregation mode (full, partial)
    mode: AggregateMode,
    /// Aggregation implementation and its configuration.
    kind: AggregateKind,
    /// Input plan, could be a partial aggregate or the input to the aggregate
    pub input: Arc<dyn ExecutionPlan>,
    /// Schema after the aggregate is applied. Contains the group by columns followed by the
    /// aggregate outputs.
    schema: SchemaRef,
    /// Input schema before any aggregation is applied. For partial aggregate this will be the
    /// same as input.schema() but for the final aggregate it will be the same as the input
    /// to the partial aggregate, i.e., partial and final aggregates have same `input_schema`.
    /// We need the input schema of partial aggregate to be able to deserialize aggregate
    /// expressions from protobuf for final aggregate.
    pub input_schema: SchemaRef,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    required_input_ordering: Option<OrderingRequirements>,
    /// Describes how input rows are clustered by grouping expressions.
    ///
    /// Input ordering describes a subset of the cases in which groups can be
    /// safely emitted before the input ends. Full group clustering requires only
    /// that rows for each complete grouping tuple are contiguous.
    group_clustering_mode: GroupClusteringMode,
    cache: Arc<PlanProperties>,
    /// During initialization, if the plan supports dynamic filtering (see [`AggrDynFilter`]),
    /// it is set to `Some(..)` regardless of whether it can be pushed down to a child node.
    ///
    /// During filter pushdown optimization, if a child node can accept this filter,
    /// it remains `Some(..)` to enable dynamic filtering during aggregate execution;
    /// otherwise, it is cleared to `None`.
    dynamic_filter: Option<Arc<AggrDynFilter>>,
}

impl AggregateExec {
    /// Clone with a validated legacy limit hint, falling back to ordinary
    /// aggregation when the request is unsupported.
    #[deprecated(
        since = "56.0.0",
        note = "The replacement APIs are [`try_optimize_topk`](Self::try_optimize_topk) and [`try_optimize_distinct_soft_limit`](Self::try_optimize_distinct_soft_limit). They still require specific plan-shape invariants to be used correctly, so they remain internal for now. If you have a use case that requires these APIs to be public, please open an issue in DataFusion."
    )]
    pub fn with_new_limit_options(&self, limit_options: Option<LimitOptions>) -> Self {
        let mut new = self.clone().without_optimization();
        new = new
            .clone()
            .restore_limit_options(limit_options)
            .unwrap_or(new);
        new.metrics = ExecutionPlanMetricsSet::new();
        new
    }

    pub fn cache(&self) -> &PlanProperties {
        &self.cache
    }

    /// Create a new hash aggregate execution plan.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the provided args can't build a valid aggregation:
    ///
    /// - Both grouping and aggregate expressions are empty, without grouping sets.
    /// - The numbers of aggregate expressions and filter expressions differ.
    pub fn try_new(
        mode: AggregateMode,
        group_by: impl Into<Arc<PhysicalGroupBy>>,
        aggr_expr: Vec<Arc<AggregateFunctionExpr>>,
        filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
        input: Arc<dyn ExecutionPlan>,
        input_schema: SchemaRef,
    ) -> Result<Self> {
        let group_by = group_by.into();
        let schema = create_schema(&input.schema(), &group_by, &aggr_expr, mode)?;

        let schema = Arc::new(schema);
        AggregateExec::try_new_with_schema(
            mode,
            group_by,
            aggr_expr,
            filter_expr,
            input,
            input_schema,
            schema,
        )
    }

    /// Create a new hash aggregate execution plan with the given schema.
    /// This constructor isn't part of the public API, it is used internally
    /// by DataFusion to enforce schema consistency during when re-creating
    /// `AggregateExec`s inside optimization rules. Schema field names of an
    /// `AggregateExec` depends on the names of aggregate expressions. Since
    /// a rule may re-write aggregate expressions (e.g. reverse them) during
    /// initialization, field names may change inadvertently if one re-creates
    /// the schema in such cases.
    fn try_new_with_schema(
        mode: AggregateMode,
        group_by: impl Into<Arc<PhysicalGroupBy>>,
        mut aggr_expr: Vec<Arc<AggregateFunctionExpr>>,
        filter_expr: impl Into<Arc<[Option<Arc<dyn PhysicalExpr>>]>>,
        input: Arc<dyn ExecutionPlan>,
        input_schema: SchemaRef,
        schema: SchemaRef,
    ) -> Result<Self> {
        let group_by = group_by.into();
        let filter_expr = filter_expr.into();

        if group_by.is_true_no_grouping() && aggr_expr.is_empty() {
            return internal_err!(
                "Grouping expressions and aggregate expressions cannot both be empty"
            );
        }

        // Make sure arguments are consistent in size
        assert_eq_or_internal_err!(
            aggr_expr.len(),
            filter_expr.len(),
            "Inconsistent aggregate expr: {:?} and filter expr: {:?} for AggregateExec, their size should match",
            aggr_expr,
            filter_expr
        );

        let input_eq_properties = input.equivalence_properties();
        // Get GROUP BY expressions:
        let groupby_exprs = group_by.input_exprs();
        // If existing ordering satisfies a prefix of the GROUP BY expressions,
        // prefix requirements with this section. In this case, aggregation will
        // work more efficiently.
        // Copy the `PhysicalSortExpr`s to retain the sort options.
        let (new_sort_exprs, indices) =
            input_eq_properties.find_longest_permutation(&groupby_exprs)?;

        let mut new_requirements = new_sort_exprs
            .into_iter()
            .map(PhysicalSortRequirement::from)
            .collect::<Vec<_>>();

        let req = get_finer_aggregate_exprs_requirement(
            &mut aggr_expr,
            &group_by,
            input_eq_properties,
            &mode,
        )?;
        new_requirements.extend(req);

        let required_input_ordering =
            LexRequirement::new(new_requirements).map(OrderingRequirements::new_soft);

        // Constant expressions never change, so they cannot mark a completed group.
        // If our aggregation has grouping sets then our base grouping exprs will
        // be expanded based on the flags in `group_by.groups` where for each
        // group we swap the grouping expr for `null` if the flag is `true`
        // That means that each index in `indices` is valid if and only if
        // it is not null in every group
        let indices: Vec<usize> = indices
            .into_iter()
            .filter(|idx| {
                group_by.groups.iter().all(|group| !group[*idx])
                    && input_eq_properties
                        .is_expr_constant(&groupby_exprs[*idx])
                        .is_none()
            })
            .collect();

        let has_non_constant_groupby_exprs = groupby_exprs
            .iter()
            .any(|expr| input_eq_properties.is_expr_constant(expr).is_none());
        // Grouping sets can change group keys. PartialReduce combines intermediate
        // states without using group boundaries to recognize completed groups.
        let group_clustering_mode = if group_by.has_grouping_set()
            || group_by.groups != [vec![false; group_by.expr.len()]]
            || mode == AggregateMode::PartialReduce
        {
            GroupClusteringMode::None
        } else if has_non_constant_groupby_exprs
            && input_eq_properties.grouping_satisfy(groupby_exprs.iter().cloned())?
        {
            GroupClusteringMode::Full
        } else if !indices.is_empty() {
            GroupClusteringMode::Partial(indices)
        } else {
            GroupClusteringMode::None
        };

        // construct a map from the input expression to the output expression of the Aggregation group by
        let group_expr_mapping =
            ProjectionMapping::try_new(group_by.expr.clone(), &input.schema())?;

        let cache = if group_by.has_grouping_set() {
            Self::compute_grouping_set_properties(&input, Arc::clone(&schema))
        } else {
            Self::compute_properties(
                &input,
                Arc::clone(&schema),
                &group_expr_mapping,
                group_by.is_true_no_grouping(),
                &mode,
                &group_clustering_mode,
                aggr_expr.as_ref(),
            )?
        };

        let mut exec = AggregateExec {
            mode,
            kind: AggregateKind::General {
                group_by,
                aggr_expr: aggr_expr.into(),
                filter_expr,
            },
            input,
            schema,
            input_schema,
            metrics: ExecutionPlanMetricsSet::new(),
            required_input_ordering,
            group_clustering_mode,
            cache: Arc::new(cache),
            dynamic_filter: None,
        };

        exec.init_dynamic_filter();

        Ok(exec)
    }

    /// Aggregation mode (full, partial)
    pub fn mode(&self) -> &AggregateMode {
        &self.mode
    }

    /// Set a legacy limit hint. Unsupported requests leave ordinary aggregation.
    #[deprecated(
        since = "56.0.0",
        note = "The replacement APIs are [`try_optimize_topk`](Self::try_optimize_topk) and [`try_optimize_distinct_soft_limit`](Self::try_optimize_distinct_soft_limit). They still require specific plan-shape invariants to be used correctly, so they remain internal for now. If you have a use case that requires these APIs to be public, please open an issue in DataFusion."
    )]
    pub fn with_limit_options(self, limit_options: Option<LimitOptions>) -> Self {
        let ordinary = self.without_optimization();
        ordinary
            .clone()
            .restore_limit_options(limit_options)
            .unwrap_or(ordinary)
    }

    /// Clear a specialization. Keeping conservative unordered properties is
    /// valid for the ordinary hash implementation too.
    fn without_optimization(mut self) -> Self {
        self.kind = AggregateKind::General {
            group_by: Arc::clone(self.group_by()),
            aggr_expr: self.clone_aggr_exprs(),
            filter_expr: self.clone_filter_exprs(),
        };
        self
    }

    /// Decode the legacy limit representation at the compatibility boundary.
    /// Unlike optimizer eligibility, restoring DISTINCT does not require an
    /// unordered input: a later rule may have sorted the child.
    fn restore_limit_options(
        mut self,
        limit_options: Option<LimitOptions>,
    ) -> Option<Self> {
        let Some(options) = limit_options else {
            return Some(self);
        };
        if options.limit == 0 {
            return None;
        }
        if options.descending.is_none()
            && !self.group_by().is_true_no_grouping()
            && self.aggr_expr().is_empty()
            && self.filter_expr().is_empty()
        {
            self.kind = AggregateKind::DistinctLimit {
                group_by: Arc::clone(self.group_by()),
                limit: options.limit,
            };
            Some(self)
        } else {
            // The legacy representation has no NULL placement. NULLS LAST
            // accepts every valid serialized MIN/MAX configuration; grouping
            // only TopK retains a NULL candidate for either placement.
            let descending = options
                .descending
                .or_else(|| self.get_minmax_desc().map(|(_, desc)| desc))?;
            let order_by = match self.aggr_expr() {
                [] => self.group_by().expr.first()?.1.clone(),
                [aggregate] => aggregate.name().to_owned(),
                _ => return None,
            };
            self.try_optimize_topk(
                options.limit,
                &order_by,
                SortOptions {
                    descending,
                    nulls_first: false,
                },
            )
            .map(|result| result.data)
        }
    }

    /// Get the limit options (if set)
    pub fn limit_options(&self) -> Option<LimitOptions> {
        match &self.kind {
            AggregateKind::General { .. } => None,
            AggregateKind::DistinctLimit { limit, .. } => Some(LimitOptions::new(*limit)),
            AggregateKind::TopKMinMax {
                limit, descending, ..
            }
            | AggregateKind::TopKDistinct {
                limit, descending, ..
            } => Some(LimitOptions::new_with_order(*limit, *descending)),
        }
    }

    /// Grouping expressions
    pub fn group_expr(&self) -> &PhysicalGroupBy {
        self.group_by()
    }

    // Keep internal plan and stream clones cheap without exposing Arc in the public API.
    fn group_by(&self) -> &Arc<PhysicalGroupBy> {
        match &self.kind {
            AggregateKind::General { group_by, .. }
            | AggregateKind::DistinctLimit { group_by, .. }
            | AggregateKind::TopKMinMax { group_by, .. }
            | AggregateKind::TopKDistinct { group_by, .. } => group_by,
        }
    }

    // Spill streams adapt a cloned descriptor to their partial-state input.
    fn group_by_mut(&mut self) -> &mut Arc<PhysicalGroupBy> {
        match &mut self.kind {
            AggregateKind::General { group_by, .. }
            | AggregateKind::DistinctLimit { group_by, .. }
            | AggregateKind::TopKMinMax { group_by, .. }
            | AggregateKind::TopKDistinct { group_by, .. } => group_by,
        }
    }

    /// Grouping expressions as they occur in the output schema
    pub fn output_group_expr(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.group_by().output_exprs()
    }

    /// Aggregate expressions
    pub fn aggr_expr(&self) -> &[Arc<AggregateFunctionExpr>] {
        match &self.kind {
            AggregateKind::General { aggr_expr, .. } => aggr_expr,
            AggregateKind::DistinctLimit { .. } | AggregateKind::TopKDistinct { .. } => {
                &[]
            }
            AggregateKind::TopKMinMax { aggr_expr, .. } => {
                std::slice::from_ref(aggr_expr)
            }
        }
    }

    /// FILTER (WHERE clause) expression for each aggregate expression
    pub fn filter_expr(&self) -> &[Option<Arc<dyn PhysicalExpr>>] {
        match &self.kind {
            AggregateKind::General { filter_expr, .. } => filter_expr,
            AggregateKind::DistinctLimit { .. } | AggregateKind::TopKDistinct { .. } => {
                &[]
            }
            AggregateKind::TopKMinMax { .. } => &[None],
        }
    }

    fn clone_aggr_exprs(&self) -> Arc<[Arc<AggregateFunctionExpr>]> {
        match &self.kind {
            AggregateKind::General { aggr_expr, .. } => Arc::clone(aggr_expr),
            AggregateKind::DistinctLimit { .. } | AggregateKind::TopKDistinct { .. } => {
                Arc::from([])
            }
            AggregateKind::TopKMinMax { aggr_expr, .. } => {
                Arc::from(std::slice::from_ref(aggr_expr))
            }
        }
    }

    fn clone_filter_exprs(&self) -> Arc<[Option<Arc<dyn PhysicalExpr>>]> {
        match &self.kind {
            AggregateKind::General { filter_expr, .. } => Arc::clone(filter_expr),
            AggregateKind::DistinctLimit { .. } | AggregateKind::TopKDistinct { .. } => {
                Arc::from([])
            }
            AggregateKind::TopKMinMax { .. } => Arc::from([None]),
        }
    }

    /// Returns the dynamic filter expression for this aggregate, if set.
    #[deprecated(
        since = "55.0.0",
        note = "Use ExecutionPlan::dynamic_expressions_produced instead"
    )]
    pub fn dynamic_filter_expr(&self) -> Option<&Arc<DynamicFilterPhysicalExpr>> {
        self.dynamic_filter.as_ref().map(|df| &df.filter)
    }

    /// Replace the dynamic filter expression. This method errors if the aggregate does not
    /// support dynamic filtering or if the filter expression is incompatible with this
    /// [`AggregateExec`].
    #[deprecated(
        since = "56.0.0",
        note = "unused by DataFusion; `AggregateExec` restores its dynamic filter in `AggregateExec::try_from_proto`, which sets the field directly. There is no replacement; please open an issue if you have a use case for it."
    )]
    pub fn with_dynamic_filter_expr(
        self,
        filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Result<Self> {
        self.set_dynamic_filter(filter)
    }

    /// Replace the dynamic filter expression, validating that it is compatible
    /// with this [`AggregateExec`].
    ///
    /// Only used to restore the filter when decoding a serialized plan: every
    /// other code path creates the filter in [`AggregateExec::try_new`].
    fn set_dynamic_filter(
        mut self,
        filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Result<Self> {
        // If there is no dynamic filter state initialized via `try_new`, then
        // we can safely assume that the aggregate does not support dynamic filtering.
        let Some(dyn_filter) = self.dynamic_filter.as_ref() else {
            return internal_err!("Aggregate does not support dynamic filtering");
        };

        // Validate that the filter is compatible with the aggregation columns.
        let cols = self.cols_for_dynamic_filter(&dyn_filter.accumulator_dyn_filter_info);
        if cols.len() != filter.children().len() {
            return internal_err!(
                "Dynamic filter expression is incompatible with aggregate due to mismatched number of columns"
            );
        }
        for (col, child) in cols.iter().zip(filter.children()) {
            if !col.eq(child) {
                return internal_err!(
                    "Dynamic filter expression is incompatible with aggregate due to mismatched column references {col} != {child}"
                );
            }
        }

        // Overwrite our filter
        self.dynamic_filter = Some(Arc::new(AggrDynFilter {
            filter,
            accumulator_dyn_filter_info: dyn_filter.accumulator_dyn_filter_info.clone(),
        }));
        Ok(self)
    }

    /// Input plan
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// Get the input schema before any aggregates are applied
    pub fn input_schema(&self) -> SchemaRef {
        Arc::clone(&self.input_schema)
    }

    /// Aggregation has multiple specialized implementations optimized for
    /// different workloads. This function picks the best available path.
    fn execute_typed(
        &self,
        partition: usize,
        context: &Arc<TaskContext>,
    ) -> Result<StreamType> {
        if self.group_by().is_true_no_grouping() {
            return Ok(StreamType::AggregateStream(AggregateStream::new(
                self, context, partition,
            )?));
        }

        if let AggregateKind::TopKMinMax {
            limit, descending, ..
        }
        | AggregateKind::TopKDistinct {
            limit, descending, ..
        } = &self.kind
        {
            return Ok(StreamType::GroupedPriorityQueue(
                GroupedTopKAggregateStream::new(
                    self,
                    context,
                    partition,
                    *limit,
                    *descending,
                )?,
            ));
        }

        // Grouping sets are expanded by the raw-input stages, so the stages
        // consuming partial state must receive the expanded keys as a plain
        // group by (see `PhysicalGroupBy::as_final`).
        if self.mode.input_mode() == AggregateInputMode::Partial
            && !self.group_by().is_single()
        {
            return internal_err!(
                "Grouping sets must be expanded before {:?} aggregation, which consumes partial state",
                self.mode
            );
        }

        // Choose the execution path based on aggregation mode and when groups
        // are known to be complete.
        use AggregateMode::*;
        let stream = match (self.mode, &self.group_clustering_mode) {
            (Partial, GroupClusteringMode::None) => StreamType::PartialHash(
                PartialHashAggregateStream::new(self, context, partition)?,
            ),
            (Partial, GroupClusteringMode::Partial(_) | GroupClusteringMode::Full) => {
                StreamType::ClusteredPartialAggregate(
                    ClusteredPartialAggregateStream::new(self, context, partition)?,
                )
            }
            (PartialReduce, GroupClusteringMode::None) => StreamType::PartialReduceHash(
                PartialReduceHashAggregateStream::new(self, context, partition)?,
            ),
            (
                PartialReduce,
                GroupClusteringMode::Partial(_) | GroupClusteringMode::Full,
            ) => {
                return internal_err!(
                    "PartialReduce aggregation must use GroupClusteringMode::None"
                );
            }
            (Final | FinalPartitioned, GroupClusteringMode::None) => {
                StreamType::FinalHash(FinalHashAggregateStream::new(
                    self, context, partition,
                )?)
            }
            (
                Final | FinalPartitioned,
                GroupClusteringMode::Partial(_) | GroupClusteringMode::Full,
            ) => StreamType::ClusteredFinalAggregate(ClusteredFinalAggregateStream::new(
                self, context, partition,
            )?),
            (Single | SinglePartitioned, GroupClusteringMode::None) => {
                StreamType::SingleHash(SingleHashAggregateStream::new(
                    self, context, partition,
                )?)
            }
            (
                Single | SinglePartitioned,
                GroupClusteringMode::Partial(_) | GroupClusteringMode::Full,
            ) => StreamType::ClusteredSingleAggregate(
                ClusteredSingleAggregateStream::new(self, context, partition)?,
            ),
        };
        Ok(stream)
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    pub fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        group_expr_mapping: &ProjectionMapping,
        is_true_no_grouping: bool,
        mode: &AggregateMode,
        group_clustering_mode: &GroupClusteringMode,
        aggr_exprs: &[Arc<AggregateFunctionExpr>],
    ) -> Result<PlanProperties> {
        // Construct equivalence properties:
        let mut eq_properties = input
            .equivalence_properties()
            .project(group_expr_mapping, schema);

        // Aggregation can reorder groups, including during spill replay.
        eq_properties.clear_groupings();

        // Only the clustered paths preserve existing ordering on group keys.
        // Project the input's actual sort expressions; clustering alone does
        // not establish an output ordering. Keep this consistent with
        // `maintains_input_order`.
        if *group_clustering_mode == GroupClusteringMode::None {
            eq_properties.clear_orderings();
        }

        // True no-group aggregates produce only one row in each output
        // partition, so aggregate outputs are constants within the partition.
        // Grouping sets with empty grouping expressions are not covered here:
        // their output schema can include grouping-set columns before the
        // aggregate columns, so this aggregate-column mapping does not apply.
        if is_true_no_grouping {
            let new_constants = aggr_exprs.iter().enumerate().map(|(idx, func)| {
                let column = Arc::new(Column::new(func.name(), idx));
                ConstExpr::from(column as Arc<dyn PhysicalExpr>)
            });
            eq_properties.add_constants(new_constants)?;
        }

        // Only final output is unique on the group keys. Partial output can repeat a
        // group within a partition (early emission, skipped partial aggregation) and
        // across partitions once they are merged.
        if mode.output_mode() == AggregateOutputMode::Final {
            let mut constraints = eq_properties.constraints().to_vec();
            let new_constraint = Constraint::Unique(
                group_expr_mapping
                    .iter()
                    .flat_map(|(_, target_cols)| {
                        target_cols.iter().filter_map(|(expr, _)| {
                            expr.downcast_ref::<Column>().map(|c| c.index())
                        })
                    })
                    .collect(),
            );
            constraints.push(new_constraint);
            eq_properties =
                eq_properties.with_constraints(Constraints::new_unverified(constraints));
        }

        // Get output partitioning:
        let input_partitioning = input.output_partitioning().clone();
        let output_partitioning = match mode.input_mode() {
            AggregateInputMode::Raw => {
                // First stage aggregation will not change the output partitioning,
                // but needs to respect aliases (e.g. mapping in the GROUP BY
                // expression).
                let input_eq_properties = input.equivalence_properties();
                input_partitioning.project(group_expr_mapping, input_eq_properties)
            }
            AggregateInputMode::Partial => input_partitioning.clone(),
        };

        // TODO: Emission type and boundedness information can be enhanced here
        let emission_type = if *group_clustering_mode == GroupClusteringMode::None {
            EmissionType::Final
        } else {
            input.pipeline_behavior()
        };

        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            emission_type,
            input.boundedness(),
        ))
    }

    fn compute_grouping_set_properties(
        input: &Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
    ) -> PlanProperties {
        // Grouping-set expansion can replace group keys with nulls and adds a
        // grouping ID, so input properties do not project through unchanged.
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(
                input.output_partitioning().partition_count(),
            ),
            EmissionType::Final,
            input.boundedness(),
        )
    }

    /// Describes how input rows are clustered by grouping expressions.
    ///
    /// This does not imply a sort order. See [`ExecutionPlanProperties::output_ordering`]
    /// for the ordering of the aggregate's output.
    pub fn group_clustering_mode(&self) -> &GroupClusteringMode {
        &self.group_clustering_mode
    }

    /// Estimates output statistics for this aggregate node.
    ///
    /// For aggregations without group-by expressions, row count follows the
    /// number of logical aggregate rows and the aggregate output mode. True
    /// no-group aggregates have one logical row; empty grouping sets have one
    /// logical row per grouping-set occurrence.
    ///
    /// For grouped aggregations with known input row count > 1, the output row
    /// count is estimated as:
    ///
    /// ```text
    /// ndv        = sum over each grouping set of product(max(NDV_i + nulls_i, 1))
    /// output_rows = input_rows                       // baseline
    /// output_rows = min(output_rows, ndv)             // if NDV available
    /// output_rows = min(output_rows, limit)           // if TopK active
    /// ```
    ///
    /// **Example 1 — single group key:**
    /// `GROUP BY city` where input_rows = 10,000, NDV(city) = 200
    /// → output_rows = min(10_000, 200) = 200
    ///
    /// **Example 2 — two group keys with TopK:**
    /// `GROUP BY city, category` where input_rows = 10,000, NDV(city) = 200,
    /// NDV(category) = 5, limit = 100
    /// → ndv = 200 × 5 = 1,000
    /// → output_rows = min(10_000, 1_000) = 1,000
    /// → output_rows = min(1_000, 100) = 100
    ///
    /// When `input_rows` is absent but NDV is available, falls back to:
    ///
    /// ```text
    /// output_rows = min(ndv, limit)   // if both available
    /// output_rows = ndv               // if only NDV available
    /// output_rows = limit             // if only limit available
    /// ```
    ///
    /// NDV estimation details (see [`Self::compute_group_ndv`]):
    /// - For each grouping set, only active (non-NULL) columns contribute
    /// - Per-column contribution is `max(NDV + null_adj, 1)` where `null_adj`
    ///   is 1 when nulls are present, 0 otherwise (a null group is a distinct
    ///   output row; `.max(1)` prevents a zero NDV from zeroing the product)
    /// - Per-set products are summed across all grouping sets
    /// - Requires NDV stats for ALL active group-by columns; if any lacks stats,
    ///   falls back to `input_rows` (or `Absent` if that is also unknown)
    /// - A plain `GROUP BY` with final output also accepts integer bounds for
    ///   a key without NDV (see [`Self::final_group_key_count`])
    fn statistics_inner(
        &self,
        child_statistics: &Statistics,
        partition: Option<usize>,
    ) -> Result<Statistics> {
        // TODO stats: aggr expression:
        // - aggregations sometimes also preserve invariants such as min, max...

        // A partial aggregate can emit a group more than once.
        let plain_group_by = self.group_by().is_single();
        let use_range_bounds =
            plain_group_by && self.mode.output_mode() == AggregateOutputMode::Final;
        let has_one_final_key = use_range_bounds && self.group_by().expr.len() == 1;
        let mut final_group_count = use_range_bounds.then_some(FinalGroupCount {
            groups: 1,
            upper_bound_only: false,
        });
        let input_schema = self.input.schema();
        let column_statistics = {
            // self.schema: [<group by exprs>, <aggregate exprs>]
            let mut column_statistics = Statistics::unknown_column(&self.schema());

            for (idx, (expr, _)) in self.group_by().expr.iter().enumerate() {
                let key_stats = Self::group_key_statistics(
                    expr.as_ref(),
                    child_statistics,
                    &input_schema,
                );
                final_group_count = final_group_count.and_then(|product| {
                    let key = Self::final_group_key_count(
                        expr.as_ref(),
                        &key_stats,
                        &input_schema,
                    )?;
                    Some(FinalGroupCount {
                        groups: product.groups.saturating_mul(key.groups),
                        upper_bound_only: product.upper_bound_only
                            || key.upper_bound_only,
                    })
                });
                if plain_group_by {
                    // Partial aggregates can repeat groups, and other keys can
                    // distinguish several groups with a NULL in this key.
                    column_statistics[idx].null_count = match key_stats.null_count {
                        Precision::Exact(0) => Precision::Exact(0),
                        count if has_one_final_key => {
                            count.map(|n| n.min(1)).to_inexact()
                        }
                        _ => Precision::Absent,
                    };
                }
                column_statistics[idx].max_value = key_stats.max_value;
                column_statistics[idx].min_value = key_stats.min_value;
                column_statistics[idx].distinct_count = key_stats.distinct_count;
            }

            column_statistics
        };
        match self.exact_output_rows_without_group_exprs(partition) {
            Some(output_rows) => {
                let total_byte_size =
                    Self::calculate_scaled_byte_size(child_statistics, output_rows);

                Ok(Statistics {
                    num_rows: Precision::Exact(output_rows),
                    column_statistics,
                    total_byte_size,
                })
            }
            None => {
                let group_count = if use_range_bounds {
                    // A range only bounds the groups from above, so it caps
                    // a known input row count but does not replace it.
                    let has_input_rows = child_statistics.num_rows.get_value().is_some();
                    final_group_count
                        .filter(|count| has_input_rows || !count.upper_bound_only)
                        .map(|count| count.groups)
                } else {
                    self.compute_group_ndv(child_statistics)
                };
                let num_rows =
                    self.estimate_num_rows(child_statistics, partition, group_count);
                let column_statistics = self.nullify_group_columns_for_empty_input(
                    column_statistics,
                    child_statistics,
                    &num_rows,
                );

                let total_byte_size = num_rows
                    .get_value()
                    .and_then(|&output_rows| {
                        Self::calculate_scaled_byte_size(child_statistics, output_rows)
                            .get_value()
                            .map(|&bytes| Precision::Inexact(bytes))
                    })
                    .unwrap_or(Precision::Absent);

                Ok(Statistics {
                    num_rows,
                    column_statistics,
                    total_byte_size,
                })
            }
        }
    }

    /// Exact physical output row count for aggregates without group-by
    /// expressions.
    ///
    /// `partition` follows [`ExecutionPlan::partition_statistics`]: `Some(_)`
    /// requests one output partition, while `None` requests the entire plan.
    /// Partial-state output contains the logical rows in each output partition;
    /// final-value output contains the global logical rows once.
    /// This mirrors execution, where partial aggregation without group-by
    /// expressions emits its logical rows from every output partition, including
    /// empty input partitions.
    ///
    /// Returns `None` when grouping expressions are present and grouped
    /// cardinality estimation should be used instead.
    fn exact_output_rows_without_group_exprs(
        &self,
        partition: Option<usize>,
    ) -> Option<usize> {
        let logical_rows = self.logical_rows_without_group_exprs()?;

        Some(self.scale_logical_rows(logical_rows, partition))
    }

    /// Scales a logical aggregate row count to the rows this operator emits,
    /// which for partial aggregation is once per output partition.
    fn scale_logical_rows(&self, logical_rows: usize, partition: Option<usize>) -> usize {
        match (self.mode.output_mode(), partition) {
            (AggregateOutputMode::Final, _) => logical_rows,
            (AggregateOutputMode::Partial, Some(_)) => logical_rows,
            (AggregateOutputMode::Partial, None) => {
                logical_rows * self.cache.output_partitioning().partition_count()
            }
        }
    }

    /// Number of rows a grouped aggregate emits for an empty input.
    ///
    /// Grouping expressions yield no groups, so the only rows are the
    /// grand-total rows of the empty grouping sets that `GROUPING SETS(())`,
    /// `ROLLUP` and `CUBE` introduce alongside the non-empty ones.
    fn output_rows_for_empty_input(&self, partition: Option<usize>) -> usize {
        let empty_grouping_sets = self
            .group_by()
            .groups
            .iter()
            .filter(|nulls| nulls.iter().all(|is_null| *is_null))
            .count();

        self.scale_logical_rows(empty_grouping_sets, partition)
    }

    /// Reports the grouping columns of an empty input as all NULL.
    ///
    /// The only rows such an input produces are grand-total rows, which hold
    /// NULL in every grouping column, so the values copied from the child do not
    /// describe the output. Rules that answer `MIN`/`MAX` from statistics read
    /// these values, so an input value here becomes a wrong query result.
    ///
    /// The bounds are typed nulls rather than [`Precision::Absent`], both
    /// because NULL is the `MIN`/`MAX` of such a column and because the data
    /// type lets downstream interval analysis keep intersecting intervals of
    /// that type, as `FilterExec` does for a column with no rows.
    fn nullify_group_columns_for_empty_input(
        &self,
        mut column_statistics: Vec<ColumnStatistics>,
        child_statistics: &Statistics,
        num_rows: &Precision<usize>,
    ) -> Vec<ColumnStatistics> {
        let empty_input = child_statistics.num_rows.get_value() == Some(&0);
        let emits_rows = num_rows.get_value().is_some_and(|&rows| rows > 0);
        if !empty_input || !emits_rows {
            return column_statistics;
        }

        let schema = self.schema();
        for (idx, column_stats) in column_statistics
            .iter_mut()
            .take(self.group_by().expr.len())
            .enumerate()
        {
            let typed_null = ScalarValue::try_from(schema.field(idx).data_type())
                .unwrap_or(ScalarValue::Null);
            let mut null_bound = Precision::Exact(typed_null);
            if matches!(num_rows, Precision::Inexact(_)) {
                null_bound = null_bound.to_inexact();
            }
            column_stats.min_value = null_bound.clone();
            column_stats.max_value = null_bound;
            column_stats.distinct_count = num_rows.map(|_| 0);
            column_stats.null_count = *num_rows;
        }

        column_statistics
    }

    /// Exact number of logical aggregate rows for aggregates without group-by
    /// expressions.
    ///
    /// A true no-group aggregate has one logical aggregate row. Empty grouping
    /// sets have one logical aggregate row per grouping-set occurrence, even
    /// when there are duplicate empty grouping sets. Returns `None` when there
    /// are grouping expressions.
    fn logical_rows_without_group_exprs(&self) -> Option<usize> {
        if self.group_by().is_true_no_grouping() {
            Some(1)
        } else if self.group_by().expr.is_empty() {
            Some(self.group_by().groups.len())
        } else {
            None
        }
    }

    /// Combines the group count estimate, input row count, and TopK limit into
    /// a single [`Precision<usize>`].
    fn estimate_num_rows(
        &self,
        child_statistics: &Statistics,
        partition: Option<usize>,
        group_count: Option<usize>,
    ) -> Precision<usize> {
        let limit = self.limit_options().as_ref().map(|lo| lo.limit);

        if let Some(&value) = child_statistics.num_rows.get_value() {
            if value > 1 {
                let mut num_rows = child_statistics.num_rows.to_inexact();
                if let Some(groups) = group_count {
                    num_rows = num_rows.map(|n| n.min(groups));
                }
                if let Some(limit) = limit {
                    num_rows = num_rows.map(|n| n.min(limit));
                }
                num_rows
            } else if value == 0 {
                // The limit bounds groups built from input rows, not the rows
                // the empty grouping sets contribute.
                child_statistics
                    .num_rows
                    .map(|_| self.output_rows_for_empty_input(partition))
            } else {
                let grouping_set_num = self.group_by().groups.len();
                let mut num_rows =
                    child_statistics.num_rows.map(|x| x * grouping_set_num);
                if let Some(limit) = limit {
                    num_rows = num_rows.map(|n| n.min(limit));
                }
                num_rows
            }
        } else {
            match (group_count, limit) {
                (Some(n), Some(l)) => Precision::Inexact(n.min(l)),
                (Some(n), None) => Precision::Inexact(n),
                (None, Some(l)) => Precision::Inexact(l),
                (None, None) => Precision::Absent,
            }
        }
    }

    /// Computes the estimated number of distinct groups across all grouping sets.
    /// For each grouping set, computes `product(NDV_i + null_adj_i)` for active columns,
    /// then sums across all sets. Returns `None` if any active column is not a direct
    /// column reference or lacks `distinct_count` stats.
    /// When `null_count` is absent or unknown, null_adjustment defaults to 0.
    ///
    /// **Single key:** `GROUP BY a` where NDV(a) = 100, null_count(a) = 5
    /// → product = max(100 + 1, 1) = 101, total = 101
    ///
    /// **Two keys:** `GROUP BY a, b` where NDV(a) = 100, NDV(b) = 50, no nulls
    /// → product = 100 × 50 = 5,000, total = 5,000
    ///
    /// **Grouping sets:** `GROUPING SETS ((a), (b), (a, b))` with NDV(a) = 100, NDV(b) = 50
    /// → set(a) = 100, set(b) = 50, set(a, b) = 100 × 50 = 5,000
    /// → total = 100 + 50 + 5,000 = 5,150
    fn compute_group_ndv(&self, child_statistics: &Statistics) -> Option<usize> {
        let mut total: usize = 0;
        for group_mask in &self.group_by().groups {
            let mut set_product: usize = 1;
            for (j, (expr, _)) in self.group_by().expr.iter().enumerate() {
                if group_mask[j] {
                    continue;
                }
                let col = expr.downcast_ref::<Column>()?;
                let col_stats = &child_statistics.column_statistics[col.index()];
                let ndv = *col_stats.distinct_count.get_value()?;
                let null_adjustment = match col_stats.null_count.get_value() {
                    Some(&n) if n > 0 => 1usize,
                    _ => 0,
                };
                set_product = set_product
                    .saturating_mul(ndv.saturating_add(null_adjustment).max(1));
            }
            total = total.saturating_add(set_product);
        }
        Some(total)
    }

    /// Estimates the contribution of one key to a plain `GROUP BY` with final
    /// output. The number of values between integer bounds limits the NDV of
    /// a key. A key without NDV uses that number, plus one NULL group unless
    /// the key has no NULLs.
    ///
    /// **Example:** `GROUP BY date_part('year', d)` where `d` is in
    /// `[1992-01-02, 1998-12-01]` and the key is nullable with an unknown
    /// NULL count → 1998 - 1992 + 1 = 7 years, + 1 NULL group = 8
    fn final_group_key_count(
        expr: &dyn PhysicalExpr,
        stats: &ColumnStatistics,
        input_schema: &Schema,
    ) -> Option<FinalGroupCount> {
        let range_size = integer_range_size(stats);
        if let Some(&ndv) = stats.distinct_count.get_value() {
            let ndv = range_size.map_or(ndv, |size| ndv.min(size));
            let has_nulls = stats.null_count.get_value().is_some_and(|&n| n > 0);
            return Some(FinalGroupCount {
                groups: ndv.saturating_add(usize::from(has_nulls)).max(1),
                upper_bound_only: false,
            });
        }
        let no_nulls = stats.null_count == Precision::Exact(0)
            || !expr.nullable(input_schema).unwrap_or(true);
        Some(FinalGroupCount {
            groups: range_size?.saturating_add(usize::from(!no_nulls)),
            upper_bound_only: true,
        })
    }

    /// Statistics of the values of the group expression `expr` in the input.
    fn group_key_statistics(
        expr: &dyn PhysicalExpr,
        child_statistics: &Statistics,
        input_schema: &Schema,
    ) -> ColumnStatistics {
        if let Some(col) = expr.downcast_ref::<Column>() {
            return child_statistics.column_statistics[col.index()].clone();
        }
        match expr.data_type(input_schema) {
            Ok(data_type) => expr_column_statistics(
                expr,
                &child_statistics.column_statistics,
                Some(input_schema),
                &data_type,
            ),
            Err(_) => ColumnStatistics::new_unknown(),
        }
    }

    /// Check if dynamic filter is possible for the current plan node.
    /// - If yes, init one inside `AggregateExec`'s `dynamic_filter` field.
    /// - If not supported, `self.dynamic_filter` should be kept `None`
    fn init_dynamic_filter(&mut self) {
        if (!self.group_by().is_empty()) || (self.mode != AggregateMode::Partial) {
            debug_assert!(
                self.dynamic_filter.is_none(),
                "The current operator node does not support dynamic filter"
            );
            return;
        }

        // Already initialized.
        if self.dynamic_filter.is_some() {
            return;
        }

        // Collect dynamic filter metadata for every accumulator
        // It is assumed the order of aggregate expressions are not changed from `AggregateExec`
        // to `AggregateStream`
        let mut aggr_dyn_filters = Vec::new();
        // All column references in the dynamic filter, used when initializing the dynamic
        // filter, and it's used to decide if this dynamic filter is able to get push
        // through certain node during optimization.
        let mut all_cols: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        for (i, aggr_expr) in self.aggr_expr().iter().enumerate() {
            // 1. Only `min` or `max` aggregate function
            let fun_name = aggr_expr.fun().name();
            // HACK: Should check the function type more precisely
            // Issue: <https://github.com/apache/datafusion/issues/18643>
            let aggr_type = if fun_name.eq_ignore_ascii_case("min") {
                DynamicFilterAggregateType::Min
            } else if fun_name.eq_ignore_ascii_case("max") {
                DynamicFilterAggregateType::Max
            } else {
                return;
            };

            // 2. arg should be only 1 column reference
            if let [arg] = aggr_expr.expressions().as_slice()
                && arg.is::<Column>()
            {
                all_cols.push(Arc::clone(arg));
                aggr_dyn_filters.push(PerAccumulatorDynFilter {
                    aggr_type,
                    aggr_index: i,
                    shared_bound: Arc::new(Mutex::new(ScalarValue::Null)),
                });
            } else {
                // An incomplete filter could prune rows that still improve an
                // unsupported aggregate, so every aggregate must be represented.
                // TODO: Derive safe predicates for expressions such as `min(col + literal)`.
                return;
            }
        }

        if !aggr_dyn_filters.is_empty() {
            self.dynamic_filter = Some(Arc::new(AggrDynFilter {
                filter: Arc::new(DynamicFilterPhysicalExpr::new(all_cols, lit(true))),
                accumulator_dyn_filter_info: aggr_dyn_filters,
            }))
        }
    }

    // Collect column references for the dynamic filter expression from the accumulators.
    fn cols_for_dynamic_filter(
        &self,
        accumulator_dyn_filter_info: &[PerAccumulatorDynFilter],
    ) -> Vec<Arc<dyn PhysicalExpr>> {
        let all_cols: Vec<Arc<dyn PhysicalExpr>> = accumulator_dyn_filter_info
            .iter()
            .filter_map(|info| {
                // This should always be true due to how the supported accumulators
                // are constructed. See `init_dynamic_filter` for more details.
                if let [arg] = &self.aggr_expr()[info.aggr_index].expressions().as_slice()
                    && arg.is::<Column>()
                {
                    return Some(Arc::clone(arg));
                }
                None
            })
            .collect();
        debug_assert_eq!(all_cols.len(), accumulator_dyn_filter_info.len());
        all_cols
    }

    /// Calculate scaled byte size based on row count ratio.
    /// Returns `Precision::Absent` if input statistics are insufficient.
    /// Returns `Precision::Inexact` with the scaled value otherwise.
    ///
    /// This is a simple heuristic that assumes uniform row sizes.
    #[inline]
    fn calculate_scaled_byte_size(
        input_stats: &Statistics,
        target_row_count: usize,
    ) -> Precision<usize> {
        match (
            input_stats.num_rows.get_value(),
            input_stats.total_byte_size.get_value(),
        ) {
            (Some(&input_rows), Some(&input_bytes)) if input_rows > 0 => {
                let bytes_per_row = input_bytes as f64 / input_rows as f64;
                let scaled_bytes =
                    (bytes_per_row * target_row_count as f64).ceil() as usize;
                Precision::Inexact(scaled_bytes)
            }
            _ => Precision::Absent,
        }
    }
}

impl DisplayAs for AggregateExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let format_expr_with_alias =
                    |(e, alias): &(Arc<dyn PhysicalExpr>, String)| -> String {
                        let e = e.to_string();
                        if &e != alias {
                            format!("{e} as {alias}")
                        } else {
                            e
                        }
                    };

                write!(f, "AggregateExec: mode={:?}", self.mode)?;
                let g: Vec<String> = if self.group_by().is_single() {
                    self.group_by()
                        .expr
                        .iter()
                        .map(format_expr_with_alias)
                        .collect()
                } else {
                    self.group_by()
                        .groups
                        .iter()
                        .map(|group| {
                            let terms = group
                                .iter()
                                .enumerate()
                                .map(|(idx, is_null)| {
                                    if *is_null {
                                        format_expr_with_alias(
                                            &self.group_by().null_expr[idx],
                                        )
                                    } else {
                                        format_expr_with_alias(&self.group_by().expr[idx])
                                    }
                                })
                                .collect::<Vec<String>>()
                                .join(", ");
                            format!("({terms})")
                        })
                        .collect()
                };

                write!(f, ", gby=[{}]", g.join(", "))?;

                let a: Vec<String> = self
                    .aggr_expr()
                    .iter()
                    .map(|agg| format_aggregate_exec_expr(agg).to_string())
                    .collect();
                write!(f, ", aggr=[{}]", a.join(", "))?;
                if let Some(config) = self.limit_options() {
                    write!(f, ", lim=[{}]", config.limit)?;
                }

                if self.group_clustering_mode != GroupClusteringMode::None {
                    write!(
                        f,
                        ", group_clustering_mode={:?}",
                        self.group_clustering_mode
                    )?;
                }
            }
            DisplayFormatType::TreeRender => {
                let format_expr_with_alias =
                    |(e, alias): &(Arc<dyn PhysicalExpr>, String)| -> String {
                        let expr_sql = fmt_sql(e.as_ref()).to_string();
                        if &expr_sql != alias {
                            format!("{expr_sql} as {alias}")
                        } else {
                            expr_sql
                        }
                    };

                let g: Vec<String> = if self.group_by().is_single() {
                    self.group_by()
                        .expr
                        .iter()
                        .map(format_expr_with_alias)
                        .collect()
                } else {
                    self.group_by()
                        .groups
                        .iter()
                        .map(|group| {
                            let terms = group
                                .iter()
                                .enumerate()
                                .map(|(idx, is_null)| {
                                    if *is_null {
                                        format_expr_with_alias(
                                            &self.group_by().null_expr[idx],
                                        )
                                    } else {
                                        format_expr_with_alias(&self.group_by().expr[idx])
                                    }
                                })
                                .collect::<Vec<String>>()
                                .join(", ");
                            format!("({terms})")
                        })
                        .collect()
                };
                let a: Vec<String> = self
                    .aggr_expr()
                    .iter()
                    .map(|agg| format_tree_aggregate_expr(agg).to_string())
                    .collect();
                writeln!(f, "mode={:?}", self.mode)?;
                if !g.is_empty() {
                    writeln!(f, "group_by={}", g.join(", "))?;
                }
                if !a.is_empty() {
                    writeln!(f, "aggr={}", a.join(", "))?;
                }
                if let Some(config) = self.limit_options() {
                    writeln!(f, "limit={}", config.limit)?;
                }
            }
        }
        Ok(())
    }
}

fn format_aggregate_exec_expr(agg: &AggregateFunctionExpr) -> Cow<'_, str> {
    match agg.human_display_alias() {
        Some(_) => agg
            .human_display()
            .map(|display| format_human_display(display, agg.human_display_alias()))
            .unwrap_or_else(|| Cow::Borrowed(agg.name())),
        None => Cow::Borrowed(agg.name()),
    }
}

fn format_tree_aggregate_expr(agg: &AggregateFunctionExpr) -> Cow<'_, str> {
    agg.human_display()
        .map(|display| format_human_display(display, agg.human_display_alias()))
        .unwrap_or_else(|| Cow::Borrowed(agg.name()))
}

fn aggregate_metric_label(agg: &AggregateFunctionExpr) -> String {
    format_tree_aggregate_expr(agg).into_owned()
}

fn format_human_display<'a>(
    human_display: &'a str,
    alias: Option<&'a str>,
) -> Cow<'a, str> {
    match alias {
        Some(alias) => Cow::Owned(format!("{human_display} as {alias}")),
        None => Cow::Borrowed(human_display),
    }
}

impl ExecutionPlan for AggregateExec {
    fn name(&self) -> &'static str {
        "AggregateExec"
    }

    /// Return a reference to Any that can be used for down-casting
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(match &self.mode {
            AggregateMode::Partial | AggregateMode::PartialReduce => {
                vec![Distribution::UnspecifiedDistribution]
            }
            AggregateMode::FinalPartitioned | AggregateMode::SinglePartitioned => {
                vec![Distribution::KeyPartitioned(self.group_by().input_exprs())]
            }
            AggregateMode::Final | AggregateMode::Single => {
                vec![Distribution::SinglePartition]
            }
        })
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.required_input_ordering.clone()]
    }

    /// Clustered aggregation preserves existing ordering on the group-by
    /// columns. Aggregate result columns do not inherit input ordering.
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![self.group_clustering_mode != GroupClusteringMode::None]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => Ok(Arc::new(Self {
                input: children.swap_remove(0),
                metrics: ExecutionPlanMetricsSet::new(),
                ..Self::clone(&*self)
            })),
            ChildrenPropertiesMode::Recompute => {
                let mut me = AggregateExec::try_new_with_schema(
                    self.mode,
                    Arc::clone(self.group_by()),
                    self.aggr_expr().to_vec(),
                    self.clone_filter_exprs(),
                    Arc::clone(&children[0]),
                    Arc::clone(&self.input_schema),
                    Arc::clone(&self.schema),
                )?;
                // Reapply a limit only if the new input remains eligible.
                let optimized = match &self.kind {
                    AggregateKind::General { .. } => None,
                    AggregateKind::DistinctLimit { limit, .. } => {
                        me.clone().try_optimize_distinct_soft_limit(*limit)
                    }
                    AggregateKind::TopKMinMax {
                        aggr_expr,
                        limit,
                        descending,
                        nulls_first,
                        ..
                    } => me.clone().try_optimize_topk(
                        *limit,
                        aggr_expr.name(),
                        SortOptions::new(*descending, *nulls_first),
                    ),
                    // TopK DISTINCT orders by its single grouping key and
                    // ignores `nulls_first`.
                    AggregateKind::TopKDistinct {
                        group_by,
                        limit,
                        descending,
                    } => group_by.expr().first().and_then(|(_, alias)| {
                        me.clone().try_optimize_topk(
                            *limit,
                            alias,
                            SortOptions::new(*descending, false),
                        )
                    }),
                };
                if let Some(optimized) = optimized {
                    me = optimized.data;
                }
                me.dynamic_filter.clone_from(&self.dynamic_filter);
                Ok(Arc::new(me))
            }
        }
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
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let group_by = self.group_by().input_exprs();
        let aggregates = self.aggr_expr().iter().flat_map(|aggr| {
            let expressions = aggr.all_expressions();
            expressions
                .args
                .into_iter()
                .chain(expressions.order_by_exprs)
        });
        let filters = self.filter_expr().iter().flatten().cloned();
        let dynamic_filter = self.dynamic_filter.iter().map(|dynamic_filter| {
            Arc::<DynamicFilterPhysicalExpr>::clone(&dynamic_filter.filter)
                as Arc<dyn PhysicalExpr>
        });
        crate::apply_expression_roots(
            group_by
                .into_iter()
                .chain(aggregates)
                .chain(filters)
                .chain(dynamic_filter),
            f,
        )
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.dynamic_filter
            .iter()
            .map(|dynamic_filter| {
                Arc::<DynamicFilterPhysicalExpr>::clone(&dynamic_filter.filter)
                    as Arc<dyn PhysicalExpr>
            })
            .collect()
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(dynamic_filter) = &self.dynamic_filter {
            dynamic_filter.filter.reset();
            for accumulator_filter in &dynamic_filter.accumulator_dyn_filter_info {
                *accumulator_filter.shared_bound.lock() = ScalarValue::Null;
            }
        }

        let mut aggregate = (*self).clone();
        aggregate.metrics = ExecutionPlanMetricsSet::new();
        Ok(Arc::new(aggregate))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.execute_typed(partition, &context)
            .map(|stream| stream.into())
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner().with_output_rows_skew())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let child_statistics = Arc::clone(&input_stats[0]);
        Ok(Arc::new(
            self.statistics_inner(&child_statistics, args.partition())?,
        ))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }

    /// Push down parent filters when possible (see implementation comment for details),
    /// and also pushdown self dynamic filters (see `AggrDynFilter` for details)
    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        // It's safe to push down filters through aggregates when filters only reference
        // grouping columns, because such filters determine which groups to compute, not
        // *how* to compute them. Each group's aggregate values (SUM, COUNT, etc.) are
        // calculated from the same input rows regardless of whether we filter before or
        // after grouping - filtering before just eliminates entire groups early.
        // This optimization is NOT safe for filters on aggregated columns (like filtering on
        // the result of SUM or COUNT), as those require computing all groups first.

        // Grouping columns are output before aggregate columns, in the same order
        // as the grouping expressions. Map each grouping output position to the
        // input column it reads, by position rather than by name, so that
        // same-named grouping columns stay distinct. Only grouping expressions
        // that are plain input columns can be mapped; a grouping-set null mask
        // marks grouping columns that are not available in that set.
        let column_mapping: HashMap<usize, usize> = self
            .group_by()
            .expr()
            .iter()
            .enumerate()
            .filter(|(idx, _)| {
                self.group_by()
                    .groups()
                    .iter()
                    .all(|null_mask| null_mask.get(*idx) != Some(&true))
            })
            .filter_map(|(idx, (expr, _))| {
                expr.downcast_ref::<Column>()
                    .map(|column| (idx, column.index()))
            })
            .collect();

        let child = self.children()[0];
        // Global aggregates and grouping sets containing an empty grouping set
        // emit a row even when their input is empty. Parent filters therefore
        // cannot be pushed below them, including filters without column
        // references.
        let may_emit_on_empty_input = self.group_by().is_true_no_grouping()
            || self
                .group_by()
                .groups()
                .iter()
                .any(|null_mask| null_mask.iter().all(|is_null| *is_null));
        let mut child_desc = if may_emit_on_empty_input {
            ChildFilterDescription::all_unsupported(&parent_filters)
        } else {
            ChildFilterDescription::from_child_with_column_mapping(
                &parent_filters,
                column_mapping,
                child,
            )?
        };

        // Include self dynamic filter when it's possible
        if phase == FilterPushdownPhase::Post
            && config.optimizer.enable_aggregate_dynamic_filter_pushdown
            && let Some(self_dyn_filter) = &self.dynamic_filter
        {
            let dyn_filter = Arc::clone(&self_dyn_filter.filter);
            child_desc = child_desc.with_self_filter(dyn_filter);
        }

        Ok(FilterDescription::new().with_child(child_desc))
    }

    /// If child accepts self's dynamic filter, keep `self.dynamic_filter` with Some,
    /// otherwise clear it to None.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut result = FilterPushdownPropagation::if_any(child_pushdown_result.clone());

        // If this node tried to pushdown some dynamic filter before, now we check
        // if the child accept the filter
        if phase == FilterPushdownPhase::Post
            && let Some(dyn_filter) = &self.dynamic_filter
        {
            let child_accepts_dyn_filter = dyn_filter
                .filter
                .expression_id()
                .map(|id| plan_contains_expression_id(&self.input, id))
                .transpose()?
                .unwrap_or(false);

            if !child_accepts_dyn_filter {
                // Child can't consume the self dynamic filter, so disable it by setting
                // to `None`
                let mut new_node = self.clone();
                new_node.dynamic_filter = None;

                result = result
                    .with_updated_node(Arc::new(new_node) as Arc<dyn ExecutionPlan>);
            }
        }

        Ok(result)
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_proto_models::protobuf;

        // Exhaustive destructure: adding a field to `AggregateExec` without
        // deciding how it is serialized is a compile error, not a silent
        // round-trip gap.
        let Self {
            mode,
            kind: _,
            input,
            // Derived at construction by `create_schema` from `input_schema`,
            // `group_by`, `aggr_expr` and `mode`.
            schema: _,
            input_schema,
            // Runtime execution state, rebuilt empty on decode.
            metrics: _,
            // Derived at construction from the input ordering and `group_by`.
            required_input_ordering: _,
            // Derived at construction from the input properties and `group_by`.
            group_clustering_mode: _,
            // Derived at construction by `Self::compute_properties`.
            cache: _,
            dynamic_filter,
        } = self;

        let group_by = self.group_by();
        let aggr_expr = self.aggr_expr();
        let filter_expr = self.filter_expr();
        let limit_options = self.limit_options();
        let input = ctx.encode_child(input)?;
        let group_expr =
            ctx.encode_expressions(group_by.expr().iter().map(|(expr, _)| expr))?;
        let group_expr_name = group_by
            .expr()
            .iter()
            .map(|(_, name)| name.to_owned())
            .collect();
        let null_expr =
            ctx.encode_expressions(group_by.null_expr().iter().map(|(expr, _)| expr))?;
        let groups = group_by.groups().iter().flatten().copied().collect();
        let aggr_expr_name = aggr_expr
            .iter()
            .map(|expr| expr.name().to_string())
            .collect();
        let aggr_expr = aggr_expr
            .iter()
            .map(|expr| encode_aggregate_expr(expr, ctx))
            .collect::<Result<Vec<_>>>()?;
        let filter_expr = filter_expr
            .iter()
            .map(|filter| {
                Ok(protobuf::MaybeFilter {
                    expr: filter
                        .as_ref()
                        .map(|expr| ctx.encode_expr(expr))
                        .transpose()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // Match by name because the protobuf and execution enums use different
        // discriminants, so a numeric cast would corrupt the wire format.
        let mode = match mode {
            AggregateMode::Partial => protobuf::AggregateMode::Partial,
            AggregateMode::Final => protobuf::AggregateMode::Final,
            AggregateMode::FinalPartitioned => protobuf::AggregateMode::FinalPartitioned,
            AggregateMode::Single => protobuf::AggregateMode::Single,
            AggregateMode::SinglePartitioned => {
                protobuf::AggregateMode::SinglePartitioned
            }
            AggregateMode::PartialReduce => protobuf::AggregateMode::PartialReduce,
        };
        let limit = limit_options.map(|options| protobuf::AggLimit {
            limit: options.limit() as u64,
            descending: options.descending(),
        });
        // Only the shared `filter` expr is on the wire; the accumulator bounds
        // in `AggrDynFilter` are runtime state repopulated during execution.
        let dynamic_filter = match dynamic_filter {
            Some(dynamic_filter) => {
                let expr: Arc<dyn PhysicalExpr> =
                    Arc::clone(&dynamic_filter.filter) as Arc<dyn PhysicalExpr>;
                Some(ctx.encode_expr(&expr)?)
            }
            None => None,
        };

        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Aggregate(Box::new(
                    protobuf::AggregateExecNode {
                        group_expr,
                        group_expr_name,
                        aggr_expr,
                        filter_expr,
                        aggr_expr_name,
                        mode: mode as i32,
                        input: Some(Box::new(input)),
                        input_schema: Some(input_schema.as_ref().try_into()?),
                        null_expr,
                        groups,
                        limit,
                        has_grouping_set: group_by.has_grouping_set(),
                        dynamic_filter,
                        schema: Some(self.schema.as_ref().try_into()?),
                    },
                )),
            ),
        }))
    }
}

/// Keep this marker byte-identical to the copy used by the deprecated
/// aggregate serializer in `datafusion-proto` until that path is removed.
#[cfg(feature = "proto")]
const HUMAN_DISPLAY_ALIAS_PREFIX: &str = "\u{1f}datafusion_human_display_alias_v1:";

#[cfg(feature = "proto")]
fn encode_human_display_alias(human_display: &str, alias: &str) -> String {
    format!(
        "{HUMAN_DISPLAY_ALIAS_PREFIX}{}:{alias}{human_display}",
        alias.len()
    )
}

#[cfg(feature = "proto")]
fn split_human_display_alias<'a>(
    human_display: &'a str,
    name: &'a str,
) -> (&'a str, Option<&'a str>) {
    if let Some(encoded) = human_display.strip_prefix(HUMAN_DISPLAY_ALIAS_PREFIX)
        && let Some((alias_len, encoded)) = encoded.split_once(':')
        && let Ok(alias_len) = alias_len.parse::<usize>()
        && let Some(alias) = encoded.get(..alias_len)
        && let Some(human_display) = encoded.get(alias_len..)
        && alias == name
        && !human_display.is_empty()
    {
        return (human_display, Some(alias));
    }

    (human_display, None)
}

#[cfg(feature = "proto")]
fn encode_aggregate_expr(
    aggr_expr: &Arc<AggregateFunctionExpr>,
    ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
) -> Result<datafusion_proto_models::protobuf::PhysicalExprNode> {
    use datafusion_proto_models::protobuf;

    let expressions = aggr_expr.expressions();
    let expr = ctx.encode_expressions(expressions.iter())?;
    let ordering_req =
        datafusion_physical_expr_common::sort_expr::sort_exprs_try_to_proto(
            aggr_expr.order_bys(),
            &ctx.expr_ctx(),
        )?;
    let name = aggr_expr.fun().name().to_string();
    // The context already applies `(!buf.is_empty()).then_some(buf)`.
    let fun_definition = ctx.encode_udaf(aggr_expr.fun())?;
    let human_display = match (aggr_expr.human_display(), aggr_expr.human_display_alias())
    {
        (Some(display), Some(alias)) => encode_human_display_alias(display, alias),
        (Some(display), None) => display.to_string(),
        (None, _) => String::new(),
    };

    Ok(protobuf::PhysicalExprNode {
        expr_id: None,
        expr_type: Some(protobuf::physical_expr_node::ExprType::AggregateExpr(
            protobuf::PhysicalAggregateExprNode {
                aggregate_function: Some(
                    protobuf::physical_aggregate_expr_node::AggregateFunction::UserDefinedAggrFunction(name),
                ),
                expr,
                ordering_req,
                distinct: aggr_expr.is_distinct(),
                ignore_nulls: aggr_expr.ignore_nulls(),
                fun_definition,
                human_display,
                is_reversed: aggr_expr.is_reversed(),
            },
        )),
    })
}

#[cfg(feature = "proto")]
impl AggregateExec {
    /// Reconstruct an [`AggregateExec`] from its protobuf representation.
    ///
    /// Grouping expressions are decoded against the child schema. Aggregate
    /// arguments, ordering, filters, and the dynamic filter are decoded against
    /// the aggregate input schema carried in the protobuf node.
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_common::utils::usize_from_wire;
        use datafusion_physical_expr::aggregate::AggregateExprBuilder;
        use datafusion_proto_models::protobuf;
        use protobuf::physical_aggregate_expr_node::AggregateFunction;
        use protobuf::physical_expr_node::ExprType;

        let hash_agg = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Aggregate,
            "AggregateExec",
        );
        // Exhaustive destructure: a new field on `AggregateExecNode` is a
        // compile error here rather than a silently ignored wire field.
        let protobuf::AggregateExecNode {
            group_expr,
            aggr_expr,
            mode,
            input,
            group_expr_name,
            aggr_expr_name,
            input_schema,
            null_expr,
            groups,
            filter_expr,
            limit,
            has_grouping_set,
            dynamic_filter,
            schema,
        } = hash_agg.as_ref();

        let input =
            ctx.decode_required_child(input.as_deref(), "AggregateExec", "input")?;
        // Match by name because the protobuf and execution enums use different
        // discriminants, so a numeric cast would corrupt the wire format.
        let mode = protobuf::AggregateMode::try_from(*mode).map_err(|_| {
            datafusion_common::internal_datafusion_err!(
                "Received an AggregateNode message with unknown AggregateMode {mode}"
            )
        })?;
        let mode = match mode {
            protobuf::AggregateMode::Partial => AggregateMode::Partial,
            protobuf::AggregateMode::Final => AggregateMode::Final,
            protobuf::AggregateMode::FinalPartitioned => AggregateMode::FinalPartitioned,
            protobuf::AggregateMode::Single => AggregateMode::Single,
            protobuf::AggregateMode::SinglePartitioned => {
                AggregateMode::SinglePartitioned
            }
            protobuf::AggregateMode::PartialReduce => AggregateMode::PartialReduce,
        };
        let num_expr = group_expr.len();
        // Grouping expressions refer to the child plan's output schema.
        let child_schema = input.schema();
        let group_expr = group_expr
            .iter()
            .zip(group_expr_name.iter())
            .map(|(expr, name)| {
                Ok((
                    ctx.decode_expr(expr, child_schema.as_ref())?,
                    name.to_string(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let null_expr = null_expr
            .iter()
            .zip(group_expr_name.iter())
            .map(|(expr, name)| {
                Ok((
                    ctx.decode_expr(expr, child_schema.as_ref())?,
                    name.to_string(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let groups = if groups.is_empty() {
            vec![]
        } else {
            groups
                .chunks(num_expr)
                .map(|group| group.to_vec())
                .collect()
        };
        // Aggregate arguments, ordering, filters, and dynamic filters refer to
        // the aggregate input schema carried in the protobuf node.
        let input_schema = input_schema.as_ref().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!(
                "input_schema in AggregateNode is missing."
            )
        })?;
        let input_schema: SchemaRef = SchemaRef::new(input_schema.try_into()?);
        let filter_expr = filter_expr
            .iter()
            .map(|filter| {
                filter
                    .expr
                    .as_ref()
                    .map(|expr| ctx.decode_expr(expr, input_schema.as_ref()))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let aggr_expr = aggr_expr
            .iter()
            .zip(aggr_expr_name.iter())
            .map(|(expr, name)| {
                let expr_type = expr.expr_type.as_ref().ok_or_else(|| {
                    datafusion_common::internal_datafusion_err!(
                        "Unexpected empty aggregate physical expression"
                    )
                })?;
                let ExprType::AggregateExpr(aggregate) = expr_type else {
                    return internal_err!(
                        "Invalid aggregate expression for AggregateExec"
                    );
                };
                let args = aggregate
                    .expr
                    .iter()
                    .map(|expr| ctx.decode_expr(expr, input_schema.as_ref()))
                    .collect::<Result<Vec<_>>>()?;
                let order_by =
                    datafusion_physical_expr_common::sort_expr::sort_exprs_try_from_proto(
                        &aggregate.ordering_req,
                        &ctx.expr_ctx(input_schema.as_ref()),
                    )?;
                let Some(AggregateFunction::UserDefinedAggrFunction(udaf_name)) =
                    aggregate.aggregate_function.as_ref()
                else {
                    return internal_err!(
                        "Invalid AggregateExpr, missing aggregate_function"
                    );
                };
                // The context owns the payload-to-codec and
                // registry-to-codec fallback order.
                let udaf =
                    ctx.decode_udaf(udaf_name, aggregate.fun_definition.as_deref())?;
                let (human_display, human_display_alias) =
                    split_human_display_alias(&aggregate.human_display, name);
                let builder = AggregateExprBuilder::new(udaf, args)
                    .schema(Arc::clone(&input_schema))
                    .alias(name)
                    .with_ignore_nulls(aggregate.ignore_nulls)
                    .with_distinct(aggregate.distinct)
                    .order_by(order_by)
                    .with_reversed(aggregate.is_reversed)
                    .human_display(human_display);
                let builder = if let Some(alias) = human_display_alias {
                    builder.human_display_alias(alias)
                } else {
                    builder
                };
                builder.build().map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let group_by =
            PhysicalGroupBy::new(group_expr, null_expr, groups, *has_grouping_set);
        let aggregate = if let Some(schema) = schema {
            let schema = SchemaRef::new(schema.try_into()?);
            AggregateExec::try_new_with_schema(
                mode,
                group_by,
                aggr_expr,
                filter_expr,
                input,
                Arc::clone(&input_schema),
                schema,
            )
        } else {
            AggregateExec::try_new(
                mode,
                group_by,
                aggr_expr,
                filter_expr,
                input,
                Arc::clone(&input_schema),
            )
        }?;
        let aggregate = if let Some(limit) = limit {
            let fetch = usize_from_wire(limit.limit, "AggregateExec", "limit")?;
            let options = match limit.descending {
                Some(descending) => LimitOptions::new_with_order(fetch, descending),
                None => LimitOptions::new(fetch),
            };
            aggregate
                .restore_limit_options(Some(options))
                .ok_or_else(|| {
                    datafusion_common::internal_datafusion_err!(
                        "Invalid DISTINCT or TopK aggregate limit configuration"
                    )
                })?
        } else {
            aggregate
        };
        let aggregate = if let Some(dynamic_filter) = dynamic_filter {
            let dynamic_filter =
                ctx.decode_expr(dynamic_filter, input_schema.as_ref())?;
            let dynamic_filter = (dynamic_filter
                as Arc<dyn std::any::Any + Send + Sync>)
                .downcast::<DynamicFilterPhysicalExpr>()
                .map_err(|_| {
                    datafusion_common::internal_datafusion_err!(
                        "AggregateExec dynamic_filter did not decode to a DynamicFilterPhysicalExpr"
                    )
                })?;
            aggregate.set_dynamic_filter(dynamic_filter)?
        } else {
            let mut aggregate = aggregate;
            aggregate.dynamic_filter = None;
            aggregate
        };

        Ok(Arc::new(aggregate))
    }
}

/// Estimated groups of a plain `GROUP BY` with final output.
#[derive(Debug, Clone, Copy)]
struct FinalGroupCount {
    groups: usize,
    /// Whether a key without NDV uses its range, which only bounds the groups
    /// from above.
    upper_bound_only: bool,
}

/// Number of integers from `min_value` to `max_value` of `stats`, inclusive.
/// Returns `None` if a bound is missing or NULL, if the bounds are not
/// integers, or if the bounds are not in order.
fn integer_range_size(stats: &ColumnStatistics) -> Option<usize> {
    let (Some(min), Some(max)) =
        (stats.min_value.get_value(), stats.max_value.get_value())
    else {
        return None;
    };
    if min.is_null() || max.is_null() || !min.data_type().is_integer() {
        return None;
    }
    let size = Interval::try_new(min.clone(), max.clone())
        .ok()?
        .cardinality()?;
    usize::try_from(size).ok()
}

fn group_key_type_with_large_offsets(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Utf8 => Some(DataType::LargeUtf8),
        DataType::Binary => Some(DataType::LargeBinary),
        _ => None,
    }
}

fn group_schema_with_large_offsets(
    schema: &SchemaRef,
    num_group_columns: usize,
) -> SchemaRef {
    if !schema
        .fields()
        .iter()
        .take(num_group_columns)
        .any(|field| group_key_type_with_large_offsets(field.data_type()).is_some())
    {
        return Arc::clone(schema);
    }

    let fields = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if index < num_group_columns
                && let Some(data_type) =
                    group_key_type_with_large_offsets(field.data_type())
            {
                Arc::new(field.as_ref().clone().with_data_type(data_type))
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn group_key_types_differ(batch: &RecordBatch, schema: &Schema) -> bool {
    batch
        .columns()
        .iter()
        .zip(schema.fields())
        .any(|(column, field)| column.data_type() != field.data_type())
}

// A row limit alone does not keep key data within the 32-bit offset limit.
fn output_batch_rows(
    batch: &RecordBatch,
    schema: &Schema,
    offset: usize,
    batch_size: usize,
) -> usize {
    let max_rows = batch_size.min(batch.num_rows() - offset);
    let rows = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .filter(|(column, field)| column.data_type() != field.data_type())
        .filter_map(|(column, _)| match column.data_type() {
            DataType::LargeUtf8 => Some(column.as_string::<i64>().value_offsets()),
            DataType::LargeBinary => Some(column.as_binary::<i64>().value_offsets()),
            _ => None,
        })
        .map(|offsets| {
            let offsets = &offsets[offset..=offset + max_rows];
            if offsets[max_rows] - offsets[0] <= i64::from(i32::MAX) {
                max_rows
            } else {
                let limit = offsets[0] + i64::from(i32::MAX);
                offsets[1..].partition_point(|end| *end <= limit)
            }
        })
        .min()
        .unwrap_or(max_rows);
    // Select at least one row so conversion can report an invalid key.
    rows.max(1).min(max_rows)
}

// The result shares the value buffer, so it keeps that buffer in memory.
fn with_32_bit_offsets<T, U>(array: &GenericByteArray<T>) -> Result<GenericByteArray<U>>
where
    T: ByteArrayType<Offset = i64>,
    U: ByteArrayType<Offset = i32, Native = T::Native>,
{
    let offsets = array.value_offsets();
    let start = offsets[0];
    let num_bytes = offsets[offsets.len() - 1] - start;
    if num_bytes > i64::from(i32::MAX) {
        return internal_err!(
            "Group keys of {num_bytes} bytes do not fit 32-bit offsets"
        );
    }
    // A slice can start beyond the 32-bit limit. Its new offsets must start at zero.
    let offsets = offsets
        .iter()
        .map(|offset| (offset - start) as i32)
        .collect::<ScalarBuffer<_>>();
    let values = array
        .values()
        .slice_with_length(start as usize, num_bytes as usize);
    // SAFETY: the checked length fits i32. Subtraction preserves the offset order
    // and value boundaries. The value bytes and null flags do not change.
    Ok(unsafe {
        GenericByteArray::new_unchecked(
            OffsetBuffer::new_unchecked(offsets),
            values,
            array.nulls().cloned(),
        )
    })
}

// `batch` must fit the 32-bit offsets of `schema`: see `output_batch_rows`.
fn restore_group_key_types(
    batch: RecordBatch,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    if !group_key_types_differ(&batch, schema) {
        return Ok(batch);
    }

    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field)| {
            if array.data_type() == field.data_type() {
                Ok(Arc::clone(array))
            } else {
                match (array.data_type(), field.data_type()) {
                    (DataType::LargeUtf8, DataType::Utf8) => {
                        let keys = array.as_string::<i64>();
                        Ok(Arc::new(with_32_bit_offsets::<_, Utf8Type>(keys)?) as _)
                    }
                    (DataType::LargeBinary, DataType::Binary) => {
                        let keys = array.as_binary::<i64>();
                        Ok(Arc::new(with_32_bit_offsets::<_, BinaryType>(keys)?) as _)
                    }
                    (stored_type, output_type) => internal_err!(
                        "Group keys of type {stored_type} cannot have the output type {output_type}"
                    ),
                }
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

fn restore_group_key_stream(
    mut input: SendableRecordBatchStream,
    batch_size: usize,
) -> SendableRecordBatchStream {
    let schema = input.schema();
    if !schema
        .fields()
        .iter()
        .any(|field| group_key_type_with_large_offsets(field.data_type()).is_some())
    {
        return input;
    }

    let output_schema = Arc::clone(&schema);
    let stream = async_try_stream(move |mut emitter| async move {
        while let Some(batch) = input.next().await.transpose()? {
            if !group_key_types_differ(&batch, &schema) {
                emitter.emit(batch).await;
                continue;
            }
            // When memory is not sufficient, the input can return all groups at once.
            // Divide the batch before conversion to limit the bytes in each column.
            let mut offset = 0;
            loop {
                let rows = output_batch_rows(&batch, &schema, offset, batch_size);
                emitter
                    .emit(restore_group_key_types(batch.slice(offset, rows), &schema)?)
                    .await;
                offset += rows;
                if offset >= batch.num_rows() {
                    break;
                }
            }
        }
        Ok(())
    });
    Box::pin(crate::stream::RecordBatchStreamAdapter::new(
        output_schema,
        stream,
    ))
}

/// Creates the output schema for an [`AggregateExec`] containing the group by columns followed
/// by the aggregate columns.
fn create_schema(
    input_schema: &Schema,
    group_by: &PhysicalGroupBy,
    aggr_expr: &[Arc<AggregateFunctionExpr>],
    mode: AggregateMode,
) -> Result<Schema> {
    let mut fields = Vec::with_capacity(group_by.num_output_exprs() + aggr_expr.len());
    fields.extend(group_by.output_fields(input_schema)?);

    match mode.output_mode() {
        AggregateOutputMode::Final => {
            // in final mode, the field with the final result of the accumulator
            for expr in aggr_expr {
                fields.push(expr.field())
            }
        }
        AggregateOutputMode::Partial => {
            // in partial mode, the fields of the accumulator's state
            for expr in aggr_expr {
                fields.extend(expr.state_fields()?.iter().cloned());
            }
        }
    }

    Ok(Schema::new_with_metadata(
        fields,
        input_schema.metadata().clone(),
    ))
}

/// Determines the lexical ordering requirement for an aggregate expression.
///
/// # Parameters
///
/// - `aggr_expr`: A reference to an `AggregateFunctionExpr` representing the
///   aggregate expression.
/// - `group_by`: A reference to a `PhysicalGroupBy` instance representing the
///   physical GROUP BY expression.
/// - `agg_mode`: A reference to an `AggregateMode` instance representing the
///   mode of aggregation.
/// - `include_soft_requirement`: When `false`, only hard requirements are
///   considered, as indicated by [`AggregateFunctionExpr::order_sensitivity`]
///   returning [`AggregateOrderSensitivity::HardRequirement`].
///   Otherwise, also soft requirements ([`AggregateOrderSensitivity::SoftRequirement`])
///   are considered.
///
/// # Returns
///
/// A `LexOrdering` instance indicating the lexical ordering requirement for
/// the aggregate expression.
fn get_aggregate_expr_req(
    aggr_expr: &AggregateFunctionExpr,
    group_by: &PhysicalGroupBy,
    agg_mode: &AggregateMode,
    include_soft_requirement: bool,
) -> Option<LexOrdering> {
    // If the aggregation is performing a "second stage" calculation,
    // then ignore the ordering requirement. Ordering requirement applies
    // only to the aggregation input data.
    if agg_mode.input_mode() == AggregateInputMode::Partial {
        return None;
    }

    match aggr_expr.order_sensitivity() {
        AggregateOrderSensitivity::Insensitive => return None,
        AggregateOrderSensitivity::HardRequirement => {}
        AggregateOrderSensitivity::SoftRequirement => {
            if !include_soft_requirement {
                return None;
            }
        }
        AggregateOrderSensitivity::Beneficial => return None,
    }

    let mut sort_exprs = aggr_expr.order_bys().to_vec();
    // In non-first stage modes, we accumulate data (using `merge_batch`) from
    // different partitions (i.e. merge partial results). During this merge, we
    // consider the ordering of each partial result. Hence, we do not need to
    // use the ordering requirement in such modes as long as partial results are
    // generated with the correct ordering.
    if group_by.is_single() {
        // Remove all orderings that occur in the group by. These requirements
        // will definitely be satisfied -- Each group by expression will have
        // distinct values per group, hence all requirements are satisfied.
        let physical_exprs = group_by.input_exprs();
        sort_exprs.retain(|sort_expr| {
            !physical_exprs_contains(&physical_exprs, &sort_expr.expr)
        });
    }
    LexOrdering::new(sort_exprs)
}

/// Concatenates the given slices.
pub fn concat_slices<T: Clone>(lhs: &[T], rhs: &[T]) -> Vec<T> {
    [lhs, rhs].concat()
}

// Determines if the candidate ordering is finer than the current ordering.
// Returns `None` if they are incomparable, `Some(true)` if there is no current
// ordering or candidate ordering is finer, and `Some(false)` otherwise.
fn determine_finer(
    current: Option<&LexOrdering>,
    candidate: &LexOrdering,
) -> Option<bool> {
    if let Some(ordering) = current {
        candidate.partial_cmp(ordering).map(|cmp| cmp.is_gt())
    } else {
        Some(true)
    }
}

/// Gets the common requirement that satisfies all the aggregate expressions.
/// When possible, chooses the requirement that is already satisfied by the
/// equivalence properties.
///
/// # Parameters
///
/// - `aggr_exprs`: A slice of `AggregateFunctionExpr` containing all the
///   aggregate expressions.
/// - `group_by`: A reference to a `PhysicalGroupBy` instance representing the
///   physical GROUP BY expression.
/// - `eq_properties`: A reference to an `EquivalenceProperties` instance
///   representing equivalence properties for ordering.
/// - `agg_mode`: A reference to an `AggregateMode` instance representing the
///   mode of aggregation.
///
/// # Returns
///
/// A `Result<Vec<PhysicalSortRequirement>>` instance, which is the requirement
/// that satisfies all the aggregate requirements. Returns an error in case of
/// conflicting requirements.
pub fn get_finer_aggregate_exprs_requirement(
    aggr_exprs: &mut [Arc<AggregateFunctionExpr>],
    group_by: &PhysicalGroupBy,
    eq_properties: &EquivalenceProperties,
    agg_mode: &AggregateMode,
) -> Result<Vec<PhysicalSortRequirement>> {
    let mut requirement = None;

    // First try and find a match for all hard and soft requirements.
    // If a match can't be found, try a second time just matching hard
    // requirements.
    for include_soft_requirement in [false, true] {
        for aggr_expr in aggr_exprs.iter_mut() {
            let Some(aggr_req) = get_aggregate_expr_req(
                aggr_expr,
                group_by,
                agg_mode,
                include_soft_requirement,
            )
            .and_then(|o| eq_properties.normalize_sort_exprs(o)) else {
                // There is no aggregate ordering requirement, or it is trivially
                // satisfied -- we can skip this expression.
                continue;
            };
            // If the common requirement is finer than the current expression's,
            // we can skip this expression. If the latter is finer than the former,
            // adopt it if it is satisfied by the equivalence properties. Otherwise,
            // defer the analysis to the reverse expression.
            let forward_finer = determine_finer(requirement.as_ref(), &aggr_req);
            if let Some(finer) = forward_finer {
                if !finer {
                    continue;
                } else if eq_properties.ordering_satisfy(aggr_req.clone())? {
                    requirement = Some(aggr_req);
                    continue;
                }
            }
            if let Some(reverse_aggr_expr) = aggr_expr.reverse_expr() {
                let Some(rev_aggr_req) = get_aggregate_expr_req(
                    &reverse_aggr_expr,
                    group_by,
                    agg_mode,
                    include_soft_requirement,
                )
                .and_then(|o| eq_properties.normalize_sort_exprs(o)) else {
                    // The reverse requirement is trivially satisfied -- just reverse
                    // the expression and continue with the next one:
                    *aggr_expr = Arc::new(reverse_aggr_expr);
                    continue;
                };
                // If the common requirement is finer than the reverse expression's,
                // just reverse it and continue the loop with the next aggregate
                // expression. If the latter is finer than the former, adopt it if
                // it is satisfied by the equivalence properties. Otherwise, adopt
                // the forward expression.
                if let Some(finer) = determine_finer(requirement.as_ref(), &rev_aggr_req)
                {
                    if !finer {
                        *aggr_expr = Arc::new(reverse_aggr_expr);
                    } else if eq_properties.ordering_satisfy(rev_aggr_req.clone())? {
                        *aggr_expr = Arc::new(reverse_aggr_expr);
                        requirement = Some(rev_aggr_req);
                    } else {
                        requirement = Some(aggr_req);
                    }
                } else if forward_finer.is_some() {
                    requirement = Some(aggr_req);
                } else {
                    // Neither the existing requirement nor the current aggregate
                    // requirement satisfy the other (forward or reverse), this
                    // means they are conflicting. This is a problem only for hard
                    // requirements. Unsatisfied soft requirements can be ignored.
                    if !include_soft_requirement {
                        return not_impl_err!(
                            "Conflicting ordering requirements in aggregate functions is not supported"
                        );
                    }
                }
            }
        }
    }

    Ok(requirement.map_or_else(Vec::new, |o| o.into_iter().map(Into::into).collect()))
}

/// Returns physical expressions for arguments to evaluate against a batch.
///
/// The expressions are different depending on `mode`:
/// * Partial: AggregateFunctionExpr::expressions
/// * Final: columns of `AggregateFunctionExpr::state_fields()`
pub fn aggregate_expressions(
    aggr_expr: &[Arc<AggregateFunctionExpr>],
    mode: &AggregateMode,
    col_idx_base: usize,
) -> Result<Vec<Vec<Arc<dyn PhysicalExpr>>>> {
    match mode.input_mode() {
        AggregateInputMode::Raw => Ok(aggr_expr
            .iter()
            .map(|agg| {
                let mut result = agg.expressions();
                // Append ordering requirements to expressions' results. This
                // way order sensitive aggregators can satisfy requirement
                // themselves.
                result.extend(agg.order_bys().iter().map(|item| Arc::clone(&item.expr)));
                result
            })
            .collect()),
        AggregateInputMode::Partial => {
            // In merge mode, we build the merge expressions of the aggregation.
            let mut col_idx_base = col_idx_base;
            aggr_expr
                .iter()
                .map(|agg| {
                    let exprs = merge_expressions(col_idx_base, agg)?;
                    col_idx_base += exprs.len();
                    Ok(exprs)
                })
                .collect()
        }
    }
}

/// uses `state_fields` to build a vec of physical column expressions required to merge the
/// AggregateFunctionExpr' accumulator's state.
///
/// `index_base` is the starting physical column index for the next expanded state field.
fn merge_expressions(
    index_base: usize,
    expr: &AggregateFunctionExpr,
) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
    expr.state_fields().map(|fields| {
        fields
            .iter()
            .enumerate()
            .map(|(idx, f)| Arc::new(Column::new(f.name(), index_base + idx)) as _)
            .collect()
    })
}

pub type AccumulatorItem = Box<dyn Accumulator>;

#[deprecated(
    since = "57.0.0",
    note = "No longer used by DataFusion. Call `AggregateFunctionExpr::create_accumulator` for each expression instead"
)]
pub fn create_accumulators(
    aggr_expr: &[Arc<AggregateFunctionExpr>],
) -> Result<Vec<AccumulatorItem>> {
    aggr_expr
        .iter()
        .map(|expr| expr.create_accumulator())
        .collect()
}

pub(crate) fn create_accumulators_with_metrics(
    aggr_expr: &[Arc<AggregateFunctionExpr>],
    aggregate_metrics: &[Arc<dyn AggregateMetrics>],
) -> Result<Vec<AccumulatorItem>> {
    debug_assert_eq!(aggr_expr.len(), aggregate_metrics.len());
    aggr_expr
        .iter()
        .zip(aggregate_metrics)
        .map(|(expr, metrics)| expr.create_accumulator_with_metrics(Arc::clone(metrics)))
        .collect()
}

/// returns a vector of ArrayRefs, where each entry corresponds to either the
/// final value (mode = Final, FinalPartitioned and Single) or states (mode = Partial)
#[deprecated(
    since = "57.0.0",
    note = "No longer used by DataFusion. Call `Accumulator::evaluate` or `Accumulator::state` for each accumulator instead"
)]
pub fn finalize_aggregation(
    accumulators: &mut [AccumulatorItem],
    mode: &AggregateMode,
) -> Result<Vec<ArrayRef>> {
    match mode.output_mode() {
        AggregateOutputMode::Final => {
            // Merge the state to the final value
            accumulators
                .iter_mut()
                .map(|accumulator| accumulator.evaluate().and_then(|v| v.to_array()))
                .collect()
        }
        AggregateOutputMode::Partial => {
            // Build the vector of states
            accumulators
                .iter_mut()
                .map(|accumulator| {
                    accumulator.state().and_then(|e| {
                        e.iter()
                            .map(|v| v.to_array())
                            .collect::<Result<Vec<ArrayRef>>>()
                    })
                })
                .flatten_ok()
                .collect()
        }
    }
}

/// Evaluates groups of expressions against a record batch.
#[deprecated(
    since = "57.0.0",
    note = "No longer used by DataFusion. Call `evaluate_expressions_to_arrays` for each group of expressions instead"
)]
pub fn evaluate_many(
    expr: &[Vec<Arc<dyn PhysicalExpr>>],
    batch: &RecordBatch,
) -> Result<Vec<Vec<ArrayRef>>> {
    expr.iter()
        .map(|expr| evaluate_expressions_to_arrays(expr, batch))
        .collect()
}

/// Builds the internal `__grouping_id` array for a single grouping set.
///
/// The returned array packs two values into a single integer:
///
/// - Low `n` bits (positions 0 .. n-1): the semantic bitmask.  A `1` bit
///   at position `i` means that the `i`-th grouping column (counting from the
///   least significant bit, i.e. the *last* column in the `group` slice) is
///   `NULL` for this grouping set.
/// - High bits (positions n and above): the duplicate `ordinal`, which
///   distinguishes multiple occurrences of the same grouping-set pattern.  The
///   ordinal is `0` for the first occurrence, `1` for the second, and so on.
///
/// The integer type is chosen to be the smallest `UInt8 / UInt16 / UInt32 /
/// UInt64` that can represent both parts.  It matches the type returned by
/// [`Aggregate::grouping_id_type`].
pub(crate) fn group_id_array(
    group: &[bool],
    ordinal: usize,
    max_ordinal: usize,
    num_rows: usize,
) -> Result<ArrayRef> {
    let n = group.len();
    if n > 64 {
        return not_impl_err!(
            "Grouping sets with more than 64 columns are not supported"
        );
    }
    let ordinal_bits = usize::BITS as usize - max_ordinal.leading_zeros() as usize;
    let total_bits = n + ordinal_bits;
    if total_bits > 64 {
        return not_impl_err!(
            "Grouping sets with {n} columns and a maximum duplicate ordinal of \
             {max_ordinal} require {total_bits} bits, which exceeds 64"
        );
    }
    let semantic_id = group
        .iter()
        .fold(0u64, |acc, &is_null| (acc << 1) | u64::from(is_null));
    // A zero ordinal needs no high bits. Avoid shifting it by 64 when all
    // UInt64 bits belong to the semantic mask.
    let full_id = if ordinal == 0 {
        semantic_id
    } else {
        semantic_id | ((ordinal as u64) << n)
    };
    if total_bits <= 8 {
        Ok(Arc::new(UInt8Array::from(vec![full_id as u8; num_rows])))
    } else if total_bits <= 16 {
        Ok(Arc::new(UInt16Array::from(vec![full_id as u16; num_rows])))
    } else if total_bits <= 32 {
        Ok(Arc::new(UInt32Array::from(vec![full_id as u32; num_rows])))
    } else {
        Ok(Arc::new(UInt64Array::from(vec![full_id; num_rows])))
    }
}

/// Returns the highest duplicate ordinal across all grouping sets.
///
/// At the call-site, the ordinal is the 0-based index assigned to each
/// occurrence of a repeated grouping-set pattern: the first occurrence gets
/// ordinal 0, the second gets 1, and so on.  If the same `Vec<bool>` appears
/// three times the ordinals are 0, 1, 2 and this function returns 2.
/// Returns 0 when no grouping set is duplicated.
pub(crate) fn max_duplicate_ordinal(groups: &[Vec<bool>]) -> usize {
    let mut counts: HashMap<&[bool], usize> = HashMap::with_capacity(groups.len());
    for group in groups {
        *counts.entry(group).or_insert(0) += 1;
    }
    counts.into_values().max().unwrap_or(0).saturating_sub(1)
}

/// Evaluate a group by expression against a `RecordBatch`
///
/// Arguments:
/// - `group_by`: the expression to evaluate
/// - `batch`: the `RecordBatch` to evaluate against
///
/// Returns: A Vec of Vecs of Array of results
/// The outer Vec appears to be for grouping sets
/// The inner Vec contains the results per expression
/// The inner-inner Array contains the results per row
///
/// For example, for `GROUP BY GROUPING SETS ((a, b), (a))` with input:
///
/// ```text
/// a  b
/// 1  1
/// 1  2
/// 2  1
/// ```
///
/// The output is:
///
/// ```text
/// [
///   [
///     a:           [1, 1, 2]
///     b:           [1, 2, 1]
///     grouping_id: [0, 0, 0]
///   ],
///   [
///     a:           [1, 1, 2]
///     b:           [NULL, NULL, NULL]
///     grouping_id: [1, 1, 1]
///   ]
/// ]
/// ```
pub fn evaluate_group_by(
    group_by: &PhysicalGroupBy,
    batch: &RecordBatch,
) -> Result<Vec<Vec<ArrayRef>>> {
    let max_ordinal = max_duplicate_ordinal(&group_by.groups);
    let mut ordinal_per_pattern: HashMap<&[bool], usize> =
        HashMap::with_capacity(group_by.groups.len());
    let exprs = evaluate_expressions_to_arrays(
        group_by.expr.iter().map(|(expr, _)| expr),
        batch,
    )?;
    let null_exprs = evaluate_expressions_to_arrays(
        group_by.null_expr.iter().map(|(expr, _)| expr),
        batch,
    )?;

    group_by
        .groups
        .iter()
        .map(|group| {
            let ordinal = ordinal_per_pattern.entry(group).or_insert(0);
            let current_ordinal = *ordinal;
            *ordinal += 1;

            let mut group_values = Vec::with_capacity(group_by.num_group_exprs());
            group_values.extend(group.iter().enumerate().map(|(idx, is_null)| {
                if *is_null {
                    Arc::clone(&null_exprs[idx])
                } else {
                    Arc::clone(&exprs[idx])
                }
            }));
            if !group_by.is_single() {
                group_values.push(group_id_array(
                    group,
                    current_ordinal,
                    max_ordinal,
                    batch.num_rows(),
                )?);
            }
            Ok(group_values)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::mem::size_of;
    use std::task::{Context, Poll};

    use super::*;
    use crate::RecordBatchStream;
    use crate::coalesce_partitions::CoalescePartitionsExec;
    use crate::common;
    use crate::common::collect;
    use crate::empty::EmptyExec;
    use crate::execution_plan::Boundedness;
    use crate::expressions::col;
    use crate::filter::FilterExecBuilder;
    use crate::metrics::MetricValue;
    use crate::statistics::{StatisticsArgs, StatisticsContext};
    use crate::test::TestMemoryExec;
    use crate::test::assert_is_pending;
    use crate::test::exec::{
        BarrierExec, BlockingExec, PanicExec, StatisticsExec,
        assert_strong_count_converges_to_zero,
    };

    use arrow::array::AsArray;
    use arrow::array::{
        BooleanArray, DictionaryArray, Float32Array, Float64Array, Int32Array,
        Int64Array, NullArray, StringArray, StructArray, UInt32Array, UInt64Array,
    };
    use arrow::compute::{SortOptions, concat_batches};
    use arrow::datatypes::{Float64Type, Int32Type, Int64Type, TimeUnit, UInt32Type};
    use datafusion_common::test_util::{batches_to_sort_string, batches_to_string};
    use datafusion_common::{DataFusionError, assert_contains, internal_err};
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::{
        FairSpillPool, MemoryPool, PeakRecordingPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Operator,
        Signature, Volatility,
    };
    use datafusion_functions::datetime::date_bin;
    use datafusion_functions_aggregate::approx_percentile_cont::approx_percentile_cont_udaf;
    use datafusion_functions_aggregate::array_agg::array_agg_udaf;
    use datafusion_functions_aggregate::average::avg_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::first_last::{first_value_udaf, last_value_udaf};
    use datafusion_functions_aggregate::median::median_udaf;
    use datafusion_functions_aggregate::min_max::min_udaf;
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{Literal, NotExpr, binary};
    use datafusion_physical_expr::{Partitioning, PhysicalSortExpr, ScalarFunctionExpr};

    use crate::projection::ProjectionExec;
    use crate::repartition::RepartitionExec;
    use datafusion_physical_expr::projection::ProjectionExpr;
    use futures::{FutureExt, Stream, StreamExt};
    use insta::{allow_duplicates, assert_snapshot};

    #[test]
    fn wide_group_id_64_empty_rows() {
        let array = group_id_array(&[true; 64], 0, 0, 0).unwrap();
        assert_eq!(array.data_type(), &DataType::UInt64);
        assert_eq!(array.len(), 0);
    }

    #[cfg(feature = "proto")]
    #[test]
    fn split_human_display_alias_ignores_mismatched_alias() {
        let encoded = encode_human_display_alias("sum(value)", "revenue");

        assert_eq!(
            split_human_display_alias(&encoded, "other"),
            (encoded.as_str(), None)
        );
    }

    #[cfg(feature = "proto")]
    #[test]
    fn split_human_display_alias_keeps_malformed_prefix_literal() {
        let display = format!("{HUMAN_DISPLAY_ALIAS_PREFIX}not-an-encoding");

        assert_eq!(
            split_human_display_alias(&display, "agg"),
            (display.as_str(), None)
        );
    }

    // Generate a schema which consists of 5 columns (a, b, c, d, e)
    fn create_test_schema() -> Result<SchemaRef> {
        let a = Field::new("a", DataType::Int32, true);
        let b = Field::new("b", DataType::Int32, true);
        let c = Field::new("c", DataType::Int32, true);
        let d = Field::new("d", DataType::Int32, true);
        let e = Field::new("e", DataType::Int32, true);
        let schema = Arc::new(Schema::new(vec![a, b, c, d, e]));

        Ok(schema)
    }

    /// If both group_by and aggr is empty, return error since it's not a valid aggregate
    #[test]
    fn test_try_new_rejects_empty_aggregate() -> Result<()> {
        let schema = create_test_schema()?;
        for group_by in [
            PhysicalGroupBy::default(),
            PhysicalGroupBy::new_single(vec![]),
        ] {
            let err = AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![],
                vec![],
                Arc::new(EmptyExec::new(Arc::clone(&schema))),
                Arc::clone(&schema),
            )
            .unwrap_err();
            assert_contains!(
                err.to_string(),
                "Grouping expressions and aggregate expressions cannot both be empty"
            );
        }
        Ok(())
    }

    /// some mock data to aggregates
    fn some_data() -> (Arc<Schema>, Vec<RecordBatch>) {
        // define a schema.
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));

        // define data.
        (
            Arc::clone(&schema),
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(UInt32Array::from(vec![2, 3, 4, 4])),
                        Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
                    ],
                )
                .unwrap(),
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(UInt32Array::from(vec![2, 3, 3, 4])),
                        Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
                    ],
                )
                .unwrap(),
            ],
        )
    }

    /// Generates some mock data for aggregate tests.
    fn some_data_v2() -> (Arc<Schema>, Vec<RecordBatch>) {
        // Define a schema:
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));

        // Generate data so that first and last value results are at 2nd and
        // 3rd partitions.  With this construction, we guarantee we don't receive
        // the expected result by accident, but merging actually works properly;
        // i.e. it doesn't depend on the data insertion order.
        (
            Arc::clone(&schema),
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(UInt32Array::from(vec![2, 3, 4, 4])),
                        Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
                    ],
                )
                .unwrap(),
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(UInt32Array::from(vec![2, 3, 3, 4])),
                        Arc::new(Float64Array::from(vec![0.0, 1.0, 2.0, 3.0])),
                    ],
                )
                .unwrap(),
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(UInt32Array::from(vec![2, 3, 3, 4])),
                        Arc::new(Float64Array::from(vec![3.0, 4.0, 5.0, 6.0])),
                    ],
                )
                .unwrap(),
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(UInt32Array::from(vec![2, 3, 3, 4])),
                        Arc::new(Float64Array::from(vec![2.0, 3.0, 4.0, 5.0])),
                    ],
                )
                .unwrap(),
            ],
        )
    }

    #[tokio::test]
    async fn grouped_aggregate_reports_distinct_array_agg_submetric() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group", DataType::Int32, false),
            Field::new("value", DataType::UInt32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2, 2])),
                Arc::new(UInt32Array::from(vec![3, 3, 4, 4])),
            ],
        )?;
        let input = Arc::new(TestMemoryExec::try_new(
            &[vec![batch]],
            Arc::clone(&schema),
            None,
        )?);
        let group_by = PhysicalGroupBy::new_single(vec![(
            col("group", &schema)?,
            "group".to_string(),
        )]);
        let aggregate_expr = Arc::new(
            AggregateExprBuilder::new(array_agg_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .distinct()
                .alias("distinct_values")
                .build()?,
        );
        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![aggregate_expr],
            vec![None],
            input,
            schema,
        )?;

        collect(aggregate_exec.execute(0, Arc::new(TaskContext::default()))?).await?;

        let metrics = aggregate_exec.metrics().unwrap();
        let distinct_time = metrics
            .iter()
            .find(|metric| metric.value().name() == "agg_expr_0_internal_distinct_time")
            .expect("internal distinct time metric");
        assert!(distinct_time.value().as_usize() > 0);

        Ok(())
    }

    fn new_spill_ctx(batch_size: usize, max_memory: usize) -> Arc<TaskContext> {
        let session_config = SessionConfig::new().with_batch_size(batch_size);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(max_memory)))
            .build_arc()
            .unwrap();
        let task_ctx = TaskContext::default()
            .with_session_config(session_config)
            .with_runtime(runtime);
        Arc::new(task_ctx)
    }

    fn new_hash_spill_ctx(batch_size: usize, max_memory: usize) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(max_memory)))
            .build_arc()
            .unwrap();
        Arc::new(
            TaskContext::default()
                .with_session_config(hash_session_config(batch_size))
                .with_runtime(runtime),
        )
    }

    fn hash_session_config(batch_size: usize) -> SessionConfig {
        SessionConfig::new().with_batch_size(batch_size)
    }

    fn new_hash_ctx(batch_size: usize) -> Arc<TaskContext> {
        Arc::new(
            TaskContext::default().with_session_config(hash_session_config(batch_size)),
        )
    }

    fn assert_accumulator_phase_times(aggregate: &AggregateExec, phases: &[&str]) {
        let metrics = aggregate.metrics().unwrap();
        for phase in phases {
            let time = metrics
                .sum_by_name(&format!("agg_expr_0_{phase}_time"))
                .unwrap_or_else(|| panic!("aggregate records {phase} time"));
            assert!(time.as_usize() > 0);
        }
    }

    /// Bytes `aggregate`'s stream for partition 0 reserves when it is created,
    /// before any input is polled.
    fn initial_reservation(aggregate: &AggregateExec) -> Result<usize> {
        let task_ctx = new_hash_ctx(1);
        let _stream = aggregate.execute_typed(0, &task_ctx)?;
        Ok(task_ctx.memory_pool().reserved())
    }

    fn new_finite_memory_hash_ctx(
        batch_size: usize,
        max_memory: usize,
    ) -> Result<Arc<TaskContext>> {
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(max_memory, 1.0)
            .build_arc()?;

        Ok(Arc::new(
            TaskContext::default()
                .with_runtime(runtime)
                .with_session_config(hash_session_config(batch_size)),
        ))
    }

    // This high-cardinality memory test would create quadratic collision scratch
    // space; small group-value tests cover forced hash-collision correctness.
    #[cfg(not(feature = "force_hash_collisions"))]
    #[rstest::rstest]
    #[case::final_hash(AggregateMode::Final, false)]
    #[case::single_hash(AggregateMode::Single, false)]
    #[case::ordered_final(AggregateMode::Final, true)]
    #[case::ordered_single(AggregateMode::Single, true)]
    #[tokio::test]
    async fn aggregate_spill_merge_leaves_memory_for_replay(
        #[case] mode: AggregateMode,
        #[case] ordered: bool,
        #[values(false, true)] with_peer: bool,
    ) -> Result<()> {
        use arrow::array::{ListArray, StringArray};
        use arrow::buffer::OffsetBuffer;
        use datafusion_execution::memory_pool::MemoryConsumer;

        const BATCH_SIZE: usize = 8192;
        const KEYS_PER_PREFIX: usize = 25 * BATCH_SIZE;
        const MEMORY_LIMIT: usize = 2 * 1024 * 1024;
        let schema = Arc::new(Schema::new(vec![
            Field::new("prefix", DataType::Int64, false),
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let group_by = PhysicalGroupBy::new_single(vec![
            (col("prefix", &schema)?, "prefix".to_string()),
            (col("key", &schema)?, "key".to_string()),
        ]);
        let aggregates = vec![Arc::new(
            AggregateExprBuilder::new(array_agg_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("values")
                .build()?,
        )];
        let input_schema = if mode == AggregateMode::Single {
            Arc::clone(&schema)
        } else {
            Arc::new(create_schema(
                &schema,
                &group_by,
                &aggregates,
                AggregateMode::Partial,
            )?)
        };
        let mut batches = vec![];
        for prefix in 0..2 {
            // Repeat every key across spill runs. Only the prefix is ordered;
            // the second pass restarts the descending key sequence.
            for value in 1..=2 {
                for start in (0..KEYS_PER_PREFIX).step_by(BATCH_SIZE).rev() {
                    let values: ArrayRef =
                        Arc::new(StringArray::from(vec![
                            format!("{value:08}");
                            BATCH_SIZE
                        ]));
                    // Final takes singleton ARRAY_AGG states rather than raw strings.
                    let values = if mode == AggregateMode::Single {
                        values
                    } else {
                        let DataType::List(field) = input_schema.field(2).data_type()
                        else {
                            unreachable!("ARRAY_AGG state must be a list")
                        };
                        Arc::new(ListArray::new(
                            Arc::clone(field),
                            OffsetBuffer::from_lengths(std::iter::repeat_n(
                                1, BATCH_SIZE,
                            )),
                            values,
                            None,
                        )) as ArrayRef
                    };
                    batches.push(RecordBatch::try_new(
                        Arc::clone(&input_schema),
                        vec![
                            Arc::new(Int64Array::from(vec![prefix; BATCH_SIZE])),
                            Arc::new(Int64Array::from_iter_values(
                                (start..start + BATCH_SIZE).rev().map(|key| key as i64),
                            )),
                            values,
                        ],
                    )?);
                }
            }
        }

        let mut input =
            TestMemoryExec::try_new(&[batches], Arc::clone(&input_schema), None)?;
        if ordered {
            input = input.try_with_sort_information(vec![
                LexOrdering::new([PhysicalSortExpr::new_default(col(
                    "prefix", &schema,
                )?)])
                .unwrap(),
            ])?;
        }
        let aggregate = AggregateExec::try_new(
            mode,
            group_by,
            aggregates,
            vec![None],
            Arc::new(input),
            Arc::clone(&schema),
        )?;
        // Keep the aggregate's allowance at 2 MiB even with a second consumer.
        // Falling back to half the global limit would consume its entire share.
        let pool_limit = MEMORY_LIMIT * if with_peer { 2 } else { 1 };
        let pool = Arc::new(PeakRecordingPool::new(Arc::new(FairSpillPool::new(
            pool_limit,
        ))));
        let memory_pool = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let _peer = with_peer.then(|| {
            MemoryConsumer::new("other spilling operator")
                .with_can_spill(true)
                .register(&memory_pool)
        });
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(hash_session_config(BATCH_SIZE))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(memory_pool)
                        .build_arc()?,
                ),
        );
        let stream = aggregate.execute_typed(0, &context)?;
        match (mode, ordered, &stream) {
            (AggregateMode::Final, false, StreamType::FinalHash(_))
            | (AggregateMode::Single, false, StreamType::SingleHash(_)) => {}
            (AggregateMode::Final, true, StreamType::ClusteredFinalAggregate(_))
            | (AggregateMode::Single, true, StreamType::ClusteredSingleAggregate(_)) => {
                assert_eq!(
                    aggregate.group_clustering_mode(),
                    &GroupClusteringMode::Partial(vec![0])
                );
            }
            _ => panic!("unexpected stream for {mode:?}, ordered={ordered}"),
        }
        let result = collect(stream.into()).await.unwrap_or_else(|error| {
            panic!("{mode:?}, ordered={ordered}, with_peer={with_peer}: {error}")
        });
        let mut seen = HashSet::new();
        for batch in &result {
            assert!(
                batch
                    .columns()
                    .iter()
                    .all(|column| column.null_count() == 0)
            );
            let columns = batch
                .columns()
                .iter()
                .take(2)
                .map(|column| column.as_primitive::<Int64Type>())
                .collect::<Vec<_>>();
            let values = batch.column(2).as_list::<i32>();
            for row in 0..batch.num_rows() {
                let prefix = columns[0].value(row);
                let key = columns[1].value(row);
                assert!((0..2).contains(&prefix));
                assert!((0..KEYS_PER_PREFIX as i64).contains(&key));
                let values = values.value(row);
                assert_eq!(values.len(), 2);
                assert_eq!(values.null_count(), 0);
                let values = values.as_string::<i32>();
                let mut values = [values.value(0), values.value(1)];
                values.sort_unstable();
                assert_eq!(values, ["00000001", "00000002"]);
                assert!(seen.insert((prefix, key)), "duplicate group");
            }
        }
        assert_eq!(seen.len(), 2 * KEYS_PER_PREFIX);
        assert!(pool.peak_reserved() <= MEMORY_LIMIT);
        let metrics = aggregate.metrics().unwrap();
        assert!(metrics.spill_count().unwrap() > 1);
        assert!(metrics.spilled_rows().unwrap() > 0);
        assert!(metrics.spilled_bytes().unwrap() > 0);
        assert_eq!(context.memory_pool().reserved(), 0);
        let progress = context.runtime_env().disk_manager.spilling_progress();
        assert_eq!(progress.current_bytes, 0);
        assert_eq!(progress.active_files_count, 0);
        Ok(())
    }

    #[tokio::test]
    async fn aggregate_spill_merge_allows_indivisible_rows() -> Result<()> {
        use arrow::array::StringArray;
        use datafusion_execution::memory_pool::GreedyMemoryPool;

        const KEY_BYTES: usize = 350_000;
        const GROUPS: usize = 24;
        const MEMORY_LIMIT: usize = 5 * 1024 * 1024 / 2;
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let mut batches = Vec::new();
        for _ in 0..2 {
            for key in (0..GROUPS).rev() {
                batches.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(StringArray::from(vec![format!(
                            "{key:02}{}",
                            "x".repeat(KEY_BYTES - 2)
                        )])),
                        Arc::new(Int64Array::from(vec![1])),
                    ],
                )?);
            }
        }
        let input = TestMemoryExec::try_new(&[batches], Arc::clone(&schema), None)?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".into())]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum")
                    .build()?,
            )],
            vec![None],
            Arc::new(input),
            schema,
        )?;
        let pool = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
            MEMORY_LIMIT,
        ))));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(hash_session_config(1))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
                        .build_arc()?,
                ),
        );

        // Two one-row spill inputs need 1,400,064 bytes for merge buffers, more
        // than half the pool. They cannot shrink, but merge plus replay fits.
        let result = collect(aggregate.execute(0, Arc::clone(&context))?).await?;
        let mut seen = HashSet::new();
        for batch in result {
            let keys = batch.column(0).as_string::<i32>();
            let sums = batch.column(1).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                let key = keys.value(row);
                assert_eq!(key.len(), KEY_BYTES);
                let group = key[..2].parse::<usize>().unwrap();
                assert!(group < GROUPS && seen.insert(group));
                assert_eq!(sums.value(row), 2);
            }
        }
        assert_eq!(seen.len(), GROUPS);
        assert!(aggregate.metrics().unwrap().spill_count().unwrap() > 1);
        assert!(pool.peak_reserved() <= MEMORY_LIMIT);
        assert_eq!(pool.reserved(), 0);
        let progress = context.runtime_env().disk_manager.spilling_progress();
        assert_eq!(progress.current_bytes, 0);
        assert_eq!(progress.active_files_count, 0);
        Ok(())
    }

    async fn check_grouping_sets(
        input: Arc<dyn ExecutionPlan>,
        spill: bool,
    ) -> Result<()> {
        let input_schema = input.schema();

        let grouping_set = PhysicalGroupBy::new(
            vec![
                (col("a", &input_schema)?, "a".to_string()),
                (col("b", &input_schema)?, "b".to_string()),
            ],
            vec![
                (lit(ScalarValue::UInt32(None)), "a".to_string()),
                (lit(ScalarValue::Float64(None)), "b".to_string()),
            ],
            vec![
                vec![false, true],  // (a, NULL)
                vec![true, false],  // (NULL, b)
                vec![false, false], // (a,b)
            ],
            true,
        );

        let aggregates = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![lit(1i8)])
                .schema(Arc::clone(&input_schema))
                .alias("COUNT(1)")
                .build()?,
        )];

        let task_ctx = if spill {
            // Includes the descriptor-aware empty grouping-set table state.
            new_spill_ctx(4, 700)
        } else {
            Arc::new(TaskContext::default())
        };

        let partial_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            grouping_set.clone(),
            aggregates.clone(),
            vec![None],
            input,
            Arc::clone(&input_schema),
        )?);

        let result =
            collect(partial_aggregate.execute(0, Arc::clone(&task_ctx))?).await?;

        if spill {
            let early_emit_count = partial_aggregate
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize();
            assert!(early_emit_count > 0);

            // In spill mode, we test with the limited memory, if the mem usage exceeds,
            // we trigger the early emit rule, which turns out the partial aggregate result.
            allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&result),
            @r"
            +---+-----+---------------+-----------------+
            | a | b   | __grouping_id | COUNT(1)[count] |
            +---+-----+---------------+-----------------+
            |   | 1.0 | 2             | 1               |
            |   | 1.0 | 2             | 1               |
            |   | 2.0 | 2             | 1               |
            |   | 2.0 | 2             | 1               |
            |   | 3.0 | 2             | 1               |
            |   | 3.0 | 2             | 1               |
            |   | 4.0 | 2             | 1               |
            |   | 4.0 | 2             | 1               |
            | 2 |     | 1             | 1               |
            | 2 |     | 1             | 1               |
            | 2 | 1.0 | 0             | 1               |
            | 2 | 1.0 | 0             | 1               |
            | 3 |     | 1             | 1               |
            | 3 |     | 1             | 2               |
            | 3 | 2.0 | 0             | 1               |
            | 3 | 2.0 | 0             | 1               |
            | 3 | 3.0 | 0             | 1               |
            | 4 |     | 1             | 1               |
            | 4 |     | 1             | 2               |
            | 4 | 3.0 | 0             | 1               |
            | 4 | 4.0 | 0             | 1               |
            | 4 | 4.0 | 0             | 1               |
            +---+-----+---------------+-----------------+
            "
            );
            }
        } else {
            allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&result),
            @r"
            +---+-----+---------------+-----------------+
            | a | b   | __grouping_id | COUNT(1)[count] |
            +---+-----+---------------+-----------------+
            |   | 1.0 | 2             | 2               |
            |   | 2.0 | 2             | 2               |
            |   | 3.0 | 2             | 2               |
            |   | 4.0 | 2             | 2               |
            | 2 |     | 1             | 2               |
            | 2 | 1.0 | 0             | 2               |
            | 3 |     | 1             | 3               |
            | 3 | 2.0 | 0             | 2               |
            | 3 | 3.0 | 0             | 1               |
            | 4 |     | 1             | 3               |
            | 4 | 3.0 | 0             | 1               |
            | 4 | 4.0 | 0             | 2               |
            +---+-----+---------------+-----------------+
            "
            );
            }
        }

        let merge = Arc::new(CoalescePartitionsExec::new(partial_aggregate));

        let final_grouping_set = grouping_set.as_final();

        let task_ctx = if spill {
            new_spill_ctx(4, 3160)
        } else {
            task_ctx
        };

        let merged_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            final_grouping_set,
            aggregates,
            vec![None],
            merge,
            input_schema,
        )?);

        let result = collect(merged_aggregate.execute(0, Arc::clone(&task_ctx))?).await?;
        let batch = concat_batches(&result[0].schema(), &result)?;
        assert_eq!(batch.num_columns(), 4);
        assert_eq!(batch.num_rows(), 12);

        allow_duplicates! {
        assert_snapshot!(
            batches_to_sort_string(&result),
            @r"
        +---+-----+---------------+----------+
        | a | b   | __grouping_id | COUNT(1) |
        +---+-----+---------------+----------+
        |   | 1.0 | 2             | 2        |
        |   | 2.0 | 2             | 2        |
        |   | 3.0 | 2             | 2        |
        |   | 4.0 | 2             | 2        |
        | 2 |     | 1             | 2        |
        | 2 | 1.0 | 0             | 2        |
        | 3 |     | 1             | 3        |
        | 3 | 2.0 | 0             | 2        |
        | 3 | 3.0 | 0             | 1        |
        | 4 |     | 1             | 3        |
        | 4 | 3.0 | 0             | 1        |
        | 4 | 4.0 | 0             | 2        |
        +---+-----+---------------+----------+
        "
        );
        }

        let metrics = merged_aggregate.metrics().unwrap();
        let output_rows = metrics.output_rows().unwrap();
        assert_eq!(12, output_rows);

        Ok(())
    }

    /// build the aggregates on the data from some_data() and check the results
    async fn check_aggregates(input: Arc<dyn ExecutionPlan>, spill: bool) -> Result<()> {
        let input_schema = input.schema();

        let grouping_set = PhysicalGroupBy::new(
            vec![(col("a", &input_schema)?, "a".to_string())],
            vec![],
            vec![vec![false]],
            false,
        );

        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(avg_udaf(), vec![col("b", &input_schema)?])
                .schema(Arc::clone(&input_schema))
                .alias("AVG(b)")
                .build()?,
        )];

        let partial_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            grouping_set.clone(),
            aggregates.clone(),
            vec![None],
            input,
            Arc::clone(&input_schema),
        )?);

        let task_ctx = if spill {
            // fits the initial table, but not its growth, to trigger spill
            new_spill_ctx(2, initial_reservation(&partial_aggregate)? + 64)
        } else {
            Arc::new(TaskContext::default())
        };

        let result =
            collect(partial_aggregate.execute(0, Arc::clone(&task_ctx))?).await?;

        if spill {
            allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&result), @r"
            +---+---------------+-------------+
            | a | AVG(b)[count] | AVG(b)[sum] |
            +---+---------------+-------------+
            | 2 | 1             | 1.0         |
            | 2 | 1             | 1.0         |
            | 3 | 1             | 2.0         |
            | 3 | 2             | 5.0         |
            | 4 | 1             | 4.0         |
            | 4 | 2             | 7.0         |
            +---+---------------+-------------+
            ");
            }
        } else {
            allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&result), @r"
            +---+---------------+-------------+
            | a | AVG(b)[count] | AVG(b)[sum] |
            +---+---------------+-------------+
            | 2 | 2             | 2.0         |
            | 3 | 3             | 7.0         |
            | 4 | 3             | 11.0        |
            +---+---------------+-------------+
            ");
            }
        }

        let merge = Arc::new(CoalescePartitionsExec::new(partial_aggregate));

        let final_grouping_set = grouping_set.as_final();

        let merged_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            final_grouping_set,
            aggregates,
            vec![None],
            merge,
            input_schema,
        )?);

        // Verify statistics are preserved proportionally through aggregation
        let final_stats = StatisticsContext::new()
            .compute(merged_aggregate.as_ref(), &StatisticsArgs::new())?;
        assert!(final_stats.total_byte_size.get_value().is_some());

        let task_ctx = if spill {
            // The fair pool is shared by the partial and final tables, give each
            // one its initial table plus a little, so the final aggregation spills
            new_spill_ctx(2, initial_reservation(&merged_aggregate)? + 2 * 64)
        } else {
            Arc::clone(&task_ctx)
        };
        let result = collect(merged_aggregate.execute(0, task_ctx)?).await?;
        let batch = concat_batches(&result[0].schema(), &result)?;
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.num_rows(), 3);

        allow_duplicates! {
        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+--------------------+
        | a | AVG(b)             |
        +---+--------------------+
        | 2 | 1.0                |
        | 3 | 2.3333333333333335 |
        | 4 | 3.6666666666666665 |
        +---+--------------------+
        ");
            // For row 2: 3, (2 + 3 + 2) / 3
            // For row 3: 4, (3 + 4 + 4) / 3
        }

        let metrics = merged_aggregate.metrics().unwrap();
        let output_rows = metrics.output_rows().unwrap();
        let spill_count = metrics.spill_count().unwrap();
        let spilled_bytes = metrics.spilled_bytes().unwrap();
        let spilled_rows = metrics.spilled_rows().unwrap();

        assert_eq!(3, output_rows);
        if spill {
            assert!(spill_count > 0);
            assert!(spilled_bytes > 0);
            assert!(spilled_rows > 0);
        } else {
            assert_eq!(0, spill_count);
            assert_eq!(0, spilled_bytes);
            assert_eq!(0, spilled_rows);
        }

        Ok(())
    }

    /// Define a test source that can yield back to runtime before returning its first item ///

    #[derive(Debug)]
    struct TestYieldingExec {
        /// True if this exec should yield back to runtime the first time it is polled
        pub yield_first: bool,
        cache: Arc<PlanProperties>,
    }

    impl TestYieldingExec {
        fn new(yield_first: bool) -> Self {
            let schema = some_data().0;
            let cache = Self::compute_properties(schema);
            Self {
                yield_first,
                cache: Arc::new(cache),
            }
        }

        /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
        fn compute_properties(schema: SchemaRef) -> PlanProperties {
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
        }
    }

    impl DisplayAs for TestYieldingExec {
        fn fmt_as(
            &self,
            t: DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            match t {
                DisplayFormatType::Default | DisplayFormatType::Verbose => {
                    write!(f, "TestYieldingExec")
                }
                DisplayFormatType::TreeRender => {
                    // TODO: collect info
                    write!(f, "")
                }
            }
        }
    }

    impl ExecutionPlan for TestYieldingExec {
        fn name(&self) -> &'static str {
            "TestYieldingExec"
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
            internal_err!("Children cannot be replaced in {self:?}")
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
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let stream = if self.yield_first {
                TestYieldingStream::New
            } else {
                TestYieldingStream::Yielded
            };

            Ok(Box::pin(stream))
        }

        fn statistics_from_inputs(
            &self,
            _input_stats: &[Arc<Statistics>],
            args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            if args.partition().is_some() {
                return Ok(Arc::new(Statistics::new_unknown(self.schema().as_ref())));
            }
            let (_, batches) = some_data();
            Ok(Arc::new(common::compute_record_batch_statistics(
                &[batches],
                &self.schema(),
                None,
            )))
        }
    }

    /// A stream using the demo data. If inited as new, it will first yield to runtime before returning records
    enum TestYieldingStream {
        New,
        Yielded,
        ReturnedBatch1,
        ReturnedBatch2,
    }

    impl Stream for TestYieldingStream {
        type Item = Result<RecordBatch>;

        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            match &*self {
                TestYieldingStream::New => {
                    *(self.as_mut()) = TestYieldingStream::Yielded;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                TestYieldingStream::Yielded => {
                    *(self.as_mut()) = TestYieldingStream::ReturnedBatch1;
                    Poll::Ready(Some(Ok(some_data().1[0].clone())))
                }
                TestYieldingStream::ReturnedBatch1 => {
                    *(self.as_mut()) = TestYieldingStream::ReturnedBatch2;
                    Poll::Ready(Some(Ok(some_data().1[1].clone())))
                }
                TestYieldingStream::ReturnedBatch2 => Poll::Ready(None),
            }
        }
    }

    impl RecordBatchStream for TestYieldingStream {
        fn schema(&self) -> SchemaRef {
            some_data().0
        }
    }

    //--- Tests ---//

    #[tokio::test]
    async fn aggregate_source_not_yielding() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(false));

        check_aggregates(input, false).await
    }

    #[tokio::test]
    async fn aggregate_grouping_sets_source_not_yielding() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(false));

        check_grouping_sets(input, false).await
    }

    #[tokio::test]
    async fn aggregate_source_with_yielding() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(true));

        check_aggregates(input, false).await
    }

    #[tokio::test]
    async fn aggregate_grouping_sets_with_yielding() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(true));

        check_grouping_sets(input, false).await
    }

    #[tokio::test]
    async fn aggregate_source_not_yielding_with_spill() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(false));

        check_aggregates(input, true).await
    }

    #[tokio::test]
    async fn aggregate_grouping_sets_source_not_yielding_with_spill() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(false));

        check_grouping_sets(input, true).await
    }

    #[tokio::test]
    async fn aggregate_source_with_yielding_with_spill() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(true));

        check_aggregates(input, true).await
    }

    #[tokio::test]
    async fn aggregate_grouping_sets_with_yielding_with_spill() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(true));

        check_grouping_sets(input, true).await
    }

    // Median(a)
    fn test_median_agg_expr(schema: SchemaRef) -> Result<AggregateFunctionExpr> {
        AggregateExprBuilder::new(median_udaf(), vec![col("b", &schema)?])
            .schema(schema)
            .alias("MEDIAN(b)")
            .build()
    }

    #[tokio::test]
    async fn test_oom() -> Result<()> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(TestYieldingExec::new(true));
        let input_schema = input.schema();

        let groups_none = PhysicalGroupBy::default();
        let groups_some = PhysicalGroupBy::new(
            vec![(col("a", &input_schema)?, "a".to_string())],
            vec![],
            vec![vec![false]],
            false,
        );

        // something that allocates within the aggregator
        let aggregates_v0: Vec<Arc<AggregateFunctionExpr>> =
            vec![Arc::new(test_median_agg_expr(Arc::clone(&input_schema))?)];

        // Use the fast path in `single_stream.rs`.
        let aggregates_v2: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(avg_udaf(), vec![col("b", &input_schema)?])
                .schema(Arc::clone(&input_schema))
                .alias("AVG(b)")
                .build()?,
        )];

        for (version, groups, aggregates) in [
            (0, groups_none, aggregates_v0),
            (2, groups_some, aggregates_v2),
        ] {
            let n_aggr = aggregates.len();
            let partial_aggregate = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                groups,
                aggregates,
                vec![None; n_aggr],
                Arc::clone(&input),
                Arc::clone(&input_schema),
            )?);

            // fits only the memory reserved when the stream is created
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_limit(initial_reservation(&partial_aggregate)?, 1.0)
                .build_arc()?;
            let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
            let stream = partial_aggregate.execute_typed(0, &task_ctx)?;

            // ensure that we really got the version we wanted
            match version {
                0 => {
                    assert!(matches!(stream, StreamType::AggregateStream(_)));
                }
                2 => {
                    assert!(matches!(stream, StreamType::SingleHash(_)));
                }
                _ => panic!("Unknown version: {version}"),
            }

            let stream: SendableRecordBatchStream = stream.into();
            let err = collect(stream).await.unwrap_err();

            // error root cause traversal is a bit complicated, see #4172.
            let err = err.find_root();
            assert!(
                matches!(err, DataFusionError::ResourcesExhausted(_)),
                "Wrong error type: {err}",
            );
        }

        Ok(())
    }

    /// An accumulator that allocates its retained state in its constructor and keeps that
    /// size across `update_batch` (Spark's `bloom_filter_agg` shape) is charged at
    /// `execute`, so it is rejected before any input is polled and, when it fits, is
    /// visible to the pool for the stream's lifetime.
    #[tokio::test]
    async fn test_ungrouped_agg_charges_constructor_allocated_state() -> Result<()> {
        const STATE_BYTES: usize = 8 * 1024 * 1024;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, true)]));
        // panics when polled, so nothing here can pass by reading the input first
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PanicExec::new(Arc::clone(&schema), 1));
        let udaf = Arc::new(AggregateUDF::from(ConstructorAllocatingUdaf::new(
            STATE_BYTES,
        )));
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(udaf, vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("constructor_allocating(b)")
                .build()?,
        )];
        let aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::default(),
            aggregates,
            vec![None],
            input,
            Arc::clone(&schema),
        )?);

        let too_small = RuntimeEnvBuilder::new()
            .with_memory_limit(STATE_BYTES / 2, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(too_small));
        let err = aggregate
            .execute_typed(0, &task_ctx)
            .err()
            .expect("initial accumulator state should not fit the pool");
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "Wrong error type: {err}",
        );

        let fits = RuntimeEnvBuilder::new()
            .with_memory_limit(4 * STATE_BYTES, 1.0)
            .build_arc()?;
        let pool = Arc::clone(&fits.memory_pool);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(fits));
        let stream = aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::AggregateStream(_)));
        assert!(
            pool.reserved() >= STATE_BYTES,
            "initial accumulator state not charged: {} bytes reserved",
            pool.reserved(),
        );

        Ok(())
    }

    /// UDAF whose accumulator allocates all of its state at construction, the shape the
    /// per-batch `size()` deltas in `aggregate_batch` cannot observe.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ConstructorAllocatingUdaf {
        signature: Signature,
        state_bytes: usize,
    }

    impl ConstructorAllocatingUdaf {
        fn new(state_bytes: usize) -> Self {
            Self {
                signature: Signature::any(1, Volatility::Immutable),
                state_bytes,
            }
        }
    }

    impl AggregateUDFImpl for ConstructorAllocatingUdaf {
        fn name(&self) -> &str {
            "constructor_allocating"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(ConstructorAllocatingAccumulator {
                state: vec![0; self.state_bytes],
            }))
        }

        fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
            true
        }

        fn create_groups_accumulator(
            &self,
            _args: AccumulatorArgs,
        ) -> Result<Box<dyn GroupsAccumulator>> {
            Ok(Box::new(ConstructorAllocatingGroupsAccumulator {
                state: vec![0; self.state_bytes],
            }))
        }
    }

    #[derive(Debug)]
    struct ConstructorAllocatingAccumulator {
        state: Vec<u8>,
    }

    impl Accumulator for ConstructorAllocatingAccumulator {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(Some(self.state.len() as i64)))
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            self.evaluate().map(|value| vec![value])
        }

        fn size(&self) -> usize {
            size_of_val(self) + self.state.capacity()
        }
    }

    /// Groups accumulator that allocates all of its state at construction. The tests
    /// using it only create the stream, so the input is never polled.
    #[derive(Debug)]
    struct ConstructorAllocatingGroupsAccumulator {
        state: Vec<u8>,
    }

    impl GroupsAccumulator for ConstructorAllocatingGroupsAccumulator {
        fn update_batch(
            &mut self,
            _values: &[ArrayRef],
            _group_indices: &[usize],
            _opt_filter: Option<&BooleanArray>,
            _total_num_groups: usize,
        ) -> Result<()> {
            internal_err!("input is never polled")
        }

        fn evaluate(&mut self, _emit_to: EmitTo) -> Result<ArrayRef> {
            internal_err!("input is never polled")
        }

        fn state(&mut self, _emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
            internal_err!("input is never polled")
        }

        fn merge_batch(
            &mut self,
            _values: &[ArrayRef],
            _group_indices: &[usize],
            _total_num_groups: usize,
        ) -> Result<()> {
            internal_err!("input is never polled")
        }

        fn convert_to_state(
            &self,
            _values: &[ArrayRef],
            _opt_filter: Option<&BooleanArray>,
        ) -> Result<Vec<ArrayRef>> {
            internal_err!("input is never polled")
        }

        fn size(&self) -> usize {
            size_of_val(self) + self.state.capacity()
        }
    }

    /// Grouped streams hold their hash table for their whole lifetime, so the
    /// accumulators' construction-time state is charged at `execute`: it is rejected
    /// before any input is polled and, when it fits, is visible to the pool.
    #[rstest::rstest]
    #[case::partial(AggregateMode::Partial, false)]
    #[case::ordered_partial(AggregateMode::Partial, true)]
    #[case::partial_reduce(AggregateMode::PartialReduce, false)]
    #[case::final_stage(AggregateMode::Final, false)]
    #[case::ordered_final(AggregateMode::Final, true)]
    #[case::single(AggregateMode::Single, false)]
    #[case::ordered_single(AggregateMode::Single, true)]
    fn test_grouped_agg_charges_constructor_allocated_state(
        #[case] mode: AggregateMode,
        #[case] ordered: bool,
    ) -> Result<()> {
        const STATE_BYTES: usize = 8 * 1024 * 1024;
        let aggregate =
            constructor_allocating_grouped_aggregate(mode, ordered, STATE_BYTES)?;

        let too_small = new_finite_memory_hash_ctx(8, STATE_BYTES / 2)?;
        let err = aggregate
            .execute_typed(0, &too_small)
            .err()
            .expect("initial accumulator state should not fit the pool");
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "Wrong error type: {err}",
        );

        let fits = new_finite_memory_hash_ctx(8, 4 * STATE_BYTES)?;
        let stream = aggregate.execute_typed(0, &fits)?;
        match (mode, ordered, &stream) {
            (AggregateMode::Partial, false, StreamType::PartialHash(_))
            | (AggregateMode::Partial, true, StreamType::ClusteredPartialAggregate(_))
            | (AggregateMode::PartialReduce, false, StreamType::PartialReduceHash(_))
            | (AggregateMode::Final, false, StreamType::FinalHash(_))
            | (AggregateMode::Final, true, StreamType::ClusteredFinalAggregate(_))
            | (AggregateMode::Single, false, StreamType::SingleHash(_))
            | (AggregateMode::Single, true, StreamType::ClusteredSingleAggregate(_)) => {}
            _ => panic!("unexpected stream for {mode:?}, ordered={ordered}"),
        }
        let reserved = fits.memory_pool().reserved();
        assert!(
            reserved >= STATE_BYTES,
            "initial accumulator state not charged: {reserved} bytes reserved",
        );

        Ok(())
    }

    /// `constructor_allocating(b) GROUP BY a` over an empty input, sorted on `a` when
    /// `ordered`. Modes that consume partial state read the partial stage's schema.
    fn constructor_allocating_grouped_aggregate(
        mode: AggregateMode,
        ordered: bool,
        state_bytes: usize,
    ) -> Result<AggregateExec> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, true),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let udaf = Arc::new(AggregateUDF::from(ConstructorAllocatingUdaf::new(
            state_bytes,
        )));
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(udaf, vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("constructor_allocating(b)")
                .build()?,
        )];

        let empty_input = |schema: SchemaRef| -> Result<Arc<dyn ExecutionPlan>> {
            let mut input = TestMemoryExec::try_new(&[vec![]], schema, None)?;
            if ordered {
                input = input.try_with_sort_information(vec![
                    LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
                        Column::new("a", 0),
                    ))])
                    .unwrap(),
                ])?;
            }
            Ok(Arc::new(TestMemoryExec::update_cache(&Arc::new(input))))
        };

        let (input, group_by) = match mode.input_mode() {
            AggregateInputMode::Raw => (empty_input(Arc::clone(&schema))?, group_by),
            AggregateInputMode::Partial => {
                let partial = AggregateExec::try_new(
                    AggregateMode::Partial,
                    group_by.clone(),
                    aggregates.clone(),
                    vec![None],
                    empty_input(Arc::clone(&schema))?,
                    Arc::clone(&schema),
                )?;
                (empty_input(partial.schema())?, group_by.as_final())
            }
        };

        AggregateExec::try_new(mode, group_by, aggregates, vec![None], input, schema)
    }

    #[tokio::test]
    async fn partial_grouped_aggregate_uses_raw_partial_stream() -> Result<()> {
        let (schema, batches) = some_data();
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let udaf = Arc::new(AggregateUDF::from(InputTypeAssertingUdaf::new(
            vec![DataType::Float64],
            vec![DataType::Int32],
            DataType::Int64,
        )));
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(udaf, vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("input_type_asserting(b)")
                .build()?,
        )];

        let partial_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            aggregates.clone(),
            vec![None],
            input,
            Arc::clone(&schema),
        )?);
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(2)),
        );

        let partial_stream = partial_aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(partial_stream, StreamType::PartialHash(_)));

        let stream: SendableRecordBatchStream = partial_stream.into();
        let batches = collect(stream).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        let merge = Arc::new(CoalescePartitionsExec::new(partial_aggregate));
        let final_aggregate = AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            aggregates,
            vec![None],
            merge,
            Arc::clone(&schema),
        )?;

        let final_stream = final_aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(final_stream, StreamType::FinalHash(_)));

        let stream: SendableRecordBatchStream = final_stream.into();
        let batches = collect(stream).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn partial_grouped_aggregate_materializes_before_slicing() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let input_batches = vec![RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
            ],
        )?];
        let input =
            TestMemoryExec::try_new_exec(&[input_batches], Arc::clone(&schema), None)?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]);
        let udaf = Arc::new(AggregateUDF::from(NoFirstEmitUdaf::new()));
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(udaf, vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("no_first_emit(value)")
                .build()?,
        )];
        let aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            aggregates,
            vec![None],
            input,
            Arc::clone(&schema),
        )?);
        let task_ctx = Arc::new(TaskContext::default().with_session_config(
            SessionConfig::new().with_batch_size(2).set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &ScalarValue::Float64(Some(2.0)),
            ),
        ));

        let stream = aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::PartialHash(_)));

        let stream: SendableRecordBatchStream = stream.into();
        let batches = collect(stream).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_snapshot!(batches_to_sort_string(&batches), @r"
        +-----+-----------------------------+
        | key | no_first_emit(value)[count] |
        +-----+-----------------------------+
        | 1   | 1                           |
        | 2   | 1                           |
        | 3   | 1                           |
        +-----+-----------------------------+
        ");

        Ok(())
    }

    /// Single and Final hash aggregation share the same terminal drain helper. Single
    /// exercises it directly from raw input without coupling this test to partial state.
    #[tokio::test]
    async fn single_grouped_aggregate_avoids_destructive_terminal_drain() -> Result<()> {
        const BATCH_SIZE: usize = 2;
        const NUM_GROUPS: usize = 3;

        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let input_batches = vec![RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 1, 2, 3])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60])),
            ],
        )?];
        let input =
            TestMemoryExec::try_new_exec(&[input_batches], Arc::clone(&schema), None)?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]);
        let udaf = Arc::new(AggregateUDF::from(NoFirstEmitUdaf::new()));
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(udaf, vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("no_first_emit(value)")
                .build()?,
        )];
        let aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            aggregates,
            vec![None],
            input,
            Arc::clone(&schema),
        )?);
        let task_ctx = new_hash_ctx(BATCH_SIZE);

        let stream = aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::SingleHash(_)));

        let stream: SendableRecordBatchStream = stream.into();
        let batches = collect(stream).await?;
        assert!(batches.len() > 1, "expected terminal output to be chunked");
        assert!(
            batches.iter().all(|batch| batch.num_rows() <= BATCH_SIZE),
            "terminal output exceeded the configured batch size"
        );
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            NUM_GROUPS
        );
        assert_snapshot!(batches_to_sort_string(&batches), @r"
        +-----+----------------------+
        | key | no_first_emit(value) |
        +-----+----------------------+
        | 1   | 2                    |
        | 2   | 2                    |
        | 3   | 2                    |
        +-----+----------------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn limited_distinct_aggregate_uses_hash_streams() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::UInt32, false)]));
        let input_batches = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(UInt32Array::from(vec![1, 2, 1]))],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(UInt32Array::from(vec![3, 4]))],
            )?,
        ];
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let task_ctx =
            Arc::new(TaskContext::default().with_session_config(SessionConfig::new()));

        let partial_input = TestMemoryExec::try_new_exec(
            std::slice::from_ref(&input_batches),
            Arc::clone(&schema),
            None,
        )?;
        let partial_aggregate = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                group_by.clone(),
                vec![],
                vec![],
                partial_input,
                Arc::clone(&schema),
            )?
            .try_optimize_distinct_soft_limit(2)
            .unwrap()
            .data,
        );

        let partial_stream = partial_aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(partial_stream, StreamType::PartialHash(_)));
        let stream: SendableRecordBatchStream = partial_stream.into();
        let partial_output = collect(stream).await?;
        assert_eq!(
            partial_output
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert_snapshot!(batches_to_sort_string(&partial_output), @r"
+---+
| a |
+---+
| 1 |
| 2 |
+---+
");
        assert!(
            partial_aggregate
                .metrics()
                .unwrap()
                .sum_by_name("topk_maintenance_time")
                .is_none()
        );

        let final_input =
            TestMemoryExec::try_new_exec(&[input_batches], Arc::clone(&schema), None)?;
        let final_aggregate = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Final,
                group_by.as_final(),
                vec![],
                vec![],
                final_input,
                Arc::clone(&schema),
            )?
            .try_optimize_distinct_soft_limit(2)
            .unwrap()
            .data,
        );

        let final_stream = final_aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(final_stream, StreamType::FinalHash(_)));
        let stream: SendableRecordBatchStream = final_stream.into();
        let final_output = collect(stream).await?;
        assert_eq!(
            final_output
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert_snapshot!(batches_to_sort_string(&final_output), @r"
+---+
| a |
+---+
| 1 |
| 2 |
+---+
");
        assert!(
            final_aggregate
                .metrics()
                .unwrap()
                .sum_by_name("topk_maintenance_time")
                .is_none()
        );

        Ok(())
    }

    fn single_test_aggregate() -> Result<AggregateExec> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));
        let input_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 1, 3])),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 40.0, 30.0])),
            ],
        )?;
        let input = TestMemoryExec::try_new_exec(
            &[vec![input_batch]],
            Arc::clone(&schema),
            None,
        )?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(b)")
                .build()?,
        )];

        AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            aggregates,
            vec![None],
            input,
            schema,
        )
    }

    /// Unclustered single-stage aggregation uses [`SingleHashAggregateStream`].
    #[tokio::test]
    async fn single_aggregate_planning() -> Result<()> {
        let single = single_test_aggregate()?;
        let task_ctx = new_hash_ctx(2);

        let stream = single.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::SingleHash(_)));
        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;
        assert_eq!(output.len(), 2);
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        let metrics = single.metrics().expect("aggregate metrics should exist");
        assert_eq!(metrics.output_rows(), Some(3));
        assert_eq!(
            metrics
                .sum(|metric| matches!(metric.value(), MetricValue::OutputBatches(_)))
                .map(|value| value.as_usize()),
            Some(2)
        );
        assert_snapshot!(batches_to_sort_string(&output), @r"
+---+--------+
| a | SUM(b) |
+---+--------+
| 1 | 50.0   |
| 2 | 20.0   |
| 3 | 30.0   |
+---+--------+
");

        Ok(())
    }

    /// Single hash aggregation supports finite memory.
    #[tokio::test]
    async fn single_aggregate_with_memory_limit_planning() -> Result<()> {
        let single = single_test_aggregate()?;
        let task_ctx = new_finite_memory_hash_ctx(2, 1024 * 1024)?;

        let stream = single.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::SingleHash(_)));

        Ok(())
    }

    #[rstest::rstest]
    fn aggregate_clears_explicit_grouping(
        #[values(AggregateMode::Partial, AggregateMode::Single)] mode: AggregateMode,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("value", DataType::Int64, true),
        ]));
        let input = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
            .try_with_grouping_information(vec![vec![col("a", &schema)?]])?;
        let aggregate = AggregateExec::try_new(
            mode,
            PhysicalGroupBy::new_single(vec![
                (col("b", &schema)?, "group_b".to_string()),
                (col("a", &schema)?, "group_a".to_string()),
            ]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("SUM(value)")
                    .build()?,
            )],
            vec![None],
            Arc::new(input),
            schema,
        )?;

        let properties = aggregate.properties().equivalence_properties();
        assert!(properties.geq_class().is_empty());
        assert!(!properties.grouping_satisfy([col("group_a", &aggregate.schema())?])?);
        Ok(())
    }

    #[rstest::rstest]
    fn clustered_aggregate_clears_explicit_grouping(
        #[values(AggregateMode::Partial, AggregateMode::Single)] mode: AggregateMode,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("value", DataType::Int64, true),
        ]));
        let a = col("a", &schema)?;
        let c = col("c", &schema)?;
        let input = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
            .try_with_sort_information(vec![
                [PhysicalSortExpr::new_default(Arc::clone(&a))].into(),
            ])?
            .try_with_grouping_information(vec![vec![Arc::clone(&c)]])?;
        assert!(
            input
                .properties()
                .equivalence_properties()
                .grouping_satisfy([Arc::clone(&c)])?
        );
        let aggregate = AggregateExec::try_new(
            mode,
            PhysicalGroupBy::new_single(vec![
                (a, "group_a".to_string()),
                (c, "group_c".to_string()),
            ]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("SUM(value)")
                    .build()?,
            )],
            vec![None],
            Arc::new(input),
            schema,
        )?;

        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::Partial(vec![0])
        );
        let properties = aggregate.properties().equivalence_properties();
        // Preserving the ordering on a does not preserve the grouping on c.
        assert!(
            properties.ordering_satisfy([PhysicalSortExpr::new_default(col(
                "group_a",
                &aggregate.schema(),
            )?)])?
        );
        assert!(properties.geq_class().is_empty());
        assert!(!properties.grouping_satisfy([col("group_c", &aggregate.schema())?])?);
        Ok(())
    }

    #[rstest::rstest]
    #[case::full(true)]
    #[case::partial(false)]
    fn group_clustering_preserves_sort_options(
        #[case] full: bool,
        #[values(AggregateMode::Partial, AggregateMode::Single)] mode: AggregateMode,
        #[values(false, true)] descending: bool,
        #[values(false, true)] nulls_first: bool,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("value", DataType::Int64, true),
        ]));
        let options = SortOptions::new(descending, nulls_first);
        let mut input_ordering = vec![PhysicalSortExpr::new(col("a", &schema)?, options)];
        let mut output_ordering = vec![PhysicalSortExpr::new(
            Arc::new(Column::new("group_a", 1)),
            options,
        )];
        if full {
            input_ordering.push(PhysicalSortExpr::new(col("b", &schema)?, options));
            output_ordering.push(PhysicalSortExpr::new(
                Arc::new(Column::new("group_b", 0)),
                options,
            ));
        }
        let input_ordering = LexOrdering::new(input_ordering).unwrap();
        let input = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
            .try_with_sort_information(vec![input_ordering.clone()])?;
        let aggregate = AggregateExec::try_new(
            mode,
            PhysicalGroupBy::new_single(vec![
                (col("b", &schema)?, "group_b".to_string()),
                (col("a", &schema)?, "group_a".to_string()),
            ]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("SUM(value)")
                    .build()?,
            )],
            vec![None],
            Arc::new(TestMemoryExec::update_cache(&Arc::new(input))),
            schema,
        )?;

        let expected_mode = if full {
            GroupClusteringMode::Full
        } else {
            GroupClusteringMode::Partial(vec![1])
        };
        assert_eq!(aggregate.group_clustering_mode(), &expected_mode);
        assert_eq!(aggregate.maintains_input_order(), vec![true]);
        assert_eq!(
            aggregate.properties().emission_type,
            EmissionType::Incremental
        );
        assert_eq!(
            aggregate.properties().output_ordering(),
            LexOrdering::new(output_ordering).as_ref()
        );
        assert_eq!(
            aggregate.required_input_ordering(),
            vec![Some(OrderingRequirements::new_soft(input_ordering.into()))]
        );
        let expected_constraints = match mode.output_mode() {
            AggregateOutputMode::Final => {
                Constraints::new_unverified(vec![Constraint::Unique(vec![0, 1])])
            }
            AggregateOutputMode::Partial => Constraints::default(),
        };
        assert_eq!(
            aggregate
                .properties()
                .equivalence_properties()
                .constraints(),
            &expected_constraints
        );
        Ok(())
    }

    #[test]
    fn group_clustering_is_recomputed_with_new_children() -> Result<()> {
        let aggregate = Arc::new(single_test_aggregate()?);
        let original_input = Arc::clone(aggregate.input());
        let schema = original_input.schema();
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(col("a", &schema)?)])
                .unwrap();
        let sorted_input = TestMemoryExec::try_new(&[vec![]], schema, None)?
            .try_with_sort_information(vec![ordering.clone()])?;
        let sorted_input =
            Arc::new(TestMemoryExec::update_cache(&Arc::new(sorted_input)));

        let sorted = aggregate.replace_children(
            vec![sorted_input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let sorted_aggregate = sorted.downcast_ref::<AggregateExec>().unwrap();
        assert_eq!(
            sorted_aggregate.group_clustering_mode(),
            &GroupClusteringMode::Full
        );
        assert_eq!(sorted.output_ordering(), Some(&ordering));
        assert_eq!(sorted.pipeline_behavior(), EmissionType::Incremental);

        let unordered = sorted.replace_children(
            vec![original_input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let unordered_aggregate = unordered.downcast_ref::<AggregateExec>().unwrap();
        assert_eq!(
            unordered_aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );
        assert_eq!(unordered.maintains_input_order(), vec![false]);
        assert!(unordered.output_ordering().is_none());
        assert_eq!(unordered.pipeline_behavior(), EmissionType::Final);
        Ok(())
    }

    /// Ensures `ClusteredSingleAggregateStream` is used for ordered raw input.
    #[tokio::test]
    async fn ordered_single_aggregate_planning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sort_col", DataType::Int32, false),
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let input_batches = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1, 1, 1])),
                    Arc::new(Int32Array::from(vec![10, 11, 10])),
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                ],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![2, 2])),
                    Arc::new(Int32Array::from(vec![20, 21])),
                    Arc::new(Int64Array::from(vec![4, 5])),
                ],
            )?,
        ];
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("sort_col", 0),
        ))])
        .unwrap();
        let input = TestMemoryExec::try_new(&[input_batches], Arc::clone(&schema), None)?
            .try_with_sort_information(vec![ordering])?;
        let input = Arc::new(TestMemoryExec::update_cache(&Arc::new(input)));
        let aggregate = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![
                (col("sort_col", &schema)?, "sort_col".to_string()),
                (col("group_col", &schema)?, "group_col".to_string()),
            ]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("value_col", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("SUM(value_col)")
                    .build()?,
            )],
            vec![None],
            input,
            Arc::clone(&schema),
        )?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::Partial(vec![0])
        );

        let task_ctx = new_hash_ctx(2);
        let stream = aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredSingleAggregate(_)));
        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;
        assert_snapshot!(batches_to_sort_string(&output), @r"
+----------+-----------+----------------+
| sort_col | group_col | SUM(value_col) |
+----------+-----------+----------------+
| 1        | 10        | 4              |
| 1        | 11        | 2              |
| 2        | 20        | 4              |
| 2        | 21        | 5              |
+----------+-----------+----------------+
");

        let finite_memory_task_ctx = new_finite_memory_hash_ctx(2, 1024 * 1024)?;
        let stream = aggregate.execute_typed(0, &finite_memory_task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredSingleAggregate(_)));

        Ok(())
    }

    #[test]
    fn partial_reduce_does_not_use_group_clustering() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        ))])
        .unwrap();
        let ordered_input =
            TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
                .try_with_sort_information(vec![ordering])?;
        let grouped_input =
            TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
                .try_with_grouping_information(vec![vec![col("a", &schema)?]])?;

        for input in [ordered_input, grouped_input] {
            assert!(
                input
                    .properties()
                    .equivalence_properties()
                    .grouping_satisfy([col("a", &schema)?])?
            );
            let partial_reduce = AggregateExec::try_new(
                AggregateMode::PartialReduce,
                PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]),
                vec![Arc::new(
                    AggregateExprBuilder::new(sum_udaf(), vec![col("b", &schema)?])
                        .schema(Arc::clone(&schema))
                        .alias("SUM(b)")
                        .build()?,
                )],
                vec![None],
                Arc::new(input),
                Arc::clone(&schema),
            )?;

            assert_eq!(
                partial_reduce.group_clustering_mode(),
                &GroupClusteringMode::None
            );
            assert_eq!(partial_reduce.maintains_input_order(), vec![false]);
            assert!(
                partial_reduce.properties().output_ordering().is_none(),
                "partial reduce advertised an ordering it does not maintain: {:?}",
                partial_reduce.properties().output_ordering()
            );

            let stream = partial_reduce.execute_typed(0, &new_hash_ctx(1024))?;
            assert!(matches!(stream, StreamType::PartialReduceHash(_)));
        }

        Ok(())
    }

    #[tokio::test]
    async fn multiple_group_masks_do_not_use_group_clustering() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let a = col("a", &schema)?;
        let b = col("b", &schema)?;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 2, 1])),
                Arc::new(Int32Array::from(vec![20, 20, 10])),
                Arc::new(Int64Array::from(vec![10, 20, 40])),
            ],
        )?;
        let input = TestMemoryExec::try_new(&[vec![batch]], Arc::clone(&schema), None)?;
        let grouped_input = input
            .clone()
            .try_with_grouping_information(vec![vec![Arc::clone(&a), Arc::clone(&b)]])?;
        // Repeating a mask repeats the keys, so input grouping does not prove
        // contiguity after the masks are expanded.
        let group_by = PhysicalGroupBy::new(
            vec![(a, "a".to_string()), (b, "b".to_string())],
            vec![],
            vec![vec![false, false]; 2],
            false,
        );
        let aggr_expr = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(value)")
                .build()?,
        );

        for input in [input, grouped_input] {
            let aggregate = AggregateExec::try_new(
                AggregateMode::Single,
                group_by.clone(),
                vec![Arc::clone(&aggr_expr)],
                vec![None],
                Arc::new(input),
                Arc::clone(&schema),
            )?;
            let output = collect(aggregate.execute(0, new_hash_ctx(1024))?).await?;
            allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&output), @r"
            +---+----+------------+
            | a | b  | SUM(value) |
            +---+----+------------+
            | 1 | 10 | 80         |
            | 2 | 20 | 60         |
            +---+----+------------+
            ");
            }
            assert_eq!(
                aggregate.group_clustering_mode(),
                &GroupClusteringMode::None
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn nulling_group_mask_does_not_use_group_clustering() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let a = col("a", &schema)?;
        let b = col("b", &schema)?;
        let batches = [(1, 1, 10), (2, 2, 20), (3, 1, 30)]
            .into_iter()
            .map(|(a, b, value)| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int32Array::from(vec![a])),
                        Arc::new(Int32Array::from(vec![b])),
                        Arc::new(Int64Array::from(vec![value])),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let input = TestMemoryExec::try_new(&[batches], Arc::clone(&schema), None)?;
        let grouped_input = input
            .clone()
            .try_with_grouping_information(vec![vec![Arc::clone(&a), Arc::clone(&b)]])?;
        // Nulling a turns distinct input tuples into (NULL, 1), (NULL, 2),
        // (NULL, 1), which are no longer contiguous.
        let group_by = PhysicalGroupBy::new(
            vec![(a, "a".to_string()), (b, "b".to_string())],
            vec![
                (lit(ScalarValue::Int32(None)), "a".to_string()),
                (lit(ScalarValue::Int32(None)), "b".to_string()),
            ],
            vec![vec![true, false]],
            false,
        );
        let aggr_expr = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(value)")
                .build()?,
        );

        for input in [input, grouped_input] {
            let aggregate = AggregateExec::try_new(
                AggregateMode::Single,
                group_by.clone(),
                vec![Arc::clone(&aggr_expr)],
                vec![None],
                Arc::new(input),
                Arc::clone(&schema),
            )?;
            let output = collect(aggregate.execute(0, new_hash_ctx(1024))?).await?;
            allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&output), @r"
            +---+---+------------+
            | a | b | SUM(value) |
            +---+---+------------+
            |   | 1 | 40         |
            |   | 2 | 20         |
            +---+---+------------+
            ");
            }
            assert_eq!(
                aggregate.group_clustering_mode(),
                &GroupClusteringMode::None
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn constant_only_grouping_uses_final_emission() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 1])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )?;
        let input = TestMemoryExec::try_new_exec(
            &[vec![batch.clone(), batch]],
            Arc::clone(&schema),
            None,
        )?;
        let predicate = binary(col("key", &schema)?, Operator::Eq, lit(1i32), &schema)?;
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExecBuilder::new(predicate, input).build()?);

        // Cover both a literal and a column known to be constant after filtering.
        for key in [lit(1i32), col("key", &schema)?] {
            assert!(
                input
                    .equivalence_properties()
                    .grouping_satisfy([Arc::clone(&key)])?
            );
            let aggregate = AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![(key, "key".to_string())]),
                vec![Arc::new(
                    AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                        .schema(Arc::clone(&schema))
                        .alias("SUM(value)")
                        .build()?,
                )],
                vec![None],
                Arc::clone(&input),
                Arc::clone(&schema),
            )?;
            assert_eq!(
                aggregate.group_clustering_mode(),
                &GroupClusteringMode::None
            );
            assert_eq!(aggregate.cache().emission_type, EmissionType::Final);

            let stream = aggregate.execute_typed(0, &new_hash_ctx(1024))?;
            assert!(matches!(stream, StreamType::SingleHash(_)));
            let output = collect(stream.into()).await?;
            allow_duplicates! {
            assert_snapshot!(batches_to_string(&output), @r"
            +-----+------------+
            | key | SUM(value) |
            +-----+------------+
            | 1   | 60         |
            +-----+------------+
            ");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn constant_grouping_expr_is_not_a_completion_boundary() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("market", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![None, Some(10), Some(10)])),
                Arc::new(StringArray::from(vec![Some("US"), Some("US"), Some("US")])),
                Arc::new(Int64Array::from(vec![3, 1, 2])),
            ],
        )?;

        let build_aggregate = |input: Arc<dyn ExecutionPlan>| -> Result<AggregateExec> {
            let predicate =
                binary(col("market", &schema)?, Operator::Eq, lit("US"), &schema)?;
            let input = Arc::new(FilterExecBuilder::new(predicate, input).build()?);
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![
                    (col("key", &schema)?, "key".to_string()),
                    (col("market", &schema)?, "market".to_string()),
                ]),
                vec![Arc::new(
                    AggregateExprBuilder::new(count_udaf(), vec![col("value", &schema)?])
                        .schema(Arc::clone(&schema))
                        .alias("COUNT(value)")
                        .build()?,
                )],
                vec![None],
                input,
                Arc::clone(&schema),
            )
        };

        let unordered_input = TestMemoryExec::try_new_exec(
            &[vec![batch.clone()]],
            Arc::clone(&schema),
            None,
        )?;
        let aggregate = build_aggregate(unordered_input)?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );
        assert_eq!(
            aggregate.schema().as_ref(),
            &Schema::new(vec![
                Field::new("key", DataType::Int32, true),
                Field::new("market", DataType::Utf8, true),
                Field::new("COUNT(value)", DataType::Int64, false),
            ])
        );

        let output =
            collect(aggregate.execute(0, Arc::new(TaskContext::default()))?).await?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_snapshot!(batches_to_sort_string(&output), @r"
+-----+--------+--------------+
| key | market | COUNT(value) |
+-----+--------+--------------+
|     | US     | 1            |
| 10  | US     | 2            |
+-----+--------+--------------+
");

        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("key", 0),
        ))])
        .unwrap();
        let ordered_input =
            TestMemoryExec::try_new(&[vec![batch]], Arc::clone(&schema), None)?
                .try_with_sort_information(vec![ordering])?;
        let ordered_input =
            Arc::new(TestMemoryExec::update_cache(&Arc::new(ordered_input)));
        let aggregate = build_aggregate(ordered_input)?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::Full
        );

        Ok(())
    }

    /// Partial-reduce aggregate over one input batch of partial states, reducing
    /// to groups `1, 2, 3` with sums `50, 20, 30`.
    fn partial_reduce_test_aggregate() -> Result<AggregateExec> {
        partial_reduce_test_aggregate_with_input(
            vec![1, 2, 1, 3],
            vec![10.0, 20.0, 40.0, 30.0],
            1,
        )
    }

    /// Partial-reduce `SUM(b) GROUP BY a` over `num_input_batches` identical
    /// input batches of partial states with group keys `a` and partial sums `b`.
    fn partial_reduce_test_aggregate_with_input(
        a: Vec<u32>,
        b: Vec<f64>,
        num_input_batches: usize,
    ) -> Result<AggregateExec> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(b)")
                .build()?,
        )];

        let empty_input =
            TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            aggregates.clone(),
            vec![None],
            empty_input,
            Arc::clone(&schema),
        )?;
        let partial_schema = partial.schema();
        let partial_state_batch = RecordBatch::try_new(
            Arc::clone(&partial_schema),
            vec![
                Arc::new(UInt32Array::from(a)),
                Arc::new(Float64Array::from(b)),
            ],
        )?;
        let partial_reduce_input = TestMemoryExec::try_new_exec(
            &[vec![partial_state_batch; num_input_batches]],
            Arc::clone(&partial_schema),
            None,
        )?;

        AggregateExec::try_new(
            AggregateMode::PartialReduce,
            group_by,
            aggregates,
            vec![None],
            partial_reduce_input,
            partial_schema,
        )
    }

    /// Partial-reduce aggregation uses [`PartialReduceHashAggregateStream`].
    #[tokio::test]
    async fn partial_reduce_aggregate_planning() -> Result<()> {
        let partial_reduce = partial_reduce_test_aggregate()?;
        let task_ctx =
            Arc::new(TaskContext::default().with_session_config(SessionConfig::new()));

        let stream = partial_reduce.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::PartialReduceHash(_)));
        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        Ok(())
    }

    /// Partial-reduce hash aggregation emits its accumulated partial states early
    /// under memory pressure instead of failing, and the early-emitted states
    /// still merge into the correct result.
    #[tokio::test]
    async fn partial_reduce_aggregate_with_memory_limit_emits_early() -> Result<()> {
        let num_input_batches = 3;
        // Enough groups per batch to outgrow the initial table, even after it is
        // recreated empty by an early emit.
        let num_groups = 256;
        let partial_reduce = partial_reduce_test_aggregate_with_input(
            (0..num_groups).collect(),
            (0..num_groups).map(f64::from).collect(),
            num_input_batches,
        )?;
        // Fits only the initial table, so every input batch triggers an early emit.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(initial_reservation(&partial_reduce)?, 1.0)
            .build_arc()?;
        // A batch size smaller than the number of flushed groups also covers
        // splitting one flush across several output batches.
        let batch_size = 100;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(hash_session_config(batch_size))
                .with_runtime(runtime),
        );

        let stream = partial_reduce.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::PartialReduceHash(_)));
        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;

        assert_eq!(
            partial_reduce
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize(),
            num_input_batches
        );

        // The table is flushed after every input batch, so every group is emitted
        // once per input batch instead of being merged into a single row. Each
        // flush of 256 groups is sliced into batches of 100, 100 and 56 rows.
        let batch_rows: Vec<_> = output.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(batch_rows, [100, 100, 56].repeat(num_input_batches));
        let output = concat_batches(&output[0].schema(), &output)?;
        let a = output.column(0).as_primitive::<UInt32Type>();
        let sums = output.column(1).as_primitive::<Float64Type>();
        for row in 0..output.num_rows() {
            assert_eq!(sums.value(row), f64::from(a.value(row)));
        }
        // Each flush contains every group exactly once.
        for flush in a.values().chunks(num_groups as usize) {
            let mut keys = flush.to_vec();
            keys.sort_unstable();
            assert_eq!(keys, (0..num_groups).collect::<Vec<_>>());
        }

        Ok(())
    }

    /// Same shape as [`partial_reduce_test_aggregate_with_input`], but with multiple
    /// group keys.
    fn partial_reduce_test_aggregate_rows_multi_group_keys(
        num_input_batches: usize,
    ) -> Result<AggregateExec> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("n", DataType::Null, true),
            Field::new("b", DataType::Float64, false),
        ]));
        let group_by = PhysicalGroupBy::new_single(vec![
            (col("a", &schema)?, "a".to_string()),
            (col("n", &schema)?, "n".to_string()),
        ]);
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(b)")
                .build()?,
        )];

        let empty_input =
            TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            aggregates.clone(),
            vec![None],
            empty_input,
            Arc::clone(&schema),
        )?;
        let partial_schema = partial.schema();
        let partial_state_batch = RecordBatch::try_new(
            Arc::clone(&partial_schema),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 1, 3])),
                Arc::new(NullArray::new(4)),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 40.0, 30.0])),
            ],
        )?;
        let partial_reduce_input = TestMemoryExec::try_new_exec(
            &[vec![partial_state_batch; num_input_batches]],
            Arc::clone(&partial_schema),
            None,
        )?;

        AggregateExec::try_new(
            AggregateMode::PartialReduce,
            group_by,
            aggregates,
            vec![None],
            partial_reduce_input,
            partial_schema,
        )
    }

    #[tokio::test]
    async fn partial_reduce_aggregate_with_memory_limit_emits_early_multi_group_keys()
    -> Result<()> {
        let num_input_batches = 3;
        let partial_reduce =
            partial_reduce_test_aggregate_rows_multi_group_keys(num_input_batches)?;

        // Pin the representation: this is exactly the condition
        // `new_group_values` uses to pick `GroupValuesRows` over
        // `GroupValuesColumn`. If a `Null` `GroupColumn` is ever added, this
        // assertion fires and the test stops covering the row-encoded path.
        let group_schema = partial_reduce
            .group_by()
            .group_schema(&partial_reduce.schema())?;
        assert!(
            !group_values::multi_group_by::supported_schema(&group_schema),
            "expected the Null group column to force the GroupValuesRows fallback"
        );

        // Fits only the initial table, so every input batch triggers an early emit.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(initial_reservation(&partial_reduce)?, 1.0)
            .build_arc()?;
        let batch_size = 2;
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(hash_session_config(batch_size))
                .with_runtime(runtime),
        );

        let stream = partial_reduce.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::PartialReduceHash(_)));
        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;

        // One flush per input batch. The memory limit only fits the table, so
        // holding the materialized flush while slicing it does not fit and each
        // flush is emitted whole instead of in `batch_size` slices.
        assert_eq!(output.len(), num_input_batches);
        assert!(output.iter().all(|batch| batch.num_rows() == 3));
        assert_snapshot!(batches_to_string(&output), @r"
        +---+---+-------------+
        | a | n | SUM(b)[sum] |
        +---+---+-------------+
        | 1 |   | 50.0        |
        | 2 |   | 20.0        |
        | 3 |   | 30.0        |
        | 1 |   | 50.0        |
        | 2 |   | 20.0        |
        | 3 |   | 30.0        |
        | 1 |   | 50.0        |
        | 2 |   | 20.0        |
        | 3 |   | 30.0        |
        +---+---+-------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn unsorted_contiguous_groups_use_incremental_emission() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("time_bin", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        // Every grouping tuple occupies one contiguous range in a single
        // partition, with (2, 20) spanning both batches. Tuple order resets
        // within the second batch, so (key, time_bin) is not globally sorted.
        let input_batches = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1, 1, 2])),
                    Arc::new(Int64Array::from(vec![20, 20, 20])),
                    Arc::new(Int64Array::from(vec![10, 20, 30])),
                ],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![2, 1, 1, 2, 2])),
                    Arc::new(Int64Array::from(vec![20, 0, 0, 0, 0])),
                    Arc::new(Int64Array::from(vec![40, 50, 60, 70, 80])),
                ],
            )?,
        ];
        let key = col("key", &schema)?;
        let time_bin = col("time_bin", &schema)?;
        let group_by = PhysicalGroupBy::new_single(vec![
            (Arc::clone(&key), "key".to_string()),
            (Arc::clone(&time_bin), "time_bin".to_string()),
        ]);
        let aggr_expr = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(value)")
                .build()?,
        );
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&schema));
        eq_properties.add_groupings([vec![key, time_bin]]);
        let input = Arc::new(
            BarrierExec::new(vec![input_batches], Arc::clone(&schema))
                .without_start_barrier()
                .with_batch_barrier()
                .with_equivalence_properties(eq_properties)
                .with_log(false),
        );
        assert_eq!(
            input.properties().output_partitioning().partition_count(),
            1
        );

        let aggregate = AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![aggr_expr],
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            schema,
        )?;

        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::Full
        );
        assert_eq!(aggregate.cache().emission_type, EmissionType::Incremental);
        assert!(
            aggregate
                .cache()
                .equivalence_properties()
                .geq_class()
                .is_empty()
        );
        assert!(aggregate.cache().output_ordering().is_none());

        let task_ctx = new_hash_ctx(1024);
        let stream = aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredSingleAggregate(_)));
        let mut stream: SendableRecordBatchStream = stream.into();
        input.wait_batch().await;
        // The second batch and EOF remain blocked until the first completed
        // group has been emitted.
        let first =
            tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
                .await
                .expect("completed group was not emitted before the next input batch")
                .expect("stream ended before the next input batch")?;
        assert_snapshot!(batches_to_string(std::slice::from_ref(&first)), @r"
+-----+----------+------------+
| key | time_bin | SUM(value) |
+-----+----------+------------+
| 1   | 20       | 30         |
+-----+----------+------------+
");
        input.wait_batch().await;
        let mut output = vec![first];
        output.extend(collect(stream).await?);
        assert_snapshot!(batches_to_sort_string(&output), @r"
+-----+----------+------------+
| key | time_bin | SUM(value) |
+-----+----------+------------+
| 1   | 0        | 110        |
| 1   | 20       | 30         |
| 2   | 0        | 150        |
| 2   | 20       | 70         |
+-----+----------+------------+
");

        Ok(())
    }

    #[tokio::test]
    async fn grouped_input_uses_clustered_partial_and_single_partitioned() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = |keys: Vec<i32>, values: Vec<i64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(keys)),
                    Arc::new(Int64Array::from(values)),
                ],
            )
        };
        // Groups are contiguous within each partition but not sorted. Key 1 spans
        // a batch boundary, and keys 2 and 3 occur in both partitions.
        let partitions = vec![
            vec![
                batch(vec![2, 1], vec![1, 2])?,
                batch(vec![1, 3], vec![3, 4])?,
            ],
            vec![batch(vec![3, 3, 2], vec![5, 6, 7])?],
        ];
        let key = col("key", &schema)?;
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            TestMemoryExec::try_new(&partitions, Arc::clone(&schema), None)?
                .try_with_grouping_information(vec![vec![Arc::clone(&key)]])?,
        );
        let group_by = PhysicalGroupBy::new_single(vec![(key, "key".to_string())]);
        let aggr_expr = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("SUM(value)")
                .build()?,
        );
        let task_ctx = new_hash_ctx(1024);

        let single_partitioned = AggregateExec::try_new(
            AggregateMode::SinglePartitioned,
            group_by.clone(),
            vec![Arc::clone(&aggr_expr)],
            vec![None],
            Arc::clone(&input),
            Arc::clone(&schema),
        )?;
        assert_eq!(
            single_partitioned.group_clustering_mode(),
            &GroupClusteringMode::Full
        );
        assert!(matches!(
            single_partitioned.execute_typed(0, &task_ctx)?,
            StreamType::ClusteredSingleAggregate(_)
        ));

        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggr_expr)],
            vec![None],
            input,
            Arc::clone(&schema),
        )?);
        assert_eq!(partial.group_clustering_mode(), &GroupClusteringMode::Full);
        assert!(matches!(
            partial.execute_typed(0, &task_ctx)?,
            StreamType::ClusteredPartialAggregate(_)
        ));

        let final_aggregate = AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggr_expr],
            vec![None],
            Arc::new(CoalescePartitionsExec::new(partial)),
            schema,
        )?;
        let output = collect(final_aggregate.execute(0, task_ctx)?).await?;
        assert_snapshot!(batches_to_sort_string(&output), @r"
        +-----+------------+
        | key | SUM(value) |
        +-----+------------+
        | 1   | 5          |
        | 2   | 8          |
        | 3   | 15         |
        +-----+------------+
        ");
        Ok(())
    }

    #[test]
    fn grouped_date_bin_projects_to_aggregate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("time", DataType::Timestamp(TimeUnit::Second, None), false),
        ]));
        let time_bin_expr = || -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(ScalarFunctionExpr::try_new(
                date_bin(),
                vec![
                    lit(ScalarValue::new_interval_dt(0, 10_000)),
                    col("time", &schema)?,
                ],
                &schema,
                Arc::new(ConfigOptions::default()),
            )?))
        };
        let input = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?
            .try_with_grouping_information(vec![vec![
                col("key", &schema)?,
                time_bin_expr()?,
            ]])?;
        let projection = ProjectionExec::try_new(
            [
                ProjectionExpr::new(col("key", &schema)?, "key"),
                // Build this expression independently from the source
                // assertion so the test exercises semantic expression matching.
                ProjectionExpr::new(time_bin_expr()?, "time_bin"),
            ],
            Arc::new(input),
        )?;

        let projected_schema = projection.schema();
        let key = col("key", &projected_schema)?;
        let time_bin = col("time_bin", &projected_schema)?;
        assert!(
            projection
                .properties()
                .equivalence_properties()
                .grouping_satisfy([Arc::clone(&key), Arc::clone(&time_bin)])?
        );
        let aggregate = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![
                (key, "key".to_string()),
                (time_bin, "time_bin".to_string()),
            ]),
            vec![],
            vec![],
            Arc::new(projection),
            projected_schema,
        )?;

        assert!(aggregate.input().output_ordering().is_none());
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::Full
        );
        assert_eq!(aggregate.cache().emission_type, EmissionType::Incremental);
        Ok(())
    }

    /// Ensures for ordered input, `ClusteredPartialAggregateStream` is used.
    #[tokio::test]
    async fn ordered_partial_aggregate_planning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sort_col", DataType::Int32, false),
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));

        let input_batches = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1, 1, 1])),
                    Arc::new(Int32Array::from(vec![10, 11, 10])),
                    Arc::new(Int64Array::from(vec![1, 1, 1])),
                ],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![2, 2])),
                    Arc::new(Int32Array::from(vec![20, 21])),
                    Arc::new(Int64Array::from(vec![1, 1])),
                ],
            )?,
        ];
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("sort_col", 0),
        ))])
        .unwrap();
        let input = TestMemoryExec::try_new(&[input_batches], Arc::clone(&schema), None)?
            .try_with_sort_information(vec![ordering])?;
        let input = Arc::new(TestMemoryExec::update_cache(&Arc::new(input)));

        let group_by = PhysicalGroupBy::new_single(vec![
            (col("sort_col", &schema)?, "sort_col".to_string()),
            (col("group_col", &schema)?, "group_col".to_string()),
        ]);
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("COUNT(value_col)")
                .build()?,
        )];
        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            aggr_expr,
            vec![None],
            input,
            Arc::clone(&schema),
        )?;
        assert!(matches!(
            aggregate.group_clustering_mode(),
            GroupClusteringMode::Partial(_)
        ));

        let task_ctx = new_hash_ctx(2);
        let stream = aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredPartialAggregate(_)));

        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;
        assert_accumulator_phase_times(&aggregate, &["update", "state"]);
        assert_snapshot!(batches_to_sort_string(&output), @r"
+----------+-----------+-------------------------+
| sort_col | group_col | COUNT(value_col)[count] |
+----------+-----------+-------------------------+
| 1        | 10        | 2                       |
| 1        | 11        | 1                       |
| 2        | 20        | 1                       |
| 2        | 21        | 1                       |
+----------+-----------+-------------------------+
");

        // Clustered partial aggregation supports finite memory.
        let finite_memory_task_ctx = new_finite_memory_hash_ctx(2, 1024 * 1024)?;
        let stream = aggregate.execute_typed(0, &finite_memory_task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredPartialAggregate(_)));

        Ok(())
    }

    /// Ensures for ordered input, `ClusteredFinalAggregateStream` is used.
    #[tokio::test]
    async fn ordered_final_aggregate_planning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]);
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("COUNT(value)")
                .build()?,
        )];

        let empty_input =
            TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let partial_aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            aggr_expr.clone(),
            vec![None],
            empty_input,
            Arc::clone(&schema),
        )?;
        let partial_schema = partial_aggregate.schema();
        let partial_state_batch = RecordBatch::try_new(
            Arc::clone(&partial_schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2, 3])),
                Arc::new(Int64Array::from(vec![2, 3, 5, 7])),
            ],
        )?;
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("key", 0),
        ))])
        .unwrap();
        let final_input =
            TestMemoryExec::try_new(&[vec![partial_state_batch]], partial_schema, None)?
                .try_with_sort_information(vec![ordering])?;
        let final_input = Arc::new(TestMemoryExec::update_cache(&Arc::new(final_input)));

        let final_aggregate = AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            aggr_expr,
            vec![None],
            final_input,
            Arc::clone(&schema),
        )?;
        assert_eq!(
            final_aggregate.group_clustering_mode(),
            &GroupClusteringMode::Full
        );

        let task_ctx = new_hash_ctx(2);
        let stream = final_aggregate.execute_typed(0, &task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredFinalAggregate(_)));

        let stream: SendableRecordBatchStream = stream.into();
        let output = collect(stream).await?;
        assert_accumulator_phase_times(&final_aggregate, &["merge", "evaluate"]);
        assert_snapshot!(batches_to_sort_string(&output), @r"
+-----+--------------+
| key | COUNT(value) |
+-----+--------------+
| 1   | 5            |
| 2   | 5            |
| 3   | 7            |
+-----+--------------+
");

        // Clustered final aggregation supports finite memory.
        let finite_memory_task_ctx = new_finite_memory_hash_ctx(2, 1024 * 1024)?;
        let stream = final_aggregate.execute_typed(0, &finite_memory_task_ctx)?;
        assert!(matches!(stream, StreamType::ClusteredFinalAggregate(_)));

        Ok(())
    }

    #[tokio::test]
    async fn ordered_partial_aggregate_partially_sorted_no_emit_panic() -> Result<()> {
        // Reproducer for #20445: emitting from PartiallySorted input must not
        // drain more groups than the completed sort boundary allows.
        let schema = Arc::new(Schema::new(vec![
            Field::new("sort_col", DataType::Int32, false),
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));

        // All rows share sort_col=1, so there is no completed sort boundary
        // inside this batch even though there are many distinct groups.
        let n = 256;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1; n])),
                Arc::new(Int32Array::from((0..n as i32).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(vec![1; n])),
            ],
        )?;

        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("sort_col", 0),
        ))])
        .unwrap();
        let input = TestMemoryExec::try_new(&[vec![batch]], Arc::clone(&schema), None)?
            .try_with_sort_information(vec![ordering])?;
        let input = Arc::new(TestMemoryExec::update_cache(&Arc::new(input)));

        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![
                (col("sort_col", &schema)?, "sort_col".to_string()),
                (col("group_col", &schema)?, "group_col".to_string()),
            ]),
            vec![Arc::new(
                AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("count_value")
                    .build()?,
            )],
            vec![None],
            input,
            Arc::clone(&schema),
        )?;
        assert!(matches!(
            aggregate.group_clustering_mode(),
            GroupClusteringMode::Partial(_)
        ));

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(4096, 1.0)
            .build_arc()?;
        let session_config = SessionConfig::new().with_batch_size(128).set(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            &ScalarValue::UInt64(Some(u64::MAX)),
        );
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_runtime(runtime)
                .with_session_config(session_config),
        );

        let mut stream: SendableRecordBatchStream =
            ClusteredPartialAggregateStream::new(&aggregate, &task_ctx, 0)?.into_stream();

        while let Some(result) = stream.next().await {
            if let Err(e) = result {
                if e.to_string().contains("Resources exhausted") {
                    break;
                }
                return Err(e);
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel_without_groups() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float64, true)]));

        let groups = PhysicalGroupBy::default();

        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(avg_udaf(), vec![col("a", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("AVG(a)")
                .build()?,
        )];

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let refs = blocking_exec.refs();
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            aggregates.clone(),
            vec![None],
            blocking_exec,
            schema,
        )?);

        let fut = crate::collect(aggregate_exec, task_ctx);
        let mut fut = fut.boxed();

        assert_is_pending(&mut fut);
        drop(fut);
        assert_strong_count_converges_to_zero(refs).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel_with_groups() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Float64, true),
        ]));

        let groups =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);

        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
            AggregateExprBuilder::new(avg_udaf(), vec![col("b", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("AVG(b)")
                .build()?,
        )];

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let refs = blocking_exec.refs();
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups,
            aggregates.clone(),
            vec![None],
            blocking_exec,
            schema,
        )?);

        let fut = crate::collect(aggregate_exec, task_ctx);
        let mut fut = fut.boxed();

        assert_is_pending(&mut fut);
        drop(fut);
        assert_strong_count_converges_to_zero(refs).await;

        Ok(())
    }

    #[tokio::test]
    async fn run_first_last_multi_partitions() -> Result<()> {
        for is_first_acc in [false, true] {
            for spill in [false, true] {
                first_last_multi_partitions(is_first_acc, spill).await?
            }
        }
        Ok(())
    }

    // FIRST_VALUE(b ORDER BY b <SortOptions>)
    fn test_first_value_agg_expr(
        schema: &Schema,
        sort_options: SortOptions,
    ) -> Result<Arc<AggregateFunctionExpr>> {
        let order_bys = vec![PhysicalSortExpr {
            expr: col("b", schema)?,
            options: sort_options,
        }];
        let args = [col("b", schema)?];

        AggregateExprBuilder::new(first_value_udaf(), args.to_vec())
            .order_by(order_bys)
            .schema(Arc::new(schema.clone()))
            .alias(String::from("first_value(b) ORDER BY [b ASC NULLS LAST]"))
            .build()
            .map(Arc::new)
    }

    // LAST_VALUE(b ORDER BY b <SortOptions>)
    fn test_last_value_agg_expr(
        schema: &Schema,
        sort_options: SortOptions,
    ) -> Result<Arc<AggregateFunctionExpr>> {
        let order_bys = vec![PhysicalSortExpr {
            expr: col("b", schema)?,
            options: sort_options,
        }];
        let args = [col("b", schema)?];
        AggregateExprBuilder::new(last_value_udaf(), args.to_vec())
            .order_by(order_bys)
            .schema(Arc::new(schema.clone()))
            .alias(String::from("last_value(b) ORDER BY [b ASC NULLS LAST]"))
            .build()
            .map(Arc::new)
    }

    fn first_value_agg_expr(
        schema: &SchemaRef,
        column: &str,
        alias: &str,
        human_display: Option<&str>,
        human_display_alias: Option<&str>,
    ) -> Result<AggregateFunctionExpr> {
        let mut builder =
            AggregateExprBuilder::new(first_value_udaf(), vec![col(column, schema)?])
                .order_by(vec![PhysicalSortExpr {
                    expr: col(column, schema)?,
                    options: SortOptions::new(false, false),
                }])
                .schema(Arc::clone(schema))
                .alias(alias);

        if let Some(human_display) = human_display {
            builder = builder.human_display(human_display);
        }
        if let Some(human_display_alias) = human_display_alias {
            builder = builder.human_display_alias(human_display_alias);
        }

        builder.build()
    }

    #[test]
    fn test_reverse_expr_preserves_aliased_human_display() -> Result<()> {
        let schema = create_test_schema()?;
        let agg = first_value_agg_expr(
            &schema,
            "b",
            "agg",
            Some("first_value(b) ORDER BY [b ASC NULLS LAST]"),
            Some("agg"),
        )?;

        let reversed = agg.reverse_expr().expect("expected reverse expr");

        assert_eq!(reversed.name(), "agg");
        assert_eq!(reversed.human_display_alias(), Some("agg"));
        assert_eq!(
            format_tree_aggregate_expr(&reversed),
            "last_value(b) ORDER BY [b DESC NULLS FIRST] as agg"
        );
        assert_eq!(
            reversed.human_display(),
            Some("last_value(b) ORDER BY [b DESC NULLS FIRST]")
        );

        Ok(())
    }

    #[test]
    fn test_reverse_expr_does_not_rewrite_column_names_in_human_display() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "first_value_col",
            DataType::Int32,
            true,
        )]));
        let agg = first_value_agg_expr(
            &schema,
            "first_value_col",
            "agg",
            Some(
                "first_value(first_value_col) ORDER BY [first_value_col ASC NULLS LAST]",
            ),
            Some("agg"),
        )?;

        let reversed = agg.reverse_expr().expect("expected reverse expr");

        assert_eq!(reversed.name(), "agg");
        assert_eq!(
            reversed.human_display(),
            Some(
                "last_value(first_value_col) ORDER BY [first_value_col DESC NULLS FIRST]"
            )
        );
        assert_eq!(
            format_tree_aggregate_expr(&reversed),
            "last_value(first_value_col) ORDER BY [first_value_col DESC NULLS FIRST] as agg"
        );

        Ok(())
    }

    #[test]
    fn test_empty_human_display_is_treated_as_absent() -> Result<()> {
        let schema = create_test_schema()?;
        let agg = first_value_agg_expr(&schema, "b", "agg", Some(""), None)?;

        assert_eq!(agg.human_display(), None);
        assert_eq!(format_tree_aggregate_expr(&agg), "agg");

        Ok(())
    }

    #[test]
    fn test_human_display_alias_must_match_name() -> Result<()> {
        let schema = create_test_schema()?;
        let error = first_value_agg_expr(
            &schema,
            "b",
            "agg",
            Some("first_value(b) ORDER BY [b ASC NULLS LAST]"),
            Some("other_alias"),
        )
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("aggregate human_display_alias must match")
        );

        Ok(())
    }

    #[test]
    fn test_reverse_expr_preserves_non_aliased_display_path() -> Result<()> {
        let schema = create_test_schema()?;
        let agg = first_value_agg_expr(
            &schema,
            "b",
            "first_value(b) ORDER BY [b ASC NULLS LAST]",
            None,
            None,
        )?;

        let reversed = agg.reverse_expr().expect("expected reverse expr");

        assert_eq!(
            reversed.name(),
            "last_value(b) ORDER BY [b DESC NULLS FIRST]"
        );
        assert_eq!(reversed.human_display(), None);

        Ok(())
    }

    // This function constructs the physical plan below,
    //
    // "AggregateExec: mode=Final, gby=[a@0 as a], aggr=[FIRST_VALUE(b)]",
    // "  CoalescePartitionsExec",
    // "    AggregateExec: mode=Partial, gby=[a@0 as a], aggr=[FIRST_VALUE(b)], group_clustering_mode=None",
    // "      DataSourceExec: partitions=4, partition_sizes=[1, 1, 1, 1]",
    //
    // and checks whether the function `merge_batch` works correctly for
    // FIRST_VALUE and LAST_VALUE functions.
    async fn first_last_multi_partitions(is_first_acc: bool, spill: bool) -> Result<()> {
        let (schema, data) = some_data_v2();
        let partition1 = data[0].clone();
        let partition2 = data[1].clone();
        let partition3 = data[2].clone();
        let partition4 = data[3].clone();

        let groups =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);

        let sort_options = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = if is_first_acc {
            vec![test_first_value_agg_expr(&schema, sort_options)?]
        } else {
            vec![test_last_value_agg_expr(&schema, sort_options)?]
        };

        let memory_exec = TestMemoryExec::try_new_exec(
            &[
                vec![partition1],
                vec![partition2],
                vec![partition3],
                vec![partition4],
            ],
            Arc::clone(&schema),
            None,
        )?;
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            aggregates.clone(),
            vec![None],
            memory_exec,
            Arc::clone(&schema),
        )?);
        let coalesce =
            Arc::new(CoalescePartitionsExec::new(Arc::clone(&aggregate_exec) as _))
                as Arc<dyn ExecutionPlan>;
        let aggregate_final = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            groups,
            aggregates.clone(),
            vec![None],
            coalesce,
            schema,
        )?) as Arc<dyn ExecutionPlan>;

        let task_ctx = if spill {
            // The fair pool is shared by the four partial tables and the final
            // table, give each one its initial table plus a little
            new_spill_ctx(2, 5 * (initial_reservation(&aggregate_exec)? + 1000))
        } else {
            Arc::new(TaskContext::default())
        };

        let result = crate::collect(aggregate_final, task_ctx).await?;
        if is_first_acc {
            allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+--------------------------------------------+
            | a | first_value(b) ORDER BY [b ASC NULLS LAST] |
            +---+--------------------------------------------+
            | 2 | 0.0                                        |
            | 3 | 1.0                                        |
            | 4 | 3.0                                        |
            +---+--------------------------------------------+
            ");
            }
        } else {
            allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+-------------------------------------------+
            | a | last_value(b) ORDER BY [b ASC NULLS LAST] |
            +---+-------------------------------------------+
            | 2 | 3.0                                       |
            | 3 | 5.0                                       |
            | 4 | 6.0                                       |
            +---+-------------------------------------------+
            ");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_get_finest_requirements() -> Result<()> {
        let test_schema = create_test_schema()?;

        let options = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let col_a = &col("a", &test_schema)?;
        let col_b = &col("b", &test_schema)?;
        let col_c = &col("c", &test_schema)?;
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&test_schema));
        // Columns a and b are equal.
        eq_properties.add_equal_conditions(Arc::clone(col_a), Arc::clone(col_b))?;
        // Aggregate requirements are
        // [None], [a ASC], [a ASC, b ASC, c ASC], [a ASC, b ASC] respectively
        let order_by_exprs = vec![
            vec![],
            vec![PhysicalSortExpr {
                expr: Arc::clone(col_a),
                options,
            }],
            vec![
                PhysicalSortExpr {
                    expr: Arc::clone(col_a),
                    options,
                },
                PhysicalSortExpr {
                    expr: Arc::clone(col_b),
                    options,
                },
                PhysicalSortExpr {
                    expr: Arc::clone(col_c),
                    options,
                },
            ],
            vec![
                PhysicalSortExpr {
                    expr: Arc::clone(col_a),
                    options,
                },
                PhysicalSortExpr {
                    expr: Arc::clone(col_b),
                    options,
                },
            ],
        ];

        let common_requirement = vec![
            PhysicalSortRequirement::new(Arc::clone(col_a), Some(options)),
            PhysicalSortRequirement::new(Arc::clone(col_c), Some(options)),
        ];
        let mut aggr_exprs = order_by_exprs
            .into_iter()
            .map(|order_by_expr| {
                AggregateExprBuilder::new(array_agg_udaf(), vec![Arc::clone(col_a)])
                    .alias("a")
                    .order_by(order_by_expr)
                    .schema(Arc::clone(&test_schema))
                    .build()
                    .map(Arc::new)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let group_by = PhysicalGroupBy::new_single(vec![]);
        let result = get_finer_aggregate_exprs_requirement(
            &mut aggr_exprs,
            &group_by,
            &eq_properties,
            &AggregateMode::Partial,
        )?;
        assert_eq!(result, common_requirement);
        Ok(())
    }

    #[test]
    fn test_agg_exec_same_schema() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float32, true),
        ]));

        let col_a = col("a", &schema)?;
        let option_desc = SortOptions {
            descending: true,
            nulls_first: true,
        };
        let groups = PhysicalGroupBy::new_single(vec![(col_a, "a".to_string())]);

        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![
            test_first_value_agg_expr(&schema, option_desc)?,
            test_last_value_agg_expr(&schema, option_desc)?,
        ];
        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups,
            aggregates,
            vec![None, None],
            Arc::clone(&blocking_exec) as Arc<dyn ExecutionPlan>,
            schema,
        )?);
        let new_agg = Arc::clone(&aggregate_exec).replace_children(
            vec![blocking_exec],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        assert_eq!(new_agg.schema(), aggregate_exec.schema());
        Ok(())
    }

    #[tokio::test]
    async fn test_agg_exec_group_by_const() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float32, true),
            Field::new("const", DataType::Int32, false),
        ]));

        let col_a = col("a", &schema)?;
        let col_b = col("b", &schema)?;
        let const_expr = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));

        let groups = PhysicalGroupBy::new(
            vec![
                (col_a, "a".to_string()),
                (col_b, "b".to_string()),
                (const_expr, "const".to_string()),
            ],
            vec![
                (
                    Arc::new(Literal::new(ScalarValue::Float32(None))),
                    "a".to_string(),
                ),
                (
                    Arc::new(Literal::new(ScalarValue::Float32(None))),
                    "b".to_string(),
                ),
                (
                    Arc::new(Literal::new(ScalarValue::Int32(None))),
                    "const".to_string(),
                ),
            ],
            vec![
                vec![false, true, true],
                vec![true, false, true],
                vec![true, true, false],
            ],
            true,
        );

        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![
            AggregateExprBuilder::new(count_udaf(), vec![lit(1)])
                .schema(Arc::clone(&schema))
                .alias("1")
                .build()
                .map(Arc::new)?,
        ];

        let input_batches = (0..4)
            .map(|_| {
                let a = Arc::new(Float32Array::from(vec![0.; 8192]));
                let b = Arc::new(Float32Array::from(vec![0.; 8192]));
                let c = Arc::new(Int32Array::from(vec![1; 8192]));

                RecordBatch::try_new(Arc::clone(&schema), vec![a, b, c]).unwrap()
            })
            .collect();

        let input =
            TestMemoryExec::try_new_exec(&[input_batches], Arc::clone(&schema), None)?;

        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            groups,
            aggregates.clone(),
            vec![None],
            input,
            schema,
        )?);

        let output =
            collect(aggregate_exec.execute(0, Arc::new(TaskContext::default()))?).await?;

        allow_duplicates! {
        assert_snapshot!(batches_to_sort_string(&output), @r"
        +-----+-----+-------+---------------+-------+
        | a   | b   | const | __grouping_id | 1     |
        +-----+-----+-------+---------------+-------+
        |     |     | 1     | 6             | 32768 |
        |     | 0.0 |       | 5             | 32768 |
        | 0.0 |     |       | 3             | 32768 |
        +-----+-----+-------+---------------+-------+
        ");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_agg_exec_struct_of_dicts() -> Result<()> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new(
                    "labels".to_string(),
                    DataType::Struct(
                        vec![
                            Field::new(
                                "a".to_string(),
                                DataType::Dictionary(
                                    Box::new(DataType::Int32),
                                    Box::new(DataType::Utf8),
                                ),
                                true,
                            ),
                            Field::new(
                                "b".to_string(),
                                DataType::Dictionary(
                                    Box::new(DataType::Int32),
                                    Box::new(DataType::Utf8),
                                ),
                                true,
                            ),
                        ]
                        .into(),
                    ),
                    false,
                ),
                Field::new("value", DataType::UInt64, false),
            ])),
            vec![
                Arc::new(StructArray::from(vec![
                    (
                        Arc::new(Field::new(
                            "a".to_string(),
                            DataType::Dictionary(
                                Box::new(DataType::Int32),
                                Box::new(DataType::Utf8),
                            ),
                            true,
                        )),
                        Arc::new(
                            vec![Some("a"), None, Some("a")]
                                .into_iter()
                                .collect::<DictionaryArray<Int32Type>>(),
                        ) as ArrayRef,
                    ),
                    (
                        Arc::new(Field::new(
                            "b".to_string(),
                            DataType::Dictionary(
                                Box::new(DataType::Int32),
                                Box::new(DataType::Utf8),
                            ),
                            true,
                        )),
                        Arc::new(
                            vec![Some("b"), Some("c"), Some("b")]
                                .into_iter()
                                .collect::<DictionaryArray<Int32Type>>(),
                        ) as ArrayRef,
                    ),
                ])),
                Arc::new(UInt64Array::from(vec![1, 1, 1])),
            ],
        )
        .expect("Failed to create RecordBatch");

        let group_by = PhysicalGroupBy::new_single(vec![(
            col("labels", &batch.schema())?,
            "labels".to_string(),
        )]);

        let aggr_expr = vec![
            AggregateExprBuilder::new(sum_udaf(), vec![col("value", &batch.schema())?])
                .schema(Arc::clone(&batch.schema()))
                .alias(String::from("SUM(value)"))
                .build()
                .map(Arc::new)?,
        ];

        let input = TestMemoryExec::try_new_exec(
            &[vec![batch.clone()]],
            Arc::<Schema>::clone(&batch.schema()),
            None,
        )?;
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            group_by,
            aggr_expr,
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            batch.schema(),
        )?);

        let session_config = SessionConfig::default();
        let ctx = TaskContext::default().with_session_config(session_config);
        let output = collect(aggregate_exec.execute(0, Arc::new(ctx))?).await?;

        allow_duplicates! {
        assert_snapshot!(batches_to_string(&output), @r"
        +--------------+------------+
        | labels       | SUM(value) |
        +--------------+------------+
        | {a: a, b: b} | 2          |
        | {a: , b: c}  | 1          |
        +--------------+------------+
        ");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_skip_aggregation_after_first_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("val", DataType::Int32, true),
        ]));

        let group_by =
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]);

        let aggr_expr = vec![
            AggregateExprBuilder::new(count_udaf(), vec![col("val", &schema)?])
                .schema(Arc::clone(&schema))
                .alias(String::from("COUNT(val)"))
                .build()
                .map(Arc::new)?,
        ];

        let input_data = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3])),
                    Arc::new(Int32Array::from(vec![0, 0, 0])),
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![2, 3, 4])),
                    Arc::new(Int32Array::from(vec![0, 0, 0])),
                ],
            )
            .unwrap(),
        ];

        let input =
            TestMemoryExec::try_new_exec(&[input_data], Arc::clone(&schema), None)?;
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            aggr_expr,
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            schema,
        )?);

        let session_config = SessionConfig::default()
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                &ScalarValue::Int64(Some(2)),
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &ScalarValue::Float64(Some(0.1)),
            );

        let ctx = Arc::new(TaskContext::default().with_session_config(session_config));
        let output = collect(aggregate_exec.execute(0, Arc::clone(&ctx))?).await?;

        allow_duplicates! {
            assert_snapshot!(batches_to_sort_string(&output), @r"
            +-----+-------------------+
            | key | COUNT(val)[count] |
            +-----+-------------------+
            | 1   | 1                 |
            | 2   | 1                 |
            | 2   | 1                 |
            | 3   | 1                 |
            | 3   | 1                 |
            | 4   | 1                 |
            +-----+-------------------+
            ");
        }

        let metrics = aggregate_exec.metrics().unwrap();
        let skipped_rows = metrics
            .sum_by_name("skipped_aggregation_rows")
            .map(|m| m.as_usize())
            .unwrap_or(0);
        assert_eq!(skipped_rows, 3);
        assert_accumulator_phase_times(&aggregate_exec, &["convert_to_state"]);

        Ok(())
    }

    /// Aggregate argument that reads `column` and records the data types of
    /// the columns of every batch it is evaluated against.
    #[derive(Debug)]
    struct RecordingArgument {
        column: Arc<dyn PhysicalExpr>,
        batch_types: Arc<Mutex<Vec<Vec<DataType>>>>,
    }

    impl PartialEq for RecordingArgument {
        fn eq(&self, other: &Self) -> bool {
            self.column.eq(&other.column)
        }
    }

    impl Eq for RecordingArgument {}

    impl std::hash::Hash for RecordingArgument {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.column.hash(state);
        }
    }

    impl std::fmt::Display for RecordingArgument {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "recording({})", self.column)
        }
    }

    impl PhysicalExpr for RecordingArgument {
        fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
            self.column.data_type(input_schema)
        }

        fn nullable(&self, input_schema: &Schema) -> Result<bool> {
            self.column.nullable(input_schema)
        }

        fn evaluate(
            &self,
            batch: &RecordBatch,
        ) -> Result<datafusion_expr::ColumnarValue> {
            self.batch_types.lock().push(
                batch
                    .columns()
                    .iter()
                    .map(|column| column.data_type().clone())
                    .collect(),
            );
            self.column.evaluate(batch)
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.column]
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Self {
                column: children.swap_remove(0),
                batch_types: Arc::clone(&self.batch_types),
            }))
        }

        fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "recording({})", self.column)
        }
    }

    /// An aggregate `FILTER` must copy only the input columns that the
    /// aggregate's arguments read: the other columns reach the arguments as
    /// `Null` placeholders. Covers the ungrouped stream, both compacting hash
    /// aggregation paths, and skip-partial state conversion.
    #[tokio::test]
    async fn aggregate_filter_copies_only_argument_columns() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("val", DataType::Int64, true),
            Field::new("payload", DataType::Utf8, true),
            Field::new("keep", DataType::Boolean, true),
        ]));
        // Every batch keeps some rows and rejects others, so each path filters.
        let batch = |keys: [i32; 4], vals: [i64; 4], keep: [Option<bool>; 4]| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(keys.to_vec())),
                    Arc::new(Int64Array::from(vals.to_vec())),
                    Arc::new(StringArray::from(vec!["unused"; 4])),
                    Arc::new(BooleanArray::from(keep.to_vec())),
                ],
            )
        };
        let input_data = vec![
            batch(
                [1, 2, 3, 4],
                [10, 20, 30, 40],
                [Some(true), Some(false), None, Some(true)],
            )?,
            batch(
                [5, 6, 7, 8],
                [50, 60, 70, 80],
                [Some(false), Some(true), Some(false), Some(true)],
            )?,
        ];
        let argument_columns_only = vec![
            DataType::Null,
            DataType::Int64,
            DataType::Null,
            DataType::Null,
        ];

        let skip_partial_config = SessionConfig::default()
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                &ScalarValue::Int64(Some(2)),
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &ScalarValue::Float64(Some(0.1)),
            );
        // (mode, grouped, session config, rows converted to state by skip-partial)
        let cases = [
            (AggregateMode::Single, false, SessionConfig::default(), 0),
            (AggregateMode::Single, true, SessionConfig::default(), 0),
            (AggregateMode::Partial, true, SessionConfig::default(), 0),
            (AggregateMode::Partial, true, skip_partial_config, 4),
        ];
        // Every case evaluates the argument once per input batch, against the
        // selected rows of the argument column only.
        let expected_batch_types = cases
            .iter()
            .map(|(mode, grouped, _, skipped_rows)| {
                let batch_types = vec![argument_columns_only.clone(); input_data.len()];
                (*mode, *grouped, *skipped_rows, batch_types)
            })
            .collect::<Vec<_>>();
        let mut outputs = vec![];
        let mut batch_types_per_case = vec![];
        for (mode, grouped, session_config, skipped_rows) in cases {
            let batch_types = Arc::new(Mutex::new(vec![]));
            let argument: Arc<dyn PhysicalExpr> = Arc::new(RecordingArgument {
                column: col("val", &schema)?,
                batch_types: Arc::clone(&batch_types),
            });
            let aggr_expr = vec![
                AggregateExprBuilder::new(sum_udaf(), vec![argument])
                    .schema(Arc::clone(&schema))
                    .alias("SUM(val)")
                    .build()
                    .map(Arc::new)?,
            ];
            let group_by = if grouped {
                PhysicalGroupBy::new_single(vec![(
                    col("key", &schema)?,
                    "key".to_string(),
                )])
            } else {
                PhysicalGroupBy::default()
            };
            let input = TestMemoryExec::try_new_exec(
                std::slice::from_ref(&input_data),
                Arc::clone(&schema),
                None,
            )?;
            let aggregate_exec = Arc::new(AggregateExec::try_new(
                mode,
                group_by,
                aggr_expr,
                vec![Some(col("keep", &schema)?)],
                input,
                Arc::clone(&schema),
            )?);

            let ctx =
                Arc::new(TaskContext::default().with_session_config(session_config));
            let output = collect(aggregate_exec.execute(0, ctx)?).await?;
            outputs.push(batches_to_sort_string(&output));

            let metrics = aggregate_exec.metrics().unwrap();
            assert_eq!(
                metrics
                    .sum_by_name("skipped_aggregation_rows")
                    .map_or(0, |rows| rows.as_usize()),
                skipped_rows,
                "{mode:?}"
            );
            let batch_types = batch_types.lock().clone();
            batch_types_per_case.push((mode, grouped, skipped_rows, batch_types));
        }

        assert_eq!(batch_types_per_case, expected_batch_types);

        assert_snapshot!(outputs.join("\n"), @r"
        +----------+
        | SUM(val) |
        +----------+
        | 190      |
        +----------+
        +-----+----------+
        | key | SUM(val) |
        +-----+----------+
        | 1   | 10       |
        | 2   |          |
        | 3   |          |
        | 4   | 40       |
        | 5   |          |
        | 6   | 60       |
        | 7   |          |
        | 8   | 80       |
        +-----+----------+
        +-----+---------------+
        | key | SUM(val)[sum] |
        +-----+---------------+
        | 1   | 10            |
        | 2   |               |
        | 3   |               |
        | 4   | 40            |
        | 5   |               |
        | 6   | 60            |
        | 7   |               |
        | 8   | 80            |
        +-----+---------------+
        +-----+---------------+
        | key | SUM(val)[sum] |
        +-----+---------------+
        | 1   | 10            |
        | 2   |               |
        | 3   |               |
        | 4   | 40            |
        | 5   |               |
        | 6   | 60            |
        | 7   |               |
        | 8   | 80            |
        +-----+---------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_skip_aggregation_after_threshold() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("val", DataType::Int32, true),
        ]));

        let group_by =
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]);

        let aggr_expr = vec![
            AggregateExprBuilder::new(count_udaf(), vec![col("val", &schema)?])
                .schema(Arc::clone(&schema))
                .alias(String::from("COUNT(val)"))
                .build()
                .map(Arc::new)?,
        ];

        let input_data = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3])),
                    Arc::new(Int32Array::from(vec![0, 0, 0])),
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![2, 3, 4])),
                    Arc::new(Int32Array::from(vec![0, 0, 0])),
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![2, 3, 4])),
                    Arc::new(Int32Array::from(vec![0, 0, 0])),
                ],
            )
            .unwrap(),
        ];

        let input =
            TestMemoryExec::try_new_exec(&[input_data], Arc::clone(&schema), None)?;
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            aggr_expr,
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            schema,
        )?);

        let session_config = SessionConfig::default()
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                &ScalarValue::Int64(Some(5)),
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &ScalarValue::Float64(Some(0.1)),
            );

        let ctx = Arc::new(TaskContext::default().with_session_config(session_config));
        let output = collect(aggregate_exec.execute(0, Arc::clone(&ctx))?).await?;

        allow_duplicates! {
        assert_snapshot!(batches_to_sort_string(&output), @r"
        +-----+-------------------+
        | key | COUNT(val)[count] |
        +-----+-------------------+
        | 1   | 1                 |
        | 2   | 1                 |
        | 2   | 2                 |
        | 3   | 1                 |
        | 3   | 2                 |
        | 4   | 1                 |
        | 4   | 1                 |
        +-----+-------------------+
        ");
        }

        let metrics = aggregate_exec.metrics().unwrap();
        let skipped_rows = metrics
            .sum_by_name("skipped_aggregation_rows")
            .map(|m| m.as_usize())
            .unwrap_or(0);
        assert_eq!(skipped_rows, 3);

        Ok(())
    }

    /// When `skip_partial_aggregation_probe_ratio_threshold` is set to 1.0,
    /// the feature must be effectively disabled: even with 100% cardinality
    /// (every row is a unique group), no rows should be skipped.
    #[tokio::test]
    async fn test_skip_aggregation_disabled_at_threshold_one() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("val", DataType::Int32, true),
        ]));

        let group_by =
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]);

        let aggr_expr = vec![
            AggregateExprBuilder::new(count_udaf(), vec![col("val", &schema)?])
                .schema(Arc::clone(&schema))
                .alias(String::from("COUNT(val)"))
                .build()
                .map(Arc::new)?,
        ];

        // Two batches are required: batch 1 triggers the probe threshold so the
        // skip decision is evaluated; batch 2 is what would be skipped on main
        // (where >= caused threshold=1.0 to still skip at 100% cardinality).
        // All rows have unique keys => ratio = 1.0 (100% cardinality).
        let input_data = vec![
            // Batch 1: fires the probe check (ratio = 5/5 = 1.0)
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
                    Arc::new(Int32Array::from(vec![0, 0, 0, 0, 0])),
                ],
            )
            .unwrap(),
            // Batch 2: would be skipped if threshold=1.0 did not disable the feature
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![6, 7, 8, 9, 10])),
                    Arc::new(Int32Array::from(vec![0, 0, 0, 0, 0])),
                ],
            )
            .unwrap(),
        ];

        let input =
            TestMemoryExec::try_new_exec(&[input_data], Arc::clone(&schema), None)?;
        let aggregate_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            aggr_expr,
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            schema,
        )?);

        let session_config = SessionConfig::default()
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                &ScalarValue::Int64(Some(1)),
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &ScalarValue::Float64(Some(1.0)),
            );

        let ctx = TaskContext::default().with_session_config(session_config);
        collect(aggregate_exec.execute(0, Arc::new(ctx))?).await?;

        let metrics = aggregate_exec.metrics().unwrap();
        let skipped_rows = metrics
            .sum_by_name("skipped_aggregation_rows")
            .map(|m| m.as_usize())
            .unwrap_or(0);

        assert_eq!(
            skipped_rows, 0,
            "threshold=1.0 should disable skip aggregation, but {skipped_rows} rows were skipped"
        );

        Ok(())
    }

    #[test]
    fn group_exprs_nullable() -> Result<()> {
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, false),
            Field::new("b", DataType::Float32, false),
        ]));

        let aggr_expr = vec![
            AggregateExprBuilder::new(count_udaf(), vec![col("a", &input_schema)?])
                .schema(Arc::clone(&input_schema))
                .alias("COUNT(a)")
                .build()
                .map(Arc::new)?,
        ];

        let grouping_set = PhysicalGroupBy::new(
            vec![
                (col("a", &input_schema)?, "a".to_string()),
                (col("b", &input_schema)?, "b".to_string()),
            ],
            vec![
                (lit(ScalarValue::Float32(None)), "a".to_string()),
                (lit(ScalarValue::Float32(None)), "b".to_string()),
            ],
            vec![
                vec![false, true],  // (a, NULL)
                vec![false, false], // (a,b)
            ],
            true,
        );
        let aggr_schema = create_schema(
            &input_schema,
            &grouping_set,
            &aggr_expr,
            AggregateMode::Final,
        )?;
        let expected_schema = Schema::new(vec![
            Field::new("a", DataType::Float32, false),
            Field::new("b", DataType::Float32, true),
            Field::new("__grouping_id", DataType::UInt8, false),
            Field::new("COUNT(a)", DataType::Int64, false),
        ]);
        assert_eq!(aggr_schema, expected_schema);
        Ok(())
    }

    // test for https://github.com/apache/datafusion/issues/13949
    async fn run_test_with_spill_pool_if_necessary(
        pool_size: usize,
        expect_spill: bool,
    ) -> Result<()> {
        fn create_record_batch(
            schema: &Arc<Schema>,
            data: (Vec<u32>, Vec<f64>),
        ) -> Result<RecordBatch> {
            Ok(RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(UInt32Array::from(data.0)),
                    Arc::new(Float64Array::from(data.1)),
                ],
            )?)
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));

        let group_keys = [2, 3, 4, 4].repeat(1_000);
        let values = [1.0, 2.0, 3.0, 4.0].repeat(1_000);
        let batches = vec![
            create_record_batch(&schema, (group_keys.clone(), values.clone()))?,
            create_record_batch(&schema, (group_keys, values))?,
        ];
        let plan: Arc<dyn ExecutionPlan> =
            TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;

        let grouping_set = PhysicalGroupBy::new(
            vec![(col("a", &schema)?, "a".to_string())],
            vec![],
            vec![vec![false]],
            false,
        );

        // Test with MIN for simple intermediate state (min) and AVG for multiple intermediate states (partial sum, partial count).
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![
            Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("b", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("MIN(b)")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(avg_udaf(), vec![col("b", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("AVG(b)")
                    .build()?,
            ),
        ];

        let single_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            grouping_set,
            aggregates,
            vec![None, None],
            plan,
            Arc::clone(&schema),
        )?);

        let batch_size = 2;
        let memory_pool = Arc::new(FairSpillPool::new(pool_size));
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size))
                .with_runtime(Arc::new(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(memory_pool)
                        .build()?,
                )),
        );

        let result = collect(single_aggregate.execute(0, Arc::clone(&task_ctx))?).await?;

        assert_spill_count_metric(expect_spill, single_aggregate);

        allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+--------+--------+
            | a | MIN(b) | AVG(b) |
            +---+--------+--------+
            | 2 | 1.0    | 1.0    |
            | 3 | 2.0    | 2.0    |
            | 4 | 3.0    | 3.5    |
            +---+--------+--------+
            ");
        }

        Ok(())
    }

    fn assert_spill_count_metric(
        expect_spill: bool,
        single_aggregate: Arc<AggregateExec>,
    ) {
        if let Some(metrics_set) = single_aggregate.metrics() {
            let mut spill_count = 0;

            // Inspect metrics for SpillCount
            for metric in metrics_set.iter() {
                if let MetricValue::SpillCount(count) = metric.value() {
                    spill_count = count.value();
                    break;
                }
            }

            if expect_spill && spill_count == 0 {
                panic!(
                    "Expected spill but SpillCount metric not found or SpillCount was 0."
                );
            } else if !expect_spill && spill_count > 0 {
                panic!(
                    "Expected no spill but found SpillCount metric with value greater than 0."
                );
            }
        } else {
            panic!("No metrics returned from the operator; cannot verify spilling.");
        }
    }

    #[tokio::test]
    async fn test_aggregate_with_spill_if_necessary() -> Result<()> {
        // test with spill
        run_test_with_spill_pool_if_necessary(20_000, true).await?;
        // test without spill
        run_test_with_spill_pool_if_necessary(200_000, false).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_grouped_aggregation_respects_memory_limit() -> Result<()> {
        // test with spill
        fn create_record_batch(
            schema: &Arc<Schema>,
            data: (Vec<u32>, Vec<f64>),
        ) -> Result<RecordBatch> {
            Ok(RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(UInt32Array::from(data.0)),
                    Arc::new(Float64Array::from(data.1)),
                ],
            )?)
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));

        let batches = vec![
            create_record_batch(&schema, (vec![2, 3, 4, 4], vec![1.0, 2.0, 3.0, 4.0]))?,
            create_record_batch(&schema, (vec![2, 3, 4, 4], vec![1.0, 2.0, 3.0, 4.0]))?,
        ];
        let plan: Arc<dyn ExecutionPlan> =
            TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let proj = ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(lit("0"), "l".to_string()),
                ProjectionExpr::new_from_expression(col("a", &schema)?, &schema)?,
                ProjectionExpr::new_from_expression(col("b", &schema)?, &schema)?,
            ],
            plan,
        )?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(proj);
        let schema = plan.schema();

        let grouping_set = PhysicalGroupBy::new(
            vec![
                (col("l", &schema)?, "l".to_string()),
                (col("a", &schema)?, "a".to_string()),
            ],
            vec![],
            vec![vec![false, false]],
            false,
        );

        // Test with MIN for simple intermediate state (min) and AVG for multiple intermediate states (partial sum, partial count).
        let aggregates: Vec<Arc<AggregateFunctionExpr>> = vec![
            Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("b", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("MIN(b)")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(avg_udaf(), vec![col("b", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("AVG(b)")
                    .build()?,
            ),
        ];

        let single_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            grouping_set,
            aggregates,
            vec![None, None],
            plan,
            Arc::clone(&schema),
        )?);

        let batch_size = 2;
        // Allow the already-retained initial table but no extra headroom.
        // This fixture's groups can fit in that initial capacity, so successful
        // execution need not spill.
        let memory_pool =
            Arc::new(FairSpillPool::new(initial_reservation(&single_aggregate)?));
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size))
                .with_runtime(Arc::new(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(memory_pool)
                        .build()?,
                )),
        );

        let result = collect(single_aggregate.execute(0, Arc::clone(&task_ctx))?).await;
        match result {
            Ok(result) => {
                allow_duplicates! {
                    assert_snapshot!(batches_to_string(&result), @r"
                +---+---+--------+--------+
                | l | a | MIN(b) | AVG(b) |
                +---+---+--------+--------+
                | 0 | 2 | 1.0    | 1.0    |
                | 0 | 3 | 2.0    | 2.0    |
                | 0 | 4 | 3.0    | 3.5    |
                +---+---+--------+--------+
            ");
                }
            }
            Err(e) => assert!(
                matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)),
                "unexpected error: {e}"
            ),
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_statistics_edge_cases() -> Result<()> {
        use datafusion_common::ColumnStatistics;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Float64, false),
        ]));

        let absent_byte_stats = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        };
        let agg = build_test_aggregate(
            &schema,
            absent_byte_stats,
            PhysicalGroupBy::default(),
            None,
        )?;
        let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
        assert_eq!(stats.total_byte_size, Precision::Absent);

        let zero_row_stats = Statistics {
            num_rows: Precision::Exact(0),
            total_byte_size: Precision::Exact(0),
            column_statistics: vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        };
        let agg_zero = build_test_aggregate(
            &schema,
            zero_row_stats,
            PhysicalGroupBy::default(),
            None,
        )?;
        let stats_zero =
            StatisticsContext::new().compute(&agg_zero, &StatisticsArgs::new())?;
        assert_eq!(stats_zero.total_byte_size, Precision::Absent);

        let single_input =
            Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
        let single_agg_zero = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::default(),
            vec![count_a_aggregate(&schema)?],
            vec![None],
            single_input,
            Arc::clone(&schema),
        )?;
        assert_eq!(
            single_agg_zero
                .properties()
                .output_partitioning()
                .partition_count(),
            1
        );
        let single_stats_zero =
            StatisticsContext::new().compute(&single_agg_zero, &StatisticsArgs::new())?;
        assert_eq!(single_stats_zero.num_rows, Precision::Exact(1));

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_statistics_empty_input_with_grouping_sets() -> Result<()> {
        let schema = empty_grouping_sets_test_schema();

        // `GROUP BY a` produces no groups for an empty input.
        let grouped = build_test_aggregate(
            &schema,
            empty_input_statistics(),
            simple_group_by(&schema, &["a"]),
            None,
        )?;
        let stats = StatisticsContext::new().compute(&grouped, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Exact(0));

        // `GROUPING SETS((a), ())`, as ROLLUP and CUBE produce, still emits the
        // grand-total row of the empty grouping set on an empty input.
        let with_empty_set = build_test_aggregate(
            &schema,
            empty_input_statistics(),
            grouping_sets_with_empty(&schema, 1)?,
            None,
        )?;
        let stats =
            StatisticsContext::new().compute(&with_empty_set, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Exact(1));

        // `GROUPING SETS((a), (), ())` emits one grand-total row per empty
        // grouping set, because execution gives each duplicate its own ordinal.
        let with_duplicate_empty_sets = build_test_aggregate(
            &schema,
            empty_input_statistics(),
            grouping_sets_with_empty(&schema, 2)?,
            None,
        )?;
        let stats = StatisticsContext::new()
            .compute(&with_duplicate_empty_sets, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Exact(2));

        Ok(())
    }

    /// Partial aggregation emits the grand-total row from every output
    /// partition, so the whole-plan estimate scales with the partition count
    /// while a single-partition request does not.
    #[tokio::test]
    async fn test_aggregate_statistics_empty_input_partial_mode_scaling() -> Result<()> {
        let schema = empty_grouping_sets_test_schema();
        let input = Arc::new(RepartitionExec::try_new(
            Arc::new(StatisticsExec::new(
                empty_input_statistics(),
                (*schema).clone(),
            )),
            Partitioning::RoundRobinBatch(4),
        )?) as Arc<dyn ExecutionPlan>;

        let agg = AggregateExec::try_new(
            AggregateMode::Partial,
            grouping_sets_with_empty(&schema, 1)?,
            vec![count_a_aggregate(&schema)?],
            vec![None],
            input,
            Arc::clone(&schema),
        )?;
        assert_eq!(agg.properties().output_partitioning().partition_count(), 4);

        let context = StatisticsContext::new();
        assert_eq!(
            context.compute(&agg, &StatisticsArgs::new())?.num_rows,
            Precision::Exact(4)
        );
        // Inexact because a repartition only estimates its per-partition row
        // count. The grouping column statistics carry that same precision.
        let partition_statistics =
            context.compute(&agg, &StatisticsArgs::new().with_partition(Some(0)))?;
        assert_eq!(partition_statistics.num_rows, Precision::Inexact(1));
        let group_column = &partition_statistics.column_statistics[0];
        let typed_null = Precision::Inexact(ScalarValue::Int32(None));
        assert_eq!(group_column.min_value, typed_null);
        assert_eq!(group_column.max_value, typed_null);
        assert_eq!(group_column.distinct_count, Precision::Inexact(0));
        assert_eq!(group_column.null_count, Precision::Inexact(1));

        Ok(())
    }

    /// The input's min, max and distinct values must not reach the output
    /// column statistics. See `nullify_group_columns_for_empty_input`.
    #[tokio::test]
    async fn test_aggregate_statistics_empty_input_nullifies_group_columns() -> Result<()>
    {
        let schema = empty_grouping_sets_test_schema();
        let mut input_statistics = empty_input_statistics();
        input_statistics.column_statistics[0] = ColumnStatistics {
            null_count: Precision::Exact(0),
            max_value: Precision::Exact(ScalarValue::Int32(Some(5))),
            min_value: Precision::Exact(ScalarValue::Int32(Some(5))),
            sum_value: Precision::Absent,
            distinct_count: Precision::Exact(1),
            byte_size: Precision::Absent,
        };

        let agg = build_test_aggregate(
            &schema,
            input_statistics,
            grouping_sets_with_empty(&schema, 1)?,
            None,
        )?;

        let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Exact(1));
        let group_column = &stats.column_statistics[0];
        let typed_null = Precision::Exact(ScalarValue::Int32(None));
        assert_eq!(group_column.min_value, typed_null);
        assert_eq!(group_column.max_value, typed_null);
        assert_eq!(group_column.distinct_count, Precision::Exact(0));
        assert_eq!(group_column.null_count, Precision::Exact(1));

        Ok(())
    }

    fn empty_grouping_sets_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Float64, false),
        ]))
    }

    fn empty_input_statistics() -> Statistics {
        Statistics {
            num_rows: Precision::Exact(0),
            total_byte_size: Precision::Exact(0),
            column_statistics: vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        }
    }

    /// `GROUPING SETS((a), (), ...)` with `empty_sets` empty grouping sets, as
    /// `ROLLUP(a)` and `CUBE(a)` produce with one.
    fn grouping_sets_with_empty(
        schema: &SchemaRef,
        empty_sets: usize,
    ) -> Result<PhysicalGroupBy> {
        let mut groups = vec![vec![false]];
        groups.resize(1 + empty_sets, vec![true]);
        Ok(PhysicalGroupBy::new(
            vec![(col("a", schema)?, "a".to_string())],
            vec![(lit(ScalarValue::Int32(None)), "a".to_string())],
            groups,
            true,
        ))
    }

    fn build_test_aggregate(
        schema: &SchemaRef,
        stats: Statistics,
        group_by: PhysicalGroupBy,
        limit: Option<LimitOptions>,
    ) -> Result<AggregateExec> {
        build_test_aggregate_with_mode(
            schema,
            stats,
            group_by,
            limit,
            AggregateMode::Final,
        )
    }

    fn count_a_aggregate(schema: &SchemaRef) -> Result<Arc<AggregateFunctionExpr>> {
        Ok(Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("a", schema)?])
                .schema(Arc::clone(schema))
                .alias("COUNT(a)")
                .build()?,
        ))
    }

    fn build_test_aggregate_with_mode(
        schema: &SchemaRef,
        stats: Statistics,
        group_by: PhysicalGroupBy,
        limit: Option<LimitOptions>,
        mode: AggregateMode,
    ) -> Result<AggregateExec> {
        let input = Arc::new(StatisticsExec::new(stats, (**schema).clone()))
            as Arc<dyn ExecutionPlan>;

        let (aggregates, filters) = if limit.is_some() {
            (vec![], vec![])
        } else {
            (vec![count_a_aggregate(schema)?], vec![None])
        };
        let mut agg = AggregateExec::try_new(
            mode,
            group_by,
            aggregates,
            filters,
            input,
            Arc::clone(schema),
        )?;

        if let Some(limit) = limit {
            agg = agg
                .try_optimize_topk(limit.limit, "a", SortOptions::new(false, false))
                .unwrap()
                .data;
        }

        Ok(agg)
    }

    fn simple_group_by(schema: &SchemaRef, cols: &[&str]) -> PhysicalGroupBy {
        if cols.is_empty() {
            PhysicalGroupBy::default()
        } else {
            PhysicalGroupBy::new_single(
                cols.iter()
                    .map(|name| {
                        (
                            col(name, schema).unwrap() as Arc<dyn PhysicalExpr>,
                            name.to_string(),
                        )
                    })
                    .collect(),
            )
        }
    }

    #[test]
    fn test_aggregate_cardinality_estimation() -> Result<()> {
        use datafusion_common::ColumnStatistics;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));

        struct TestCase {
            name: &'static str,
            input_rows: Precision<usize>,
            col_a_stats: ColumnStatistics,
            col_b_stats: ColumnStatistics,
            group_by_cols: Vec<&'static str>,
            limit_options: Option<LimitOptions>,
            expected_num_rows: Precision<usize>,
        }

        let cases = vec![
            // --- NDV-based estimation ---
            TestCase {
                name: "single group-by col with NDV tightens estimate",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(500),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(500),
            },
            TestCase {
                name: "multi-col group-by multiplies NDVs",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(50),
                    ..ColumnStatistics::new_unknown()
                },
                group_by_cols: vec!["a", "b"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(5_000),
            },
            TestCase {
                name: "NDV product capped by input rows",
                input_rows: Precision::Exact(200),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(50),
                    ..ColumnStatistics::new_unknown()
                },
                group_by_cols: vec!["a", "b"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(200),
            },
            TestCase {
                name: "null adjustment adds +1 per column",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(99),
                    null_count: Precision::Exact(10),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                // 99 + 1 (null adjustment) = 100
                expected_num_rows: Precision::Inexact(100),
            },
            TestCase {
                name: "null adjustment on multiple columns",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(99),
                    null_count: Precision::Exact(5),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(49),
                    null_count: Precision::Exact(3),
                    ..ColumnStatistics::new_unknown()
                },
                group_by_cols: vec!["a", "b"],
                limit_options: None,
                // (99+1) * (49+1) = 100 * 50 = 5000
                expected_num_rows: Precision::Inexact(5_000),
            },
            TestCase {
                name: "zero null_count means no adjustment",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    null_count: Precision::Exact(0),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(100),
            },
            // --- Bail-out: partial NDV stats (Spark-style) ---
            TestCase {
                name: "bail out when one group-by col lacks NDV",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a", "b"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(1_000_000),
            },
            TestCase {
                name: "bail out when all group-by cols lack NDV",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics::new_unknown(),
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(1_000_000),
            },
            // --- TopK limit capping ---
            TestCase {
                name: "TopK limit caps output rows",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics::new_unknown(),
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: Some(LimitOptions::new(10)),
                expected_num_rows: Precision::Inexact(10),
            },
            TestCase {
                name: "NDV + TopK limit: min(NDV, limit) when NDV < limit",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(5),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: Some(LimitOptions::new(10)),
                expected_num_rows: Precision::Inexact(5),
            },
            TestCase {
                name: "NDV + TopK limit: min(NDV, limit) when limit < NDV",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(500),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: Some(LimitOptions::new(10)),
                expected_num_rows: Precision::Inexact(10),
            },
            // --- Absent input rows ---
            TestCase {
                name: "absent input rows without limit stays absent",
                input_rows: Precision::Absent,
                col_a_stats: ColumnStatistics::new_unknown(),
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Absent,
            },
            TestCase {
                name: "absent input rows with TopK limit gives inexact(limit)",
                input_rows: Precision::Absent,
                col_a_stats: ColumnStatistics::new_unknown(),
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: Some(LimitOptions::new(10)),
                expected_num_rows: Precision::Inexact(10),
            },
            // --- No group-by (global aggregation) ---
            TestCase {
                name: "no group-by cols (Final mode) returns Exact(1)",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics::new_unknown(),
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec![],
                limit_options: None,
                expected_num_rows: Precision::Exact(1),
            },
            // --- One input row ---
            TestCase {
                name: "one input row returns Exact(1)",
                input_rows: Precision::Exact(1),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(1),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Exact(1),
            },
            // --- Zero input rows ---
            TestCase {
                name: "zero input rows returns Exact(0)",
                input_rows: Precision::Exact(0),
                col_a_stats: ColumnStatistics::new_unknown(),
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Exact(0),
            },
            // --- Inexact NDV stats ---
            TestCase {
                name: "inexact NDV still used for estimation",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Inexact(200),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(200),
            },
            TestCase {
                name: "inexact NDV combined with limit",
                input_rows: Precision::Exact(1_000_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Inexact(200),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: Some(LimitOptions::new(10)),
                expected_num_rows: Precision::Inexact(10),
            },
            // --- NDV zero column (all-null) ---
            TestCase {
                name: "all-null column contributes 1 to the product, not 0",
                input_rows: Precision::Exact(1_000),
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(0),
                    null_count: Precision::Exact(1_000),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(50),
                    ..ColumnStatistics::new_unknown()
                },
                group_by_cols: vec!["a", "b"],
                limit_options: None,
                // NDV(a)=0 with nulls => max(0+1, 1)=1, NDV(b)=50 => 1*50=50
                expected_num_rows: Precision::Inexact(50),
            },
            // --- Absent num_rows with NDV ---
            TestCase {
                name: "absent num_rows falls back to NDV estimate",
                input_rows: Precision::Absent,
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: None,
                expected_num_rows: Precision::Inexact(100),
            },
            TestCase {
                name: "absent num_rows with NDV and limit returns min(ndv, limit)",
                input_rows: Precision::Absent,
                col_a_stats: ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                col_b_stats: ColumnStatistics::new_unknown(),
                group_by_cols: vec!["a"],
                limit_options: Some(LimitOptions::new(10)),
                expected_num_rows: Precision::Inexact(10),
            },
        ];

        for case in cases {
            let input_stats = Statistics {
                num_rows: case.input_rows,
                total_byte_size: Precision::Inexact(1_000_000),
                column_statistics: vec![
                    case.col_a_stats.clone(),
                    case.col_b_stats.clone(),
                ],
            };

            let group_by = simple_group_by(&schema, &case.group_by_cols);
            let agg =
                build_test_aggregate(&schema, input_stats, group_by, case.limit_options)?;

            let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
            assert_eq!(
                stats.num_rows, case.expected_num_rows,
                "FAILED: '{}' — expected {:?}, got {:?}",
                case.name, case.expected_num_rows, stats.num_rows
            );
        }

        Ok(())
    }

    #[test]
    fn test_aggregate_stats_distinct_count_propagation() -> Result<()> {
        use datafusion_common::ColumnStatistics;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));

        let input_stats = Statistics {
            num_rows: Precision::Exact(1000),
            total_byte_size: Precision::Inexact(10000),
            column_statistics: vec![
                ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    null_count: Precision::Exact(5),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics::new_unknown(),
            ],
        };
        let agg = build_test_aggregate(
            &schema,
            input_stats,
            simple_group_by(&schema, &["a"]),
            None,
        )?;

        let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Exact(100),
            "distinct_count should be propagated from child for group-by columns"
        );

        Ok(())
    }

    #[test]
    fn test_aggregate_stats_grouping_sets() -> Result<()> {
        use datafusion_common::ColumnStatistics;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));

        let input_stats = Statistics {
            num_rows: Precision::Exact(1_000_000),
            total_byte_size: Precision::Inexact(1_000_000),
            column_statistics: vec![
                ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics {
                    distinct_count: Precision::Exact(50),
                    ..ColumnStatistics::new_unknown()
                },
            ],
        };

        // CUBE-like grouping set: (a, NULL), (NULL, b), (a, b) — 3 groups
        let grouping_set = PhysicalGroupBy::new(
            vec![
                (col("a", &schema)? as Arc<dyn PhysicalExpr>, "a".to_string()),
                (col("b", &schema)? as Arc<dyn PhysicalExpr>, "b".to_string()),
            ],
            vec![
                (lit(ScalarValue::Int32(None)), "a".to_string()),
                (lit(ScalarValue::Int32(None)), "b".to_string()),
            ],
            vec![
                vec![false, true],  // (a, NULL)
                vec![true, false],  // (NULL, b)
                vec![false, false], // (a, b)
            ],
            true,
        );

        let agg = build_test_aggregate(&schema, input_stats, grouping_set, None)?;

        let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
        // Per-set NDV: (a,NULL)=100, (NULL,b)=50, (a,b)=100*50=5000
        // Total = 100 + 50 + 5000 = 5150
        assert_eq!(
            stats.num_rows,
            Precision::Inexact(5_150),
            "grouping sets should sum per-set NDV products"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_stats_duplicate_empty_grouping_sets() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));

        let duplicate_empty_grouping_sets =
            PhysicalGroupBy::new(vec![], vec![], vec![vec![], vec![]], true);

        let single_input =
            Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
        let single_agg = AggregateExec::try_new(
            AggregateMode::Single,
            duplicate_empty_grouping_sets.clone(),
            vec![count_a_aggregate(&schema)?],
            vec![None],
            single_input,
            Arc::clone(&schema),
        )?;
        assert_eq!(
            StatisticsContext::new()
                .compute(&single_agg, &StatisticsArgs::new())?
                .num_rows,
            Precision::Exact(2)
        );

        let partial_input =
            Arc::new(EmptyExec::new(Arc::clone(&schema)).with_partitions(2))
                as Arc<dyn ExecutionPlan>;
        let partial_agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            duplicate_empty_grouping_sets,
            vec![count_a_aggregate(&schema)?],
            vec![None],
            partial_input,
            Arc::clone(&schema),
        )?);

        assert_eq!(
            partial_agg
                .properties()
                .output_partitioning()
                .partition_count(),
            2
        );
        let task_ctx = Arc::new(TaskContext::default());
        for partition in 0..2 {
            assert_eq!(
                StatisticsContext::new()
                    .compute(
                        partial_agg.as_ref(),
                        &StatisticsArgs::new().with_partition(Some(partition)),
                    )?
                    .num_rows,
                Precision::Exact(2)
            );
            let result =
                collect(partial_agg.execute(partition, Arc::clone(&task_ctx))?).await?;
            assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        }

        assert_eq!(
            StatisticsContext::new()
                .compute(partial_agg.as_ref(), &StatisticsArgs::new())?
                .num_rows,
            Precision::Exact(4)
        );

        Ok(())
    }

    #[test]
    fn test_aggregate_stats_non_column_expr_bails_out() -> Result<()> {
        use datafusion_common::ColumnStatistics;
        use datafusion_expr::Operator;
        use datafusion_physical_expr::expressions::BinaryExpr;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));

        let input_stats = Statistics {
            num_rows: Precision::Exact(1_000_000),
            total_byte_size: Precision::Inexact(1_000_000),
            column_statistics: vec![
                ColumnStatistics {
                    distinct_count: Precision::Exact(100),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics {
                    distinct_count: Precision::Exact(50),
                    ..ColumnStatistics::new_unknown()
                },
            ],
        };

        // GROUP BY (a + b) — not a direct column reference
        let expr_a_plus_b: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            col("a", &schema)?,
            Operator::Plus,
            col("b", &schema)?,
        ));

        let group_by =
            PhysicalGroupBy::new_single(vec![(expr_a_plus_b, "a+b".to_string())]);
        let agg = build_test_aggregate(&schema, input_stats, group_by, None)?;

        let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
        assert_eq!(
            stats.num_rows,
            Precision::Inexact(1_000_000),
            "non-column group-by expression should bail out to input_rows"
        );

        Ok(())
    }

    fn int_bounds(min: i32, max: i32) -> ColumnStatistics {
        ColumnStatistics::new_unknown()
            .with_min_value(Precision::Inexact(ScalarValue::Int32(Some(min))))
            .with_max_value(Precision::Inexact(ScalarValue::Int32(Some(max))))
    }

    /// Statistics of `GROUP BY a` in `mode` over nullable columns `a` and `b`.
    fn group_by_a_statistics(
        mode: AggregateMode,
        num_rows: Precision<usize>,
        a: ColumnStatistics,
    ) -> Result<Arc<Statistics>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let input_stats = Statistics {
            num_rows,
            total_byte_size: Precision::Absent,
            column_statistics: vec![a, ColumnStatistics::new_unknown()],
        };
        let agg = build_test_aggregate_with_mode(
            &schema,
            input_stats,
            simple_group_by(&schema, &["a"]),
            None,
            mode,
        )?;
        StatisticsContext::new().compute(&agg, &StatisticsArgs::new())
    }

    #[test]
    fn test_aggregate_stats_range_caps_ndv() -> Result<()> {
        let a = int_bounds(1, 7).with_distinct_count(Precision::Inexact(1_000));
        let stats = group_by_a_statistics(AggregateMode::Final, Precision::Absent, a)?;
        assert_eq!(stats.num_rows, Precision::Inexact(7));
        Ok(())
    }

    #[test]
    fn test_aggregate_stats_range_without_input_rows() -> Result<()> {
        let a = int_bounds(1, i32::MAX);
        let stats = group_by_a_statistics(AggregateMode::Final, Precision::Absent, a)?;
        assert_eq!(stats.num_rows, Precision::Absent);
        Ok(())
    }

    #[test]
    fn test_aggregate_stats_grouping_sets_ignore_range() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let grouping_set = PhysicalGroupBy::new(
            vec![(col("a", &schema)?, "a".to_string())],
            vec![(lit(ScalarValue::Int32(None)), "a".to_string())],
            vec![vec![false], vec![true]],
            true,
        );
        let input_stats = Statistics {
            num_rows: Precision::Exact(1_000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![int_bounds(1, 10)],
        };
        let agg = build_test_aggregate(&schema, input_stats, grouping_set, None)?;
        let stats = StatisticsContext::new().compute(&agg, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(1_000));
        Ok(())
    }

    /// The final aggregate reads the nullability of `b + 1` from its child,
    /// the partial aggregate, where the key is at index 0. In the first-phase
    /// input, index 0 is the nullable column `a`.
    #[test]
    fn test_aggregate_stats_expression_bounds_through_partial() -> Result<()> {
        use datafusion_expr::Operator;
        use datafusion_physical_expr::expressions::BinaryExpr;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, false),
        ]));
        let input_stats = Statistics {
            num_rows: Precision::Exact(1_000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown(), int_bounds(1, 10)],
        };
        let b_plus_one: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            col("b", &schema)?,
            Operator::Plus,
            lit(ScalarValue::Int32(Some(1))),
        ));
        let group_by = PhysicalGroupBy::new_single(vec![(b_plus_one, "b+1".into())]);
        let partial = Arc::new(build_test_aggregate_with_mode(
            &schema,
            input_stats,
            group_by.clone(),
            None,
            AggregateMode::Partial,
        )?);
        let last = AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![count_a_aggregate(&schema)?],
            vec![None],
            partial,
            Arc::clone(&schema),
        )?;
        let stats = StatisticsContext::new().compute(&last, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(10));
        Ok(())
    }

    #[test]
    fn test_aggregate_stats_null_count_of_single_key() -> Result<()> {
        let a = int_bounds(1, 10).with_null_count(Precision::Exact(5));
        let stats =
            group_by_a_statistics(AggregateMode::Single, Precision::Exact(1_000), a)?;
        assert_eq!(stats.column_statistics[0].null_count, Precision::Inexact(1));
        Ok(())
    }

    #[test]
    fn test_aggregate_stats_null_count_of_multiple_keys() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, false),
        ]));
        let input_stats = Statistics {
            num_rows: Precision::Exact(200),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics::new_unknown().with_null_count(Precision::Exact(100)),
                ColumnStatistics::new_unknown().with_null_count(Precision::Exact(0)),
            ],
        };
        let aggregate = build_test_aggregate_with_mode(
            &schema,
            input_stats,
            simple_group_by(&schema, &["a", "b"]),
            None,
            AggregateMode::Single,
        )?;
        let stats =
            StatisticsContext::new().compute(&aggregate, &StatisticsArgs::new())?;
        assert_eq!(stats.column_statistics[0].null_count, Precision::Absent);
        assert_eq!(stats.column_statistics[1].null_count, Precision::Exact(0));
        Ok(())
    }

    #[tokio::test]
    async fn test_order_is_retained_when_spilling() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));

        let mut descending_batches = Vec::new();
        for ordered_group in (0_i64..3).rev() {
            // Multiple groups sharing the ordered prefix must remain in memory
            // until its boundary, which forces an actual aggregation spill.
            for unordered_group in 1_i64..=16 {
                descending_batches.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(vec![ordered_group])),
                        Arc::new(Int64Array::from(vec![ordered_group])),
                        Arc::new(Int64Array::from(vec![unordered_group])),
                    ],
                )?);
            }
        }
        let batches = vec![descending_batches];
        let scan = TestMemoryExec::try_new(&batches, Arc::clone(&schema), None)?;
        let scan = scan.try_with_sort_information(vec![
            LexOrdering::new([PhysicalSortExpr::new(
                col("b", schema.as_ref())?,
                SortOptions::default().desc(),
            )])
            .unwrap(),
        ])?;

        let aggr = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new(
                vec![
                    (col("b", schema.as_ref())?, "b".to_string()),
                    (col("c", schema.as_ref())?, "c".to_string()),
                ],
                vec![],
                vec![vec![false, false]],
                false,
            ),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("c", schema.as_ref())?])
                    .schema(Arc::clone(&schema))
                    .alias("SUM(c)")
                    .build()?,
            )],
            vec![None],
            Arc::new(scan) as Arc<dyn ExecutionPlan>,
            Arc::clone(&schema),
        )?);

        // The merge input and replay aggregate share one allowance. Keep
        // enough space for both while the additional groups still force spilling.
        let task_ctx = new_hash_spill_ctx(1, 1024);
        let result = collect(aggr.execute(0, Arc::clone(&task_ctx))?).await?;
        assert_eq!(task_ctx.memory_pool().reserved(), 0);
        assert_spill_count_metric(true, Arc::clone(&aggr));
        assert_accumulator_phase_times(&aggr, &["update", "state", "merge", "evaluate"]);

        let batch = concat_batches(&result[0].schema(), &result)?;
        assert!(
            batch
                .columns()
                .iter()
                .all(|column| column.null_count() == 0)
        );
        let columns = batch
            .columns()
            .iter()
            .map(|column| column.as_primitive::<Int64Type>())
            .collect::<Vec<_>>();
        let actual = (0..batch.num_rows())
            .map(|row| {
                (
                    columns[0].value(row),
                    columns[1].value(row),
                    columns[2].value(row),
                )
            })
            .collect::<Vec<_>>();
        let expected = (0_i64..3)
            .rev()
            .flat_map(|prefix| (1_i64..=16).map(move |key| (prefix, key, key)))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        Ok(())
    }

    /// Tests that when the memory pool is too small to accommodate the sort
    /// reservation during spill, the error is properly propagated as
    /// ResourcesExhausted rather than silently exceeding memory limits.
    #[tokio::test]
    async fn test_sort_reservation_fails_during_spill() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("a", DataType::Float64, false),
            Field::new("b", DataType::Float64, false),
            Field::new("c", DataType::Float64, false),
            Field::new("d", DataType::Float64, false),
            Field::new("e", DataType::Float64, false),
        ]));

        let batches = vec![vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(Float64Array::from(vec![10.0])),
                    Arc::new(Float64Array::from(vec![20.0])),
                    Arc::new(Float64Array::from(vec![30.0])),
                    Arc::new(Float64Array::from(vec![40.0])),
                    Arc::new(Float64Array::from(vec![50.0])),
                ],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![2])),
                    Arc::new(Float64Array::from(vec![11.0])),
                    Arc::new(Float64Array::from(vec![21.0])),
                    Arc::new(Float64Array::from(vec![31.0])),
                    Arc::new(Float64Array::from(vec![41.0])),
                    Arc::new(Float64Array::from(vec![51.0])),
                ],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![3])),
                    Arc::new(Float64Array::from(vec![12.0])),
                    Arc::new(Float64Array::from(vec![22.0])),
                    Arc::new(Float64Array::from(vec![32.0])),
                    Arc::new(Float64Array::from(vec![42.0])),
                    Arc::new(Float64Array::from(vec![52.0])),
                ],
            )?,
        ]];

        let scan = TestMemoryExec::try_new(&batches, Arc::clone(&schema), None)?;

        let aggr = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new(
                vec![(col("g", schema.as_ref())?, "g".to_string())],
                vec![],
                vec![vec![false]],
                false,
            ),
            vec![
                Arc::new(
                    AggregateExprBuilder::new(
                        avg_udaf(),
                        vec![col("a", schema.as_ref())?],
                    )
                    .schema(Arc::clone(&schema))
                    .alias("AVG(a)")
                    .build()?,
                ),
                Arc::new(
                    AggregateExprBuilder::new(
                        avg_udaf(),
                        vec![col("b", schema.as_ref())?],
                    )
                    .schema(Arc::clone(&schema))
                    .alias("AVG(b)")
                    .build()?,
                ),
                Arc::new(
                    AggregateExprBuilder::new(
                        avg_udaf(),
                        vec![col("c", schema.as_ref())?],
                    )
                    .schema(Arc::clone(&schema))
                    .alias("AVG(c)")
                    .build()?,
                ),
                Arc::new(
                    AggregateExprBuilder::new(
                        avg_udaf(),
                        vec![col("d", schema.as_ref())?],
                    )
                    .schema(Arc::clone(&schema))
                    .alias("AVG(d)")
                    .build()?,
                ),
                Arc::new(
                    AggregateExprBuilder::new(
                        avg_udaf(),
                        vec![col("e", schema.as_ref())?],
                    )
                    .schema(Arc::clone(&schema))
                    .alias("AVG(e)")
                    .build()?,
                ),
            ],
            vec![None, None, None, None, None],
            Arc::new(scan) as Arc<dyn ExecutionPlan>,
            Arc::clone(&schema),
        )?);

        // Pool must be large enough for accumulation to start but too small for
        // sort_memory after clearing.
        let task_ctx = new_spill_ctx(1, initial_reservation(&aggr)? + 64);
        let result = collect(aggr.execute(0, Arc::clone(&task_ctx))?).await;

        match &result {
            Ok(_) => panic!("Expected ResourcesExhausted error but query succeeded"),
            Err(e) => {
                let root = e.find_root();
                assert!(
                    matches!(root, DataFusionError::ResourcesExhausted(_)),
                    "Expected ResourcesExhausted, got: {root}",
                );
            }
        }

        Ok(())
    }

    /// Tests that PartialReduce mode:
    /// 1. Accepts state as input (like Final)
    /// 2. Produces state as output (like Partial)
    /// 3. Can be followed by a Final stage to get the correct result
    ///
    /// This simulates a tree-reduce pattern:
    ///   Partial -> PartialReduce -> Final
    async fn evaluate_partial_reduce(
        groups: PhysicalGroupBy,
        aggregates: Vec<Arc<AggregateFunctionExpr>>,
        partition_1_and_2_batches: [Vec<RecordBatch>; 2],
    ) -> Result<Vec<RecordBatch>> {
        let schema = partition_1_and_2_batches
            .iter()
            .flatten()
            .next()
            .expect("Must have at least 1 batch")
            .schema();

        let [partition_1, partition_2] = partition_1_and_2_batches;

        // Step 1: Partial aggregation on partition 1
        let input1 =
            TestMemoryExec::try_new_exec(&[partition_1], Arc::clone(&schema), None)?;
        let partial1 = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            aggregates.clone(),
            vec![None; aggregates.len()],
            input1,
            Arc::clone(&schema),
        )?);

        // Step 2: Partial aggregation on partition 2
        let input2 =
            TestMemoryExec::try_new_exec(&[partition_2], Arc::clone(&schema), None)?;
        let partial2 = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            aggregates.clone(),
            vec![None; aggregates.len()],
            input2,
            Arc::clone(&schema),
        )?);

        // Collect partial results
        let task_ctx = Arc::new(TaskContext::default());
        let partial_result1 =
            crate::collect(Arc::clone(&partial1) as _, Arc::clone(&task_ctx)).await?;
        let partial_result2 =
            crate::collect(Arc::clone(&partial2) as _, Arc::clone(&task_ctx)).await?;

        // The partial results have state schema (group cols + accumulator state)
        let partial_schema = partial1.schema();

        // Step 3: PartialReduce — combine partial results, still producing state
        let combined_input = TestMemoryExec::try_new_exec(
            &[partial_result1, partial_result2],
            Arc::clone(&partial_schema),
            None,
        )?;
        // Coalesce into a single partition for the PartialReduce
        let coalesced = Arc::new(CoalescePartitionsExec::new(combined_input));

        let partial_reduce = Arc::new(AggregateExec::try_new(
            AggregateMode::PartialReduce,
            groups.clone(),
            aggregates.clone(),
            vec![None; aggregates.len()],
            coalesced,
            Arc::clone(&partial_schema),
        )?);

        // Verify PartialReduce output schema matches Partial output schema
        // (both produce state, not final values)
        assert_eq!(partial_reduce.schema(), partial_schema);

        // Collect PartialReduce results
        let reduce_result =
            crate::collect(Arc::clone(&partial_reduce) as _, Arc::clone(&task_ctx))
                .await?;

        // Step 4: Final aggregation on the PartialReduce output
        let final_input = TestMemoryExec::try_new_exec(
            &[reduce_result],
            Arc::clone(&partial_schema),
            None,
        )?;
        let final_agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            groups.clone(),
            aggregates.clone(),
            vec![None; aggregates.len()],
            final_input,
            Arc::clone(&partial_schema),
        )?);

        let result = crate::collect(final_agg, Arc::clone(&task_ctx)).await?;

        Ok(result)
    }

    /// Builds the shared `Partial -> PartialReduce -> Final` fixture used by
    /// the `test_partial_reduce_*` tests below and runs the pipeline against
    /// the aggregate produced by `build_aggregates`.
    ///
    /// Each test only needs to supply the UDAF/alias under test, so the test
    /// body stays focused on which aggregate shape is being exercised.
    async fn run_partial_reduce_pipeline<F>(
        build_aggregates: F,
    ) -> Result<Vec<RecordBatch>>
    where
        F: FnOnce(&Arc<Schema>) -> Result<Vec<Arc<AggregateFunctionExpr>>>,
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Float64, false),
        ]));

        // Two partitions of input data so the Partial stage produces multiple
        // partial states that PartialReduce must combine.
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0])),
            ],
        )?;
        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![40.0, 50.0, 60.0])),
            ],
        )?;

        let groups =
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let aggregates = build_aggregates(&schema)?;

        evaluate_partial_reduce(groups, aggregates, [vec![batch1], vec![batch2]]).await
    }

    // -------------------------------------------------------------------
    // PartialReduce regression coverage.
    //
    // Each shape (single state field / single input arg, multi-state /
    // single-input, more-state-than-input) is covered twice:
    //   * once against a real UDAF, to round-trip an actual aggregate end
    //     to end through `Partial -> PartialReduce -> Final`; and
    //   * once against [`InputTypeAssertingUdaf`], whose input / state /
    //     output types are deliberately pairwise-disjoint within each test
    //     so a regression that swapped state-field types for input-field
    //     types (or vice versa) fails the assertion instead of slipping
    //     through on a coincidental type match.
    //
    // The stub variants do the heavy lifting on the contract; the real
    // ones make sure no real aggregate is broken by it.
    // -------------------------------------------------------------------

    /// Real-UDAF round-trip: aggregate with a single state field and a
    /// single input argument (`SUM(b)` — state and input are both `Float64`).
    #[tokio::test]
    async fn test_partial_reduce_with_single_state_field_and_single_input_arg()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("b", schema)?])
                    .schema(Arc::clone(schema))
                    .alias("SUM(b)")
                    .build()?,
            )])
        })
        .await?;

        // Expected: group 1 -> 10+40=50, group 2 -> 20+50=70, group 3 -> 30+60=90
        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+--------+
        | a | SUM(b) |
        +---+--------+
        | 1 | 50.0   |
        | 2 | 70.0   |
        | 3 | 90.0   |
        +---+--------+
        ");

        Ok(())
    }

    /// Real-UDAF round-trip: aggregate with multiple state fields and a
    /// single input argument (`AVG(b)` — state is `[sum: Float64, count:
    /// UInt64]`).
    #[tokio::test]
    async fn test_partial_reduce_with_multiple_state_fields_and_single_input_arg()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(avg_udaf(), vec![col("b", schema)?])
                    .schema(Arc::clone(schema))
                    .alias("AVG(b)")
                    .build()?,
            )])
        })
        .await?;

        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+--------+
        | a | AVG(b) |
        +---+--------+
        | 1 | 25.0   |
        | 2 | 35.0   |
        | 3 | 45.0   |
        +---+--------+
        ");

        Ok(())
    }

    /// Real-UDAF round-trip: aggregate whose state has more fields than the
    /// input has arguments (`approx_percentile_cont` carries a t-digest).
    #[tokio::test]
    async fn test_partial_reduce_with_more_state_fields_than_input_args() -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(
                    approx_percentile_cont_udaf(),
                    vec![col("b", schema)?, lit(0.75f32)],
                )
                .schema(Arc::clone(schema))
                .alias("approx_percentile_cont(b, 0.75)")
                .build()?,
            )])
        })
        .await?;

        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+---------------------------------+
        | a | approx_percentile_cont(b, 0.75) |
        +---+---------------------------------+
        | 1 | 40.0                            |
        | 2 | 50.0                            |
        | 3 | 60.0                            |
        +---+---------------------------------+
        ");

        Ok(())
    }

    /// Stub variant of
    /// [`test_partial_reduce_with_single_state_field_and_single_input_arg`]
    /// with disjoint input / state / output types.
    ///
    /// - input: `Float64`
    /// - state: `Int32`
    /// - output: `Int64`
    ///
    /// Any mode that accidentally forwarded state-field types in place of
    /// input-field types would fail the assertion in
    /// [`InputTypeAssertingUdaf`] instead of being masked by a coincidental
    /// type match.
    #[tokio::test]
    async fn test_partial_reduce_with_single_state_field_and_single_input_arg_using_unique_types()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            let udaf = Arc::new(AggregateUDF::from(InputTypeAssertingUdaf::new(
                vec![DataType::Float64],
                vec![DataType::Int32],
                DataType::Int64,
            )));
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(udaf, vec![col("b", schema)?])
                    .schema(Arc::clone(schema))
                    .alias("input_type_asserting(b)")
                    .build()?,
            )])
        })
        .await?;

        // Pipeline completing without error is the real assertion. The
        // snapshot guards against silent regressions in the row shape.
        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+-------------------------+
        | a | input_type_asserting(b) |
        +---+-------------------------+
        | 1 | 0                       |
        | 2 | 0                       |
        | 3 | 0                       |
        +---+-------------------------+
        ");

        Ok(())
    }

    /// Stub variant of
    /// [`test_partial_reduce_with_multiple_state_fields_and_single_input_arg`]
    /// with disjoint input / state / output types.
    ///
    /// - input: `Float64`
    /// - state: `[Int32, Utf8]`
    /// - output: `Int64`
    #[tokio::test]
    async fn test_partial_reduce_with_multiple_state_fields_and_single_input_arg_using_unique_types()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            let udaf = Arc::new(AggregateUDF::from(InputTypeAssertingUdaf::new(
                vec![DataType::Float64],
                vec![DataType::Int32, DataType::Utf8],
                DataType::Int64,
            )));
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(udaf, vec![col("b", schema)?])
                    .schema(Arc::clone(schema))
                    .alias("input_type_asserting(b)")
                    .build()?,
            )])
        })
        .await?;

        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+-------------------------+
        | a | input_type_asserting(b) |
        +---+-------------------------+
        | 1 | 0                       |
        | 2 | 0                       |
        | 3 | 0                       |
        +---+-------------------------+
        ");

        Ok(())
    }

    /// Stub variant of
    /// [`test_partial_reduce_with_more_state_fields_than_input_args`] with
    /// disjoint input / state / output types — and with multiple input
    /// arguments to exercise the multi-arg path explicitly.
    ///
    /// - input: `[Float64, Date32]`
    /// - state: `[Int32, Utf8, Boolean]`
    /// - output: `Int64`
    #[tokio::test]
    async fn test_partial_reduce_with_more_state_fields_than_input_args_using_unique_types()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            let udaf = Arc::new(AggregateUDF::from(InputTypeAssertingUdaf::new(
                vec![DataType::Float64, DataType::Date32],
                vec![DataType::Int32, DataType::Utf8, DataType::Boolean],
                DataType::Int64,
            )));
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(
                    udaf,
                    vec![col("b", schema)?, lit(ScalarValue::Date32(Some(1)))],
                )
                .schema(Arc::clone(schema))
                .alias("input_type_asserting(b, lit)")
                .build()?,
            )])
        })
        .await?;

        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+------------------------------+
        | a | input_type_asserting(b, lit) |
        +---+------------------------------+
        | 1 | 0                            |
        | 2 | 0                            |
        | 3 | 0                            |
        +---+------------------------------+
        ");

        Ok(())
    }

    /// Stub test: many input args, few state fields (5 inputs / 2 state).
    ///
    /// All eight types involved are pairwise-disjoint:
    ///   - input:  `[Float64, Date32, UInt16, Boolean, Int32]`
    ///   - state:  `[Utf8, Int64]`
    ///   - output: `Float32`
    #[tokio::test]
    async fn test_partial_reduce_with_5_input_args_and_2_state_fields_using_unique_types()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            let udaf = Arc::new(AggregateUDF::from(InputTypeAssertingUdaf::new(
                vec![
                    DataType::Float64,
                    DataType::Date32,
                    DataType::UInt16,
                    DataType::Boolean,
                    DataType::Int32,
                ],
                vec![DataType::Utf8, DataType::Int64],
                DataType::Float32,
            )));
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(
                    udaf,
                    vec![
                        col("b", schema)?,
                        lit(ScalarValue::Date32(Some(1))),
                        lit(ScalarValue::UInt16(Some(1))),
                        lit(ScalarValue::Boolean(Some(false))),
                        lit(ScalarValue::Int32(Some(1))),
                    ],
                )
                .schema(Arc::clone(schema))
                .alias("input_type_asserting(b, l1, l2, l3, l4)")
                .build()?,
            )])
        })
        .await?;

        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+-----------------------------------------+
        | a | input_type_asserting(b, l1, l2, l3, l4) |
        +---+-----------------------------------------+
        | 1 | 0.0                                     |
        | 2 | 0.0                                     |
        | 3 | 0.0                                     |
        +---+-----------------------------------------+
        ");

        Ok(())
    }

    /// Stub test: few input args, many state fields (2 inputs / 5 state).
    ///
    /// All eight types involved are pairwise-disjoint:
    ///   - input:  `[Float64, Date32]`
    ///   - state:  `[Boolean, Int32, Utf8, Int64, UInt16]`
    ///   - output: `Float32`
    #[tokio::test]
    async fn test_partial_reduce_with_2_input_args_and_5_state_fields_using_unique_types()
    -> Result<()> {
        let result = run_partial_reduce_pipeline(|schema| {
            let udaf = Arc::new(AggregateUDF::from(InputTypeAssertingUdaf::new(
                vec![DataType::Float64, DataType::Date32],
                vec![
                    DataType::Boolean,
                    DataType::Int32,
                    DataType::Utf8,
                    DataType::Int64,
                    DataType::UInt16,
                ],
                DataType::Float32,
            )));
            Ok(vec![Arc::new(
                AggregateExprBuilder::new(
                    udaf,
                    vec![col("b", schema)?, lit(ScalarValue::Date32(Some(1)))],
                )
                .schema(Arc::clone(schema))
                .alias("input_type_asserting(b, lit)")
                .build()?,
            )])
        })
        .await?;

        assert_snapshot!(batches_to_sort_string(&result), @r"
        +---+------------------------------+
        | a | input_type_asserting(b, lit) |
        +---+------------------------------+
        | 1 | 0.0                          |
        | 2 | 0.0                          |
        | 3 | 0.0                          |
        +---+------------------------------+
        ");

        Ok(())
    }

    /// Test-only aggregate whose `return_type`, `state_fields`, and
    /// `accumulator` hooks all assert that they receive the originally-
    /// declared input types; the companion accumulator further asserts
    /// `update_batch` sees inputs and `merge_batch` sees state.
    ///
    /// Each test instantiates it with input / state / output types that
    /// are pairwise-disjoint, so a regression that forwarded the wrong
    /// types fails on type mismatch rather than passing by accident.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct InputTypeAssertingUdaf {
        signature: Signature,
        input_types: Vec<DataType>,
        state_types: Vec<DataType>,
        output_type: DataType,
    }

    fn assert_data_types(
        what: &str,
        expected: &[DataType],
        actual: &[DataType],
    ) -> Result<()> {
        if actual != expected {
            return internal_err!(
                "InputTypeAssertingUdaf: {} expected types {:?} but got {:?} — a regression is leaking the wrong types into the accumulator contract",
                what,
                expected,
                actual
            );
        }
        Ok(())
    }

    /// Produce a zeroed [`ScalarValue`] for `dt`. Only the data types the
    /// tests above plug into [`InputTypeAssertingUdaf`] are listed; adding
    /// a new type to a test requires extending this match.
    fn zero_scalar_for(dt: &DataType) -> Result<ScalarValue> {
        match dt {
            DataType::Boolean => Ok(ScalarValue::Boolean(Some(false))),
            DataType::Int32 => Ok(ScalarValue::Int32(Some(0))),
            DataType::Int64 => Ok(ScalarValue::Int64(Some(0))),
            DataType::UInt16 => Ok(ScalarValue::UInt16(Some(0))),
            DataType::Float32 => Ok(ScalarValue::Float32(Some(0.0))),
            DataType::Utf8 => Ok(ScalarValue::Utf8(Some(String::new()))),
            other => internal_err!(
                "InputTypeAssertingUdaf: no zero ScalarValue registered for {other:?} \
                 — extend `zero_scalar_for` when adding a new state/output type"
            ),
        }
    }

    impl InputTypeAssertingUdaf {
        fn new(
            input_types: Vec<DataType>,
            state_types: Vec<DataType>,
            output_type: DataType,
        ) -> Self {
            // Within-test type-disjointness is enforced by construction so
            // a future test author can't quietly reintroduce overlap.
            assert!(
                all_pairwise_distinct(&input_types, &state_types, &output_type),
                "InputTypeAssertingUdaf::new: input ({input_types:?}), state \
                 ({state_types:?}), and output ({output_type:?}) types must be \
                 pairwise-disjoint to avoid accidental passes",
            );
            Self {
                signature: Signature::exact(input_types.clone(), Volatility::Immutable),
                input_types,
                state_types,
                output_type,
            }
        }
    }

    /// True iff every type in `inputs ∪ states ∪ {output}` is unique.
    fn all_pairwise_distinct(
        inputs: &[DataType],
        states: &[DataType],
        output: &DataType,
    ) -> bool {
        let mut seen = HashSet::new();
        for dt in inputs
            .iter()
            .chain(states.iter())
            .chain(std::iter::once(output))
        {
            if !seen.insert(dt) {
                return false;
            }
        }
        true
    }

    impl AggregateUDFImpl for InputTypeAssertingUdaf {
        fn name(&self) -> &str {
            "input_type_asserting"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            assert_data_types("return_type(arg_types)", &self.input_types, arg_types)?;
            Ok(self.output_type.clone())
        }

        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
            let actual: Vec<DataType> = args
                .input_fields
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            assert_data_types(
                "state_fields(args.input_fields)",
                &self.input_types,
                &actual,
            )?;
            Ok(self
                .state_types
                .iter()
                .enumerate()
                .map(|(i, dt)| {
                    Field::new(format!("{}[s{i}]", args.name), dt.clone(), true).into()
                })
                .collect())
        }

        fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            let actual: Vec<DataType> = acc_args
                .expr_fields
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            assert_data_types(
                "accumulator(acc_args.expr_fields)",
                &self.input_types,
                &actual,
            )?;
            Ok(Box::new(InputTypeAssertingAccumulator {
                input_types: self.input_types.clone(),
                state_types: self.state_types.clone(),
                output_type: self.output_type.clone(),
            }))
        }
    }

    /// Companion accumulator for [`InputTypeAssertingUdaf`].
    ///
    /// - `update_batch` must always receive arrays of the original input
    ///   types.
    /// - `merge_batch` must always receive arrays of the declared state
    ///   types.
    ///
    /// Anything else means a non-input mode is calling the wrong path.
    #[derive(Debug)]
    struct InputTypeAssertingAccumulator {
        input_types: Vec<DataType>,
        state_types: Vec<DataType>,
        output_type: DataType,
    }

    impl Accumulator for InputTypeAssertingAccumulator {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            let actual: Vec<DataType> =
                values.iter().map(|a| a.data_type().clone()).collect();
            assert_data_types("update_batch(values)", &self.input_types, &actual)
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            zero_scalar_for(&self.output_type)
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            self.state_types.iter().map(zero_scalar_for).collect()
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            let actual: Vec<DataType> =
                states.iter().map(|a| a.data_type().clone()).collect();
            assert_data_types("merge_batch(states)", &self.state_types, &actual)
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct NoFirstEmitUdaf {
        signature: Signature,
    }

    impl NoFirstEmitUdaf {
        fn new() -> Self {
            Self {
                signature: Signature::exact(vec![DataType::Int32], Volatility::Immutable),
            }
        }
    }

    impl AggregateUDFImpl for NoFirstEmitUdaf {
        fn name(&self) -> &str {
            "no_first_emit"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
            Ok(vec![Arc::new(Field::new(
                format!("{}[count]", args.name),
                DataType::Int64,
                false,
            ))])
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(NoFirstEmitAccumulator))
        }

        fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
            true
        }

        fn create_groups_accumulator(
            &self,
            _args: AccumulatorArgs,
        ) -> Result<Box<dyn GroupsAccumulator>> {
            Ok(Box::new(NoFirstEmitGroupsAccumulator { counts: vec![] }))
        }
    }

    #[derive(Debug)]
    struct NoFirstEmitAccumulator;

    impl Accumulator for NoFirstEmitAccumulator {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(Some(0)))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(Some(0))])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct NoFirstEmitGroupsAccumulator {
        counts: Vec<i64>,
    }

    impl NoFirstEmitGroupsAccumulator {
        fn emit_counts(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
            match emit_to {
                EmitTo::All => {
                    let counts = std::mem::take(&mut self.counts);
                    Ok(Arc::new(Int64Array::from(counts)))
                }
                EmitTo::First(_) => internal_err!(
                    "grouped aggregate terminal output must not use EmitTo::First"
                ),
            }
        }
    }

    impl GroupsAccumulator for NoFirstEmitGroupsAccumulator {
        fn update_batch(
            &mut self,
            _values: &[ArrayRef],
            group_indices: &[usize],
            _opt_filter: Option<&BooleanArray>,
            total_num_groups: usize,
        ) -> Result<()> {
            self.counts.resize(total_num_groups, 0);
            for group_index in group_indices {
                self.counts[*group_index] += 1;
            }
            Ok(())
        }

        fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
            self.emit_counts(emit_to)
        }

        fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
            Ok(vec![self.emit_counts(emit_to)?])
        }

        fn convert_to_state(
            &self,
            values: &[ArrayRef],
            opt_filter: Option<&BooleanArray>,
        ) -> Result<Vec<ArrayRef>> {
            assert_eq!(values.len(), 1, "one argument to convert_to_state");
            let counts = match opt_filter {
                Some(filter) => filter
                    .iter()
                    .map(|value| i64::from(value.unwrap_or(false)))
                    .collect::<Vec<_>>(),
                None => vec![1; values[0].len()],
            };
            Ok(vec![Arc::new(Int64Array::from(counts))])
        }

        fn merge_batch(
            &mut self,
            _values: &[ArrayRef],
            _group_indices: &[usize],
            _total_num_groups: usize,
        ) -> Result<()> {
            Ok(())
        }

        fn size(&self) -> usize {
            size_of_val(self) + self.counts.capacity() * size_of::<i64>()
        }
    }

    /// Test that [`AggregateExec::set_dynamic_filter`] overrides the existing dynamic filter
    #[test]
    fn test_with_dynamic_filter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let child = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        // Partial min aggregate supports dynamic filtering
        let agg = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("a", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("min_a")
                    .build()?,
            )],
            vec![None],
            child,
            Arc::clone(&schema),
        )?;

        // Assertion 1: A filter with the same children can override the existing
        // dynamic filter.
        let new_df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("a", &schema)?],
            lit(false),
        ));
        let agg = agg.set_dynamic_filter(Arc::clone(&new_df))?;
        let produced = agg.dynamic_expressions_produced();
        assert_eq!(produced.len(), 1);
        assert_eq!(produced[0].expression_id(), new_df.expression_id());

        // The aggregate's filter should now resolve to the new inner expression.
        let swapped = produced[0]
            .downcast_ref::<DynamicFilterPhysicalExpr>()
            .expect("produced expression should be a DynamicFilterPhysicalExpr")
            .current()?;
        assert_eq!(format!("{swapped}"), format!("{}", lit(false)));

        // Assertion 2: A filter that has been through `PhysicalExpr::with_new_children`
        // should still be accepted when the new children are equivalent to the originals.
        let new_df_as_pexpr: Arc<dyn PhysicalExpr> =
            Arc::<DynamicFilterPhysicalExpr>::clone(&new_df);
        let remapped_pexpr =
            new_df_as_pexpr.with_new_children(vec![col("a", &schema)?])?;
        let Ok(remapped_df) = (remapped_pexpr as Arc<dyn std::any::Any + Send + Sync>)
            .downcast::<DynamicFilterPhysicalExpr>()
        else {
            panic!("should be DynamicFilterPhysicalExpr after with_new_children");
        };
        // Hard to assert this because the filter is identical. No error means
        // the filter was accepted. That's a good enough assertion for now.
        let _agg = agg.set_dynamic_filter(remapped_df)?;
        Ok(())
    }

    #[test]
    fn test_plan_contains_expression_id_recurses_plans_and_expressions() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("a", &schema)?],
            lit(true),
        ));
        let expression_id = dynamic_filter
            .expression_id()
            .expect("dynamic filters always have an expression ID");

        assert!(!plan_contains_expression_id(&empty, expression_id)?);

        let dynamic_filter_expr: Arc<dyn PhysicalExpr> =
            Arc::<DynamicFilterPhysicalExpr>::clone(&dynamic_filter);
        let predicate: Arc<dyn PhysicalExpr> =
            Arc::new(NotExpr::new(dynamic_filter_expr));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExecBuilder::new(predicate, empty).build()?);
        let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [ProjectionExpr::new_from_expression(
                col("a", &schema)?,
                &schema,
            )?],
            filter,
        )?);

        assert!(plan_contains_expression_id(&projection, expression_id)?);
        Ok(())
    }

    /// Test that [`AggregateExec::set_dynamic_filter`] errors when the aggregate does not support dynamic filtering
    #[test]
    fn test_with_dynamic_filter_error_unsupported() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let child = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        // Final mode with a group-by does not support dynamic filters.
        let agg = AggregateExec::try_new(
            AggregateMode::Final,
            PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("b", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum_b")
                    .build()?,
            )],
            vec![None],
            child,
            Arc::clone(&schema),
        )?;
        assert!(agg.dynamic_expressions_produced().is_empty());

        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("a", &schema)?],
            lit(true),
        ));
        assert!(agg.set_dynamic_filter(df).is_err());
        Ok(())
    }

    /// Test that [`AggregateExec::set_dynamic_filter`] errors when the column is not in the schema
    #[test]
    fn test_with_dynamic_filter_error_column_mismatch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let child = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let agg = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("a", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("min_a")
                    .build()?,
            )],
            vec![None],
            child,
            Arc::clone(&schema),
        )?;

        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("bad", 99)) as _],
            lit(true),
        ));
        assert!(agg.set_dynamic_filter(df).is_err());
        Ok(())
    }

    #[test]
    fn test_aggregate_exec_reset_state() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let child = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let agg = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("a", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("min_a")
                    .build()?,
            )],
            vec![None],
            child,
            Arc::clone(&schema),
        )?;

        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("a", &schema)?],
            lit(false),
        ));
        let agg = Arc::new(agg.set_dynamic_filter(Arc::clone(&df))?);

        // Simulate an iteration setting a shared bound and completing the filter
        if let Some(dyn_filter) = &agg.dynamic_filter {
            for info in &dyn_filter.accumulator_dyn_filter_info {
                *info.shared_bound.lock() = ScalarValue::Int64(Some(42));
            }
            dyn_filter.filter.mark_complete();
        }

        // Call reset_state
        let reset_plan = agg.reset_state()?;
        let reset_agg = reset_plan
            .downcast_ref::<AggregateExec>()
            .expect("should downcast back to AggregateExec");

        let dyn_filter = reset_agg
            .dynamic_filter
            .as_ref()
            .expect("dynamic filter should be retained");

        for info in &dyn_filter.accumulator_dyn_filter_info {
            assert_eq!(*info.shared_bound.lock(), ScalarValue::Null);
        }

        let current_expr = dyn_filter.filter.current()?;
        assert_eq!(format!("{current_expr}"), format!("{}", lit(true)));

        Ok(())
    }

    #[test]
    fn group_schema_uses_large_offsets() -> Result<()> {
        let input_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Binary, true),
            Field::new("ls", DataType::LargeUtf8, true),
            Field::new("v", DataType::Utf8View, true),
            Field::new("i", DataType::Int64, true),
        ]);
        let group_by = PhysicalGroupBy::new_single(
            input_schema
                .fields()
                .iter()
                .map(|f| Ok((col(f.name(), &input_schema)?, f.name().clone())))
                .collect::<Result<_>>()?,
        );

        let group_types = group_by
            .group_schema(&input_schema)?
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            group_types,
            vec![
                DataType::LargeUtf8,
                DataType::LargeBinary,
                DataType::LargeUtf8,
                DataType::Utf8View,
                DataType::Int64,
            ]
        );
        Ok(())
    }

    #[test]
    fn restore_group_key_types_from_slice() -> Result<()> {
        let stored_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::LargeUtf8, true),
            Field::new("c", DataType::Int64, false),
        ]));
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("c", DataType::Int64, false),
        ]));
        assert_eq!(
            group_schema_with_large_offsets(&output_schema, 1),
            stored_schema
        );
        assert_eq!(
            group_schema_with_large_offsets(&output_schema, 0),
            output_schema
        );

        let batch = RecordBatch::try_new(
            Arc::clone(&stored_schema),
            vec![
                Arc::new(arrow::array::LargeStringArray::from(vec![
                    Some("aa"),
                    None,
                    Some("cccc"),
                    Some("dd"),
                ])),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            ],
        )?;

        let output = restore_group_key_types(batch.slice(1, 3), &output_schema)?;
        assert_eq!(output.schema(), output_schema);
        let k = output.column(0).as_string::<i32>();
        assert_eq!(k.value_offsets(), &[0, 0, 4, 6]);
        assert_eq!(k.value_data(), b"ccccdd");
        assert_eq!(
            k.iter().collect::<Vec<_>>(),
            vec![None, Some("cccc"), Some("dd")]
        );
        let stored_keys = batch.column(0).as_string::<i64>();
        assert!(std::ptr::eq(
            k.value_data().as_ptr(),
            stored_keys.value_data()[2..].as_ptr()
        ));
        let c = output.column(1).as_primitive::<Int64Type>();
        assert_eq!(c.values(), &[2, 3, 4]);

        let unchanged = restore_group_key_types(batch.clone(), &stored_schema)?;
        assert_eq!(unchanged.schema(), stored_schema);
        assert!(Arc::ptr_eq(unchanged.column(0), batch.column(0)));

        Ok(())
    }

    #[tokio::test]
    async fn restore_group_key_stream_splits_large_batches() -> Result<()> {
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Binary, true),
            Field::new("c", DataType::Int64, false),
        ]));
        let stored_schema = group_schema_with_large_offsets(&output_schema, 2);

        let keys = (0..10)
            .map(|i| (i % 4 != 0).then(|| format!("key-{i}")))
            .collect::<Vec<_>>();
        let expected = RecordBatch::try_new(
            Arc::clone(&output_schema),
            vec![
                Arc::new(StringArray::from(keys.clone())),
                Arc::new(arrow::array::BinaryArray::from_iter(
                    keys.iter().map(|k| k.as_ref().map(|k| k.as_bytes())),
                )),
                Arc::new(Int64Array::from_iter_values(0..10)),
            ],
        )?;
        let stored = RecordBatch::try_new(
            Arc::clone(&stored_schema),
            vec![
                arrow::compute::cast(expected.column(0), &DataType::LargeUtf8)?,
                arrow::compute::cast(expected.column(1), &DataType::LargeBinary)?,
                Arc::clone(expected.column(2)),
            ],
        )?;

        let input = Box::pin(crate::stream::RecordBatchStreamAdapter::new(
            Arc::clone(&output_schema),
            futures::stream::iter(vec![
                Ok(RecordBatch::new_empty(stored_schema)),
                Ok(stored),
                Ok(expected.clone()),
            ]),
        ));
        let output = collect(restore_group_key_stream(input, 4)).await?;

        let rows = output.iter().map(|b| b.num_rows()).collect::<Vec<_>>();
        assert_eq!(rows, vec![0, 4, 4, 2, 10]);
        assert!(output.iter().all(|batch| batch.schema() == output_schema));
        assert_eq!(concat_batches(&output_schema, &output[1..4])?, expected);
        assert_eq!(output[4], expected);

        Ok(())
    }

    pub(in crate::aggregates) const GIB: usize = 1 << 30;

    /// Returns columns that share a buffer filled with zeros.
    /// Tests can check large offsets without reading the entire buffer.
    pub(in crate::aggregates) fn zeroed_group_keys(
        columns: &[(DataType, &[usize])],
    ) -> Vec<ArrayRef> {
        let num_bytes = columns
            .iter()
            .map(|(_, lengths)| lengths.iter().sum::<usize>())
            .max()
            .unwrap_or_default();
        let values = arrow::buffer::Buffer::from(vec![0_u8; num_bytes]);
        columns
            .iter()
            .map(|(data_type, lengths)| {
                let offsets = OffsetBuffer::<i64>::from_lengths(lengths.iter().copied());
                let values = values.clone();
                match data_type {
                    DataType::LargeBinary => Arc::new(
                        arrow::array::LargeBinaryArray::new(offsets, values, None),
                    ) as ArrayRef,
                    // SAFETY: zero bytes are valid UTF-8.
                    DataType::LargeUtf8 => Arc::new(unsafe {
                        arrow::array::LargeStringArray::new_unchecked(
                            offsets, values, None,
                        )
                    }),
                    other => unreachable!("{other} keys do not use 64-bit offsets"),
                }
            })
            .collect()
    }

    #[test]
    fn output_batch_rows_fit_32_bit_offsets() -> Result<()> {
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Binary, true),
            Field::new("c", DataType::Int64, false),
        ]));
        let stored_schema = group_schema_with_large_offsets(&output_schema, 2);
        let stored = |s: &[usize], b: &[usize]| {
            let mut columns = zeroed_group_keys(&[
                (DataType::LargeUtf8, s),
                (DataType::LargeBinary, b),
            ]);
            columns.push(Arc::new(Int64Array::from(vec![0; s.len()])));
            RecordBatch::try_new(Arc::clone(&stored_schema), columns)
        };

        let batch = stored(&[7, GIB, GIB - 1, 1, 0, 5], &[1, 1, 1, GIB, GIB, 1])?;
        for (offset, batch_size, rows) in [
            // The next key of `s` does not fit after 7 + GIB bytes.
            (0, 8192, 2),
            // `s` holds exactly `i32::MAX` bytes.
            (1, 8192, 2),
            // The next key of `b` does not fit after 1 + GIB bytes.
            (2, 8192, 2),
            // Two keys of `b` hold one byte more than `i32::MAX`.
            (3, 8192, 1),
            (4, 8192, 2),
            (1, 1, 1),
            (6, 8192, 0),
        ] {
            assert_eq!(
                output_batch_rows(&batch, &output_schema, offset, batch_size),
                rows,
                "offset {offset} with batch size {batch_size}"
            );
        }

        let slice = batch.slice(1, 5);
        assert_eq!(output_batch_rows(&slice, &output_schema, 0, 8192), 2);
        assert_eq!(output_batch_rows(&slice, &output_schema, 2, 8192), 1);

        // Output keys with 64-bit offsets do not need the 32-bit limit.
        assert_eq!(output_batch_rows(&batch, &stored_schema, 0, 8192), 6);
        drop((batch, slice));

        // An invalid key must reach conversion so that it returns an error.
        let batch = stored(&[2 * GIB, 1], &[1, 1])?;
        assert_eq!(output_batch_rows(&batch, &output_schema, 0, 8192), 1);
        assert_eq!(output_batch_rows(&batch, &output_schema, 1, 8192), 1);

        Ok(())
    }

    #[tokio::test]
    async fn restore_group_key_stream_limits_key_bytes() -> Result<()> {
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("c", DataType::Int64, false),
        ]));
        let stored_schema = group_schema_with_large_offsets(&output_schema, 1);
        // Two keys hold one byte more than `i32::MAX`, and the last key starts
        // beyond the 32-bit offset limit.
        let mut columns = zeroed_group_keys(&[(DataType::LargeUtf8, &[GIB, GIB, GIB])]);
        columns.push(Arc::new(Int64Array::from(vec![1, 2, 3])));
        let stored = RecordBatch::try_new(stored_schema, columns)?;
        let error = restore_group_key_types(stored.clone(), &output_schema).unwrap_err();
        assert_contains!(error.to_string(), "do not fit 32-bit offsets");

        let input = Box::pin(crate::stream::RecordBatchStreamAdapter::new(
            Arc::clone(&output_schema),
            futures::stream::iter(vec![Ok(stored.clone())]),
        ));
        let output = collect(restore_group_key_stream(input, 8192)).await?;

        assert_eq!(output.len(), 3);
        let stored_keys = stored.column(0).as_string::<i64>();
        for (index, batch) in output.iter().enumerate() {
            assert_eq!(batch.schema(), output_schema);
            let keys = batch.column(0).as_string::<i32>();
            assert_eq!(keys.value_offsets(), &[0, GIB as i32]);
            assert!(std::ptr::eq(
                keys.value_data().as_ptr(),
                stored_keys.value_data()[index * GIB..].as_ptr()
            ));
            let counts = batch.column(1).as_primitive::<Int64Type>();
            assert_eq!(counts.values(), &[index as i64 + 1]);
        }

        Ok(())
    }

    #[rstest::rstest]
    #[case::reserves_batch_memory(320 * 1024, true)]
    #[case::cannot_reserve_batch_memory(64 * 1024, false)]
    #[tokio::test]
    async fn partial_hash_restores_key_types_with_limited_memory(
        #[case] memory_limit: usize,
        #[case] has_reserved_memory: bool,
    ) -> Result<()> {
        let batch_size = 1024;
        let num_groups = 4 * batch_size;

        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("b", DataType::Binary, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let keys = (0..num_groups)
            .map(|i| format!("key-{i:04}"))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from_iter_values(&keys)),
                Arc::new(arrow::array::BinaryArray::from_iter_values(&keys)),
                Arc::new(Int64Array::from(vec![1; num_groups])),
            ],
        )?;

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;
        // The test must group the input rows to check the key conversion.
        let session_config = SessionConfig::new().with_batch_size(batch_size).set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &ScalarValue::Float64(Some(1.0)),
        );
        let task_ctx = Arc::new(
            TaskContext::default()
                .with_session_config(session_config)
                .with_runtime(Arc::clone(&runtime)),
        );

        // The input waits at the barrier.
        // Only the memory limit can cause output before that point.
        let input = Arc::new(
            BarrierExec::new(vec![vec![batch]], Arc::clone(&schema))
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );
        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![
                (col("s", &schema)?, "s".to_string()),
                (col("b", &schema)?, "b".to_string()),
            ]),
            vec![Arc::new(
                AggregateExprBuilder::new(count_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("c")
                    .build()?,
            )],
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            Arc::clone(&schema),
        )?;
        let mut stream =
            PartialHashAggregateStream::new(&aggregate, &task_ctx, 0)?.into_stream();

        let mut batches = vec![];
        let mut num_rows = 0;
        while num_rows < num_groups {
            let batch =
                tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
                    .await
                    .expect("the memory limit must cause output before the input ends")
                    .expect("the stream ended before all groups were returned")?;
            if batches.is_empty() {
                assert_eq!(
                    runtime.memory_pool.reserved() >= batch.get_array_memory_size(),
                    has_reserved_memory
                );
            }
            num_rows += batch.num_rows();
            batches.push(batch);
        }
        input.wait_finish().await;
        assert!(stream.next().await.is_none());

        for batch in &batches {
            assert_eq!(batch.schema(), aggregate.schema());
            assert_eq!(batch.num_rows(), batch_size);
        }
        let output = concat_batches(&aggregate.schema(), &batches)?;
        let strings = output.column(0).as_string::<i32>();
        assert!(strings.iter().flatten().eq(keys.iter().map(String::as_str)));
        let binaries = output.column(1).as_binary::<i32>();
        assert!(
            binaries
                .iter()
                .flatten()
                .eq(keys.iter().map(String::as_bytes))
        );

        Ok(())
    }
}
