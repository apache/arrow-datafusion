// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::borrow::Cow;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, new_null_array};
use arrow::compute::prep_null_mask_filter;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::downcast_dictionary_array;
use arrow::record_batch::RecordBatch;
use datafusion_common::utils::compact_dictionary;
use datafusion_common::{Result, float_semantics, internal_err};
use datafusion_execution::memory_pool::proxy::VecAllocExt;
use datafusion_expr::{AggregateMetrics, EmitTo, GroupSelection, GroupsAccumulator};
use datafusion_physical_expr::GroupsAccumulatorAdapter;
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use log::debug;

use crate::PhysicalExpr;
use crate::aggregates::aggregate_argument::{AggregateArgument, AggregateFilter};
use crate::aggregates::group_values::{
    AccumulatorPhase, AggregateAccumulatorMetrics, AggregateArgumentMetrics,
    GroupByMetrics, GroupValues, new_group_values,
};
use crate::aggregates::order::GroupClustering;
use crate::aggregates::{
    AggregateExec, PhysicalGroupBy, aggregate_expressions, evaluate_group_by,
    group_id_array, max_duplicate_ordinal,
};

use super::AggregateTableMetrics;

/// Marker for raw rows -> partial state aggregation.
pub(in crate::aggregates) struct PartialMarker;
/// Marker for raw rows -> final value aggregation.
pub(in crate::aggregates) struct SingleMarker;
/// Marker for partial state -> partial state aggregation.
pub(in crate::aggregates) struct PartialReduceMarker;
/// Marker for raw rows -> partial state conversion without aggregation.
pub(in crate::aggregates) struct PartialSkipMarker;
/// Marker for partial state -> final value aggregation.
pub(in crate::aggregates) struct FinalMarker;

/// Create an accumulator for `agg_expr` -- a [`GroupsAccumulator`] if
/// that is supported by the aggregate, or a
/// [`GroupsAccumulatorAdapter`] if not.
pub(in crate::aggregates) fn create_group_accumulator(
    agg_expr: &Arc<AggregateFunctionExpr>,
    metrics: Arc<dyn AggregateMetrics>,
) -> Result<Box<dyn GroupsAccumulator>> {
    if agg_expr.groups_accumulator_supported() {
        agg_expr.create_groups_accumulator_with_metrics(metrics)
    } else {
        // Note in the log when the slow path is used
        debug!(
            "Creating GroupsAccumulatorAdapter for {}: {agg_expr:?}",
            agg_expr.name()
        );
        let agg_expr = Arc::clone(agg_expr);
        let mut adapter =
            GroupsAccumulatorAdapter::new(move || agg_expr.create_accumulator());
        adapter.set_metrics(metrics);
        Ok(Box::new(adapter))
    }
}

/// Grouped hash table shared by the partial and final paths.
///
/// While building, it consumes input batches and updates group / accumulator
/// state. While outputting, it incrementally drains that state into output
/// batches.
///
/// # Logical and Physical Model
///
/// Logically, this is a hash table that maps { group keys -> accumulator states }
/// For example, `AVG(v) GROUP BY k` stores one entry per `k`, where each
/// entry owns the `sum(v)` and `count(v)` state needed to compute the final
/// average.
///
/// Physically, the group keys and accumulators are backed by [`GroupValues`] and
/// [`GroupsAccumulator`]. Both use columnar storage so aggregation can stay
/// vectorized.
///
/// # Marker Type
/// `AggrMode` selects the aggregate semantics.
///
/// e.g. `AggregateHashTable::<PartialMarker>::new(...)` creates an aggregate hash table
/// for the partial hash aggregate stage, the input schema is raw rows and output
/// schema is intermediate states.
///
/// It is a zero-sized compile-time marker, so each stage keeps its update logic
/// in a separate impl block, to make the behavior difference explicit.
pub(in crate::aggregates) struct AggregateHashTable<AggrMode> {
    /// Grouping and accumulator-specific timing metrics.
    pub(super) group_by_metrics: GroupByMetrics,

    /// Per-aggregate timing metrics for evaluating aggregate arguments.
    pub(super) aggregate_argument_metrics: AggregateArgumentMetrics,

    /// Per-aggregate timing metrics for accumulator operations.
    pub(super) aggregate_accumulator_metrics: Arc<AggregateAccumulatorMetrics>,

    /// Optional internal metrics owned by each aggregate expression.
    pub(super) aggregate_submetrics: Vec<Arc<dyn AggregateMetrics>>,

    /// Raw input schema, used to evaluate expressions and synthesize empty
    /// grouping-set rows.
    pub(super) input_schema: SchemaRef,

    /// Output schema: group columns followed by aggregate state or final values.
    pub(super) output_schema: SchemaRef,

    /// Intermediate-state schema used when memory pressure requires the table
    /// to spill its current state.
    pub(super) state_schema: SchemaRef,

    /// Maximum rows per emitted output batch, from config `batch_size`.
    pub(super) batch_size: usize,

    /// Lifecycle-specific state: building stage / outputting stage.
    pub(super) state: AggregateHashTableState,

    pub(super) _mode: PhantomData<AggrMode>,
}

/// Methods shared by all aggregate hash table modes.
impl<AggrMode> AggregateHashTable<AggrMode> {
    pub(super) fn new_with_filters(
        agg: &AggregateExec,
        partition: usize,
        output_schema: SchemaRef,
        state_schema: SchemaRef,
        batch_size: usize,
        filters: Vec<Option<Arc<dyn PhysicalExpr>>>,
    ) -> Result<Self> {
        if batch_size == 0 {
            return internal_err!("AggregateHashTable requires config batch_size >= 1");
        }

        let input_schema = agg.input().schema();
        let metrics = AggregateTableMetrics::new(agg, partition);
        let aggregate_arguments = aggregate_expressions(
            agg.aggr_expr(),
            &agg.mode,
            agg.group_by().num_group_exprs(),
        )?;
        let accumulators: Vec<_> = agg
            .aggr_expr()
            .iter()
            .zip(aggregate_arguments)
            .zip(filters)
            .zip(metrics.submetrics.iter())
            .map(|(((agg_expr, arguments), filter), submetrics)| {
                let accumulator =
                    create_group_accumulator(agg_expr, Arc::clone(submetrics))?;
                let arguments = arguments
                    .into_iter()
                    .map(|expr| AggregateArgument::try_new(expr, &input_schema))
                    .collect::<Result<_>>()?;
                Ok(HashAggregateAccumulator::new(
                    Arc::clone(agg_expr),
                    arguments,
                    filter,
                    accumulator,
                    Arc::clone(submetrics),
                ))
            })
            .collect::<Result<_>>()?;

        let group_schema = agg.group_by().group_schema(&input_schema)?;
        let group_values = new_group_values(group_schema, &GroupClustering::None)?;

        Ok(Self {
            group_by_metrics: metrics.group_by,
            aggregate_argument_metrics: metrics.aggregate_arguments,
            aggregate_accumulator_metrics: metrics.accumulator,
            aggregate_submetrics: metrics.submetrics,
            input_schema,
            output_schema,
            state_schema,
            batch_size,
            state: AggregateHashTableState::Building(AggregateHashTableBuffer {
                group_by: Arc::clone(agg.group_by()),
                group_values,
                batch_group_indices: Default::default(),
                accumulators,
            }),
            _mode: PhantomData,
        })
    }

    /// See comments in [`EvaluatedAggregateBatch`]
    pub(super) fn evaluate_batch(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<EvaluatedAggregateBatch> {
        let state = self.state.building_mut();
        // Outer vec: one per grouping set; inner vec: group-by expressions.
        let grouping_set_args = self
            .group_by_metrics
            .time_group_key_preparation(|| evaluate_group_by(&state.group_by, batch))?;

        // The evaluated args for each accumulator.
        let accumulator_args = self.group_by_metrics.time_aggregate_arguments(|| {
            state
                .accumulators
                .iter_mut()
                .enumerate()
                .map(|(idx, acc)| {
                    self.aggregate_argument_metrics
                        .time(idx, || acc.evaluate_compacted_args(batch))
                })
                .collect::<Result<Vec<_>>>()
        })?;

        Ok(EvaluatedAggregateBatch {
            grouping_set_args,
            accumulator_args,
        })
    }

    /// Aggregates one input batch after selecting the mode-specific accumulator
    /// operation.
    ///
    /// Each aggregation mode chooses a different `aggregate_fn` according to its
    /// semantics. For example, partial aggregation takes raw inputs, and update them
    /// into stored partial states, so [`GroupsAccumulator::update_batch`] is used.
    pub(super) fn aggregate_batch_inner(
        &mut self,
        batch: &RecordBatch,
        aggregate_fn: AggregateBatchFn,
        accumulator_phase: AccumulatorPhase,
    ) -> Result<()> {
        let evaluated_batch = self.evaluate_batch(batch)?;
        let accumulator_metrics = Arc::clone(&self.aggregate_accumulator_metrics);
        let group_by_metrics = self.group_by_metrics.clone();
        let state = self.state.building_mut();

        for group_values in &evaluated_batch.grouping_set_args {
            group_by_metrics.time_group_key_preparation(|| {
                state
                    .group_values
                    .intern(group_values, &mut state.batch_group_indices)
            })?;

            // Register groups from the full input. Each filtered aggregate compacts
            // this row-aligned vector independently immediately before its update.
            let group_indices = &state.batch_group_indices;
            let total_num_groups = state.group_values.len();
            group_by_metrics.time_aggregation(|| {
                for (idx, (acc, values)) in state
                    .accumulators
                    .iter_mut()
                    .zip(evaluated_batch.accumulator_args.iter())
                    .enumerate()
                {
                    accumulator_metrics.time(idx, accumulator_phase, || {
                        aggregate_fn(acc, values, group_indices, total_num_groups)
                    })?;
                }
                Ok::<(), datafusion_common::DataFusionError>(())
            })?;
        }

        Ok(())
    }

    /// Materializes the full output once, then returns it downstream incrementally
    /// by slicing it into `batch_size` chunks.
    ///
    /// Each aggregation mode chooses a different `materialize_accumulator_fn`
    /// according to its semantics. For example, partial aggregation emits
    /// partial states to feed the final stage, so it uses [`GroupsAccumulator::state`].
    ///
    /// This is a temporary solution until blocked state management is implemented:
    /// Issue: <https://github.com/apache/datafusion/issues/7065>
    pub(super) fn next_output_batch_inner(
        &mut self,
        materialize_accumulator_fn: MaterializeAccumulatorFn,
        accumulator_phase: AccumulatorPhase,
    ) -> Result<Option<RecordBatch>> {
        let output_schema = Arc::clone(&self.output_schema);
        let batch_size = self.batch_size;
        let accumulator_metrics = Arc::clone(&self.aggregate_accumulator_metrics);

        let mut output =
            match std::mem::replace(&mut self.state, AggregateHashTableState::Done) {
                AggregateHashTableState::Outputting(mut state) => {
                    if state.group_values.is_empty() {
                        return Ok(None);
                    }

                    // Accumulator output consumes internal state. Materialize all
                    // groups once, then slice the materialized batch on later polls.
                    let emit_to = EmitTo::All;
                    let columns = self.group_by_metrics.time_emitting(|| {
                        let mut columns = state.group_values.emit(emit_to)?;
                        for (idx, acc) in state.accumulators.iter_mut().enumerate() {
                            columns.extend(accumulator_metrics.time(
                                idx,
                                accumulator_phase,
                                || materialize_accumulator_fn(acc, emit_to),
                            )?);
                        }
                        Ok::<_, datafusion_common::DataFusionError>(columns)
                    })?;

                    let batch = RecordBatch::try_new(output_schema, columns)?;
                    debug_assert!(batch.num_rows() > 0);
                    MaterializedAggregateOutput::new(batch)
                }
                AggregateHashTableState::OutputtingMaterialized(output) => output,
                AggregateHashTableState::Done => return Ok(None),
                AggregateHashTableState::Building(_) => {
                    return internal_err!(
                        "next_output_batch must be called in the outputting state"
                    );
                }
            };

        let batch = output.next_batch(batch_size)?;
        if output.is_exhausted() {
            self.state = AggregateHashTableState::Done;
        } else {
            self.state = AggregateHashTableState::OutputtingMaterialized(output);
        }
        Ok(batch)
    }

    pub(in crate::aggregates) fn memory_size(&self) -> usize {
        match &self.state {
            AggregateHashTableState::Building(state)
            | AggregateHashTableState::Outputting(state) => {
                let acc = state
                    .accumulators
                    .iter()
                    .map(|acc| acc.accumulator.size())
                    .sum::<usize>();

                acc + state.group_values.size()
                    + state.batch_group_indices.allocated_size()
            }
            AggregateHashTableState::OutputtingMaterialized(output) => {
                output.memory_size()
            }
            AggregateHashTableState::Done => 0,
        }
    }

    /// Returns the number of distinct groups accumulated so far.
    pub(in crate::aggregates) fn building_group_count(&self) -> usize {
        self.state.building().group_values.len()
    }

    /// Flat state is supported only by a single DISTINCT COUNT accumulator.
    pub(in crate::aggregates) fn distinct_count_spill_schema(&self) -> Option<SchemaRef> {
        let state = self.state.building();
        if state.group_by.has_grouping_set()
            || state.group_by.num_group_exprs() == 0
            || state.accumulators.len() != 1
            || !state.accumulators[0]
                .accumulator
                .supports_distinct_count_spill()
            || !state.group_values.supports_values_preserving()
        {
            return None;
        }
        let mut fields = self.state_schema.fields().to_vec();
        let last = fields.last_mut()?;
        let DataType::List(value) = last.data_type() else {
            return None;
        };
        if !value.data_type().is_integer() {
            return None;
        }
        *last = Arc::new(Field::new(last.name(), value.data_type().clone(), true));
        Some(Arc::new(Schema::new(fields)))
    }

    /// Move the accumulator's allocations into a bounded flat-state iterator.
    /// The returned size covers both that iterator and its materialized keys.
    pub(in crate::aggregates) fn take_distinct_count_batches(
        &mut self,
        schema: SchemaRef,
        buffer_bytes: usize,
    ) -> Result<Option<DistinctCountSpillState>> {
        let state = self.state.building_mut();
        let num_groups = state.group_values.len();
        if num_groups == 0 {
            return Ok(None);
        }
        let group_schema = state.group_by.group_schema(&self.input_schema)?;
        let fixed_key_bytes = group_schema
            .fields()
            .iter()
            .map(|field| field.data_type().primitive_width().map(|width| width + 1))
            .sum::<Option<usize>>();
        let empty_keys = new_group_values(group_schema, &GroupClustering::None)?;
        let mut keys = std::mem::replace(&mut state.group_values, empty_keys);
        let max_key_bytes = if let Some(bytes) = fixed_key_bytes {
            // Fixed-width keys need no materialization to determine their size.
            // One validity byte per column also covers nullable keys.
            bytes
        } else {
            // Repeating a variable-width key must still fit the conversion
            // workspace. Inspect one key at a time to find its largest row.
            let mut max_key_bytes = 0;
            for row in 0..num_groups {
                let indices = [row];
                let columns = keys.values_preserving(
                    GroupSelection::try_from_indices(&indices, num_groups)?,
                )?;
                let mut bytes = 0;
                for key in &columns {
                    bytes += key.to_data().get_slice_memory_size()?;
                }
                max_key_bytes = max_key_bytes.max(bytes);
            }
            max_key_bytes
        };
        // One sorted run may contain several output batches. Its flat input is
        // bounded by bytes, while the sorter controls the output batch size.
        // The moved buffers coexist with the new empty table. Variable-width
        // builders may also grow their capacity to twice the logical row size.
        let empty_table_bytes = state.group_values.size()
            + size_of_val(state.accumulators[0].accumulator.as_ref());
        let conversion_bytes = buffer_bytes.saturating_sub(empty_table_bytes) / 2;
        let row_bytes = if fixed_key_bytes.is_some() {
            // Fixed-width builders allocate their requested capacity. Cover the
            // flat columns and group indices; the second half of the workspace
            // covers sorting indices and the bounded sorted output.
            max_key_bytes
                + schema
                    .fields()
                    .last()
                    .unwrap()
                    .data_type()
                    .primitive_width()
                    .unwrap()
                + size_of::<usize>()
                + size_of::<u32>()
                + 1
        } else {
            3 * max_key_bytes + 64
        };
        let batch_size = (conversion_bytes / row_bytes.max(1)).max(1);
        let retained_bytes = state.accumulators[0].accumulator.size() + keys.size();
        let values = state.accumulators[0]
            .accumulator
            .take_distinct_count_values(batch_size)?;
        state.group_values.clear_shrink(0);
        state.batch_group_indices.clear();
        state.batch_group_indices.shrink_to_fit();
        state.accumulators[0].shrink_to_fit();
        let batches = values.map(move |values| {
            let (groups, values) = values?;
            // Inline values and NULL markers are emitted in group-id order.
            // These batches have at most one row per group, so sorting by the
            // group keys alone also orders the full group-and-value key.
            let unique_groups = groups.windows(2).all(|pair| pair[0] < pair[1]);
            let mut columns = keys
                .values_preserving(GroupSelection::try_from_indices(
                    &groups, num_groups,
                )?)?
                .into_iter()
                .map(float_semantics::normalize)
                .collect::<Vec<_>>();
            columns.push(values);
            Ok((
                RecordBatch::try_new(Arc::clone(&schema), columns)?,
                unique_groups,
            ))
        });
        Ok(Some(DistinctCountSpillState {
            batches: Box::new(batches),
            retained_bytes,
        }))
    }

    /// Takes every intermediate aggregate state and resets the table so it can
    /// continue accumulating raw input.
    ///
    /// Unlike normal single aggregation output, this materializes intermediate
    /// states rather than final values. The states can therefore be merged after
    /// spilling without finalizing the same group more than once.
    pub(in crate::aggregates) fn take_state_batch(
        &mut self,
    ) -> Result<Option<RecordBatch>> {
        let state_schema = Arc::clone(&self.state_schema);
        let accumulator_metrics = Arc::clone(&self.aggregate_accumulator_metrics);
        let group_by_metrics = self.group_by_metrics.clone();
        let state = self.state.building_mut();
        if state.group_values.is_empty() {
            return Ok(None);
        }

        let output = group_by_metrics.time_emitting(|| {
            let mut output = state.group_values.emit(EmitTo::All)?;
            for (idx, acc) in state.accumulators.iter_mut().enumerate() {
                output.extend(accumulator_metrics.time(
                    idx,
                    AccumulatorPhase::State,
                    || acc.state(EmitTo::All),
                )?);
            }
            Ok::<_, datafusion_common::DataFusionError>(output)
        })?;

        let batch = RecordBatch::try_new(state_schema, output)?;
        debug_assert!(batch.num_rows() > 0);

        // `emit(EmitTo::All)` resets accumulator state. Explicitly shrink the
        // key/index buffers and accumulator scratch too so the memory
        // reservation can be released before the batch is sorted for spilling.
        state.group_values.clear_shrink(0);
        state.batch_group_indices.clear();
        state.batch_group_indices.shrink_to_fit();
        for acc in &mut state.accumulators {
            acc.shrink_to_fit();
        }

        Ok(Some(batch))
    }

    pub(in crate::aggregates) fn is_building(&self) -> bool {
        matches!(self.state, AggregateHashTableState::Building(_))
    }

    pub(super) fn start_outputting(&mut self) {
        let AggregateHashTableState::Building(mut state) =
            std::mem::replace(&mut self.state, AggregateHashTableState::Done)
        else {
            unreachable!("hash aggregate table is not building")
        };

        state.batch_group_indices = Vec::new();
        self.state = AggregateHashTableState::Outputting(state);
    }

    /// Creates the required empty grouping-set rows when the input is empty.
    ///
    /// For example, this query must still produce one grand-total group even if
    /// `t` has no rows:
    ///
    /// ```sql
    /// SELECT COUNT(v)
    /// FROM t
    /// GROUP BY GROUPING SETS (());
    /// ```
    ///
    /// Accumulators receive zero argument rows and zero group IDs, together with the
    /// full registered group count, so they produce the same state as empty input.
    ///
    /// Only the raw-input tables (partial and single aggregation) call this
    /// method: grouping sets are expanded while consuming raw rows, so the
    /// state-input stages (final and partial-reduce aggregation) receive the
    /// already expanded keys as plain group columns (see
    /// [`PhysicalGroupBy::as_final`]) and never own a grouping set.
    pub(super) fn init_empty_grouping_sets(&mut self) -> Result<()> {
        let group_by_metrics = self.group_by_metrics.clone();
        let state = self.state.building_mut();
        if !state.group_by.has_grouping_set() || !state.group_values.is_empty() {
            return Ok(());
        }

        let accumulator_metrics = Arc::clone(&self.aggregate_accumulator_metrics);
        let any_interned = group_by_metrics.time_group_key_preparation(|| {
            let max_ordinal = max_duplicate_ordinal(state.group_by.groups());
            let mut ordinals: HashMap<&[bool], usize> =
                HashMap::with_capacity(state.group_by.groups().len());
            let group_schema = state.group_by.group_schema(&self.input_schema)?;
            let n_expr = state.group_by.expr().len();
            let mut any_interned = false;

            for group in state.group_by.groups() {
                let ordinal = {
                    let entry = ordinals.entry(group.as_slice()).or_insert(0);
                    let ordinal = *entry;
                    *entry += 1;
                    ordinal
                };

                if !group.iter().all(|&is_null| is_null) {
                    continue;
                }

                let mut cols: Vec<ArrayRef> = group_schema
                    .fields()
                    .iter()
                    .take(n_expr)
                    .map(|field| new_null_array(field.data_type(), 1))
                    .collect();
                cols.push(group_id_array(group, ordinal, max_ordinal, 1)?);

                state
                    .group_values
                    .intern(&cols, &mut state.batch_group_indices)?;
                any_interned = true;
            }
            Ok::<_, datafusion_common::DataFusionError>(any_interned)
        })?;

        if any_interned {
            let total_groups = state.group_values.len();
            let values = state
                .accumulators
                .iter()
                .map(|acc| CompactedAccumulatorArgs {
                    arguments: acc.null_arguments(0),
                    selection: None,
                })
                .collect::<Vec<_>>();
            group_by_metrics.time_aggregation(|| {
                for (idx, (acc, values)) in
                    state.accumulators.iter_mut().zip(values.iter()).enumerate()
                {
                    accumulator_metrics.time(idx, AccumulatorPhase::Update, || {
                        acc.update_batch(values, &[], total_groups)
                    })?;
                }
                Ok::<(), datafusion_common::DataFusionError>(())
            })?;
        }

        Ok(())
    }
}

pub(in crate::aggregates) struct DistinctCountSpillState {
    pub(in crate::aggregates) batches:
        Box<dyn Iterator<Item = Result<(RecordBatch, bool)>> + Send>,
    pub(in crate::aggregates) retained_bytes: usize,
}

/// State and argument information for a single Aggregate
///
/// For example, for `SELECT COUNT(x), SUM(y WHERE z > 10) ...`  there would be two
/// `HashAggregateAccumulator`, one each for `COUNT(x)` and `SUM(y WHERE z > 10)`
pub(super) struct HashAggregateAccumulator {
    /// Aggregate expression used to create a fresh accumulator for related
    /// hash tables, such as the partial-skip table.
    aggregate_expr: Arc<AggregateFunctionExpr>,

    /// Arguments to pass to this accumulator.
    ///
    /// Example: `CORR(x, y)` stores two arguments here, while `SUM(x)` stores one.
    arguments: Vec<AggregateArgument>,

    /// Optional `FILTER` clause for this accumulator.
    ///
    /// Example: `SUM(x) FILTER (WHERE x > 10)` stores the `x > 10` predicate.
    filter: Option<AggregateFilter>,

    /// Accumulator state for all groups for one aggregate expression.
    accumulator: Box<dyn GroupsAccumulator>,

    /// Optional internal metrics owned by this aggregate expression.
    submetrics: Arc<dyn AggregateMetrics>,
}

pub(super) type AggregateAccumulator = HashAggregateAccumulator;

/// Function used by [`AggregateHashTable::aggregate_batch_inner`] to update one
/// accumulator with one evaluated input batch.
///
/// Arguments:
/// * accumulator to update.
/// * accumulator's compacted arguments and optional row-aligned selection.
/// * one group index per input row, mapping each row to its interned group.
/// * total number of groups currently interned in that buffer, including newly
///   interned groups.
pub(super) type AggregateBatchFn = fn(
    &mut AggregateAccumulator,
    &CompactedAccumulatorArgs,
    &[usize],
    usize,
) -> Result<()>;

/// Function used by [`AggregateHashTable::next_output_batch_inner`] to
/// materialize one accumulator's output columns.
///
/// Arguments:
/// * accumulator to materialize.
/// * group range to emit from the accumulator.
pub(super) type MaterializeAccumulatorFn =
    fn(&mut AggregateAccumulator, EmitTo) -> Result<Vec<ArrayRef>>;

/// Aggregate arguments compacted according to one aggregate's `FILTER`.
pub(super) struct CompactedAccumulatorArgs {
    /// Argument arrays containing only selected rows. Some aggregate functions take
    /// multiple arguments.
    pub(super) arguments: Vec<ArrayRef>,
    /// Original row-aligned selection used only to compact the matching group IDs.
    pub(super) selection: Option<BooleanArray>,
}

/// Evaluated aggregate arguments that preserve one output row per input row.
pub(super) struct RowAlignedAccumulatorArgs {
    /// Row-aligned argument arrays. Rejected rows are represented as nulls.
    pub(super) arguments: Vec<ArrayRef>,
    /// Original row-aligned filter passed through to state conversion.
    pub(super) filter: Option<BooleanArray>,
}

/// Evaluated all group by keys and accumulator args.
///
/// e.g., `select k+1, sum(v*v) from t group by (k+1)`, this function evaluates
/// `k+1`, `v*v`
pub(super) struct EvaluatedAggregateBatch {
    /// One entry per grouping set; each entry contains all evaluated group key
    /// arrays for the current input batch.
    pub(super) grouping_set_args: Vec<Vec<ArrayRef>>,

    /// Compacted arguments and selections, one entry per aggregate expression.
    pub(super) accumulator_args: Vec<CompactedAccumulatorArgs>,
}

/// Buffer for the aggregate hash table's group keys and accumulator states.
///
/// It accumulates input during aggregation and emits final results during the
/// outputting stage.
///
/// [`GroupValues`] stores the physical group-key layout, while
/// [`GroupsAccumulator`] stores per-group aggregate state.
pub(super) struct AggregateHashTableBuffer {
    /// GROUP BY expressions evaluated for each input batch.
    pub(super) group_by: Arc<PhysicalGroupBy>,

    /// Interned group keys. Accumulator state is stored separately by group index.
    pub(super) group_values: Box<dyn GroupValues>,

    /// Group index for each row in the current input batch.
    ///
    /// Each value indexes into `group_values`, and the same index is used by every
    /// accumulator to update that group's aggregate state.
    pub(super) batch_group_indices: Vec<usize>,

    /// One item per aggregate expression.
    ///
    /// Example: `COUNT(x), SUM(y)` creates two items. Each item owns the input
    /// expressions, optional filter, and accumulator state for all groups.
    pub(super) accumulators: Vec<HashAggregateAccumulator>,
}

pub(super) enum AggregateHashTableState {
    /// Accumulating input rows into group keys and aggregate state.
    Building(AggregateHashTableBuffer),
    /// Emitting results directly from group keys and aggregate state.
    Outputting(AggregateHashTableBuffer),
    /// Materialize all the output results, and then incrementally output in the `OutputtingMaterialized` state.
    ///
    /// Note this is a temporary solution until the `GroupValues` issue is solved:
    /// Issue: <https://github.com/apache/datafusion/issues/23178>
    OutputtingMaterialized(MaterializedAggregateOutput),
    Done,
}

/// Fully evaluated aggregate output and the next row offset to emit.
///
/// Final aggregate evaluation consumes accumulator state, and partial terminal
/// output should not repeatedly renumber group values with `EmitTo::First`.
/// Materialize once and then slice to honor `batch_size` across output polls.
pub(super) struct MaterializedAggregateOutput {
    batch: RecordBatch,
    offset: usize,
}

impl MaterializedAggregateOutput {
    pub(super) fn new(batch: RecordBatch) -> Self {
        Self { batch, offset: 0 }
    }

    pub(super) fn next_batch(
        &mut self,
        batch_size: usize,
    ) -> Result<Option<RecordBatch>> {
        debug_assert!(batch_size > 0);
        if self.is_exhausted() {
            return Ok(None);
        }

        let length = batch_size.min(self.batch.num_rows() - self.offset);
        let batch = self.batch.slice(self.offset, length);
        self.offset += length;
        compact_dictionaries(batch).map(Some)
    }

    pub(super) fn is_exhausted(&self) -> bool {
        self.offset >= self.batch.num_rows()
    }

    pub(super) fn memory_size(&self) -> usize {
        self.batch.get_array_memory_size()
    }
}

/// Gives each dictionary column of an emitted slice only the values its rows
/// reference, when it has more values than rows. A slice otherwise keeps the
/// values of every group, so work after this operator would grow with the group
/// count. Each group is emitted once, so this costs O(rows) overall.
fn compact_dictionaries(batch: RecordBatch) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let oversized = |column: &ArrayRef| {
        column
            .as_any_dictionary_opt()
            .is_some_and(|dictionary| dictionary.values().len() > rows)
    };
    if !batch.columns().iter().any(oversized) {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            if !oversized(column) {
                return Ok(Arc::clone(column));
            }
            downcast_dictionary_array! {
                column => Ok(Arc::new(compact_dictionary(column)?) as ArrayRef),
                dt => internal_err!("expected a dictionary array, got {dt}"),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// Compacts row-aligned group indices using an aggregate filter.
///
/// Returns `None` when every row is selected so callers can reuse the input
/// slice without allocating. At high selectivity, copying contiguous selected
/// ranges avoids branching once per row.
fn compact_group_indices(
    group_indices: &[usize],
    filter: &BooleanArray,
) -> Option<Vec<usize>> {
    debug_assert_eq!(group_indices.len(), filter.len());

    let filter = match filter.null_count() {
        0 => Cow::Borrowed(filter),
        _ => Cow::Owned(prep_null_mask_filter(filter)),
    };
    let mask = filter.values();
    let selected_rows = mask.count_set_bits();

    if selected_rows == group_indices.len() {
        return None;
    }

    let mut compacted = Vec::with_capacity(selected_rows);
    // Match scatter's strategy: above 80% selectivity, copy contiguous ranges.
    if selected_rows * 5 > group_indices.len() * 4 {
        for (start, end) in mask.set_slices() {
            compacted.extend_from_slice(&group_indices[start..end]);
        }
    } else {
        compacted.extend(mask.set_indices().map(|index| group_indices[index]));
    }
    debug_assert_eq!(compacted.len(), selected_rows);

    Some(compacted)
}

impl HashAggregateAccumulator {
    pub(super) fn new(
        aggregate_expr: Arc<AggregateFunctionExpr>,
        arguments: Vec<AggregateArgument>,
        filter: Option<Arc<dyn PhysicalExpr>>,
        accumulator: Box<dyn GroupsAccumulator>,
        submetrics: Arc<dyn AggregateMetrics>,
    ) -> Self {
        let filter = filter.map(|predicate| AggregateFilter::new(predicate, &arguments));
        Self {
            aggregate_expr,
            arguments,
            filter,
            accumulator,
            submetrics,
        }
    }

    /// Construct a new accumulator with the same definition, but with empty internal
    /// state buffers (empty [`GroupsAccumulator`]).
    pub(super) fn empty_like(&self) -> Result<Self> {
        let accumulator =
            create_group_accumulator(&self.aggregate_expr, Arc::clone(&self.submetrics))?;
        Ok(Self::new(
            Arc::clone(&self.aggregate_expr),
            self.arguments
                .iter()
                .map(AggregateArgument::empty_like)
                .collect(),
            self.filter
                .as_ref()
                .map(|filter| Arc::clone(filter.predicate())),
            accumulator,
            Arc::clone(&self.submetrics),
        ))
    }

    /// Evaluate aggregate arguments and filter for one input batch.
    ///
    /// For example, `AVG(2 / x) FILTER (WHERE x > 0)` evaluates `x > 0`
    /// first, then evaluates `2 / x` against a compact batch containing only
    /// selected rows. Filtered rows won't trigger errors such as divide by zero.
    /// Only the columns that the arguments read are copied into the compact
    /// batch (see [`AggregateFilter::select`]).
    ///
    /// Before updating [`GroupsAccumulator`], the retained selection is used to
    /// compact the matching group IDs and is not passed through.
    pub(super) fn evaluate_compacted_args(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<CompactedAccumulatorArgs> {
        let (selection, argument_batch) = match &mut self.filter {
            None => (None, Some(Cow::Borrowed(batch))),
            Some(filter) => {
                let selection = filter.evaluate(batch)?;
                let argument_batch = match selection.true_count() {
                    0 => None,
                    selected_rows if selected_rows == batch.num_rows() => {
                        Some(Cow::Borrowed(batch))
                    }
                    _ => Some(Cow::Owned(filter.select(batch, &selection)?)),
                };
                (Some(selection), argument_batch)
            }
        };
        let arguments = self
            .arguments
            .iter_mut()
            .map(|argument| {
                if let Some(argument_batch) = &argument_batch {
                    argument.evaluate(argument_batch)
                } else {
                    Ok(argument.null_array(0))
                }
            })
            .collect::<Result<_>>()?;

        Ok(CompactedAccumulatorArgs {
            arguments,
            selection,
        })
    }

    /// Evaluates selected arguments while preserving the input batch row count.
    ///
    /// Skip-partial conversion produces one state row per input row, so rejected
    /// rows remain as null argument values and the filter is passed to
    /// [`GroupsAccumulator::convert_to_state`].
    pub(super) fn evaluate_row_aligned_args(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<RowAlignedAccumulatorArgs> {
        let Some(filter) = &mut self.filter else {
            let arguments = self
                .arguments
                .iter_mut()
                .map(|argument| argument.evaluate(batch))
                .collect::<Result<_>>()?;
            return Ok(RowAlignedAccumulatorArgs {
                arguments,
                filter: None,
            });
        };

        let selection = filter.evaluate(batch)?;
        if !selection.has_true() {
            // No argument will be evaluated, so avoid constructing an empty
            // selected batch (or slicing every unused input column).
            return Ok(RowAlignedAccumulatorArgs {
                arguments: self.null_arguments(batch.num_rows()),
                filter: Some(selection),
            });
        }
        let selected = filter.select(batch, &selection)?;
        let arguments = self
            .arguments
            .iter_mut()
            .map(|argument| argument.evaluate_selection(batch, &selection, &selected))
            .collect::<Result<_>>()?;

        Ok(RowAlignedAccumulatorArgs {
            arguments,
            filter: Some(selection),
        })
    }

    pub(super) fn size(&self) -> usize {
        self.accumulator.size()
    }

    /// See [`GroupsAccumulator::shrink_to_fit`].
    pub(super) fn shrink_to_fit(&mut self) {
        self.accumulator.shrink_to_fit();
    }

    pub(super) fn update_batch(
        &mut self,
        values: &CompactedAccumulatorArgs,
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let filtered_group_indices = values
            .selection
            .as_ref()
            .and_then(|selection| compact_group_indices(group_indices, selection));
        let group_indices = filtered_group_indices.as_deref().unwrap_or(group_indices);
        self.accumulator.update_batch(
            &values.arguments,
            group_indices,
            None,
            total_num_groups,
        )
    }

    pub(super) fn merge_batch(
        &mut self,
        values: &CompactedAccumulatorArgs,
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        debug_assert!(values.selection.is_none());
        self.accumulator
            .merge_batch(&values.arguments, group_indices, total_num_groups)
    }

    /// Evaluating final aggregate results according to `EmitTo`, and reset inner
    /// states. (e.g. after `evaluate(EmitTo::All)`, it returns all accumulated groups
    /// , and clear the inner buffers)
    pub(super) fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        self.accumulator.evaluate(emit_to)
    }

    pub(super) fn evaluate_to_columns(
        &mut self,
        emit_to: EmitTo,
    ) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit_to)?])
    }

    /// Evaluating partial aggregate results according to `EmitTo`, and reset inner
    /// states. (e.g. after `state(EmitTo::All)`, it returns all accumulated groups
    /// , and clear the inner buffers)
    pub(super) fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.accumulator.state(emit_to)
    }

    /// Converts evaluated row-aligned arguments directly to partial state.
    pub(super) fn convert_to_state(
        &self,
        values: &RowAlignedAccumulatorArgs,
    ) -> Result<Vec<ArrayRef>> {
        self.accumulator
            .convert_to_state(&values.arguments, values.filter.as_ref())
    }

    pub(super) fn null_arguments(&self, num_rows: usize) -> Vec<ArrayRef> {
        self.arguments
            .iter()
            .map(|argument| argument.null_array(num_rows))
            .collect()
    }
}

impl AggregateHashTableState {
    pub(super) fn building(&self) -> &AggregateHashTableBuffer {
        let Self::Building(state) = self else {
            unreachable!("hash aggregate table is not building")
        };
        state
    }

    pub(super) fn building_mut(&mut self) -> &mut AggregateHashTableBuffer {
        let Self::Building(state) = self else {
            unreachable!("hash aggregate table is not building")
        };
        state
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use arrow::array::{
        Array, BooleanArray, DictionaryArray, Int32Array, Int64Array, ListBuilder,
        PrimitiveArray, StringArray, UInt32Array, UInt32Builder,
    };
    use arrow::buffer::ScalarBuffer;
    use arrow::compute::cast;
    use arrow::datatypes::{
        ArrowDictionaryKeyType, ArrowNativeType, DataType, Field, Int8Type, Schema,
        UInt8Type,
    };
    use datafusion_expr::AggregateMetric;
    use datafusion_functions_aggregate::{array_agg::array_agg_udaf, sum::sum_udaf};
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{Column, col};

    use super::*;
    use crate::aggregates::group_values::aggregate_sub_metrics;
    use crate::metrics::ExecutionPlanMetricsSet;

    #[derive(Debug)]
    struct CountingMetric(Arc<AtomicUsize>);

    impl AggregateMetric for CountingMetric {
        fn add_duration(&self, _duration: Duration) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[derive(Debug)]
    struct CountingMetrics {
        resolutions: Arc<AtomicUsize>,
        durations: Arc<AtomicUsize>,
    }

    impl AggregateMetrics for CountingMetrics {
        fn metric(&self, _subphase: &'static str) -> Arc<dyn AggregateMetric> {
            self.resolutions.fetch_add(1, Ordering::Relaxed);
            Arc::new(CountingMetric(Arc::clone(&self.durations)))
        }
    }

    /// `array_agg(DISTINCT)` has a native groups accumulator, so build the
    /// per-group adapter explicitly to cover its metric handling.
    fn distinct_adapter(
        aggregate_expr: Arc<AggregateFunctionExpr>,
        metrics: Arc<dyn AggregateMetrics>,
    ) -> GroupsAccumulatorAdapter {
        let mut adapter =
            GroupsAccumulatorAdapter::new(move || aggregate_expr.create_accumulator());
        adapter.set_metrics(metrics);
        adapter
    }

    #[test]
    fn grouped_distinct_adapter_installs_metrics_for_conversion_and_update() -> Result<()>
    {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt32,
            false,
        )]));
        let aggregate_expr = Arc::new(
            AggregateExprBuilder::new(array_agg_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .distinct()
                .alias("distinct_values")
                .build()?,
        );
        let metric_resolutions = Arc::new(AtomicUsize::new(0));
        let metric_durations = Arc::new(AtomicUsize::new(0));
        let mut accumulator = distinct_adapter(
            aggregate_expr,
            Arc::new(CountingMetrics {
                resolutions: Arc::clone(&metric_resolutions),
                durations: Arc::clone(&metric_durations),
            }),
        );
        let values: ArrayRef = Arc::new(UInt32Array::from(vec![1, 2, 3]));

        accumulator.convert_to_state(&[Arc::clone(&values)], None)?;
        accumulator.update_batch(&[values], &[0, 1, 2], None, 3)?;

        // Three temporary conversion accumulators and three grouped accumulators
        // each receive the aggregate expression's metrics.
        assert_eq!(metric_resolutions.load(Ordering::Relaxed), 6);
        assert_eq!(metric_durations.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[test]
    fn grouped_distinct_adapter_merge_records_metric_once() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt32,
            false,
        )]));
        let aggregate_expr = Arc::new(
            AggregateExprBuilder::new(array_agg_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .distinct()
                .alias("distinct_values")
                .build()?,
        );
        let metric_resolutions = Arc::new(AtomicUsize::new(0));
        let metric_durations = Arc::new(AtomicUsize::new(0));
        let mut accumulator = distinct_adapter(
            aggregate_expr,
            Arc::new(CountingMetrics {
                resolutions: Arc::clone(&metric_resolutions),
                durations: Arc::clone(&metric_durations),
            }),
        );

        let mut state = ListBuilder::new(UInt32Builder::new());
        for value in [1, 2, 3] {
            state.append_value([Some(value)]);
        }
        accumulator.merge_batch(&[Arc::new(state.finish())], &[1, 2, 3], 4)?;

        // Four group accumulators each receive the aggregate expression's metrics.
        assert_eq!(metric_resolutions.load(Ordering::Relaxed), 4);
        assert_eq!(metric_durations.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn compact_group_indices_uses_filter_bitmap() {
        let group_indices = (0..10).collect::<Vec<_>>();
        let all_true = BooleanArray::from(vec![true; 10]);
        assert_eq!(compact_group_indices(&group_indices, &all_true), None);

        let high_selectivity =
            BooleanArray::from((0..10).map(|index| index != 4).collect::<Vec<_>>());
        assert_eq!(
            compact_group_indices(&group_indices, &high_selectivity),
            Some(vec![0, 1, 2, 3, 5, 6, 7, 8, 9])
        );

        let with_nulls =
            BooleanArray::from(vec![Some(true), None, Some(false), Some(true), None]);
        assert_eq!(
            compact_group_indices(&group_indices[..5], &with_nulls),
            Some(vec![0, 3])
        );
    }

    #[test]
    fn materialized_aggregate_output_slices_batches_until_exhausted() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_col",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]))],
        )?;
        let mut output = MaterializedAggregateOutput::new(batch);

        assert_eq!(int32_values(&output.next_batch(2)?.unwrap(), 0), vec![1, 2]);
        assert_eq!(int32_values(&output.next_batch(2)?.unwrap(), 0), vec![3, 4]);
        assert_eq!(int32_values(&output.next_batch(2)?.unwrap(), 0), vec![5]);
        assert!(output.next_batch(2)?.is_none());
        assert!(output.is_exhausted());

        Ok(())
    }

    fn dictionary_batch<K: ArrowDictionaryKeyType>(
        keys: PrimitiveArray<K>,
        num_values: usize,
    ) -> Result<RecordBatch> {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..num_values).map(|i| format!("v{i}")),
        ));
        let dictionary: ArrayRef = Arc::new(DictionaryArray::try_new(keys, values)?);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_col",
            dictionary.data_type().clone(),
            true,
        )]));
        Ok(RecordBatch::try_new(schema, vec![dictionary])?)
    }

    fn num_dictionary_values(batch: &RecordBatch) -> usize {
        batch.column(0).as_any_dictionary().values().len()
    }

    fn decoded(batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(cast(batch.column(0), &DataType::Utf8)?)
    }

    #[test]
    fn next_batch_gives_a_slice_only_the_dictionary_values_it_references() -> Result<()> {
        // Multi-column group keys repeat dictionary keys, and a group can be NULL
        let keys =
            Int32Array::from(vec![Some(5), Some(5), None, Some(7), Some(1), Some(9)]);
        let batch = dictionary_batch(keys, 20)?;
        let mut output = MaterializedAggregateOutput::new(batch.clone());

        let first = output.next_batch(4)?.unwrap();
        assert_eq!(num_dictionary_values(&first), 2);
        assert_eq!(&decoded(&first)?, &decoded(&batch.slice(0, 4))?);

        let second = output.next_batch(4)?.unwrap();
        assert_eq!(num_dictionary_values(&second), 2);
        assert_eq!(&decoded(&second)?, &decoded(&batch.slice(4, 2))?);
        Ok(())
    }

    #[test]
    fn next_batch_keeps_a_dictionary_with_no_more_values_than_rows() -> Result<()> {
        let batch = dictionary_batch(Int32Array::from(vec![0, 1, 2, 3]), 4)?;
        let mut output = MaterializedAggregateOutput::new(batch.clone());
        let slice = output.next_batch(4)?.unwrap();
        assert!(Arc::ptr_eq(
            slice.column(0).as_any_dictionary().values(),
            batch.column(0).as_any_dictionary().values(),
        ));
        Ok(())
    }

    // Arrow doesn't require the key type to be able to index every value, so
    // a slice can have more rows than the key type holds.
    #[test]
    fn next_batch_with_more_rows_than_the_key_type_holds() -> Result<()> {
        fn check<K: ArrowDictionaryKeyType>(distinct_keys: usize) -> Result<()> {
            let keys: ScalarBuffer<K::Native> = (0..300)
                .map(|i| K::Native::usize_as(i % distinct_keys))
                .collect();
            let batch = dictionary_batch(PrimitiveArray::<K>::new(keys, None), 1000)?;
            let mut output = MaterializedAggregateOutput::new(batch.clone());
            let slice = output.next_batch(300)?.unwrap();
            assert_eq!(num_dictionary_values(&slice), distinct_keys);
            assert_eq!(&decoded(&slice)?, &decoded(&batch)?);
            Ok(())
        }
        check::<UInt8Type>(250)?;
        check::<Int8Type>(120)
    }

    #[test]
    fn convert_to_state_preserves_rows_and_metrics() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("include", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
                Arc::new(BooleanArray::from(vec![true, false, true, false])),
            ],
        )?;
        let metrics = ExecutionPlanMetricsSet::new();
        let submetrics = aggregate_sub_metrics(&metrics, 0, ["SUM(value)"])
            .pop()
            .expect("one aggregate submetric factory");
        let mut accumulator = sum_accumulator(&schema, "include", 1, submetrics)?;
        let group_by_metrics = GroupByMetrics::new(&metrics, 0);
        let argument_metrics = AggregateArgumentMetrics::new(&metrics, 0, ["SUM(value)"]);
        let accumulator_metrics = AggregateAccumulatorMetrics::new(
            &metrics,
            0,
            ["SUM(value)"],
            &[AccumulatorPhase::ConvertToState],
        );

        let values = group_by_metrics.time_aggregate_arguments(|| {
            argument_metrics.time(0, || accumulator.evaluate_row_aligned_args(&batch))
        })?;
        let state =
            accumulator_metrics.time(0, AccumulatorPhase::ConvertToState, || {
                accumulator.convert_to_state(&values)
            })?;

        assert_eq!(
            int64_options(&state[0]),
            vec![Some(10), None, Some(30), None]
        );
        let metrics = metrics.clone_inner();
        for metric_name in [
            "aggregate_arguments_time",
            "agg_expr_0_arguments_time",
            "agg_expr_0_convert_to_state_time",
        ] {
            assert!(
                metrics
                    .sum_by_name(metric_name)
                    .is_some_and(|time| { time.as_usize() > 0 })
            );
        }

        Ok(())
    }

    fn sum_accumulator(
        schema: &SchemaRef,
        filter_name: &str,
        filter_index: usize,
        submetrics: Arc<dyn AggregateMetrics>,
    ) -> Result<HashAggregateAccumulator> {
        let argument: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
        let aggregate_expr = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![Arc::clone(&argument)])
                .schema(Arc::clone(schema))
                .alias("SUM(value)")
                .build()?,
        );
        let accumulator =
            create_group_accumulator(&aggregate_expr, Arc::clone(&submetrics))?;
        Ok(HashAggregateAccumulator::new(
            aggregate_expr,
            vec![AggregateArgument::try_new(argument, schema)?],
            Some(Arc::new(Column::new(filter_name, filter_index))),
            accumulator,
            submetrics,
        ))
    }

    fn int64_options(array: &ArrayRef) -> Vec<Option<i64>> {
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    fn int32_values(batch: &RecordBatch, column: usize) -> Vec<i32> {
        let array = batch
            .column(column)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        (0..array.len()).map(|idx| array.value(idx)).collect()
    }
}
