// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A memory-conscious aggregation implementation that limits group buckets to a fixed number

use crate::SendableRecordBatchStream;
use crate::aggregates::group_values::{AggregateArgumentMetrics, GroupByMetrics};
use crate::aggregates::topk::priority_map::PriorityMap;
use crate::aggregates::{
    AggregateExec, PhysicalGroupBy, aggregate_expressions, aggregate_metric_label,
    evaluate_group_by,
};
use crate::metrics::BaselineMetrics;
use crate::stream::{EmptyRecordBatchStream, RecordBatchStreamAdapter};
use arrow::array::{Array, ArrayRef, RecordBatch, new_null_array};
use arrow::compute::concat;
use arrow::datatypes::SchemaRef;
use arrow::util::pretty::print_batches;
use datafusion_common::Result;
use datafusion_execution::{TaskContext, async_try_stream};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::metrics::RecordOutput;
use datafusion_physical_expr_common::utils::evaluate_expressions_to_arrays;
use futures::StreamExt;
use log::{Level, trace};
use std::sync::Arc;

pub struct GroupedTopKAggregateStream {
    partition: usize,
    row_count: usize,
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    baseline_metrics: BaselineMetrics,
    group_by_metrics: GroupByMetrics,
    // TopK directly maintains MIN/MAX values in its priority map, so it has no
    // accumulator update, merge, state, or evaluate phases to time.
    aggregate_argument_metrics: AggregateArgumentMetrics,
    aggregate_arguments: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    group_by: Arc<PhysicalGroupBy>,
    priority_map: PriorityMap,
    /// Whether a NULL group key has been seen for a group-by-only aggregation.
    null_group_seen: bool,
    /// Maximum number of rows emitted in a single output batch.
    batch_size: usize,
}

impl GroupedTopKAggregateStream {
    pub fn new(
        aggr: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
        limit: usize,
        descending: bool,
    ) -> Result<Self> {
        let agg_schema = Arc::clone(&aggr.schema);
        let group_by = Arc::clone(aggr.group_by());
        let input = aggr.input.execute(partition, Arc::clone(context))?;
        let batch_size = context.session_config().batch_size();
        let baseline_metrics = BaselineMetrics::new(&aggr.metrics, partition)
            .with_cpu_time(context.session_config().cpu_time_metrics());
        let group_by_metrics = GroupByMetrics::new_topk(&aggr.metrics, partition);
        let aggregate_argument_metrics = AggregateArgumentMetrics::new(
            &aggr.metrics,
            partition,
            aggr.aggr_expr()
                .iter()
                .map(|agg_expr| aggregate_metric_label(agg_expr)),
        );
        let aggregate_arguments =
            aggregate_expressions(aggr.aggr_expr(), &aggr.mode, group_by.expr.len())?;

        let (expr, _) = &aggr.group_expr().expr()[0];
        let kt = expr.data_type(&aggr.input().schema())?;

        // The TopK state has already validated the single key/aggregate shape,
        // types, and direction. MIN/MAX use their value type; grouping-only
        // aggregation uses its key as the priority value too.
        let vt = aggr.aggr_expr().first().map_or_else(
            || kt.clone(),
            |aggregate| aggregate.field().data_type().clone(),
        );

        // Note: Null values in aggregate columns are filtered by the aggregation layer
        // before reaching the heap, so the heap implementations don't need explicit null handling.
        let priority_map = PriorityMap::new(kt, vt, limit, descending)?;

        Ok(GroupedTopKAggregateStream {
            partition,
            row_count: 0,
            schema: agg_schema,
            input,
            baseline_metrics,
            group_by_metrics,
            aggregate_argument_metrics,
            aggregate_arguments,
            group_by,
            priority_map,
            null_group_seen: false,
            batch_size,
        })
    }
}

impl GroupedTopKAggregateStream {
    fn is_group_by_only(&self) -> bool {
        self.aggregate_arguments.is_empty()
    }

    fn intern(&mut self, ids: &ArrayRef, vals: &ArrayRef) -> Result<()> {
        let group_by_metrics = self.group_by_metrics.clone();
        group_by_metrics.time_topk_maintenance(|| {
            let len = ids.len();
            self.priority_map
                .set_batch(Arc::clone(ids), Arc::clone(vals));

            let has_nulls = vals.null_count() > 0;
            let is_group_by_only = self.is_group_by_only();
            if has_nulls && is_group_by_only {
                self.null_group_seen = true;
            }
            // Keep the common no-NULL path free of NULL bookkeeping. Once a NULL
            // group exists, use the NULL-aware path until it has been resolved.
            let track_null_groups =
                !is_group_by_only && (has_nulls || self.priority_map.has_null_groups());
            for row_idx in 0..len {
                if has_nulls && vals.is_null(row_idx) {
                    // MIN/MAX ignore NULL inputs, but a group whose values are all
                    // NULL must still be emitted with a NULL aggregate value, so
                    // track it. (GROUP BY-only aggregations handle NULL group keys
                    // via `null_group_seen` instead.)
                    if !is_group_by_only {
                        self.priority_map.insert_null(row_idx);
                    }
                    continue;
                }
                if track_null_groups {
                    self.priority_map.insert_with_null_groups(row_idx)?;
                } else {
                    self.priority_map.insert(row_idx)?;
                }
            }
            Ok(())
        })
    }

    fn emit_columns(&mut self) -> Result<Vec<ArrayRef>> {
        let mut cols = if self.priority_map.is_empty() {
            vec![]
        } else {
            self.priority_map.emit()?
        };

        // GROUP BY-only aggregation covers DISTINCT-like queries. The group
        // key and heap value are the same column, but the output schema has
        // only the group key.
        if self.is_group_by_only() {
            cols.truncate(1);
            if self.null_group_seen {
                self.append_null_group(&mut cols)?;
            }
        }

        Ok(cols)
    }

    fn append_null_group(&self, cols: &mut Vec<ArrayRef>) -> Result<()> {
        let dt = self.schema.field(0).data_type();
        let null_arr = new_null_array(dt, 1);
        if cols.is_empty() {
            cols.push(null_arr);
        } else {
            // NULL group keys are tracked outside the heap, so append a
            // one-row NULL array to the emitted non-NULL group key column.
            cols[0] = concat(&[cols[0].as_ref(), null_arr.as_ref()])?;
        }
        Ok(())
    }

    pub(crate) fn into_stream(mut self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let stream = async_try_stream(|mut emitter| async move {
            let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
            while let Some(batch) = self.input.next().await.transpose()? {
                let _timer = elapsed_compute.timer();
                trace!(
                    "partition {} has {} rows and got batch with {} rows",
                    self.partition,
                    self.row_count,
                    batch.num_rows()
                );
                if log::log_enabled!(Level::Trace) && batch.num_rows() < 20 {
                    print_batches(std::slice::from_ref(&batch))?;
                }
                self.row_count += batch.num_rows();
                let group_by_values =
                    self.group_by_metrics.time_group_key_preparation(|| {
                        evaluate_group_by(&self.group_by, &batch)
                    })?;
                assert_eq!(group_by_values.len(), 1, "Exactly 1 group value required");
                assert_eq!(
                    group_by_values[0].len(),
                    1,
                    "Exactly 1 group value required"
                );
                let group_by_values = Arc::clone(&group_by_values[0][0]);
                let input_values = if self.is_group_by_only() {
                    Arc::clone(&group_by_values)
                } else {
                    let input_values =
                        self.group_by_metrics.time_aggregate_arguments(|| {
                            self.aggregate_arguments
                                .iter()
                                .enumerate()
                                .map(|(idx, expr)| {
                                    self.aggregate_argument_metrics.time(idx, || {
                                        evaluate_expressions_to_arrays(expr, &batch)
                                    })
                                })
                                .collect::<Result<Vec<_>>>()
                        })?;
                    assert_eq!(input_values.len(), 1, "Exactly 1 input required");
                    assert_eq!(input_values[0].len(), 1, "Exactly 1 input required");
                    Arc::clone(&input_values[0][0])
                };
                self.intern(&group_by_values, &input_values)?;
            }
            let input_schema = self.input.schema();
            drop(std::mem::replace(
                &mut self.input,
                Box::pin(EmptyRecordBatchStream::new(input_schema)),
            ));
            if self.priority_map.is_empty() && !self.null_group_seen {
                trace!("partition {} emit None", self.partition);
                return Ok(());
            }
            let group_by_metrics = self.group_by_metrics.clone();
            let output = group_by_metrics.time_emitting(|| {
                let cols = self.emit_columns()?;
                RecordBatch::try_new(Arc::clone(&self.schema), cols)
            })?;
            for offset in (0..output.num_rows()).step_by(self.batch_size) {
                let len = self.batch_size.min(output.num_rows() - offset);
                let batch = output.slice(offset, len);
                trace!(
                    "partition {} emit batch with {} rows",
                    self.partition,
                    batch.num_rows()
                );
                if log::log_enabled!(Level::Trace) {
                    print_batches(std::slice::from_ref(&batch))?;
                }
                emitter
                    .emit(batch.record_output(&self.baseline_metrics))
                    .await;
            }
            Ok(())
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExecutionPlan;
    use crate::aggregates::AggregateMode;
    use crate::collect;
    use crate::metrics::MetricValue;
    use crate::test::TestMemoryExec;
    use arrow::array::{Float64Array, UInt32Array};
    use arrow::compute::SortOptions;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::assert_batches_eq;
    use datafusion_functions_aggregate::min_max::min_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::col;

    #[tokio::test]
    async fn output_respects_batch_size() -> Result<()> {
        use datafusion_execution::config::SessionConfig;

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::UInt32, false),
            Field::new("a", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(Float64Array::from(vec![6.0, 5.0, 4.0, 3.0, 2.0, 1.0])),
            ],
        )?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".to_string())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(min_udaf(), vec![col("a", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("MIN(a)")
                .build()?,
        );
        let aggregate_exec = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![aggregate],
                vec![None],
                input,
                schema,
            )?
            .try_optimize_topk(5, "MIN(a)", SortOptions::new(false, false))
            .unwrap()
            .data,
        );
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(2)),
        );

        let batches = collect(Arc::clone(&aggregate_exec) as _, context).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        let metrics = aggregate_exec.metrics().expect("aggregate metrics");
        assert_eq!(metrics.output_rows(), Some(5));
        let output_batches = metrics
            .sum(|m| matches!(m.value(), MetricValue::OutputBatches(_)))
            .expect("output batch metric");
        assert_eq!(output_batches.as_usize(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_topk_aggregate_argument_metrics() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::UInt32, false),
            Field::new("a", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 3, 4])),
                Arc::new(Float64Array::from(vec![4.0, 3.0, 2.0, 1.0])),
            ],
        )?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".to_string())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(min_udaf(), vec![col("a", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("MIN(a)")
                .build()?,
        );
        let aggregate_exec = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![aggregate],
                vec![None],
                input,
                schema,
            )?
            .try_optimize_topk(2, "MIN(a)", SortOptions::new(false, false))
            .unwrap()
            .data,
        );
        let context = Arc::new(TaskContext::default());
        let result = collect(Arc::clone(&aggregate_exec) as _, context).await?;
        assert_batches_eq!(
            [
                "+---+--------+",
                "| k | MIN(a) |",
                "+---+--------+",
                "| 4 | 1.0    |",
                "| 3 | 2.0    |",
                "+---+--------+",
            ],
            &result
        );

        let metrics = aggregate_exec.metrics().unwrap();
        let argument_metric = metrics.iter().find(|metric| {
            matches!(
                metric.value(),
                MetricValue::Time { name, .. } if name == "agg_expr_0_arguments_time"
            ) && metric
                .labels()
                .iter()
                .any(|label| label.name() == "aggregate" && label.value() == "MIN(a)")
        });
        assert!(argument_metric.is_some());
        assert!(argument_metric.unwrap().value().as_usize() > 0);

        let topk_maintenance_time = metrics.sum_by_name("topk_maintenance_time");
        assert!(topk_maintenance_time.is_some());
        assert!(topk_maintenance_time.unwrap().as_usize() > 0);

        let group_id_time = metrics.sum_by_name("time_calculating_group_ids");
        assert!(group_id_time.is_some());
        assert!(group_id_time.unwrap().as_usize() > 0);
        assert!(metrics.sum_by_name("aggregation_time").is_none());

        Ok(())
    }
}
