// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::record_batch::RecordBatch;

use crate::metrics;

// Retry promptly at first, then limit repeated work on ineffective aggregation
// without allowing an indefinitely growing delay before conditions are checked.
const INITIAL_REPROBE_SKIP_MULTIPLIER: usize = 4;
const MAX_REPROBE_SKIP_MULTIPLIER: usize = 16;

/// Tracks if the aggregate should skip partial aggregations
///
/// After an ineffective probe, skip four times the larger of the row threshold
/// and the triggering batch. Consecutive ineffective probes double this interval
/// up to sixteen times; a useful decision resets the multiplier to four.
/// Probe counters include groups recreated after early emission and remain
/// cumulative until a skip interval ends.
pub(super) struct SkipAggregationProbe {
    // ========================================================================
    // PROPERTIES:
    // These fields are initialized at the start and remain constant throughout
    // the execution.
    // ========================================================================
    /// Aggregation ratio check performed when the number of input rows exceeds
    /// this threshold (from `SessionConfig`)
    probe_rows_threshold: usize,
    /// Maximum ratio of `num_groups` to `input_rows` for continuing aggregation
    /// (from `SessionConfig`). If the ratio exceeds this value, aggregation
    /// is skipped and input rows are directly converted to output
    probe_ratio_threshold: f64,

    // ========================================================================
    // STATES:
    // Fields changes during execution. Can be buffer, or state flags that
    // influence the execution in the parent aggregate stream
    // ========================================================================
    state: ProbeState,
    /// Multiplier for the next skip window; reset after a useful probe.
    skip_multiplier: usize,

    // ========================================================================
    // METRICS:
    // ========================================================================
    /// Number of rows where state was output without aggregation.
    ///
    /// * If 0, all input rows were aggregated (should_skip was always false)
    ///
    /// * if greater than zero, the number of rows which were output directly
    ///   without aggregation
    skipped_aggregation_rows: metrics::Count,
}

enum ProbeState {
    Probing {
        input_rows: usize,
        num_groups: usize,
    },
    Skipping {
        rows_left: usize,
    },
}

impl SkipAggregationProbe {
    pub(super) fn new(
        probe_rows_threshold: usize,
        probe_ratio_threshold: f64,
        skipped_aggregation_rows: metrics::Count,
    ) -> Self {
        Self {
            probe_rows_threshold,
            probe_ratio_threshold,
            state: ProbeState::Probing {
                input_rows: 0,
                num_groups: 0,
            },
            skip_multiplier: INITIAL_REPROBE_SKIP_MULTIPLIER,
            skipped_aggregation_rows,
        }
    }

    /// Adds a batch's input rows and newly created groups to the active probe.
    pub(super) fn update_state(&mut self, input_rows: usize, new_groups: usize) {
        let ProbeState::Probing {
            input_rows: total_rows,
            num_groups,
        } = &mut self.state
        else {
            return;
        };
        *total_rows += input_rows;
        *num_groups += new_groups;
        if *total_rows > 0 && *total_rows >= self.probe_rows_threshold {
            if *num_groups as f64 / *total_rows as f64 > self.probe_ratio_threshold {
                // A long useful phase must not delay recovery after a later skip.
                // Account for batches larger than the configured probe window.
                self.state = ProbeState::Skipping {
                    rows_left: self
                        .probe_rows_threshold
                        .max(input_rows)
                        .saturating_mul(self.skip_multiplier),
                };
                self.skip_multiplier = self
                    .skip_multiplier
                    .saturating_mul(2)
                    .min(MAX_REPROBE_SKIP_MULTIPLIER);
            } else {
                self.skip_multiplier = INITIAL_REPROBE_SKIP_MULTIPLIER;
            }
        }
    }

    pub(super) fn should_skip(&self) -> bool {
        matches!(self.state, ProbeState::Skipping { .. })
    }

    /// Record the number of rows that were output directly without aggregation
    pub(super) fn record_skipped(&mut self, batch: &RecordBatch) {
        self.skipped_aggregation_rows.add(batch.num_rows());
        // No non-empty probe can satisfy a non-positive ratio threshold.
        if self.probe_ratio_threshold <= 0.0 {
            return;
        }
        let ProbeState::Skipping { rows_left } = &mut self.state else {
            return;
        };
        *rows_left = rows_left.saturating_sub(batch.num_rows());
        if *rows_left == 0 {
            self.state = ProbeState::Probing {
                input_rows: 0,
                num_groups: 0,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};

    fn skip_rows(probe: &mut SkipAggregationProbe, rows: usize) {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![0; rows]))],
        )
        .unwrap();
        probe.record_skipped(&batch);
    }

    #[rstest::rstest]
    #[case::zero_threshold(0, 8)]
    #[case::exact_window(8, 8)]
    #[case::oversized_batch(8, 32)]
    fn test_reprobe_backoff_is_bounded(
        #[case] probe_rows_threshold: usize,
        #[case] batch_rows: usize,
    ) {
        let mut probe =
            SkipAggregationProbe::new(probe_rows_threshold, 0.8, metrics::Count::new());
        for multiplier in [4, 8, 16, 16, 16] {
            probe.update_state(batch_rows, batch_rows);
            assert!(probe.should_skip());
            skip_rows(&mut probe, batch_rows * multiplier - 1);
            assert!(probe.should_skip());
            skip_rows(&mut probe, 0);
            assert!(probe.should_skip());
            skip_rows(&mut probe, 1);
            assert!(!probe.should_skip());
            probe.update_state(0, 0);
            assert!(!probe.should_skip());
        }
    }

    #[test]
    fn test_reprobe_backoff_resets_after_useful_window() {
        let mut probe = SkipAggregationProbe::new(8, 0.8, metrics::Count::new());
        for multiplier in [4, 8, 16] {
            probe.update_state(8, 8);
            skip_rows(&mut probe, 8 * multiplier);
            assert!(!probe.should_skip());
        }

        // A short useful prefix does not establish that the probe is useful.
        probe.update_state(4, 2);
        probe.update_state(12, 12);
        assert!(probe.should_skip());
        skip_rows(&mut probe, 16 * 12 - 1);
        assert!(probe.should_skip());
        skip_rows(&mut probe, 1);
        assert!(!probe.should_skip());

        probe.update_state(8, 4);
        assert!(!probe.should_skip());
        probe.update_state(32, 32);
        assert!(probe.should_skip());
        skip_rows(&mut probe, 4 * 32 - 1);
        assert!(probe.should_skip());
        skip_rows(&mut probe, 1);
        assert!(!probe.should_skip());
    }

    #[test]
    fn test_skip_aggregation_probe_equality_does_not_skip() {
        // When num_groups / input_rows == probe_ratio_threshold, the `>` boundary
        // means we must NOT skip: equality is not sufficient to trigger skip.
        let threshold_ratio = 0.5_f64;
        let threshold_rows = 10_usize;
        let mut probe = SkipAggregationProbe::new(
            threshold_rows,
            threshold_ratio,
            metrics::Count::new(),
        );

        // 10 rows, 5 groups: ratio = 5/10 = 0.5 exactly equals threshold
        probe.update_state(10, 5);

        assert!(
            !probe.should_skip(),
            "ratio == threshold should not trigger skip (boundary is exclusive)"
        );
    }
}
