// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Decides how many times a benchmark runs one query.
//!
//! | `--max-time` | Behavior                                                    |
//! |--------------|-------------------------------------------------------------|
//! | not set      | Run exactly `--iterations` times.                           |
//! | set          | Run at least `--iterations` times, then stop at the first   |
//! |              | of: the median converges to `--target-precision`, the query |
//! |              | used `--max-time` seconds, or `--max-iterations` runs.      |
//!
//! With `--lockstep-in` and `--lockstep-out`, an external orchestrator
//! (`benchmarks/interleave.py`) makes every stopping decision. It runs a
//! baseline and a branch process side by side and alternates their
//! iterations. See [`Lockstep`].
//!
//! Each query runs one warm-up iteration first, which no statistic or results
//! file includes. The first iteration of a query allocates memory that later
//! iterations reuse, so it measures a state that the others do not.

use datafusion_common::instant::Instant;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

/// Fewest samples for which [`median_ci_rel_half_width`] gives a 95% interval
/// narrower than the full sample range.
const MIN_SAMPLES_FOR_CI: usize = 6;

/// Controls the iteration loop of one query, as set by the `--iterations`,
/// `--max-time`, `--target-precision` and `--max-iterations` flags of
/// [`CommonOpt`](crate::util::CommonOpt).
///
/// ```ignore
/// let mut sampler = common.sampler();
/// while let Some(i) = sampler.next_iteration() {
///     let start = Instant::now();
///     run_query().await?;
///     if !sampler.record(start.elapsed()) {
///         continue; // the warm-up iteration
///     }
///     report(i);
/// }
/// ```
#[derive(Debug)]
pub struct Sampler {
    min_iterations: usize,
    max_iterations: usize,
    adaptive: Option<Adaptive>,
    lockstep: Option<&'static Mutex<Lockstep>>,
    started: Instant,
    samples: Vec<f64>,
    /// Whether the warm-up iteration ran.
    warmed_up: bool,
    /// In lockstep mode, whether the orchestrator ended this query with
    /// `stop`. A sampler dropped before that belongs to a failed query.
    stopped: bool,
}

#[derive(Debug, Clone, Copy)]
struct Adaptive {
    budget: Duration,
    target_precision: f64,
}

impl Sampler {
    /// A sampler that runs exactly `iterations` measured times.
    pub fn fixed(iterations: usize) -> Self {
        Self {
            min_iterations: iterations,
            max_iterations: iterations,
            adaptive: None,
            lockstep: None,
            started: Instant::now(),
            samples: Vec::with_capacity(iterations),
            warmed_up: false,
            stopped: false,
        }
    }

    /// A sampler that runs between `min_iterations` and `max_iterations`
    /// times. It stops early when the relative half-width of the 95%
    /// confidence interval of the median is at most `target_precision`, or
    /// when `budget` has passed since the first iteration started.
    pub fn adaptive(
        min_iterations: usize,
        max_iterations: usize,
        budget: Duration,
        target_precision: f64,
    ) -> Self {
        Self {
            min_iterations,
            max_iterations: max_iterations.max(min_iterations),
            adaptive: Some(Adaptive {
                budget,
                target_precision,
            }),
            lockstep: None,
            started: Instant::now(),
            samples: vec![],
            warmed_up: false,
            stopped: false,
        }
    }

    /// A sampler that asks the orchestrator behind `lockstep` before each
    /// iteration and reports each duration to it.
    pub fn lockstep(lockstep: &'static Mutex<Lockstep>) -> Self {
        Self {
            min_iterations: 0,
            max_iterations: usize::MAX,
            adaptive: None,
            lockstep: Some(lockstep),
            started: Instant::now(),
            samples: vec![],
            warmed_up: false,
            stopped: false,
        }
    }

    /// Returns the index of the next measured iteration to run, or `None` to
    /// stop. The warm-up iteration gets the same index as the first measured one.
    pub fn next_iteration(&mut self) -> Option<usize> {
        let n = self.samples.len();
        if let Some(lockstep) = self.lockstep {
            let run = lockstep.lock().expect("lockstep poisoned").ask();
            self.stopped = !run;
            return run.then_some(n);
        }
        if !self.warmed_up {
            return (self.max_iterations > 0).then_some(0);
        }
        if n == 0 {
            self.started = Instant::now();
        }
        if n < self.min_iterations {
            return Some(n);
        }
        if n >= self.max_iterations {
            return None;
        }
        let adaptive = self.adaptive?;
        if self.started.elapsed() >= adaptive.budget {
            return None;
        }
        match median_ci_rel_half_width(&self.samples) {
            Some(width) if width <= adaptive.target_precision => None,
            _ => Some(n),
        }
    }

    /// Records the duration of the iteration that [`Self::next_iteration`]
    /// last returned. Returns `false` for the warm-up iteration, which the
    /// caller must not report.
    #[must_use = "the caller must skip the warm-up iteration"]
    pub fn record(&mut self, elapsed: Duration) -> bool {
        if let Some(lockstep) = self.lockstep {
            lockstep.lock().expect("lockstep poisoned").report(elapsed);
        }
        if !self.warmed_up {
            self.warmed_up = true;
            return false;
        }
        self.samples.push(elapsed.as_secs_f64());
        true
    }
}

impl Drop for Sampler {
    fn drop(&mut self) {
        if let Some(lockstep) = self.lockstep
            && !self.stopped
            && let Ok(mut lockstep) = lockstep.lock()
        {
            // A panic in `drop` while unwinding aborts the process, so ignore
            // an orchestrator that already exited.
            let _ = lockstep.try_send("failed");
        }
    }
}

/// A protocol of newline-terminated text messages, sent over two FIFOs between
/// a benchmark process and an orchestrator that decides when each iteration
/// runs.
///
/// | Direction            | Line             | Meaning                               |
/// |----------------------|------------------|---------------------------------------|
/// | process → orchestrator | `ready`        | The process wants to run an iteration. |
/// | orchestrator → process | `run` / `stop` | Run it, or end the current query.      |
/// | process → orchestrator | `elapsed <s>`  | The iteration took `<s>` seconds.      |
/// | process → orchestrator | `failed`       | The query failed. The process moved on. |
///
/// The first iteration of each query is a warm-up. The process runs and reports
/// it like any other, and neither side uses its time.
///
/// A process sends `failed` in place of `elapsed` or `ready` when the query
/// returns an error. A query can fail before its first `ready`. After `stop` or
/// `failed`, the next line belongs to the next query. Both processes must run
/// the same queries in the same order. The process blocks while it waits for
/// `run`, so the other process has the machine to itself.
#[derive(Debug)]
pub struct Lockstep {
    from_orchestrator: BufReader<File>,
    to_orchestrator: File,
}

impl Lockstep {
    /// Opens the FIFOs once per process. The open order (input first)
    /// must match the orchestrator, or both sides block forever.
    pub fn global(input: &Path, output: &Path) -> &'static Mutex<Lockstep> {
        static LOCKSTEP: OnceLock<Mutex<Lockstep>> = OnceLock::new();
        LOCKSTEP.get_or_init(|| {
            let from_orchestrator =
                BufReader::new(File::open(input).expect("failed to open --lockstep-in"));
            let to_orchestrator = OpenOptions::new()
                .write(true)
                .open(output)
                .expect("failed to open --lockstep-out");
            Mutex::new(Lockstep {
                from_orchestrator,
                to_orchestrator,
            })
        })
    }

    fn ask(&mut self) -> bool {
        self.send("ready");
        let mut line = String::new();
        self.from_orchestrator
            .read_line(&mut line)
            .expect("failed to read from orchestrator");
        match line.trim() {
            "run" => true,
            "stop" => false,
            other => panic!("unexpected orchestrator reply {other:?}"),
        }
    }

    fn report(&mut self, elapsed: Duration) {
        self.send(&format!("elapsed {}", elapsed.as_secs_f64()));
    }

    fn send(&mut self, line: &str) {
        self.try_send(line)
            .expect("failed to write to orchestrator");
    }

    fn try_send(&mut self, line: &str) -> std::io::Result<()> {
        writeln!(self.to_orchestrator, "{line}")?;
        self.to_orchestrator.flush()
    }
}

/// Returns the half-width of a distribution-free 95% confidence interval of
/// the median, relative to the median. Returns `None` for fewer than
/// [`MIN_SAMPLES_FOR_CI`] samples.
///
/// The interval uses order statistics: the count of samples below the true
/// median is Binomial(n, 0.5), so the ranks `n/2 ± 0.98·√n` bound it with
/// about 95% probability. Unlike a mean ± stddev interval, this does not
/// assume normal timings, and one slow outlier does not widen it.
fn median_ci_rel_half_width(samples: &[f64]) -> Option<f64> {
    let n = samples.len();
    if n < MIN_SAMPLES_FOR_CI {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let half = n as f64 / 2.0;
    let spread = 0.98 * (n as f64).sqrt();
    let lo = (half - spread).floor().max(0.0) as usize;
    let hi = ((half + spread).ceil() as usize).min(n - 1);
    let median = if n.is_multiple_of(2) {
        f64::midpoint(sorted[n / 2 - 1], sorted[n / 2])
    } else {
        sorted[n / 2]
    };
    if median <= 0.0 {
        return Some(0.0);
    }
    Some((sorted[hi] - sorted[lo]) / 2.0 / median)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(sampler: &mut Sampler, mut duration: impl FnMut(usize) -> f64) -> usize {
        while let Some(i) = sampler.next_iteration() {
            let _ = sampler.record(Duration::from_secs_f64(duration(i)));
        }
        sampler.samples.len()
    }

    #[test]
    fn fixed_runs_exact_count() {
        assert_eq!(run(&mut Sampler::fixed(5), |_| 1.0), 5);
        assert_eq!(run(&mut Sampler::fixed(0), |_| 1.0), 0);
    }

    #[test]
    fn warm_up_is_not_recorded() {
        let mut sampler = Sampler::fixed(2);
        let mut kept = vec![];
        while let Some(i) = sampler.next_iteration() {
            if sampler.record(Duration::from_secs(10 - kept.len() as u64)) {
                kept.push(i);
            }
        }
        assert_eq!(kept, [0, 1]);
        assert_eq!(sampler.samples, [10.0, 9.0]);
    }

    #[test]
    fn adaptive_stops_at_convergence() {
        let mut sampler = Sampler::adaptive(3, 1000, Duration::from_secs(3600), 0.02);
        // Identical timings converge as soon as the interval is defined.
        assert_eq!(run(&mut sampler, |_| 0.01), MIN_SAMPLES_FOR_CI);
    }

    #[test]
    fn adaptive_respects_min_iterations() {
        let mut sampler = Sampler::adaptive(10, 1000, Duration::from_secs(3600), 0.02);
        assert_eq!(run(&mut sampler, |_| 0.01), 10);
    }

    #[test]
    fn adaptive_stops_at_max_iterations_when_noisy() {
        let mut sampler = Sampler::adaptive(3, 50, Duration::from_secs(3600), 0.0001);
        // Alternating 1x / 3x timings never converge to 0.01%.
        assert_eq!(run(&mut sampler, |i| [0.001, 0.003][i % 2]), 50);
    }

    #[test]
    fn adaptive_stops_at_budget() {
        let mut sampler = Sampler::adaptive(3, 1000, Duration::ZERO, 0.0001);
        assert_eq!(run(&mut sampler, |i| [0.001, 0.003][i % 2]), 3);
    }

    #[test]
    fn noisy_timings_need_more_samples() {
        let noisy = |i: usize| 1.0 + 0.3 * ((i * 7919) % 11) as f64 / 10.0;
        let mut sampler = Sampler::adaptive(3, 10_000, Duration::from_secs(3600), 0.02);
        let n = run(&mut sampler, noisy);
        assert!(n > 50, "converged after only {n} samples");
        assert!(n < 10_000, "never converged");
    }

    #[test]
    fn ci_width_values() {
        assert_eq!(median_ci_rel_half_width(&[1.0; 5]), None);
        assert_eq!(median_ci_rel_half_width(&[1.0; 6]), Some(0.0));
        // n = 6: ranks floor(3 - 2.4) = 0 and ceil(3 + 2.4) = 6 -> 5.
        let samples = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0];
        assert_eq!(
            median_ci_rel_half_width(&samples),
            Some((6.0 - 1.0) / 2.0 / 3.5)
        );
    }
}
