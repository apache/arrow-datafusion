// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion::execution::memory_pool::{MemoryPool, PeakRecordingPool};

/// `mi_option_purge_delay`, which `libmimalloc-sys` does not export.
#[cfg(all(feature = "mimalloc", not(feature = "snmalloc")))]
const MI_OPTION_PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

/// Stops mimalloc from returning freed memory to the OS. Call it first in
/// each benchmark binary's `main`.
///
/// By default mimalloc purges freed memory after 1000 ms, which is close to the
/// duration of many benchmark iterations. Whether an
/// iteration then starts with memory the process already holds depends on how
/// long the work before it took. With interleaved runs, that includes the
/// iteration of the other process. Without purging, every iteration after the
/// first reuses the memory of the ones before it.
pub fn configure_allocator() {
    #[cfg(all(feature = "mimalloc", not(feature = "snmalloc")))]
    {
        // SAFETY: mimalloc options can be set at any time. `-1` means never purge.
        unsafe { libmimalloc_sys::mi_option_set(MI_OPTION_PURGE_DELAY, -1) };
    }
}

/// Print Peak RSS, Peak Commit, Page Faults based on mimalloc api, followed by
/// the peak reservation of `memory_pool` when a memory limit was configured.
pub fn print_memory_stats(memory_pool: &dyn MemoryPool) {
    print_allocator_stats();
    print_pool_stats(memory_pool);
}

/// Print the peak reservation `memory_pool` has seen.
///
/// Prints nothing when the benchmark ran without a memory limit, since no
/// [`PeakRecordingPool`] was installed to record. Comparing this against the
/// peak RSS above shows how much of a run's memory the pool actually accounted
/// for — DataFusion only tracks the "large" allocations that scale with input
/// size, so the two are expected to differ.
fn print_pool_stats(memory_pool: &dyn MemoryPool) {
    if let Some(recorder) = PeakRecordingPool::from_pool(memory_pool) {
        println!(
            "Peak pool reserved: {}",
            datafusion_common::human_readable_size(recorder.max_reserved())
        );
    }
}

fn print_allocator_stats() {
    #[cfg(all(feature = "mimalloc", feature = "mimalloc_extended"))]
    {
        use datafusion_common::human_readable_size;
        let mut peak_rss = 0;
        let mut peak_commit = 0;
        let mut page_faults = 0;
        unsafe {
            libmimalloc_sys::mi_process_info(
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &raw mut peak_rss,
                std::ptr::null_mut(),
                &raw mut peak_commit,
                &raw mut page_faults,
            );
        }

        // When modifying this output format, make sure to update the corresponding
        // parsers in `mem_profile.rs`, specifically `parse_vm_line` and `parse_query_time`,
        // to keep the log output and parser logic in sync.
        println!(
            "Peak RSS: {}, Peak Commit: {}, Page Faults: {}",
            if peak_rss == 0 {
                "N/A".to_string()
            } else {
                human_readable_size(peak_rss)
            },
            if peak_commit == 0 {
                "N/A".to_string()
            } else {
                human_readable_size(peak_commit)
            },
            page_faults
        );
    }
}

#[cfg(all(test, feature = "mimalloc", not(feature = "snmalloc")))]
mod tests {
    #[test]
    fn configure_allocator_disables_purging() {
        // SAFETY: reading a mimalloc option has no preconditions.
        let purge_delay =
            || unsafe { libmimalloc_sys::mi_option_get(super::MI_OPTION_PURGE_DELAY) };
        // The mimalloc default. This ties the index to `purge_delay`.
        assert_eq!(purge_delay(), 1000);
        super::configure_allocator();
        assert_eq!(purge_delay(), -1);
    }
}
