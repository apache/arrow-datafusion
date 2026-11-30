// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! General-key directory with batched comparison of candidate representatives.
//!
//! A hash match is only a candidate. Compare representatives column by column,
//! once per key rather than per duplicate. If `A` and `B` share a hash, rejecting
//! representative `A` must retry the directory: another entry may hold `B`.
//! Successful candidates become compact [`super::super::matches::MatchHandles`].
//! Unique builds reuse the candidate row buffers directly; groups expand later.

use std::mem::size_of;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::buffer::NullBuffer;
use arrow::compute::SortOptions;
use datafusion_common::float_semantics::normalize;
use datafusion_common::hash_utils::RandomState;
use datafusion_common::utils::memory::estimate_memory_size;
use datafusion_common::{NullEquality, Result, exec_datafusion_err};
use datafusion_execution::memory_pool::MemoryReservation;
use hashbrown::{HashTable, hash_table::Entry};

use super::super::keys::{
    LookupScratch, compare_column, for_each_hash_chunk, hash_probe_keys,
};
use super::super::matches::{
    HandleBuilder, LookupResult, MatchHandle, MatchedGroups, MatchedGroupsBuilder, RowId,
};
use super::Probe;
use crate::joins::utils::{JoinKeyComparator, matchable_join_keys};

/// One directory entry per equal join key(s).
///
/// See [`JoinHashIndex`](super::JoinHashIndex) for the design overview.
///
/// # Example
///
/// Build keys `[A, B, A]`, with zero-based row IDs, produce:
///
/// ```text
/// key | hash | representative_row | group_plus_one | matches()
/// ----+------+--------------------+----------------+------------------------
/// A   | h(A) | 0                  | 1              | Group(0) -> rows [0, 2]
/// B   | h(B) | 1                  | 0              | One(1)   -> row 1
/// ```
///
/// `h(key)` is the key's hash. `representative_row` indexes the concatenated
/// build batch, letting lookup read the actual key to verify equality.
/// Duplicate members are stored separately; `group_plus_one = 1` refers to
/// group 0, while zero means the representative is the only matching row.
#[derive(Clone, Copy, Debug)]
struct KeyEntry<T> {
    hash: u64,
    representative_row: T,
    // Zero means One(representative_row); otherwise this is Group(id - 1).
    group_plus_one: T,
}

impl<T: RowId> KeyEntry<T> {
    #[inline]
    fn matches(&self) -> MatchHandle<T> {
        match self.group_plus_one.as_index() {
            0 => MatchHandle::One(self.representative_row),
            group => MatchHandle::Group(T::from_index(group - 1)),
        }
    }
}

/// Hash candidates identify representative build rows whose keys establish equality.
///
/// See [`JoinHashIndex`](super::JoinHashIndex) for the design overview.
#[derive(Debug)]
pub(super) struct GeneralDirectory<T> {
    table: HashTable<KeyEntry<T>>,
    /// Every matchable build key has at most one row, including NULL.
    build_unique: bool,
}

impl<T: RowId> GeneralDirectory<T> {
    /// Only exact matches share a group, even when different keys have the same hash.
    pub(super) fn build(
        keys: &[ArrayRef],
        random_state: &RandomState,
        hash_chunk_size: usize,
        valid: Option<&NullBuffer>,
        reservation: &MemoryReservation,
        groups: &mut MatchedGroupsBuilder<T>,
    ) -> Result<Self> {
        reservation.try_grow(estimate_memory_size::<KeyEntry<T>>(
            keys[0].len(),
            size_of::<HashTable<KeyEntry<T>>>(),
        )?)?;
        let mut table: HashTable<KeyEntry<T>> = HashTable::with_capacity(keys[0].len());
        // NULL != NULL rows are excluded before comparison. Using NULL
        // equality here avoids rebuilding dictionary logical-null masks;
        // it does not change equality of nested children.
        let comparator = JoinKeyComparator::new_with_normalized_left(
            keys,
            keys,
            &vec![SortOptions::default(); keys.len()],
            NullEquality::NullEqualsNull,
        )?;
        for_each_hash_chunk(keys, random_state, hash_chunk_size, |start, hashes| {
            for (offset, &hash) in hashes.iter().enumerate() {
                let row = start + offset;
                if valid.is_some_and(|valid| valid.is_null(row)) {
                    continue;
                }
                match table.entry(
                    hash,
                    |entry| {
                        entry.hash == hash
                            && comparator
                                .is_equal(entry.representative_row.as_index(), row)
                    },
                    |entry| entry.hash,
                ) {
                    Entry::Occupied(mut entry) => {
                        let entry = entry.get_mut();
                        let mut handle = entry.matches();
                        groups.add_duplicate(&mut handle, T::from_index(row))?;
                        let MatchHandle::Group(group) = handle else {
                            unreachable!()
                        };
                        entry.group_plus_one = T::from_index(group.as_index() + 1);
                    }
                    Entry::Vacant(entry) => {
                        let row = T::from_index(row);
                        entry.insert(KeyEntry {
                            hash,
                            representative_row: row,
                            group_plus_one: T::default(),
                        });
                    }
                }
            }
            Ok(())
        })?;
        Ok(Self {
            table,
            build_unique: !groups.has_groups(),
        })
    }

    /// Verify hash candidates column by column, then keep exact matches only.
    /// Rejected candidates retry with full key equality to handle hash collisions.
    /// See [`super::super::matches::MatchHandles`] for the result layout.
    pub(super) fn lookup_batch(
        &self,
        probe: &Probe<'_>,
        scratch: &mut LookupScratch,
        groups: &MatchedGroups<T>,
    ) -> Result<LookupResult> {
        let len = probe.probe_keys[0].len();
        prepare_probe_scratch(probe, scratch)?;
        // Unique candidates already carry their final row IDs in scratch.
        let mut handles = (!self.build_unique).then(|| HandleBuilder::new(len, groups));
        for row in 0..len {
            if scratch
                .probe_valid
                .as_ref()
                .is_some_and(|valid| valid.is_null(row))
            {
                continue;
            }
            let hash = scratch.probe_hashes[row];
            if let Some(entry) = self.table.find(hash, |entry| entry.hash == hash) {
                scratch.probe_candidate_rows.push(row as u32);
                scratch
                    .representatives
                    .push(entry.representative_row.as_u64());
                if let Some(handles) = &mut handles {
                    handles.push(row as u32, entry.matches());
                }
            }
        }

        scratch
            .equal
            .resize(scratch.probe_candidate_rows.len(), true);
        for column in 0..scratch.build_keys.len() {
            compare_column(scratch, column)?;
        }

        let mut rejected = false;
        for position in 0..scratch.probe_candidate_rows.len() {
            if scratch.equal[position] {
                continue;
            }
            if scratch.comparator.is_none() {
                scratch.comparator = Some(JoinKeyComparator::new_with_normalized_left(
                    &scratch.build_keys,
                    &scratch.probe_keys,
                    &vec![SortOptions::default(); scratch.build_keys.len()],
                    // Both sides already passed matchable-key filtering.
                    NullEquality::NullEqualsNull,
                )?);
            }
            let row = scratch.probe_candidate_rows[position] as usize;
            let hash = scratch.probe_hashes[row];
            let comparator = scratch.comparator.as_ref().unwrap();
            let entry = self.table.find(hash, |entry| {
                entry.hash == hash
                    && comparator.is_equal(entry.representative_row.as_index(), row)
            });
            if let Some(entry) = entry {
                scratch.equal[position] = true;
                scratch.representatives[position] = entry.representative_row.as_u64();
                if let Some(handles) = &mut handles {
                    handles.set(position, entry.matches());
                }
            } else {
                rejected = true;
            }
        }

        if let Some(mut handles) = handles {
            if rejected {
                handles.retain(&scratch.equal);
            }
            Ok(T::into_lookup_result(handles.finish()))
        } else {
            Ok(LookupResult::U64(scratch.take_unique_matches()))
        }
    }

    pub(super) fn len(&self) -> usize {
        self.table.len()
    }

    pub(super) fn contains_hash(&self, hash: u64) -> bool {
        self.table.find(hash, |entry| entry.hash == hash).is_some()
    }
}

/// Set up [`LookupScratch`] for the current probe batch.
///
/// The caller resets scratch first and releases batch state afterward, even on error.
///
/// # Example
///
/// For one string key under `NullEqualsNothing`, [`LookupScratch`] will be initialized
/// like below:
///
/// ```text
/// probe_keys[0]:        [B,    NULL,  A]
/// probe_valid:          [true, false, true]
/// probe_hashes:         [h(B), *,     h(A)] // * is unused: NULL row is skipped
/// probe_candidate_rows: []                 // capacity for at least 3 rows
/// representatives:     []                 // filled by directory lookup next
/// ```
///
/// Eligibility alone does not imply a match; no build keys have been probed yet.
fn prepare_probe_scratch(probe: &Probe<'_>, scratch: &mut LookupScratch) -> Result<()> {
    let len = probe.probe_keys[0].len();
    scratch.null_equality = probe.null_equality;
    scratch
        .probe_keys
        .try_reserve(probe.probe_keys.len())
        .map_err(|e| exec_datafusion_err!("Failed to reserve join probe keys: {e}"))?;
    scratch
        .build_keys
        .try_reserve(probe.build_keys.len())
        .map_err(|e| exec_datafusion_err!("Failed to reserve join build keys: {e}"))?;
    scratch
        .column_comparators
        .try_reserve(probe.build_keys.len())
        .map_err(|e| exec_datafusion_err!("Failed to reserve join comparators: {e}"))?;
    for key in probe.probe_keys {
        scratch.probe_keys.push(normalize(Arc::clone(key)));
    }
    scratch.build_keys.extend_from_slice(probe.build_keys);
    scratch
        .column_comparators
        .resize_with(probe.build_keys.len(), || None);
    scratch.probe_valid = matchable_join_keys(probe.probe_keys, probe.null_equality);
    hash_probe_keys(probe.probe_keys, probe.random_state, scratch)?;
    scratch
        .probe_candidate_rows
        .try_reserve(len)
        .map_err(|e| exec_datafusion_err!("Failed to reserve join candidates: {e}"))?;
    scratch.representatives.try_reserve(len).map_err(|e| {
        exec_datafusion_err!("Failed to reserve join representatives: {e}")
    })?;
    scratch.equal.try_reserve(len).map_err(|e| {
        exec_datafusion_err!("Failed to reserve join equality flags: {e}")
    })?;
    Ok(())
}
