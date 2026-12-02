// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

pub mod cache_manager;
pub mod lru_queue;

pub mod default_cache;

use datafusion_common::arrow::datatypes::{DataType, Schema};
use datafusion_common::heap_size::{DFHeapSize, DFHeapSizeCtx};
use datafusion_common::instant::Instant;
use datafusion_common::{HashMap, PhysicalFileStatistics, TableReference};
use object_store::path::Path;
use std::collections::hash_map::DefaultHasher;
use std::fmt::{Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Duration;

/// Base trait for cache implementations with common operations.
///
/// This trait provides the fundamental cache operations (`get`, `put`, `remove`, etc.)
/// that all cache types share.
///
/// ## Thread Safety
///
/// Implementations must handle their own locking via internal mutability, as methods do not
/// take mutable references and may be accessed by multiple concurrent queries.
///
pub trait Cache<K: CacheKey, V: CacheValue>: Send + Sync {
    /// Get a cached entry if it exists.
    fn get(&self, key: &K) -> Option<V>;

    /// Store a value in the cache.
    ///
    /// Returns the previous value if one existed.
    fn put(&self, key: &K, value: V) -> Option<V>;

    /// Remove an entry from the cache, returning the value if it existed.
    fn remove(&self, k: &K) -> Option<V>;

    /// Check if the cache contains a specific key.
    fn contains_key(&self, k: &K) -> bool;

    /// Fetch the total number of cache entries.
    fn len(&self) -> usize;

    /// Check if the cache collection is empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remove all entries from the cache.
    fn clear(&self);

    /// Return the cache name.
    fn name(&self) -> String;

    /// Current memory budget, in bytes.
    fn cache_limit(&self) -> usize;

    /// Change the memory budget in bytes.
    fn update_cache_limit(&self, limit: usize);

    /// Time-to-live applied to newly inserted entries, or `None` if entries
    /// never expire on their own.
    fn cache_ttl(&self) -> Option<Duration>;

    /// Change the TTL applied to subsequent inserts.
    fn update_cache_ttl(&self, _ttl: Option<Duration>);

    /// Invalidate every entry associated with `table_ref`.
    fn drop_table_entries(
        &self,
        table_ref: &TableReference,
    ) -> datafusion_common::Result<()>;

    /// Snapshot of all current entries with per-entry metadata (size, hits,
    /// expiration) for diagnostics and observability.
    fn list_entries(&self) -> HashMap<K, CacheEntryInfo<V>>;
}

/// Key type for entries stored in a [`Cache`].
pub trait CacheKey: Clone + Eq + Hash + Send + Sync + Debug {
    /// Size of the key in bytes, used for cache memory accounting.
    fn size(&self) -> usize;

    /// Table this key is associated with, or `None` if the key is not
    /// table-scoped.
    fn table_ref(&self) -> Option<&TableReference>;
}

/// Value type for entries stored in a [`Cache`].
pub trait CacheValue: Clone + Send + Sync {
    /// Size of the value in bytes used for cache memory accounting.
    fn size(&self) -> usize;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheEntryInfo<V> {
    pub value: V,
    pub size_bytes: usize,
    pub hits: usize,
    pub expires: Option<Instant>,
}

impl<K: CacheKey, V: CacheValue> Debug for dyn Cache<K, V> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cache name: {} with length: {}", self.name(), self.len())
    }
}

impl CacheKey for Path {
    fn size(&self) -> usize {
        self.as_ref().heap_size(&mut DFHeapSizeCtx::default())
    }

    fn table_ref(&self) -> Option<&TableReference> {
        None
    }
}

impl CacheKey for TableScopedPath {
    fn size(&self) -> usize {
        DFHeapSize::heap_size(self, &mut DFHeapSizeCtx::default())
    }

    fn table_ref(&self) -> Option<&TableReference> {
        self.table.as_ref()
    }
}

/// Each entry is scoped to its use within a specific table so that the cache
/// can differentiate between identical paths in different tables, and
/// table-level cache invalidation.
#[derive(PartialEq, Eq, Hash, Clone, Debug)]
pub struct TableScopedPath {
    pub table: Option<TableReference>,
    pub path: Path,
}

impl DFHeapSize for TableScopedPath {
    fn heap_size(&self, ctx: &mut DFHeapSizeCtx) -> usize {
        self.path.as_ref().heap_size(ctx) + self.table.heap_size(ctx)
    }
}

impl Display for TableScopedPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        if let Some(table) = &self.table {
            write!(f, "{}, {}", self.path, table)
        } else {
            write!(f, "{}", self.path)
        }
    }
}

#[derive(Clone, Debug, Default)]
struct CachedPhysicalStatistics {
    statistics: Option<Arc<PhysicalFileStatistics>>,
    coverage: Vec<usize>,
}

impl DFHeapSize for CachedPhysicalStatistics {
    fn heap_size(&self, ctx: &mut DFHeapSizeCtx) -> usize {
        self.statistics.heap_size(ctx) + self.coverage.heap_size(ctx)
    }
}

/// A fingerprint of the `file_schema` used to compute a file's statistics.
///
/// Its identity captures exactly the attributes that determine the layout and
/// meaning of `Statistics::column_statistics`: each column's name, data type
/// and nullability, in order. It deliberately excludes field/schema metadata,
/// which cannot affect statistics — including it would needlessly fragment the
/// cache.
#[derive(Clone)]
pub struct SchemaFingerprint {
    // Share the wide part of the fingerprint when a cached file entry attaches
    // private physical metadata through `Arc::make_mut`.
    columns: Arc<Vec<(String, DataType, bool)>>,
    /// Precomputed hash of `columns`, so hashing a key on every cache lookup is
    /// O(1) rather than O(schema width). Computed once in `from_schema` with a
    /// fixed-seed hasher so it is stable across keys; `PartialEq` still compares
    /// `columns` exactly, so a hash collision can never make two different
    /// schemas share a cache entry.
    hash: u64,
    // Ancillary cache data is intentionally excluded from Eq and Hash. Keeping
    // it here preserves CachedFileMetadata's exhaustive public struct shape.
    physical_statistics: Option<Arc<CachedPhysicalStatistics>>,
}

impl SchemaFingerprint {
    /// Builds a fingerprint from the `file_schema` used to compute statistics
    /// (the schema of the columns physically read, not the full table schema —
    /// partition columns and their statistics are handled separately).
    pub fn from_schema(file_schema: &Schema) -> Self {
        let columns: Vec<(String, DataType, bool)> = file_schema
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
            .collect();
        let mut hasher = DefaultHasher::new();
        columns.hash(&mut hasher);
        Self {
            columns: Arc::new(columns),
            hash: hasher.finish(),
            physical_statistics: None,
        }
    }

    fn physical_statistics(&self) -> Option<&Arc<PhysicalFileStatistics>> {
        self.physical_statistics.as_deref()?.statistics.as_ref()
    }

    fn physical_statistics_coverage(&self) -> &[usize] {
        self.physical_statistics
            .as_deref()
            .map_or(&[], |statistics| statistics.coverage.as_slice())
    }

    fn set_physical_statistics(&mut self, statistics: Arc<PhysicalFileStatistics>) {
        let mut coverage: Vec<_> = statistics.column_indices().collect();
        coverage.sort_unstable();
        coverage.dedup();
        self.physical_statistics = Some(Arc::new(CachedPhysicalStatistics {
            statistics: Some(statistics),
            coverage,
        }));
    }

    fn set_physical_statistics_coverage(&mut self, mut coverage: Vec<usize>) {
        coverage.sort_unstable();
        coverage.dedup();
        if coverage.is_empty() && self.physical_statistics.is_none() {
            return;
        }
        Arc::make_mut(
            self.physical_statistics
                .get_or_insert_with(|| Arc::new(CachedPhysicalStatistics::default())),
        )
        .coverage = coverage;
    }

    fn physical_statistics_cache_heap_size(&self, ctx: &mut DFHeapSizeCtx) -> usize {
        if self.physical_statistics.is_none() {
            return 0;
        }
        // A sidecar-bearing fingerprint is detached from the table's shared
        // fingerprint by Arc::make_mut, so count that outer allocation too.
        2 * size_of::<usize>()
            + size_of::<Self>()
            + self.physical_statistics.heap_size(ctx)
    }
}

impl Debug for SchemaFingerprint {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaFingerprint")
            .field("columns", &self.columns)
            .field("hash", &self.hash)
            .finish()
    }
}

impl PartialEq for SchemaFingerprint {
    fn eq(&self, other: &Self) -> bool {
        // Cheap hash gate first, then an exact comparison so collisions are safe.
        self.hash == other.hash
            && (Arc::ptr_eq(&self.columns, &other.columns)
                || self.columns == other.columns)
    }
}

impl Eq for SchemaFingerprint {}

impl Hash for SchemaFingerprint {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl DFHeapSize for SchemaFingerprint {
    fn heap_size(&self, ctx: &mut DFHeapSizeCtx) -> usize {
        self.columns.heap_size(ctx) + self.physical_statistics.heap_size(ctx)
    }
}

#[cfg(test)]
mod schema_fingerprint_tests {
    use super::*;
    use datafusion_common::arrow::datatypes::{Field, Metadata};

    fn fp(fields: Vec<Field>) -> SchemaFingerprint {
        SchemaFingerprint::from_schema(&Schema::new(fields))
    }

    /// `from_schema` must capture nullability and field order — the two
    /// attributes most easily dropped by a wrong implementation.
    #[test]
    fn fingerprint_captures_nullability_and_order() {
        assert_ne!(
            fp(vec![Field::new("id", DataType::Int64, false)]),
            fp(vec![Field::new("id", DataType::Int64, true)]),
            "nullability must affect the fingerprint",
        );

        let ab = fp(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]);
        let ba = fp(vec![
            Field::new("b", DataType::Utf8, true),
            Field::new("a", DataType::Int64, false),
        ]);
        assert_ne!(ab, ba, "field order must affect the fingerprint");
    }

    /// Metadata must NOT affect the fingerprint: it cannot change column
    /// statistics, so including it would needlessly fragment the cache.
    #[test]
    fn fingerprint_ignores_metadata() {
        let plain = fp(vec![Field::new("id", DataType::Int64, false)]);

        let field_md = SchemaFingerprint::from_schema(&Schema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata(Metadata::new().with("note", "x")),
        ]));
        assert_eq!(plain, field_md, "field metadata must be ignored");

        let schema_md = SchemaFingerprint::from_schema(
            &Schema::new(vec![Field::new("id", DataType::Int64, false)])
                .with_metadata(Metadata::new().with("k", "v")),
        );
        assert_eq!(plain, schema_md, "schema metadata must be ignored");
    }
}
