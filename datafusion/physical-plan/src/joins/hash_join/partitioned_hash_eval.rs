// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Hash computation and hash table lookup expressions for dynamic filtering

use std::{fmt::Display, hash::Hash, ops::Range, sync::Arc};

use arrow::{
    array::{ArrayRef, BooleanArray, BooleanBufferBuilder, UInt32Array, UInt64Array},
    compute::take_arrays,
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use datafusion_common::hash_utils::RandomState;
use datafusion_common::hash_utils::{create_hashes, with_hashes};
use datafusion_common::{Result, internal_err};
use datafusion_expr::ColumnarValue;
use datafusion_expr_common::dyn_eq::DynHash;
use datafusion_physical_expr_common::physical_expr::{PhysicalExpr, PhysicalExprRef};

use crate::joins::array_map::ArrayMap;
use crate::joins::key_range_bitmap::KeyRangeBitmap;
use crate::joins::{Map, ReservedMap};
use crate::repartition::RangeExpr;

/// RandomState wrapper that preserves the seed used to create it.
///
/// This is needed because `RandomState` doesn't expose its seed after creation,
/// but we need them for serialization (e.g., protobuf serde).
#[derive(Clone, Debug)]
pub struct SeededRandomState {
    random_state: RandomState,
    seed: u64,
}

impl SeededRandomState {
    /// Create a new SeededRandomState with the given seed.
    pub const fn with_seed(k: u64) -> Self {
        Self {
            random_state: RandomState::with_seed(k),
            seed: k,
        }
    }

    /// Get the inner RandomState.
    pub fn random_state(&self) -> &RandomState {
        &self.random_state
    }

    /// Get the seed used to create this RandomState.
    pub fn seed(&self) -> u64 {
        self.seed
    }
}

/// Physical expression that computes hash values for a set of columns
///
/// This expression computes the hash of join key columns using a specific RandomState.
/// It returns a UInt64Array containing the hash values.
///
/// The hash join does not build this expression. It exists so that
/// `datafusion-proto` can still decode serialized plans that contain it.
pub struct HashExpr {
    /// Columns to hash
    on_columns: Vec<PhysicalExprRef>,
    /// Random state for hashing (with seeds preserved for serialization)
    random_state: SeededRandomState,
    /// Description for display
    description: String,
}

impl HashExpr {
    /// Create a new HashExpr
    ///
    /// # Arguments
    /// * `on_columns` - Columns to hash
    /// * `random_state` - SeededRandomState for hashing
    /// * `description` - Description for debugging (e.g., "hash_repartition", "hash_join")
    pub fn new(
        on_columns: Vec<PhysicalExprRef>,
        random_state: SeededRandomState,
        description: String,
    ) -> Self {
        Self {
            on_columns,
            random_state,
            description,
        }
    }

    /// Get the columns being hashed.
    pub fn on_columns(&self) -> &[PhysicalExprRef] {
        &self.on_columns
    }

    /// Get the seed used for hashing.
    pub fn seed(&self) -> u64 {
        self.random_state.seed()
    }

    /// Get the description.
    pub fn description(&self) -> &str {
        &self.description
    }
}

impl std::fmt::Debug for HashExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cols = self
            .on_columns
            .iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let seed = self.seed();
        write!(f, "{}({cols}, [{seed}])", self.description)
    }
}

impl Hash for HashExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.on_columns.dyn_hash(state);
        self.description.hash(state);
        self.seed().hash(state);
    }
}

impl PartialEq for HashExpr {
    fn eq(&self, other: &Self) -> bool {
        self.on_columns == other.on_columns
            && self.description == other.description
            && self.seed() == other.seed()
    }
}

impl Eq for HashExpr {}

impl Display for HashExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.description)
    }
}

impl PhysicalExpr for HashExpr {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.on_columns.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(HashExpr::new(
            children,
            self.random_state.clone(),
            self.description.clone(),
        )))
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::UInt64)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let num_rows = batch.num_rows();

        // Evaluate columns
        let keys_values = evaluate_columns(&self.on_columns, batch)?;

        // Compute hashes
        let mut hashes_buffer = vec![0; num_rows];
        create_hashes(
            &keys_values,
            self.random_state.random_state(),
            &mut hashes_buffer,
        )?;

        Ok(ColumnarValue::Array(Arc::new(UInt64Array::from(
            hashes_buffer,
        ))))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.description)
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalExprNode>> {
        use datafusion_proto_models::protobuf;

        // Destructure exhaustively (no `..`) so that a newly added field is a
        // compile error here instead of being silently left out of the proto.
        let Self {
            on_columns,
            random_state,
            description,
        } = self;

        let on_columns = ctx.encode_children_expressions(on_columns)?;
        Ok(Some(protobuf::PhysicalExprNode {
            expr_id: None,
            expr_type: Some(protobuf::physical_expr_node::ExprType::HashExpr(
                protobuf::PhysicalHashExprNode {
                    on_columns,
                    // only the seed is serialized; `RandomState` is rebuilt
                    // from it by `SeededRandomState::with_seed` on decode
                    seed0: random_state.seed(),
                    description: description.clone(),
                },
            )),
        }))
    }
}

#[cfg(feature = "proto")]
impl HashExpr {
    /// Reconstruct a [`HashExpr`] from its protobuf representation.
    ///
    /// Takes the whole [`PhysicalExprNode`], the exact inverse of what
    /// [`PhysicalExpr::try_to_proto`] produces, so every expression's
    /// `try_from_proto` shares one signature. Child sub-expressions are
    /// decoded recursively via [`PhysicalExprDecodeCtx::decode`].
    ///
    /// [`PhysicalExprNode`]: datafusion_proto_models::protobuf::PhysicalExprNode
    /// [`PhysicalExpr::try_to_proto`]: datafusion_physical_expr_common::physical_expr::PhysicalExpr::try_to_proto
    /// [`PhysicalExprDecodeCtx::decode`]: datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx::decode
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalExprNode,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        use datafusion_proto_models::protobuf;
        let Some(protobuf::physical_expr_node::ExprType::HashExpr(hash_expr)) =
            &node.expr_type
        else {
            return internal_err!("PhysicalExprNode is not a HashExpr");
        };
        // Destructure exhaustively (no `..`) so that a newly added proto field
        // is a compile error here instead of being silently ignored.
        let protobuf::PhysicalHashExprNode {
            on_columns,
            seed0,
            description,
        } = hash_expr;

        let on_columns = ctx.decode_children_expressions(on_columns)?;
        Ok(Arc::new(HashExpr::new(
            on_columns,
            SeededRandomState::with_seed(*seed0),
            description.clone(),
        )))
    }
}

/// Physical expression that checks join keys in a [`Map`] (hash table or array map).
///
/// Returns a [`BooleanArray`] indicating if join keys (from `on_columns`) exist in the map.
// TODO: rename to MapLookupExpr
pub struct HashTableLookupExpr {
    /// Columns in the ON clause used to compute the join key for lookups
    on_columns: Vec<PhysicalExprRef>,
    /// Random state for hashing (with seeds preserved for serialization)
    random_state: SeededRandomState,
    /// Map(s) to check against, with their reservations
    lookup: Lookup,
    /// Description for display
    description: String,
    /// Shared pruning-only view of the build side's key range
    pruning_bitmap: Option<Arc<KeyRangeBitmap>>,
    /// Observed pass rate, shared by every copy of this expression
    selectivity: Arc<LookupSelectivity>,
}

/// Tracks how many probe rows a [`HashTableLookupExpr`] keeps. A lookup that
/// keeps nearly every row costs a hash and a probe per row without filtering
/// anything, so after enough rows it stops looking up and keeps every row
/// (as Impala disables ineffective runtime filters). The expression only ever
/// appears in dynamic filters, which may keep extra rows.
#[derive(Debug, Default)]
struct LookupSelectivity {
    rows: std::sync::atomic::AtomicU64,
    kept: std::sync::atomic::AtomicU64,
    disabled: std::sync::atomic::AtomicBool,
}

impl LookupSelectivity {
    fn settings() -> (u64, f64) {
        static S: std::sync::OnceLock<(u64, f64)> = std::sync::OnceLock::new();
        *S.get_or_init(|| {
            let min_rows = std::env::var("DF_LOOKUP_MIN_ROWS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1_000_000);
            let max_kept = std::env::var("DF_LOOKUP_MAX_KEPT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.9);
            (min_rows, max_kept)
        })
    }

    fn is_disabled(&self) -> bool {
        self.disabled.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn record(&self, rows: usize, kept: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        let (min_rows, max_kept) = Self::settings();
        if min_rows == u64::MAX {
            return;
        }
        let total = self.rows.fetch_add(rows as u64, Relaxed) + rows as u64;
        let total_kept = self.kept.fetch_add(kept as u64, Relaxed) + kept as u64;
        if total >= min_rows && total_kept as f64 > max_kept * total as f64 {
            self.disabled.store(true, Relaxed);
        }
    }
}

/// The build side a [`HashTableLookupExpr`] checks probe keys against.
#[derive(Clone)]
enum Lookup {
    /// One map holding every build key, probed directly with no routing.
    Single(Arc<ReservedMap>),
    /// One map (a hash table or an array map) per build partition of a
    /// `Partitioned` join, `None` where the partition is empty. A key is only
    /// ever built into the partition its key routes to, so each probe row is
    /// looked up in that partition's map alone: no `CASE` over per-partition
    /// filters, and no merged map.
    Routed {
        router: PartitionRouter,
        maps: Arc<[Option<Arc<ReservedMap>>]>,
    },
}

/// Assigns probe rows to the build partition their key was repartitioned to.
///
/// # Public Only for Internal Use:
/// Public only because [`HashTableLookupExpr::new`] takes it; not part of the
/// supported public API.
#[doc(hidden)]
#[derive(Clone)]
pub enum PartitionRouter {
    /// `hash(keys) % partitions`, as hash repartitioning routes rows.
    Hash(SeededRandomState),
    /// The probe side's range partitioning.
    Range(Arc<RangeExpr>),
}

impl PartitionRouter {
    /// Writes the partition of each row of `keys` to `partition_ids`, which
    /// holds one slot per row.
    fn route(
        &self,
        keys: &[ArrayRef],
        partitions: usize,
        partition_ids: &mut Vec<u64>,
    ) -> Result<()> {
        match self {
            PartitionRouter::Hash(random_state) => {
                partition_ids.resize(keys[0].len(), 0);
                create_hashes(keys, random_state.random_state(), partition_ids)?;
                let partitions = partitions as u64;
                for id in partition_ids.iter_mut() {
                    *id %= partitions;
                }
                Ok(())
            }
            PartitionRouter::Range(range) => {
                range.route_partition_ids(keys, partition_ids)
            }
        }
    }

    fn seed(&self) -> Option<u64> {
        match self {
            PartitionRouter::Hash(random_state) => Some(random_state.seed()),
            PartitionRouter::Range(_) => None,
        }
    }
}

impl HashTableLookupExpr {
    /// Create a new HashTableLookupExpr that looks each probe row up in the
    /// map of the build partition `router` assigns it to.
    ///
    /// # Arguments
    /// * `on_columns` - Columns in the ON clause used to compute the join key
    /// * `random_state` - SeededRandomState for hashing
    /// * `router` - Routes each probe row to the partition its key was
    ///   repartitioned to; `None` when `maps` is a single map
    /// * `maps` - One entry per build partition, `None` for an empty partition
    /// * `description` - Description for debugging
    /// * `pruning_bitmap` - key-range summary covering every partition's keys
    ///   for pruning only, or `None`
    ///
    /// When `maps` has exactly one entry, that map is probed directly without
    /// routing and `router` is ignored. Otherwise `router` is required, even if
    /// only one entry is non-empty.
    ///
    /// # Public Only for Internal Use:
    /// `datafusion-proto` tests require this constructor, but it is not part of
    /// the supported public API.
    #[doc(hidden)]
    pub fn new(
        on_columns: Vec<PhysicalExprRef>,
        random_state: SeededRandomState,
        router: Option<PartitionRouter>,
        maps: Vec<Option<Arc<Map>>>,
        description: String,
        pruning_bitmap: Option<Arc<KeyRangeBitmap>>,
    ) -> Result<Self> {
        let maps = maps
            .into_iter()
            .map(|map| map.map(ReservedMap::unreserved).map(Arc::new))
            .collect();
        Self::new_reserved(
            on_columns,
            random_state,
            router,
            maps,
            description,
            pruning_bitmap,
        )
    }

    /// [`Self::new`] for a join's maps, whose memory stays reserved while the
    /// lookup holds them.
    pub(crate) fn new_reserved(
        on_columns: Vec<PhysicalExprRef>,
        random_state: SeededRandomState,
        router: Option<PartitionRouter>,
        maps: Vec<Option<Arc<ReservedMap>>>,
        description: String,
        pruning_bitmap: Option<Arc<KeyRangeBitmap>>,
    ) -> Result<Self> {
        let lookup = match (router, maps.as_slice()) {
            // Every row routes to the only partition, so skip routing.
            (_, [Some(map)]) => Lookup::Single(Arc::clone(map)),
            (None, _) => {
                return internal_err!(
                    "a lookup over anything but one non-empty map needs a partition router"
                );
            }
            (Some(router), _) => Lookup::Routed {
                router,
                maps: maps.into(),
            },
        };
        Ok(Self {
            on_columns,
            random_state,
            lookup,
            description,
            pruning_bitmap,
            selectivity: Arc::default(),
        })
    }

    /// Which parts of this build side's key range hold keys, for container pruning.
    pub fn pruning_bitmap(&self) -> Option<&Arc<KeyRangeBitmap>> {
        self.pruning_bitmap.as_ref()
    }

    fn evaluate_lookup(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let join_keys = evaluate_columns(&self.on_columns, batch)?;

        match &self.lookup {
            Lookup::Single(map) => {
                let map: &Map = map;
                match map {
                    Map::HashMap(map) => with_hashes(
                        &join_keys,
                        self.random_state.random_state(),
                        |hashes| {
                            let array = map.contain_hashes(hashes);
                            Ok(ColumnarValue::Array(Arc::new(array)))
                        },
                    ),
                    Map::ArrayMap(map) => {
                        let array = map.contain_keys(&join_keys)?;
                        Ok(ColumnarValue::Array(Arc::new(array)))
                    }
                }
            }
            Lookup::Routed { router, maps } => {
                let array = self.evaluate_routed(&join_keys, router, maps)?;
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
        }
    }

    /// Membership of each row of `keys` in the map of its routed partition.
    fn evaluate_routed(
        &self,
        keys: &[ArrayRef],
        router: &PartitionRouter,
        maps: &[Option<Arc<ReservedMap>>],
    ) -> Result<BooleanArray> {
        let num_rows = keys[0].len();
        let mut partition_ids = Vec::with_capacity(num_rows);
        router.route(keys, maps.len(), &mut partition_ids)?;

        let (starts, rows) = sort_rows_by_partition(&partition_ids, maps.len());
        let probe_array_map = |map: &ArrayMap, run: Range<usize>| {
            // An array map is keyed by value, not hash, so it probes the
            // run's own key values.
            let indices = UInt32Array::from(rows[run].to_vec());
            map.contain_keys(&take_arrays(keys, &indices, None)?)
        };

        // `Some` only when every map is an array map. Only a hash map probes
        // by hash, so this path skips hashing the keys.
        let array_maps: Option<Vec<Option<&ArrayMap>>> = maps
            .iter()
            .map(|map| match map.as_deref().map(|map| -> &Map { map }) {
                None => Some(None),
                Some(Map::ArrayMap(map)) => Some(Some(map)),
                Some(Map::HashMap(_)) => None,
            })
            .collect();
        if let Some(array_maps) = array_maps {
            return probe_runs(&array_maps, &starts, &rows, |map, run| {
                probe_array_map(map, run)
            });
        }

        with_hashes(keys, self.random_state.random_state(), |hashes| {
            let sorted_hashes: Vec<u64> =
                rows.iter().map(|&row| hashes[row as usize]).collect();
            let maps: Vec<Option<&Map>> = maps
                .iter()
                .map(|map| map.as_deref().map(|map| -> &Map { map }))
                .collect();
            probe_runs(&maps, &starts, &rows, |map, run| match map {
                Map::HashMap(map) => Ok(map.contain_hashes(&sorted_hashes[run])),
                Map::ArrayMap(map) => probe_array_map(map, run),
            })
        })
    }
}

/// Counting sort of the row indices by partition, so each table is probed once
/// per batch over a contiguous run of its rows.
///
/// Returns `(starts, rows)`. The rows of partition `p` are
/// `rows[starts[p]..starts[p + 1]]`.
fn sort_rows_by_partition(
    partition_ids: &[u64],
    num_partitions: usize,
) -> (Vec<usize>, Vec<u32>) {
    let mut starts = vec![0usize; num_partitions + 1];
    for &id in partition_ids {
        starts[id as usize + 1] += 1;
    }
    for i in 0..num_partitions {
        starts[i + 1] += starts[i];
    }
    let mut next = starts.clone();
    let mut rows = vec![0u32; partition_ids.len()];
    for (row, &id) in partition_ids.iter().enumerate() {
        let slot = &mut next[id as usize];
        rows[*slot] = row as u32;
        *slot += 1;
    }
    (starts, rows)
}

/// Probes each partition's map over its run of sorted rows and scatters the
/// hits back to the original row order.
///
/// `probe` returns one membership bit per row of the run it receives.
fn probe_runs<M: Copy>(
    maps: &[Option<M>],
    starts: &[usize],
    rows: &[u32],
    mut probe: impl FnMut(M, Range<usize>) -> Result<BooleanArray>,
) -> Result<BooleanArray> {
    let mut matched = BooleanBufferBuilder::new(rows.len());
    matched.append_n(rows.len(), false);
    for (partition, map) in maps.iter().enumerate() {
        // An empty partition holds no key, so its rows stay unmatched.
        let Some(map) = *map else { continue };
        let run = starts[partition]..starts[partition + 1];
        if run.is_empty() {
            continue;
        }
        let hits = probe(map, run.clone())?;
        for hit in hits.values().set_indices() {
            matched.set_bit(rows[run.start + hit] as usize, true);
        }
    }
    Ok(BooleanArray::new(matched.finish(), None))
}

impl std::fmt::Debug for HashTableLookupExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cols = self
            .on_columns
            .iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let seed = self.random_state.seed();
        match &self.lookup {
            Lookup::Single(_) => write!(f, "{}({cols}, [{seed}])", self.description),
            Lookup::Routed { router, maps } => {
                let router = match router.seed() {
                    Some(routing_seed) => format!("hash [{routing_seed}]"),
                    None => "range".to_string(),
                };
                write!(
                    f,
                    "{}({cols}, [{seed}], routed by {router} over {} partitions)",
                    self.description,
                    maps.len()
                )
            }
        }
    }
}

impl Hash for HashTableLookupExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.on_columns.dyn_hash(state);
        self.description.hash(state);
        self.random_state.seed().hash(state);
        // Hash immutable map identity, consistently with pointer equality below.
        self.lookup.identity().hash(state);
    }
}

impl PartialEq for HashTableLookupExpr {
    fn eq(&self, other: &Self) -> bool {
        // Sharing an immutable map implies equal contents, including across
        // prepared-build consumers. Distinct maps need no expensive deep comparison.
        self.on_columns == other.on_columns
            && self.description == other.description
            && self.random_state.seed() == other.random_state.seed()
            && self.lookup.identity() == other.lookup.identity()
    }
}

impl Eq for HashTableLookupExpr {}

impl Lookup {
    /// Identity of the immutable build-side maps. A routed lookup's router is
    /// created together with its maps, so the maps identify it as well.
    fn identity(&self) -> *const () {
        match self {
            Lookup::Single(map) => std::ptr::from_ref::<Map>(map).cast(),
            Lookup::Routed { maps, .. } => Arc::as_ptr(maps).cast(),
        }
    }
}

impl Display for HashTableLookupExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.description)
    }
}

impl PhysicalExpr for HashTableLookupExpr {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.on_columns.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(HashTableLookupExpr {
            on_columns: children,
            random_state: self.random_state.clone(),
            lookup: self.lookup.clone(),
            description: self.description.clone(),
            pruning_bitmap: self.pruning_bitmap.clone(),
            selectivity: Arc::clone(&self.selectivity),
        }))
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        if self.selectivity.is_disabled() {
            return Ok(ColumnarValue::Scalar(
                datafusion_common::ScalarValue::Boolean(Some(true)),
            ));
        }
        let result = self.evaluate_lookup(batch)?;
        if let ColumnarValue::Array(array) = &result {
            let kept = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .map_or_else(|| array.len(), |a| a.true_count());
            self.selectivity.record(array.len(), kept);
        }
        Ok(result)
    }
    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        _ctx: &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalExprNode>> {
        use datafusion_proto_models::protobuf;
        use datafusion_proto_models::protobuf::physical_expr_node::ExprType;

        // Destructure exhaustively (no `..`) so that a newly added field is a
        // compile error here, forcing a decision about whether the lit(true)
        // replacement below is still the right thing to emit.
        let Self {
            // deliberately not serialized: the whole expression is replaced
            // with lit(true), see the comment below
            on_columns: _,
            random_state: _,
            lookup: _,
            description: _,
            pruning_bitmap: _,
            selectivity: _,
        } = self;

        // HashTableLookupExpr holds a runtime Arc<Map> (the build-side hash
        // table) that cannot be serialized, so it is replaced with lit(true).
        //
        // Dynamic filtering is a performance optimisation only — replacing the
        // lookup with lit(true) preserves correctness by allowing all rows
        // through.
        //
        // If a plan is serialized before execution, HashTableLookupExpr is not
        // yet present in the dynamic filter expression.
        //
        // If a plan is serialized after execution, any runtime-created
        // HashTableLookupExpr is replaced during serialization. Re-executing
        // the plan requires reset_state(), after which HashJoinExec rebuilds
        // fresh dynamic filters at runtime.
        let value = datafusion_proto_common::ScalarValue {
            value: Some(datafusion_proto_common::scalar_value::Value::BoolValue(
                true,
            )),
        };
        Ok(Some(protobuf::PhysicalExprNode {
            expr_id: None,
            expr_type: Some(ExprType::Literal(value)),
        }))
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.description)
    }
}

fn evaluate_columns(
    columns: &[PhysicalExprRef],
    batch: &RecordBatch,
) -> Result<Vec<ArrayRef>> {
    let num_rows = batch.num_rows();
    columns
        .iter()
        .map(|c| c.evaluate(batch)?.into_array(num_rows))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::joins::array_map::ArrayMap;
    use crate::joins::join_hash_map::JoinHashMapU32;
    use arrow::array::AsArray;
    use datafusion_common::ScalarValue;
    use datafusion_physical_expr::expressions::Column;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hasher;

    fn compute_hash<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    /// The pruning bitmap must survive `with_new_children`, which a scan calls
    /// once per file.
    #[test]
    fn test_pruning_bitmap_shared_with_derived_children() -> Result<()> {
        let keys: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![0, 1_000_000]));
        let bitmap = Arc::new(
            KeyRangeBitmap::try_new(
                &keys,
                &ScalarValue::Int64(Some(0)),
                &ScalarValue::Int64(Some(1_000_000)),
                2,
            )
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "two keys a million apart leave prunable gaps"
                )
            })?,
        );
        let expr = Arc::new(HashTableLookupExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::new(Map::HashMap(Box::new(
                JoinHashMapU32::with_capacity(10),
            ))))],
            "hash_lookup".to_string(),
            Some(Arc::clone(&bitmap)),
        )?);

        let derived = expr.with_new_children(vec![Arc::new(Column::new("a", 7))])?;
        let derived = derived.downcast_ref::<HashTableLookupExpr>().unwrap();
        assert_eq!(derived.children()[0].to_string(), "a@7");
        assert!(Arc::ptr_eq(&bitmap, derived.pruning_bitmap().unwrap()));
        Ok(())
    }

    #[test]
    fn test_hash_expr_eq_same() {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let col_b: PhysicalExprRef = Arc::new(Column::new("b", 1));

        let expr1 = HashExpr::new(
            vec![Arc::clone(&col_a), Arc::clone(&col_b)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        let expr2 = HashExpr::new(
            vec![Arc::clone(&col_a), Arc::clone(&col_b)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        assert_eq!(expr1, expr2);
    }

    #[test]
    fn test_hash_expr_eq_different_columns() {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let col_b: PhysicalExprRef = Arc::new(Column::new("b", 1));
        let col_c: PhysicalExprRef = Arc::new(Column::new("c", 2));

        let expr1 = HashExpr::new(
            vec![Arc::clone(&col_a), Arc::clone(&col_b)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        let expr2 = HashExpr::new(
            vec![Arc::clone(&col_a), Arc::clone(&col_c)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        assert_ne!(expr1, expr2);
    }

    #[test]
    fn test_hash_expr_eq_different_description() {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));

        let expr1 = HashExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            "hash_one".to_string(),
        );

        let expr2 = HashExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            "hash_two".to_string(),
        );

        assert_ne!(expr1, expr2);
    }

    #[test]
    fn test_hash_expr_eq_different_seeds() {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));

        let expr1 = HashExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        let expr2 = HashExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(5),
            "test_hash".to_string(),
        );

        assert_ne!(expr1, expr2);
    }

    #[test]
    fn test_hash_expr_hash_consistency() {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let col_b: PhysicalExprRef = Arc::new(Column::new("b", 1));

        let expr1 = HashExpr::new(
            vec![Arc::clone(&col_a), Arc::clone(&col_b)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        let expr2 = HashExpr::new(
            vec![Arc::clone(&col_a), Arc::clone(&col_b)],
            SeededRandomState::with_seed(1),
            "test_hash".to_string(),
        );

        // Equal expressions should have equal hashes
        assert_eq!(expr1, expr2);
        assert_eq!(compute_hash(&expr1), compute_hash(&expr2));
    }

    #[cfg(feature = "proto")]
    mod proto_tests {
        use super::*;
        use arrow::datatypes::{DataType, Field};
        use datafusion_common::internal_datafusion_err;
        use datafusion_physical_expr_common::physical_expr::proto_decode::{
            PhysicalExprDecode, PhysicalExprDecodeCtx,
        };
        use datafusion_physical_expr_common::physical_expr::proto_encode::{
            PhysicalExprEncode, PhysicalExprEncodeCtx,
        };
        use datafusion_proto_models::protobuf;

        struct TestEncoder;

        impl PhysicalExprEncode for TestEncoder {
            fn encode(
                &self,
                expr: &Arc<dyn PhysicalExpr>,
            ) -> Result<protobuf::PhysicalExprNode> {
                let ctx = PhysicalExprEncodeCtx::new(self);
                expr.try_to_proto(&ctx)?.ok_or_else(|| {
                    internal_datafusion_err!("test encoder cannot encode {expr:?}")
                })
            }
        }

        struct TestDecoder;

        impl PhysicalExprDecode for TestDecoder {
            fn decode(
                &self,
                node: &protobuf::PhysicalExprNode,
                schema: &Schema,
            ) -> Result<Arc<dyn PhysicalExpr>> {
                let ctx = PhysicalExprDecodeCtx::new(schema, self);
                match &node.expr_type {
                    Some(protobuf::physical_expr_node::ExprType::Column(_)) => {
                        Column::try_from_proto(node, &ctx)
                    }
                    _ => internal_err!("test decoder cannot decode {node:?}"),
                }
            }
        }

        fn test_decode_ctx<'a>(
            schema: &'a Schema,
            decoder: &'a TestDecoder,
        ) -> PhysicalExprDecodeCtx<'a> {
            PhysicalExprDecodeCtx::new(schema, decoder)
        }

        #[test]
        fn hash_expr_try_to_proto() {
            let expr = HashExpr::new(
                vec![Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1))],
                SeededRandomState::with_seed(42),
                "hash_join".to_string(),
            );
            let encoder = TestEncoder;
            let ctx = PhysicalExprEncodeCtx::new(&encoder);

            let proto = expr.try_to_proto(&ctx).unwrap().unwrap();

            assert_eq!(proto.expr_id, None);
            let hash_expr = match proto.expr_type.unwrap() {
                protobuf::physical_expr_node::ExprType::HashExpr(hash_expr) => hash_expr,
                other => panic!("expected HashExpr, got {other:?}"),
            };
            assert_eq!(hash_expr.seed0, 42);
            assert_eq!(hash_expr.description, "hash_join");
            assert_eq!(hash_expr.on_columns.len(), 2);
            assert!(
                hash_expr
                    .on_columns
                    .iter()
                    .all(|expr| expr.expr_id.is_none())
            );
        }

        #[test]
        fn hash_expr_try_from_proto() {
            let schema = Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
            ]);
            let decoder = TestDecoder;
            let ctx = test_decode_ctx(&schema, &decoder);
            let proto = protobuf::PhysicalExprNode {
                expr_id: None,
                expr_type: Some(protobuf::physical_expr_node::ExprType::HashExpr(
                    protobuf::PhysicalHashExprNode {
                        on_columns: vec![
                            protobuf::PhysicalExprNode {
                                expr_id: None,
                                expr_type: Some(
                                    protobuf::physical_expr_node::ExprType::Column(
                                        protobuf::PhysicalColumn {
                                            name: "a".to_string(),
                                            index: 0,
                                        },
                                    ),
                                ),
                            },
                            protobuf::PhysicalExprNode {
                                expr_id: None,
                                expr_type: Some(
                                    protobuf::physical_expr_node::ExprType::Column(
                                        protobuf::PhysicalColumn {
                                            name: "b".to_string(),
                                            index: 1,
                                        },
                                    ),
                                ),
                            },
                        ],
                        seed0: 42,
                        description: "hash_join".to_string(),
                    },
                )),
            };

            let expr = HashExpr::try_from_proto(&proto, &ctx).unwrap();
            let expr = expr.downcast_ref::<HashExpr>().unwrap();

            assert_eq!(expr.seed(), 42);
            assert_eq!(expr.description(), "hash_join");
            assert_eq!(expr.on_columns().len(), 2);
            assert_eq!(
                expr.on_columns()[0]
                    .downcast_ref::<Column>()
                    .map(|col| (col.name(), col.index())),
                Some(("a", 0))
            );
            assert_eq!(
                expr.on_columns()[1]
                    .downcast_ref::<Column>()
                    .map(|col| (col.name(), col.index())),
                Some(("b", 1))
            );
        }

        #[test]
        fn hash_expr_try_from_proto_rejects_wrong_node_type() {
            let schema = Schema::empty();
            let decoder = TestDecoder;
            let ctx = test_decode_ctx(&schema, &decoder);
            let proto = protobuf::PhysicalExprNode {
                expr_id: None,
                expr_type: Some(protobuf::physical_expr_node::ExprType::Column(
                    protobuf::PhysicalColumn {
                        name: "a".to_string(),
                        index: 0,
                    },
                )),
            };

            let err = HashExpr::try_from_proto(&proto, &ctx).unwrap_err();
            assert!(
                err.to_string()
                    .contains("PhysicalExprNode is not a HashExpr"),
                "{err}"
            );
        }
    }

    #[test]
    fn test_hash_table_lookup_expr_eq_same() -> Result<()> {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let hash_map =
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(10))));

        let expr1 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup".to_string(),
            None,
        )?;

        let expr2 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup".to_string(),
            None,
        )?;

        assert_eq!(expr1, expr2);
        Ok(())
    }

    #[test]
    fn test_hash_table_lookup_expr_eq_different_columns() -> Result<()> {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let col_b: PhysicalExprRef = Arc::new(Column::new("b", 1));

        let hash_map =
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(10))));

        let expr1 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup".to_string(),
            None,
        )?;

        let expr2 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_b)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup".to_string(),
            None,
        )?;

        assert_ne!(expr1, expr2);
        Ok(())
    }

    #[test]
    fn test_hash_table_lookup_expr_eq_different_description() -> Result<()> {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let hash_map =
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(10))));

        let expr1 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup_one".to_string(),
            None,
        )?;

        let expr2 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup_two".to_string(),
            None,
        )?;

        assert_ne!(expr1, expr2);
        Ok(())
    }

    #[test]
    fn test_hash_table_lookup_expr_eq_different_hash_map() -> Result<()> {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));

        // Two different Arc pointers (even with same content) should not be equal
        let hash_map1 =
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(10))));
        let hash_map2 =
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(10))));
        let expr1 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(hash_map1)],
            "lookup".to_string(),
            None,
        )?;

        let expr2 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(hash_map2)],
            "lookup".to_string(),
            None,
        )?;

        // Different Arc pointers means not equal (uses Arc::ptr_eq)
        assert_ne!(expr1, expr2);
        Ok(())
    }

    #[test]
    fn test_hash_table_lookup_expr_hash_consistency() -> Result<()> {
        let col_a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let hash_map =
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(10))));

        let expr1 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup".to_string(),
            None,
        )?;

        let expr2 = HashTableLookupExpr::new(
            vec![Arc::clone(&col_a)],
            SeededRandomState::with_seed(1),
            None,
            vec![Some(Arc::clone(&hash_map))],
            "lookup".to_string(),
            None,
        )?;

        // Equal expressions should have equal hashes
        assert_eq!(expr1, expr2);
        assert_eq!(compute_hash(&expr1), compute_hash(&expr2));
        Ok(())
    }

    /// Probes `probe` against `expr`, one row per key of column `a`.
    fn lookup(expr: &HashTableLookupExpr, probe: &ArrayRef) -> Result<BooleanArray> {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "a",
            DataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::clone(probe)])?;
        let matched = expr.evaluate(&batch)?.into_array(batch.num_rows())?;
        Ok(matched.as_boolean().clone())
    }

    /// A hash table of `keys`, hashed with `random_state` as the build side
    /// hashes them.
    fn hash_table(keys: &ArrayRef, random_state: &SeededRandomState) -> Result<Arc<Map>> {
        use crate::joins::join_hash_map::JoinHashMapType;
        let mut hashes = vec![0; keys.len()];
        create_hashes([keys], random_state.random_state(), &mut hashes)?;
        let mut map = JoinHashMapU32::with_capacity(keys.len());
        map.update_from_iter(Box::new(hashes.iter().enumerate()), 0);
        Ok(Arc::new(Map::HashMap(Box::new(map))))
    }

    /// An array map of `keys`, as a dense build side gets.
    fn array_map(keys: &ArrayRef) -> Result<Arc<Map>> {
        let values = keys.as_primitive::<arrow::datatypes::Int32Type>();
        let key = |value: Option<i32>| {
            ArrayMap::key_to_u64(&ScalarValue::Int32(value)).expect("Int32 key")
        };
        let min = key(arrow::compute::min(values));
        let max = key(arrow::compute::max(values));
        Ok(Arc::new(Map::ArrayMap(ArrayMap::try_new(keys, min, max)?)))
    }

    /// With every partition built as an array map, the routed lookup skips
    /// hashing and still matches each probe row against its own partition.
    #[test]
    fn routed_lookup_all_array_maps() -> Result<()> {
        use crate::repartition::{BatchPartitioner, REPARTITION_RANDOM_STATE};

        let column: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "a",
            DataType::Int32,
            false,
        )]));
        let build: ArrayRef =
            Arc::new(arrow::array::Int32Array::from(vec![1, 2, 3, 5, 8, 13, 21]));
        let num_partitions = 4;
        let mut maps = vec![None; num_partitions];
        BatchPartitioner::new_hash_partitioner(
            vec![Arc::clone(&column)],
            num_partitions,
            crate::metrics::Time::new(),
        )?
        .partition(
            RecordBatch::try_new(schema, vec![build])?,
            |partition, batch| {
                maps[partition] = Some(array_map(batch.column(0))?);
                Ok(())
            },
        )?;
        let routed = HashTableLookupExpr::new(
            vec![column],
            SeededRandomState::with_seed(1),
            Some(PartitionRouter::Hash(REPARTITION_RANDOM_STATE)),
            maps,
            "routed".to_string(),
            None,
        )?;

        let probe: ArrayRef = Arc::new(arrow::array::Int32Array::from(vec![
            Some(0),
            Some(1),
            None,
            Some(4),
            Some(5),
            Some(13),
            Some(20),
            Some(21),
        ]));
        assert_eq!(
            lookup(&routed, &probe)?,
            BooleanArray::from(vec![false, true, false, false, true, true, false, true])
        );
        Ok(())
    }

    /// One randomly generated scenario, see [`routed_lookup_fuzz`].
    fn run_routed_lookup_scenario(seed: u64) -> Result<()> {
        use crate::repartition::{BatchPartitioner, REPARTITION_RANDOM_STATE};
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        let mut rng = StdRng::seed_from_u64(seed);
        let num_partitions = rng.random_range(1..8usize);
        // A key domain near the row counts, so probes both hit and miss.
        let build: Vec<i32> = (0..rng.random_range(0..128))
            .map(|_| rng.random_range(-64..64))
            .collect();
        let probe: Vec<Option<i32>> = (0..rng.random_range(0..128))
            .map(|_| rng.random_bool(0.9).then(|| rng.random_range(-80..80)))
            .collect();
        let context = format!(
            "seed {seed}: {num_partitions} partitions, {} build rows, {} probe rows",
            build.len(),
            probe.len()
        );

        let column: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "a",
            DataType::Int32,
            false,
        )]));
        let build: ArrayRef = Arc::new(arrow::array::Int32Array::from(build));
        let probe: ArrayRef = Arc::new(arrow::array::Int32Array::from(probe));
        let random_state = SeededRandomState::with_seed(1);

        // Split the build side exactly as hash repartitioning does.
        let mut maps = vec![None; num_partitions];
        BatchPartitioner::new_hash_partitioner(
            vec![Arc::clone(&column)],
            num_partitions,
            crate::metrics::Time::new(),
        )?
        .partition(
            RecordBatch::try_new(schema, vec![Arc::clone(&build)])?,
            |partition, batch| {
                // Half the partitions build an array map, as dense keys would. Under
                // forced collisions a hash table matches every key, so an array
                // map would disagree with the single-table reference below.
                let dense =
                    cfg!(not(feature = "force_hash_collisions")) && rng.random_bool(0.5);
                maps[partition] = Some(if dense {
                    array_map(batch.column(0))?
                } else {
                    hash_table(batch.column(0), &random_state)?
                });
                Ok(())
            },
        )?;
        let routed = HashTableLookupExpr::new(
            vec![Arc::clone(&column)],
            random_state.clone(),
            Some(PartitionRouter::Hash(REPARTITION_RANDOM_STATE)),
            maps,
            "routed".to_string(),
            None,
        )?;
        // Reference: the single-table lookup over the whole build side.
        let single = HashTableLookupExpr::new(
            vec![column],
            random_state.clone(),
            None,
            vec![Some(hash_table(&build, &random_state)?)],
            "single".to_string(),
            None,
        )?;

        assert_eq!(
            lookup(&routed, &probe)?,
            lookup(&single, &probe)?,
            "{context}"
        );
        Ok(())
    }

    /// Routing each probe row to its build partition's table matches one table
    /// over the whole build side, when the build side is split the way hash
    /// repartitioning splits it.
    ///
    /// `DATAFUSION_ROUTED_LOOKUP_FUZZ_ITERATIONS` and
    /// `DATAFUSION_ROUTED_LOOKUP_FUZZ_SEED` select how many scenarios run and
    /// from which seed; a failure names its seed so it can be replayed.
    #[test]
    fn routed_lookup_fuzz() -> Result<()> {
        let env_u64 = |name: &str, default: u64| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(default)
        };
        let first_seed = env_u64("DATAFUSION_ROUTED_LOOKUP_FUZZ_SEED", 0);
        let iterations = env_u64("DATAFUSION_ROUTED_LOOKUP_FUZZ_ITERATIONS", 256);
        // `saturating_add` so a replay seed near `u64::MAX` cannot overflow.
        for seed in first_seed..first_seed.saturating_add(iterations) {
            run_routed_lookup_scenario(seed)?;
        }
        Ok(())
    }
}
