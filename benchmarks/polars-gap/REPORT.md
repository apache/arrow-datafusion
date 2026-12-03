# DataFusion vs Polars (and qe2) on TPC-H SF100: gap analysis

Context: [apache/datafusion#26169](https://github.com/apache/datafusion/issues/26169).
Branch: `andygrove/datafusion:polars-gap` (13 commits on apache/main `05b6de3e4`),
plus `andygrove/arrow-rs:polars-gap` (one kept commit on arrow-rs 60.2.0).

## Headline

TPC-H SF100, Parquet, best of 3 iterations, wall-clock milliseconds. Hardware:
AMD Ryzen 9 7950X (16 cores, 32 threads), 125 GB RAM. Both DataFusion builds
use the `release` (LTO) profile.

| query     |     DF main | DF `polars-gap` | Polars 2.2 (streaming) |        qe2 | branch vs main | branch vs Polars |
| --------- | ----------: | --------------: | ---------------------: | ---------: | -------------: | ---------------: |
| q1        |       6,085 |           2,512 |                  4,754 |      2,532 |           2.4× |            0.53× |
| q2        |       1,668 |             589 |                    163 |        560 |           2.8× |             3.6× |
| q3        |       4,698 |           3,050 |                  2,656 |      2,153 |           1.5× |            1.15× |
| q4        |       1,307 |           1,244 |                  1,198 |        971 |           1.1× |            1.04× |
| q5        |       7,989 |           3,164 |                  2,871 |      3,802 |           2.5× |            1.10× |
| q6        |       1,494 |           1,051 |                  1,408 |        751 |           1.4× |            0.75× |
| q7        |      13,390 |           3,297 |                  3,560 |      2,666 |           4.1× |            0.93× |
| q8        |       8,711 |           4,340 |                  3,185 |      3,425 |           2.0× |            1.36× |
| q9        |      15,276 |          10,339 |                  6,404 |      7,147 |           1.5× |            1.61× |
| q10       |       6,579 |           4,581 |                  4,112 |      2,977 |           1.4× |            1.11× |
| q11       |       1,753 |             725 |                    194 |        334 |           2.4× |             3.7× |
| q12       |       1,462 |           1,112 |                    493 |        727 |           1.3× |             2.3× |
| q13       |       4,174 |           3,815 |                  3,762 |      4,894 |           1.1× |            1.01× |
| q14       |       2,815 |           1,750 |                  2,104 |      1,836 |           1.6× |            0.83× |
| q15       |       5,863 |           2,047 |                  2,028 |      1,887 |           2.9× |            1.01× |
| q16       |         943 |             836 |                    372 |        815 |           1.1× |             2.2× |
| q17       |      14,394 |           2,496 |                  2,738 |      2,680 |           5.8× |            0.91× |
| q18       |      11,001 |           4,952 |                  5,342 |      4,914 |           2.2× |            0.93× |
| q19       |       3,558 |           1,778 |                  2,266 |      1,711 |           2.0× |            0.78× |
| q20       |       5,159 |           2,410 |                  1,818 |      2,126 |           2.1× |            1.33× |
| q21       |      15,130 |           7,039 |                  6,387 |      5,331 |           2.1× |            1.10× |
| q22       |         680 |             690 |                    656 |        711 |           1.0× |            1.05× |
| **total** | **134,131** |      **63,815** |             **58,471** | **54,950** |      **2.10×** |        **1.09×** |

On this suite the branch is 2.1× faster than DataFusion main, and its total is
within 9% of Polars. It beats Polars on 7 queries. The remaining gap is
concentrated in q9, q8, q2, q11, q12 and q16; see
[Remaining gaps](#remaining-gaps).

## How the gap closed

Cumulative totals. Every step was measured on the full suite before it was
kept; these runs use the `release-nonlto` profile, which is within 1% of LTO
here.

| step                                                                 |                      total (ms) | main beneficiaries                              |
| -------------------------------------------------------------------- | ------------------------------: | ----------------------------------------------- |
| apache/main                                                          |                         133,543 |                                                 |
| `target_partitions` = 16 (physical cores) instead of 32              |                         117,723 | q1 6.2→3.2 s, q6, q14, q15                      |
| `pushdown_filters=true`, conjuncts merged into one `RowFilter`       |                          87,561 | q7 13.2→3.3 s, q5 7.1→3.2 s, q20, q21, q11, q18 |
| arrow-rs: bounded decode of sparse masks                             |                          82,402 | q15 6.7→4.2 s, q6 2.5→2.0 s, q9 14.0→11.9 s     |
| adaptive dynamic-filter hash lookups                                 | (within noise; q9 −3%, q18 −4%) |                                                 |
| statistics: scan filter selectivity, string equality, composite keys |                          72,427 | q17 10.8→2.5 s, q13, q18                        |
| cache-sized partial aggregation                                      |                          70,075 | q18 6.9→4.8 s                                   |
| compute repeated subplans once (q15 view)                            |                          67,790 | q15 4.2→2.1 s                                   |
| push static filters only when they skip decoding columns             |                          65,889 | q6 2.0→1.0 s, q12, q19                          |
| build side by rows; LIKE selectivity by pattern length               |                          64,743 | q9 11.5→10.2 s                                  |
| move aggregate-valued join keys into the join filter                 |                          64,385 | q2 1.1→0.57 s                                   |

## What was changed and kept

Each item has an environment variable that switches back to the previous
behavior, so a single binary can A/B it. The last commit makes all of these the
defaults.

1. **One `RowFilter` predicate instead of one per conjunct**
   (`datasource-parquet/src/row_filter.rs`, `DF_ROWFILTER_MODE=split|group|single`, default `single`).

   - With one `ArrowPredicate` per conjunct, arrow-rs decodes the columns of each predicate in a separate pass, and the selection of each pass narrows the next.
   - Merging the conjuncts into a single predicate decodes each filter column once.
   - Worth about 2% on top of plain pushdown, and more on queries with several conjuncts on the same columns.

2. **Turn `pushdown_filters` on, but push static filters only where it pays**
   (`datasource-parquet/src/source.rs`, `DF_PUSHDOWN_MODE=all|auto|dynamic`, default `auto`).

   - A static filter becomes a row filter only when the scan projects more columns outside the filter than inside it.
   - That is when late materialization skips real decode work.
   - Otherwise the filter stays in a `FilterExec`, and the parquet predicate is still used for pruning.
   - Dynamic join filters are always pushed down.
   - The decision is stored on the `ParquetSource` and sticks once it is true, so a filter that was reported as `PushedDown::Yes` is always evaluated in the scan.
   - Static pushdown hurts q6, q12 and q19 (every filter column is also decoded for the output) and helps q1, q3, q14 and q15. `auto` gets the better of the two on each of these queries.

3. **arrow-rs: decode at most `batch_size` rows per mask chunk**
   (`andygrove/arrow-rs@f27661c`).

   - `read_mask_batch` used to keep decoding until it had `batch_size` _selected_ rows.
   - Under a sparse mask (1–2% selected) that decodes hundreds of thousands of rows into one giant array before filtering, and these allocations dominated q15 and q6 with pushdown on.
   - Now it decodes and filters `batch_size` pieces and concatenates the filtered pieces.
   - A follow-up that skipped the split for dense masks was measured, found slower (q9 +12%), and reverted.

4. **Adaptive hash-table lookups in dynamic filters**
   (`physical-plan/src/joins/hash_join/partitioned_hash_eval.rs`, `DF_LOOKUP_MIN_ROWS`, `DF_LOOKUP_MAX_KEPT`).

   - A `HashTableLookupExpr` counts the rows it sees and keeps.
   - After 1M rows, if it kept more than 90% of them, it switches itself to `true` (Impala and qe2 do the same).
   - In q9, three of the four dynamic filters on `lineitem` keep everything but cost 14% of CPU in `contain_hashes`.

5. **Better statistics for join ordering and build-side selection**

   - `FileScanConfig::statistics()` applies the selectivity of exactly-pushed static filters (`DF_SCAN_FILTER_STATS`).
     - Before, a scan with a pushed-down filter reported its unfiltered row count.
     - So when `FilterExec` disappeared under pushdown, filtered `part` looked like 20M rows instead of 20K.
   - Selectivity for string equality without an NDV defaults to 10% instead of the generic 20% (`DF_STR_EQ_SEL`).
   - Multi-key joins estimate distinct key tuples as the product of per-key NDVs, capped at row count (`DF_JOIN_COMPOSITE_NDV`).
     - This means joining on a composite primary key such as `partsupp(ps_partkey, ps_suppkey)` no longer multiplies rows.
     - The q9 `lineitem ⋈ partsupp` estimate dropped from 480M to 80M.
   - The LIKE selectivity of a pattern with wildcards shrinks by 0.8 for each literal character (`DF_LIKE_CHAR_SEL`).
   - `join_selection` compares estimated **rows** rather than bytes when choosing the build side (`DF_JOIN_SWAP=bytes` restores the old behavior).
     - Hash table build cost is per row.
     - Choosing by bytes kept 150M-row `orders` as the q9 build side because the probe side had wider rows.
   - Effect on q17: the build side is now the 600K-row join instead of the 20M-group aggregate over 600M rows. The dynamic filter then reaches below the aggregate, and q17 drops from 10.8 s to 2.5 s (Polars: 2.7 s).

6. **Cache-sized partial aggregation**
   (`physical-plan/src/aggregates/hash_stream.rs`, `DF_PARTIAL_FLUSH_GROUPS`, default 4096).

   - The partial hash table emits its states and starts over once it holds 4096 groups.
   - If it reduced its input by less than 2× since the last flush, the limit doubles instead, up to 1M groups, and then the table is unbounded.
   - Clustered keys, such as q18's `l_orderkey` in `lineitem` file order, get an L1/L2-resident table.
   - Unclustered keys grow it back or trip the existing skip-partial probe.
   - q18 drops from 6.9 s to 4.8 s, and q13 improves 4%.

7. **Compute a repeated subplan once**
   (`optimizer/src/materialize_common_subplans.rs`, `DF_AUTO_CTE`).

   - The last logical rule finds identical subtrees, including inside subquery expressions, that aggregate or join, and that occur more than once.
   - It wraps the plan in the existing `MaterializedCte` node, so the subtree is computed once and read through `MaterializedCteScan`.
   - q15's `revenue0` view drops from 4.2 s to 2.0 s.

8. **Move join keys on aggregate results into the join filter**
   (`optimizer/src/defer_aggregate_join_keys.rs`, `DF_DEFER_AGG_KEYS`).

   - q2's decorrelated subquery joins on `(p_partkey = ps_partkey, ps_supplycost = min(ps_supplycost))`.
   - Because one key is an aggregate output, the dynamic filter cannot pass the aggregate, so the full `partsupp ⋈ supplier ⋈ nation ⋈ region` aggregate (11.8M groups) was computed.
   - With that key moved into the join filter, the filter on `ps_partkey` reaches the `partsupp` scan. This works like magic-set decorrelation, without a new operator.
   - q2 drops from 1.1 s to 0.57 s (qe2: 0.56 s).

9. **`target_partitions` defaults to physical cores** (`common/src/utils`, `DF_PHYSICAL_PARTITIONS=0` to disable).
   - On Linux with SMT active it divides `available_parallelism` by the number of threads per core.
   - With 32 partitions on 16 cores, sibling hyperthreads thrash each other's L1/L2 caches in aggregation and joins.
   - q1's user CPU time doubles while its wall time also gets worse.

Also on the branch:

- `dfbench tpch` writes per-query flamegraphs with `DF_PPROF=<dir>` and shows plan statistics with `DF_SHOW_STATS`.
- `[patch.crates-io]` points the workspace at the arrow-rs branch.

Correctness:

- `datasource-parquet` unit tests pass in every mode. The exception is one test that asserts a static filter is pushed, which `auto` deliberately does not do.
- The full sqllogictest suite with every change on shows only EXPLAIN diffs, plus one row-order change in a query without `ORDER BY`.
- arrow-rs parquet lib tests pass.

## Tried and rejected

| idea                                                              | result                                                                                                                            |
| ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| Global `batch_size` 2048 (helps cache residency of q1)            | q1 −68% at 32 partitions, but joins and large scans got much slower; ~1.7× worse total. 4096: total 116.7 s vs 117.7 s. Not kept. |
| Decimal128 arithmetic fast path skipping overflow checks          | Fired correctly, no speedup: the kernel is memory-bound (16-byte values), not instruction-bound. Reverted.                        |
| `DF_ROWFILTER_MODE=group` (one predicate per distinct column set) | Same as `split`.                                                                                                                  |
| Only dynamic filters pushed down (`dynamic`)                      | Ties `all` in total; `auto` beats both.                                                                                           |
| Disabling join reordering for q17                                 | No change: the issue was estimates, not reordering.                                                                               |
| arrow-rs: no split for dense masks                                | q9 +12%, q1 unchanged. Reverted.                                                                                                  |

## Gap analysis

### 1. Plan shape

| gap                                                       | queries      | Polars / qe2                                                                                     | DataFusion main                                      | status on branch                                                                                                                                         |
| --------------------------------------------------------- | ------------ | ------------------------------------------------------------------------------------------------ | ---------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Correlated scalar subquery evaluated over the whole table | q2, q17, q20 | Polars: magic-set style, aggregates only the keys that can match (via `CACHE` of the outer side) | Aggregates all of `partsupp` (q2) / `lineitem` (q17) | Fixed: dynamic filters now pass the aggregate (items 5 and 8).                                                                                           |
| Common subexpressions computed twice                      | q15, q11     | Polars `CACHE`; qe2 materializes CTEs                                                            | View computed twice                                  | q15 fixed (item 7). q11's two copies differ after projection pruning: the outer one keeps `ps_partkey`. Matching modulo projection would fix it (0.5 s). |
| Wrong build side from bad estimates                       | q9, q17, q8  | qe2: DPccp with sample-based estimates; Polars: picks the smaller side using runtime sizes       | Bytes-based choice and missing NDV/selectivity       | Partly fixed (item 5). q9 is now the right shape: 32.6M-row build, `orders` and `partsupp` probed with dynamic filters that prune 120M and 76M rows.     |
| Runtime filter overhead                                   | q9, q18, q8  | qe2 drops Bloom filters that keep >90% of rows                                                   | Exact hash-table lookups per row, never disabled     | Fixed (item 4). A Bloom filter would make the surviving ones cheaper still.                                                                              |

### 2. Optimizer statistics

- These parquet files (written by parquet-rs) carry no `distinct_count`. All NDV is therefore unknown or inferred, and every equality, LIKE and join estimate falls back to defaults:
  - 20% for any predicate;
  - `|L|·|R| / max(NDV)` for joins.
- Primary keys only give NDVs for single-column keys (`add_key_distinct_counts`).
- Filter selectivity was dropped once a filter was pushed into the scan.
- Highest-value next step: sample-based NDV estimates, or HyperLogLog NDVs written by DataFusion's own parquet writer. qe2 samples.

### 3. Execution

| bottleneck                                              | evidence                                                                                             | status                                                                                                                                       |
| ------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| SMT oversubscription                                    | q1 at 32 partitions: 2× user CPU, 6.2 s vs 3.2 s at 16                                               | Fixed (item 9).                                                                                                                              |
| Parquet decode is most of the CPU in scan-heavy queries | q15/q6 profiles: snappy 20%, dictionary decode 11%, `coerce_i64` (INT64 → Decimal128 widening) 5–25% | Open. Polars and qe2 keep `DECIMAL(15,2)` in 8 bytes; DataFusion widens to 16 bytes at decode, so every later kernel moves twice the memory. |
| Late materialization decodes filter columns twice       | q6 with static pushdown: `coerce_i64` 4× the non-pushdown profile                                    | Avoided by `auto` (item 2). The root cause is in arrow-rs (predicate cache, mask decode) and needs more work.                                |
| Sparse-mask decode                                      | `read_mask_batch` decoded unbounded runs                                                             | Fixed in arrow-rs (item 3).                                                                                                                  |
| Hash join probe and build                               | q9: ~700 ns per probed row; build of 32.6M rows 6 s CPU; `take` of wide payloads                     | Open. The biggest remaining gap; see q9 below.                                                                                               |
| Partial aggregation table larger than cache             | q18: 40 s CPU in group-id lookup for 150M groups                                                     | Fixed (item 6).                                                                                                                              |
| Final aggregation hash table                            | q15: `GroupValuesPrimitive<Int64>` 25% of CPU for 1M groups                                          | Open: radix-partitioned or prefetching group tables.                                                                                         |

## Remaining gaps

Ranked by absolute gap to Polars (branch, LTO):

- **q9** (+3.9 s).
  - The plan is now right, but the operators are slow.
  - The `lineitem` scan spends 78 s of CPU (6 columns, with the part dynamic filter pruning 567M rows row by row).
  - Each of the two big joins spends about 25 s of CPU at 32M rows.
  - Candidates:
    - Bloom-filter dynamic filters instead of exact hash lookups;
    - prefetching hash probes;
    - a narrower probe payload, carrying row ids and taking late.
- **q8** (+1.2 s). Seven-way join. Not analyzed in depth; the profile is dominated by the same join-operator costs as q9.
- **q21** (+0.7 s, +1.7 s vs qe2). Three `lineitem` scans with EXISTS/NOT EXISTS. Not analyzed in depth.
- **q12** (+0.6 s), **q16** (+0.5 s), **q20** (+0.6 s), **q11** (+0.5 s), **q2** (+0.4 s).
  - Small absolute gaps; per-query fixed costs (planning, footer and page-index reads) are a larger share here and were not profiled separately.
  - q11 is the common-subplan case that differs only by projection.
- **q3** (+0.4 s), **q10** (+0.5 s; qe2 is 1.6 s faster). Join and aggregation over `orders`/`lineitem`; mostly the join operator again.

## Recommendations (upstream-able, roughly by value/effort)

1. Default `target_partitions` to physical cores.
   - One-line default change.
   - About 12% on this machine, and the biggest single win for a CPU-only change.
2. Turn `pushdown_filters` on, with the merged `RowFilter` and the `auto` static-filter rule.
   - About 30% here.
   - Needs the arrow-rs sparse-mask fix upstream: without it, pushdown slowed q6, q12, q15 and q22 here.
3. Statistics:
   - keep filter selectivity on scans with pushed filters;
   - composite-key NDV;
   - build side by rows.
   - Small changes; they fix q17 (5.8×) and q9.
4. `DeferAggregateJoinKeys` and `MaterializeCommonSubplans` as optimizer rules.
   - Small and self-contained.
   - Their plan changes show up in EXPLAIN tests only.
5. Cache-sized partial aggregation. Self-contained in `PartialHashAggregateStream`.
6. Adaptive disabling of dynamic filter lookups.
7. Longer-term:
   - 8-byte decimals end to end;
   - Bloom runtime filters;
   - sample-based cardinality estimates;
   - faster hash join probe (prefetch, late materialization of build payload).

## Reproducing

- `benchmarks/polars-gap/scripts/` has the scripts used:
  - `sync.sh` builds the current worktree on the benchmark host;
  - `run_df.sh` and `matrix.sh` run `dfbench tpch` under a lock, best of 3;
  - `summarize.py` prints the comparison tables;
  - `top.py`, `diffprof.py` and `planx.py` read profiles and EXPLAIN ANALYZE output.
- Polars numbers come from `polars-2.0-benchmark`'s `bench.py` (Polars 2.2.0, streaming engine).
- qe2 numbers come from `qe2 run --suite tpch --limit 64GiB` at commit `643fd86`.
- All runs read the same SF100 Parquet files: 8 files per table, written by parquet-rs 60.0.0, snappy, no NDV statistics.
