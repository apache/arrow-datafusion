// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::util::{BenchmarkRun, CommonOpt, QueryResult};
use clap::Args;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, displayable, execute_stream};
use datafusion::{error::Result, prelude::SessionContext};
use datafusion_common::instant::Instant;
use datafusion_common::{DataFusionError, exec_datafusion_err, exec_err};
use std::path::PathBuf;
use std::sync::Arc;

use futures::StreamExt;

/// Run the Hash Join benchmark
///
/// This micro-benchmark focuses on the performance characteristics of Hash Joins.
/// It uses simple equality predicates to ensure a hash join is selected.
/// Where we vary selectivity, we do so with additional cheap predicates that
/// do not change the join key (so the physical operator remains HashJoin).
#[derive(Debug, Args, Clone)]
#[command(verbatim_doc_comment)]
pub struct RunOpt {
    /// Query number. If not specified, runs all queries
    #[arg(short, long)]
    query: Option<usize>,

    /// Common options (iterations, batch size, target_partitions, etc.)
    #[command(flatten)]
    common: CommonOpt,

    /// Path to TPC-H SF10 data
    #[arg(short = 'p', long = "path")]
    path: Option<PathBuf>,

    /// If present, write results json here
    #[arg(short = 'o', long = "output")]
    output_path: Option<PathBuf>,
}

struct HashJoinQuery {
    sql: &'static str,
    density: f64,
    prob_hit: f64,
    build_size: &'static str,
    probe_size: &'static str,
    /// The mode every hash join of the query plans in. A `Partitioned` query plans with
    /// the `CollectLeft` thresholds at 0, as if the datasource had no row-count
    /// statistics, so that a small build side is partitioned too.
    partition_mode: PartitionMode,
}

/// Inline SQL queries for Hash Join benchmarks
const HASH_QUERIES: &[HashJoinQuery] = &[
    // Q1: Very Small Build Side (Dense)
    // Build Side: nation (25 rows) | Probe Side: customer (1.5M rows)
    HashJoinQuery {
        sql: r###"SELECT n_nationkey FROM nation JOIN customer ON c_nationkey = n_nationkey"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "25",
        probe_size: "1.5M",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q2: Very Small Build Side (Sparse, range < 1024)
    // Build Side: nation (25 rows, range 961) | Probe Side: customer (1.5M rows)
    HashJoinQuery {
        sql: r###"SELECT l.k
    FROM (
      SELECT c_nationkey * 40 as k
      FROM customer
    ) l
    JOIN (
      SELECT n_nationkey * 40 as k FROM nation
    ) s ON l.k = s.k"###,
        density: 0.026,
        prob_hit: 1.0,
        build_size: "25",
        probe_size: "1.5M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q3: 100% Density, 100% Hit rate
    HashJoinQuery {
        sql: r###"SELECT s_suppkey FROM supplier JOIN lineitem ON s_suppkey = l_suppkey"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q4: 100% Density, 10% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE WHEN l_suppkey % 10 = 0 THEN l_suppkey ELSE l_suppkey + 1000000 END as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 1.0,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q5: 75% Density, 100% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT l_suppkey * 4 / 3 as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 4 / 3 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.75,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q6: 75% Density, 10% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE 
                      WHEN l_suppkey % 10 = 0 THEN l_suppkey * 4 / 3
                      WHEN l_suppkey % 10 < 9 THEN (l_suppkey * 4 / 3 / 4) * 4 + 3
                      ELSE l_suppkey * 4 / 3 + 1000000         
                 END as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 4 / 3 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.75,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q7: 50% Density, 100% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT l_suppkey * 2 as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 2 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.5,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q8: 50% Density, 10% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE 
                      WHEN l_suppkey % 10 = 0 THEN l_suppkey * 2
                      WHEN l_suppkey % 10 < 9 THEN l_suppkey * 2 + 1
                      ELSE l_suppkey * 2 + 1000000
                 END as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 2 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.5,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q9: 20% Density, 100% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT l_suppkey * 5 as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 5 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.2,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q10: 20% Density, 10% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE 
                      WHEN l_suppkey % 10 = 0 THEN l_suppkey * 5
                      WHEN l_suppkey % 10 < 9 THEN l_suppkey * 5 + 1
                      ELSE l_suppkey * 5 + 1000000
                 END as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 5 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.2,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q11: 10% Density, 100% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT l_suppkey * 10 as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 10 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.1,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q12: 10% Density, 10% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE 
                      WHEN l_suppkey % 10 = 0 THEN l_suppkey * 10
                      WHEN l_suppkey % 10 < 9 THEN l_suppkey * 10 + 1
                      ELSE l_suppkey * 10 + 1000000
                 END as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 10 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.1,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q13: 1% Density, 100% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT l_suppkey * 100 as k
          FROM lineitem
        ) l
        JOIN (
          SELECT s_suppkey * 100 as k FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.01,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q14: 1% Density, 10% Hit rate
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE 
                      WHEN l_suppkey % 10 = 0 THEN l_suppkey * 100
                      WHEN l_suppkey % 10 < 9 THEN l_suppkey * 100 + 1
                      ELSE l_suppkey * 100 + 11000000                  -- oob
                 END as k
          FROM lineitem
        ) l
            JOIN (
              SELECT s_suppkey * 100 as k FROM supplier
            ) s ON l.k = s.k"###,
        density: 0.01,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // Q15: 20% Density, 10% Hit rate, 20% Duplicates in Build Side
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CASE 
                      WHEN l_suppkey % 10 = 0 THEN ((l_suppkey % 80000) + 1) * 25 / 4
                      ELSE ((l_suppkey % 80000) + 1) * 25 / 4 + 1
                 END as k
          FROM lineitem
        ) l
        JOIN (
          SELECT CASE 
                      WHEN s_suppkey <= 80000 THEN (s_suppkey * 25) / 4 
                      ELSE ((s_suppkey - 80000) * 25) / 4 
                 END as k 
          FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.2,
        prob_hit: 0.1,
        build_size: "100K_(20%_dups)",
        probe_size: "60M",
        // Partitioned, not CollectLeft: the larger side is the SQL's left input, and
        // with join reordering off (since #21821) it is the build side.
        partition_mode: PartitionMode::Partitioned,
    },
    // RightSemi Join benchmarks with Int32 keys
    //
    // Fanout (average build rows matched per probe row, as measured by running
    // the equivalent INNER JOIN under `EXPLAIN ANALYZE` and reading the
    // `HashJoinExec` metrics): 1 for Q16-Q18. Build keys here are primary
    // keys (`n_nationkey`, `s_suppkey`), so each probe row matches at most
    // one build row. `prob_hit` controls what fraction of probe rows find
    // that one match.
    //
    // Fanout still matters because semi joins short-circuit after the first
    // match. Coverage of fanout > 1 (build-side duplicates) is left for a
    // follow-up.
    //
    // Q16: RightSemi, Small build (25 rows), 100% Hit rate
    // Build Side: nation (25 rows) | Probe Side: customer (1.5M rows)
    HashJoinQuery {
        sql: r###"SELECT c.k
        FROM (SELECT CAST(n_nationkey AS INT) as k FROM nation) n
        RIGHT SEMI JOIN (SELECT CAST(c_nationkey AS INT) as k FROM customer) c
        ON n.k = c.k"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "25",
        probe_size: "1.5M_RightSemi",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q17: RightSemi, Medium build (100K rows), 100% Hit rate
    // Build Side: supplier (100K rows) | Probe Side: lineitem (60M rows)
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (SELECT CAST(s_suppkey AS INT) as k FROM supplier) s
        RIGHT SEMI JOIN (SELECT CAST(l_suppkey AS INT) as k FROM lineitem) l
        ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M_RightSemi",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q18: RightSemi, Medium build (100K rows), 10% Hit rate
    // Build Side: supplier (100K rows) | Probe Side: lineitem (60M rows)
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (SELECT CAST(s_suppkey AS INT) as k FROM supplier) s
        RIGHT SEMI JOIN (
          SELECT CAST(CASE WHEN l_suppkey % 10 = 0 THEN l_suppkey ELSE l_suppkey + 1000000 END AS INT) as k
          FROM lineitem
        ) l
        ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M_RightSemi",
        partition_mode: PartitionMode::CollectLeft,
    },
    // RightAnti Join benchmarks with Int32 keys
    //
    // Fanout (average build rows matched per probe row, as measured by running
    // the equivalent INNER JOIN under `EXPLAIN ANALYZE` and reading the
    // `HashJoinExec` metrics): 1 for Q19-Q21. Build keys here are primary
    // keys (`n_nationkey`, `s_suppkey`), so each probe row matches at most
    // one build row. `prob_hit` controls what fraction of probe rows find
    // that one match (and are therefore filtered *out* by anti).
    //
    // Fanout still matters because anti joins short-circuit after the first
    // match. Coverage of fanout > 1 (build-side duplicates) is left for a
    // follow-up.
    //
    // Q19: RightAnti, Small build (25 rows), 100% Hit rate (no output)
    // Build Side: nation (25 rows) | Probe Side: customer (1.5M rows)
    HashJoinQuery {
        sql: r###"SELECT c.k
        FROM (SELECT CAST(n_nationkey AS INT) as k FROM nation) n
        RIGHT ANTI JOIN (SELECT CAST(c_nationkey AS INT) as k FROM customer) c
        ON n.k = c.k"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "25",
        probe_size: "1.5M_RightAnti",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q20: RightAnti, Medium build (100K rows), 100% Hit rate (no output)
    // Build Side: supplier (100K rows) | Probe Side: lineitem (60M rows)
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (SELECT CAST(s_suppkey AS INT) as k FROM supplier) s
        RIGHT ANTI JOIN (SELECT CAST(l_suppkey AS INT) as k FROM lineitem) l
        ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M_RightAnti",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q21: RightAnti, Medium build (100K rows), 10% Hit rate (90% output)
    // Build Side: supplier (100K rows) | Probe Side: lineitem (60M rows)
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (SELECT CAST(s_suppkey AS INT) as k FROM supplier) s
        RIGHT ANTI JOIN (
          SELECT CAST(CASE WHEN l_suppkey % 10 = 0 THEN l_suppkey ELSE l_suppkey + 1000000 END AS INT) as k
          FROM lineitem
        ) l
        ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 0.1,
        build_size: "100K",
        probe_size: "60M_RightAnti",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q22: RightSemi, Medium build (100K rows), ~1% Hit rate, fanout ~100
    //
    // Build Side: supplier (100K rows) collapsed onto 1K distinct keys
    // Probe Side: lineitem (60M rows). Each matching probe row produces many
    // duplicate probe indices before RightSemi deduplication.
    HashJoinQuery {
        sql: r###"SELECT l.k
        FROM (
          SELECT CAST(((s_suppkey - 1) % 1000) + 1 AS INT) as k
          FROM supplier
        ) s
        RIGHT SEMI JOIN (
          SELECT CAST(l_suppkey AS INT) as k
          FROM lineitem
        ) l
        ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 0.01,
        build_size: "100K_(fanout_100)",
        probe_size: "60M_RightSemi",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q23: skewed high-fanout string-key inner join.
    // Build ~32K rows / ~415 distinct keys (fanout ~78), probe ~2.3M rows all
    // carrying the same dominant key — one partition does nearly all the work.
    // Long keys (~28 chars) make per-pair key comparison expensive; count(*)
    // isolates the match path.
    HashJoinQuery {
        sql: r###"SELECT count(*)
        FROM (
          SELECT 'high_fanout_string_join_key_' || CAST((s_suppkey % 415) + 1 AS VARCHAR) as k
          FROM supplier
          WHERE s_suppkey <= 32340
        ) s
        JOIN (
          SELECT 'high_fanout_string_join_key_1' as k
          FROM lineitem
          WHERE l_orderkey % 265 = 0
        ) l ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "32K_(fanout~78)",
        probe_size: "2.3M_long_keys_count",
        partition_mode: PartitionMode::Partitioned,
    },
    // Q24: single-hot-bucket long string-key inner join.
    // Build rows all share one long string key, so each matching probe row fans
    // out to the whole build side. The output is counted to focus on the hash
    // match/equality path without buffering the joined rows.
    HashJoinQuery {
        sql: r###"SELECT count(*)
        FROM (
          SELECT 'single_hot_bucket_string_join_key' as k
          FROM supplier
          WHERE s_suppkey <= 3000
        ) s
        JOIN (
          SELECT 'single_hot_bucket_string_join_key' as k
          FROM lineitem
          WHERE l_orderkey % 3000 = 0
        ) l ON s.k = l.k"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "3K_(single_hot_bucket)",
        probe_size: "20K_long_keys_count",
        partition_mode: PartitionMode::Partitioned,
    },
    // Q25: skewed high-fanout multi-column string-key inner join.
    // This tracks the same candidate-pair filtering path for composite join
    // keys, where the first key is skewed and the second long string key must
    // also be checked before emitting each match.
    HashJoinQuery {
        sql: r###"SELECT count(*)
        FROM (
          SELECT CAST((s_suppkey % 256) + 1 AS INT) as k1,
                 'multi_column_high_fanout_key' as k2
          FROM supplier
          WHERE s_suppkey <= 20000
        ) s
        JOIN (
          SELECT CAST(1 AS INT) as k1,
                 'multi_column_high_fanout_key' as k2
          FROM lineitem
          WHERE l_orderkey % 250 = 0
        ) l ON s.k1 = l.k1 AND s.k2 = l.k2"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "20K_(fanout~78_multi_key)",
        probe_size: "240K_multi_key_count",
        partition_mode: PartitionMode::Partitioned,
    },
    // Q26: Partitioned join on dense integer keys
    // Build Side: orders of the first 40K customers (~270K rows, ~27K distinct
    // dense keys, ~10 rows per key) | Probe Side: orders (15M rows), ~2.7% hit
    // rate. The probe keys are not sorted, so statistics prune nothing.
    HashJoinQuery {
        sql: r###"SELECT count(*)
        FROM (SELECT o_custkey as k FROM orders WHERE o_custkey <= 40000) b
        JOIN (SELECT o_custkey as k FROM orders) p ON b.k = p.k"###,
        density: 1.0,
        prob_hit: 0.027,
        build_size: "270K_dense_keys",
        probe_size: "15M",
        partition_mode: PartitionMode::Partitioned,
    },
    // Q27: Q26 with sparse integer keys: a similar build size and hit rate,
    // with keys 37 apart.
    HashJoinQuery {
        sql: r###"SELECT count(*)
        FROM (SELECT o_custkey as k FROM orders WHERE o_custkey % 37 = 0) b
        JOIN (SELECT o_custkey as k FROM orders) p ON b.k = p.k"###,
        density: 0.027,
        prob_hit: 0.027,
        build_size: "270K_sparse_keys",
        probe_size: "15M",
        partition_mode: PartitionMode::Partitioned,
    },
    // Q28: one hot key among unique keys.
    // Build ~6M rows, where line 1 of each order (1.5M rows) shares one key
    // and every other line has a key of its own, so the keys have fewer than
    // two rows each on average. Probe 100K rows, 100 of them with the hot key:
    // the partition that holds it matches each with its 1.5M rows.
    HashJoinQuery {
        sql: r###"SELECT count(*)
        FROM (
          SELECT CASE WHEN l_linenumber = 1 THEN 0 ELSE l_orderkey * 8 + l_linenumber END as k
          FROM lineitem
          WHERE l_orderkey % 10 = 0
        ) l
        JOIN (
          SELECT CASE WHEN s_suppkey <= 100 THEN 0 ELSE s_suppkey * 80 + 2 END as k
          FROM supplier
        ) s ON l.k = s.k"###,
        density: 0.01,
        prob_hit: 0.2,
        build_size: "6M_(1.5M_one_key)",
        probe_size: "100K_count",
        partition_mode: PartitionMode::Partitioned,
    },
    // Q29: a fact table carrying four DECIMAL columns through a join to a dimension, as
    // TPC-DS q04, q11 and q74 carry their sales tables' columns through their joins.
    // Small Build Side: supplier (100K rows) | Probe Side: lineitem (60M rows). Every
    // probe row finds one supplier, so each probe batch's indices form one contiguous
    // run. Q3 is the same join without the payload.
    HashJoinQuery {
        sql: r###"SELECT l.l_quantity, l.l_extendedprice, l.l_discount, l.l_tax
        FROM supplier s JOIN lineitem l ON s.s_suppkey = l.l_suppkey"###,
        density: 1.0,
        prob_hit: 1.0,
        build_size: "100K",
        probe_size: "60M_4_decimal_payload",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q30: Q29 with one supplier in ten left out of the build side, so about 90% of the
    // probe rows find one and the probe indices have gaps.
    HashJoinQuery {
        sql: r###"SELECT l.l_quantity, l.l_extendedprice, l.l_discount, l.l_tax
        FROM (SELECT s_suppkey FROM supplier WHERE s_suppkey % 10 <> 0) s
        JOIN lineitem l ON s.s_suppkey = l.l_suppkey"###,
        density: 0.9,
        prob_hit: 0.9,
        build_size: "90K",
        probe_size: "60M_4_decimal_payload",
        partition_mode: PartitionMode::CollectLeft,
    },
    // Q31: Q29's payload through a join to a large dimension. Large Build Side: orders
    // (15M rows; TPC-H uses 8 of every 32 order keys) | Probe Side: lineitem (60M rows),
    // each of which finds its order.
    HashJoinQuery {
        sql: r###"SELECT l.l_quantity, l.l_extendedprice, l.l_discount, l.l_tax
        FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey"###,
        density: 0.25,
        prob_hit: 1.0,
        build_size: "15M",
        probe_size: "60M_4_decimal_payload",
        partition_mode: PartitionMode::Partitioned,
    },
];

impl RunOpt {
    pub async fn run(self) -> Result<()> {
        println!("Running Hash Join benchmarks with the following options: {self:#?}\n");

        let query_range = match self.query {
            Some(query_id) => {
                if query_id >= 1 && query_id <= HASH_QUERIES.len() {
                    query_id..=query_id
                } else {
                    return exec_err!(
                        "Query {query_id} not found. Available queries: 1 to {}",
                        HASH_QUERIES.len()
                    );
                }
            }
            None => 1..=HASH_QUERIES.len(),
        };

        let mut config = self.common.config()?;
        // Disable join reordering to ensure the optimizer doesn't swap join sides
        config.options_mut().optimizer.join_reordering = false;
        let rt = self.common.build_runtime()?;
        let ctx = SessionContext::new_with_config_rt(config, rt);

        if let Some(path) = &self.path {
            for table in &["lineitem", "orders", "supplier", "nation", "customer"] {
                let table_path = path.join(table);
                if !table_path.exists() {
                    return exec_err!(
                        "TPC-H table {} not found at {:?}",
                        table,
                        table_path
                    );
                }
                ctx.register_parquet(
                    *table,
                    table_path.to_str().unwrap(),
                    Default::default(),
                )
                .await?;
            }
        }

        // `Partitioned` queries plan on a copy of the session with the CollectLeft
        // thresholds zeroed, as if the datasource had no row-count statistics, so the
        // setting cannot leak into later queries. The copy shares the registered tables
        // and the runtime.
        let partitioned_ctx = {
            let mut state = ctx.state();
            let optimizer = &mut state.config_mut().options_mut().optimizer;
            optimizer.hash_join_single_partition_threshold = 0;
            optimizer.hash_join_single_partition_threshold_rows = 0;
            SessionContext::new_with_state(state)
        };

        let mut benchmark_run = BenchmarkRun::new();
        benchmark_run.set_memory_pool(&ctx.runtime_env().memory_pool);

        for query_id in query_range {
            let query_index = query_id - 1;
            let query = &HASH_QUERIES[query_index];

            let case_name = format!(
                "Query {}_density={}_prob_hit={}_{}*{}",
                query_id,
                query.density,
                query.prob_hit,
                query.build_size,
                query.probe_size
            );
            benchmark_run.start_new_case(&case_name);

            let query_ctx = match query.partition_mode {
                PartitionMode::Partitioned => &partitioned_ctx,
                _ => &ctx,
            };

            let query_run = self
                .benchmark_query(
                    query.sql,
                    &query_id.to_string(),
                    query.partition_mode,
                    query_ctx,
                )
                .await;
            match query_run {
                Ok(query_results) => {
                    for iter in query_results {
                        benchmark_run.write_iter(iter.elapsed, iter.row_count);
                    }
                }
                Err(e) => {
                    return Err(DataFusionError::Context(
                        format!("Hash Join benchmark Q{query_id} failed with error:"),
                        Box::new(e),
                    ));
                }
            }
        }

        benchmark_run.maybe_write_json(self.output_path.as_ref())?;
        Ok(())
    }

    /// Validates that every hash join of the physical plan is in `partition_mode`, then
    /// executes.
    async fn benchmark_query(
        &self,
        sql: &str,
        query_name: &str,
        partition_mode: PartitionMode,
        ctx: &SessionContext,
    ) -> Result<Vec<QueryResult>> {
        let mut query_results = vec![];

        // Build/validate plan
        let df = ctx.sql(sql).await?;
        let physical_plan = df.create_physical_plan().await?;
        let plan_string = format!("{physical_plan:#?}");

        if !plan_string.contains("HashJoinExec") {
            return Err(exec_datafusion_err!(
                "Query {query_name} does not use Hash Join. Physical plan: {plan_string}"
            ));
        }
        let modes = hash_join_modes(&physical_plan);
        if modes.iter().any(|mode| *mode != partition_mode) {
            return Err(exec_datafusion_err!(
                "Query {query_name} plans hash joins in modes {modes:?}, not {partition_mode:?}:\n{}",
                displayable(physical_plan.as_ref()).indent(true)
            ));
        }

        // Execute without buffering
        let mut sampler = self.common.sampler();
        while let Some(i) = sampler.next_iteration() {
            let start = Instant::now();
            let row_count = Self::execute_sql_without_result_buffering(sql, ctx).await?;
            let elapsed = start.elapsed();
            if !sampler.record(elapsed) {
                continue;
            }

            println!(
                "Query {query_name} iteration {i} returned {row_count} rows in {elapsed:?}"
            );

            query_results.push(QueryResult { elapsed, row_count });
        }

        Ok(query_results)
    }

    /// Executes the SQL query and drops each batch to avoid result buffering.
    async fn execute_sql_without_result_buffering(
        sql: &str,
        ctx: &SessionContext,
    ) -> Result<usize> {
        let mut row_count = 0;

        let df = ctx.sql(sql).await?;
        let physical_plan = df.create_physical_plan().await?;
        let mut stream = execute_stream(physical_plan, ctx.task_ctx())?;

        while let Some(batch) = stream.next().await {
            row_count += batch?.num_rows();
            // Drop batches immediately to minimize memory pressure
        }

        Ok(row_count)
    }
}

/// The partition modes of the hash joins in `plan`.
fn hash_join_modes(plan: &Arc<dyn ExecutionPlan>) -> Vec<PartitionMode> {
    let mut modes: Vec<PartitionMode> = plan
        .downcast_ref::<HashJoinExec>()
        .map(|join| *join.partition_mode())
        .into_iter()
        .collect();
    for child in plan.children() {
        modes.extend(hash_join_modes(child));
    }
    modes
}
