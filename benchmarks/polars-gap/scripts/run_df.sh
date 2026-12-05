#!/bin/bash
# usage: run_df.sh BIN TAG [QUERY] [extra dfbench args...]  -> ~/pg/results/TAG.json
BIN=$1; TAG=$2; Q=$3; shift 3
mkdir -p ~/pg/results
cd ~/git/apache/datafusion-polars-gap; QA=""; [ -n "$Q" ] && [ "$Q" != all ] && QA="--query $Q"
flock ~/pg/bench.lock $BIN tpch --iterations ${ITERS:-3} --path /mnt/bigdata/tpcgen4/tpch/sf${SF:-100} --format parquet --scale-factor ${SF:-100} $QA -o ~/pg/results/$TAG.json "$@" 2>&1 | grep -E "Query .* (avg|iteration)|failed|rror" 
