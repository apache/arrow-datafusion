#!/bin/bash
# usage: matrix.sh BIN "tag|env|args" ...   runs sequentially; writes ~/pg/matrix.done when finished
B=$1; shift
rm -f ~/pg/matrix.done
for spec in "$@"; do
  IFS='|' read -r tag envs args <<< "$spec"
  env $envs ~/pg/run_df.sh $B $tag all $args > ~/pg/results/$tag.log 2>&1
done
touch ~/pg/matrix.done
