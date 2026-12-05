#!/bin/bash
# usage: sync.sh NAME
# Applies this worktree's diff against BASE to a checkout on HOST, builds
# dfbench (release-nonlto) there and copies it to ~/pg/bin/NAME.
set -e
HOST=${HOST:?set HOST to the benchmark machine}
BASE=${BASE:-05b6de3e4}
REMOTE_REPO=${REMOTE_REPO:-'~/git/apache/datafusion-polars-gap'}
cd "$(git rev-parse --show-toplevel)"
DIFF=$(mktemp)
git add -N . >/dev/null 2>&1 || true
git diff "$BASE" > "$DIFF"
scp -q "$DIFF" "$HOST":pg/pg.diff
rm -f "$DIFF"
ssh "$HOST" "cd $REMOTE_REPO && git reset -q --hard $BASE && git clean -fdq datafusion benchmarks && (test ! -s ~/pg/pg.diff || git apply ~/pg/pg.diff) && export PATH=\$HOME/.cargo/bin:\$PATH && cargo build --profile release-nonlto --bin dfbench -p datafusion-benchmarks 2>&1 | grep -E '^(error|warning)' -A5; cp target/release-nonlto/dfbench ~/pg/bin/$1 && echo built $1"
