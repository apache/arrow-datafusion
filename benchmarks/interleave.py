#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Run a baseline and a branch benchmark with interleaved iterations.

Both commands are `dfbench` invocations that accept `--lockstep-in`,
`--lockstep-out` and `--query`. For each query in `--queries`, this script
starts a fresh baseline and branch process with `--query <id>`, and alternates
single iterations between them, in ABBA order:

    pair 0: A B    pair 1: B A    pair 2: A B ...

Before the first pair, each side runs one warm-up iteration, B then A. Neither
side uses its time. With B first, the first A also follows an iteration of A.

It stops a query only after an even number of pairs, so both sides have the same
number of iterations. An iteration that follows one of the same side can be
faster than one that follows the other side. Each ABBA block has the same number
of both kinds for each side. An odd number of pairs shifts the medians apart.

A query stops once it has at least `--iterations` pairs and one of these holds:

* both sides together used `--max-time` seconds on it,
* the 95% CI of the median per-pair ratio (B / A) is within
  `--target-precision` of the median,
* the next even number of pairs would exceed `--max-iterations`.

Without `--max-time`, each query runs `--iterations` pairs, rounded up to an even
number. The exception is `--iterations 1`: a query can stop after its first pair,
so a single iteration longer than `--max-time` gives one iteration per side.

If a query fails on one side, the script ends that query on both sides and
moves on, like a sequential run does.

A fresh process pair per query keeps the results of one query independent of
the queries that ran before it (allocator state, caches, heap layout). Each
process writes its results to a temporary file. When all queries are done, the
script merges the files of each side into the `-o` file of that command, so
`compare.py` reads the output as usual.

Example:

    ./interleave.py --iterations 3 --max-time 30 --queries 1-5,7 \\
        --baseline "../base/target/release/dfbench sort-pushdown ... -o base.json" \\
        --branch "../target/release/dfbench sort-pushdown ... -o branch.json"
"""

import argparse
import contextlib
import errno
import json
import math
import os
import shlex
import subprocess
import sys
import tempfile
import time

MIN_SAMPLES_FOR_CI = 6


def median(values):
    s = sorted(values)
    n = len(s)
    mid = n // 2
    return s[mid] if n % 2 else (s[mid - 1] + s[mid]) / 2


def median_ci_rel_half_width(samples):
    """Distribution-free 95% CI of the median, as a fraction of the median.

    Matches `median_ci_rel_half_width` in `src/util/sampler.rs`.
    """
    n = len(samples)
    if n < MIN_SAMPLES_FOR_CI:
        return None
    s = sorted(samples)
    spread = 0.98 * math.sqrt(n)
    lo = max(0, math.floor(n / 2 - spread))
    hi = min(n - 1, math.ceil(n / 2 + spread))
    m = median(s)
    if m <= 0:
        return 0.0
    return (s[hi] - s[lo]) / 2 / m


class Side:
    def __init__(self, name, argv, workdir):
        self.name = name
        to_proc = os.path.join(workdir, f"{name}.in")
        from_proc = os.path.join(workdir, f"{name}.out")
        os.mkfifo(to_proc)
        os.mkfifo(from_proc)
        argv = argv + [
            "--lockstep-in",
            to_proc,
            "--lockstep-out",
            from_proc,
        ]
        self.proc = subprocess.Popen(argv)
        self.to_proc_path = to_proc
        self.from_proc_path = from_proc
        self.writer = None
        self.reader = None

    def open(self):
        # A blocking open of a FIFO waits forever if the process exits
        # first (for example a `dfbench` that rejects `--lockstep-in`). So
        # open both without blocking, and poll for the first byte.
        reader = os.open(self.from_proc_path, os.O_RDONLY | os.O_NONBLOCK)
        self.reader = os.fdopen(reader, "r")
        while True:
            # Read the exit status before the FIFOs: a process can write
            # its last line between the two checks.
            exit_code = self.proc.poll()
            if self.writer is None:
                try:
                    fd = os.open(self.to_proc_path, os.O_WRONLY | os.O_NONBLOCK)
                    os.set_blocking(fd, True)
                    self.writer = os.fdopen(fd, "w", buffering=1)
                except OSError as e:
                    if e.errno != errno.ENXIO:
                        raise
            try:
                self.first = os.read(reader, 1).decode()
            except BlockingIOError:
                self.first = ""
            if self.first and self.writer:
                break
            if exit_code is not None:
                raise RuntimeError(
                    f"{self.name}: exited with code {exit_code} "
                    "before it started a query"
                )
            time.sleep(0.01)
        os.set_blocking(reader, True)

    def read_line(self):
        line = self.first + self.reader.readline()
        self.first = ""
        return line.strip() if line else None

    def start_query(self):
        """Returns `ready`, `failed`, or None when the process has finished."""
        line = self.read_line()
        if line not in ("ready", "failed", None):
            raise RuntimeError(f"{self.name}: expected 'ready', got {line!r}")
        return line

    def run_one(self):
        """Returns the elapsed seconds, or None when the query failed."""
        self.writer.write("run\n")
        line = self.read_line()
        if line == "failed":
            return None
        if line is None or not line.startswith("elapsed "):
            raise RuntimeError(f"{self.name}: expected 'elapsed', got {line!r}")
        elapsed = float(line.split()[1])
        line = self.read_line()
        if line == "failed":
            return None
        if line != "ready":
            raise RuntimeError(f"{self.name}: expected 'ready', got {line!r}")
        return elapsed

    def stop(self):
        self.writer.write("stop\n")


def should_stop(args, pairs, spent, ratios):
    if pairs < args.iterations or (pairs % 2 and pairs != 1):
        return False
    if args.max_time is None:
        return True
    if pairs + 2 - pairs % 2 > args.max_iterations or spent >= args.max_time:
        return True
    width = median_ci_rel_half_width(ratios)
    return width is not None and width <= args.target_precision


def run_query(args, a, b, query, states):
    times = {a.name: [], b.name: []}
    ratios = []
    spent = 0.0
    pairs = 0
    active = [side for side in (a, b) if states[side.name] == "ready"]
    # B first, so that A in pair 0 also follows an iteration of A.
    for side in (b, a):
        if side in active and side.run_one() is None:
            active.remove(side)
    while len(active) == 2 and not should_stop(args, pairs, spent, ratios):
        order = (a, b) if pairs % 2 == 0 else (b, a)
        for side in order:
            elapsed = side.run_one()
            if elapsed is None:
                active.remove(side)
                break
            times[side.name].append(elapsed)
            spent += elapsed
        else:
            ratios.append(times[b.name][-1] / times[a.name][-1])
            pairs += 1
    if len(active) < 2:
        # A query with zero iterations looks like a success in the results
        # file, so the remaining side runs at least one.
        for side in list(active):
            if not times[side.name]:
                if side.run_one() is None:
                    active.remove(side)
    for side in active:
        side.stop()
    if len(active) < 2:
        failed = [side.name for side in (a, b) if side not in active]
        print(
            f"[interleave] query {query}: failed on {' and '.join(failed)}",
            file=sys.stderr,
        )
        return
    width = median_ci_rel_half_width(ratios)
    width_text = "n/a" if width is None else f"±{width * 100:.1f}%"
    print(
        f"[interleave] query {query}: {pairs} pairs in {spent:.1f}s, "
        f"median ratio {b.name}/{a.name} {median(ratios):.3f} ({width_text})",
        file=sys.stderr,
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--baseline", required=True, help="baseline command")
    parser.add_argument("--branch", required=True, help="branch command")
    parser.add_argument("--iterations", type=int, default=3,
                        help="minimum iterations per side, rounded up to an "
                             "even number unless it is 1 (default: 3)")
    parser.add_argument("--max-time", type=float, default=None,
                        help="seconds per query, summed over both sides")
    parser.add_argument("--target-precision", type=float, default=0.02,
                        help="stop when the ratio CI is within this fraction")
    parser.add_argument("--max-iterations", type=int, default=1000,
                        help="maximum iterations per side (default: 1000)")
    parser.add_argument("--queries", required=True,
                        help="query ids to run, each in a fresh process "
                             "pair, such as 0-42 or 1,3,5-7")
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be at least 1")

    sides = {
        "baseline": split_output(parser, "--baseline", args.baseline),
        "branch": split_output(parser, "--branch", args.branch),
    }
    queries = parse_queries(parser, args.queries)
    results = {name: [] for name in sides}
    with tempfile.TemporaryDirectory() as workdir:
        for query in queries:
            query_dir = os.path.join(workdir, f"q{query}")
            os.mkdir(query_dir)
            paths = {}
            argvs = {}
            for name, (argv, _) in sides.items():
                paths[name] = os.path.join(query_dir, f"{name}.json")
                argvs[name] = argv + ["--query", query, "-o", paths[name]]
            run_pair(args, argvs, query, query_dir)
            for name, path in paths.items():
                with open(path) as f:
                    results[name].append(json.load(f))
    for name, (_, output) in sides.items():
        write_merged(results[name], output)


def run_pair(args, argvs, query, workdir):
    """Runs one query in a fresh baseline and branch process."""
    a = Side("baseline", argvs["baseline"], workdir)
    b = Side("branch", argvs["branch"], workdir)
    try:
        a.open()
        b.open()
        states = {side.name: side.start_query() for side in (a, b)}
        if None in states.values():
            raise RuntimeError(f"query {query}: a command ran no query")
        run_query(args, a, b, query, states)
        states = {side.name: side.start_query() for side in (a, b)}
        if states != {a.name: None, b.name: None}:
            raise RuntimeError(f"query {query}: a command ran more than one query")
    except BaseException:
        for side in (a, b):
            side.proc.kill()
        raise
    finally:
        for side in (a, b):
            if side.writer:
                with contextlib.suppress(BrokenPipeError):
                    side.writer.close()
        codes = [a.proc.wait(), b.proc.wait()]
    if any(codes):
        sys.exit(
            f"query {query}: benchmark exit codes: "
            f"baseline={codes[0]} branch={codes[1]}"
        )


def split_output(parser, flag, command):
    """Splits `command` into its arguments without `-o`, and the `-o` path."""
    argv = shlex.split(command)
    rest = []
    output = None
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-o", "--output") and i + 1 < len(argv):
            output = argv[i + 1]
            i += 2
            continue
        if arg.startswith("--output="):
            output = arg.split("=", 1)[1]
        elif arg in ("--query", "-q") or arg.startswith("--query="):
            parser.error(f"{flag}: pass the queries with --queries, not --query")
        else:
            rest.append(arg)
        i += 1
    if output is None:
        parser.error(f"{flag}: the command needs -o <results file>")
    return rest, output


def parse_queries(parser, text):
    """Parses `1-3,7` into `["1", "2", "3", "7"]`."""
    queries = []
    for part in text.split(","):
        lo, sep, hi = part.strip().partition("-")
        try:
            if sep:
                queries.extend(str(q) for q in range(int(lo), int(hi) + 1))
            else:
                queries.append(str(int(lo)))
        except ValueError:
            parser.error(f"--queries: invalid query list {text!r}")
    if not queries:
        parser.error("--queries: no queries")
    return queries


def write_merged(runs, output):
    """Writes one `BenchmarkRun` JSON file with the queries of all `runs`.

    The context (versions, options, start time) comes from the first run.
    """
    merged = {
        "context": runs[0]["context"],
        "queries": [q for run in runs for q in run["queries"]],
    }
    with open(output, "w") as f:
        json.dump(merged, f, indent=2)


if __name__ == "__main__":
    main()
