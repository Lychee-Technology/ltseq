#!/usr/bin/env python3
"""
Materialization and repeated-execution benchmark (issue #155).

Times the operations #155 changes, on one commit, so that running it on two
commits compares them:

- ``show``: ``show(10)`` of a sorted Parquet table. It used to collect the
  whole table to print ten rows.
- ``pivot_build``: ``pivot(...)`` itself, which used to execute the aggregate
  as well as discover the pivot values; ``pivot_read`` is ``pivot(...)`` then
  ``to_arrow()``, the whole cost of a pivot that is read once.
- ``rvs``, ``step``, ``distinct_keyed``: the positional operations, which
  snapshot their input into one in-order partition; the snapshot used to copy
  every batch into one through ``concat_batches``.
- ``asof_join``: collects both sides, which used to run one after the other.

Each workload runs in fresh subprocesses: one for the times (the median of
``--reps`` calls after a warm-up), one for the peak RSS growth over a single
call. The input is a Parquet file of ``--rows`` rows in row groups of 8,192
rows, written before the measurement; every call reads it again.

Run with:

    uv run --no-sync python benchmarks/bench_materialization.py --out before.json
    uv run --no-sync python benchmarks/bench_materialization.py --compare before.json
"""

from __future__ import annotations

import argparse
import json
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "py-seqframe"))

WORKLOADS = [
    "show",
    "pivot_build",
    "pivot_read",
    "rvs",
    "step",
    "distinct_keyed",
    "asof_join",
]


def write_inputs(directory: Path, rows: int) -> None:
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    rng = np.random.default_rng(0)
    ids = np.arange(rows, dtype=np.int64)
    table = pa.table(
        {
            "i": ids,
            "k": ids % 1000,
            "region": pa.array([f"r{j}" for j in range(20)]).take(
                pa.array(rng.integers(0, 20, rows))
            ),
            "x": rng.random(rows),
            "s": pa.array([f"s{j}" for j in range(1000)]).take(
                pa.array(rng.integers(0, 1000, rows))
            ),
        }
    )
    pq.write_table(table, directory / "t.parquet", row_group_size=8192)
    quotes = pa.table({"i": ids[::10] * 1 + 3, "q": rng.random(len(ids[::10]))})
    pq.write_table(quotes, directory / "q.parquet", row_group_size=8192)


def action(workload: str, directory: Path):
    from seqframe import SeqFrame

    t_path = str(directory / "t.parquet")
    q_path = str(directory / "q.parquet")

    def table():
        return SeqFrame.read_parquet(t_path).sort("i")

    if workload == "show":
        import contextlib
        import io

        def run():
            with contextlib.redirect_stdout(io.StringIO()):
                table().show(10)

        return run
    if workload == "pivot_build":
        return lambda: table().pivot(index="k", columns="region", values="x")
    if workload == "pivot_read":
        return lambda: table().pivot(index="k", columns="region", values="x").to_arrow()
    if workload == "rvs":
        return lambda: table().rvs().count()
    if workload == "step":
        return lambda: table().step(3).count()
    if workload == "distinct_keyed":
        return lambda: table().distinct("k").count()
    if workload == "asof_join":
        return lambda: (
            table().asof_join(SeqFrame.read_parquet(q_path).sort("i"), on="i").count()
        )
    raise ValueError(workload)


def _maxrss_mb() -> float:
    # ru_maxrss is KiB on Linux, bytes on macOS.
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / 1024.0 if sys.platform != "darwin" else raw / (1024.0 * 1024.0)


def run_worker(args: argparse.Namespace) -> dict:
    run = action(args.workload, Path(args.data))
    if args.mode == "rss":
        before = _maxrss_mb()
        run()
        return {"rss_growth_mb": _maxrss_mb() - before}
    run()  # warm-up
    times = []
    for _ in range(args.reps):
        start = time.perf_counter()
        run()
        times.append(time.perf_counter() - start)
    return {"median_s": statistics.median(times), "times_s": times}


def run_parent(args: argparse.Namespace) -> None:
    results: dict[str, dict] = {}
    with tempfile.TemporaryDirectory() as tmp:
        write_inputs(Path(tmp), args.rows)
        for workload in args.workloads:
            entry: dict = {}
            for mode in ("time", "rss"):
                cmd = [
                    sys.executable,
                    __file__,
                    "--worker",
                    "--workload",
                    workload,
                    "--mode",
                    mode,
                    "--data",
                    tmp,
                    "--reps",
                    str(args.reps),
                ]
                out = subprocess.run(cmd, check=True, capture_output=True, text=True)
                entry.update(json.loads(out.stdout.strip().splitlines()[-1]))
            results[workload] = entry
            print(
                f"{workload:16s} median {entry['median_s'] * 1000:9.1f} ms"
                f"   peak RSS growth {entry['rss_growth_mb']:8.1f} MB",
                flush=True,
            )

    report = {"rows": args.rows, "reps": args.reps, "results": results}
    if args.out:
        Path(args.out).write_text(json.dumps(report, indent=2))
    if args.compare:
        earlier = json.loads(Path(args.compare).read_text())
        if earlier["rows"] != args.rows:
            sys.exit(f"{args.compare} measured {earlier['rows']} rows, this run {args.rows}")
        before = earlier["results"]
        print("\nworkload          time before → after (ratio)      RSS before → after")
        for workload, after in results.items():
            if workload not in before:
                continue
            b = before[workload]
            print(
                f"{workload:16s} {b['median_s'] * 1000:8.1f} → {after['median_s'] * 1000:8.1f} ms"
                f" ({after['median_s'] / b['median_s']:5.2f}x)"
                f"   {b['rss_growth_mb']:7.1f} → {after['rss_growth_mb']:7.1f} MB"
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--workloads", nargs="+", default=WORKLOADS, choices=WORKLOADS)
    parser.add_argument("--out", help="write the results as JSON")
    parser.add_argument("--compare", help="compare with a JSON written by --out")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--workload", help=argparse.SUPPRESS)
    parser.add_argument("--mode", choices=["time", "rss"], help=argparse.SUPPRESS)
    parser.add_argument("--data", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        print(json.dumps(run_worker(args)))
    else:
        run_parent(args)


if __name__ == "__main__":
    main()
