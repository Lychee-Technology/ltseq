#!/usr/bin/env python3
"""
fold() row-conversion benchmark (issue #552).

``fold`` runs a Python callback per row. This compares ways of turning its
Arrow snapshot into Python rows, by swapping ``seqframe.transforms._fold_rows``:

- ``fold``: the checkout's own ``fold``, unpatched; run it on two commits to
  compare them
- ``whole``: one ``to_pylist()`` of the snapshot (``fold`` before #552)
- ``single``: batches only. A value that cannot convert raises after the
  callback has run on earlier batches, so this is a reference, not a candidate
- ``twice``: batches, after converting and dropping every column whose type
  can fail
- ``keep``: converts those columns once, in full, and keeps them

Every (arm, workload) pair runs in fresh subprocesses: one for times, one for
peak RSS growth over a single call, and one for Python's traced peak
(``tracemalloc``) and the full garbage collections. The callback keeps
nothing, and the input table is built and executed before the measurement.
``chunks`` is the number of Arrow chunks that reach the conversion.

Run with:

    uv run python benchmarks/bench_fold.py --out after.json
    uv run python benchmarks/bench_fold.py --arms fold --compare before.json
"""

from __future__ import annotations

import argparse
import gc
import json
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "py-seqframe"))

ARMS = ["fold", "whole", "single", "twice", "keep"]
WORKLOADS = [
    "narrow",
    "wide",
    "timeseries",
    "timeseries_tz",
    "timeseries_ns",
    "timeseries_ns_unaligned",
    "partitioned",
    "dictionary",
    "dictionary_unused",
    "nested",
    "fragmented_conversion",
    "small_10",
    "small_1000",
    "e2e_parquet",
    "control_to_arrow",
]


def build_table(workload: str, rows: int):
    import numpy as np
    import pyarrow as pa

    rng = np.random.default_rng(0)
    ids = np.arange(rows, dtype=np.int64)
    words = pa.array([f"s{i}" for i in range(1000)])
    cols = {
        "i": pa.array(ids),
        "x": pa.array(rng.random(rows)),
        "s": words.take(pa.array(rng.integers(0, 1000, rows))),
    }
    if workload in ("wide", "e2e_parquet"):
        for j in range(17):
            cols[f"c{j}"] = (
                pa.array(rng.random(rows))
                if j % 2
                else words.take(pa.array(rng.integers(0, 1000, rows)))
            )
    if workload.startswith("timeseries"):
        micros = ids * 1_000_000 + 1_700_000_000_000_000
        unit, tz = {
            "timeseries": ("us", None),
            "timeseries_tz": ("us", "America/New_York"),
            "timeseries_ns": ("ns", None),
            "timeseries_ns_unaligned": ("ns", None),
        }[workload]
        raw = micros * (1000 if unit == "ns" else 1)
        if workload == "timeseries_ns_unaligned":
            raw += 1  # no value is a whole number of microseconds
        raw = pa.array(raw)
        cols["ts"] = raw.cast(pa.timestamp(unit, tz=tz))
        cols["d"] = pa.array((ids // 86_400 + 19_000).astype(np.int32)).cast(pa.date32())
    if workload == "partitioned":
        cols["k"] = pa.array(ids % 1000)
    if workload == "dictionary":  # no value repeats
        cols["c"] = pa.array([f"v{i}" for i in range(rows)]).dictionary_encode()
    if workload == "dictionary_unused":  # 1 entry in 100 is used; the others are long
        entries = pa.array([f"{i:0{8 if i < 1000 else 1024}}" for i in range(100_000)])
        cols["c"] = pa.DictionaryArray.from_arrays(pa.array(ids % 1000, pa.int32()), entries)
    if workload == "nested":
        starts = pa.array(np.arange(rows + 1, dtype=np.int32))
        ticks = pa.array(ids).cast(pa.timestamp("us"))
        cols["c"] = pa.ListArray.from_arrays(starts, ticks)
    table = pa.table(cols)
    if workload == "fragmented_conversion":
        table = pa.Table.from_batches(table.to_batches(max_chunksize=7))
    return table


def install(arm: str, batch_rows: int | None) -> None:
    """Make ``fold`` read its rows the way ``arm`` does."""
    import pyarrow as pa

    from seqframe import transforms

    if batch_rows is not None:
        transforms._FOLD_BATCH_ROWS = batch_rows
    if arm == "fold":
        return
    size = transforms._FOLD_BATCH_ROWS

    def can_fail(dtype) -> bool:
        t = pa.types
        safe = (t.is_integer, t.is_floating, t.is_boolean, t.is_decimal, t.is_null)
        return not any(check(dtype) for check in safe)

    def whole(source):
        return source.to_pylist()

    def single(source):
        for offset in range(0, source.num_rows, size):
            yield from source.slice(offset, size).to_pylist()

    def twice(source):
        for column in source.columns:
            if can_fail(column.type):
                for offset in range(0, source.num_rows, size):
                    column.slice(offset, size).to_pylist()
        return single(source)

    def keep(source):
        names = source.schema.names
        kept = {
            name: column.to_pylist()
            for name, column in zip(names, source.columns)
            if can_fail(column.type)
        }

        def rows():
            for offset in range(0, source.num_rows, size):
                part = source.slice(offset, size)
                columns = [
                    kept[name][offset : offset + size] if name in kept else part[name].to_pylist()
                    for name in names
                ]
                for values in zip(*columns):
                    yield dict(zip(names, values))

        return rows()

    transforms._fold_rows = {"whole": whole, "single": single, "twice": twice, "keep": keep}[arm]


def _maxrss_mb() -> float:
    # ru_maxrss is KiB on Linux, bytes on macOS.
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / 1024.0 if sys.platform != "darwin" else raw / (1024.0 * 1024.0)


def run_worker(args: argparse.Namespace) -> dict:
    import pyarrow.parquet as pq

    from seqframe import SeqFrame, transforms

    install(args.arm, args.batch_rows)
    # fold had no such step before #552: it converted the whole table.
    fold_rows = getattr(transforms, "_fold_rows", lambda source: source.to_pylist())
    workload = args.workload
    rows = {"small_10": 10, "small_1000": 1000}.get(workload, args.rows)
    calls = max(1, 20_000 // rows)

    def add(state, row):
        return state + row.x

    chunks = None
    with tempfile.TemporaryDirectory() as tmp:
        if workload == "e2e_parquet":
            path = os.path.join(tmp, "t.parquet")
            pq.write_table(build_table(workload, rows), path)

            def action():
                t = SeqFrame.read_parquet(path).sort("i")
                return t.fold(add, init=0.0, into="f").count()

        elif workload == "fragmented_conversion":
            # The engine joins short chunks unless it runs on one partition, so
            # this times the conversion alone, on a table that has them.
            source = build_table(workload, rows)
            chunks = source.column(0).num_chunks

            def action():
                state = 0.0
                for row in fold_rows(source):
                    state = add(state, transforms._FoldRow(row))
                return state

        else:
            t = SeqFrame.from_arrow(build_table(workload, rows)).assume_sorted("i")
            chunks = t.to_arrow().column(0).num_chunks
            by = "k" if workload == "partitioned" else None

            def action():
                if workload == "control_to_arrow":
                    return t.to_arrow()
                return t.fold(add, init=0.0, into="f", partition_by=by)

        gc.collect()
        result = {"arm": args.arm, "workload": workload, "rows": rows, "chunks": chunks}
        if args.measure == "rss":
            before = _maxrss_mb()
            action()
            result["peak_mb"] = round(_maxrss_mb() - before, 1)
        elif args.measure == "traced":
            full = [0]

            def on_gc(phase, info):
                full[0] += phase == "start" and info["generation"] == 2

            gc.callbacks.append(on_gc)
            action()
            gc.callbacks.remove(on_gc)
            tracemalloc.start()
            action()
            result["traced_mb"] = round(tracemalloc.get_traced_memory()[1] / 1e6, 1)
            result["full_gcs"] = full[0]
        else:
            action()
            times = []
            for _ in range(args.repeat):
                start = time.perf_counter()
                for _ in range(calls):
                    action()
                times.append((time.perf_counter() - start) / calls)
            q1, median, q3 = statistics.quantiles(times, n=4, method="inclusive")
            result.update(time_s=median, iqr_s=q3 - q1, times=times)
        return result


def collect(args: argparse.Namespace) -> list[dict]:
    results = []
    for workload in args.workloads:
        for arm in args.arms:
            if workload == "control_to_arrow" and arm != args.arms[0]:
                continue
            merged: dict = {}
            for measure in ("time", "rss", "traced"):
                cmd = [sys.executable, __file__, "--worker", "--arm", arm, "--workload", workload]
                cmd += ["--measure", measure, "--rows", str(args.rows), "--repeat", str(args.repeat)]
                if args.batch_rows is not None:
                    cmd += ["--batch-rows", str(args.batch_rows)]
                proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
                if proc.returncode != 0:
                    raise SystemExit(f"{workload}/{arm}/{measure} failed:\n{proc.stderr[-3000:]}")
                merged.update(json.loads(proc.stdout.strip().splitlines()[-1]))
            results.append(merged)
            print(
                f"| {workload} | {arm} | {merged['rows']:,} | {merged['chunks'] or '-'} | {merged['time_s'] * 1000:.3f} | "
                f"{merged['iqr_s'] * 1000:.3f} | {merged['peak_mb']:.0f} | "
                f"{merged['traced_mb']:.1f} | {merged['full_gcs']} |",
                flush=True,
            )
    return results


def environment() -> dict:
    import platform

    import pyarrow as pa

    root = Path(__file__).parent.parent
    sha = subprocess.run(
        ["git", "describe", "--always", "--dirty"], cwd=root, capture_output=True, text=True, check=False
    ).stdout.strip()
    try:
        import pandas

        pandas_version = pandas.__version__
    except ImportError:
        pandas_version = None
    return {
        "commit": sha,
        "python": platform.python_version(),
        "pyarrow": pa.__version__,
        "pandas": pandas_version,
        "platform": platform.platform(),
        "cpus": os.cpu_count(),
    }


def print_comparison(before: list[dict], after: list[dict]) -> None:
    base = {(r["workload"], r["arm"], r["rows"]): r for r in before}
    print(
        "\n| workload | arm | rows | before (ms) | after (ms) | after / before "
        "| before peak (MB) | after peak (MB) |"
    )
    print("|---|---|---|---|---|---|---|---|")
    skipped = []
    for r in after:
        b = base.get((r["workload"], r["arm"], r["rows"]))
        if b is None:
            sizes = [f"{n:,}" for w, a, n in base if (w, a) == (r["workload"], r["arm"])]
            measured = f"the saved run has {', '.join(sizes)} rows" if sizes else "not in the saved run"
            skipped.append(f"not compared: {r['workload']}/{r['arm']} at {r['rows']:,} rows ({measured})")
            continue
        print(
            f"| {r['workload']} | {r['arm']} | {r['rows']:,} | {b['time_s'] * 1000:.3f} | "
            f"{r['time_s'] * 1000:.3f} | {r['time_s'] / b['time_s']:.2f} | "
            f"{b['peak_mb']:.0f} | {r['peak_mb']:.0f} |"
        )
    for line in skipped:
        print(line)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--batch-rows", type=int, default=None, help="override fold's batch size")
    parser.add_argument("--arms", nargs="*", default=ARMS, choices=ARMS)
    parser.add_argument("--workloads", nargs="*", default=WORKLOADS, choices=WORKLOADS)
    parser.add_argument("--out", type=Path, default=None, help="write results JSON here")
    parser.add_argument("--compare", type=Path, default=None, help="previous results JSON to compare against")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--arm", help=argparse.SUPPRESS)
    parser.add_argument("--workload", help=argparse.SUPPRESS)
    parser.add_argument("--measure", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.worker:
        print(json.dumps(run_worker(args)))
        return

    env = environment()
    print(f"# fold benchmark: {env}\n")
    print("| workload | arm | rows | chunks | median (ms) | IQR (ms) | peak RSS growth (MB) | traced peak (MB) | full GCs |")
    print("|---|---|---|---|---|---|---|---|---|")
    results = collect(args)
    if args.out:
        args.out.write_text(json.dumps({"environment": env, "results": results}, indent=2))
    if args.compare:
        print_comparison(json.loads(args.compare.read_text())["results"], results)


if __name__ == "__main__":
    main()
