#!/usr/bin/env python3
"""
Partition key benchmark (issue #548).

``partition()`` with several columns turns the distinct key rows, read as one
Python list per column, into one tuple per key. This times:

- ``indexed``: a generator that indexes every column for each row (before #548)
- ``zip``: ``list(zip(*columns))``
- ``keys()``: the checkout's own key discovery, from the distinct query to the
  key list. It is not patched; run it on two versions of ``partitioning.py``
  to compare them.

Every row's key is distinct. Run with:

    uv run --no-sync python benchmarks/bench_partition_keys.py
"""

from __future__ import annotations

import argparse
import gc
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "py-seqframe"))


def build_table(rows: int):
    import pyarrow as pa

    ids = range(rows)
    return pa.table(
        {
            "a": pa.array(ids, pa.int64()),
            "b": pa.array([f"s{i % 1000}" if i % 10 else None for i in ids]),
            "c": pa.array([i / 4 for i in ids]),
            "d": pa.array([19_000 + i % 365 for i in ids], pa.int32()).cast(pa.date32()),
            "e": pa.array([i % 2 == 0 for i in ids]),
        }
    )


def indexed(columns: list[list]) -> list[tuple]:
    keys = []
    for i in range(len(columns[0])):
        keys.append(tuple(columns[j][i] for j in range(len(columns))))
    return keys


def zipped(columns: list[list]) -> list[tuple]:
    return list(zip(*columns))


def measure(label: str, width: int, action, repeat: int) -> None:
    action()
    times = []
    for _ in range(repeat):
        gc.collect()
        start = time.perf_counter()
        result = action()
        times.append((time.perf_counter() - start) * 1000)
        del result
    q1, median, q3 = statistics.quantiles(times, n=4, method="inclusive")
    print(f"| {label} | {width} | {median:.2f} | {q3 - q1:.2f} |", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=100_000, help="distinct keys")
    parser.add_argument("--repeat", type=int, default=15)
    args = parser.parse_args()

    from seqframe import SeqFrame

    table = build_table(args.rows)
    t = SeqFrame.from_arrow(table)
    print(f"{args.rows:,} distinct keys, {args.repeat} repeats\n")
    print("| step | key columns | median (ms) | IQR (ms) |")
    print("|---|---|---|---|")
    for names in (["a", "b"], ["a", "b", "c", "d", "e"]):
        columns = [table.column(name).to_pylist() for name in names]
        assert indexed(columns) == zipped(columns)
        measure("indexed", len(names), lambda: indexed(columns), args.repeat)
        measure("zip", len(names), lambda: zipped(columns), args.repeat)
        del columns
        measure("keys()", len(names), lambda: t.partition(*names).keys(), args.repeat)
    # The single-column path builds no tuples.
    measure("keys()", 1, lambda: t.partition("a").keys(), args.repeat)


if __name__ == "__main__":
    main()
