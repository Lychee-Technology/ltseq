#!/usr/bin/env python3
"""
SeqFrame Core Benchmarks

Measures performance of key operations at different scales.
Run with: uv run python benchmarks/bench_core.py

Every benchmark belongs to one group, and the group fixes what its timed
region contains:

- ``operator``: the input CSV is parsed and held in memory before timing; the
  timed region builds the operator's plan and executes it.
- ``io``: the timed region is the read (every column decoded) or the write
  (from an in-memory input).
- ``end_to_end``: the timed region is a whole pipeline from the CSV file,
  scan and parse included. These benchmarks are named ``e2e_csv_*``.

Each timed call returns its result to the harness, which executes it with
``collect()`` (see ``consume``).

Results are printed as one table per group and saved to benchmarks/results.json,
or to the file ``--output`` names.

``--target-partitions`` and ``--batch-size`` pin the engine layout for the
whole run through the test-only override of #274 (default: the CPU count and
the engine's batch size), so partition-scaling measurements such as #251's
compare runs at fixed layouts. The layout used is saved under ``engine`` in the results.

``--suite topk`` runs the sorted-slice cases of #580 instead: seeded random
Int64 keys (5,000,000 by default) in one in-memory partition, at target
partitions 1 and 8, timing ``sort("a")``, sorted ``tail(5)``, ``head(5)``,
``slice(10, 5)``, ``slice(10, N - 20)`` and ``len(t.sort("a"))`` through
``collect()``. ``--sweep`` adds ``slice(10, K - 10)`` for K from 15 through
``N - 10`` and reports where it crosses the full sort. It records every
sample and each case's physical plan in benchmarks/results_topk.json.
"""

import argparse
import json
import os
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Sequence

# Add py-seqframe to path
sys.path.insert(0, str(Path(__file__).parent.parent / "py-seqframe"))

from seqframe import SeqFrame  # type: ignore
from seqframe._testing import current_engine_config, pinned_engine  # type: ignore

OPERATOR = "operator"
IO = "io"
END_TO_END = "end_to_end"

# Print order and table headings.
GROUP_DESCRIPTIONS = {
    OPERATOR: "Operators on in-memory input (CSV parsed before timing)",
    IO: "I/O (reads decode every column; writes start from memory)",
    END_TO_END: "End to end from CSV (scan + parse + operator)",
}


@dataclass
class BenchmarkResult:
    name: str
    group: str
    rows: int
    time_ms: float
    rows_per_sec: float

    def to_dict(self):
        return {
            "name": self.name,
            "group": self.group,
            "rows": self.rows,
            "time_ms": round(self.time_ms, 2),
            "rows_per_sec": round(self.rows_per_sec, 0),
        }


@contextmanager
def timer():
    """Context manager that yields elapsed time in milliseconds."""
    start = time.perf_counter()
    result: dict[str, float] = {"elapsed_ms": 0.0}
    yield result
    result["elapsed_ms"] = (time.perf_counter() - start) * 1000


def consume(result: object) -> None:
    """Execute what a timed call returned, so the timed region includes the work.

    A table-returning SeqFrame call only builds a plan; ``collect()`` executes it
    and produces every output column. ``len()`` is not enough: its
    ``count(*)`` lets DataFusion drop derived columns and sorts that cannot
    change the row count, and answer a Parquet row count from file metadata.

    ``None`` and integers come from terminal calls (writes, counts) that have
    already executed. Anything else, such as a NestedTable, is a lazy wrapper
    this harness cannot execute, and is rejected instead of being timed as a
    no-op.
    """
    if isinstance(result, SeqFrame):
        result.collect()
    elif result is not None and not isinstance(result, int):
        raise TypeError(
            f"benchmark op returned {type(result).__name__}; return a SeqFrame "
            "(the harness executes it) or the result of a terminal call"
        )


def time_op(op: Callable[[], object], *, warmup: int, iterations: int) -> list[float]:
    """Milliseconds of each timed ``op()`` plus the execution of its result.

    ``warmup`` untimed runs come first.
    """
    for _ in range(warmup):
        consume(op())
    times = []
    for _ in range(iterations):
        with timer() as t:
            consume(op())
        times.append(t["elapsed_ms"])
    return times


def generate_test_csv(path: str, num_rows: int, num_cols: int = 5) -> None:
    """Generate a test CSV file with numeric and string columns."""
    import random

    random.seed(42)

    with open(path, "w") as f:
        # Header
        cols = ["id", "value", "category", "amount", "name"][:num_cols]
        f.write(",".join(cols) + "\n")

        # Data
        categories = ["A", "B", "C", "D", "E"]
        names = ["Alice", "Bob", "Charlie", "Diana", "Eve"]

        for i in range(num_rows):
            row = [
                str(i),  # id
                str(random.randint(1, 1000)),  # value
                random.choice(categories),  # category
                f"{random.uniform(0, 10000):.2f}",  # amount
                random.choice(names),  # name
            ][:num_cols]
            f.write(",".join(row) + "\n")


def generate_join_csv(path: str, num_rows: int, key_range: int) -> None:
    """Generate a CSV for join benchmarks with foreign key."""
    import random

    random.seed(43)

    with open(path, "w") as f:
        f.write("id,foreign_key,data\n")
        for i in range(num_rows):
            fk = random.randint(0, key_range - 1)
            f.write(f"{i},{fk},{random.randint(1, 100)}\n")


# Query shapes shared by an operator benchmark and its end-to-end twin, so the
# two differ only in where the input comes from.


def filter_query(t: SeqFrame) -> SeqFrame:
    """Keep ~50% of rows."""
    return t.filter(lambda r: r.value > 500)


def chain_query(t: SeqFrame) -> SeqFrame:
    """A typical filter -> derive -> select -> filter workflow."""
    return (
        t.filter(lambda r: r.value > 100)
        .derive(doubled=lambda r: r.value * 2)
        .select("id", "value", "doubled", "category")
        .filter(lambda r: r.category == "A")
    )


class Benchmarks:
    """Collection of benchmark functions."""

    def __init__(self, temp_dir: str):
        self.temp_dir = temp_dir
        self.results: list[BenchmarkResult] = []
        self._tables: dict[int, SeqFrame] = {}

    def run_benchmark(
        self,
        name: str,
        rows: int,
        op: Callable[[], object],
        *,
        group: str,
        warmup: int = 1,
        iterations: int = 3,
    ) -> BenchmarkResult:
        """Time ``op()`` plus the execution of what it returns.

        ``op`` holds only the measured work. The caller prepares the inputs it
        closes over before calling this; operator benchmarks take theirs from
        ``table()``, already in memory.
        """
        times = time_op(op, warmup=warmup, iterations=iterations)
        avg_time = sum(times) / len(times)
        rows_per_sec = (rows / avg_time) * 1000 if avg_time > 0 else 0

        result = BenchmarkResult(
            name=name,
            group=group,
            rows=rows,
            time_ms=avg_time,
            rows_per_sec=rows_per_sec,
        )
        self.results.append(result)
        return result

    # =========================================================================
    # Inputs
    # =========================================================================

    def csv_path(self, num_rows: int) -> str:
        """Path of the synthetic CSV with ``num_rows`` rows, generated once."""
        path = os.path.join(self.temp_dir, f"data_{num_rows}.csv")
        if not os.path.exists(path):
            generate_test_csv(path, num_rows)
        return path

    def table(self, num_rows: int) -> SeqFrame:
        """The synthetic table, parsed and held in memory.

        ``read_csv`` is a lazy scan: a table that is not collected parses the
        whole file again every time a plan built on it executes, which would
        put CSV parsing inside the operator's timed region.
        """
        if num_rows not in self._tables:
            self._tables[num_rows] = SeqFrame.read_csv(self.csv_path(num_rows)).collect()
        return self._tables[num_rows]

    def sorted_table(self, num_rows: int, *keys: str) -> SeqFrame:
        """``table()`` physically sorted by ``keys``, with that order declared.

        ``collect()`` alone keeps the sort keys but does not tell DataFusion
        the rows are ordered, so every window over them would sort again
        inside the timed region. ``assume_sorted()`` passes the order on, which
        removes that sort at the sizes these benchmarks use; at 1M rows
        DataFusion splits the in-memory table and sorts anyway (#212).
        """
        return self.table(num_rows).sort(*keys).collect().assume_sorted(*keys)

    # =========================================================================
    # Benchmark: Filter
    # =========================================================================

    def bench_filter(self, num_rows: int) -> BenchmarkResult:
        """Benchmark filter operation."""
        t = self.table(num_rows)
        return self.run_benchmark(
            f"filter_{num_rows}", num_rows, lambda: filter_query(t), group=OPERATOR
        )

    def bench_filter_complex(self, num_rows: int) -> BenchmarkResult:
        """Benchmark filter with complex predicate."""
        t = self.table(num_rows)

        def run():
            return t.filter(
                lambda r: (r.value > 200) & (r.value < 800) & (r.category == "A")
            )

        return self.run_benchmark(
            f"filter_complex_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Derive
    # =========================================================================

    def bench_derive(self, num_rows: int) -> BenchmarkResult:
        """Benchmark derive (add computed column)."""
        t = self.table(num_rows)

        def run():
            return t.derive(doubled=lambda r: r.value * 2)

        return self.run_benchmark(f"derive_{num_rows}", num_rows, run, group=OPERATOR)

    def bench_derive_multi(self, num_rows: int) -> BenchmarkResult:
        """Benchmark derive with multiple columns."""
        t = self.table(num_rows)

        def run():
            return t.derive(
                doubled=lambda r: r.value * 2,
                tripled=lambda r: r.value * 3,
                ratio=lambda r: r.amount / r.value,
            )

        return self.run_benchmark(
            f"derive_multi_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Join
    # =========================================================================

    def bench_join(self, left_rows: int, right_rows: int) -> BenchmarkResult:
        """Benchmark join operation."""
        right_path = os.path.join(
            self.temp_dir, f"join_right_{right_rows}_{left_rows}.csv"
        )
        generate_join_csv(right_path, right_rows, key_range=left_rows)

        left = self.table(left_rows)
        right = SeqFrame.read_csv(right_path).collect()

        def run():
            return left.join(right, on=lambda l, r: l.id == r.foreign_key)

        total_rows = left_rows + right_rows
        return self.run_benchmark(
            f"join_{left_rows}x{right_rows}", total_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Window Functions
    # =========================================================================

    def bench_window_lag(self, num_rows: int) -> BenchmarkResult:
        """Benchmark LAG window function."""
        t = self.sorted_table(num_rows, "id")

        def run():
            return t.derive(prev_value=lambda r: r.value.shift(1))

        return self.run_benchmark(
            f"window_lag_{num_rows}", num_rows, run, group=OPERATOR
        )

    def bench_window_cumsum(self, num_rows: int) -> BenchmarkResult:
        """Benchmark cumulative sum window function."""
        t = self.sorted_table(num_rows, "id")

        def run():
            return t.derive(running_total=lambda r: r.value.cum_sum())

        return self.run_benchmark(
            f"window_cumsum_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Group Operations
    # =========================================================================

    def bench_group_agg(self, num_rows: int) -> BenchmarkResult:
        """Benchmark agg (group + aggregate)."""
        t = self.table(num_rows)

        def run():
            return t.agg(
                by=lambda r: r.category,
                total=lambda g: g.value.sum(),
                avg=lambda g: g.amount.avg(),
                cnt=lambda g: g.id.count(),
            )

        return self.run_benchmark(
            f"group_agg_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Chained Operations
    # =========================================================================

    def bench_chain(self, num_rows: int) -> BenchmarkResult:
        """Benchmark typical chained workflow."""
        t = self.table(num_rows)
        return self.run_benchmark(
            f"chain_{num_rows}", num_rows, lambda: chain_query(t), group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Sort
    # =========================================================================

    def bench_sort(self, num_rows: int) -> BenchmarkResult:
        """Benchmark sort operation."""
        t = self.table(num_rows)
        return self.run_benchmark(
            f"sort_{num_rows}", num_rows, lambda: t.sort("value"), group=OPERATOR
        )

    def bench_sort_multi(self, num_rows: int) -> BenchmarkResult:
        """Benchmark sort by multiple keys."""
        t = self.table(num_rows)
        return self.run_benchmark(
            f"sort_multi_{num_rows}",
            num_rows,
            lambda: t.sort("category", "value"),
            group=OPERATOR,
        )

    # =========================================================================
    # Benchmark: Group Ordered (sequential grouping)
    # =========================================================================

    def bench_group_ordered(self, num_rows: int) -> BenchmarkResult:
        """Benchmark group_ordered (sequential run-length grouping)."""
        t = self.sorted_table(num_rows, "category")

        def run():
            # Derive a group-level count (broadcast to all rows in each run)
            return t.group_ordered(lambda r: r.category).derive(
                lambda g: {"group_size": g.count()}
            )

        return self.run_benchmark(
            f"group_ordered_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Search First
    # =========================================================================

    def bench_search_first(self, num_rows: int) -> BenchmarkResult:
        """Benchmark search_first (find first matching row).

        search_first returns a lazy filter + limit(1) plan; the harness
        executes it. The only match is the last id, so the scan cannot stop
        early.
        """
        t = self.table(num_rows)
        last_id = num_rows - 1

        def run():
            return t.search_first(lambda r: r.id == last_id)

        return self.run_benchmark(
            f"search_first_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: Mutation (insert, delete, update)
    # =========================================================================

    def bench_mutation_insert(self, num_rows: int) -> BenchmarkResult:
        """Benchmark insert (copy-on-write row insert)."""
        t = self.table(num_rows)
        row = {"id": -1, "value": 0, "category": "X", "amount": 0.0, "name": "New"}

        def run():
            return t.insert(0, row)

        return self.run_benchmark(
            f"mutation_insert_{num_rows}", num_rows, run, group=OPERATOR
        )

    def bench_mutation_delete(self, num_rows: int) -> BenchmarkResult:
        """Benchmark delete by predicate (copy-on-write row delete)."""
        t = self.table(num_rows)

        def run():
            # Delete ~20% of rows
            return t.delete(lambda r: r.value < 200)

        return self.run_benchmark(
            f"mutation_delete_{num_rows}", num_rows, run, group=OPERATOR
        )

    def bench_mutation_update(self, num_rows: int) -> BenchmarkResult:
        """Benchmark update by predicate (copy-on-write conditional update)."""
        t = self.table(num_rows)

        def run():
            # Update ~50% of rows
            return t.update(lambda r: r.value > 500, category="Z")

        return self.run_benchmark(
            f"mutation_update_{num_rows}", num_rows, run, group=OPERATOR
        )

    # =========================================================================
    # Benchmark: I/O
    # =========================================================================

    def bench_read_csv(self, num_rows: int) -> BenchmarkResult:
        """Benchmark CSV reading (all columns parsed)."""
        path = self.csv_path(num_rows)
        return self.run_benchmark(
            f"read_csv_{num_rows}", num_rows, lambda: SeqFrame.read_csv(path), group=IO
        )

    def bench_write_parquet(self, num_rows: int) -> BenchmarkResult:
        """Benchmark Parquet write from an in-memory table."""
        t = self.table(num_rows)
        pq_path = os.path.join(self.temp_dir, f"pq_out_{num_rows}.parquet")
        return self.run_benchmark(
            f"write_parquet_{num_rows}",
            num_rows,
            lambda: t.write_parquet(pq_path),
            group=IO,
        )

    def bench_read_parquet(self, num_rows: int) -> BenchmarkResult:
        """Benchmark Parquet reading (all columns decoded)."""
        pq_path = os.path.join(self.temp_dir, f"pq_in_{num_rows}.parquet")
        self.table(num_rows).write_parquet(pq_path)
        return self.run_benchmark(
            f"read_parquet_{num_rows}",
            num_rows,
            lambda: SeqFrame.read_parquet(pq_path),
            group=IO,
        )

    # =========================================================================
    # Benchmark: End to end (CSV scan + operator)
    # =========================================================================

    def bench_e2e_csv_filter(self, num_rows: int) -> BenchmarkResult:
        """Benchmark read_csv + filter, parsing included."""
        path = self.csv_path(num_rows)
        return self.run_benchmark(
            f"e2e_csv_filter_{num_rows}",
            num_rows,
            lambda: filter_query(SeqFrame.read_csv(path)),
            group=END_TO_END,
        )

    def bench_e2e_csv_chain(self, num_rows: int) -> BenchmarkResult:
        """Benchmark read_csv + chained workflow, parsing included."""
        path = self.csv_path(num_rows)
        return self.run_benchmark(
            f"e2e_csv_chain_{num_rows}",
            num_rows,
            lambda: chain_query(SeqFrame.read_csv(path)),
            group=END_TO_END,
        )


def run_suite(bench: Benchmarks, small: int, medium: int, large: int) -> None:
    """Run every benchmark at the given sizes."""
    # Filter benchmarks
    print("\n[1/12] Running filter benchmarks...")
    bench.bench_filter(small)
    bench.bench_filter(medium)
    bench.bench_filter(large)
    bench.bench_filter_complex(medium)

    # Derive benchmarks
    print("[2/12] Running derive benchmarks...")
    bench.bench_derive(small)
    bench.bench_derive(medium)
    bench.bench_derive(large)
    bench.bench_derive_multi(medium)

    # Join benchmarks
    print("[3/12] Running join benchmarks...")
    bench.bench_join(small, small)
    bench.bench_join(medium, small)
    bench.bench_join(medium, medium)

    # Window benchmarks
    print("[4/12] Running window benchmarks...")
    bench.bench_window_lag(small)
    bench.bench_window_lag(medium)
    bench.bench_window_cumsum(small)
    bench.bench_window_cumsum(medium)

    # Group benchmarks
    print("[5/12] Running group benchmarks...")
    bench.bench_group_agg(small)
    bench.bench_group_agg(medium)

    # Chain benchmarks
    print("[6/12] Running chain benchmarks...")
    bench.bench_chain(small)
    bench.bench_chain(medium)
    bench.bench_chain(large)

    # Sort benchmarks
    print("[7/12] Running sort benchmarks...")
    bench.bench_sort(small)
    bench.bench_sort(medium)
    bench.bench_sort(large)
    bench.bench_sort_multi(medium)

    # Group ordered benchmarks
    print("[8/12] Running group_ordered benchmarks...")
    bench.bench_group_ordered(small)
    bench.bench_group_ordered(medium)

    # Search first benchmarks
    print("[9/12] Running search_first benchmarks...")
    bench.bench_search_first(small)
    bench.bench_search_first(medium)

    # Mutation benchmarks
    print("[10/12] Running mutation benchmarks...")
    bench.bench_mutation_insert(small)
    bench.bench_mutation_insert(medium)
    bench.bench_mutation_delete(small)
    bench.bench_mutation_delete(medium)
    bench.bench_mutation_update(small)
    bench.bench_mutation_update(medium)

    # I/O benchmarks
    print("[11/12] Running CSV and Parquet I/O benchmarks...")
    bench.bench_read_csv(small)
    bench.bench_read_csv(medium)
    bench.bench_read_csv(large)
    bench.bench_write_parquet(small)
    bench.bench_write_parquet(medium)
    bench.bench_read_parquet(small)
    bench.bench_read_parquet(medium)

    # End-to-end benchmarks
    print("[12/12] Running end-to-end CSV benchmarks...")
    bench.bench_e2e_csv_filter(small)
    bench.bench_e2e_csv_filter(medium)
    bench.bench_e2e_csv_filter(large)
    bench.bench_e2e_csv_chain(small)
    bench.bench_e2e_csv_chain(medium)
    bench.bench_e2e_csv_chain(large)


def print_results(results: list[BenchmarkResult]) -> None:
    """Print results as one table per group."""
    print("\n" + "=" * 70)
    print("BENCHMARK RESULTS")

    for group, description in GROUP_DESCRIPTIONS.items():
        group_results = [r for r in results if r.group == group]
        if not group_results:
            continue

        print("=" * 70)
        print(description)
        print("-" * 70)
        print(f"{'Benchmark':<30} {'Rows':>10} {'Time (ms)':>12} {'Rows/sec':>15}")
        print("-" * 70)
        for r in group_results:
            rows_sec_str = f"{r.rows_per_sec:,.0f}"
            print(f"{r.name:<30} {r.rows:>10,} {r.time_ms:>12.2f} {rows_sec_str:>15}")

    print("=" * 70)


def collect_host_info() -> dict:
    """Collect hardware and software environment info."""
    import platform
    import subprocess

    info: dict = {
        "os": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
    }

    # macOS: chip + memory via system_profiler
    if platform.system() == "Darwin":
        try:
            sp = subprocess.check_output(
                ["system_profiler", "SPHardwareDataType"], text=True, timeout=10
            )
            for line in sp.splitlines():
                if "Chip:" in line:
                    info["cpu"] = line.split(":", 1)[1].strip()
                elif "Total Number of Cores:" in line:
                    info["cores"] = line.split(":", 1)[1].strip()
                elif "Memory:" in line:
                    info["memory"] = line.split(":", 1)[1].strip()
        except Exception:
            pass
    else:
        info["cpu"] = platform.processor() or "unknown"
        # Linux: platform.processor() is often empty; /proc names the model.
        try:
            with open("/proc/cpuinfo") as f:
                for line in f:
                    if line.startswith("model name"):
                        info["cpu"] = line.split(":", 1)[1].strip()
                        break
            with open("/proc/meminfo") as f:
                for line in f:
                    if line.startswith("MemTotal:"):
                        info["memory"] = line.split(":", 1)[1].strip()
                        break
        except OSError:
            pass
    info["cpus_usable"] = (
        len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    )

    # Git commit
    try:
        info["git_commit"] = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], text=True, timeout=5
        ).strip()
    except Exception:
        pass

    # Rust/cargo version
    try:
        rustc = subprocess.check_output(["rustc", "--version"], text=True, timeout=5).strip()
        info["rustc"] = rustc.split()[1] if len(rustc.split()) > 1 else rustc
    except Exception:
        pass

    return info


def save_results(results: list[BenchmarkResult], path: str) -> None:
    """Save results to JSON file."""
    data = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "host": collect_host_info(),
        "engine": current_engine_config(),
        "results": [r.to_dict() for r in results],
    }
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
    print(f"\nResults saved to {path}")


# =============================================================================
# Sorted slices across TopK fetch sizes (#580; opt-in: --suite topk)
# =============================================================================
#
# A slice of a sorted table keeps K = offset + length rows of the sort, which
# DataFusion plans as a TopK (a sort with a fetch of K). For small K that
# avoids sorting every row; for K near the row count the heap may cost more
# than the full sort. This suite measures where the two cross for SeqFrame,
# whose sort adds a position key for stability (#268). tail() was such a
# slice, after counting the rows (len()); since #582 it reads the full sort
# once. Every case times the call and the collect() of its result, so work
# done at the call is inside the timed region. len(t.sort("a")) times the
# count tail() used to make.

TOPK_ROWS = 5_000_000
TOPK_SEED = 580
TOPK_PARTITIONS = (1, 8)
TOPK_ITERATIONS = 5
TOPK_KEY = "a"
# Prefix sizes of the sweep below the fractions of the row count.
TOPK_SWEEP_PREFIXES = (
    15, 100, 1_000, 2_000, 5_000, 10_000, 15_000, 20_000, 30_000, 50_000, 100_000
)
TOPK_SWEEP_FRACTIONS = (0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)
# The offset of every slice in the sweep: small and nonzero, as in slice(10, ...).
TOPK_SWEEP_OFFSET = 10
DEFAULT_TOPK_OUTPUT = Path(__file__).parent / "results_topk.json"


def topk_input(num_rows: int, seed: int):
    """``num_rows`` seeded random Int64 keys in column ``a``, as one
    ``pyarrow`` chunk, so ``from_arrow`` reads them as one in-memory
    partition."""
    import numpy as np
    import pyarrow as pa

    info = np.iinfo(np.int64)
    keys = np.random.default_rng(seed).integers(
        info.min, info.max, size=num_rows, dtype=np.int64, endpoint=True
    )
    return pa.table({TOPK_KEY: pa.array(keys, pa.int64())})


@dataclass(frozen=True)
class SliceCase:
    """One timed call on the input table.

    ``offset`` and ``length`` describe a slice of the sorted rows, and are
    ``None`` for the full sort and the counts.
    """

    name: str
    op: Callable[[SeqFrame], object]
    offset: int | None = None
    length: int | None = None

    @property
    def k(self) -> int | None:
        """The slice's fetch: the rows of the sort it keeps."""
        if self.offset is None or self.length is None:
            return None
        return self.offset + self.length


def sorted_by_key(t: SeqFrame) -> SeqFrame:
    return t.sort(TOPK_KEY)


def topk_cases(n: int) -> list[SliceCase]:
    """The fixed cases at ``n`` rows: the full sort, the counts and the
    slices #580 names."""
    return [
        SliceCase("sort", sorted_by_key),
        SliceCase("len_input", lambda t: len(t)),
        SliceCase("len_sort", lambda t: len(sorted_by_key(t))),
        SliceCase("tail_5", lambda t: sorted_by_key(t).tail(5), n - 5, 5),
        # The slice tail(5) was before #582, without its count.
        SliceCase("slice_n_minus_5_5", lambda t: sorted_by_key(t).slice(n - 5, 5), n - 5, 5),
        SliceCase("slice_10_n_minus_20", lambda t: sorted_by_key(t).slice(10, n - 20), 10, n - 20),
        SliceCase("head_5", lambda t: sorted_by_key(t).head(5), 0, 5),
        SliceCase("slice_10_5", lambda t: sorted_by_key(t).slice(10, 5), 10, 5),
    ]


def sweep_ks(n: int) -> list[int]:
    """The fetch sizes K of the sweep at ``n`` rows, from small prefixes
    through ``n - 10``."""
    ks = set(TOPK_SWEEP_PREFIXES) | {round(f * n) for f in TOPK_SWEEP_FRACTIONS} | {n - 10}
    return sorted(k for k in ks if TOPK_SWEEP_OFFSET < k <= n - 10)


def sweep_cases(n: int) -> list[SliceCase]:
    """``slice(10, K - 10)`` of the sorted rows for every K of ``sweep_ks``."""
    offset = TOPK_SWEEP_OFFSET

    def case(k: int) -> SliceCase:
        length = k - offset
        return SliceCase(
            f"sweep_k{k}",
            lambda t: sorted_by_key(t).slice(offset, length),
            offset,
            length,
        )

    return [case(k) for k in sweep_ks(n)]


def median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2


def plan_outline(physical: str) -> str:
    """The operators of a physical plan, root first, each with its TopK,
    fetch and skip: enough to tell a TopK from a full sort."""
    import re

    parts = []
    for line in physical.splitlines():
        line = line.strip()
        if not line:
            continue
        name = line.split(":", 1)[0].split(" ", 1)[0]
        extras = re.findall(r"TopK\(fetch=\d+\)|\b(?:fetch|skip)=\d+", line)
        parts.append(name + (f"[{', '.join(extras)}]" if extras else ""))
    return " <- ".join(parts)


def input_partitions(t: SeqFrame) -> int:
    """The partitions of the scan under ``t``'s plan: the leaf operator's."""
    operators = t._explain_pipeline()["operators"]
    return operators[-1]["partitions"]


def k_list(ks: Sequence[int]) -> str:
    """``K=a``, ``K=a and K=b`` or ``K=a, K=b and K=c``."""
    named = [f"K={k}" for k in ks]
    return named[0] if len(named) == 1 else ", ".join(named[:-1]) + " and " + named[-1]


def crossover(sort_ms: Sequence[float], sweep: Sequence[tuple[int, Sequence[float]]]) -> dict:
    """Where the sliced sort stops being cheaper than the full sort.

    A K is ``faster`` when its slowest sample beats the full sort's fastest,
    ``slower`` when its fastest sample is slower than the full sort's
    slowest, and ``overlap`` otherwise. The crossing is bracketed by the
    largest K up to which every K is faster and the smallest K from which
    every K is slower; it is conclusive when those two K are neighbours in
    the sweep, or when every K is faster or every K is slower.

    An inconclusive summary names what lies between the two: the K whose
    samples overlap the full sort's, and the K that are clearly faster or
    slower there, which make the verdicts non-monotonic in K. The two are
    told apart because they mean different things: an overlap is noise, a
    faster K after a slower one is a reversal the samples resolve.
    """
    lo, hi, mid = min(sort_ms), max(sort_ms), median(sort_ms)
    points = []
    for k, samples in sorted(sweep):
        if max(samples) < lo:
            verdict = "faster"
        elif min(samples) > hi:
            verdict = "slower"
        else:
            verdict = "overlap"
        points.append({"k": k, "ratio": median(samples) / mid, "verdict": verdict})

    faster_through = None
    for p in points:
        if p["verdict"] != "faster":
            break
        faster_through = p["k"]
    slower_from = None
    for p in reversed(points):
        if p["verdict"] != "slower":
            break
        slower_from = p["k"]

    ks = [p["k"] for p in points]
    start = 0 if faster_through is None else ks.index(faster_through) + 1
    end = len(ks) if slower_from is None else ks.index(slower_from)
    between = points[start:end]
    if not points:
        summary, conclusive = "no sweep", False
    elif faster_through == ks[-1]:
        summary, conclusive = f"no crossing: every K through {ks[-1]} is faster than the full sort", True
    elif slower_from == ks[0]:
        summary, conclusive = f"no crossing: every K from {ks[0]} is slower than the full sort", True
    elif not between:
        summary, conclusive = f"crosses between K={faster_through} and K={slower_from}", True
    else:
        low = "the smallest K" if faster_through is None else f"K={faster_through}"
        high = "the largest K" if slower_from is None else f"K={slower_from}"
        reasons = []
        overlapping = [p["k"] for p in between if p["verdict"] == "overlap"]
        if overlapping:
            reasons.append(f"the samples at {k_list(overlapping)} overlap the full sort's")
        separated = [p for p in between if p["verdict"] != "overlap"]
        if separated:
            # Between the bracket the first K is not faster and the last is
            # not slower, so a separated K there breaks the order in K.
            reasons.append(
                "the verdicts are not monotonic in K ("
                + ", ".join(f"{p['verdict']} at K={p['k']}" for p in separated)
                + ")"
            )
        summary = f"inconclusive between {low} and {high}: " + "; ".join(reasons)
        conclusive = False
    return {
        "faster_through": faster_through,
        "slower_from": slower_from,
        "conclusive": conclusive,
        "summary": summary,
        "points": points,
    }


def run_topk_layout(
    data,
    *,
    target_partitions: int | None,
    batch_size: int | None,
    sweep: bool,
    warmup: int,
    iterations: int,
) -> dict:
    """Every case on ``data`` at one engine layout.

    The table is built under the pin, outside the timer, and each case's
    call and the collect() of its result are timed together. Each case's
    physical plan is read once, untimed.
    """
    n = data.num_rows
    with pinned_engine(target_partitions=target_partitions, batch_size=batch_size) as engine:
        t = SeqFrame.from_arrow(data)
        partitions = input_partitions(t)
        if partitions != 1:
            raise RuntimeError(f"the input should be one partition, the scan has {partitions}")
        print(
            f"\nLayout: {engine['target_partitions']} target partitions, "
            f"batch size {engine['batch_size']}, input partitions {partitions}"
        )
        cases = topk_cases(n) + (sweep_cases(n) if sweep else [])
        rows = []
        for case in cases:
            samples = time_op(lambda: case.op(t), warmup=warmup, iterations=iterations)
            result = case.op(t)
            plan = result.explain_plan()[1] if isinstance(result, SeqFrame) else None
            row = {
                "name": case.name,
                "offset": case.offset,
                "length": case.length,
                "k": case.k,
                "samples_ms": [round(s, 3) for s in samples],
                "median_ms": round(median(samples), 3),
                "min_ms": round(min(samples), 3),
                "max_ms": round(max(samples), 3),
                "physical_plan": plan,
                "plan_outline": plan_outline(plan) if plan else None,
            }
            rows.append(row)
            print(f"  {case.name:<24} median {row['median_ms']:>10.2f} ms", flush=True)

    sort_row = next(r for r in rows if r["name"] == "sort")
    for r in rows:
        r["ratio_to_sort"] = round(r["median_ms"] / sort_row["median_ms"], 4)
    swept = [(r["k"], r["samples_ms"]) for r in rows if r["name"].startswith("sweep_")]
    return {
        "engine": engine,
        "input_partitions": partitions,
        "results": rows,
        "crossover": crossover(sort_row["samples_ms"], swept) if swept else None,
    }


def print_topk_layout(layout: dict) -> None:
    engine = layout["engine"]
    print("\n" + "=" * 100)
    print(
        f"Sorted slices: {engine['target_partitions']} target partitions, "
        f"batch size {engine['batch_size']}"
    )
    print("-" * 100)
    print(f"{'Case':<24} {'K':>9} {'Median ms':>10} {'Min ms':>10} {'Max ms':>10} {'/ sort':>7}  Plan")
    print("-" * 100)
    for r in layout["results"]:
        k = "" if r["k"] is None else f"{r['k']:,}"
        print(
            f"{r['name']:<24} {k:>9} {r['median_ms']:>10.2f} {r['min_ms']:>10.2f} "
            f"{r['max_ms']:>10.2f} {r['ratio_to_sort']:>7.3f}  {r['plan_outline'] or '(count)'}"
        )
    if layout["crossover"]:
        print("-" * 100)
        print(f"Crossover: {layout['crossover']['summary']}")


def run_topk_suite(args: argparse.Namespace) -> dict:
    """The sorted-slice suite of #580 at each layout, saved to ``args.output``."""
    print(f"Generating {args.rows:,} random Int64 keys (seed {args.seed})...")
    data = topk_input(args.rows, args.seed)
    # An explicit count, even an invalid one, replaces the default layouts:
    # pinned_engine rejects a count below 1 instead of sweeping both.
    layouts = list(TOPK_PARTITIONS) if args.target_partitions is None else [args.target_partitions]
    runs = [
        run_topk_layout(
            data,
            target_partitions=p,
            batch_size=args.batch_size,
            sweep=args.sweep,
            warmup=1,
            iterations=args.iterations,
        )
        for p in layouts
    ]
    for layout in runs:
        print_topk_layout(layout)
    report = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "host": collect_host_info(),
        "input": {
            "rows": args.rows,
            "seed": args.seed,
            "column": TOPK_KEY,
            "type": "int64",
            "chunks": data[TOPK_KEY].num_chunks,
        },
        "warmup": 1,
        "iterations": args.iterations,
        "sweep_offset": TOPK_SWEEP_OFFSET if args.sweep else None,
        "layouts": runs,
    }
    with open(args.output, "w") as f:
        json.dump(report, f, indent=2)
    print(f"\nResults saved to {args.output}")
    return report


DEFAULT_OUTPUT = Path(__file__).parent / "results.json"


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """The command line's options. ``argv`` defaults to the command line's arguments."""
    defaults = current_engine_config()
    parser = argparse.ArgumentParser(description="SeqFrame core benchmarks")
    parser.add_argument(
        "--target-partitions",
        type=int,
        help="pin the engine's partition count "
        f"(default: the CPU count, {defaults['default_target_partitions']}; "
        f"the topk suite runs at {' and '.join(map(str, TOPK_PARTITIONS))})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        help=f"pin the engine's batch size (default: {defaults['default_batch_size']})",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="where to write the results JSON (default: benchmarks/results.json, "
        "or benchmarks/results_topk.json for the topk suite)",
    )
    parser.add_argument(
        "--suite",
        choices=("core", "topk"),
        default="core",
        help="core: the operator, I/O and end-to-end cases (default); topk: "
        "sorted tail, head and slices of seeded random Int64 keys against the "
        "full sort (#580)",
    )
    topk = parser.add_argument_group("topk suite")
    topk.add_argument(
        "--sweep",
        action="store_true",
        help="also sweep slice(10, K - 10) from small K through nearly every "
        "row and report where it crosses the full sort (slow)",
    )
    topk.add_argument(
        "--rows",
        type=int,
        help=f"rows of the input (default: {TOPK_ROWS:,})",
    )
    topk.add_argument(
        "--seed",
        type=int,
        help=f"seed of the random keys (default: {TOPK_SEED})",
    )
    topk.add_argument(
        "--iterations",
        type=int,
        help=f"timed runs of each case, after one warmup (default: {TOPK_ITERATIONS})",
    )
    args = parser.parse_args(argv)
    # The value-taking topk options default to None, so that a flag given at
    # its default value is still seen as given; their defaults are applied
    # only after this check.
    topk_options = (
        ("--rows", "rows", TOPK_ROWS),
        ("--seed", "seed", TOPK_SEED),
        ("--iterations", "iterations", TOPK_ITERATIONS),
    )
    if args.suite == "core":
        given = (["--sweep"] if args.sweep else []) + [
            flag for flag, dest, _ in topk_options if getattr(args, dest) is not None
        ]
        if given:
            parser.error(f"{', '.join(given)} only apply to --suite topk")
    for _, dest, default in topk_options:
        if getattr(args, dest) is None:
            setattr(args, dest, default)
    layout_options = (
        ("--target-partitions", args.target_partitions),
        ("--batch-size", args.batch_size),
    )
    for flag, value in layout_options:
        if value is not None and value < 1:
            parser.error(f"{flag} must be at least 1")
    if args.iterations < 1:
        parser.error("--iterations must be at least 1")
    if args.rows < 100:
        parser.error("--rows must be at least 100")
    if args.output is None:
        args.output = DEFAULT_TOPK_OUTPUT if args.suite == "topk" else DEFAULT_OUTPUT
    return args


def main(argv: Sequence[str] | None = None) -> None:
    """Run all benchmarks. ``argv`` defaults to the command line's arguments."""
    args = parse_args(argv)
    if args.suite == "topk":
        print("SeqFrame sorted-slice benchmarks (#580)")
        print("=" * 70)
        run_topk_suite(args)
        return

    print("SeqFrame Performance Benchmarks")
    print("=" * 70)

    with (
        pinned_engine(target_partitions=args.target_partitions, batch_size=args.batch_size) as engine,
        tempfile.TemporaryDirectory() as temp_dir,
    ):
        print(f"Engine: {engine['target_partitions']} partitions, batch size {engine['batch_size']}")
        bench = Benchmarks(temp_dir)
        run_suite(bench, small=10_000, medium=100_000, large=1_000_000)

        # Print results
        print_results(bench.results)

        # Save results
        save_results(bench.results, str(args.output))


if __name__ == "__main__":
    main()
