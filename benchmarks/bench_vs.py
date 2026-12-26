#!/usr/bin/env python3
"""
SeqFrame vs DuckDB: ClickBench Benchmark
======================================

Compares SeqFrame and DuckDB on three categories of queries using
the ClickBench hits.parquet dataset (~100M rows):

  Round 1: Basic aggregation (Top URLs by count)
  Round 2: User sessionization (30-min gap detection)
  Round 3: Sequential pattern matching (URL funnel)

This script imports duckdb + psutil, which live in the optional ``bench``
dependency group; run it with ``uv run --group bench`` so they are synced into
the venv (a plain ``uv run`` syncs only the default groups and removes them).

Usage:
    # Full benchmark (requires hits_sorted.parquet)
    uv run --group bench python benchmarks/bench_vs.py

    # Quick validation with sample data
    uv run --group bench python benchmarks/bench_vs.py --sample

    # Specific round only
    uv run --group bench python benchmarks/bench_vs.py --round 2

Requirements:
    duckdb + psutil (in the optional ``bench`` group; activate with
    ``uv run --group bench``)
    maturin develop --release   # Build SeqFrame with optimizations
"""

import argparse
import gc
import json
import os
import platform
import time
from datetime import datetime

import duckdb
import psutil

from seqframe import SeqFrame


def make_validation(status, detail, duckdb_result, seqframe_result, **extra):
    """Build machine-readable validation metadata for a benchmark round."""
    validation = {
        "status": status,
        "detail": detail,
        "duckdb_result": duckdb_result,
        "seqframe_result": seqframe_result,
    }
    validation.update(extra)
    return validation


def make_round_result(round_id, round_name):
    """Create a round result envelope that later gains metrics and validation."""
    return {
        "round_id": round_id,
        "round_name": round_name,
        "benchmark_status": "completed",
    }


def mark_infra_failure(round_result, error):
    """Capture a round-level infrastructure failure without aborting the run."""
    error_text = str(error)
    round_result["benchmark_status"] = "infra_failure"
    round_result["error"] = error_text
    round_result["validation"] = make_validation(
        "infra_failure",
        error_text,
        None,
        None,
        error=error_text,
    )
    return round_result


def summarize_rounds(results):
    """Compute top-level keep/discard inputs from round results."""
    correctness_failures = sum(
        1 for r in results if r.get("validation", {}).get("status") == "fail"
    )
    infra_failures = sum(1 for r in results if r.get("benchmark_status") == "infra_failure")
    completed_rounds = sum(1 for r in results if r.get("benchmark_status") == "completed")
    return {
        "passed": correctness_failures == 0 and infra_failures == 0,
        "correctness_failures": correctness_failures,
        "infra_failures": infra_failures,
        "completed_rounds": completed_rounds,
        "total_rounds": len(results),
    }

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BENCHMARKS_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BENCHMARKS_DIR, "data")
HITS_SORTED = os.path.join(DATA_DIR, "hits_sorted.parquet")
HITS_SAMPLE = os.path.join(DATA_DIR, "hits_sample.parquet")

WARMUP = 1
ITERATIONS = 3

# ---------------------------------------------------------------------------
# URL patterns for funnel (Round 3)
# These should be updated after running prepare_data.py --investigate
# to match actual URL patterns in the ClickBench dataset.
#
# Placeholder patterns based on typical Yandex Metrica URLs:
# ---------------------------------------------------------------------------

# The ClickBench dataset contains Yandex Metrica data with real Russian website URLs.
# These patterns were discovered via prepare_data.py --investigate on the 1M-row sample.
# The liver.ru site has the strongest sequential funnel: users browse city listings
# in a consistent pattern (Saint Petersburg -> craft listings -> Belgorod pages).
# ~1,600 matches per 1M rows = ~160K+ matches on the full 100M dataset.
FUNNEL_PATTERN_1 = "http://liver.ru/saint-peterburg"  # Step 1: Saint Petersburg page
FUNNEL_PATTERN_2 = "http://liver.ru/place_rukodel"  # Step 2: craft/handmade listings
FUNNEL_PATTERN_3 = "http://liver.ru/belgorod"  # Step 3: Belgorod page


# ---------------------------------------------------------------------------
# Measurement infrastructure
# ---------------------------------------------------------------------------


def benchmark(name, func, warmup=WARMUP, iterations=ITERATIONS):
    """Run function with warmup, return timing stats."""
    gc.collect()

    # Warmup
    for _ in range(warmup):
        func()

    gc.collect()
    process = psutil.Process(os.getpid())
    times = []
    peak_mem_delta = 0
    result = None

    for _ in range(iterations):
        gc.collect()
        mem_before = process.memory_info().rss / (1024 * 1024)
        t0 = time.perf_counter()
        result = func()
        t1 = time.perf_counter()
        mem_after = process.memory_info().rss / (1024 * 1024)
        times.append(t1 - t0)
        peak_mem_delta = max(peak_mem_delta, mem_after - mem_before)

    median_time = sorted(times)[len(times) // 2]
    print(
        f"  [{name}] median={median_time:.3f}s "
        f"times=[{', '.join(f'{t:.3f}' for t in times)}] "
        f"mem_delta={peak_mem_delta:.0f}MB"
    )
    return {
        "name": name,
        "median_s": round(median_time, 4),
        "times": [round(t, 4) for t in times],
        "mem_delta_mb": round(peak_mem_delta, 1),
        "result": str(result)[:200],
    }


# ---------------------------------------------------------------------------
# Round 1: Basic Aggregation — Top 10 URLs by count
# ---------------------------------------------------------------------------


def duckdb_top_url(data_file):
    """DuckDB: GROUP BY url, ORDER BY count DESC, LIMIT 10."""
    return duckdb.sql(f"""
        SELECT url, count(*) as cnt
        FROM '{data_file}'
        GROUP BY url
        ORDER BY cnt DESC
        LIMIT 10
    """).fetchall()


def seqframe_top_url(t):
    """SeqFrame: agg by url, sort descending, slice top 10.

    Use Arrow materialization instead of pandas so benchmark validation does not
    depend on an optional pandas install.
    """
    return (
        t.agg(by=lambda r: r.url, cnt=lambda g: g.url.count())
        .sort("cnt", desc=True)
        .slice(0, 10)
        .to_arrow()
        .to_pylist()
    )


# ---------------------------------------------------------------------------
# Round 2: User Sessionization — 30-min gap = new session
# ---------------------------------------------------------------------------


def duckdb_session(data_file):
    """DuckDB: LAG window function + SUM to count session boundaries.

    Uses ORDER BY eventtime (no watchid) to match the physical parquet order,
    which is sorted by (userid, eventtime) only.
    """
    return duckdb.sql(f"""
        WITH Diff AS (
            SELECT userid,
                CASE WHEN eventtime - LAG(eventtime)
                    OVER (PARTITION BY userid ORDER BY eventtime) > 1800
                THEN 1 ELSE 0 END AS is_new
            FROM '{data_file}'
        )
        SELECT sum(is_new) + count(DISTINCT userid) as total_sessions
        FROM Diff
    """).fetchone()[0]


def seqframe_session(t_sorted):
    """SeqFrame: group_ordered on user/time boundary, count groups via first()."""

    def cond(r):
        return (r.userid != r.userid.shift(1)) | (
            r.eventtime - r.eventtime.shift(1) > 1800
        )

    grouped = t_sorted.group_ordered(cond)
    # Each group = one session. first() collapses to 1 row per group, count() gives total.
    return grouped.first().count()


def seqframe_session_v2(t_sorted):
    """SeqFrame: derive session boundary flag, then count.

    Uses partition_by="userid" on shift so DataFusion can process each user
    independently. The first row per user gets NULL from shift, and we treat
    NULL as a new session start using is_null OR time gap > 1800.
    This avoids a separate distinct-user count pass.
    """
    t = t_sorted.derive(
        lambda r: {
            "prev_time": r.eventtime.shift(1, partition_by="userid"),
        }
    )
    # First row per user: prev_time is NULL → is_null catches it as new session.
    # Subsequent rows: check if gap > 1800 seconds.
    return t.filter(
        lambda r: (r.prev_time.is_null()) | (r.eventtime - r.prev_time > 1800)
    ).count()


# ---------------------------------------------------------------------------
# Round 3: Sequential Funnel — 3-step URL pattern match
# ---------------------------------------------------------------------------


def duckdb_funnel(data_file, p1, p2, p3):
    """DuckDB: LEAD window function for consecutive URL matching.

    Uses ORDER BY eventtime, watchid to match the physical parquet order.
    hits_sorted.parquet is sorted by (userid, eventtime, watchid): for the
    ~5M rows that share the same (userid, eventtime), watchid is the
    tiebreaker.  Without watchid the ORDER BY is non-deterministic for those
    rows, producing a different count than SeqFrame's physical-order scan.
    """
    return duckdb.sql(f"""
        SELECT count(*)
        FROM (
            SELECT
                url,
                LEAD(url) OVER (PARTITION BY userid ORDER BY eventtime, watchid) as next1,
                LEAD(url, 2) OVER (PARTITION BY userid ORDER BY eventtime, watchid) as next2
            FROM '{data_file}'
        )
        WHERE starts_with(url, '{p1}')
          AND starts_with(next1, '{p2}')
          AND starts_with(next2, '{p3}')
    """).fetchone()[0]


def seqframe_funnel(t_sorted, p1, p2, p3):
    """SeqFrame: streaming pattern matcher for consecutive URL matching.

    Uses search_pattern_count for single-pass evaluation — only collects
    the columns needed for predicate evaluation, never computes LEAD/shift.
    """
    return t_sorted.search_pattern_count(
        lambda r: r.url.s.starts_with(p1),
        lambda r: r.url.s.starts_with(p2),
        lambda r: r.url.s.starts_with(p3),
        partition_by="userid",
    )


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


def print_results_table(results):
    """Print formatted comparison table."""
    print("\n" + "=" * 80)
    print("RESULTS")
    print("=" * 80)

    header = f"{'Round':<25} | {'DuckDB (s)':>11} | {'SeqFrame (s)':>11} | {'Speedup':>8} | {'LOC SQL':>7} | {'LOC Py':>6}"
    print(header)
    print("-" * len(header))

    loc_data = {
        "R1: Top URLs": (6, 5),
        "R2: Sessionization": (10, 4),
        "R3: Funnel": (10, 5),
    }

    for r in results:
        name = r["round_name"]
        duck_t = r.get("duckdb", {}).get("median_s")
        seqframe_t = r.get("seqframe", {}).get("median_s")
        if (
            isinstance(seqframe_t, (int, float))
            and isinstance(duck_t, (int, float))
            and seqframe_t > 0
            and duck_t > 0
        ):
            speedup = duck_t / seqframe_t
            speedup_str = f"{speedup:.1f}x"
            if speedup > 1:
                speedup_str += " LT"
            else:
                speedup_str = f"{1 / speedup:.1f}x DK"
        else:
            speedup_str = "N/A"

        loc_sql, loc_py = loc_data.get(name, (0, 0))
        duck_display = f"{duck_t:>10.3f}s" if isinstance(duck_t, (int, float)) else f"{'n/a':>11}"
        seqframe_display = f"{seqframe_t:>10.3f}s" if isinstance(seqframe_t, (int, float)) else f"{'n/a':>11}"
        print(
            f"{name:<25} | {duck_display} | {seqframe_display} | {speedup_str:>8} | {loc_sql:>7} | {loc_py:>6}"
        )

    print()


def get_system_info():
    """Collect system information for the report."""
    return {
        "platform": platform.platform(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "ram_gb": round(psutil.virtual_memory().total / (1024**3), 1),
        "python_version": platform.python_version(),
    }


def save_results(results, data_file, warmup, iterations):
    """Save results to JSON."""
    summary = summarize_rounds(results)
    output = {
        "timestamp": datetime.now().isoformat(),
        "system": get_system_info(),
        "data_file": data_file,
        "warmup": warmup,
        "iterations": iterations,
        **summary,
        "rounds": results,
    }
    output_path = os.path.join(BENCHMARKS_DIR, "clickbench_results.json")
    with open(output_path, "w") as f:
        json.dump(output, f, indent=2)
    print(f"Results saved to {output_path}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description="SeqFrame vs DuckDB ClickBench Benchmark")
    parser.add_argument(
        "--sample",
        action="store_true",
        help="Use 1M-row sample instead of full dataset",
    )
    parser.add_argument(
        "--round", type=int, choices=[1, 2, 3], help="Run specific round only"
    )
    parser.add_argument(
        "--iterations", type=int, default=ITERATIONS, help="Number of timed iterations"
    )
    parser.add_argument(
        "--warmup", type=int, default=WARMUP, help="Number of warmup iterations"
    )
    parser.add_argument(
        "--data",
        type=str,
        default=None,
        help="Path to parquet file (overrides --sample)",
    )
    args = parser.parse_args()

    warmup = args.warmup
    iterations = args.iterations

    def bench(name, func):
        return benchmark(name, func, warmup=warmup, iterations=iterations)

    # Determine data file
    if args.data:
        data_file = args.data
    elif args.sample:
        data_file = HITS_SAMPLE
    else:
        data_file = HITS_SORTED

    if not os.path.exists(data_file):
        print(f"Error: Data file not found: {data_file}")
        print(
            "Run 'uv run --group bench python benchmarks/prepare_data.py' first "
            "to download and prepare data."
        )
        return 1

    print(f"Data file: {data_file}")
    row_count = duckdb.sql(f"SELECT count(*) FROM '{data_file}'").fetchone()[0]
    print(f"Row count: {row_count:,}")
    print(
        f"System: {platform.processor()} | {os.cpu_count()} cores | "
        f"{psutil.virtual_memory().total / (1024**3):.0f}GB RAM"
    )
    print(f"Config: warmup={warmup}, iterations={iterations}")

    # Pre-load data for SeqFrame
    print("\nLoading data for SeqFrame...")
    t0 = time.perf_counter()
    t_seqframe = SeqFrame.read_parquet(data_file)
    load_time = time.perf_counter() - t0
    print(f"  SeqFrame load time: {load_time:.3f}s")

    print("Sorting for SeqFrame (declaring sort order)...")
    t0 = time.perf_counter()
    # hits_sorted.parquet is sorted by (userid, eventtime, watchid).
    # watchid is the tiebreaker for the ~5M rows with the same (userid, eventtime).
    t_seqframe_sorted = t_seqframe.assume_sorted("userid", "eventtime", "watchid")
    sort_time = time.perf_counter() - t0
    print(f"  SeqFrame assume_sorted time: {sort_time:.3f}s")

    results = []

    # -----------------------------------------------------------------------
    # Round 1: Basic Aggregation
    # -----------------------------------------------------------------------
    if args.round is None or args.round == 1:
        print("\n--- Round 1: Basic Aggregation (Top 10 URLs) ---")
        r1 = make_round_result("r1_top_urls", "R1: Top URLs")
        try:
            duck_r1 = bench("DuckDB", lambda: duckdb_top_url(data_file))
            seqframe_r1 = bench("SeqFrame", lambda: seqframe_top_url(t_seqframe))

            duck_urls = [row[0] for row in duckdb_top_url(data_file)]
            seqframe_urls = [row["url"] for row in seqframe_top_url(t_seqframe)]
            if set(duck_urls) == set(seqframe_urls):
                if duck_urls == seqframe_urls:
                    detail = "same top 10 URLs, same order"
                else:
                    detail = "same top 10 URLs, different tie-breaking order"
                print(f"  Validation: PASS ({detail})")
                validation = make_validation(
                    "pass",
                    detail,
                    duck_urls,
                    seqframe_urls,
                    compared_metric="top_10_urls",
                )
            else:
                detail = "different top 10 URL sets"
                print(f"  Validation: FAIL ({detail})")
                print(f"    DuckDB:  {duck_urls[:3]}...")
                print(f"    SeqFrame:   {seqframe_urls[:3]}...")
                validation = make_validation(
                    "fail",
                    detail,
                    duck_urls,
                    seqframe_urls,
                    compared_metric="top_10_urls",
                )

            r1.update({"duckdb": duck_r1, "seqframe": seqframe_r1, "validation": validation})
        except Exception as e:
            print(f"  Benchmark: INFRA FAILURE ({e})")
            mark_infra_failure(r1, e)

        results.append(r1)

    # -----------------------------------------------------------------------
    # Round 2: User Sessionization
    # -----------------------------------------------------------------------
    if args.round is None or args.round == 2:
        print("\n--- Round 2: User Sessionization (30-min gap) ---")
        r2 = make_round_result("r2_sessionization", "R2: Sessionization")
        try:
            duck_r2 = bench("DuckDB", lambda: duckdb_session(data_file))

            try:
                seqframe_r2 = bench("SeqFrame", lambda: seqframe_session(t_seqframe_sorted))
            except Exception as e:
                print(f"  SeqFrame primary approach failed: {e}")
                print("  Falling back to v2 (derive + filter)...")
                seqframe_r2 = bench("SeqFrame-v2", lambda: seqframe_session_v2(t_seqframe_sorted))

            duck_count = duckdb_session(data_file)
            try:
                seqframe_count = seqframe_session(t_seqframe_sorted)
            except Exception:
                seqframe_count = seqframe_session_v2(t_seqframe_sorted)

            if duck_count == seqframe_count:
                detail = f"both engines returned {duck_count:,} sessions"
                print(f"  Validation: PASS ({detail})")
                validation = make_validation(
                    "pass",
                    detail,
                    duck_count,
                    seqframe_count,
                    compared_metric="session_count",
                )
            else:
                detail = f"DuckDB={duck_count:,}, SeqFrame={seqframe_count:,}"
                print(f"  Validation: FAIL ({detail})")
                validation = make_validation(
                    "fail",
                    detail,
                    duck_count,
                    seqframe_count,
                    compared_metric="session_count",
                )

            r2.update({"duckdb": duck_r2, "seqframe": seqframe_r2, "validation": validation})
        except Exception as e:
            print(f"  Benchmark: INFRA FAILURE ({e})")
            mark_infra_failure(r2, e)

        results.append(r2)

    # -----------------------------------------------------------------------
    # Round 3: Sequential Funnel
    # -----------------------------------------------------------------------
    if args.round is None or args.round == 3:
        print("\n--- Round 3: Sequential Pattern Matching (Funnel) ---")
        print(
            f"  Patterns: '{FUNNEL_PATTERN_1}' -> '{FUNNEL_PATTERN_2}' -> '{FUNNEL_PATTERN_3}'"
        )

        r3 = make_round_result("r3_funnel", "R3: Funnel")
        try:
            duck_r3 = bench(
                "DuckDB",
                lambda: duckdb_funnel(
                    data_file, FUNNEL_PATTERN_1, FUNNEL_PATTERN_2, FUNNEL_PATTERN_3
                ),
            )
            seqframe_r3 = bench(
                "SeqFrame",
                lambda: seqframe_funnel(
                    t_seqframe_sorted, FUNNEL_PATTERN_1, FUNNEL_PATTERN_2, FUNNEL_PATTERN_3
                ),
            )

            duck_funnel = duckdb_funnel(
                data_file, FUNNEL_PATTERN_1, FUNNEL_PATTERN_2, FUNNEL_PATTERN_3
            )
            seqframe_funnel_count = seqframe_funnel(
                t_seqframe_sorted, FUNNEL_PATTERN_1, FUNNEL_PATTERN_2, FUNNEL_PATTERN_3
            )
            if duck_funnel == seqframe_funnel_count:
                detail = f"both engines returned {duck_funnel:,} matches"
                print(f"  Validation: PASS ({detail})")
                validation = make_validation(
                    "pass",
                    detail,
                    duck_funnel,
                    seqframe_funnel_count,
                    compared_metric="funnel_match_count",
                )
            else:
                detail = f"DuckDB={duck_funnel:,}, SeqFrame={seqframe_funnel_count:,}"
                print(f"  Validation: FAIL ({detail})")
                validation = make_validation(
                    "fail",
                    detail,
                    duck_funnel,
                    seqframe_funnel_count,
                    compared_metric="funnel_match_count",
                )

            r3.update({"duckdb": duck_r3, "seqframe": seqframe_r3, "validation": validation})
        except Exception as e:
            print(f"  Benchmark: INFRA FAILURE ({e})")
            mark_infra_failure(r3, e)

        results.append(r3)

    # -----------------------------------------------------------------------
    # Output
    # -----------------------------------------------------------------------
    if results:
        print_results_table(results)
        save_results(results, data_file, warmup, iterations)

    return 0


if __name__ == "__main__":
    exit(main())
