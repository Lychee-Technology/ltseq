#!/usr/bin/env python3
"""
Data preparation script for the ClickBench benchmark.

Downloads the ClickBench hits.parquet dataset and creates a pre-sorted version
optimized for SeqFrame's ordered operations.

Usage:
    uv run --group bench python benchmarks/prepare_data.py \
        [--skip-download] [--sample-only] [--mem-limit SIZE]

    ``--mem-limit`` (e.g. ``8GB``) overrides the auto-detected DuckDB
    ``memory_limit``; by default the sort is capped at 60% of the detected
    cgroup/host memory ceiling and spills to ``benchmarks/data/.duckdb_spill``
    so it does not get OOM-killed on the ~14GB dataset.

The sample is the first 1M rows in the order bench_vs.py declares with
``assume_sorted`` (``SORT_KEYS``), and is checked for order breaks with
``verify_parquet_order.py`` before it is installed.

Requirements:
    duckdb (in the optional ``bench`` dependency group; activate it with
    ``uv run --group bench`` so it is synced into the venv) and pyarrow.
"""

import os
import sys
import time
import argparse

DATA_DIR = os.path.join(os.path.dirname(__file__), "data")
HITS_URL = "https://datasets.clickhouse.com/hits_compatible/hits.parquet"
HITS_RAW = os.path.join(DATA_DIR, "hits.parquet")
HITS_SORTED = os.path.join(DATA_DIR, "hits_sorted.parquet")
HITS_SAMPLE = os.path.join(DATA_DIR, "hits_sample.parquet")
SAMPLE_ROWS = 1_000_000

# The order both data files are written in, and the order bench_vs.py declares
# with ``assume_sorted("userid", "eventtime", "watchid")``. SeqFrame trusts that
# declaration without checking it, so a file that breaks it gives wrong
# results rather than an error.
SORT_KEYS = ("userid", "eventtime", "watchid")
ORDER_BY = ", ".join(SORT_KEYS)


def _memory_ceiling_bytes():
    """Best-effort detection of the memory ceiling this process runs under.

    Inside a container DuckDB's default ``memory_limit`` is 80% of the *host*
    RAM, which ignores the cgroup limit and gets the process OOM-killed mid-sort.
    Prefer the cgroup limit (v2 then v1) and fall back to physical RAM.
    """
    candidates = []
    # cgroup v2
    try:
        with open("/sys/fs/cgroup/memory.max") as f:
            v = f.read().strip()
        if v != "max":
            candidates.append(int(v))
    except (OSError, ValueError):
        pass
    # cgroup v1
    try:
        with open("/sys/fs/cgroup/memory/memory.limit_in_bytes") as f:
            v = int(f.read().strip())
        if v < (1 << 62):  # v1 uses a ~2^63 sentinel when unlimited
            candidates.append(v)
    except (OSError, ValueError):
        pass
    # physical RAM
    try:
        candidates.append(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"))
    except (OSError, ValueError, AttributeError):
        pass
    return min(candidates) if candidates else None


def _auto_memory_limit_mb(ceiling_bytes):
    """Pick a DuckDB ``memory_limit`` (MiB) that stays safely below *ceiling*.

    We target 60% of the detected ceiling so DuckDB spills to disk with headroom
    for its own bookkeeping, the Python process, and filesystem buffers. 60% is
    always strictly below the ceiling, so the cap can never itself reintroduce
    the OOM it exists to prevent.

    An earlier version lifted small values to a 256 MiB floor, but that defeated
    the 60% budget on mid-size boxes: a 300 MiB cgroup was handed 256 MiB (85%),
    and a 257 MiB cgroup was left with ~1 MiB of headroom for everything else —
    exactly the OOM this cap guards against. When 60% is too tight for a given
    box, use ``--mem-limit`` to tune it explicitly.
    """
    return max(1, int(ceiling_bytes * 0.6 / (1024**2)))


def _connect_duckdb(mem_limit=None):
    """Open a DuckDB connection tuned for out-of-core work on this box.

    A bare ``duckdb.connect()`` is an in-memory database with no spill directory,
    so a large ``ORDER BY`` tries to sort 14GB entirely in RAM and gets
    OOM-killed. We (1) point ``temp_directory`` at the big data volume so the
    sort can spill, (2) cap ``memory_limit`` below the cgroup/host ceiling so
    DuckDB starts spilling instead of exceeding the container limit, and
    (3) drop ``preserve_insertion_order`` (irrelevant once we impose ORDER BY)
    to cut peak memory.

    ``mem_limit`` (e.g. ``"8GB"``, from ``--mem-limit``) overrides the
    auto-detected cap when the cgroup ceiling can't be read or needs tuning.
    """
    import duckdb

    spill_dir = os.path.join(DATA_DIR, ".duckdb_spill")
    os.makedirs(spill_dir, exist_ok=True)
    config = {
        "preserve_insertion_order": "false",
        "temp_directory": spill_dir,
    }
    if mem_limit:
        config["memory_limit"] = mem_limit
        print(f"  DuckDB memory_limit={mem_limit} (override), spilling to {spill_dir}")
    else:
        ceiling = _memory_ceiling_bytes()
        if ceiling:
            limit_mb = _auto_memory_limit_mb(ceiling)
            config["memory_limit"] = f"{limit_mb}MB"
            print(f"  DuckDB memory_limit={limit_mb}MB, spilling to {spill_dir}")
    return duckdb.connect(config=config)


def _lowercase_projection(con, source):
    """Build a ``SELECT`` column list that renames every column to lowercase.

    The raw ClickBench parquet uses PascalCase names (``URL``, ``UserID``,
    ``EventTime``, ``WatchID``); both ``bench_vs.py`` and SeqFrame's schema lookups
    (DataFusion is case-sensitive) require lowercase.  ``sort_data`` applies this
    rename, and any sample taken from the raw file must apply it too — otherwise
    a fallback-to-raw sample keeps PascalCase and every SeqFrame round fails with
    "Column 'url' not found".  Re-applying it to an already-lowercase source
    (``hits_sorted.parquet``) is a harmless no-op.
    """
    cols = con.execute(f"DESCRIBE SELECT * FROM '{source}'").fetchall()
    return ", ".join(f'"{col[0]}" as {col[0].lower()}' for col in cols)


def _has_lowercase_columns(path):
    """Return True if every column name in *path* is already lowercase.

    A sample generated before the lowercase fix keeps the raw ClickBench
    PascalCase names (``URL``, ``UserID``, …) and fails every SeqFrame round.
    ``create_sample`` uses this to regenerate such a stale sample in place
    instead of requiring a manual delete, so the fix is self-healing on the
    next data-prep run. Unreadable → treated as not-lowercase so the caller
    regenerates rather than trusting a suspect file.
    """
    import pyarrow.parquet as pq

    try:
        names = pq.read_schema(path).names
    except Exception:
        return False
    return bool(names) and all(name == name.lower() for name in names)


def _is_complete_parquet(path):
    """Return True if *path* looks like a fully-written parquet file.

    A parquet file both begins and ends with the 4-byte magic ``PAR1``; the
    trailing magic is written last, so its presence means the writer ran to
    completion. An interrupted DuckDB ``COPY ... TO`` (Ctrl-C, OOM, disk full)
    leaves a truncated or empty file at the destination path. Callers use this
    to regenerate such a file instead of skipping past it and failing later
    with "too small to be a Parquet file".
    """
    try:
        size = os.path.getsize(path)
    except OSError:
        return False
    if size < 8:
        return False
    with open(path, "rb") as f:
        if f.read(4) != b"PAR1":
            return False
        f.seek(-4, os.SEEK_END)
        return f.read(4) == b"PAR1"


def _atomic_copy_parquet(con, select_sql, dest, what, params=None, validate=None):
    """Run ``COPY (select_sql) TO dest`` with crash-safe temp handling.

    Writes to ``dest + '.tmp'`` and atomically renames on success. Two failure
    modes are handled explicitly (review findings P1/P2):

    * A prior run killed by SIGKILL (OOM) cannot run its own validation, so it
      leaves a stale ``.tmp``. We *report that file's size before discarding it*
      rather than silently deleting the primary evidence of the interrupted run.
    * If the writer is killed mid-``COPY`` in this process DuckDB may return
      without raising; we detect a 0-byte/incomplete ``.tmp``, capture its size
      into the error message *before* removing it, and never rename an empty
      file into place. Any failure (including from validation or ``os.replace``)
      removes the ``.tmp`` so it cannot poison a later run.

    ``params`` are bound to ``$name`` placeholders in *select_sql*.
    ``validate``, when given, is called with the complete ``.tmp`` path before
    the rename and raises to reject the file, which is then removed like any
    other failure.
    """
    tmp = dest + ".tmp"
    if os.path.exists(tmp):
        stale = os.path.getsize(tmp)
        print(
            f"  found leftover {os.path.basename(tmp)} ({stale} bytes) from a "
            "prior interrupted/OOM-killed run; discarding and regenerating"
        )
        try:
            os.remove(tmp)
        except OSError:
            pass
    try:
        copy_sql = f"COPY ({select_sql}) TO '{tmp}' (FORMAT 'parquet')"
        if params:
            con.execute(copy_sql, params)
        else:
            con.execute(copy_sql)
        if not _is_complete_parquet(tmp):
            size = os.path.getsize(tmp) if os.path.exists(tmp) else 0
            raise RuntimeError(
                f"{what} produced an incomplete parquet at {tmp} ({size} bytes). "
                "The DuckDB process was likely OOM-killed. Check "
                "`dmesg | grep -i 'killed process'` and lower --mem-limit or free "
                "disk on the spill volume."
            )
        if validate is not None:
            validate(tmp)
        os.replace(tmp, dest)
    except BaseException:
        # Includes KeyboardInterrupt: never leave a half-written tmp behind.
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
        raise


def download_data():
    """Download the ClickBench hits.parquet (~14GB)."""
    if os.path.exists(HITS_RAW):
        size_gb = os.path.getsize(HITS_RAW) / (1024**3)
        if size_gb > 13:
            print(
                f"  hits.parquet already exists ({size_gb:.1f} GB), skipping download"
            )
            return
        else:
            print(
                f"  hits.parquet exists but is only {size_gb:.1f} GB (expected ~14 GB)"
            )
            print("  Resuming download...")

    print(f"  Downloading hits.parquet from {HITS_URL}")
    print("  This is ~14GB and may take a while...")
    import subprocess

    os.makedirs(DATA_DIR, exist_ok=True)
    # Use curl with retries for large download (CDN doesn't support resume)
    subprocess.run(
        [
            "curl",
            "-L",
            "--retry",
            "10",
            "--retry-delay",
            "5",
            "--retry-max-time",
            "7200",
            "-o",
            HITS_RAW,
            HITS_URL,
        ],
        check=True,
    )
    size_gb = os.path.getsize(HITS_RAW) / (1024**3)
    print(f"  Downloaded: {size_gb:.1f} GB")


def sort_data(mem_limit=None):
    """Pre-sort the dataset by (userid, eventtime, watchid) using DuckDB.

    Sort key is (userid, eventtime, watchid).  watchid is used as a tiebreaker
    for the ~5M rows that share the same (userid, eventtime).  This makes the
    sort order fully deterministic and matches the physical row order that
    SeqFrame's parallel pattern matcher relies on (via assume_sorted).

    The DuckDB funnel query uses ORDER BY eventtime, watchid to match this
    ordering, ensuring both engines produce identical results.
    """
    if os.path.exists(HITS_SORTED):
        if _is_complete_parquet(HITS_SORTED):
            size_gb = os.path.getsize(HITS_SORTED) / (1024**3)
            print(
                f"  hits_sorted.parquet already exists ({size_gb:.1f} GB), skipping sort"
            )
            return
        print(
            "  hits_sorted.parquet exists but is incomplete/corrupt "
            "(likely an interrupted sort); regenerating..."
        )
        os.remove(HITS_SORTED)

    print(
        "  Sorting hits.parquet by (userid, eventtime, watchid) with lowercase columns..."
    )
    t0 = time.perf_counter()
    con = _connect_duckdb(mem_limit)
    select_str = _lowercase_projection(con, HITS_RAW)
    select_sql = (
        f"SELECT {select_str} FROM '{HITS_RAW}' ORDER BY {ORDER_BY}"
    )
    _atomic_copy_parquet(con, select_sql, HITS_SORTED, "Sort")
    elapsed = time.perf_counter() - t0
    size_gb = os.path.getsize(HITS_SORTED) / (1024**3)
    print(f"  Sorted in {elapsed:.1f}s ({size_gb:.1f} GB)")


def _load_order_verifier():
    """Import ``verify_parquet_order.py`` from this directory by path.

    Loading by path works whether this file runs as a script or is loaded by
    path from the tests, where ``benchmarks/`` is not on ``sys.path``.
    """
    import importlib.util

    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "verify_parquet_order.py")
    spec = importlib.util.spec_from_file_location("seqframe_verify_parquet_order", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _sample_order_report(path):
    """Check *path* against ``SORT_KEYS``, inside and across row groups."""
    verifier = _load_order_verifier()
    keys = [verifier.SortKey(name) for name in SORT_KEYS]
    return verifier.check_order(path, keys)


def _is_sorted_sample(path):
    """Return True if *path* is sorted by ``SORT_KEYS`` with no order break.

    A sample written before the sample was sorted has order breaks that make
    the ``assume_sorted`` rounds of ``bench_vs.py`` wrong. ``create_sample``
    uses this to regenerate such a sample in place. A file that cannot be read
    or lacks a key column counts as unsorted, so it is regenerated too.
    """
    try:
        return _sample_order_report(path).passed
    except Exception:
        return False


def _require_sorted_sample(path):
    """Raise unless the sample at *path* is sorted by ``SORT_KEYS``."""
    report = _sample_order_report(path)
    if not report.passed:
        raise RuntimeError(
            f"Sample at {path} is not sorted by ({ORDER_BY}): "
            f"{report.intra_violations} order break(s) inside row groups, "
            f"{report.seam_violations} at row-group seams, "
            f"{len(report.read_errors) + len(report.seam_errors)} unchecked part(s), "
            f"{len(report.missing_keys)} missing key column(s). "
            "It was not installed."
        )


def _sample_cutoff(con, source):
    """Return the ``SAMPLE_ROWS``-th smallest ``SORT_KEYS`` tuple of *source*.

    Ranking only the three key columns is cheap; ranking whole rows is not:
    ``ORDER BY ... LIMIT 1000000`` over every column of the ~17GB sorted file
    was still running after nine minutes on an 8-CPU machine, where this
    query and the filtered copy took under 30 seconds together. Returns None when *source* has fewer rows
    than the sample, or when the cutoff holds a NULL (NULLs sort last, and a
    comparison with NULL selects nothing), so the caller sorts without it.
    """
    row = con.execute(
        f"SELECT {ORDER_BY} FROM '{source}' "
        f"ORDER BY {ORDER_BY} LIMIT 1 OFFSET {SAMPLE_ROWS - 1}"
    ).fetchone()
    if row is None or any(value is None for value in row):
        return None
    return dict(zip(SORT_KEYS, row))


def _at_or_before_cutoff():
    """SQL predicate: the row's ``SORT_KEYS`` tuple is <= the ``$``-bound cutoff.

    The leading ``userid <= $userid`` conjunct is there so DuckDB can skip
    row groups by their statistics; on the sorted file only the first ones
    hold rows that pass.
    """
    first, *_ = SORT_KEYS
    expr = f"{SORT_KEYS[-1]} <= ${SORT_KEYS[-1]}"
    for key in reversed(SORT_KEYS[:-1]):
        expr = f"({key} < ${key} OR ({key} = ${key} AND {expr}))"
    return f"{first} <= ${first} AND {expr}"


def _sample_select_sql(select_str, source, cutoff):
    """The query the sample is copied from: the first rows in benchmark order.

    The ``ORDER BY`` is what makes the sample sorted. Without it ``LIMIT``
    keeps whichever rows DuckDB's parallel scan returns first, in the order it
    returns them: with ``preserve_insertion_order=false`` that is not the
    source file's order, even when the source is ``hits_sorted.parquet``.
    Taking the first rows in key order also keeps every user but the last
    whole. With a *cutoff* (``_sample_cutoff``) only the rows up to it are
    read and sorted; the ``LIMIT`` still drops rows that tie with it.
    """
    where = f"WHERE {_at_or_before_cutoff()} " if cutoff is not None else ""
    return (
        f"SELECT {select_str} FROM '{source}' {where}"
        f"ORDER BY {ORDER_BY} LIMIT {SAMPLE_ROWS}"
    )


def create_sample(mem_limit=None):
    """Create a 1M-row sample, sorted like the full dataset, for quick validation."""
    if os.path.exists(HITS_SAMPLE):
        if not _is_complete_parquet(HITS_SAMPLE):
            print(
                "  hits_sample.parquet exists but is incomplete/corrupt; regenerating..."
            )
            os.remove(HITS_SAMPLE)
        elif not _has_lowercase_columns(HITS_SAMPLE):
            # Pre-fix sample built from the raw PascalCase file: it would fail
            # every SeqFrame round. Regenerate in place so the fix is self-healing.
            print(
                "  hits_sample.parquet exists but has non-lowercase (PascalCase) "
                "columns from a pre-fix run; regenerating..."
            )
            os.remove(HITS_SAMPLE)
        elif not _is_sorted_sample(HITS_SAMPLE):
            # Sample taken without ORDER BY by an earlier version: bench_vs.py
            # declares it sorted, so its ordered rounds would count wrongly.
            print(
                f"  hits_sample.parquet exists but is not sorted by ({ORDER_BY}); "
                "regenerating..."
            )
            os.remove(HITS_SAMPLE)
        else:
            print("  hits_sample.parquet already exists, skipping")
            return

    source = HITS_SORTED if _is_complete_parquet(HITS_SORTED) else HITS_RAW
    print(
        f"  Creating {SAMPLE_ROWS:,}-row sample from {os.path.basename(source)}, "
        f"sorted by ({ORDER_BY})..."
    )
    con = _connect_duckdb(mem_limit)
    # Lowercase the columns so a sample taken from the raw PascalCase file still
    # matches bench_vs.py / SeqFrame's case-sensitive lowercase column names.
    select_str = _lowercase_projection(con, source)
    cutoff = _sample_cutoff(con, source)
    _atomic_copy_parquet(
        con,
        _sample_select_sql(select_str, source, cutoff),
        HITS_SAMPLE,
        "Sample",
        params=cutoff,
        validate=_require_sorted_sample,
    )
    size_mb = os.path.getsize(HITS_SAMPLE) / (1024**2)
    print(f"  Sample created: {size_mb:.1f} MB")


def investigate_urls():
    """Investigate actual URL patterns in the dataset for funnel design."""
    import duckdb

    source = HITS_SAMPLE if os.path.exists(HITS_SAMPLE) else HITS_RAW
    con = duckdb.connect()

    print("\n=== URL Pattern Investigation ===\n")

    print("Top 20 URLs by frequency:")
    result = con.execute(f"""
        SELECT URL, count(*) as cnt
        FROM '{source}'
        GROUP BY URL
        ORDER BY cnt DESC
        LIMIT 20
    """).fetchall()
    for url, cnt in result:
        print(f"  {cnt:>10,}  {url[:120]}")

    print("\nTop 20 URL prefixes (first path segment):")
    result = con.execute(f"""
        SELECT
            CASE
                WHEN strpos(substring(URL, 9), '/') > 0
                THEN substring(URL, 1, 8 + strpos(substring(URL, 9), '/'))
                ELSE URL
            END as prefix,
            count(*) as cnt
        FROM '{source}'
        WHERE URL != ''
        GROUP BY prefix
        ORDER BY cnt DESC
        LIMIT 20
    """).fetchall()
    for prefix, cnt in result:
        print(f"  {cnt:>10,}  {prefix[:120]}")

    print("\nUsers with most distinct URLs (potential funnel candidates):")
    result = con.execute(f"""
        SELECT UserID, count(DISTINCT URL) as n_urls, count(*) as n_events
        FROM '{source}'
        GROUP BY UserID
        ORDER BY n_urls DESC
        LIMIT 10
    """).fetchall()
    for uid, n_urls, n_events in result:
        print(f"  UserID={uid}  distinct_urls={n_urls}  events={n_events}")

    print("\nCommon 2-step URL transitions (same user, consecutive events):")
    result = con.execute(f"""
        WITH seq AS (
            SELECT
                URL as url1,
                LEAD(URL) OVER (PARTITION BY UserID ORDER BY EventTime) as url2,
                UserID
            FROM '{source}'
        )
        SELECT url1, url2, count(*) as cnt
        FROM seq
        WHERE url2 IS NOT NULL AND url1 != url2
        GROUP BY url1, url2
        ORDER BY cnt DESC
        LIMIT 20
    """).fetchall()
    for u1, u2, cnt in result:
        print(f"  {cnt:>8,}  {u1[:60]} -> {u2[:60]}")


def main():
    parser = argparse.ArgumentParser(
        description="Prepare ClickBench data for benchmarking"
    )
    parser.add_argument(
        "--skip-download", action="store_true", help="Skip download step"
    )
    parser.add_argument(
        "--sample-only", action="store_true", help="Only create sample (skip sort)"
    )
    parser.add_argument(
        "--investigate", action="store_true", help="Investigate URL patterns"
    )
    parser.add_argument(
        "--mem-limit",
        default=None,
        metavar="SIZE",
        help=(
            "Override DuckDB memory_limit (e.g. '8GB', '4000MB'). Defaults to "
            "60%% of the detected cgroup/host memory ceiling so the sort spills "
            "to disk instead of getting OOM-killed."
        ),
    )
    args = parser.parse_args()

    os.makedirs(DATA_DIR, exist_ok=True)

    if not args.skip_download:
        print("[1/3] Downloading dataset...")
        download_data()
    else:
        print("[1/3] Skipping download")

    if not args.sample_only:
        print("[2/3] Pre-sorting dataset...")
        sort_data(args.mem_limit)
    else:
        print("[2/3] Skipping sort")

    print("[3/3] Creating sample dataset...")
    create_sample(args.mem_limit)

    if args.investigate:
        investigate_urls()

    print("\nDone! Data files:")
    for f in [HITS_RAW, HITS_SORTED, HITS_SAMPLE]:
        if os.path.exists(f):
            size = os.path.getsize(f) / (1024**2)
            print(f"  {f} ({size:.1f} MB)")
        else:
            print(f"  {f} (not found)")


if __name__ == "__main__":
    main()
