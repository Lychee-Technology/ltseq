#!/usr/bin/env python3
"""
verify_parquet_order.py — Verify that a Parquet file is sorted by specified columns.

Supports compound sort keys (multiple columns), ASC/DESC per column, and
produces a clear PASS/FAIL report with violation samples.

Algorithm
---------
Two-phase vectorized scan using PyArrow:

  Phase 1 — Intra-RG:  For each row group, compare col[1:] vs col[:-1]
             using Arrow compute kernels (no Python loop over rows).
             Row groups are processed in parallel (ThreadPoolExecutor).

  Phase 2 — Cross-RG seam:  Compare the last row of each row group against
             the first row of the next non-empty one, sequentially (at
             most N-1 comparisons for N row groups).  A seam that cannot
             be compared fails the check instead of being skipped.

Compound lexicographic violation condition for keys (k0, k1, ..., kn):

    violation = (k0[i] ⊳ k0[i-1])
              | (k0[i] == k0[i-1]  &  k1[i] ⊳ k1[i-1])
              | (k0[i] == k0[i-1]  &  k1[i] == k1[i-1]  &  k2[i] ⊳ k2[i-1])
              | ...

where ⊳ means < for ASC columns and > for DESC columns.

NULL handling: NULLs sort last for every key, ASC and DESC alike, which is
DuckDB's default (``default_null_order = 'nulls_last'``) and so the order
``prepare_data.py`` writes its files in.  Two NULLs are equal, a NULL after a
value is in order, and a value after a NULL is a violation.  Each per-key
comparison is resolved to True or False before the keys are combined, so a
NULL in a later key never hides a break an earlier key already shows: with
Arrow's plain ``or_``, ``(2, NULL)`` followed by ``(1, 0)`` gave NULL rather
than a violation.

A file that lacks one of the key columns fails the check, whatever its number
of rows.

Usage
-----
    # One or more columns, all ASC (default)
    python benchmarks/verify_parquet_order.py data/hits_sorted.parquet userid eventtime

    # Mixed ASC/DESC
    python benchmarks/verify_parquet_order.py data/hits.parquet userid:asc score:desc

    # Multiple files (glob-friendly)
    python benchmarks/verify_parquet_order.py data/*.parquet userid eventtime watchid

    # Limit parallel workers
    python benchmarks/verify_parquet_order.py --workers 4 data/file.parquet col1 col2

    # Quick metadata-only pre-check (single primary key, no data read)
    python benchmarks/verify_parquet_order.py --metadata-only data/file.parquet userid

    # Show up to 20 violation samples
    python benchmarks/verify_parquet_order.py --samples 20 data/file.parquet userid

Requirements
------------
    pip install pyarrow
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


@dataclass
class SortKey:
    name: str
    asc: bool = True  # True = ASC, False = DESC

    @classmethod
    def parse(cls, spec: str) -> "SortKey":
        """Parse 'col', 'col:asc', or 'col:desc'."""
        if ":" in spec:
            name, direction = spec.rsplit(":", 1)
            direction = direction.strip().lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"Unknown sort direction '{direction}' in '{spec}' — use :asc or :desc"
                )
            return cls(name=name.strip(), asc=(direction == "asc"))
        return cls(name=spec.strip())

    def __str__(self) -> str:
        return f"{self.name} {'ASC' if self.asc else 'DESC'}"


class Violation(NamedTuple):
    row_group: int  # Which RG (or -1 for cross-RG seam)
    row_offset: int  # Row index within the combined batch where violation occurs
    prev_values: dict  # Column values of the previous row
    curr_values: dict  # Column values of the violating row


@dataclass
class RgResult:
    rg_idx: int
    violation_count: int
    samples: list[Violation] = field(default_factory=list)
    last_row: pa.Table | None = None  # 1-row table — last row of this RG
    first_row: pa.Table | None = None  # 1-row table — first row of this RG
    error: str | None = None


# ---------------------------------------------------------------------------
# Core: violation detection on an Arrow RecordBatch
# ---------------------------------------------------------------------------


def _build_violation_mask(
    batch: pa.RecordBatch,
    keys: list[SortKey],
) -> pa.ChunkedArray | pa.Array:
    """
    Return a BooleanArray of length (n-1) where True means row[i+1] violates
    the sort order relative to row[i].

    'batch' must have at least 2 rows and must contain all key columns.
    """
    n = batch.num_rows
    assert n >= 2

    # For each key, build cur = col[1:] and prev = col[:-1]
    cols: dict[str, tuple[pa.Array, pa.Array]] = {}
    for key in keys:
        arr = batch.column(key.name)
        cols[key.name] = (arr.slice(1), arr.slice(0, n - 1))  # (cur, prev)

    # Build violation mask lexicographically
    # violation  = key0_bad
    # eq_prefix  = key0_eq
    # Then for each subsequent key k:
    #   violation |= (eq_prefix & key_k_bad)
    #   eq_prefix &= key_k_eq

    key0 = keys[0]
    violation, eq_prefix = _compare_key(*cols[key0.name], key0.asc)

    for key in keys[1:]:
        bad_k, eq_k = _compare_key(*cols[key.name], key.asc)
        violation = pc.or_(violation, pc.and_(eq_prefix, bad_k))
        eq_prefix = pc.and_(eq_prefix, eq_k)

    return violation


def _compare_key(
    cur: pa.Array, prev: pa.Array, asc: bool
) -> tuple[pa.Array, pa.Array]:
    """Return ``(bad, eq)`` for one key, as BooleanArrays with no NULLs.

    ``bad`` is True where *cur* must not follow *prev*; ``eq`` is True where
    the two tie, so the next key decides.  NULLs sort last in both directions
    (DuckDB's default): NULL ties with NULL, a value after a NULL is bad, and
    a NULL after a value is in order.  Arrow's comparisons return NULL when
    either side is NULL, and a NULL would survive the ``or_``/``and_`` that
    combine the keys, hiding a break an earlier key decided; they are
    resolved here instead.
    """
    cur_null = pc.is_null(cur)
    prev_null = pc.is_null(prev)
    cmp = pc.less(cur, prev) if asc else pc.greater(cur, prev)
    bad = pc.or_(
        pc.fill_null(cmp, False),
        pc.and_(prev_null, pc.invert(cur_null)),
    )
    eq = pc.or_(
        pc.fill_null(pc.equal(cur, prev), False),
        pc.and_(cur_null, prev_null),
    )
    return bad, eq


def _collect_samples(
    violation_mask: pa.Array,
    batch: pa.RecordBatch,
    keys: list[SortKey],
    rg_idx: int,
    max_samples: int,
) -> list[Violation]:
    """Extract up to max_samples violation rows as Violation objects."""
    samples: list[Violation] = []
    n = len(violation_mask)
    col_names = [k.name for k in keys]

    for i in range(n):
        if len(samples) >= max_samples:
            break
        val = violation_mask[i]
        if val.is_valid and val.as_py():
            # row i+1 in the batch is the violating row; row i is the predecessor
            prev_row = {c: batch.column(c)[i].as_py() for c in col_names}
            curr_row = {c: batch.column(c)[i + 1].as_py() for c in col_names}
            samples.append(
                Violation(
                    row_group=rg_idx,
                    row_offset=i + 1,
                    prev_values=prev_row,
                    curr_values=curr_row,
                )
            )
    return samples


# ---------------------------------------------------------------------------
# Phase 1: Intra-RG check (parallel)
# ---------------------------------------------------------------------------


def _check_row_group(
    parquet_file: pq.ParquetFile,
    rg_idx: int,
    keys: list[SortKey],
    max_samples: int,
) -> RgResult:
    col_names = [k.name for k in keys]
    try:
        batch = parquet_file.read_row_group(rg_idx, columns=col_names)
    except Exception as e:
        return RgResult(rg_idx=rg_idx, violation_count=0, error=str(e))

    n = batch.num_rows
    first_row = batch.slice(0, 1) if n > 0 else None
    last_row = batch.slice(n - 1, 1) if n > 0 else None

    if n < 2:
        return RgResult(
            rg_idx=rg_idx,
            violation_count=0,
            last_row=last_row,
            first_row=first_row,
        )

    violation_mask = _build_violation_mask(batch, keys)
    count = pc.sum(violation_mask).as_py() or 0
    samples = (
        _collect_samples(violation_mask, batch, keys, rg_idx, max_samples)
        if count > 0
        else []
    )

    return RgResult(
        rg_idx=rg_idx,
        violation_count=count,
        samples=samples,
        last_row=last_row,
        first_row=first_row,
    )


def check_intra_rg(
    path: str,
    keys: list[SortKey],
    workers: int,
    max_samples: int,
) -> list[RgResult]:
    """Check all row groups in parallel. Returns results sorted by rg_idx.

    Each worker thread opens the file itself: concurrent ``read_row_group``
    calls on one shared ``ParquetFile`` fail at random ("ReadRangeCache did
    not find matching cache entry"), which reported a sorted file as FAIL, or
    crash the process with a segmentation fault.
    """
    local = threading.local()
    opened: list[pq.ParquetFile] = []
    lock = threading.Lock()

    def check(rg_idx: int) -> RgResult:
        pf = getattr(local, "pf", None)
        if pf is None:
            pf = local.pf = pq.ParquetFile(path)
            with lock:
                opened.append(pf)
        return _check_row_group(pf, rg_idx, keys, max_samples)

    with pq.ParquetFile(path) as pf:
        n_rg = pf.metadata.num_row_groups
    try:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
            results = list(executor.map(check, range(n_rg)))
    finally:
        for pf in opened:
            pf.close()

    return results


# ---------------------------------------------------------------------------
# Phase 2: Cross-RG seam check (sequential, O(N) tiny comparisons)
# ---------------------------------------------------------------------------


@dataclass
class SeamResult:
    violation_count: int = 0
    samples: list[Violation] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def check_cross_rg_seams(
    rg_results: list[RgResult],
    keys: list[SortKey],
    max_samples: int,
) -> SeamResult:
    """
    For each pair of adjacent non-empty row groups, check whether the last row
    of the earlier one is ordered before the first row of the later one.

    Empty row groups are stepped over, so the seam around one is still checked.
    A row group that failed to read (already reported by phase 1) ends the
    chain: no seam is compared across it.  A seam whose two rows cannot be put
    into one batch is recorded as an error rather than skipped, so it cannot
    pass silently.
    """
    result = SeamResult()
    col_names = [k.name for k in keys]

    prev: RgResult | None = None
    for curr in rg_results:
        if curr.error is not None:
            prev = None
            continue
        if curr.first_row is None or curr.last_row is None:
            continue  # empty row group
        if prev is not None:
            pair = _seam_batch(prev.last_row, curr.first_row, col_names)
            if pair is None:
                result.errors.append(
                    f"seam between RG {prev.rg_idx} and RG {curr.rg_idx}: "
                    "key columns have incompatible types"
                )
            else:
                is_violation = _build_violation_mask(pair, keys)[0]
                if is_violation.is_valid and is_violation.as_py():
                    result.violation_count += 1
                    if len(result.samples) < max_samples:
                        result.samples.append(
                            Violation(
                                row_group=-1,  # cross-RG seam
                                row_offset=prev.rg_idx,  # seam after this RG
                                prev_values={
                                    c: pair.column(c)[0].as_py() for c in col_names
                                },
                                curr_values={
                                    c: pair.column(c)[1].as_py() for c in col_names
                                },
                            )
                        )
        prev = curr

    return result


def _seam_batch(
    a: pa.RecordBatch | pa.Table,
    b: pa.RecordBatch | pa.Table,
    col_names: list[str],
) -> pa.RecordBatch | None:
    """Return a two-row batch: *a*'s row, then *b*'s row cast to *a*'s types.

    Concatenating two one-row tables and taking ``to_batches()[0]`` yields the
    first one-row chunk only, which is how the seam check used to compare
    nothing.  Concatenating the arrays column by column gives one contiguous
    two-row batch.  Returns None when a column of *b* cannot be cast.
    """
    def _array(col):
        # read_row_group returns a Table, whose columns are ChunkedArrays.
        return col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col

    try:
        cols = {}
        for c in col_names:
            col_a = _array(a.column(c))
            col_b = _array(b.column(c))
            if col_b.type != col_a.type:
                col_b = col_b.cast(col_a.type)
            cols[c] = pa.concat_arrays([col_a, col_b])
        batch = pa.record_batch(cols)
    except (pa.ArrowException, KeyError):
        return None
    return batch if batch.num_rows == 2 else None


# ---------------------------------------------------------------------------
# Metadata-only fast pre-check (single column, uses Parquet column statistics)
# ---------------------------------------------------------------------------


def check_metadata_only(
    parquet_file: pq.ParquetFile,
    key: SortKey,
) -> tuple[int, list[dict]]:
    """
    Use per-RG column min/max statistics to detect global order violations
    for a single sort key without reading any data.

    Returns (violation_count, samples).

    Limitation: statistics only give per-RG min/max, so this can only detect
    cases where RG[i+1].min < RG[i].max (for ASC). It cannot detect
    intra-RG violations or violations involving equal RG-boundary values.
    Use this as a fast sanity check before the full data scan.
    """
    meta = parquet_file.metadata
    n_rg = meta.num_row_groups
    violations = 0
    samples: list[dict] = []

    # Find column index by name
    col_idx: int | None = None
    rg0 = meta.row_group(0)
    for j in range(rg0.num_columns):
        if rg0.column(j).path_in_schema == key.name:
            col_idx = j
            break

    if col_idx is None:
        raise ValueError(f"Column '{key.name}' not found in Parquet schema")

    prev_max = None
    prev_min = None
    for i in range(n_rg):
        rg = meta.row_group(i)
        stats = rg.column(col_idx).statistics
        if stats is None or not stats.has_min_max:
            continue
        rg_min, rg_max = stats.min, stats.max

        if prev_max is not None:
            if key.asc and rg_min < prev_max:
                violations += 1
                if len(samples) < 5:
                    samples.append(
                        {
                            "rg_prev": i - 1,
                            "rg_curr": i,
                            "prev_max": prev_max,
                            "curr_min": rg_min,
                            "prev_min": prev_min,
                            "curr_max": rg_max,
                        }
                    )
            elif not key.asc and rg_max > prev_min:
                violations += 1
                if len(samples) < 5:
                    samples.append(
                        {
                            "rg_prev": i - 1,
                            "rg_curr": i,
                            "prev_min": prev_min,
                            "curr_max": rg_max,
                        }
                    )

        prev_max = rg_max
        prev_min = rg_min

    return violations, samples


# ---------------------------------------------------------------------------
# Reporting helpers
# ---------------------------------------------------------------------------


def _fmt_values(vals: dict) -> str:
    parts = [f"{k}={repr(v)}" for k, v in vals.items()]
    return "  ".join(parts)


def _print_samples(samples: list[Violation], label: str) -> None:
    print(f"  Sample violations ({label}):")
    for v in samples:
        loc = (
            f"RG {v.row_group} row {v.row_offset}"
            if v.row_group >= 0
            else f"seam after RG {v.row_offset}"
        )
        print(f"    [{loc}]")
        print(f"      prev: {_fmt_values(v.prev_values)}")
        print(f"      curr: {_fmt_values(v.curr_values)}")


# ---------------------------------------------------------------------------
# Main verification entry point
# ---------------------------------------------------------------------------


def verify_file(
    path: str,
    keys: list[SortKey],
    workers: int,
    max_samples: int,
    metadata_only: bool,
) -> bool:
    """
    Verify one Parquet file. Returns True if PASS, False if FAIL.
    Prints a human-readable report to stdout.
    """
    if not os.path.exists(path):
        print(f"ERROR: file not found: {path}")
        return False

    key_str = ", ".join(str(k) for k in keys)
    filename = os.path.basename(path)
    print(f"\nVerifying order [{key_str}] in {filename}")

    pf = pq.ParquetFile(path)
    meta = pf.metadata
    n_rg = meta.num_row_groups
    n_rows = meta.num_rows
    print(f"  Row groups: {n_rg:,} | Rows: {n_rows:,}")

    # ------------------------------------------------------------------
    # Metadata-only path (single key, no data read)
    # ------------------------------------------------------------------
    if metadata_only:
        if len(keys) > 1:
            print(
                "  WARNING: --metadata-only supports only one key; ignoring extra keys"
            )
        t0 = time.perf_counter()
        count, samples = check_metadata_only(pf, keys[0])
        elapsed = time.perf_counter() - t0
        print(
            f"  Metadata-only check (no data read)...  {count} RG-level violations  [{elapsed:.2f}s]"
        )
        if count > 0:
            print(
                f"  FAIL — {count} row group(s) have min/max overlap violating {keys[0]} order"
            )
            for s in samples:
                print(
                    f"    RG {s['rg_prev']} max={s.get('prev_max', s.get('prev_min'))}  "
                    f"RG {s['rg_curr']} min={s.get('curr_min', s.get('curr_max'))}"
                )
            return False
        else:
            print(
                f"  PASS (metadata only — no RG-level violations; run without --metadata-only for full check)"
            )
            return True

    # ------------------------------------------------------------------
    # Full data scan
    # ------------------------------------------------------------------
    report = check_order(path, keys, workers, max_samples)
    if report.missing_keys:
        print(
            "  FAIL — key column(s) not in the file: "
            + ", ".join(report.missing_keys)
        )
        return False

    status_intra = (
        "FAIL" if (report.intra_violations > 0 or report.read_errors) else "OK"
    )
    print(
        f"  Intra-RG check ({workers} workers)...    "
        f"{report.intra_violations:,} violations  [{report.intra_seconds:.2f}s]  "
        f"{status_intra}"
    )
    if report.read_errors:
        print(f"  WARNING: {len(report.read_errors)} row group(s) failed to read:")
        for err in report.read_errors[:3]:
            print(f"    {err}")
    if report.intra_samples:
        _print_samples(report.intra_samples, "intra-RG")

    status_cross = "FAIL" if (report.seam_violations or report.seam_errors) else "OK"
    print(
        f"  Cross-RG seam check...           "
        f"{report.seam_violations:,} violations  [{report.seam_seconds:.2f}s]  "
        f"{status_cross}"
    )
    if report.seam_errors:
        print(f"  WARNING: {len(report.seam_errors)} seam(s) could not be compared:")
        for err in report.seam_errors[:3]:
            print(f"    {err}")
    if report.seam_samples:
        _print_samples(report.seam_samples, "cross-RG seam")

    # ------------------------------------------------------------------
    # Summary
    # ------------------------------------------------------------------
    if report.passed:
        print(f"  PASS — file is sorted by [{key_str}]")
    elif report.violations:
        print(f"  FAIL — {report.violations:,} total violation(s) found")
    else:
        print("  FAIL — part of the file could not be checked")
    return report.passed


@dataclass
class OrderReport:
    """Result of a full order check of one Parquet file."""

    intra_violations: int
    intra_samples: list[Violation]
    seam_violations: int
    seam_samples: list[Violation]
    read_errors: list[str]
    seam_errors: list[str]
    intra_seconds: float = 0.0
    seam_seconds: float = 0.0
    missing_keys: list[str] = field(default_factory=list)

    @property
    def violations(self) -> int:
        """Order breaks found: inside row groups plus at their seams."""
        return self.intra_violations + self.seam_violations

    @property
    def passed(self) -> bool:
        """True only when every key exists and every row and seam was checked
        and none broke."""
        return (
            self.violations == 0
            and not self.read_errors
            and not self.seam_errors
            and not self.missing_keys
        )


def check_order(
    path: str,
    keys: list[SortKey],
    workers: int = 1,
    max_samples: int = 5,
) -> OrderReport:
    """Check that a Parquet file is sorted by *keys*, inside and across row groups.

    Prints nothing; ``verify_file`` is the reporting wrapper.  Other scripts
    (``prepare_data.py``) call this to check a file they wrote.

    Every key must be a column of the file's schema.  A missing one is reported
    in ``missing_keys`` and fails the check before any row is read, so an empty
    or one-row file, which has no pair of rows to compare, cannot pass without
    the columns the order is declared on.
    """
    with pq.ParquetFile(path) as pf:
        columns = set(pf.schema_arrow.names)
    missing = [k.name for k in keys if k.name not in columns]
    if missing:
        return OrderReport(
            intra_violations=0,
            intra_samples=[],
            seam_violations=0,
            seam_samples=[],
            read_errors=[],
            seam_errors=[],
            missing_keys=missing,
        )

    t0 = time.perf_counter()
    rg_results = check_intra_rg(path, keys, workers, max_samples)
    t1 = time.perf_counter()
    seams = check_cross_rg_seams(rg_results, keys, max_samples)
    t2 = time.perf_counter()

    intra_samples: list[Violation] = []
    for r in rg_results:
        intra_samples.extend(r.samples)
    return OrderReport(
        intra_violations=sum(r.violation_count for r in rg_results),
        intra_samples=intra_samples[:max_samples],
        seam_violations=seams.violation_count,
        seam_samples=seams.samples,
        read_errors=[f"RG {r.rg_idx}: {r.error}" for r in rg_results if r.error],
        seam_errors=seams.errors,
        intra_seconds=t1 - t0,
        seam_seconds=t2 - t1,
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify that a Parquet file is sorted by the specified columns.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "files",
        nargs="+",
        metavar="FILE_OR_COL",
        help=(
            "Parquet file(s) followed by column specs.  "
            "Columns are specified as 'col' (ASC) or 'col:asc'/'col:desc'.  "
            "All non-.parquet arguments after the last .parquet file are treated as column specs.  "
            "Example:  data/hits.parquet userid eventtime:asc score:desc"
        ),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=min(8, (os.cpu_count() or 4)),
        metavar="N",
        help="Number of parallel workers for row-group scanning (default: min(8, cpu_count))",
    )
    parser.add_argument(
        "--samples",
        type=int,
        default=5,
        metavar="N",
        help="Maximum number of violation examples to display per file (default: 5)",
    )
    parser.add_argument(
        "--metadata-only",
        action="store_true",
        help=(
            "Fast pre-check using Parquet column statistics (no data read).  "
            "Only supports a single sort key.  Detects RG-level min/max overlaps only."
        ),
    )
    return parser.parse_args()


def split_files_and_keys(args_list: list[str]) -> tuple[list[str], list[SortKey]]:
    """
    Split the positional args into Parquet file paths and column specs.

    Rules:
    - A token ending in '.parquet' (case-insensitive) or that is an existing
      file is treated as a file path.
    - Everything else is treated as a column spec (col or col:asc/col:desc).
    - Files must come before column specs (standard CLI convention).
    """
    files: list[str] = []
    col_specs: list[str] = []
    switched = False  # Once we see the first non-file token, all remaining are cols

    for token in args_list:
        if not switched and (
            token.lower().endswith(".parquet") or os.path.isfile(token)
        ):
            files.append(token)
        else:
            switched = True
            col_specs.append(token)

    if not files:
        raise ValueError("No Parquet file paths provided.")
    if not col_specs:
        raise ValueError(
            "No column specs provided.  Specify at least one column, e.g.: userid  or  userid:asc eventtime:desc"
        )

    keys = [SortKey.parse(s) for s in col_specs]
    return files, keys


def main() -> int:
    args = parse_args()

    try:
        files, keys = split_files_and_keys(args.files)
    except ValueError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2

    all_passed = True
    for path in files:
        passed = verify_file(
            path=path,
            keys=keys,
            workers=args.workers,
            max_samples=args.samples,
            metadata_only=args.metadata_only,
        )
        if not passed:
            all_passed = False

    if len(files) > 1:
        print(f"\nOverall: {'PASS' if all_passed else 'FAIL'} ({len(files)} files)")

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
