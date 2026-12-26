"""Tests for benchmarks/verify_parquet_order.py (#336).

The seam check between row groups used to compare nothing: it concatenated two
one-row tables and took ``to_batches()[0]``, the first one-row chunk, and its
``num_rows < 2`` guard then skipped the comparison. A file whose row groups
were each sorted but out of order across a seam passed. These tests need only
pyarrow, so they run in CI without the ClickBench data.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


def load_verifier():
    repo_root = Path(__file__).resolve().parents[2]
    path = repo_root / "benchmarks" / "verify_parquet_order.py"
    spec = importlib.util.spec_from_file_location("seqframe_verify_parquet_order", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


vpo = load_verifier()


def write(path, columns, row_group_size):
    pq.write_table(pa.table(columns), path, row_group_size=row_group_size)
    assert pq.ParquetFile(path).metadata.num_row_groups > 1
    return str(path)


def keys(*specs):
    return [vpo.SortKey.parse(s) for s in specs]


def test_seam_break_between_sorted_row_groups_fails(tmp_path, capsys):
    """Row groups [10..19] then [0..9]: each sorted, out of order at the seam."""
    path = write(tmp_path / "f.parquet", {"k": list(range(10, 20)) + list(range(10))}, 10)

    report = vpo.check_order(path, keys("k"))
    assert report.intra_violations == 0
    assert report.seam_violations == 1
    assert not report.passed
    [sample] = report.seam_samples
    assert (sample.row_offset, sample.prev_values, sample.curr_values) == (
        0,
        {"k": 19},
        {"k": 0},
    )

    assert vpo.verify_file(path, keys("k"), 2, 5, False) is False
    out = capsys.readouterr().out
    assert "FAIL" in out and "PASS" not in out


def test_break_inside_row_group_fails(tmp_path):
    # Row groups [0, 1, 2, 3] [5, 4, 6, 7] [8, 9]: the break is inside the second.
    path = write(tmp_path / "f.parquet", {"k": [0, 1, 2, 3, 5, 4, 6, 7, 8, 9]}, 4)

    report = vpo.check_order(path, keys("k"))
    assert (report.intra_violations, report.seam_violations) == (1, 0)
    assert not report.passed


def test_sorted_file_with_several_row_groups_passes(tmp_path, capsys):
    """Compound keys, with the first key tied across several seams."""
    userid = [u for u in range(6) for _ in range(7)]
    eventtime = [t for _ in range(6) for t in (1, 1, 2, 3, 3, 3, 9)]
    watchid = list(range(42))
    path = write(
        tmp_path / "f.parquet",
        {"userid": userid, "eventtime": eventtime, "watchid": watchid},
        5,
    )

    report = vpo.check_order(path, keys("userid", "eventtime", "watchid"), workers=4)
    assert report.passed
    assert report.violations == 0

    assert vpo.verify_file(path, keys("userid", "eventtime", "watchid"), 4, 5, False)
    assert "PASS" in capsys.readouterr().out


def test_seam_break_on_a_later_key_fails(tmp_path):
    """The seam compares every key: (1, 5) then (1, 3) is out of order."""
    path = write(
        tmp_path / "f.parquet",
        {"a": [0, 0, 1, 1, 1, 2], "b": [1, 2, 4, 5, 3, 0]},
        4,
    )
    report = vpo.check_order(path, keys("a", "b"))
    assert (report.intra_violations, report.seam_violations) == (0, 1)


def test_descending_key_seam(tmp_path):
    ok = write(tmp_path / "ok.parquet", {"k": list(range(20, 0, -1))}, 6)
    assert vpo.check_order(ok, keys("k:desc")).passed

    bad = write(tmp_path / "bad.parquet", {"k": [3, 2, 1, 9, 8, 7]}, 3)
    report = vpo.check_order(bad, keys("k:desc"))
    assert (report.intra_violations, report.seam_violations) == (0, 1)


def test_every_seam_break_is_counted_not_only_the_samples(tmp_path):
    """Eight row groups in reverse order: 7 broken seams, 5 samples shown."""
    values = [v for rg in reversed(range(8)) for v in range(rg * 3, rg * 3 + 3)]
    path = write(tmp_path / "f.parquet", {"k": values}, 3)

    report = vpo.check_order(path, keys("k"), max_samples=5)
    assert report.seam_violations == 7
    assert len(report.seam_samples) == 5
    assert report.intra_violations == 0


def one_row(value):
    return pa.record_batch({"k": pa.array([value])})


def rg(idx, first=None, last=None, error=None):
    return vpo.RgResult(
        rg_idx=idx,
        violation_count=0,
        first_row=None if first is None else one_row(first),
        last_row=None if last is None else one_row(last),
        error=error,
    )


def test_seam_is_checked_across_an_empty_row_group():
    result = vpo.check_cross_rg_seams(
        [rg(0, 0, 9), rg(1), rg(2, 5, 7)], keys("k"), max_samples=5
    )
    assert result.violation_count == 1
    assert result.samples[0].row_offset == 0  # the seam after RG 0


def test_no_seam_is_compared_across_an_unreadable_row_group():
    result = vpo.check_cross_rg_seams(
        [rg(0, 0, 9), rg(1, error="boom"), rg(2, 5, 7)], keys("k"), max_samples=5
    )
    assert (result.violation_count, result.errors) == (0, [])


def test_seam_that_cannot_be_compared_fails_instead_of_passing():
    first = vpo.RgResult(
        rg_idx=1,
        violation_count=0,
        first_row=pa.record_batch({"k": pa.array(["x"])}),
        last_row=pa.record_batch({"k": pa.array(["x"])}),
    )
    result = vpo.check_cross_rg_seams([rg(0, 0, 9), first], keys("k"), max_samples=5)
    assert result.violation_count == 0
    assert len(result.errors) == 1

    report = vpo.OrderReport(
        intra_violations=0,
        intra_samples=[],
        seam_violations=0,
        seam_samples=[],
        read_errors=[],
        seam_errors=result.errors,
    )
    assert not report.passed


def test_parallel_workers_read_every_row_group(tmp_path):
    """Many small row groups read by several threads: none fails to read."""
    path = write(tmp_path / "f.parquet", {"k": list(range(4_000))}, 10)
    for _ in range(5):
        report = vpo.check_order(path, keys("k"), workers=8)
        assert report.read_errors == []
        assert report.passed


def test_cli_exit_status(tmp_path, monkeypatch):
    bad = write(tmp_path / "bad.parquet", {"k": list(range(10, 20)) + list(range(10))}, 10)
    good = write(tmp_path / "good.parquet", {"k": list(range(20))}, 10)

    monkeypatch.setattr(sys, "argv", ["verify_parquet_order.py", good, "k"])
    assert vpo.main() == 0
    monkeypatch.setattr(sys, "argv", ["verify_parquet_order.py", bad, "k"])
    assert vpo.main() == 1


@pytest.mark.parametrize("n_rows", [0, 1])
def test_file_too_small_to_break_passes(tmp_path, n_rows):
    path = tmp_path / "f.parquet"
    pq.write_table(pa.table({"k": pa.array(list(range(n_rows)), pa.int64())}), path)
    assert vpo.check_order(str(path), keys("k")).passed


# --- NULLs in compound keys (R1-F1) -----------------------------------------
#
# Each key's comparison is resolved before the keys are combined. Arrow's
# ``or_`` propagated the NULL of a later key's comparison, so (2, NULL, 0)
# followed by (1, 0, 0) gave NULL instead of a violation although the first
# key already decided it. NULLs sort last, ASC and DESC, as in DuckDB.

KEYS3 = ("a", "b", "c")


def nullable_columns(rows):
    return {
        name: pa.array([row[i] for row in rows], pa.int64())
        for i, name in enumerate(KEYS3)
    }


def test_null_in_later_key_does_not_hide_break_inside_row_group(tmp_path):
    path = tmp_path / "f.parquet"
    pq.write_table(pa.table(nullable_columns([(2, None, 0), (1, 0, 0)])), path)

    report = vpo.check_order(str(path), keys(*KEYS3))
    assert (report.intra_violations, report.seam_violations) == (1, 0)
    assert not report.passed


def test_null_in_later_key_does_not_hide_break_at_seam(tmp_path):
    rows = [(0, 0, 0), (2, None, 0), (1, 0, 0), (1, 1, 1)]
    path = write(tmp_path / "f.parquet", nullable_columns(rows), 2)

    report = vpo.check_order(str(path), keys(*KEYS3))
    assert (report.intra_violations, report.seam_violations) == (0, 1)
    assert not report.passed


def test_null_in_current_later_key_does_not_hide_break(tmp_path):
    """The NULL on the violating row's side of a later key."""
    path = tmp_path / "f.parquet"
    pq.write_table(pa.table(nullable_columns([(2, 0, 0), (1, None, None)])), path)
    assert vpo.check_order(str(path), keys(*KEYS3)).intra_violations == 1


# Each direction's order as DuckDB's ORDER BY writes it: NULLs last.
NULLS_LAST = {"asc": [1, 2, 3, None, None], "desc": [3, 2, 1, None, None]}


@pytest.mark.parametrize("direction", ["asc", "desc"])
def test_nulls_sort_last_in_both_directions(tmp_path, direction):
    ordered = NULLS_LAST[direction]
    good = tmp_path / "good.parquet"
    pq.write_table(pa.table({"k": pa.array(ordered, pa.int64())}), good, row_group_size=2)
    assert vpo.check_order(str(good), keys(f"k:{direction}")).passed

    # A value after a NULL breaks the order, at a seam and inside a row group.
    nulls_first = [None, None] + ordered[:-2]
    bad = tmp_path / "bad.parquet"
    pq.write_table(pa.table({"k": pa.array(nulls_first, pa.int64())}), bad, row_group_size=2)
    report = vpo.check_order(str(bad), keys(f"k:{direction}"))
    assert (report.intra_violations, report.seam_violations) == (0, 1)

    pq.write_table(pa.table({"k": pa.array(nulls_first, pa.int64())}), bad)
    assert vpo.check_order(str(bad), keys(f"k:{direction}")).intra_violations == 1


@pytest.mark.parametrize("direction", ["asc", "desc"])
def test_nulls_last_is_duckdbs_order(direction):
    duckdb = pytest.importorskip("duckdb")
    got = duckdb.sql(
        f"SELECT k FROM (VALUES (3), (NULL), (1), (2), (NULL)) t(k) ORDER BY k {direction}"
    ).fetchall()
    assert [k for (k,) in got] == NULLS_LAST[direction]


def test_nulls_tie_so_the_next_key_decides(tmp_path):
    ok = [(1, None, 0), (1, None, 1), (1, None, 2), (2, 0, 0)]
    path = write(tmp_path / "ok.parquet", nullable_columns(ok), 2)
    assert vpo.check_order(str(path), keys(*KEYS3)).passed

    bad = [(1, None, 0), (1, None, 2), (1, None, 1), (2, 0, 0)]
    path = write(tmp_path / "bad.parquet", nullable_columns(bad), 2)
    report = vpo.check_order(str(path), keys(*KEYS3))
    assert (report.intra_violations, report.seam_violations) == (0, 1)

    path = tmp_path / "bad1.parquet"
    pq.write_table(pa.table(nullable_columns(bad)), path)
    assert vpo.check_order(str(path), keys(*KEYS3)).intra_violations == 1


# --- Missing key columns (R1-F2) --------------------------------------------


@pytest.mark.parametrize("n_rows", [0, 1, 3])
def test_file_missing_a_key_column_fails(tmp_path, capsys, n_rows):
    path = tmp_path / "f.parquet"
    pq.write_table(pa.table({"userid": pa.array(list(range(n_rows)), pa.int64())}), path)

    report = vpo.check_order(str(path), keys("userid", "eventtime", "watchid"))
    assert report.missing_keys == ["eventtime", "watchid"]
    assert not report.passed

    assert vpo.verify_file(str(path), keys("userid", "eventtime"), 1, 5, False) is False
    out = capsys.readouterr().out
    assert "eventtime" in out and "PASS" not in out
