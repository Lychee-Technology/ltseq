"""Tests that prepare_data.py writes a sample sorted the way bench_vs.py declares it (#336).

``create_sample`` used to take ``LIMIT 1000000`` with no ``ORDER BY`` on a
DuckDB connection with ``preserve_insertion_order=false``, so the sample had
order breaks; ``bench_vs.py`` then declared it sorted with ``assume_sorted``
and SeqFrame, which trusts the declaration, counted Round 2's sessions wrongly.

The tests that replace DuckDB with a stub need only pyarrow and run in CI,
which does not install the ``bench`` group; the last test drives real DuckDB
and is skipped without it.
"""

from __future__ import annotations

import importlib.util
import itertools
import random
import re
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


def load_prepare_data_module():
    repo_root = Path(__file__).resolve().parents[2]
    path = repo_root / "benchmarks" / "prepare_data.py"
    spec = importlib.util.spec_from_file_location("seqframe_prepare_data", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def rows(userids, eventtimes, watchids):
    return pa.table(
        {
            "url": [f"u{w}" for w in watchids],
            "userid": pa.array(userids, pa.int64()),
            "eventtime": pa.array(eventtimes, pa.int64()),
            "watchid": pa.array(watchids, pa.int64()),
        }
    )


SORTED = rows([1, 1, 1, 2, 2, 3, 3, 3], [5, 5, 6, 1, 2, 0, 0, 9], [1, 2, 3, 4, 5, 6, 7, 8])
# Each row group of 4 is sorted; the seam between them is not (user 3 before user 1).
SEAM_BREAK = rows([2, 2, 3, 3, 1, 1, 1, 3], [1, 2, 0, 0, 5, 5, 6, 9], [4, 5, 6, 7, 1, 2, 3, 8])
# One break inside the first row group (watchid 2 before 1 on the same user and time).
INTRA_BREAK = rows([1, 1, 1, 2, 2, 3, 3, 3], [5, 5, 6, 1, 2, 0, 0, 9], [2, 1, 3, 4, 5, 6, 7, 8])


class StubDuckDB:
    """Stands in for the DuckDB connection.

    Records each statement and its parameters, answers the cutoff query with
    *cutoff*, and writes *table* wherever a ``COPY`` points.
    """

    def __init__(self, table, cutoff=None):
        self.table = table
        self.cutoff = cutoff
        self.calls = []

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        copy = re.search(r"\) TO '([^']+)'", sql)
        if copy:
            pq.write_table(self.table, copy.group(1), row_group_size=4)
        return self

    def fetchone(self):
        return self.cutoff

    @property
    def copies(self):
        return [(sql, params) for sql, params in self.calls if sql.startswith("COPY")]


@pytest.fixture
def prepare_data(tmp_path, monkeypatch):
    module = load_prepare_data_module()
    monkeypatch.setattr(module, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(module, "HITS_RAW", str(tmp_path / "hits.parquet"))
    monkeypatch.setattr(module, "HITS_SORTED", str(tmp_path / "hits_sorted.parquet"))
    monkeypatch.setattr(module, "HITS_SAMPLE", str(tmp_path / "hits_sample.parquet"))
    monkeypatch.setattr(module, "_lowercase_projection", lambda con, source: "*")
    return module


def use_stub(prepare_data, monkeypatch, table, cutoff=None):
    stub = StubDuckDB(table, cutoff)
    monkeypatch.setattr(prepare_data, "_connect_duckdb", lambda mem_limit=None: stub)
    return stub


def test_declared_keys_match_bench_vs():
    """The sample is sorted by the keys bench_vs.py passes to assume_sorted."""
    prepare_data = load_prepare_data_module()
    bench_vs = Path(__file__).resolve().parents[2] / "benchmarks" / "bench_vs.py"
    declared = re.search(r"\.assume_sorted\(([^)]*)\)", bench_vs.read_text())
    assert declared is not None
    assert tuple(re.findall(r'"(\w+)"', declared.group(1))) == prepare_data.SORT_KEYS


def test_sample_query_sorts_before_it_limits(prepare_data, monkeypatch):
    """Without a cutoff (source smaller than the sample) the whole source is sorted."""
    stub = use_stub(prepare_data, monkeypatch, SORTED)

    prepare_data.create_sample()

    cutoff_sql = stub.calls[0][0]
    assert re.search(
        r"ORDER BY userid, eventtime, watchid LIMIT 1 OFFSET 999999$", cutoff_sql
    ), cutoff_sql
    [(sql, params)] = stub.copies
    assert "WHERE" not in sql
    assert re.search(r"ORDER BY userid, eventtime, watchid LIMIT 1000000\)", sql), sql
    assert not params
    assert pq.read_table(prepare_data.HITS_SAMPLE).equals(SORTED)


def test_sample_query_reads_only_rows_up_to_the_cutoff(prepare_data, monkeypatch):
    stub = use_stub(prepare_data, monkeypatch, SORTED, cutoff=(3, 0, 7))

    prepare_data.create_sample()

    [(sql, params)] = stub.copies
    assert params == {"userid": 3, "eventtime": 0, "watchid": 7}
    assert re.search(
        r"WHERE userid <= \$userid AND .* ORDER BY userid, eventtime, watchid "
        r"LIMIT 1000000\)",
        sql,
    ), sql


def test_cutoff_with_a_null_is_not_used(prepare_data, monkeypatch):
    stub = use_stub(prepare_data, monkeypatch, SORTED, cutoff=(3, None, 7))

    prepare_data.create_sample()

    [(sql, params)] = stub.copies
    assert "WHERE" not in sql and not params


def at_or_before_cutoff(prepare_data, row, cutoff):
    """Evaluate the cutoff predicate in Python, as DuckDB would on non-NULL keys."""
    expr = prepare_data._at_or_before_cutoff()
    for key in prepare_data.SORT_KEYS:
        expr = expr.replace(f"${key}", repr(cutoff[key]))
    for key in prepare_data.SORT_KEYS:
        expr = re.sub(rf"\b{key}\b", repr(row[key]), expr)
    expr = expr.replace(" = ", " == ").replace("AND", "and").replace("OR", "or")
    return eval(expr)


def test_cutoff_predicate_is_tuple_order(prepare_data):
    keys = prepare_data.SORT_KEYS
    cutoff = dict(zip(keys, (2, 5, 5)))
    for values in itertools.product(range(1, 4), range(4, 7), range(4, 7)):
        row = dict(zip(keys, values))
        assert at_or_before_cutoff(prepare_data, row, cutoff) == (values <= (2, 5, 5))


@pytest.mark.parametrize("written", [SEAM_BREAK, INTRA_BREAK], ids=["seam", "intra"])
def test_unsorted_sample_is_not_installed(prepare_data, monkeypatch, tmp_path, written):
    use_stub(prepare_data, monkeypatch, written)

    with pytest.raises(RuntimeError, match="not sorted by"):
        prepare_data.create_sample()

    assert list(tmp_path.iterdir()) == [], "neither the sample nor its .tmp is left"


@pytest.mark.parametrize("existing", [SEAM_BREAK, INTRA_BREAK], ids=["seam", "intra"])
def test_existing_unsorted_sample_is_regenerated(prepare_data, monkeypatch, existing):
    pq.write_table(existing, prepare_data.HITS_SAMPLE, row_group_size=4)
    stub = use_stub(prepare_data, monkeypatch, SORTED)

    prepare_data.create_sample()

    assert len(stub.copies) == 1
    assert pq.read_table(prepare_data.HITS_SAMPLE).equals(SORTED)


def test_existing_sorted_sample_is_kept(prepare_data, monkeypatch):
    pq.write_table(SORTED, prepare_data.HITS_SAMPLE, row_group_size=4)
    stub = use_stub(prepare_data, monkeypatch, SEAM_BREAK)

    prepare_data.create_sample()

    assert stub.calls == []
    assert pq.read_table(prepare_data.HITS_SAMPLE).equals(SORTED)


def test_sample_without_a_key_column_counts_as_unsorted(prepare_data, tmp_path):
    path = tmp_path / "nokey.parquet"
    pq.write_table(SORTED.drop_columns(["watchid"]), path)
    assert not prepare_data._is_sorted_sample(str(path))


@pytest.mark.parametrize("n_rows", [0, 1])
def test_small_sample_without_key_columns_is_regenerated(prepare_data, monkeypatch, n_rows):
    """A file with no pair of rows to compare still needs every key column."""
    pq.write_table(SORTED.select(["userid"]).slice(0, n_rows), prepare_data.HITS_SAMPLE)
    assert not prepare_data._is_sorted_sample(prepare_data.HITS_SAMPLE)

    stub = use_stub(prepare_data, monkeypatch, SORTED)
    prepare_data.create_sample()
    assert len(stub.copies) == 1
    assert pq.read_table(prepare_data.HITS_SAMPLE).equals(SORTED)


def test_existing_sample_with_null_hiding_a_break_is_regenerated(prepare_data, monkeypatch):
    """(2, NULL, 0) then (1, 0, 0): the first key decides, the NULL must not hide it."""
    existing = rows([1, 2, 1, 1], [0, None, 0, 1], [0, 0, 0, 1])
    pq.write_table(existing, prepare_data.HITS_SAMPLE, row_group_size=2)
    assert not prepare_data._is_sorted_sample(prepare_data.HITS_SAMPLE)

    stub = use_stub(prepare_data, monkeypatch, SORTED)
    prepare_data.create_sample()
    assert len(stub.copies) == 1


def test_real_duckdb_sample_is_sorted_first_rows(tmp_path, monkeypatch):
    """End to end on DuckDB: a shuffled PascalCase source with many row groups.

    Key tuples repeat, so rows tie with the cutoff on both sides of the limit.
    """
    duckdb = pytest.importorskip("duckdb")
    if not callable(getattr(duckdb, "connect", None)):
        pytest.skip("real duckdb not installed (stubbed module registered)")

    prepare_data = load_prepare_data_module()
    n = 20_000
    rng = random.Random(336)
    userid = [rng.randrange(500) for _ in range(n)]
    eventtime = [rng.randrange(5) for _ in range(n)]
    watchid = [rng.randrange(3) for _ in range(n)]
    expected = sorted(zip(userid, eventtime, watchid))
    # The first sample size past 7,000 that cuts between two tied rows.
    sample_rows = next(i for i in range(7_000, n) if expected[i - 1] == expected[i])
    expected = expected[:sample_rows]

    raw = tmp_path / "hits.parquet"
    pq.write_table(
        pa.table(
            {
                "URL": [f"u{w}" for w in watchid],
                "UserID": pa.array(userid, pa.int64()),
                "EventTime": pa.array(eventtime, pa.int64()),
                "WatchID": pa.array(watchid, pa.int64()),
            }
        ),
        raw,
        row_group_size=1_000,
    )

    monkeypatch.setattr(prepare_data, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(prepare_data, "HITS_RAW", str(raw))
    monkeypatch.setattr(prepare_data, "HITS_SORTED", str(tmp_path / "absent.parquet"))
    monkeypatch.setattr(prepare_data, "HITS_SAMPLE", str(tmp_path / "sample.parquet"))
    monkeypatch.setattr(prepare_data, "SAMPLE_ROWS", sample_rows)

    prepare_data.create_sample(mem_limit="512MB")

    sample = pq.read_table(prepare_data.HITS_SAMPLE)
    assert prepare_data._is_sorted_sample(prepare_data.HITS_SAMPLE)
    got = list(
        zip(
            sample.column("userid").to_pylist(),
            sample.column("eventtime").to_pylist(),
            sample.column("watchid").to_pylist(),
        )
    )
    assert got == expected
