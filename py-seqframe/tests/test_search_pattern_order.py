"""`search_pattern` and `search_pattern_count` need a declared order (#573).

Their steps match consecutive rows, so on a table without one both raise
`SortRequiredError` at the call (contract §9.3), instead of matching whichever
rows are read next to each other.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from seqframe import ColumnNotFoundError, SeqFrame, SortRequiredError

ROWS = {"u": [1, 1, 1, 2, 2], "ts": [1, 2, 3, 4, 5], "e": ["a", "b", "a", "b", "a"]}
STEPS = (lambda r: r.e == "a", lambda r: r.e == "b")
# Matches start at ts 1 and 3; the second spans users 1 and 2.
STARTS = {None: [1, 3], "u": [1]}

METHODS = ("search_pattern", "search_pattern_count")


def _parquet(tmp_path):
    pq.write_table(pa.table(ROWS), tmp_path / "rows.parquet")
    return SeqFrame.read_parquet(str(tmp_path / "rows.parquet"))


def _csv(tmp_path):
    pacsv.write_csv(pa.table(ROWS), tmp_path / "rows.csv")
    return SeqFrame.read_csv(str(tmp_path / "rows.csv"))


def _dict(tmp_path):
    return SeqFrame.from_dict(ROWS)


# Tables no operation has declared an order for, or whose order was lost.
UNDECLARED = {
    "parquet": _parquet,
    "csv": _csv,
    "from_dict": _dict,
    "filtered": lambda p: _dict(p).filter(lambda r: r.ts > 0),
    "computed_key": lambda p: _dict(p).sort(lambda r: r.ts * 2),
    "sort_key_dropped": lambda p: _dict(p).sort("ts").select("u", "e"),
}


@pytest.mark.parametrize("partition_by", [None, "u"])
@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("make", UNDECLARED.values(), ids=UNDECLARED.keys())
def test_an_undeclared_order_raises_at_the_call(make, method, partition_by, tmp_path):
    t = make(tmp_path)
    assert t.sort_keys is None
    with pytest.raises(SortRequiredError, match=rf"^{method}\(\) .*\.sort\(.*\.assume_sorted\("):
        getattr(t, method)(*STEPS, partition_by=partition_by)


@pytest.mark.parametrize("method", METHODS)
def test_a_single_step_needs_an_order_too(method):
    """One step matches no neighbour, but the requirement does not depend on
    how many steps a call passes."""
    with pytest.raises(SortRequiredError):
        getattr(SeqFrame.from_dict(ROWS), method)(STEPS[0])


@pytest.mark.parametrize("partition_by", [None, "u"])
@pytest.mark.parametrize(
    "declare",
    [
        lambda t: t.sort("ts"),
        lambda t: t.assume_sorted("ts"),
        lambda t: t.derive(k=lambda r: r.ts * 2).sort("k"),
        # The column key before the computed one is declared.
        lambda t: t.sort("ts", lambda r: r.u * 2),
    ],
    ids=["sort", "assume_sorted", "derived_key", "column_then_computed"],
)
@pytest.mark.parametrize("read", [_parquet, _csv, _dict], ids=["parquet", "csv", "from_dict"])
def test_a_declared_order_is_searched(read, declare, partition_by, tmp_path):
    t = declare(read(tmp_path))
    found = t.search_pattern(*STEPS, partition_by=partition_by)
    assert found.to_arrow().column("ts").to_pylist() == STARTS[partition_by]
    assert t.search_pattern_count(*STEPS, partition_by=partition_by) == len(STARTS[partition_by])


@pytest.mark.parametrize("method", METHODS)
def test_a_wrong_argument_is_reported_before_the_order(method):
    search = getattr(SeqFrame.from_dict(ROWS), method)
    with pytest.raises(ValueError, match="at least one step predicate"):
        search()
    with pytest.raises(ColumnNotFoundError):
        search(*STEPS, partition_by="missing")
    with pytest.raises(ColumnNotFoundError):
        search(lambda r: r.missing == 1)
