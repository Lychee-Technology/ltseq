"""first() and last() keep the grouped table's declared order (#591).

They returned the right rows in group order and dropped `sort_keys`, so
nothing asked for that order afterwards: a computed `derive` came back in
another order on several partitions without an error, and a window raised
`SortRequiredError`.

Every expectation is computed in Python from the input rows: which row stands
for each group, the order of those rows, and the window values over them. The
engine layouts are the ones #508 reported, 1,000 rows at batch size 7 on 1, 2
and 16 partitions, with the default batch size as the control.
"""

from __future__ import annotations

import random
from itertools import groupby

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from seqframe import SeqFrame, SortRequiredError

ROWS = 1_000
WHICH = ("first", "last")


@pytest.fixture(
    params=[(p, b) for b in (7, None) for p in (1, 2, 16)],
    ids=lambda layout: f"p{layout[0]}-b{layout[1] or 'default'}",
)
def layout(request, engine_config):
    partitions, batch_size = request.param
    engine_config(target_partitions=partitions, batch_size=batch_size)


def input_rows() -> list[dict]:
    """Rows in random order. `i` is unique, `a` has long ties, `b` is NULL on
    some rows, and `v` is what the windows read."""
    rng = random.Random(591)
    rows = [
        {"i": i, "a": i // 40, "b": rng.choice([None, 0, 1, 2, 3]), "v": rng.randrange(100)}
        for i in range(ROWS)
    ]
    rng.shuffle(rows)
    return rows


def to_table(rows: list[dict]) -> pa.Table:
    schema = pa.schema([(name, pa.int64()) for name in rows[0]])
    return pa.Table.from_pylist(rows, schema=schema)


# How the source is ordered: the arguments of sort() / assume_sorted(), the
# declared keys, and the same order as a Python sort key.
ORDERS = {
    "ascending": (("i",), {}, [("i", False)], lambda r: r["i"]),
    "descending": (("i",), {"desc": True}, [("i", True)], lambda r: -r["i"]),
    # `a` ascending, `b` descending with NULL first, `i` descending.
    "three_keys": (
        ("a", "b", "i"),
        {"desc": [False, True, True], "nulls_last": [True, False, True]},
        [("a", False), ("b", True), ("i", True)],
        lambda r: (r["a"], r["b"] is not None, -(r["b"] or 0), -r["i"]),
    ),
}


def declare(how: str, order: str, tmp_path) -> tuple[SeqFrame, list[dict]]:
    """The table with its order declared, and its rows in that order."""
    args, kwargs, _, key = ORDERS[order]
    rows = input_rows()
    in_order = sorted(rows, key=key)
    if how == "sort":
        return SeqFrame.from_arrow(to_table(rows)).sort(*args, **kwargs), in_order
    path = tmp_path / "sorted.parquet"
    pq.write_table(to_table(in_order), path, row_group_size=100)
    return SeqFrame.read_parquet(str(path)).assume_sorted(*args, **kwargs), in_order


def group_rows(in_order: list[dict], which: str, key=lambda r: r["v"] % 3) -> list[dict]:
    """The first or last row of each run of equal `key`."""
    runs = [list(run) for _, run in groupby(in_order, key=key)]
    return [run[0 if which == "first" else -1] for run in runs]


def pick(t: SeqFrame, which: str) -> SeqFrame:
    return getattr(t.group_ordered(lambda r: r.v % 3), which)()


def previous(values: list) -> list:
    return [None, *values[:-1]]


def running(values: list[int]) -> list[int]:
    return [sum(values[: n + 1]) for n in range(len(values))]


def read(t: SeqFrame, *columns: str) -> dict[str, list]:
    return t.to_arrow().select(columns).to_pydict()


@pytest.mark.parametrize("which", WHICH)
@pytest.mark.parametrize("order", list(ORDERS))
@pytest.mark.parametrize("how", ["sort", "assume_sorted"])
def test_rows_order_and_windows_downstream(how, order, which, layout, tmp_path):
    t, in_order = declare(how, order, tmp_path)
    picked = pick(t, which)
    rows = group_rows(in_order, which)
    kept = [r for r in rows if r["v"] > 30]
    assert 0 < len(kept) < len(rows)

    assert picked.sort_keys == ORDERS[order][2]
    assert picked.to_arrow().to_pylist() == rows

    ids, v = [r["i"] for r in rows], [r["v"] for r in rows]
    kept_ids, kept_v = [r["i"] for r in kept], [r["v"] for r in kept]

    derived = picked.derive(y=lambda r: r.v * 2)
    assert read(derived, "i", "y") == {"i": ids, "y": [2 * x for x in v]}
    assert read(picked.filter(lambda r: r.v > 30), "i") == {"i": kept_ids}

    def windows(source: SeqFrame) -> SeqFrame:
        return source.derive(
            before=lambda r: r.i.shift(1),
            change=lambda r: r.v.diff(1),
            total=lambda r: r.v.cum_sum(),
            last_two=lambda r: r.v.rolling(2).max(),
        )

    def window_values(i: list[int], v: list[int]) -> dict[str, list]:
        pairs = list(zip(previous(v), v))
        return {
            "i": i,
            "before": previous(i),
            "change": [None if p is None else x - p for p, x in pairs],
            "total": running(v),
            "last_two": [x if p is None else max(p, x) for p, x in pairs],
        }

    columns = ("i", "before", "change", "total", "last_two")
    whole = window_values(ids, v)
    assert read(windows(picked), *columns) == whole
    assert read(windows(derived), *columns) == whole
    passing = window_values(kept_ids, kept_v)
    assert read(windows(picked.filter(lambda r: r.v > 30)), *columns) == passing
    # A filter after the windows keeps the values they had over every row.
    after = windows(picked).filter(lambda r: r.v > 30)
    keep = [x > 30 for x in v]
    assert read(after, *columns) == {
        name: [x for x, k in zip(values, keep) if k] for name, values in whole.items()
    }


@pytest.mark.parametrize("which", WHICH)
def test_tied_groups_stay_in_group_order(which, layout):
    """Groups can tie on every declared key. A step that `sort` keeps its
    ties through keeps the groups' order too."""
    n = ROWS
    data = {"i": list(range(n)), "k": [i // 20 for i in range(n)], "g": [i // 2 for i in range(n)]}
    picked = getattr(SeqFrame.from_dict(data).sort("k").group_ordered(lambda r: r.g), which)()
    ids = list(range(0 if which == "first" else 1, n, 2))
    kept = [i for i in ids if i % 3]

    assert picked.sort_keys == [("k", False)]
    assert read(picked, "i") == {"i": ids}
    assert read(picked.filter(lambda r: r.i % 3 != 0), "i") == {"i": kept}
    assert read(picked.derive(y=lambda r: r.i + 1), "i") == {"i": ids}
    shifted = picked.derive(p=lambda r: r.i.shift(1))
    assert read(shifted, "i", "p") == {"i": ids, "p": previous(ids)}
    shifted = picked.filter(lambda r: r.i % 3 != 0).derive(p=lambda r: r.i.shift(1))
    assert read(shifted, "i", "p") == {"i": kept, "p": previous(kept)}


@pytest.mark.parametrize("which", WHICH)
def test_after_a_group_filter_and_grouped_again(which, layout, tmp_path):
    t, in_order = declare("sort", "three_keys", tmp_path)
    runs = [list(run) for _, run in groupby(in_order, key=lambda r: r["v"] % 3)]
    kept = [r for run in runs if len(run) > 1 for r in run]
    # The kept rows are grouped again, so runs that now touch are one group.
    rows = group_rows(kept, which)
    long_runs = t.group_ordered(lambda r: r.v % 3).filter(lambda g: g.count() > 1)
    picked = getattr(long_runs, which)()
    assert picked.sort_keys == t.sort_keys
    assert picked.to_arrow().to_pylist() == rows

    again = getattr(picked.group_ordered(lambda r: r.a), which)()
    assert again.sort_keys == t.sort_keys
    assert again.to_arrow().to_pylist() == group_rows(rows, which, key=lambda r: r["a"])


@pytest.mark.parametrize("which", WHICH)
def test_the_declaration_before_and_after_materialization(which, tmp_path):
    t, _ = declare("sort", "three_keys", tmp_path)
    keys = [("a", False), ("b", True), ("i", True)]
    picked = pick(t, which)
    if which == "first":
        # first() answers from the grouped table until something needs its rows.
        assert picked._sort_keys == keys
        assert picked._materialized is None
    assert picked.sort_keys == keys
    picked.to_arrow()
    assert picked._sort_keys == picked.sort_keys == keys
    assert picked.collect().sort_keys == keys
    flags = {"desc": [False, True, True], "nulls_last": [True, False, True]}
    assert picked.is_sorted_by("a", "b", "i", **flags)
    assert not picked.is_sorted_by("a", "b", "i", desc=[False, True, True])


@pytest.mark.parametrize("which", WHICH)
def test_no_order_is_invented(which):
    t = SeqFrame.from_arrow(to_table(input_rows()))
    for undeclared in (t, t.sort(lambda r: r.i * 2)):
        assert undeclared.sort_keys is None
        with pytest.raises(SortRequiredError):
            pick(undeclared, which)
    # Only the keys before a computed one are declared, here and on the source.
    partly = t.sort("a", lambda r: r.i * 2)
    assert partly.sort_keys == pick(partly, which).sort_keys == [("a", False)]


@pytest.mark.parametrize("which", WHICH)
def test_a_column_named_like_the_position_is_kept(which):
    """The result is ordered through a working column; one the user has of
    that name keeps its values."""
    data = {"k": [3, 1, 2, 4], "__seqframe_position_0": [30, 10, 20, 40]}
    grouped = SeqFrame.from_dict(data).sort("k").group_ordered(lambda r: r.k > 2)
    rows = {"first": ([1, 3], [10, 30]), "last": ([2, 4], [20, 40])}[which]
    picked = getattr(grouped, which)()
    assert picked.to_arrow().to_pydict() == dict(zip(data, rows))
