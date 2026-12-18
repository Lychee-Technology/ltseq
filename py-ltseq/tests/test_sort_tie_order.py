"""Order of rows tied on every sort key, after the sort (#562, F4 of #327).

`sort` is stable (contract §9.4): rows equal on every key keep their input
order. This module checks how far that order reaches, against an oracle
that does not come from the implementation:

- The oracle sorts with one comparison that ends in each row's input
  position, so it does not rely on Python's sort being stable, and computes
  every window value (`shift`, `cum_sum`, `row_number`) from that order.
- Each pipeline is written twice, once in LTSeq and once over the oracle's
  rows, and the two are compared row for row, window values included, so a
  window that read tied rows in another order fails even where the rows
  come back in the right order.
- The grid is the one #562 asks for: 1, 2 and 16 partitions, batch sizes 7
  and 8192, one batch, several batches and several Parquet files, and
  three orders (ascending, descending with NULL first, and two keys of
  mixed direction over an integer and a string with NULL).

What holds, at every point of the grid: reads, `filter`, `select`, computed
`derive` steps, and windows over the table's order taken straight after the
sort or after filters, alone, side by side, or one over another.

What does not, as found by #562 and escalated under #321 (G1) rather than
documented away; the tests mark it `xfail` and state the weaker guarantee
that does hold:

- On more than one partition, once the sorted rows span several batches, a
  window after a computed `derive`, and a `filter` or computed `derive`
  after a window. DataFusion splits the stably sorted stream round-robin
  and merges it back by the declared keys alone, which interleaves tied
  rows; the window then reads them in that order.
- At every layout, a window with `partition_by`, and a window with its own
  `order_by`: each sorts again by its own keys, unstably, so a
  `partition_by` window reads tied rows out of order and either one returns
  them in another order.
- Rows tied on a window's own `order_by` are numbered in any order, even
  where the table's order is defined.

The `xfail` markers are not strict: the failures were the same on every run
measured, but they come from DataFusion's scheduling of the split and its
unstable sort, not from anything LTSeq fixes.
"""

from __future__ import annotations

import functools
import random
import zlib
from collections.abc import Callable
from dataclasses import dataclass

import pyarrow as pa
import pytest

from ltseq import LTSeq, rank, row_number
from ltseq._testing import pinned_engine

from . import layouts

N = 240
SCHEMA = pa.schema(
    [
        ("i", pa.int64()),
        ("k", pa.int64()),
        ("s", pa.string()),
        ("g", pa.int64()),
        ("v", pa.int64()),
    ]
)


def input_rows(seed: int) -> list[dict]:
    """`N` rows numbered by `i`, their input position, with heavy ties and
    NULL in the keys `k` and `s`, a partition column `g` and values `v`."""
    rng = random.Random(seed)
    return [
        {
            "i": i,
            "k": rng.choice([0, 1, 2, None]),
            "s": rng.choice(["a", "b", "é", None]),
            "g": rng.randrange(3),
            "v": rng.randrange(1, 50),
        }
        for i in range(N)
    ]


# --- the oracle ------------------------------------------------------------


@dataclass(frozen=True)
class Order:
    keys: tuple[str, ...]
    descending: tuple[bool, ...]
    nulls_last: tuple[bool, ...]

    def sort(self, t: LTSeq) -> LTSeq:
        return t.sort(*self.keys, descending=list(self.descending), nulls_last=list(self.nulls_last))

    def stable(self, rows: list[dict]) -> list[dict]:
        """`rows` in this order, ties by input position (`i`)."""

        def compare(a: dict, b: dict) -> int:
            for key, desc, last in zip(self.keys, self.descending, self.nulls_last):
                x, y = a[key], b[key]
                if x == y:
                    continue
                if x is None:
                    return 1 if last else -1
                if y is None:
                    return -1 if last else 1
                cmp = (x > y) - (x < y)
                return -cmp if desc else cmp
            return a["i"] - b["i"]

        return sorted(rows, key=functools.cmp_to_key(compare))

    def key_of(self, row: dict) -> tuple:
        return tuple(row[key] for key in self.keys)


ORDERS = {
    "k_asc": Order(("k",), (False,), (True,)),
    "k_desc_nulls_first": Order(("k",), (True,), (False,)),
    "s_desc_k_asc": Order(("s", "k"), (True, False), (True, False)),
}


def o_shift(rows: list[dict], name: str, col: str, n: int = 1, part: str | None = None) -> list[dict]:
    """`shift(n)` over `rows` in their order: the value of `col` `n` rows
    back in the same `part`, else NULL."""
    seen: dict = {}
    out = []
    for row in rows:
        before = seen.setdefault(row[part] if part else None, [])
        out.append({**row, name: before[-n][col] if len(before) >= n else None})
        before.append(row)
    return out


def o_cum_sum(rows: list[dict], name: str, col: str) -> list[dict]:
    total = 0
    out = []
    for row in rows:
        total += row[col]
        out.append({**row, name: total})
    return out


def o_row_number(rows: list[dict], name: str, part: str) -> list[dict]:
    counts: dict = {}
    out = []
    for row in rows:
        counts[row[part]] = counts.get(row[part], 0) + 1
        out.append({**row, name: counts[row[part]]})
    return out


# --- pipelines -------------------------------------------------------------


@dataclass(frozen=True)
class Pipeline:
    """A pipeline over a sorted table and the same steps over the oracle's
    rows; `columns` are compared."""

    run: Callable[[LTSeq], LTSeq]
    oracle: Callable[[list[dict]], list[dict]]
    columns: tuple[str, ...] = ("i",)


def keep(rows: list[dict], predicate) -> list[dict]:
    return [row for row in rows if predicate(row)]


def derived(rows: list[dict], **columns) -> list[dict]:
    return [{**row, **{name: fn(row) for name, fn in columns.items()}} for row in rows]


HOLDS = {
    "read": Pipeline(lambda t: t, lambda s: s),
    "head": Pipeline(lambda t: t.head(50), lambda s: s[:50]),
    "slice": Pipeline(lambda t: t.slice(70, 40), lambda s: s[70:110]),
    "tail": Pipeline(lambda t: t.tail(30), lambda s: s[-30:]),
    "filter": Pipeline(
        lambda t: t.filter(lambda r: r.v % 3 != 0),
        lambda s: keep(s, lambda r: r["v"] % 3 != 0),
    ),
    "select": Pipeline(lambda t: t.select("i", "v"), lambda s: s, ("i", "v")),
    "derive": Pipeline(
        lambda t: t.derive(y=lambda r: r.v * 2 + r.i),
        lambda s: derived(s, y=lambda r: r["v"] * 2 + r["i"]),
        ("i", "y"),
    ),
    "derive_filter_derive": Pipeline(
        lambda t: t.derive(y=lambda r: r.v * 2)
        .filter(lambda r: r.y % 4 != 0)
        .derive(z=lambda r: r.y - r.i),
        lambda s: derived(
            keep(derived(s, y=lambda r: r["v"] * 2), lambda r: r["y"] % 4 != 0),
            z=lambda r: r["y"] - r["i"],
        ),
        ("i", "y", "z"),
    ),
    "select_derive_filter": Pipeline(
        lambda t: t.select("i", "k", "s", "v")
        .derive(y=lambda r: r.v + r.i)
        .filter(lambda r: r.y % 5 != 0),
        lambda s: keep(derived(s, y=lambda r: r["v"] + r["i"]), lambda r: r["y"] % 5 != 0),
        ("i", "y"),
    ),
    "shift": Pipeline(
        lambda t: t.derive(p=lambda r: r.i.shift(1)),
        lambda s: o_shift(s, "p", "i"),
        ("i", "p"),
    ),
    "cum_sum": Pipeline(
        lambda t: t.derive(c=lambda r: r.v.cum_sum()),
        lambda s: o_cum_sum(s, "c", "v"),
        ("i", "c"),
    ),
    "filter_then_windows": Pipeline(
        lambda t: t.filter(lambda r: r.v % 3 != 0).derive(
            p=lambda r: r.i.shift(2), c=lambda r: r.v.cum_sum()
        ),
        lambda s: o_cum_sum(o_shift(keep(s, lambda r: r["v"] % 3 != 0), "p", "i", n=2), "c", "v"),
        ("i", "p", "c"),
    ),
    "window_then_window": Pipeline(
        lambda t: t.derive(p=lambda r: r.i.shift(1)).derive(q=lambda r: r.p.shift(1)),
        lambda s: o_shift(o_shift(s, "p", "i"), "q", "p"),
        ("i", "p", "q"),
    ),
    "window_then_select_head": Pipeline(
        lambda t: t.derive(c=lambda r: r.v.cum_sum()).select("i", "c").head(60),
        lambda s: o_cum_sum(s, "c", "v")[:60],
        ("i", "c"),
    ),
}

# Hold on one partition; can break on several once the sorted rows span
# several batches: here, 240 rows at batch size 7 (and 20,000 rows at the
# default size, `test_split_and_merge_at_the_default_batch_size`).
SPLIT_AND_MERGED = {
    "derive_then_window": Pipeline(
        lambda t: t.derive(y=lambda r: r.v + 1).derive(p=lambda r: r.i.shift(1)),
        lambda s: o_shift(s, "p", "i"),
        ("i", "p"),
    ),
    "window_then_filter": Pipeline(
        lambda t: t.derive(p=lambda r: r.i.shift(1)).filter(lambda r: r.v % 3 != 0),
        lambda s: keep(o_shift(s, "p", "i"), lambda r: r["v"] % 3 != 0),
        ("i", "p"),
    ),
    "window_then_derive": Pipeline(
        lambda t: t.derive(c=lambda r: r.v.cum_sum()).derive(y=lambda r: r.c - r.v),
        lambda s: derived(o_cum_sum(s, "c", "v"), y=lambda r: r["c"] - r["v"]),
        ("i", "c", "y"),
    ),
    # A filter, a computed column, two windows over it, another filter.
    "realistic": Pipeline(
        lambda t: t.filter(lambda r: r.v != 7)
        .derive(y=lambda r: r.v * 10)
        .derive(p=lambda r: r.i.shift(1), c=lambda r: r.y.cum_sum())
        .filter(lambda r: r.g != 2)
        .select("i", "p", "c"),
        lambda s: keep(
            o_cum_sum(
                o_shift(derived(keep(s, lambda r: r["v"] != 7), y=lambda r: r["v"] * 10), "p", "i"),
                "c",
                "y",
            ),
            lambda r: r["g"] != 2,
        ),
        ("i", "p", "c"),
    ),
}

# Break at every layout.
OWN_ORDER = {
    "shift_partition_by": Pipeline(
        lambda t: t.derive(p=lambda r: r.i.shift(1, partition_by="g")),
        lambda s: o_shift(s, "p", "i", part="g"),
        ("i", "p"),
    ),
    "row_number_partition_by": Pipeline(
        lambda t: t.derive(n=lambda r: row_number().over(partition_by="g")),
        lambda s: o_row_number(s, "n", "g"),
        ("i", "n"),
    ),
    "shift_beside_own_order_by": Pipeline(
        lambda t: t.derive(p=lambda r: r.i.shift(1), q=lambda r: rank().over(order_by="v")),
        lambda s: o_shift(s, "p", "i"),
        ("i", "p"),
    ),
    "shift_after_own_order_by": Pipeline(
        lambda t: t.derive(q=lambda r: rank().over(order_by="v")).derive(p=lambda r: r.i.shift(1)),
        lambda s: o_shift(s, "p", "i"),
        ("i", "p"),
    ),
}

PARTITIONS = (1, 2, 16)
BATCH_SIZES = (7, 8192)
SOURCES = ("one_batch", "many_batches", "parquet_files")
GRID = [
    pytest.param(p, b, src, order, id=f"p{p}-b{b}-{src}-{order}")
    for p in PARTITIONS
    for b in BATCH_SIZES
    for src in SOURCES
    for order in ORDERS
]

ESCALATED = "tie order lost: #562 found it, escalated under #321 (G1)"


def sorted_table(tmp_path, source, order_id):
    """The input rows read back from `source` under the engine pinned by the
    caller and sorted, the oracle's sorted rows, and the order."""
    order = ORDERS[order_id]
    rows = input_rows(seed=zlib.crc32(order_id.encode()))
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    t = layouts.build(source, table, tmp_path / "input")
    return order.sort(t), order.stable(rows), order


def observed(t: LTSeq, columns) -> list[dict]:
    return layouts.plain_types(t.to_arrow()).select(list(columns)).to_pylist()


def expected(rows: list[dict], columns) -> list[dict]:
    return [{c: row[c] for c in columns} for row in rows]


@pytest.mark.parametrize("partitions,batch_size,source,order_id", GRID)
def test_ties_keep_input_order(tmp_path, partitions, batch_size, source, order_id):
    """Reads, filters, selects, computed derives, and windows over the
    table's order straight after the sort or after filters: every row and
    every window value is the oracle's."""
    with pinned_engine(target_partitions=partitions, batch_size=batch_size):
        s, oracle, _ = sorted_table(tmp_path, source, order_id)
        wrong = [
            name
            for name, pipe in HOLDS.items()
            if observed(pipe.run(s), pipe.columns) != expected(pipe.oracle(oracle), pipe.columns)
        ]
    assert not wrong


def splits_and_merges(partitions: int, batch_size: int) -> bool:
    return partitions > 1 and batch_size == 7


@pytest.mark.parametrize("name", list(SPLIT_AND_MERGED) + list(OWN_ORDER))
@pytest.mark.parametrize("partitions,batch_size,source,order_id", GRID)
def test_ties_through_windows_that_lose_them(
    request, tmp_path, partitions, batch_size, source, order_id, name
):
    """The stronger statement for the pipelines #562 found to break it:
    `xfail` where they do, a plain test where they hold."""
    if name in OWN_ORDER or splits_and_merges(partitions, batch_size):
        request.applymarker(pytest.mark.xfail(reason=ESCALATED, strict=False))
    pipe = {**SPLIT_AND_MERGED, **OWN_ORDER}[name]
    with pinned_engine(target_partitions=partitions, batch_size=batch_size):
        s, oracle, _ = sorted_table(tmp_path, source, order_id)
        got = observed(pipe.run(s), pipe.columns)
    assert got == expected(pipe.oracle(oracle), pipe.columns)


@pytest.mark.xfail(reason=ESCALATED, strict=False)
@pytest.mark.parametrize("name", ["derive_then_window", "window_then_filter"])
def test_split_and_merge_at_the_default_batch_size(name):
    """The split and merge is not about small batches: 20,000 rows at the
    default batch size, on two partitions, lose the ties as well."""
    n = 20_000
    rows = [{"i": i, "k": i % 2, "s": None, "g": i % 3, "v": i % 50 + 1} for i in range(n)]
    pipe = SPLIT_AND_MERGED[name]
    order = ORDERS["k_asc"]
    with pinned_engine(target_partitions=2):
        s = order.sort(LTSeq.from_arrow(pa.Table.from_pylist(rows, schema=SCHEMA)))
        got = observed(pipe.run(s), pipe.columns)
    assert got == expected(pipe.oracle(order.stable(rows)), pipe.columns)


# --- the weaker guarantee that holds where ties are lost ---------------------


def chains(rows: list[dict], part: str | None) -> dict:
    """For a `shift(1)` column `p` over `i`, the order each partition was
    read in: start at the row with no predecessor and follow `p`."""
    following = {}
    starts = {}
    for row in rows:
        key = row[part] if part else None
        if row["p"] is None:
            assert key not in starts, "two first rows in one partition"
            starts[key] = row["i"]
        else:
            assert row["p"] not in following, "two rows read the same predecessor"
            following[row["p"]] = row["i"]
    out = {}
    for key, i in starts.items():
        seq = [i]
        while seq[-1] in following:
            seq.append(following[seq[-1]])
        out[key] = seq
    return out


@pytest.mark.parametrize("name", list(SPLIT_AND_MERGED) + list(OWN_ORDER))
@pytest.mark.parametrize("partitions,batch_size,source,order_id", GRID)
def test_where_ties_are_lost_the_rows_and_windows_are_some_order_of_them(
    tmp_path, partitions, batch_size, source, order_id, name
):
    """What every pipeline of the test above returns: the oracle's rows in
    the declared order with ties in some order, and a window that reads
    each partition in key order with ties in some order (contract §9.1's
    unspecified ties), even where that order is not the input's."""
    pipe = {**SPLIT_AND_MERGED, **OWN_ORDER}[name]
    with pinned_engine(target_partitions=partitions, batch_size=batch_size):
        s, oracle, order = sorted_table(tmp_path, source, order_id)
        got = layouts.plain_types(pipe.run(s).to_arrow()).to_pylist()
    want = pipe.oracle(oracle)
    by_i = {row["i"]: row for row in want}
    assert sorted(row["i"] for row in got) == sorted(by_i)
    # The declared order still holds (a pipeline may have selected the
    # keys away, so they are read from the oracle's row).
    assert [order.key_of(by_i[row["i"]]) for row in got] == [order.key_of(row) for row in want]

    if "p" in pipe.columns and name not in ("window_then_filter", "realistic"):
        part = "g" if name == "shift_partition_by" else None
        for seq in chains(got, part).values():
            keys = [order.key_of(by_i[i]) for i in seq]
            assert keys == [order.key_of(r) for r in order.stable([by_i[i] for i in seq])]
        assert sum(len(seq) for seq in chains(got, part).values()) == len(got)
    if name == "row_number_partition_by":
        for g in {row["g"] for row in got}:
            seq = sorted((row for row in got if row["g"] == g), key=lambda row: row["n"])
            assert [row["n"] for row in seq] == list(range(1, len(seq) + 1))
            keys = [order.key_of(row) for row in seq]
            assert keys == [order.key_of(r) for r in order.stable(seq)]


@pytest.mark.xfail(reason=ESCALATED + "; `.over(order_by=)` breaks its own ties", strict=False)
def test_over_order_by_ties_follow_table_order():
    """Rows that tie on a window's `order_by`, over a table whose order is
    defined: contract §9.1 leaves their order unspecified only where the
    input order is not, so `row_number` should number them in table order."""
    rng = random.Random(3)
    vs = [rng.randrange(3) for _ in range(40)]
    t = LTSeq.from_dict({"i": list(range(40)), "v": vs}).sort("i")
    out = t.derive(n=lambda r: row_number().over(order_by="v")).to_arrow()
    want = {i: n for n, i in enumerate(sorted(range(40), key=lambda i: vs[i]), start=1)}
    assert dict(zip(out.column("i").to_pylist(), out.column("n").to_pylist())) == want
