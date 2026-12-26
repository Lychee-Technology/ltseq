"""Order of rows tied on every sort key, after the sort (#562, F4 of #327).

`sort` is stable (contract §9.4): rows equal on every key keep their input
order. This module checks how far that order reaches, against an oracle
that does not come from the implementation:

- The oracle sorts with one comparison that ends in each row's input
  position, so it does not rely on Python's sort being stable, and computes
  every window value (`shift`, `cum_sum`, `row_number`) from that order.
- Each pipeline is written twice, once in SeqFrame and once over the oracle's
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

What does not, as found by #562 and accepted for 0.3.0 by the owner's
decision on #572 (docs/reference/limitations.md); the tests mark it
`xfail`, expecting `TieOrderLost` and no other failure, and assert the
weaker guarantee that does hold first:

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

The weaker guarantee, asserted at every layout: the oracle's rows, each
once, in the declared order; the values of a window that read the stable
order (one taken before the step that reorders), and of `rank`, the
oracle's row by row; and the values of a window that read reordered ties
(`shift`, `cum_sum`, `row_number`) those of one order of the rows it read
that keeps the declared order with each run of ties in some order, found
from the `shift`'s predecessors, per partition, and the cumulative sums,
also where a later filter dropped some of the rows it read. For
`row_number().over(order_by="v")` over a table sorted by a unique column:
every row once, in table order, numbered 1 to N in ascending `v`. Tests on
results built by hand show that these checks refuse what the guarantee
does not admit (a predecessor of another partition, a NULL or impossible
window value, numbers out of `v`'s order).

Every expected failure is the one marker `LOSES_TIES`, which expects
`TieOrderLost` alone; `test_every_expected_failure_is_lost_tie_order`
reads this module's code and refuses any other `xfail` or `skip`.

The `xfail` markers are not strict: the failures were the same on every run
measured, but they come from DataFusion's scheduling of the split and its
unstable sort, not from anything SeqFrame fixes.
"""

from __future__ import annotations

import functools
import io
import random
import sys
import tokenize
import zlib
from collections.abc import Callable
from dataclasses import dataclass

import pyarrow as pa
import pytest

from seqframe import SeqFrame, rank, row_number
from seqframe._testing import pinned_engine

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

    def sort(self, t: SeqFrame) -> SeqFrame:
        return t.sort(*self.keys, descending=list(self.descending), nulls_last=list(self.nulls_last))

    def compare_keys(self, a: tuple, b: tuple) -> int:
        """Compare two `key_of` tuples in this order: 0 for a tie."""
        for x, y, desc, last in zip(a, b, self.descending, self.nulls_last):
            if x == y:
                continue
            if x is None:
                return 1 if last else -1
            if y is None:
                return -1 if last else 1
            cmp = (x > y) - (x < y)
            return -cmp if desc else cmp
        return 0

    def stable(self, rows: list[dict]) -> list[dict]:
        """`rows` in this order, ties by input position (`i`)."""

        def compare(a: dict, b: dict) -> int:
            return self.compare_keys(self.key_of(a), self.key_of(b)) or a["i"] - b["i"]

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


def o_rank(rows: list[dict], name: str, col: str) -> list[dict]:
    """`rank().over(order_by=col)` over all of `rows`: one more than the
    number of rows with a smaller value. It does not depend on the order of
    ties, so it is compared row by row wherever it appears."""
    values = [row[col] for row in rows]
    return [{**row, name: 1 + sum(x < row[col] for x in values)} for row in rows]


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

    run: Callable[[SeqFrame], SeqFrame]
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

def realistic_read(s: list[dict]) -> list[dict]:
    """The rows the windows of the `realistic` pipeline read, in `s`'s order."""
    return derived(keep(s, lambda r: r["v"] != 7), y=lambda r: r["v"] * 10)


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
        lambda s: keep(o_cum_sum(o_shift(realistic_read(s), "p", "i"), "c", "y"), lambda r: r["g"] != 2),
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
        lambda s: o_rank(o_shift(s, "p", "i"), "q", "v"),
        ("i", "p", "q"),
    ),
    "shift_after_own_order_by": Pipeline(
        lambda t: t.derive(q=lambda r: rank().over(order_by="v")).derive(p=lambda r: r.i.shift(1)),
        lambda s: o_shift(o_rank(s, "q", "v"), "p", "i"),
        ("i", "p", "q"),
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

OUTSIDE_GUARANTEE = "tie order lost: outside the 0.3.0 guarantee (#562, #572)"


def sorted_table(tmp_path, source, order_id):
    """The input rows read back from `source` under the engine pinned by the
    caller and sorted, the oracle's sorted rows, and the order."""
    order = ORDERS[order_id]
    rows = input_rows(seed=zlib.crc32(order_id.encode()))
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    t = layouts.build(source, table, tmp_path / "input")
    return order.sort(t), order.stable(rows), order


def observed(t: SeqFrame, columns) -> list[dict]:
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


class TieOrderLost(AssertionError):
    """The rows or the window values are not the oracle's, although the
    weaker guarantee (`check_some_tie_order`) holds: the cases #562
    found, outside the 0.3.0 guarantee (#572). The `xfail` markers expect
    this exception and no other, so any other failure of those tests, the
    weaker guarantee's included, is reported as a failure."""


# The one expected failure of this module: every test that loses the tie
# order carries it, statically or through `request.applymarker`, and
# `test_every_expected_failure_is_lost_tie_order` refuses any other `xfail`.
LOSES_TIES = pytest.mark.xfail(reason=OUTSIDE_GUARANTEE, raises=TieOrderLost, strict=False)


def same_as_oracle(what: str, got: list[dict], want: list[dict]) -> None:
    """Called once the weaker guarantee holds: raise `TieOrderLost` unless
    `got` is the oracle's result `want`."""
    if got != want:
        raise TieOrderLost(f"{what}: rows or window values not in the input's tie order")


# --- the weaker guarantee that holds where ties are lost ---------------------
#
# Each check takes the rows a pipeline returned (`got`), the oracle's sorted
# rows (`s`), the oracle's result for the pipeline (`want`) and the order,
# and asserts what the pipeline guarantees at every layout.


def same_by_row(*columns: str):
    """Columns computed before anything reordered the ties, or that do not
    depend on their order: equal to the oracle's, row by row."""

    def check(got, s, want, order):
        by_i = {row["i"]: row for row in want}
        for column in columns:
            assert {row["i"]: row[column] for row in got} == {
                i: row[column] for i, row in by_i.items()
            }, column

    return check


def tie_runs(rows: list[dict], order: Order) -> list[list[dict]]:
    """`rows`, sorted by `order`, cut into runs of rows equal on every key."""
    runs: list[list[dict]] = []
    for row in rows:
        if runs and order.key_of(runs[-1][-1]) == order.key_of(row):
            runs[-1].append(row)
        else:
            runs.append([row])
    return runs


def read_order(got: list[dict], rows: list[dict], order: Order, part: str | None = None) -> dict:
    """The order a `shift(1)` of `i`, the column `p` of `got`, read each
    partition of `rows` in, where `got` holds every one of `rows`.

    The partitions and their rows come from `rows`, the oracle's, not from
    `got`. Asserts that each partition was read in an order of exactly its
    own rows that keeps the declared order and puts only ties in another
    one: one first row (no predecessor) per partition, every predecessor a
    row of the same partition, read by one row only, and the chain from the
    first row through every row of the partition."""
    members: dict = {}
    for row in rows:
        members.setdefault(row[part] if part else None, set()).add(row["i"])
    partition_of = {i: key for key, ids in members.items() for i in ids}
    p_of = {row["i"]: row["p"] for row in got}
    assert len(p_of) == len(got) and set(p_of) == set(partition_of), "not the oracle's rows"
    first: dict = {}
    following: dict = {}
    for i, p in p_of.items():
        key = partition_of[i]
        if p is None:
            assert key not in first, f"two first rows in partition {key}"
            first[key] = i
        else:
            assert p in partition_of and partition_of[p] == key, f"row {i} read {p}, not of its partition"
            assert p not in following, f"two rows read {p}"
            following[p] = i
    assert set(first) == set(members), "a partition with no first row"
    by_i = {row["i"]: row for row in rows}
    out = {}
    for key, i in first.items():
        seq = [i]
        while seq[-1] in following:
            seq.append(following[seq[-1]])
        assert len(seq) == len(members[key]) and set(seq) == members[key], f"partition {key} not read whole"
        keys = [order.key_of(by_i[i]) for i in seq]
        assert keys == sorted(keys, key=functools.cmp_to_key(order.compare_keys)), f"partition {key} out of order"
        out[key] = seq
    return out


def numbered_in_some_order(got: list[dict], rows: list[dict], order: Order, part: str | None) -> None:
    """A `row_number()` over `part` (all of `rows` when None), the column `n`
    of `got`, numbers each partition of `rows` (the oracle's) 1, 2, ... in
    `order`, with ties in some order."""
    by_i = {row["i"]: row for row in rows}
    n_of = {row["i"]: row["n"] for row in got}
    assert len(n_of) == len(got) and set(n_of) == set(by_i), "not the oracle's rows"
    members: dict = {}
    for row in rows:
        members.setdefault(row[part] if part else None, []).append(row["i"])
    for key, ids in members.items():
        assert all(isinstance(n_of[i], int) for i in ids), f"partition {key} not numbered"
        seq = sorted(ids, key=lambda i: n_of[i])
        assert [n_of[i] for i in seq] == list(range(1, len(seq) + 1)), f"partition {key} numbered wrong"
        keys = [order.key_of(by_i[i]) for i in seq]
        assert keys == sorted(keys, key=functools.cmp_to_key(order.compare_keys)), f"partition {key} out of order"


def takes(left: tuple, target: int, start: int = 0):
    """Each of `left` (ascending) without some of its items that sum to
    `target`, once per distinct choice of values."""
    if target == 0:
        yield left
        return
    previous = None
    for k in range(start, len(left)):
        x = left[k]
        if x > target:
            break
        if x == previous:
            continue
        previous = x
        yield from takes(left[:k] + left[k + 1 :], target - x, k)


def can_fill(needs: list[int], free: list[int], exactly: bool) -> bool:
    """Whether the weights `free` split into groups that sum to each of
    `needs`, the rest left over (none, when `exactly`)."""
    if exactly and sum(needs) != sum(free):
        return False
    needs = sorted((x for x in needs if x), reverse=True)

    @functools.cache
    def fill(j: int, left: tuple) -> bool:
        return j == len(needs) or any(fill(j + 1, rest) for rest in takes(left, needs[j]))

    return fill(0, tuple(sorted(free)))


def read_in_some_order(got: list[dict], rows: list[dict], order: Order, weight: str) -> None:
    """`got` holds some of `rows`, the rows (the oracle's, in its order) that
    a `shift(1)` of `i` and a `cum_sum` of the positive `weight` read in one
    pass, with their values as `p` and `c`; a later filter dropped the
    others. Asserts that one order of all of `rows`, the declared order with
    each run of ties in some order, gives every one of those values.

    Such an order reads the runs one after another, so each run is solved
    on its own. Within a run the cumulative sums are increasing and place
    the rows `got` holds; between two of them stand rows it dropped, whose
    weights fill the difference of their sums, and the last of which is the
    second one's predecessor. A run's first row reads the last row of the run
    before. Rows that no predecessor names fill the gaps that remain, which
    is a search over their weights."""
    runs = tie_runs(rows, order)
    run_of = {row["i"]: n for n, run in enumerate(runs) for row in run}
    w = {row["i"]: row[weight] for row in rows}
    assert all(x > 0 for x in w.values())
    shown = {row["i"]: row for row in got}
    assert len(shown) == len(got) and set(shown) <= set(run_of), "not the oracle's rows"
    for row in got:
        assert isinstance(row["c"], int), f"row {row['i']} has no cumulative sum"
    named = [row["p"] for row in got if row["p"] is not None]
    assert len(named) == len(set(named)), "two rows read the same predecessor"

    before = 0  # the weight of the runs before the current one
    solved = []  # per run: its dropped rows, the gaps to fill, its last row shown
    ends_with: dict = {}  # run -> the row the next run's first row read
    for n, run in enumerate(runs):
        ids = {row["i"] for row in run}
        seen = sorted((shown[i] for i in ids if i in shown), key=lambda r: r["c"])
        dropped = ids - set(shown)
        needs = []
        last_c = before
        for j, row in enumerate(seen):
            gap = row["c"] - w[row["i"]] - last_c
            p = row["p"]
            assert gap >= 0, f"row {row['i']}: cumulative sum out of its run's range"
            if gap == 0 and j > 0:
                assert p == seen[j - 1]["i"], f"row {row['i']} read {p}, not the row before it"
            elif gap == 0 and n == 0:
                assert p is None, f"the first row {row['i']} read {p}"
            elif gap == 0:
                assert p is not None and run_of.get(p) == n - 1, f"row {row['i']} read {p}, not of the run before"
                ends_with[n - 1] = p
            else:
                assert p in dropped, f"row {row['i']} read {p}, not a dropped row of its run"
                needs.append(gap - w[p])
                assert needs[-1] >= 0, f"row {row['i']}: cumulative sum short of its predecessor's"
            last_c = row["c"]
        before += sum(w[i] for i in ids)
        assert last_c <= before, f"run {n}: cumulative sum beyond its run's"
        solved.append((dropped, needs, seen[-1]["i"] if seen else None))

    pinned = set(named)  # each dropped row a predecessor names stands where it names
    for n, (dropped, needs, last) in enumerate(solved):
        free = [w[i] for i in dropped - pinned]
        end = ends_with.get(n)
        if end is not None and end in shown:
            assert end == last, f"run {n + 1} read {end}, not the last row of the run before"
        assert can_fill(needs, free, exactly=end is not None and end in shown), f"run {n}: no order gives these sums"


def check_rank(check):
    """`check`, then the `rank` column `q`, which no tie order changes."""

    def both(got, s, want, order):
        same_by_row("q")(got, s, want, order)
        check(got, s, want, order)

    return both


# The weaker guarantee of each pipeline of `SPLIT_AND_MERGED` and `OWN_ORDER`.
WEAKER = {
    # The window reads the ties after the split and merge.
    "derive_then_window": lambda got, s, want, order: read_order(got, s, order),
    # The window reads the stable order; only the steps after it reorder.
    "window_then_filter": same_by_row("p"),
    "window_then_derive": same_by_row("c", "y"),
    # The windows read the ties after the split and merge, and a later
    # filter drops rows they read.
    "realistic": lambda got, s, want, order: read_in_some_order(got, realistic_read(s), order, "y"),
    "shift_partition_by": lambda got, s, want, order: read_order(got, s, order, part="g"),
    "row_number_partition_by": lambda got, s, want, order: numbered_in_some_order(got, s, order, "g"),
    # The shift reads the stable order; the rows come back in `rank`'s.
    "shift_beside_own_order_by": same_by_row("p", "q"),
    "shift_after_own_order_by": check_rank(lambda got, s, want, order: read_order(got, s, order)),
}

# Pipelines whose windows may read ties in another order than the input's.
READ_REORDERED = {
    "derive_then_window",
    "realistic",
    "shift_partition_by",
    "row_number_partition_by",
    "shift_after_own_order_by",
}


def check_some_tie_order(name: str, got: list[dict], s: list[dict], order: Order) -> None:
    """What every pipeline of `SPLIT_AND_MERGED` and `OWN_ORDER` returns at
    every layout: the oracle's rows, each once, in the declared order with
    ties in some order, and window values that are the oracle's where the
    window read the stable order, and otherwise those of an order of the
    rows it read that puts only ties in another one (contract §9.1's
    unspecified ties, even where that order is not the input's)."""
    want = {**SPLIT_AND_MERGED, **OWN_ORDER}[name].oracle(s)
    by_i = {row["i"]: row for row in want}
    assert sorted(row["i"] for row in got) == sorted(by_i), "not the oracle's rows"
    # A pipeline may have selected the keys away: read them from the oracle.
    assert [order.key_of(by_i[row["i"]]) for row in got] == [order.key_of(row) for row in want], "declared order lost"
    WEAKER[name](got, s, want, order)


def run_and_check(name: str, t: SeqFrame, s: list[dict], order: Order) -> None:
    """Run pipeline `name` over the sorted table `t`; assert its weaker
    guarantee, then raise `TieOrderLost` unless it is the oracle's result."""
    pipe = {**SPLIT_AND_MERGED, **OWN_ORDER}[name]
    got = layouts.plain_types(pipe.run(t).to_arrow()).to_pylist()
    check_some_tie_order(name, got, s, order)
    same_as_oracle(name, expected(got, pipe.columns), expected(pipe.oracle(s), pipe.columns))


@pytest.mark.parametrize("name", list(SPLIT_AND_MERGED) + list(OWN_ORDER))
@pytest.mark.parametrize("partitions,batch_size,source,order_id", GRID)
def test_ties_through_windows_that_lose_them(
    request, tmp_path, partitions, batch_size, source, order_id, name
):
    """The pipelines #562 found to lose the tie order: the weaker guarantee
    at every layout, then the stronger statement, `xfail` (on `TieOrderLost`
    only) where they lose it."""
    if name in OWN_ORDER or splits_and_merges(partitions, batch_size):
        request.applymarker(LOSES_TIES)
    with pinned_engine(target_partitions=partitions, batch_size=batch_size):
        t, s, order = sorted_table(tmp_path, source, order_id)
        run_and_check(name, t, s, order)


@LOSES_TIES
@pytest.mark.parametrize("name", ["derive_then_window", "window_then_filter"])
def test_split_and_merge_at_the_default_batch_size(name):
    """The split and merge is not about small batches: 20,000 rows at the
    default batch size, on two partitions, lose the ties as well."""
    n = 20_000
    rows = [{"i": i, "k": i % 2, "s": None, "g": i % 3, "v": i % 50 + 1} for i in range(n)]
    order = ORDERS["k_asc"]
    with pinned_engine(target_partitions=2):
        t = order.sort(SeqFrame.from_arrow(pa.Table.from_pylist(rows, schema=SCHEMA)))
        run_and_check(name, t, order.stable(rows), order)


# --- the weaker guarantee's checks, on results built by hand -----------------


def ties_reversed(rows: list[dict], order: Order) -> list[dict]:
    """`rows` (sorted by `order`) with each run of ties reversed: an order
    the weaker guarantee admits that is not the input's."""
    return [row for run in tie_runs(rows, order) for row in reversed(run)]


@pytest.mark.parametrize("name", list(SPLIT_AND_MERGED) + list(OWN_ORDER))
def test_weaker_guarantee_checks_window_values(name):
    """The weaker guarantee admits the oracle's result, and the same rows
    with ties in another order (read in it, where the pipeline's windows
    may read ties in another order); it refuses every window value NULL."""
    order = ORDERS["s_desc_k_asc"]
    s = order.stable(input_rows(seed=7))
    pipe = {**SPLIT_AND_MERGED, **OWN_ORDER}[name]
    want = pipe.oracle(s)
    check_some_tie_order(name, want, s, order)

    if name in READ_REORDERED:
        reordered = pipe.oracle(ties_reversed(s, order))
    else:
        position = {row["i"]: n for n, row in enumerate(ties_reversed(s, order))}
        reordered = sorted(want, key=lambda row: position[row["i"]])
    assert expected(reordered, pipe.columns) != expected(want, pipe.columns)
    check_some_tie_order(name, reordered, s, order)

    windows = [c for c in pipe.columns if c != "i"]
    nulled = [{**row, **dict.fromkeys(windows)} for row in reordered]
    with pytest.raises(AssertionError):
        check_some_tie_order(name, nulled, s, order)


def rows_of(keys: list, part: list | None = None, weights: list | None = None) -> list[dict]:
    """Rows numbered 0, 1, ... with keys `k`, partitions `g` and weights `y`."""
    return [
        {"i": i, "k": k, "g": part[i] if part else 0, "y": weights[i] if weights else 1}
        for i, k in enumerate(keys)
    ]


def windows_over(rows: list[dict], ids: list[int]) -> list[dict]:
    """`shift(1)` of `i` as `p` and `cum_sum` of `y` as `c`, over `rows`
    read in the order `ids`."""
    by_i = {row["i"]: row for row in rows}
    return o_cum_sum(o_shift([by_i[i] for i in ids], "p", "i"), "c", "y")


def with_p(rows: list[dict], p: dict) -> list[dict]:
    return [{**row, "p": p[row["i"]]} for row in rows]


K_ASC = ORDERS["k_asc"]


@pytest.mark.parametrize(
    "keys,part,p",
    [
        # Two partitions of rows tied on every key, read in reverse.
        ([5, 5, 5, 5], [0, 0, 1, 1], {1: None, 0: 1, 3: None, 2: 3}),
        ([1, 2, 2, 3], None, {0: None, 2: 0, 1: 2, 3: 1}),
    ],
)
def test_read_order_admits_ties_in_another_order(keys, part, p):
    rows = rows_of(keys, part)
    read_order(with_p(rows, p), rows, K_ASC, "g" if part else None)


@pytest.mark.parametrize(
    "keys,part,p,reason",
    [
        # #562 R1-F1: the rows of the partitions [0, 1] and [2, 3], all tied,
        # read as [0, 3] and [2, 1]: each predecessor of the other partition.
        ([5, 5, 5, 5], [0, 0, 1, 1], {0: None, 3: 0, 2: None, 1: 2}, "row [13] read [02], not of its partition"),
        ([5, 5, 5, 5], [0, 0, 1, 1], {0: None, 1: None, 2: 3, 3: 2}, "two first rows in partition 0"),
        # A partition all of whose rows have a predecessor.
        ([5, 5, 5, 5], [0, 0, 1, 1], {0: None, 1: 0, 2: 3, 3: 2}, "a partition with no first row"),
        # A cycle beside the chain: rows 2 and 3 are never reached.
        ([5, 5, 5, 5], None, {0: None, 1: 0, 2: 3, 3: 2}, "partition None not read whole"),
        ([5, 5], None, {0: None, 1: 9}, "row 1 read 9, not of its partition"),
        ([5, 5, 5], None, {0: None, 1: 0, 2: 0}, "two rows read 0"),
        # Keys out of the declared order: 2 read before 1.
        ([1, 2], None, {1: None, 0: 1}, "partition None out of order"),
        ([5, 5], None, {0: None, 1: None}, "two first rows in partition None"),
    ],
)
def test_read_order_refuses(keys, part, p, reason):
    rows = rows_of(keys, part)
    with pytest.raises(AssertionError, match=reason):
        read_order(with_p(rows, p), rows, K_ASC, "g" if part else None)


# Three runs of ties: rows 0-3 (k = 1), 4-6 (k = 2), 7-9 (k = 3).
KEYS = [1, 1, 1, 1, 2, 2, 2, 3, 3, 3]
WEIGHTS = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]


def shown(windows: list[dict], kept: set[int]) -> list[dict]:
    return [row for row in windows if row["i"] in kept]


@pytest.mark.parametrize(
    "ids,kept",
    [
        (list(range(10)), {0, 2, 5, 9}),
        ([3, 1, 0, 2, 6, 4, 5, 9, 7, 8], {1, 2, 4, 7}),
        ([3, 1, 0, 2, 6, 4, 5, 9, 7, 8], {2, 6, 8}),
        ([2, 1, 3, 0, 5, 6, 4, 8, 7, 9], set(range(10))),
        ([2, 1, 3, 0, 5, 6, 4, 8, 7, 9], set()),
    ],
)
def test_read_in_some_order_admits_ties_in_another_order(ids, kept):
    rows = rows_of(KEYS, weights=WEIGHTS)
    got = shown(windows_over(rows, ids), kept)
    # In the order the filter returned them, which need not be the read one.
    read_in_some_order(sorted(got, key=lambda row: row["i"]), rows, K_ASC, "y")


def change(rows: list[dict], i: int, **values) -> list[dict]:
    return [{**row, **values} if row["i"] == i else row for row in rows]


# Read as [3, 1, 0, 2 | 6, 4, 5 | 9, 7, 8]; a filter keeps rows 1, 2, 5, 6
# and 8, whose (p, c) are 1: (3, 60), 2: (0, 100), 6: (2, 170), 5: (4, 280)
# and 8: (7, 550).
READ = [3, 1, 0, 2, 6, 4, 5, 9, 7, 8]
KEPT = {1, 2, 5, 6, 8}


def got_c(rows: list[dict], i: int) -> int:
    return next(row["c"] for row in rows if row["i"] == i)


@pytest.mark.parametrize(
    "edit,reason",
    [
        (lambda got: [{**row, "p": None, "c": None} for row in got], "no cumulative sum"),
        # Row 6 reads the row before its run, so its sum is fixed to 170.
        (lambda got: change(got, 6, c=180), "row 6 read 2, not a dropped row"),
        (lambda got: change(change(got, 5, c=170), 6, c=280), "row 5: cumulative sum short of its predecessor's"),
        (lambda got: change(got, 8, p=1), "row 8 read 1, not a dropped row of its run"),
        (lambda got: change(got, 2, p=None), "row 2 read None"),
        (lambda got: change(got, 6, p=9), "row 6 read 9, not of the run before"),
        # Row 1 of the run before is no one's predecessor, but not its last.
        (lambda got: change(got, 6, p=1), "run 1 read 1, not the last row"),
        (lambda got: change(got, 2, p=3), "two rows read the same predecessor"),
        # At 540, row 8 leaves 90 for dropped rows before row 7, its
        # predecessor: only row 9 (100) is free.
        (lambda got: change(got, 8, c=540), "run 2: no order gives these sums"),
        (lambda got: change(got, 8, c=got_c(got, 8) + 100), "beyond its run's"),
    ],
)
def test_read_in_some_order_refuses(edit, reason):
    rows = rows_of(KEYS, weights=WEIGHTS)
    got = shown(windows_over(rows, READ), KEPT)
    assert [(row["p"], row["c"]) for row in sorted(got, key=lambda r: r["c"])] == [
        (3, 60), (0, 100), (2, 170), (4, 280), (7, 550)
    ]
    read_in_some_order(got, rows, K_ASC, "y")
    with pytest.raises(AssertionError, match=reason):
        read_in_some_order(edit(got), rows, K_ASC, "y")


# --- a window's own `order_by` over a table whose order is defined ----------

BY_V = Order(("v",), (False,), (True,))


def v_rows() -> list[dict]:
    """40 rows in table order `i`, with three values of `v`, tied heavily."""
    rng = random.Random(3)
    return [{"i": i, "v": rng.randrange(3)} for i in range(40)]


def o_row_number_by_v(rows: list[dict]) -> list[dict]:
    """`row_number().over(order_by="v")` over `rows` in table order, ties
    numbered in table order (the oracle's stable sort by `v`)."""
    n_of = {row["i"]: n for n, row in enumerate(BY_V.stable(rows), start=1)}
    return [{**row, "n": n_of[row["i"]]} for row in rows]


def numbered_by_own_order(got: list[dict], rows: list[dict]) -> None:
    """The weaker guarantee of `row_number().over(order_by="v")` over
    `rows`, sorted by the unique `i`: every row once, in table order, with
    its own `v`, and the numbers 1 to N in ascending `v`, ties numbered in
    some order."""
    pairs = [(row["i"], row["v"]) for row in rows]
    assert [(row["i"], row["v"]) for row in got] == pairs, "not the table's rows in its order"
    numbered_in_some_order(got, rows, BY_V, None)


@LOSES_TIES
def test_over_order_by_ties_follow_table_order():
    """Rows that tie on a window's `order_by`, over a table whose order is
    defined: contract §9.1 leaves their order unspecified only where the
    input order is not, so `row_number` should number them in table order.
    The weaker guarantee first, then `TieOrderLost` where ties are numbered
    in another order."""
    rows = v_rows()
    t = SeqFrame.from_arrow(pa.Table.from_pylist(rows)).sort("i")
    got = layouts.plain_types(t.derive(n=lambda r: row_number().over(order_by="v")).to_arrow()).to_pylist()
    numbered_by_own_order(got, rows)
    same_as_oracle("row_number over its own order_by", got, o_row_number_by_v(rows))


def test_numbered_by_own_order_admits_ties_in_another_order():
    rows = v_rows()
    want = o_row_number_by_v(rows)
    numbered_by_own_order(want, rows)
    position = {row["i"]: n for n, row in enumerate(ties_reversed(BY_V.stable(rows), BY_V))}
    n_of = {row["i"]: n for n, row in enumerate(sorted(rows, key=lambda r: position[r["i"]]), start=1)}
    reordered = [{**row, "n": n_of[row["i"]]} for row in rows]
    assert reordered != want
    numbered_by_own_order(reordered, rows)
    with pytest.raises(TieOrderLost):
        same_as_oracle("reordered", reordered, want)


def swap_n(rows: list[dict], a: int, b: int) -> list[dict]:
    n = {row["i"]: row["n"] for row in rows}
    n[a], n[b] = n[b], n[a]
    return [{**row, "n": n[row["i"]]} for row in rows]


def first_with_v(rows: list[dict], v: int) -> int:
    return next(row["i"] for row in rows if row["v"] == v)


@pytest.mark.parametrize(
    "edit,reason",
    [
        (lambda got: [{**row, "n": None} for row in got], "not numbered"),
        # Two rows of unequal `v` swap numbers: not ascending `v`.
        (lambda got: swap_n(got, first_with_v(got, 0), first_with_v(got, 2)), "out of order"),
        (lambda got: [{**row, "n": row["n"] + 1} for row in got], "numbered wrong"),
        (lambda got: change(got, first_with_v(got, 1), n=1), "numbered wrong"),
        (lambda got: got[:-1], "not the table's rows"),
        (lambda got: got + got[:1], "not the table's rows"),
        (lambda got: got[1:] + got[:1], "not the table's rows"),
        (lambda got: change(got, 5, v=99), "not the table's rows"),
    ],
)
def test_numbered_by_own_order_refuses(edit, reason):
    rows = v_rows()
    got = o_row_number_by_v(rows)
    numbered_by_own_order(got, rows)
    with pytest.raises(AssertionError, match=reason) as raised:
        numbered_by_own_order(edit(got), rows)
    assert not isinstance(raised.value, TieOrderLost)


# --- the expected failures ---------------------------------------------------


def test_every_expected_failure_is_lost_tie_order():
    """`LOSES_TIES` expects `TieOrderLost` alone, and is the only `xfail`
    this module's code names: every expected failure, static, applied by
    `request.applymarker` or given to a parameter, goes through it, so no
    other failure of a test that loses the tie order is reported as
    expected."""
    assert LOSES_TIES.kwargs == {"reason": OUTSIDE_GUARANTEE, "raises": TieOrderLost, "strict": False}
    assert LOSES_TIES.args == ()
    with open(__file__, encoding="utf-8") as f:
        tokens = list(tokenize.generate_tokens(io.StringIO(f.read()).readline))
    names = [(tok.start[0], tok.string) for tok in tokens if tok.type == tokenize.NAME]
    xfails = [line for line, name in names if name in {"xfail", "skip", "skipif", "importorskip"}]
    defined = [line for line, name in names if name == "LOSES_TIES"][0]
    assert xfails == [defined], f"an xfail or skip other than LOSES_TIES, at lines {xfails}"
    module = sys.modules[__name__]
    for name in dir(module):
        fn = getattr(module, name)
        for mark in getattr(fn, "pytestmark", []) if name.startswith("test_") else []:
            assert mark.name != "xfail" or mark is LOSES_TIES.mark, name
