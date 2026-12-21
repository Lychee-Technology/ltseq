"""`tail(n)` is a plan that reads its input once (#582).

`tail` counted the rows with `len()` at the call, executing the input
there, and then sliced from `count - n`, so a sorted table was sorted twice
and the slice asked the sort for every row. Now building a tail executes
nothing, and reading it reads the input once and keeps the last `n` rows.
The Rust tests in `src/ops/tail.rs` count the reads of an instrumented
source (one per partition, each row once, after a filter too) and check
what the tail holds; these tests check its rows.

Each result is compared with the suffix of the whole table read in its
declared order: with ties, NULLs and mixed directions in the key, at every
engine layout (partition counts 1, 2 and twice the CPU count, batch sizes
1, 7 and the default) and on in-memory and Parquet inputs of one and many
parts; for `n` of 0, 1, more than the rows and in between; and for chained
tails, a filter, select or derive on either side of the tail, and a sort on
another key after it. A table without a declared order is read in the
order of its plan on one partition, as `sort` reads its input, which is
the order of its rows in these inputs.

Review round 1 of #584 added three more: rows tied on the declared keys
keep their order through a filter, select or derive after a tail and into
the next tail (R1-F1); the rows a tail returns keep no buffer of its input,
a list's elements and a dictionary's values included (R1-F2); and hundreds
of chained tails, consecutive or with a filter between them, plan, print
and read without crashing the interpreter (R1-F3). Round 2 added one: a
tail of chunks whose dictionaries do not fit one returns them apart
(R2-F1). Round 3 added one: an ordered dictionary stays ordered and ranks
its values as before, at the top and nested (R3-F1). Round 4 added one: so
do chunks whose ordered dictionaries differ (R4-F1). Round 5 added one:
those that cannot share a dictionary take space for the rows kept (R5-F1).
Round 6 added one: ranking them reads long values where they are (R6-F1).
"""

from __future__ import annotations

import struct
import subprocess
import sys
import textwrap

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from ltseq import LTSeq
from ltseq._testing import pinned_engine

from . import layouts

N = 100
INPUTS = ("one_batch", "many_batches", "parquet_row_groups", "parquet_files")
COUNTS = (0, 1, 3, 5, N // 2, N - 1, N, N + 7)


def rows(n: int) -> pa.Table:
    """`a` holds runs of three equal values and five NULLs; `b` is unique,
    and so is `id`, which names each row. The rows are shuffled, so a sort
    by `a` keeps the shuffled order within each run."""
    ids = np.arange(n, dtype=np.int64)
    a = pa.array([None if i % 20 == 7 else int(i // 3) for i in range(n)], pa.int64())
    b = (ids * 7919) % (n * 11)
    table = pa.table({"id": ids, "a": a, "b": b})
    return table.take(np.random.default_rng(582).permutation(n))


def suffix(table: pa.Table, n: int) -> pa.Table:
    return table.slice(max(0, table.num_rows - n))


def assert_same(actual: pa.Table, expected: pa.Table, what: str) -> None:
    assert actual.column_names == expected.column_names, what
    assert actual.to_pylist() == expected.to_pylist(), what


ORDERS = {
    "a": lambda t: t.sort("a"),
    "a desc": lambda t: t.sort("a", desc=True),
    "a nulls first": lambda t: t.sort("a", nulls_last=False),
    "a desc, b": lambda t: t.sort("a", "b", desc=[True, False]),
}


@pytest.mark.parametrize("layout", INPUTS)
def test_a_tail_is_the_suffix_of_the_table_in_its_declared_order(layout, engine_layout, tmp_path):
    t = layouts.build(layout, rows(N), tmp_path / "input")
    for name, order in ORDERS.items():
        s = order(t)
        whole = s.to_arrow()
        for n in COUNTS:
            what = f"{name}.tail({n})"
            tail = s.tail(n)
            assert tail.sort_keys == s.sort_keys, what
            assert_same(tail.to_arrow(), suffix(whole, n), what)
            assert len(tail) == tail.count() == min(n, N), what
        assert_same(s.tail(10).tail(3).to_arrow(), suffix(whole, 3), f"{name}.tail(10).tail(3)")
        assert_same(s.tail(3).tail(10).to_arrow(), suffix(whole, 3), f"{name}.tail(3).tail(10)")
        assert_same(
            s.tail(30).head(4).to_arrow(), suffix(whole, 30).slice(0, 4), f"{name}.tail(30).head(4)"
        )


@pytest.mark.parametrize("layout", INPUTS)
def test_what_follows_a_tail_reads_the_tails_rows(layout, engine_layout, tmp_path):
    t = layouts.build(layout, rows(N), tmp_path / "input")
    s = t.sort("a", desc=True)
    whole = s.to_arrow()
    last = suffix(whole, 7)
    by_b = last.sort_by("b")

    assert_same(s.tail(7).sort("b").to_arrow(), by_b, "sort(b)")
    assert s.tail(7).sort("b").tail(2).to_arrow().to_pylist() == suffix(by_b, 2).to_pylist()
    assert_same(
        s.tail(7).filter(lambda r: r.b % 2 == 0).to_arrow(),
        last.filter(pc.equal(pc.bit_wise_and(last["b"], 1), 0)),
        "tail().filter()",
    )
    assert_same(s.tail(7).select("id", "a").to_arrow(), last.select(["id", "a"]), "select")
    derived = s.tail(7).derive(z=lambda r: r.b * 2).to_arrow()
    assert derived.column("id").to_pylist() == last.column("id").to_pylist()
    assert derived.column("z").to_pylist() == [b * 2 for b in last.column("b").to_pylist()]
    # A window over the declared order and one with its own order, over the
    # tail's rows only.
    shifted = s.tail(7).derive(prev=lambda r: r.id.shift(1)).to_arrow()
    assert shifted.column("prev").to_pylist() == [None] + last.column("id").to_pylist()[:-1]
    filtered = whole.filter(pc.equal(pc.bit_wise_and(whole["b"], 1), 1))
    assert_same(
        s.filter(lambda r: r.b % 2 == 1).tail(6).to_arrow(), suffix(filtered, 6), "filter().tail()"
    )
    assert_same(
        s.select("b", "id").tail(4).to_arrow(), suffix(whole.select(["b", "id"]), 4), "select().tail()"
    )


@pytest.mark.parametrize("layout", ["one_batch", "many_batches", "parquet_files"])
def test_a_tail_of_a_table_without_a_declared_order(layout, engine_layout, tmp_path):
    """Its order is its plan's on one partition, here its rows' order."""
    input_rows = rows(N)
    t = layouts.build(layout, input_rows, tmp_path / "input")
    for n in COUNTS:
        tail = t.tail(n)
        assert tail.sort_keys is None
        assert_same(tail.to_arrow(), suffix(input_rows, n), f"tail({n})")
    odd = input_rows.filter(pc.equal(pc.bit_wise_and(input_rows["b"], 1), 1))
    assert_same(
        t.filter(lambda r: r.b % 2 == 1).tail(5).to_arrow(), suffix(odd, 5), "filter().tail()"
    )
    assert_same(t.tail(9).sort("b").to_arrow(), suffix(input_rows, 9).sort_by("b"), "sort(b)")
    assert_same(t.tail(9).tail(2).to_arrow(), suffix(input_rows, 2), "tail(9).tail(2)")


def test_a_tail_of_no_rows(engine_layout):
    empty = rows(N).slice(0, 0)
    for t in (LTSeq.from_arrow(empty), LTSeq.from_arrow(empty).sort("a")):
        for n in (0, 5):
            result = t.tail(n).to_arrow()
            assert result.num_rows == 0
            assert result.column_names == ["id", "a", "b"]
    t = LTSeq.from_arrow(rows(N)).sort("a")
    assert t.filter(lambda r: r.b < 0).tail(5).to_arrow().num_rows == 0
    assert t.tail(0).to_arrow().column_names == ["id", "a", "b"]


def test_building_a_tail_executes_nothing():
    """A plan that fails when executed still builds its tail: the failure
    comes when the tail is read."""
    t = LTSeq.from_arrow(pa.table({"x": [3, 1, 2], "s": ["1", "two", "3"]}))
    failing = t.derive(k=lambda r: r.s.cast("int32"))
    for shape in (failing, failing.sort("x"), failing.filter(lambda r: r.x > 0)):
        tail = shape.tail(2)
        with pytest.raises(ValueError, match="Cast error"):
            tail.to_arrow()
    with pytest.raises(ValueError, match="Cast error"):
        failing.sort("x").tail(0).to_arrow()


def test_tail_checks_its_argument():
    t = LTSeq.from_arrow(rows(10)).sort("a")
    with pytest.raises(ValueError, match="non-negative"):
        t.tail(-1)
    assert t.tail(2**70).to_arrow().num_rows == 10


def test_the_plan_of_a_tail_reads_the_sort_once():
    """`sort("a").tail(5)` sorts the whole input once, with no top-k and no
    limit, and keeps its last 5 rows (#345)."""
    t = LTSeq.from_arrow(rows(N)).sort("a")
    _, physical = t.tail(5).explain_plan()
    assert "TailExec: n=5" in physical, physical
    assert "GlobalLimitExec" not in physical, physical
    assert "TopK" not in physical and "fetch=" not in physical, physical
    assert physical.count("SortExec") == 1, physical
    operators = t.tail(5)._explain_pipeline()["operator_counts"]
    assert operators.get("TailExec") == 1, operators
    assert operators.get("SortExec") == 1, operators
    # A read of the tail adds no sort above it.
    _, physical = t.tail(5).select("id", "a").explain_plan()
    assert physical.count("SortExec") == 1, physical


def tied(n: int) -> pa.Table:
    """`a` in runs of 60 equal values, so a run spans batches and
    partitions; `id` numbers the rows in input order."""
    a = pa.array([i // 60 for i in range(n)], pa.int64())
    return pa.table({"a": a, "id": np.arange(n)})


TIE_ORDERS = {
    "a": (lambda t: t.sort("a"), [("a", "ascending")]),
    "a desc": (lambda t: t.sort("a", desc=True), [("a", "descending")]),
}

AFTER_A_TAIL = {
    "filter": (
        lambda t: t.filter(lambda r: r.id % 3 != 0),
        lambda t: t.filter(pc.not_equal(pc.remainder(t["id"], 3), 0)),
    ),
    "derive": (
        lambda t: t.derive(z=lambda r: r.id + 1),
        lambda t: t.append_column("z", pc.add(t["id"], 1)),
    ),
    "select": (lambda t: t.select("id", "a"), lambda t: t.select(["id", "a"])),
    "filter, derive": (
        lambda t: t.filter(lambda r: r.id % 3 != 0).derive(z=lambda r: r.id + 1),
        lambda t: (lambda f: f.append_column("z", pc.add(f["id"], 1)))(
            t.filter(pc.not_equal(pc.remainder(t["id"], 3), 0))
        ),
    ),
}


def check_ties(t: LTSeq, input_rows: pa.Table) -> None:
    for name, (order, keys) in TIE_ORDERS.items():
        s = order(t)
        # pyarrow's sort is stable: ties keep their input order.
        whole = input_rows.take(pc.sort_indices(input_rows, sort_keys=keys))
        for after, (ours, theirs) in AFTER_A_TAIL.items():
            what = f"{name}: tail(150).{after}"
            middle = theirs(suffix(whole, 150))
            assert_same(ours(s.tail(150)).to_arrow(), middle, what)
            tail = ours(s.tail(150)).tail(5)
            assert_same(tail.to_arrow(), suffix(middle, 5), f"{what}.tail(5)")
            even = ours(s.tail(150)).tail(40).filter(lambda r: r.id % 2 == 0).tail(4)
            last = suffix(middle, 40)
            assert_same(
                even.to_arrow(),
                suffix(last.filter(pc.equal(pc.remainder(last["id"], 2), 0)), 4),
                f"{what}.tail(40).filter().tail(4)",
            )


@pytest.mark.parametrize("layout", INPUTS)
def test_ties_keep_their_order_through_what_follows_a_tail(layout, engine_layout, tmp_path):
    """R1-F1: a filter or derive after a tail was read on several
    partitions and merged by the declared keys alone, so the next tail
    took rows tied on them in any order."""
    input_rows = tied(300)
    check_ties(layouts.build(layout, input_rows, tmp_path / "input"), input_rows)


def test_ties_keep_their_order_at_eight_partitions_and_batches_of_seven():
    """The review's case: 200 rows equal on `a`, 8 partitions, batches of 7."""
    with pinned_engine(target_partitions=8, batch_size=7):
        t = LTSeq.from_arrow(pa.table({"a": [1] * 200, "id": list(range(200))}))
        filtered = t.sort("a").tail(100).filter(lambda r: r.id > 100).tail(5)
        assert filtered.to_arrow().column("id").to_pylist() == [195, 196, 197, 198, 199]
        derived = t.sort("a").tail(100).derive(z=lambda r: r.id + 1).tail(5)
        assert derived.to_arrow().column("id").to_pylist() == [195, 196, 197, 198, 199]
        check_ties(t, t.to_arrow())


def test_the_rows_a_tail_returns_keep_no_buffer_of_their_input():
    """R1-F2: two rows of a list column kept the input's 100,000 elements,
    and two rows of a dictionary column its 100,000 values."""
    n = 100_000
    lists = pa.array(
        [None if i % 9 == 4 else [i, None] for i in range(n)], pa.list_(pa.int64())
    )
    words = pa.array([None if i % 13 == 6 else str(i / 7) for i in range(n)]).dictionary_encode()
    views = pa.array(
        [f"a value long enough for a view buffer {i}" for i in range(n)], pa.string_view()
    )
    structs = pa.StructArray.from_arrays([lists, words], names=["l", "d"])
    columns = {"id": np.arange(n), "lists": lists, "words": words, "views": views}
    table = pa.table({**columns, "structs": structs})
    whole = LTSeq.from_arrow(table)
    # A table without a declared order has its rows' order under a tail;
    # read whole, it may not (docs/reference/limitations.md), so the
    # expected rows come from the input.
    rows = table.to_pylist()
    cases = (
        (whole, rows),
        (whole.sort("id", desc=True), rows[::-1]),
        (
            whole.filter(lambda r: r.words.is_not_null()),
            [r for r in rows if r["words"] is not None],
        ),
    )
    for t, expected in cases:
        for k in (1, 2, 30):
            result = t.tail(k).to_arrow()
            want = expected[-k:]
            assert result.schema == table.schema
            # Values and NULLs at every level, and the types.
            assert result.to_pylist() == want
            for name in table.column_names:
                nulls = sum(row[name] is None for row in want)
                assert result.column(name).null_count == nulls, name
            # A few rows of each column, not the input's megabytes.
            assert result.get_total_buffer_size() < 64 * 1024, result.get_total_buffer_size()
    dictionary = whole.tail(2).to_arrow().column("words").chunk(0)
    assert len(dictionary.dictionary) <= 2


def test_chunks_whose_dictionaries_do_not_fit_one_are_returned_apart():
    """R2-F1: two chunks of 100 dictionary values with int8 indices, no
    value shared, hold 200 values that one int8 dictionary cannot. The tail
    combined its batches into one array and failed from 129 values on."""
    chunks = [
        pa.DictionaryArray.from_arrays(
            pa.array(range(100), pa.int8()), pa.array([f"{c}-{i}" for i in range(100)])
        )
        for c in range(2)
    ]
    table = pa.table({"d": pa.chunked_array(chunks), "id": np.arange(200)})
    rows = table.to_pylist()
    with pinned_engine(target_partitions=1, batch_size=7):
        t = LTSeq.from_arrow(table)
        for k in (128, 129, 150, 200, 500):
            result = t.tail(k).to_arrow()
            assert result.schema == table.schema, k
            assert result.to_pylist() == rows[-k:], k
        # What follows the tail reads its rows in order. (A sort of these
        # chunks fails before a tail sees them: DataFusion's sort combines
        # its input's batches into one array.)
        kept = t.tail(150).filter(lambda r: r.id % 2 == 0)
        assert kept.to_arrow().to_pylist() == [r for r in rows[-150:] if r["id"] % 2 == 0]
        assert t.tail(150).tail(3).to_arrow().column("id").to_pylist() == [197, 198, 199]
    # On several partitions the filter's rows were merged into one array.
    with pinned_engine(target_partitions=8, batch_size=7):
        kept = LTSeq.from_arrow(table).tail(150).filter(lambda r: r.id % 2 == 0)
        assert kept.to_arrow().to_pylist() == [r for r in rows[-150:] if r["id"] % 2 == 0]


RANKS = ["none", "low", "unused", "medium", "high", "top"]
# Two rows of the lowest rank, outside every tail below; then runs, so that
# a batch of seven rows holds one rank and the next a lower one.
RANKED = [0, 0] + [4] * 7 + [1] * 7 + [None, 3, 1, 3, 4, 4, 3]


def ranked_table(chunks: str) -> pa.Table:
    """An ordered dictionary at the top, in a struct and in a list, of
    RANKED: in one chunk, in chunks of one dictionary, in chunks that each
    hold a copy of it, or in chunks whose dictionaries differ in values no
    row uses, put after the others (`extended`) or among them (`mixed`)."""

    def dictionary(keys: list, ranks: pa.Array) -> pa.DictionaryArray:
        return pa.DictionaryArray.from_arrays(pa.array(keys, pa.int8()), ranks, ordered=True)

    ranks = pa.array(RANKS)
    size = len(RANKED) if chunks == "one" else 7
    parts = []
    for start in range(0, len(RANKED), size):
        keys = RANKED[start : start + size]
        own = ranks
        if chunks == "copies":
            own = pa.array(RANKS)
        elif chunks == "extended":
            own = pa.array(RANKS + [f"extra {i}" for i in range(start // 7)])
        elif chunks == "mixed":
            # One more value at another place in each chunk, and `unused`
            # only in the first.
            held = [r for r in RANKS if start == 0 or r != "unused"]
            at = start // 7
            keys = [None if k is None else held.index(RANKS[k]) for k in keys]
            keys = [k if k is None or k < at else k + 1 for k in keys]
            own = pa.array([*held[:at], f"extra {at}", *held[at:]])
        d = dictionary(keys, own)
        s = pa.StructArray.from_arrays([d], names=["d"])
        offsets = pa.array(range(len(keys) + 1), pa.int32())
        ids = pa.array(range(start, start + len(keys)))
        nested = pa.ListArray.from_arrays(offsets, d)
        parts.append(pa.table({"id": ids, "d": d, "s": s, "l": nested}))
    return pa.concat_tables(parts)


def ranked_columns(table: pa.Table) -> dict[str, list[pa.DictionaryArray]]:
    """The dictionary arrays of each column's chunks, nested ones too."""
    return {
        "d": table.column("d").chunks,
        "s": [chunk.field(0) for chunk in table.column("s").chunks],
        "l": [chunk.values for chunk in table.column("l").chunks],
    }


@pytest.mark.parametrize("partitions, batch_size", [(1, 7), (8, 7), (1, None), (8, None)])
@pytest.mark.parametrize("chunks", ["one", "shared", "copies", "extended", "mixed"])
def test_an_ordered_dictionary_stays_ordered_and_keeps_its_ranking(chunks, partitions, batch_size):
    """R3-F1: a tail returned an ordered dictionary unordered, and numbered
    the values kept by their first use, so `low < medium < high` came back
    as `high, medium, low`; and each batch by itself, so pandas joined
    `[high]` and `[low]` into a reversed ranking. On several partitions, a
    filter after the tail returned each value many times over. R4-F1: so did
    chunks whose dictionaries were not equal."""
    table = ranked_table(chunks)
    rows = table.to_pylist()
    with pinned_engine(target_partitions=partitions, batch_size=batch_size):
        t = LTSeq.from_arrow(table)
        for k in (0, 1, 3, 7, 21, 500):
            want = rows[-k:] if k else []
            tail = t.tail(k)
            for what, result in {
                "read": tail.to_arrow(),
                "stream": pa.table(tail),
                "collect": tail.collect().to_arrow(),
                "select": tail.select("id", "d", "s", "l").to_arrow(),
                "filter": tail.filter(lambda r: r.id >= 0).to_arrow(),
                "tail": tail.filter(lambda r: r.id >= 0).tail(500).to_arrow(),
                "slice": tail.slice(0, 500).to_arrow(),
                "rename": tail.rename({"d": "e"}).rename({"e": "d"}).to_arrow(),
                "derive": tail.derive(z=lambda r: r.id + 1).select("id", "d", "s", "l").to_arrow(),
            }.items():
                where = (what, k)
                assert result.schema == table.schema, where
                # Arrow's schema equality is asked again of the flag.
                assert result.schema.field("d").type.ordered, where
                assert result.schema.field("s").type.field(0).type.ordered, where
                assert result.schema.field("l").type.value_type.ordered, where
                assert result.to_pylist() == want, where
                # The ranks the rows use, in their order, in every chunk.
                used = {row["d"] for row in want} - {None}
                for name, arrays in ranked_columns(result).items():
                    for array in arrays:
                        assert array.type.ordered, (*where, name)
                        ranks = array.dictionary.to_pylist()
                        assert ranks == [r for r in RANKS if r in used], (*where, name)
                if k:
                    category = result.column("d").to_pandas().cat
                    assert category.ordered, where
                    assert list(category.categories) == [r for r in RANKS if r in used], where
        after = t.tail(21).sort("id", desc=True).to_arrow()
        assert after.to_pylist() == rows[-21:][::-1]
        if partitions == 1:
            # The sort joins its batches' dictionaries, which must hold no
            # value twice. On several partitions it also merges a dictionary
            # from each one that rows reached, tail or no tail, so a value can
            # come back twice, depending on which partitions read a batch.
            after = after.column("d").to_pandas()
            assert list(after.cat.categories) == ["low", "medium", "high"]


def test_a_tail_of_the_reviewers_ordered_dictionary():
    """The review's case, and a tail that leaves a category out."""
    ranks = pa.array(["low", "medium", "high"])
    d = pa.DictionaryArray.from_arrays(pa.array([0, 2, 1, 0], pa.int8()), ranks, ordered=True)
    t = LTSeq.from_arrow(pa.table({"d": d}))
    for k, kept in ((3, ["low", "medium", "high"]), (2, ["low", "medium"]), (1, ["low"])):
        chunk = t.tail(k).to_arrow().column("d").combine_chunks()
        assert chunk.type == d.type and chunk.type.ordered
        assert chunk.dictionary.to_pylist() == kept
        assert chunk.to_pylist() == d.to_pylist()[-k:]


def ordered_chunks(*chunks: tuple[list, list]) -> pa.Table:
    """An ordered int8 dictionary column `d` of (keys, values) chunks."""
    arrays = [
        pa.DictionaryArray.from_arrays(pa.array(keys, pa.int8()), pa.array(values), ordered=True)
        for keys, values in chunks
    ]
    d = pa.chunked_array(arrays)
    return pa.table({"id": range(len(d)), "d": d})


@pytest.mark.parametrize("partitions", [1, 8])
def test_ordered_chunks_that_differ_in_unused_values_compare_as_before(partitions):
    """R4-F1: the tail returned `[high]`, then `[low, medium]`, which pandas
    joins into `high < low < medium`."""
    low_to_high = ["low", "medium", "high"]
    with pinned_engine(target_partitions=partitions):
        # The review's case.
        extended = ordered_chunks(([0, 2], low_to_high), ([1, 0], [*low_to_high, "extra"]))
        t = LTSeq.from_arrow(extended)
        got, want = t.tail(3).to_pandas()["d"], extended.slice(1).to_pandas()["d"]
        assert list(got) == list(want) == ["high", "medium", "low"]
        assert list(got.cat.categories) == low_to_high
        assert (got.min(), got.max()) == (want.min(), want.max()) == ("low", "high")
        for word in low_to_high:
            assert list(got < word) == list(want < word), word
        assert list(got.sort_values()) == low_to_high

        # The first chunk leaves out `medium`, which only the second ranks:
        # both agree on `low < medium < high`.
        inserted = ordered_chunks(([0, 1], ["low", "high"]), ([1, 0], low_to_high))
        for tail in (
            LTSeq.from_arrow(inserted).tail(3),
            LTSeq.from_arrow(inserted).tail(3).filter(lambda r: r.id > 0),
        ):
            assert list(tail.to_pandas()["d"].cat.categories) == low_to_high


@pytest.mark.parametrize("partitions", [1, 8])
def test_ordered_chunks_that_cannot_share_a_dictionary_rank_as_the_input(partitions):
    """R4-F1: values that do not fit one int8 dictionary, or that two chunks
    rank in opposite ways, stay in their chunks' dictionaries, and pandas
    ranks them as it does in the same rows of the input. The reference is
    the Arrow table's own suffix: a `slice` of rows read on several
    partitions returns them in the order they arrive (R7-F2)."""
    words = [f"w{i:03}" for i in range(200)]
    tables = {
        # Each chunk's rows leave out values that the next one's use.
        "full": ordered_chunks(
            (list(range(99, -1, -3)), words[:100]),
            (list(range(120, 0, -1)), words[50:175]),
            (list(range(99, 9, -1)), words[100:]),
        ),
        "opposed": ordered_chunks(
            ([0, 2], ["low", "medium", "high"]), ([1, 2, 1], ["high", "medium", "low"])
        ),
    }
    with pinned_engine(target_partitions=partitions):
        for name, table in tables.items():
            t = LTSeq.from_arrow(table)
            n = len(table) - 1
            result = t.tail(n).to_arrow()
            assert result.schema == table.schema, name
            assert result.to_pylist() == table.to_pylist()[1:], name
            got, want = t.tail(n).to_pandas()["d"], table.slice(1).to_pandas()["d"]
            used = set(want)
            assert name != "full" or len(used) > 128
            categories = [c for c in want.cat.categories if c in used]
            assert list(got.cat.categories) == categories, name
            assert (got.min(), got.max()) == (want.min(), want.max()), name


def alternating(rows: int, prefix: int) -> pa.Table:
    """`rows` chunks of one row, each with another value, whose ordered
    dictionaries are in turn one array of all the values and its reverse,
    after `prefix` rows of the first."""
    up = pa.array(range(rows), pa.int64())
    down = pa.array(range(rows - 1, -1, -1), pa.int64())

    def chunk(keys: list, values: pa.Array) -> pa.DictionaryArray:
        return pa.DictionaryArray.from_arrays(pa.array(keys, pa.int32()), values, ordered=True)

    chunks = [chunk([0] * prefix, up)] if prefix else []
    chunks += [chunk([i], up) if i % 2 == 0 else chunk([rows - 1 - i], down) for i in range(rows)]
    return pa.table({"d": pa.chunked_array(chunks)})


@pytest.mark.parametrize("partitions", [1, 8])
def test_ordered_chunks_in_opposite_orders_take_space_for_their_rows(partitions):
    """R5-F1: each chunk kept a copy of every value the others use, 8 MB
    for 1,024 rows of an input of 20 KB."""
    sizes = {}
    with pinned_engine(target_partitions=partitions):
        for rows, prefix in [(512, 0), (1024, 0), (1024, 100_000)]:
            table = alternating(rows, prefix)
            t = LTSeq.from_arrow(table)
            result = t.tail(rows).to_arrow()
            assert result.schema == table.schema
            assert result.to_pylist() == table.to_pylist()[-rows:]
            buffers = {
                (b.address, b.size)
                for chunk in result["d"].chunks
                for b in [*chunk.indices.buffers(), *chunk.dictionary.buffers()]
                if b is not None
            }
            sizes[rows, prefix] = sum(size for _, size in buffers)
            # Two dictionaries, each in its own order.
            assert len({chunk.dictionary.buffers()[1].address for chunk in result["d"].chunks}) == 2
            # Not a `slice` of `t`, whose rows come in the order the
            # partitions return them (R7-F2). Read again, as that order varies.
            want = table.slice(prefix).to_pandas()["d"]
            for _ in range(5):
                got = t.tail(rows).to_pandas()["d"]
                assert list(got) == list(want)
                assert list(got.cat.categories) == list(want.cat.categories)
            got = t.tail(rows).filter(lambda r: r.d != 0).to_pandas()["d"]
            assert list(got) == list(range(1, rows))
            if partitions == 1:
                # The filter joins the chunks and ranks them as without a
                # tail. On several partitions, one without a tail deals out
                # the rows, which come back in any order.
                want = t.filter(lambda r: r.d != 0).to_pandas()["d"]
                assert list(got.cat.categories) == list(want.cat.categories)
    assert sizes[1024, 0] < 64 * 1024, sizes
    assert sizes[1024, 0] < 2.5 * sizes[512, 0], sizes
    assert sizes[1024, 100_000] == sizes[1024, 0], sizes


@pytest.mark.parametrize("partitions", [1, 8])
def test_ordered_chunks_of_long_views_that_no_row_uses_rank_as_the_input(partitions):
    """R6-F1: the review's case, 1,023 string views of about 128 KB in one
    buffer of that size, then `y`, the one value a row uses. Ranking them
    against the next chunk's took 137 MB; `src/ops/tail.rs` counts the
    bytes, and this checks what comes back."""
    size = 128 * 1024
    data = pa.py_buffer(b"x" * size)
    views = [struct.pack("<i4sii", size - i, b"xxxx", 0, 0) for i in range(1023)]
    views.append(struct.pack("<i12s", 1, b"y"))
    buffers = [None, pa.py_buffer(b"".join(views)), data]
    long = pa.Array.from_buffers(pa.string_view(), len(views), buffers)
    long.validate(full=True)
    short = pa.array(["a", "b"], pa.string_view())
    d = pa.chunked_array(
        pa.DictionaryArray.from_arrays(pa.array([key], pa.int32()), values, ordered=True)
        for key, values in ((1023, long), (1, short))
    )
    with pinned_engine(target_partitions=partitions):
        result = LTSeq.from_arrow(pa.table({"d": d})).tail(2).to_arrow()["d"]
    assert result.type == d.type and result.type.ordered
    assert result.to_pylist() == ["y", "b"]
    for chunk in result.chunks:
        assert chunk.dictionary.to_pylist() == ["y", "b"]
    assert result.nbytes < 1024


HIDDEN = 100_000
NULL_ROWS = 64


def hidden_ranges() -> dict[str, pa.Array]:
    """Arrays whose last NULL_ROWS rows are NULL, themselves or in the struct
    around them, over ranges of a child of HIDDEN numbers."""
    numbers = pa.array(range(HIDDEN), pa.int64())
    offsets = [*range(HIDDEN), *[0] * NULL_ROWS]
    sizes = [1] * HIDDEN + [HIDDEN] * NULL_ROWS
    mask = pa.array([False] * HIDDEN + [True] * NULL_ROWS)
    arrays = {}
    for name, kind, integer in (
        ("list view", pa.ListViewArray, pa.int32()),
        ("large list view", pa.LargeListViewArray, pa.int64()),
    ):
        places = pa.array(offsets, integer), pa.array(sizes, integer)
        arrays[name] = kind.from_arrays(*places, numbers, mask=mask)
        views = kind.from_arrays(*places, numbers)
        arrays[f"{name} in struct"] = pa.StructArray.from_arrays([views], names=["v"], mask=mask)
    # A list's ranges do not overlap: the last row alone hides them all.
    ends = [*[0] * (HIDDEN + NULL_ROWS), HIDDEN]
    for name, kind, integer in (
        ("list", pa.ListArray, pa.int32()),
        ("large list", pa.LargeListArray, pa.int64()),
    ):
        arrays[name] = kind.from_arrays(pa.array(ends, integer), numbers, mask=mask)
        lists = kind.from_arrays(pa.array(ends, integer), numbers)
        arrays[f"{name} in struct"] = pa.StructArray.from_arrays([lists], names=["v"], mask=mask)
    return arrays


@pytest.mark.parametrize("partitions, batch_size", [(1, 7), (1, None), (8, None)])
def test_null_rows_keep_nothing_of_the_ranges_they_hide(partitions, batch_size):
    """R7-F1: the review's 64 NULL list views, each of the whole child,
    came back as 51 MB from an input of 1.6 MB; likewise under NULL structs.
    `src/ops/tail.rs` checks more types and the peak while they are copied."""
    with pinned_engine(target_partitions=partitions, batch_size=batch_size):
        for name, array in hidden_ranges().items():
            array.validate(full=True)
            table = pa.table({"c": array})
            t = LTSeq.from_arrow(table)
            result = t.tail(NULL_ROWS).to_arrow()
            result.validate(full=True)
            assert result.schema == table.schema, name
            assert result.to_pylist() == [{"c": None}] * NULL_ROWS, name
            assert result.nbytes < 4096, (name, result.nbytes)
            # With rows before them that show their element.
            if "view" in name:
                result = t.tail(NULL_ROWS + 3).to_arrow()
                result.validate(full=True)
                want = table.slice(HIDDEN - 3).to_pylist()
                assert result.to_pylist() == want, name
                assert result.nbytes < 4096, (name, result.nbytes)


DEEP = textwrap.dedent(
    """
    import sys
    import pyarrow as pa
    from ltseq import LTSeq

    shape = sys.argv[1]
    x = LTSeq.from_arrow(pa.table({"a": [3, 1, 2, 2], "id": [0, 1, 2, 3]}))
    if shape.startswith("sorted"):
        x = x.sort("a")
    for _ in range(500):
        if shape.endswith("filtered"):
            x = x.filter(lambda r: r.a > 0)
        x = x.tail(3)
    print(shape, flush=True)
    print([row["id"] for row in x.to_dicts()], flush=True)
    logical, physical = x.explain_plan()
    print(physical.count("TailExec"), flush=True)
    print(x._explain_pipeline()["operator_counts"]["TailExec"], flush=True)
    """
)


@pytest.mark.parametrize(
    "shape, ids, tails",
    [
        ("chained", [1, 2, 3], 1),
        ("sorted chained", [2, 3, 0], 1),
        ("filtered", [1, 2, 3], 500),
        ("sorted filtered", [2, 3, 0], 500),
    ],
)
def test_hundreds_of_chained_tails_read_and_print(shape, ids, tails):
    """R1-F3: 500 chained tails crashed the interpreter when read or
    printed. Consecutive tails are now one tail; tails with a filter
    between them nest, and each is planned, read and printed with room for
    the ones it holds. Run in a process of its own so a crash fails the
    test, and with a timeout, since more than 128 nested tails read in one
    task used to stop making progress."""
    run = subprocess.run(
        [sys.executable, "-c", DEEP, shape], capture_output=True, text=True, timeout=300
    )
    assert run.returncode == 0, (run.returncode, run.stdout[-2000:], run.stderr[-2000:])
    assert run.stdout.split("\n")[:4] == [shape, str(ids), str(tails), str(tails)], run.stdout
