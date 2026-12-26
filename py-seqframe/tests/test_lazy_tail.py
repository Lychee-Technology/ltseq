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

Rows tied on the declared keys keep their order through a filter, select or
derive after a tail and into the next tail (R1-F1 of #584); hundreds of
chained tails plan, print and read without crashing the interpreter
(R1-F3); and a tail of any Arrow layout has the values and type of its
input's suffix, for one of each layout and for random nested ones. The rows
returned are copies that do not keep the input alive, but for the storage
`src/ops/tail.rs` (`owned`) lists as shared.
"""

from __future__ import annotations

import random
import subprocess
import sys
import textwrap

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from seqframe import SeqFrame
from seqframe._testing import pinned_engine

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
    for t in (SeqFrame.from_arrow(empty), SeqFrame.from_arrow(empty).sort("a")):
        for n in (0, 5):
            result = t.tail(n).to_arrow()
            assert result.num_rows == 0
            assert result.column_names == ["id", "a", "b"]
    t = SeqFrame.from_arrow(rows(N)).sort("a")
    assert t.filter(lambda r: r.b < 0).tail(5).to_arrow().num_rows == 0
    assert t.tail(0).to_arrow().column_names == ["id", "a", "b"]


def test_building_a_tail_executes_nothing():
    """A plan that fails when executed still builds its tail: the failure
    comes when the tail is read."""
    t = SeqFrame.from_arrow(pa.table({"x": [3, 1, 2], "s": ["1", "two", "3"]}))
    failing = t.derive(k=lambda r: r.s.cast("int32"))
    for shape in (failing, failing.sort("x"), failing.filter(lambda r: r.x > 0)):
        tail = shape.tail(2)
        with pytest.raises(ValueError, match="Cast error"):
            tail.to_arrow()
    with pytest.raises(ValueError, match="Cast error"):
        failing.sort("x").tail(0).to_arrow()


def test_tail_checks_its_argument():
    t = SeqFrame.from_arrow(rows(10)).sort("a")
    with pytest.raises(ValueError, match="non-negative"):
        t.tail(-1)
    assert t.tail(2**70).to_arrow().num_rows == 10


def test_the_plan_of_a_tail_reads_the_sort_once():
    """`sort("a").tail(5)` sorts the whole input once, with no top-k and no
    limit, and keeps its last 5 rows (#345)."""
    t = SeqFrame.from_arrow(rows(N)).sort("a")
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


def check_ties(t: SeqFrame, input_rows: pa.Table) -> None:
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
        t = SeqFrame.from_arrow(pa.table({"a": [1] * 200, "id": list(range(200))}))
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
    structs = pa.StructArray.from_arrays([lists, lists], names=["l", "m"])
    columns = {"id": np.arange(n), "lists": lists, "words": words, "views": views}
    table = pa.table({**columns, "structs": structs})
    whole = SeqFrame.from_arrow(table)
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
        t = SeqFrame.from_arrow(table)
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
    # On several partitions the rows keep a declared order.
    with pinned_engine(target_partitions=8, batch_size=7):
        kept = SeqFrame.from_arrow(table).assume_sorted("id").tail(150).filter(lambda r: r.id % 2 == 0)
        assert kept.to_arrow().to_pylist() == [r for r in rows[-150:] if r["id"] % 2 == 0]


def dictionary(keys, values, ordered=False, key_type=pa.int8()) -> pa.DictionaryArray:
    return pa.DictionaryArray.from_arrays(pa.array(keys, key_type), pa.array(values), ordered=ordered)


def list_views(kind, integer) -> pa.Array:
    """20 lists of one element, then 8 NULLs that each hide all 20 elements."""
    offsets, sizes = [*range(20), *[0] * 8], [*[1] * 20, *[20] * 8]
    mask = pa.array([False] * 20 + [True] * 8)
    return kind.from_arrays(
        pa.array(offsets, integer), pa.array(sizes, integer), pa.array(range(20)), mask=mask
    )


def required_union() -> pa.Array:
    """A sparse union with a child that may not hold NULLs and one that may."""
    fields = [
        pa.field("i", pa.int64(), nullable=False),
        pa.field("s", pa.struct([pa.field("t", pa.string(), nullable=False)])),
    ]
    texts = pa.StructArray.from_arrays([pa.array(list("abcdefghijklmnopqrst"))], fields=[*fields[1].type])
    kinds = pa.py_buffer(bytes([0, 0, 1, 1] * 5))
    return pa.Array.from_buffers(
        pa.sparse_union(fields), 20, [None, kinds], children=[pa.array(range(20)), texts]
    )


LONG = "a string too long to be held in its view"
# Chunks of one column in every Arrow layout a table can hold. Those named
# `unused` have more dictionary values than their keys can number, which is
# valid while no row uses the rest (R9-F1).
LAYOUTS = {
    "dictionary, 129 values, unused": lambda: [dictionary([0, 1] * 20, list(range(129)))],
    "dictionary, 200 values, unused": lambda: [dictionary([0, None] * 20, list(range(200)))],
    "dictionary, chunks that do not fit one": lambda: [
        dictionary(range(100), [f"{c}-{i}" for i in range(100)]) for c in "ab"
    ],
    "dictionary without values": lambda: [dictionary([None] * 9, pa.array([], pa.string()))],
    "ordered dictionary": lambda: [dictionary([0, 2, 1, 0] * 10, ["low", "medium", "high"], True)],
    "ordered dictionaries that extend": lambda: [
        dictionary([0, 2], ["low", "medium", "high"], True),
        dictionary([1, 0], ["low", "medium", "high", "extra"], True),
    ],
    "ordered dictionaries in opposite orders": lambda: [
        dictionary([0, 1, 2], ["x", "y", "z"], True),
        dictionary([0, 1, 2], ["z", "y", "x"], True),
    ],
    "struct of dictionary, unused": lambda: [
        pa.StructArray.from_arrays([dictionary([0, 1] * 20, list(range(150)))], ["q"])
    ],
    "list of dictionary, unused": lambda: [
        pa.ListArray.from_arrays(
            pa.array(range(0, 42, 2), pa.int32()), dictionary([0, 1] * 20, list(range(150)))
        )
    ],
    "string view": lambda: [pa.array(["s", LONG, None] * 10, pa.string_view())],
    "binary view": lambda: [pa.array([b"s", LONG.encode(), None] * 10, pa.binary_view())],
    "list": lambda: [pa.array([[1, 2], None, [], [3]] * 8)],
    "large list": lambda: [pa.array([[1, 2], None, [], [3]] * 8, pa.large_list(pa.int64()))],
    "fixed-size list": lambda: [pa.array([[1, 2], None, [3, 4]] * 8, pa.list_(pa.int64(), 2))],
    "fixed-size list of 0": lambda: [pa.array([[], None, []] * 8, pa.list_(pa.int64(), 0))],
    "list view": lambda: [list_views(pa.ListViewArray, pa.int32())],
    "large list view": lambda: [list_views(pa.LargeListViewArray, pa.int64())],
    "map": lambda: [
        pa.array([[("a", 1)], None, [("b", 2), ("c", 3)]] * 8, pa.map_(pa.string(), pa.int64()))
    ],
    "struct": lambda: [
        pa.StructArray.from_arrays(
            [pa.array(range(24)), pa.array(["x", None] * 12)],
            ["i", "s"],
            mask=pa.array([False, True, False] * 8),
        )
    ],
    "dense union": lambda: [
        pa.UnionArray.from_dense(
            pa.array([0, 1] * 10, pa.int8()),
            pa.array([i // 2 for i in range(20)], pa.int32()),
            [pa.array(range(10)), pa.array(list("abcdefghij"))],
        )
    ],
    "sparse union": lambda: [
        pa.UnionArray.from_sparse(
            pa.array([0, 1] * 10, pa.int8()),
            [pa.array(range(20)), pa.array(list("abcdefghijklmnopqrst"))],
        )
    ],
    # A NULL struct hides its children's values, and neither a union nor a
    # run-end encoded child has a NULL of its own to say so.
    "NULL structs of unions": lambda: [
        pa.StructArray.from_arrays(
            [LAYOUTS["dense union"]()[0], LAYOUTS["sparse union"]()[0]],
            ["d", "s"],
            mask=pa.array([False, True] * 10),
        )
    ],
    "NULL structs of run-end encoded": lambda: [
        pa.StructArray.from_arrays(
            [LAYOUTS["run-end encoded"]()[0]], ["r"], mask=pa.array([False, True] * 16)
        )
    ],
    "NULL structs of required children": lambda: [
        pa.StructArray.from_arrays(
            [pa.array(range(20)), pa.array([[i] for i in range(20)])],
            fields=[
                pa.field("i", pa.int64(), nullable=False),
                pa.field("l", pa.list_(pa.int64()), nullable=False),
            ],
            mask=pa.array([False, True] * 10),
        )
    ],
    "NULL structs of a union with a required child": lambda: [
        pa.StructArray.from_arrays([required_union()], ["u"], mask=pa.array([False, True] * 10))
    ],
    "run-end encoded": lambda: [pc.run_end_encode(pa.array([1, 1, 1, 2, 2, None, None, 3] * 4))],
    "decimal": lambda: [pa.array([1, None, 3] * 8, pa.decimal128(9, 2))],
    "null": lambda: [pa.nulls(20)],
}


@pytest.mark.parametrize("partitions", [1, 8])
@pytest.mark.parametrize("declared", [False, True], ids=["undeclared", "assume_sorted"])
@pytest.mark.parametrize("name", LAYOUTS)
def test_a_tail_returns_the_values_and_types_of_every_layout(name, declared, partitions):
    """The reference is the Arrow table's own suffix."""
    column = pa.chunked_array(LAYOUTS[name]())
    column.validate(full=True)
    table = pa.table({"id": range(len(column)), "c": column})
    with pinned_engine(target_partitions=partitions, batch_size=7):
        t = SeqFrame.from_arrow(table)
        t = t.assume_sorted("id") if declared else t
        for n in (1, len(column) // 2, len(column) + 5):
            result = t.tail(n).to_arrow()
            result.validate(full=True)
            assert result.to_pylist() == suffix(table, n).to_pylist(), n
            if not declared or "ordered" not in name:
                assert result.schema == table.schema, n
                assert result.schema.field("c").type.equals(column.type), n
            if "ordered" in name and not declared:
                # Every category, in the order the chunks rank them.
                got, want = result["c"].to_pandas().cat, suffix(table, n)["c"].to_pandas().cat
                assert got.ordered and list(got.categories) == list(want.categories), n


def test_a_declared_order_loses_the_ordered_flag_not_the_categories():
    """docs/reference/limitations.md: the projection above the tail builds
    its fields anew, as the one above `derive` and `sort` does."""
    ranks = dictionary([0, 2, 1, 0], ["low", "medium", "high"], True)
    t = SeqFrame.from_arrow(pa.table({"id": range(4), "c": ranks})).assume_sorted("id")
    for table in (t.tail(3), t.derive(z=lambda r: r.id)):
        column = table.to_arrow()["c"]
        assert not column.type.ordered
        assert list(column.to_pandas().cat.categories) == ["low", "medium", "high"]


def random_flat(rng: random.Random, n: int) -> pa.Array:
    def nullable(value):
        return None if rng.random() < 0.25 else value

    kind = rng.randrange(6)
    if kind == 0:
        return pa.array([nullable(rng.randrange(9)) for _ in range(n)], pa.int64())
    if kind == 1:
        strings = rng.choice([pa.string(), pa.large_string(), pa.string_view()])
        return pa.array([nullable("x" * rng.randrange(20) + str(i)) for i in range(n)], strings)
    if kind == 2:
        binary = rng.choice([pa.binary(), pa.binary_view()])
        return pa.array([nullable(b"y" * rng.randrange(20)) for _ in range(n)], binary)
    if kind == 3:
        return pa.array([nullable(rng.random() < 0.5) for _ in range(n)], pa.bool_())
    if kind == 4:
        return pa.array([nullable(b"abc") for _ in range(n)], pa.binary(3))
    return pa.nulls(n)


def random_array(rng: random.Random, n: int, depth: int) -> pa.Array:
    if depth == 0:
        return random_flat(rng, n)
    mask = pa.array([rng.random() < 0.25 for _ in range(n)], pa.bool_())
    kind = rng.randrange(10)
    if kind == 0:
        size = rng.choice([1, 5, 128, 129, 300])
        keys = [None if rng.random() < 0.2 else rng.randrange(min(size, 128)) for _ in range(n)]
        key_type = rng.choice([pa.int8(), pa.int16(), pa.int32()])
        values = random_flat(rng, size)
        return dictionary(keys, values, rng.random() < 0.3, key_type)
    if kind in (1, 2):
        large = kind == 2
        offsets = [0]
        for _ in range(n):
            offsets.append(offsets[-1] + rng.randrange(4))
        child = random_array(rng, offsets[-1] + 3, depth - 1)
        array = pa.LargeListArray if large else pa.ListArray
        integer = pa.int64() if large else pa.int32()
        return array.from_arrays(pa.array(offsets, integer), child, mask=mask)
    if kind == 3:
        places = [pa.array([rng.randrange(20) for _ in range(n)], pa.int32()) for _ in range(2)]
        return pa.ListViewArray.from_arrays(*places, random_array(rng, 40, depth - 1), mask=mask)
    if kind == 4:
        return pa.FixedSizeListArray.from_arrays(random_array(rng, 2 * n, depth - 1), 2)
    if kind == 5:
        kinds = pa.array([rng.randrange(2) for _ in range(n)], pa.int8())
        return pa.UnionArray.from_sparse(kinds, [random_array(rng, n, depth - 1) for _ in range(2)])
    if kind == 6:
        # Rows of a dense union may share an offset.
        kinds = [rng.randrange(2) for _ in range(n)]
        offsets, last = [], [0, 0]
        for k in kinds:
            last[k] += rng.randrange(2)
            offsets.append(last[k])
        children = [random_array(rng, end + 1, depth - 1) for end in last]
        return pa.UnionArray.from_dense(pa.array(kinds, pa.int8()), pa.array(offsets, pa.int32()), children)
    if kind == 7 and n > 0:
        ends = sorted({n, *(rng.randrange(1, n + 1) for _ in range(rng.randrange(6)))})
        return pa.RunEndEncodedArray.from_arrays(
            pa.array(ends, rng.choice([pa.int16(), pa.int32(), pa.int64()])), random_flat(rng, len(ends))
        )
    children = [random_array(rng, n, depth - 1) for _ in range(2)]
    return pa.StructArray.from_arrays(children, ["p", "q"], mask=mask)


@pytest.mark.parametrize("block", range(8))
def test_tails_of_random_nested_arrays(block):
    """Each review round of #584 found a layout the last one's tests left
    out, so these are not chosen: 100 seeds a block, nested up to 3 deep."""
    for seed in range(100 * block, 100 * (block + 1)):
        rng = random.Random(seed)
        array = random_array(rng, rng.randrange(1, 60), rng.randrange(4))
        table = pa.table({"c": array})
        n = rng.randrange(1, len(array) + 2)
        layout = {"target_partitions": rng.choice([1, 8]), "batch_size": rng.choice([1, 7, 8192])}
        with pinned_engine(**layout):
            result = SeqFrame.from_arrow(table).tail(n).to_arrow()
        result.validate(full=True)
        assert result["c"].to_pylist() == suffix(table, n)["c"].to_pylist(), seed
        assert result.schema.field("c").type.equals(array.type), (seed, array.type)


def test_a_plain_dictionary_keeps_no_more_values_than_the_tail_has_rows():
    """One longer than the tail keeps the values the rows use, in its order;
    a shorter one stays as it is. The batches share either."""
    n = 10_000
    with pinned_engine(target_partitions=1, batch_size=7):
        t = SeqFrame.from_arrow(pa.table({"c": dictionary(range(n), range(n), key_type=pa.int32())}))
        chunks = t.tail(20).to_arrow()["c"].chunks
        assert len(chunks) > 1
        assert all(chunk.dictionary.to_pylist() == [*range(n - 20, n)] for chunk in chunks)
        assert len({chunk.dictionary.buffers()[1].address for chunk in chunks}) == 1
        t = SeqFrame.from_arrow(pa.table({"c": dictionary([0, 1] * 50, ["a", "b", "unused"])}))
        chunks = t.tail(20).to_arrow()["c"].chunks
        assert len(chunks) > 1
        assert all(chunk.dictionary.to_pylist() == ["a", "b", "unused"] for chunk in chunks)
        assert len({chunk.dictionary.buffers()[2].address for chunk in chunks}) == 1


def test_null_list_views_do_not_multiply_what_they_hide():
    """R7-F1: 64 NULL list views, each of the whole child, came back as 51 MB
    from 1.6 MB. The child is shared, so the tail holds at most the input."""
    n, nulls = 100_000, 64
    offsets = pa.array([*range(n), *[0] * nulls], pa.int32())
    sizes = pa.array([*[1] * n, *[n] * nulls], pa.int32())
    mask = pa.array([False] * n + [True] * nulls)
    child = pa.array(range(n), pa.int64())
    table = pa.table({"c": pa.ListViewArray.from_arrays(offsets, sizes, child, mask=mask)})
    result = SeqFrame.from_arrow(table).tail(nulls).to_arrow()
    assert result["c"].null_count == nulls
    assert result.get_total_buffer_size() <= table.get_total_buffer_size()


SHARED = "x" * 262_144


def shared_dictionaries(lengths) -> pa.ChunkedArray:
    """Chunks of one dictionary of 129 values, each row its long one."""
    values = pa.array(["", SHARED] + [""] * 127)
    return pa.chunked_array(
        [pa.DictionaryArray.from_arrays(pa.array([1] * n, pa.int32()), values) for n in lengths]
    )


def shared_views(lengths) -> pa.ChunkedArray:
    """Chunks whose rows are all views of one long string."""
    rows = sum(lengths)
    _, view, *data = pa.array([SHARED], pa.string_view()).buffers()
    views = pa.py_buffer(view.to_pybytes()[:16] * rows)
    whole = pa.Array.from_buffers(pa.string_view(), rows, [None, views, *data])
    starts = np.cumsum([0, *lengths])
    return pa.chunked_array([whole.slice(s, n) for s, n in zip(starts, lengths)])


def shared_runs(lengths) -> pa.ChunkedArray:
    """One chunk whatever the lengths: a short run, then one of the long string."""
    ends = pa.array([10_000, sum(lengths)], pa.int32())
    return pa.chunked_array([pa.RunEndEncodedArray.from_arrays(ends, pa.array(["a", SHARED]))])


@pytest.mark.parametrize("column", [shared_dictionaries, shared_views, shared_runs])
@pytest.mark.parametrize(
    "lengths", [[10_128], [10_000] + [1] * 128, [10_000] + [64, 1, 63]], ids=["1", "129", "4"]
)
def test_what_the_rows_share_is_not_copied_for_each_batch(column, lengths):
    """A string that 128 rows share, in 128 batches of one row, came back
    128 times: 32 MB from a 300 KB table. The chunks of another column cut
    the batches as well as its own do."""
    ids = np.split(np.arange(sum(lengths)), np.cumsum(lengths)[:-1])
    table = pa.table({"c": column(lengths), "id": pa.chunked_array(ids)})
    with pinned_engine(target_partitions=1, batch_size=8192):
        result = SeqFrame.from_arrow(table).tail(128).to_arrow()
    assert result["c"].to_pylist() == [SHARED] * 128
    assert result.get_total_buffer_size() < 2 * len(SHARED)


def windows(encoded, count) -> list[pa.Array]:
    """One row each, all of the long string at 128 of one array of strings,
    each through its own slice of that array."""
    values = pa.array([""] * 128 + [SHARED] + [""] * 128)
    ends = pa.array(range(1, 130), pa.int32())
    if encoded == "runs":
        return [
            pa.RunEndEncodedArray.from_arrays(ends, values.slice(i, 129)).slice(128 - i, 1)
            for i in range(count)
        ]
    return [dictionary([128 - i], values.slice(i, 129), key_type=pa.int32()) for i in range(count)]


def same_bytes(count) -> list[pa.Array]:
    """Dictionaries that have only the bytes of their strings in common."""
    data = pa.py_buffer(SHARED.encode())
    offsets = np.array([0] * 200 + [len(SHARED)], np.int32)

    def values(offsets):
        return pa.StringArray.from_buffers(200, offsets, data)

    return [
        dictionary([199], values(pa.py_buffer(offsets.copy())), key_type=pa.int16())
        for _ in range(count)
    ]


# Chunks that share what they hold, though each is an array of its own.
OVERLAPPING = {
    "dictionaries over slices of one array": lambda n: windows("dictionaries", n),
    "runs over slices of one array": lambda n: windows("runs", n),
    "dictionaries over the same bytes": same_bytes,
    "one string": lambda n: [pa.array([SHARED])] * n,
    "one fixed-size binary": lambda n: [pa.array([SHARED.encode()], pa.binary(len(SHARED)))] * n,
    "one list": lambda n: [pa.array([[0] * 40_000])] * n,
}


@pytest.mark.parametrize("count", [16, 100])
@pytest.mark.parametrize("name", OVERLAPPING)
def test_chunks_that_share_storage_are_not_copied_apart(name, count):
    """100 slices of one 256 KB array of dictionary values, or a table that
    repeats a chunk, came back with 100 copies of it."""
    column = pa.chunked_array(OVERLAPPING[name](count))
    table = pa.table({"c": column})
    with pinned_engine(target_partitions=1, batch_size=8192):
        result = SeqFrame.from_arrow(table).tail(count).to_arrow()
    result.validate(full=True)
    assert result.schema == table.schema
    assert result["c"].to_pylist() == column.to_pylist()
    # Each chunk of the result adds a few hundred bytes: its offsets.
    assert result.get_total_buffer_size() < table.get_total_buffer_size() + 1024 * count


def test_chunks_that_share_storage_still_drop_what_no_row_uses():
    """A copy per chunk is fine while together they are smaller than what
    they share: here, a dictionary with 8 MB no row uses, in slices and whole."""
    values = pa.array([f"the value {i}" for i in range(200)] + ["y" * 8_000_000])
    parts = [dictionary([i, 0, None], values.slice(i), key_type=pa.int16()) for i in range(40)]
    for chunks in (parts, [parts[0]] * 40):
        column = pa.chunked_array(chunks)
        with pinned_engine(target_partitions=1, batch_size=8192):
            result = SeqFrame.from_arrow(pa.table({"c": column})).tail(100).to_arrow()
        result.validate(full=True)
        assert result["c"].to_pylist() == column.to_pylist()[-100:]
        assert result.get_total_buffer_size() < 65_536


def test_batches_share_their_own_dictionary_only():
    """Two int8 dictionaries of 128 values that alternate between batches:
    each keeps its own values, once, and the 200 used need no common key."""
    values = [pa.array([f"{name}-{i}" for i in range(128)]) for name in "ab"]
    chunks = [
        pa.DictionaryArray.from_arrays(pa.array([i, None, 127 - i], pa.int8()), values[i % 2])
        for i in range(40)
    ]
    table = pa.table({"c": pa.chunked_array(chunks)})
    with pinned_engine(target_partitions=1, batch_size=8192):
        result = SeqFrame.from_arrow(table).tail(100).to_arrow()
    assert result["c"].to_pylist() == suffix(table, 100)["c"].to_pylist()
    dictionaries = {
        chunk.dictionary.buffers()[2].address: chunk.dictionary.to_pylist()
        for chunk in result["c"].chunks
    }
    assert len(dictionaries) == 2
    used = {v for v in result["c"].to_pylist() if v is not None}
    assert sorted(v for kept in dictionaries.values() for v in kept) == sorted(used)


def test_a_short_tail_of_runs_keeps_only_their_values():
    """With NULL runs, a tail that starts inside a run, and batches that
    end inside one."""
    n = 60_000
    values = pa.array([None if i % 5 == 3 else f"the value of run {i}" for i in range(n)])
    runs = pa.RunEndEncodedArray.from_arrays(pa.array(range(3, 3 * n + 3, 3), pa.int32()), values)
    table = pa.table({"c": runs})
    for batch_size in (1, 7, 8192):
        with pinned_engine(target_partitions=1, batch_size=batch_size):
            result = SeqFrame.from_arrow(table).tail(20).to_arrow()
        result.validate(full=True)
        assert result.schema == table.schema
        assert result["c"].to_pylist() == suffix(table, 20)["c"].to_pylist()
        assert result.get_total_buffer_size() < 4096


@pytest.mark.parametrize("kind", [pa.string_view(), pa.binary_view()], ids=str)
@pytest.mark.parametrize("step", [0, 1], ids=["same", "overlapping"])
@pytest.mark.parametrize("batch_size", [7, 8192])
def test_views_keep_the_bytes_they_share_once_and_no_others(kind, step, batch_size):
    """128 views of one 64 KB string kept the 8 MB buffer beside it: each
    counted 64 KB, so a copy looked larger than both buffers. 64 of them
    were copied once each. Views can also share only some of their bytes."""
    n, length = 128, 65_536
    text = pa.array(["".join(chr(97 + i % 26) for i in range(length + n))], kind)
    unused = pa.array(["y" * 8_000_000], kind)
    data = text.buffers()[2].to_pybytes()

    def view(size, buffer, offset):
        prefix = data[offset : offset + 4] if buffer == 0 else b"yyyy"
        return b"".join([np.int32(size).tobytes(), prefix, np.int32([buffer, offset]).tobytes()])

    views = b"".join(
        [view(8_000_000, 1, 0), bytes(16) * 10_000, *(view(length, 0, i * step) for i in range(n))]
    )
    buffers = [None, pa.py_buffer(views), text.buffers()[2], unused.buffers()[2]]
    column = pa.Array.from_buffers(kind, 10_001 + n, buffers)
    column.validate(full=True)
    for rows in (n // 2, n):
        with pinned_engine(target_partitions=1, batch_size=batch_size):
            result = SeqFrame.from_arrow(pa.table({"c": column})).tail(rows).to_arrow()
        result.validate(full=True)
        assert result["c"].to_pylist() == column.slice(len(column) - rows).to_pylist()
        assert result.get_total_buffer_size() < length + 8192


def unselected() -> pa.Array:
    """64 rows of a sparse union that select its numbers, not its strings."""
    kinds = pa.array([0] * 64, pa.int8())
    return pa.UnionArray.from_sparse(kinds, [pa.array(range(64)), pa.array([SHARED] + [""] * 63)])


def list_views_of_all(null) -> pa.Array:
    """64 list views, each of the same 20,000 numbers, or NULL over them."""
    n, rows = 20_000, 64
    return pa.ListViewArray.from_arrays(
        pa.array([0] * rows, pa.int32()),
        pa.array([n] * rows, pa.int32()),
        pa.array(range(n)),
        mask=pa.array([null] * rows),
    )


def long_run(rows) -> pa.Array:
    return pa.RunEndEncodedArray.from_arrays(pa.array([rows], pa.int32()), pa.array([SHARED]))


def in_a_map(items) -> pa.Array:
    return pa.MapArray.from_arrays([0, len(items)], pa.array(range(len(items))), items)


NULLS = pa.array([True] * 64)
EACH = pa.array(range(65), pa.int32())
# Values that Arrow's `take` copies once per row, list or NULL though the
# input holds them once.
MULTIPLIED = {
    "NULL fixed-size lists of a sparse union": lambda: pa.FixedSizeListArray.from_arrays(
        unselected(), 1, mask=NULLS
    ),
    "NULL structs of fixed-size lists of a sparse union": lambda: pa.StructArray.from_arrays(
        [pa.FixedSizeListArray.from_arrays(unselected(), 1)], ["f"], mask=NULLS
    ),
    "dense union, one offset": lambda: pa.UnionArray.from_dense(
        pa.array([1] * 64, pa.int8()), pa.array([0] * 64, pa.int32()), [pa.array([1]), pa.array([SHARED])]
    ),
    "lists of one run": lambda: pa.ListArray.from_arrays(EACH, long_run(64)),
    "structs of one run": lambda: pa.StructArray.from_arrays([long_run(64)], ["r"]),
    "NULL structs of one run": lambda: pa.StructArray.from_arrays([long_run(64)], ["r"], mask=NULLS),
    "list of NULL list views": lambda: pa.ListArray.from_arrays([0, 64], list_views_of_all(True)),
    "list of list views": lambda: pa.ListArray.from_arrays([0, 64], list_views_of_all(False)),
    "large list of list views": lambda: pa.LargeListArray.from_arrays(
        [0, 64], list_views_of_all(False)
    ),
    "map of list views": lambda: in_a_map(list_views_of_all(False)),
}


@pytest.mark.parametrize("batch_size", [1, 8192])
@pytest.mark.parametrize("name", MULTIPLIED)
def test_a_tail_holds_no_more_than_its_input(name, batch_size):
    """These came back as up to 64 copies of what the input holds once. Such
    a column is returned as a slice, which shares it. (Each batch adds a few
    bytes of its own, such as its part of a validity bitmap.)"""
    column = MULTIPLIED[name]()
    column.validate(full=True)
    table = pa.table({"c": column})
    with pinned_engine(target_partitions=1, batch_size=batch_size):
        result = SeqFrame.from_arrow(table).tail(64).to_arrow()
    result.validate(full=True)
    assert result.schema == table.schema
    assert result["c"].to_pylist() == column.to_pylist()
    assert result.get_total_buffer_size() < table.get_total_buffer_size() + 1024


def hidden(kind) -> pa.Array:
    """Two rows, the second NULL over 8 MB no reader can see."""
    n = 1_000_000
    mask = pa.array([False, True])
    if kind == "string view":
        # The views of a readable array, with the second row's validity off.
        views = pa.array([LONG, "y" * 8 * n], pa.string_view())
        validity = pa.py_buffer(bytes([0b01]))
        return pa.Array.from_buffers(pa.string_view(), 2, [validity, *views.buffers()[1:]])
    if kind == "string":
        child = pa.array([LONG, "y" * 8 * n])
    elif kind == "sparse union":
        texts = pa.array([LONG, "y" * 8 * n])
        child = pa.UnionArray.from_sparse(pa.array([0, 1], pa.int8()), [pa.array([1, 2]), texts])
    else:
        child = pa.ListArray.from_arrays([0, 1, n], pa.array(np.arange(n)))
    if kind == "list, itself NULL":
        return pa.ListArray.from_arrays([0, 1, n], child.values, mask=mask)
    if kind == "list, two structs up":
        child = pa.StructArray.from_arrays([child], ["inner"])
    return pa.StructArray.from_arrays([child], ["x"], mask=mask)


@pytest.mark.parametrize(
    "kind",
    ["list", "list, itself NULL", "list, two structs up", "string", "string view", "sparse union"],
)
def test_what_a_null_hides_is_not_copied(kind):
    """A NULL struct over a valid list of a million numbers came back with
    a copy of the list: 8 MB for one NULL."""
    column = hidden(kind)
    column.validate(full=True)
    table = pa.table({"c": column})
    for n in (1, 2):
        result = SeqFrame.from_arrow(table).tail(n).to_arrow()
        result.validate(full=True)
        assert result.schema == table.schema
        assert result["c"].to_pylist() == column.to_pylist()[-n:]
        assert result.get_total_buffer_size() < 4096


SCRATCH = textwrap.dedent(
    """
    import pyarrow as pa
    from seqframe import SeqFrame

    def status(name):
        with open("/proc/self/status") as lines:
            return next(int(line.split()[1]) for line in lines if line.startswith(name))

    def last(values):
        # NULL values take no memory, however many there are.
        keys = pa.array([0, values - 1], pa.int64())
        table = pa.table({"c": pa.DictionaryArray.from_arrays(keys, pa.nulls(values))})
        return SeqFrame.from_arrow(table).tail(1).to_arrow()["c"].chunk(0)

    # The first read starts the engine's threads.
    last(1000)
    before = status("VmPeak")
    assert len(last(500_000_000).dictionary) == 1
    print(status("VmPeak") - before)
    """
)


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc/self/status, which only Linux has")
def test_a_tail_allocates_nothing_for_dictionary_values_it_does_not_use():
    """Dropping the unused values of a dictionary allocated a key for each
    of them: 4 GB here, for one row. The result does not show it, so this
    measures the address space of a process of its own."""
    run = subprocess.run(
        [sys.executable, "-c", SCRATCH], capture_output=True, text=True, timeout=300
    )
    assert run.returncode == 0, (run.stdout[-2000:], run.stderr[-2000:])
    # Threads that start late reserve some address space of their own.
    assert int(run.stdout) < 1024 * 1024, f"{run.stdout} KiB"


DEEP = textwrap.dedent(
    """
    import sys
    import pyarrow as pa
    from seqframe import SeqFrame

    shape = sys.argv[1]
    x = SeqFrame.from_arrow(pa.table({"a": [3, 1, 2, 2], "id": [0, 1, 2, 3]}))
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
