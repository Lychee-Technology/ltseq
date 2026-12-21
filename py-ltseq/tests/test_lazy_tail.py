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
"""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from ltseq import LTSeq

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
