"""Arguments of the window and aggregate methods the expression catch-all captures (#536).

`r.v.shift(...)`, `g.v.top_k(...)` and the like have no Python signature: the
call is recorded as written and the engine binds its arguments. These tests pin
that binding. A value has one result whether it is passed by position or by
name, and the engine refuses what it would otherwise ignore: an unknown
keyword, a value given twice, an extra positional argument, the receiver of a
function that is not a method.

Every expected result is worked out by hand from the documented meaning, or by
plain Python over the rows, never by running another SeqFrame form.
"""

import threading

import pyarrow as pa
import pytest

from seqframe import (
    SeqFrame,
    avg_if,
    count_if,
    dense_rank,
    if_else,
    max_if,
    min_if,
    ntile,
    rank,
    row_number,
    sum_if,
)

N = None

# v doubles, so every offset, window length and k gives a different answer.
ROWS = {"k": [1, 2, 3, 4, 5], "g": ["a", "a", "a", "b", "b"], "v": [1, 2, 4, 8, 16]}


@pytest.fixture
def t():
    return SeqFrame.from_dict(ROWS).sort("k")


def _out(table, fn):
    return [row["out"] for row in table.derive(out=fn).to_dicts()]


def _form(source):
    """The lambda a form such as `r.v.shift(n=2)` or `g.v.top_k(k=2)` spells."""
    return eval(f"lambda {source[0] if source[:2] in ('r.', 'g.') else 'r'}: {source}",
                {"if_else": if_else, "row_number": row_number})


# (the forms of one call, their result on ROWS in k order)
WINDOWS = [
    (["r.v.shift()", "r.v.shift(1)", "r.v.shift(n=1)"], [N, 1, 2, 4, 8]),
    (["r.v.shift(2)", "r.v.shift(n=2)"], [N, N, 1, 2, 4]),
    (["r.v.shift(0)", "r.v.shift(n=0)"], [1, 2, 4, 8, 16]),
    (["r.v.shift(-1)", "r.v.shift(n=-1)"], [2, 4, 8, 16, N]),
    (["r.v.shift(9)", "r.v.shift(n=9)"], [N, N, N, N, N]),
    (["r.v.shift(default=0)", "r.v.shift(1, default=0)", "r.v.shift(n=1, default=0)"], [0, 1, 2, 4, 8]),
    (["r.v.shift(2, default=0)", "r.v.shift(n=2, default=0)", "r.v.shift(default=0, n=2)"], [0, 0, 1, 2, 4]),
    (["r.v.shift(partition_by='g')", "r.v.shift(1, partition_by='g')", "r.v.shift(n=1, partition_by='g')",
      "r.v.shift(n=1, partition_by=r.g)"], [N, 1, 2, N, 8]),
    (["r.v.shift(2, default=0, partition_by='g')", "r.v.shift(partition_by=r.g, default=0, n=2)"],
     [0, 0, 1, 0, 0]),
    # The documented defaults, passed explicitly.
    (["r.v.shift(2, default=None, partition_by=None)", "r.v.shift(n=2, default=None, partition_by=None)"],
     [N, N, 1, 2, 4]),
    (["r.v.diff()", "r.v.diff(1)", "r.v.diff(n=1)"], [N, 1, 2, 4, 8]),
    (["r.v.diff(2)", "r.v.diff(n=2)", "r.v.diff(n=2, partition_by=None)"], [N, N, 3, 6, 12]),
    (["r.v.diff(partition_by='g')", "r.v.diff(1, partition_by='g')", "r.v.diff(n=1, partition_by=r.g)"],
     [N, 1, 2, N, 8]),
    (["r.v.diff(2, partition_by='g')", "r.v.diff(partition_by='g', n=2)"], [N, N, 3, N, N]),
    (["r.v.rolling(2).sum()", "r.v.rolling(window=2).sum()", "r.v.rolling(window=2, partition_by=None).sum()"],
     [1, 3, 6, 12, 24]),
    (["r.v.rolling(3).sum()", "r.v.rolling(window=3).sum()"], [1, 3, 7, 14, 28]),
    (["r.v.rolling(2).mean()", "r.v.rolling(window=2).mean()"], [1.0, 1.5, 3.0, 6.0, 12.0]),
    (["r.v.rolling(2).min()", "r.v.rolling(window=2).min()"], [1, 1, 2, 4, 8]),
    (["r.v.rolling(2).max()", "r.v.rolling(window=2).max()"], [1, 2, 4, 8, 16]),
    (["r.v.rolling(3).count()", "r.v.rolling(window=3).count()"], [1, 2, 3, 3, 3]),
    # The sample deviation of two values is their distance over sqrt(2).
    (["r.v.rolling(2).std()", "r.v.rolling(window=2).std()"],
     [N, *(pytest.approx(d / 2**0.5) for d in (1, 2, 4, 8))]),
    (["r.v.rolling(2, partition_by='g').sum()", "r.v.rolling(window=2, partition_by='g').sum()",
      "r.v.rolling(partition_by=r.g, window=2).sum()"], [1, 3, 6, 8, 24]),
    (["r.v.cum_sum()", "r.v.cum_sum(partition_by=None)"], [1, 3, 7, 15, 31]),
    (["r.v.cum_sum(partition_by='g')", "r.v.cum_sum(partition_by=r.g)"], [1, 3, 7, 8, 24]),
    (["r.v.cum_min(partition_by='g')"], [1, 1, 1, 8, 8]),
    (["r.v.cum_max(partition_by='g')"], [1, 2, 4, 8, 16]),
    # A window of a window's or a call's result.
    (["r.v.rolling(2).sum().shift(1)", "r.v.rolling(window=2).sum().shift(n=1)"], [N, 1, 3, 6, 12]),
    (["r.v.shift(1).rolling(2).sum()", "r.v.shift(n=1).rolling(window=2).sum()"], [N, 1, 3, 6, 12]),
    (["r.v.shift(1).diff(2)", "r.v.shift(n=1).diff(n=2)"], [N, N, N, 3, 6]),
    (["r.v.abs().shift(2)", "r.v.abs().shift(n=2)"], [N, N, 1, 2, 4]),
    # A window inside a row expression.
    (["r.v - r.v.shift(2)", "r.v - r.v.shift(n=2)"], [N, N, 3, 6, 12]),
    (["r.v.shift(2).fill_null(-1)", "r.v.shift(n=2).fill_null(-1)"], [-1, -1, 1, 2, 4]),
    (["if_else(r.k > 3, r.v.shift(2), 0)", "if_else(r.k > 3, r.v.shift(n=2), 0)"], [0, 0, 0, 2, 4]),
    # .over() supplies the partition, the order, or both.
    (["r.v.shift(1).over(partition_by='g')", "r.v.shift(n=1).over(partition_by=r.g)"], [N, 1, 2, N, 8]),
    (["r.v.shift(1).over(order_by='k', descending=True)", "r.v.shift(n=1).over(order_by=r.k, descending=True)"],
     [2, 4, 8, 16, N]),
    (["r.v.shift(n=2, default=0).over(partition_by='g', order_by='k')"], [0, 0, 1, 0, 0]),
    (["r.v.shift(n=1, partition_by='g').over(order_by='k', descending=True)"], [2, 4, N, 16, N]),
    (["r.v.diff(2).over(partition_by='g')", "r.v.diff(n=2).over(partition_by='g')"], [N, N, 3, N, N]),
    (["r.v.rolling(2).sum().over(partition_by='g')", "r.v.rolling(window=2).sum().over(partition_by='g')"],
     [1, 3, 6, 8, 24]),
    (["r.v.rolling(window=2, partition_by='g').sum().over(order_by='k')"], [1, 3, 6, 8, 24]),
]


@pytest.mark.parametrize(
    "form, expected", [pytest.param(f, e, id=f) for forms, e in WINDOWS for f in forms]
)
def test_window_result_does_not_depend_on_how_the_value_is_passed(t, form, expected):
    assert _out(t, _form(form)) == expected


@pytest.mark.parametrize(
    "form, expected",
    [
        ("r.v.shift(n=1)", [N, 1, N, 4]),
        ("r.v.shift(n=1, default=0)", [0, 1, N, 4]),
        ("r.v.diff(n=2)", [N, N, 3, N]),
        ("r.v.rolling(window=2).sum()", [1, 1, 4, 12]),
        ("r.v.rolling(window=2).count()", [1, 1, 1, 2]),
    ],
)
def test_keyword_windows_over_null(form, expected):
    t = SeqFrame.from_dict({"k": [1, 2, 3, 4], "v": [1, None, 4, 8]}).sort("k")
    assert _out(t, _form(form)) == expected


@pytest.mark.parametrize("form", ["r.v.shift(n=2)", "r.v.diff(n=2)", "r.v.rolling(window=2).sum()"])
def test_keyword_windows_over_an_empty_table(form):
    t = SeqFrame.from_arrow(pa.table({"k": pa.array([], pa.int64()), "v": pa.array([], pa.int64())})).sort("k")
    assert _out(t, _form(form)) == []


def test_keyword_windows_in_every_engine_layout(engine_layout):
    """Interleaved partitions over many batches, against a plain-Python oracle."""
    v = [(i * 37) % 101 for i in range(60)]
    t = SeqFrame.from_dict({"k": list(range(60)), "g": [i % 3 for i in range(60)], "v": v}).sort("k")
    rows = t.derive(
        s=lambda r: r.v.shift(n=2, default=-1, partition_by="g"),
        d=lambda r: r.v.diff(n=4),
        w=lambda r: r.v.rolling(window=3).sum().over(partition_by="g"),
    ).to_dicts()
    # A row's predecessors in its group are 3, 6, ... rows back.
    assert [r["s"] for r in rows] == [v[i - 6] if i >= 6 else -1 for i in range(60)]
    assert [r["d"] for r in rows] == [v[i] - v[i - 4] if i >= 4 else None for i in range(60)]
    assert [r["w"] for r in rows] == [sum(v[j] for j in (i - 6, i - 3, i) if j >= 0) for i in range(60)]


# Every way to reach the engine's aggregation, as {group: value}.
AGGREGATIONS = {
    "agg": lambda t, fn: {None: t.agg(out=fn).to_dicts()[0]["out"]},
    "agg_by": lambda t, fn: {r["g"]: r["out"] for r in t.agg(by=lambda r: r.g, out=fn).to_dicts()},
    "group_by": lambda t, fn: {r["g"]: r["out"] for r in t.group_by("g").agg(out=fn).to_dicts()},
    "partitions": lambda t, fn: {
        key: part.agg(out=fn).to_dicts()[0]["out"] for key, part in t.partition(by=lambda r: r.g).items()
    },
}


@pytest.mark.parametrize("aggregation", AGGREGATIONS)
@pytest.mark.parametrize("form", ["g.v.top_k(2)", "g.v.top_k(k=2)"])
def test_top_k_gives_the_k_largest(t, aggregation, form):
    whole, by_group = {None: "16;8"}, {"a": "4;2", "b": "16;8"}
    assert AGGREGATIONS[aggregation](t, _form(form)) == (whole if aggregation == "agg" else by_group)


def test_top_k_keyword_skips_null_and_keeps_its_default():
    t = SeqFrame.from_dict({"v": [3, None, 1, 2]})
    assert t.agg(out=lambda g: g.v.top_k(k=2)).to_dicts() == [{"out": "3;2"}]
    empty = SeqFrame.from_arrow(pa.table({"v": pa.array([None, None], pa.int64())}))
    assert empty.agg(out=lambda g: g.v.top_k(k=2)).to_dicts() == [{"out": ""}]
    twelve = SeqFrame.from_dict({"v": list(range(1, 13))})
    assert twelve.agg(out=lambda g: g.v.top_k()).to_dicts() == [{"out": "12;11;10;9;8;7;6;5;4;3"}]


# The p quantile of 1..100; percentile() is approximate, so within 2.
QUANTILES = [(0.0, 1), (0.1, 10.5), (0.25, 25.5), (0.5, 50.5), (0.9, 90.5), (1.0, 100)]


@pytest.mark.parametrize("p, expected", QUANTILES)
def test_percentile_keyword_is_the_quantile_asked_for(p, expected):
    t = SeqFrame.from_dict({"g": ["a"] * 100 + ["b"] * 100, "v": [*range(1, 101), *range(1001, 1101)]})
    aggs = {"position": lambda g: g.v.percentile(p), "name": lambda g: g.v.percentile(p=p)}
    rows = {r["g"]: r for r in t.group_by("g").agg(**aggs).to_dicts()}
    for group, base in (("a", 0), ("b", 1000)):
        assert rows[group]["name"] == pytest.approx(base + expected, abs=2)
        assert rows[group]["name"] == rows[group]["position"]
    [row] = t.filter(lambda r: r.g == "a").agg(**aggs).to_dicts()
    assert row["name"] == pytest.approx(expected, abs=2)


def test_percentile_without_p_is_the_median():
    t = SeqFrame.from_dict({"v": list(range(1, 101))})
    [row] = t.agg(out=lambda g: g.v.percentile()).to_dicts()
    assert row["out"] == pytest.approx(50.5, abs=2)


def test_keyword_aggregates_on_a_linked_column(t):
    ids = SeqFrame.from_dict({"id": [1, 2, 3, 4, 5]})
    linked = ids.link(t, on=lambda a, b: a.id == b.k, as_="r").to_ltseq()
    assert linked.agg(out=lambda g: g.r.v.top_k(k=2)).to_dicts() == [{"out": "16;8"}]


@pytest.mark.parametrize("source", ["memory", "parquet"])
def test_grouping_by_a_keyword_shift(tmp_path, source):
    """`group_ordered` has fast paths for `shift(1)`; a keyword `n` takes the same ones."""
    t = SeqFrame.from_dict({"k": list(range(7)), "x": [5, 5, 6, 6, 6, 5, 7]}).sort("k")
    if source == "parquet":
        t.write_parquet(str(tmp_path / "x.parquet"))
        t = SeqFrame.read_parquet(str(tmp_path / "x.parquet")).assume_sorted("k")
    changed = [lambda r: r.x != r.x.shift(1), lambda r: r.x != r.x.shift(n=1)]
    for key in changed:
        # Runs: 5,5 | 6,6,6 | 5 | 7.
        assert t.group_ordered(key).first().count() == 4
        assert [r["x"] for r in t.group_ordered(key).first().to_dicts()] == [5, 6, 5, 7]


# --------------------------------------------------------------------------
# Refused calls. Each used to return a result computed without the argument,
# unless the comment says it already raised.

SEQUENCE = ["shift", "diff", "cum_sum", "cum_min", "cum_max"]
PLAIN_AGGREGATES = ["sum", "mean", "avg", "min", "max", "count", "median", "std", "stddev", "var", "variance",
                    "first", "last", "skew"]
CLOSERS = ["mean", "sum", "min", "max", "count", "std"]
RANKINGS = ["row_number()", "rank()", "dense_rank()", "ntile(2)"]
CONDITIONALS = ["count_if(g.k > 1)", *(f"{f}_if(g.k > 1, g.k)" for f in ("sum", "avg", "min", "max"))]

REFUSED_WINDOWS = [
    # Unknown keywords.
    *((f"r.v.{f}(by='g')", rf"{f}\(\) got an unexpected keyword argument 'by'") for f in SEQUENCE),
    ("r.v.shift(periods=2)", r"shift\(\) got an unexpected keyword argument 'periods'; it takes n, default, partition_by"),
    ("r.v.shift(2, fill_value=0)", "unexpected keyword argument 'fill_value'"),
    ("r.v.diff(periods=2)", r"diff\(\) got an unexpected keyword argument 'periods'"),
    ("r.v.diff(1, default=0)", r"diff\(\) got an unexpected keyword argument 'default'"),
    ("r.v.cum_sum(n=2)", r"cum_sum\(\) got an unexpected keyword argument 'n'"),
    ("r.v.rolling(2, center=True).sum()", r"rolling\(\) got an unexpected keyword argument 'center'"),  # raised
    ("r.v.rolling(window=2, min_periods=1).sum()", r"rolling\(\) does not support min_periods"),  # raised
    *((f"r.v.rolling(2).{f}(partition_by='g')", rf"{f}\(\) got an unexpected keyword argument 'partition_by'")
      for f in CLOSERS),
    ("r.v.rolling(2).sum(where=r.k > 1)", r"sum\(\) got an unexpected keyword argument 'where'"),
    # The value given twice.
    ("r.v.shift(2, n=2)", r"shift\(\) got multiple values for argument 'n'"),
    ("r.v.diff(1, n=2)", r"diff\(\) got multiple values for argument 'n'"),
    ("r.v.rolling(2, window=3).sum()", r"rolling\(\) got multiple values for argument 'window'"),
    # Positional arguments past the value.
    ("r.v.shift(1, 0)", r"shift\(\) takes at most 1 positional argument, got 2"),
    ("r.v.shift(1, None, 'g')", r"shift\(\) takes at most 1 positional argument, got 3"),
    ("r.v.diff(1, 'g')", r"diff\(\) takes at most 1 positional argument, got 2"),
    ("r.v.rolling(2, 'g').sum()", r"rolling\(\) takes at most 1 positional argument, got 2"),
    ("r.v.cum_sum('g')", r"cum_sum\(\) takes no positional arguments, got 1"),
    ("r.v.rolling(2).sum(3)", r"sum\(\) takes no positional arguments, got 1"),
    # A partition that is not a column or expression partitioned by a constant.
    ("r.v.shift(1, partition_by=1)", r"shift\(\) partition_by must be a column name or an expression"),
    ("r.v.cum_sum(partition_by=True)", r"cum_sum\(\) partition_by must be a column name or an expression"),
    # Missing and invalid values. Given by position, these raised before.
    ("r.v.rolling().sum()", r"rolling\(\) requires a window size"),
    ("r.v.rolling(partition_by='g').sum()", r"rolling\(\) requires a window size"),
    ("r.v.shift(n='2')", r"shift\(\) offset must be an integer"),
    ("r.v.shift(n=1.5)", r"shift\(\) offset must be an integer"),
    ("r.v.shift(n=None)", r"shift\(\) offset must be an integer"),
    ("r.v.shift(n=r.k)", r"shift\(\) offset must be a literal integer"),
    ("r.v.diff(n='2')", r"diff\(\) periods must be an integer"),
    ("r.v.rolling(window=0).sum()", r"rolling\(\) window size must be >= 1"),
    ("r.v.rolling(window=None).sum()", r"rolling\(\) window size must be an integer"),
    ("r.v.rolling(window=r.k).sum()", r"rolling\(\) window size must be a literal integer"),
    # Inside another window, a row expression and .over().
    ("r.v.shift(periods=2).rolling(2).sum()", "unexpected keyword argument 'periods'"),
    ("r.v - r.v.shift(periods=2)", "unexpected keyword argument 'periods'"),
    ("if_else(r.k > 3, r.v.shift(periods=2), 0)", "unexpected keyword argument 'periods'"),
    ("r.v.shift(periods=2).over(partition_by='g')", "unexpected keyword argument 'periods'"),
    ("r.v.rolling(2).sum(where=r.k > 1).over(order_by='k')", "unexpected keyword argument 'where'"),
    # partition_by from both the call and .over(); Python refuses it.
    ("r.v.shift(n=1, partition_by='g').over(partition_by='g')", "mutually exclusive"),
    ("r.v.rolling(window=2, partition_by='g').sum().over(partition_by='g')", "mutually exclusive"),
    # Ranking functions are not methods: they rank by order_by, never by a receiver.
    *((f"r.v.{call}.over(order_by='k')", rf"{call.split('(')[0]}\(\) is a function, not a method")
      for call in RANKINGS),
    ("(r.v + 1).abs().rank().over(order_by='k')", r"rank\(\) is a function, not a method"),
    ("r.v.rolling(2).rank().over(order_by='k')", r"rank\(\) is a function, not a method"),
    ("r.v - r.v.rank().over(order_by='k')", r"rank\(\) is a function, not a method"),
    # Row functions take no keywords through the catch-all.
    ("r.v.gcd(r.k, where=r.k > 1)", r"gcd\(\) got an unexpected keyword argument 'where'"),
]


@pytest.mark.parametrize("form, message", [pytest.param(*c, id=c[0]) for c in REFUSED_WINDOWS])
def test_window_call_refuses_what_it_would_ignore(t, form, message):
    with pytest.raises(ValueError, match=message):
        t.derive(out=_form(form))


REFUSED_AGGREGATES = [
    *((f"g.v.{f}(where=g.k > 1)", rf"{f}\(\) got an unexpected keyword argument 'where'")
      for f in [*PLAIN_AGGREGATES, "percentile", "top_k"]),
    *((f"g.v.{f}(g.k)", rf"{f}\(\) takes no positional arguments, got 1") for f in PLAIN_AGGREGATES),
    ("g.count(where=g.k > 1)", "where"),  # raised: GroupAggProxy.count is a Python callable
    ("g.v.percentile(q=0.9)", r"percentile\(\) got an unexpected keyword argument 'q'; it takes p"),
    ("g.v.percentile(0.5, p=0.9)", r"percentile\(\) got multiple values for argument 'p'"),
    ("g.v.percentile(0.5, 0.9)", r"percentile\(\) takes at most 1 positional argument, got 2"),
    ("g.v.percentile(p=1.5)", r"percentile\(\) p must be between 0 and 1"),
    ("g.v.percentile(p=None)", r"percentile\(\) p must be a number"),
    ("g.v.percentile(p=g.k)", r"percentile\(\) p must be a literal number"),
    ("g.v.top_k(n=2)", r"top_k\(\) got an unexpected keyword argument 'n'; it takes k"),
    ("g.v.top_k(2, k=2)", r"top_k\(\) got multiple values for argument 'k'"),
    ("g.v.top_k(2, 3)", r"top_k\(\) takes at most 1 positional argument, got 2"),
    ("g.v.top_k(k=0)", r"top_k\(\) k must be >= 1"),
    ("g.v.top_k(k=None)", r"top_k\(\) k must be an integer"),
    # Method forms of the listed functions: accepted, but not documented, so
    # they gain no keyword.
    ("g.v.corr(g.k, where=g.k > 1)", r"corr\(\) got an unexpected keyword argument 'where'"),
    ("g.v.corr(g.k, g.k)", r"corr\(\) takes at most 1 positional argument, got 2"),
    ("g.v.covar(g.k, where=g.k > 1)", r"covar\(\) got an unexpected keyword argument 'where'"),
    ("g.g.concat_agg(delimiter='-')", r"concat_agg\(\) got an unexpected keyword argument 'delimiter'"),
    ("g.g.concat_agg('-', '+')", r"concat_agg\(\) takes at most 1 positional argument, got 2"),
    # Conditional aggregates are not methods: they read their arguments only.
    *((f"{on}.{call}", rf"{call.split('(')[0]}\(\) is a function, not a method")
      for on in ("g.v", "g.v.abs()") for call in CONDITIONALS),
    # A receiver count() cannot aggregate counted the group's rows.
    *((f"{on}.count()", "'count' requires a column reference")
      for on in ("g.v.abs()", "g.v.cast('float64')", "g.v.shift(1)", "g.v.rolling(2)")),
]


@pytest.mark.parametrize("aggregation", ["agg", "group_by"])
@pytest.mark.parametrize("form, message", [pytest.param(*c, id=c[0]) for c in REFUSED_AGGREGATES])
def test_aggregate_call_refuses_what_it_would_ignore(t, form, message, aggregation):
    refused = TypeError if form.startswith("g.count(") else ValueError
    with pytest.raises(refused, match=message):
        AGGREGATIONS[aggregation](t, _form(form))


def test_count_never_counts_the_rows_of_a_receiver_it_cannot_read():
    """`g.v.abs().count()` gave 3 here, the rows, where two values are not NULL (#536)."""
    t = SeqFrame.from_dict({"g": ["a", "a", "a"], "v": [1, None, 3]})
    for aggregate in AGGREGATIONS.values():
        with pytest.raises(ValueError, match="'count' requires a column reference"):
            aggregate(t, lambda g: g.v.abs().count())
        # The rows of the group, and the values of a column that are not NULL.
        assert list(aggregate(t, lambda g: g.count()).values()) == [3]
        assert list(aggregate(t, lambda g: g.v.count()).values()) == [2]
    # An expression is counted once it is a column.
    derived = t.derive(w=lambda r: r.v.abs())
    assert derived.agg(out=lambda g: g.w.count()).to_dicts() == [{"out": 2}]


def test_conditional_aggregates_as_functions(t):
    # k > 1 keeps v = 2, 4, 8, 16.
    aggs = {
        "n": lambda g: count_if(g.k > 1),
        "total": lambda g: sum_if(g.k > 1, g.v),
        "mean": lambda g: avg_if(g.k > 1, g.v),
        "low": lambda g: min_if(g.k > 1, g.v),
        "high": lambda g: max_if(g.k < 5, g.v),
    }
    assert t.agg(**aggs).to_dicts() == [{"n": 4, "total": 30, "mean": 7.5, "low": 2, "high": 8}]


def test_ranking_functions_rank_by_order_by():
    # By b the rows are k = 2, 3, 4, 1; a would give another order.
    t = SeqFrame.from_dict({"k": [1, 2, 3, 4], "a": [1, 2, 3, 4], "b": [9, 5, 5, 7]}).sort("k")
    assert _out(t, lambda r: rank().over(order_by="b")) == [4, 1, 1, 3]
    assert _out(t, lambda r: dense_rank().over(order_by="b")) == [3, 1, 1, 2]
    assert _out(t, lambda r: row_number().over(order_by="b", descending=True))[0] == 1
    assert _out(t, lambda r: ntile(2).over(order_by="b")) == [2, 1, 1, 2]


def test_every_operation_that_takes_an_expression_refuses_an_unknown_keyword(t):
    bad = lambda r: r.v.shift(periods=2) > 0  # noqa: E731
    for operation in (
        lambda: t.filter(bad),
        lambda: t.select(bad),
        lambda: t.derive(out=bad),
        lambda: t.sort(bad),
        lambda: t.group_by(bad),
        lambda: t.agg(by=bad, n=lambda g: g.count()),
        lambda: t.group_ordered(bad).first().count(),
        lambda: t.group_ordered(bad).first().to_dicts(),
    ):
        with pytest.raises(ValueError, match="unexpected keyword argument 'periods'"):
            result = operation()
            if hasattr(result, "agg"):  # a group_by builder plans nothing by itself
                result.agg(n=lambda g: g.count())


def test_search_pattern_refuses_a_keyword_it_would_ignore():
    t = SeqFrame.from_dict({"k": [1, 2], "s": ["ab", "cd"]}).sort("k")
    assert t.search_pattern(lambda r: r.s.contains("a"), lambda r: r.s.contains("c")).count() == 1
    with pytest.raises((ValueError, RuntimeError), match=r"contains\(\) got an unexpected keyword argument 'case'"):
        t.search_pattern(lambda r: r.s.contains("A", case=False), lambda r: r.s.contains("c")).count()


def _call(func, on, args=(), **kwargs):
    return {"type": "Call", "func": func, "args": list(args), "kwargs": kwargs, "on": on}


def test_engine_refuses_two_partitions_for_one_window(t):
    """`.over()` refuses this in Python; the engine does not let one win either."""
    v, g, k = ({"type": "Column", "name": n} for n in "vgk")
    one = {"type": "Literal", "dtype": "Int64", "value": 1}
    shift = _call("shift", v, [one], partition_by=g)
    rolling = _call("sum", _call("rolling", v, [one], partition_by=g))
    for call in (shift, rolling):
        window = {"type": "Window", "expr": call, "partition_by": k, "order_by": None}
        with pytest.raises(ValueError, match="partition_by"):
            t._inner.derive_with_window_functions({"out": window})


def test_refusing_a_call_on_a_deep_expression_does_not_overflow(t):
    """The refused call's receiver is dropped on a stack deep enough for it (#335)."""
    raised = []

    def deep(r):
        expr = r.v
        for _ in range(900):
            expr = expr.abs()
        return expr.shift(periods=2)

    def run():
        try:
            t.derive(out=deep)
        except ValueError as e:
            raised.append(str(e))

    size = threading.stack_size(512 * 1024)
    try:
        thread = threading.Thread(target=run)
        thread.start()
        thread.join()
    finally:
        threading.stack_size(size)
    assert raised and "unexpected keyword argument 'periods'" in raised[0]
