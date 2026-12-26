"""Arguments and receivers of row functions the expression catch-all captures (#541).

`r.a.gcd(r.b)` has no Python signature: the call is recorded as written, and
the engine read the arguments it needed without checking for others, so
`r.a.gcd(r.b, r.c)` gave `gcd(a, b)` and `r.a.coalesce(r.b)` gave `b`. The
engine now refuses an extra positional argument, and the receiver of a
function that reads its arguments only, in every operation that takes an
expression; `test_call_arguments.py` covers window and aggregate calls (#536).

Every expected result is worked out by hand, never by running another SeqFrame
form.
"""

import datetime
import math

import pytest

from seqframe import SeqFrame, coalesce, if_else
from seqframe.expr import concat_ws, gcd, lcm, now, rand, today

# gcd(12, 8, 3) is 1 and gcd(12, 8) is 4, so an ignored r.c shows.
ROW = {"a": [12], "b": [8], "c": [3], "n": [5], "s": ["aXb"], "d": [datetime.date(2024, 1, 15)]}
NAMES = {"coalesce": coalesce, "if_else": if_else, "concat_ws": concat_ws, "gcd": gcd, "lcm": lcm,
         "now": now, "today": today, "rand": rand}


@pytest.fixture
def t():
    return SeqFrame.from_dict(ROW)


def _form(source):
    return eval(f"lambda r: {source}", dict(NAMES))


def _out(table, source):
    return table.derive(o=_form(source)).to_dicts()[0]["o"]


# The supported forms, each at the most arguments it takes, keep their results.
SUPPORTED = [
    ("gcd(r.a, r.b)", 4),
    ("r.a.gcd(r.b)", 4),
    ("r.a.math_gcd(r.b)", 4),
    ("lcm(r.a, r.b)", 24),
    ("r.a.lcm(r.b)", 24),
    ("r.n.factorial()", 120),
    ("coalesce(r.a, r.b)", 12),
    ("coalesce(None, r.b, r.c)", 8),
    ("r.a.fill_null(r.b)", 12),
    ("if_else(r.a > 1, r.b, r.c)", 8),
    ("concat_ws('-', r.s, r.s, r.s)", "aXb-aXb-aXb"),
    ("r.a.math_power(2)", 144.0),
    ("r.a.math_log(2)", pytest.approx(3.584962500721156)),
    ("r.c.math_atan2(r.c)", pytest.approx(math.pi / 4)),
    ("r.a.round(1)", 12),
    ("r.a.is_in([1, 12, 30])", True),
    ("r.a.cast('float64')", 12.0),
    ("r.s.str_contains('X')", True),
    ("r.s.str_upper()", "AXB"),
    ("r.s.s.upper()", "AXB"),
    ("r.s.s.slice(1, 1)", "X"),
    ("r.s.s.replace('X', '-')", "a-b"),
    ("r.s.s.split('X', 2)", "b"),
    ("r.s.s.pad_left(5, '*')", "**aXb"),
    ("r.s.s.pad_right(5, '*')", "aXb**"),
    ("r.s.s.concat('-', r.s)", "aXb-aXb"),
    ("r.d.dt.year()", 2024),
    ("r.d.dt.add(1, 1, 1, 0, 0, 0, 1)", datetime.date(2025, 2, 23)),
    ("r.d.dt.diff(r.d, 'day')", 0),
]


@pytest.mark.parametrize("form, expected", [pytest.param(*c, id=c[0]) for c in SUPPORTED])
def test_supported_forms_keep_their_results(t, form, expected):
    assert _out(t, form) == expected


# (the call, the error it raises). Each used to return a result computed
# without the refused argument or receiver.
REFUSED = [
    # Extra positional arguments.
    ("r.a.gcd(r.b, r.c)", r"gcd\(\) takes at most 1 positional argument, got 2"),
    ("r.a.math_gcd(r.b, r.c)", r"math_gcd\(\) takes at most 1 positional argument, got 2"),
    ("r.a.lcm(r.b, r.c)", r"lcm\(\) takes at most 1 positional argument, got 2"),
    ("r.n.factorial(r.c)", r"factorial\(\) takes no positional arguments, got 1"),
    ("r.s.str_contains('X', False)", r"str_contains\(\) takes at most 1 positional argument, got 2"),
    ("r.s.str_upper(1)", r"str_upper\(\) takes no positional arguments, got 1"),
    ("r.s.str_len(1)", r"str_len\(\) takes no positional arguments, got 1"),
    ("r.n.str_char(1)", r"str_char\(\) takes no positional arguments, got 1"),
    ("r.s.str_slice(0, 1, 2)", r"str_slice\(\) takes at most 2 positional arguments, got 3"),
    ("r.s.str_replace('X', '-', 1)", r"str_replace\(\) takes at most 2 positional arguments, got 3"),
    ("r.s.str_pad_left(5, '*', 1)", r"str_pad_left\(\) takes at most 2 positional arguments, got 3"),
    ("r.a.math_power(2, 3)", r"math_power\(\) takes at most 1 positional argument, got 2"),
    ("r.a.math_log(2, 3)", r"math_log\(\) takes at most 1 positional argument, got 2"),
    ("r.a.math_atan2(r.b, r.c)", r"math_atan2\(\) takes at most 1 positional argument, got 2"),
    ("r.a.math_sqrt(2)", r"math_sqrt\(\) takes no positional arguments, got 1"),
    ("r.d.dt_year(1)", r"dt_year\(\) takes no positional arguments, got 1"),
    ("r.d.dt_diff(r.d, 'day', 1)", r"dt_diff\(\) takes at most 2 positional arguments, got 3"),
    ("r.d.dt_add(0, 0, 0, 0, 0, 0, 0, 1)", r"dt_add\(\) takes at most 7 positional arguments, got 8"),
    ("r.a.gcd(r.b).math_sqrt(1)", r"math_sqrt\(\) takes no positional arguments, got 1"),
    ("r.a + r.a.gcd(r.b, r.c)", r"gcd\(\) takes at most 1 positional argument"),
    ("if_else(r.a > 1, r.a.gcd(r.b, r.c), 0)", r"gcd\(\) takes at most 1 positional argument"),
    # Receivers of functions that read their arguments only.
    ("r.a.coalesce(r.b)", r"coalesce\(\) is a function, not a method: .* write coalesce\(a, b, \.\.\.\)"),
    ("r.a.gcd(r.b).coalesce(r.b, r.c)", r"coalesce\(\) is a function, not a method"),
    ("r.a.if_else(r.a > 1, r.b, r.c)", r"if_else\(\) is a function, not a method"),
    ("r.s.str_concat_ws('-', r.s, r.s)", r"str_concat_ws\(\) is a function, not a method"),
    # rand() is staged as a column of draws (#298); a receiver is not one.
    ("r.a.math_rand()", r"math_rand\(\) is a function, not a method: .* write rand\(\)"),
    ("r.a > r.a.math_rand()", r"math_rand\(\) is a function, not a method"),
    ("r.d.dt_now()", r"dt_now\(\) is a function, not a method: .* write now\(\)"),
    ("r.d.dt_today()", r"dt_today\(\) is a function, not a method: .* write today\(\)"),
    # Keywords were refused before (#536); a known row function now names them earlier.
    ("r.a.gcd(r.b, where=r.c > 1)", r"gcd\(\) got an unexpected keyword argument 'where'"),
]


@pytest.mark.parametrize("form, message", [pytest.param(*c, id=c[0]) for c in REFUSED])
def test_row_call_refuses_what_it_would_ignore(t, form, message):
    with pytest.raises(ValueError, match=message):
        t.derive(o=_form(form))


def test_every_operation_that_takes_an_expression_refuses_an_extra_argument(t):
    t = t.sort("a")
    extra = lambda r: r.a.gcd(r.b, r.c) == 4  # noqa: E731
    receiver = lambda r: r.a.coalesce(r.b) == 8  # noqa: E731
    for bad, message in ((extra, "takes at most 1 positional argument"), (receiver, "not a method")):
        for operation in (
            lambda: t.filter(bad),
            lambda: t.select(bad),
            lambda: t.derive(o=bad),
            lambda: t.sort(bad),
            lambda: t.group_by(bad).agg(n=lambda g: g.count()),
            lambda: t.agg(by=bad, n=lambda g: g.count()),
            lambda: t.group_ordered(bad).first().count(),
            lambda: t.group_ordered(bad).first().to_dicts(),
            lambda: t.delete(bad),
            lambda: t.derive(o=lambda r: bad(r) & (r.a.shift(1) > 0)),
        ):
            with pytest.raises(ValueError, match=message):
                operation()


def test_search_pattern_refuses_an_extra_argument():
    t = SeqFrame.from_dict({"k": [1, 2], "s": ["ab", "cd"]}).sort("k")
    assert t.search_pattern(lambda r: r.s.contains("a"), lambda r: r.s.contains("c")).count() == 1
    with pytest.raises((ValueError, RuntimeError), match=r"contains\(\) takes at most 1 positional argument"):
        t.search_pattern(lambda r: r.s.contains("A", False), lambda r: r.s.contains("c")).count()
    with pytest.raises((ValueError, RuntimeError), match=r"starts_with\(\) takes at most 1 positional"):
        t.search_pattern(lambda r: r.s.starts_with("a", 1), lambda r: r.s.contains("c")).count()


def test_the_filter_that_kept_a_row_now_raises(t):
    """`filter(lambda r: r.a.gcd(r.b, r.c) == 4)` kept the row, where gcd(12, 8, 3) is 1."""
    assert t.filter(lambda r: r.a.gcd(r.b) == 4).count() == 1
    with pytest.raises(ValueError, match=r"gcd\(\) takes at most 1 positional argument, got 2"):
        t.filter(lambda r: r.a.gcd(r.b, r.c) == 4).count()


def _call(func, on, *args):
    return {"type": "Call", "func": func, "args": list(args), "kwargs": {}, "on": on}


def test_engine_refuses_an_extra_argument_to_a_free_function(t):
    """Python's free functions bind their own arguments; the engine checks them too."""
    a, b, c = ({"type": "Column", "name": n} for n in "abc")
    accepted = SeqFrame._from_inner(t._inner.derive({"o": _call("math_gcd", None, a, b)}))
    assert accepted.to_dicts()[0]["o"] == 4
    for call, message in (
        (_call("math_gcd", None, a, b, c), r"math_gcd\(\) takes at most 2 positional arguments, got 3"),
        (_call("if_else", None, a, b, c, a), r"if_else\(\) takes at most 3 positional arguments, got 4"),
        (_call("abs", None, a, b), r"abs\(\) takes at most 1 positional argument, got 2"),
        (_call("dt_now", None, a), r"dt_now\(\) takes no positional arguments, got 1"),
    ):
        with pytest.raises(ValueError, match=message):
            t._inner.derive({"o": call})


# `between` and `pct_change` write their receiver more than once, so they pin
# each rand() in it to one draw (#298). Pinning replaced every math_rand call
# by a draw, receiver and arguments dropped, before the engine could refuse
# it (R1-F1 of #541's review): `r.a.math_rand(42).between(0, 1)` gave True.
def _free_rand(*args, **kwargs):
    from seqframe.expr.base import Expr
    from seqframe.expr.types import CallExpr

    return CallExpr(
        "math_rand",
        tuple(Expr._coerce(a) for a in args),
        {k: Expr._coerce(v) for k, v in kwargs.items()},
        on=None,
    )


PINNED_REFUSED = [
    (lambda r: r.a.math_rand(), r"math_rand\(\) is a function, not a method"),
    (lambda r: r.a.math_rand(42), r"math_rand\(\) is a function, not a method"),
    (lambda r: r.a.math_rand(seed=1), r"math_rand\(\) is a function, not a method"),
    (lambda r: _free_rand(42), r"math_rand\(\) takes no positional arguments, got 1"),
    (lambda r: _free_rand(seed=1), r"math_rand\(\) got an unexpected keyword argument 'seed'"),
    # Nested in the pinned receiver, beside a valid rand().
    (lambda r: (r.a + r.a.math_rand(42)) * 2, r"math_rand\(\) is a function, not a method"),
    (lambda r: rand() + _free_rand(42), r"math_rand\(\) takes no positional arguments, got 1"),
    (lambda r: if_else(r.a > 1, r.b.math_rand(), rand()), r"math_rand\(\) is a function, not a method"),
]
PINNED_IDS = [
    "r.a.math_rand()", "r.a.math_rand(42)", "r.a.math_rand(seed=1)", "math_rand(42)",
    "math_rand(seed=1)", "(r.a + r.a.math_rand(42)) * 2", "rand() + math_rand(42)",
    "if_else(r.a > 1, r.b.math_rand(), rand())",
]
PINNING = [
    pytest.param(lambda x: x.between(0, 1), id="between"),
    pytest.param(lambda x: x.pct_change(), id="pct_change"),
]


@pytest.mark.parametrize("pin", PINNING)
@pytest.mark.parametrize("receiver, message", [pytest.param(*c, id=i) for c, i in zip(PINNED_REFUSED, PINNED_IDS)])
def test_pinning_keeps_what_a_math_rand_call_is_given(t, pin, receiver, message):
    t = t.sort("a")
    with pytest.raises(ValueError, match=message):
        t.derive(o=lambda r: pin(receiver(r))).to_dicts()
    with pytest.raises(ValueError, match=message):
        t.filter(lambda r: pin(receiver(r)).is_null() | pin(receiver(r)).is_not_null()).to_dicts()


def _draw_calls(serialized):
    """The math_rand nodes of a serialized expression."""
    if isinstance(serialized, list):
        return [n for v in serialized for n in _draw_calls(v)]
    if not isinstance(serialized, dict) or serialized.get("type") == "Literal":
        return []
    own = [serialized] if serialized.get("type") == "Call" and serialized.get("func") == "math_rand" else []
    return own + [n for v in serialized.values() for n in _draw_calls(v)]


@pytest.mark.parametrize("pin, copies", [
    pytest.param(lambda x: x.between(0, 1), 2, id="between"),
    pytest.param(lambda x: x.pct_change(), 3, id="pct_change"),
])
def test_pinning_still_gives_rand_one_draw(pin, copies):
    """A valid rand() in the pinned receiver is one draw in every copy; a
    malformed math_rand beside it is kept as written, receiver and argument."""
    from seqframe.expr.proxy import SchemaProxy

    r = SchemaProxy({"a": "Int64"})
    one = _draw_calls(pin(rand() * 2).serialize())
    assert len(one) == copies and len({n["draw"] for n in one}) == 1
    two = _draw_calls(pin(rand() + rand()).serialize())
    assert len(two) == 2 * copies and len({n["draw"] for n in two}) == 2

    mixed = _draw_calls(pin(rand() + r.a.math_rand(42)).serialize())
    pinned = [n for n in mixed if "draw" in n]
    kept = [n for n in mixed if "draw" not in n]
    assert len(pinned) == copies and len({n["draw"] for n in pinned}) == 1
    assert len(kept) == copies
    for n in kept:
        assert n["on"] == {"type": "Column", "name": "a"}
        assert [a["value"] for a in n["args"]] == [42]


def test_pinned_rand_keeps_its_results(t):
    """rand() in [0, 1) is always between 0 and 1, read once or three times."""
    assert _out(t, "rand().between(0, 1)") is True
    assert _out(t, "(rand() * 0).between(0, 0)") is True
