# pyright: reportUnnecessaryTypeIgnoreComment=true
"""Both documented spellings of a `when` chain type-check; unfinished ones do not (#146).

`when(cond, value)` is a finished branch, `when(cond)` waits for
`.then(value)`. Each refused line below raises at run time.
"""

from typing import assert_type

from ltseq import ColumnExpr, LTSeq, when
from ltseq.expr import CallExpr, WhenChain


def both_spellings(c: ColumnExpr) -> None:
    assert_type(when(c > 1, "a"), WhenChain)
    assert_type(when(c > 1).then("a"), WhenChain)
    assert_type(when(c > 1, "a").when(c > 2, "b").otherwise("c"), CallExpr)
    assert_type(when(c > 1).then("a").when(c > 2).then("b").otherwise("c"), CallExpr)
    assert_type(when(c > 1, "a").when(c > 2).then("b").otherwise("c"), CallExpr)


def a_branch_without_a_value(c: ColumnExpr) -> None:
    when(c > 1).otherwise("b")  # pyright: ignore[reportAttributeAccessIssue]


def a_branch_with_two_values(c: ColumnExpr) -> None:
    when(c > 1, "a").then("b")  # pyright: ignore[reportArgumentType]


def over_on_a_bare_column(t: LTSeq) -> None:
    """`.over()` needs a window; on a column it raises `ValueError`."""
    t.derive(v=lambda r: r.x.over(partition_by="g"))  # pyright: ignore[reportArgumentType]
    t.derive(v=lambda r: r.x.over("g"))  # pyright: ignore[reportArgumentType]
    t.derive(v=lambda r: r.x.shift(1).over(partition_by="g", order_by="x"))
