# pyright: reportUnnecessaryTypeIgnoreComment=true
"""The stubs declare the names `ltseq` binds, and no others (#146).

Each import or attribute below marked with an ignore raises `ImportError` or
`AttributeError` at run time; if a stub starts declaring it again, pyright
reports the ignore as unnecessary and this check fails.
`test_stub_parity.py` runs the same names.
"""

from typing import assert_type

from ltseq import Cursor  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import LiteralExpr  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import LookupExpr  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import NestedSchemaProxy  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import SQLPartitionedTable  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import char  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import concat_ws  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import factorial  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import gcd  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import lcm  # pyright: ignore[reportAttributeAccessIssue]
from ltseq import str_char  # pyright: ignore[reportAttributeAccessIssue]
from ltseq.expr import StringAccessor  # pyright: ignore[reportAttributeAccessIssue]
from ltseq.expr import TemporalAccessor  # pyright: ignore[reportAttributeAccessIssue]
from ltseq.expr import WindowExpr  # pyright: ignore[reportAttributeAccessIssue]

from ltseq import LTSeq, PartitionedTable
from ltseq import cursor, partitioning
from ltseq.expr import char as _char, concat_ws as _concat_ws, factorial as _factorial
from ltseq.expr import gcd as _gcd, lcm as _lcm, str_char as _str_char


def removed_method(t: LTSeq) -> None:
    t.stateful_scan(lambda state, row: state, 0)  # pyright: ignore[reportAttributeAccessIssue]


def unexported_functions_come_from_ltseq_expr(t: LTSeq) -> None:
    t.derive(a=lambda r: _gcd(r.x, r.y), b=lambda r: _lcm(r.x, r.y), c=lambda r: _factorial(r.x))
    t.derive(a=lambda r: _char(r.x), b=lambda r: _str_char(r.x), c=lambda r: _concat_ws("-", r.s, r.u))


def unexported_classes_keep_their_types(t: LTSeq) -> None:
    """Methods returning a class `ltseq` does not export are still typed as it."""
    assert_type(LTSeq.scan("data.csv"), cursor.Cursor)
    assert_type(t.partition("g"), PartitionedTable | partitioning.SQLPartitionedTable)


def search_first_always_returns_a_table(t: LTSeq) -> None:
    """No match gives an empty table, never `None`."""
    assert_type(t.search_first(lambda r: r.x > 1), LTSeq)
    assert_type(t.search_first(lambda r: r.x > 1).count(), int)
