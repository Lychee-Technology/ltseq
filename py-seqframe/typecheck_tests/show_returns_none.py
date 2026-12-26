# pyright: reportUnnecessaryTypeIgnoreComment=true
"""`SeqFrame.show()` returns `None` (contract §7.9, #313).

The stub must say so, so that a chain continuing from `show()` is a type
error rather than an `AttributeError` at run time.
"""

from typing import assert_type

from seqframe import SeqFrame


def show_returns_none(t: SeqFrame) -> None:
    assert_type(t.show(), None)
    assert_type(t.show(5), None)


def no_chain_after_show(t: SeqFrame) -> None:
    t.show().count()  # pyright: ignore[reportAttributeAccessIssue]
