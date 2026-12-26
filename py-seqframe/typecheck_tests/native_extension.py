# pyright: reportUnnecessaryTypeIgnoreComment=true
"""The native stub states the extension's own parameter names and defaults (#146).

`seqframe_core` is internal; this checks the calls the Python layer makes.
Each refused line below raises `TypeError` or `AttributeError` at run time.
"""

from typing import assert_type

from seqframe.seqframe_core import SeqFrameCursor, SeqFrameTable

E: dict[str, object] = {"type": "Column", "name": "x"}


def keyword_calls(a: SeqFrameTable, b: SeqFrameTable) -> None:
    a.agg(group_expr=None, agg_dict={"n": E})
    a.join(b, left_key_expr_dict=E, right_key_expr_dict=E, join_type="inner", suffix="_r")
    a.pivot(index_cols=["g"], pivot_col="c", value_col="v", agg_fn="sum")
    a.search_pattern(step_predicates=[E], partition_by="g")
    a.intersect(b, key_expr_dict=None)
    a.sort(sort_exprs=[E], desc_flags=[False], nulls_last_flags=[True])
    a.assume_sorted(sort_exprs=[E], desc_flags=[False])
    a.slice(offset=0, length=None)
    assert_type(SeqFrameTable.from_csv("data.csv", has_header=False), SeqFrameTable)
    assert_type(SeqFrameTable(), SeqFrameTable)
    assert_type(a.explain_plan(), tuple[str, str])


def cursors(scanned: SeqFrameCursor) -> None:
    """A scan returns a cursor; nothing else creates one."""
    assert_type(SeqFrameTable.scan_csv("data.csv"), SeqFrameCursor)
    assert_type(SeqFrameTable.scan_parquet("data.parquet"), SeqFrameCursor)
    assert_type(scanned.get_column_names(), list[str])
    SeqFrameCursor()  # pyright: ignore[reportCallIssue]
    SeqFrameCursor("data.csv")  # pyright: ignore[reportArgumentType]


def names_the_extension_lacks(a: SeqFrameTable) -> None:
    a.drop_columns(["x"])  # pyright: ignore[reportAttributeAccessIssue]
    a.sort_by([E], [False])  # pyright: ignore[reportAttributeAccessIssue]


def required_arguments(a: SeqFrameTable, b: SeqFrameTable) -> None:
    a.show()  # pyright: ignore[reportCallIssue]
    a.slice()  # pyright: ignore[reportCallIssue]
    a.slice(1)  # pyright: ignore[reportCallIssue]
    a.distinct()  # pyright: ignore[reportCallIssue]
    a.distinct(None)  # pyright: ignore[reportArgumentType]
    a.intersect(b)  # pyright: ignore[reportCallIssue]


def facade_parameter_names(a: SeqFrameTable, b: SeqFrameTable) -> None:
    """The facade's `how` is the extension's `join_type`."""
    a.join(b, E, E, how="inner", suffix="_r")  # pyright: ignore[reportCallIssue]
