"""The linear-scan kernel against the materialized group count.

``group_ordered(pred).first().count()`` runs the linear-scan kernel when the
predicate is eligible and otherwise materializes. The reference is the
materialized count. Every (table, column, literal, predicate) must agree,
except the cells of an open issue, which are pinned in ``KNOWN`` so that a
fix or a new divergence both show. None is pinned now: the NULL cells agree
since #189's fix, and the Float64 ``-0.0`` cells since #244's.
"""

from __future__ import annotations

import operator

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from . import grid

LITERALS = [
    "i0", "i1", "im1", "i2p53", "i2p53p1", "imax",
    "f0", "fm0", "f1", "f1_5", "f0_1", "f2p53", "fnan", "finf",
    "D1_5", "s1", "bT", "none", "dt_mid", "dt_utc",
]
COLUMNS = ["i32", "i64", "u32", "u64", "f32", "f64", "d5", "ts_us", "ts_ny", "str", "bool", "dict_i64", "date32"]
COMPARISONS = {
    "eq": operator.eq, "ne": operator.ne, "gt": operator.gt, "lt": operator.lt, "ge": operator.ge, "le": operator.le,
}
PREDICATES = list(COMPARISONS) + ["diff_gt", "ne_or_gt"]

# (table, column, literal, predicate) -> the open issue the cell disagrees under.
KNOWN: dict[tuple[str, str, str, str], str] = {}


def predicates(col, value):
    c = lambda r: getattr(r, col)  # noqa: E731
    out = {name: (lambda r, op=op: op(c(r).shift(1), value)) for name, op in COMPARISONS.items()}
    out["diff_gt"] = lambda r: (c(r) - c(r).shift(1)) > value
    out["ne_or_gt"] = lambda r: (c(r) != c(r).shift(1)) | (c(r).shift(1) > value)
    return out


def tables():
    base = grid.arrow_table()
    yield "nulls", base
    filled = {}
    for name in base.column_names:
        column = base.column(name)
        if column.null_count:
            column = pc.fill_null(column, column.drop_null()[0])
        filled[name] = column
    yield "clean", pa.table(filled)
    yield "negzero", pa.table({
        "k": pa.array(range(6), pa.int64()),
        "f64": pa.array([1.0, 2.0, -0.0, 3.0, 0.0, 4.0], pa.float64()),
        "i64": pa.array([1, 2, 0, 3, 0, 4], pa.int64()),
    })


def count_outcome(fn):
    try:
        return ("ok", fn())
    except Exception as error:  # noqa: BLE001 - the class is the outcome
        return ("error", type(error).__name__)


TABLES = dict(tables())


def table_columns():
    """Every (table, column) the grid runs, in a fixed order.

    Each is a test case of its own (#437): a table's cells took 110 s in
    one case, the second-longest test of the suite and a bound on any
    parallel run (#436). Split by column, the cells and their order within a
    column are unchanged.
    """
    for name, arrow in TABLES.items():
        for col in COLUMNS:
            if col in arrow.column_names:
                yield pytest.param(name, col, id=f"{name}-{col}")


def test_every_pinned_cell_is_in_a_case():
    """A pinned cell of a (table, column) no case runs would go unchecked."""
    cases = {tuple(case.values) for case in table_columns()}
    assert {(name, col) for name, col, _, _ in KNOWN} <= cases


@pytest.mark.parametrize("name,col", list(table_columns()))
def test_fast_count_matches_materialized_count(name, col):
    from seqframe import SeqFrame

    arrow = TABLES[name]
    t = SeqFrame.from_arrow(arrow).sort("k")
    mismatches = {}
    for lit in LITERALS:
        value = grid.literals()[lit]
        for pred_name, pred in predicates(col, value).items():
            reference = count_outcome(lambda: t.group_ordered(pred).first().to_arrow().num_rows)
            fast = count_outcome(lambda: t.group_ordered(pred).first().count())
            if reference != fast:
                mismatches[(name, col, lit, pred_name)] = (reference, fast)
    known = {cell for cell in KNOWN if cell[:2] == (name, col)}
    unexpected = {cell: outcome for cell, outcome in mismatches.items() if cell not in known}
    assert not unexpected, "\n".join(f"{cell}: reference={ref} fast={fast}" for cell, (ref, fast) in unexpected.items())
    fixed = known - set(mismatches)
    assert not fixed, f"pinned mismatches that now agree (fixed?): {sorted(fixed)}"
