"""Tests for the unified ``.over()`` surface on sequence windows (issue #117).

Sequence windows (shift/diff/cum_sum/cum_max/cum_min, rolling(n).agg()) historically
took partition via the ``partition_by=`` kwarg and ordering from the table sort. #117
lets them also accept ``.over(partition_by=, order_by=, desc=)``, sharing one window-spec
entry with the ranking windows.

Rule: window expressions default to table order; ``.over()`` overrides partition/order.

These tests assert:
- parity: ``.over(partition_by=r.grp)`` == the equivalent ``partition_by=`` kwarg
- ``.over(order_by=..., desc=...)`` overrides the table sort
- coexistence of ``.over(partition_by=)`` and the kwarg raises ValueError
- ``.over()`` on a non-window call still raises
"""

import os
import tempfile

import pytest

from seqframe import SeqFrame, ntile, rank, row_number


@pytest.fixture
def grouped_table():
    """Two groups sorted by (grp, value): A[10,20,30] | B[100,200,300]."""
    csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
    csv.write("grp,value\n")
    csv.write("A,10\n")
    csv.write("A,20\n")
    csv.write("A,30\n")
    csv.write("B,100\n")
    csv.write("B,200\n")
    csv.write("B,300\n")
    csv.close()
    t = SeqFrame.read_csv(csv.name).sort("grp", "value")
    yield t
    os.unlink(csv.name)


@pytest.fixture
def single_group_asc():
    """One group sorted ascending by value: [10, 20, 30]."""
    csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
    csv.write("value\n")
    csv.write("10\n")
    csv.write("20\n")
    csv.write("30\n")
    csv.close()
    t = SeqFrame.read_csv(csv.name).sort("value")
    yield t
    os.unlink(csv.name)


def _sorted(df):
    return df.sort_values(["grp", "value"]).reset_index(drop=True)


class TestOverPartitionByParity:
    """`.over(partition_by=r.grp)` must match the `partition_by=` kwarg result."""

    def test_shift_parity(self, grouped_table):
        result = grouped_table.derive(
            lambda r: {
                "kw": r.value.shift(1, partition_by="grp"),
                "ov": r.value.shift(1).over(partition_by=r.grp),
            }
        )
        df = _sorted(result.to_pandas())
        assert df["kw"].equals(df["ov"])  # NaN-aware column comparison
        # spot-check the partition boundary: group B first row is NULL, not 30
        assert df["ov"].isna().iloc[3]

    def test_diff_parity(self, grouped_table):
        result = grouped_table.derive(
            lambda r: {
                "kw": r.value.diff(1, partition_by="grp"),
                "ov": r.value.diff(1).over(partition_by=r.grp),
            }
        )
        df = _sorted(result.to_pandas())
        assert df["kw"].equals(df["ov"])  # NaN-aware column comparison

    def test_cum_sum_parity(self, grouped_table):
        result = grouped_table.derive(
            lambda r: {
                "kw": r.value.cum_sum(partition_by="grp"),
                "ov": r.value.cum_sum().over(partition_by=r.grp),
            }
        )
        df = _sorted(result.to_pandas())
        assert df["kw"].equals(df["ov"])  # NaN-aware column comparison

    def test_cum_max_parity(self, grouped_table):
        result = grouped_table.derive(
            lambda r: {
                "kw": r.value.cum_max(partition_by="grp"),
                "ov": r.value.cum_max().over(partition_by=r.grp),
            }
        )
        df = _sorted(result.to_pandas())
        assert df["kw"].equals(df["ov"])  # NaN-aware column comparison

    def test_cum_min_parity(self, grouped_table):
        result = grouped_table.derive(
            lambda r: {
                "kw": r.value.cum_min(partition_by="grp"),
                "ov": r.value.cum_min().over(partition_by=r.grp),
            }
        )
        df = _sorted(result.to_pandas())
        assert df["kw"].equals(df["ov"])  # NaN-aware column comparison

    def test_rolling_mean_parity(self, grouped_table):
        result = grouped_table.derive(
            lambda r: {
                "kw": r.value.rolling(2, partition_by="grp").mean(),
                "ov": r.value.rolling(2).mean().over(partition_by=r.grp),
            }
        )
        df = _sorted(result.to_pandas())
        assert df["kw"].equals(df["ov"])  # NaN-aware column comparison


class TestOverOrderByOverride:
    """`.over(order_by=..., desc=...)` overrides the table sort."""

    def test_cum_sum_order_by_desc_overrides_table_sort(self, single_group_asc):
        # Table is sorted ascending [10,20,30]. cum_sum default (table order): 10,30,60.
        # over(order_by=value desc) accumulates largest->smallest, so each row's value
        # is the sum of all rows >= it: value=10 -> 60, value=20 -> 50, value=30 -> 30.
        result = single_group_asc.derive(
            lambda r: {
                "default": r.value.cum_sum(),
                "desc": r.value.cum_sum().over(order_by=r.value, desc=True),
            }
        )
        df = result.to_pandas().sort_values("value").reset_index(drop=True)
        assert df["default"].tolist() == [10, 30, 60]
        # value=10 row now sees the whole descending prefix
        assert df["desc"].iloc[0] == 60  # value=10
        assert df["desc"].iloc[1] == 50  # value=20
        assert df["desc"].iloc[2] == 30  # value=30

    def test_shift_order_by_desc_overrides_table_sort(self, single_group_asc):
        # Descending order sequence is 30,20,10; lag(1) -> 30:NULL, 20:30, 10:20.
        result = single_group_asc.derive(
            lambda r: {"prev": r.value.shift(1).over(order_by=r.value, desc=True)}
        )
        df = result.to_pandas().sort_values("value").reset_index(drop=True)
        # value=30 is first in desc order -> NULL
        assert df["prev"].isna().iloc[2]
        assert df["prev"].iloc[1] == 30  # value=20 -> prev is 30
        assert df["prev"].iloc[0] == 20  # value=10 -> prev is 20

    def test_diff_order_by_desc_overrides_table_sort(self, single_group_asc):
        # desc order 30,20,10; diff = col - lag: 30->NULL, 20->20-30=-10, 10->10-20=-10.
        result = single_group_asc.derive(
            lambda r: {
                "default": r.value.diff(1),
                "desc": r.value.diff(1).over(order_by=r.value, desc=True),
            }
        )
        df = result.to_pandas().sort_values("value").reset_index(drop=True)
        assert df["default"].tolist()[1:] == [10, 10]  # ascending diffs
        assert df["desc"].isna().iloc[2]  # value=30 first in desc -> NULL
        assert df["desc"].iloc[1] == -10  # value=20
        assert df["desc"].iloc[0] == -10  # value=10

    def test_cum_max_order_by_desc_overrides_table_sort(self, single_group_asc):
        # desc running max: every row sees 30 as the max of the descending prefix.
        result = single_group_asc.derive(
            lambda r: {
                "default": r.value.cum_max(),
                "desc": r.value.cum_max().over(order_by=r.value, desc=True),
            }
        )
        df = result.to_pandas().sort_values("value").reset_index(drop=True)
        assert df["default"].tolist() == [10, 20, 30]
        assert df["desc"].tolist() == [30, 30, 30]

    def test_cum_min_order_by_desc_overrides_table_sort(self, single_group_asc):
        # desc running min: 30->30, 20->20, 10->10 (min of descending prefix).
        result = single_group_asc.derive(
            lambda r: {
                "default": r.value.cum_min(),
                "desc": r.value.cum_min().over(order_by=r.value, desc=True),
            }
        )
        df = result.to_pandas().sort_values("value").reset_index(drop=True)
        assert df["default"].tolist() == [10, 10, 10]
        assert df["desc"].tolist() == [10, 20, 30]

    def test_rolling_mean_order_by_desc_overrides_table_sort(self, single_group_asc):
        # desc rolling(2).mean() over 30,20,10: 30->30, 20->25, 10->15.
        result = single_group_asc.derive(
            lambda r: {
                "default": r.value.rolling(2).mean(),
                "desc": r.value.rolling(2).mean().over(order_by=r.value, desc=True),
            }
        )
        df = result.to_pandas().sort_values("value").reset_index(drop=True)
        assert df["desc"].iloc[2] == 30  # value=30
        assert df["desc"].iloc[1] == 25  # value=20
        assert df["desc"].iloc[0] == 15  # value=10

    def test_over_partition_and_order_by(self, grouped_table):
        # partition by grp, order by value desc: cum_sum within each group, largest first.
        result = grouped_table.derive(
            lambda r: {"cs": r.value.cum_sum().over(partition_by=r.grp, order_by=r.value, desc=True)}
        )
        df = _sorted(result.to_pandas())
        # Group A [10,20,30] desc cumsum: value=30->30, 20->50, 10->60
        assert df["cs"].iloc[0] == 60  # A,10
        assert df["cs"].iloc[1] == 50  # A,20
        assert df["cs"].iloc[2] == 30  # A,30
        # Group B resets: value=300->300, 200->500, 100->600
        assert df["cs"].iloc[3] == 600  # B,100
        assert df["cs"].iloc[5] == 300  # B,300


class TestOverCoexistenceError:
    """Passing partition_by via both `.over()` and the kwarg is an error."""

    def test_shift_both_partition_by_raises(self, grouped_table):
        with pytest.raises(ValueError):
            grouped_table.derive(
                lambda r: {"x": r.value.shift(1, partition_by="grp").over(partition_by=r.grp)}
            )

    def test_cum_sum_both_partition_by_raises(self, grouped_table):
        with pytest.raises(ValueError):
            grouped_table.derive(
                lambda r: {"x": r.value.cum_sum(partition_by="grp").over(partition_by=r.grp)}
            )

    def test_rolling_both_partition_by_raises(self, grouped_table):
        # kwarg lives on the inner rolling() call
        with pytest.raises(ValueError):
            grouped_table.derive(
                lambda r: {
                    "x": r.value.rolling(2, partition_by="grp").mean().over(partition_by=r.grp)
                }
            )

    def test_over_order_by_without_kwarg_partition_ok(self, grouped_table):
        # order_by via over + partition via kwarg is NOT a partition conflict -> allowed
        result = grouped_table.derive(
            lambda r: {"x": r.value.shift(1, partition_by="grp").over(order_by=r.value)}
        )
        assert len(result.to_pandas()) == 6


class TestOverNonWindowGuard:
    """`.over()` on a non-window expression still raises ValueError."""

    def test_over_on_abs_raises(self, grouped_table):
        with pytest.raises(ValueError):
            grouped_table.derive(lambda r: {"x": r.value.abs().over(partition_by=r.grp)})

    def test_over_on_bare_column_raises(self, grouped_table):
        # A bare column (r.age.over(...)) is not a window expression; the guard
        # lives on ColumnExpr.over so it raises instead of becoming a generic call.
        with pytest.raises(ValueError):
            grouped_table.derive(lambda r: {"x": r.value.over(partition_by=r.grp)})

    def test_over_on_column_expr_direct_raises(self):
        from seqframe.expr.types import ColumnExpr

        with pytest.raises(ValueError):
            ColumnExpr("age").over(partition_by=ColumnExpr("grp"))


class TestOverSortGuard:
    """A sequence `.over(partition_by=...)` with no explicit order_by still
    depends on table order, so it must require a prior .sort()."""

    @pytest.fixture
    def unsorted(self):
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("grp,value\nA,10\nB,100\nA,20\nB,200\n")
        csv.close()
        t = SeqFrame.read_csv(csv.name)  # deliberately NOT sorted
        yield t
        os.unlink(csv.name)

    def test_over_partition_only_requires_sort(self, unsorted):
        from seqframe.exceptions import SortRequiredError

        with pytest.raises(SortRequiredError):
            unsorted.derive(lambda r: {"prev": r.value.shift(1).over(partition_by=r.grp)})

    def test_over_explicit_order_by_does_not_require_sort(self, unsorted):
        # An explicit .over(order_by=...) carries its own ordering -> no sort needed.
        result = unsorted.derive(
            lambda r: {"prev": r.value.shift(1).over(partition_by=r.grp, order_by=r.value)}
        )
        assert len(result.to_pandas()) == 4

    @pytest.mark.parametrize(
        "build",
        [
            lambda r: row_number().over(),
            lambda r: rank().over(partition_by=r.grp),
            lambda r: ntile(2).over(partition_by="grp"),
        ],
        ids=["row_number", "rank-partitioned", "ntile-partitioned-by-name"],
    )
    def test_ranking_without_order_by_requires_sort(self, unsorted, build):
        # Without order_by a ranking function ranks in table order; on a
        # table with none, DataFusion failed with an internal error (#312).
        from seqframe.exceptions import SortRequiredError

        with pytest.raises(SortRequiredError, match="ranking function"):
            unsorted.derive(x=build)

    def test_ranking_without_order_by_follows_table_order(self, unsorted):
        out = unsorted.sort("value").derive(
            rn=lambda r: row_number().over(),
            rk=lambda r: rank().over(partition_by=r.grp),
        )
        assert out.to_dicts() == [
            {"grp": "A", "value": 10, "rn": 1, "rk": 1},
            {"grp": "A", "value": 20, "rn": 2, "rk": 2},
            {"grp": "B", "value": 100, "rn": 3, "rk": 1},
            {"grp": "B", "value": 200, "rn": 4, "rk": 2},
        ]


class TestOverColumnNames:
    """``.over()`` takes a column name for ``partition_by=`` and ``order_by=``,
    as the window methods' own ``partition_by=`` does (#312)."""

    @pytest.fixture
    def table(self):
        import pyarrow as pa

        return SeqFrame.from_arrow(
            pa.table({"u": ["a", "a", "b", "b"], "U": [1, 1, 1, 1], "v": [4, 2, 3, 1]})
        ).sort("v")

    def test_partition_by_name_matches_expression(self, table, engine_layout):
        by_name = table.derive(x=lambda r: rank().over(partition_by="u", order_by=r.v))
        by_expr = table.derive(x=lambda r: rank().over(partition_by=r.u, order_by=r.v))
        assert by_name.to_dicts() == by_expr.to_dicts()
        assert [row["x"] for row in by_name.to_dicts()] == [1, 1, 2, 2]

    def test_order_by_name_matches_expression(self, table, engine_layout):
        by_name = table.derive(x=lambda r: row_number().over(order_by="v", descending=True))
        by_expr = table.derive(x=lambda r: row_number().over(order_by=r.v, descending=True))
        assert by_name.to_dicts() == by_expr.to_dicts()
        assert [row["x"] for row in by_name.to_dicts()] == [4, 3, 2, 1]

    def test_sequence_window_takes_a_partition_name(self, table, engine_layout):
        by_name = table.derive(x=lambda r: r.v.shift(1).over(partition_by="u"))
        assert [row["x"] for row in by_name.to_dicts()] == [None, None, 1, 2]

    def test_name_is_exact(self, table):
        # "U" is a column of its own, so it is one partition, not "u"'s two.
        out = table.derive(x=lambda r: rank().over(partition_by="U", order_by=r.v))
        assert [row["x"] for row in out.to_dicts()] == [1, 2, 3, 4]

    @pytest.mark.parametrize("kwarg", ["partition_by", "order_by"])
    def test_unknown_name_raises_column_not_found(self, table, kwarg):
        from seqframe.exceptions import ColumnNotFoundError

        with pytest.raises(ColumnNotFoundError, match=f"{kwarg} column 'w' not found"):
            table.derive(x=lambda r: rank().over(**{"order_by": r.v, kwarg: "w"}))

    @pytest.mark.parametrize("value", [["u"], 1])
    def test_other_values_raise_type_error(self, table, value):
        with pytest.raises(TypeError, match=r"\.over\(partition_by=\) takes one column name"):
            table.derive(x=lambda r: rank().over(partition_by=value, order_by=r.v))
