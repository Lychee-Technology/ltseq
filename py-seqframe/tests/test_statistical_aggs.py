"""Tests for Phase 4.1: Statistical Aggregation Functions.

Tests the median(), percentile(p), variance(), var(), std() and stddev()
aggregate functions, and that the unsupported mode() is refused.
"""

import math
import os
import tempfile
from decimal import Decimal

import pyarrow as pa
import pytest

from seqframe import SeqFrame, count_if, sum_if


class TestMedian:
    """Tests for median() aggregate function."""

    @pytest.fixture
    def sample_table(self):
        """Create sample table with numeric data."""
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("region,value\n")
        csv.write("East,10\n")
        csv.write("East,20\n")
        csv.write("East,30\n")
        csv.write("West,100\n")
        csv.write("West,200\n")
        csv.write("West,300\n")
        csv.write("West,400\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    def test_median_with_groupby(self, sample_table):
        """median() should return middle value for each group."""
        result = sample_table.agg(
            by=lambda r: r.region, median_value=lambda g: g.value.median()
        )
        df = result.to_pandas()

        assert len(df) == 2

        east_row = df[df["region"] == "East"].iloc[0]
        west_row = df[df["region"] == "West"].iloc[0]

        # East: [10, 20, 30] -> median = 20
        assert east_row["median_value"] == 20.0

        # West: [100, 200, 300, 400] -> median = (200 + 300) / 2 = 250
        assert west_row["median_value"] == 250.0

    def test_median_without_groupby(self, sample_table):
        """median() should work for full table aggregation."""
        result = sample_table.agg(median_value=lambda g: g.value.median())
        df = result.to_pandas()

        assert len(df) == 1
        # Values: [10, 20, 30, 100, 200, 300, 400] -> median = 100
        assert df["median_value"].iloc[0] == 100.0


class TestPercentile:
    """Tests for percentile(p) aggregate function."""

    @pytest.fixture
    def sample_table(self):
        """Create sample table for percentile tests."""
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("group,score\n")
        for i in range(1, 101):
            csv.write(f"A,{i}\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    def test_percentile_50th(self, sample_table):
        """percentile(0.5) should approximate median."""
        result = sample_table.agg(p50=lambda g: g.score.percentile(0.5))
        df = result.to_pandas()

        # 50th percentile of 1-100 should be around 50
        assert abs(df["p50"].iloc[0] - 50.5) < 1.0

    def test_percentile_95th(self, sample_table):
        """percentile(0.95) should return value near 95."""
        result = sample_table.agg(p95=lambda g: g.score.percentile(0.95))
        df = result.to_pandas()

        # 95th percentile of 1-100 should be around 95
        assert abs(df["p95"].iloc[0] - 95.0) < 2.0

    def test_percentile_25th(self, sample_table):
        """percentile(0.25) should return first quartile."""
        result = sample_table.agg(p25=lambda g: g.score.percentile(0.25))
        df = result.to_pandas()

        # 25th percentile of 1-100 should be around 25
        assert abs(df["p25"].iloc[0] - 25.0) < 2.0


class TestVariance:
    """Tests for variance() / var() aggregate function."""

    @pytest.fixture
    def sample_table(self):
        """Create sample table with known variance."""
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("group,value\n")
        # Group A: [2, 4, 4, 4, 5, 5, 7, 9] - known variance = 4.571...
        csv.write("A,2\n")
        csv.write("A,4\n")
        csv.write("A,4\n")
        csv.write("A,4\n")
        csv.write("A,5\n")
        csv.write("A,5\n")
        csv.write("A,7\n")
        csv.write("A,9\n")
        # Group B: [1, 2, 3] - known variance = 1.0
        csv.write("B,1\n")
        csv.write("B,2\n")
        csv.write("B,3\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    def test_variance_with_groupby(self, sample_table):
        """variance() should return sample variance for each group."""
        result = sample_table.agg(
            by=lambda r: r.group, var_value=lambda g: g.value.variance()
        )
        df = result.to_pandas()

        assert len(df) == 2

        a_row = df[df["group"] == "A"].iloc[0]
        b_row = df[df["group"] == "B"].iloc[0]

        # Group A: sample variance = 4.571... (using n-1 denominator)
        assert abs(a_row["var_value"] - 4.571) < 0.1

        # Group B: [1, 2, 3] -> sample variance = 1.0
        assert abs(b_row["var_value"] - 1.0) < 0.1

    def test_var_alias(self, sample_table):
        """var() should be an alias for variance()."""
        result = sample_table.agg(
            by=lambda r: r.group, var_value=lambda g: g.value.var()
        )
        df = result.to_pandas()

        b_row = df[df["group"] == "B"].iloc[0]
        assert abs(b_row["var_value"] - 1.0) < 0.1


class TestStdDev:
    """Tests for std() / stddev() aggregate function."""

    @pytest.fixture
    def sample_table(self):
        """Create sample table with known standard deviation."""
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("group,value\n")
        # Group A: [2, 4, 4, 4, 5, 5, 7, 9] - known std = 2.138...
        csv.write("A,2\n")
        csv.write("A,4\n")
        csv.write("A,4\n")
        csv.write("A,4\n")
        csv.write("A,5\n")
        csv.write("A,5\n")
        csv.write("A,7\n")
        csv.write("A,9\n")
        # Group B: constant values -> std = 0
        csv.write("B,5\n")
        csv.write("B,5\n")
        csv.write("B,5\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    def test_std_with_groupby(self, sample_table):
        """std() should return sample standard deviation for each group."""
        result = sample_table.agg(
            by=lambda r: r.group, std_value=lambda g: g.value.std()
        )
        df = result.to_pandas()

        assert len(df) == 2

        a_row = df[df["group"] == "A"].iloc[0]
        b_row = df[df["group"] == "B"].iloc[0]

        # Group A: sample std = sqrt(4.571) = 2.138...
        assert abs(a_row["std_value"] - 2.138) < 0.1

        # Group B: constant values -> std = 0
        assert abs(b_row["std_value"] - 0.0) < 0.01

    def test_stddev_alias(self, sample_table):
        """stddev() should be an alias for std()."""
        result = sample_table.agg(
            by=lambda r: r.group, std_value=lambda g: g.value.stddev()
        )
        df = result.to_pandas()

        a_row = df[df["group"] == "A"].iloc[0]
        assert abs(a_row["std_value"] - 2.138) < 0.1


class TestStatisticalWithOtherAggregates:
    """Tests for statistical functions combined with other aggregates."""

    @pytest.fixture
    def sales_table(self):
        """Create sales table for multi-aggregate testing."""
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("region,sales\n")
        csv.write("East,100\n")
        csv.write("East,200\n")
        csv.write("East,300\n")
        csv.write("West,150\n")
        csv.write("West,250\n")
        csv.write("West,350\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    def test_combined_aggregates(self, sales_table):
        """Statistical functions should work alongside other aggregates."""
        result = sales_table.agg(
            by=lambda r: r.region,
            total=lambda g: g.sales.sum(),
            avg_sales=lambda g: g.sales.avg(),
            median_sales=lambda g: g.sales.median(),
            std_sales=lambda g: g.sales.std(),
        )
        df = result.to_pandas()

        assert len(df) == 2

        # Verify all columns exist
        assert "total" in df.columns
        assert "avg_sales" in df.columns
        assert "median_sales" in df.columns
        assert "std_sales" in df.columns

        # Check East values
        east_row = df[df["region"] == "East"].iloc[0]
        assert east_row["total"] == 600
        assert east_row["avg_sales"] == 200.0
        assert east_row["median_sales"] == 200.0


class TestStatisticalEdgeCases:
    """Edge case tests for statistical functions."""

    @pytest.fixture
    def single_value_table(self):
        """Create table with single values per group."""
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("group,value\n")
        csv.write("A,100\n")
        csv.write("B,200\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    def test_median_single_value(self, single_value_table):
        """median() with single value should return that value."""
        result = single_value_table.agg(
            by=lambda r: r.group, median_value=lambda g: g.value.median()
        )
        df = result.to_pandas()

        a_row = df[df["group"] == "A"].iloc[0]
        assert a_row["median_value"] == 100.0

    def test_percentile_single_value(self, single_value_table):
        """percentile() with single value should return that value."""
        result = single_value_table.agg(
            by=lambda r: r.group, p50=lambda g: g.value.percentile(0.5)
        )
        df = result.to_pandas()

        a_row = df[df["group"] == "A"].iloc[0]
        assert a_row["p50"] == 100.0


class TestSkew:
    """Numeric tests for skew() (added with the native migration, #91 PR 2).

    Expected values follow the population-moment formula the implementation
    (and the legacy SQL before it) uses:
        (E[x**3] - 3*E[x**2]*E[x] + 2*E[x]**3) / stddev_pop(x)**3
    """

    @pytest.fixture
    def grouped_table(self):
        csv = tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False)
        csv.write("g,x\n")
        for row in ["a,1", "a,2", "a,9", "b,1", "b,2", "b,3"]:
            csv.write(row + "\n")
        csv.close()
        yield SeqFrame.read_csv(csv.name)
        os.unlink(csv.name)

    @staticmethod
    def _expected_skew(values):
        n = len(values)
        m1 = sum(values) / n
        m2 = sum(v * v for v in values) / n
        m3 = sum(v * v * v for v in values) / n
        sd = (m2 - m1 * m1) ** 0.5
        return (m3 - 3 * m2 * m1 + 2 * m1**3) / sd**3

    def test_skew_method_form(self, grouped_table):
        """g.x.skew(): symmetric group -> 0, right-skewed group -> positive."""
        df = (
            grouped_table.agg(by=lambda r: r.g, s=lambda g: g.x.skew())
            .to_pandas()
            .sort_values("g")
            .reset_index(drop=True)
        )
        assert df["s"][0] == pytest.approx(self._expected_skew([1, 2, 9]))
        assert df["s"][0] > 0  # right-skewed
        assert df["s"][1] == pytest.approx(0.0)  # symmetric

    def test_skew_free_function_form(self, grouped_table):
        """skew(g.x): the exported free function must match the method form.

        (Previously broken on both the SQL and native paths: the free
        function carries the column in args[0], not `on`.)
        """
        from seqframe import skew

        df = (
            grouped_table.agg(by=lambda r: r.g, s=lambda g: skew(g.x))
            .to_pandas()
            .sort_values("g")
            .reset_index(drop=True)
        )
        assert df["s"][0] == pytest.approx(self._expected_skew([1, 2, 9]))
        assert df["s"][1] == pytest.approx(0.0)


class TestPercentileArgument:
    """p must be a number in [0, 1]; a supplied p never falls back to the median."""

    @pytest.fixture
    def hundred(self):
        return SeqFrame.from_arrow(pa.table({"x": pa.array(list(range(1, 101)), pa.int64())}))

    def _p(self, t, p):
        return t.agg(v=lambda g: g.x.percentile(p)).to_arrow().column("v").to_pylist()[0]

    def test_percentile_absent_is_the_median(self, hundred):
        assert abs(hundred.agg(v=lambda g: g.x.percentile()).to_arrow().column("v").to_pylist()[0] - 50.5) < 1.5

    def test_percentile_accepts_decimal_p(self, hundred):
        assert abs(self._p(hundred, Decimal("0.95")) - 95.5) < 2.0

    @pytest.mark.parametrize("p", [True, None, "abc"])
    def test_percentile_rejects_non_numeric_p(self, hundred, p):
        with pytest.raises(ValueError, match=r"percentile\(\) p must be a number, got"):
            hundred.agg(v=lambda g: g.x.percentile(p))

    @pytest.mark.parametrize("p", [1.5, -0.1, float("nan")])
    def test_percentile_rejects_out_of_range_p(self, hundred, p):
        with pytest.raises(ValueError, match=r"percentile\(\) p must be between 0 and 1"):
            hundred.agg(v=lambda g: g.x.percentile(p))

    def test_percentile_rejects_non_literal_p(self, hundred):
        with pytest.raises(ValueError, match=r"percentile\(\) p must be a literal number"):
            hundred.agg(v=lambda g: g.x.percentile(g.x))


# mode() is not supported (#535). The engine used to accept it and return the
# group's minimum, so every case here expects a refusal, whatever the values:
# a result that equals the true mode would be as wrong to return as any other.
MODE_REFUSED = "Unknown aggregate function: mode"

MODE_VALUES = {
    # The unique mode, 4.0, is not the minimum.
    "mode_above_min": pa.array([1.0, 4.0, 4.0, 8.0]),
    "mode_is_min": pa.array([2, 2, 5], pa.int64()),
    "all_equal": pa.array([7, 7, 7], pa.int64()),
    "all_distinct": pa.array([3, 1, 2], pa.int64()),
    "tie": pa.array([1, 1, 2, 2], pa.int64()),
    "with_nulls": pa.array([None, 3, 3, 1, None, None], pa.int64()),
    "all_null": pa.array([None, None], pa.int64()),
    "empty": pa.array([], pa.int64()),
    "strings": pa.array(["a", "b", "b"]),
}


def _mode_table(values):
    return SeqFrame.from_arrow(
        pa.table({"g": pa.array([i % 2 for i in range(len(values))], pa.int64()), "v": values})
    )


# Every way to put an aggregate call in front of the engine's agg().
MODE_AGGREGATIONS = {
    "agg": lambda t: t.agg(m=lambda g: g.v.mode()),
    "agg_by": lambda t: t.agg(by=lambda r: r.g, m=lambda g: g.v.mode()),
    "agg_by_computed": lambda t: t.agg(by=lambda r: r.g + 1, m=lambda g: g.v.mode()),
    "group_by_name": lambda t: t.group_by("g").agg(m=lambda g: g.v.mode()),
    "group_by_lambda": lambda t: t.group_by(lambda r: r.g).agg(m=lambda g: g.v.mode()),
    "sorted": lambda t: t.sort("v").agg(m=lambda g: g.v.mode()),
    "beside_min": lambda t: t.agg(lo=lambda g: g.v.min(), m=lambda g: g.v.mode()),
    "beside_staged": lambda t: t.agg(k=lambda g: g.g.top_k(1), m=lambda g: g.v.mode()),
    "with_argument": lambda t: t.agg(m=lambda g: g.v.mode(1)),
    "with_keyword": lambda t: t.agg(m=lambda g: g.v.mode(dropna=True)),
    "on_a_call": lambda t: t.agg(m=lambda g: g.v.fill_null(g.v).mode()),
    "over_filtered": lambda t: t.filter(lambda r: r.g == 0).agg(m=lambda g: g.v.mode()),
    "engine_dict": lambda t: t._inner.agg(
        None,
        {"m": {"type": "Call", "func": "mode", "args": [], "kwargs": {}, "on": {"type": "Column", "name": "v"}}},
    ),
    "engine_dict_free_function": lambda t: t._inner.agg(
        None,
        {"m": {"type": "Call", "func": "mode", "args": [{"type": "Column", "name": "v"}], "kwargs": {}, "on": None}},
    ),
}


class TestModeIsRefused:
    """mode() raises ValueError while the plan is built; nothing is returned."""

    @pytest.mark.parametrize("values", MODE_VALUES)
    @pytest.mark.parametrize("aggregation", MODE_AGGREGATIONS)
    def test_every_aggregation_refuses_mode(self, aggregation, values):
        t = _mode_table(MODE_VALUES[values])
        with pytest.raises(ValueError, match=MODE_REFUSED):
            MODE_AGGREGATIONS[aggregation](t)

    def test_issue_example(self):
        t = SeqFrame.from_dict({"v": [1.0, 4.0, 4.0, 8.0]})
        with pytest.raises(ValueError, match=MODE_REFUSED):
            t.agg(result=lambda g: g.v.mode())

    def test_partition_map_refuses_mode(self):
        """PartitionedTable.map reports any failure of its function as a RuntimeError."""
        parts = _mode_table(MODE_VALUES["mode_above_min"]).partition(by=lambda r: r.g)
        with pytest.raises(RuntimeError, match=MODE_REFUSED):
            parts.map(lambda t: t.agg(m=lambda g: g.v.mode())).to_list()

    def test_linked_column_refuses_mode(self):
        left = SeqFrame.from_dict({"id": [1, 2, 3, 4]})
        right = SeqFrame.from_dict({"id": [1, 2, 3, 4], "v": [1.0, 4.0, 4.0, 8.0]})
        linked = left.link(right, on=lambda a, b: a.id == b.id, as_="r")
        with pytest.raises(ValueError, match=MODE_REFUSED):
            linked.to_ltseq().agg(m=lambda g: g.r.v.mode())

    @pytest.mark.parametrize("method", ["agg", "derive", "filter"])
    def test_group_ordered_has_no_mode(self, method):
        groups = _mode_table(MODE_VALUES["mode_above_min"]).sort("g").group_ordered(lambda r: r.g)
        mapper = {
            "agg": lambda g: {"m": g.mode("v")},
            "derive": lambda g: {"m": g.mode("v")},
            "filter": lambda g: g.mode("v") > 0,
        }[method]
        with pytest.raises(AttributeError, match="mode"):
            getattr(groups, method)(mapper)

    @pytest.mark.parametrize(
        "method, message",
        [("agg", MODE_REFUSED), ("derive", "Unknown group aggregate: 'mode'")],
    )
    def test_group_ordered_engine_refuses_mode(self, method, message):
        """The proxy offers no mode(); the engine refuses one built by hand too."""
        from seqframe.grouping.expr import GroupAggExpr

        groups = _mode_table(MODE_VALUES["mode_above_min"]).sort("g").group_ordered(lambda r: r.g)
        with pytest.raises(ValueError, match=message):
            getattr(groups, method)(lambda g: {"m": GroupAggExpr("mode", "v")})

    @pytest.mark.parametrize(
        "query",
        [
            lambda t: t.derive(m=lambda r: r.v.mode()),
            lambda t: t.select(lambda r: r.v.mode()),
            lambda t: t.filter(lambda r: r.v.mode() == 4.0),
            lambda t: t.derive(m=lambda r: r.v.rolling(2).mode()),
            lambda t: t.agg(by=lambda r: r.v.mode(), n=lambda g: g.count()),
            lambda t: t.agg(n=lambda g: count_if(g.v.mode() == 4.0)),
            lambda t: t.agg(n=lambda g: sum_if(g.v > 0, g.v.mode())),
            lambda t: t.pivot(index="k", columns="g", values="v", agg_fn="mode"),
        ],
        ids=["derive", "select", "filter", "rolling", "group_key", "count_if", "sum_if", "pivot"],
    )
    def test_other_positions_refuse_mode(self, query):
        t = SeqFrame.from_dict({"k": [1, 2, 3, 4], "g": [0, 0, 1, 1], "v": [1.0, 4.0, 4.0, 8.0]}).sort("k")
        with pytest.raises(ValueError, match="(?i)mode"):
            query(t)

    def test_min_and_the_other_aggregates_are_unchanged(self):
        """Expected values worked out by hand from a: [1, 4, 4, 8, NULL], b: [2, 2, 5], c: [NULL]."""
        t = SeqFrame.from_dict(
            {
                "i": list(range(9)),
                "g": ["a"] * 5 + ["b"] * 3 + ["c"],
                "v": [4.0, 1.0, 4.0, 8.0, None, 5.0, 2.0, 2.0, None],
            }
        ).sort("i")
        rows = t.group_by("g").agg(
            lo=lambda g: g.v.min(),
            hi=lambda g: g.v.max(),
            total=lambda g: g.v.sum(),
            mean=lambda g: g.v.mean(),
            mid=lambda g: g.v.median(),
            n=lambda g: g.v.count(),
            rows=lambda g: g.count(),
            first=lambda g: g.v.first(),
            last=lambda g: g.v.last(),
        ).sort("g").to_dicts()
        assert rows == [
            {"g": "a", "lo": 1.0, "hi": 8.0, "total": 17.0, "mean": 4.25, "mid": 4.0,
             "n": 4, "rows": 5, "first": 4.0, "last": None},
            {"g": "b", "lo": 2.0, "hi": 5.0, "total": 9.0, "mean": 3.0, "mid": 2.0,
             "n": 3, "rows": 3, "first": 5.0, "last": 2.0},
            {"g": "c", "lo": None, "hi": None, "total": None, "mean": None, "mid": None,
             "n": 0, "rows": 1, "first": None, "last": None},
        ]
        assert t.agg(lo=lambda g: g.v.min()).to_dicts() == [{"lo": 1.0}]

    def test_counting_gives_the_mode(self):
        """The workaround the known-limitations page gives."""
        t = SeqFrame.from_dict({"v": [1.0, 4.0, 4.0, 8.0]})
        counts = t.group_by("v").agg(n=lambda g: g.count())
        assert counts.sort("n", "v", descending=[True, False]).head(1).to_dicts() == [{"v": 4.0, "n": 2}]
