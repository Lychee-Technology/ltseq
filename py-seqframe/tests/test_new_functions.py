"""Tests for newly added functions: string (pos/left/right/lstrip/rstrip/asc/str_char/concat_ws),
datetime (dt_add with hours/minutes/seconds, dt_diff with unit, dt_age),
and math (gcd, lcm, factorial).
"""

import pytest
from seqframe import SeqFrame
from seqframe.expr import concat_ws, factorial, gcd, lcm, str_char


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_table(**kwargs):
    """Create a single-row SeqFrame from keyword column values."""
    rows = [dict(zip(kwargs.keys(), vals)) for vals in zip(*kwargs.values())]
    import pyarrow as pa
    arrays = {k: pa.array(v) for k, v in kwargs.items()}
    return SeqFrame.from_arrow(pa.table(arrays))


# ===========================================================================
# String: pos
# ===========================================================================

class TestStrPos:
    def test_pos_found(self):
        t = make_table(email=["user@example.com", "admin@test.org"])
        result = t.derive(at_pos=lambda r: r.email.s.pos("@")).to_dicts()
        assert result[0]["at_pos"] == 5   # "user@..." → position 5 (1-based)
        assert result[1]["at_pos"] == 6   # "admin@..." → position 6

    def test_pos_not_found(self):
        t = make_table(name=["hello", "world"])
        result = t.derive(p=lambda r: r.name.s.pos("@")).to_dicts()
        assert result[0]["p"] == 0
        assert result[1]["p"] == 0

    def test_pos_first_char(self):
        t = make_table(s=["abc"])
        result = t.derive(p=lambda r: r.s.s.pos("a")).to_dicts()
        assert result[0]["p"] == 1  # 1-based


# ===========================================================================
# String: left / right
# ===========================================================================

class TestStrLeft:
    def test_left_basic(self):
        t = make_table(code=["ABC123", "XY9"])
        result = t.derive(prefix=lambda r: r.code.s.left(3)).to_dicts()
        assert result[0]["prefix"] == "ABC"
        assert result[1]["prefix"] == "XY9"

    def test_left_zero(self):
        t = make_table(s=["hello"])
        result = t.derive(p=lambda r: r.s.s.left(0)).to_dicts()
        assert result[0]["p"] == ""

    def test_left_exceeds_length(self):
        t = make_table(s=["hi"])
        result = t.derive(p=lambda r: r.s.s.left(10)).to_dicts()
        assert result[0]["p"] == "hi"


class TestStrRight:
    def test_right_basic(self):
        t = make_table(code=["ABC123", "XY9"])
        result = t.derive(suffix=lambda r: r.code.s.right(3)).to_dicts()
        assert result[0]["suffix"] == "123"
        assert result[1]["suffix"] == "XY9"

    def test_right_zero(self):
        t = make_table(s=["hello"])
        result = t.derive(p=lambda r: r.s.s.right(0)).to_dicts()
        assert result[0]["p"] == ""


# ===========================================================================
# String: lstrip / rstrip
# ===========================================================================

class TestStrLstrip:
    def test_lstrip_spaces(self):
        t = make_table(s=["  hello", "  world  "])
        result = t.derive(clean=lambda r: r.s.s.lstrip()).to_dicts()
        assert result[0]["clean"] == "hello"
        assert result[1]["clean"] == "world  "

    def test_lstrip_no_leading(self):
        t = make_table(s=["hello  "])
        result = t.derive(clean=lambda r: r.s.s.lstrip()).to_dicts()
        assert result[0]["clean"] == "hello  "


class TestStrRstrip:
    def test_rstrip_spaces(self):
        t = make_table(s=["hello  ", "  world  "])
        result = t.derive(clean=lambda r: r.s.s.rstrip()).to_dicts()
        assert result[0]["clean"] == "hello"
        assert result[1]["clean"] == "  world"

    def test_rstrip_no_trailing(self):
        t = make_table(s=["  hello"])
        result = t.derive(clean=lambda r: r.s.s.rstrip()).to_dicts()
        assert result[0]["clean"] == "  hello"


# ===========================================================================
# String: asc (ASCII code)
# ===========================================================================

class TestStrAsc:
    def test_asc_uppercase(self):
        t = make_table(ch=["A", "B", "Z"])
        result = t.derive(code=lambda r: r.ch.s.asc()).to_dicts()
        assert result[0]["code"] == 65  # ord('A')
        assert result[1]["code"] == 66  # ord('B')
        assert result[2]["code"] == 90  # ord('Z')

    def test_asc_lowercase(self):
        t = make_table(ch=["a"])
        result = t.derive(code=lambda r: r.ch.s.asc()).to_dicts()
        assert result[0]["code"] == 97   # ord('a')

    def test_asc_uses_first_char(self):
        t = make_table(s=["Hello"])
        result = t.derive(code=lambda r: r.s.s.asc()).to_dicts()
        assert result[0]["code"] == 72   # ord('H')


# ===========================================================================
# String: str_char (global function)
# ===========================================================================

class TestStrChar:
    def test_str_char_basic(self):
        t = make_table(n=[65, 66, 97])
        result = t.derive(ch=lambda r: str_char(r.n)).to_dicts()
        assert result[0]["ch"] == "A"
        assert result[1]["ch"] == "B"
        assert result[2]["ch"] == "a"

    def test_asc_and_char_roundtrip(self):
        t = make_table(s=["X"])
        result = t.derive(
            code=lambda r: r.s.s.asc(),
            back=lambda r: str_char(r.s.s.asc()),
        ).to_dicts()
        assert result[0]["code"] == 88
        assert result[0]["back"] == "X"


# ===========================================================================
# String: concat_ws (global function)
# ===========================================================================

class TestConcatWs:
    def test_concat_ws_basic(self):
        t = make_table(first=["John", "Jane"], last=["Doe", "Smith"])
        result = t.derive(full=lambda r: concat_ws(" ", r.first, r.last)).to_dicts()
        assert result[0]["full"] == "John Doe"
        assert result[1]["full"] == "Jane Smith"

    def test_concat_ws_comma(self):
        t = make_table(a=["x"], b=["y"], c=["z"])
        result = t.derive(s=lambda r: concat_ws(",", r.a, r.b, r.c)).to_dicts()
        assert result[0]["s"] == "x,y,z"

    def test_concat_ws_empty_delimiter(self):
        t = make_table(a=["he"], b=["llo"])
        result = t.derive(s=lambda r: concat_ws("", r.a, r.b)).to_dicts()
        assert result[0]["s"] == "hello"


# ===========================================================================
# DateTime: dt_add with hours/minutes/seconds/weeks
# ===========================================================================

class TestDtAddExtended:
    def test_add_hours(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "ts": pa.array([datetime.datetime(2024, 1, 1, 10, 0, 0)], type=pa.timestamp("s")),
        }))
        result = t.derive(ts2=lambda r: r.ts.dt.add(hours=2)).to_dicts()
        assert "12:00:00" in str(result[0]["ts2"])

    def test_add_minutes(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "ts": pa.array([datetime.datetime(2024, 1, 1, 10, 0, 0)], type=pa.timestamp("s")),
        }))
        result = t.derive(ts2=lambda r: r.ts.dt.add(minutes=30)).to_dicts()
        assert "10:30:00" in str(result[0]["ts2"])

    def test_add_weeks(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(d2=lambda r: r.d.dt.add(weeks=1)).to_dicts()
        # 2024-01-01 + 7 days = 2024-01-08
        assert "2024-01-08" in str(result[0]["d2"])

    def test_add_mixed(self):
        """Add days, months, years together (existing behaviour still works)."""
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d": pa.array([datetime.date(2024, 1, 15)], type=pa.date32()),
        }))
        result = t.derive(d2=lambda r: r.d.dt.add(days=10, months=1)).to_dicts()
        assert "2024-02-25" in str(result[0]["d2"])


# ===========================================================================
# DateTime: dt_diff with unit
# ===========================================================================

class TestDtDiffUnit:
    def test_diff_day_default(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d1": pa.array([datetime.date(2024, 1, 31)], type=pa.date32()),
            "d2": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(diff=lambda r: r.d1.dt.diff(r.d2)).to_dicts()
        assert result[0]["diff"] == 30

    def test_diff_month(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d1": pa.array([datetime.date(2024, 4, 1)], type=pa.date32()),
            "d2": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(diff=lambda r: r.d1.dt.diff(r.d2, unit="month")).to_dicts()
        assert result[0]["diff"] == 3

    def test_diff_year(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d1": pa.array([datetime.date(2030, 1, 1)], type=pa.date32()),
            "d2": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(diff=lambda r: r.d1.dt.diff(r.d2, unit="year")).to_dicts()
        assert result[0]["diff"] == 6


# ===========================================================================
# DateTime: dt_age
# ===========================================================================

class TestDtAge:
    def test_age_past_date(self):
        """Age of a birth date far in the past should be > 0."""
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "birth": pa.array([datetime.date(1990, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(age=lambda r: r.birth.dt.age()).to_dicts()
        assert result[0]["age"] >= 34  # At least 34 years since 1990

    def test_age_recent(self):
        """Age of a future date should be 0 or negative."""
        import datetime
        import pyarrow as pa
        future_date = datetime.date.today().replace(year=datetime.date.today().year + 1)
        t = SeqFrame.from_arrow(pa.table({
            "d": pa.array([future_date], type=pa.date32()),
        }))
        result = t.derive(age=lambda r: r.d.dt.age()).to_dicts()
        assert result[0]["age"] <= 0


# ===========================================================================
# Math: gcd
# ===========================================================================

class TestGcd:
    def test_gcd_basic(self):
        t = make_table(a=[12, 15, 100], b=[8, 25, 75])
        result = t.derive(g=lambda r: gcd(r.a, r.b)).to_dicts()
        assert result[0]["g"] == 4
        assert result[1]["g"] == 5
        assert result[2]["g"] == 25

    def test_gcd_coprime(self):
        t = make_table(a=[7], b=[13])
        result = t.derive(g=lambda r: gcd(r.a, r.b)).to_dicts()
        assert result[0]["g"] == 1

    def test_gcd_same(self):
        t = make_table(a=[6], b=[6])
        result = t.derive(g=lambda r: gcd(r.a, r.b)).to_dicts()
        assert result[0]["g"] == 6


# ===========================================================================
# Math: lcm
# ===========================================================================

class TestLcm:
    def test_lcm_basic(self):
        t = make_table(a=[4, 3], b=[6, 5])
        result = t.derive(l=lambda r: lcm(r.a, r.b)).to_dicts()
        assert result[0]["l"] == 12
        assert result[1]["l"] == 15

    def test_lcm_coprime(self):
        t = make_table(a=[7], b=[13])
        result = t.derive(l=lambda r: lcm(r.a, r.b)).to_dicts()
        assert result[0]["l"] == 91

    def test_lcm_same(self):
        t = make_table(a=[6], b=[6])
        result = t.derive(l=lambda r: lcm(r.a, r.b)).to_dicts()
        assert result[0]["l"] == 6


# ===========================================================================
# Math: factorial
# ===========================================================================

class TestFactorial:
    def test_factorial_basic(self):
        t = make_table(n=[0, 1, 5, 10])
        result = t.derive(f=lambda r: factorial(r.n)).to_dicts()
        assert result[0]["f"] == 1
        assert result[1]["f"] == 1
        assert result[2]["f"] == 120
        assert result[3]["f"] == 3628800

    def test_factorial_in_filter(self):
        t = make_table(n=[3, 4, 5, 6])
        result = t.filter(lambda r: factorial(r.n) > 100).to_dicts()
        assert len(result) == 2  # 5! = 120, 6! = 720
        assert all(r["n"] >= 5 for r in result)


class TestDtDiffElapsed:
    """Fixed-length units measure elapsed time; timestamps give fractions."""

    def test_diff_fixed_units_on_date_columns(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d1": pa.array([datetime.date(2024, 1, 31)], type=pa.date32()),
            "d2": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(
            h=lambda r: r.d1.dt.diff(r.d2, unit="hour"),
            m=lambda r: r.d1.dt.diff(r.d2, unit="minute"),
            s=lambda r: r.d1.dt.diff(r.d2, unit="second"),
        ).to_dicts()
        assert (result[0]["h"], result[0]["m"], result[0]["s"]) == (720, 43200, 2592000)

    def test_diff_timestamp_columns_report_elapsed_time_in_unit(self):
        """Timestamp - timestamp is a Duration; the result is elapsed time in the
        requested unit, not the Duration's tick count."""
        import datetime
        import pyarrow as pa
        base = datetime.datetime(2024, 1, 1)
        for arrow_unit in ("s", "ms", "us", "ns"):
            t = SeqFrame.from_arrow(pa.table({
                "end": pa.array(
                    [datetime.datetime(2024, 1, 3, 12), datetime.datetime(2024, 1, 1, 0, 0, 30), None],
                    type=pa.timestamp(arrow_unit),
                ),
                "start": pa.array([base, base, base], type=pa.timestamp(arrow_unit)),
            }))
            out = t.derive(
                d=lambda r: r.end.dt.diff(r.start),
                h=lambda r: r.end.dt.diff(r.start, unit="hour"),
                s=lambda r: r.end.dt.diff(r.start, unit="second"),
            ).to_arrow()
            assert out.column("d").to_pylist() == [2.5, 30 / 86400, None], arrow_unit
            assert out.column("h").to_pylist() == [60, 30 / 3600, None], arrow_unit
            assert out.column("s").to_pylist() == [216000, 30, None], arrow_unit

    def test_diff_mixed_date_and_timestamp_columns(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "ts": pa.array([datetime.datetime(2024, 1, 3, 6)], type=pa.timestamp("us")),
            "d": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
        }))
        result = t.derive(
            a=lambda r: r.ts.dt.diff(r.d, unit="hour"),
            b=lambda r: r.d.dt.diff(r.ts),
        ).to_dicts()
        assert result[0]["a"] == 54
        assert result[0]["b"] == -2.25

    @pytest.mark.parametrize("date_type", ["date32", "date64"])
    @pytest.mark.parametrize("zone, local_midnight_hours", [("America/New_York", -5.0), ("Asia/Tokyo", 9.0)])
    def test_diff_date_column_against_aware_column_is_utc_midnight(self, date_type, zone, local_midnight_hours):
        """A date column is read at UTC midnight against an aware timestamp column, as
        `==` reads it (decision P10 on #145); only a `date` literal is local midnight."""
        import datetime
        import pyarrow as pa

        utc_midnight = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)
        t = SeqFrame.from_arrow(pa.table({
            "d": pa.array([datetime.date(2024, 1, 1), None, datetime.date(2024, 1, 1)], getattr(pa, date_type)()),
            "ts": pa.array([utc_midnight, utc_midnight, None], pa.timestamp("us", zone)),
        }))
        out = t.derive(
            eq=lambda r: r.ts == r.d,
            forward=lambda r: r.ts.dt.diff(r.d, unit="hour"),
            reverse=lambda r: r.d.dt.diff(r.ts, unit="hour"),
            from_literal=lambda r: r.ts.dt.diff(datetime.date(2024, 1, 1), unit="hour"),
        ).to_arrow()
        assert out.column("eq").to_pylist() == [True, None, None]
        assert out.column("forward").to_pylist() == [0.0, None, None]
        assert out.column("reverse").to_pylist() == [0.0, None, None]
        assert out.column("from_literal").to_pylist() == [local_midnight_hours, local_midnight_hours, None]

    @pytest.mark.parametrize("date_type", ["date32", "date64"])
    def test_diff_date_column_against_aware_column_outside_nanoseconds(self, date_type):
        """Dates outside 1677–2262 keep UTC midnight: the pair is cast at the
        timestamp's unit, not DataFusion's nanoseconds."""
        import datetime
        import pyarrow as pa

        days = [datetime.date(1500, 6, 1), datetime.date(2500, 6, 1)]
        t = SeqFrame.from_arrow(pa.table({
            "d": pa.array(days, getattr(pa, date_type)()),
            "ts": pa.array(
                [datetime.datetime(d.year, d.month, d.day, tzinfo=datetime.timezone.utc) for d in days],
                pa.timestamp("s", "America/New_York"),
            ),
        }))
        out = t.derive(
            forward=lambda r: r.ts.dt.diff(r.d, unit="hour"),
            reverse=lambda r: r.d.dt.diff(r.ts),
        ).to_arrow()
        assert out.column("forward").to_pylist() == [0.0, 0.0]
        assert out.column("reverse").to_pylist() == [0.0, 0.0]

    def test_diff_zoned_timestamps_subtract_by_instant(self):
        import datetime
        import pyarrow as pa
        from zoneinfo import ZoneInfo
        t = SeqFrame.from_arrow(pa.table({
            "ny": pa.array([datetime.datetime(2024, 1, 1, 1, tzinfo=ZoneInfo("America/New_York"))], type=pa.timestamp("us", tz="America/New_York")),
            "utc": pa.array([datetime.datetime(2024, 1, 1, 0, tzinfo=datetime.timezone.utc)], type=pa.timestamp("us", tz="UTC")),
        }))
        assert t.derive(h=lambda r: r.ny.dt.diff(r.utc, unit="hour")).to_dicts()[0]["h"] == 6

    def test_diff_mixed_date32_and_date64_columns(self):
        # DataFusion types `Date64 - Date32` as Duration(ms) but runs it as an Int64
        # day count, so the tick must be read from the coerced operands.
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d32": pa.array([datetime.date(2024, 1, 1), datetime.date(2024, 3, 1)], type=pa.date32()),
            "d64": pa.array([datetime.date(2024, 1, 31), None], type=pa.date64()),
            "e64": pa.array([datetime.date(2024, 1, 1), datetime.date(2024, 3, 1)], type=pa.date64()),
        }))
        got = t.derive(
            a=lambda r: r.d64.dt.diff(r.d32),
            b=lambda r: r.d32.dt.diff(r.d64),
            h=lambda r: r.d64.dt.diff(r.d32, unit="hour"),
            p=lambda r: r.d64.dt.diff(r.e64),  # Date64 pair: the control
        ).to_arrow()
        assert got.column("a").to_pylist() == [30.0, None]
        assert got.column("b").to_pylist() == [-30.0, None]
        assert got.column("h").to_pylist() == [720.0, None]
        assert got.column("p").to_pylist() == [30.0, None]

    @pytest.mark.parametrize("naive_unit, aware_unit", [("us", "us"), ("us", "ns"), ("ms", "us")])
    def test_diff_rejects_a_naive_and_an_aware_timestamp(self, naive_unit, aware_unit):
        """A naive and a timezone-aware timestamp are refused in either order: DataFusion
        reads the naive side as UTC or as wall-clock time depending on the units."""
        import datetime
        import pyarrow as pa

        t = SeqFrame.from_arrow(pa.table({
            "naive": pa.array([datetime.datetime(2024, 1, 1, 6)], type=pa.timestamp(naive_unit)),
            "tokyo": pa.array([datetime.datetime(2024, 1, 1, 0)], type=pa.timestamp(aware_unit, tz="Asia/Tokyo")),
        }))
        with pytest.raises(ValueError, match="one timestamp is timezone-aware and the other is naive"):
            t.derive(h=lambda r: r.naive.dt.diff(r.tokyo, unit="hour")).to_arrow()
        with pytest.raises(ValueError, match="one timestamp is timezone-aware and the other is naive"):
            t.derive(h=lambda r: r.tokyo.dt.diff(r.naive, unit="hour")).to_arrow()

    def test_diff_aware_timestamps_with_different_zones_and_units(self):
        import datetime
        import pyarrow as pa

        # Naive datetimes in a zoned Arrow array are UTC instants: 06:00Z, 00:00Z, 00:00Z.
        t = SeqFrame.from_arrow(pa.table({
            "utc_us": pa.array([datetime.datetime(2024, 1, 1, 6), None], type=pa.timestamp("us", tz="UTC")),
            "ny_ns": pa.array([datetime.datetime(2024, 1, 1, 0)] * 2, type=pa.timestamp("ns", tz="America/New_York")),
            "tokyo_ms": pa.array([datetime.datetime(2024, 1, 1, 0)] * 2, type=pa.timestamp("ms", tz="Asia/Tokyo")),
        }))
        out = t.derive(
            a=lambda r: r.utc_us.dt.diff(r.ny_ns, unit="hour"),
            b=lambda r: r.tokyo_ms.dt.diff(r.utc_us, unit="hour"),
        ).to_arrow()
        assert out.column("a").to_pylist() == [6.0, None]
        assert out.column("b").to_pylist() == [-6.0, None]

    def test_diff_rejects_non_temporal_other(self):
        import datetime
        import pyarrow as pa
        t = SeqFrame.from_arrow(pa.table({
            "d": pa.array([datetime.date(2024, 1, 2)], type=pa.date32()),
            "i": pa.array([1], type=pa.int64()),
            "ts": pa.array([datetime.datetime(2024, 1, 2)], type=pa.timestamp("us")),
        }))
        with pytest.raises(ValueError, match="both sides must be dates or timestamps"):
            t.derive(x=lambda r: r.d.dt.diff(r.i))
        with pytest.raises(ValueError, match="both sides must be dates or timestamps"):
            t.derive(x=lambda r: r.d.dt.diff(5))
        with pytest.raises(ValueError, match="both sides must be dates or timestamps"):
            t.derive(x=lambda r: r.ts.dt.diff(r.i))
