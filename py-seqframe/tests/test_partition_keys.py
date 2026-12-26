"""A partition holds the rows of its key, for every key type (#258).

`partition("k")` fetched a partition by writing the Python key into a SQL
WHERE clause. `"k" = 2024-01-03` is the integer 2024 - 1 - 3, so every date
partition was empty, and timestamp, binary and NaN keys had no SQL notation
and raised `KeyError`. A partition now filters on its key's own Arrow
values. The tests check, on in-memory and Parquet inputs at every engine
layout:

- each key `keys()` lists holds exactly the rows whose key equals it, in
  table order and with the table's `sort_keys`, for date, naive and aware
  timestamp, binary, NaN, signed-zero, string and NULL keys, before and
  after `map()`;
- `p[k].count()` and `map()` agree with `filter(r.k == k)` wherever that
  filter has the literal and returns the right rows;
- dates that `read_csv` infers as `date32` (the common way to meet the bug);
- (derived) the other Arrow key types `filter` has no literal for (`date64`,
  `time64`, `duration`, `uint64` past Int64, fixed-size and large binary,
  ...) and those it has;
- (derived) the two occurrences of a repeated hour are two keys, found by
  the value `keys()` lists and by their UTC instants, also after `map()`,
  where a dict keyed by them kept one;
- (derived) NaN is one key whose partition holds every NaN row, whatever
  its bits, also on Parquet, whose row-group pruning lost them before #291;
  any NaN looks the key up;
- (derived) distinct keys that convert to one Python value, such as
  `time64[ns]` values under a microsecond apart, raise rather than list one
  key and lose the other's rows; NaNs are one key only where the rest of the
  key is one value;
- (derived) only keys that collide are compared, and the key columns are
  decoded once, so one collision does not make listing the keys quadratic;
- the i-th key is the i-th distinct value of each key column, in the order
  the columns were named (#548);
- (derived) changing the list `keys()` returns leaves every partition with
  its key.

The reference groups the input's rows in Python, by the key value as
`to_pylist` returns it, with an aware value taken as its instant and every
NaN as one value.
"""

from __future__ import annotations

import math
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pytest

from seqframe import SeqFrame, partitioning

from . import layouts

# 01:30 EDT and 01:30 EST in New York on 2024-11-03: an hour apart, but
# equal as values of one ZoneInfo (PEP 495).
FOLD_EARLIER = datetime(2024, 11, 3, 5, 30, tzinfo=timezone.utc)
FOLD_LATER = datetime(2024, 11, 3, 6, 30, tzinfo=timezone.utc)
# A NaN with its sign bit set, as x86 arithmetic gives (`inf - inf`).
NEGATIVE_NAN = -math.nan
INPUTS = ("many_batches", "parquet_row_groups", "parquet_files")
N = 24

_NAN = object()


def lookup(value):
    """The value the reference groups a key by."""
    if isinstance(value, datetime) and value.utcoffset() is not None:
        return value.astimezone(timezone.utc)
    if isinstance(value, float) and math.isnan(value):
        return _NAN
    return value


def reference(rows: pa.Table, column: str) -> dict:
    """The row ids (`v`) of each key value of `column`, in row order."""
    groups: dict = {}
    for v, value in zip(rows["v"].to_pylist(), rows[column].to_pylist()):
        groups.setdefault(lookup(value), []).append(v)
    return groups


def ids(t: SeqFrame) -> list[int]:
    return t.to_arrow().column("v").to_pylist()


def cycle(values: list, period: int) -> list:
    """`values` spread over N rows so that no key's rows are consecutive."""
    return [values[(i * period) % len(values)] for i in range(N)]


def key_rows() -> pa.Table:
    """N rows whose key columns each repeat a few values out of run order."""
    return pa.table(
        {
            "v": pa.array(range(N), pa.int64()),
            "day": pa.array(cycle([date(2024, 1, 2), date(2024, 1, 3), date(2024, 2, 29)], 2), pa.date32()),
            "at": pa.array(
                cycle([datetime(2024, 1, 2, 3, 4, 5, 6), datetime(2024, 1, 3), datetime(1969, 7, 20, 20, 17)], 2),
                pa.timestamp("us"),
            ),
            "local": pa.array(
                cycle([FOLD_EARLIER, FOLD_LATER, datetime(2024, 3, 10, 7, 30, tzinfo=timezone.utc)], 2),
                pa.timestamp("us", tz="America/New_York"),
            ),
            "blob": pa.array(cycle([b"a", b"b'c", b""], 2), pa.binary()),
            "x": pa.array(cycle([1.5, math.nan, 0.0, -0.0], 3), pa.float64()),
            "s": pa.array(cycle(["it's", "West", None], 2), pa.string()),
        }
    )


KEY_COLUMNS = ("day", "at", "local", "blob", "x", "s")


def check_partitions(t: SeqFrame, rows: pa.Table, column: str) -> None:
    """Each key of `t.partition(column)` holds its rows, and only it does."""
    expected = reference(rows, column)
    p = t.partition(column)
    keys = p.keys()
    assert len(p) == len(keys) == len(expected), (column, keys)
    assert {lookup(k) for k in keys} == set(expected), (column, keys)
    for key in keys:
        part = p[key]
        assert ids(part) == expected[lookup(key)], (column, key)
        assert part.sort_keys == t.sort_keys, (column, key)
    mapped = p.map(lambda part: part.select("v"))
    assert len(mapped) == len(expected), (column, mapped.keys())
    assert {lookup(k): ids(mapped[k]) for k in mapped.keys()} == expected, column


@pytest.mark.parametrize("layout", INPUTS)
def test_each_key_holds_the_rows_of_its_value(layout, engine_layout, tmp_path):
    rows = key_rows()
    t = layouts.build(layout, rows, tmp_path).sort("v")
    for column in KEY_COLUMNS:
        check_partitions(t, rows, column)


def test_a_partition_counts_as_the_filter_on_its_key(engine_layout):
    """The issue's acceptance: `p[k].count()` and `map` match
    `filter(r.k == k)`, here for the key types that have a literal, in
    memory."""
    rows = key_rows()
    t = layouts.build("many_batches", rows, None)
    for column in ("day", "at", "local", "x", "s"):
        p = t.partition(column)
        counts = p.map(lambda part: part)
        for key in p.keys():
            if key is None:
                matching = t.filter(lambda r: getattr(r, column).is_null())
            else:
                matching = t.filter(lambda r: getattr(r, column) == key)
            assert p[key].count() == counts[key].count() == matching.count(), (column, key)


@pytest.mark.parametrize("layout", ("csv_file", "csv_files"))
def test_dates_read_from_csv_hold_their_rows(layout, engine_layout, tmp_path):
    rows = key_rows().select(["v", "day"])
    t = layouts.build(layout, rows, tmp_path)
    assert t.schema["day"] == "date32"
    check_partitions(t.sort("v"), rows, "day")


OTHER_TYPES = {
    "date64": pa.array([date(2024, 1, 2), date(2024, 1, 3)], pa.date64()),
    "timestamp_s": pa.array([datetime(2024, 1, 2, 3), datetime(2024, 1, 3)], pa.timestamp("s")),
    "timestamp_ns": pa.array([1, 2], pa.timestamp("ns")),
    "timestamp_ns_aware": pa.array([1, 2], pa.timestamp("ns", tz="Asia/Kolkata")),
    "timestamp_fixed_offset": pa.array([0, 3_600_000_000], pa.timestamp("us", tz="+05:30")),
    "time64": pa.array([time(1), time(2, 3, 4, 5)], pa.time64("us")),
    "duration": pa.array([timedelta(seconds=1), timedelta(days=-1)], pa.duration("us")),
    "uint64_past_int64": pa.array([2**64 - 1, 1], pa.uint64()),
    "int8": pa.array([-128, 127], pa.int8()),
    "decimal128": pa.array([Decimal("1.50"), Decimal("-2.25")], pa.decimal128(5, 2)),
    "decimal256": pa.array([Decimal("1.5"), Decimal("2.5")], pa.decimal256(40, 1)),
    "float32": pa.array([0.1, float("nan")], pa.float32()),
    "bool": pa.array([True, False], pa.bool_()),
    "large_string": pa.array(["x", "y'z"], pa.large_string()),
    "string_view": pa.array(["x", "y"], pa.string_view()),
    "dictionary": pa.array(["x", "y"]).dictionary_encode(),
    "large_binary": pa.array([b"\x00", b"\xff"], pa.large_binary()),
    "fixed_size_binary": pa.array([b"ab", b"cd"], pa.binary(2)),
}


@pytest.mark.parametrize("values", OTHER_TYPES.values(), ids=OTHER_TYPES.keys())
def test_other_key_types_hold_their_rows(values):
    keys = pa.concat_arrays([values.slice(i, 1) for i in (0, 1, 1, 0, 1)])
    rows = pa.table({"v": pa.array(range(len(keys)), pa.int64()), "k": keys})
    check_partitions(SeqFrame.from_arrow(rows).sort("v"), rows, "k")


def test_a_repeated_hour_is_two_keys():
    rows = pa.table(
        {
            "v": [0, 1, 2],
            "k": pa.array([FOLD_EARLIER, FOLD_LATER, FOLD_EARLIER], pa.timestamp("us", tz="America/New_York")),
        }
    )
    p = SeqFrame.from_arrow(rows).sort("v").partition("k")
    earlier, later = sorted(p.keys(), key=lambda k: k.astimezone(timezone.utc))
    # The keys are the values in the column's zone, equal as Python values.
    assert (earlier.fold, later.fold) == (0, 1) and earlier == later
    for key, expected in ((earlier, [0, 2]), (later, [1])):
        assert ids(p[key]) == expected
        assert ids(p[key.astimezone(timezone.utc)]) == expected
        assert ids(p[(key,)]) == expected
    mapped = p.map(lambda part: part)
    assert len(mapped) == 2
    assert [ids(mapped[k]) for k in (earlier, later)] == [[0, 2], [1]]
    assert len(mapped.map(lambda part: part)) == 2


@pytest.mark.parametrize("dictionary", (False, True), ids=("plain", "dictionary"))
def test_nan_is_one_key_holding_every_nan_row(dictionary, engine_layout, tmp_path):
    x = pa.array([1.0, math.nan, 2.0, NEGATIVE_NAN, 1.0, math.nan], pa.float64())
    assert math.copysign(1.0, x[3].as_py()) == -1.0
    rows = pa.table({"v": pa.array(range(6), pa.int64()), "x": x.dictionary_encode() if dictionary else x})
    for layout in ("many_batches", "parquet_row_groups"):
        t = layouts.build(layout, rows, tmp_path / layout).sort("v")
        check_partitions(t, rows, "x")
        p = t.partition("x")
        for nan in (math.nan, float("nan"), NEGATIVE_NAN, np.float64("nan")):
            assert ids(p[nan]) == [1, 3, 5], (layout, nan)


@pytest.mark.parametrize("layout", ("many_batches", "parquet_row_groups"))
def test_keys_that_python_cannot_tell_apart_raise(layout, engine_layout, tmp_path):
    """(derived) `time64[ns]` values under a microsecond apart convert to one
    `datetime.time`. Listing one of them lost the other's rows; they raise."""
    rows = pa.table({"v": pa.array(range(3), pa.int64()), "k": pa.array([1, 2, 1], pa.time64("ns"))})
    t = layouts.build(layout, rows, tmp_path)
    uses = (len, list, lambda p: p.keys(), lambda p: p[time(0)], lambda p: p.map(lambda part: part))
    for use in uses:
        with pytest.raises(ValueError, match=r"2 distinct keys .* datetime\.time\(0, 0\)"):
            use(t.partition("k"))


@pytest.mark.parametrize("dictionary", (False, True), ids=("plain", "dictionary"))
def test_nan_keys_merge_only_where_the_rest_of_the_key_is_one_value(dictionary):
    """(derived) Two NaNs are one key only when the other key columns hold
    one value, not just one Python value."""
    x = pa.array([math.nan, NEGATIVE_NAN, math.nan, NEGATIVE_NAN], pa.float64())
    s = pa.array(["a"] * 4)
    columns = {"v": pa.array(range(4), pa.int64()), "x": x, "s": s.dictionary_encode() if dictionary else s}
    same = SeqFrame.from_arrow(pa.table({**columns, "k": pa.array([1] * 4, pa.time64("ns"))})).sort("v")
    p = same.partition("x", "s", "k")
    [key] = p.keys()
    assert ids(p[key]) == [0, 1, 2, 3]
    apart = SeqFrame.from_arrow(pa.table({**columns, "k": pa.array([1, 2, 1, 2], pa.time64("ns"))}))
    with pytest.raises(ValueError, match="2 distinct keys"):
        len(apart.partition("x", "s", "k"))


def test_only_keys_that_collide_are_compared(monkeypatch):
    """(derived) One NaN collision compared every key, decoding the whole
    dictionary column for each, so listing 50,000 keys took 17 s instead of
    0.4 s. The key columns are decoded once, and only colliding keys are
    compared."""
    decodes, compared = [], []
    compared_columns, one_partition = partitioning._compared_columns, partitioning._one_partition

    def counting_compared_columns(key_rows):
        decodes.append(key_rows.num_rows)
        return compared_columns(key_rows)

    def counting_one_partition(columns, positions):
        compared.append(len(positions))
        return one_partition(columns, positions)

    monkeypatch.setattr(partitioning, "_compared_columns", counting_compared_columns)
    monkeypatch.setattr(partitioning, "_one_partition", counting_one_partition)
    pairs, singles = 50, 50
    s = [str(i) for i in range(pairs) for _ in range(2)] + [str(pairs + i) for i in range(singles)]
    x = [math.nan, NEGATIVE_NAN] * pairs + [math.nan] * singles
    rows = pa.table({"v": pa.array(range(len(s)), pa.int64()), "s": pa.array(s).dictionary_encode(), "x": x})
    t = SeqFrame.from_arrow(rows).sort("v")
    assert len(t.partition("s")) == pairs + singles
    assert decodes == compared == []
    p = t.partition("s", "x")
    assert len(p) == pairs + singles
    assert len(decodes) == 1
    assert compared == [2] * pairs
    assert ids(p[("0", math.nan)]) == [0, 1]
    assert ids(p[(str(pairs), NEGATIVE_NAN)]) == [2 * pairs]


def test_keys_are_looked_up_as_python_compares_them():
    rows = pa.table(
        {
            "v": [0, 1, 2, 3, 4],
            "a": ["E", "E", None, "W", "E"],
            "b": pa.array([1, None, 1, 1, 1], pa.int64()),
            "x": [0.0, -0.0, 1.0, 1.0, 0.0],
        }
    )
    t = SeqFrame.from_arrow(rows).sort("v")
    p = t.partition("a", "b")
    assert sorted(p.keys(), key=repr) == [("E", 1), ("E", None), ("W", 1), (None, 1)]
    assert ids(p[("E", 1)]) == [0, 4]
    assert ids(p[("E", None)]) == [1]
    assert ids(p[(None, 1)]) == [2]
    with pytest.raises(KeyError):
        p["E"]
    with pytest.raises(KeyError):
        p[("E", 2)]

    zeros = t.partition("x")
    assert len(zeros) == 2
    assert ids(zeros[-0.0]) == ids(zeros[0]) == [0, 1, 4]
    with pytest.raises(KeyError):
        zeros[2.0]
    with pytest.raises(KeyError):
        t.partition("a")["X"]


@pytest.mark.parametrize("rows", (0, N), ids=("empty", "rows"))
@pytest.mark.parametrize("columns", (("s",), ("s", "n"), ("s", "n", "x", "day", "amount")), ids=len)
def test_keys_are_the_key_columns_values_row_by_row(columns, rows, engine_layout):
    """(#548) The i-th key holds each key column's i-th distinct value, in
    the order the columns were named, and looks up the rows that hold it."""
    table = pa.table(
        {
            "v": pa.array(range(N), pa.int64()),
            "amount": pa.array(cycle([Decimal("1.50"), None, Decimal("-2.25")], 1), pa.decimal128(9, 2)),
            "day": pa.array(cycle([date(2024, 1, 2), None], 1), pa.date32()),
            "x": pa.array(cycle([1.5, math.nan, None, 0.0], 1), pa.float64()),
            "n": pa.array(cycle([1, None, 2], 1), pa.int64()),
            "s": pa.array(cycle(["a", None, "b", ""], 1), pa.string()),
        }
    ).slice(0, rows)
    p = SeqFrame.from_arrow(table).sort("v").partition(*columns)
    keys = p.keys()

    def looked_up_by(key):
        return tuple(map(lookup, key)) if len(columns) > 1 else lookup(key)

    def indexed(source: pa.Table) -> list:
        values = [source.column(c).to_pylist() for c in columns]
        if len(columns) == 1:
            return [values[0][i] for i in range(source.num_rows)]
        return [tuple(values[j][i] for j in range(len(columns))) for i in range(source.num_rows)]

    assert [looked_up_by(k) for k in keys] == [looked_up_by(k) for k in indexed(p._key_rows)]
    if len(columns) > 1:
        assert all(type(k) is tuple for k in keys)
    expected: dict = {}
    for v, key in enumerate(indexed(table)):
        expected.setdefault(looked_up_by(key), []).append(v)
    assert len(keys) == len(p) == len(expected)
    assert {looked_up_by(k): ids(p[k]) for k in keys} == expected


@pytest.mark.parametrize("looked_up", (False, True), ids=("before_lookup", "after_lookup"))
@pytest.mark.parametrize("by", ("column", "callable"))
def test_changing_the_listed_keys_keeps_each_partition(by, looked_up):
    """(derived) A partition is fetched by its key's position, so reordering
    the list `keys()` returned relabeled the partitions."""
    t = SeqFrame.from_arrow(pa.table({"v": [0, 1, 2], "k": ["a", "b", "a"]})).sort("v")
    p = t.partition("k") if by == "column" else t.partition(by=lambda r: r.k)
    if looked_up:
        p["b"]
    listed = p.keys()
    order = list(listed)
    listed.reverse()
    assert p.keys() == order
    assert (ids(p["a"]), ids(p["b"])) == ([0, 2], [1])
    assert {k: ids(part) for k, part in p.items()} == {"a": [0, 2], "b": [1]}
    mapped = p.map(lambda part: part)
    listed.clear()
    mapped.keys().clear()
    assert len(p) == len(mapped) == 2
    assert (ids(mapped["a"]), ids(mapped["b"])) == ([0, 2], [1])


def test_the_issue_reproduction():
    t = SeqFrame.from_arrow(pa.table({"k": [date(2024, 1, 2), date(2024, 1, 3)], "v": [0, 1]}))
    p = t.partition("k")
    assert sorted(p.keys()) == [date(2024, 1, 2), date(2024, 1, 3)]
    assert p[date(2024, 1, 2)].to_arrow().num_rows == 1
