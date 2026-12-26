"""fold() converts its rows to Python in batches (#552).

The reference is a plain loop over the pyarrow input, so it shares neither
SeqFrame's execution nor its batching. Each case runs at batch sizes that put a
boundary inside partitions and between any two rows.
"""

import copy
import datetime as dt
import struct
import subprocess
import sys
import tracemalloc
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest

from seqframe import SeqFrame, transforms

ROWS = 23


@pytest.fixture(params=[1, 2, 7, ROWS - 1, ROWS, 4096])
def batch_rows(request, monkeypatch):
    monkeypatch.setattr(transforms, "_FOLD_BATCH_ROWS", request.param)
    return request.param


def reference(source, fn, init, partition_by=None):
    """The state after each row, and the (state, row) pairs ``fn`` received."""
    states, out, log = {}, [], []
    for row in source.to_pylist():
        key = None if partition_by is None else row[partition_by]
        state = states[key] if key in states else copy.deepcopy(init)
        log.append((copy.deepcopy(state), row))
        states[key] = fn(state, row)
        out.append(states[key])
    return out, log


def logged(fn, log):
    def call(state, row):
        log.append((copy.deepcopy(state), {k: row[k] for k in row.keys()}))
        return fn(state, row)

    return call


def check(source, fn, init, into_type, partition_by=None):
    expected, expected_log = reference(source, fn, init, partition_by)
    log = []
    result = (
        SeqFrame.from_arrow(source)
        .assume_sorted("i")
        .fold(logged(fn, log), init=init, into="out", partition_by=partition_by)
        .to_arrow()
    )
    assert log == expected_log
    assert result.drop_columns("out").to_pylist() == source.to_pylist()
    assert result["out"].to_pylist() == expected
    assert result.schema.field("out").type == into_type


def numbers(rows=ROWS):
    return pa.table(
        {
            "i": pa.array(range(rows), pa.int64()),
            "v": pa.array([None if i % 5 == 4 else i * 3 for i in range(rows)], pa.int64()),
            "k": pa.array([["a", "b", None][i % 3] for i in range(rows)], pa.string()),
        }
    )


def add(state, row):
    return state + (row["v"] or 0)


@pytest.mark.parametrize("rows", [1, 2, 14, ROWS])
@pytest.mark.parametrize("partition_by", [None, "k"])
def test_matches_a_plain_loop(engine_layout, batch_rows, rows, partition_by):
    check(numbers(rows), add, 0, pa.int64(), partition_by)


def test_fragmented_input(engine_layout, batch_rows):
    source = pa.Table.from_batches(numbers().to_batches(max_chunksize=3))
    check(source, add, 0, pa.int64(), "k")


@pytest.mark.parametrize(
    "lengths",
    [(0, ROWS), (0, 0, ROWS), (0, 9, 0, 0, ROWS - 9, 0)],
    ids=["leading", "two-leading", "everywhere"],
)
def test_empty_chunks(engine_layout, batch_rows, lengths):
    """A table may hold chunks without rows, the first one included."""
    source, start, parts = numbers(), 0, []
    for length in lengths:
        parts.append(source.slice(start, length))
        start += length
    chunked = pa.concat_tables(parts)
    assert [len(chunk) for chunk in chunked["i"].chunks] == list(lengths)
    assert list(transforms._fold_rows(chunked)) == source.to_pylist()
    check(chunked, add, 0, pa.int64(), "k")


def test_empty_first_chunk_at_the_default_batch_size():
    rows = transforms._FOLD_BATCH_ROWS + 904
    ids = pa.chunked_array([[], range(rows)], type=pa.int64())
    check(pa.table({"i": ids}), lambda s, r: s + 1, 0, pa.int64())


def test_empty_table_never_calls_fn(batch_rows):
    calls = []
    result = (
        SeqFrame.from_arrow(numbers(0)).assume_sorted("i").fold(lambda s, r: calls.append(1), init=0, into="out")
    )
    assert calls == []
    assert result.to_arrow().schema.field("out").type == pa.float64()
    assert result.count() == 0


def test_all_null_output_is_float64(batch_rows):
    check(numbers(), lambda s, r: None, None, pa.float64())


def test_mutable_init_is_copied_per_partition(batch_rows):
    init = {"seen": []}

    def remember(state, row):
        return {"seen": state["seen"] + [row["i"]]}

    check(numbers(), remember, init, pa.struct({"seen": pa.list_(pa.int64())}), "k")

    def mutate(state, row):
        state["seen"].append(row["i"])
        return state

    SeqFrame.from_arrow(numbers()).assume_sorted("i").fold(mutate, init=init, into="out", partition_by="k")
    assert init == {"seen": []}


@pytest.mark.parametrize("fail_at", [0, 8, ROWS - 1])
def test_callback_exception_propagates(batch_rows, fail_at):
    error, calls = KeyError("mine"), []

    def fn(state, row):
        calls.append(row.i)
        if row.i == fail_at:
            raise error
        return state

    with pytest.raises(KeyError) as caught:
        SeqFrame.from_arrow(numbers()).assume_sorted("i").fold(fn, init=0, into="out")
    assert caught.value is error
    assert calls == list(range(fail_at + 1))


def test_kept_rows_stay_readable(batch_rows):
    kept = []
    SeqFrame.from_arrow(numbers()).assume_sorted("i").fold(lambda s, r: kept.append(r), init=0, into="out")
    assert [{k: r[k] for k in r.keys()} for r in kept] == numbers().to_pylist()


def test_source_types_are_kept(batch_rows):
    day = 86_400
    source = pa.table(
        {
            "i": pa.array(range(ROWS), pa.int64()),
            "nulls": pa.array([None] * ROWS, pa.int64()),
            "dec": pa.array([Decimal(i).scaleb(-4) for i in range(ROWS)], pa.decimal128(30, 4)),
            "ns": pa.array([i * 1_000 + i for i in range(ROWS)], pa.timestamp("ns")),
            "zoned": pa.array([i * day for i in range(ROWS)], pa.timestamp("s", tz="America/New_York")),
            "date": pa.array(range(ROWS), pa.int32()).cast(pa.date32()),
            "large": pa.array([str(i) for i in range(ROWS)], pa.large_string()),
            "nested": pa.array([[i, None] for i in range(ROWS)], pa.list_(pa.int64())),
        }
    )
    t = SeqFrame.from_arrow(source).assume_sorted("i")
    seen = []
    result = t.fold(logged(lambda s, r: s + 1, seen), init=0, into="out").to_arrow()
    assert result.drop_columns("out").equals(t.to_arrow())
    assert result.drop_columns("out").schema.types == source.schema.types
    assert [row for _, row in seen] == source.to_pylist()


def invalid_utf8(at):
    values = [b"\xff" if i == at else b"a" for i in range(ROWS)]
    offsets = pa.py_buffer(struct.pack(f"{ROWS + 1}i", *range(ROWS + 1)))
    return pa.Array.from_buffers(pa.string(), ROWS, [None, offsets, pa.py_buffer(b"".join(values))])


def one_bad(dtype, good, bad):
    storage = pa.int32() if pa.types.is_date32(dtype) else pa.int64()
    return lambda at: pa.array([bad if i == at else good for i in range(ROWS)], storage).cast(dtype)


_YEAR_10000 = 253_402_300_800
UNCONVERTIBLE = {
    "timestamp-s": (one_bad(pa.timestamp("s"), 0, _YEAR_10000), OverflowError),
    "timestamp-us-before-year-1": (one_bad(pa.timestamp("us"), 0, -(10**17)), OverflowError),
    # 9999-12-31T23:00Z is a valid UTC datetime, and year 10000 in Tokyo.
    "pushed-out-by-its-zone": (
        one_bad(pa.timestamp("s", tz="Asia/Tokyo"), 0, _YEAR_10000 - 3600),
        OverflowError,
    ),
    "date32": (one_bad(pa.date32(), 0, 3_000_000), OverflowError),
    "date64": (one_bad(pa.date64(), 0, 3_000_000 * 86_400_000), OverflowError),
    "time64": (one_bad(pa.time64("us"), 0, 2**62), OverflowError),
    "duration": (one_bad(pa.duration("s"), 0, 2**62), OverflowError),
    "duration-negative": (one_bad(pa.duration("s"), 0, -(2**62)), OverflowError),
    "invalid-utf8": (invalid_utf8, UnicodeDecodeError),
    "dictionary": (
        lambda at: pa.DictionaryArray.from_arrays(list(range(ROWS)), invalid_utf8(at)),
        UnicodeDecodeError,
    ),
    "nested": (
        lambda at: pa.ListArray.from_arrays(
            list(range(ROWS + 1)), one_bad(pa.timestamp("s"), 0, _YEAR_10000)(at)
        ),
        OverflowError,
    ),
}


@pytest.mark.parametrize("at", [0, 8, ROWS - 1])
@pytest.mark.parametrize("case", UNCONVERTIBLE)
def test_conversion_error_comes_before_the_first_call(batch_rows, case, at):
    make, error = UNCONVERTIBLE[case]
    source = pa.table({"i": pa.array(range(ROWS), pa.int64()), "bad": make(at)})
    with pytest.raises(error) as expected:
        source.to_pylist()
    calls = []
    with pytest.raises(error) as caught:
        SeqFrame.from_arrow(source).assume_sorted("i").fold(lambda s, r: calls.append(1), init=0, into="out")
    assert calls == []
    assert type(caught.value) is type(expected.value)
    assert str(caught.value) == str(expected.value)


@pytest.mark.parametrize("unit", ["s", "ns"])
def test_unknown_zone_comes_before_the_first_call(batch_rows, unit):
    source = pa.table(
        {
            "i": pa.array(range(ROWS), pa.int64()),
            "bad": pa.array([None] * (ROWS - 1) + [0], pa.timestamp(unit, tz="Mars/Olympus")),
        }
    )
    with pytest.raises(Exception) as expected:
        source.to_pylist()
    calls = []
    with pytest.raises(type(expected.value)):
        SeqFrame.from_arrow(source).assume_sorted("i").fold(lambda s, r: calls.append(1), init=0, into="out")
    assert calls == []


def test_first_and_last_year_convert(batch_rows):
    """Years 1 and 9999 convert, though the two-ends check does not vouch for them."""
    first, last = dt.datetime(1, 1, 1), dt.datetime(9999, 12, 31, 23, 59, 59)
    source = pa.table(
        {
            "i": pa.array(range(ROWS), pa.int64()),
            "ts": pa.array([first, last, None] * 7 + [first, last], pa.timestamp("us")),
        }
    )
    seen = []
    SeqFrame.from_arrow(source).assume_sorted("i").fold(lambda s, r: seen.append(r.ts), init=0, into="out")
    assert seen == source["ts"].to_pylist()


_NS = [i * 1_000 + 1 for i in range(ROWS)]
SLOW_BUT_CONVERTIBLE = {
    "timestamp-us": pa.array(range(ROWS), pa.timestamp("us")),
    "timestamp-zoned": pa.array(range(ROWS), pa.timestamp("us", tz="America/New_York")),
    "timestamp-ns": pa.array(_NS, pa.timestamp("ns")),
    "timestamp-ns-zoned": pa.array(_NS, pa.timestamp("ns", tz="America/New_York")),
    "date32": pa.array(range(ROWS), pa.int32()).cast(pa.date32()),
    "date64": pa.array([i * 86_400_000 for i in range(ROWS)], pa.int64()).cast(pa.date64()),
    "time32": pa.array(range(ROWS), pa.int32()).cast(pa.time32("s")),
    "time64-ns": pa.array(_NS, pa.int64()).cast(pa.time64("ns")),
    "duration-us": pa.array(range(ROWS), pa.duration("us")),
    "duration-ns": pa.array(_NS, pa.duration("ns")),
    "dictionary": pa.array(["a", "b", None] * 7 + ["a", "b"]).dictionary_encode(),
    "list": pa.array([[i, None] for i in range(ROWS)], pa.list_(pa.timestamp("us"))),
    "map": pa.array([[("k", i)] for i in range(ROWS)], pa.map_(pa.string(), pa.timestamp("us"))),
    "struct": pa.array([{"t": i} for i in range(ROWS)], pa.struct([("t", pa.timestamp("us"))])),
    "all-null": pa.array([None] * ROWS, pa.timestamp("us")),
}


@pytest.mark.parametrize("case", SLOW_BUT_CONVERTIBLE)
def test_slow_types_are_not_converted_twice(case):
    """Converting one of these columns ahead of the rows as well would make
    fold slower than converting the whole table once."""
    if "ns" in case:
        pytest.importorskip("pandas")
    assert transforms._converts_to_python(SLOW_BUT_CONVERTIBLE[case])


def test_nanoseconds_without_pandas():
    """Without pandas a part below a microsecond has no Python form: it raises
    before the first call, from the last row too. Whole microseconds convert."""
    script = """
import sys

class Block:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] == "pandas":
            raise ImportError("pandas is blocked")

sys.meta_path.insert(0, Block())

import pyarrow as pa
from seqframe import SeqFrame, transforms

rows = transforms._FOLD_BATCH_ROWS + 1
types = pa.timestamp("ns"), pa.timestamp("ns", tz="UTC"), pa.time64("ns"), pa.duration("ns")
for dtype, last, expected in [(t, *case) for t in types for case in ((1_000, rows), (1_001, 0))]:
    ts = pa.array([0] * (rows - 1) + [last], pa.int64()).cast(dtype)
    assert transforms._converts_to_python(ts) == (last == 1_000)
    t = SeqFrame.from_arrow(pa.table({"i": pa.array(range(rows)), "ts": ts})).assume_sorted("i")
    calls = []
    try:
        t.fold(lambda s, r: calls.append(1), init=0, into="out")
    except ValueError as error:
        assert last == 1_001 and "Nanosecond" in str(error), error
    else:
        assert last == 1_000
    assert len(calls) == expected, (dtype, last, len(calls))
"""
    subprocess.run([sys.executable, "-c", script], check=True, cwd=Path(__file__).parents[1])


def test_values_no_row_holds_do_not_matter(batch_rows):
    """An entry no row refers to, or an item of a null list or struct, never
    becomes a Python object, so it may be one that cannot."""
    bad = one_bad(pa.timestamp("s"), 0, _YEAR_10000)(8)
    null_at_8 = pa.array([i == 8 for i in range(ROWS)])
    source = pa.table(
        {
            "i": pa.array(range(ROWS), pa.int64()),
            "entry": pa.DictionaryArray.from_arrays([i % 8 for i in range(ROWS)], invalid_utf8(8)),
            "list": pa.ListArray.from_arrays(pa.array(range(ROWS + 1), pa.int32()), bad, mask=null_at_8),
            "struct": pa.StructArray.from_arrays([bad], ["t"], mask=null_at_8),
        }
    )
    seen = []
    SeqFrame.from_arrow(source).assume_sorted("i").fold(logged(lambda s, r: s + 1, seen), init=0, into="out")
    assert [row for _, row in seen] == source.to_pylist()


def traced_peak(action):
    tracemalloc.start()
    try:
        action()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def drain(rows):
    for _ in rows:
        pass


def test_rows_are_converted_as_they_are_read(monkeypatch):
    """Walking the rows holds a batch of them, in the check as well."""
    monkeypatch.setattr(transforms, "_FOLD_BATCH_ROWS", 100)
    rows = 4_000
    text = pa.array([f"{i:01000}" for i in range(rows)])
    source = pa.table({"text": text, "entry": text.dictionary_encode(), "list": pa.array([[str(i)] for i in range(rows)])})
    whole = traced_peak(lambda: drain(source.to_pylist()))
    batched = traced_peak(lambda: drain(transforms._fold_rows(source)))
    assert batched < whole / 10


def test_unused_dictionary_entries_are_not_converted():
    rows = 3 * transforms._FOLD_BATCH_ROWS
    entries = pa.array(["a"] + [f"{i:04096}" for i in range(1, rows)])
    column = pa.DictionaryArray.from_arrays(pa.array([0] * rows, pa.int32()), entries)
    source = pa.table({"i": pa.array(range(rows), pa.int64()), "entry": column})
    t = SeqFrame.from_arrow(source).assume_sorted("i")
    peak = traced_peak(lambda: t.fold(lambda s, r: s + 1, init=0, into="out"))
    assert peak < entries.nbytes / 10


def test_fragments_of_every_kind(batch_rows):
    """Chunks shorter than a batch are joined, except around dictionaries."""
    source = pa.table({"i": pa.array(range(ROWS), pa.int64()), **SLOW_BUT_CONVERTIBLE})
    parts = [source.slice(0, 3), source.slice(3, 0), source.slice(3, 9), source.slice(12)]
    fragmented = pa.concat_tables(parts)
    assert list(transforms._fold_rows(fragmented)) == source.to_pylist()


def rare(kind):
    text = [str(i) for i in range(ROWS)]
    if kind == "union":
        ids = pa.array([i % 2 for i in range(ROWS)], pa.int8())
        return pa.UnionArray.from_sparse(ids, [pa.array(range(ROWS)), pa.array(text)])
    if kind == "run-ends":
        return pa.RunEndEncodedArray.from_arrays(pa.array([4, ROWS], pa.int32()), pa.array(["a", "b"]))
    if kind == "string-view":
        return pa.array(text, pa.string_view())
    return pa.array([(1, 2, 3)] * ROWS, pa.month_day_nano_interval())


@pytest.mark.parametrize("inside", ["column", "dictionary", "list", "struct"])
@pytest.mark.parametrize("kind", ["union", "run-ends", "string-view", "interval"])
def test_types_the_check_does_not_support_still_convert(batch_rows, kind, inside):
    """pyarrow cannot take() some of these from a dictionary, for one."""
    column = rare(kind)
    if inside == "dictionary":
        column = pa.DictionaryArray.from_arrays(list(range(ROWS)), column)
    elif inside == "list":
        column = pa.ListArray.from_arrays(pa.array(range(ROWS + 1), pa.int32()), column)
    elif inside == "struct":
        column = pa.StructArray.from_arrays([column], ["f"])
    source = pa.table({"c": column})
    assert list(transforms._fold_rows(source)) == source.to_pylist()
    fragmented = pa.concat_tables([source.slice(0, 5), source.slice(5)])
    assert list(transforms._fold_rows(fragmented)) == source.to_pylist()


def test_repeated_field_name_raises_before_the_first_call(batch_rows):
    twice = pa.StructArray.from_arrays([pa.array(range(ROWS)), pa.array(range(ROWS))], ["f", "f"])
    with pytest.raises(ValueError, match="duplicate field names"):
        transforms._fold_rows(pa.table({"c": twice}))
