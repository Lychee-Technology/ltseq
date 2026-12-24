"""Digest and comparison of Arrow tables by content.

Used by the worker and the reference, never by the controller: it needs
numpy and pyarrow. Chunking, slices and the string encodings (``string``,
``large_string``, ``string_view``, dictionaries of them) do not count as
content; column names, other types, nulls, values and row order do.
"""

from __future__ import annotations

import hashlib

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


def canonical(table: pa.Table) -> pa.Table:
    """``table`` with one chunk per column and strings as ``large_string``."""
    columns = []
    for column in table.columns:
        kind = column.type.value_type if pa.types.is_dictionary(column.type) else column.type
        if pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
            column = column.cast(kind).cast(pa.large_string())
        array = column.combine_chunks()
        if isinstance(array, pa.ChunkedArray):
            array = pa.concat_arrays(array.chunks) if array.num_chunks else pa.array([], column.type)
        columns.append(array)
    return pa.table(columns, names=table.column_names)


def in_any_order(table: pa.Table) -> pa.Table:
    """The rows sorted by every column, so that two orders of the same rows are equal."""
    return table.sort_by([(name, "ascending") for name in table.column_names]).combine_chunks()


def _value_bytes(array: pa.Array) -> list[bytes | memoryview]:
    if pa.types.is_large_string(array.type):
        array = array.fill_null("")
        if not len(array):
            return []
        _, offsets, data = array.buffers()
        ends = np.frombuffer(offsets, dtype=np.int64)[array.offset : array.offset + len(array) + 1]
        text = memoryview(data)[ends[0] : ends[-1]] if data is not None else b""
        return [np.diff(ends).tobytes(), text]
    if pa.types.is_boolean(array.type):
        array = array.cast(pa.uint8())
    if not (pa.types.is_integer(array.type) or pa.types.is_floating(array.type)):
        raise TypeError(f"no content digest for {array.type}: cast it in the adapter")
    return [array.fill_null(0).to_numpy(zero_copy_only=False).tobytes()]


def digest(table: pa.Table, *, ordered: bool = True) -> str:
    """SHA-256 of the table's content."""
    table = canonical(table)
    if not ordered:
        table = canonical(in_any_order(table))
    sha = hashlib.sha256(repr((table.num_rows, [(f.name, str(f.type)) for f in table.schema])).encode())
    for column in table.columns:
        array = column.chunk(0) if column.num_chunks else pa.array([], column.type)
        sha.update(np.packbits(pc.is_null(array).to_numpy(zero_copy_only=False)).tobytes())
        for part in _value_bytes(array):
            sha.update(part)
    return sha.hexdigest()


def difference(
    actual: pa.Table, expected: pa.Table, *, ordered: bool, float_rel_tol: float | None = None
) -> str | None:
    """How ``actual`` differs from ``expected``, or ``None`` when it does not."""
    actual, expected = canonical(actual), canonical(expected)
    shape = [[(f.name, str(f.type)) for f in t.schema] for t in (actual, expected)]
    if shape[0] != shape[1]:
        return f"columns are {shape[0]}, expected {shape[1]}"
    if actual.num_rows != expected.num_rows:
        return f"{actual.num_rows} rows, expected {expected.num_rows}"
    if not ordered:
        actual, expected = in_any_order(actual), in_any_order(expected)
    for name in expected.column_names:
        a, e = (canonical(t.select([name])).column(0).combine_chunks() for t in (actual, expected))
        same = pc.fill_null(pc.equal(a, e), False)
        if float_rel_tol is not None and pa.types.is_floating(e.type):
            x, y = (c.to_numpy(zero_copy_only=False) for c in (a, e))
            close = np.isclose(x, y, rtol=float_rel_tol, atol=0.0)
            same = pc.or_(same, pa.array(close))
        same = pc.or_(same, pc.and_(pc.is_null(a), pc.is_null(e)))
        wrong = pc.index(same, False).as_py()
        if wrong >= 0:
            return f"column {name}, row {wrong}: {a[wrong].as_py()!r}, expected {e[wrong].as_py()!r}"
    return None
