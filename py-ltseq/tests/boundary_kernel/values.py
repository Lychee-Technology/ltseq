"""Key values as tokens, and the Arrow arrays that hold them (#597).

A token names a value and the exact bytes its slot holds, in the syntax
``fixtures/ordered_boundary.txt`` documents: ``~1`` is a NULL whose slot holds 1,
``xfff8000000000001`` a NaN by its bits. ``Value`` keeps the two apart: the
reference reads ``logical``, and only the arrays are made from ``raw``.

Arrays are assembled from raw buffers, because pyarrow's constructors write
zeros under a NULL and may normalize what they are given.
"""

from __future__ import annotations

import struct
from collections.abc import Sequence
from dataclasses import dataclass
from typing import NamedTuple

import pyarrow as pa


class Value(NamedTuple):
    logical: object
    """What the reference sees; ``None`` for NULL."""
    raw: bytes | bool | None
    """What the slot holds: little-endian bytes, text, or a bit. ``None`` is a
    NULL entry of a dictionary."""
    valid: bool
    """The slot's validity bit. A NULL dictionary entry has a valid index."""


@dataclass(frozen=True)
class Kind:
    """A key type and the tokens generated inputs draw from, simplest first."""

    name: str
    type: pa.DataType
    palette: tuple[str, ...]

    @property
    def storage(self) -> pa.DataType:
        """The type of the values, decoded from a dictionary."""
        return self.type.value_type if pa.types.is_dictionary(self.type) else self.type


FLOAT64 = (
    "0.0", "1.0", "~", "-0.0", "x7ff8000000000000", "xfff8000000000000", "x7ff8000000000001",
    "xfff8dead0000beef", "x7ff0000000000001", "~1.0", "~x7ff8000000000000", "inf", "-inf",
    "x3ff0000000000001", "x0000000000000001", "x8000000000000001", "x7fefffffffffffff",
)  # fmt: skip
TEXT = (
    '"a"', '"b"', "~", '""', '~"a"', '~"b"', '"ab"', '"twelve_bytes"', '"twelve_bytes_1"',
    '"twelve_bytes_2"', r'"\u00e9"', r'"e\u0301"',
)  # fmt: skip

KINDS = {
    kind.name: kind
    for kind in (
        Kind(
            "int64",
            pa.int64(),
            ("0", "1", "~", "~1", "~7", "-1", "9007199254740992", "9007199254740993",
             "9223372036854775807", "-9223372036854775808"),
        ),
        Kind("uint64", pa.uint64(), ("0", "1", "~", "~1", "18446744073709551615", "18446744073709551614")),
        Kind("float64", pa.float64(), FLOAT64),
        Kind(
            "float32",
            pa.float32(),
            ("0.0", "1.0", "~", "-0.0", "x7fc00000", "xffc00000", "x7fc00001", "xffc0beef",
             "x7f800001", "~1.0", "~x7fc00000", "inf", "-inf", "x3f800001", "x00000001"),
        ),
        Kind("bool", pa.bool_(), ("false", "true", "~", "~true")),
        Kind("utf8", pa.string(), TEXT),
        Kind("utf8_view", pa.string_view(), TEXT),
        Kind("date32", pa.date32(), ("0", "1", "~", "~1", "-1", "2147483647")),
        Kind(
            "timestamp_ns",
            pa.timestamp("ns"),
            ("0", "1", "~", "~1", "-1", "1704067200000000000", "1704067200000000001",
             "1704067200000000999", "9223372036854775807", "9223372036854775806"),
        ),
        Kind(
            "timestamp_us_ny",
            pa.timestamp("us", tz="America/New_York"),
            # 01:30 EDT and 01:30 EST on 2024-11-03
            ("1730611800000000", "1730615400000000", "~", "~1730611800000000", "0"),
        ),
        Kind(
            "decimal128",
            pa.decimal128(38, 0),
            ("0", "1", "~", "~1", "-1", "18446744073709551616", "18446744073709551617",
             "99999999999999999999999999999999999999"),
        ),
        Kind("dict_utf8", pa.dictionary(pa.int8(), pa.string()), (*TEXT, "^")),
        Kind("dict_float64", pa.dictionary(pa.int32(), pa.float64()), (*FLOAT64, "^")),
    )
}  # fmt: skip


def parse(kind: Kind, token: str) -> Value:
    """The value ``token`` names in a column of ``kind``."""
    if token == "^":
        if not pa.types.is_dictionary(kind.type):
            raise ValueError(f"{kind.name} has no dictionary entry for {token!r}")
        return Value(None, None, True)
    if token.startswith("~"):
        return Value(None, _slot(kind.storage, token[1:] or None)[1], False)
    return Value(*_slot(kind.storage, token), True)


def _slot(type: pa.DataType, token: str | None) -> tuple[object, bytes | bool]:
    """The logical value and the slot contents of a token; ``None`` is a zeroed slot."""
    if pa.types.is_boolean(type):
        flag = {None: False, "false": False, "true": True}[token]
        return flag, flag
    if pa.types.is_string(type) or type == pa.string_view():
        if token is None:
            return "", b""
        if len(token) < 2 or token[0] != '"' or token[-1] != '"':
            raise ValueError(f"not a quoted string: {token!r}")
        parts = token[1:-1].split("\\u")
        text = parts[0] + "".join(chr(int(part[:4], 16)) + part[4:] for part in parts[1:])
        return text, text.encode()
    if pa.types.is_floating(type):
        code, width = ("<d", 8) if type == pa.float64() else ("<f", 4)
        if token is not None and token.startswith("x"):
            if len(token) != 1 + 2 * width:
                raise ValueError(f"{token!r} does not have {width} bytes")
            raw = int(token[1:], 16).to_bytes(width, "little")
        else:
            raw = struct.pack(code, float(token or 0))
        return struct.unpack(code, raw)[0], raw
    number = int(token or 0)
    return number, number.to_bytes(type.byte_width, "little", signed=not pa.types.is_uint64(type))


def junk(kind: Kind, neighbour: Value | None, count: int) -> list[Value]:
    """``count`` valid values for the slots around an array.

    Each differs from the one before it, and the first from ``neighbour``, so
    that a kernel which reads one of them reports a boundary that is not there."""
    two = [parse(kind, token) for token in kind.palette[:2]]
    if kind.name in ("float64", "float32", "dict_float64"):
        two = [parse(kind, "1.0"), parse(kind, "inf")]
    first = 1 if neighbour is not None and neighbour.logical == two[0].logical else 0
    return [two[(first + i) % 2] for i in range(count)]


def array(kind: Kind, values: Sequence[Value], *, lead: int = 0, trail: int = 0, rotation: int = 0) -> pa.Array:
    """The Arrow array of ``values``, cut out of a longer one.

    ``lead`` and ``trail`` slots of ``junk`` surround it, so its offset, in bits
    too, is ``lead``. A dictionary is rotated by ``rotation`` entries, which gives
    the same value another index in another batch."""
    slots = [
        *reversed(junk(kind, values[0] if values else None, lead)),
        *values,
        *junk(kind, values[-1] if values else None, trail),
    ]
    if pa.types.is_dictionary(kind.type):
        whole = _dictionary(kind, slots, rotation)
    else:
        whole = _plain(kind.type, slots)
    return whole.slice(lead, len(values))


def _bits(flags: Sequence[bool]) -> pa.Buffer:
    packed = bytearray((len(flags) + 7) // 8)
    for i, flag in enumerate(flags):
        if flag:
            packed[i >> 3] |= 1 << (i & 7)
    return pa.py_buffer(bytes(packed))


def _plain(type: pa.DataType, slots: Sequence[Value]) -> pa.Array:
    validity = None if all(slot.valid for slot in slots) else _bits([slot.valid for slot in slots])
    if pa.types.is_boolean(type):
        buffers = [validity, _bits([bool(slot.raw) for slot in slots])]
    elif pa.types.is_string(type):
        ends = [0]
        for slot in slots:
            ends.append(ends[-1] + len(slot.raw))
        buffers = [
            validity,
            pa.py_buffer(struct.pack(f"<{len(ends)}i", *ends)),
            pa.py_buffer(b"".join(slot.raw for slot in slots)),
        ]
    elif type == pa.string_view():
        views, data = bytearray(), bytearray()
        for slot in slots:
            text = slot.raw
            if len(text) <= 12:
                views += struct.pack("<i12s", len(text), text)
            else:
                views += struct.pack("<i4sii", len(text), text[:4], 0, len(data))
                data += text
        buffers = [validity, pa.py_buffer(bytes(views)), pa.py_buffer(bytes(data))]
    else:
        buffers = [validity, pa.py_buffer(b"".join(slot.raw for slot in slots))]
    return pa.Array.from_buffers(type, len(slots), buffers)


def _dictionary(kind: Kind, slots: Sequence[Value], rotation: int) -> pa.Array:
    # Entries are distinct by their bytes, so NaNs of two payloads are two
    # entries of one value; the first entry is there twice, as Arrow allows.
    entries = list(dict.fromkeys(slot.raw for slot in slots))
    if entries:
        turn = rotation % len(entries)
        entries = entries[turn:] + entries[:turn]
        entries.append(entries[0])
    last = len(entries) - 1
    indices = [
        last if entries[last] == slot.raw and i % 2 else entries.index(slot.raw) for i, slot in enumerate(slots)
    ]
    zero = _slot(kind.storage, None)[1]
    dictionary = _plain(
        kind.storage,
        [Value(None, zero, False) if raw is None else Value(raw, raw, True) for raw in entries],
    )
    index_type = kind.type.index_type
    width = index_type.byte_width
    raw_indices = pa.py_buffer(b"".join(i.to_bytes(width, "little", signed=True) for i in indices))
    validity = None if all(slot.valid for slot in slots) else _bits([slot.valid for slot in slots])
    return pa.DictionaryArray.from_arrays(
        pa.Array.from_buffers(index_type, len(slots), [validity, raw_indices]), dictionary
    )
