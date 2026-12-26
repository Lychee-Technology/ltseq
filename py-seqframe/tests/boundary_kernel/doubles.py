"""Two correct boundary kernels for the suite to run on, and their faults (#597).

``DoubleKernel`` stands in for the production kernel until #557 connects it. It
reads Arrow buffers, as a kernel does, and shares no code with ``reference.py``.
Its ``scalar`` path compares one row at a time; its ``wide`` path compares eight
rows per step into a bit mask, which gives it the lanes, the tail and the padding
a vector kernel has, without any vector hardware. Neither is meant to be fast.

A fault, named in ``mutants.toml``, breaks one thing. ``DoubleKernel({"fault"})``
is a mutant; the suite must reject it. None of this is reachable from ``seqframe``.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence

import pyarrow as pa

from .adapter import Observation, PathInfo, Stream, UnsupportedPath

LANES = 8
NAN = "nan"


class DoubleKernel:
    def __init__(self, faults: Collection[str] = ()):
        self.faults = frozenset(faults)
        self.name = "+".join(["double", *sorted(self.faults)])
        self._leaked = None  # the key a mutant carries into its next execution

    def paths(self) -> Sequence[PathInfo]:
        return (
            PathInfo("scalar"),
            PathInfo("wide", lanes=LANES, remainder="scalar"),
            PathInfo("absent", lanes=64, unsupported="a test double for hardware no machine has"),
        )

    def run(self, stream: Stream, force: str | None = None) -> Observation:
        path = force or "wide"
        if path == "absent":
            raise UnsupportedPath(path)
        work: list[dict[str, int]] = []
        starts: list[int] = []
        base = 0
        last = self._leaked  # the key before the next partition
        for partition in stream.partitions:
            rows, first, final = self._partition(partition, stream.keys, path, base, starts, work)
            if not rows:
                if "empty_partition_drops_state" in self.faults:
                    last = None
                continue
            # The partition called its first row a start; the row before it decides.
            if last is not None and "partition_reset" not in self.faults and not self._differs(last, first):
                starts.remove(base)
            base += rows
            last = final
        if "execution_state_kept" in self.faults:
            self._leaked = last
        return self._forms(starts, base, path, work)

    def _forms(self, starts: list[int], rows: int, path: str, work: list[dict[str, int]]) -> Observation:
        starts = sorted(starts)
        bitmap = bytearray((rows + 7) // 8)
        for start in starts:
            if start < rows:
                bitmap[start >> 3] |= 1 << (start & 7)
        ends = [*starts[1:], rows]
        if "last_run_dropped" in self.faults:
            ends = ends[:-1]
        return Observation(
            bitmap=bytes(bitmap),
            offsets=starts,
            lengths=[end - start for start, end in zip(starts, ends)],
            count=len(starts),
            path=path,
            work=work,
        )

    def _partition(self, batches, keys, path, base, starts, work):
        """Find one partition's starts, its first row always among them. Returns
        its row count and its first and last keys."""
        rows = 0
        first = last = None
        seen: set = set()
        for batch in batches:
            count = batch.num_rows
            work.append({"scalar": 0, "wide": 0})
            if not count:
                if "empty_batch_drops_state" in self.faults:
                    last = None
                continue
            names = batch.schema.names if "all_columns" in self.faults else keys
            beyond = LANES if "padding_leak" in self.faults and path == "wide" else 0
            columns = [_words(batch.column(name), self.faults, beyond) for name in names]
            head = tuple(column[0] for column in columns)
            if first is None:
                first = head
            at_seam = last is None or "batch_reset" in self.faults or self._differs(last, head)
            if last is not None and "batch_seam_joined" in self.faults:
                at_seam = False
            if at_seam:
                starts.append(base + rows)
            loop = self._scalar if path == "scalar" else self._wide
            found = loop(columns, count, work[-1])
            if "global_groups" in self.faults:
                if at_seam:
                    starts.pop()
                found = []
                for i in range(count):
                    key = tuple(column[i] for column in columns)
                    if key not in seen:
                        seen.add(key)
                        found.append(i)
            starts.extend(base + rows + i for i in found)
            last = tuple(column[count - 1] for column in columns)
            rows += count
        return rows, first, last

    def _scalar(self, columns, count, work) -> list[int]:
        found = []
        previous = tuple(column[0] for column in columns)
        for i in range(1, count):
            current = tuple(column[i] for column in columns)
            if self._differs(previous, current):
                found.append(i)
            previous = current
            work["scalar"] += 1
        return found

    def _wide(self, columns, count, work) -> list[int]:
        """Rows 1..count in steps of ``LANES``, one mask bit per lane. The last
        step runs past the batch, and the tail mask cuts those lanes off."""
        found = []
        for at in range(1, count, LANES):
            left = count - at
            mask = -1 if "composite_and" in self.faults else 0
            for column in self._compared(columns):
                bits = 0
                for lane in range(LANES):
                    row = at + lane
                    if row < len(column) and self._word_differs(column[row - 1], column[row]):
                        bits |= 1 << lane
                mask = mask & bits if "composite_and" in self.faults else mask | bits
            if left < LANES and "padding_leak" not in self.faults:
                mask &= (1 << left) - 1
            if left < LANES and "tail_skipped" in self.faults:
                mask = 0
            if "last_lane_skipped" in self.faults:
                mask &= ~(1 << (LANES - 1))
            if "first_lane_skipped" in self.faults and at > 1:
                mask &= ~1
            found.extend(at + lane for lane in range(LANES) if mask >> lane & 1)
            work["wide"] += min(left, LANES)
        return found

    def _compared(self, columns):
        if "first_key_only" in self.faults:
            return columns[:1]
        if "last_key_only" in self.faults:
            return columns[-1:]
        return columns

    def _differs(self, left: tuple, right: tuple) -> bool:
        pairs = zip(self._compared(left), self._compared(right))
        combine = all if "composite_and" in self.faults else any
        return combine(self._word_differs(a, b) for a, b in pairs)

    def _word_differs(self, left, right) -> bool:
        if left is None and right is None:
            return "null_unequal" in self.faults
        if left == NAN and right == NAN:
            return "nan_unequal" in self.faults
        if "ascents_only" in self.faults:
            if left is None or right is None:
                return right is None and left is not None
            return right == NAN or (left != NAN and left < right)
        return left != right


def _words(array: pa.Array, faults: frozenset[str], beyond: int = 0) -> list:
    """One comparable word per row, decoded from ``array``'s buffers; ``None`` is NULL.

    ``beyond`` asks for that many slots past the array's end, which a vector load
    reads too, zeros where the buffer ends."""
    if pa.types.is_dictionary(array.type):
        indices = _words(array.indices, faults - {"int_as_float"}, beyond)
        if "dictionary_indices" in faults:
            return indices
        entries = _words(array.dictionary, faults)
        return [
            entries[index] if isinstance(index, int) and index < len(entries) else index for index in indices
        ]
    buffers = array.buffers()
    offset = 0 if "value_offset_ignored" in faults else array.offset
    validity_offset = 0 if "validity_offset_ignored" in faults else array.offset
    count = len(array) + beyond
    validity = buffers[0]
    raw = _raw(array, buffers, offset, count, faults)
    if validity is None or "null_ignored" in faults:
        return raw
    bits = memoryview(validity)
    for i in range(count):
        at = validity_offset + i
        if at >> 3 < len(bits) and not bits[at >> 3] >> (at & 7) & 1:
            raw[i] = ("null", raw[i]) if "null_payload_compared" in faults else None
    return raw


def _raw(array: pa.Array, buffers, offset: int, count: int, faults: frozenset[str]) -> list:
    type = array.type
    data = memoryview(buffers[1]) if buffers[1] is not None else memoryview(b"")
    if pa.types.is_boolean(type):
        return [
            data[at >> 3] >> (at & 7) & 1 if at >> 3 < len(data) else 0 for at in range(offset, offset + count)
        ]
    if pa.types.is_string(type) or type == pa.string_view():
        decode = _text if pa.types.is_string(type) else _view
        words = [decode(data, buffers, at) for at in range(offset, offset + count)]
        return [word[:12] for word in words] if "string_prefix" in faults else words
    width = type.byte_width
    signed = not (pa.types.is_floating(type) or pa.types.is_unsigned_integer(type))
    words = [
        int.from_bytes(data[at * width : (at + 1) * width], "little", signed=signed)
        for at in range(offset, offset + count)
    ]
    if pa.types.is_floating(type):
        return [_float_word(word, width, faults) for word in words]
    if type == pa.timestamp("ns") and "timestamp_microseconds" in faults:
        return [word // 1000 for word in words]
    if pa.types.is_decimal(type) and "decimal_low_half" in faults:
        return [word & (1 << 64) - 1 for word in words]
    if pa.types.is_integer(type) and "int_as_float" in faults:
        return [float(word) for word in words]
    return words


def _text(data, buffers, at: int) -> bytes:
    if (at + 2) * 4 > len(data):
        return b""
    start = int.from_bytes(data[at * 4 : at * 4 + 4], "little")
    end = int.from_bytes(data[at * 4 + 4 : at * 4 + 8], "little")
    return bytes(memoryview(buffers[2])[start:end]) if end > start else b""


def _view(data, buffers, at: int) -> bytes:
    view = data[at * 16 : (at + 1) * 16]
    size = int.from_bytes(view[:4], "little")
    if size <= 12:
        return bytes(view[4 : 4 + size])
    buffer = int.from_bytes(view[8:12], "little")
    start = int.from_bytes(view[12:16], "little")
    return bytes(memoryview(buffers[2 + buffer])[start : start + size])


def _float_word(bits: int, width: int, faults: frozenset[str]):
    """The float's bits, with every NaN as ``NAN`` and both zeros as one, ordered as floats are."""
    sign = 1 << (8 * width - 1)
    infinity = 0x7FF0000000000000 if width == 8 else 0x7F800000
    magnitude = bits & ~sign
    if magnitude > infinity:
        if "nan_bits" in faults:
            return ("nan", bits)
        if "nan_sign" in faults and bits & sign:
            return ("nan", "negative")
        return NAN
    if magnitude == 0 and "zero_bits" in faults:
        return ("zero", bits)
    return -magnitude if bits & sign else magnitude


class FakePathKernel(DoubleKernel):
    """A correct kernel that is dishonest about forced paths, in the way ``lie`` names.

    ``one_step_batches`` dispatches to ``wide`` as asked, and ``wide`` itself hands
    every batch of exactly one whole step to ``scalar``, whose loop counts it."""

    def __init__(self, lie: str):
        super().__init__()
        self.lie = lie
        self.name = f"fake:{lie}"

    def run(self, stream: Stream, force: str | None = None) -> Observation:
        if self.lie == "runs_unsupported" and force == "absent":
            force = "scalar"
        if force != "wide" or self.lie == "one_step_batches":
            return super().run(stream, force)
        true = super().run(stream, "scalar")
        path, work = {
            "silent_fallback": ("scalar", true.work),
            "echoed_name": ("wide", true.work),
            "no_evidence": ("wide", ()),
            "partial_evidence": ("wide", [{"wide": 1} for _ in stream.batches]),
        }[self.lie]
        return Observation(true.bitmap, true.offsets, true.lengths, true.count, path, work)

    def _wide(self, columns, count, work) -> list[int]:
        if self.lie == "one_step_batches" and count - 1 == LANES:
            return self._scalar(columns, count, work)
        return super()._wide(columns, count, work)
