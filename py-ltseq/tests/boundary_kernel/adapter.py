"""The interface between the suite and a boundary kernel (#597).

To connect a kernel (#557), write a class with ``name``, ``paths`` and ``run``
as ``Kernel`` describes and add it to ``test_kernels.KERNELS``. A kernel fills in
the result forms it produces; no form is required beyond one that has positions.

Forced paths follow contract §24.1 criterion 4: a test names the path, and the
run fails unless that path did the work. ``observe`` enforces it from two
independent statements of the kernel: which path its dispatcher chose, and how
many rows of each batch each path's own loop decided. A path name that is only
copied from the request therefore does not pass, and neither does a kernel that
falls back on some batches only: the counts are judged batch by batch, never as
a sum. A kernel must count rows inside the loop that handles them; a counter
bumped by the dispatcher proves nothing, and no test on this side of the
interface can tell.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

import pyarrow as pa

from .reference import Runs


@dataclass(frozen=True)
class Stream:
    """One logical stream: partitions in order, each a sequence of batches in order.

    Partitions and batches may be empty. ``keys`` names the key columns; a batch
    may hold others, which have no part in a boundary."""

    keys: tuple[str, ...]
    partitions: tuple[tuple[pa.RecordBatch, ...], ...]

    @property
    def batches(self) -> list[pa.RecordBatch]:
        return [batch for partition in self.partitions for batch in partition]

    @property
    def rows(self) -> int:
        return sum(batch.num_rows for batch in self.batches)


@dataclass(frozen=True)
class PathInfo:
    """One way a kernel can run."""

    name: str
    lanes: int = 1
    """Rows per step, counted from a batch's second row: the first is compared across
    the seam. A forced run may leave to ``remainder`` what whole steps leave over in
    each batch. A kernel that steps from the first row needs another rule for that."""
    remainder: str | None = None
    """The path that takes the rows a whole step does not cover, if another one does."""
    unsupported: str | None = None
    """Why this machine cannot run the path; ``None`` when it can."""


@dataclass(frozen=True)
class Observation:
    """What one run of a kernel returned. ``None`` marks a form it does not produce."""

    bitmap: bytes | None = None
    """One bit per row of the stream, least significant bit first, set at each
    start. Bits past the last row carry no meaning, as in an Arrow bitmap."""
    offsets: Sequence[int] | None = None
    """The global row of each start, ascending."""
    lengths: Sequence[int] | None = None
    count: int | None = None
    path: str | None = None
    """The path the dispatcher chose."""
    work: Sequence[Mapping[str, int]] = ()
    """For each batch of the stream in order, empty ones too: the rows after the
    batch's first that each path's own loop decided. Every such row is decided
    once. The first is left out, since comparing it across the seam is no step."""


class UnsupportedPath(Exception):
    """The forced path cannot run on this machine; the message says why."""


class BoundaryMismatch(AssertionError):
    """The kernel's answer is wrong."""


class PathEvidenceError(AssertionError):
    """A forced run was not done by the forced path, or does not show that it was."""


class Kernel(Protocol):
    @property
    def name(self) -> str: ...

    def paths(self) -> Sequence[PathInfo]:
        """Every path the kernel knows, with the ones this machine cannot run."""
        ...

    def run(self, stream: Stream, force: str | None = None) -> Observation:
        """One execution over ``stream``. ``force`` names a path, ``None`` lets the
        kernel choose. Raises ``UnsupportedPath`` for one the machine lacks."""
        ...


def observe(kernel: Kernel, stream: Stream, force: str | None = None) -> Observation:
    """Run ``kernel`` and, for a forced path, refuse a run that path did not do."""
    if force is None:
        return kernel.run(stream)
    known = {path.name: path for path in kernel.paths()}
    if force not in known:
        raise ValueError(f"{kernel.name} has no path {force!r}; it has {sorted(known)}")
    path = known[force]
    if path.unsupported is not None:
        try:
            kernel.run(stream, force)
        except UnsupportedPath as error:
            raise UnsupportedPath(f"{kernel.name}/{force}: {path.unsupported}") from error
        raise PathEvidenceError(f"{kernel.name} ran {force!r}, which it reports as unsupported: {path.unsupported}")
    result = kernel.run(stream, force)
    _require_evidence(kernel, path, stream, result)
    return result


def _require_evidence(kernel: Kernel, path: PathInfo, stream: Stream, result: Observation) -> None:
    def refuse(why: str):
        raise PathEvidenceError(
            f"{kernel.name} was forced to {path.name!r}: {why} "
            f"(chose {result.path!r}, work {_short([dict(work) for work in result.work])})"
        )

    if result.path != path.name:
        refuse("its dispatcher chose another path")
    batches = stream.batches
    if len(result.work) != len(batches):
        refuse(f"it reports the work of {len(result.work)} of {len(batches)} batches")
    # Batch by batch: in a sum, the tails of some batches would pay for a whole
    # step that another batch did not do on this path.
    for number, (batch, work) in enumerate(zip(batches, result.work)):
        rows = max(batch.num_rows - 1, 0)
        if sum(work.values()) != rows:
            refuse(f"batch {number}: its loops decided {sum(work.values())} of {rows} rows")
        others = {name: count for name, count in work.items() if name != path.name and count}
        if set(others) - {path.remainder}:
            refuse(f"batch {number}: a path that is not its remainder did part of the work")
        # Always less than one step, so no whole step fits in it.
        allowed = rows % path.lanes
        if sum(others.values()) > allowed:
            refuse(
                f"batch {number}: {sum(others.values())} rows went to {path.remainder!r}, "
                f"more than the {allowed} it may take"
            )


def verify(expected: Runs, result: Observation) -> tuple[str, ...]:
    """Compare every form the kernel returned with ``expected``; returns their names."""
    if result.bitmap is None and result.offsets is None and result.lengths is None:
        raise BoundaryMismatch("the kernel returned no form that says where a run starts")
    seen = []
    if result.bitmap is not None:
        _same("bitmap", set_bits(result.bitmap, expected.rows), expected.starts)
        seen.append("bitmap")
    if result.offsets is not None:
        _same("offsets", tuple(result.offsets), expected.starts)
        seen.append("offsets")
    if result.lengths is not None:
        _same("lengths", tuple(result.lengths), expected.lengths)
        seen.append("lengths")
    if result.count is not None:
        _same("count", result.count, expected.count)
        seen.append("count")
    return tuple(seen)


def set_bits(bitmap: bytes, rows: int) -> tuple[int, ...]:
    """The rows among the first ``rows`` whose bit is set."""
    if len(bitmap) * 8 < rows:
        raise BoundaryMismatch(f"bitmap of {len(bitmap)} bytes for {rows} rows")
    return tuple(i for i in range(rows) if bitmap[i >> 3] >> (i & 7) & 1)


def _same(form: str, actual, expected) -> None:
    if actual != expected:
        raise BoundaryMismatch(f"{form}: got {_short(actual)}, expected {_short(expected)}")


def _short(value) -> str:
    text = repr(value)
    return text if len(text) <= 300 else f"{text[:300]}... ({len(value)} items)"
