"""What the boundary kernel must answer, from Python values alone (#597).

Rows are tuples of logical key values: ``None``, ``bool``, ``int``, ``float``,
``str``, ``bytes``; temporal values are ``int`` ticks and decimals unscaled
``int``. Nothing here sees an Arrow buffer, and nothing comes from SeqFrame, so a
defect the production code shares between its consumers is not shared here.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from functools import cached_property

Row = tuple


def canonical(value):
    """A hashable stand-in for ``value`` that is equal where contract §18 says
    two key values are: NULL with NULL, NaN with NaN, and ``-0.0`` with ``0.0``."""
    if value is None:
        return ("null",)
    if isinstance(value, float):
        if math.isnan(value):
            return ("nan",)
        return ("float", 0.0 if value == 0 else value)
    return (type(value).__name__, value)


@dataclass(frozen=True)
class Runs:
    """The runs of a stream of ``rows`` rows, as the row each one starts at."""

    rows: int
    starts: tuple[int, ...]

    @cached_property
    def lengths(self) -> tuple[int, ...]:
        return tuple(b - a for a, b in zip(self.starts, (*self.starts[1:], self.rows)))

    @cached_property
    def mask(self) -> tuple[bool, ...]:
        starts = set(self.starts)
        return tuple(row in starts for row in range(self.rows))

    @property
    def count(self) -> int:
        return len(self.starts)


def runs(rows: Sequence[Row]) -> Runs:
    """Row 0 starts a run, and so does every row whose key differs from the one before."""
    keys = [tuple(canonical(value) for value in row) for row in rows]
    starts = [i for i in range(len(keys)) if i == 0 or keys[i] != keys[i - 1]]
    return Runs(len(keys), tuple(starts))


def groups(rows: Sequence[Row]) -> list[tuple[int, ...]]:
    """The rows of each distinct key, in first-appearance order: global groups, not runs."""
    found: dict[tuple, list[int]] = {}
    for i, row in enumerate(rows):
        found.setdefault(tuple(canonical(value) for value in row), []).append(i)
    return [tuple(members) for members in found.values()]


@dataclass(frozen=True)
class SortKey:
    """One declared sort key over the key column at ``column``."""

    column: int
    descending: bool = False
    nulls_last: bool = True


def _after(left, right, key: SortKey) -> int:
    """1 when ``left`` sorts after ``right`` under contract §9.4, -1 before, 0 equal."""
    if canonical(left) == canonical(right):
        return 0
    if left is None or right is None:
        return 1 if (left is None) == key.nulls_last else -1
    if isinstance(left, float) and math.isnan(left):
        greater = True
    elif isinstance(right, float) and math.isnan(right):
        greater = False
    else:
        greater = left > right
    return 1 if greater != key.descending else -1


def violations(rows: Sequence[Row], sort: Sequence[SortKey]) -> tuple[int, ...]:
    """The later row of every adjacent pair that violates the declared order (§9.5)."""
    found = []
    for i in range(1, len(rows)):
        for key in sort:
            order = _after(rows[i - 1][key.column], rows[i][key.column], key)
            if order:
                if order > 0:
                    found.append(i)
                break
    return tuple(found)


def reported_violation(check: str, violating: Sequence[int]) -> int | None:
    """The row at which reading a whole in-memory table declared with
    ``assume_sorted(..., check=check)`` raises ``OrderViolationError`` (§9.5),
    ``None`` when nothing is raised. ``"none"`` checks nothing: the rows violate
    the order all the same, and what a consumer returns is then unspecified."""
    if check not in ("stats", "full", "none"):
        raise ValueError(f"unknown check mode {check!r}")
    return violating[0] if violating and check != "none" else None


def proves_contiguity(sort: Sequence[SortKey], group_by: Sequence[int]) -> bool:
    """Whether rows that satisfy ``sort`` hold every ``group_by`` key in one run.

    True when the grouped columns are, as a set, the leading sort keys: only then
    does the declaration rule out that a key comes back after another one."""
    wanted = set(group_by)
    return bool(wanted) and {key.column for key in sort[: len(wanted)]} == wanted
