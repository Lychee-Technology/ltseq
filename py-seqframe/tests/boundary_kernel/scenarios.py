"""Inputs of the suite: the shared examples, and generated ones with replay (#597).

A ``Scenario`` is the whole input as text: key types, one token per value, the
batches and partitions, and how each array is sliced. ``to_json`` is what a
failing property test prints, and ``SEQFRAME_BOUNDARY_REPLAY`` runs it again.
"""

from __future__ import annotations

import json
import random
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from functools import cache
from itertools import groupby
from pathlib import Path

import pyarrow as pa

from . import values
from .adapter import Stream
from .reference import Row, SortKey

EXAMPLES = Path(__file__).resolve().parents[1] / "fixtures" / "ordered_boundary.txt"

Layout = tuple[tuple[int, ...], ...]
"""Rows per batch, for each partition."""


@dataclass(frozen=True)
class Scenario:
    kinds: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    """The key tokens of each row, one per kind."""
    layout: Layout
    lead: int = 0
    """Slots before a batch's first array element; batch *i* gets ``lead * (i + 1) % 67``."""
    trail: int = 0
    """Slots after its last one."""

    def __post_init__(self):
        if sum(map(sum, self.layout)) != len(self.rows):
            raise ValueError(f"layout {self.layout} does not hold {len(self.rows)} rows")

    def logical(self) -> list[Row]:
        return [
            tuple(values.parse(values.KINDS[kind], token).logical for kind, token in zip(self.kinds, row))
            for row in self.rows
        ]

    def stream(self) -> Stream:
        """The rows as Arrow batches. Column ``row``, first and never a key, changes on every row."""
        names = tuple(f"k{i}" for i in range(len(self.kinds)))
        kinds = [values.KINDS[kind] for kind in self.kinds]
        schema = pa.schema([("row", pa.int64()), *((name, kind.type) for name, kind in zip(names, kinds))])
        at = batch_index = 0
        partitions = []
        for sizes in self.layout:
            batches = []
            for size in sizes:
                rows = self.rows[at : at + size]
                lead = self.lead * (batch_index + 1) % 67
                columns = [pa.array(range(at, at + size), pa.int64())]
                for i, kind in enumerate(kinds):
                    column = [values.parse(kind, row[i]) for row in rows]
                    columns.append(
                        values.array(kind, column, lead=lead, trail=self.trail, rotation=batch_index)
                    )
                batches.append(pa.RecordBatch.from_arrays(columns, schema=schema))
                at += size
                batch_index += 1
            partitions.append(tuple(batches))
        return Stream(names, tuple(partitions))

    def to_json(self) -> str:
        return json.dumps(
            {
                "kinds": self.kinds,
                "rows": self.rows,
                "layout": self.layout,
                "lead": self.lead,
                "trail": self.trail,
            }
        )

    @staticmethod
    def from_json(text: str) -> Scenario:
        data = json.loads(text)
        return Scenario(
            kinds=tuple(data["kinds"]),
            rows=tuple(tuple(row) for row in data["rows"]),
            layout=tuple(tuple(sizes) for sizes in data["layout"]),
            lead=data["lead"],
            trail=data["trail"],
        )


# The shared examples.


@dataclass(frozen=True)
class Example:
    """One case of ``fixtures/ordered_boundary.txt``, with its hand-written answers."""

    name: str
    why: str
    kinds: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    starts: tuple[int, ...]
    groups: tuple[tuple[int, ...], ...] | None
    """``None`` where every run is a whole group."""
    sort: tuple[SortKey, ...] | None
    violations: tuple[int, ...] | None
    group_by: tuple[int, ...]
    contiguous: bool | None

    def scenario(self, layout: Layout | None = None, lead: int = 0, trail: int = 0) -> Scenario:
        """The columns a boundary is looked for in, as one batch or in ``layout``."""
        return Scenario(
            tuple(self.kinds[column] for column in self.group_by),
            tuple(tuple(row[column] for column in self.group_by) for row in self.rows),
            ((len(self.rows),),) if layout is None else layout,
            lead,
            trail,
        )

    def all_columns(self) -> list[Row]:
        """Every key column's logical values, for the declared sort."""
        return Scenario(self.kinds, self.rows, ((len(self.rows),),)).logical()


@cache
def examples() -> dict[str, Example]:
    """The cases of the fixture file by name."""
    found: dict[str, Example] = {}
    block: list[list[str]] = []
    for line in [*EXAMPLES.read_text(encoding="utf-8").splitlines(), ""]:
        if line.startswith("#"):
            continue
        if line.strip():
            block.append(line.split())
        elif block:
            example = _example(block)
            if example.name in found:
                raise ValueError(f"two cases named {example.name}")
            found[example.name] = example
            block = []
    return found


def _example(block: list[list[str]]) -> Example:
    keys, groups = [], []
    fields: dict[str, list[str]] = {}
    for word, *rest in block:
        if word == "key":
            keys.append(rest)
        elif word == "group":
            groups.append(tuple(map(int, rest)))
        elif word in fields or word not in ("case", "why", "starts", "sort", "violations", "groupby", "contiguous"):
            raise ValueError(f"unexpected line {word!r} in case {block[0]}")
        else:
            fields[word] = rest
    columns = [tokens for _, *tokens in keys]
    sort = None
    if "sort" in fields:
        sort = tuple(
            SortKey(i, descending=word.startswith("desc"), nulls_last=not word.endswith(":first"))
            for i, word in enumerate(fields["sort"])
        )
    return Example(
        name=fields["case"][0],
        why=" ".join(fields["why"]),
        kinds=tuple(kind for kind, *_ in keys),
        rows=tuple(zip(*columns, strict=True)),
        starts=tuple(map(int, fields["starts"])),
        groups=tuple(groups) or None,
        sort=sort,
        violations=tuple(map(int, fields["violations"])) if "violations" in fields else None,
        group_by=tuple(map(int, fields["groupby"])) if "groupby" in fields else tuple(range(len(keys))),
        contiguous=fields["contiguous"] == ["yes"] if "contiguous" in fields else None,
    )


# Layouts.


def cuts(rows: int) -> Iterator[tuple[int, ...]]:
    """Every way to cut ``rows`` rows into nonempty batches: 2**(rows - 1) of them."""
    if rows == 0:
        yield ()
        return
    for pattern in range(1 << (rows - 1)):
        sizes, start = [], 0
        for row in range(1, rows):
            if pattern >> (row - 1) & 1:
                sizes.append(row - start)
                start = row
        yield (*sizes, rows - start)


def seams(rows: int) -> list[Layout]:
    """Layouts that put ``rows`` rows across batches and partitions, with empty ones between."""
    half = rows // 2
    single = (1,) * rows
    return [
        ((rows,),),
        (single,),
        tuple((1,) for _ in range(rows)),
        ((0, half, 0, 0, rows - half, 0),),
        ((), (half, 0), (0,), (), (0, rows - half), ()),
        (tuple(size for one in single for size in (0, one)),),
    ]


# Generated scenarios.


def generate(seed: str) -> Scenario:
    """The scenario of ``seed``, the same one in every process."""
    rng = random.Random(seed)
    size = rng.choices(("small", "medium", "large"), (80, 18, 2))[0]
    rows = {"small": rng.randint(0, 12), "medium": rng.randint(13, 200), "large": rng.randint(201, 3000)}[size]
    kinds = tuple(rng.choice(list(values.KINDS)) for _ in range(rng.choices((1, 2, 3), (5, 3, 2))[0]))
    columns = [_column(rng, kind, rows) for kind in kinds]
    return Scenario(
        kinds,
        tuple(zip(*columns)),
        _layout(rng, rows),
        lead=rng.choice((0, 0, 1, 3, 7, 8, 9, 63, 65)),
        trail=rng.choice((0, 1, 9)),
    )


def _column(rng: random.Random, kind: str, rows: int) -> list[str]:
    # Few distinct tokens and geometric run lengths, so equal neighbours, which a
    # wrong comparison splits, are as frequent as different ones.
    palette = values.KINDS[kind].palette
    tokens = rng.sample(palette, rng.randint(1, min(5, len(palette))))
    stay = rng.choice((0.0, 0.5, 0.9, 0.99))
    column: list[str] = []
    while len(column) < rows:
        column.append(column[-1] if column and rng.random() < stay else rng.choice(tokens))
    return column


def _layout(rng: random.Random, rows: int) -> Layout:
    typical = rng.choice((1, 2, 7, 8, 9, 64, 1000))
    partitions: list[tuple[int, ...]] = []
    batches: list[int] = []
    left = rows
    while left:
        if rng.random() < 0.2:
            batches.append(0)
        size = min(left, rng.randint(1, 2 * typical))
        batches.append(size)
        left -= size
        if rng.random() < 0.2:
            partitions.append(tuple(batches))
            batches = []
            if rng.random() < 0.3:
                partitions.append(())
    return (*partitions, (*batches, 0) if rng.random() < 0.2 else tuple(batches))


def minimize(scenario: Scenario, fails: Callable[[Scenario], bool]) -> Scenario:
    """A smaller scenario that still ``fails``, at which no single simplification does."""
    if not fails(scenario):
        raise ValueError("the scenario to minimize does not fail")
    while True:
        for candidate in simpler(scenario):
            if fails(candidate):
                scenario = candidate
                break
        else:
            return scenario


def simpler(scenario: Scenario) -> Iterator[Scenario]:
    """Scenarios one step simpler, the largest steps first."""
    rows = len(scenario.rows)
    # Fewer rows: each batch keeps the ones that are left.
    chunk = rows
    while chunk:
        for start in range(0, rows, chunk):
            yield _without(scenario, start, start + chunk)
        chunk //= 2
    if len(scenario.kinds) > 1:
        for drop in range(len(scenario.kinds)):
            yield replace(scenario, kinds=_drop(scenario.kinds, drop), rows=tuple(_drop(r, drop) for r in scenario.rows))
    # A simpler layout: one partition less, one batch less.
    layout = scenario.layout
    for i in range(len(layout) - 1):
        yield replace(scenario, layout=(*layout[:i], layout[i] + layout[i + 1], *layout[i + 2 :]))
    for p, sizes in enumerate(layout):
        for i in range(len(sizes) - 1):
            merged = (*sizes[:i], sizes[i] + sizes[i + 1], *sizes[i + 2 :])
            yield replace(scenario, layout=(*layout[:p], merged, *layout[p + 1 :]))
        if sizes == (0,):
            yield replace(scenario, layout=(*layout[:p], (), *layout[p + 1 :]))
    for name in ("lead", "trail"):
        now = getattr(scenario, name)
        for less in {0, now // 2, now - 1} if now else ():
            yield replace(scenario, **{name: less})
    # Simpler values: a run's token at a time, by one from earlier in the palette.
    for column, kind in enumerate(scenario.kinds):
        palette = values.KINDS[kind].palette
        at = 0
        for token, run in groupby(row[column] for row in scenario.rows):
            end = at + len(list(run))
            for token_before in palette[: palette.index(token) if token in palette else len(palette)]:
                changed = [
                    (*row[:column], token_before, *row[column + 1 :]) if at <= i < end else row
                    for i, row in enumerate(scenario.rows)
                ]
                yield replace(scenario, rows=tuple(changed))
            at = end


def _drop(items: Sequence[str], index: int) -> tuple[str, ...]:
    return (*items[:index], *items[index + 1 :])


def _without(scenario: Scenario, start: int, end: int) -> Scenario:
    """The scenario without rows ``start`` to ``end``; a batch that loses every row stays, empty."""
    at = 0
    layout = []
    for sizes in scenario.layout:
        kept = []
        for size in sizes:
            gone = max(0, min(end, at + size) - max(start, at))
            kept.append(size - gone)
            at += size
        layout.append(tuple(kept))
    return replace(scenario, rows=scenario.rows[:start] + scenario.rows[end:], layout=tuple(layout))


WIDTHS = tuple(sorted({width + by for width in (2, 4, 8, 16, 32, 64, 128) for by in (-1, 0, 1)}))
"""Batch lengths one below, at and above every vector and word width in rows."""
