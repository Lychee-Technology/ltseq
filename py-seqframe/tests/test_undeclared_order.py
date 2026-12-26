"""What reads in table order return without a declared order (#563).

A table as its reader or constructor returns it declares no order, so a limit
may return any of its rows (docs/reference/limitations.md, "head, slice and
search_first without a declared order"). That is no defect; the same source
returning other rows than the first through `assume_sorted` or `sort` is a
declared-order regression (#325). Each test reads one source both ways:

- undeclared, a limit returns as many rows as asked for, each a row of the
  source, none twice, and only rows the filter keeps;
- declared, it returns exactly the first ones.

`search_pattern` and `search_pattern_count` match steps on consecutive rows,
which an undeclared order does not define, so both raise `SortRequiredError`
there (#573). With the order declared, their matches are asserted.

Which rows an undeclared read returns depends on the source, its size and the
partition count, and changes from one call to the next, so no test asserts
them. The limit test prints them: `pytest py-seqframe/tests/test_undeclared_order.py
-s` measures the installed package.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from seqframe import SeqFrame, SortRequiredError

from .layouts import CPUS

SMALL = 100
# More than 1 MiB in either format, from which DataFusion splits a file into
# byte ranges that several partitions read in parallel.
LARGE = 200_000
# The order in which a directory's files are created: filesystems list them by
# name, by creation, newest first or by hash, and only the first is date order.
CREATED = (2, 0, 3, 1)


def input_rows(n: int) -> pa.Table:
    """Dates 0 to n - 1 in order, and incompressible noise for the size."""
    return pa.table({"date": np.arange(n), "noise": np.random.default_rng(563).random(n)})


def parquet_directory(directory: Path) -> tuple[SeqFrame, int]:
    """Four files whose names follow the dates."""
    rows = input_rows(SMALL)
    for index in CREATED:
        pq.write_table(rows.slice(index * 25, 25), directory / f"part-{index}.parquet")
    return SeqFrame.read_parquet(str(directory)), SMALL


def parquet_row_groups(directory: Path) -> tuple[SeqFrame, int]:
    path = directory / "rows.parquet"
    pq.write_table(input_rows(SMALL), path, row_group_size=10)
    return SeqFrame.read_parquet(str(path)), SMALL


def large_parquet(directory: Path) -> tuple[SeqFrame, int]:
    path = directory / "rows.parquet"
    pq.write_table(input_rows(LARGE), path, row_group_size=LARGE // 20)
    assert path.stat().st_size > 1 << 20
    return SeqFrame.read_parquet(str(path)), LARGE


def csv_directory(directory: Path) -> tuple[SeqFrame, int]:
    rows = input_rows(SMALL)
    for index in CREATED:
        pacsv.write_csv(rows.slice(index * 25, 25), directory / f"part-{index}.csv")
    return SeqFrame.read_csv(str(directory)), SMALL


def large_csv(directory: Path) -> tuple[SeqFrame, int]:
    path = directory / "rows.csv"
    pacsv.write_csv(input_rows(LARGE), path)
    assert path.stat().st_size > 1 << 20
    return SeqFrame.read_csv(str(path)), LARGE


def arrow_batches(directory: Path) -> tuple[SeqFrame, int]:
    rows = input_rows(SMALL)
    return SeqFrame.from_arrow(pa.Table.from_batches(rows.to_batches(max_chunksize=10))), SMALL


def large_arrow(directory: Path) -> tuple[SeqFrame, int]:
    """One batch, whose slices a filter reads in parallel."""
    return SeqFrame.from_arrow(input_rows(LARGE)), LARGE


SOURCES: dict[str, Callable[[Path], tuple[SeqFrame, int]]] = {
    source.__name__: source
    for source in (
        parquet_directory,
        parquet_row_groups,
        large_parquet,
        csv_directory,
        large_csv,
        arrow_batches,
        large_arrow,
    )
}

# Each read: the rows asked for, the first date it may return, and the call.
# Only date 0 fails the filter, so it matches the first row group in part and
# the others in whole, where a scan can prune by the limit.
READS: dict[str, tuple[int, int, Callable[[SeqFrame], SeqFrame]]] = {
    "head": (3, 0, lambda t: t.head(3)),
    "slice": (3, 0, lambda t: t.slice(0, 3)),
    "filter_head": (3, 1, lambda t: t.filter(lambda r: r.date >= 1).head(3)),
    "filter_slice": (3, 1, lambda t: t.filter(lambda r: r.date >= 1).slice(0, 3)),
    "search_first": (1, 1, lambda t: t.search_first(lambda r: r.date >= 1)),
}


def dates(t: SeqFrame) -> list[int]:
    return t.to_arrow().column("date").to_pylist()


@pytest.mark.parametrize("partitions", [1, 2, 2 * CPUS], ids=["p1", "p2", "p2xcpu"])
@pytest.mark.parametrize("source", list(SOURCES))
def test_a_limit_with_and_without_a_declared_order(source, partitions, engine_config, tmp_path):
    engine_config(target_partitions=partitions)
    table, n = SOURCES[source](tmp_path)
    assert table.sort_keys is None
    for name, (count, start, read) in READS.items():
        first = list(range(start, start + count))

        got = dates(read(table))
        print(f"{source} p{partitions} {name}: {'first rows' if got == first else got}")
        assert len(got) == len(set(got)) == count, (name, got)
        assert all(start <= date < n for date in got), (name, got)

        assert dates(read(table.sort("date"))) == first, name
        assert dates(read(table.assume_sorted("date"))) == first, name

    noise = input_rows(n).column("noise").to_numpy()
    matches = int(((noise[:-1] < 0.5) & (noise[1:] >= 0.5)).sum())
    steps = (lambda r: r.noise < 0.5, lambda r: r.noise >= 0.5)
    for search in (table.search_pattern, table.search_pattern_count):
        with pytest.raises(SortRequiredError):
            search(*steps)
    for declared in (table.sort("date"), table.assume_sorted("date")):
        assert declared.search_pattern_count(*steps) == matches
        assert len(declared.search_pattern(*steps)) == matches


@pytest.mark.parametrize("source", ["parquet_directory", "csv_directory"])
def test_a_pattern_across_files_on_one_partition(source, engine_config, tmp_path):
    """One partition is no declared order: a limit on a Parquet directory can
    take other files than the first by name, and then rows of files that do not
    follow each other would be read as neighbours, so both methods refuse the
    table there too (#573). Each pattern is the last date of
    one file followed by the first date of the next; the limit ends inside the
    third file, so a declared order gives the first two and not the third."""
    engine_config(target_partitions=1)
    table, n = SOURCES[source](tmp_path)
    assert table.sort_keys is None

    def matches(t: SeqFrame) -> list[tuple[int, int]]:
        """What search_pattern_count and search_pattern find, per pattern."""
        limited, found = t.slice(0, 60), []
        for first in range(25, n, 25):
            steps = (lambda r: r.date == first - 1, lambda r: r.date == first)
            found.append((limited.search_pattern_count(*steps), len(limited.search_pattern(*steps))))
        return found

    for search in (table.slice(0, 60).search_pattern, table.slice(0, 60).search_pattern_count):
        with pytest.raises(SortRequiredError):
            search(lambda r: r.date == 24, lambda r: r.date == 25)
    for declared in (table.sort("date"), table.assume_sorted("date")):
        assert matches(declared) == [(1, 1), (1, 1), (0, 0)]
