"""Seams of files, row groups and execution partitions (#597, #274's layouts).

SeqFrame and pyarrow only store and return the rows here; the starts come from the
Python rows. The keys return as the reader gives them, string views and
per-row-group dictionaries included, so these are batches a kernel meets.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from .. import layouts
from .adapter import Stream, observe, verify
from .reference import runs
from .test_kernels import RUNS

ROWS = 60
# Runs that straddle each third, where a "many" layout cuts, and runs of one row.
NUMBER = [1] * 25 + [2, 1, 2] + [3] * 20 + [4] * (ROWS - 48)
TEXT = ["same_prefix_1"] * 10 + ["same_prefix_2"] * 35 + ["x", "y"] * 6 + ["z"] * (ROWS - 57)
NULLABLE = [None if i % 20 in (0, 1, 19) else i // 7 for i in range(ROWS)]
FLOAT = [float("nan") if i % 20 > 17 or i % 20 < 2 else [0.0, -0.0][i % 2] for i in range(ROWS)]


def rows_for(csv: bool) -> tuple[pa.Table, tuple[str, ...]]:
    # CSV keeps neither NULL nor NaN columns as they are (layouts.py).
    columns = {"i": list(range(ROWS)), "n": NUMBER, "s": TEXT}
    if not csv:
        columns |= {"m": NULLABLE, "f": FLOAT}
    return pa.table(columns), tuple(columns)[1:]


def assert_starts(rows: pa.Table, stream: Stream, make, force) -> None:
    assert stream.rows == ROWS
    expected = runs(list(zip(*(rows.column(key).to_pylist() for key in stream.keys))))
    assert 1 < expected.count < ROWS
    verify(expected, observe(make(), stream, force))


@pytest.mark.parametrize("make, force", RUNS)
def test_rows_read_through_the_engine(data_layout, engine_layout, request, make, force):
    rows, keys = rows_for(csv="csv" in request.node.callspec.params["data_layout"])
    batches = tuple(data_layout(rows).sort("i").to_arrow().to_batches())
    assert [i for batch in batches for i in batch.column("i").to_pylist()] == list(range(ROWS))
    for one in (*((key,) for key in keys), keys):
        assert_starts(rows, Stream(one, (batches,)), make, force)


@pytest.mark.parametrize("make, force", RUNS)
@pytest.mark.parametrize("batch_size", [1, 7, 1000])
def test_files_as_partitions_and_row_groups_as_batches(tmp_path, batch_size, make, force):
    rows, keys = rows_for(csv=False)
    layouts.write_parquet(rows, tmp_path / "in", files=3, row_groups=3)
    partitions = []
    for path in sorted((tmp_path / "in").iterdir()):
        with pq.ParquetFile(path, read_dictionary=["s"]) as file:
            assert file.num_row_groups == 3
            groups = range(file.num_row_groups)
            partitions.append(
                tuple(b for g in groups for b in file.iter_batches(batch_size=batch_size, row_groups=[g]))
            )
    stream = Stream(keys, tuple(partitions))
    assert pa.types.is_dictionary(stream.batches[0].column("s").type)
    dictionaries = {tuple(batch.column("s").dictionary.to_pylist()) for batch in stream.batches}
    assert len(dictionaries) > 1, "a row group has its own dictionary"
    for one in (*((key,) for key in keys), keys):
        assert_starts(rows, Stream(one, stream.partitions), make, force)
