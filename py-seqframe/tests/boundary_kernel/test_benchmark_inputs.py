"""``benchmarks/boundary_inputs.py`` makes the inputs it says, with the right starts (#597, #158)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from .adapter import Stream, observe, verify
from .doubles import DoubleKernel
from .reference import Runs, runs

pytest.importorskip("numpy", reason="needs numpy")  # the release suite runs without it

ROWS = 20_000


def load():
    path = Path(__file__).resolve().parents[3] / "benchmarks" / "boundary_inputs.py"
    spec = importlib.util.spec_from_file_location("seqframe_boundary_inputs", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


inputs = load()


@pytest.mark.parametrize("key", inputs.KEYS)
@pytest.mark.parametrize("shape", inputs.SHAPES)
def test_the_starts_are_the_references(shape, key):
    data = inputs.build(shape, ROWS, key)
    assert data.rows == ROWS
    table = pa.Table.from_batches(data.batches)
    column = table.column("k")
    if pa.types.is_timestamp(column.type):
        column = column.cast(pa.int64())
    expected = Runs(ROWS, tuple(data.starts.tolist()))
    assert runs([(value,) for value in column.to_pylist()]) == expected
    verify(expected, observe(DoubleKernel(), Stream(("k",), (tuple(data.batches),))))
    again = inputs.build(shape, ROWS, key)
    assert [b.num_rows for b in again.batches] == [b.num_rows for b in data.batches]
    assert pa.Table.from_batches(again.batches).equals(table)


def test_each_shape_is_what_it_is_named_for():
    built = {shape: inputs.build(shape, ROWS) for shape in inputs.SHAPES}
    lengths = {
        shape: Runs(ROWS, tuple(data.starts.tolist())).lengths for shape, data in built.items()
    }
    assert set(lengths["uniform"]) == {100}
    assert set(lengths["alternating"]) == {1}
    longest = sorted(lengths["skewed"], reverse=True)
    assert sum(longest[: len(longest) // 10]) > ROWS / 2, "a tenth of the runs holds most rows"
    assert sorted(longest)[len(longest) // 2] < 10
    nullable = pa.Table.from_batches(built["nullable"].batches).column("k")
    assert nullable.null_count == ROWS / 2
    raw = nullable.chunk(0)
    slots = pa.Array.from_buffers(pa.int64(), len(raw), [None, raw.buffers()[1]])
    assert len(slots.filter(raw.is_null()).unique()) > 100, "NULL slots hold arbitrary values"
    sizes = [batch.num_rows for batch in built["fragmented"].batches]
    assert max(sizes) <= 16 and 0 in sizes


@pytest.mark.parametrize("shape", inputs.SHAPES)
def test_an_empty_input_has_no_starts(shape):
    data = inputs.build(shape, 0)
    assert (data.rows, len(data.starts)) == (0, 0)


@pytest.mark.parametrize("rows", [0, 100])
@pytest.mark.parametrize("key", inputs.KEYS)
def test_the_command_writes_a_file_per_shape(key, rows, tmp_path, monkeypatch, capsys):
    out = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", ["boundary_inputs.py", "--rows", str(rows), "--key", key, "--out", str(out)])
    inputs.main()
    printed = capsys.readouterr().out
    assert len(list(out.iterdir())) == len(inputs.SHAPES)
    for shape in inputs.SHAPES:
        table = pq.read_table(out / f"boundary_{shape}_{key}.parquet")
        assert table.num_rows == rows
        assert table.schema.equals(inputs.build(shape, 10, key).batches[0].schema)
        assert f"| {shape} | {rows} |" in printed


def test_the_command_refuses_a_negative_row_count(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["boundary_inputs.py", "--rows", "-1", "--out", str(tmp_path / "out")])
    with pytest.raises(SystemExit) as exit:
        inputs.main()
    assert exit.value.code == 2
    assert "--rows must not be negative" in capsys.readouterr().err


def test_unknown_names_are_errors():
    with pytest.raises(ValueError, match="unknown shape"):
        inputs.build("flat", 10)
    with pytest.raises(ValueError, match="unknown key"):
        inputs.build("uniform", 10, "int63")
