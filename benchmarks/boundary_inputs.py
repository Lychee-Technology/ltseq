#!/usr/bin/env python3
"""
Benchmark inputs for the ordered boundary kernel (issue #597, for #557 and #158).

Each input is a stream of Arrow batches with the starts of its runs, known from
how the rows were made and not from a kernel, so a benchmark can check the
answer it timed. Five shapes put the work in different places:

- ``uniform``: every run has 100 rows
- ``alternating``: every row starts a run
- ``skewed``: Pareto run lengths; most runs are short, most rows are in long ones
- ``nullable``: the uniform runs, every other one NULL, over slots of random values
- ``fragmented``: the uniform runs in batches of 0 to 16 rows

This only builds inputs; it times nothing. As a module:

    from boundary_inputs import SHAPES, build
    data = build("skewed", rows=10_000_000, key="int64")
    data.batches, data.starts

or as a Parquet file per shape, one row group per batch (``fragmented`` keeps
its rows and loses its empty batches):

    uv run --no-sync python benchmarks/boundary_inputs.py --rows 1000000 --out DIR
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

SHAPES = ("uniform", "alternating", "skewed", "nullable", "fragmented")
KEYS = ("int64", "float64", "timestamp_ns", "utf8", "dictionary")
SEED = 597
RUN = 100
BATCH = 8192
DISTINCT = 1000
"""Distinct keys; neighbouring runs always differ, and keys come back, so runs are not groups."""


@dataclass(frozen=True)
class BoundaryInput:
    shape: str
    batches: list[pa.RecordBatch]
    """Column ``k`` is the key and ``v`` an ``int64`` payload."""
    starts: np.ndarray
    """The global row of every run start, ascending."""
    schema: pa.Schema
    """The batches' schema, which an input without rows has too, though no batch."""

    @property
    def rows(self) -> int:
        return sum(batch.num_rows for batch in self.batches)


def build(shape: str, rows: int, key: str = "int64", seed: int = SEED) -> BoundaryInput:
    """The input of ``shape`` with ``rows`` rows; the same arguments give the same input."""
    if shape not in SHAPES:
        raise ValueError(f"unknown shape {shape!r}; expected one of {SHAPES}")
    if key not in KEYS:
        raise ValueError(f"unknown key {key!r}; expected one of {KEYS}")
    rng = np.random.default_rng([seed, SHAPES.index(shape)])
    starts = _starts(shape, rows, rng)
    lengths = np.diff(starts, append=rows)
    # A step of 1 to DISTINCT - 1 around a circle of DISTINCT keys never stays put.
    run_keys = np.cumsum(rng.integers(1, DISTINCT, len(starts))) % DISTINCT
    keys = np.repeat(run_keys, lengths)
    null = None
    if shape == "nullable":
        null = np.repeat(np.arange(len(starts)) % 2 == 1, lengths)
        keys = np.where(null, rng.integers(0, DISTINCT, rows), keys)
    column = _column(key, keys, null)
    table = pa.record_batch({"k": column, "v": pa.array(np.arange(rows, dtype=np.int64))})
    return BoundaryInput(shape, _cut(table, shape, rng), starts, table.schema)


def _starts(shape: str, rows: int, rng: np.random.Generator) -> np.ndarray:
    if shape == "alternating":
        return np.arange(rows, dtype=np.int64)
    if shape != "skewed":
        return np.arange(0, rows, RUN, dtype=np.int64)
    lengths = np.minimum(1 + (rng.pareto(1.1, rows) * 2), max(rows, 1)).astype(np.int64)
    starts = np.concatenate([[0], np.cumsum(lengths)])
    return starts[starts < rows]


def _column(key: str, keys: np.ndarray, null: np.ndarray | None) -> pa.Array:
    if key in ("utf8", "dictionary"):
        # 13 shared bytes: a string view's inline prefix does not tell them apart.
        names = pa.array([f"customer_key_{i:04d}" for i in range(DISTINCT)])
        encoded = pa.DictionaryArray.from_arrays(pa.array(keys.astype(np.int32), mask=null), names)
        return encoded if key == "dictionary" else encoded.dictionary_decode()
    if key == "float64":
        slots = keys.astype(np.float64)
    elif key == "timestamp_ns":
        # One nanosecond apart, so a microsecond comparison would merge runs.
        slots = keys + 1_704_067_200_000_000_000
    else:
        slots = keys
    type = {"int64": pa.int64(), "float64": pa.float64(), "timestamp_ns": pa.timestamp("ns")}[key]
    # From buffers: pa.array(mask=...) does not promise what a NULL slot holds.
    validity = None if null is None else pa.py_buffer(np.packbits(~null, bitorder="little"))
    return pa.Array.from_buffers(type, len(slots), [validity, pa.py_buffer(slots)])


def _cut(table: pa.RecordBatch, shape: str, rng: np.random.Generator) -> list[pa.RecordBatch]:
    rows = table.num_rows
    if shape != "fragmented":
        return [table.slice(at, BATCH) for at in range(0, rows, BATCH)]
    batches, at = [], 0
    while at < rows:
        size = int(rng.integers(0, 17))
        batches.append(table.slice(at, size))
        at += size
    return batches


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--key", choices=KEYS, default="int64")
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--out", type=Path, required=True, help="directory for one Parquet file per shape")
    args = parser.parse_args()
    if args.rows < 0:
        parser.error("--rows must not be negative")
    args.out.mkdir(parents=True, exist_ok=True)
    print("| shape | rows | batches | runs |")
    print("|---|---|---|---|")
    for shape in SHAPES:
        data = build(shape, args.rows, args.key, args.seed)
        with pq.ParquetWriter(args.out / f"boundary_{shape}_{args.key}.parquet", data.schema) as out:
            for batch in data.batches:
                if batch.num_rows:
                    out.write_batch(batch, row_group_size=batch.num_rows)
        print(f"| {shape} | {data.rows} | {len(data.batches)} | {len(data.starts)} |")


if __name__ == "__main__":
    main()
