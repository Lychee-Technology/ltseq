"""bench_fold compares only runs of the same size, and measures the chunks it
names (#552)."""

from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path


def load_bench_fold():
    path = Path(__file__).resolve().parents[2] / "benchmarks" / "bench_fold.py"
    spec = importlib.util.spec_from_file_location("seqframe_bench_fold", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


bench_fold = load_bench_fold()


def record(workload, rows, time_s):
    return {"workload": workload, "arm": "fold", "rows": rows, "time_s": time_s, "peak_mb": 1.0}


def test_compares_the_same_row_count(capsys):
    before = [record("wide", 5_000_000, 10.0), record("wide", 1_000_000, 4.0)]
    bench_fold.print_comparison(before, [record("wide", 1_000_000, 2.0)])
    out = capsys.readouterr().out
    assert "| wide | fold | 1,000,000 | 4000.000 | 2000.000 | 0.50 |" in out
    assert "not compared" not in out


def test_names_what_it_cannot_compare(capsys):
    after = [record("wide", 1_000_000, 2.0), record("narrow", 1_000_000, 1.0)]
    bench_fold.print_comparison([record("wide", 5_000_000, 10.0)], after)
    out = capsys.readouterr().out
    assert "| wide |" not in out
    assert "not compared: wide/fold at 1,000,000 rows (the saved run has 5,000,000 rows)" in out
    assert "not compared: narrow/fold at 1,000,000 rows (not in the saved run)" in out


def test_fragmented_workload_converts_the_fragments():
    """Through SeqFrame's engine the chunks would arrive joined."""
    args = argparse.Namespace(
        arm="fold", workload="fragmented_conversion", rows=700, repeat=1, batch_rows=None, measure="rss"
    )
    assert bench_fold.run_worker(args)["chunks"] == 100
