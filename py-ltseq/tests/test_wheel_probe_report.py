"""tools/wheel_probe_report.py: one probe run's two layouts compared from the same start (#440).

The jobs are made up, as the API lists them, with times chosen so that each
figure can be checked by hand. The probe workflow they stand for is checked
against these names in test_ci_wheel.py.
"""

from __future__ import annotations

import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("wheel_probe_report", REPO_ROOT / "tools" / "wheel_probe_report.py")
assert spec is not None and spec.loader is not None
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)

T0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
SHA = "a" * 40


def at(s: float | None) -> str | None:
    return None if s is None else (T0 + timedelta(seconds=s)).strftime("%Y-%m-%dT%H:%M:%SZ")


def job(name: str, created: float, started: float, completed: float, steps: dict[str, tuple[float, float]] | None = None, conclusion: str = "success", **extra) -> dict:
    return {
        "name": name,
        "run_id": 7,
        "run_attempt": 1,
        "head_sha": SHA,
        "status": "completed",
        "conclusion": conclusion,
        "created_at": at(created),
        "started_at": at(started),
        "completed_at": at(completed),
        "steps": [{"name": n, "conclusion": "success", "started_at": at(a), "completed_at": at(b)} for n, (a, b) in (steps or {}).items()],
        **extra,
    }


def suite_run() -> list[dict]:
    """A run with `suite` set. Built here: the suite job ends at 3000 s, the
    memory job at 900 s. Reuse: the wheel is built by 600 s, the suite from
    it ends at 2400 s, the Rust steps at 1800 s, the memory harness at 1000 s."""
    return [
        job("build-wheel", 0, 10, 600, {"Build the wheel and record it": (300, 420), "Upload the wheel": (420, 590)}),
        job("memory-harness-built-here", 0, 15, 900, {"Build Rust extension": (200, 500)}),
        job("suite-built-here", 0, 12, 3000, {"Build Rust extension": (1300, 1600)}),
        job("rust-checks", 0, 11, 1800),
        job("from-wheel (memory)", 600, 640, 1000, {"Download the wheel": (700, 760)}),
        job("from-wheel (suite)", 600, 650, 2400, {"Download the wheel": (710, 780)}),
    ]


def test_both_layouts_are_timed_from_the_same_start():
    out = report.compare(suite_run())
    both = out["scopes"]["both"]
    assert both["compared"]
    # Today: the suite job's end. Reuse: the later of the suite from the wheel and the Rust steps.
    assert both["built here"]["critical_path_s"] == 3000
    assert both["reuse"]["critical_path_s"] == 2400
    assert both["saved_critical_path_s"] == 600
    assert both["memory_ends_first"] is True
    # Runner time: (2988 + 885) against (590 + 1789 + 1750 + 360), build-wheel once.
    assert both["built here"]["runner_s"] == 2988 + 885
    assert both["reuse"]["runner_s"] == 590 + 1789 + 1750 + 360
    assert both["built here"]["billed_minutes"] == 50 + 15
    assert both["reuse"]["billed_minutes"] == 10 + 30 + 30 + 6


def test_each_scope_counts_the_producer_once():
    scopes = report.compare(suite_run())["scopes"]
    assert scopes["memory harness"]["built here"]["critical_path_s"] == 900
    assert scopes["memory harness"]["reuse"]["critical_path_s"] == 1000
    assert scopes["memory harness"]["reuse"]["runner_s"] == 590 + 360
    assert scopes["suite"]["reuse"]["jobs"] == ["build-wheel", "from-wheel (suite)", "rust-checks"]
    assert scopes["suite"]["reuse"]["critical_path_s"] == 2400


def test_transfer_is_the_upload_and_the_download_and_the_wait_is_reported():
    transfer = report.compare(suite_run())["transfer"]
    assert transfer["from-wheel (memory)"] == {"upload_s": 170, "download_s": 60, "transfer_s": 230, "wait_s": 40}
    assert transfer["from-wheel (suite)"]["transfer_s"] == 170 + 70


def test_the_build_steps_of_each_layout_are_reported():
    assert report.compare(suite_run())["build_steps_s"] == {"build-wheel": 120, "suite-built-here": 300, "memory-harness-built-here": 300}


def test_a_queued_job_counts_on_the_critical_path():
    # A built-here job that waited 500 s for a runner ends later; the wait is
    # part of its critical path, as it would be in ci.yml.
    jobs = suite_run()
    jobs[2] = job("suite-built-here", 0, 512, 3500)
    assert report.compare(jobs)["scopes"]["suite"]["built here"]["critical_path_s"] == 3500


def test_a_run_without_the_suite_compares_the_memory_harness_only():
    jobs = [j for j in suite_run() if j["name"] in ("build-wheel", "memory-harness-built-here", "from-wheel (memory)")]
    jobs += [job("rust-checks", 0, None, None, conclusion="skipped"), job("suite-built-here", 0, None, None, conclusion="skipped")]  # type: ignore[arg-type]
    scopes = report.compare(jobs)["scopes"]
    assert scopes["memory harness"]["compared"]
    assert not scopes["suite"]["compared"] and not scopes["both"]["compared"]
    assert "rust-checks ended skipped" in scopes["suite"]["why"]
    assert "from-wheel (suite) is not in the run" in scopes["suite"]["why"]


def test_a_failed_job_compares_nothing_in_its_scopes():
    jobs = suite_run()
    jobs[5] = job("from-wheel (suite)", 600, 650, 1200, conclusion="failure")
    scopes = report.compare(jobs)["scopes"]
    assert scopes["memory harness"]["compared"]
    assert scopes["suite"] == {"compared": False, "why": ["from-wheel (suite) ended failure"]}


@pytest.mark.parametrize("key, value", [("head_sha", "b" * 40), ("run_attempt", 2), ("run_id", 8)])
def test_jobs_of_another_commit_attempt_or_run_are_refused(key, value):
    jobs = suite_run()
    jobs[0][key] = value
    with pytest.raises(report.Unusable, match=key):
        report.compare(jobs)


def test_a_job_carried_over_from_an_earlier_attempt_is_refused():
    jobs = suite_run()
    jobs[1] = job("memory-harness-built-here", 0, -3600, -3000)
    with pytest.raises(report.Unusable, match="carried over"):
        report.compare(jobs)


def test_the_command_reads_slurped_pages_and_prints_markdown(tmp_path, capsys):
    jobs = suite_run()
    path = tmp_path / "jobs.json"
    path.write_text(json.dumps([{"total_count": 6, "jobs": jobs[:3]}, {"total_count": 6, "jobs": jobs[3:]}]))
    assert report.main([str(path)]) == 0
    out = capsys.readouterr().out
    assert f"commit `{SHA}`" in out
    assert "| both | built here (suite-built-here, memory-harness-built-here) | 50 min 00 s |" in out
    assert "| both | reuse (build-wheel, from-wheel (suite), from-wheel (memory), rust-checks) | 40 min 00 s |" in out
    assert "| from-wheel (memory) | 2 min 50 s | 1 min 00 s | 3 min 50 s | 40 s |" in out
    assert report.main([str(path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["scopes"]["both"]["saved_critical_path_s"] == 600


def test_an_empty_listing_is_refused(tmp_path, capsys):
    path = tmp_path / "jobs.json"
    path.write_text(json.dumps({"total_count": 0, "jobs": []}))
    assert report.main([str(path)]) == 1
    assert "no jobs" in capsys.readouterr().err
