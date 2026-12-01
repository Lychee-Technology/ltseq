"""The CI baseline collector's summaries, tools/ci_baseline.py (#434).

The collector reads GitHub, which tests cannot; everything it computes is
done by pure functions over the raw API records and logs, tested here on
hand-written ones.
"""

import importlib.util
import json
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

spec = importlib.util.spec_from_file_location("ci_baseline", REPO_ROOT / "tools" / "ci_baseline.py")
assert spec is not None and spec.loader is not None
cb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cb)


def test_percentile_interpolates_linearly():
    assert cb.percentile([], 50) is None
    assert cb.percentile([7], 95) == 7
    assert cb.percentile([4, 1, 3, 2], 50) == 2.5
    assert cb.percentile(range(1, 21), 95) == pytest.approx(19.05)
    assert cb.percentile([10, 20], 100) == 20


@pytest.mark.parametrize(
    "run, kind",
    [
        ({"event": "push", "head_branch": "main"}, "main"),
        ({"event": "push", "head_branch": "v0.1.0"}, "tag"),
        ({"event": "pull_request", "head_branch": "autoforge/434"}, "pr"),
        ({"event": "workflow_dispatch", "head_branch": "main"}, "dispatch"),
        ({"event": "schedule", "head_branch": "main"}, "schedule"),
    ],
)
def test_run_kind(run, kind):
    assert cb.run_kind(run) == kind


def test_matrix_shape_separates_old_and_new_matrices():
    old = [{"name": "build-and-test (3.13)"}, {"name": "build-and-test (3.14)"}, {"name": "memory-harness"}]
    new = old + [{"name": "macos (3.13)"}, {"name": "macos (3.14)"}]
    assert cb.matrix_shape(old) == "build-and-test×2 + memory-harness"
    assert cb.matrix_shape(new) == "build-and-test×2 + macos×2 + memory-harness"


def job(name, created, started, completed, conclusion="success", labels=("ubuntu-latest",), steps=()):
    return {
        "id": hash(name) & 0xFFFF,
        "name": name,
        "created_at": created,
        "started_at": started,
        "completed_at": completed,
        "conclusion": conclusion,
        "labels": list(labels),
        "steps": list(steps),
    }


def test_run_metrics_queue_execution_wall_feedback_and_minutes():
    run = {"id": 1, "event": "pull_request", "conclusion": "failure", "created_at": "2026-11-30T10:00:00Z", "head_sha": "a" * 40}
    jobs = [
        # Waited 30 s for a runner, ran 10 min 1 s: billed 11 minutes.
        job("build-and-test (3.13)", "2026-11-30T10:00:05Z", "2026-11-30T10:00:35Z", "2026-11-30T10:10:36Z"),
        # Failed after 4 minutes on macOS: the first useful feedback.
        job("macos (3.13)", "2026-11-30T10:00:05Z", "2026-11-30T10:01:00Z", "2026-11-30T10:05:00Z", "failure", ("macos-15",)),
        job("platform-skips (3.13)", "2026-11-30T10:10:40Z", None, "2026-11-30T10:10:40Z", "skipped"),
    ]
    m = cb.run_metrics(run, jobs)
    assert m["kind"] == "pr"
    assert m["shape"] == "build-and-test + macos + platform-skips"
    # The skipped job never started; the wall time ends with the last job that ran.
    assert m["wall_s"] == 636
    assert m["first_failure_s"] == 300
    assert m["first_feedback_s"] == 300
    assert m["runner_minutes"] == {"linux": 11, "macos": 4}
    queue = {j["name"]: j["queue_s"] for j in m["jobs"]}
    assert queue["build-and-test (3.13)"] == 30
    assert queue["platform-skips (3.13)"] is None


def test_first_feedback_of_a_green_run_is_its_wall_time():
    run = {"id": 2, "event": "push", "head_branch": "main", "conclusion": "success", "created_at": "2026-11-30T10:00:00Z"}
    jobs = [job("a", "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z", "2026-11-30T10:02:00Z"), job("b", "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z", "2026-11-30T10:07:00Z")]
    m = cb.run_metrics(run, jobs)
    assert m["first_failure_s"] is None
    assert m["first_feedback_s"] == m["wall_s"] == 420


def log(*lines):
    return "\n".join(f"2026-11-30T10:00:{i % 60:02d}.0000000Z {line}" for i, line in enumerate(lines))


def cache_step(key, *result):
    return [
        "##[group]Run actions/cache@v6",
        "with:",
        "  path: target",
        f"  key: {key}",
        "  restore-keys: Linux-ubuntu24-py3.13-cargo-",
        "##[endgroup]",
        *result,
    ]


def test_parse_job_log_reads_an_exact_cache_hit_compiles_and_pytest():
    text = log(
        *cache_step(
            "Linux-ubuntu24-py3.13-cargo-abc",
            "Cache Size: ~1500 MB (1572864000 B)",
            "Cache restored successfully",
            "Cache restored from key: Linux-ubuntu24-py3.13-cargo-abc",
        ),
        "##[group]Run cargo clippy --all-targets -- -D warnings",
        "    Checking ltseq_core v0.1.0 (/home/runner/work/ltseq/ltseq)",
        "    Finished `dev` profile [unoptimized + debuginfo] target(s) in 41.20s",
        "##[group]Run cargo test",
        "   Compiling pyo3-build-config v0.29.2",
        "   Compiling ltseq_core v0.1.0 (/home/runner/work/ltseq/ltseq)",
        "    Finished `test` profile [unoptimized + debuginfo] target(s) in 1m 32s",
        "##[group]Run uv run pytest py-ltseq/tests/ -v -rs --junitxml=pytest-results.xml",
        "========== 4012 passed, 31 skipped, 2 xfailed in 1503.27s (0:25:03) ==========",
        "Post job cleanup.",
        "Cache hit occurred on the primary key Linux-ubuntu24-py3.13-cargo-abc, not saving cache.",
    )
    parsed = cb.parse_job_log(text)
    assert parsed["cache"]["state"] == "exact"
    assert parsed["cache"]["restored_bytes"] == 1572864000
    assert parsed["cache"]["saved"] is False
    assert parsed["cache"]["saved_bytes"] is None
    cargo = {c["step"]: c for c in parsed["cargo"]}
    assert cargo["cargo clippy --all-targets -- -D warnings"]["checked"] == 1
    assert cargo["cargo test"]["compiled"] == 2
    assert cargo["cargo test"]["finished"] == [{"profile": "test", "took": "1m 32s"}]
    assert parsed["pytest"] == [
        {"step": "uv run pytest py-ltseq/tests/ -v -rs --junitxml=pytest-results.xml", "summary": "4012 passed, 31 skipped, 2 xfailed", "seconds": 1503.27}
    ]


def test_parse_job_log_reads_cold_and_partial_caches_and_what_was_saved():
    cold = cb.parse_job_log(
        log(
            *cache_step("Linux-ubuntu24-py3.13-cargo-new", "Cache not found for input keys: Linux-ubuntu24-py3.13-cargo-new, Linux-ubuntu24-py3.13-cargo-"),
            "Post job cleanup.",
            "Cache Size: ~2100 MB (2202009600 B)",
            "Cache saved successfully",
            "Cache saved with key: Linux-ubuntu24-py3.13-cargo-new",
        )
    )
    assert cold["cache"]["state"] == "cold"
    assert cold["cache"]["restored_bytes"] is None
    assert cold["cache"]["saved"] is True
    assert cold["cache"]["saved_bytes"] == 2202009600
    partial = cb.parse_job_log(
        log(*cache_step("Linux-ubuntu24-py3.13-cargo-new", "Cache Size: ~900 MB (943718400 B)", "Cache restored from key: Linux-ubuntu24-py3.13-cargo-old"))
    )
    assert partial["cache"]["state"] == "partial"
    assert partial["cache"]["restored_bytes"] == 943718400
    assert cb.parse_job_log(log("##[group]Run true"))["cache"]["state"] is None


def test_the_ci_metrics_line_decides_the_cache_state_and_gives_sizes():
    # ci.yml's last step prints it from actions/cache's cache-hit output.
    parsed = cb.parse_job_log(
        log(
            *cache_step("k", "Cache not found for input keys: k"),
            "##[group]Run rm -rf target/cargo-timings",
            "ci-metrics: cargo-cache=partial target_kib=2048 registry_kib=512 git_kib=0",
        )
    )
    assert parsed["cache"]["state"] == "partial"
    assert parsed["metrics"] == {"cargo-cache": "partial", "target_kib": "2048", "registry_kib": "512", "git_kib": "0"}


JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest" tests="5">
<testcase classname="py-ltseq.tests.test_a" name="test_fast" time="0.010"/>
<testcase classname="py-ltseq.tests.test_a.TestSlow" name="test_slow[2-7]" time="12.500"/>
<testcase classname="py-ltseq.tests.test_b" name="test_acl" time="0.001"><skipped type="pytest.skip" message="Linux POSIX ACLs">x</skipped></testcase>
<testcase classname="py-ltseq.tests.test_b" name="test_acl2" time="0.001"><skipped type="pytest.skip" message="Linux POSIX ACLs">x</skipped></testcase>
<testcase classname="py-ltseq.tests.test_b" name="test_known" time="0.300"><skipped type="pytest.xfail" message="#999 not yet">x</skipped></testcase>
<testcase classname="py-ltseq.tests.test_b" name="test_broken" time="1.000"><failure message="boom">x</failure></testcase>
</testsuite></testsuites>"""


def test_junit_summary_rebuilds_node_ids_and_groups_skip_and_xfail_reasons():
    s = cb.junit_summary(JUNIT, slowest=2)
    assert s["tests"] == 6
    assert s["counts"] == {"passed": 2, "skipped": 2, "xfail": 1, "failure": 1}
    assert s["total_s"] == pytest.approx(13.812)
    assert s["slowest"] == [
        {"node": "py-ltseq/tests/test_a.py::TestSlow::test_slow[2-7]", "seconds": 12.5},
        {"node": "py-ltseq/tests/test_b.py::test_broken", "seconds": 1.0},
    ]
    assert s["files"][0] == {"file": "py-ltseq/tests/test_a.py", "seconds": pytest.approx(12.51)}
    assert s["skips"] == [
        {"status": "skipped", "reason": "Linux POSIX ACLs", "count": 2, "nodes": ["py-ltseq/tests/test_b.py::test_acl", "py-ltseq/tests/test_b.py::test_acl2"]},
        {"status": "xfail", "reason": "#999 not yet", "count": 1, "nodes": ["py-ltseq/tests/test_b.py::test_known"]},
    ]


def test_node_id_maps_notebooks_and_keeps_a_class_name_it_cannot_map():
    assert cb.node_id("tutorials.cn.01_hello_sequence.ipynb", "run") == "tutorials/cn/01_hello_sequence.ipynb::run"
    assert cb.node_id("tutorials.test_notebook_check", "test_x") == "tutorials/test_notebook_check.py::test_x"
    assert cb.node_id("tutorials.en.case01", "notebook") == "tutorials.en.case01::notebook"


def write_collection(tmp_path: Path) -> Path:
    """A directory as `collect` writes it: two PR runs of one shape, one of another, and a cancelled one."""
    (tmp_path / "runs").mkdir()
    (tmp_path / "meta.json").write_text(json.dumps({"repo": "o/r", "collected_at": "2026-12-01T00:00:00+00:00", "runs_per_kind": 10, "logs": True, "junit": True}))

    def run(run_id, minutes, shape_jobs, conclusion="success"):
        r = {"id": run_id, "name": "CI", "event": "pull_request", "conclusion": conclusion, "created_at": "2026-11-30T10:00:00Z", "head_sha": f"{run_id:040d}"}
        jobs = []
        for i, name in enumerate(shape_jobs):
            j = job(name, "2026-11-30T10:00:00Z", "2026-11-30T10:00:20Z", f"2026-11-30T10:{minutes:02d}:20Z", steps=[{"name": "Run tests", "conclusion": "success", "started_at": "2026-11-30T10:01:00Z", "completed_at": f"2026-11-30T10:{minutes - 1:02d}:00Z"}])
            j["id"] = run_id * 10 + i
            jobs.append(j)
        (tmp_path / "runs" / f"{run_id}.json").write_text(json.dumps({"run": r, "jobs": jobs, "artifacts": {}}))
        return jobs

    jobs = run(1, 10, ["build-and-test (3.13)"])
    run(2, 20, ["build-and-test (3.13)"])
    run(3, 59, ["build-and-test (3.13)"], conclusion="cancelled")
    run(4, 30, ["build-and-test (3.13)", "macos (3.13)"])
    logs = tmp_path / "logs" / "1"
    logs.mkdir(parents=True)
    (logs / f"{jobs[0]['id']}.txt").write_text(log(*cache_step("k", "Cache not found for input keys: k"), "##[group]Run cargo test", "   Compiling a v1", "   Compiling b v1"))
    junit = tmp_path / "junit" / "2" / "pytest-linux-py3.13"
    junit.mkdir(parents=True)
    (junit / "pytest-results.xml").write_text(JUNIT)
    (tmp_path / "caches.json").write_text(json.dumps({"total_count": 1, "actions_caches": [{"key": "k", "ref": "refs/heads/main", "size_in_bytes": 2_000_000_000}]}))
    (tmp_path / "rulesets.json").write_text(json.dumps({"unavailable": "HTTP 404 Not Found"}))
    return tmp_path


def test_summarise_groups_by_kind_and_shape_and_times_only_finished_runs(tmp_path):
    summary = cb.summarise(cb.load(write_collection(tmp_path)))
    groups = {g["shape"]: g for g in summary["groups"]}
    assert set(groups) == {"build-and-test", "build-and-test + macos"}
    g = groups["build-and-test"]
    assert g["runs"] == 3 and g["timed_runs"] == 2
    assert g["conclusions"] == {"success": 2, "cancelled": 1}
    # Wall 620 s and 1220 s: the cancelled run's 3560 s is not pooled in.
    assert g["wall_s"] == (920.0, pytest.approx(1190.0))
    j = g["jobs"]["build-and-test (3.13)"]
    assert j["queue_s"] == (20.0, 20.0)
    assert j["cache_states"] == {"cold": 1}
    assert j["crates_built"] == {"cargo test": (2, 2)}
    assert j["steps"]["Run tests"] == (780.0, pytest.approx(1050.0))
    assert g["junit_run"] == 2
    assert g["junit"]["pytest-linux-py3.13/pytest-results.xml"]["tests"] == 6
    assert summary["caches"]["entries"][0]["size_in_bytes"] == 2_000_000_000


def test_markdown_reports_missing_figures_as_unavailable(tmp_path):
    text = cb.markdown(cb.summarise(cb.load(write_collection(tmp_path))))
    assert "## CI · pr · build-and-test + macos" in text
    # macos ran once without a log: no cache state, no bytes.
    assert "| macos (3.13) | 1 | 20 s / 20 s | 30.0 min / 30.0 min | no log | n/a / n/a | n/a |" in text
    assert "### Tests (JUnit of run 2)" in text
    assert "| skipped | Linux POSIX ACLs | 2 |" in text
    assert "- branch_protection: not collected" in text
    assert '- rulesets: `{"unavailable": "HTTP 404 Not Found"}`' in text


def test_junit_command_prints_markdown(tmp_path, capsys):
    path = tmp_path / "r.xml"
    path.write_text(JUNIT)
    assert cb.main(["junit", str(path), "--slowest", "1"]) == 0
    out = capsys.readouterr().out
    assert "6 tests (failure 1, passed 2, skipped 2, xfail 1)" in out
    assert "| `py-ltseq/tests/test_a.py::TestSlow::test_slow[2-7]` | 12.5 s |" in out
