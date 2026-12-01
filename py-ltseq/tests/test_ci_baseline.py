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


REFS = {"tags": ["v0.1.0"], "branches": ["main", "cudf", "scratch/259-macos-probe"]}


@pytest.mark.parametrize(
    "run, kind",
    [
        ({"event": "push", "head_branch": "main"}, "main"),
        ({"event": "pull_request", "head_branch": "autoforge/434"}, "pr"),
        ({"event": "workflow_dispatch", "head_branch": "main"}, "dispatch"),
        ({"event": "schedule", "head_branch": "main"}, "schedule"),
        # A push to another ref: the run record names it but not its type (R2-F2).
        ({"event": "push", "head_branch": "v0.1.0"}, "push-unknown"),
        ({"event": "push", "head_branch": "cudf"}, "push-unknown"),
    ],
)
def test_run_kind(run, kind):
    assert cb.run_kind(run) == kind


@pytest.mark.parametrize(
    "branch, refs, kind",
    [
        ("v0.1.0", REFS, "tag"),
        # The pushes an earlier ci.yml ran on the `cudf` branch are not tags.
        ("cudf", REFS, "branch"),
        ("scratch/259-macos-probe", REFS, "branch"),
        # Deleted since the run, or a name that is both: the refs cannot say.
        ("gone", REFS, "push-unknown"),
        ("both", {"tags": ["both"], "branches": ["both"]}, "push-unknown"),
        ("cudf", {"unavailable": "tags: HTTP 403 Forbidden"}, "push-unknown"),
        ("cudf", None, "push-unknown"),
    ],
)
def test_run_kind_tells_tag_from_branch_pushes_by_the_repositorys_refs(branch, refs, kind):
    assert cb.run_kind({"event": "push", "head_branch": branch}, "main", refs) == kind


SHA = "a" * 40


def checkout_log(target):
    return log(
        "##[group]Run actions/checkout@v7",
        f"[command]/usr/bin/git -c protocol.version=2 fetch --no-tags --prune --no-recurse-submodules --depth=1 origin +{SHA}:{target}",
    )


@pytest.mark.parametrize(
    "branch, target, evidence",
    [
        ("cudf", "refs/remotes/origin/cudf", "branch"),
        ("scratch/259-macos-probe", "refs/remotes/origin/scratch/259-macos-probe", "branch"),
        ("v0.1.0", "refs/tags/v0.1.0", "tag"),
        # Another ref than the run's head says nothing about the run.
        ("cudf", "refs/remotes/origin/main", None),
    ],
)
def test_the_checkout_log_tells_tag_from_branch_pushes(branch, target, evidence):
    run = {"event": "push", "head_branch": branch, "head_sha": SHA}
    parsed = cb.parse_job_log(checkout_log(target))
    assert cb.ref_type_from_logs(run, [parsed]) == evidence
    # The log outranks the refs, which describe the repository when it was collected.
    assert cb.run_kind(run, "main", {"tags": [branch], "branches": []}, evidence) == (evidence or "tag")


def test_a_log_of_another_commit_or_of_conflicting_refs_is_no_evidence():
    run = {"event": "push", "head_branch": "x", "head_sha": "b" * 40}
    assert cb.ref_type_from_logs(run, [cb.parse_job_log(checkout_log("refs/remotes/origin/x"))]) is None
    run["head_sha"] = SHA
    both = [cb.parse_job_log(checkout_log("refs/remotes/origin/x")), cb.parse_job_log(checkout_log("refs/tags/x"))]
    assert cb.ref_type_from_logs(run, both) is None


def test_matrix_shape_separates_old_and_new_matrices():
    old = [{"name": "build-and-test (3.13)"}, {"name": "build-and-test (3.14)"}, {"name": "memory-harness"}]
    new = old + [{"name": "macos (3.13)"}, {"name": "macos (3.14)"}]
    assert cb.matrix_shape(old) == "build-and-test (3.13) + build-and-test (3.14) + memory-harness"
    assert cb.matrix_shape(new) == "build-and-test (3.13) + build-and-test (3.14) + macos (3.13) + macos (3.14) + memory-harness"


def test_matrix_shape_separates_equal_sized_matrices_with_different_entries():
    # Swapping 3.13 for 3.15 keeps two entries per job, but not the matrix (R1-F2).
    old = [{"name": "build-and-test (3.13)"}, {"name": "build-and-test (3.14)"}]
    new = [{"name": "build-and-test (3.15)"}, {"name": "build-and-test (3.14)"}]
    assert cb.matrix_shape(old) != cb.matrix_shape(new)
    # Job order within a run does not matter.
    assert cb.matrix_shape(list(reversed(old))) == cb.matrix_shape(old)
    assert cb.ambiguous_jobs(old) == []


def test_jobs_of_the_same_name_are_counted_and_flagged_ambiguous():
    # A `name:` that leaves the matrix value out: the API cannot tell the entries apart.
    jobs = [{"name": "test"}, {"name": "test"}, {"name": "lint"}]
    assert cb.matrix_shape(jobs) == "lint + test×2"
    assert cb.ambiguous_jobs(jobs) == ["test"]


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
    assert m["shape"] == "build-and-test (3.13) + macos (3.13) + platform-skips (3.13)"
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
    """A directory as `collect` writes it: two PR runs of one matrix, a cancelled one, and two of other matrices."""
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
    # The same number of entries as runs 1 to 3, but another Python version.
    run(5, 40, ["build-and-test (3.15)"])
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
    assert set(groups) == {"build-and-test (3.13)", "build-and-test (3.13) + macos (3.13)", "build-and-test (3.15)"}
    # Run 5 ran as many entries, on another Python version: not pooled (R1-F2).
    assert groups["build-and-test (3.15)"]["runs"] == 1
    g = groups["build-and-test (3.13)"]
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
    assert "## CI · pr · build-and-test (3.13) + macos (3.13)" in text
    assert "Ambiguous" not in text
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


def test_markdown_marks_a_group_whose_job_names_repeat_as_ambiguous(tmp_path):
    data = cb.load(write_collection(tmp_path))
    record = data["runs"][0]
    record["jobs"].append(dict(record["jobs"][0], id=999))
    text = cb.markdown(cb.summarise(data))
    assert "Ambiguous: a run of this group holds more than one job named `build-and-test (3.13)`" in text


# --------------------------------------------------------------------------
# Run selection per kind (R1-F3)
# --------------------------------------------------------------------------


class fake_history:
    """A workflow's runs list endpoint over `runs` (newest first), honouring `event` and `branch`.

    `cap`, like the API's limit on a filtered list, stops listing after that
    many runs while `total_count` still counts them all. `calls` records
    each query and page read.
    """

    def __init__(self, runs, cap=None):
        self.runs, self.cap, self.calls = runs, cap, []

    def __call__(self, params, page, per_page=100):
        self.calls.append((dict(params), page))
        match = [r for r in self.runs if all(r["event" if k == "event" else "head_branch"] == v for k, v in params.items())]
        listed = match[: self.cap] if self.cap is not None else match
        return {"total_count": len(match), "workflow_runs": listed[(page - 1) * per_page : page * per_page]}


def history(*spans):
    """Runs newest first: each span is (count, event, head_branch)."""
    out = []
    for count, event, branch in spans:
        for _ in range(count):
            out.append({"id": len(out) + 1, "event": event, "head_branch": branch})
    return out


def kept_by_kind(selected, refs=None):
    counts = {}
    for run in selected:
        kind = cb.run_kind(run, "main", refs)
        counts[kind] = counts.get(kind, 0) + 1
    return counts


def coverage_of(coverage):
    return {c["kind"]: c for c in coverage}


def test_select_runs_finds_main_runs_behind_many_pull_request_runs():
    # 400 newer PR runs used to fill a shared 300-run scan, leaving no main run.
    runs = history((400, "pull_request", "feature"), (25, "push", "main"), (2, "push", "v0.1.0"), (3, "schedule", "main"))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300, refs=REFS)
    assert kept_by_kind(selected, REFS) == {"pr": 10, "main": 10, "tag": 2, "schedule": 3}
    c = coverage_of(coverage)
    assert c["main"] == {"kind": "main", "query": {"event": "push", "branch": "main"}, "available": 25, "scanned": 10, "kept": 10, "stopped": "found", "truncated": False}
    assert c["pr"]["available"] == 400 and c["pr"]["stopped"] == "found"
    # Two tags exist behind 25 main pushes; reading every push finds both and
    # stops there, since the API counts no other push to a ref but main.
    assert c["push"] == {"kind": "push", "query": {"event": "push"}, "available": 2, "scanned": 27, "kept": 2, "stopped": "found", "truncated": False}
    assert c["tag"] == {**c["push"], "kind": "tag", "available": None, "part_of": "push"}
    assert c["branch"]["kept"] == 0 and c["push-unknown"]["kept"] == 0
    assert c["dispatch"]["available"] == 0 and c["dispatch"]["stopped"] == "end"
    # Three scheduled runs, read on an `event=schedule` query of their own.
    assert c["schedule"] == {"kind": "schedule", "query": {"event": "schedule"}, "available": 3, "scanned": 3, "kept": 3, "stopped": "end", "truncated": False}
    # No run of an event outside the known list: the unfiltered query reads nothing.
    assert c["other"]["available"] == 0 and c["other"]["scanned"] == 0 and c["other"]["stopped"] == "end"
    assert len({r["id"] for r in selected}) == len(selected)


def test_select_runs_reports_a_kind_its_budget_did_not_reach_as_truncated():
    runs = history((30, "push", "main"), (4, "push", "v0.1.0"))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=20, refs=REFS)
    c = coverage_of(coverage)
    # main found its ten; the tags sit behind 30 pushes, past the 20-run budget.
    assert c["main"]["stopped"] == "found" and not c["main"]["truncated"]
    assert c["push"] == {"kind": "push", "query": {"event": "push"}, "available": 4, "scanned": 20, "kept": 0, "stopped": "max_scan", "truncated": True}
    assert c["tag"]["truncated"] and c["tag"]["part_of"] == "push"
    assert kept_by_kind(selected) == {"main": 10}


def test_select_runs_keeps_branch_pushes_apart_from_tags():
    # An earlier ci.yml ran on pushes to `cudf`: those are branch runs, not tags (R2-F2).
    runs = history((5, "push", "main"), (12, "push", "cudf"), (2, "push", "v0.1.0"), (3, "push", "deleted"))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300, refs=REFS)
    assert kept_by_kind(selected, REFS) == {"main": 5, "branch": 10, "tag": 2, "push-unknown": 3}
    c = coverage_of(coverage)
    assert c["push"]["available"] == 17 and c["push"]["kept"] == 15 and c["push"]["stopped"] == "found"
    assert (c["branch"]["kept"], c["tag"]["kept"], c["push-unknown"]["kept"]) == (10, 2, 3)
    # Without the refs no push to another ref is called a tag.
    selected, _ = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300)
    assert kept_by_kind(selected) == {"main": 5, "push-unknown": 10}


def test_select_runs_tells_an_api_limit_from_the_end_of_the_history():
    runs = history((150, "pull_request", "feature"))
    _, coverage = cb.select_runs(fake_history(runs, cap=120), "main", runs=200, max_scan=1000)
    assert coverage_of(coverage)["pr"]["stopped"] == "api_limit"
    assert coverage_of(coverage)["pr"]["truncated"] is True
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=200, max_scan=1000)
    assert coverage_of(coverage)["pr"] == {"kind": "pr", "query": {"event": "pull_request"}, "available": 150, "scanned": 150, "kept": 150, "stopped": "end", "truncated": False}


def test_select_runs_does_not_page_a_kind_the_api_counts_none_of():
    runs = history((5, "pull_request", "feature"))
    list_runs = fake_history(runs)
    cb.select_runs(list_runs, "main", runs=10, max_scan=300)
    # Only first pages: the counts of main, push, PR, dispatch and all runs,
    # then the PR runs themselves; no event-by-event query, since the counts
    # leave no run of another event.
    assert [page for _, page in list_runs.calls] == [1] * 6
    assert [q for q, _ in list_runs.calls] == [{"event": "push", "branch": "main"}, {"event": "push"}, {"event": "pull_request"}, {"event": "workflow_dispatch"}, {}, {"event": "pull_request"}]


def test_select_runs_reports_an_unlisted_event_behind_its_budget_as_truncated():
    # An event missing from OTHER_EVENTS is found only by the unfiltered query,
    # and there 400 newer PR runs exhaust the budget first: reported, not hidden.
    runs = history((400, "pull_request", "feature"), (3, "future_event", "main"))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300)
    c = coverage_of(coverage)
    assert c["other"] == {"kind": "other", "query": {}, "available": 3, "scanned": 300, "kept": 0, "stopped": "max_scan", "truncated": True}
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=1000)
    c = coverage_of(coverage)
    assert c["other"]["stopped"] == "found" and c["other"]["kept"] == 3
    assert c["future_event"]["kept"] == 3


def test_markdown_reports_collection_coverage_and_truncation(tmp_path):
    root = write_collection(tmp_path)
    runs = history((30, "push", "main"), (4, "push", "v0.1.0"))
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=20, refs=REFS)
    (root / "scan.json").write_text(json.dumps({"CI": coverage}))
    text = cb.markdown(cb.summarise(cb.load(root)))
    assert "| CI | main | 10 | 30 | 10 | found |" in text
    assert "| CI | push | 0 | 4 | 20 | **max_scan (truncated)** |" in text
    assert "| CI | tag (of push) | 0 | ? | 20 | **max_scan (truncated)** |" in text
    # The query is counted once, not once per kind it reads.
    assert "1 truncated kind(s)." in text
    (root / "scan.json").unlink()
    assert "Not recorded (`scan.json` is missing)" in cb.markdown(cb.summarise(cb.load(root)))


# --------------------------------------------------------------------------
# ci.yml's cache-state line (R1-F4)
# --------------------------------------------------------------------------

CI_YML = REPO_ROOT / ".github" / "workflows" / "ci.yml"


def metrics_steps():
    """Each `Record the cargo cache state and size` step of ci.yml: its env and its run script."""
    lines = CI_YML.read_text().splitlines()
    steps = []
    for i, line in enumerate(lines):
        if line.strip() != "- name: Record the cargo cache state and size":
            continue
        indent = len(line) - len(line.lstrip()) + 2
        env, script, block = {}, [], None
        for body in lines[i + 1 :]:
            stripped = body.strip()
            depth = len(body) - len(body.lstrip())
            if stripped and depth < indent or (depth == indent - 2 and stripped.startswith("- ")):
                break
            if depth == indent and stripped:
                block = stripped.rstrip(":").split(":")[0]
                continue
            if block == "env" and stripped:
                key, _, value = stripped.partition(": ")
                env[key] = value
            elif block == "run":
                script.append(body[indent + 2 :])
        steps.append((env, "\n".join(script)))
    return steps


def test_every_instrumented_job_passes_the_cache_steps_outcome():
    steps = metrics_steps()
    assert len(steps) == 3
    for env, script in steps:
        assert env["CACHE_OUTCOME"] == "${{ steps.cargo-cache.outcome }}"
        assert env["CACHE_HIT"] == "${{ steps.cargo-cache.outputs.cache-hit }}"
        assert "ci-metrics: cargo-cache=$state" in script


@pytest.mark.parametrize(
    "outcome, hit, state",
    [
        ("success", "true", "exact"),
        ("success", "false", "partial"),
        ("success", "", "cold"),
        # Checkout or setup failed, so the cache step never ran: not a cold cache.
        ("skipped", "", "unattempted"),
        ("", "", "unattempted"),
        ("failure", "", "unknown"),
        ("cancelled", "", "unknown"),
    ],
)
def test_the_ci_metrics_step_tells_a_cache_miss_from_an_unattempted_restore(tmp_path, outcome, hit, state):
    import subprocess

    for _, script in metrics_steps():
        summary = tmp_path / "summary.md"
        env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "GITHUB_STEP_SUMMARY": str(summary), "CACHE_OUTCOME": outcome, "CACHE_HIT": hit}
        out = subprocess.run(["bash", "-e", "-c", script], cwd=tmp_path, env=env, capture_output=True, text=True, check=True).stdout
        parsed = cb.parse_job_log(log(*out.splitlines()))
        assert parsed["cache"]["state"] == state
        assert parsed["metrics"]["cargo-cache-outcome"] == outcome
        assert parsed["metrics"]["target_kib"] == "0"


def test_an_unattempted_cache_is_not_counted_cold(tmp_path):
    root = write_collection(tmp_path)
    log_file = next((root / "logs" / "1").glob("*.txt"))
    log_file.write_text(log("##[group]Run rm -rf target/cargo-timings", "ci-metrics: cargo-cache=unattempted cargo-cache-outcome=skipped cargo-cache-hit= target_kib=0"))
    j = cb.summarise(cb.load(root))["groups"]
    g = next(g for g in j if g["shape"] == "build-and-test (3.13)")
    assert g["jobs"]["build-and-test (3.13)"]["cache_states"] == {"unattempted": 1}


# --------------------------------------------------------------------------
# Run provenance (R2-F1), ref types in a report (R2-F2), one collection per directory (R2-F3)
# --------------------------------------------------------------------------


def test_markdown_lists_every_run_and_its_exact_head_commit(tmp_path):
    summary = cb.summarise(cb.load(write_collection(tmp_path)))
    g = {g["shape"]: g for g in summary["groups"]}["build-and-test (3.13)"]
    assert [r["id"] for r in g["provenance"]] == [1, 2, 3]
    assert g["provenance"][0]["head_sha"] == f"{1:040d}"
    text = cb.markdown(summary)
    assert "| Run | Attempt | Event | Ref | Ref type from | Head commit | Created | Conclusion |" in text
    assert f"| [3](https://github.com/o/r/actions/runs/3) | ? | pull_request | `None` | - | `{3:040d}` | 2026-11-30T10:00:00Z | cancelled |" in text
    provenance = cb.markdown(summary, provenance_only=True)
    assert f"`{5:040d}`" in provenance and "(run provenance)" in provenance
    assert "| Figure |" not in provenance and "## Actions caches" not in provenance
    assert "## Rulesets and branch protection" in provenance


def test_the_report_command_prints_provenance(tmp_path, capsys):
    root = write_collection(tmp_path)
    assert cb.main(["report", str(root), "--provenance"]) == 0
    out = capsys.readouterr().out
    assert f"`{4:040d}`" in out and "| Figure |" not in out


def test_markdown_says_a_404_branch_protection_cannot_tell_unprotected_from_unreadable(tmp_path):
    root = write_collection(tmp_path)
    (root / "branch_protection.json").write_text(json.dumps({"unavailable": "HTTP 404 Not Found"}))
    text = cb.markdown(cb.summarise(cb.load(root)))
    assert "both when the branch is not protected and when the token may not read its protection" in text


def push_collection(tmp_path: Path, refs=None) -> Path:
    """Two pushes to `cudf` and one to tag v0.1.0; only one cudf run kept its log."""
    root = write_collection(tmp_path)
    for run_id, branch in ((11, "cudf"), (12, "cudf"), (13, "v0.1.0")):
        r = {"id": run_id, "name": "CI", "event": "push", "head_branch": branch, "head_sha": SHA, "conclusion": "success", "created_at": "2026-04-10T07:00:00Z", "run_attempt": 1}
        j = job("build-and-test (3.13)", "2026-04-10T07:00:00Z", "2026-04-10T07:00:10Z", "2026-04-10T07:10:00Z")
        j["id"] = run_id * 10
        (root / "runs" / f"{run_id}.json").write_text(json.dumps({"run": r, "jobs": [j], "artifacts": {}}))
    (root / "logs" / "11").mkdir(parents=True)
    (root / "logs" / "11" / "110.txt").write_text(checkout_log("refs/remotes/origin/cudf"))
    if refs is not None:
        (root / "refs.json").write_text(json.dumps(refs))
    return root


def kinds_of(summary):
    return {r["id"]: (g["kind"], r["ref_evidence"]) for g in summary["groups"] for r in g["provenance"] if r["event"] == "push"}


def test_a_report_tells_branch_pushes_from_tags_by_log_and_refs(tmp_path):
    # Without refs.json only the run whose log survived is known (a branch);
    # the others are unknown, never tags.
    summary = cb.summarise(cb.load(push_collection(tmp_path)))
    assert kinds_of(summary) == {11: ("branch", "log"), 12: ("push-unknown", None), 13: ("push-unknown", None)}
    text = cb.markdown(summary)
    assert "## CI · push-unknown · build-and-test (3.13)" in text
    assert "This collection holds no `refs.json`" in text
    assert "· tag ·" not in text


def test_a_report_uses_the_collected_refs_where_no_log_says(tmp_path):
    summary = cb.summarise(cb.load(push_collection(tmp_path, REFS)))
    assert kinds_of(summary) == {11: ("branch", "log"), 12: ("branch", "refs"), 13: ("tag", "refs")}
    assert "`refs.json` held 1 tag(s) and 3 branch(es)." in cb.markdown(summary)


def test_load_reads_only_the_runs_the_collection_lists(tmp_path):
    root = write_collection(tmp_path)
    meta = json.loads((root / "meta.json").read_text())
    (root / "meta.json").write_text(json.dumps({**meta, "run_ids": [1, 2]}))
    # Runs 3 to 5 are files of an earlier collection in the same directory.
    assert sorted(r["run"]["id"] for r in cb.load(root)["runs"]) == [1, 2]
    (root / "meta.json").write_text(json.dumps({**meta, "run_ids": [1, 99]}))
    with pytest.raises(FileNotFoundError, match="99.json"):
        cb.load(root)


class fake_github:
    """`GitHub.request` over a tiny repository: one workflow, one main and one cudf push."""

    def __init__(self):
        self.calls = []
        self.runs = [
            {"id": 101, "name": "CI", "event": "push", "head_branch": "main", "head_sha": "1" * 40, "conclusion": "success", "created_at": "2026-11-30T10:00:00Z", "run_attempt": 1},
            {"id": 102, "name": "CI", "event": "push", "head_branch": "cudf", "head_sha": "2" * 40, "conclusion": "success", "created_at": "2026-04-10T07:00:00Z", "run_attempt": 1},
        ]

    def __call__(self, gh, url, raw=False):
        self.calls.append(url)
        path, _, query = url.partition("?")
        params = dict(p.split("=", 1) for p in query.split("&") if p)
        if path == "/repos/o/r":
            return {"default_branch": "main"}
        if path == "/repos/o/r/tags":
            return []
        if path == "/repos/o/r/branches":
            return [{"name": "main"}, {"name": "cudf"}]
        if path == "/repos/o/r/actions/workflows":
            return {"workflows": [{"id": 7, "name": "CI", "path": ".github/workflows/ci.yml", "state": "active"}]}
        if path == "/repos/o/r/actions/workflows/7/runs":
            match = [r for r in self.runs if r["event"] == params.get("event", r["event"]) and r["head_branch"] == params.get("branch", r["head_branch"])]
            return {"total_count": len(match), "workflow_runs": match if params["page"] == "1" else []}
        if path.endswith("/jobs") and path.startswith("/repos/o/r/actions/runs/"):
            run_id = int(path.split("/")[-2])
            j = job("build-and-test (3.13)", "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z", "2026-11-30T10:10:00Z")
            j["id"] = run_id * 10
            return {"jobs": [j]}
        if path.endswith("/artifacts"):
            return {"artifacts": []}
        if path.endswith("/logs"):
            return b"no checkout here\n"
        if path in ("/repos/o/r/actions/caches", "/repos/o/r/actions/cache/usage", "/repos/o/r/rulesets", "/repos/o/r/rules/branches/main"):
            return {}
        raise cb.urllib.error.HTTPError(url, 404, "Not Found", None, None)  # type: ignore[arg-type]


def test_collect_writes_one_collection_and_refuses_to_reuse_its_directory(tmp_path, monkeypatch, capsys):
    fake = fake_github()
    monkeypatch.setattr(cb.GitHub, "request", lambda gh, url, raw=False: fake(gh, url, raw))
    monkeypatch.setenv("GH_TOKEN", "test")
    out = tmp_path / "ci-baseline"
    assert cb.main(["collect", "--repo", "o/r", "--out", str(out)]) == 0
    meta = json.loads((out / "meta.json").read_text())
    assert sorted(meta["run_ids"]) == [101, 102]
    assert json.loads((out / "refs.json").read_text())["branches"] == ["main", "cudf"]
    summary = cb.summarise(cb.load(out))
    assert {g["kind"] for g in summary["groups"]} == {"main", "branch"}
    # The documented command, repeated into the same directory, is refused
    # before it reads anything, so no older run, log or report can join a new one.
    calls = len(fake.calls)
    assert cb.main(["collect", "--repo", "o/r", "--out", str(out)]) == 2
    assert "not an empty directory" in capsys.readouterr().err
    assert len(fake.calls) == calls
    # So is any non-empty directory, while an empty one is accepted.
    other = tmp_path / "other"
    other.mkdir()
    (other / "runs").mkdir()
    assert cb.main(["collect", "--repo", "o/r", "--out", str(other)]) == 2
    empty = tmp_path / "empty"
    empty.mkdir()
    assert cb.main(["collect", "--repo", "o/r", "--out", str(empty)]) == 0


def test_markdown_relabels_an_older_collections_push_query_recorded_as_tag(tmp_path):
    root = write_collection(tmp_path)
    old = {"kind": "tag", "query": {"event": "push"}, "available": 11, "scanned": 180, "kept": 10, "stopped": "found", "truncated": False}
    (root / "scan.json").write_text(json.dumps({"CI": [old]}))
    text = cb.markdown(cb.summarise(cb.load(root)))
    assert "| CI | push (recorded as `tag` by an older collector) | 10 | 11 | 180 | found |" in text
