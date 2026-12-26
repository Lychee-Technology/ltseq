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
    "run, evidence, kind",
    [
        ({"event": "push", "head_branch": "main"}, "branch", "main"),
        ({"event": "pull_request", "head_branch": "autoforge/434"}, None, "pr"),
        ({"event": "workflow_dispatch", "head_branch": "main"}, None, "dispatch"),
        ({"event": "schedule", "head_branch": "main"}, None, "schedule"),
        ({"event": "push", "head_branch": "cudf"}, "branch", "branch"),
        ({"event": "push", "head_branch": "v0.1.0"}, "tag", "tag"),
        # A tag named like the default branch is a tag, not a push to main (R3-F3).
        ({"event": "push", "head_branch": "main"}, "tag", "tag"),
        # Without the run's own evidence a push's name says nothing (R2-F2, R3-F3),
        # the default branch's name included.
        ({"event": "push", "head_branch": "v0.1.0"}, None, "push-unknown"),
        ({"event": "push", "head_branch": "cudf"}, None, "push-unknown"),
        ({"event": "push", "head_branch": "main"}, None, "push-unknown"),
    ],
)
def test_run_kind(run, evidence, kind):
    assert cb.run_kind(run, "main", evidence) == kind


def test_the_repositorys_refs_today_are_no_evidence_of_a_pushs_ref_type(tmp_path):
    # A branch `x` pushed, then deleted, and a tag `x` created later: a refs.json
    # an earlier collector wrote names `x` a tag, but the run says nothing (R3-F3).
    root = push_collection(tmp_path)
    (root / "refs.json").write_text(json.dumps({"tags": ["cudf", "v0.1.0"], "branches": ["main"]}))
    summary = cb.summarise(cb.load(root))
    assert kinds_of(summary) == {11: ("branch", "log"), 12: ("push-unknown", None), 13: ("push-unknown", None)}
    assert not hasattr(cb, "ref_type")


SHA = "a" * 40


def checkout_log(target, sha=SHA, extra=None, **inputs):
    """The log of an actions/checkout step that fetched `target`; `extra` and `inputs` are its `with:` inputs besides the defaults (None: not listed)."""
    given = {"repository": "o/r", "token": "***", "fetch-depth": "1", **(extra or {}), **inputs}
    return log(
        "##[group]Run actions/checkout@v7",
        "with:",
        *(f"  {k}: {v}" for k, v in given.items() if v is not None),
        "##[endgroup]",
        f"[command]/usr/bin/git -c protocol.version=2 fetch --no-tags --prune --no-recurse-submodules --depth=1 origin +{sha}:{target}",
    )


def push_run(branch, sha=SHA):
    return {"event": "push", "head_branch": branch, "head_sha": sha, "repository": {"full_name": "o/r"}}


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
    run = push_run(branch)
    parsed = cb.parse_job_log(checkout_log(target))
    assert cb.ref_type_from_logs(run, [parsed]) == evidence
    assert cb.run_kind(run, "main", evidence) == (evidence or "push-unknown")


def test_a_log_of_another_commit_or_of_conflicting_refs_is_no_evidence():
    run = push_run("x", "b" * 40)
    assert cb.ref_type_from_logs(run, [cb.parse_job_log(checkout_log("refs/remotes/origin/x"))]) is None
    run["head_sha"] = SHA
    both = [cb.parse_job_log(checkout_log("refs/remotes/origin/x")), cb.parse_job_log(checkout_log("refs/tags/x"))]
    assert cb.ref_type_from_logs(run, both) is None
    assert cb.event_ref_evidence(run, both) == {"type": None, "statements": 2, "conflict": True}


def test_the_checkout_step_records_its_inputs_with_what_it_fetched():
    text = checkout_log("refs/tags/x", ref="refs/heads/x", path="src")
    text += "\n" + log("##[group]Run git fetch origin", f"git fetch --depth=1 origin +{SHA}:refs/remotes/origin/y")
    fetched = cb.parse_job_log(text)["fetched"]
    assert fetched == [
        {"sha": SHA, "type": "tag", "name": "x", "inputs": {"repository": "o/r", "token": "***", "fetch-depth": "1", "ref": "refs/heads/x", "path": "src"}},
        {"sha": SHA, "type": "branch", "name": "y", "inputs": None},
    ]


@pytest.mark.parametrize(
    "inputs",
    [
        # A checkout given a ref may fetch any ref: here a branch named like the
        # tag that triggered the run (R4-F1).
        {"ref": "refs/heads/v1"},
        {"ref": "v1"},
        # A checkout of another repository fetches that repository's refs.
        {"repository": "other/r"},
    ],
)
def test_a_checkout_given_a_ref_or_another_repository_is_no_evidence(inputs):
    run = push_run("v1")
    explicit = cb.parse_job_log(checkout_log("refs/remotes/origin/v1", **inputs))
    assert cb.event_ref_statements(run, explicit) == []
    assert cb.ref_type_from_logs(run, [explicit]) is None
    # Nor does it contradict the step that checked out the event ref.
    default = cb.parse_job_log(checkout_log("refs/tags/v1"))
    assert cb.ref_type_from_logs(run, [explicit, default]) == "tag"
    assert cb.ref_type_from_logs(run, [default, explicit]) == "tag"


def test_only_a_checkout_of_the_runs_own_repository_without_a_ref_states_the_event_ref():
    run = push_run("v1")
    # The repository input defaults to the run's; it is matched without case.
    for inputs in ({}, {"repository": None}, {"repository": "O/R"}, {"ref": ""}):
        assert cb.ref_type_from_logs(run, [cb.parse_job_log(checkout_log("refs/tags/v1", extra=inputs))]) == "tag"
    # A run record that names no repository cannot be matched to a named one.
    bare = {k: v for k, v in run.items() if k != "repository"}
    assert cb.ref_type_from_logs(bare, [cb.parse_job_log(checkout_log("refs/tags/v1"))]) is None
    assert cb.ref_type_from_logs(bare, [cb.parse_job_log(checkout_log("refs/tags/v1", repository=None))]) == "tag"
    # A fetch outside actions/checkout says nothing, whatever it fetched.
    other = cb.parse_job_log(log("##[group]Run git fetch origin", f"git fetch --depth=1 origin +{SHA}:refs/tags/v1"))
    assert cb.ref_type_from_logs(run, [other]) is None


def metrics_log(ref, sha=SHA):
    return log("##[group]Run rm -rf target/cargo-timings", f"ci-metrics: cargo-cache=exact target_kib=1 ref={ref} sha={sha}")


@pytest.mark.parametrize(
    "ref, sha, evidence",
    [
        ("refs/heads/main", SHA, "branch"),
        ("refs/tags/main", SHA, "tag"),
        # Another ref, another commit or a ref of another kind: the run's own
        # statement of its event ref contradicts the run record.
        ("refs/heads/other", SHA, None),
        ("refs/heads/main", "c" * 40, None),
        ("refs/pull/1/merge", SHA, None),
    ],
)
def test_the_ci_metrics_line_states_the_event_ref(ref, sha, evidence):
    run = push_run("main")
    parsed = cb.parse_job_log(metrics_log(ref, sha))
    assert cb.ref_type_from_logs(run, [parsed]) == evidence
    assert cb.event_ref_evidence(run, [parsed])["conflict"] is (evidence is None)


def test_the_ci_metrics_line_and_the_checkouts_must_agree():
    run = push_run("main")
    branch = cb.parse_job_log(checkout_log("refs/remotes/origin/main"))
    assert cb.ref_type_from_logs(run, [cb.parse_job_log(metrics_log("refs/heads/main")), branch]) == "branch"
    assert cb.ref_type_from_logs(run, [cb.parse_job_log(metrics_log("refs/tags/main")), branch]) is None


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


# --------------------------------------------------------------------------
# Re-run attempts (R3-F1)
# --------------------------------------------------------------------------


def rerun(attempt, started, **extra):
    return {"id": 9, "event": "pull_request", "conclusion": "success", "created_at": "2026-11-30T08:00:00Z", "run_attempt": attempt, "run_started_at": started, **extra}


def test_a_delayed_full_rerun_is_timed_from_its_own_start():
    # Re-run in full twelve hours after the run was created: the wait is not CI time.
    run = rerun(2, "2026-11-30T20:00:00Z")
    jobs = [
        job("a", "2026-11-30T20:00:05Z", "2026-11-30T20:00:10Z", "2026-11-30T20:10:00Z"),
        job("b", "2026-11-30T20:00:05Z", "2026-11-30T20:00:20Z", "2026-11-30T20:20:00Z", "failure"),
    ]
    m = cb.run_metrics(run, jobs)
    assert m["attempt_scope"] == "full" and m["attempt_start"] == "2026-11-30T20:00:00Z"
    assert m["wall_s"] == 1200 and m["first_feedback_s"] == 1200
    assert m["runner_minutes"] == {"linux": 30}
    assert [j["queue_s"] for j in m["jobs"]] == [5, 15]


def test_a_partial_rerun_has_no_run_level_figures_and_its_carried_jobs_no_queue_time():
    # GitHub lists the jobs the re-run did not repeat under the new attempt, with
    # their first `started_at`/`completed_at` and a `created_at` of the re-run.
    run = rerun(2, "2026-11-30T20:00:00Z")
    jobs = [
        job("wheels", "2026-11-30T20:00:05Z", "2026-11-30T08:00:10Z", "2026-11-30T09:00:00Z"),
        job("test", "2026-11-30T20:00:05Z", "2026-11-30T20:00:15Z", "2026-11-30T20:12:00Z"),
    ]
    m = cb.run_metrics(run, jobs)
    assert m["attempt_scope"] == "partial" and m["carried_jobs"] == 1
    # Neither 12 h from the run's creation nor 12 min from the re-run is the run's wall time.
    assert m["wall_s"] is None and m["first_feedback_s"] is None and m["runner_minutes"] is None
    rows = {j["name"]: j for j in m["jobs"]}
    assert rows["wheels"]["carried_over"] and rows["wheels"]["queue_s"] is None
    # Each job's own execution is still a real run of it.
    assert rows["wheels"]["execution_s"] == 3590 and rows["test"]["queue_s"] == 10


def test_a_job_that_started_before_its_attempt_is_carried_over_even_when_created_before_it():
    run = rerun(3, "2026-11-30T20:00:00Z")
    jobs = [job("old", "2026-11-30T08:00:00Z", "2026-11-30T08:00:10Z", "2026-11-30T08:30:00Z"), job("new", "2026-11-30T20:00:05Z", "2026-11-30T20:00:15Z", "2026-11-30T20:12:00Z")]
    assert cb.run_metrics(run, jobs)["attempt_scope"] == "partial"


def test_a_rerun_without_its_start_has_no_run_level_figures():
    run = rerun(2, None)
    m = cb.run_metrics(run, [job("a", "2026-11-30T20:00:05Z", "2026-11-30T20:00:10Z", "2026-11-30T20:10:00Z")])
    assert m["attempt_scope"] == "unknown" and m["wall_s"] is None and m["runner_minutes"] is None


def test_a_first_attempt_is_timed_from_its_creation():
    run = rerun(1, "2026-11-30T08:00:30Z")
    m = cb.run_metrics(run, [job("a", "2026-11-30T08:00:05Z", "2026-11-30T08:00:10Z", "2026-11-30T08:10:00Z")])
    assert m["attempt_scope"] == "full" and m["wall_s"] == 600


def test_a_groups_run_level_figures_leave_out_partial_reruns(tmp_path):
    root = write_collection(tmp_path)
    record = json.loads((root / "runs" / "2.json").read_text())
    # Run 2, 20 min, becomes a partial re-run hours later: only run 1 times the group.
    record["run"].update(run_attempt=2, run_started_at="2026-11-30T18:00:00Z")
    record["jobs"][0]["created_at"] = "2026-11-30T18:00:05Z"
    (root / "runs" / "2.json").write_text(json.dumps(record))
    summary = cb.summarise(cb.load(root))
    g = {g["shape"]: g for g in summary["groups"]}["build-and-test (3.13)"]
    assert g["timed_runs"] == 2 and g["whole_attempts"] == 1
    assert g["attempt_scopes"] == {"full": 1, "partial": 1}
    assert g["wall_s"] == (620.0, 620.0)
    assert g["runner_minutes"] == {"linux": (10, 10)}
    # Its job still counts its execution, but not a queue time.
    assert g["jobs"]["build-and-test (3.13)"]["execution_s"] == (900.0, pytest.approx(1170.0))
    assert g["jobs"]["build-and-test (3.13)"]["queue_s"] == (20.0, 20.0)
    text = cb.markdown(summary)
    assert "come from the 1 whose latest attempt ran every job, not from 1 partial re-run (see Attempts above)" in text
    assert "| [2](https://github.com/o/r/actions/runs/2) | 2 (partial: 1 jobs carried over) |" in text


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
        "    Checking seqframe_core v0.1.0 (/home/runner/work/seqframe/seqframe)",
        "    Finished `dev` profile [unoptimized + debuginfo] target(s) in 41.20s",
        "##[group]Run cargo test",
        "   Compiling pyo3-build-config v0.29.2",
        "   Compiling seqframe_core v0.1.0 (/home/runner/work/seqframe/seqframe)",
        "    Finished `test` profile [unoptimized + debuginfo] target(s) in 1m 32s",
        "##[group]Run uv run pytest py-seqframe/tests/ -v -rs --junitxml=pytest-results.xml",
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
        {"step": "uv run pytest py-seqframe/tests/ -v -rs --junitxml=pytest-results.xml", "summary": "4012 passed, 31 skipped, 2 xfailed", "seconds": 1503.27}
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
<testcase classname="py-seqframe.tests.test_a" name="test_fast" time="0.010"/>
<testcase classname="py-seqframe.tests.test_a.TestSlow" name="test_slow[2-7]" time="12.500"/>
<testcase classname="py-seqframe.tests.test_b" name="test_acl" time="0.001"><skipped type="pytest.skip" message="Linux POSIX ACLs">x</skipped></testcase>
<testcase classname="py-seqframe.tests.test_b" name="test_acl2" time="0.001"><skipped type="pytest.skip" message="Linux POSIX ACLs">x</skipped></testcase>
<testcase classname="py-seqframe.tests.test_b" name="test_known" time="0.300"><skipped type="pytest.xfail" message="#999 not yet">x</skipped></testcase>
<testcase classname="py-seqframe.tests.test_b" name="test_broken" time="1.000"><failure message="boom">x</failure></testcase>
</testsuite></testsuites>"""


def test_junit_summary_rebuilds_node_ids_and_groups_skip_and_xfail_reasons():
    s = cb.junit_summary(JUNIT, slowest=2)
    assert s["tests"] == 6
    assert s["counts"] == {"passed": 2, "skipped": 2, "xfail": 1, "failure": 1}
    assert s["total_s"] == pytest.approx(13.812)
    assert s["slowest"] == [
        {"node": "py-seqframe/tests/test_a.py::TestSlow::test_slow[2-7]", "seconds": 12.5},
        {"node": "py-seqframe/tests/test_b.py::test_broken", "seconds": 1.0},
    ]
    assert s["files"][0] == {"file": "py-seqframe/tests/test_a.py", "seconds": pytest.approx(12.51)}
    assert s["skips"] == [
        {"status": "skipped", "reason": "Linux POSIX ACLs", "count": 2, "nodes": ["py-seqframe/tests/test_b.py::test_acl", "py-seqframe/tests/test_b.py::test_acl2"]},
        {"status": "xfail", "reason": "#999 not yet", "count": 1, "nodes": ["py-seqframe/tests/test_b.py::test_known"]},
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
    assert summary["caches"]["available"] is True and summary["caches"]["total_count"] == 1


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


def test_an_unreadable_cache_list_is_reported_as_unavailable_not_empty(tmp_path):
    # R5-F1: `GitHub.optional` records a 403; the report must not show it as no caches.
    root = write_collection(tmp_path)
    (root / "caches.json").write_text(json.dumps({"unavailable": "HTTP 403 Forbidden"}))
    (root / "cache_usage.json").write_text(json.dumps({"unavailable": "HTTP 403 Forbidden"}))
    summary = cb.summarise(cb.load(root))
    caches = summary["caches"]
    assert caches["available"] is False
    assert caches["unavailable"] == "HTTP 403 Forbidden"
    assert caches["entries"] is None
    assert caches["usage"] is None and caches["usage_unavailable"] == "HTTP 403 Forbidden"
    assert json.loads(json.dumps(summary))["caches"]["unavailable"] == "HTTP 403 Forbidden"
    text = cb.markdown(summary)
    assert "Cache inventory unavailable (HTTP 403 Forbidden)" in text
    assert "This is not an empty inventory." in text
    assert "Usage: unavailable (HTTP 403 Forbidden)." in text
    assert "| Key | Ref | Size | Last accessed |" not in text
    assert "GitHub listed no Actions caches" not in text


def test_a_response_without_a_cache_list_is_unavailable_not_empty(tmp_path):
    root = write_collection(tmp_path)
    (root / "caches.json").write_text(json.dumps({"message": "Bad credentials"}))
    caches = cb.summarise(cb.load(root))["caches"]
    assert caches["available"] is False and caches["entries"] is None
    assert "no `actions_caches` list" in caches["unavailable"]


def test_an_empty_cache_list_is_reported_as_read_and_empty(tmp_path):
    root = write_collection(tmp_path)
    (root / "caches.json").write_text(json.dumps({"total_count": 0, "actions_caches": []}))
    (root / "cache_usage.json").write_text(json.dumps({"active_caches_count": 0, "active_caches_size_in_bytes": 0}))
    summary = cb.summarise(cb.load(root))
    caches = summary["caches"]
    assert caches["available"] is True and caches["unavailable"] is None
    assert caches["entries"] == [] and caches["total_count"] == 0
    text = cb.markdown(summary)
    assert "GitHub listed no Actions caches: the inventory was read and was empty." in text
    assert 'Usage: `{"active_caches_count": 0, "active_caches_size_in_bytes": 0}`.' in text
    assert "Cache inventory unavailable" not in text


def test_a_cache_list_longer_than_one_page_says_the_table_is_partial(tmp_path):
    root = write_collection(tmp_path)
    (root / "caches.json").write_text(json.dumps({"total_count": 250, "actions_caches": [{"key": "k", "ref": "refs/heads/main", "size_in_bytes": 1}]}))
    text = cb.markdown(cb.summarise(cb.load(root)))
    assert "1 of the 250 caches GitHub holds were listed" in text
    assert "| `k` | refs/heads/main |" in text


def test_junit_command_prints_markdown(tmp_path, capsys):
    path = tmp_path / "r.xml"
    path.write_text(JUNIT)
    assert cb.main(["junit", str(path), "--slowest", "1"]) == 0
    out = capsys.readouterr().out
    assert "6 tests (failure 1, passed 2, skipped 2, xfail 1)" in out
    assert "| `py-seqframe/tests/test_a.py::TestSlow::test_slow[2-7]` | 12.5 s |" in out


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
    """Runs newest first: each span is (count, event, head_branch[, evidence]).

    `evidence` is what the run's own log shows of its ref type (`classify`
    below reads it): by default "branch" for a push, None (an expired log)
    when given so.
    """
    out = []
    for count, event, branch, *rest in spans:
        evidence = rest[0] if rest else ("branch" if event == "push" else None)
        for _ in range(count):
            out.append({"id": len(out) + 1, "event": event, "head_branch": branch, "evidence": evidence})
    return out


class classify:
    """`select_runs`'s `classify`: the run's own evidence, counting each lookup."""

    def __init__(self):
        self.asked = []

    def __call__(self, run):
        self.asked.append(run["id"])
        return run["evidence"]


def kept_by_kind(selected):
    counts = {}
    for run in selected:
        kind = cb.run_kind(run, "main", run["evidence"])
        counts[kind] = counts.get(kind, 0) + 1
    return counts


def coverage_of(coverage):
    return {c["kind"]: c for c in coverage}


def test_select_runs_finds_main_runs_behind_many_pull_request_runs():
    # 400 newer PR runs used to fill a shared 300-run scan, leaving no main run.
    runs = history((400, "pull_request", "feature"), (25, "push", "main"), (2, "push", "v0.1.0", "tag"), (3, "schedule", "main"))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300, classify=classify())
    assert kept_by_kind(selected) == {"pr": 10, "main": 10, "tag": 2, "schedule": 3}
    c = coverage_of(coverage)
    assert c["main"] == {"kind": "main", "query": {"event": "push", "branch": "main"}, "available": 25, "scanned": 10, "seen": 10, "kept": 10, "others_seen": {}, "stopped": "found", "truncated": False}
    assert c["pr"]["available"] == 400 and c["pr"]["stopped"] == "found"
    # Two tags exist behind 25 main pushes; reading every push finds both, and
    # the end of the history ends the read.
    assert c["push"] == {"kind": "push", "query": {"event": "push"}, "available": None, "scanned": 27, "seen": 2, "kept": 2, "others_seen": {"main": 25}, "stopped": "end", "truncated": False}
    assert c["tag"] == {**c["push"], "kind": "tag", "seen": 2, "others_seen": {}, "part_of": "push"}
    assert c["branch"]["kept"] == 0 and c["push-unknown"]["kept"] == 0
    assert c["dispatch"]["available"] == 0 and c["dispatch"]["stopped"] == "end"
    # Three scheduled runs, read on an `event=schedule` query of their own.
    assert c["schedule"] == {"kind": "schedule", "query": {"event": "schedule"}, "available": 3, "scanned": 3, "seen": 3, "kept": 3, "others_seen": {}, "stopped": "end", "truncated": False}
    # No run of an event outside the known list: the unfiltered query reads nothing.
    assert c["other"]["available"] == 0 and c["other"]["scanned"] == 0 and c["other"]["stopped"] == "end"
    assert len({r["id"] for r in selected}) == len(selected)


def test_select_runs_reports_a_kind_its_budget_did_not_reach_as_truncated():
    runs = history((30, "push", "main"), (4, "push", "v0.1.0", "tag"))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=20, classify=classify())
    c = coverage_of(coverage)
    # main found its ten; the tags sit behind 30 pushes, past the 20-run budget.
    assert c["main"]["stopped"] == "found" and not c["main"]["truncated"]
    assert c["push"] == {"kind": "push", "query": {"event": "push"}, "available": None, "scanned": 20, "seen": 0, "kept": 0, "others_seen": {"main": 20}, "stopped": "max_scan", "truncated": True}
    assert c["tag"]["truncated"] and c["tag"]["part_of"] == "push"
    assert kept_by_kind(selected) == {"main": 10}


def test_select_runs_keeps_branch_pushes_apart_from_tags():
    # An earlier ci.yml ran on pushes to `cudf`: those are branch runs, not tags (R2-F2).
    runs = history((5, "push", "main"), (12, "push", "cudf"), (2, "push", "v0.1.0", "tag"), (3, "push", "deleted", None))
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300, classify=classify())
    assert kept_by_kind(selected) == {"main": 5, "branch": 10, "tag": 2, "push-unknown": 3}
    c = coverage_of(coverage)
    assert c["push"]["kept"] == 15 and c["push"]["stopped"] == "end"
    assert (c["branch"]["kept"], c["tag"]["kept"], c["push-unknown"]["kept"]) == (10, 2, 3)
    assert (c["branch"]["seen"], c["tag"]["seen"], c["push-unknown"]["seen"]) == (12, 2, 3)
    # Without evidence no push is called a tag, a branch or main.
    selected, _ = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300)
    assert kept_by_kind({**r, "evidence": None} for r in selected) == {"push-unknown": 10}


def test_select_runs_classifies_each_push_before_it_counts_against_a_quota():
    # R3-F2: pushes whose names say nothing reliable. Ten newer pushes have
    # expired logs (unknown), then branch pushes, then tag pushes, one of them
    # named like the default branch, and a push of `main` whose log shows a
    # tag. A kind decided by name, or by the refs of today, would fill the
    # unknown quota with the branch pushes and drop the tags.
    runs = history(
        (12, "push", "gone", None),
        (3, "push", "main", "tag"),
        (11, "push", "feature", "branch"),
        (4, "push", "main", None),
        (6, "push", "v1", "tag"),
        (5, "push", "main", "branch"),
    )
    ask = classify()
    selected, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300, classify=ask)
    assert kept_by_kind(selected) == {"push-unknown": 10, "tag": 9, "branch": 10, "main": 5}
    c = coverage_of(coverage)
    # The main query reads the pushes named `main`: three are tags, four unknown.
    assert c["main"]["seen"] == 5 and c["main"]["others_seen"] == {"push-unknown": 4, "tag": 3}
    assert (c["tag"]["seen"], c["branch"]["seen"], c["push-unknown"]["seen"]) == (9, 11, 16)
    assert c["push"]["others_seen"] == {"main": 5} and c["push"]["stopped"] == "end"
    # Every push is classified once, though both the main and the push query read it.
    assert sorted(ask.asked) == [r["id"] for r in runs]


def test_select_runs_stops_a_push_query_once_every_push_kind_is_found():
    runs = history((10, "push", "a", None), (10, "push", "b", "branch"), (10, "push", "c", "tag"), (50, "push", "d", "tag"))
    ask = classify()
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=300, classify=ask)
    c = coverage_of(coverage)
    assert c["push"]["stopped"] == "found" and c["push"]["scanned"] == 30
    # Only the pushes read were classified (and the main query read none).
    assert len(ask.asked) == 30


def test_select_runs_tells_an_api_limit_from_the_end_of_the_history():
    runs = history((150, "pull_request", "feature"))
    _, coverage = cb.select_runs(fake_history(runs, cap=120), "main", runs=200, max_scan=1000)
    assert coverage_of(coverage)["pr"]["stopped"] == "api_limit"
    assert coverage_of(coverage)["pr"]["truncated"] is True
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=200, max_scan=1000)
    assert coverage_of(coverage)["pr"] == {"kind": "pr", "query": {"event": "pull_request"}, "available": 150, "scanned": 150, "seen": 150, "kept": 150, "others_seen": {}, "stopped": "end", "truncated": False}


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
    assert c["other"] == {"kind": "other", "query": {}, "available": 3, "scanned": 300, "seen": 0, "kept": 0, "others_seen": {"pr": 300}, "stopped": "max_scan", "truncated": True}
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=1000)
    c = coverage_of(coverage)
    assert c["other"]["stopped"] == "found" and c["other"]["kept"] == 3
    assert c["future_event"]["kept"] == 3


def test_markdown_reports_collection_coverage_and_truncation(tmp_path):
    root = write_collection(tmp_path)
    runs = history((30, "push", "main"), (3, "push", "x", None), (4, "push", "v0.1.0", "tag"))
    _, coverage = cb.select_runs(fake_history(runs), "main", runs=10, max_scan=33, classify=classify())
    (root / "scan.json").write_text(json.dumps({"CI": coverage}))
    text = cb.markdown(cb.summarise(cb.load(root)))
    assert "| CI | main | 10 | 10 | 30 | 10 | found | - |" in text
    assert "| CI | push | 3 | 3 | ? | 33 | **max_scan (truncated)** | main 30 |" in text
    assert "| CI | tag (of push) | 0 | 0 | ? | 33 | **max_scan (truncated)** | - |" in text
    assert "| CI | push-unknown (of push) | 3 | 3 | ? | 33 | **max_scan (truncated)** | - |" in text
    # The pushes no evidence classified are reported, not silently sampled as a kind.
    assert "Pushes whose ref type no evidence shows: CI 3." in text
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
    assert len(steps) == 2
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


def push_collection(tmp_path: Path) -> Path:
    """Two pushes to `cudf` and one to tag v0.1.0; only one cudf run kept its log."""
    root = write_collection(tmp_path)
    for run_id, branch in ((11, "cudf"), (12, "cudf"), (13, "v0.1.0")):
        r = {"id": run_id, "name": "CI", "event": "push", "head_branch": branch, "head_sha": SHA, "conclusion": "success", "created_at": "2026-04-10T07:00:00Z", "run_attempt": 1, "repository": {"full_name": "o/r"}}
        j = job("build-and-test (3.13)", "2026-04-10T07:00:00Z", "2026-04-10T07:00:10Z", "2026-04-10T07:10:00Z")
        j["id"] = run_id * 10
        (root / "runs" / f"{run_id}.json").write_text(json.dumps({"run": r, "jobs": [j], "artifacts": {}}))
    (root / "logs" / "11").mkdir(parents=True)
    (root / "logs" / "11" / "110.txt").write_text(checkout_log("refs/remotes/origin/cudf"))
    return root


def kinds_of(summary):
    return {r["id"]: (g["kind"], r["ref_evidence"]) for g in summary["groups"] for r in g["provenance"] if r["event"] == "push"}


def test_a_report_of_an_older_collection_tells_branch_pushes_from_tags_by_log(tmp_path):
    # A collection from before the evidence was recorded: only the run whose
    # log survived is known (a branch); the others are unknown, never tags.
    summary = cb.summarise(cb.load(push_collection(tmp_path)))
    assert kinds_of(summary) == {11: ("branch", "log"), 12: ("push-unknown", None), 13: ("push-unknown", None)}
    text = cb.markdown(summary)
    assert "## CI · push-unknown · build-and-test (3.13)" in text
    assert "the repository's refs today are not evidence" in text
    assert "· tag ·" not in text


def test_a_report_takes_a_pushs_kind_from_the_evidence_recorded_when_it_was_selected(tmp_path):
    root = push_collection(tmp_path)
    for run_id, found in ((12, "branch"), (13, "tag")):
        record = json.loads((root / "runs" / f"{run_id}.json").read_text())
        record["ref_evidence"] = {"rule": cb.EVIDENCE_RULE, "type": found, "conflict": False, "jobs": [run_id * 10], "read": [run_id * 10], "unread": []}
        (root / "runs" / f"{run_id}.json").write_text(json.dumps(record))
    # Recorded as no evidence: a log saved later does not change the kind it was sampled as.
    record = json.loads((root / "runs" / "11.json").read_text())
    record["ref_evidence"] = {"rule": cb.EVIDENCE_RULE, "type": None, "conflict": False, "jobs": [], "read": [], "unread": [110]}
    (root / "runs" / "11.json").write_text(json.dumps(record))
    summary = cb.summarise(cb.load(root))
    assert kinds_of(summary) == {11: ("push-unknown", None), 12: ("branch", "log"), 13: ("tag", "log")}


def test_evidence_recorded_under_an_earlier_rule_is_read_again_from_the_saved_logs(tmp_path):
    # A collector before R4-F1 recorded the first checkout of the head as
    # evidence, an explicit one included; `report` reads such a run again.
    root = push_collection(tmp_path)
    (root / "logs" / "11" / "110.txt").write_text(checkout_log("refs/remotes/origin/cudf", ref="cudf"))
    record = json.loads((root / "runs" / "11.json").read_text())
    record["ref_evidence"] = {"type": "branch", "job": 110, "read": [110]}
    (root / "runs" / "11.json").write_text(json.dumps(record))
    assert kinds_of(cb.summarise(cb.load(root)))[11] == ("push-unknown", None)


def evidence_jobs():
    """Four jobs of one run, from the longest to the shortest, and a skipped one."""
    return [
        dict(job(f"job{i}", "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z", f"2026-11-30T10:0{5 - i}:00Z"), id=i) for i in range(1, 5)
    ] + [dict(job("skipped", "2026-11-30T10:00:00Z", None, "2026-11-30T10:00:00Z", "skipped"), id=9)]


def evidence_of(run, logs):
    read = []

    def read_log(j):
        read.append(j["id"])
        return logs.get(j["id"])

    return cb.push_evidence(run, evidence_jobs(), read_log), read


def test_push_evidence_reads_every_jobs_log_not_only_the_first_that_states_the_event_ref():
    run = push_run("v1")
    logs = {1: checkout_log("refs/tags/v1"), 2: log("no checkout"), 3: None, 4: checkout_log("refs/tags/v1")}
    found, read = evidence_of(run, logs)
    assert found == {"rule": cb.EVIDENCE_RULE, "type": "tag", "conflict": False, "jobs": [4, 1], "read": [4, 2, 1], "unread": [3]}
    assert read == [4, 3, 2, 1]
    assert cb.push_evidence({**run, "event": "pull_request"}, evidence_jobs(), lambda j: logs.get(j["id"]))["type"] is None
    found, _ = evidence_of(run, {2: log("no checkout")})
    assert (found["type"], found["jobs"], found["read"], found["unread"]) == (None, [], [2], [4, 3, 1])


@pytest.mark.parametrize("order", [("refs/remotes/origin/x", "refs/tags/x"), ("refs/tags/x", "refs/remotes/origin/x")])
def test_jobs_whose_checkouts_of_the_event_ref_disagree_make_a_push_unknown(order):
    # R4-F1: a later job fetching the head as the other ref type is read, and
    # the push is unknown in selection as in `ref_type_from_logs`, whichever
    # job comes first.
    run = push_run("x")
    first, later = order
    logs = {4: checkout_log(first), 3: log("no checkout"), 2: checkout_log(later), 1: checkout_log(first)}
    found, read = evidence_of(run, logs)
    assert (found["type"], found["conflict"], found["jobs"]) == (None, True, [4, 2])
    # Reading stops at the conflict: no further log can resolve it.
    assert read == [4, 3, 2]
    assert cb.ref_type_from_logs(run, [cb.parse_job_log(t) for t in logs.values()]) is None
    assert cb.run_kind(run, "main", found["type"]) == "push-unknown"


def test_an_explicit_checkout_of_a_branch_does_not_make_a_tag_push_a_branch():
    # R4-F1: a tag `x` triggered the run, and a job checks out the branch `x`
    # at the same commit by name. Only the default checkout states the event ref.
    run = push_run("x")
    explicit = checkout_log("refs/remotes/origin/x", ref="refs/heads/x")
    found, _ = evidence_of(run, {4: explicit, 1: checkout_log("refs/tags/x")})
    assert (found["type"], found["jobs"]) == ("tag", [1])
    # Without the default checkout nothing states the event ref.
    found, _ = evidence_of(run, {4: explicit})
    assert (found["type"], found["conflict"], found["jobs"]) == (None, False, [])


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
    """`GitHub.request` over a tiny repository: one workflow and four pushes.

    101 pushed `main`, 102 the `cudf` branch, 103 a tag named `main`, and
    104 a ref whose logs have expired. Each run has a long job, whose log
    shows no checkout, and a short one, whose log shows the checkout of the
    run's head.
    """

    def __init__(self):
        self.calls = []

        def push(run_id, branch, sha):
            return {"id": run_id, "name": "CI", "event": "push", "head_branch": branch, "head_sha": sha, "conclusion": "success", "created_at": "2026-11-30T10:00:00Z", "run_attempt": 1, "repository": {"full_name": "o/r"}}

        self.runs = [push(101, "main", "1" * 40), push(102, "cudf", "2" * 40), push(103, "main", "3" * 40), push(104, "gone", "4" * 40)]
        self.targets = {101: "refs/remotes/origin/main", 102: "refs/remotes/origin/cudf", 103: "refs/tags/main"}

    def __call__(self, gh, url, raw=False):
        self.calls.append(url)
        path, _, query = url.partition("?")
        params = dict(p.split("=", 1) for p in query.split("&") if p)
        if path == "/repos/o/r":
            return {"default_branch": "main"}
        if path == "/repos/o/r/actions/workflows":
            return {"workflows": [{"id": 7, "name": "CI", "path": ".github/workflows/ci.yml", "state": "active"}]}
        if path == "/repos/o/r/actions/workflows/7/runs":
            match = [r for r in self.runs if r["event"] == params.get("event", r["event"]) and r["head_branch"] == params.get("branch", r["head_branch"])]
            return {"total_count": len(match), "workflow_runs": match if params["page"] == "1" else []}
        if path.endswith("/jobs") and path.startswith("/repos/o/r/actions/runs/"):
            run_id = int(path.split("/")[-2])
            long = dict(job("build-and-test (3.13)", "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z", "2026-11-30T10:50:00Z"), id=run_id * 10)
            short = dict(job("platform-skips (3.13)", "2026-11-30T10:00:00Z", "2026-11-30T10:00:10Z", "2026-11-30T10:01:00Z"), id=run_id * 10 + 1)
            return {"jobs": [long, short]}
        if path.endswith("/artifacts"):
            return {"artifacts": []}
        if path.endswith("/logs"):
            job_id = int(path.split("/")[-2])
            run = next(r for r in self.runs if r["id"] == job_id // 10)
            if run["id"] not in self.targets:
                raise cb.urllib.error.HTTPError(url, 410, "Gone", None, None)  # type: ignore[arg-type]
            if job_id % 10 == 0:
                return b"no checkout here\n"
            return checkout_log(self.targets[run["id"]], sha=run["head_sha"]).encode()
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
    assert sorted(meta["run_ids"]) == [101, 102, 103, 104]
    summary = cb.summarise(cb.load(out))
    assert {g["kind"] for g in summary["groups"]} == {"main", "branch", "tag", "push-unknown"}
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


def test_collect_selects_each_push_as_the_kind_its_report_gives_it(tmp_path, monkeypatch):
    # R3-F2, R3-F3: the evidence read while selecting is recorded with the run
    # and decides its kind in the report; no current-refs snapshot is read.
    fake = fake_github()
    monkeypatch.setattr(cb.GitHub, "request", lambda gh, url, raw=False: fake(gh, url, raw))
    monkeypatch.setenv("GH_TOKEN", "test")
    out = tmp_path / "ci-baseline"
    assert cb.main(["collect", "--repo", "o/r", "--out", str(out)]) == 0
    assert not (out / "refs.json").exists()
    assert not any(u.partition("?")[0] in ("/repos/o/r/tags", "/repos/o/r/branches") for u in fake.calls)
    recorded = {run_id: json.loads((out / "runs" / f"{run_id}.json").read_text())["ref_evidence"] for run_id in (101, 102, 103, 104)}
    assert {k: v["type"] for k, v in recorded.items()} == {101: "branch", 102: "branch", 103: "tag", 104: None}
    # Every job's log was read; the short job's states the event ref, the long one's nothing.
    assert recorded[101] == {"rule": cb.EVIDENCE_RULE, "type": "branch", "conflict": False, "jobs": [1011], "read": [1011, 1010], "unread": []}
    summary = cb.summarise(cb.load(out))
    kinds = {r["id"]: g["kind"] for g in summary["groups"] for r in g["provenance"]}
    assert kinds == {101: "main", 102: "branch", 103: "tag", 104: "push-unknown"}
    scan = json.loads((out / "scan.json").read_text())["CI"]
    by_kind = {c["kind"]: c for c in scan}
    assert by_kind["main"]["others_seen"] == {"tag": 1}
    assert (by_kind["tag"]["kept"], by_kind["branch"]["kept"], by_kind["push-unknown"]["kept"]) == (1, 1, 1)
    # Each log is downloaded once, though the run was classified before it was saved.
    logs = [u for u in fake.calls if u.endswith("/logs")]
    assert len(logs) == len(set(logs))
    assert (out / "logs" / "101" / "1010.txt").exists()


class fake_github_with_misleading_checkouts(fake_github):
    """`fake_github` and two pushes whose first-read checkout is not the event ref's (R4-F1).

    105 pushed the ref `x`: its short job's checkout fetched `x` as a branch,
    its long job's as a tag. 106 was a tag `y`: its short job checked out the
    branch `y` by name, and its long job has no checkout.
    """

    def __init__(self):
        super().__init__()
        self.runs = [r for r in self.runs if r["id"] == 101]
        self.runs += [dict(self.runs[0], id=105, head_branch="x", head_sha="5" * 40), dict(self.runs[0], id=106, head_branch="y", head_sha="6" * 40)]
        self.special = {
            1050: checkout_log("refs/tags/x", sha="5" * 40),
            1051: checkout_log("refs/remotes/origin/x", sha="5" * 40),
            1060: "no checkout here\n",
            1061: checkout_log("refs/remotes/origin/y", sha="6" * 40, ref="refs/heads/y"),
        }

    def __call__(self, gh, url, raw=False):
        path = url.partition("?")[0]
        if path.endswith("/logs") and int(path.split("/")[-2]) in self.special:
            self.calls.append(url)
            return self.special[int(path.split("/")[-2])].encode()
        return super().__call__(gh, url, raw)


def test_collect_reads_a_pushs_kind_only_from_consistent_statements_of_its_event_ref(tmp_path, monkeypatch):
    fake = fake_github_with_misleading_checkouts()
    monkeypatch.setattr(cb.GitHub, "request", lambda gh, url, raw=False: fake(gh, url, raw))
    monkeypatch.setenv("GH_TOKEN", "test")
    out = tmp_path / "ci-baseline"
    assert cb.main(["collect", "--repo", "o/r", "--out", str(out)]) == 0
    recorded = {run_id: json.loads((out / "runs" / f"{run_id}.json").read_text())["ref_evidence"] for run_id in (101, 105, 106)}
    assert {k: (v["type"], v["conflict"], v["jobs"]) for k, v in recorded.items()} == {
        101: ("branch", False, [1011]),
        # The short job's branch checkout alone said `branch`; the long job's tag checkout contradicts it.
        105: (None, True, [1051, 1050]),
        # A checkout given a ref is no statement of the event ref, so nothing states it.
        106: (None, False, []),
    }
    scan = {c["kind"]: c for c in json.loads((out / "scan.json").read_text())["CI"]}
    assert (scan["branch"]["kept"], scan["tag"]["kept"], scan["push-unknown"]["kept"]) == (0, 0, 2)
    # The report gives each push the kind it was selected as, and agrees with
    # reading all of the run's saved logs.
    data = cb.load(out)
    kinds = {r["id"]: g["kind"] for g in cb.summarise(data)["groups"] for r in g["provenance"]}
    assert kinds == {101: "main", 105: "push-unknown", 106: "push-unknown"}
    for record in data["runs"]:
        assert cb.ref_type_from_logs(record["run"], record["parsed_logs"].values()) == record["ref_evidence"]["type"]


def test_collect_without_logs_keeps_the_logs_that_decided_a_pushs_kind(tmp_path, monkeypatch):
    fake = fake_github()
    monkeypatch.setattr(cb.GitHub, "request", lambda gh, url, raw=False: fake(gh, url, raw))
    monkeypatch.setenv("GH_TOKEN", "test")
    out = tmp_path / "ci-baseline"
    assert cb.main(["collect", "--repo", "o/r", "--out", str(out), "--no-logs"]) == 0
    # Every log read for the evidence is kept; that is every job's log of a push.
    assert sorted(p.name for p in (out / "logs" / "101").iterdir()) == ["1010.txt", "1011.txt"]
    kinds = {r["id"]: g["kind"] for g in cb.summarise(cb.load(out))["groups"] for r in g["provenance"]}
    assert kinds == {101: "main", 102: "branch", 103: "tag", 104: "push-unknown"}


def test_markdown_relabels_an_older_collections_push_query_recorded_as_tag(tmp_path):
    root = write_collection(tmp_path)
    old = {"kind": "tag", "query": {"event": "push"}, "available": 11, "scanned": 180, "kept": 10, "stopped": "found", "truncated": False}
    (root / "scan.json").write_text(json.dumps({"CI": [old]}))
    text = cb.markdown(cb.summarise(cb.load(root)))
    # An older scan.json counted no runs seen: shown as unknown.
    assert "| CI | push (recorded as `tag` by an older collector) | 10 | ? | 11 | 180 | found | - |" in text
