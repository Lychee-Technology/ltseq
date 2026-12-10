"""Continuous CI performance reporting: tools/ci_report.py and ci.yml's `ci-report` job (#445).

The tool reads GitHub, which tests cannot; what it computes is done by pure
functions over API records, logs and JUnit reports, tested here on
hand-written ones, and `run` is exercised end to end against a fake API. A
run on GitHub is still the only test of the API's real answers
(docs/CI_REPORTING.md says what was and was not observed there).
"""

from __future__ import annotations

import importlib.util
import io
import json
import re
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
CI_YML = REPO_ROOT / ".github" / "workflows" / "ci.yml"

spec = importlib.util.spec_from_file_location("ci_report", REPO_ROOT / "tools" / "ci_report.py")
assert spec is not None and spec.loader is not None
cr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cr)

START = "2026-12-01T10:00:00Z"
REPO_ID = 42


BASE = [START]


def at(seconds: float) -> str:
    """An API timestamp `seconds` after the start of the run being built (START unless `summary` says otherwise)."""
    base = datetime.fromisoformat(BASE[0].replace("Z", "+00:00"))
    return (base + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


SPECS = cr.workflow_suites(CI_YML.read_text())


def suite_steps(name, start, end, conclusion):
    """A job's steps: its cache step, then each report's test and upload steps as ci.yml names them.

    In a failed job the first test step failed and the later ones were
    skipped; every upload step runs unless the run was cancelled.
    """
    steps = [{"name": "Cache Cargo", "conclusion": "success", "started_at": at(start), "completed_at": at(start + 10)}]
    expected = cr.expected_suites([{"name": name}], SPECS)
    if not expected:
        return steps + [{"name": "Run tests", "conclusion": conclusion, "started_at": at(start + 10), "completed_at": at(end)}]
    span = (end - start - 10) / len(expected)
    t = start + 10
    for i, e in enumerate(expected):
        ran = conclusion if i == 0 else ("success" if conclusion == "success" else "skipped")
        steps.append({"name": e["test_step"], "conclusion": ran, "started_at": at(t), "completed_at": at(t + span - 5)})
        steps.append({"name": e["upload_step"], "conclusion": "success", "started_at": at(t + span - 5), "completed_at": at(t + span)})
        t += span
    return steps


def job(jid, name, start, end, conclusion="success", created=0, labels=("ubuntu-latest",), steps=None, status="completed"):
    return {
        "id": jid,
        "name": name,
        "status": status,
        "conclusion": conclusion if status == "completed" else None,
        "created_at": at(created),
        "started_at": at(start),
        "completed_at": at(end) if status == "completed" else None,
        "labels": list(labels),
        "steps": steps if steps is not None else suite_steps(name, start, end, conclusion),
    }


def ci_jobs(macos_end=1800, gate_status="completed", failure=None):
    """A run of ci.yml's jobs: macOS ends last of the suites, so platform-skips waits for it."""
    jobs = [
        job(1, "build-and-test (3.13)", 5, 1500, "failure" if failure == 1 else "success"),
        job(2, "build-and-test (3.14)", 6, 1400),
        job(3, "macos (3.13)", 20, macos_end, labels=("macos-15",)),
        job(4, "macos (3.14)", 25, macos_end - 100, labels=("macos-15",)),
        job(5, "memory-harness", 4, 900),
        job(6, "platform-skips (3.13)", macos_end + 10, macos_end + 40, steps=[]),
        job(7, "platform-skips (3.14)", macos_end - 80, macos_end - 50, steps=[]),
        job(8, "ci-gate", macos_end + 50, macos_end + 60, "failure" if failure else "success", steps=[]),
        job(9, "ci-report", macos_end + 70, macos_end + 70, status="in_progress", steps=[]),
    ]
    if gate_status != "completed":
        jobs[7] = job(8, "ci-gate", macos_end + 50, 0, status=gate_status, steps=[])
    return jobs


def run_record(run_id=100, event="pull_request", branch="feature", attempt=1, head_repo=REPO_ID, created=START):
    return {
        "id": run_id,
        "name": "CI",
        "event": event,
        "head_branch": branch,
        "head_sha": f"{run_id:040x}",
        "run_attempt": attempt,
        "created_at": created,
        "run_started_at": created,
        "conclusion": None,
        "html_url": f"https://github.com/o/r/actions/runs/{run_id}",
        "repository": {"id": REPO_ID, "full_name": "o/r"},
        "head_repository": {"id": head_repo, "full_name": "o/r" if head_repo == REPO_ID else "fork/r"},
    }


def metrics_log(state="exact", ref="refs/pull/7/merge", sha=None, cpus="4 AMD EPYC 7763"):
    lines = [
        "2026-12-01T10:00:01.0000000Z ##[group]Run echo \"runner-cpus: $(nproc)\"",
        f"2026-12-01T10:00:02.0000000Z runner-cpus: {cpus}",
        "2026-12-01T10:00:03.0000000Z ##[group]Run case \"$CACHE_OUTCOME:$CACHE_HIT\" in",
        f"2026-12-01T10:00:04.0000000Z ci-metrics: cargo-cache={state} cargo-cache-outcome=success cargo-cache-hit=true "
        f"target_kib=2048 registry_kib=100 git_kib=0 ref={ref} sha={sha or 'x'}",
    ]
    return "\n".join(lines) + "\n"


NEEDS = cr.workflow_needs(CI_YML.read_text())


def junit(*cases: tuple[str, str, float, str | None]) -> str:
    """A JUnit report: (classname, name, time, outcome) with outcome None, "failure", "collection", "skipped:REASON" or "xfail:REASON"."""
    body = []
    for classname, name, took, outcome in cases:
        inner = ""
        if outcome == "failure":
            inner = '<failure message="boom">trace</failure>'
        elif outcome == "collection":
            # How pytest records a file it could not collect.
            inner = '<error message="collection failure">ImportError</error>'
        elif outcome and outcome.startswith("skipped:"):
            inner = f'<skipped type="pytest.skip" message="{outcome[8:]}"/>'
        elif outcome and outcome.startswith("xfail:"):
            inner = f'<skipped type="pytest.xfail" message="{outcome[6:]}"/>'
        body.append(f'<testcase classname="{classname}" name="{name}" time="{took}">{inner}</testcase>')
    return f'<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest">{"".join(body)}</testsuite></testsuites>'


SUITE = junit(
    ("py-ltseq.tests.test_a", "test_one", 1.5, None),
    ("py-ltseq.tests.test_a", "test_two", 0.5, "skipped:needs duckdb"),
    ("py-ltseq.tests.test_b.TestX", "test_three[p]", 10.0, None),
)


def reports_for(jobs, suites, specs=None):
    """The run's JUnit artifacts: one per suite, uploaded when the job expected to upload it ended."""
    by_suite = {e["suite"]: e["job"] for e in cr.expected_suites(jobs, specs or SPECS)}
    out = {}
    for name in suites:
        uploader = by_suite.get(name)
        out[name] = {"created_at": (uploader or {}).get("completed_at") or START, "state": "read"}
    return out


def summary(
    run_id=100, wall_end=1800, created=START, kind_event="pull_request", branch="feature", state="exact", suites=None, failure=None, missing=(), specs=None
):
    """A run of ci.yml whose every expected report was uploaded (`suites` replaces some, `missing` leaves some out)."""
    specs = specs or SPECS
    run = run_record(run_id, kind_event, branch, created=created)
    BASE[0] = created
    try:
        jobs = ci_jobs(wall_end, failure=failure)
    finally:
        BASE[0] = START
    sha = run["head_sha"]
    ref = "refs/heads/main" if kind_event == "push" else "refs/pull/7/merge"
    logs = {j["id"]: metrics_log(state, ref, sha) for j in jobs if j["id"] in (1, 2, 3, 4, 5)}
    logs.update({j["id"]: "" for j in jobs if j["id"] in (6, 7, 8)})
    found = {e["suite"]: cr.suite_summary(SUITE) for e in cr.expected_suites(jobs, specs)}
    found.update(suites or {})
    for name in missing:
        found.pop(name, None)
    return cr.summarise_run(run, jobs, logs, found, NEEDS, reports=reports_for(jobs, found, specs), specs=specs)


# --------------------------------------------------------------------------
# The workflow's needs and the critical path
# --------------------------------------------------------------------------


def test_the_needs_of_ci_yml():
    assert NEEDS["platform-skips"] == ["build-and-test", "macos"]
    assert NEEDS["ci-gate"] == ["build-and-test", "macos", "platform-skips", "memory-harness"]
    assert NEEDS["ci-report"] == ["ci-gate"]
    assert NEEDS["build-and-test"] == []


def test_the_needs_reader_takes_a_scalar_a_flow_list_and_a_block_list():
    text = """name: x
on: push
jobs:
  a:
    runs-on: x
  b:
    needs: a  # a comment
  c:
    needs: ['a', "b"]
  d:
    needs:
      - b
      - c
    steps:
      - run: echo needs
outputs: {}
"""
    assert cr.workflow_needs(text) == {"a": [], "b": ["a"], "c": ["a", "b"], "d": ["b", "c"]}


def test_the_critical_path_walks_back_through_what_each_job_waited_for():
    path = cr.critical_path(ci_jobs()[:8], NEEDS, START)
    names = [link["name"] for link in path["jobs"]]
    # The gate waited for platform-skips (3.13), which waited for macos
    # (3.13), the later of its two needs to end.
    assert names == ["macos (3.13)", "platform-skips (3.13)", "ci-gate"]
    assert path["total_s"] == 1860
    assert sum(link["wait_s"] + link["execution_s"] for link in path["jobs"]) == path["total_s"]
    assert path["jobs"][0]["wait_s"] == 20  # from the attempt's start


def test_the_critical_path_is_unknown_for_a_job_the_workflow_does_not_name():
    jobs = ci_jobs()[:8] + [job(10, "renamed job", 1, 2)]
    path = cr.critical_path(jobs, NEEDS, START)
    assert path["jobs"] is None and "renamed job" in path["reason"]
    assert cr.critical_path(ci_jobs()[:8], None, START)["jobs"] is None


@pytest.mark.parametrize(
    "states, expected",
    [
        (["exact", "exact"], "exact"),
        (["exact", "partial"], "partial"),
        (["partial", "cold", "unknown"], "cold"),
        (["exact", "unattempted"], "unknown"),
        (["exact", None], "unknown"),
        ([], "unknown"),
    ],
)
def test_the_cache_class_is_the_worst_jobs(states, expected):
    assert cr.cache_class(states) == expected


# --------------------------------------------------------------------------
# Suites and the run summary
# --------------------------------------------------------------------------


def test_a_suite_counts_tests_failures_skips_and_files():
    s = cr.suite_summary(
        junit(
            ("py-ltseq.tests.test_a", "test_one", 1.5, None),
            ("py-ltseq.tests.test_a", "test_two", 0.5, "skipped:needs duckdb"),
            ("py-ltseq.tests.test_b.TestX", "test_three[p]", 10.0, "failure"),
            ("py-ltseq.tests.test_b.TestX", "test_four", 0.1, "xfail:#239"),
        )
    )
    assert s["tests"] == 4
    assert s["counts"] == {"failure": 1, "passed": 1, "skipped": 1, "xfail": 1}
    assert s["test_time_s"] == pytest.approx(12.1)
    assert s["failed"] == ["py-ltseq/tests/test_b.py::TestX::test_three[p]"] and s["failed_total"] == 1
    assert s["slowest"][0] == {"node": "py-ltseq/tests/test_b.py::TestX::test_three[p]", "seconds": 10.0}
    assert {(k["status"], k["reason"], k["count"]) for k in s["skips"]} == {("skipped", "needs duckdb", 1), ("xfail", "#239", 1)}
    assert set(s["files"]) == {"py-ltseq/tests/test_a.py", "py-ltseq/tests/test_b.py"}
    assert s["files"]["py-ltseq/tests/test_a.py"]["tests"] == 2


def test_a_files_digest_depends_on_its_node_ids_not_their_order_or_times():
    a = cr.suite_summary(junit(("t.test_a", "x", 1, None), ("t.test_a", "y", 2, None)))
    b = cr.suite_summary(junit(("t.test_a", "y", 9, None), ("t.test_a", "x", 9, None)))
    c = cr.suite_summary(junit(("t.test_a", "x", 1, None), ("t.test_a", "z", 2, None)))
    assert a["files"]["t/test_a.py"]["digest"] == b["files"]["t/test_a.py"]["digest"]
    assert a["files"]["t/test_a.py"]["digest"] != c["files"]["t/test_a.py"]["digest"]


@pytest.mark.parametrize("decl", ['<!DOCTYPE x [<!ENTITY a "b">]>', '<!ENTITY a "b">'])
def test_a_report_declaring_entities_is_refused(decl):
    with pytest.raises(ValueError):
        cr.suite_summary(f'<?xml version="1.0"?>{decl}<testsuites/>')


LAUGHS = (
    '<?xml version="1.0" encoding="{enc}"?>'
    '<!DOCTYPE testsuites [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">'
    '<!ENTITY c "&b;&b;&b;&b;&b;&b;&b;&b;&b;&b;">]>'
    '<testsuites><testsuite><testcase classname="t.test_a" name="&c;" time="1"/></testsuite></testsuites>'
)
# (codec the bytes are written in, encoding the declaration names)
ENCODINGS = [("utf-16", "UTF-16"), ("utf-8-sig", "UTF-8"), ("utf-8", "UTF-8"), ("latin-1", "ISO-8859-1"), ("utf-16", "UTF-8")]


@pytest.mark.parametrize("codec, declared", ENCODINGS)
def test_a_report_declaring_entities_is_refused_in_any_encoding(codec, declared):
    # R3-F3: a pattern over the bytes missed `<!DOCTYPE` in UTF-16, which
    # ElementTree decodes and whose entities it expands; the parser refuses it.
    import xml.etree.ElementTree as ET

    data = LAUGHS.format(enc=declared).encode(codec)
    if codec == "utf-16" and declared == "UTF-16":
        # The regression: the standard parser accepts this document and expands its entities.
        assert len(ET.fromstring(data).find(".//testcase").get("name")) == 1000
    with pytest.raises(ValueError):
        cr.suite_summary(data)
    with pytest.raises(ValueError):
        cr.parse_report(data)


@pytest.mark.parametrize("codec, declared", ENCODINGS[:4])
def test_a_report_in_another_encoding_is_read(codec, declared):
    text = junit(("py-ltseq.tests.test_a", "test_é", 1.5, None), ("py-ltseq.tests.test_a", "b&amp;c", 0.5, "skipped:x &lt; y"))
    data = text.replace('encoding="utf-8"', f'encoding="{declared}"').encode(codec)
    s = cr.suite_summary(data)
    assert s["tests"] == 2 and s["counts"] == {"passed": 1, "skipped": 1}
    assert s["slowest"][0]["node"] == "py-ltseq/tests/test_a.py::test_é"
    assert s["skips"] == [{"status": "skipped", "reason": "x < y", "count": 1}]
    assert s == cr.suite_summary(text)


@pytest.mark.parametrize("data", [b"<testsuites>", b"<a>&undeclared;</a>", b"\xff\xfe<\x00", b""])
def test_a_report_that_is_not_well_formed_is_a_value_error(data):
    with pytest.raises(ValueError):
        cr.suite_summary(data)


def test_the_summary_of_a_run_reporting_itself():
    s = summary()
    assert s["schema"] == cr.SCHEMA
    assert s["kind"] == "pr" and s["conclusion"] == "success" and s["conclusion_source"] == "jobs"
    # The reporting job is still running: it is left out of every figure.
    assert s["excluded_jobs"] == [{"name": "ci-report", "status": "in_progress"}]
    assert "ci-report" not in s["shape"]
    assert s["wall_s"] == 1860 and s["first_feedback_s"] == 1860
    assert s["critical_path"]["total_s"] == s["wall_s"]
    assert s["runner_minutes"]["macos"] == 30 + 28  # 1780 s and 1675 s, each rounded up
    assert s["queue"]["max_s"] == 1850  # the gate was created at the start and started at the end
    assert s["cache"] == "exact"
    by_name = {j["name"]: j for j in s["jobs"]}
    assert by_name["macos (3.13)"]["cache"]["state"] == "exact"
    assert by_name["macos (3.13)"]["cache"]["target_kib"] == 2048
    assert by_name["build-and-test (3.13)"]["runner_cpus"] == {"count": 4, "model": "AMD EPYC 7763"}
    assert by_name["ci-gate"]["cache"] is None
    assert s["same_repository"] is True
    assert s["cohort"] == {"workflow": "CI", "kind": "pr", "shape": s["shape"], "cache": "exact"}
    json.dumps(s)


def test_a_push_to_main_is_main_from_its_own_logs():
    assert summary(kind_event="push", branch="main")["kind"] == "main"


def test_a_failed_run_lists_its_failures():
    suites = {"pytest-linux-py3.13": cr.suite_summary(junit(("t.test_a", "x", 1, "failure")))}
    s = summary(failure=1, suites=suites)
    assert s["conclusion"] == "failure"
    assert s["first_feedback_s"] == 1500
    assert [j["name"] for j in s["failures"]["jobs"]] == ["build-and-test (3.13)", "ci-gate"]
    assert s["failures"]["jobs"][0]["steps"] == ["Run tests"]
    assert s["failures"]["tests"] == {"pytest-linux-py3.13": ["t/test_a.py::x"]}


def test_a_job_without_a_readable_log_makes_the_cache_unknown():
    run = run_record()
    jobs = ci_jobs()
    logs = {j["id"]: metrics_log() for j in jobs if j["id"] in (1, 2, 3, 4)}
    logs[5] = None
    s = cr.summarise_run(run, jobs, logs, {}, NEEDS)
    assert s["cache"] == "unknown"


def test_a_partial_rerun_has_no_run_level_figures():
    run = run_record(attempt=2)
    run["run_started_at"] = at(3600)
    jobs = ci_jobs()
    # Only the gate ran again; the rest was carried over.
    jobs[7] = job(8, "ci-gate", 3700, 3710, created=3600, steps=[])
    s = cr.summarise_run(run, jobs, {}, {}, NEEDS)
    assert s["attempt_scope"] == "partial"
    assert s["wall_s"] is None and s["critical_path"]["jobs"] is None
    assert not [f for f in cr.figures(s) if f.startswith("run:")]


def test_a_readable_log_without_a_cache_result_makes_the_cache_unknown():
    # R1-F4: one job states an exact hit, another's log is readable but says
    # nothing about its cache step; the run is not "exact".
    run = run_record()
    jobs = ci_jobs()
    logs = {j["id"]: metrics_log() for j in jobs if j["id"] in (1, 2, 3, 4)}
    logs[5] = "2026-12-01T10:00:01.0000000Z ##[group]Run cargo build\n2026-12-01T10:00:02.0000000Z    Compiling ltseq v0.1.0\n"
    s = cr.summarise_run(run, jobs, logs, {}, NEEDS)
    assert s["cache"] == "unknown"
    memory = next(j for j in s["jobs"] if j["name"] == "memory-harness")
    assert memory["log"] is True and memory["cache"] is None


def rerun_only_jobs():
    """Attempt 2 of a run that re-ran only build-and-test (3.13) and what needs it: its job list holds those alone."""
    return [
        job(11, "build-and-test (3.13)", 3610, 5000, created=3600),
        job(12, "platform-skips (3.13)", 5010, 5040, created=3600, steps=[]),
        job(18, "ci-gate", 5050, 5060, created=3600, steps=[]),
        job(19, "ci-report", 5070, 5070, created=3600, status="in_progress", steps=[]),
    ]


def every_attempts_jobs():
    first = [{**j, "run_attempt": 1} for j in ci_jobs(failure=1)]
    return first + [{**j, "run_attempt": 2} for j in rerun_only_jobs()]


def test_a_rerun_listing_only_the_jobs_it_reran_is_partial():
    # R1-F1: nothing in the attempt's own list was carried over, yet it is
    # not the whole run; the jobs of every attempt show what it lacks.
    run = run_record(attempt=2)
    run["run_started_at"] = at(3600)
    jobs = rerun_only_jobs()
    logs = {11: metrics_log(), 12: "", 18: ""}
    s = cr.summarise_run(run, jobs, logs, {}, NEEDS, run_jobs=every_attempts_jobs())
    assert s["attempt_scope"] == "partial"
    assert s["missing_jobs"] == ["build-and-test (3.14)", "macos", "macos (3.13)", "macos (3.14)", "memory-harness", "platform-skips (3.14)"]
    assert "lacks" in s["attempt_note"]
    assert s["wall_s"] is None and s["first_feedback_s"] is None and s["runner_minutes"] is None
    assert s["critical_path"]["jobs"] is None and "partial" in s["critical_path"]["reason"]
    assert not [f for f in cr.figures(s) if f.startswith("run:")]
    assert s["inventory"]["complete"] is False
    # Without the jobs of every attempt a re-run cannot be told whole.
    unknown = cr.summarise_run(run, jobs, logs, {}, None)
    assert unknown["attempt_scope"] == "unknown" and unknown["wall_s"] is None


def test_a_first_attempt_lacking_a_job_the_workflow_names_is_partial():
    jobs = [j for j in ci_jobs() if j["name"] != "memory-harness"]
    s = cr.summarise_run(run_record(), jobs, {}, {}, NEEDS)
    assert s["attempt_scope"] == "partial" and s["missing_jobs"] == ["memory-harness"]
    assert s["wall_s"] is None


def test_a_rerun_of_every_job_is_full():
    run = run_record(attempt=2)
    run["run_started_at"] = at(0)
    first = [{**j, "run_attempt": 1} for j in ci_jobs()]
    again = [{**j, "run_attempt": 2} for j in ci_jobs()]
    s = cr.summarise_run(run, again, {}, {}, NEEDS, run_jobs=first + again)
    assert s["attempt_scope"] == "full" and s["missing_jobs"] == [] and s["wall_s"] == 1860


def test_an_incomplete_attempt_is_never_a_baseline():
    past = history(6)
    for h in past:
        h["attempt_scope"] = "partial"
    assert cr.baseline(summary(), past) == []
    assert all(r["verdict"] == "insufficient history" for r in cr.compare(summary(wall_end=3000), past))


# --------------------------------------------------------------------------
# Comparing with the cohort
# --------------------------------------------------------------------------


def history(n, wall_end=1800, **kw):
    """n earlier runs of the same cohort, an hour apart, before the current run."""
    return [summary(run_id=10 + i, wall_end=wall_end + i, created=f"2026-11-{10 + i:02d}T10:00:00Z", **kw) for i in range(n)]


def verdicts(rows):
    return {r["figure"]: r["verdict"] for r in rows}


def test_too_little_history_compares_nothing():
    rows = cr.compare(summary(), history(cr.MIN_BASELINE - 1))
    assert rows and all(r["verdict"] == "insufficient history" for r in rows)


def test_a_slower_run_is_flagged_and_an_unchanged_one_is_not():
    past = history(8)
    same = verdicts(cr.compare(summary(wall_end=1803), past))
    assert same["run: wall"] == "within"
    slow = verdicts(cr.compare(summary(wall_end=3000), past))
    assert slow["run: wall"] == "slower"
    assert slow["job: macos (3.13)"] == "slower"
    assert slow["job: build-and-test (3.13)"] == "within"


def test_a_figure_is_flagged_only_past_both_margins():
    past = history(6)
    # macOS 3.13 ran ~1780 s; +200 s is past the 120 s floor but not 25 %.
    rows = verdicts(cr.compare(summary(wall_end=2000), past))
    assert rows["job: macos (3.13)"] == "within"
    # A 10 s step doubling passes 25 % but not the floor.
    tiny = [summary(run_id=10 + i, created=f"2026-11-{10 + i:02d}T10:00:00Z") for i in range(6)]
    rows = verdicts(cr.compare(summary(), tiny))
    assert rows["step: macos (3.13) / Cache Cargo"] == "within"


def test_another_cohort_is_not_a_baseline():
    cold = history(8, wall_end=3000, state="cold")
    rows = cr.compare(summary(wall_end=3000), cold)
    assert all(r["verdict"] == "insufficient history" for r in rows)
    assert cr.baseline(summary(), cold) == []


def test_failed_runs_give_no_run_level_baseline_but_their_green_jobs_count():
    failed = history(6, failure=1)
    rows = {r["figure"]: r for r in cr.compare(summary(), failed)}
    assert rows["run: wall"]["n"] == 0
    assert rows["job: macos (3.13)"]["n"] == 6
    assert rows["job: build-and-test (3.14)"]["verdict"] == "within"


def test_a_later_run_is_never_a_baseline():
    later = [summary(run_id=10 + i, created=f"2026-12-{10 + i:02d}T10:00:00Z") for i in range(6)]
    assert cr.baseline(summary(), later) == []


FOUR_TESTS = junit(
    ("py-ltseq.tests.test_a", "test_one", 1.5, None),
    ("py-ltseq.tests.test_a", "test_two", 0.5, "skipped:needs duckdb"),
    ("py-ltseq.tests.test_b.TestX", "test_three[p]", 10.0, None),
    ("py-ltseq.tests.test_c", "test_new", 1, None),
)
EXPECTED = sorted(e["suite"] for e in cr.expected_suites(ci_jobs(), SPECS))


def without_memory_harness_report():
    """ci.yml's expected reports after a change that stops uploading the memory harness's."""
    specs = json.loads(json.dumps(SPECS))
    specs["memory-harness"]["suites"] = []
    return specs


def test_ci_yml_names_a_test_step_for_every_report_it_uploads():
    # The expected suites come from the workflow file, not from what a run
    # happened to upload: every pytest-* upload is one, with the step that
    # writes its report.
    text = CI_YML.read_text().splitlines()
    uploads = [
        line.strip()[len("name: ") :]
        for i, line in enumerate(text)
        if line.strip().startswith("name: " + cr.JUNIT_PREFIX) and any("actions/upload-artifact" in prev for prev in text[max(0, i - 3) : i])
    ]
    templates = [s["artifact"] for spec in SPECS.values() for s in spec["suites"]]
    assert sorted(templates) == sorted(uploads) and len(uploads) == 4
    assert all(s["test_step"] and s["upload_step"] for spec in SPECS.values() for s in spec["suites"])
    assert EXPECTED == [
        "pytest-linux-py3.13",
        "pytest-linux-py3.14",
        "pytest-macos-py3.13",
        "pytest-macos-py3.14",
        "pytest-memory",
        "pytest-tutorials-linux-py3.13",
        "pytest-tutorials-linux-py3.14",
    ]


def test_a_green_run_with_every_report_has_a_complete_inventory():
    s = summary()
    assert s["inventory"]["complete"] is True and s["inventory"]["reasons"] == []
    assert sorted(s["inventory"]["suites"]) == EXPECTED
    assert all(e["complete"] for e in s["inventory"]["suites"].values())


def test_the_inventory_is_compared_with_the_latest_main_run():
    old_main = summary(run_id=1, kind_event="push", branch="main", created="2026-11-01T10:00:00Z")
    new_main = summary(run_id=2, kind_event="push", branch="main", created="2026-11-02T10:00:00Z", suites={"pytest-linux-py3.13": cr.suite_summary(FOUR_TESTS)})
    # The pull request removes a test and stops uploading the memory harness's report.
    specs = without_memory_harness_report()
    pr = summary(missing=["pytest-memory"], specs=specs)
    assert pr["inventory"]["complete"] is True
    assert cr.inventory_reference(pr, [old_main, new_main])["run_id"] == 2
    changes = {c["suite"]: c for c in cr.inventory_changes(pr, new_main)}
    linux = changes["pytest-linux-py3.13"]
    assert (linux["tests_before"], linux["tests_after"], linux["dropped"]) == (4, 3, True)
    assert linux["files_removed"] == ["py-ltseq/tests/test_c.py"] and not linux["files_changed"]
    assert changes["pytest-memory"]["dropped"] is True and changes["pytest-memory"]["tests_after"] is None
    assert set(changes) == {"pytest-linux-py3.13", "pytest-memory"}
    assert cr.inventory_unavailable(pr, new_main) == []
    assert cr.inventory_changes(pr, summary(run_id=3, created="2026-11-03T10:00:00Z", missing=["pytest-memory"], specs=specs)) == []


def main_run(run_id, created, failure=None, suites=None, missing=()):
    return summary(
        run_id=run_id,
        kind_event="push",
        branch="main",
        created=created,
        failure=failure,
        suites={k: cr.suite_summary(v) for k, v in (suites or {"pytest-linux-py3.13": FOUR_TESTS}).items()},
        missing=missing,
    )


def assert_not_compared(pr, reference, suite, reason):
    """The suite is listed as not compared, with the reason, and never as fewer tests."""
    assert pr["inventory"]["complete"] is False
    assert suite not in {c["suite"] for c in cr.inventory_changes(pr, reference)}
    [entry] = [u for u in cr.inventory_unavailable(pr, reference) if u["suite"] == suite]
    assert reason in entry["reason"]
    result = cr.trend(pr, [reference])
    assert result["inventory_reference"] == reference["run_id"]
    text = cr.markdown(pr, [reference], result)
    assert "Not compared" in text
    assert not [line for line in text.splitlines() if line.startswith(f"| {cr.cell(suite)} |") and "fewer tests" in line]
    assert cr.inventory_reference(summary(run_id=900, created="2026-12-02T10:00:00Z", kind_event="push", branch="main"), [pr]) is None


def test_a_failed_test_steps_readable_report_is_not_compared():
    # R2-F1: the step that wrote the Linux report failed; the report it left
    # is readable and holds 3 tests where main had 4, but whether every test
    # ran is unknown, so it is not "fewer tests". The tutorial step after it
    # never ran, so its suite is unknown too.
    reference = main_run(2, "2026-11-02T10:00:00Z")
    pr = summary(failure=1)
    assert_not_compared(pr, reference, "pytest-linux-py3.13", "its test step ended failure")
    assert_not_compared(pr, reference, "pytest-tutorials-linux-py3.13", "its test step ended skipped")
    # The suites with evidence are still compared.
    assert pr["inventory"]["suites"]["pytest-macos-py3.13"]["complete"] is True


def test_a_report_recording_a_collection_error_is_not_compared():
    # R2-F1: pytest wrote a readable report of the files it could collect.
    broken = cr.suite_summary(junit(("py-ltseq.tests.test_a", "test_one", 1.5, None), ("", "py-ltseq.tests.test_b", 0, "collection")))
    assert broken["collection_errors"] == 1
    reference = main_run(2, "2026-11-02T10:00:00Z")
    pr = summary(suites={"pytest-linux-py3.13": broken})
    assert_not_compared(pr, reference, "pytest-linux-py3.13", "collection error")


def test_a_missing_report_on_a_green_run_is_not_a_removal():
    # R2-F1: the upload step succeeded but uploaded nothing (an upload that
    # matches no file only warns); the run is green.
    reference = main_run(2, "2026-11-02T10:00:00Z")
    pr = summary(missing=["pytest-memory"])
    assert pr["conclusion"] == "success"
    assert_not_compared(pr, reference, "pytest-memory", "no report was uploaded")


def test_an_unreadable_report_is_unavailable_even_in_a_green_run():
    reference = main_run(2, "2026-11-02T10:00:00Z")
    pr = summary()
    pr_suites = dict(pr["suites"])
    del pr_suites["pytest-memory"]
    jobs = ci_jobs()
    reports = reports_for(jobs, pr["suites"])
    reports["pytest-memory"]["state"] = "unreadable"
    logs = {j["id"]: metrics_log() for j in jobs if j["id"] in (1, 2, 3, 4, 5)}
    pr = cr.summarise_run(run_record(), jobs, logs, pr_suites, NEEDS, reports=reports, specs=SPECS)
    assert pr["conclusion"] == "success"
    assert_not_compared(pr, reference, "pytest-memory", "its report could not be read")


def green_parts():
    jobs = ci_jobs()
    suites = {name: cr.suite_summary(SUITE) for name in EXPECTED}
    return jobs, suites, reports_for(jobs, suites)


def break_suite(defect, name, jobs, suites, reports):
    exp = next(e for e in cr.expected_suites(jobs, SPECS) if e["suite"] == name)
    steps = {st["name"]: st for st in exp["job"]["steps"]}
    if defect == "test step failed":
        steps[exp["test_step"]]["conclusion"] = "failure"
    elif defect == "test step skipped":
        steps[exp["test_step"]]["conclusion"] = "skipped"
    elif defect == "upload step skipped":
        steps[exp["upload_step"]]["conclusion"] = "skipped"
    elif defect == "no artifact":
        del reports[name]
        del suites[name]
    elif defect == "an earlier attempt's artifact":
        reports[name]["created_at"] = at(-86400)
    elif defect == "unreadable":
        reports[name]["state"] = "unreadable"
        del suites[name]
    elif defect == "expired":
        reports[name]["state"] = "expired"
        del suites[name]
    elif defect == "collection error":
        suites[name] = cr.suite_summary(junit(("", "py-ltseq.tests.test_b", 0, "collection")))


DEFECTS = [
    "test step failed",
    "test step skipped",
    "upload step skipped",
    "no artifact",
    "an earlier attempt's artifact",
    "unreadable",
    "expired",
    "collection error",
]


@pytest.mark.parametrize("defect", DEFECTS)
@pytest.mark.parametrize("name", EXPECTED)
def test_every_suite_needs_evidence_of_each_part_of_its_production(name, defect):
    # R2-F1 as a class: for every report ci.yml uploads, losing any one
    # piece of evidence (its test step, its upload, the artifact, its age,
    # its readability, its collection) makes it not compared and the run's
    # inventory incomplete, whatever the run's conclusion.
    jobs, suites, reports = green_parts()
    break_suite(defect, name, jobs, suites, reports)
    s = cr.summarise_run(run_record(), jobs, {}, suites, NEEDS, reports=reports, specs=SPECS)
    evidence = s["inventory"]["suites"]
    assert evidence[name]["complete"] is False and evidence[name]["reason"]
    assert all(e["complete"] for other, e in evidence.items() if other != name)
    assert s["inventory"]["complete"] is False and s["inventory"]["unavailable_suites"] == [name]
    reference = main_run(2, "2026-11-02T10:00:00Z")
    assert name not in {c["suite"] for c in cr.inventory_changes(s, reference)}
    assert [u["suite"] for u in cr.inventory_unavailable(s, reference)] == [name]


def broken_summary(defect, name, run_id=100, created=START):
    """A green run of ci.yml in which suite `name` lacks one piece of evidence (`break_suite`)."""
    BASE[0] = created
    try:
        jobs, suites, reports = green_parts()
        break_suite(defect, name, jobs, suites, reports)
    finally:
        BASE[0] = START
    logs = {j["id"]: metrics_log() for j in jobs if j["id"] in (1, 2, 3, 4, 5)}
    return cr.summarise_run(run_record(run_id, created=created), jobs, logs, suites, NEEDS, reports=reports, specs=SPECS)


@pytest.mark.parametrize("defect", DEFECTS)
@pytest.mark.parametrize("name", EXPECTED)
def test_a_suites_time_without_evidence_is_unknown_not_compared(name, defect):
    # R3-F2 as a class: whatever piece of evidence a suite's report lacks (an
    # earlier attempt's artifact, a test step that failed or never ran, ...),
    # its test time is unknown, never a figure, in the run and in its baseline.
    figure = cr.suite_figure(name)
    current = broken_summary(defect, name, run_id=500)
    assert current["conclusion"] == "success"
    assert figure not in cr.figures(current) and figure in cr.unknown_suite_times(current)
    assert all(cr.suite_figure(other) in cr.figures(current) for other in EXPECTED if other != name)
    # As history: the latest ten earlier runs are six green ones and four
    # with the same defect; the suite's baseline holds only the green six.
    green = history(6)
    broken = [broken_summary(defect, name, run_id=200 + i, created=f"2026-11-0{1 + i}T10:00:00Z") for i in range(6)]
    rows = {r["figure"]: r for r in cr.compare(summary(), green + broken)}
    assert rows[figure]["n"] == 6 and rows[figure]["verdict"] == "within"
    assert rows[cr.suite_figure(next(o for o in EXPECTED if o != name))]["n"] == cr.BASELINE_RUNS
    # The run's own row says why it is not compared.
    row = {r["figure"]: r for r in cr.compare(current, green + broken)}[figure]
    assert row["verdict"] == "unknown" and row["value"] is None and row["reason"]


def test_a_stale_report_on_a_partial_rerun_is_not_its_suite_time():
    # R3-F2: attempt 2 re-ran build-and-test (3.13) but left attempt 1's
    # report, readable and with no failed test, as the run's only one.
    run = run_record(attempt=2)
    run["run_started_at"] = at(3600)
    stale = cr.suite_summary(junit(("t.test_a", "x", 4000.0, None)))
    reports = {"pytest-linux-py3.13": {"created_at": at(1500), "state": "read"}}
    s = cr.summarise_run(run, rerun_only_jobs(), {11: metrics_log()}, {"pytest-linux-py3.13": stale}, NEEDS, run_jobs=every_attempts_jobs(), reports=reports, specs=SPECS)
    figure = cr.suite_figure("pytest-linux-py3.13")
    assert stale["failed_total"] == 0 and figure not in cr.figures(s)
    result = cr.trend(s, history(6))
    [row] = [r for r in result["comparisons"] if r["figure"] == figure]
    assert row["verdict"] == "unknown" and "earlier attempt" in row["reason"]
    assert not result["flagged"]
    text = cr.markdown(s, history(6), result)
    assert "| pytest-linux-py3.13 | 1 | 0 | 0 | unknown |" in text and "Test time unknown" in text
    # A summary without per-suite evidence (an older one) supplies no suite time either.
    legacy = summary()
    legacy["inventory"] = {"complete": True}
    assert not [f for f in cr.figures(legacy) if f.startswith("suite:")]


def test_a_report_without_its_workflow_is_not_evidence():
    jobs, suites, reports = green_parts()
    s = cr.summarise_run(run_record(), jobs, {}, suites, NEEDS, reports=reports, specs=None)
    assert s["inventory"]["complete"] is False
    assert not any(e["complete"] for e in s["inventory"]["suites"].values())


def test_a_rerun_job_without_a_new_report_does_not_reuse_the_old_one():
    # R2-F1: attempt 2 re-ran build-and-test (3.13); the only Linux report
    # in the run is attempt 1's, uploaded before the job re-ran.
    run = run_record(attempt=2)
    run["run_started_at"] = at(3600)
    jobs = rerun_only_jobs()
    suites = {"pytest-linux-py3.13": cr.suite_summary(SUITE)}
    reports = {"pytest-linux-py3.13": {"created_at": at(1500), "state": "read"}}
    pr = cr.summarise_run(run, jobs, {11: metrics_log()}, suites, NEEDS, run_jobs=every_attempts_jobs(), reports=reports, specs=SPECS)
    linux = pr["inventory"]["suites"]["pytest-linux-py3.13"]
    assert linux["complete"] is False and "earlier attempt" in linux["reason"]


def test_a_partial_reruns_missing_suites_are_unavailable():
    run = run_record(attempt=2)
    run["run_started_at"] = at(3600)
    jobs = rerun_only_jobs()
    suites = {"pytest-linux-py3.13": cr.suite_summary(FOUR_TESTS)}
    pr = cr.summarise_run(run, jobs, {11: metrics_log()}, suites, NEEDS, run_jobs=every_attempts_jobs(), reports=reports_for(jobs, suites), specs=SPECS)
    assert pr["inventory"]["suites"]["pytest-linux-py3.13"]["complete"] is True
    reference = main_run(2, "2026-11-02T10:00:00Z")
    assert [u["suite"] for u in cr.inventory_unavailable(pr, reference)] == [n for n in EXPECTED if n != "pytest-linux-py3.13"]
    assert cr.inventory_changes(pr, reference) == []


def test_only_a_complete_main_run_is_the_inventory_reference():
    good = main_run(1, "2026-11-01T10:00:00Z")
    failed = main_run(2, "2026-11-02T10:00:00Z", failure=1)
    missing = main_run(3, "2026-11-03T10:00:00Z", missing=["pytest-memory"])
    partial = main_run(4, "2026-11-04T10:00:00Z")
    partial["attempt_scope"], partial["inventory"] = "partial", {**partial["inventory"], "complete": False}
    # A summary that says it is complete without per-suite evidence is not believed.
    legacy = main_run(5, "2026-11-05T10:00:00Z")
    legacy["inventory"] = {"complete": True, "unavailable_suites": [], "reasons": []}
    pr = summary()
    assert cr.inventory_reference(pr, [good, failed, missing, partial, legacy])["run_id"] == 1
    assert cr.inventory_reference(pr, [failed, missing, partial, legacy]) is None


def test_the_failure_rate_counts_the_same_workflow_and_kind():
    past = history(3) + history(2, failure=1)[:2]
    for i, s in enumerate(past):
        s["run_id"] = 200 + i
    main = summary(run_id=300, kind_event="push", branch="main", created="2026-11-20T10:00:00Z", failure=1)
    assert cr.failure_rate(summary(failure=1), past + [main]) == {"runs": 6, "failed": 3}


# --------------------------------------------------------------------------
# History
# --------------------------------------------------------------------------


def artifact(run_id, created, head_repo=REPO_ID, expired=False, aid=None, branch="x"):
    return {
        "id": aid or run_id,
        "name": cr.ARTIFACT,
        "expired": expired,
        "created_at": created,
        "archive_download_url": f"https://api.github.com/artifacts/{aid or run_id}/zip",
        "workflow_run": {"id": run_id, "repository_id": REPO_ID, "head_repository_id": head_repo, "head_branch": branch},
    }


def pager(arts):
    """`list_page` over a listing, newest first, `cr.PAGE` per page, counting the pages asked for."""
    ordered = sorted(arts, key=lambda a: a["created_at"], reverse=True)
    asked = []

    def list_page(n):
        asked.append(n)
        return ordered[(n - 1) * cr.PAGE : n * cr.PAGE]

    return list_page, asked


def test_history_reads_only_this_repositorys_runs_once_each():
    arts = [
        artifact(1, "2026-11-01T00:00:00Z"),
        artifact(2, "2026-11-02T00:00:00Z", head_repo=999),
        artifact(3, "2026-11-03T00:00:00Z", expired=True),
        artifact(4, "2026-11-04T00:00:00Z", aid=40),
        artifact(4, "2026-11-04T01:00:00Z", aid=41),
        artifact(5, "2026-11-05T00:00:00Z"),
    ]
    read = []
    list_page, _ = pager(arts)
    _, tally, _ = cr.scan_history(list_page, lambda a: read.append(a["id"]), REPO_ID, summary(run_id=5), limit=10)
    assert read == [41, 1]
    # The reader returned None for both: what they hold is not a summary, so neither is unread evidence.
    assert tally == {"expired": 1, "fork": 1, "current": 1, "duplicate": 1, "not needed": 0, "not a summary": 2, "unreadable": 0}
    read.clear()
    # Without a current run (`fetch`) every trusted artifact is read, up to the limit.
    cr.scan_history(list_page, lambda a: read.append(a["id"]), REPO_ID, None, limit=10)
    assert read == [5, 41, 1]
    read.clear()
    cr.scan_history(list_page, lambda a: read.append(a["id"]), REPO_ID, None, limit=1)
    assert read == [5]
    read.clear()
    cr.scan_history(list_page, lambda a: read.append(a["id"]), None, None, limit=10)
    assert read == []


def stamp(hours):
    return (datetime(2026, 11, 1, 10) + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


def crowded_history(unrelated=50, cohort=12):
    """The current PR run's cohort and a main run, behind `unrelated` newer summaries of another cache class."""
    runs = [main_run(1, stamp(0))]
    runs += [summary(run_id=100 + i, created=stamp(1 + i)) for i in range(cohort)]
    runs += [summary(run_id=1000 + i, created=stamp(100 + i), state="cold", branch=f"other-{i}") for i in range(unrelated)]
    arts = [artifact(r["run_id"], r["created_at"], branch="main" if r["kind"] == "main" else "x") for r in runs]
    return runs, arts


def scan(runs, arts, current, unreadable=(), **kw):
    by_id = {r["run_id"]: r for r in runs}
    reads = []

    def read(art):
        reads.append(art["workflow_run"]["id"])
        if art["workflow_run"]["id"] in unreadable:
            raise cr.UnreadableSummary("HTTPError: HTTP Error 500")
        return by_id[art["workflow_run"]["id"]]

    list_page, asked = pager(arts)
    found, tally, result = cr.scan_history(list_page, read, REPO_ID, current, **kw)
    return found, tally, result, reads, asked


def test_more_than_forty_newer_summaries_of_other_cohorts_do_not_hide_the_cohort_or_main():
    # R1-F3: 45 newer summaries of a cold cache, from other branches, used to
    # fill the 40 the report read; the cohort and the main run were never seen.
    runs, arts = crowded_history(unrelated=45)
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current)
    assert result["stopped"] == "satisfied" and result["short"] == {}
    # Every cold run (the cohort could have been among them), the cohort's 10, then main.
    assert len(reads) == 45 + cr.BASELINE_RUNS + 1
    assert len(cr.baseline(current, found)) == cr.BASELINE_RUNS
    assert cr.inventory_reference(current, found)["run_id"] == 1
    assert len(reads) <= cr.HISTORY_READS
    t = cr.trend(current, found, tally, None, result)
    assert t["inventory_reference"] == 1 and len(t["baseline_runs"]) == cr.BASELINE_RUNS and t["history_note"] is None


def test_the_trend_says_when_the_scan_limit_left_it_short():
    runs, arts = crowded_history(unrelated=50)
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current, limit=45)
    assert result["stopped"] == "read limit" and len(reads) == 45
    assert result["short"]["cohort runs"] == cr.BASELINE_RUNS and result["short"]["main inventory"] == 1
    note = cr.scan_note(result)
    assert "limit (45 summaries read" in note and "a complete main inventory" in note
    t = cr.trend(current, found, tally, None, result)
    assert t["history_note"] == note and "History: " in cr.markdown(current, found, t)


def test_a_page_limit_is_reported_too():
    runs, arts = crowded_history(unrelated=150)
    current = summary(run_id=5000)
    _, _, result, _, asked = scan(runs, arts, current, limit=500, max_pages=1)
    assert asked == [1] and result["stopped"] == "page limit" and "1 pages listed" in cr.scan_note(result)


def test_history_that_does_not_exist_is_not_blamed_on_the_limit():
    runs, arts = crowded_history(unrelated=3, cohort=2)
    current = summary(run_id=5000)
    _, _, result, _, _ = scan(runs, arts, current)
    assert result["stopped"] == "listing ended" and result["short"] and cr.scan_note(result) is None


def test_once_only_the_main_inventory_is_missing_other_branches_are_not_downloaded():
    runs = [main_run(1, stamp(0))]
    runs += [summary(run_id=100 + i, created=stamp(1 + i)) for i in range(30)]
    runs += [summary(run_id=1000 + i, created=stamp(100 + i), state="cold") for i in range(40)]
    arts = [artifact(r["run_id"], r["created_at"], branch="main" if r["kind"] == "main" else "x") for r in runs]
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current)
    # The 40 cold runs fill the kind's window and the next 10 the cohort; of
    # the 20 older cohort runs none is downloaded, then main is read.
    assert result["stopped"] == "satisfied" and reads[-1] == 1
    assert len(reads) == 40 + cr.BASELINE_RUNS + 1 and tally["not needed"] == 30 - cr.BASELINE_RUNS


def test_a_main_run_reads_only_the_default_branch():
    runs, arts = crowded_history(unrelated=50)
    runs += [main_run(2 + i, stamp(60 + i)) for i in range(3)]
    arts += [artifact(2 + i, stamp(60 + i), branch="main") for i in range(3)]
    current = main_run(5000, "2026-12-01T10:00:00Z")
    _, tally, result, reads, _ = scan(runs, arts, current)
    assert sorted(reads) == [1, 2, 3, 4]
    assert tally["not needed"] == 62 and result["stopped"] == "listing ended"


UNKNOWN_BRANCHES = [None, "", "missing"]


def unknown_branch(art, branch):
    """Give `art`'s run a branch the API did not establish: null, empty, or no `head_branch` at all."""
    if branch == "missing":
        del art["workflow_run"]["head_branch"]
    else:
        art["workflow_run"]["head_branch"] = branch
    return art


@pytest.mark.parametrize("branch", UNKNOWN_BRANCHES)
def test_a_main_run_reads_a_newer_main_summary_whose_branch_is_unknown(branch):
    # R4-F1: an artifact with no head branch was taken for one off the
    # default branch and skipped unread, so run 4, the newest main run, was
    # passed over for run 3 and nothing said so.
    runs, arts = crowded_history(unrelated=50)
    runs += [main_run(2 + i, stamp(60 + i)) for i in range(3)]
    arts += [artifact(2, stamp(60), branch="main"), artifact(3, stamp(61), branch="main")]
    arts.append(unknown_branch(artifact(4, stamp(62)), branch))
    current = main_run(5000, "2026-12-01T10:00:00Z")
    found, tally, result, reads, _ = scan(runs, arts, current)
    assert 4 in reads and sorted(reads) == [1, 2, 3, 4]
    assert cr.inventory_reference(current, found)["run_id"] == 4
    assert [h["run_id"] for h in cr.baseline(current, found)][0] == 4
    assert tally["not needed"] == 62 and result["stopped"] == "listing ended"


@pytest.mark.parametrize("branch", UNKNOWN_BRANCHES)
def test_once_only_the_main_inventory_is_missing_an_unknown_branch_is_still_read(branch):
    # R4-F1: run 2, a newer main run than 1, is listed when only the main
    # inventory is still wanted; with its branch unknown it could be on the
    # default branch, so it is read and becomes the reference.
    runs = [main_run(1, stamp(0)), main_run(2, stamp(5.5))]
    runs += [summary(run_id=100 + i, created=stamp(1 + i)) for i in range(30)]
    runs += [summary(run_id=1000 + i, created=stamp(100 + i), state="cold") for i in range(40)]
    arts = [artifact(r["run_id"], r["created_at"], branch="main" if r["kind"] == "main" else "x") for r in runs]
    unknown_branch(arts[1], branch)
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current)
    assert 2 in reads and 1 not in reads
    assert cr.inventory_reference(current, found)["run_id"] == 2
    assert result["stopped"] == "satisfied" and result["short"] == {} and result["unsettled"] == []


@pytest.mark.parametrize("kind", ["main", "pr"])
def test_the_scan_skips_only_artifacts_whose_branch_cannot_hold_anything_wanted(kind):
    # R4-F1 as a class: every trusted artifact the scan leaves unread without
    # recording it is one `_could_hold` rules out for everything still
    # wanted, which takes an established branch other than the default one.
    branches = ["main", "x", None, "", "missing", "feature"]
    runs, arts = [], []
    for i in range(90):
        b = branches[i % len(branches)]
        on_main = b == "main" or (b in UNKNOWN_BRANCHES and i % 4 == 0)
        run = main_run(1 + i, stamp(i)) if on_main else summary(run_id=1 + i, created=stamp(i), state="cold" if i % 3 else "exact")
        runs.append(run)
        arts.append(unknown_branch(artifact(run["run_id"], stamp(i)), b) if b in UNKNOWN_BRANCHES else artifact(run["run_id"], stamp(i), branch=b))
    current = main_run(5000, "2026-12-01T10:00:00Z") if kind == "main" else summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current, unreadable={7, 8, 9})
    unread = {u["run_id"] for u in result["unread"]}
    skipped = [a for a in arts if a["workflow_run"]["id"] not in reads and a["workflow_run"]["id"] not in unread]
    listed = sorted(arts, key=lambda a: a["created_at"], reverse=True)[: result["listed"]]
    for art in skipped:
        if art in listed:
            b = art["workflow_run"].get("head_branch")
            assert isinstance(b, str) and b and b != "main"
    assert tally["not needed"] == sum(1 for a in skipped if a in listed)
    # Every unknown branch listed was read or kept as unread evidence.
    assert all(a["workflow_run"]["id"] in reads for a in listed if a["workflow_run"].get("head_branch") in (None, ""))


@pytest.mark.parametrize("branch", [None, "", 7])
def test_an_unestablished_branch_could_hold_every_selection(branch):
    for current in (summary(run_id=5000), main_run(5000, "2026-12-01T10:00:00Z")):
        for what in ("cohort runs", "main inventory", "runs of the kind"):
            assert cr._could_hold(current, what, branch, "main")
            assert cr._could_matter(current, [what], branch, "main")
        assert not cr._could_matter(current, [], branch, "main")
    assert not cr._could_matter(main_run(5000, "2026-12-01T10:00:00Z"), ["cohort runs"], "x", "main")
    assert cr._could_matter(None, [], "x", "main")


def inverted_history():
    """A cohort whose runs uploaded out of start order, behind 20 newer runs of another cohort and a main run.

    Ten cohort runs started at hours 10 to 19 and uploaded an hour later;
    run 77 started at 10:30, after the oldest of the ten, but uploaded at
    10:48, before it, so the listing (newest upload first) shows it after
    all ten. Run 60 is older in both orders.
    """
    runs = [summary(run_id=1000 + i, created=stamp(100 + i), state="cold", branch=f"other-{i}") for i in range(20)]
    runs.append(main_run(1, stamp(50)))
    cohort = [summary(run_id=100 + i, created=stamp(10 + i)) for i in range(10)]
    late = summary(run_id=77, created=stamp(10.5))
    early = summary(run_id=60, created=stamp(1))
    runs += cohort + [late, early]
    uploaded = {r["run_id"]: r["created_at"] for r in runs}
    uploaded.update({r["run_id"]: stamp(11 + i) for i, r in enumerate(cohort)})
    uploaded[77] = stamp(10.8)
    arts = [artifact(r["run_id"], uploaded[r["run_id"]], branch="main" if r["kind"] == "main" else "x") for r in runs]
    return runs, arts


def test_a_run_that_started_later_but_uploaded_sooner_is_not_passed_over():
    # R2-F2: once the ten cohort runs uploaded latest are read, the cohort
    # has its 10, but run 77, listed after them, started after the oldest
    # of them (100). The search goes on until no unread summary can have
    # started later than the baseline's oldest, so 77 replaces 100.
    runs, arts = inverted_history()
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current)
    assert 77 in reads and reads[-1] == 60
    chosen = [h["run_id"] for h in cr.baseline(current, found)]
    assert 77 in chosen and 100 not in chosen and len(chosen) == cr.BASELINE_RUNS
    assert result["stopped"] == "satisfied" and result["short"] == {} and result["unsettled"] == []
    t = cr.trend(current, found, tally, None, result)
    assert t["history_uncertain"] == [] and t["history_note"] is None and 77 in t["baseline_runs"]


def test_a_limit_that_leaves_recency_unknown_is_reported():
    # R2-F2: stopped by its read limit right after the ten cohort runs, the
    # search has a full baseline but cannot know it is the latest one; the
    # trend says so instead of presenting it as the latest.
    runs, arts = inverted_history()
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current, limit=31)
    assert len(reads) == 31 and 77 not in reads
    assert result["stopped"] == "read limit" and result["short"] == {} and result["unsettled"] == ["cohort runs"]
    note = cr.scan_note(result)
    assert "the cohort's baseline may not be the latest" in note
    t = cr.trend(current, found, tally, None, result)
    assert t["history_uncertain"] == ["cohort runs"] and t["history_note"] == note
    assert "History: " in cr.markdown(current, found, t)


def test_a_selection_is_settled_only_when_nothing_unread_can_have_started_later():
    current = summary(run_id=5000)
    older_main = main_run(1, stamp(1))
    # Listed down to an upload at hour 3: an unread main run may have started at hour 2.
    assert cr.history_unsettled(current, [older_main], stamp(3)) == ["main inventory"]
    assert cr.history_unsettled(current, [older_main], stamp(1)) == []
    assert cr.history_unsettled(current, [older_main], None) == ["main inventory"]
    window = [summary(run_id=200 + i, created=stamp(10 + i), state="cold") for i in range(cr.FAILURE_WINDOW - 1)]
    assert cr.history_unsettled(current, window, stamp(10.5)) == ["runs of the kind"]
    assert cr.history_unsettled(current, window, stamp(10)) == []
    cohort = [summary(run_id=300 + i, created=stamp(10 + i)) for i in range(cr.BASELINE_RUNS)]
    assert cr.history_unsettled(current, cohort, stamp(11)) == ["cohort runs"]
    # Fewer than the cohort's 10 is missing, not unsettled: the search goes on for it anyway.
    assert cr.history_unsettled(current, cohort[1:], stamp(11)) == []


def full_history():
    """For a PR run: a main reference started at hour 5, ten cohort runs at hours 10-19, nine cold PR runs at 20-28.

    Every selection is full: the baseline's and the failure window's oldest
    run started at hour 10, the main reference at hour 5.
    """
    runs = [main_run(1, stamp(5))]
    runs += [summary(run_id=100 + i, created=stamp(10 + i)) for i in range(cr.BASELINE_RUNS)]
    runs += [summary(run_id=200 + i, created=stamp(20 + i), state="cold") for i in range(cr.FAILURE_WINDOW - 1 - cr.BASELINE_RUNS)]
    return runs


@pytest.mark.parametrize("why", cr.UNREAD)
@pytest.mark.parametrize(
    "branch, hours, expected",
    [
        # Uploaded before every selection's oldest run started: it can change none.
        ("x", 4, []),
        # A PR branch's run could be in the cohort or the kind's window, never the main reference.
        ("x", 12, ["cohort runs", "runs of the kind"]),
        # A main run uploaded after the reference started could be a later reference.
        ("main", 7, ["main inventory"]),
        ("main", 12, ["cohort runs", "main inventory", "runs of the kind"]),
        (None, 12, ["cohort runs", "main inventory", "runs of the kind"]),
    ],
)
def test_an_unread_summary_counts_against_every_selection_it_could_change(why, branch, hours, expected):
    # R3-F1 as a class: each summary of this repository the scan listed but
    # could not read is a bound on a run's start, checked against every
    # selection like the artifacts not listed yet, whatever kept it unread.
    current = summary(run_id=5000)
    runs = full_history()
    entry = {"run_id": 9, "uploaded": stamp(hours), "branch": branch, "why": why}
    got = cr.history_uncertainty(current, runs, stamp(0), [entry], listing_ended=True)
    assert got == {what: [why] for what in expected}
    assert cr.history_uncertainty(current, runs, stamp(0), [], listing_ended=True) == {}
    # A selection still short could take it in, whenever it was uploaded.
    short = [r for r in runs if r["run_id"] != 100]
    early = {**entry, "uploaded": stamp(1)}
    assert "cohort runs" in cr.history_uncertainty(current, short, stamp(0), [early], listing_ended=True)
    # And the artifacts never listed count too, until the listing ended.
    unlisted = cr.history_uncertainty(current, runs, stamp(11), [entry])
    assert unlisted["cohort runs"] == sorted({"unlisted", *([why] if "cohort runs" in expected else [])})


def test_an_unread_summary_off_the_default_branch_cannot_change_a_main_runs_selections():
    current = main_run(5000, "2026-12-01T10:00:00Z")
    runs = [main_run(1 + i, stamp(i)) for i in range(cr.FAILURE_WINDOW)]
    off = {"run_id": 9, "uploaded": stamp(50), "branch": "feature", "why": "unreadable"}
    assert cr.history_uncertainty(current, runs, stamp(0), [off], listing_ended=True) == {}
    on = {**off, "branch": "main"}
    assert set(cr.history_uncertainty(current, runs, stamp(0), [on], listing_ended=True)) == {"cohort runs", "main inventory", "runs of the kind"}


def unread_by(why, runs, arts, run_id):
    """Make run `run_id`'s artifact unreadable (its download fails) or expired; the ids for `scan`'s `unreadable`."""
    if why == "expired":
        next(a for a in arts if a["workflow_run"]["id"] == run_id)["expired"] = True
        return ()
    return (run_id,)


@pytest.mark.parametrize("why", cr.UNREAD)
def test_an_unread_newer_main_summary_leaves_the_reference_uncertain_when_the_listing_ends(why):
    # R3-F1: the listing ended, which used to settle everything; but the
    # newest main run's summary could not be read, and it may hold a later
    # complete inventory than run 1's.
    runs, arts = crowded_history(unrelated=3, cohort=2)
    runs.append(main_run(2, stamp(30)))
    arts.append(artifact(2, stamp(31), branch="main"))
    current = summary(run_id=5000)
    found, tally, result, reads, _ = scan(runs, arts, current, unreadable=unread_by(why, runs, arts, 2))
    assert result["stopped"] == "listing ended" and tally[why] == 1
    assert cr.inventory_reference(current, found)["run_id"] == 1
    assert result["unsettled_by"]["main inventory"] == [why] and "main inventory" in result["unsettled"]
    assert [u["run_id"] for u in result["unread"]] == [2]
    note = cr.scan_note(result)
    assert "the main inventory reference" in note and f"1 {why}" in note and "limit" not in note
    t = cr.trend(current, found, tally, None, result)
    assert "main inventory" in t["history_uncertain"] and t["history_note"] == note
    assert "History: " in cr.markdown(current, found, t)
    # Uploaded before run 1 started, the same artifact cannot be a later reference.
    for a in arts:
        if a["workflow_run"]["id"] == 2:
            a["created_at"] = stamp(-1)
    runs[-1] = main_run(2, stamp(-2))
    _, _, result, _, _ = scan(runs, arts, current, unreadable=unread_by(why, runs, arts, 2))
    assert result["stopped"] == "listing ended" and "main inventory" not in result["unsettled"]


@pytest.mark.parametrize("why", cr.UNREAD)
@pytest.mark.parametrize("stopped", ["satisfied", "read limit"])
def test_an_unread_summary_that_started_later_leaves_the_baseline_uncertain(why, stopped):
    # R3-F1 in a bounded scan: run 77 started after the baseline's oldest run
    # (100) but its summary cannot be read, so the baseline holds 100 and may
    # not be the latest; the scan says so whether it stops satisfied or at its limit.
    runs, arts = inverted_history()
    current = summary(run_id=5000)
    # The read limit falls right after 77 is listed: 31 reads before it, and 77's own when it is downloaded.
    limit = cr.HISTORY_READS if stopped == "satisfied" else 31 + (why == "unreadable")
    found, tally, result, reads, _ = scan(runs, arts, current, unreadable=unread_by(why, runs, arts, 77), limit=limit)
    assert result["stopped"] == stopped and tally[why] == 1
    assert (77 in reads) == (why == "unreadable")
    chosen = [h["run_id"] for h in cr.baseline(current, found)]
    assert 100 in chosen and 77 not in chosen
    assert result["unsettled_by"] == {"cohort runs": [why]} and result["short"] == {}
    note = cr.scan_note(result)
    assert "the cohort's baseline may be incomplete or not the latest" in note and f"1 {why}" in note
    assert ("stopped at its limit" in note) == (stopped == "read limit")
    t = cr.trend(current, found, tally, None, result)
    assert t["history_uncertain"] == ["cohort runs"]


def test_a_summary_uploaded_before_the_baseline_started_does_not_unsettle_it():
    runs, arts = inverted_history()
    current = summary(run_id=5000)
    # Run 60 started at hour 1 and uploaded at hour 1, before every baseline run started.
    _, tally, result, _, _ = scan(runs, arts, current, unreadable=(60,))
    assert tally["unreadable"] == 1 and result["unread"][0]["run_id"] == 60
    assert result["unsettled"] == [] and cr.scan_note(result) is None


def test_a_summary_must_be_of_the_run_that_uploaded_it():
    s = summary(run_id=7)
    assert cr.accept_summary(s, 7) is s
    assert cr.accept_summary(s, 8) is None
    assert cr.accept_summary({**s, "schema": "ci-run-summary/0"}, 7) is None
    assert cr.accept_summary([], 7) is None


# --------------------------------------------------------------------------
# Markdown from untrusted names
# --------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["a|b", "`x`", "<img src=x>", "::error::boom", "line\n::add-mask::x", "[link](http://x)"])
def test_a_cell_cannot_break_the_table_or_start_a_workflow_command(name):
    text = cr.cell(name)
    assert "\n" not in text and "`" not in text and "<" not in text
    assert "|" not in text.replace("\\|", "")
    assert not text.startswith("::")


def test_the_trend_markdown_shows_the_run_its_flags_and_no_raw_names():
    s = summary(wall_end=3000)
    s["jobs"][0]["name"] = "evil | ::error:: <b>"
    result = cr.trend(s, history(8))
    text = cr.markdown(s, history(8), result)
    assert text.startswith("### CI report: ")
    assert "**slower**" in text and "#### Critical path" in text
    assert not any(line.startswith("::") for line in text.splitlines())
    assert "<b>" not in text and "evil \\| ::error:: &lt;b&gt;" in text


# --------------------------------------------------------------------------
# `run` end to end, against a fake API
# --------------------------------------------------------------------------


def zipped(name: str, data: bytes | str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, data)
    return buf.getvalue()


class FakeGitHub:
    def __init__(self, run, jobs, logs, artifacts, blobs, history_artifacts, run_jobs=None):
        self.run, self.jobs, self.logs = run, jobs, logs
        self.artifacts, self.blobs, self.history = artifacts, blobs, history_artifacts
        self.run_jobs = run_jobs
        self.urls: list[str] = []

    def request(self, url, raw=False):
        import urllib.error

        self.urls.append(url)
        path = url.split("?", 1)[0]
        if re.search(r"/runs/\d+/attempts/\d+$", path):
            return self.run
        if path.endswith("/jobs"):
            if "filter=all" in url:
                assert self.run_jobs is not None, "a first attempt needs no other attempt's jobs"
                return {"jobs": self.run_jobs}
            assert "/attempts/" in path
            return {"jobs": self.jobs}
        if "/actions/jobs/" in path and path.endswith("/logs"):
            jid = int(path.split("/")[-2])
            if self.logs.get(jid) is None:
                raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)  # type: ignore[arg-type]
            return self.logs[jid].encode()
        if re.search(r"/runs/\d+/artifacts$", path):
            return {"artifacts": self.artifacts}
        if path.endswith("/actions/artifacts"):
            assert "name=ci-run-summary" in url
            page = int(re.search(r"[?&]page=(\d+)", url).group(1))
            newest = sorted(self.history, key=lambda a: a["created_at"], reverse=True)
            return {"artifacts": newest[(page - 1) * cr.PAGE : page * cr.PAGE]}
        if url in self.blobs:
            return self.blobs[url]
        raise AssertionError(url)


def fake(history_runs=6, wall_end=1800):
    run = run_record()
    jobs = ci_jobs(wall_end)
    logs = {j["id"]: metrics_log(ref="refs/pull/7/merge", sha=run["head_sha"]) for j in jobs[:5]}
    logs.update({6: "", 7: "", 8: None})
    arts = [{"name": "cargo-timings-linux", "expired": False, "created_at": at(1500), "archive_download_url": "blob:timings"}]
    blobs = {}
    for e in cr.expected_suites(jobs, SPECS):
        arts.append({"name": e["suite"], "expired": False, "created_at": e["job"]["completed_at"], "archive_download_url": f"blob:{e['suite']}"})
        blobs[f"blob:{e['suite']}"] = zipped("results.xml", SUITE)
    hist = []
    for i, s in enumerate(history(history_runs)):
        hist.append(artifact(s["run_id"], f"2026-11-{10 + i:02d}T11:00:00Z"))
        blobs[hist[-1]["archive_download_url"]] = zipped("run.json", json.dumps(s))
    # A fork's summary, which must not be read.
    fork = artifact(999, "2026-11-30T00:00:00Z", head_repo=7)
    hist.append(fork)
    return FakeGitHub(run, jobs, logs, arts, blobs, hist)


def args(tmp_path, history=40):
    return cr.argparse.Namespace(
        repo="o/r", run_id=100, attempt=1, default_branch="main", workflow_file=str(CI_YML), out=str(tmp_path / "out"), history=history
    )


def test_run_writes_the_summary_and_the_trend(tmp_path, monkeypatch, capsys):
    summary_file = tmp_path / "step-summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_file))
    gh = fake(wall_end=3000)
    assert cr.run_command(args(tmp_path), gh) == 0
    out = tmp_path / "out"
    s = json.loads((out / "run.json").read_text())
    assert s["run_id"] == 100 and s["suites"]["pytest-linux-py3.13"]["tests"] == 3
    assert s["problems"] == ["no log for job ci-gate: HTTP 404"]
    t = json.loads((out / "trend.json").read_text())
    assert t["history_read"] == 6 and t["history_skipped"]["fork"] == 1
    assert {r["figure"] for r in t["flagged"]} >= {"run: wall", "job: macos (3.13)"}
    assert summary_file.read_text() == (out / "trend.md").read_text()
    assert not any("999" in url for url in gh.urls if "blob" in url or "zip" in url)
    printed = capsys.readouterr().out
    assert printed.startswith("ci-report: run 100 success;") and printed.count("\n") == 1


def test_run_reports_a_rerun_of_some_jobs_as_partial(tmp_path, monkeypatch):
    # R1-F1 end to end: the attempt's job list holds only the re-run jobs.
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    gh = fake()
    gh.run = {**run_record(attempt=2), "run_started_at": at(3600)}
    gh.jobs, gh.run_jobs = rerun_only_jobs(), every_attempts_jobs()
    gh.logs = {11: metrics_log(), 12: "", 18: ""}
    assert cr.run_command(cr.argparse.Namespace(**{**vars(args(tmp_path)), "attempt": 2}), gh) == 0
    s = json.loads((tmp_path / "out" / "run.json").read_text())
    assert s["attempt_scope"] == "partial" and s["wall_s"] is None and s["runner_minutes"] is None
    assert any("filter=all" in url for url in gh.urls)
    t = json.loads((tmp_path / "out" / "trend.json").read_text())
    assert not [r for r in t["comparisons"] if r["figure"].startswith("run:")]


@pytest.mark.parametrize("defect", ["unreadable", "missing", "earlier attempt"])
def test_run_reports_a_report_without_evidence_as_unavailable(tmp_path, monkeypatch, defect):
    # R1-F2 and R2-F1 end to end: the memory report cannot be read, was
    # never uploaded, or is an earlier attempt's; the history's main run has
    # it, and the trend does not call it removed.
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    gh = fake()
    memory = next(a for a in gh.artifacts if a["name"] == "pytest-memory")
    if defect == "unreadable":
        gh.blobs["blob:pytest-memory"] = b"not a zip"
    elif defect == "missing":
        gh.artifacts.remove(memory)
    else:
        memory["created_at"] = "2026-11-30T10:00:00Z"
    reference = main_run(50, "2026-11-25T10:00:00Z", suites={"pytest-linux-py3.13": SUITE})
    gh.history.append(artifact(50, "2026-11-25T11:00:00Z", branch="main"))
    gh.blobs[gh.history[-1]["archive_download_url"]] = zipped("run.json", json.dumps(reference))
    assert cr.run_command(args(tmp_path), gh) == 0
    s = json.loads((tmp_path / "out" / "run.json").read_text())
    assert s["conclusion"] == "success"
    assert s["inventory"]["unavailable_suites"] == ["pytest-memory"] and s["inventory"]["complete"] is False
    t = json.loads((tmp_path / "out" / "trend.json").read_text())
    assert t["inventory_reference"] == 50 and t["inventory"] == []
    assert [u["suite"] for u in t["inventory_unavailable"]] == ["pytest-memory"]


def test_run_of_a_green_run_with_every_report_is_complete(tmp_path, monkeypatch):
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    gh = fake()
    assert cr.run_command(args(tmp_path), gh) == 0
    s = json.loads((tmp_path / "out" / "run.json").read_text())
    assert s["inventory"]["complete"] is True and sorted(s["suites"]) == EXPECTED


def test_run_keeps_an_unreadable_history_summary_as_unread_evidence(tmp_path, monkeypatch):
    # R3-F1 end to end: the newest history summary cannot be downloaded and
    # another holds no summary of this schema; only the first is unread
    # evidence, and the trend says the baseline may lack a later run.
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    gh = fake(history_runs=7)
    newest = max(gh.history[:-1], key=lambda a: a["created_at"])
    gh.blobs[newest["archive_download_url"]] = b"not a zip"
    oldest = min(gh.history[:-1], key=lambda a: a["created_at"])
    gh.blobs[oldest["archive_download_url"]] = zipped("run.json", json.dumps({"schema": "ci-run-summary/0", "run_id": oldest["workflow_run"]["id"]}))
    assert cr.run_command(args(tmp_path), gh) == 0
    t = json.loads((tmp_path / "out" / "trend.json").read_text())
    assert t["history_read"] == 5
    assert t["history_skipped"]["unreadable"] == 1 and t["history_skipped"]["not a summary"] == 1
    assert [u["run_id"] for u in t["history_scan"]["unread"]] == [newest["workflow_run"]["id"]]
    assert t["history_scan"]["stopped"] == "listing ended" and "cohort runs" in t["history_uncertain"]
    assert "1 unreadable" in t["history_note"]


def test_run_stands_without_a_history(tmp_path, monkeypatch):
    import urllib.error

    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    gh = fake()
    original = gh.request

    def refuse_history(url, raw=False):
        if url.split("?", 1)[0].endswith("/actions/artifacts"):
            raise urllib.error.HTTPError(url, 403, "Forbidden", {}, None)  # type: ignore[arg-type]
        return original(url, raw)

    gh.request = refuse_history
    assert cr.run_command(args(tmp_path), gh) == 0
    t = json.loads((tmp_path / "out" / "trend.json").read_text())
    assert t["history_read"] == 0 and "HTTP Error 403" in t["history_note"]
    assert (tmp_path / "out" / "run.json").exists()


def test_trend_reads_summaries_from_disk(tmp_path, capsys):
    for s in history(6):
        d = tmp_path / "h" / str(s["run_id"])
        d.mkdir(parents=True)
        (d / "run.json").write_text(json.dumps(s))
    current = tmp_path / "current.json"
    current.write_text(json.dumps(summary(wall_end=3000)))
    assert cr.main(["trend", str(tmp_path / "h"), "--current", str(current), "--out", str(tmp_path / "o"), "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert "run: wall" in {r["figure"] for r in result["flagged"]}


# --------------------------------------------------------------------------
# The ci-report job
# --------------------------------------------------------------------------


def report_job() -> list[str]:
    lines = CI_YML.read_text().splitlines()
    start = lines.index("  ci-report:")
    body = []
    for line in lines[start + 1 :]:
        if line.strip() and not line.startswith("    "):
            break
        body.append(line)
    return body


def keys(body: list[str]) -> dict[str, str]:
    return {
        line.strip().partition(":")[0]: line.strip().partition(":")[2].strip()
        for line in body
        if line.startswith("    ") and not line.startswith("     ") and not line.strip().startswith("#")
    }


def test_the_report_runs_after_the_gate_unless_the_run_was_cancelled():
    k = keys(report_job())
    assert k["needs"] == "[ci-gate]"
    assert k["if"] == "${{ !cancelled() }}"
    assert k["timeout-minutes"] == "10"


def test_the_report_holds_a_read_only_token_and_no_secret():
    body = report_job()
    text = "\n".join(line.split("#", 1)[0] for line in body)
    start = body.index("    permissions:")
    granted = []
    for line in body[start + 1 :]:
        if not line.startswith("      "):
            break
        granted.append(line.strip())
    assert granted == ["actions: read", "contents: read"]
    assert "secrets." not in text
    assert "persist-credentials: false" in text


def test_the_report_runs_the_tool_and_uploads_its_summary():
    text = "\n".join(report_job())
    assert re.search(r"run: python3 tools/ci_report\.py run .*--workflow-file \.github/workflows/ci\.yml --out ci-report$", text, re.M)
    assert "name: ci-run-summary\n" in text and "path: ci-report/\n" in text
    # Untrusted values reach the shell only through the environment.
    command = next(line for line in text.splitlines() if "tools/ci_report.py" in line)
    assert "${{" not in command
