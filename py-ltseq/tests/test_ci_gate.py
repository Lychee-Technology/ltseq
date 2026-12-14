"""ci.yml's `ci-gate` job and tools/ci_gate.py, which decides it (#442).

The gate is the one check a ruleset would require for ci.yml. It must fail
closed: pass only when every other job of the workflow succeeded, and fail
when one failed, was cancelled, was skipped, ended with a result the gate
does not know, or is missing from the results it was given. These tests run
the tool on each of those results and read the workflow to check that the
gate needs every job, runs whatever they ended with, and is told to expect
exactly those jobs. They cannot replace a run on GitHub
(docs/CI_CHANGE_AWARE.md says what was observed there and what was not).
"""

from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
CI_YML = WORKFLOWS / "ci.yml"
GATE = "ci-gate"

spec = importlib.util.spec_from_file_location("ci_gate", REPO_ROOT / "tools" / "ci_gate.py")
assert spec is not None and spec.loader is not None
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)

JOBS = ["build-and-test", "macos", "platform-skips", "memory-harness"]
# Jobs that need the gate and so run after it, outside what it decides.
AFTER_GATE = {"ci-report"}


def run(monkeypatch, capsys, needs, expect=JOBS, may_skip=(), summary: Path | None = None):
    """The gate's exit status and output for NEEDS (a dict, or raw text)."""
    monkeypatch.setenv("NEEDS", needs if isinstance(needs, str) else json.dumps(needs))
    if summary is None:
        monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    else:
        monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    argv = ["--expect", *expect] + (["--may-skip", *may_skip] if may_skip else [])
    status = gate.main(argv)
    out = capsys.readouterr()
    return status, out.out + out.err


def needs_with(**results: str) -> dict:
    """NEEDS as GitHub writes it: every job succeeded unless given another result."""
    return {job: {"result": results.get(job.replace("-", "_"), "success"), "outputs": {}} for job in JOBS}


def test_every_job_succeeding_passes(monkeypatch, capsys):
    status, out = run(monkeypatch, capsys, needs_with())
    assert status == 0
    assert "all 4 jobs succeeded" in out


@pytest.mark.parametrize("result", ["failure", "cancelled", "skipped", "neutral", "timed_out", ""])
@pytest.mark.parametrize("job", JOBS)
def test_any_other_result_of_any_job_fails(monkeypatch, capsys, job, result):
    status, out = run(monkeypatch, capsys, needs_with(**{job.replace("-", "_"): result}))
    assert status == 1
    assert f"{job}: " in out and "FAIL" in out


def test_a_failed_job_and_the_job_it_skipped_both_fail_the_gate(monkeypatch, capsys):
    # A job GitHub skipped because one it needs failed, such as platform-skips
    # if its `if: ${{ !cancelled() }}` were dropped.
    status, out = run(monkeypatch, capsys, needs_with(build_and_test="failure", platform_skips="skipped"))
    assert status == 1
    assert "build-and-test: failure -- FAIL" in out
    assert "platform-skips: skipped -- FAIL: skipped, and no policy allows" in out


def test_a_cancelled_run_fails(monkeypatch, capsys):
    # A run cancelled by a newer push: what finished succeeded, the rest is cancelled.
    status, _ = run(
        monkeypatch, capsys, needs_with(macos="cancelled", platform_skips="skipped", memory_harness="cancelled")
    )
    assert status == 1


def test_a_missing_job_fails(monkeypatch, capsys):
    needs = needs_with()
    del needs["memory-harness"]
    status, out = run(monkeypatch, capsys, needs)
    assert status == 1
    assert "memory-harness: (missing) -- FAIL" in out


def test_a_job_with_no_result_fails(monkeypatch, capsys):
    needs = needs_with()
    needs["macos"] = {"outputs": {}}
    status, out = run(monkeypatch, capsys, needs)
    assert status == 1
    assert "macos: None -- FAIL: no result" in out


def test_a_job_it_does_not_expect_fails(monkeypatch, capsys):
    needs = needs_with()
    needs["new-job"] = {"result": "success", "outputs": {}}
    status, out = run(monkeypatch, capsys, needs)
    assert status == 1
    assert "new-job: success -- FAIL: needed by the gate but not expected" in out


@pytest.mark.parametrize("raw", ["", "not json", "null", "[]", '"success"', "{}"])
def test_unreadable_or_empty_results_fail(monkeypatch, capsys, raw):
    status, _ = run(monkeypatch, capsys, raw)
    assert status == 1


def test_a_skip_passes_only_for_a_job_allowed_to_skip(monkeypatch, capsys):
    needs = needs_with(memory_harness="skipped")
    assert run(monkeypatch, capsys, needs, may_skip=["memory-harness"])[0] == 0
    assert run(monkeypatch, capsys, needs, may_skip=["macos"])[0] == 1


@pytest.mark.parametrize("result", ["failure", "cancelled"])
def test_a_job_allowed_to_skip_still_fails_when_it_ran_and_failed(monkeypatch, capsys, result):
    needs = needs_with(memory_harness=result)
    assert run(monkeypatch, capsys, needs, may_skip=["memory-harness"])[0] == 1


def test_allowing_a_skip_of_a_job_it_does_not_expect_is_a_usage_error(monkeypatch, capsys):
    status, out = run(monkeypatch, capsys, needs_with(), may_skip=["other"])
    assert status == 2
    assert "does not expect: other" in out


def test_the_step_summary_tables_every_job(monkeypatch, capsys, tmp_path):
    summary = tmp_path / "summary.md"
    run(monkeypatch, capsys, needs_with(macos="cancelled"), summary=summary)
    text = summary.read_text()
    assert text.startswith("### CI gate: failed")
    for job in JOBS:
        assert f"| `{job}` |" in text
    assert "| `macos` | cancelled | cancelled |" in text


# The workflow.


def jobs(path: Path) -> dict[str, dict[str, str]]:
    """Each job of a workflow and its job-level keys, as their text after the colon.

    The workflows put jobs at indent 2 and job keys at indent 4, which this
    relies on; nested keys and comments are dropped.
    """
    found: dict[str, dict[str, str]] = {}
    job = None
    in_jobs = False
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        depth = len(line) - len(line.lstrip())
        if depth == 0:
            in_jobs = stripped == "jobs:"
        elif in_jobs and depth == 2:
            job = stripped.rstrip(":")
            found[job] = {}
        elif in_jobs and depth == 4 and job is not None:
            key, _, value = stripped.partition(":")
            found[job][key] = value.strip()
    return found


def gate_step(path: Path) -> list[str]:
    """The lines of the gate job's body, comments dropped."""
    lines = path.read_text().splitlines()
    start = lines.index(f"  {GATE}:")
    body = []
    for line in lines[start + 1 :]:
        if line.strip() and not line.startswith("    "):
            break
        if line.strip() and not line.strip().startswith("#"):
            body.append(line.strip())
    return body


def needs_of(keys: dict[str, str]) -> list[str]:
    return [name.strip() for name in keys.get("needs", "").strip("[]").split(",") if name.strip()]


def test_the_gate_needs_every_other_job():
    # Except the jobs that run after it: they need the gate, so their result
    # can never reach it. ci-report (#445) is the only one.
    workflow = jobs(CI_YML)
    assert GATE in workflow
    listed = re.fullmatch(r"\[(.*)\]", workflow[GATE]["needs"])
    assert listed, "the gate's needs is a flow list"
    needs = [name.strip() for name in listed.group(1).split(",")]
    after = {job for job, keys in workflow.items() if GATE in needs_of(keys)}
    assert after == AFTER_GATE
    assert sorted(needs) == sorted(set(workflow) - {GATE} - after)
    assert len(needs) == len(set(needs))


def test_a_job_after_the_gate_needs_nothing_else_and_nothing_needs_it():
    # Needing a job before the gate as well would not change when it runs,
    # but a job that needed it would sit outside the gate.
    workflow = jobs(CI_YML)
    for job in AFTER_GATE:
        assert needs_of(workflow[job]) == [GATE]
        assert not any(job in needs_of(keys) for keys in workflow.values())


def test_the_gate_expects_exactly_the_jobs_it_needs_and_allows_no_skip():
    needs = [name.strip() for name in jobs(CI_YML)[GATE]["needs"].strip("[]").split(",")]
    run_line = next(line for line in gate_step(CI_YML) if line.startswith("run:"))
    words = run_line.split()
    assert words[:4] == ["run:", "python3", "tools/ci_gate.py", "--expect"]
    assert words[4:] == needs
    assert "--may-skip" not in run_line


def test_the_gate_runs_whatever_its_jobs_ended_with():
    # Without always(), a failed or cancelled job would skip the gate, and a
    # skipped required check passes on GitHub.
    assert jobs(CI_YML)[GATE]["if"] == "always()"


def test_the_gate_reads_github_s_results_of_the_jobs_it_needs():
    assert "NEEDS: ${{ toJSON(needs) }}" in gate_step(CI_YML)


def test_the_gate_check_name_is_its_job_id():
    # No matrix (which adds its values to the name) and no display name, so
    # the check a ruleset requires is named `ci-gate` and stays so.
    gate_keys = jobs(CI_YML)[GATE]
    assert "strategy" not in gate_keys and "name" not in gate_keys


def test_no_job_or_step_of_ci_yml_hides_a_failure_from_the_gate():
    # continue-on-error turns a job's failure into success in `needs`, and a
    # step's failure into the job's success, so the gate would not see it.
    text = "\n".join(line.split("#", 1)[0] for line in CI_YML.read_text().splitlines())
    assert "continue-on-error" not in text
