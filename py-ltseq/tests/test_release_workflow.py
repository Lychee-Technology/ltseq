"""The release workflow's job graph: one pipeline per kind and platform (#443).

release.yml builds the sdist, then calls release-platform.yml once per kind
and platform; each call builds that platform's wheels and tests them, so a
platform's tests wait for its own wheels only. The publish jobs wait for
every call. These tests read the two files as text and hold that graph and
what the release relies on: every platform and Python version, the abi3
experiment's non-gating jobs and the guard that skips its tests when its
wheels were not uploaded, the artifact names the publish jobs download,
and no publishing outside release.yml. They cannot replace a run on GitHub
(docs/CI_RELEASE.md).
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
RELEASE = (WORKFLOWS / "release.yml").read_text()
PLATFORM = (WORKFLOWS / "release-platform.yml").read_text()

PLATFORMS = [
    ("ubuntu-24.04", "x86_64", "2_28"),
    ("ubuntu-24.04-arm", "aarch64", "2_28"),
    ("macos-15", "aarch64", None),
    ("macos-15-intel", "x86_64", None),
]
KINDS = """${{ fromJSON(startsWith(github.ref, 'refs/tags/') && '["cp"]' || '["cp", "abi3"]') }}"""


def uncommented(text: str) -> str:
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))


def top_level(text: str, key: str) -> str:
    """The block under a top-level `key:`, comments dropped."""
    match = re.search(rf"^{key}:\n((?:[ #].*\n|\n)*)", text, re.MULTILINE)
    assert match, key
    return uncommented(match.group(1))


def jobs(text: str) -> dict[str, str]:
    """Each job of a workflow and its lines (indented as in the file), comments dropped."""
    found: dict[str, str] = {}
    for match in re.finditer(r"^  ([\w-]+):\n((?:    .*\n|\s*\n|  #.*\n)*)", top_level(text, "jobs") + "\n", re.MULTILINE):
        found[match.group(1)] = match.group(2)
    return found


RELEASE_JOBS = jobs(RELEASE)
PLATFORM_JOBS = jobs(PLATFORM)


def key(job: str, name: str) -> str | None:
    """A job's own scalar `name:` (indented four spaces)."""
    match = re.search(rf"^    {name}: (.+)$", job, re.MULTILINE)
    return match.group(1).strip() if match else None


def test_the_reader_sees_every_job():
    assert list(RELEASE_JOBS) == ["sdist", "platform", "publish-testpypi", "publish-pypi"]
    assert list(PLATFORM_JOBS) == ["wheels", "test"]


def test_every_kind_and_platform_is_its_own_pipeline():
    job = RELEASE_JOBS["platform"]
    assert key(job, "uses") == "./.github/workflows/release-platform.yml"
    assert key(job, "needs") == "sdist"
    assert re.search(r"^      fail-fast: false$", job, re.MULTILINE)
    assert f"        kind: {KINDS}\n" in job
    listed = re.findall(r"^          - \{ (.+) \}$", job, re.MULTILINE)
    expected = [
        f'os: {os}, target: {target}' + (f', manylinux: "{manylinux}"' if manylinux else "") for os, target, manylinux in PLATFORMS
    ]
    assert listed == expected
    for name in ("kind", "os", "target"):
        assert re.search(rf"^      {name}: \$\{{\{{ matrix\.(platform\.)?{name} \}}\}}$", job, re.MULTILINE), name
    assert "      manylinux: ${{ matrix.platform.manylinux || '' }}\n" in job


def test_a_platforms_tests_wait_for_its_own_wheels_only():
    assert key(PLATFORM_JOBS["wheels"], "needs") is None
    assert key(PLATFORM_JOBS["test"], "needs") == "wheels"
    assert re.search(r"^        python-version: \[\"3\.13\", \"3\.14\"\]$", PLATFORM_JOBS["test"], re.MULTILINE)
    # Both run on the platform the call names; the wheels of a Linux
    # platform are built in its manylinux container.
    for job in PLATFORM_JOBS.values():
        assert key(job, "runs-on") == "${{ inputs.os }}"
    assert "container: ${{ inputs.manylinux && format('quay.io/pypa/manylinux_{0}_{1}', inputs.manylinux, inputs.target) || '' }}" in PLATFORM_JOBS["wheels"]


def test_the_called_workflow_runs_only_when_called():
    assert re.findall(r"^  (\w+):", top_level(PLATFORM, "on"), re.MULTILINE) == ["workflow_call"]


def test_publishing_waits_for_every_pipeline_and_testpypi_comes_first():
    assert key(RELEASE_JOBS["publish-testpypi"], "needs") == "[sdist, platform]"
    assert key(RELEASE_JOBS["publish-pypi"], "needs") == "publish-testpypi"
    for name in ("publish-testpypi", "publish-pypi"):
        assert key(RELEASE_JOBS[name], "if") == "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')"


def test_the_publish_jobs_download_the_tested_cp_wheels():
    upload = "name: wheels-${{ inputs.kind }}-${{ inputs.os }}"
    assert upload in PLATFORM_JOBS["wheels"]
    assert upload in PLATFORM_JOBS["test"]
    for name in ("publish-testpypi", "publish-pypi"):
        assert "pattern: wheels-cp-*" in RELEASE_JOBS[name]


@pytest.mark.parametrize("job", ["wheels", "test"])
def test_only_the_abi3_experiment_is_non_gating(job):
    assert key(PLATFORM_JOBS[job], "continue-on-error") == "${{ inputs.kind == 'abi3' }}"


def test_no_other_release_job_is_non_gating():
    for name, job in RELEASE_JOBS.items():
        assert "continue-on-error" not in job, name


def test_only_release_yml_publishes():
    text = uncommented(PLATFORM)
    for word in ("id-token", "environment:", "gh-action-pypi-publish", "secrets"):
        assert word not in text, word
    assert top_level(PLATFORM, "permissions").split() == ["contents:", "read"]


def test_the_called_workflow_sets_the_deployment_target_itself():
    # A called workflow does not inherit the caller's `env`.
    assert top_level(PLATFORM, "env").strip() == 'MACOSX_DEPLOYMENT_TARGET: "12.0"'
    assert not re.search(r"^env:", RELEASE, re.MULTILINE)


def test_a_change_to_either_file_runs_the_release_on_its_pull_request():
    paths = top_level(RELEASE, "on")
    for name in ("release.yml", "release-platform.yml"):
        assert f"      - .github/workflows/{name}\n" in paths, name


def steps(job: str) -> list[str]:
    """A job's steps, each the lines of one `- ` item under `steps:`."""
    body = job.split("    steps:\n", 1)[1]
    return re.split(r"^      - ", body, flags=re.MULTILINE)[1:]


WHEEL_STEPS = steps(PLATFORM_JOBS["wheels"])
TEST_IF = key(PLATFORM_JOBS["test"], "if")


def the_tests_run(kind: str, failed_step: int | None) -> bool:
    """Whether GitHub starts a platform's test jobs, given the wheel step that failed.

    The rules this applies, all documented by GitHub: a step without a status
    function in its `if` runs only when every step before it passed, so the
    last step sets `built` only when no step failed; an output that was
    never set reads as ''; a failed job with `continue-on-error` counts as
    succeeded for `needs` (run 48231891578 showed it for a called workflow,
    docs/CI_RELEASE.md); and a job `if` without a status function also
    needs its `needs` to have succeeded.
    """
    built = "true" if failed_step is None else ""
    wheels_succeeded = failed_step is None or kind == "abi3"
    # The guard uses only `||`, `==`, `!=` and quoted strings, which mean the
    # same in Python once `||` is spelled `or`.
    assert not re.search(r"&&|!(?!=)|\(", TEST_IF), TEST_IF
    context = SimpleNamespace(kind=kind)
    needs = SimpleNamespace(wheels=SimpleNamespace(outputs=SimpleNamespace(built=built)))
    guard = eval(TEST_IF.replace("||", "or"), {"__builtins__": {}}, {"inputs": context, "needs": needs})
    return wheels_succeeded and guard


def test_the_wheels_job_reports_an_upload_only_from_its_last_step():
    job = PLATFORM_JOBS["wheels"]
    assert "    outputs:\n      built: ${{ steps.built.outputs.built }}\n" in job
    last = WHEEL_STEPS[-1]
    assert "id: built\n" in last
    assert 'run: echo "built=true" >> "$GITHUB_OUTPUT"\n' in last
    assert "if:" not in last
    assert "actions/upload-artifact" in WHEEL_STEPS[-2]
    # A step that runs after a failure, or that does not stop the job when
    # it fails, would let the last step report a wheel that was not uploaded.
    for step in WHEEL_STEPS:
        assert "continue-on-error" not in step, step
        assert not re.search(r"\b(always|failure|cancelled)\(", step), step
    assert sum("id: built" in step for step in WHEEL_STEPS) == 1


def test_the_tests_guard_names_only_the_abi3_kind():
    assert TEST_IF == "inputs.kind != 'abi3' || needs.wheels.outputs.built == 'true'"


@pytest.mark.parametrize("failed_step", [None, *range(len(WHEEL_STEPS))])
@pytest.mark.parametrize("kind", ["cp", "abi3"])
def test_a_platforms_tests_start_only_after_its_wheels_were_uploaded(kind, failed_step):
    # The forced-failure run 48231891578 started both abi3 tests after a
    # failed abi3 wheel job; they failed at the download (#443).
    assert the_tests_run(kind, failed_step) == (failed_step is None)
