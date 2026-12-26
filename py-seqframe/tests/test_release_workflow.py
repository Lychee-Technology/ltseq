"""The release workflow's job graph: one pipeline per platform (#443).

release.yml builds the sdist, then calls release-platform.yml once per
platform; each call builds that platform's abi3 wheel (#476) and tests it,
so a platform's tests wait for its own wheel only. The publish jobs wait
for every call. These tests read the two files as text and hold that graph
and what the release relies on: every platform and Python version, one
abi3-py313 wheel per platform, no job that can fail without failing the
run, the artifact names the publish jobs download, and no publishing
outside release.yml. They cannot replace a run on GitHub
(docs/CI_RELEASE.md).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
RELEASE = (WORKFLOWS / "release.yml").read_text()
PLATFORM = (WORKFLOWS / "release-platform.yml").read_text()

PLATFORMS = [
    ("ubuntu-24.04", "x86_64", "2_28"),
    ("ubuntu-24.04-arm", "aarch64", "2_28"),
    ("macos-15", "aarch64", None),
]
PYTHONS = ["3.13", "3.14", "3.15"]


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


def test_every_platform_is_its_own_pipeline():
    job = RELEASE_JOBS["platform"]
    assert key(job, "uses") == "./.github/workflows/release-platform.yml"
    assert key(job, "needs") == "sdist"
    assert re.search(r"^      fail-fast: false$", job, re.MULTILINE)
    # The platform is the only dimension: no kind of wheel is left to choose.
    assert re.findall(r"^        (\w+):", job, re.MULTILINE) == ["platform", "exclude"]
    listed = re.findall(r"^          - \{ (.+) \}$", job, re.MULTILINE)
    expected = [
        f'os: {os}, target: {target}' + (f', manylinux: "{manylinux}"' if manylinux else "") for os, target, manylinux in PLATFORMS
    ]
    assert listed == expected
    for name in ("os", "target"):
        assert re.search(rf"^      {name}: \$\{{\{{ matrix\.(platform\.)?{name} \}}\}}$", job, re.MULTILINE), name
    assert "      manylinux: ${{ matrix.platform.manylinux || '' }}\n" in job


def test_only_a_pull_request_leaves_a_platform_out_and_only_macos():
    # A tag publishes, and a manual run rehearses, every platform.
    match = re.search(r"^        exclude: \$\{\{ fromJSON\((.+) == 'pull_request' && '(.+)' \|\| '(.+)'\) \}\}$", RELEASE_JOBS["platform"], re.MULTILINE)
    assert match and match.group(1) == "github.event_name"
    on_a_pull_request, otherwise = (json.loads(match.group(i)) for i in (2, 3))
    assert otherwise == []
    # Each excluded entry repeats its matrix entry in full, so it cannot miss it.
    assert on_a_pull_request == [
        {"platform": {"os": os, "target": target, **({"manylinux": manylinux} if manylinux else {})}}
        for os, target, manylinux in PLATFORMS
        if os.startswith("macos")
    ]


def test_a_platforms_tests_wait_for_its_own_wheels_only():
    assert key(PLATFORM_JOBS["wheels"], "needs") is None
    assert key(PLATFORM_JOBS["test"], "needs") == "wheels"
    listed = re.search(r"^        python-version: \[(.+)\]$", PLATFORM_JOBS["test"], re.MULTILINE)
    assert listed and [v.strip().strip('"') for v in listed.group(1).split(",")] == PYTHONS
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


def test_each_platform_builds_one_abi3_py313_wheel():
    wheels = PLATFORM_JOBS["wheels"]
    assert "args: --release --out dist --features pyo3/abi3-py313 -i python3.13\n" in wheels
    # The build step checks the tag, so a wheel that lost the feature fails
    # there and not at the install on 3.14.
    assert "seqframe-*-cp313-abi3-*.whl) ;;" in wheels
    assert "inputs.kind" not in uncommented(PLATFORM)
    assert re.findall(r"^      (\w+):\n        description", top_level(PLATFORM, "on"), re.MULTILINE) == ["os", "target", "manylinux"]


def test_the_oldest_supported_python_builds_the_wheel_and_matches_the_package():
    assert PYTHONS[0] == "3.13"
    pyproject = (REPO_ROOT / "pyproject.toml").read_text()
    assert 'requires-python = ">=3.13"' in pyproject
    for version in PYTHONS:
        assert f'"Programming Language :: Python :: {version}",' in pyproject, version


def test_the_publish_jobs_download_the_tested_wheels():
    upload = "name: wheels-${{ inputs.os }}"
    assert upload in PLATFORM_JOBS["wheels"]
    assert upload in PLATFORM_JOBS["test"]
    for name in ("publish-testpypi", "publish-pypi"):
        assert "pattern: wheels-*" in RELEASE_JOBS[name]


def test_the_wheels_hash_is_in_the_build_log_and_in_every_tests_log():
    """The release-candidate record ties each cell's result to a file (#563)."""
    wheels, test = PLATFORM_JOBS["wheels"], PLATFORM_JOBS["test"]
    assert wheels.index('shasum -a 256 "${wheels[0]}"') < wheels.index("actions/upload-artifact")
    hashed = test.index("run: shasum -a 256 dist/*.whl")
    assert test.index("actions/download-artifact") < hashed < test.index("pip\" install --no-index")


def test_no_release_job_is_non_gating():
    # A failing job of either file fails the run, so the publish jobs never
    # go ahead past a wheel that failed to build or test.
    for text in (RELEASE, PLATFORM):
        assert "continue-on-error" not in uncommented(text)
    assert key(PLATFORM_JOBS["test"], "if") is None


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


def test_a_change_to_what_the_quickstart_step_reads_runs_the_release():
    # quickstart_smoke.py runs the README's code on the bundled CSV.
    paths = top_level(RELEASE, "on")
    for path in ("README.md", "examples/stock.csv", "tools/quickstart_smoke.py"):
        assert f"      - {path}\n" in paths, path
