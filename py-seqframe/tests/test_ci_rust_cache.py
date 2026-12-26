"""The cargo cache of ci.yml: what keys it and who can write it (#439).

#439 evaluated the cache and left it as it is until a candidate is measured
on GitHub's runners (docs/CI_RUST_CACHE.md). These tests hold what that
evaluation relies on in the cache that stays: every cargo cache is keyed by
the runner image, the pinned toolchain (#473) and the manifest and lockfile
(and the Python version where pyo3 is built for more than one, #401), a
restore never crosses an image, a Python version or a compiler, and nothing
a fork can run writes a cache that `main` reads. They read the workflow
files; they cannot replace a run on GitHub.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
CI_YML = WORKFLOWS / "ci.yml"


def workflow_steps(path: Path) -> dict[str, list[dict]]:
    """Each job of a workflow file and its steps, in order.

    A step is a dict of its keys: scalars as their text, `with` and `env` as
    dicts, a block scalar (`run: |`) as its lines joined. Comments are dropped.
    The workflows are written in one indentation style (jobs at 2, steps at
    6, step keys at 8), which this relies on and checks.
    """
    jobs: dict[str, list[dict]] = {}
    job = None
    in_jobs = False
    step: dict | None = None
    mapping: str | None = None
    # A block scalar being read: the dict holding it, its key, its indentation.
    block: tuple[dict, str, int] | None = None
    for line in path.read_text().splitlines():
        stripped = line.strip()
        depth = len(line) - len(line.lstrip())
        if block is not None:
            holder, key, indent = block
            if not stripped or depth >= indent:
                holder[key] += line[indent:] + "\n"
                continue
            holder[key] = holder[key].strip("\n")
            block = None
        if not stripped or stripped.startswith("#"):
            continue
        if depth == 0:
            in_jobs = stripped == "jobs:"
            continue
        if not in_jobs:
            continue
        if depth == 2:
            job = stripped.rstrip(":")
            jobs[job] = []
            step = None
            continue
        if depth == 6 and stripped.startswith("- "):
            step = {}
            assert job is not None
            jobs[job].append(step)
            stripped = stripped[2:]
            depth = 8
        if step is None:
            continue
        key, _, value = stripped.partition(":")
        value = value.strip()
        if depth == 8:
            holder = step
            mapping = None
        elif depth == 10 and mapping is not None:
            holder = step[mapping]
        else:
            continue
        if value in ("|", ">"):
            holder[key] = ""
            block = (holder, key, depth + 2)
        elif value:
            holder[key] = value
        else:
            holder[key] = {}
            mapping = key
    if block is not None:
        block[0][block[1]] = block[0][block[1]].strip("\n")
    return jobs


JOBS = workflow_steps(CI_YML)


def cargo_caches() -> list[tuple[str, int, dict]]:
    """Every actions/cache step that saves a cargo target directory: (job, index, step)."""
    found = []
    for job, steps in JOBS.items():
        for i, step in enumerate(steps):
            if str(step.get("uses", "")).startswith("actions/cache") and "target" in step.get("with", {}).get("path", "").splitlines():
                found.append((job, i, step))
    return found


CACHES = cargo_caches()
CACHE_JOBS = [job for job, _, _ in CACHES]


def test_the_parser_reads_the_workflow():
    assert set(JOBS) == {"build-and-test", "memory-harness", "ci-gate", "ci-report"}
    assert all(step.get("name") or step.get("uses") for steps in JOBS.values() for step in steps)
    assert CACHE_JOBS == ["build-and-test", "memory-harness"]


def test_the_parser_reads_block_scalars_and_mappings():
    steps = {s.get("name"): s for s in JOBS["build-and-test"]}
    assert steps["Check nothing resynced the environment or rebuilt the extension"]["run"].splitlines() == [
        "uv sync --locked --group dev --no-install-project --inexact --check",
        "uv run --no-sync python tools/check_extension_build.py",
    ]
    assert steps["Run clippy"]["env"] == {"PYO3_PYTHON": "${{ steps.python.outputs.python-path }}"}


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_the_cache_holds_the_registry_the_git_sources_and_target(job, index, step):
    assert step["with"]["path"].splitlines() == ["~/.cargo/registry", "~/.cargo/git", "target"]


def key_parts(key: str) -> list[str]:
    return re.findall(r"\$\{\{\s*(.*?)\s*\}\}", key)


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_the_key_names_the_image_the_toolchain_the_manifest_and_the_lockfile(job, index, step):
    key = step["with"]["key"]
    parts = key_parts(key)
    assert parts[:2] == ["runner.os", "steps.image.outputs.os"], key
    # Cargo puts the compiler's version into every artifact's hash, so an
    # entry built by another compiler holds nothing a build can reuse. The
    # compiler is the one rust-toolchain.toml pins (#473), so hashing the
    # file puts the compiler into the key.
    assert parts[-2] == "hashFiles('rust-toolchain.toml')", key
    # Cargo.toml holds the profiles, so a profile change saves a new entry
    # instead of restoring artifacts built under the old one as an exact hit.
    assert parts[-1] == "hashFiles('Cargo.toml', 'Cargo.lock')", key
    # A job that builds pyo3 for more than one interpreter keys each apart (#401).
    python_matrix = "matrix.python-version" in key
    assert python_matrix == (job == "build-and-test"), key


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_a_restore_key_never_crosses_an_image_a_python_version_or_a_compiler(job, index, step):
    key = step["with"]["key"]
    restore = step["with"]["restore-keys"]
    assert "\n" not in restore
    # The one restore key is the primary key without the hash of the
    # manifest and lockfile: a changed manifest or lockfile restores the
    # entry of the same image (and Python version) and the same compiler,
    # never another's. A new pin starts cold rather than restoring the old
    # compiler's artifacts, which nothing would reuse and every later entry
    # would carry on as dead weight.
    assert key == restore + "${{ hashFiles('Cargo.toml', 'Cargo.lock') }}"
    assert restore.endswith("-${{ hashFiles('rust-toolchain.toml') }}-"), restore


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_the_image_is_named_before_the_cache_step(job, index, step):
    [image] = [i for i, s in enumerate(JOBS[job]) if s.get("id") == "image"]
    assert image < index


def test_no_fork_can_run_a_workflow_that_saves_a_cache_main_reads():
    # actions/cache scopes an entry to the ref that saved it; a run reads its
    # own ref's entries and the default branch's. A pull_request run saves
    # into refs/pull/<n>/merge, which neither main nor another pull request
    # reads. Only triggers that run in the base repository's own context on
    # behalf of a fork (pull_request_target, workflow_run) could save into
    # main's scope, so ci.yml must not use them.
    text = CI_YML.read_text()
    on = text.split("\non:\n", 1)[1].split("\n\n", 1)[0]
    events = re.findall(r"^  (\w+):", on, re.MULTILINE)
    assert events == ["push", "pull_request"]
    assert re.search(r"^  push:\n    branches: \[main\]$", on, re.MULTILINE)


@pytest.mark.parametrize("path", sorted(WORKFLOWS.glob("*.yml")), ids=lambda p: p.name)
def test_no_workflow_runs_in_the_base_context_for_a_fork(path):
    text = path.read_text()
    assert not re.search(r"^\s*(pull_request_target|workflow_run)\s*:", text, re.MULTILINE), path.name


@pytest.mark.parametrize("name", ["release.yml", "release-platform.yml", "macos.yml"])
def test_the_workflows_a_tag_starts_build_without_a_cache(name):
    # A published wheel is built from a clean tree, never from a cache;
    # #443 evaluated a cache for the manylinux builds and left them without
    # one (docs/CI_RELEASE.md). macos.yml runs too rarely for an entry to
    # survive until its next run, and would only take ci.yml's quota.
    text = (WORKFLOWS / name).read_text()
    assert "actions/cache" not in text
    assert "rust-cache" not in text and "sccache" not in text
