"""The cargo cache of ci.yml: what keys it, what is saved, who can write it (#439).

docs/CI_RUST_CACHE.md gives the reasons and the measurements. These tests
keep the policy from drifting: every cargo cache is keyed by the runner
image, the compiler and the lockfile (and the Python version where pyo3 is
built for more than one), a restore never crosses a compiler or an image,
each job trims its cache to what the next run reuses after its last build,
and nothing a fork can run writes a cache that `main` reads. They read the
workflow files; they cannot replace a run on GitHub.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
CI_YML = WORKFLOWS / "ci.yml"
TRIM = REPO_ROOT / "tools" / "trim_cargo_cache.sh"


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


def step_index(job: str, predicate) -> list[int]:
    return [i for i, step in enumerate(JOBS[job]) if predicate(step)]


def builds(step: dict) -> bool:
    """A step that compiles Rust: a cargo build, check or test, or maturin."""
    run = step.get("run", "")
    return bool(re.search(r"\bcargo (clippy|test|build|check)\b|\bmaturin (develop|build)\b", run))


def test_the_parser_reads_the_workflow():
    assert set(JOBS) == {"build-and-test", "macos", "platform-skips", "memory-harness"}
    assert all(step.get("name") or step.get("uses") for steps in JOBS.values() for step in steps)
    assert CACHE_JOBS == ["build-and-test", "macos", "memory-harness"]


def test_the_parser_reads_block_scalars_and_mappings():
    [step] = [s for s in JOBS["build-and-test"] if s.get("name") == "Name the Rust compiler"]
    assert step["run"].splitlines() == ["rustc -vV", 'echo "hash=$(rustc -vV | shasum -a 256 | cut -c1-16)" >> "$GITHUB_OUTPUT"']
    [clippy] = [s for s in JOBS["build-and-test"] if s.get("name") == "Run clippy"]
    assert clippy["env"] == {"PYO3_PYTHON": "${{ steps.python.outputs.python-path }}"}


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_the_cache_holds_the_registry_the_git_sources_and_target(job, index, step):
    assert step["with"]["path"].splitlines() == ["~/.cargo/registry", "~/.cargo/git", "target"]


def key_parts(key: str) -> list[str]:
    return re.findall(r"\$\{\{\s*(.*?)\s*\}\}", key)


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_the_key_names_the_image_the_compiler_and_the_lockfile(job, index, step):
    key = step["with"]["key"]
    parts = key_parts(key)
    assert parts[:3] == ["runner.os", "steps.image.outputs.os", "steps.rustc.outputs.hash"], key
    assert parts[-1] == "hashFiles('Cargo.lock')", key
    # A job that builds pyo3 for more than one interpreter keys each apart (#401).
    python_matrix = "matrix.python-version" in key
    assert python_matrix == (job in ("build-and-test", "macos")), key


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_a_restore_key_never_crosses_a_compiler_or_an_image(job, index, step):
    key = step["with"]["key"]
    restore = step["with"]["restore-keys"]
    assert "\n" not in restore
    # The one restore key is the primary key without the lockfile's hash: a
    # changed lockfile restores the entry of the same image, compiler (and
    # Python version), never one built by another compiler.
    assert key == restore + "${{ hashFiles('Cargo.lock') }}"
    assert "steps.rustc.outputs.hash" in restore and "steps.image.outputs.os" in restore


@pytest.mark.parametrize("job, index, step", CACHES, ids=CACHE_JOBS)
def test_the_compiler_and_image_are_named_before_the_cache_step(job, index, step):
    [toolchain] = step_index(job, lambda s: str(s.get("uses", "")).startswith("dtolnay/rust-toolchain"))
    [rustc] = step_index(job, lambda s: s.get("id") == "rustc")
    [image] = step_index(job, lambda s: s.get("id") == "image")
    assert toolchain < rustc < index and image < index
    assert JOBS[job][rustc]["run"].startswith("rustc -vV\n")


def test_the_compiler_hash_reads_all_of_rustc_vv(tmp_path):
    # The step's script, run against a stand-in rustc: a change in any line
    # of `rustc -vV` (here the LLVM version alone) changes the hash.
    shasum = shutil.which("shasum")
    if not shasum:
        pytest.skip("shasum is not installed")
    [step] = [s for s in JOBS["build-and-test"] if s.get("id") == "rustc"]
    hashes = []
    for llvm in ("22.1.6", "22.1.7"):
        bin_dir = tmp_path / llvm
        bin_dir.mkdir()
        rustc = bin_dir / "rustc"
        rustc.write_text(f"#!/bin/sh\nprintf 'rustc 1.97.1 (8bab26f4f 2026-07-14)\\nrelease: 1.97.1\\nLLVM version: {llvm}\\n'\n")
        rustc.chmod(0o755)
        output = tmp_path / f"output-{llvm}"
        env = {"PATH": f"{bin_dir}:{Path(shasum).parent}:/usr/bin:/bin", "GITHUB_OUTPUT": str(output)}
        subprocess.run(["bash", "-e", "-c", step["run"]], env=env, check=True, capture_output=True)
        [line] = output.read_text().splitlines()
        assert re.fullmatch(r"hash=[0-9a-f]{16}", line), line
        hashes.append(line)
    assert hashes[0] != hashes[1]


@pytest.mark.parametrize("job", ["build-and-test", "macos", "memory-harness"])
def test_the_trim_runs_after_every_build_and_before_the_cache_is_recorded(job):
    steps = JOBS[job]
    [trim] = step_index(job, lambda s: s.get("run") == "bash tools/trim_cargo_cache.sh")
    assert steps[trim]["if"] == "always()"
    assert max(step_index(job, builds)) < trim
    # Everything that reads target/ after the build, such as the extension
    # check of #435 and the timings upload, comes before the trim.
    readers = step_index(job, lambda s: "check_extension_build.py" in s.get("run", "") or "target/" in s.get("with", {}).get("path", ""))
    assert max(readers) < trim
    # The recorded size is the trimmed tree's, which is what is saved.
    assert steps[trim + 1]["name"] == "Record the cargo cache state and size"
    assert trim + 2 == len(steps)


def test_incremental_compilation_is_off_for_every_job():
    # A workflow-level env reaches every step of every job; no job or step
    # may turn it back on.
    text = CI_YML.read_text()
    assert re.search(r'^env:\n  CARGO_INCREMENTAL: "0"$', text, re.MULTILINE)
    assert text.count("CARGO_INCREMENTAL") == 1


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


def test_the_release_workflow_builds_without_a_cache():
    # A published wheel is built from a clean tree, never from a cache.
    text = (WORKFLOWS / "release.yml").read_text()
    assert "actions/cache" not in text
    assert "rust-cache" not in text and "sccache" not in text


# --------------------------------------------------------------------------
# tools/trim_cargo_cache.sh
# --------------------------------------------------------------------------


def touch(root: Path, *paths: str) -> None:
    for p in paths:
        f = root / p
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("x")


KEPT = [
    "target/CACHEDIR.TAG",
    "target/debug/deps/libarrow-0123abcd.rlib",
    "target/debug/deps/libarrow-0123abcd.rmeta",
    "target/debug/deps/arrow-0123abcd.d",
    "target/debug/deps/libpyo3-4567.rlib",
    "target/debug/.fingerprint/arrow-0123abcd/lib-arrow",
    "target/debug/build/zstd-sys-89ab/output",
    "target/debug/build/zstd-sys-89ab/out/libzstd.a",
    "target/release/deps/libarrow-cdef.rlib",
    "cargo-home/registry/cache/index.crates.io-1949cf8c6b5b557f/arrow-60.2.0.crate",
    "cargo-home/registry/index/index.crates.io-1949cf8c6b5b557f/.cache/ar/ro/arrow",
    "cargo-home/git/db/some-repo/HEAD",
]

REMOVED = [
    "target/cargo-timings/cargo-timing.html",
    "target/debug/incremental/ltseq_core-1x2y/s-abc/query-cache.bin",
    "target/debug/deps/ltseq_core-553250476e478131",
    "target/debug/deps/ltseq_core-553250476e478131.d",
    "target/debug/deps/libltseq_core-2325d65089aa8cf6.rmeta",
    "target/debug/deps/libltseq_core.so",
    "target/debug/deps/ltseq_core-feed.dSYM/Contents/Info.plist",
    "target/debug/.fingerprint/ltseq_core-2325d65089aa8cf6/lib-ltseq_core",
    "target/debug/build/ltseq_core-77aa/output",
    "target/debug/libltseq_core.so",
    "target/debug/libltseq_core.d",
    "target/debug/.cargo-lock",
    "target/debug/examples/ex-1",
    "target/release/incremental/ltseq_core-9/x",
    "target/release/libltseq_core.dylib",
    "cargo-home/registry/src/index.crates.io-1949cf8c6b5b557f/arrow-60.2.0/src/lib.rs",
]


@pytest.mark.parametrize("how", ["argument", "environment", "default"])
def test_the_trim_keeps_the_dependencies_and_drops_the_rest(tmp_path, how):
    touch(tmp_path, *KEPT, *REMOVED)
    target = tmp_path / "target"
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path), "CARGO_HOME": str(tmp_path / "cargo-home")}
    args = ["bash", str(TRIM)]
    if how == "argument":
        args.append(str(target))
    elif how == "environment":
        env["CARGO_TARGET_DIR"] = str(target)
    subprocess.run(args, cwd=tmp_path, env=env, check=True)
    for p in KEPT:
        assert (tmp_path / p).exists(), p
    for p in REMOVED:
        assert not (tmp_path / p).exists(), p
    assert not (tmp_path / "cargo-home" / "registry" / "src").exists()


def test_the_trim_succeeds_on_a_job_that_built_nothing(tmp_path):
    # A job that failed before its cache step has no target/ and no cargo
    # home; the trim runs anyway (`if: always()`) and must not fail it twice.
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path)}
    subprocess.run(["bash", str(TRIM)], cwd=tmp_path, env=env, check=True)
    assert list(tmp_path.iterdir()) == []
