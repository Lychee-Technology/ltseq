"""The pinned Rust toolchain: one compiler for CI, the release and local builds (#473).

rust-toolchain.toml names the compiler, the channel DataFusion's own
rust-toolchain.toml names at the tag of the release Cargo.toml pins (AGENTS.md).
These tests hold that every build reads its compiler from that file: each
ci.yml and macos.yml job that runs cargo installs it through tools/install_rust_toolchain.sh
before its first cargo call, the release builds its wheels with the channel
the sdist's copy names, and the sdist ships the file. They read the files and
run the install script against stand-ins for rustup, rustc and cargo; they
cannot show what GitHub's runners or maturin-action do with them.

Which channel DataFusion pins cannot be checked here: the `datafusion` crate
on crates.io does not include its rust-toolchain.toml. What can be checked is
that the pin is a release channel no older than our own `rust-version`.
"""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from .test_ci_rust_cache import workflow_steps

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
TOOLCHAIN_FILE = REPO_ROOT / "rust-toolchain.toml"
INSTALL_SCRIPT = REPO_ROOT / "tools" / "install_rust_toolchain.sh"
INSTALL_STEP = "bash tools/install_rust_toolchain.sh"

PIN = tomllib.loads(TOOLCHAIN_FILE.read_text())["toolchain"]
CARGO = tomllib.loads((REPO_ROOT / "Cargo.toml").read_text())


def version(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split("."))


# --- the pin -----------------------------------------------------------------


def test_the_pin_is_a_release_channel_with_the_components_ci_runs():
    assert set(PIN) == {"channel", "components", "profile"}
    assert re.fullmatch(r"\d+\.\d+\.\d+", PIN["channel"]), PIN["channel"]
    assert sorted(PIN["components"]) == ["clippy", "rustfmt"]
    assert PIN["profile"] == "minimal"


def test_the_pin_is_no_older_than_our_rust_version():
    assert version(PIN["channel"]) >= version(CARGO["package"]["rust-version"])


def test_the_channel_line_is_the_one_the_install_script_reads():
    # The script reads the channel with sed, not a TOML parser (CI runs it
    # before any Python is set up), so the file keeps the one form it reads.
    lines = [line for line in TOOLCHAIN_FILE.read_text().splitlines() if line.startswith("channel")]
    assert lines == [f'channel = "{PIN["channel"]}"']


# --- ci.yml and macos.yml ------------------------------------------------------------------

CI_JOBS = {**workflow_steps(WORKFLOWS / "ci.yml"), **workflow_steps(WORKFLOWS / "macos.yml")}


def builds_rust(step: dict) -> bool:
    run = step.get("run", "")
    return bool(re.search(r"\bcargo\b|\bmaturin\b", run))


RUST_JOBS = [job for job, steps in CI_JOBS.items() if any(builds_rust(step) for step in steps)]


def test_the_jobs_that_build_rust_are_the_ones_expected():
    assert RUST_JOBS == ["build-and-test", "memory-harness", "linux", "macos"]


@pytest.mark.parametrize("job", RUST_JOBS)
def test_each_rust_job_installs_the_pin_before_its_first_cargo_call(job):
    steps = CI_JOBS[job]
    installs = [i for i, step in enumerate(steps) if step.get("run") == INSTALL_STEP]
    assert len(installs) == 1, job
    first_build = min(i for i, step in enumerate(steps) if builds_rust(step))
    assert installs[0] < first_build, job


@pytest.mark.parametrize("path", sorted(WORKFLOWS.glob("*.yml")), ids=lambda p: p.name)
def test_no_workflow_installs_another_toolchain(path):
    # An action that installs `stable`, or a variable that overrides the
    # file, would build with a compiler the cache key and the lints do not
    # account for.
    text = "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("#"))
    assert "dtolnay/rust-toolchain" not in text
    assert not re.search(r"toolchain:\s*(stable|beta|nightly)\b", text)
    assert "RUSTUP_TOOLCHAIN" not in text
    assert "rustup default" not in text and "rustup override" not in text


# --- the release ---------------------------------------------------------------

RELEASE_JOBS = workflow_steps(WORKFLOWS / "release.yml")
PLATFORM_JOBS = workflow_steps(WORKFLOWS / "release-platform.yml")


def test_the_wheels_are_built_with_the_sdists_pin():
    steps = PLATFORM_JOBS["wheels"]
    [read] = [i for i, step in enumerate(steps) if step.get("id") == "toolchain"]
    assert "build/rust-toolchain.toml" in steps[read]["run"]
    builds = [i for i, step in enumerate(steps) if str(step.get("uses", "")).startswith("PyO3/maturin-action")]
    assert builds and all(read < i for i in builds)
    for i in builds:
        assert steps[i]["with"]["rust-toolchain"] == "${{ steps.toolchain.outputs.channel }}"


def test_the_wheels_read_the_pin_as_tomllib_does(tmp_path):
    # Run the step's script on the checkout's file: it must name the same
    # channel tomllib reads, and refuse a channel that is not a release.
    [step] = [step for step in PLATFORM_JOBS["wheels"] if step.get("id") == "toolchain"]
    match = re.fullmatch(r"python3 - build/rust-toolchain.toml <<'EOF'\n(.*)\nEOF", step["run"], re.DOTALL)
    assert match, step["run"]
    script = match.group(1)
    output = tmp_path / "output"

    def read(toml: str) -> subprocess.CompletedProcess:
        path = tmp_path / "rust-toolchain.toml"
        path.write_text(toml)
        output.write_text("")
        return subprocess.run(
            [sys.executable, "-", str(path)],
            input=script,
            text=True,
            capture_output=True,
            env={**os.environ, "GITHUB_OUTPUT": str(output)},
        )

    result = read(TOOLCHAIN_FILE.read_text())
    assert result.returncode == 0, result.stderr
    assert output.read_text() == f"channel={PIN['channel']}\n"
    result = read('[toolchain]\nchannel = "stable"\n')
    assert result.returncode != 0
    assert output.read_text() == ""


def test_the_sdist_ships_the_pin():
    assert "/rust-toolchain.toml" in CARGO["package"]["include"]
    [check] = [step for step in RELEASE_JOBS["sdist"] if step.get("name") == "Check the sdist's contents"]
    assert r"rust-toolchain\.toml" in check["run"]
    assert '"rust-toolchain.toml"' in check["run"].split("for needed in", 1)[1].splitlines()[0]


def test_a_change_to_the_pin_runs_the_release_on_its_pull_request():
    text = (WORKFLOWS / "release.yml").read_text()
    paths = text.split("\n  pull_request:\n", 1)[1].split("\n  workflow_dispatch:", 1)[0]
    assert "      - rust-toolchain.toml\n" in paths


# --- the install script -------------------------------------------------------


def fake_tools(bin_dir: Path, rustc_version: str, log: Path) -> None:
    """Stand-ins for rustup, rustc and cargo that log how they were called."""
    bin_dir.mkdir()
    tools = {
        "rustup": f'echo "rustup $*" >> "{log}"\n[ "$1 $2" = "show active-toolchain" ] && echo "{rustc_version}-fake (overridden)"\nexit 0\n',
        "rustc": f'echo "rustc $*" >> "{log}"\nif [ "$1" = -vV ]; then echo "release: {rustc_version}"; else echo "rustc {rustc_version} (0000000 2026-01-01)"; fi\n',
        "cargo": f'echo "cargo $*" >> "{log}"\necho "cargo {rustc_version}"\n',
    }
    for name, body in tools.items():
        path = bin_dir / name
        path.write_text("#!/bin/sh\n" + body)
        path.chmod(path.stat().st_mode | stat.S_IXUSR)


def run_install(tmp_path: Path, toml: str, rustc_version: str) -> tuple[subprocess.CompletedProcess, list[str]]:
    work = tmp_path / "checkout"
    work.mkdir()
    (work / "rust-toolchain.toml").write_text(toml)
    log = tmp_path / "calls.log"
    log.write_text("")
    fake_tools(tmp_path / "bin", rustc_version, log)
    bash = shutil.which("bash")
    assert bash
    result = subprocess.run(
        [bash, str(INSTALL_SCRIPT)],
        cwd=work,
        text=True,
        capture_output=True,
        env={**os.environ, "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}"},
    )
    return result, log.read_text().splitlines()


def test_the_install_script_installs_the_pin_and_accepts_it(tmp_path):
    result, calls = run_install(tmp_path, TOOLCHAIN_FILE.read_text(), PIN["channel"])
    assert result.returncode == 0, result.stderr
    assert calls[0] == "rustup toolchain install"
    assert "rustc -vV" in calls


def test_the_install_script_fails_when_cargo_would_run_another_compiler(tmp_path):
    other = ".".join(str(part) for part in (*version(PIN["channel"])[:2], version(PIN["channel"])[2] + 1))
    result, _ = run_install(tmp_path, TOOLCHAIN_FILE.read_text(), other)
    assert result.returncode == 1
    assert f"pins {PIN['channel']}, but cargo here runs: rustc {other} " in result.stderr


def test_the_install_script_does_not_take_a_prefix_for_the_channel(tmp_path):
    # rustc 1.99.10 is not the pinned 1.99.1.
    result, _ = run_install(tmp_path, TOOLCHAIN_FILE.read_text(), PIN["channel"] + "0")
    assert result.returncode == 1


@pytest.mark.parametrize(
    "toml",
    [
        "[toolchain]\n",
        '[toolchain]\nchannel = "1.99.1"\nchannel = "1.99.2"\n',
        "[toolchain]\nchannel = '1.99.1'\n",
    ],
    ids=["no-channel", "two-channels", "single-quoted"],
)
def test_the_install_script_refuses_a_file_it_cannot_read(tmp_path, toml):
    result, calls = run_install(tmp_path, toml, PIN["channel"])
    assert result.returncode == 1
    assert "must hold exactly one line" in result.stderr
    assert calls == []
