"""One extension build per CI job (#435): the uv commands of ci.yml and macos.yml and tools/check_extension_build.py.

A CI

A CI job that runs Python installs the locked dependencies without the
project, builds the extension once with `maturin develop`, and never lets a
`uv run` sync the environment, which would install the project and build
the extension again in the release profile.
"""

import importlib.util
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"

spec = importlib.util.spec_from_file_location("check_extension_build", REPO_ROOT / "tools" / "check_extension_build.py")
assert spec is not None and spec.loader is not None
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


def job_commands(workflow: Path) -> dict[str, list[str]]:
    """Each job of a workflow and the shell commands of its `run:` steps, in order, comments dropped."""
    jobs: dict[str, list[str]] = {}
    job = ""
    block_indent = None
    in_jobs = False
    for line in workflow.read_text().splitlines():
        stripped = line.strip()
        depth = len(line) - len(line.lstrip())
        if block_indent is not None:
            if not stripped or depth >= block_indent:
                if stripped and not stripped.startswith("#"):
                    jobs[job].append(stripped)
                continue
            block_indent = None
        if depth == 0 and stripped:
            in_jobs = stripped == "jobs:"
            continue
        if not in_jobs or not stripped or stripped.startswith("#"):
            continue
        if depth == 2 and stripped.endswith(":"):
            job = stripped[:-1]
            jobs[job] = []
            continue
        match = re.match(r"(?:- )?run: (.*)$", stripped)
        if match and job:
            command = match.group(1)
            if command in ("|", ">"):
                block_indent = depth + 2
            else:
                jobs[job].append(command)
    return jobs


def uv_commands(commands: list[str], verb: str) -> list[str]:
    return [c for c in commands if re.search(rf"\buv {verb}\b", c)]


CI_JOBS = job_commands(WORKFLOWS / "ci.yml")
MACOS_JOBS = job_commands(WORKFLOWS / "macos.yml")
JOBS = {**CI_JOBS, **MACOS_JOBS}
PYTHON_JOBS = [name for name, commands in JOBS.items() if uv_commands(commands, "sync")]


def test_the_workflow_parses_into_its_jobs():
    assert set(CI_JOBS) == {"build-and-test", "memory-harness", "ci-gate", "ci-report"}
    assert set(MACOS_JOBS) == {"linux", "macos", "platform-skips"}
    assert PYTHON_JOBS == ["build-and-test", "memory-harness", "linux", "macos"]


@pytest.mark.parametrize("job", PYTHON_JOBS)
def test_uv_sync_installs_the_locked_dependencies_without_the_project(job):
    for command in uv_commands(JOBS[job], "sync"):
        assert "--locked" in command.split(), command
        assert "--no-install-project" in command.split(), command


@pytest.mark.parametrize("job", PYTHON_JOBS)
def test_no_uv_run_syncs_the_environment(job):
    runs = uv_commands(JOBS[job], "run")
    assert runs
    for command in runs:
        assert command.startswith("uv run --no-sync "), command


@pytest.mark.parametrize("job", PYTHON_JOBS)
def test_the_job_builds_the_extension_once_in_the_debug_profile(job):
    builds = [c for c in JOBS[job] if "maturin" in c]
    assert builds == ["uv run --no-sync maturin develop --locked"]


@pytest.mark.parametrize("job", ["build-and-test", "memory-harness"])
def test_the_build_is_checked_after_it_and_after_the_last_python_step(job):
    commands = JOBS[job]
    checks = [i for i, c in enumerate(commands) if c == "uv run --no-sync python tools/check_extension_build.py"]
    build = commands.index("uv run --no-sync maturin develop --locked")
    last_python = max(i for i, c in enumerate(commands) if c.startswith("uv run") and "check_extension_build" not in c)
    assert len(checks) == 2
    assert checks[0] == build + 1
    assert checks[1] > last_python
    assert commands[checks[1] - 1] == "uv sync --locked --group dev --no-install-project --inexact --check"


# --------------------------------------------------------------------------
# tools/check_extension_build.py
# --------------------------------------------------------------------------


def layout(tmp_path: Path, extension: bytes = b"debug", built: bytes | None = b"debug", others: tuple[str, ...] = ()):
    package = tmp_path / "py-seqframe" / "seqframe"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    suffix = check.importlib.machinery.EXTENSION_SUFFIXES[0]
    ext = package / f"seqframe_core{suffix}"
    ext.write_bytes(extension)
    for name in others:
        (package / name).write_bytes(b"other")
    library = tmp_path / "target" / "debug" / "libseqframe_core.so"
    if built is not None:
        library.parent.mkdir(parents=True)
        library.write_bytes(built)
    return package, ext, library


def found(package: Path, imported: Path, ext: Path, library: Path) -> list[str]:
    return check.problems(package, imported, ext, library)


def test_the_debug_build_imported_from_the_checkout_passes(tmp_path):
    package, ext, library = layout(tmp_path)
    assert found(package, package / "__init__.py", ext, library) == []


# Explicit ids: without them pytest builds the third test's ID from its 10 MB
# value, and `pytest -v` printing that line stops the GitHub Actions runner.
@pytest.mark.parametrize(
    "extension",
    [b"debuG", b"release", b"debug" * 2_000_000],
    ids=["same-size", "different-size", "longer-than-one-read"],
)
def test_an_extension_another_build_replaced_fails(tmp_path, extension):
    # Same size and different bytes, a different size, and a file longer than one read.
    package, ext, library = layout(tmp_path, extension=extension)
    [problem] = found(package, package / "__init__.py", ext, library)
    assert "is not" in problem and "another profile" in problem


def test_files_longer_than_one_read_compare_by_content(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    a.write_bytes(b"x" * (3 << 22) + b"y")
    b.write_bytes(b"x" * (3 << 22) + b"y")
    assert check.same_bytes(a, b)
    b.write_bytes(b"x" * (3 << 22) + b"z")
    assert not check.same_bytes(a, b)


def test_a_missing_cargo_library_fails(tmp_path):
    package, ext, library = layout(tmp_path, built=None)
    [problem] = found(package, package / "__init__.py", ext, library)
    assert problem.startswith("cargo left no ")


def test_a_package_imported_from_site_packages_fails(tmp_path):
    package, _, library = layout(tmp_path)
    copy = tmp_path / "site-packages" / "seqframe"
    copy.mkdir(parents=True)
    ext = copy / "seqframe_core.so"
    ext.write_bytes(b"debug")
    problems = found(package, copy / "__init__.py", ext, library)
    assert problems[0].startswith("seqframe was imported from ")
    assert problems[1].startswith("seqframe.seqframe_core was loaded from ")
    # The checkout's own extension is then one the import did not load.
    assert problems[2].startswith(f"{package} holds other seqframe_core extensions: ")


def test_a_second_extension_in_the_package_fails(tmp_path):
    other = "seqframe_core.cpython-399-x86_64-linux-gnu.so"
    package, ext, library = layout(tmp_path, others=(other, "seqframe_core.pyi"))
    [problem] = found(package, package / "__init__.py", ext, library)
    assert problem.endswith(other)

