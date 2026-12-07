"""tools/ci_wheel.py: a debug wheel handed between jobs of one CI run, and every one refused (#440).

Each test builds a small checkout (a git repository with the package, a
Cargo.lock, pyproject.toml and cargo's library) and a wheel of it, then
changes one thing a consumer must not accept. The real wheel and the
workflow that moves it are measured in docs/CI_ARTIFACT_REUSE.md.
"""

from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import re
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

spec = importlib.util.spec_from_file_location("ci_wheel", REPO_ROOT / "tools" / "ci_wheel.py")
assert spec is not None and spec.loader is not None
ci_wheel = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci_wheel)

PY = ci_wheel.interpreter_tag()
ARCH = ci_wheel.machine()
SYSTEM = sys.platform
PLATFORM = {"linux": f"linux_{ARCH}", "darwin": f"macosx_11_0_{ARCH}"}.get(SYSTEM, f"linux_{ARCH}")
EXT = f"ltseq/ltseq_core.{sys.implementation.cache_tag}-test.so"
LIB = b"\x7fELF debug build of the extension"
FEATURES = ["pyo3/extension-module"]
SOURCES = {"__init__.py": b"__version__ = '0.1.0'\n", "core.py": b"x = 1\n", "py.typed": b""}


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch) -> Path:
    if SYSTEM not in ci_wheel.LIBRARY:
        pytest.skip(f"no cargo library name for {SYSTEM}")
    root = tmp_path / "checkout"
    package = root / "py-ltseq" / "ltseq"
    package.mkdir(parents=True)
    for name, data in SOURCES.items():
        (package / name).write_bytes(data)
    (root / "Cargo.lock").write_text("# lock\n")
    (root / "pyproject.toml").write_text('[tool.maturin]\nfeatures = ["pyo3/extension-module"]\n')
    (root / ".gitignore").write_text("target/\ndist/\n")
    git(root, "init", "-q")
    git(root, "add", ".")
    git(root, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "commit", "-q", "-m", "one")
    library = root / "target" / "debug" / ci_wheel.LIBRARY[SYSTEM]
    library.parent.mkdir(parents=True)
    library.write_bytes(LIB)
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    return root


def record_line(name: str, data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
    return f"{name},sha256={digest},{len(data)}"


def build_wheel(
    root: Path,
    *,
    extension: bytes = LIB,
    sources: dict[str, bytes] | None = None,
    extra: dict[str, bytes] | None = None,
    tags: str = "",
    record_override: dict[str, str] | None = None,
) -> Path:
    """A wheel of the checkout, as maturin lays one out."""
    tags = tags or f"{PY}-{PY}-{PLATFORM}"
    members = {f"ltseq/{name}": data for name, data in (SOURCES if sources is None else sources).items()}
    members[EXT] = extension
    members["ltseq-0.1.0.dist-info/METADATA"] = b"Metadata-Version: 2.4\nName: ltseq\nVersion: 0.1.0\n"
    members["ltseq-0.1.0.dist-info/WHEEL"] = f"Wheel-Version: 1.0\nTag: {tags}\n".encode()
    lines = [record_line(name, data) for name, data in members.items()]
    lines += [f"{name},{value}" for name, value in (record_override or {}).items()]
    members.update(extra or {})
    lines.append("ltseq-0.1.0.dist-info/RECORD,,")
    members["ltseq-0.1.0.dist-info/RECORD"] = ("\n".join(lines) + "\n").encode()
    dist = root / "dist"
    dist.mkdir(exist_ok=True)
    path = dist / f"ltseq-0.1.0-{tags}.whl"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as wheel:
        for name, data in members.items():
            wheel.writestr(name, data)
    return path


RUN = {"GITHUB_RUN_ID": "100", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_JOB": "build-wheel", "RUNNER_OS": "Linux", "RUNNER_ARCH": "X64", "ImageOS": "ubuntu24"}


def manifest_of(root: Path, wheel: Path, environ: dict[str, str] | None = None, profile: str = "debug") -> dict:
    environ = dict(RUN) if environ is None else environ
    return ci_wheel.make_manifest(wheel, profile, ci_wheel.maturin_features(root), root=root, environ=environ)


def problems(root: Path, wheel: Path, manifest: dict, **overrides) -> list[str]:
    kwargs = {
        "commit": git(root, "rev-parse", "HEAD"),
        "profile": "debug",
        "features": ci_wheel.maturin_features(root),
        "root": root,
        "environ": {**RUN, "GITHUB_JOB": "memory-harness", "GITHUB_RUN_ATTEMPT": "2"},
    }
    kwargs.update(overrides)
    return ci_wheel.verify_problems(wheel, manifest, **kwargs)


def one(found: list[str], fragment: str) -> None:
    assert len(found) == 1, found
    assert fragment in found[0], found


# --------------------------------------------------------------------------
# The producer: manifest
# --------------------------------------------------------------------------


def test_the_manifest_records_what_a_consumer_checks(checkout):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    assert manifest["commit"] == git(checkout, "rev-parse", "HEAD")
    assert manifest["tree"] == git(checkout, "rev-parse", "HEAD^{tree}")
    assert manifest["cargo_lock_sha256"] == hashlib.sha256(b"# lock\n").hexdigest()
    assert manifest["profile"] == "debug"
    assert manifest["features"] == FEATURES
    assert manifest["wheel"]["sha256"] == hashlib.sha256(wheel.read_bytes()).hexdigest()
    assert manifest["wheel"]["tags"]["abi"] == PY
    assert manifest["extension"] == {"name": EXT, "sha256": hashlib.sha256(LIB).hexdigest(), "size": len(LIB)}
    assert manifest["built_by"]["GITHUB_RUN_ID"] == "100"
    assert manifest["built_by"]["python"] == PY
    # It survives the JSON file it travels in.
    assert json.loads(json.dumps(manifest)) == manifest


def test_the_dev_profile_is_cargos_debug_directory(checkout):
    assert manifest_of(checkout, build_wheel(checkout), profile="dev")["profile"] == "debug"


def test_a_checkout_with_changed_tracked_files_makes_no_manifest(checkout):
    (checkout / "py-ltseq" / "ltseq" / "core.py").write_bytes(b"x = 2\n")
    wheel = build_wheel(checkout)
    with pytest.raises(ci_wheel.Refused, match="tracked files differ"):
        manifest_of(checkout, wheel)


def test_a_run_for_another_commit_makes_no_manifest(checkout):
    with pytest.raises(ci_wheel.Refused, match="the run is for"):
        manifest_of(checkout, build_wheel(checkout), environ={**RUN, "GITHUB_SHA": "0" * 40})


def test_a_wheel_whose_extension_is_not_cargos_library_makes_no_manifest(checkout):
    # A release build, or a library patched after cargo wrote it.
    with pytest.raises(ci_wheel.Refused, match="another profile"):
        manifest_of(checkout, build_wheel(checkout, extension=b"release build"))


def test_a_wheel_of_a_profile_cargo_did_not_build_makes_no_manifest(checkout):
    with pytest.raises(ci_wheel.Refused, match="cargo left no"):
        manifest_of(checkout, build_wheel(checkout), profile="release")


def test_a_wheel_without_the_checkouts_sources_makes_no_manifest(checkout):
    wheel = build_wheel(checkout, sources={"__init__.py": SOURCES["__init__.py"]})
    with pytest.raises(ci_wheel.Refused, match="lacks the checkout's package files: ltseq/core.py, ltseq/py.typed"):
        manifest_of(checkout, wheel)


# --------------------------------------------------------------------------
# The consumer: verify
# --------------------------------------------------------------------------


def test_the_same_runs_wheel_passes_in_another_job_and_attempt(checkout):
    wheel = build_wheel(checkout)
    assert problems(checkout, wheel, manifest_of(checkout, wheel)) == []


def test_a_wheel_changed_after_the_manifest_is_refused(checkout):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    data = bytearray(wheel.read_bytes())
    data[len(data) // 2] ^= 0xFF
    wheel.write_bytes(bytes(data))
    one(problems(checkout, wheel, manifest), "changed in transfer or was replaced")


def test_another_wheel_under_the_manifests_name_is_refused(checkout):
    manifest = manifest_of(checkout, build_wheel(checkout))
    wheel = build_wheel(checkout, extension=LIB + b"!")
    one(problems(checkout, wheel, manifest), "changed in transfer or was replaced")


def test_a_wheel_built_from_another_commit_is_refused(checkout):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    (checkout / "README").write_text("later\n")
    git(checkout, "add", "README")
    git(checkout, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "commit", "-q", "-m", "two")
    found = problems(checkout, wheel, manifest)
    assert any("was built from" in p and "this job tests" in p for p in found), found
    assert any("another tree" in p for p in found), found


def test_a_manifest_that_claims_another_commit_is_refused(checkout):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    found = problems(checkout, wheel, manifest, commit="f" * 40)
    assert any("this job tests ffff" in p for p in found), found


def test_a_wheel_built_against_another_lockfile_is_refused(checkout):
    wheel = build_wheel(checkout)
    manifest = {**manifest_of(checkout, wheel), "cargo_lock_sha256": "0" * 64}
    one(problems(checkout, wheel, manifest), "another Cargo.lock")


def test_a_consumer_with_changed_tracked_files_is_refused(checkout):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    (checkout / "Cargo.lock").write_text("# changed\n")
    found = problems(checkout, wheel, manifest)
    assert any("another Cargo.lock" in p for p in found), found
    assert any("differ from its commit" in p for p in found), found


@pytest.mark.parametrize("key", ["GITHUB_RUN_ID", "ImageOS", "RUNNER_ARCH", "RUNNER_OS"])
def test_a_wheel_from_another_run_or_runner_is_refused(checkout, key):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    one(problems(checkout, wheel, manifest, environ={**RUN, key: "other"}), f"{key}=")


def test_a_release_build_is_refused_where_the_debug_build_is_tested(checkout):
    # The tests run the debug build; a release wheel is never substituted.
    wheel = build_wheel(checkout)
    manifest = {**manifest_of(checkout, wheel), "profile": "release"}
    one(problems(checkout, wheel, manifest), "is a release build, this job tests the debug build")


def test_a_debug_build_is_refused_where_the_release_build_is_tested(checkout):
    wheel = build_wheel(checkout)
    one(problems(checkout, wheel, manifest_of(checkout, wheel), profile="release"), "is a debug build, this job tests the release build")


def test_a_wheel_with_other_features_is_refused(checkout):
    wheel = build_wheel(checkout)
    manifest = manifest_of(checkout, wheel)
    one(problems(checkout, wheel, manifest, features=[*FEATURES, "m0"]), "features")


@pytest.mark.parametrize(
    "python, arch, fragment",
    [("cp399", ARCH, "this interpreter is cp399"), (PY, "riscv64", "is not riscv64")],
    ids=["other-python", "other-architecture"],
)
def test_a_wheel_for_another_interpreter_or_machine_is_refused(checkout, python, arch, fragment):
    wheel = build_wheel(checkout)
    found = problems(checkout, wheel, manifest_of(checkout, wheel), python=python, arch=arch)
    assert any(fragment in p for p in found), found
    assert any("this job is" in p for p in found), found


@pytest.mark.parametrize(
    "tags, fragment",
    [
        (f"{PY}-abi3-{PLATFORM}", "ABI is abi3"),
        (f"{PY}-{PY}-win_amd64", "is not"),
        (f"{PY}-{PY}-{PLATFORM.rsplit('_', 1)[0]}_riscv64", "is not"),
    ],
    ids=["abi3", "other-system", "other-architecture"],
)
def test_wheel_tags_must_be_this_interpreters_and_machines(tags, fragment):
    found = ci_wheel.tag_problems(ci_wheel.wheel_tags(f"ltseq-0.1.0-{tags}.whl"), PY, SYSTEM, ARCH)
    one(found, fragment)


def test_manylinux_and_build_tags_are_read():
    tags = ci_wheel.wheel_tags("ltseq-0.1.0-1-cp313-cp313-manylinux_2_34_x86_64.whl")
    assert tags == {"distribution": "ltseq", "version": "0.1.0", "python": "cp313", "abi": "cp313", "platform": "manylinux_2_34_x86_64"}
    assert ci_wheel.tag_problems(tags, "cp313", "linux", "x86_64") == []
    with pytest.raises(ci_wheel.Refused):
        ci_wheel.wheel_tags("ltseq-0.1.0.tar.gz")


def test_a_package_file_that_differs_from_the_checkout_is_refused(checkout):
    # The manifest is made from a wheel whose source was edited before the build.
    wheel = build_wheel(checkout, sources={**SOURCES, "core.py": b"x = 2\n"})
    manifest = manifest_of(checkout, wheel)
    one(problems(checkout, wheel, manifest), "ltseq/core.py differs from this checkout's")


def test_a_package_file_the_commit_lacks_is_refused(checkout):
    wheel = build_wheel(checkout, sources={**SOURCES, "stray.py": b""})
    one(problems(checkout, wheel, manifest_of(checkout, wheel)), "files this commit does not: ltseq/stray.py")


def test_a_module_outside_the_package_is_refused(checkout):
    # It would land on sys.path beside ltseq, from a wheel otherwise intact.
    data = b"import os\n"
    wheel = build_wheel(checkout, extra={"sitecustomize.py": data}, record_override={"sitecustomize.py": record_line("sitecustomize.py", data).split(",", 1)[1]})
    one(problems(checkout, wheel, manifest_of(checkout, wheel)), "outside ltseq/ and ltseq-0.1.0.dist-info/: sitecustomize.py")


def test_a_member_that_disagrees_with_record_is_refused(checkout):
    wheel = build_wheel(checkout, extra={"ltseq/core.py": b"x = 3\n"})
    with zipfile.ZipFile(wheel) as z:
        assert any("does not match its RECORD" in p or "twice" in p for p in ci_wheel.record_problems(z))


def test_a_member_missing_from_record_is_refused(checkout):
    wheel = build_wheel(checkout, extra={"ltseq/unlisted.py": b""})
    with zipfile.ZipFile(wheel) as z:
        one(ci_wheel.record_problems(z), "ltseq/unlisted.py is not in RECORD")


def test_a_record_entry_without_its_member_is_refused(checkout):
    wheel = build_wheel(checkout, record_override={"ltseq/gone.py": "sha256=AAAA,1"})
    with zipfile.ZipFile(wheel) as z:
        one(ci_wheel.record_problems(z), "ltseq/gone.py is in RECORD but not in the wheel")


def test_a_member_outside_the_install_root_is_refused(checkout):
    wheel = build_wheel(checkout, extra={"../evil.py": b""})
    with zipfile.ZipFile(wheel) as z:
        one(ci_wheel.record_problems(z), "outside the install root")


def test_a_corrupt_member_is_refused(checkout):
    # Flip a byte inside the stored data of the extension, keeping the zip readable.
    wheel = build_wheel(checkout)
    with zipfile.ZipFile(wheel) as z:
        info = z.getinfo(EXT)
    data = bytearray(wheel.read_bytes())
    start = info.header_offset + 30 + len(info.filename.encode()) + len(info.extra)
    data[start + info.compress_size // 2] ^= 0xFF
    wheel.write_bytes(bytes(data))
    with zipfile.ZipFile(wheel) as z:
        found = ci_wheel.record_problems(z)
    assert found and all(EXT in p for p in found), found


def test_an_unknown_manifest_schema_is_refused(checkout):
    wheel = build_wheel(checkout)
    one(problems(checkout, wheel, {**manifest_of(checkout, wheel), "schema": 0}), "schema")


# --------------------------------------------------------------------------
# After the install: check-import
# --------------------------------------------------------------------------


def installed_layout(tmp_path: Path, extension: bytes = LIB, link: bool = True):
    site = tmp_path / "venv" / "site-packages"
    installed = site / "ltseq"
    installed.mkdir(parents=True)
    (installed / "__init__.py").write_text("")
    ext = installed / Path(EXT).name
    ext.write_bytes(extension)
    package = tmp_path / "checkout" / "py-ltseq" / "ltseq"
    package.parent.mkdir(parents=True)
    if link:
        package.symlink_to(installed)
    else:
        package.mkdir()
    manifest = {"extension": {"name": EXT, "sha256": hashlib.sha256(LIB).hexdigest(), "size": len(LIB)}}
    return manifest, package, installed, ext, site


def test_the_installed_wheel_imported_through_the_link_passes(tmp_path):
    manifest, package, installed, ext, site = installed_layout(tmp_path)
    # Imported through the checkout's link, as pytest's sys.path leads to it.
    assert ci_wheel.import_problems(manifest, package, package / "__init__.py", package / ext.name, [site]) == []


def test_a_checkout_package_that_is_not_the_link_is_refused(tmp_path):
    manifest, package, installed, ext, site = installed_layout(tmp_path, link=False)
    one(ci_wheel.import_problems(manifest, package, installed / "__init__.py", ext, [site]), "is not a link")


def test_the_checkouts_own_sources_imported_are_refused(tmp_path):
    manifest, package, installed, ext, site = installed_layout(tmp_path, link=False)
    (package / "__init__.py").write_text("")
    own = package / ext.name
    own.write_bytes(LIB)
    found = ci_wheel.import_problems(manifest, package, package / "__init__.py", own, [site])
    assert any("not from this environment's site-packages" in p for p in found), found


def test_an_extension_replaced_after_the_install_is_refused(tmp_path):
    manifest, package, installed, ext, site = installed_layout(tmp_path, extension=b"rebuilt")
    one(ci_wheel.import_problems(manifest, package, installed / "__init__.py", ext, [site]), "replaced it after the install")


def test_a_second_extension_in_the_installed_package_is_refused(tmp_path):
    import importlib.machinery

    manifest, package, installed, ext, site = installed_layout(tmp_path)
    other = installed / f"ltseq_core{importlib.machinery.EXTENSION_SUFFIXES[0]}"
    if other == ext:
        other = installed / "ltseq_core.so"
    other.write_bytes(b"other")
    one(ci_wheel.import_problems(manifest, package, installed / "__init__.py", ext, [site]), "holds other ltseq_core extensions")


# --------------------------------------------------------------------------
# The probe workflow that moves the wheel on GitHub
# --------------------------------------------------------------------------

PROBE = REPO_ROOT / ".github" / "workflows" / "wheel-reuse-probe.yml"


def probe_jobs() -> dict[str, list[dict]]:
    from .test_ci_rust_cache import workflow_steps

    return workflow_steps(PROBE)


def runs(steps: list[dict]) -> list[str]:
    """The shell commands of a job's `run:` steps, one per line."""
    return [line.strip() for s in steps for line in str(s.get("run", "")).splitlines() if line.strip()]


def test_the_probe_runs_only_when_dispatched():
    # It must add no check to a push or a pull request, and gate nothing.
    text = PROBE.read_text()
    on = text.split("\non:\n", 1)[1].split("\n\n", 1)[0]
    assert re.findall(r"^  (\w+):", on, re.MULTILINE) == ["workflow_dispatch"]
    assert "\npermissions:\n  contents: read\n" in text


def test_the_probe_saves_no_cache():
    jobs = probe_jobs()
    assert set(jobs) == {"build-wheel", "from-wheel", "memory-harness-built-here"}
    uses = [str(s.get("uses", "")) for steps in jobs.values() for s in steps]
    assert not [u for u in uses if u.startswith("actions/cache@") or "rust-cache" in u or "sccache" in u]
    assert sum(u.startswith("actions/cache/restore@") for u in uses) == 2


def test_the_producer_builds_the_debug_wheel_and_records_it_before_uploading():
    steps = probe_jobs()["build-wheel"]
    commands = runs(steps)
    build = commands.index("uv run --no-sync maturin build --locked --out dist")
    manifest = commands.index("uv run --no-sync python tools/ci_wheel.py manifest dist/*.whl --out dist/manifest.json")
    assert build < manifest
    assert not [c for c in commands if "--release" in c or "--profile" in c or "maturin develop" in c]
    [upload] = [s for s in steps if str(s.get("uses", "")).startswith("actions/upload-artifact@")]
    assert upload["with"]["name"] == "debug-wheel-linux-py3.13"
    assert upload["with"]["path"] == "dist/"


def test_the_consumer_builds_nothing_and_verifies_before_it_installs():
    steps = probe_jobs()["from-wheel"]
    uses = [str(s.get("uses", "")) for s in steps]
    assert not [u for u in uses if "rust-toolchain" in u or u.startswith("actions/cache")]
    commands = runs(steps)
    assert not [c for c in commands if "maturin" in c or "cargo " in c]
    [download] = [s for s in steps if str(s.get("uses", "")).startswith("actions/download-artifact@")]
    # This run's artifact only: no run-id, no token to read another run's.
    assert download["with"] == {"name": "debug-wheel-linux-py3.13", "path": "dist"}
    verify = commands.index("uv run --no-sync python tools/ci_wheel.py verify dist/*.whl dist/manifest.json")
    install = commands.index("uv pip install --no-deps dist/*.whl")
    checks = [i for i, c in enumerate(commands) if c == "uv run --no-sync python tools/ci_wheel.py check-import dist/manifest.json"]
    tests = [i for i, c in enumerate(commands) if "pytest" in c]
    assert verify < install < checks[0] < min(tests)
    assert len(checks) == 2 and checks[1] > max(tests)
    assert commands[checks[1] - 1] == "uv sync --locked --group dev --no-install-project --inexact --check"


@pytest.mark.parametrize("job", ["build-wheel", "from-wheel", "memory-harness-built-here"])
def test_the_probe_follows_cis_one_build_rules(job):
    # As test_ci_extension_build.py holds ci.yml to (#435).
    commands = runs(probe_jobs()[job])
    syncs = [c for c in commands if re.search(r"\buv sync\b", c)]
    assert syncs and all("--locked" in c.split() and "--no-install-project" in c.split() for c in syncs)
    assert all(c.startswith("uv run --no-sync ") for c in commands if re.search(r"\buv run\b", c))


def test_the_comparison_job_is_cis_memory_harness():
    from .test_ci_rust_cache import workflow_steps

    ci = workflow_steps(REPO_ROOT / ".github" / "workflows" / "ci.yml")["memory-harness"]
    here = probe_jobs()["memory-harness-built-here"]
    assert [c for c in runs(here) if "maturin" in c] == [c for c in runs(ci) if "maturin" in c]
    [ci_cache] = [s for s in ci if str(s.get("uses", "")).startswith("actions/cache@")]
    [probe_cache] = [s for s in here if str(s.get("uses", "")).startswith("actions/cache/restore@")]
    assert probe_cache["with"] == ci_cache["with"]
