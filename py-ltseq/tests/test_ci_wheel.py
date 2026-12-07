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
import os
import re
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]



def load_tool(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / "tools" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ci_wheel = load_tool("ci_wheel")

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
    dist: Path | None = None,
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
    dist = dist or root / "dist"
    dist.mkdir(parents=True, exist_ok=True)
    path = dist / f"ltseq-0.1.0-{tags}.whl"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as wheel:
        for name, data in members.items():
            wheel.writestr(name, data)
    return path


RUN = {"GITHUB_RUN_ID": "100", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_JOB": "build-wheel", "RUNNER_OS": "Linux", "RUNNER_ARCH": "X64", "ImageOS": "ubuntu24"}


def manifest_of(root: Path, wheel: Path, environ: dict[str, str] | None = None, profile: str = "debug") -> dict:
    """The manifest `build` writes for a wheel it built (`fake_maturin` drives the build itself)."""
    environ = dict(RUN) if environ is None else environ
    features = ci_wheel.maturin_features(root)
    command = ["maturin", *ci_wheel.maturin_args(profile, features), "--out", str(wheel.parent)]
    return ci_wheel.make_manifest(wheel, profile, features, command, root=root, environ=environ)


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
# The producer: build, and the manifest it writes
# --------------------------------------------------------------------------


def library_of(profile: str, features: list[str]) -> bytes:
    """What cargo leaves in target/<profile>/ for a build with these features: each set its own bytes."""
    return b"\x7fELF " + profile.encode() + b" build with " + ",".join(sorted(features)).encode()


def fake_maturin(status: int = 0, wheels: int = 1):
    """A stand-in for `maturin build`: it builds the library for the profile and features on its
    command line, as cargo would, and packs it into a wheel in --out. Returns it and its calls."""
    calls: list[list[str]] = []

    def run(command: list[str], root: Path, environ: dict[str, str]) -> int:
        calls.append(command)
        assert command[:3] == [sys.executable, "-m", "maturin"]
        args = command[3:]
        out = Path(args[args.index("--out") + 1])
        features = args[args.index("--features") + 1].split(",") if "--features" in args else []
        profile = "release" if "--release" in args else "debug"
        library = root / "target" / profile / ci_wheel.LIBRARY[SYSTEM]
        library.parent.mkdir(parents=True, exist_ok=True)
        library.write_bytes(library_of(profile, features))
        for i in range(wheels):
            build_wheel(root, extension=library_of(profile, features), dist=out, tags=f"{PY}-{PY}-{PLATFORM}" if i == 0 else f"{PY}-{PY}-{PLATFORM}.{PLATFORM}")
        return status

    return run, calls


@pytest.fixture
def build_env(tmp_path: Path) -> dict[str, str]:
    """A producer's environment with none of the overrides `build` refuses, and a cargo home of its own."""
    home = tmp_path / "home"
    (home / ".cargo").mkdir(parents=True)
    return {"PATH": os.environ.get("PATH", ""), "HOME": str(home), "CARGO_HOME": str(home / ".cargo"), **RUN}


def build_with(root: Path, environ: dict[str, str], extra: list[str] | None = None, profile: str = "debug", out: Path | None = None, **fake):
    run, calls = fake_maturin(**fake)
    manifest = ci_wheel.build(out or root / "dist", profile, extra or [], root=root, environ=environ, run=run)
    return manifest, calls


def test_build_records_the_features_it_passes_to_maturin(checkout, build_env):
    manifest, [command] = build_with(checkout, build_env, ["m0"])
    out = checkout / "dist"
    assert command[3:] == ["build", "--locked", "--features", "m0,pyo3/extension-module", "--out", str(out)]
    assert manifest["features"] == ["m0", "pyo3/extension-module"]
    assert manifest["build"]["command"] == ["maturin", *command[3:]]
    assert manifest["extension"]["sha256"] == hashlib.sha256(library_of("debug", ["m0", "pyo3/extension-module"])).hexdigest()
    assert json.loads((out / "manifest.json").read_text()) == manifest


def test_a_release_build_passes_release_to_maturin(checkout, build_env):
    manifest, [command] = build_with(checkout, build_env, profile="release")
    assert "--release" in command and manifest["profile"] == "release"


def test_a_wheel_built_with_other_features_is_refused_by_a_default_consumer(checkout, build_env):
    # #440 R1-F1: an m0 build's extension is cargo's library of that build,
    # so only the recorded features can tell it from the default build.
    manifest, _ = build_with(checkout, build_env, ["m0"])
    [wheel] = (checkout / "dist").glob("*.whl")
    found = problems(checkout, wheel, manifest)
    assert any("built with features ['m0', 'pyo3/extension-module']" in p for p in found), found
    assert problems(checkout, wheel, manifest, features=ci_wheel.maturin_features(checkout, ["m0"])) == []


def test_the_default_build_passes_a_default_consumer(checkout, build_env):
    manifest, _ = build_with(checkout, build_env)
    [wheel] = (checkout / "dist").glob("*.whl")
    assert problems(checkout, wheel, manifest) == []


def test_a_wheel_built_before_build_ran_gets_no_manifest(checkout, build_env):
    # The m0 wheel left in dist/ would match cargo's library of that build;
    # `build` makes a manifest only for the wheel it built itself, and there
    # is no other command that makes one.
    run, _ = fake_maturin()
    run([sys.executable, "-m", "maturin", "build", "--locked", "--features", "m0,pyo3/extension-module", "--out", str(checkout / "dist")], checkout, build_env)
    with pytest.raises(ci_wheel.Refused, match="not an empty directory"):
        build_with(checkout, build_env)
    with pytest.raises(SystemExit):
        ci_wheel.main(["manifest", str(next((checkout / "dist").glob("*.whl"))), "--out", str(checkout / "manifest.json")])
    assert not (checkout / "manifest.json").exists()


def test_a_manifest_whose_features_disagree_with_its_command_is_refused(checkout, build_env):
    manifest, _ = build_with(checkout, build_env, ["m0"])
    [wheel] = (checkout / "dist").glob("*.whl")
    edited = {**manifest, "features": FEATURES}
    one(problems(checkout, wheel, edited), "not how this tool builds its profile and features")


@pytest.mark.parametrize(
    "key, value",
    [
        ("RUSTFLAGS", '--cfg feature="m0"'),
        ("CARGO_ENCODED_RUSTFLAGS", "--cfg\x1ffeature=\"m0\""),
        ("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS", '--cfg feature="m0"'),
        ("CARGO_PROFILE_DEV_OPT_LEVEL", "3"),
        ("RUSTC_WRAPPER", "wrapper"),
        ("MATURIN_PEP517_ARGS", "--features m0"),
    ],
)
def test_a_build_override_is_refused_before_maturin_runs(checkout, build_env, key, value):
    run, calls = fake_maturin()
    with pytest.raises(ci_wheel.Refused, match=f"{key} is set"):
        ci_wheel.build(checkout / "dist", "debug", [], root=checkout, environ={**build_env, key: value}, run=run)
    assert calls == []


@pytest.mark.parametrize(
    "where, text, fragment",
    [
        ("checkout", '[build]\nrustflags = ["--cfg", "feature=\\"m0\\""]\n', "build.rustflags"),
        ("home", "[profile.dev]\nopt-level = 3\n", "profile"),
        ("home", "[target.x86_64-unknown-linux-gnu]\nrustflags = []\n", "target.x86_64-unknown-linux-gnu.rustflags"),
    ],
)
def test_a_cargo_configuration_that_overrides_the_build_is_refused(checkout, build_env, where, text, fragment):
    directory = checkout / ".cargo" if where == "checkout" else Path(build_env["CARGO_HOME"])
    directory.mkdir(exist_ok=True)
    (directory / "config.toml").write_text(text)
    with pytest.raises(ci_wheel.Refused, match=re.escape(fragment)):
        build_with(checkout, build_env)


def test_a_cargo_configuration_of_other_settings_is_accepted(checkout, build_env):
    (Path(build_env["CARGO_HOME"]) / "config.toml").write_text('[env]\nLIBRARY_PATH = "/opt/lib"\n[net]\nretry = 3\n')
    manifest, _ = build_with(checkout, build_env)
    assert manifest["features"] == FEATURES


def test_only_the_debug_and_release_profiles_are_built(checkout, build_env):
    with pytest.raises(ci_wheel.Refused, match="flamegraph profile is not one"):
        build_with(checkout, build_env, profile="flamegraph")


def test_a_feature_name_that_is_not_one_is_refused(checkout, build_env):
    with pytest.raises(ci_wheel.Refused, match="not a feature name"):
        build_with(checkout, build_env, ["m0,other"])


def test_a_failed_or_unexpected_build_makes_no_manifest(checkout, build_env):
    with pytest.raises(ci_wheel.Refused, match="exit status 2"):
        build_with(checkout, build_env, status=2)
    with pytest.raises(ci_wheel.Refused, match="2 wheels"):
        build_with(checkout, build_env, wheels=2, out=checkout / "dist2")
    assert not (checkout / "dist" / "manifest.json").exists()
    assert not (checkout / "dist2" / "manifest.json").exists()


def test_a_checkout_with_changed_tracked_files_is_not_built(checkout, build_env):
    (checkout / "py-ltseq" / "ltseq" / "core.py").write_bytes(b"x = 2\n")
    run, calls = fake_maturin()
    with pytest.raises(ci_wheel.Refused, match="tracked files differ"):
        ci_wheel.build(checkout / "dist", "debug", [], root=checkout, environ=build_env, run=run)
    assert calls == []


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
    release = checkout / "target" / "release" / ci_wheel.LIBRARY[SYSTEM]
    release.parent.mkdir()
    release.write_bytes(b"release build")
    wheel = build_wheel(checkout, extension=b"release build")
    manifest = manifest_of(checkout, wheel, profile="release")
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


PROBE_PATHS = [".github/workflows/wheel-reuse-probe.yml", "tools/ci_wheel.py", "tools/wheel_probe_report.py"]


def test_the_probe_runs_when_dispatched_or_when_its_own_files_change():
    # It gates nothing, so it is never a push trigger, and a pull request
    # runs it only for the files it is made of.
    text = PROBE.read_text()
    on = text.split("\non:\n", 1)[1].split("\n\n", 1)[0]
    assert re.findall(r"^  (\w+):", on, re.MULTILINE) == ["workflow_dispatch", "pull_request"]
    pull_request = on.split("\n  pull_request:\n", 1)[1]
    assert re.findall(r"^      - (.+)$", pull_request, re.MULTILINE) == PROBE_PATHS
    assert "\npermissions:\n  contents: read\n" in text


PROBE_JOBS = ["build-wheel", "from-wheel", "rust-checks", "suite-built-here", "memory-harness-built-here"]


def test_the_probe_saves_no_cache():
    jobs = probe_jobs()
    assert list(jobs) == PROBE_JOBS
    uses = [str(s.get("uses", "")) for steps in jobs.values() for s in steps]
    assert not [u for u in uses if u.startswith("actions/cache@") or "rust-cache" in u or "sccache" in u]
    assert sum(u.startswith("actions/cache/restore@") for u in uses) == 4


def test_the_producer_builds_the_debug_wheel_and_records_it_before_uploading():
    steps = probe_jobs()["build-wheel"]
    commands = runs(steps)
    # One command builds the wheel and records it, with the features it built with.
    assert "uv run --no-sync python tools/ci_wheel.py build --out dist" in commands
    assert not [c for c in commands if "maturin" in c or "--release" in c or "--profile" in c or "--features" in c]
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


@pytest.mark.parametrize("job", PROBE_JOBS)
def test_the_probe_follows_cis_one_build_rules(job):
    # As test_ci_extension_build.py holds ci.yml to (#435).
    commands = runs(probe_jobs()[job])
    syncs = [c for c in commands if re.search(r"\buv sync\b", c)]
    assert syncs or job == "rust-checks"  # the one job that runs no Python step
    assert all("--locked" in c.split() and "--no-install-project" in c.split() for c in syncs)
    assert all(c.startswith("uv run --no-sync ") for c in commands if re.search(r"\buv run\b", c))


def ci_jobs() -> dict[str, list[dict]]:
    from .test_ci_rust_cache import workflow_steps

    return workflow_steps(REPO_ROOT / ".github" / "workflows" / "ci.yml")


def cache_step(steps: list[dict], uses: str) -> dict:
    [step] = [s for s in steps if str(s.get("uses", "")).startswith(uses)]
    return step


def test_the_memory_baseline_is_cis_memory_harness_step_for_step():
    # #440 R1-F2: today's layout is timed in the same run as the reuse
    # layout, so it must be ci.yml's job, not an approximation of it.
    ci = ci_jobs()["memory-harness"]
    here = probe_jobs()["memory-harness-built-here"]
    assert runs(here) == runs(ci)
    assert cache_step(here, "actions/cache/restore@")["with"] == cache_step(ci, "actions/cache@")["with"]


def test_the_suite_baseline_is_cis_linux_313_job_step_for_step():
    ci = ci_jobs()["build-and-test"]
    here = probe_jobs()["suite-built-here"]
    assert runs(here) == runs(ci)
    assert [s.get("name") or s.get("uses") for s in here if "run" in s] == [s.get("name") or s.get("uses") for s in ci if "run" in s]
    expected = {k: v.replace("${{ matrix.python-version }}", "3.13") for k, v in cache_step(ci, "actions/cache@")["with"].items()}
    assert cache_step(here, "actions/cache/restore@")["with"] == expected


def test_the_reuse_layout_runs_every_step_of_cis_linux_313_job_but_the_build():
    # The Rust steps move to rust-checks, the Python ones run from the wheel;
    # only building in place (and checking that build) is left out.
    ci = [c for c in runs(ci_jobs()["build-and-test"]) if "maturin develop" not in c and "check_extension_build.py" not in c]
    jobs = probe_jobs()
    reuse = runs(jobs["rust-checks"]) + runs(jobs["from-wheel"])
    assert [c for c in ci if c not in reuse] == []
    assert [c for c in runs(jobs["rust-checks"]) if c.startswith("cargo ")] == [c for c in ci if c.startswith("cargo ")]
    assert cache_step(jobs["rust-checks"], "actions/cache/restore@")["with"] == cache_step(jobs["build-wheel"], "actions/cache/restore@")["with"]


def test_the_suite_layouts_run_only_when_asked_for():
    text = PROBE.read_text()
    # A pull request run always includes the suite; a dispatch includes it on request.
    gate = "inputs.suite || github.event_name == 'pull_request'"
    for job in ("rust-checks", "suite-built-here"):
        assert f"\n  {job}:\n    if: {gate}\n" in text
    assert f"tests: ${{{{ fromJSON(({gate}) && " in text
    suite_only = [s for s in probe_jobs()["from-wheel"] if s.get("if") == "matrix.tests == 'suite'"]
    assert [s["name"] for s in suite_only] == [
        "Run pyright on library",
        "Run pyright on typecheck tests",
        "Run tests",
        "Check the tutorial Markdown matches the notebooks",
        "Run tutorial notebooks and check their expected output",
    ]


def test_the_report_reads_the_probes_jobs_and_steps():
    report = load_tool("wheel_probe_report")
    jobs = probe_jobs()
    families = {re.sub(r" \(.*\)$", "", name) for layouts in report.SCOPES.values() for names in layouts.values() for name in names}
    assert families == set(PROBE_JOBS)
    names = {job: [s.get("name") for s in steps] for job, steps in jobs.items()}
    assert report.UPLOAD in names["build-wheel"]
    assert report.DOWNLOAD in names["from-wheel"]
    for job, step in report.BUILD_STEPS.items():
        assert step in names[job], (job, step)
    restoring = [job for job, steps in jobs.items() if any(str(s.get("uses", "")).startswith("actions/cache/restore@") for s in steps)]
    assert sorted(restoring) == sorted(report.CACHE_JOBS)
    for job in report.CACHE_JOBS:
        assert report.RESTORE in names[job], job


def metrics_line(steps: list[dict]) -> str:
    [line] = [c for c in runs(steps) if c.startswith('line="ci-metrics: ')]
    return line


@pytest.mark.parametrize("job", ["build-wheel", "rust-checks", "suite-built-here", "memory-harness-built-here"])
def test_each_job_that_restores_a_cargo_cache_records_its_state_as_ci_does(job):
    # #440 R3-F1: a cold or partial cache in one job, the producer included,
    # would compare caches, not layouts; every such job prints its state.
    steps = probe_jobs()[job]
    record = steps[-1]
    assert record["name"] == "Record the cargo cache state and size"
    assert record["if"] == "always()"
    assert record["env"] == {"CACHE_OUTCOME": "${{ steps.cargo-cache.outcome }}", "CACHE_HIT": "${{ steps.cargo-cache.outputs.cache-hit }}"}
    assert cache_step(steps, "actions/cache/restore@")["id"] == "cargo-cache"
    assert metrics_line(steps) == metrics_line(ci_jobs()["memory-harness"])
    case = [c for c in runs(steps) if c.startswith(("success:", "skipped:", "*)"))]
    assert case == [c for c in runs(ci_jobs()["memory-harness"]) if c.startswith(("success:", "skipped:", "*)"))]
