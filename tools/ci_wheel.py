"""Hand a CI job's debug wheel to other jobs of the same run, and refuse any other (#440).

A CI job that runs Python builds the extension with `maturin develop` (#435).
Reusing one build in several jobs means moving it between runners as an
artifact, and a consumer must then be able to tell that what it installed is
exactly what it would have built itself: the same commit, the same Cargo.lock,
the same cargo profile and features, an interpreter and platform it can load,
and bytes that arrived intact. This tool is the producer's and the consumer's
half of that check (docs/CI_ARTIFACT_REUSE.md).

    python tools/ci_wheel.py manifest WHEEL --out MANIFEST [--profile debug]
    python tools/ci_wheel.py verify WHEEL MANIFEST [--commit SHA] [--profile debug]
    python tools/ci_wheel.py check-import MANIFEST

`manifest` runs in the job that built WHEEL with `maturin build`, in the
checkout it built from. It refuses a checkout whose tracked files differ from
its commit, or a wheel whose extension is not, byte for byte, the library
cargo left in `target/<profile>/`, and records the commit and its tree, the
Cargo.lock hash, the profile and features, the wheel's tags and hashes, the
compiler, and the run and runner that built it.

`verify` runs in the consuming job before it installs anything. It fails
unless the wheel is the manifest's (name, size, SHA-256), every member
matches the wheel's own RECORD, the manifest names this checkout's commit,
tree and Cargo.lock, this profile and these features, this run, runner image
and architecture, and the wheel's tags are this interpreter's (no abi3 for a
cp313 job, no other platform), and the wheel's Python files are the
checkout's, file for file.

`check-import` runs after the wheel is installed and the checkout's
`py-ltseq/ltseq` is replaced by a link to the installed package, as
release.yml does, and again after the last test step. With `py-ltseq/` first
on `sys.path`, as pytest puts it, `ltseq` and its extension must load from
the installed package, the extension must be the one the manifest names, and
the package must hold no other.

Only the standard library is used; `check-import` imports `ltseq` itself, so
run it with the project environment's interpreter
(`uv run --no-sync python ...`). `CARGO_TARGET_DIR` is honoured as cargo
honours it.
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import importlib
import importlib.machinery
import io
import json
import os
import platform
import subprocess
import sys
import sysconfig
import tomllib
import zipfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "py-ltseq" / "ltseq"
LIBRARY = {"linux": "libltseq_core.so", "darwin": "libltseq_core.dylib"}
SCHEMA = 1
# What the manifest records of the run and runner that built the wheel. A
# consumer of another run, image or architecture is refused (`verify`).
RUN_ENV = ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_JOB", "GITHUB_SHA", "RUNNER_OS", "RUNNER_ARCH", "ImageOS")
SAME_RUN_ENV = ("GITHUB_RUN_ID", "RUNNER_OS", "RUNNER_ARCH", "ImageOS")
CHUNK = 1 << 22


class Refused(Exception):
    """The wheel, its manifest or the installed package is not what this job may use."""


# --------------------------------------------------------------------------
# Hashes, tags and the wheel's own record
# --------------------------------------------------------------------------


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_member(wheel: zipfile.ZipFile, name: str) -> tuple[str, int]:
    """The SHA-256 and size of one member, read in chunks (a debug extension is over 1 GB)."""
    digest = hashlib.sha256()
    size = 0
    with wheel.open(name) as f:
        while chunk := f.read(CHUNK):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def wheel_tags(filename: str) -> dict[str, str]:
    """The distribution, version and tags of a wheel's file name (PEP 427)."""
    if not filename.endswith(".whl"):
        raise Refused(f"{filename} is not a wheel")
    parts = filename[: -len(".whl")].split("-")
    if len(parts) == 6:
        parts.pop(2)  # the build tag
    if len(parts) != 5:
        raise Refused(f"{filename} is not a wheel file name")
    distribution, version, python, abi, plat = parts
    return {"distribution": distribution, "version": version, "python": python, "abi": abi, "platform": plat}


def interpreter_tag() -> str:
    """This interpreter's CPython tag, such as `cp313`."""
    if sys.implementation.name != "cpython":
        raise Refused(f"{sys.implementation.name} is not CPython")
    return f"cp{sys.version_info.major}{sys.version_info.minor}"


def machine() -> str:
    """This machine's architecture as wheel platform tags name it."""
    name = platform.machine().lower()
    return {"amd64": "x86_64", "arm64": "aarch64" if sys.platform == "linux" else "arm64"}.get(name, name)


def tag_problems(tags: dict[str, str], python: str, system: str, arch: str) -> list[str]:
    """Why a wheel with these tags is not one this interpreter and machine load as built."""
    found = []
    if tags["python"] != python:
        found.append(f"the wheel is for {tags['python']}, this interpreter is {python}")
    if tags["abi"] != python:
        found.append(f"the wheel's ABI is {tags['abi']}, not {python}: only a build for this interpreter is reused")
    plats = tags["platform"].split(".")
    prefixes = {"linux": ("linux_", "manylinux"), "darwin": ("macosx_",)}.get(system, ())
    arches = {arch, "universal2"} if system == "darwin" else {arch}
    if not all(p.startswith(prefixes) for p in plats):
        found.append(f"the wheel's platform {tags['platform']} is not {system}")
    elif not all(any(p.endswith(f"_{a}") for a in arches) for p in plats):
        found.append(f"the wheel's platform {tags['platform']} is not {arch}")
    return found


def unsafe_name(name: str) -> bool:
    path = PurePosixPath(name)
    return path.is_absolute() or ".." in path.parts or "\\" in name


def read_record(wheel: zipfile.ZipFile) -> tuple[list[str], dict[str, tuple[str, int]]]:
    """Where the wheel's members disagree with its RECORD, and each member's SHA-256 and size.

    Every member is read once, so a caller takes the extension's hash from
    here rather than decompressing it again.
    """
    digests: dict[str, tuple[str, int]] = {}
    names = [i.filename for i in wheel.infolist() if not i.is_dir()]
    unsafe = [n for n in names if unsafe_name(n)]
    if unsafe:
        return [f"members outside the install root: {', '.join(unsafe)}"], digests
    if len(names) != len(set(names)):
        return ["the wheel holds a member twice"], digests
    records = [n for n in names if n.endswith(".dist-info/RECORD") and n.count("/") == 1]
    if len(records) != 1:
        return [f"the wheel holds {len(records)} RECORD files, not one"], digests
    record = records[0]
    rows = list(csv.reader(io.StringIO(wheel.read(record).decode("utf-8"))))
    found = []
    listed: dict[str, tuple[str, str]] = {}
    for row in rows:
        if not row:
            continue
        if len(row) != 3:
            found.append(f"RECORD row {row!r} has {len(row)} fields")
            continue
        listed[row[0]] = (row[1], row[2])
    for name in names:
        if name == record:
            continue
        if name not in listed:
            found.append(f"{name} is not in RECORD")
            continue
        hash_field, size = listed.pop(name)
        algorithm, _, expected = hash_field.partition("=")
        if algorithm != "sha256":
            found.append(f"{name} is recorded with {algorithm or 'no hash'}, not sha256")
            continue
        try:
            digest, actual = sha256_member(wheel, name)
        except (zipfile.BadZipFile, OSError) as err:  # a CRC mismatch or truncated data
            found.append(f"{name} cannot be read: {err}")
            continue
        digests[name] = (digest, actual)
        encoded = base64.urlsafe_b64encode(bytes.fromhex(digest)).rstrip(b"=").decode()
        if encoded != expected or str(actual) != size:
            found.append(f"{name} does not match its RECORD hash and size")
    listed.pop(record, None)
    found.extend(f"{name} is in RECORD but not in the wheel" for name in listed)
    return found, digests


def record_problems(wheel: zipfile.ZipFile) -> list[str]:
    """Where the wheel's members disagree with its RECORD, or a member is unreadable."""
    return read_record(wheel)[0]


def extension_members(names: list[str]) -> list[str]:
    suffixes = tuple(importlib.machinery.EXTENSION_SUFFIXES) + (".so", ".pyd", ".dylib")
    return [n for n in names if PurePosixPath(n).parent == PurePosixPath("ltseq") and PurePosixPath(n).name.startswith("ltseq_core.") and n.endswith(suffixes)]


def package_members(names: list[str], extension: str) -> list[str]:
    """The wheel's files of the `ltseq` package other than its extension."""
    return sorted(n for n in names if n.startswith("ltseq/") and n != extension and not n.endswith("/"))


# --------------------------------------------------------------------------
# The checkout
# --------------------------------------------------------------------------


def git(*args: str, root: Path = ROOT) -> str:
    try:
        return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, text=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError) as err:
        detail = getattr(err, "stderr", "") or err
        raise Refused(f"git {' '.join(args)} failed in {root}: {str(detail).strip()}") from err


def checkout_state(root: Path = ROOT) -> dict[str, str]:
    """The checkout's commit, tree and Cargo.lock hash."""
    return {
        "commit": git("rev-parse", "HEAD", root=root),
        "tree": git("rev-parse", "HEAD^{tree}", root=root),
        "cargo_lock_sha256": sha256_file(root / "Cargo.lock"),
    }


def tracked_changes(root: Path = ROOT) -> list[str]:
    """Tracked files that differ from the commit (untracked build output does not count)."""
    out = git("status", "--porcelain", "--untracked-files=no", root=root)
    return [line for line in out.splitlines() if line]


def package_files(root: Path = ROOT) -> list[str]:
    """The package files a wheel built from this checkout holds, as wheel member names."""
    listed = git("ls-files", "-z", "--", "py-ltseq/ltseq", root=root).split("\0")
    return sorted("ltseq/" + name[len("py-ltseq/ltseq/") :] for name in listed if name)


def maturin_features(root: Path = ROOT, extra: list[str] | None = None) -> list[str]:
    config = tomllib.loads((root / "pyproject.toml").read_text())
    features = config.get("tool", {}).get("maturin", {}).get("features", [])
    return sorted(set(features) | set(extra or []))


def profile_dir(profile: str) -> str:
    """Where cargo puts a profile's output: `dev` builds into `debug`, `release` into `release`."""
    return "debug" if profile in ("dev", "debug") else profile


def target_dir(root: Path = ROOT) -> Path:
    target = Path(os.environ.get("CARGO_TARGET_DIR") or root / "target")
    return target if target.is_absolute() else root / target


def rustc_version() -> str:
    try:
        return subprocess.run(["rustc", "-vV"], check=True, capture_output=True, text=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def run_env(environ: dict[str, str]) -> dict[str, str]:
    return {k: environ[k] for k in RUN_ENV if environ.get(k)}


# --------------------------------------------------------------------------
# manifest
# --------------------------------------------------------------------------


def make_manifest(wheel_path: Path, profile: str, features: list[str], root: Path = ROOT, environ: dict[str, str] | None = None) -> dict:
    environ = dict(os.environ) if environ is None else environ
    changes = tracked_changes(root)
    if changes:
        raise Refused("the checkout's tracked files differ from its commit, so the wheel is not that commit's: " + "; ".join(changes))
    state = checkout_state(root)
    if environ.get("GITHUB_SHA") and environ["GITHUB_SHA"] != state["commit"]:
        raise Refused(f"the checkout is at {state['commit']}, the run is for {environ['GITHUB_SHA']}")
    tags = wheel_tags(wheel_path.name)
    library = LIBRARY.get(sys.platform)
    if library is None:
        raise Refused(f"unsupported platform {sys.platform}")
    built = target_dir(root) / profile_dir(profile) / library
    with zipfile.ZipFile(wheel_path) as wheel:
        problems, digests = read_record(wheel)
        if problems:
            raise Refused("the wheel is damaged: " + "; ".join(problems))
        names = [i.filename for i in wheel.infolist() if not i.is_dir()]
        extensions = extension_members(names)
        if len(extensions) != 1:
            raise Refused(f"the wheel holds {len(extensions)} ltseq_core extensions, not one: {extensions}")
        [extension] = extensions
        extension_sha, extension_size = digests[extension]
        missing = sorted(set(package_files(root)) - set(package_members(names, extension)))
    if missing:
        raise Refused(f"the wheel lacks the checkout's package files: {', '.join(missing)}")
    if not built.is_file():
        raise Refused(f"cargo left no {built}, so the wheel's profile cannot be checked")
    if sha256_file(built) != extension_sha:
        raise Refused(f"the wheel's extension is not {built}: it was built in another profile, or patched after the build")
    return {
        "schema": SCHEMA,
        **state,
        "profile": profile_dir(profile),
        "features": features,
        "wheel": {"name": wheel_path.name, "sha256": sha256_file(wheel_path), "size": wheel_path.stat().st_size, "tags": tags},
        "extension": {"name": extension, "sha256": extension_sha, "size": extension_size},
        "built_by": {"python": interpreter_tag(), "machine": machine(), "rustc": rustc_version(), **run_env(environ)},
    }


# --------------------------------------------------------------------------
# verify
# --------------------------------------------------------------------------


def verify_problems(
    wheel_path: Path,
    manifest: dict,
    *,
    commit: str,
    profile: str,
    features: list[str],
    root: Path = ROOT,
    environ: dict[str, str] | None = None,
    python: str | None = None,
    system: str = sys.platform,
    arch: str | None = None,
) -> list[str]:
    """Why this job must not install the wheel; empty when it may."""
    environ = dict(os.environ) if environ is None else environ
    if manifest.get("schema") != SCHEMA:
        return [f"the manifest's schema is {manifest.get('schema')!r}, not {SCHEMA}"]
    found = []
    expected = manifest["wheel"]
    if wheel_path.name != expected["name"]:
        found.append(f"the wheel is {wheel_path.name}, the manifest names {expected['name']}")
    if wheel_path.stat().st_size != expected["size"] or sha256_file(wheel_path) != expected["sha256"]:
        return found + ["the wheel's bytes are not the ones the manifest records: it changed in transfer or was replaced"]

    # Provenance: this commit, its tree and lockfile, this run and runner.
    state = checkout_state(root)
    if manifest["commit"] != commit:
        found.append(f"the wheel was built from {manifest['commit']}, this job tests {commit}")
    if state["commit"] != commit:
        found.append(f"the checkout is at {state['commit']}, this job tests {commit}")
    if manifest["tree"] != state["tree"]:
        found.append("the wheel was built from another tree than this checkout's")
    if manifest["cargo_lock_sha256"] != state["cargo_lock_sha256"]:
        found.append("the wheel was built against another Cargo.lock")
    changes = tracked_changes(root)
    if changes:
        found.append("this checkout's tracked files differ from its commit: " + "; ".join(changes))
    built_by = manifest.get("built_by", {})
    for key in SAME_RUN_ENV:
        mine, theirs = environ.get(key), built_by.get(key)
        if mine != theirs:
            found.append(f"the wheel was built with {key}={theirs}, this job has {key}={mine}")

    # Build identity: profile, features, interpreter and platform.
    if manifest["profile"] != profile_dir(profile):
        found.append(f"the wheel is a {manifest['profile']} build, this job tests the {profile_dir(profile)} build")
    if sorted(manifest["features"]) != sorted(features):
        found.append(f"the wheel was built with features {manifest['features']}, this job builds with {features}")
    python = python or interpreter_tag()
    arch = arch or machine()
    tags = wheel_tags(wheel_path.name)
    found.extend(tag_problems(tags, python, system, arch))
    if built_by.get("python") != python or built_by.get("machine") != arch:
        found.append(f"the wheel was built by {built_by.get('python')} on {built_by.get('machine')}, this job is {python} on {arch}")

    # Integrity and contents: every member as RECORD says, one extension
    # (the manifest's), and the checkout's package files, byte for byte.
    with zipfile.ZipFile(wheel_path) as wheel:
        damaged, digests = read_record(wheel)
        if damaged:
            return found + ["the wheel is damaged: " + "; ".join(damaged)]
        names = [i.filename for i in wheel.infolist() if not i.is_dir()]
        dist_info = f"{tags['distribution']}-{tags['version']}.dist-info/"
        stray = sorted(n for n in names if not n.startswith(("ltseq/", dist_info)))
        if stray:
            found.append(f"the wheel installs files outside ltseq/ and {dist_info}: {', '.join(stray)}")
        extensions = extension_members(names)
        if extensions != [manifest["extension"]["name"]]:
            found.append(f"the wheel holds the extensions {extensions}, the manifest names {manifest['extension']['name']}")
        else:
            if digests[extensions[0]] != (manifest["extension"]["sha256"], manifest["extension"]["size"]):
                found.append("the wheel's extension is not the one the manifest records")
        members = package_members(names, extensions[0] if len(extensions) == 1 else "")
        files = package_files(root)
        extra = sorted(set(members) - set(files))
        missing = sorted(set(files) - set(members))
        if extra:
            found.append(f"the wheel's package holds files this commit does not: {', '.join(extra)}")
        if missing:
            found.append(f"the wheel's package lacks files of this commit: {', '.join(missing)}")
        for name in sorted(set(members) & set(files)):
            if wheel.read(name) != (root / "py-ltseq" / name).read_bytes():
                found.append(f"{name} differs from this checkout's")
    return found


# --------------------------------------------------------------------------
# check-import
# --------------------------------------------------------------------------


def import_problems(manifest: dict, package: Path, imported: Path, extension: Path, site_dirs: list[Path]) -> list[str]:
    """What is wrong with the installed package Python imports, if anything."""
    found = []
    installed = imported.resolve().parent
    if not package.is_symlink():
        found.append(f"{package} is not a link to the installed package, so the checkout's sources can shadow it")
    elif package.resolve() != installed:
        found.append(f"{package} links to {package.resolve()}, not to the imported {installed}")
    if not any(installed.is_relative_to(d.resolve()) for d in site_dirs):
        found.append(f"ltseq was imported from {installed}, not from this environment's site-packages")
    if extension.resolve().parent != installed:
        found.append(f"ltseq.ltseq_core was loaded from {extension}, not from {installed}")
    if extension.name != PurePosixPath(manifest["extension"]["name"]).name:
        found.append(f"the loaded extension is {extension.name}, the manifest names {manifest['extension']['name']}")
    elif sha256_file(extension) != manifest["extension"]["sha256"]:
        found.append(f"{extension} is not the extension the manifest records: something replaced it after the install")
    suffixes = importlib.machinery.EXTENSION_SUFFIXES
    others = sorted(p.name for p in installed.glob("ltseq_core.*") if any(p.name.endswith(s) for s in suffixes) and p.resolve() != extension.resolve())
    if others:
        found.append(f"{installed} holds other ltseq_core extensions: {', '.join(others)}")
    return found


def site_packages() -> list[Path]:
    return sorted({Path(sysconfig.get_paths()[k]) for k in ("purelib", "platlib")})


# --------------------------------------------------------------------------
# Command line
# --------------------------------------------------------------------------


def load_manifest(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as err:
        raise Refused(f"cannot read the manifest {path}: {err}") from err


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("manifest", "verify"):
        sub = commands.add_parser(name)
        sub.add_argument("wheel", type=Path)
        if name == "verify":
            sub.add_argument("manifest", type=Path)
            sub.add_argument("--commit", help="the commit this job tests (default: GITHUB_SHA, else the checkout's HEAD)")
        else:
            sub.add_argument("--out", type=Path, required=True)
        sub.add_argument("--profile", default="debug", help="the cargo profile (default: debug)")
        sub.add_argument("--features", action="append", default=[], help="features beyond pyproject.toml's [tool.maturin]")
    check = commands.add_parser("check-import")
    check.add_argument("manifest", type=Path)
    args = parser.parse_args(argv)

    try:
        if args.command == "manifest":
            manifest = make_manifest(args.wheel, args.profile, maturin_features(extra=args.features))
            args.out.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
            print(f"{args.wheel.name}: {manifest['commit']}, {manifest['profile']}, sha256 {manifest['wheel']['sha256']}")
            return 0
        manifest = load_manifest(args.manifest)
        if args.command == "verify":
            commit = args.commit or os.environ.get("GITHUB_SHA") or git("rev-parse", "HEAD")
            found = verify_problems(args.wheel, manifest, commit=commit, profile=args.profile, features=maturin_features(extra=args.features))
            ok = f"{args.wheel.name} is the {manifest['profile']} build of {commit} for this job"
        else:
            sys.path.insert(0, str(ROOT / "py-ltseq"))  # as pytest puts it
            ltseq = importlib.import_module("ltseq")
            core = importlib.import_module("ltseq.ltseq_core")
            if ltseq.__file__ is None or core.__file__ is None:
                raise Refused("ltseq or ltseq.ltseq_core has no file")
            imported, extension = Path(ltseq.__file__), Path(core.__file__)
            print(f"interpreter: {sys.executable} (Python {sys.version.split()[0]})")
            print(f"ltseq {ltseq.__version__}: {imported.resolve()}")
            found = import_problems(manifest, PACKAGE, imported, extension, site_packages())
            ok = f"Python imports the installed wheel's {manifest['profile']} extension of {manifest['commit']}"
    except Refused as err:
        found, ok = [str(err)], ""
    for problem in found:
        print(f"error: {problem}", file=sys.stderr)
    if found:
        return 1
    print(ok)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
