"""Resolve what is measured to an immutable build, and install it on its own.

A subject is written ``LABEL=KIND:VALUE``:

- ``commit:REV`` and ``tag:NAME`` are resolved to a commit SHA, exported with
  ``git archive`` (uncommitted changes cannot leak in) and built once into a
  release wheel;
- ``wheel:PATH`` and ``wheel-sha256:DIGEST`` name a wheel, a file or one the
  store already holds.

Every subject ends as the SHA-256 of a wheel. The commit of a wheel given by
path is known only when this store built that very wheel: a wheel does not
say which commit it was built from, and nothing is assumed.

The store (``~/.cache/ltseq-bench``) holds wheels by digest, build records,
one environment per wheel and dependency lock, and datasets by digest.
"""

from __future__ import annotations

import csv
import base64
import binascii
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from contextlib import AbstractContextManager
from email.parser import Parser
from pathlib import Path
from typing import Any

from .output import OutputExists, keep, locked, to_json, write_new

MATURIN = "1.14.1"
# As release-platform.yml builds the published wheels, but outside its manylinux container.
BUILD = "maturin build --release --locked --features pyo3/abi3-py313"
PYTHON = "3.13"
REQUIREMENTS = Path(__file__).with_name("requirements.txt")
# Variables that change what cargo builds. They are not passed on, so that a
# build depends on the commit and on what its record states.
BUILD_VARIABLES = re.compile(r"RUSTFLAGS|RUSTC|CARGO_(BUILD|PROFILE|TARGET|ENCODED|INCREMENTAL)|MATURIN|CFLAGS|CXXFLAGS")


class InvalidInput(Exception):
    """An input that names no usable build. Nothing is measured."""


class EnvironmentMismatch(Exception):
    """A build that cannot be installed with the suite's locked dependencies."""


def sha256_file(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def run(command: list[str | Path], **options: Any) -> str:
    done = subprocess.run(command, capture_output=True, text=True, check=False, **options)
    if done.returncode:
        name = " ".join(str(part) for part in command[:4])
        raise InvalidInput(f"{name} failed ({done.returncode}):\n{(done.stderr or done.stdout).strip()[-3000:]}")
    return done.stdout.strip()


# --- Wheels -------------------------------------------------------------------


def read_wheel(path: Path) -> dict[str, Any]:
    """The wheel's identity, after checking every member against its RECORD."""
    try:
        with zipfile.ZipFile(path) as wheel:
            names = [n for n in wheel.namelist() if not n.endswith("/")]
            info = next((n.rsplit("/", 1)[0] for n in names if n.endswith(".dist-info/METADATA")), None)
            if info is None:
                raise InvalidInput(f"{path.name} is not a wheel: it has no METADATA")
            metadata = Parser().parsestr(wheel.read(f"{info}/METADATA").decode())
            tags = Parser().parsestr(wheel.read(f"{info}/WHEEL").decode())
            record = {row[0]: row[1] for row in csv.reader(io.StringIO(wheel.read(f"{info}/RECORD").decode())) if row}
            digests = {name: hashlib.sha256(wheel.read(name)) for name in names}
    except (OSError, KeyError, zipfile.BadZipFile, zipfile.LargeZipFile, UnicodeDecodeError) as error:
        raise InvalidInput(f"{path.name} is not a readable wheel: {error}") from error
    if metadata["Name"] != "ltseq":
        raise InvalidInput(f"{path.name} is the distribution {metadata['Name']}, not ltseq")
    if not metadata["Version"]:
        raise InvalidInput(f"{path.name} states no version")
    for name, digest in digests.items():
        if name == f"{info}/RECORD":
            continue
        algorithm, _, encoded = record.get(name, "").partition("=")
        try:
            stated = base64.urlsafe_b64decode(encoded + "==")
        except binascii.Error:
            stated = b""
        if algorithm != "sha256" or stated != digest.digest():
            raise InvalidInput(f"{path.name}: {name} does not match the wheel's RECORD")
    files = {name: digest.hexdigest() for name, digest in digests.items() if name.startswith("ltseq/")}
    extensions = [name for name in files if re.fullmatch(r"ltseq/ltseq_core\.[^/]*(so|pyd)", name)]
    if len(extensions) != 1:
        raise InvalidInput(f"{path.name} holds {len(extensions)} ltseq_core extensions, not one")
    return {
        "version": metadata["Version"],
        "wheel": path.name,
        "wheel_sha256": sha256_file(path),
        "wheel_tags": tags.get_all("Tag"),
        "wheel_generator": tags["Generator"],
        "extension": extensions[0],
        "extension_sha256": files[extensions[0]],
        "files": files,
    }


class Store:
    """The directory of builds, environments and datasets."""

    def __init__(self, root: Path) -> None:
        self.root = root.expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def add_wheel(self, path: Path) -> dict[str, Any]:
        """Copy a wheel in by digest and return its identity."""
        identity = read_wheel(path)
        kept = self.root / "wheels" / identity["wheel_sha256"] / path.name
        keep(kept, path.read_bytes())
        return identity

    def wheel_path(self, digest: str) -> Path:
        """The stored wheel, checked against the digest that names it."""
        found = sorted((self.root / "wheels" / digest).glob("*.whl"))
        if len(digest) != 64 or not found:
            raise InvalidInput(f"the store holds no wheel {digest}")
        if sha256_file(found[0]) != digest:
            raise InvalidInput(f"the stored wheel {digest} was changed; delete it and add it again")
        return found[0]

    def build_of(self, digest: str) -> dict[str, Any] | None:
        """The record of the build that made this wheel here, if one did.

        One record that is not what its name says is enough to refuse: it may
        have taken the place of this wheel's own.
        """
        records = [read_build(path) for path in sorted((self.root / "builds").glob("*.json"))]
        return next((record for record in records if record["wheel_sha256"] == digest), None)

    def making(self, name: str) -> AbstractContextManager[None]:
        """Held by whoever makes, or looks for, something that every process makes in the same place."""
        return locked(self.root / "locks" / name)


# --- Builds -------------------------------------------------------------------


def resolve_commit(repo: Path, kind: str, value: str) -> dict[str, Any]:
    """The commit a revision names now, with the tag object it went through.

    The name is read once and the rest follows from the object it gave: a
    branch or tag that moves meanwhile cannot mix two commits in one identity.
    """
    if value.startswith("-"):
        raise InvalidInput(f"{value} is not a revision")
    name = f"refs/tags/{value}" if kind == "tag" else value

    def parse(revision: str) -> str:
        return run(["git", "-C", repo, "rev-parse", "--verify", "--quiet", "--end-of-options", revision])

    try:
        tag = {"tag_object": parse(name)} if kind == "tag" else {}
        commit = parse(f"{tag.get('tag_object', name)}^{{commit}}")
        resolved = {"commit": commit, "tree": parse(f"{commit}^{{tree}}"), **tag}
    except InvalidInput as error:
        raise InvalidInput(f"the repository has no {kind} {value}") from error
    return resolved


def cargo_configuration(source: Path) -> dict[str, Any]:
    """The settings of cargo's configuration files that can change the compiled code.

    Only the ``build``, ``target`` and ``profile`` tables and the names under
    ``env`` are kept: the files may hold registry credentials.
    """
    home = Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo")
    merged: dict[str, Any] = {}
    for directory in dict.fromkeys([*(d / ".cargo" for d in (source, *source.parents)), home]):
        path = next((p for p in (directory / "config.toml", directory / "config") if p.is_file()), None)
        if path is None:
            continue
        config = tomllib.loads(path.read_text())
        for table in ("build", "target", "profile"):
            if table in config:
                merged.setdefault(table, []).append(config[table])
        if "env" in config:
            merged.setdefault("env_names", []).extend(sorted(config["env"]))
    return merged


def recipe_key(recipe: dict[str, Any]) -> str:
    """The name of a recipe's build record in the store."""
    return hashlib.sha256(json.dumps(recipe, sort_keys=True).encode()).hexdigest()


def read_build(path: Path) -> dict[str, Any]:
    """A build record, checked against the recipe whose digest names it.

    So a record found under the name of a requested recipe is of that recipe,
    commit included. One that was put in another's place is refused, however
    whole it is.
    """
    try:
        record = json.loads(path.read_bytes())
        recipe = {name: value for name, value in record.items() if name != "wheel_sha256"}
        if recipe_key(recipe) == path.stem and isinstance(record.get("wheel_sha256"), str):
            return record
    except (OSError, ValueError, AttributeError) as error:
        raise InvalidInput(f"{path} is not a readable build record: {error}; delete it to build again") from error
    raise InvalidInput(f"{path} is not the record of the build it is named after; delete it to build again")


def build(store: Store, repo: Path, resolved: dict[str, Any], log: Any) -> dict[str, Any]:
    """The build record of a commit's release wheel, building it unless the store has it."""
    sources = store.root / "src"
    sources.mkdir(exist_ok=True)
    # Never kept for the next build: the record states the commit, and files
    # that stayed in the store may have changed since they were extracted. Nor
    # shared with a build that runs at the same time, even of the same commit:
    # all that a build writes before its wheel and its record is in here.
    with tempfile.TemporaryDirectory(prefix=f"{resolved['commit'][:12]}-", dir=sources) as directory:
        source = Path(directory, "source")
        source.mkdir()
        archive = Path(directory, "source.tar")
        run(["git", "-C", repo, "archive", "--format=tar", "-o", archive, resolved["commit"]])
        run(["tar", "-xf", archive, "-C", source])
        return build_export(store, source, Path(directory, "out"), resolved, log)


def build_export(store: Store, source: Path, out: Path, resolved: dict[str, Any], log: Any) -> dict[str, Any]:
    """``build`` for the commit's sources, just extracted to ``source``, in ``out``, which only this build uses."""
    environment = {k: v for k, v in os.environ.items() if not BUILD_VARIABLES.search(k)}
    interpreter = run(["uv", "python", "find", "--no-project", PYTHON], cwd=store.root)
    recipe = {
        "commit": resolved["commit"],
        "tree": resolved["tree"],
        # Both run in the export, whose rust-toolchain.toml picks the compiler.
        "rustc": run(["rustc", "-vV"], cwd=source, env=environment),
        "cargo": run(["cargo", "-V"], cwd=source, env=environment),
        "maturin": MATURIN,
        "command": BUILD + (" --compatibility linux" if sys.platform == "linux" else ""),
        "release_profile": tomllib.loads((source / "Cargo.toml").read_text()).get("profile", {}).get("release", {}),
        "rustflags": None,  # BUILD_VARIABLES
        "cargo_configuration": cargo_configuration(source),
    }
    path = store.root / "builds" / f"{recipe_key(recipe)}.json"
    if path.exists():
        return recorded_build(store, path)
    log(f"building {resolved['commit'][:12]} in release mode (fat LTO; this takes minutes)")
    # Never shared between builds: cargo identifies the crate by its path within
    # the workspace and its files' times, which `git archive` sets to the
    # commit's, so it takes one revision's library for another's.
    environment["CARGO_TARGET_DIR"] = str(out / "target")
    maturin = ["uv", "tool", "run", "--from", f"maturin=={MATURIN}", *recipe["command"].split()]
    run([*maturin, "--interpreter", interpreter, "--out", out], cwd=source, env=environment)
    wheels = list(out.glob("*.whl"))
    if len(wheels) != 1:
        raise InvalidInput(f"the build of {resolved['commit']} left {len(wheels)} wheels")
    record = {**recipe, "wheel_sha256": store.add_wheel(wheels[0])["wheel_sha256"]}
    try:
        write_new({path: to_json(record)}, mode=0o444)
    except OutputExists:
        # The name is the recipe's digest, and one recipe can give two wheels.
        if not path.exists():
            raise
        record = recorded_build(store, path)  # Another process was first.
    return record


def recorded_build(store: Store, path: Path) -> dict[str, Any]:
    """The record of the finished build that ``path`` names, whose wheel the store still holds unchanged."""
    record = read_build(path)
    store.wheel_path(record["wheel_sha256"])
    return record


# --- Environments -------------------------------------------------------------


def environment(store: Store, wheel_sha256: str | None) -> Path:
    """The interpreter of an environment with the locked dependencies and at most this one wheel."""
    lock = sha256_file(REQUIREMENTS)
    name = f"{(wheel_sha256 or 'reference')[:16]}-{lock[:16]}-py{PYTHON}"
    root = store.root / "envs" / name
    python = root / "bin" / "python"
    # Made in place, since an environment holds its own path.
    with store.making(name):
        if (root / "complete").exists():
            return python
        shutil.rmtree(root, ignore_errors=True)
        root.parent.mkdir(parents=True, exist_ok=True)
        options = {"cwd": store.root}
        run(["uv", "venv", "--no-project", "--python", PYTHON, root], **options)
        pip = ["uv", "pip"]
        run([*pip, "install", "--python", python, "--require-hashes", "-r", REQUIREMENTS], **options)
        if wheel_sha256 is not None:
            try:
                run([*pip, "install", "--python", python, "--no-deps", store.wheel_path(wheel_sha256)], **options)
                run([*pip, "check", "--python", python], **options)
            except InvalidInput as error:
                shutil.rmtree(root, ignore_errors=True)
                raise EnvironmentMismatch(str(error)) from error
        (root / "complete").touch()
    return python


# --- Subjects -----------------------------------------------------------------


def parse(text: str) -> tuple[str, str, str]:
    """``LABEL=KIND:VALUE`` in its three parts."""
    match = re.fullmatch(r"([A-Za-z0-9][\w.-]*)=(commit|tag|wheel|wheel-sha256):(.+)", text)
    if match is None:
        raise InvalidInput(f"{text!r} is not LABEL=commit:REV, LABEL=tag:NAME or LABEL=wheel:PATH")
    return match[1], match[2], match[3]


def resolve(store: Store, repo: Path, text: str, log: Any) -> dict[str, Any]:
    """The immutable identity of a subject, building its wheel when it is a revision."""
    label, kind, value = parse(text)
    requested = {"kind": kind, "value": Path(value).name if kind == "wheel" else value}
    resolved: dict[str, Any] = {}
    if kind in ("commit", "tag"):
        resolved = resolve_commit(repo, kind, value)
        record: dict[str, Any] | None = build(store, repo, resolved, log)
        assert record is not None
        identity = read_wheel(store.wheel_path(record["wheel_sha256"]))
    else:
        if kind == "wheel":
            if not Path(value).is_file():
                raise InvalidInput(f"there is no wheel {value}")
            identity = store.add_wheel(Path(value))
        else:
            identity = read_wheel(store.wheel_path(value))
        record = store.build_of(identity["wheel_sha256"])
    return {
        "label": label,
        "requested": requested,
        "commit": record["commit"] if record else None,
        "tag_object": resolved.get("tag_object"),
        **identity,
        "build": record,
        "build_note": None if record else "not built by this harness: its commit and compiler flags are not recorded",
    }
