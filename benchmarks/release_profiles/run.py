#!/usr/bin/env python3
"""Build and measure the extension under candidate release profiles (#444).

    python benchmarks/release_profiles/run.py build VARIANT --kind cold|warm --results DIR
    python benchmarks/release_profiles/run.py bench --trials N --results DIR [VARIANT ...]
    python benchmarks/release_profiles/run.py install VARIANT
    python benchmarks/release_profiles/run.py summary [--results DIR]

Each variant overrides only `lto` and `codegen-units` of `[profile.release]`,
through cargo's `CARGO_PROFILE_RELEASE_*` variables, so `Cargo.toml` is not
edited and `opt-level`, `strip` and the panic strategy (unwind, #242) stay
as the manifest sets them. No other setting reaches a build from the shell:
it runs in an environment the driver builds (`_controlled_env`), holding
only `PASSED`, which find the tools and their homes, and the variant's own
variables, so an exported `RUSTFLAGS`, `CARGO_PROFILE_RELEASE_PANIC`,
`CARGO_BUILD_*`, `MATURIN_*`, `PYO3_*` or `CC` is dropped, whichever it is.
What does configure it from outside the sources, the toolchain and cargo
homes and every cargo configuration file cargo reads (the user's, and
those of the checkout's parents), is the build configuration, part of the
identity below as `build_config_sha256`. Which programs the build runs is
the toolchain, part of it as `toolchain_sha256` (`_toolchain`): not the
version of a few tools, but every program the build can run by name, each
name resolved through the build's `PATH` as `execvp` resolves it (so the C
compiler and linker cargo and cc-rs call, the `python3.13` maturin is
given, the cargo, rustc and maturin themselves, and anything a future
build step calls), and the Rust toolchain rustup selects for the checkout
(its sysroot: the compiler, its libraries and the standard library linked
into the extension), each file by its resolved path, size, modification
and change time. Another `PATH` that resolves a name to another file, or a
file of the toolchain replaced in place, is another toolchain; a `PATH`
that resolves every name alike is not. This is strict: a program updated
on `PATH` while an experiment runs, used by the build or not, ends that
experiment (measure on into a new directory). What a program runs by its
own absolute paths (the assembler and linker GCC finds in its
installation) belongs to that program's installation and is not bound.
And the build is checked by its effect: every `-C` option rustc got for
`ltseq_core` is recorded, and a build is refused when they are not the
variant's `lto` and `codegen-units` or when its panic strategy is not
unwind.

A variant builds with the release workflow's own command (`maturin build
--release --features pyo3/abi3-py313 -i python3.13`,
`.github/workflows/release-platform.yml`) on the host, not in the
manylinux container, into a target directory of its own under
`target/release-profiles/`, so its warm builds reuse only its own artifacts.

That target directory is a cache, and what is in it is bound as a wheel is
(`_cache`). Every build removes its `cache.json` before cargo runs, and a
build that succeeded and was checked writes it again: the variant, its
profile, the identity below that the build was made from, the cold build
that filled the cache, and a fingerprint of every file in the directory
(path, size, mtime, ctime) as the build left it. A warm build is refused
before it touches anything unless `cache.json` exists, names this variant
and profile, holds the identity being measured in every field of
`IDENTITY`, whichever field that is, and the directory is still exactly
as that build left it. So dependencies compiled from another commit,
source tree, toolchain, C compiler, build configuration or host, a cache
a failed or refused build left half rewritten, one written by a cargo run
the driver did not make, or one this driver did not bind (built before
it did) are never reused by a warm build into another experiment's
records: run a cold build first. A warm build's record and provenance name
the cold build whose cache it rebuilt (`cache_cold_built`).

Each experiment keeps its records in a directory of their own, which
`build` and `bench` must be given with `--results` (the published one is
`benchmarks/release_profiles/results`). Its `run.json` is the identity of
what the experiment measures, `_environment()`: the commit and a SHA-256
of the content of every build and measurement input (`SOURCES`: the Rust
sources, the manifests, the Python package the wheel ships and
`bench_core.py`, tracked or untracked, as the working tree holds them, so
two different uncommitted trees never pass for one), the toolchain (rustc,
maturin and the fingerprint of every program and toolchain file a build
can use), the Python that runs the benchmarks with a digest of its
installed packages, and the host (architecture, CPU model, CPU count and
an app-specific hash of `/etc/machine-id`, so two machines of the same
kind stay apart) and the build configuration. This driver is one of the
sources: it sets the build's command and environment.

That identity is bound to the artifacts as well as to the records. `build`
writes `provenance.json` next to the wheel it produced: the identity it was
built from (checked again after the build, so sources edited during it are
caught), the variant and the wheel's and extension's SHA-256. Every use of
a wheel goes through `_artifact()`, which refuses one whose provenance is
missing, whose bytes are no longer the ones built, or whose identity is not
the one being measured. So `bench` and `install` refuse a wheel left in the
shared target directory by a build of another commit, source tree,
toolchain or host before they measure or install anything: rebuild it
first. Each bench record carries the provenance of the extension it
measured, and the identity is checked again after every run.

A later `build` or `bench` into a directory from another identity is
refused before it measures anything, and `summary` refuses a directory
whose records, or the artifacts its bench records measured, do not all
match its `run.json`, so measurements of two sources, toolchains, hosts or
builds are never pooled into one median: measure another one into a new
directory. The published experiment predates this binding: its `run.json`
has no `schema` and holds only `LEGACY_IDENTITY`, which its build records
repeat (its bench records name only the commit). `summary` checks those
fields and binds each of its bench records to one of the experiment's own
build records of that variant by the extension's SHA-256. No new
measurement can be added to it.

`build` runs one build and appends a record to `builds.jsonl`: wall
time, the CPU time and the peak resident memory of the build's process
tree (from `wait4`, so the peak is the largest single process: rustc or the
linker, not a sum), the `-C lto` and `-C codegen-units` that cargo passed
to rustc for `ltseq_core` (read from the verbose log, so the record shows
the override took effect), and the size of the wheel and of the extension
in it. A cold build deletes the variant's target directory first; a warm
build touches `src/lib.rs` and rebuilds, which recompiles `ltseq_core` and
links it again, dependencies untouched: the cost of an edit-and-rebuild of
the cold build `cache.json` binds, which it names.

`install` checks a variant's wheel against this checkout and host as
`bench` does, then copies its extension to
`py-ltseq/ltseq/ltseq_core.abi3.so`, where the test suite imports it from
(it removes any other `ltseq_core*.so` there first: replacing the
checkout's extension is what `install` is for), and installs the wheel
itself into the running interpreter's environment, for the tests that read
the distribution's metadata. Run the suite with `PYTHONPATH=py-ltseq`, as
`maturin develop`'s path file would set it, so that the tests' subprocesses
import the checkout's package too.

`bench` runs `benchmarks/bench_core.py` once per trial and variant, each in
a fresh process with the same controlled environment as a build, rotating
the variants' order every trial so that drift on the machine does not
favour one of them. It never touches the checkout's package: each trial
imports the variant's verified wheel, unpacked into a directory of its own
under `target/release-profiles/bench/packages/` (`_stage`), before
`bench_core.py` runs, and a trial whose `ltseq_core` was not the variant's
staged extension is refused. So the extension a `maturin develop` left in
`py-ltseq/ltseq` is the same after a run, finished or failed, as before
it. It records each run's results, peak RSS (the process's
own `VmHWM`), load average and layout in `bench.jsonl`: the CPUs it could
run on (a trial during which they changed is not recorded) and the
engine's partitions and batch size, as `bench_core.py` reports them.
`bench_core.py` writes each run's results to a file of its own under
`target/release-profiles/bench/`, never to `benchmarks/results.json`, so
a result of an earlier `bench_core.py` run there is left alone.

`summary` prints Markdown tables of the medians and ranges of both files of
one directory (by default the published one). It never pools runs of
different layouts (`_layout`): builds on different CPU sets are different
rows, and trials of each layout (label, CPUs, engine settings) get tables
and ratios of their own, so builds and trials at different CPU counts can
be measured into one experiment and compared side by side.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
# The published experiment's records; a new one goes into a directory of its own.
PUBLISHED = HERE / "results"
MANIFEST = "run.json"
# The artifact's provenance, written by `build` next to the wheel.
PROVENANCE = "provenance.json"
# The version of run.json and of the records this driver writes. The
# published experiment's run.json has none: it was measured before records
# were bound to the artifacts they measured. Schema 3 builds and benchmarks
# in a controlled environment, binds the build configuration and records
# each trial's layout; schema 4 binds the toolchain the build can run;
# schema 5 binds a warm build to the cache it reused (`_cache`).
SCHEMA = 5
# What one experiment's records and artifacts must share. How a build or a
# trial ran (its CPUs, the engine's layout, its label) is not among them:
# one experiment may restrict some runs to fewer CPUs, and the summary
# keeps every such layout apart (`_layout`).
IDENTITY = (
    "commit",
    "source_sha256",
    "dirty",
    "rustc",
    "maturin",
    "python",
    "python_packages_sha256",
    "machine",
    "cpu_model",
    "cpu_count",
    "host_id",
    "build_config_sha256",
    "toolchain_sha256",
)
# What the published (schema-less) experiment recorded of the same.
LEGACY_IDENTITY = ("commit", "dirty", "rustc", "machine", "cpu_count")
# Every input of a build or a measurement, relative to ROOT: what cargo
# compiles, what maturin puts into the wheel and the benchmark script.
# Paths that do not exist match nothing.
SOURCES = (
    "src",
    "build.rs",
    "Cargo.toml",
    "Cargo.lock",
    ".cargo",
    "rust-toolchain",
    "rust-toolchain.toml",
    "pyproject.toml",
    "py-ltseq/ltseq",
    "benchmarks/bench_core.py",
    # This driver: the build command, the variants and the environment it
    # gives every build and trial.
    "benchmarks/release_profiles/run.py",
)
# The only variables a build or a trial inherits from the driver's own
# environment (`_controlled_env`): what finds the tools and their homes.
# Everything else, RUSTFLAGS, every CARGO_*, RUSTC_*, MATURIN_* and PYO3_*
# variable, CC, CFLAGS, PYTHON*, RAYON_NUM_THREADS or anything a future
# tool reads, is dropped, so no build or trial is configured by what the
# shell happened to export. The ones that choose the toolchain or cargo's
# configuration are part of the build configuration (`_build_configuration`),
# and what PATH and the rustup variables select is the toolchain (`_toolchain`).
PASSED = ("PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "CARGO_HOME", "RUSTUP_HOME", "RUSTUP_TOOLCHAIN")
CONFIGURING = ("CARGO_HOME", "RUSTUP_HOME", "RUSTUP_TOOLCHAIN")
TARGETS = ROOT / "target" / "release-profiles"
# What a variant's target directory was last built from (`_cache`).
CACHE = "cache.json"
# What `build` writes into the target directory besides cargo's and
# maturin's cache: its outputs, never read by a later build.
_NOT_CACHE = (CACHE, "wheels-out", "build-cold.log", "build-warm.log")
PACKAGE = ROOT / "py-ltseq" / "ltseq"

# lto and codegen-units of each variant. "fat-cgu1" is what Cargo.toml's
# [profile.release] sets; "off-cgu16" is the no-LTO control (`lto = "off"`
# also disables the thin-local LTO that `lto = false` keeps).
VARIANTS: dict[str, dict[str, str]] = {
    "fat-cgu1": {"lto": "fat", "codegen-units": "1"},
    "thin-cgu1": {"lto": "thin", "codegen-units": "1"},
    "thin-cgu16": {"lto": "thin", "codegen-units": "16"},
    "off-cgu16": {"lto": "off", "codegen-units": "16"},
}

BUILD = ["maturin", "build", "--release", "--features", "pyo3/abi3-py313", "-i", "python3.13", "-v"]

# What a field nobody recorded reads as, so that a missing one never matches.
_UNRECORDED = "<not recorded>"


def _commit() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def _source_files(root: Path) -> list[str]:
    """The files of SOURCES git sees under ``root``: tracked, or untracked and not ignored."""
    out = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *SOURCES], cwd=root
    )
    return sorted({p for p in out.decode().split("\0") if p})


def _source_sha256(root: Path) -> str:
    """A SHA-256 of the content of every input in SOURCES, as the working tree holds it.

    Each file contributes its path, its kind (file, executable, symlink or
    deleted) and its content's SHA-256, so two trees with the same commit and
    different uncommitted changes differ here.
    """
    digest = hashlib.sha256()
    for rel in _source_files(root):
        path = root / rel
        if path.is_symlink():
            kind, content = b"l", os.readlink(path).encode()
        elif path.is_file():
            kind, content = (b"x" if os.access(path, os.X_OK) else b"f"), path.read_bytes()
        else:
            kind, content = b"-", b""
        digest.update(rel.encode() + b"\0" + kind + hashlib.sha256(content).digest())
    return digest.hexdigest()


def _dirty() -> bool:
    out = subprocess.check_output(["git", "status", "--porcelain", "--", *SOURCES], cwd=ROOT, text=True)
    return bool(out.strip())


def _python_packages_sha256() -> str:
    """A SHA-256 of the distributions installed for this interpreter, other than ltseq itself."""
    from importlib import metadata

    installed = set()
    for dist in metadata.distributions():
        name = (dist.metadata["Name"] or "").lower()
        if name and name != "ltseq":
            installed.add(f"{name}=={dist.version}")
    return _sha256("\n".join(sorted(installed)).encode())


def _cpu_model() -> str:
    try:
        cpuinfo = Path("/proc/cpuinfo").read_text()
    except OSError:
        return platform.processor()
    found = re.search(r"^model name\s*:\s*(.+)$", cpuinfo, re.M)
    return found.group(1).strip() if found else platform.processor()


def _host_id() -> str:
    """This machine, as an app-specific hash of its machine ID (the ID itself is not published)."""
    try:
        key = Path("/etc/machine-id").read_bytes().strip()
    except OSError:
        key = platform.node().encode()
    return hmac.new(key, b"ltseq release-profiles host", "sha256").hexdigest()[:32]


def _tool_version(tool: str) -> str:
    """``tool --version`` as a build runs it, or "not found": a missing tool then differs from any recorded one.

    In the build's environment and directory, so that a toolchain file or a
    rustup override selects the same compiler here as in the build.
    """
    try:
        return subprocess.check_output([tool, "--version"], cwd=ROOT, env=_controlled_env(), text=True).strip()
    except FileNotFoundError:
        return "not found"


def _controlled_env(**own: str) -> dict[str, str]:
    """The environment of a build or a trial: PASSED from this process's, then the driver's ``own``."""
    env = {k: os.environ[k] for k in PASSED if k in os.environ}
    env.update(own)
    return env


def _cargo_home(env: dict[str, str]) -> Path:
    return Path(env["CARGO_HOME"]) if "CARGO_HOME" in env else Path(env.get("HOME", "~")).expanduser() / ".cargo"


def _cargo_config_files(root: Path, env: dict[str, str]) -> list[Path]:
    """Every configuration file cargo reads for a build in ``root``, as its documentation lists them.

    `.cargo/config.toml` and `.cargo/config` in ``root`` and in each of its
    parents, then in cargo's home. Each existing one, whatever it sets
    (`build.rustflags`, `profile.release.panic`, a linker, `target.*`):
    the class, not a list of keys.
    """
    homes = [*(d / ".cargo" for d in (root, *root.parents)), _cargo_home(env)]
    found: list[Path] = []
    for home in homes:
        for name in ("config.toml", "config"):
            path = home / name
            if path.is_file() and path not in found:
                found.append(path)
    return found


def _build_configuration(root: Path, env: dict[str, str]) -> dict[str, Any]:
    """What configures a build beyond the sources, the variant and the toolchain's version.

    The CONFIGURING variables the build inherits, and the path and content
    SHA-256 of every cargo configuration file it reads, the user's and its
    parents' included. Nothing else from the environment reaches the build
    (`_controlled_env`), and the repository's own `.cargo` is a source too.
    """
    return {
        "env": {k: env[k] for k in CONFIGURING if k in env},
        "cargo_config": [[str(p), _sha256(p.read_bytes())] for p in _cargo_config_files(root, env)],
    }


def _file_identity(path: Path) -> list[Any]:
    """A file as a program or a library of the toolchain: its resolved path, size, mtime and ctime.

    The change time moves whenever the file's bytes or metadata do (no one
    can set it back), so a file replaced in place, even with its old mtime,
    is another file. Content hashes would read every program on PATH: a
    gigabyte and more.
    """
    real = os.path.realpath(path)
    st = os.stat(real)
    return [real, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def _path_programs(root: Path, env: dict[str, str]) -> dict[str, list[Any]]:
    """Every program a build can run by name: each name on ``env``'s PATH, resolved as `execvp` does.

    The first directory of PATH holding an executable file of that name
    wins; an empty or relative entry is the build's directory, ``root``.
    Every name, not a list of the tools a build is known to call.
    """
    found: dict[str, list[Any]] = {}
    for entry in env.get("PATH", os.defpath).split(os.pathsep):
        directory = root / entry
        try:
            names = sorted(os.listdir(directory))
        except OSError:
            continue
        for name in names:
            if name in found:
                continue
            path = directory / name
            # Python 3.13's `Path.is_file` raises on an entry it may not
            # stat (macOS's /usr/sbin/weakpass_edit); 3.14 returns False.
            try:
                if not path.is_file() or not os.access(path, os.X_OK):
                    continue
                found[name] = _file_identity(path)
            except OSError:
                continue
    return found


def _sysroot_files(sysroot: Path) -> dict[str, list[Any]]:
    """The files of a Rust toolchain a build uses: its programs, its libraries and `lib/rustlib`, whole.

    The top level of `bin` and `lib` (rustc, cargo, `librustc_driver`,
    LLVM) and everything under `lib/rustlib` (each target's standard
    library, rust-lld, the installed components); not its documentation.
    """
    files: dict[str, list[Any]] = {}
    for top in ("bin", "lib"):
        directory = sysroot / top
        if directory.is_dir():
            for path in sorted(directory.iterdir()):
                if path.is_file():
                    files[str(path.relative_to(sysroot))] = _file_identity(path)
    rustlib = sysroot / "lib" / "rustlib"
    for base, dirs, names in os.walk(rustlib):
        dirs.sort()
        for name in sorted(names):
            path = Path(base) / name
            if path.is_file():
                files[str(path.relative_to(sysroot))] = _file_identity(path)
    return files


def _rust_sysroot(env: dict[str, str]) -> Path | None:
    """The sysroot of the rustc a build in ROOT runs (a toolchain file or override included), or None."""
    try:
        out = subprocess.run(
            ["rustc", "--print", "sysroot"], cwd=ROOT, env=env, capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None
    return Path(out) if out else None


def _toolchain(root: Path, env: dict[str, str], sysroot: Path | None) -> dict[str, Any]:
    """Every program and toolchain file a build in ``root`` with ``env`` can use, each by `_file_identity`.

    What PATH selects (`_path_programs`) and the Rust toolchain rustup
    selects (`_sysroot_files`), which a rustup proxy on PATH hides.
    """
    return {
        "path": _path_programs(root, env),
        "rust_sysroot": None if sysroot is None else {"path": str(sysroot), "files": _sysroot_files(sysroot)},
    }


def _environment() -> dict[str, Any]:
    """What this checkout and host would build and measure, in the terms of IDENTITY."""
    return {
        "commit": _commit(),
        "source_sha256": _source_sha256(ROOT),
        "dirty": _dirty(),
        "rustc": _tool_version("rustc"),
        "maturin": _tool_version("maturin"),
        "python": f"{platform.python_implementation()} {platform.python_version()}",
        "python_packages_sha256": _python_packages_sha256(),
        "machine": platform.machine(),
        "cpu_model": _cpu_model(),
        "cpu_count": os.cpu_count(),
        "host_id": _host_id(),
        # A digest, because the files' paths name the user's home.
        "build_config_sha256": _sha256(
            json.dumps(_build_configuration(ROOT, _controlled_env()), sort_keys=True).encode()
        ),
        # A digest too: the paths name the user's home and their programs.
        "toolchain_sha256": _sha256(
            json.dumps(
                _toolchain(ROOT, _controlled_env(), _rust_sysroot(_controlled_env())), sort_keys=True
            ).encode()
        ),
    }


def _mismatch(
    expected: dict[str, Any], record: dict[str, Any], keys: tuple[str, ...] = IDENTITY, strict: bool = True
) -> dict[str, tuple[Any, Any]]:
    """The ``keys`` that ``record`` holds with another value than ``expected``.

    Strict, a field either side lacks counts as a difference; otherwise a
    field the record lacks is not compared (the published records hold only
    some of the legacy fields).
    """
    return {
        k: (expected.get(k, _UNRECORDED), record.get(k, _UNRECORDED))
        for k in keys
        if (strict or k in record) and record.get(k, _UNRECORDED) != expected.get(k, _UNRECORDED)
    }


def _describe(differ: dict[str, tuple[Any, Any]], there: str, here: str) -> str:
    return ", ".join(f"{k} {a!r} {there}, {b!r} {here}" for k, (a, b) in sorted(differ.items()))


def _open_run(results: Path) -> dict[str, Any]:
    """The identity to record into ``results``; refuse another experiment's directory.

    Called before anything is built or measured, so a refused run costs
    nothing; it writes nothing either (`_record` writes run.json with the
    first record).
    """
    here = _environment()
    manifest = results / MANIFEST
    if manifest.exists():
        expected = json.loads(manifest.read_text())
        if expected.get("schema") != SCHEMA:
            raise SystemExit(
                f"{results} was recorded without schema {SCHEMA} provenance (its {manifest.name} has no "
                f"\"schema\": {SCHEMA}); measure into a new --results directory"
            )
        differ = _mismatch(expected, here)
        if differ:
            raise SystemExit(
                f"{results} holds another experiment's records ({manifest.name} differs: "
                + _describe(differ, "there", "here")
                + "); measure into a new --results directory"
            )
        return here
    if any(results.glob("*.jsonl")):
        raise SystemExit(f"{results} has records but no {MANIFEST}; measure into a new --results directory")
    return here


def _unchanged(identity: dict[str, Any], what: str) -> None:
    """Refuse to record ``what`` if the identity changed while it ran."""
    differ = _mismatch(identity, _environment())
    if differ:
        raise SystemExit(
            f"the environment changed during {what} (" + _describe(differ, "before", "after") + "); nothing recorded"
        )


def _record(results: Path, name: str, record: dict[str, Any], identity: dict[str, Any]) -> None:
    """Append ``record`` to ``results/name``, writing run.json first if this is the first record."""
    manifest = results / MANIFEST
    if not manifest.exists():
        results.mkdir(parents=True, exist_ok=True)
        manifest.write_text(json.dumps({"schema": SCHEMA, **identity}, indent=2, sort_keys=True) + "\n")
    _append(results / name, record)


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _append(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as f:
        f.write(json.dumps(record, sort_keys=True) + "\n")


def _run_measured(command: list[str], env: dict[str, str], log: Path, cwd: Path = ROOT) -> dict[str, Any]:
    """Run ``command``, its output to ``log``; wall, CPU and peak RSS of its tree."""
    load_before = os.getloadavg()
    with log.open("w") as out:
        start = time.monotonic()
        proc = subprocess.Popen(command, cwd=cwd, env=env, stdout=out, stderr=subprocess.STDOUT)
        _, status, usage = os.wait4(proc.pid, 0)
        wall = time.monotonic() - start
    proc.returncode = os.waitstatus_to_exitcode(status)
    return {
        "returncode": proc.returncode,
        "wall_s": round(wall, 1),
        "user_s": round(usage.ru_utime, 1),
        "system_s": round(usage.ru_stime, 1),
        # ru_maxrss is in KiB on Linux: the largest process of the tree.
        "peak_process_rss_mib": round(usage.ru_maxrss / 1024),
        "loadavg_before": [round(v, 2) for v in load_before],
        "loadavg_after": [round(v, 2) for v in os.getloadavg()],
    }


# Codegen options that name the crate's build rather than configure it.
_NOT_CONFIGURATION = ("metadata", "extra-filename", "incremental")


def _codegen(log_text: str) -> dict[str, str | None]:
    """Every codegen option (`-C`) cargo gave rustc for ltseq_core, as rustc got it.

    From the profile, the variant's variables, a cargo configuration file
    or RUSTFLAGS alike: what the build was, not what it was asked to be.
    A bare option (`-C lto`) reads as None.
    """
    for line in log_text.splitlines():
        if "Running `" in line and "--crate-name ltseq_core" in line:
            options = re.findall(r"(?:^|\s)(?:-C\s*|--codegen[=\s]+)([A-Za-z0-9_-]+)(?:=([^\s`'\"]*))?", line)
            return {k: (v or None) for k, v in options if k not in _NOT_CONFIGURATION}
    raise SystemExit("the build log has no rustc invocation for ltseq_core")


def _rustc_flags(log_text: str) -> dict[str, str | None]:
    """The -C lto and -C codegen-units cargo gave rustc for ltseq_core."""
    codegen = _codegen(log_text)
    lto = codegen.get("lto", _UNRECORDED)
    return {
        # A bare `-C lto` is fat LTO; no flag at all is no LTO across
        # crates (rustc then decides thin-local LTO itself).
        "lto": None if lto == _UNRECORDED else (lto or "fat"),
        "codegen_units": codegen.get("codegen-units"),
    }


def _check_codegen(variant: str, log_text: str) -> None:
    """Refuse a build whose ltseq_core rustc did not get the variant's profile with the unwinding panic.

    The panic strategy must be unwind (rustc's default, so no `-C panic` or
    `-C panic=unwind`): `transpiler::resolve` catches a panic (#242).
    """
    codegen = _codegen(log_text)
    if codegen.get("panic", "unwind") != "unwind":
        raise SystemExit(
            f"{variant}: rustc built ltseq_core with -C panic={codegen['panic']}, not the unwinding panic #242 needs"
        )
    expected = {"lto": VARIANTS[variant]["lto"], "codegen_units": VARIANTS[variant]["codegen-units"]}
    if _rustc_flags(log_text) != expected:
        raise SystemExit(f"{variant}: rustc built ltseq_core with {_rustc_flags(log_text)}, not the variant's {expected}")


def _wheel(variant: str) -> Path:
    wheels = sorted((TARGETS / variant / "wheels-out").glob("*.whl"))
    if len(wheels) != 1:
        raise SystemExit(f"{variant}: expected one wheel, found {len(wheels)}")
    return wheels[0]


def _extension(wheel: Path) -> tuple[str, bytes]:
    with zipfile.ZipFile(wheel) as z:
        names = [n for n in z.namelist() if re.search(r"ltseq_core[^/]*\.so$", n)]
        if len(names) != 1:
            raise SystemExit(f"{wheel}: expected one extension, found {names}")
        return names[0], z.read(names[0])


def _cache_files(target: Path) -> list[list[Any]]:
    """Every file of a variant's target directory a later build can read, each by `_file_identity`.

    All of it but what `build` writes beside the cache (`_NOT_CACHE`):
    cargo's and maturin's own files, whatever they are, not a list of them.
    A symlink counts as its target. A file a cargo run or anyone else wrote,
    replaced or removed changes this.
    """
    files: list[list[Any]] = []
    for base, dirs, names in os.walk(target):
        here = Path(base)
        if here == target:
            dirs[:] = [d for d in dirs if d not in _NOT_CACHE]
            names = [n for n in names if n not in _NOT_CACHE]
        dirs.sort()
        for name in sorted(names):
            path = here / name
            try:
                files.append([str(path.relative_to(target)), *_file_identity(path)[1:]])
            except OSError:
                files.append([str(path.relative_to(target)), None])
    return files


def _cache_binding(variant: str, environment: dict[str, Any]) -> dict[str, Any]:
    return {"schema": SCHEMA, "variant": variant, "profile": VARIANTS[variant], "environment": environment}


def _cache(target: Path, variant: str, environment: dict[str, Any]) -> dict[str, Any]:
    """What a warm build of ``variant`` may reuse: its cache.json, if the cache is a build of ``environment``.

    The one way to a warm build. It refuses a target directory that no
    checked build of this driver bound, one bound to another variant or
    profile, one built from an identity that differs in any field of
    IDENTITY (the whole class: a field added to IDENTITY binds the cache
    too), and one whose files changed since that build left them.
    """
    cold = f"run `build {variant} --kind cold --results DIR` first"
    stamp = target / CACHE
    if not (target / "release").is_dir():
        raise SystemExit(f"{variant}: no earlier build to rebuild warm; {cold}")
    if not stamp.exists():
        raise SystemExit(
            f"{variant}: {target} has no {CACHE}, so what its cached dependencies were built from is unknown "
            f"(a build failed, was refused or predates the binding); {cold}"
        )
    bound = json.loads(stamp.read_text())
    expected = _cache_binding(variant, environment)
    if any(bound.get(k) != expected[k] for k in ("schema", "variant", "profile")):
        raise SystemExit(f"{variant}: {stamp} does not bind a schema {SCHEMA} cache of this variant's profile; {cold}")
    differ = _mismatch(environment, bound.get("environment", {}))
    if differ:
        raise SystemExit(
            f"{variant}: its cached dependencies were built from another environment than the one measured ("
            + _describe(differ, "measured", "cached")
            + f"); {cold}"
        )
    if bound.get("files") != _cache_files(target):
        raise SystemExit(f"{variant}: {target} changed since the build {CACHE} records left it; {cold}")
    return bound


def build(args: argparse.Namespace) -> int:
    variant = args.variant
    environment = _open_run(args.results)
    target = TARGETS / variant
    if args.kind == "cold":
        shutil.rmtree(target, ignore_errors=True)
        cold_built = None
    else:
        cold_built = _cache(target, variant, environment).get("cold_built")
        # A new mtime makes cargo recompile ltseq_core, as an edit would.
        os.utime(ROOT / "src" / "lib.rs")
    # Until this build has succeeded and been checked, the cache is bound
    # to nothing: a build that fails or is refused leaves no cache.json, so
    # no warm build reuses what it half rewrote.
    (target / CACHE).unlink(missing_ok=True)
    # The wheel and its provenance go first, so that a failed build leaves
    # no artifact for `bench` or `install` to mistake for this one.
    out = target / "wheels-out"
    shutil.rmtree(out, ignore_errors=True)
    target.mkdir(parents=True, exist_ok=True)

    # Only what the driver sets and PASSED: the profile's other settings
    # come from Cargo.toml, whatever the shell exports.
    env = _controlled_env(
        CARGO_TARGET_DIR=str(target),
        CARGO_PROFILE_RELEASE_LTO=VARIANTS[variant]["lto"],
        CARGO_PROFILE_RELEASE_CODEGEN_UNITS=VARIANTS[variant]["codegen-units"],
    )
    log = target / f"build-{args.kind}.log"
    measured = _run_measured([*BUILD, "--out", str(out)], env, log)
    if measured["returncode"] != 0:
        print(log.read_text()[-4000:], file=sys.stderr)
        raise SystemExit(f"{variant}: the build failed ({measured['returncode']})")
    text = log.read_text()
    try:
        _unchanged(environment, f"{variant}'s build")
        _check_codegen(variant, text)
    except SystemExit:
        shutil.rmtree(out, ignore_errors=True)
        raise

    finished = re.search(r"Finished `release` profile .* in (.+)$", text, re.M)
    wheel = _wheel(variant)
    name, so = _extension(wheel)
    built = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    cold_built = cold_built or built
    provenance = {
        "schema": SCHEMA,
        "variant": variant,
        "profile": VARIANTS[variant],
        "rustc_flags": _rustc_flags(text),
        "codegen": _codegen(text),
        "wheel": wheel.name,
        "wheel_sha256": _sha256(wheel.read_bytes()),
        "extension": name,
        "extension_sha256": _sha256(so),
        "built": built,
        # The cold build that filled the cache this build reused (its own time, if cold).
        "cache_cold_built": cold_built,
        "environment": environment,
    }
    (out / PROVENANCE).write_text(json.dumps(provenance, indent=2, sort_keys=True) + "\n")
    # The cache is this build's now: bound to its identity and to the files it left.
    (target / CACHE).write_text(
        json.dumps(
            {**_cache_binding(variant, environment), "cold_built": cold_built, "files": _cache_files(target)},
            sort_keys=True,
        )
        + "\n"
    )
    record = {
        "variant": variant,
        "kind": args.kind,
        "profile": VARIANTS[variant],
        "rustc_flags": provenance["rustc_flags"],
        "codegen": provenance["codegen"],
        **measured,
        "cargo_finished": finished.group(1).strip() if finished else None,
        "wheel": wheel.name,
        "wheel_bytes": wheel.stat().st_size,
        "wheel_sha256": provenance["wheel_sha256"],
        "extension": name,
        "extension_bytes": len(so),
        "extension_sha256": provenance["extension_sha256"],
        "cache_cold_built": cold_built,
        **environment,
        "affinity": sorted(os.sched_getaffinity(0)),
        "finished": built,
    }
    _record(args.results, "builds.jsonl", record, environment)
    print(json.dumps(record, sort_keys=True))
    return 0


def _artifact(variant: str, identity: dict[str, Any]) -> tuple[Path, bytes, dict[str, Any]]:
    """The variant's wheel, its extension and its provenance, if it is a build of ``identity``.

    The one way to a wheel for `install` and `bench`: it refuses a wheel
    that `build` did not record, whose bytes changed since, or that was
    built from another commit, source tree, toolchain or host than the
    experiment measures, which a wheel left in the shared target directory
    by an earlier build would be.
    """
    wheel = _wheel(variant)
    rebuild = f"rebuild it with `build {variant} --kind cold --results DIR` first"
    path = wheel.parent / PROVENANCE
    if not path.exists():
        raise SystemExit(f"{variant}: {wheel.name} has no {PROVENANCE}, so what it was built from is unknown; {rebuild}")
    provenance = json.loads(path.read_text())
    if provenance.get("schema") != SCHEMA or provenance.get("variant") != variant:
        raise SystemExit(f"{variant}: {path} does not describe this variant's wheel; {rebuild}")
    if provenance.get("wheel_sha256") != _sha256(wheel.read_bytes()):
        raise SystemExit(f"{variant}: {wheel.name} is not the wheel its {PROVENANCE} recorded; {rebuild}")
    differ = _mismatch(identity, provenance.get("environment", {}))
    if differ:
        raise SystemExit(
            f"{variant}: {wheel.name} was built from another environment than the one measured ("
            + _describe(differ, "measured", "built")
            + f"); {rebuild}"
        )
    _, so = _extension(wheel)
    if _sha256(so) != provenance.get("extension_sha256"):
        raise SystemExit(f"{variant}: the extension in {wheel.name} is not the one its {PROVENANCE} recorded; {rebuild}")
    return wheel, so, provenance


def _install(variant: str, identity: dict[str, Any]) -> dict[str, Any]:
    """Put the variant's verified extension where py-ltseq imports it from; its provenance."""
    _, so, provenance = _artifact(variant, identity)
    for old in PACKAGE.glob("ltseq_core*.so"):
        old.unlink()
    (PACKAGE / "ltseq_core.abi3.so").write_bytes(so)
    return provenance


def _stage(variant: str, identity: dict[str, Any]) -> tuple[Path, dict[str, Any]]:
    """The variant's verified wheel, unpacked where a trial imports it from; that directory and its provenance.

    A directory of its own under TARGETS, emptied first, so that the
    checkout's package, and the extension a `maturin develop` left there,
    is never written by a trial, and no other variant's file is left in it.
    """
    wheel, _, provenance = _artifact(variant, identity)
    package = TARGETS / "bench" / "packages" / variant
    shutil.rmtree(package, ignore_errors=True)
    package.mkdir(parents=True)
    with zipfile.ZipFile(wheel) as z:
        z.extractall(package)
    staged = package / provenance["extension"]
    if _sha256(staged.read_bytes()) != provenance["extension_sha256"]:
        raise SystemExit(f"{variant}: the extension unpacked from {wheel.name} is not the one its {PROVENANCE} recorded")
    return package, provenance


def _imported(report: dict[str, Any], package: Path, provenance: dict[str, Any], what: str) -> None:
    """Refuse a trial whose ltseq_core is not the variant's staged extension."""
    imported = report.get("extension")
    inside = imported is not None and Path(os.path.realpath(imported)).is_relative_to(os.path.realpath(package))
    if not inside or _sha256(Path(imported).read_bytes()) != provenance["extension_sha256"]:
        raise SystemExit(
            f"{what} imported ltseq_core from {imported}, not the variant's extension staged in {package}; nothing recorded"
        )


def install(args: argparse.Namespace) -> int:
    provenance = _install(args.variant, _environment())
    # The distribution's metadata, for the tests that read it, and the
    # package for subprocesses that do not get pytest's path: the same
    # extension as the copy in py-ltseq/ltseq.
    wheel = _wheel(args.variant)
    subprocess.run(["uv", "pip", "install", "--python", sys.executable, "--no-deps", "--reinstall", str(wheel)], check=True)
    print(f"{args.variant}: installed extension {provenance['extension_sha256']}")
    return 0


def bench(args: argparse.Namespace) -> int:
    variants = args.variants or list(VARIANTS)
    unknown = set(variants) - set(VARIANTS)
    if unknown:
        raise SystemExit(f"unknown variants: {sorted(unknown)}")
    environment = _open_run(args.results)
    # Every wheel is checked before the first trial, so a stale one costs no measurement.
    for variant in variants:
        _artifact(variant, environment)
    work = TARGETS / "bench"
    work.mkdir(parents=True, exist_ok=True)
    for trial in range(args.trials):
        shift = trial % len(variants)
        for variant in variants[shift:] + variants[:shift]:
            package, provenance = _stage(variant, environment)
            log = work / f"{variant}-{args.label}-{trial}.log"
            # bench_core.py's own output file, so that a results.json of an
            # earlier run in benchmarks/ is neither read nor overwritten.
            produced = work / f"{variant}-{args.label}-{trial}.json"
            produced.unlink(missing_ok=True)
            report = work / "child.json"
            report.unlink(missing_ok=True)
            bench_core = ROOT / "benchmarks" / "bench_core.py"
            command = [
                sys.executable, __file__, "child", "--package", str(package), "--report", str(report),
                str(bench_core), "--output", str(produced),
            ]
            cpus = sorted(os.sched_getaffinity(0))
            # The engine reads nothing from the environment it is not given.
            measured = _run_measured(command, _controlled_env(), log)
            if measured["returncode"] != 0:
                print(log.read_text()[-4000:], file=sys.stderr)
                raise SystemExit(f"{variant}: bench_core.py failed")
            ran = json.loads(report.read_text())
            # wait4's figure for a child counts the pages it shared with this
            # process before exec; the child's own high-water mark does not.
            measured["peak_process_rss_mib"] = round(ran["vmhwm_kib"] / 1024)
            _imported(ran, package, provenance, f"trial {trial} of {variant}")
            _unchanged(environment, f"trial {trial} of {variant}")
            if sorted(os.sched_getaffinity(0)) != cpus:
                raise SystemExit(f"the CPUs changed during trial {trial} of {variant}; nothing recorded")
            data = json.loads(produced.read_text())
            record = {
                "variant": variant,
                "label": args.label,
                "trial": trial,
                "extension_sha256": provenance["extension_sha256"],
                "artifact": provenance,
                **measured,
                # How the trial ran: the summary pools only trials of one layout.
                "layout": {"affinity": cpus, "engine": data["engine"]},
                "engine": data["engine"],
                "results": {f"{r['name']}@{r['rows']}": r["time_ms"] for r in data["results"]},
                **environment,
                "started": data["timestamp"],
            }
            _record(args.results, "bench.jsonl", record, environment)
            print(f"trial {trial} {variant}: {measured['wall_s']} s, peak {measured['peak_process_rss_mib']} MiB", flush=True)
    return 0


def child(args: argparse.Namespace) -> int:
    """Run a script as __main__ with ltseq imported from ``--package``; report its peak RSS and ltseq_core.

    ltseq is imported before the script runs, so the script's own
    `sys.path` entry for the checkout's package finds it already loaded.
    The report names the file ltseq_core was loaded from (`bench` checks
    it) and the process's peak RSS (VmHWM, KiB).
    """
    import importlib
    import runpy

    sys.path.insert(0, args.package)
    sys.argv = [args.script, *args.script_args]
    try:
        importlib.import_module("ltseq")
        runpy.run_path(args.script, run_name="__main__")
    finally:
        status = Path("/proc/self/status").read_text()
        core = sys.modules.get("ltseq.ltseq_core")
        Path(args.report).write_text(
            json.dumps(
                {
                    "vmhwm_kib": int(re.search(r"^VmHWM:\s+(\d+) kB", status, re.M).group(1)),
                    "extension": getattr(core, "__file__", None),
                }
            )
        )
    return 0


def _load(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def _span(values: list[float], fmt: str = "{:.1f}") -> str:
    if len(values) == 1:
        return fmt.format(values[0])
    return f"{fmt.format(statistics.median(values))} ({fmt.format(min(values))}–{fmt.format(max(values))})"


def _load_run(results: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The build and bench records of one experiment, each checked against its run.json.

    Every record must carry the experiment's identity, and every bench
    record must trace the extension it measured to a build of that same
    identity: through the provenance it carries, or, in the published
    experiment that predates provenance, to one of the experiment's own
    build records of that variant.
    """
    manifest = results / MANIFEST
    if not manifest.exists():
        raise SystemExit(f"{results} has no {MANIFEST}: not the records of one experiment")
    expected = json.loads(manifest.read_text())
    legacy = "schema" not in expected
    if not legacy and expected["schema"] != SCHEMA:
        raise SystemExit(f"{manifest}: schema {expected['schema']!r}, this driver reads {SCHEMA}")
    keys = LEGACY_IDENTITY if legacy else IDENTITY

    def refuse(where: str, why: str) -> None:
        raise SystemExit(f"{where}: {why}; summarize each experiment's directory on its own")

    builds = _load(results / "builds.jsonl")
    bench_runs = _load(results / "bench.jsonl")
    for name, records in (("builds.jsonl", builds), ("bench.jsonl", bench_runs)):
        for line, record in enumerate(records, 1):
            where = f"{results / name}:{line}"
            if "commit" not in record:
                refuse(where, "the record names no commit")
            differ = _mismatch(expected, record, keys, strict=not legacy)
            if differ:
                refuse(where, "a record of another experiment (" + _describe(differ, "in the record", MANIFEST) + ")")
            if not legacy and ("layout" if name == "bench.jsonl" else "affinity") not in record:
                refuse(where, "the record does not say how it ran (no layout)")
            if name == "bench.jsonl" and not legacy:
                artifact = record.get("artifact") or {}
                if artifact.get("extension_sha256") != record.get("extension_sha256"):
                    refuse(where, "the record does not carry the provenance of the extension it measured")
                differ = _mismatch(expected, artifact.get("environment", {}))
                if differ:
                    refuse(
                        where,
                        "it measured an extension built from another environment ("
                        + _describe(differ, "built", MANIFEST)
                        + ")",
                    )
    if legacy:
        built: dict[str, set[str]] = {}
        for record in builds:
            built.setdefault(record["variant"], set()).add(record["extension_sha256"])
        for line, record in enumerate(bench_runs, 1):
            if record.get("extension_sha256") not in built.get(record["variant"], set()):
                refuse(
                    f"{results / 'bench.jsonl'}:{line}",
                    f"it measured a {record['variant']} extension no build record of this experiment produced",
                )
    return builds, bench_runs


def _cpu_set(cpus: Any) -> str:
    """``[1, 3, 4, 5]`` as "4 (1,3-5)"."""
    if not isinstance(cpus, list):
        return "not recorded"
    spans: list[list[int]] = []
    for cpu in sorted(cpus):
        if spans and cpu == spans[-1][1] + 1:
            spans[-1][1] = cpu
        else:
            spans.append([cpu, cpu])
    return f"{len(cpus)} (" + ",".join(str(a) if a == b else f"{a}-{b}" for a, b in spans) + ")"


def _cpu_count(cpus: Any) -> int:
    return len(cpus) if isinstance(cpus, list) else 0


def _layout(record: dict[str, Any]) -> dict[str, Any]:
    """How a build or a trial ran: whatever differs here is never pooled into one median.

    A build's CPUs; a trial's label and everything its record holds under
    `layout` (its CPUs and the engine's partitions and batch size, as
    bench_core.py reported them), so that a field recorded there later
    partitions the summary too. The published trials predate `layout`:
    their engine was recorded, their CPUs were not.
    """
    if "results" not in record:
        return {"affinity": record.get("affinity", _UNRECORDED)}
    layout = record.get("layout") or {"affinity": _UNRECORDED, "engine": record.get("engine", _UNRECORDED)}
    return {"label": record.get("label", _UNRECORDED), **layout}


def _key(record: dict[str, Any]) -> str:
    return json.dumps(_layout(record), sort_keys=True)


def _describe_layout(layout: dict[str, Any]) -> str:
    parts = [f"CPUs {_cpu_set(layout.get('affinity'))}"]
    for name, value in sorted(layout.items()):
        if name == "affinity":
            continue
        if isinstance(value, dict):
            value = ", ".join(f"{k} {v}" for k, v in sorted(value.items()))
        parts.append(f"{name}: {value}")
    return "; ".join(parts)


def summary(args: argparse.Namespace) -> int:
    builds, bench_runs = _load_run(args.results)
    print("| Variant | Kind | CPUs | Runs | Wall (s) | CPU user+sys (s) | Peak process RSS (MiB) | Wheel (bytes) | Extension (bytes) |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    # Largest CPU set first; builds on different sets are different rows.
    layouts = sorted({_key(b) for b in builds}, key=lambda k: (-_cpu_count(json.loads(k)["affinity"]), k))
    for variant in VARIANTS:
        for kind, layout in [(k, n) for k in ("cold", "warm") for n in layouts]:
            rows = [b for b in builds if b["variant"] == variant and b["kind"] == kind and _key(b) == layout]
            if not rows:
                continue
            print(
                f"| {variant} | {kind} | {_cpu_set(json.loads(layout)['affinity'])} | {len(rows)} | {_span([r['wall_s'] for r in rows])} "
                f"| {_span([r['user_s'] + r['system_s'] for r in rows], '{:.0f}')} "
                f"| {_span([r['peak_process_rss_mib'] for r in rows], '{:.0f}')} "
                f"| {sorted({r['wheel_bytes'] for r in rows})} | {sorted({r['extension_bytes'] for r in rows})} |"
            )

    runs = [r for r in bench_runs if args.label is None or r["label"] == args.label]
    # One set of tables per layout, each with its own medians and ratios:
    # trials under different CPUs or engine settings are compared side by
    # side, never pooled.
    for layout in sorted({_key(r) for r in runs}):
        _summarize_trials([r for r in runs if _key(r) == layout], json.loads(layout), args.reference)
    return 0


def _summarize_trials(runs: list[dict[str, Any]], layout: dict[str, Any], reference: str) -> None:
    """The runtime tables of the trials of one layout."""
    names = list(runs[0]["results"])
    variants = [v for v in VARIANTS if any(r["variant"] == v for r in runs)]
    median = {
        v: {n: statistics.median(r["results"][n] for r in runs if r["variant"] == v) for n in names} for v in variants
    }
    compared = reference in median
    print()
    print(f"Trials of one layout: {_describe_layout(layout)}")
    print()
    print("| Variant | Runs | Process wall (s) | Peak RSS (MiB) | Geometric mean of medians vs " + reference + " |")
    print("| --- | --- | --- | --- | --- |")
    for v in variants:
        mine = [r for r in runs if r["variant"] == v]
        ratio = "no trial of the reference in this layout"
        if compared:
            ratios = [median[v][n] / median[reference][n] for n in names if median[reference][n] > 0]
            ratio = f"{statistics.geometric_mean(ratios):.3f}"
        print(
            f"| {v} | {len(mine)} | {_span([r['wall_s'] for r in mine])} "
            f"| {_span([r['peak_process_rss_mib'] for r in mine], '{:.0f}')} "
            f"| {ratio} |"
        )
    print()
    print("| Benchmark | " + " | ".join(f"{v} (ms)" for v in variants) + " |")
    print("| --- |" + " --- |" * len(variants))
    for n in names:
        cells = []
        for v in variants:
            values = [r["results"][n] for r in runs if r["variant"] == v]
            cell = _span(values, "{:.2f}")
            if compared and v != reference and median[reference][n] > 0:
                cell += f" ×{median[v][n] / median[reference][n]:.2f}"
            cells.append(cell)
        print(f"| {n} | " + " | ".join(cells) + " |")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="build one variant's wheel and record the build")
    b.add_argument("variant", choices=list(VARIANTS))
    b.add_argument("--kind", choices=["cold", "warm"], required=True)
    b.add_argument("--results", type=Path, required=True, help="the experiment's records directory")
    i = sub.add_parser("install", help="put a variant's extension where py-ltseq imports it from")
    i.add_argument("variant", choices=list(VARIANTS))
    r = sub.add_parser("bench", help="run bench_core.py per variant, trials interleaved")
    r.add_argument("variants", nargs="*", default=[])
    r.add_argument("--trials", type=int, default=5)
    r.add_argument("--label", default="core")
    r.add_argument("--results", type=Path, required=True, help="the experiment's records directory")
    s = sub.add_parser("summary", help="print Markdown tables of the recorded results")
    s.add_argument("--reference", default="fat-cgu1")
    s.add_argument("--label")
    s.add_argument("--results", type=Path, default=PUBLISHED, help="the experiment's records directory (default: the published one)")
    c = sub.add_parser("child", help=argparse.SUPPRESS)
    c.add_argument("--package", required=True)
    c.add_argument("--report", required=True)
    c.add_argument("script")
    c.add_argument("script_args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    return {"build": build, "install": install, "bench": bench, "summary": summary, "child": child}[args.command](args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
