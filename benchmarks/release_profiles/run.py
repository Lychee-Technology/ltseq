#!/usr/bin/env python3
"""Build and measure the extension under candidate release profiles (#444).

    python benchmarks/release_profiles/run.py build VARIANT --kind cold|warm --results DIR
    python benchmarks/release_profiles/run.py bench --trials N --results DIR [VARIANT ...]
    python benchmarks/release_profiles/run.py install VARIANT
    python benchmarks/release_profiles/run.py summary [--results DIR]

Each variant overrides only `lto` and `codegen-units` of `[profile.release]`,
through cargo's `CARGO_PROFILE_RELEASE_*` variables, so `Cargo.toml` is not
edited and `opt-level`, `strip` and the panic strategy (unwind, #242) stay
as the manifest sets them. A variant builds with the release workflow's
own command (`maturin build --release --features pyo3/abi3-py313 -i
python3.13`, `.github/workflows/release-platform.yml`) on the host, not in
the manylinux container, into a target directory of its own under
`target/release-profiles/`, so its warm builds reuse only its own artifacts.

Each experiment keeps its records in a directory of their own, which
`build` and `bench` must be given with `--results` (the published one is
`benchmarks/release_profiles/results`). Its `run.json` is the identity of
what the experiment measures, `_environment()`: the commit and a SHA-256
of the content of every build and measurement input (`SOURCES`: the Rust
sources, the manifests, the Python package the wheel ships and
`bench_core.py`, tracked or untracked, as the working tree holds them, so
two different uncommitted trees never pass for one), the toolchain (rustc,
maturin), the Python that runs the benchmarks with a digest of its
installed packages, and the host (architecture, CPU model, CPU count and
an app-specific hash of `/etc/machine-id`, so two machines of the same
kind stay apart).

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
links it again, dependencies untouched: the cost of an edit-and-rebuild.

`install` checks a variant's wheel against this checkout and host as
`bench` does, then copies its extension to
`py-ltseq/ltseq/ltseq_core.abi3.so`, where the benchmarks and the test
suite import it from (it removes any other `ltseq_core*.so` there first),
and installs the wheel itself into the running interpreter's environment,
for the tests that read the distribution's metadata. Run the suite with
`PYTHONPATH=py-ltseq`, as `maturin develop`'s path file would set it, so
that the tests' subprocesses import the checkout's package too.

`bench` runs `benchmarks/bench_core.py` once per trial and variant, each in
a fresh process, rotating the variants' order every trial so that drift on
the machine does not favour one of them. It records each run's results,
peak RSS (the process's own `VmHWM`) and load average in `bench.jsonl`.
`bench_core.py` writes each run's results to a file of its own under
`target/release-profiles/bench/`, never to `benchmarks/results.json`, so
a result of an earlier `bench_core.py` run there is left alone.

`summary` prints Markdown tables of the medians and ranges of both files of
one directory (by default the published one).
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
# were bound to the artifacts they measured.
SCHEMA = 2
# What one experiment's records and artifacts must share. Affinity is not
# among them: one experiment may restrict some builds to fewer CPUs, and
# the summary keeps those apart by CPU count.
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
)
TARGETS = ROOT / "target" / "release-profiles"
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
    """``tool --version``, or "not found": a missing tool then differs from any recorded one."""
    try:
        return subprocess.check_output([tool, "--version"], text=True).strip()
    except FileNotFoundError:
        return "not found"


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


def _rustc_flags(log_text: str) -> dict[str, str | None]:
    """The -C lto and -C codegen-units cargo gave rustc for ltseq_core."""
    for line in log_text.splitlines():
        if "Running `" in line and "--crate-name ltseq_core" in line:
            lto = re.search(r"-C lto(?:=(\w+))?", line)
            cgu = re.search(r"-C codegen-units=(\d+)", line)
            return {
                # A bare `-C lto` is fat LTO; no flag at all is no LTO
                # across crates (rustc then decides thin-local LTO itself).
                "lto": (lto.group(1) or "fat") if lto else None,
                "codegen_units": cgu.group(1) if cgu else None,
            }
    raise SystemExit("the build log has no rustc invocation for ltseq_core")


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


def build(args: argparse.Namespace) -> int:
    variant = args.variant
    environment = _open_run(args.results)
    target = TARGETS / variant
    if args.kind == "cold":
        shutil.rmtree(target, ignore_errors=True)
    elif not (target / "release").is_dir():
        raise SystemExit(f"{variant}: no earlier build to rebuild warm; run a cold build first")
    else:
        # A new mtime makes cargo recompile ltseq_core, as an edit would.
        os.utime(ROOT / "src" / "lib.rs")
    # The wheel and its provenance go first, so that a failed build leaves
    # no artifact for `bench` or `install` to mistake for this one.
    out = target / "wheels-out"
    shutil.rmtree(out, ignore_errors=True)
    target.mkdir(parents=True, exist_ok=True)

    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(target)
    env["CARGO_PROFILE_RELEASE_LTO"] = VARIANTS[variant]["lto"]
    env["CARGO_PROFILE_RELEASE_CODEGEN_UNITS"] = VARIANTS[variant]["codegen-units"]
    log = target / f"build-{args.kind}.log"
    measured = _run_measured([*BUILD, "--out", str(out)], env, log)
    if measured["returncode"] != 0:
        print(log.read_text()[-4000:], file=sys.stderr)
        raise SystemExit(f"{variant}: the build failed ({measured['returncode']})")
    try:
        _unchanged(environment, f"{variant}'s build")
    except SystemExit:
        shutil.rmtree(out, ignore_errors=True)
        raise

    text = log.read_text()
    finished = re.search(r"Finished `release` profile .* in (.+)$", text, re.M)
    wheel = _wheel(variant)
    name, so = _extension(wheel)
    built = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    provenance = {
        "schema": SCHEMA,
        "variant": variant,
        "profile": VARIANTS[variant],
        "rustc_flags": _rustc_flags(text),
        "wheel": wheel.name,
        "wheel_sha256": _sha256(wheel.read_bytes()),
        "extension": name,
        "extension_sha256": _sha256(so),
        "built": built,
        "environment": environment,
    }
    (out / PROVENANCE).write_text(json.dumps(provenance, indent=2, sort_keys=True) + "\n")
    record = {
        "variant": variant,
        "kind": args.kind,
        "profile": VARIANTS[variant],
        "rustc_flags": provenance["rustc_flags"],
        **measured,
        "cargo_finished": finished.group(1).strip() if finished else None,
        "wheel": wheel.name,
        "wheel_bytes": wheel.stat().st_size,
        "wheel_sha256": provenance["wheel_sha256"],
        "extension": name,
        "extension_bytes": len(so),
        "extension_sha256": provenance["extension_sha256"],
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
            provenance = _install(variant, environment)
            log = work / f"{variant}-{args.label}-{trial}.log"
            # bench_core.py's own output file, so that a results.json of an
            # earlier run in benchmarks/ is neither read nor overwritten.
            produced = work / f"{variant}-{args.label}-{trial}.json"
            produced.unlink(missing_ok=True)
            peak = work / "peak.txt"
            peak.unlink(missing_ok=True)
            bench_core = ROOT / "benchmarks" / "bench_core.py"
            command = [sys.executable, __file__, "child", "--peak-file", str(peak), str(bench_core), "--output", str(produced)]
            measured = _run_measured(command, dict(os.environ), log)
            # wait4's figure for a child counts the pages it shared with this
            # process before exec; the child's own high-water mark does not.
            measured["peak_process_rss_mib"] = round(int(peak.read_text()) / 1024)
            if measured["returncode"] != 0:
                print(log.read_text()[-4000:], file=sys.stderr)
                raise SystemExit(f"{variant}: bench_core.py failed")
            _unchanged(environment, f"trial {trial} of {variant}")
            data = json.loads(produced.read_text())
            record = {
                "variant": variant,
                "label": args.label,
                "trial": trial,
                "extension_sha256": provenance["extension_sha256"],
                "artifact": provenance,
                **measured,
                "engine": data["engine"],
                "results": {f"{r['name']}@{r['rows']}": r["time_ms"] for r in data["results"]},
                **environment,
                "started": data["timestamp"],
            }
            _record(args.results, "bench.jsonl", record, environment)
            print(f"trial {trial} {variant}: {measured['wall_s']} s, peak {measured['peak_process_rss_mib']} MiB", flush=True)
    return 0


def child(args: argparse.Namespace) -> int:
    """Run a script as __main__, then write its peak RSS (VmHWM, KiB)."""
    import runpy

    sys.argv = [args.script, *args.script_args]
    try:
        runpy.run_path(args.script, run_name="__main__")
    finally:
        status = Path("/proc/self/status").read_text()
        Path(args.peak_file).write_text(re.search(r"^VmHWM:\s+(\d+) kB", status, re.M).group(1))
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


def summary(args: argparse.Namespace) -> int:
    builds, bench_runs = _load_run(args.results)
    print("| Variant | Kind | CPUs | Runs | Wall (s) | CPU user+sys (s) | Peak process RSS (MiB) | Wheel (bytes) | Extension (bytes) |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    cpus = sorted({len(b["affinity"]) for b in builds}, reverse=True)
    for variant in VARIANTS:
        for kind, n in [(k, n) for k in ("cold", "warm") for n in cpus]:
            rows = [b for b in builds if b["variant"] == variant and b["kind"] == kind and len(b["affinity"]) == n]
            if not rows:
                continue
            print(
                f"| {variant} | {kind} | {n} | {len(rows)} | {_span([r['wall_s'] for r in rows])} "
                f"| {_span([r['user_s'] + r['system_s'] for r in rows], '{:.0f}')} "
                f"| {_span([r['peak_process_rss_mib'] for r in rows], '{:.0f}')} "
                f"| {sorted({r['wheel_bytes'] for r in rows})} | {sorted({r['extension_bytes'] for r in rows})} |"
            )

    runs = [r for r in bench_runs if args.label is None or r["label"] == args.label]
    if not runs:
        return 0
    reference = args.reference
    names = list(runs[0]["results"])
    variants = [v for v in VARIANTS if any(r["variant"] == v for r in runs)]
    median = {
        v: {n: statistics.median(r["results"][n] for r in runs if r["variant"] == v) for n in names} for v in variants
    }
    print()
    print("| Variant | Runs | Process wall (s) | Peak RSS (MiB) | Geometric mean of medians vs " + reference + " |")
    print("| --- | --- | --- | --- | --- |")
    for v in variants:
        mine = [r for r in runs if r["variant"] == v]
        ratios = [median[v][n] / median[reference][n] for n in names if median[reference][n] > 0]
        print(
            f"| {v} | {len(mine)} | {_span([r['wall_s'] for r in mine])} "
            f"| {_span([r['peak_process_rss_mib'] for r in mine], '{:.0f}')} "
            f"| {statistics.geometric_mean(ratios):.3f} |"
        )
    print()
    print("| Benchmark | " + " | ".join(f"{v} (ms)" for v in variants) + " |")
    print("| --- |" + " --- |" * len(variants))
    for n in names:
        cells = []
        for v in variants:
            values = [r["results"][n] for r in runs if r["variant"] == v]
            cell = _span(values, "{:.2f}")
            if v != reference and median[reference][n] > 0:
                cell += f" ×{median[v][n] / median[reference][n]:.2f}"
            cells.append(cell)
        print(f"| {n} | " + " | ".join(cells) + " |")
    return 0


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
    c.add_argument("--peak-file", required=True)
    c.add_argument("script")
    c.add_argument("script_args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    return {"build": build, "install": install, "bench": bench, "summary": summary, "child": child}[args.command](args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
