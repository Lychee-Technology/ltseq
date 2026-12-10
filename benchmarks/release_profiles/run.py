#!/usr/bin/env python3
"""Build and measure the extension under candidate release profiles (#444).

    python benchmarks/release_profiles/run.py build VARIANT --kind cold|warm
    python benchmarks/release_profiles/run.py bench --trials N [VARIANT ...]
    python benchmarks/release_profiles/run.py install VARIANT
    python benchmarks/release_profiles/run.py summary

Each variant overrides only `lto` and `codegen-units` of `[profile.release]`,
through cargo's `CARGO_PROFILE_RELEASE_*` variables, so `Cargo.toml` is not
edited and `opt-level`, `strip` and the panic strategy (unwind, #242) stay
as the manifest sets them. A variant builds with the release workflow's
own command (`maturin build --release --features pyo3/abi3-py313 -i
python3.13`, `.github/workflows/release-platform.yml`) on the host, not in
the manylinux container, into a target directory of its own under
`target/release-profiles/`, so its warm builds reuse only its own artifacts.

`build` runs one build and appends a record to `results/builds.jsonl`: wall
time, the CPU time and the peak resident memory of the build's process
tree (from `wait4`, so the peak is the largest single process: rustc or the
linker, not a sum), the `-C lto` and `-C codegen-units` that cargo passed
to rustc for `ltseq_core` (read from the verbose log, so the record shows
the override took effect), and the size of the wheel and of the extension
in it. A cold build deletes the variant's target directory first; a warm
build touches `src/lib.rs` and rebuilds, which recompiles `ltseq_core` and
links it again, dependencies untouched: the cost of an edit-and-rebuild.

`install` copies a variant's extension from its wheel to
`py-ltseq/ltseq/ltseq_core.abi3.so`, where the benchmarks and the test
suite import it from (it removes any other `ltseq_core*.so` there first),
and installs the wheel itself into the running interpreter's environment,
for the tests that read the distribution's metadata. Run the suite with
`PYTHONPATH=py-ltseq`, as `maturin develop`'s path file would set it, so
that the tests' subprocesses import the checkout's package too.

`bench` runs `benchmarks/bench_core.py` once per trial and variant, each in
a fresh process, rotating the variants' order every trial so that drift on
the machine does not favour one of them. It records each run's results,
peak RSS (the process's own `VmHWM`) and load average in
`results/bench.jsonl`.

`summary` prints Markdown tables of the medians and ranges of both files.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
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
RESULTS = HERE / "results"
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


def _commit() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def _dirty() -> bool:
    out = subprocess.check_output(["git", "status", "--porcelain", "--", "src", "Cargo.toml", "Cargo.lock"], cwd=ROOT, text=True)
    return bool(out.strip())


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
    target = TARGETS / variant
    if args.kind == "cold":
        shutil.rmtree(target, ignore_errors=True)
    elif not (target / "release").is_dir():
        raise SystemExit(f"{variant}: no earlier build to rebuild warm; run a cold build first")
    else:
        # A new mtime makes cargo recompile ltseq_core, as an edit would.
        os.utime(ROOT / "src" / "lib.rs")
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

    text = log.read_text()
    finished = re.search(r"Finished `release` profile .* in (.+)$", text, re.M)
    wheel = _wheel(variant)
    name, so = _extension(wheel)
    record = {
        "variant": variant,
        "kind": args.kind,
        "profile": VARIANTS[variant],
        "rustc_flags": _rustc_flags(text),
        **measured,
        "cargo_finished": finished.group(1).strip() if finished else None,
        "wheel": wheel.name,
        "wheel_bytes": wheel.stat().st_size,
        "extension": name,
        "extension_bytes": len(so),
        "extension_sha256": _sha256(so),
        "commit": _commit(),
        "dirty": _dirty(),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
        "cpu_count": os.cpu_count(),
        "affinity": sorted(os.sched_getaffinity(0)),
        "finished": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    _append(RESULTS / "builds.jsonl", record)
    print(json.dumps(record, sort_keys=True))
    return 0


def _install(variant: str) -> str:
    _, so = _extension(_wheel(variant))
    for old in PACKAGE.glob("ltseq_core*.so"):
        old.unlink()
    (PACKAGE / "ltseq_core.abi3.so").write_bytes(so)
    return _sha256(so)


def install(args: argparse.Namespace) -> int:
    sha = _install(args.variant)
    # The distribution's metadata, for the tests that read it, and the
    # package for subprocesses that do not get pytest's path: the same
    # extension as the copy in py-ltseq/ltseq.
    wheel = _wheel(args.variant)
    subprocess.run(["uv", "pip", "install", "--python", sys.executable, "--no-deps", "--reinstall", str(wheel)], check=True)
    print(f"{args.variant}: installed extension {sha}")
    return 0


def bench(args: argparse.Namespace) -> int:
    variants = args.variants or list(VARIANTS)
    unknown = set(variants) - set(VARIANTS)
    if unknown:
        raise SystemExit(f"unknown variants: {sorted(unknown)}")
    work = TARGETS / "bench"
    work.mkdir(parents=True, exist_ok=True)
    produced = ROOT / "benchmarks" / "results.json"
    for trial in range(args.trials):
        shift = trial % len(variants)
        for variant in variants[shift:] + variants[:shift]:
            sha = _install(variant)
            produced.unlink(missing_ok=True)
            log = work / f"{variant}-{args.label}-{trial}.log"
            peak = work / "peak.txt"
            peak.unlink(missing_ok=True)
            command = [sys.executable, __file__, "child", "--peak-file", str(peak), str(ROOT / "benchmarks" / "bench_core.py")]
            measured = _run_measured(command, dict(os.environ), log)
            # wait4's figure for a child counts the pages it shared with this
            # process before exec; the child's own high-water mark does not.
            measured["peak_process_rss_mib"] = round(int(peak.read_text()) / 1024)
            if measured["returncode"] != 0:
                print(log.read_text()[-4000:], file=sys.stderr)
                raise SystemExit(f"{variant}: bench_core.py failed")
            data = json.loads(produced.read_text())
            record = {
                "variant": variant,
                "label": args.label,
                "trial": trial,
                "extension_sha256": sha,
                **measured,
                "engine": data["engine"],
                "results": {f"{r['name']}@{r['rows']}": r["time_ms"] for r in data["results"]},
                "commit": _commit(),
                "started": data["timestamp"],
            }
            _append(RESULTS / "bench.jsonl", record)
            print(f"trial {trial} {variant}: {measured['wall_s']} s, peak {measured['peak_process_rss_mib']} MiB", flush=True)
    produced.unlink(missing_ok=True)
    return 0


def child(args: argparse.Namespace) -> int:
    """Run a script as __main__, then write its peak RSS (VmHWM, KiB)."""
    import runpy

    sys.argv = [args.script]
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


def summary(args: argparse.Namespace) -> int:
    builds = _load(RESULTS / "builds.jsonl")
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

    runs = [r for r in _load(RESULTS / "bench.jsonl") if args.label is None or r["label"] == args.label]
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
    i = sub.add_parser("install", help="put a variant's extension where py-ltseq imports it from")
    i.add_argument("variant", choices=list(VARIANTS))
    r = sub.add_parser("bench", help="run bench_core.py per variant, trials interleaved")
    r.add_argument("variants", nargs="*", default=[])
    r.add_argument("--trials", type=int, default=5)
    r.add_argument("--label", default="core")
    s = sub.add_parser("summary", help="print Markdown tables of the recorded results")
    s.add_argument("--reference", default="fat-cgu1")
    s.add_argument("--label")
    c = sub.add_parser("child", help=argparse.SUPPRESS)
    c.add_argument("--peak-file", required=True)
    c.add_argument("script")
    args = parser.parse_args(argv)
    return {"build": build, "install": install, "bench": bench, "summary": summary, "child": child}[args.command](args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
