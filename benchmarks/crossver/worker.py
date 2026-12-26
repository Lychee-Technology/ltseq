"""One measured process: verify the SeqFrame build, run one adapter, report raw samples.

    <subject env>/bin/python -I .../crossver/worker.py REQUEST.json RESPONSE.json

``-I`` keeps the working directory, the script's directory, ``PYTHONPATH``
and the user's site-packages off ``sys.path``. The harness copies this file
out of the checkout, so nothing the checkout holds can be imported by
accident. Before the package is imported, every file of the installed package
is compared with the wheel the harness resolved; after it, the modules
actually loaded are.
"""

from __future__ import annotations

import contextlib
import gc
import hashlib
import importlib
import importlib.metadata
import importlib.util
import json
import os
import platform
import resource
import sys
import time
import traceback
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any

sys.path.append(str(Path(__file__).resolve().parents[1]))

from crossver.api import PACKAGES, table_class  # noqa: E402  (path set above)

LINUX = sys.platform == "linux"
# The exit status when the harness's own files cannot be written or read, on a
# full disk for one. ``runner.py`` ends the command then: it says nothing about the build.
SCRATCH_FAILED = 74


# --- Identity -----------------------------------------------------------------


def sha256_file(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def package_problems(package: str, files: dict[str, str], site: Path, search_path: Sequence[str]) -> list[str]:
    """Why the ``package`` an import would find is not the wheel's, if it is not.

    ``files`` maps each path of the wheel under ``package`` to its digest and
    ``site`` is the environment's site-packages.
    """
    found = []
    for entry in search_path:
        directory = Path(entry or ".").resolve()
        if directory != site and ((directory / package).exists() or (directory / f"{package}.py").exists()):
            found.append(f"sys.path entry {directory} also holds {package}")
    installed = {
        path.relative_to(site).as_posix()
        for path in (site / package).rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    }
    found += [f"{name} is missing from the environment" for name in sorted(set(files) - installed)]
    found += [f"{name} is not in the wheel" for name in sorted(installed - set(files))]
    found += [
        f"{name} differs from the wheel's"
        for name in sorted(installed & set(files))
        if sha256_file(site / name) != files[name]
    ]
    return found


def loaded_problems(package: str, site: Path, extension: str) -> list[str]:
    """Why the modules loaded are not the verified files, if they are not."""
    found = []
    for name, module in sorted(sys.modules.items()):
        if name == package or name.startswith(f"{package}."):
            origin = getattr(module, "__file__", None)
            if origin is None or not Path(origin).resolve().is_relative_to(site / package):
                found.append(f"{name} was loaded from {origin}")
    core = sys.modules.get(f"{package}.{package}_core")
    if core is None or core.__file__ is None or Path(core.__file__).resolve() != (site / extension).resolve():
        found.append(f"the extension loaded is not {extension}")
    return found


def import_verified(identity: dict[str, Any]) -> tuple[Any, list[str]]:
    """The build's package and what is wrong with it; it is imported only when nothing is so far."""
    import sysconfig

    site = Path(sysconfig.get_paths()["platlib"]).resolve()
    package = identity["extension"].split("/")[0]
    problems = package_problems(package, identity["files"], site, sys.path)
    spec = importlib.util.find_spec(package)
    if spec is None or spec.origin is None or Path(spec.origin).resolve() != site / package / "__init__.py":
        problems.append(f"import {package} resolves to {spec.origin if spec else None}")
    try:
        version = importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        version = None
    if version != identity["version"]:
        problems.append(f"the installed version is {version}, the wheel's {identity['version']}")
    if problems:
        return None, problems
    module = importlib.import_module(package)
    return module, loaded_problems(package, site, identity["extension"])


def interpreter() -> dict[str, Any]:
    """The Python and the packages the measured process runs with."""
    dependencies = {d.metadata["Name"].lower(): d.version for d in importlib.metadata.distributions()}
    for package in PACKAGES:
        dependencies.pop(package, None)
    return {
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "dependencies": dict(sorted(dependencies.items())),
    }


# --- Memory -------------------------------------------------------------------


def status_field(field: str) -> int | None:
    """An integer field of ``/proc/self/status``, in its own unit."""
    if not LINUX:
        return None
    with open("/proc/self/status") as status:
        for line in status:
            if line.startswith(field + ":"):
                return int(line.split()[1])
    return None


def reset_peak() -> bool:
    """Reset the kernel's peak-RSS counter; whether it could."""
    if not LINUX:
        return False
    try:
        with open("/proc/self/clear_refs", "w") as clear_refs:
            clear_refs.write("5")
    except OSError:
        return False
    return True


def peak_rss(was_reset: bool, first: bool) -> int | None:
    """Peak RSS in bytes: the trial's own, or up to the first trial's end without a reset."""
    if was_reset:
        kib = status_field("VmHWM")
        return None if kib is None else kib * 1024
    if not first:
        return None  # The process high-water mark still includes earlier trials.
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw if sys.platform == "darwin" else raw * 1024


def busy_jiffies() -> int | None:
    """CPU time every process of the machine has used, in clock ticks."""
    if not LINUX:
        return None
    with open("/proc/stat") as stat:
        fields = [int(v) for v in stat.readline().split()[1:9]]
    return sum(fields) - fields[3] - fields[4]  # Without idle and iowait.


class ScratchError(Exception):
    """The harness could not write or read a file of its own."""


# --- Trials -------------------------------------------------------------------


def run_once(adapter: Any, state: Any, pa: Any) -> tuple[Any, dict[str, float | None]]:
    """One execution: its result as an Arrow table, and its times in seconds."""
    first = None
    cpu = time.process_time_ns()
    start = time.perf_counter_ns()
    planned = adapter.plan(state)
    planned_at = time.perf_counter_ns()
    if adapter.terminal == "stream":
        reader = pa.RecordBatchReader.from_stream(planned)
        batches = []
        for batch in reader:
            if first is None and batch.num_rows:
                first = time.perf_counter_ns()
            batches.append(batch)
        end = time.perf_counter_ns()
        cpu = time.process_time_ns() - cpu
        result = pa.Table.from_batches(batches, reader.schema)
    else:
        value = planned()
        end = time.perf_counter_ns()
        cpu = time.process_time_ns() - cpu
        # Preserve the answer's type: forcing int64 here truncates fractional counts.
        result = pa.table({"count": [value]})
    return result, {
        "plan_s": (planned_at - start) / 1e9,
        "execute_s": (end - planned_at) / 1e9,
        "wall_s": (end - start) / 1e9,
        "cpu_s": cpu / 1e9,
        "first_output_s": None if first is None else (first - start) / 1e9,
    }


def export_path(prefix: str, index: int) -> str:
    """Where a process leaves the ``index``-th distinct result of its trials."""
    return f"{prefix}.{index}"


@contextlib.contextmanager
def scratch(what: str) -> Iterator[None]:
    """Around the harness's own files only: what fails here is not a failure of the build."""
    try:
        yield
    except OSError as error:
        raise ScratchError(f"{what}: {error}") from error


def write_result(result: Any, path: str, pa: Any) -> None:
    with scratch("a trial's result"), pa.OSFile(path, "wb") as sink, pa.ipc.new_file(sink, result.schema) as writer:
        writer.write_table(result)


def distinct_results(request: dict[str, Any], ordered: bool, pa: Any) -> list[dict[str, Any]]:
    """Digest the trials' files and keep one file for each distinct result."""
    from crossver import content

    results: list[dict[str, Any]] = []
    for index in range(request["trials"]):
        path = Path(export_path(request["export"], index))
        with pa.memory_map(str(path)) as source:
            digest = content.digest(pa.ipc.open_file(source).read_all(), ordered=ordered)
        seen = next((r for r in results if r["sha256"] == digest), None)
        if seen is None:
            # Compact in trial order: every earlier slot is occupied by a
            # distinct result or was freed when a duplicate was removed.
            if index != len(results):
                path.rename(export_path(request["export"], len(results)))
            seen = {"sha256": digest, "trials": []}
            results.append(seen)
        else:
            path.unlink()
        seen["trials"].append(index)
    return results


def measure(package: Any, workload: Any, adapter: Any, request: dict[str, Any]) -> dict[str, Any]:
    """Warm up, run the timed trials and export every distinct result they returned.

    ``results`` says which trials returned which result, by content digest, so
    that the reference judges what each timed trial returned and not a sample.
    """
    import pyarrow as pa

    started = time.perf_counter_ns()
    state = adapter.setup(package, request["dataset"])
    setup_s = (time.perf_counter_ns() - started) / 1e9
    for _ in range(request["warmups"]):
        run_once(adapter, state, pa)

    samples: dict[str, list[Any]] = {}
    was_reset = False
    wall, busy, own = time.perf_counter(), busy_jiffies(), time.process_time()
    for index in range(request["trials"]):
        result = None  # The previous result must not count towards this trial's peak.
        gc.collect()
        was_reset = reset_peak()
        before = status_field("VmRSS")
        result, times = run_once(adapter, state, pa)
        peak = peak_rss(was_reset, index == 0)
        sample = {**times, "peak_rss_bytes": peak, "rss_before_bytes": None if before is None else before * 1024}
        sample["rows"] = result.num_rows
        for name, value in sample.items():
            samples.setdefault(name, []).append(value)
        # Do not sort or combine chunks here: the allocator can retain that
        # memory through the next trial's peak reset.
        write_result(result, export_path(request["export"], index), pa)
    others = None
    if busy is not None and (now := busy_jiffies()) is not None:
        ticks = (now - busy) / os.sysconf("SC_CLK_TCK")
        others = max(ticks - (time.process_time() - own), 0.0) / (time.perf_counter() - wall)

    with scratch("the results of the trials"):
        results = distinct_results(request, workload.ordered, pa)

    return {
        "status": "measured",
        "setup_s": setup_s,
        "samples": samples,
        "results": results,
        "peak_rss_method": "VmHWM reset before each trial" if was_reset else "ru_maxrss after the first trial",
        "threads": status_field("Threads"),
        "other_cpu_cores": others,
    }


def first_use(package: Any) -> None:
    """Run one small query, the same in every process, before any adapter is probed or set up.

    Some probes run a query and some do not, or not in every build. The engine's
    first use would otherwise be in ``setup_s`` and the memory of one build only.
    """
    # What a build cannot do here shows in the workload, with its reason.
    with contextlib.suppress(Exception):
        table_class(package).from_dict({"x": [1, 2]}).filter(lambda r: r.x > 1).count()
    # The query returns while the engine's other threads are still starting. A
    # setup right after it took from 0.7 to 4.6 ms, and 0.7 to 1.0 ms with this wait.
    time.sleep(0.05)


def choose_adapter(package: Any, workload: Any, contract: str | None) -> tuple[Any, str]:
    """The first adapter the build supports, of ``contract`` unless it is ``None``."""
    reasons = []
    table = table_class(package)
    for adapter in workload.adapters:
        if contract is not None and adapter.contract != contract:
            continue  # Before its probe, which must not decide about another contract.
        missing = [name for name in adapter.requires if not hasattr(table, name)]
        if missing:
            reasons.append(f"{adapter.name} needs {', '.join(f'{PACKAGES[package.__name__]}.{name}' for name in missing)}")
        elif adapter.probe is not None and not adapter.probe(package):
            reasons.append(f"{adapter.name}'s probe says the build does not behave as it needs")
        else:
            return adapter, ""
    return None, "; ".join(reasons)


def layout(package: Any, pin: dict[str, int] | None) -> tuple[Any, dict[str, int] | None, str]:
    """A context that pins the engine layout, the layout in effect, and why it cannot be pinned."""
    try:
        testing = importlib.import_module(f"{package.__name__}._testing")
        read: Callable[[], dict[str, int]] = testing.current_engine_config
        pinned = testing.pinned_engine
    except (ImportError, AttributeError):
        return contextlib.nullcontext(), None, f"the build has no {package.__name__}._testing.pinned_engine"
    def recorded(config: dict[str, int]) -> dict[str, int]:
        # Later builds can report settings outside this interface.
        return {k: config[k] for k in ("target_partitions", "batch_size", "default_target_partitions", "default_batch_size")}

    if pin is None:
        return contextlib.nullcontext(), recorded(read()), ""
    with pinned(**pin) as effective:
        effective = recorded(effective)
    if any(effective[name] != value for name, value in pin.items()):
        return contextlib.nullcontext(), effective, f"the engine runs at {effective}, not at {pin}"
    return pinned(**pin), effective, ""


def respond(request: dict[str, Any]) -> dict[str, Any]:
    response: dict[str, Any] = {"interpreter": interpreter()}
    try:
        package, problems = import_verified(request["identity"])
        if problems:
            return {**response, "status": "environment_mismatch", "reason": "; ".join(problems[:5])}
        suite = importlib.import_module(request["suite_module"]).SUITE
        workload = suite.workload(request["workload"])
        first_use(package)
        adapter, reason = choose_adapter(package, workload, request["contract"])
        if adapter is None:
            return {**response, "status": "unsupported", "reason": reason}
        response |= {"adapter": adapter.name, "contract": adapter.contract}
        context, engine, reason = layout(package, request["pin"])
        response["engine"] = engine
        if request["pin"] is not None and reason:
            return {**response, "status": "unsupported", "reason": reason}
        with context:
            return {**response, **measure(package, workload, adapter, request)}
    except ScratchError:
        raise
    except Exception as error:
        return {
            **response,
            "status": "execution_failure",
            "reason": f"{type(error).__name__}: {error}"[:2000],
            "traceback": traceback.format_exc()[-4000:],
        }


def main(argv: Sequence[str]) -> int:
    request = json.loads(Path(argv[0]).read_text())
    if request.get("cpus") and hasattr(os, "sched_setaffinity"):
        os.sched_setaffinity(0, request["cpus"])  # Before any thread pool is sized.
        if os.sched_getaffinity(0) != set(request["cpus"]):
            raise SystemExit("the effective CPU affinity differs from the requested set")
    try:
        response = json.dumps(respond(request))
        with scratch("the response"):
            Path(argv[1]).write_text(response)
    except ScratchError as error:
        print(error, file=sys.stderr)
        return SCRATCH_FAILED
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
