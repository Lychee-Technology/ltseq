"""What the machine is, recorded with every run. No host name, user or path."""

from __future__ import annotations

import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any

from .subjects import InvalidInput


def check_cpus(cpus: list[int] | None) -> None:
    """Linux may silently intersect a request with the process's cpuset."""
    if cpus is None:
        return
    if not hasattr(os, "sched_setaffinity") or not hasattr(os, "sched_getaffinity"):
        raise InvalidInput("--cpus needs CPU affinity, which this platform lacks")
    if missing := set(cpus) - os.sched_getaffinity(0):
        raise InvalidInput(f"--cpus includes CPUs outside the allowed set: {sorted(missing)}")


def _sysctl(*arguments: str) -> str | None:
    done = subprocess.run(["sysctl", *arguments], capture_output=True, text=True, errors="replace", check=False)
    return done.stdout.strip() if done.returncode == 0 else None


def _darwin_flags() -> list[str] | None:
    """The feature flags macOS states: one list on Intel, a key for each feature on Apple Silicon."""
    if intel := _sysctl("-n", "machdep.cpu.features"):
        return sorted(intel.split())
    keys = (line.partition(":") for line in (_sysctl("hw.optional") or "").splitlines())
    return sorted(key.removeprefix("hw.optional.") for key, _, value in keys if value.strip() == "1") or None


def _cpu() -> tuple[str | None, list[str] | None]:
    """The CPU's model and its feature flags."""
    if sys.platform == "darwin":
        return _sysctl("-n", "machdep.cpu.brand_string") or None, _darwin_flags()
    model = flags = None
    part: dict[str, str] = {}
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        key, _, value = line.partition(":")
        if key.strip() == "model name":
            model = model or value.strip()
        elif key.strip() in ("flags", "Features"):  # x86 and arm64
            flags = flags or sorted(value.split())
        elif key.strip() in ("CPU implementer", "CPU part"):
            part.setdefault(key.strip(), value.strip())
    # arm64 kernels name no model, only its numbers.
    return model or " ".join(f"{k} {v}" for k, v in part.items()) or None, flags


def _operating_system() -> str:
    if sys.platform == "darwin":
        return f"macOS {platform.mac_ver()[0]}"
    try:
        return platform.freedesktop_os_release()["PRETTY_NAME"]
    except OSError:
        return platform.system()


def _first_line(path: str) -> str | None:
    try:
        return Path(path).read_text().split("\n")[0]
    except OSError:
        return None


def describe(cpus: list[int] | None) -> dict[str, Any]:
    """The host, and the CPUs measured processes may use (which sizes every thread pool).

    What the platform does not have is said in words. ``None`` is only for what
    could not be found out, and never counts as equal to another run's.
    """
    model, flags = _cpu()
    affinity = getattr(os, "sched_getaffinity", None)
    # Without affinity a process may use them all.
    allowed = cpus or (sorted(affinity(0)) if affinity else list(range(os.cpu_count() or 0)) or None)
    return {
        "cpu_model": model,
        "cpu_flags": flags,
        "machine": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "usable_cpus": allowed,
        "cpu_governor": _first_line("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor") or "none exposed",
        "memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        "os": _operating_system(),
        "kernel": f"{platform.system()} {platform.release()}",
    }
