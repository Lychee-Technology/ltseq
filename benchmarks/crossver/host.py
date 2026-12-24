"""What the machine is, recorded with every run. No host name, user or path."""

from __future__ import annotations

import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any


def _sysctl(name: str) -> str | None:
    done = subprocess.run(["sysctl", "-n", name], capture_output=True, text=True, check=False)
    return done.stdout.strip() if done.returncode == 0 else None


def _cpu() -> tuple[str | None, list[str] | None]:
    """The CPU's model and its feature flags."""
    if sys.platform == "darwin":
        flags = _sysctl("machdep.cpu.features") or _sysctl("hw.optional.arm.caps")
        return _sysctl("machdep.cpu.brand_string"), sorted(flags.split()) if flags else None
    model = flags = None
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        key, _, value = line.partition(":")
        if key.strip() == "model name":
            model = model or value.strip()
        elif key.strip() in ("flags", "Features"):  # x86 and arm64
            flags = flags or sorted(value.split())
    return model, flags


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
    """The host, and the CPUs measured processes may use (which sizes every thread pool)."""
    model, flags = _cpu()
    affinity = getattr(os, "sched_getaffinity", None)
    allowed = cpus or (sorted(affinity(0)) if affinity else None)
    return {
        "cpu_model": model,
        "cpu_flags": flags,
        "machine": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "usable_cpus": allowed,
        "cpu_governor": _first_line("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        "os": _operating_system(),
        "kernel": f"{platform.system()} {platform.release()}",
    }
