"""Check that the macOS run skips only what Linux skips alike, or Linux-only tests (#329).

macos.yml runs the whole Python suite on Linux and on macOS, and each run writes a
JUnit XML report. A test may skip on macOS when the Linux run of the same
Python version skipped it with the same reason (a missing optional
dependency skips on both, for the same cause), or when its skip reason
names Linux: the tests of a Linux-only facility, such as `/proc` descriptor
links, POSIX ACLs or an `LD_PRELOAD` shim, say so in their reason. A Linux
skip for another reason explains nothing: the macOS ACL tests skip on Linux
because they are not on macOS, and a skip of theirs on macOS has some other
cause. A skip whose reason names macOS is never accepted on macOS either,
since such a test exists to run there. Any other skip on macOS fails the
check, so no test passes the macOS job by skipping there.

    python tools/check_platform_skips.py LINUX_XML MACOS_XML

A test is named by its JUnit class name and test name. Only the standard
library is used.
"""

from __future__ import annotations

import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

LINUX_ONLY = re.compile(r"\bLinux\b")
MACOS = re.compile(r"\b(macOS|darwin)\b", re.IGNORECASE)


def skipped(report: Path) -> dict[str, str]:
    """The tests the report skipped, each with its skip reason."""
    tests = {}
    for case in ET.parse(report).iter("testcase"):
        skip = case.find("skipped")
        if skip is not None:
            name = f"{case.get('classname', '')}::{case.get('name', '')}"
            tests[name] = skip.get("message", "")
    return tests


def explained(name: str, reason: str, linux: dict[str, str]) -> str | None:
    """Why a macOS skip is accepted: "shared", "linux-only", or None."""
    if MACOS.search(reason):
        return None
    if linux.get(name) == reason:
        return "shared"
    if LINUX_ONLY.search(reason):
        return "linux-only"
    return None


def unexplained(linux: dict[str, str], macos: dict[str, str]) -> dict[str, str]:
    """The macOS skips that neither the same Linux skip nor a Linux-only reason explains."""
    return {name: reason for name, reason in macos.items() if explained(name, reason, linux) is None}


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    linux, macos = (skipped(Path(arg)) for arg in argv)
    kinds = [explained(name, reason, linux) for name, reason in macos.items()]
    print(
        f"macOS skipped {len(macos)} tests: {kinds.count('shared')} also skipped on Linux "
        f"for the same reason, {kinds.count('linux-only')} Linux-only"
    )
    others = unexplained(linux, macos)
    for name, reason in sorted(others.items()):
        line = f"skipped on macOS: {name}: {reason or '(no reason)'}"
        if MACOS.search(reason):
            line += " (a test skipped for want of macOS never runs anywhere)"
        elif name in linux:
            line += f" (Linux skipped it for another reason: {linux[name] or '(no reason)'})"
        print(line, file=sys.stderr)
    if others:
        print(
            f"{len(others)} tests skip on macOS without the same skip on Linux or a reason that "
            "names a Linux-only facility. Fix them, or name the Linux-only facility in the reason.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
