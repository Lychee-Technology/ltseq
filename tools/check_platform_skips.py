"""Check that the macOS run skips only what Linux skips, or Linux-only tests (#329).

CI runs the whole Python suite on Linux and on macOS, and each run writes a
JUnit XML report. A test may skip on macOS when it also skipped in the
Linux run of the same Python version (a missing optional dependency skips
on both), or when its skip reason names Linux: the tests of a Linux-only
facility, such as `/proc` descriptor links, POSIX ACLs or an `LD_PRELOAD`
shim, say so in their reason. Any other skip on macOS fails the check, so
no test passes the macOS job by skipping there.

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


def skipped(report: Path) -> dict[str, str]:
    """The tests the report skipped, each with its skip reason."""
    tests = {}
    for case in ET.parse(report).iter("testcase"):
        skip = case.find("skipped")
        if skip is not None:
            name = f"{case.get('classname', '')}::{case.get('name', '')}"
            tests[name] = skip.get("message", "")
    return tests


def unexplained(linux: dict[str, str], macos: dict[str, str]) -> dict[str, str]:
    """The macOS skips that neither Linux shares nor a Linux-only reason explains."""
    return {
        name: reason
        for name, reason in macos.items()
        if name not in linux and not LINUX_ONLY.search(reason)
    }


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    linux, macos = (skipped(Path(arg)) for arg in argv)
    shared = sum(name in linux for name in macos)
    linux_only = sum(name not in linux and bool(LINUX_ONLY.search(r)) for name, r in macos.items())
    print(f"macOS skipped {len(macos)} tests: {shared} also skipped on Linux, {linux_only} Linux-only")
    others = unexplained(linux, macos)
    for name, reason in sorted(others.items()):
        print(f"skipped on macOS only: {name}: {reason or '(no reason)'}", file=sys.stderr)
    if others:
        print(
            f"{len(others)} tests skip on macOS but not on Linux, with a reason that names no "
            "Linux-only facility. Fix them, or name the Linux-only facility in the reason.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
