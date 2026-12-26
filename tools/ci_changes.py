"""Classify a change's paths for change-aware CI, failing closed (#442).

A change could skip part of CI only if every path it touches is documentation
that no check reads. This sorts each path by the first rule of `RULES` it
matches and decides for the whole change:

- `docs-only`: every path is on the documentation list;
- `full`: anything else, including a path no rule names, an empty change and
  a diff git cannot produce. Unknown is always `full`.

`ci.yml` does not act on the decision: no job is skipped on any change, since
every job is a gate the owner approved (docs/CI_CHANGE_AWARE.md has the
design, the audit behind the rules, and the evidence for that no-go). The
tool exists so the rules are code with tests, and so their effect on past
changes can be measured.

    python tools/ci_changes.py classify PATH [PATH ...]
    python tools/ci_changes.py diff BASE HEAD
    python tools/ci_changes.py history REV_RANGE
    python tools/ci_changes.py audit REPORT [REPORT ...]

`diff` lists the paths between two commits with renames split into a
deletion and an addition, so that moving a source file into `docs/` still
counts the source path. `history` classifies each first-parent commit of a
range against its first parent: on `main`, where every pull request is
squash-merged, that is one line per pull request. `audit` reads the files a
test run opened (`tools/pytest_file_audit.py`) and fails if any of them is on
the documentation list, which would mean a check reads a file the rules say
no check reads.

Only the standard library is used.
"""

from __future__ import annotations

import fnmatch
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

DOCS = "docs"
FULL = "full"

# Each rule: a pattern, the class of a path it matches, and why. The first
# matching rule wins, so a documentation file that a check reads is listed
# before the documentation rule it would otherwise match. `*` matches within
# one path segment, `**` any number of segments, and matching is
# case-sensitive, as git's paths are.
RULES: list[tuple[str, str, str]] = [
    # Documentation that a check reads.
    (
        "docs/proposals/v0.5/contract/**",
        FULL,
        "read by py-seqframe/tests/literal_grid/test_contract.py (contract rows)",
    ),
    (
        "docs/proposals/v0.5/review/impact-map.md",
        FULL,
        "read by py-seqframe/tests/literal_grid/test_contract.py (impact-map items)",
    ),
    (
        "README.md",
        FULL,
        "the package's long description; test_release_tools.py and release.yml's Quickstart read it",
    ),
    (
        "docs/proposals/v0.5/**",
        FULL,
        "tools/api_reference.py reads review/inventory.md; test_api_reference.py checks the anchors docs/api.md links to",
    ),
    ("docs/reference/**", FULL, "generated and checked by tools/api_reference.py and test_api_reference.py"),
    ("docs/api.md", FULL, "test_api_reference.py checks its links"),
    ("docs/api.cn.md", FULL, "test_api_reference.py checks its links"),
    ("docs/README.md", FULL, "test_api_reference.py checks its links"),
    ("docs/archive/**", FULL, "test_api_reference.py checks the archives stay byte for byte frozen"),
    ("LICENSE", FULL, "packaged as the distribution's license file"),
    # Documentation that no check reads.
    ("docs/**/*.md", DOCS, "documentation page"),
    ("CHANGELOG.md", DOCS, "documentation page"),
    ("CONTRIBUTING.md", DOCS, "documentation page"),
    ("CODE_OF_CONDUCT.md", DOCS, "documentation page"),
    ("SECURITY.md", DOCS, "documentation page"),
    ("AGENTS.md", DOCS, "agent instructions"),
    ("CLAUDE.md", DOCS, "agent instructions"),
    (".github/ISSUE_TEMPLATE/*", DOCS, "issue forms, read by GitHub's issue page only"),
    # Everything else runs everything; these are named only to say why.
    ("src/**", FULL, "Rust source"),
    ("py-seqframe/**", FULL, "Python package, stubs and tests"),
    ("Cargo.toml", FULL, "build and packaging"),
    ("pyproject.toml", FULL, "build, packaging and test configuration"),
    ("pyrightconfig.json", FULL, "type-check configuration"),
    ("Cargo.lock", FULL, "lockfile"),
    ("rust-toolchain.toml", FULL, "the compiler every build uses"),
    ("uv.lock", FULL, "lockfile"),
    (".github/workflows/**", FULL, "CI workflow"),
    ("tools/**", FULL, "CI and release tools"),
    ("tutorials/**", FULL, "notebooks CI executes, and their checked Markdown"),
    ("benchmarks/**", FULL, "benchmark scripts the suite loads"),
    ("examples/**", FULL, "examples the suite runs"),
    ("data/**", FULL, "data the suite reads"),
]

UNKNOWN = "no rule names this path"
ZERO_SHA = "0" * 40


class Classified(NamedTuple):
    path: str
    kind: str
    reason: str


def matches(pattern: str, path: str) -> bool:
    """Whether a slash-separated path matches a pattern of segments."""

    def match(pat: list[str], parts: list[str]) -> bool:
        if not pat:
            return not parts
        if pat[0] == "**":
            return any(match(pat[1:], parts[i:]) for i in range(len(parts) + 1))
        return bool(parts) and fnmatch.fnmatchcase(parts[0], pat[0]) and match(pat[1:], parts[1:])

    return match(pattern.split("/"), path.split("/"))


def classify_path(path: str) -> Classified:
    for pattern, kind, reason in RULES:
        if matches(pattern, path):
            return Classified(path, kind, reason)
    return Classified(path, FULL, UNKNOWN)


def decide(paths: list[str]) -> tuple[str, list[Classified]]:
    """The change's decision and each path's class. No paths is `full`."""
    classified = [classify_path(path) for path in paths]
    if classified and all(p.kind == DOCS for p in classified):
        return "docs-only", classified
    return FULL, classified


def changed_paths(base: str, head: str, cwd: str | None = None) -> list[str] | None:
    """The paths changed between two commits, renames split; None if git cannot tell."""
    if not base or not head or base == ZERO_SHA or head == ZERO_SHA:
        return None
    try:
        out = subprocess.run(
            ["git", "diff", "-z", "--no-renames", "--name-only", base, head, "--"],
            cwd=cwd,
            capture_output=True,
            check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    return [p for p in out.decode("utf-8", "surrogateescape").split("\0") if p]


def report(decision: str, classified: list[Classified], why: str | None = None) -> None:
    for p in classified:
        print(f"{p.kind:4}  {p.path}  ({p.reason})")
    if why:
        print(f"full: {why}")
    print(f"decision={decision}")


def history(rev_range: str, cwd: str | None = None) -> int:
    log = subprocess.run(
        ["git", "log", "--first-parent", "--format=%H%x09%s", rev_range],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    counts = {"docs-only": 0, FULL: 0}
    for line in log.splitlines():
        sha, _, subject = line.partition("\t")
        paths = changed_paths(f"{sha}^", sha, cwd)
        decision = decide(paths)[0] if paths is not None else FULL
        counts[decision] += 1
        print(f"{decision:9}  {sha[:12]}  {subject}")
    total = sum(counts.values())
    print(f"{total} commits: {counts['docs-only']} docs-only, {counts[FULL]} full")
    return 0


def audit(reports: list[str]) -> int:
    opened = sorted(
        {line.strip() for report in reports for line in Path(report).read_text(encoding="utf-8").splitlines()} - {""}
    )
    read = [p for p in map(classify_path, opened) if p.kind == DOCS]
    print(f"{len(opened)} tracked files opened, {len(read)} of them on the documentation list")
    for p in read:
        print(f"a check read {p.path}, which the rules say no check reads", file=sys.stderr)
    return 1 if read else 0


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in {"classify", "diff", "history", "audit"}:
        print(__doc__, file=sys.stderr)
        return 2
    command, args = argv[0], argv[1:]
    if command == "classify":
        decision, classified = decide(args)
        report(decision, classified, None if args else "no paths given")
        return 0
    if command == "diff" and len(args) == 2:
        paths = changed_paths(*args)
        if paths is None:
            report(FULL, [], f"git cannot list the paths between {args[0]} and {args[1]}")
            return 0
        decision, classified = decide(paths)
        report(decision, classified, None if paths else "the diff lists no paths")
        return 0
    if command == "history" and len(args) == 1:
        return history(args[0])
    if command == "audit" and args:
        return audit(args)
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
