"""The change classifier for change-aware CI, tools/ci_changes.py (#442).

A change is `docs-only` only when every path it touches is documentation that
no check reads; anything else, including a path no rule names, an empty
change and a diff git cannot produce, is `full`. ci.yml does not act on the
decision yet (docs/CI_CHANGE_AWARE.md). These tests hold the fail-closed
rules, the rename handling of the diff, and the file audit that checks the
rules against what a test run reads (tools/pytest_file_audit.py).
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
TOOLS = REPO_ROOT / "tools"

spec = importlib.util.spec_from_file_location("ci_changes", TOOLS / "ci_changes.py")
assert spec is not None and spec.loader is not None
changes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(changes)


@pytest.mark.parametrize(
    ("pattern", "path", "expected"),
    [
        ("docs/**/*.md", "docs/a.md", True),
        ("docs/**/*.md", "docs/adr/0001.md", True),
        ("docs/**/*.md", "docs/a.png", False),
        ("docs/**/*.md", "src/docs/a.md", False),
        ("docs/**/*.md", "Docs/a.md", False),
        ("src/**", "src/lib.rs", True),
        ("src/**", "src", True),
        ("src/**", "srcx/lib.rs", False),
        ("README.md", "docs/README.md", False),
        (".github/ISSUE_TEMPLATE/*", ".github/ISSUE_TEMPLATE/bug_report.yml", True),
        (".github/ISSUE_TEMPLATE/*", ".github/ISSUE_TEMPLATE/sub/x.yml", False),
    ],
)
def test_patterns_match_by_segment(pattern, path, expected):
    assert changes.matches(pattern, path) is expected


@pytest.mark.parametrize(
    "paths",
    [
        ["docs/CI_CONCURRENCY.md"],
        ["docs/adr/0001-x.md", "docs/USER_MODEL.cn.md", "CHANGELOG.md"],
        ["CONTRIBUTING.md", "SECURITY.md", "CODE_OF_CONDUCT.md", "AGENTS.md", "CLAUDE.md"],
        [".github/ISSUE_TEMPLATE/bug_report.yml"],
        ["docs/proposals/v0.6/notes.md"],
    ],
)
def test_documentation_no_check_reads_is_docs_only(paths):
    assert changes.decide(paths)[0] == "docs-only"


@pytest.mark.parametrize(
    "path",
    [
        # Documentation a check reads.
        "README.md",
        "LICENSE",
        "docs/proposals/v0.5/contract/overview.md",
        "docs/proposals/v0.5/contract/new-page.md",
        "docs/proposals/v0.5/review/impact-map.md",
        "docs/proposals/v0.5/review/inventory.md",
        "docs/proposals/v0.5/review/trade-offs.md",
        "docs/proposals/v0.5/README.md",
        "docs/reference/api.md",
        "docs/reference/api.toml",
        "docs/reference/limitations.md",
        "docs/api.md",
        "docs/api.cn.md",
        "docs/README.md",
        "docs/archive/pre-v0.5-api.md",
        # Code, configuration, lockfiles, CI.
        "src/lib.rs",
        "py-seqframe/seqframe/core.py",
        "py-seqframe/seqframe/seqframe_core.pyi",
        "py-seqframe/tests/test_x.py",
        "Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
        "pyproject.toml",
        "uv.lock",
        "pyrightconfig.json",
        ".github/workflows/ci.yml",
        ".github/workflows/new.yml",
        "tools/ci_gate.py",
        "tutorials/en/01.ipynb",
        "tutorials/markdown/en/01.md",
        "benchmarks/README.md",
        "examples/country.py",
        "data/sample.csv",
        # Paths no rule names.
        ".gitattributes",
        ".gitignore",
        ".opencode/blog/x.md",
        "docs/diagram.png",
        "Docs/x.md",
        "NEW_TOP_LEVEL.md",
        ".github/CODEOWNERS",
    ],
)
def test_anything_else_runs_everything_even_beside_documentation(path):
    assert changes.decide([path])[0] == "full"
    assert changes.decide(["docs/CI_CONCURRENCY.md", path, "CHANGELOG.md"])[0] == "full"


def test_a_path_no_rule_names_says_so():
    assert changes.classify_path("new/file").reason == changes.UNKNOWN


def test_no_paths_is_full():
    assert changes.decide([])[0] == "full"


# The diff between two commits.


def git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    return subprocess.run(["git", *args], cwd=repo, env=env, capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture
def repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / "src").mkdir()
    (repo / "docs").mkdir()
    (repo / "src" / "lib.rs").write_text("fn main() {}\n" * 20)
    (repo / "docs" / "a.md").write_text("# A\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "base")
    return repo


def commit(repo: Path, message: str) -> str:
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "HEAD")


def test_a_documentation_edit_is_docs_only(repo):
    base = git(repo, "rev-parse", "HEAD")
    (repo / "docs" / "a.md").write_text("# A, edited\n")
    head = commit(repo, "docs")
    paths = changes.changed_paths(base, head, str(repo))
    assert paths == ["docs/a.md"]
    assert changes.decide(paths)[0] == "docs-only"


def test_moving_source_into_docs_counts_the_source_path(repo):
    base = git(repo, "rev-parse", "HEAD")
    git(repo, "mv", "src/lib.rs", "docs/lib.md")
    head = commit(repo, "move")
    paths = changes.changed_paths(base, head, str(repo))
    assert sorted(paths) == ["docs/lib.md", "src/lib.rs"]
    assert changes.decide(paths)[0] == "full"


def test_a_path_with_unusual_characters_is_read_whole(repo):
    base = git(repo, "rev-parse", "HEAD")
    (repo / "docs" / "a \"b\"\tc.md").write_text("x\n")
    head = commit(repo, "odd name")
    assert changes.changed_paths(base, head, str(repo)) == ['docs/a "b"\tc.md']


@pytest.mark.parametrize("base", ["0" * 40, "", "no-such-revision", "1234567890abcdef1234567890abcdef12345678"])
def test_a_diff_git_cannot_produce_is_none(repo, base):
    assert changes.changed_paths(base, "HEAD", str(repo)) is None


def test_the_diff_command_runs_everything_when_git_cannot_tell(repo, capsys, monkeypatch):
    monkeypatch.chdir(repo)
    assert changes.main(["diff", "0" * 40, "HEAD"]) == 0
    out = capsys.readouterr().out
    assert out.splitlines()[-1] == "decision=full"
    assert "git cannot list the paths" in out


def test_history_classifies_each_first_parent_commit(repo, capsys):
    (repo / "docs" / "a.md").write_text("# A, edited\n")
    commit(repo, "a docs change")
    (repo / "src" / "lib.rs").write_text("fn main() { }\n")
    commit(repo, "a source change")
    root = git(repo, "rev-list", "--max-parents=0", "HEAD")
    assert changes.history(f"{root}..HEAD", str(repo)) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("full") and lines[0].endswith("a source change")
    assert lines[1].startswith("docs-only") and lines[1].endswith("a docs change")
    assert lines[2] == "2 commits: 1 docs-only, 1 full"


# The file audit: what a test run reads, against the documentation list.


def test_the_audit_fails_when_a_check_read_documentation_the_rules_say_none_reads(tmp_path, capsys):
    one, two = tmp_path / "gw0.txt", tmp_path / "gw1.txt"
    one.write_text("README.md\nsrc/lib.rs\n")
    two.write_text("docs/proposals/v0.5/contract/overview.md\n\n")
    assert changes.main(["audit", str(one), str(two)]) == 0
    two.write_text("docs/CI_CONCURRENCY.md\n")
    assert changes.main(["audit", str(one), str(two)]) == 1
    assert "a check read docs/CI_CONCURRENCY.md" in capsys.readouterr().err


def test_the_audit_plugin_records_the_tracked_files_a_test_opens(repo, tmp_path):
    (repo / "notes.txt").write_text("untracked\n")
    (repo / "test_reads.py").write_text(
        "import os\n"
        "from pathlib import Path\n"
        "def test_reads():\n"
        "    Path('docs/a.md').read_text()\n"
        "    Path('notes.txt').read_text()\n"
        "    os.close(os.open('src/lib.rs', os.O_RDONLY))\n"
    )
    git(repo, "add", "test_reads.py")
    out = tmp_path / "audit"
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-p", "pytest_file_audit",
         "--rootdir", str(repo), "--file-audit", str(out), "test_reads.py"],
        cwd=repo,
        # Not as an xdist worker, whatever runs this test.
        env={**{k: v for k, v in os.environ.items() if k != "PYTEST_XDIST_WORKER"}, "PYTHONPATH": str(TOOLS)},
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    reports = list(out.glob("*.txt"))
    assert [p.name for p in reports] == ["main.txt"]
    opened = reports[0].read_text().splitlines()
    assert {"docs/a.md", "src/lib.rs"} <= set(opened)
    assert "notes.txt" not in opened
    assert changes.main(["audit", str(reports[0])]) == 1
