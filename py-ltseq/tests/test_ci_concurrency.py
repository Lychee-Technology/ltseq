"""Superseded pull-request runs of ci.yml are cancelled, and nothing else is (#438).

ci.yml's workflow-level `concurrency` block is read from the file and its
two expressions are evaluated here, for each kind of run the workflow
starts, by a small evaluator of the GitHub Actions expression syntax they
use. A model of GitHub's documented concurrency rule then plays sequences of
runs through those groups: which runs it cancels, which it lets finish.
Neither replaces a live run on GitHub (docs/CI_CONCURRENCY.md says what was
and was not observed there); they keep the policy from drifting unnoticed.
"""

from __future__ import annotations

import functools
import itertools
import math
import re
from dataclasses import dataclass, field
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
CI_YML = WORKFLOWS / "ci.yml"
RELEASE_YML = WORKFLOWS / "release.yml"


# --------------------------------------------------------------------------
# Reading the workflow files
# --------------------------------------------------------------------------


def top_level_block(path: Path, key: str) -> dict[str, str]:
    """The `key:` mapping at the top of a workflow file, one level deep, comments dropped."""
    lines = path.read_text().splitlines()
    try:
        start = lines.index(f"{key}:")
    except ValueError:
        return {}
    block: dict[str, str] = {}
    for line in lines[start + 1 :]:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line.startswith(" "):
            break
        if line.startswith("  ") and not line.startswith("   "):
            name, _, value = stripped.partition(":")
            block[name] = value.strip()
    return block


@functools.cache
def workflow_name(path: Path) -> str:
    [name] = re.findall(r"^name: (.+)$", path.read_text(), re.MULTILINE)
    return name.strip()


def concurrency_keys(path: Path) -> list[tuple[int, str]]:
    """Every line that opens a `concurrency` key, at any depth, with its indentation."""
    found = []
    for line in path.read_text().splitlines():
        stripped = line.lstrip()
        if stripped.startswith("#"):
            continue
        if re.match(r"concurrency\s*:", stripped):
            found.append((len(line) - len(stripped), line))
    return found


CONCURRENCY = top_level_block(CI_YML, "concurrency")


# --------------------------------------------------------------------------
# A GitHub Actions expression evaluator, for the operators the block uses
# --------------------------------------------------------------------------
#
# Literals (strings, numbers, true, false, null), property paths, `!`, `==`,
# `!=`, `&&`, `||`, parentheses and `format()`, with GitHub's documented semantics:
# `&&` and `||` return an operand, not a boolean; a missing property is null;
# `==` compares strings ignoring case and coerces operands of different types
# to numbers; false, 0, NaN, '' and null are falsy.

TOKEN = re.compile(r"\s*(?:(\|\||&&|==|!=|!|\(|\)|\.|,)|('(?:[^']|'')*')|(\d+(?:\.\d+)?)|([A-Za-z_][A-Za-z0-9_-]*))")


@functools.cache
def tokenize(source: str) -> tuple[str, ...]:
    tokens, pos = [], 0
    while pos < len(source):
        if source[pos:].strip() == "":
            break
        match = TOKEN.match(source, pos)
        assert match, f"cannot read the expression at {source[pos:]!r}"
        tokens.append(match.group(match.lastindex))
        pos = match.end()
    return tuple(tokens)


def to_number(value) -> float:
    if value is None:
        return 0.0
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        text = value.strip()
        if text == "":
            return 0.0
        try:
            return float(text)
        except ValueError:
            return math.nan
    return math.nan


def equal(a, b) -> bool:
    if isinstance(a, str) and isinstance(b, str):
        return a.casefold() == b.casefold()
    if type(a) is type(b) and not isinstance(a, (int, float)):
        return a == b
    return to_number(a) == to_number(b)


def truthy(value) -> bool:
    if value is None or value is False or value == "":
        return False
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value != 0 and not math.isnan(value)
    return True


def as_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


class Expression:
    def __init__(self, source: str, context: dict):
        self.tokens = tokenize(source)
        self.pos = 0
        self.context = context

    def evaluate(self):
        value = self.disjunction()
        assert self.pos == len(self.tokens), f"unread tokens {self.tokens[self.pos :]}"
        return value

    def peek(self):
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def take(self, expected=None):
        token = self.peek()
        assert token is not None and (expected is None or token == expected), (expected, token)
        self.pos += 1
        return token

    def disjunction(self):
        value = self.conjunction()
        while self.peek() == "||":
            self.take()
            right = self.conjunction()
            value = value if truthy(value) else right
        return value

    def conjunction(self):
        value = self.negation()
        while self.peek() == "&&":
            self.take()
            right = self.negation()
            value = right if truthy(value) else value
        return value

    def negation(self):
        if self.peek() == "!":
            self.take()
            return not truthy(self.negation())
        return self.comparison()

    def comparison(self):
        value = self.primary()
        if self.peek() in ("==", "!="):
            op = self.take()
            right = self.primary()
            same = equal(value, right)
            return same if op == "==" else not same
        return value

    def primary(self):
        token = self.take()
        if token == "(":
            value = self.disjunction()
            self.take(")")
            return value
        if token.startswith("'"):
            return token[1:-1].replace("''", "'")
        if token[0].isdigit():
            return float(token)
        if token in ("true", "false"):
            return token == "true"
        if token == "null":
            return None
        if self.peek() == "(":
            return self.call(token)
        value = self.context.get(token)
        while self.peek() == ".":
            self.take()
            name = self.take()
            value = value.get(name) if isinstance(value, dict) else None
        return value


    def call(self, name: str):
        self.take("(")
        args = [self.disjunction()]
        while self.peek() == ",":
            self.take()
            args.append(self.disjunction())
        self.take(")")
        assert name.casefold() == "format", f"no function {name} in this evaluator"
        return format_string(as_text(args[0]), [as_text(arg) for arg in args[1:]])


def format_string(template: str, args: list[str]) -> str:
    """GitHub's format(): `{N}` is the Nth argument, `{{` and `}}` are literal braces."""

    def replace(match: re.Match) -> str:
        if match.group(0) in ("{{", "}}"):
            return match.group(0)[0]
        return args[int(match.group(1))]

    return re.sub(r"\{\{|\}\}|\{(\d+)\}", replace, template)


def interpolate(template: str, context: dict):
    """A workflow value: a YAML boolean or a lone `${{ }}` keeps its type, anything else becomes text."""
    if template in ("true", "false"):
        return template == "true"
    parts = re.split(r"\$\{\{(.*?)\}\}", template)
    if len(parts) == 3 and parts[0] == "" and parts[2] == "":
        return Expression(parts[1], context).evaluate()
    return "".join(part if i % 2 == 0 else as_text(Expression(part, context).evaluate()) for i, part in enumerate(parts))


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("'a' == 'A'", True),
        ("'1' == 1", True),
        ("null == 0", True),
        ("a.missing.deeper", None),
        ("null || 'x'", "x"),
        ("0 || 'x'", "x"),
        ("'' && 'x'", ""),
        ("'y' && 'x'", "x"),
        ("!'' && (1 != 2)", True),
        ("format('run-{0}', 12)", "run-12"),
        ("format('{{{0}}}-{1}', 'a', null)", "{a}-"),
        ("'1' == '1' && 7 || format('run-{0}', 9)", 7),
        ("'2' == '1' && 7 || format('run-{0}', 9)", "run-9"),
    ],
)
def test_the_evaluator_follows_githubs_semantics(source, expected):
    assert Expression(source, {"a": {}}).evaluate() == expected


# --------------------------------------------------------------------------
# The runs ci.yml starts
# --------------------------------------------------------------------------

_run_ids = iter(range(9_000_000_000, 10_000_000_000))


@dataclass
class Run:
    label: str
    event: str
    pr: int | None = None
    head_ref: str | None = None
    attempt: int = 1
    run_id: int = field(default_factory=lambda: next(_run_ids))

    def context(self, workflow: str = "") -> dict:
        github = {
            "workflow": workflow or workflow_name(CI_YML),
            "event_name": self.event,
            "run_id": str(self.run_id),
            "run_attempt": str(self.attempt),
            "head_ref": self.head_ref or "",
            "ref": f"refs/pull/{self.pr}/merge" if self.pr else "refs/heads/main",
            "event": {},
        }
        if self.pr is not None:
            github["event"]["pull_request"] = {"number": self.pr, "head": {"ref": self.head_ref}}
        return {"github": github}

    def group_under(self, block: dict[str, str]) -> str:
        return interpolate(block["group"], self.context())

    def cancels_under(self, block: dict[str, str]) -> bool:
        return interpolate(block["cancel-in-progress"], self.context())

    @property
    def group(self) -> str:
        return self.group_under(CONCURRENCY)

    @property
    def cancels(self) -> bool:
        return self.cancels_under(CONCURRENCY)

    def rerun(self) -> Run:
        return Run(f"{self.label} re-run", self.event, self.pr, self.head_ref, self.attempt + 1, self.run_id)


def pr(number: int, label: str = "", head_ref: str = "feature") -> Run:
    return Run(label or f"PR {number}", "pull_request", number, head_ref)


def push(label: str = "push to main") -> Run:
    return Run(label, "push")


def test_ci_has_one_workflow_level_concurrency_block():
    assert set(CONCURRENCY) == {"group", "cancel-in-progress"}
    # A job-level group would cancel jobs on its own terms; there is none.
    assert [depth for depth, _ in concurrency_keys(CI_YML)] == [0]


def test_ci_runs_only_on_push_and_pull_request():
    # The cases below cover every event that starts ci.yml; a new trigger
    # (workflow_dispatch, merge_group, schedule) needs a case of its own.
    assert set(top_level_block(CI_YML, "on")) == {"push", "pull_request"}


def test_macos_runs_only_on_version_tags_and_by_hand():
    # Not on pull requests or on pushes to main, where a missing macOS runner
    # failed the required gate. docs/reference/support.toml states this too.
    macos = (WORKFLOWS / "macos.yml").read_text(encoding="utf-8")
    assert '\non:\n  push:\n    tags: ["v*"]\n  workflow_dispatch:\n\n' in macos
    assert "macos-" not in "".join(line for line in CI_YML.read_text(encoding="utf-8").splitlines() if "runs-on:" in line)


def test_the_group_is_scoped_by_workflow_event_and_pull_request_number():
    assert pr(7).group == "CI-pull_request-7"
    assert pr(7, head_ref="other").group == pr(7).group


def test_successive_pushes_to_a_pull_request_share_a_group_and_cancel():
    first, second = pr(7, "first commit"), pr(7, "second commit")
    assert first.group == second.group
    assert first.cancels is True and second.cancels is True


def test_different_pull_requests_never_share_a_group():
    assert pr(7).group != pr(8).group


def test_forks_with_the_same_branch_name_do_not_cancel_each_other():
    # Two forks' pull requests from their own `main`: a group keyed by
    # head_ref would put them together; the pull request number does not.
    assert pr(7, head_ref="main").group != pr(8, head_ref="main").group


def test_each_push_to_main_is_a_group_of_its_own_and_cancels_nothing():
    first, second = push(), push()
    assert first.group != second.group
    assert first.group == f"CI-push-run-{first.run_id}"
    assert first.cancels is False


def test_a_push_never_shares_a_group_with_a_pull_request():
    # Even when a run ID happens to equal a pull request number.
    run = push()
    assert run.group != pr(run.run_id).group


@pytest.mark.parametrize("make", [lambda: pr(7), push], ids=["pull_request", "push"])
def test_a_re_run_is_a_group_of_its_own_and_cancels_nothing(make):
    run = make()
    again = run.rerun()
    assert again.group == f"CI-{run.event}-run-{run.run_id}"
    assert again.cancels is False
    # A later attempt of the same run keeps that group; GitHub runs one
    # attempt of a run at a time, so the group never holds two.
    assert again.rerun().group == again.group
    assert again.rerun().cancels is False


def test_a_re_run_never_shares_a_group_with_a_pull_requests_pushes():
    # Not with its own pull request's later pushes, and not with a pull
    # request whose number equals its run ID: `run-` is never a number.
    head = pr(7, "PR 7 @ b")
    old_rerun = pr(7, "PR 7 @ a").rerun()
    assert old_rerun.group != head.group
    assert old_rerun.group != pr(old_rerun.run_id).group
    assert old_rerun.group != head.rerun().group


def test_no_other_workflow_shares_ci_groups():
    # The group starts with the workflow's name, so it must be unique.
    names = [workflow_name(path) for path in sorted(WORKFLOWS.glob("*.yml"))]
    assert len(names) == len(set(names))
    assert names.count(workflow_name(CI_YML)) == 1


@pytest.mark.parametrize("path", [RELEASE_YML, WORKFLOWS / "release-platform.yml"], ids=lambda p: p.name)
def test_release_runs_are_never_cancelled_or_replaced(path):
    # Tags, publishing, manual runs and the packaging dry runs on pull
    # requests all run to completion; #438 leaves release policy unchanged,
    # and so does the per-platform workflow release.yml calls (#443).
    assert concurrency_keys(path) == []


# --------------------------------------------------------------------------
# GitHub's concurrency rule, played over sequences of runs
# --------------------------------------------------------------------------
#
# As GitHub documents it: in a group at most one run is in progress and one
# pending. A run queued with cancel-in-progress cancels the group's run in
# progress and its pending run, then starts. Otherwise it starts when the
# group is idle; when a run is in progress it waits, cancelling and
# replacing the group's pending run, if any.


class Actions:
    def __init__(self, block: dict[str, str] | None = None):
        self.block = CONCURRENCY if block is None else block
        self.running: dict[str, Run] = {}
        self.pending: dict[str, Run] = {}
        self.cancelled: list[str] = []
        self.finished: list[str] = []

    def queue(self, run: Run) -> None:
        group = run.group_under(self.block)
        if run.cancels_under(self.block):
            for held in (self.running.pop(group, None), self.pending.pop(group, None)):
                if held:
                    self.cancelled.append(held.label)
            self.running[group] = run
        elif group in self.running:
            if group in self.pending:
                self.cancelled.append(self.pending[group].label)
            self.pending[group] = run
        else:
            self.running[group] = run

    def finish(self, label: str) -> None:
        [group] = [g for g, r in self.running.items() if r.label == label]
        self.finished.append(self.running.pop(group).label)
        if group in self.pending:
            self.running[group] = self.pending.pop(group)

    def finish_all(self) -> None:
        while self.running:
            self.finish(next(iter(self.running.values())).label)


def test_obsolete_commits_are_cancelled_and_the_latest_completes():
    actions = Actions()
    for label in ("PR 7 @ a", "PR 7 @ b", "PR 7 @ c"):
        actions.queue(pr(7, label))
    actions.finish_all()
    assert actions.cancelled == ["PR 7 @ a", "PR 7 @ b"]
    assert actions.finished == ["PR 7 @ c"]


def test_main_and_other_pull_requests_are_untouched():
    actions = Actions()
    actions.queue(push("main @ 1"))
    actions.queue(pr(7, "PR 7 @ a"))
    actions.queue(pr(8, "PR 8 @ a", head_ref="main"))
    actions.queue(push("main @ 2"))
    actions.queue(pr(9, "PR 9 @ a", head_ref="main"))
    actions.queue(pr(7, "PR 7 @ b"))
    actions.queue(push("main @ 3"))
    actions.finish_all()
    assert actions.cancelled == ["PR 7 @ a"]
    assert sorted(actions.finished) == sorted(["main @ 1", "main @ 2", "main @ 3", "PR 7 @ b", "PR 8 @ a", "PR 9 @ a"])


def test_re_running_an_old_commit_does_not_cancel_the_head_run():
    actions = Actions()
    old = pr(7, "PR 7 @ a")
    actions.queue(old)
    actions.queue(pr(7, "PR 7 @ b"))
    actions.queue(old.rerun())
    # The re-run runs beside the head's run, neither cancelling nor waiting.
    assert actions.cancelled == ["PR 7 @ a"]
    assert sorted(r.label for r in actions.running.values()) == ["PR 7 @ a re-run", "PR 7 @ b"]
    actions.finish_all()
    assert sorted(actions.finished) == ["PR 7 @ a re-run", "PR 7 @ b"]


def queued_re_runs(actions: Actions) -> None:
    """An old commit's re-run in progress, then a re-run of the head, then another old re-run (R1-F1)."""
    a, b, c = pr(7, "PR 7 @ a"), pr(7, "PR 7 @ b"), pr(7, "PR 7 @ c")
    for run in (a, b, c):
        actions.queue(run)
    actions.finish("PR 7 @ c")
    actions.queue(a.rerun())
    actions.queue(c.rerun())
    actions.queue(b.rerun())
    actions.finish_all()


def test_queued_re_runs_never_replace_a_re_run_of_the_head():
    actions = Actions()
    queued_re_runs(actions)
    assert actions.cancelled == ["PR 7 @ a", "PR 7 @ b"]
    assert sorted(actions.finished) == ["PR 7 @ a re-run", "PR 7 @ b re-run", "PR 7 @ c", "PR 7 @ c re-run"]


def test_the_model_replaces_a_pending_run_in_a_shared_group():
    # The rule the test above guards against: with re-runs kept in the pull
    # request's group and cancel-in-progress off for them (this block's
    # first version), the head's re-run waits as the pending run and the
    # next old re-run cancels and replaces it.
    shared = {
        "group": "${{ github.workflow }}-${{ github.event_name }}-${{ github.event.pull_request.number || github.run_id }}",
        "cancel-in-progress": "${{ github.event_name == 'pull_request' && github.run_attempt == '1' }}",
    }
    actions = Actions(shared)
    queued_re_runs(actions)
    assert actions.cancelled == ["PR 7 @ a", "PR 7 @ b", "PR 7 @ c re-run"]
    assert "PR 7 @ c re-run" not in actions.finished


def test_a_new_push_leaves_a_re_run_to_complete():
    # A re-run is someone's explicit request, so a later push does not
    # cancel it, even when it re-runs a commit the push supersedes.
    actions = Actions()
    old = pr(7, "PR 7 @ a")
    actions.queue(old)
    actions.finish("PR 7 @ a")
    actions.queue(old.rerun())
    actions.queue(pr(7, "PR 7 @ b"))
    actions.finish_all()
    assert actions.cancelled == []
    assert sorted(actions.finished) == ["PR 7 @ a", "PR 7 @ a re-run", "PR 7 @ b"]


def test_a_re_run_of_main_runs_beside_later_pushes():
    actions = Actions()
    first = push("main @ 1")
    actions.queue(first)
    actions.finish("main @ 1")
    actions.queue(push("main @ 2"))
    actions.queue(first.rerun())
    actions.finish_all()
    assert actions.cancelled == []
    assert sorted(actions.finished) == ["main @ 1", "main @ 1 re-run", "main @ 2"]


def play(steps: tuple[str, ...]) -> tuple[Actions, list[Run]]:
    """Queue pushes and re-runs in the given order, finishing the oldest run in progress on "finish"."""
    actions, queued, commits = Actions(), [], {}
    for step in steps:
        if step == "finish":
            if actions.running:
                actions.finish(next(iter(actions.running.values())).label)
            continue
        if step == "re-run":
            # Re-run the latest attempt of the newest run GitHub would allow
            # (one not in progress or pending), and if there is none, skip.
            active = {r.run_id for r in (*actions.running.values(), *actions.pending.values())}
            latest = {r.run_id: r for r in queued}
            idle = [r for r in latest.values() if r.run_id not in active]
            if not idle:
                continue
            run = idle[-1].rerun()
            run.label = f"{idle[-1].label.split(' re-run')[0]} re-run {run.attempt}"
        else:
            commits[step] = commits.get(step, 0) + 1
            label = f"{step} @ {commits[step]}"
            run = push(label) if step == "main" else pr(int(step.split()[1]), label)
        queued.append(run)
        actions.queue(run)
    actions.finish_all()
    return actions, queued


@pytest.mark.parametrize("first", ["PR 7", "main"])
def test_every_sequence_cancels_only_superseded_pull_request_pushes(first):
    # Every sequence of up to six steps over two pull requests, main,
    # re-runs and finishes. Whatever the order, a run is cancelled only when
    # it is a pull request's push and a later push to the same pull request
    # was queued; every other run, every re-run included, completes.
    alphabet = ("PR 7", "PR 8", "main", "re-run", "finish")
    for rest in itertools.product(alphabet, repeat=5):
        actions, queued = play((first, *rest))
        assert len(actions.cancelled) + len(actions.finished) == len(queued)
        for index, run in enumerate(queued):
            superseded = run.event == "pull_request" and run.attempt == 1 and any(
                later.pr == run.pr and later.attempt == 1 for later in queued[index + 1 :]
            )
            if run.label in actions.cancelled:
                assert superseded, (rest, run.label)
            else:
                assert run.label in actions.finished, (rest, run.label)
            if not superseded:
                assert run.label in actions.finished, (rest, run.label)
