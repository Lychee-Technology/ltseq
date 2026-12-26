"""Compare a tutorial notebook's printed output with its expected-output blocks.

Code cells are committed without outputs (#308). The output a reader should
see is written by hand in the Markdown cell that follows the code cell, when
that cell opens with ``> **Expected output**`` (``> **预期输出**`` in the
Chinese notebooks)::

    > **Expected output**
    >
    > ```text
    > total rows: 200000
    > ```

``conftest.py`` executes each notebook once and checks every code cell with
the functions here (#319):

- A code cell followed by such a block must print what the block shows. A
  code cell without one must print nothing.
- What a cell printed is its outputs as Jupyter displays them. The kernel
  splits one stream into chunks at flush points, so consecutive chunks of the
  same stream are joined as they are, without separators; a different stream
  or a displayed value starts on a new line. A displayed value counts by its
  ``text/plain`` form.
- Trailing spaces on a line, and blank lines at the start or end of the
  output, are not significant.
- A line whose value legitimately varies between runs (case 12's cursor batch
  sizes) is marked in the block's Markdown cell with an HTML comment naming
  the start of the line, which Jupyter and GitHub do not display::

      <!-- varies: first 3 batch sizes: -->

  A line of the block that starts with that text matches any printed line
  that starts with it. The marker must name a line of its block, so a stale
  one fails the check. Only a comment on a line of its own, outside the block
  quote and any fence, is a marker: the same text inside a fence or within a
  line of prose is content.
- Fences are read by their delimiters, as CommonMark reads them: a fence
  closes only on a line of at least as many of the same backticks or tildes
  and nothing else, so an output line such as ```` ```example ```` is part of
  the expected output.
- Every code cell with source must run, and none may raise: a
  ``skip-execution`` or ``raises-exception`` tag does not excuse a cell.

The functions take plain notebook JSON (dicts) and run without the SeqFrame
extension or a kernel; ``test_notebook_check.py`` tests them.
"""

from __future__ import annotations

import difflib
import re
from dataclasses import dataclass, field

HEADERS = ("> **Expected output**", "> **预期输出**")
VARIES = re.compile(r"<!--\s*varies:((?:(?!-->).)*)-->")
FENCE = re.compile(r" {0,3}(`{3,}|~{3,})(.*)$")
VARIES_MASK = "<varies>"


class NotebookFormatError(Exception):
    """An expected-output block or marker the checker cannot read."""


@dataclass
class Expected:
    """The expected output of one code cell."""

    lines: list[str]
    varies: list[str] = field(default_factory=list)


@dataclass
class Fenced:
    """A fenced block of a Markdown cell: its info string and body."""

    info: str
    lines: list[str] = field(default_factory=list)
    closed: bool = False


@dataclass
class Mismatch:
    """A code cell whose printed output differs from its expected output."""

    cell: int
    source: str
    diff: str

    def __str__(self) -> str:
        return f"cell {self.cell}:\n{self.source}\n{self.diff}"


def _text(value) -> str:
    return "".join(value) if isinstance(value, list) else value


def _unquote(line: str) -> str:
    if line.startswith("> "):
        return line[2:]
    if line.rstrip() == ">":
        return ""
    return line


def normalize(text: str) -> list[str]:
    """Lines of ``text`` without trailing spaces or leading/trailing blank lines."""
    lines = [line.rstrip() for line in text.splitlines()]
    while lines and not lines[0]:
        lines.pop(0)
    while lines and not lines[-1]:
        lines.pop()
    return lines


def is_expected_block(markdown: str) -> bool:
    """Whether a Markdown cell's source is an expected-output block."""
    first = next((line.strip() for line in markdown.splitlines() if line.strip()), "")
    return first in HEADERS


def _fence(line: str) -> tuple[str, str] | None:
    """The delimiter and info string of a fence line, or None.

    A fence is at most three spaces of indentation and a run of at least three
    backticks or tildes, as CommonMark has it; an info string after a backtick
    run may not hold a backtick.
    """
    m = FENCE.match(line)
    if m is None:
        return None
    delimiter, info = m.group(1), m.group(2)
    if delimiter[0] == "`" and "`" in info:
        return None
    return delimiter, info.strip()


def _closes(line: str, opening: str) -> bool:
    """Whether ``line`` closes a fence opened by the delimiter ``opening``."""
    fence = _fence(line)
    return (
        fence is not None
        and fence[0][0] == opening[0]
        and len(fence[0]) >= len(opening)
        and not fence[1]
    )


def _scan(markdown: str) -> tuple[list[Fenced], list[str]]:
    """The fenced blocks of a Markdown cell and the lines outside them.

    A line in a block quote is read without its ``>``. A fence opened inside a
    block quote ends, unclosed, where the quote ends; lines outside a fence
    are those outside any block quote too.
    """
    fences: list[Fenced] = []
    outside: list[str] = []
    opening: tuple[str, bool] | None = None  # delimiter and quoting of the open fence
    for raw in markdown.splitlines():
        quoted = raw.startswith(">")
        line = _unquote(raw)
        if opening is not None and opening[1] and not quoted:
            opening = None  # the quote, and the fence in it, ended unclosed
        if opening is not None:
            if _closes(line, opening[0]):
                fences[-1].closed = True
                opening = None
            else:
                fences[-1].lines.append(line)
            continue
        fence = _fence(line)
        if fence is not None:
            opening = (fence[0], quoted)
            fences.append(Fenced(fence[1]))
        elif not quoted:
            outside.append(raw)
    return fences, outside


def varies_markers(markdown: str) -> list[str]:
    """The ``<!-- varies: ... -->`` markers a Markdown cell declares.

    A marker is an HTML comment standing on a line of its own, outside any
    fence and any block quote. The same text inside a fence or within a line
    of prose (say, in a code span) is content, not a marker.
    """
    _, outside = _scan(markdown)
    found = []
    for line in outside:
        m = VARIES.fullmatch(line.strip())
        if m is not None:
            found.append(m.group(1).strip())
    return found


def parse_expected(markdown: str) -> Expected:
    """The expected output written in an expected-output Markdown cell."""
    fences, _ = _scan(markdown)
    text = next((f for f in fences if f.info.split(maxsplit=1)[:1] == ["text"]), None)
    if text is None:
        raise NotebookFormatError("expected-output block has no ```text fence")
    if not text.closed:
        raise NotebookFormatError("expected-output block's ```text fence is not closed")

    lines = normalize("\n".join(text.lines))
    varies = varies_markers(markdown)
    for prefix in varies:
        if not prefix:
            raise NotebookFormatError("<!-- varies: --> marker names no line")
        if not any(line.startswith(prefix) for line in lines):
            raise NotebookFormatError(
                f"<!-- varies: {prefix} --> names no line of its expected-output block"
            )
    return Expected(lines, varies)


def printed_output(outputs: list[dict]) -> str:
    """A code cell's outputs as Jupyter displays them, as one text."""
    parts: list[str] = []
    previous = None
    for out in outputs:
        kind = out["output_type"]
        stream = out.get("name") if kind == "stream" else None
        if parts and not parts[-1].endswith("\n") and (kind != "stream" or stream != previous):
            parts.append("\n")
        if kind == "stream":
            parts.append(_text(out["text"]))
        elif kind in ("execute_result", "display_data"):
            data = out.get("data", {})
            if "text/plain" in data:
                parts.append(_text(data["text/plain"]) + "\n")
            else:
                parts.append(f"[{kind} without text/plain: {', '.join(sorted(data))}]\n")
        elif kind == "error":
            parts.append(f"[error] {out.get('ename')}: {out.get('evalue')}\n")
        previous = stream
    return "".join(parts)


def _mask(lines: list[str], varies: list[str]) -> list[str]:
    masked = []
    for line in lines:
        prefix = next((p for p in varies if line.startswith(p)), None)
        masked.append(line if prefix is None else prefix + VARIES_MASK)
    return masked


def compare(expected: Expected, outputs: list[dict]) -> str | None:
    """A unified diff from the expected to the printed output, or None if they match."""
    want = _mask(expected.lines, expected.varies)
    got = _mask(normalize(printed_output(outputs)), expected.varies)
    if want == got:
        return None
    return "\n".join(
        difflib.unified_diff(want, got, "expected", "printed", lineterm="", n=max(len(want), len(got)))
    )


def expectations(cells: list[dict]) -> dict[int, Expected]:
    """The expected output of each code cell, by cell index.

    Raises NotebookFormatError for a block that follows no code cell, since
    nothing would be checked against it.
    """
    result: dict[int, Expected] = {}
    for i, cell in enumerate(cells):
        source = _text(cell["source"])
        if cell["cell_type"] == "code":
            nxt = cells[i + 1] if i + 1 < len(cells) else None
            if nxt is not None and nxt["cell_type"] == "markdown" and is_expected_block(_text(nxt["source"])):
                try:
                    result[i] = parse_expected(_text(nxt["source"]))
                except NotebookFormatError as err:
                    raise NotebookFormatError(f"cell {i + 1}: {err}") from None
            else:
                result[i] = Expected([])
        elif cell["cell_type"] == "markdown":
            if is_expected_block(source) and (i == 0 or cells[i - 1]["cell_type"] != "code"):
                raise NotebookFormatError(f"cell {i}: expected-output block follows no code cell")
            if varies_markers(source) and not is_expected_block(source):
                raise NotebookFormatError(f"cell {i}: <!-- varies: --> marker outside an expected-output block")
    return result


def not_run(cells: list[dict]) -> list[int]:
    """The code cells an executed notebook did not run to completion.

    A code cell with any source must have an execution count and no error
    output. nbclient skips a cell tagged ``skip-execution`` and lets one
    tagged ``raises-exception`` raise, so the runner checks the result rather
    than trust the cells' metadata.
    """
    found = []
    for i, cell in enumerate(cells):
        if cell["cell_type"] != "code" or not _text(cell["source"]).strip():
            continue
        if cell.get("execution_count") is None or any(
            out["output_type"] == "error" for out in cell.get("outputs", [])
        ):
            found.append(i)
    return found


def mismatches(cells: list[dict], expected: dict[int, Expected]) -> list[Mismatch]:
    """The executed code cells whose printed output differs from ``expected``."""
    found = []
    for i, want in sorted(expected.items()):
        diff = compare(want, cells[i].get("outputs", []))
        if diff is not None:
            found.append(Mismatch(i, _text(cells[i]["source"]), diff))
    return found
