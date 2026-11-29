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
  one fails the check.

The functions take plain notebook JSON (dicts) and run without the LTSeq
extension or a kernel; ``test_notebook_check.py`` tests them.
"""

from __future__ import annotations

import difflib
import re
from dataclasses import dataclass, field

HEADERS = ("> **Expected output**", "> **预期输出**")
VARIES = re.compile(r"<!--\s*varies:(.*?)-->", re.DOTALL)
VARIES_MASK = "<varies>"


class NotebookFormatError(Exception):
    """An expected-output block or marker the checker cannot read."""


@dataclass
class Expected:
    """The expected output of one code cell."""

    lines: list[str]
    varies: list[str] = field(default_factory=list)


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


def parse_expected(markdown: str) -> Expected:
    """The expected output written in an expected-output Markdown cell."""
    body, inside, closed = [], False, False
    for raw in markdown.splitlines():
        line = _unquote(raw)
        if not inside:
            if line.strip().startswith("```text"):
                inside = True
            continue
        if line.strip().startswith("```"):
            closed = True
            break
        body.append(line)
    if not inside:
        raise NotebookFormatError("expected-output block has no ```text fence")
    if not closed:
        raise NotebookFormatError("expected-output block's ```text fence is not closed")

    lines = normalize("\n".join(body))
    varies = [m.strip() for m in VARIES.findall(markdown)]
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
            if VARIES.search(source) and not is_expected_block(source):
                raise NotebookFormatError(f"cell {i}: <!-- varies: --> marker outside an expected-output block")
    return result


def mismatches(cells: list[dict], expected: dict[int, Expected]) -> list[Mismatch]:
    """The executed code cells whose printed output differs from ``expected``."""
    found = []
    for i, want in sorted(expected.items()):
        diff = compare(want, cells[i].get("outputs", []))
        if diff is not None:
            found.append(Mismatch(i, _text(cells[i]["source"]), diff))
    return found
