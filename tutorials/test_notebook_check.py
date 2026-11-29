"""The expected-output checker (``notebook_check.py``, #319).

These tests feed it notebook JSON by hand, so they need no kernel. The
notebooks themselves are checked by ``conftest.py`` when ``pytest tutorials/``
executes them.
"""

import json
from pathlib import Path

import pytest

from notebook_check import (
    Expected,
    NotebookFormatError,
    compare,
    expectations,
    mismatches,
    not_run,
    parse_expected,
    printed_output,
    varies_markers,
)

HERE = Path(__file__).parent
NOTEBOOKS = sorted(HERE.glob("en/*.ipynb")) + sorted(HERE.glob("cn/*.ipynb"))


def block(*lines, header="> **Expected output**", after=""):
    body = "".join(f"> {line}\n" if line else ">\n" for line in lines)
    return f"{header}\n>\n> ```text\n{body}> ```\n{after}"


def stdout(text):
    return {"output_type": "stream", "name": "stdout", "text": text}


def stderr(text):
    return {"output_type": "stream", "name": "stderr", "text": text}


def result(text):
    return {"output_type": "execute_result", "data": {"text/plain": text}, "metadata": {}, "execution_count": 1}


def code(source, outputs=()):
    return {"cell_type": "code", "source": source, "outputs": list(outputs), "metadata": {}}


def markdown(source):
    return {"cell_type": "markdown", "source": source, "metadata": {}}


def test_matching_output_passes():
    assert compare(parse_expected(block("a = 1", "b = 2")), [stdout("a = 1\nb = 2\n")]) is None


def test_different_output_fails_with_a_diff():
    diff = compare(parse_expected(block("a = 1")), [stdout("a = 2\n")])
    assert diff is not None and "-a = 1" in diff and "+a = 2" in diff


def test_chinese_header_is_a_block():
    assert parse_expected(block("总行数: 3", header="> **预期输出**")).lines == ["总行数: 3"]


def test_stream_chunks_are_joined_before_comparing():
    # show() prints a table and then a blank line; the kernel can split them
    # into chunks anywhere, and stripping each chunk would drop the blank line.
    want = parse_expected(block("row 1", "", "after"))
    assert compare(want, [stdout("row 1\n"), stdout("\n"), stdout("after\n")]) is None
    assert compare(want, [stdout("ro"), stdout("w 1\n\naf"), stdout("ter\n")]) is None
    assert compare(want, [stdout("row 1\n"), stdout("after\n")]) is not None


def test_a_different_stream_or_a_value_starts_a_new_line():
    assert printed_output([stdout("a"), stderr("b")]) == "a\nb"
    assert printed_output([stdout("a"), result("1")]) == "a\n1\n"
    assert printed_output([result("1"), stdout("a\n")]) == "1\na\n"


def test_a_displayed_value_counts_by_its_text():
    assert compare(parse_expected(block("42")), [result("42")]) is None
    out = printed_output([{"output_type": "display_data", "data": {"image/png": "..."}, "metadata": {}}])
    assert "without text/plain" in out


def test_trailing_spaces_and_surrounding_blank_lines_do_not_count():
    want = parse_expected(block("", "a", "", "b", ""))
    assert want.lines == ["a", "", "b"]
    assert compare(want, [stdout("\n\na   \n\nb  \n\n\n")]) is None
    assert compare(want, [stdout("a\nb\n")]) is not None
    assert compare(want, [stdout(" a\n\nb\n")]) is not None


def test_varies_marker_ignores_the_rest_of_the_line():
    want = parse_expected(block("total: 10", "sizes: [1, 2]", after="\n<!-- varies: sizes: -->\n"))
    assert want.varies == ["sizes:"]
    assert compare(want, [stdout("total: 10\nsizes: [7, 9, 4]\n")]) is None
    assert compare(want, [stdout("total: 11\nsizes: [1, 2]\n")]) is not None
    assert compare(want, [stdout("total: 10\n")]) is not None
    assert compare(want, [stdout("total: 10\nsize: [1, 2]\n")]) is not None


def test_varies_marker_must_name_a_line_of_its_block():
    with pytest.raises(NotebookFormatError, match="names no line"):
        parse_expected(block("total: 10", after="\n<!-- varies: sizes: -->\n"))
    with pytest.raises(NotebookFormatError, match="names no line"):
        parse_expected(block("total: 10", after="\n<!-- varies: -->\n"))


def test_varies_marker_outside_a_block_is_refused():
    cells = [code("print(1)", [stdout("1\n")]), markdown(block("1")), markdown("<!-- varies: 1 -->")]
    with pytest.raises(NotebookFormatError, match="outside"):
        expectations(cells)


def test_block_without_a_text_fence_is_refused():
    with pytest.raises(NotebookFormatError, match="fence"):
        parse_expected("> **Expected output**\n>\n> nothing fenced\n")
    with pytest.raises(NotebookFormatError, match="not closed"):
        parse_expected("> **Expected output**\n>\n> ```text\n> 1\n")


def test_an_output_line_starting_with_backticks_does_not_close_the_fence():
    # R1-F1: only a line of backticks alone closes the fence.
    want = parse_expected(block("first", "```example", "last"))
    assert want.lines == ["first", "```example", "last"]
    assert compare(want, [stdout("first\n")]) is not None
    assert compare(want, [stdout("first\n```example\nlast\n")]) is None
    want = parse_expected(block("first", "``` example", "last", header="> **预期输出**"))
    assert compare(want, [stdout("first\n")]) is not None


def test_a_longer_fence_holds_a_line_of_three_backticks():
    want = parse_expected("> **Expected output**\n>\n> ````text\n> a\n> ```\n> b\n> ````\n")
    assert want.lines == ["a", "```", "b"]


def test_a_malformed_closing_fence_leaves_the_block_unclosed():
    with pytest.raises(NotebookFormatError, match="not closed"):
        parse_expected("> **Expected output**\n>\n> ```text\n> 1\n> ```x\n")
    with pytest.raises(NotebookFormatError, match="not closed"):
        parse_expected("> **Expected output**\n>\n> ````text\n> 1\n> ```\n")
    with pytest.raises(NotebookFormatError, match="not closed"):
        parse_expected("> **Expected output**\n>\n> ```text\n> 1\n> ~~~\n")
    # The fence ends with the block quote that holds it.
    with pytest.raises(NotebookFormatError, match="not closed"):
        parse_expected("> **Expected output**\n>\n> ```text\n> 1\n\n```\n")


def test_the_fence_must_be_a_text_fence():
    with pytest.raises(NotebookFormatError, match="no ```text fence"):
        parse_expected("> **Expected output**\n>\n> ```textual\n> 1\n> ```\n")


def test_literal_marker_text_is_not_a_marker():
    # R1-F2: marker text in the fenced output, in a code span or in another
    # fence is content; it cannot change which lines are compared.
    literal = block("count: 123", "<!-- varies: count: -->")
    want = parse_expected(literal)
    assert want.varies == []
    assert compare(want, [stdout("count: 456\n<!-- varies: count: -->\n")]) is not None
    assert compare(want, [stdout("count: 123\n<!-- varies: count: -->\n")]) is None

    prose = block("count: 123", after="\nMark it with `<!-- varies: count: -->`.\n")
    assert parse_expected(prose).varies == []
    assert compare(parse_expected(prose), [stdout("count: 456\n")]) is not None

    fenced = block("count: 123", after="\n```markdown\n<!-- varies: count: -->\n```\n")
    assert parse_expected(fenced).varies == []
    assert compare(parse_expected(fenced), [stdout("count: 456\n")]) is not None

    quoted = block("count: 123") + "> <!-- varies: count: -->\n"
    assert parse_expected(quoted).varies == []


def test_literal_marker_text_outside_a_block_is_not_refused():
    cells = [code("pass"), markdown("Write `<!-- varies: x -->` after the block.\n")]
    assert expectations(cells) == {0: Expected([])}
    assert varies_markers("<!-- varies: x -->\n") == ["x"]


def test_a_cell_that_did_not_run_or_raised_is_reported():
    # R1-F3: what nbclient left in the cells, whatever their tags.
    ran = dict(code("x = 1"), execution_count=1)
    skipped = dict(code("raise ValueError", ()), execution_count=None, metadata={"tags": ["skip-execution"]})
    error = {"output_type": "error", "ename": "ValueError", "evalue": "bad", "traceback": []}
    raised = dict(code("raise ValueError", [error]), execution_count=2, metadata={"tags": ["raises-exception"]})
    blank = dict(code("  \n"), execution_count=None)
    assert not_run([ran, blank, markdown("text")]) == []
    assert not_run([ran, skipped, raised, blank]) == [1, 2]


def test_a_cell_without_a_block_must_print_nothing():
    cells = [code("x = 1"), code("print(2)", [stdout("2\n")]), markdown("## Next step")]
    found = mismatches(cells, expectations(cells))
    assert [m.cell for m in found] == [1]
    assert "+2" in found[0].diff


def test_a_block_after_no_code_cell_is_refused():
    with pytest.raises(NotebookFormatError, match="follows no code cell"):
        expectations([markdown("# Title"), markdown(block("1"))])


def test_an_error_output_is_printed_output():
    error = {"output_type": "error", "ename": "ValueError", "evalue": "bad", "traceback": []}
    assert compare(Expected([]), [error]) is not None


def test_prose_naming_the_header_is_not_a_block():
    cells = [markdown('Each code cell is followed by its "Expected output" block.'), code("pass")]
    assert expectations(cells) == {1: Expected([])}


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_every_notebook_blocks_parse(path):
    cells = json.loads(path.read_text(encoding="utf-8"))["cells"]
    found = expectations(cells)
    assert found, "a tutorial notebook with no code cell"
    assert any(e.lines for e in found.values()), "a tutorial notebook with no expected output"


@pytest.mark.parametrize("name", [p.name for p in sorted(HERE.glob("en/*.ipynb"))])
def test_both_languages_mark_the_same_lines_as_varying(name):
    # The notebooks run the same code in both languages, so a line that
    # varies in one varies in the other.
    def marked(lang):
        cells = json.loads((HERE / lang / name).read_text(encoding="utf-8"))["cells"]
        return {i: len(e.varies) for i, e in expectations(cells).items() if e.varies}

    assert marked("en") == marked("cn")
