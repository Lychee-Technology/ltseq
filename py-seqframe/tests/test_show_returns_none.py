"""``SeqFrame.show()`` prints the table and returns ``None`` (contract §7.9, #313).

It used to return the table, so a Jupyter cell ending in ``t.show()`` printed
the table and then rendered the returned table a second time through
``_repr_html_``.
"""

import json
import sys

import pytest

from seqframe import SeqFrame


def test_show_prints_and_returns_none(capsys):
    t = SeqFrame.from_dict({"id": [1, 2, 3], "v": ["a", "b", "c"]})
    assert t.show() is None
    rows = [line for line in capsys.readouterr().out.splitlines() if line.startswith("|")]
    # Header plus three rows.
    assert len(rows) == 4
    assert "id" in rows[0] and "v" in rows[0]


def test_show_n_returns_none(capsys):
    t = SeqFrame.from_dict({"id": list(range(20))})
    assert t.show(3) is None
    rows = [line for line in capsys.readouterr().out.splitlines() if line.startswith("|")]
    # Header plus three rows.
    assert len(rows) == 4


def test_notebook_cell_ending_in_show_displays_the_table_once(tmp_path):
    nbformat = pytest.importorskip("nbformat")
    nbclient = pytest.importorskip("nbclient")
    pytest.importorskip("ipykernel")
    from jupyter_client.kernelspec import KernelSpecManager
    from jupyter_client.manager import KernelManager

    nb = nbformat.v4.new_notebook()
    nb.cells.append(
        nbformat.v4.new_code_cell(
            "from seqframe import SeqFrame\n"
            't = SeqFrame.from_dict({"id": [1, 2, 3], "v": ["a", "b", "c"]})\n'
            "t.show()"
        )
    )
    # Run the kernel on the interpreter running pytest, so it imports the
    # seqframe under test whatever `python3` kernelspec happens to be installed.
    # Only the private kernel directory is searched, and the native kernel
    # fallback is off, so no ambient kernelspec can take its place.
    spec_dir = tmp_path / "kernels" / "seqframe-test"
    spec_dir.mkdir(parents=True)
    (spec_dir / "kernel.json").write_text(
        json.dumps(
            {
                "argv": [sys.executable, "-m", "ipykernel_launcher", "-f", "{connection_file}"],
                "display_name": "seqframe test",
                "language": "python",
            }
        )
    )
    ksm = KernelSpecManager(kernel_dirs=[str(tmp_path / "kernels")], ensure_native_kernel=False)
    km = KernelManager(kernel_name="seqframe-test", kernel_spec_manager=ksm)
    assert km.kernel_spec.argv[0] == sys.executable
    nbclient.NotebookClient(nb, timeout=120, km=km).execute()

    outputs = nb.cells[0].outputs
    assert [o.output_type for o in outputs] == ["stream"], outputs
    assert outputs[0].name == "stdout"
    text = outputs[0].text
    assert sum(1 for line in text.splitlines() if line.startswith("|")) == 4  # header + 3 rows


@pytest.mark.parametrize("n", [2**63 - 1, 2**63, 2**64 - 1])
@pytest.mark.parametrize("ordered", [False, True], ids=["unordered", "sorted"])
def test_a_limit_beyond_int64_prints_every_row(capsys, n, ordered):
    # show() limits the plan to n rows (#155), and DataFusion plans that
    # limit as a signed 64-bit literal: n above i64::MAX must print the
    # whole table, as it did before the limit, not fail to plan.
    t = SeqFrame.from_dict({"a": [2, 1]})
    if ordered:
        t = t.sort("a")
    assert t.show(n) is None
    rows = [line for line in capsys.readouterr().out.splitlines() if line.startswith("|")]
    assert [r.strip("| ").strip() for r in rows] == (
        ["a", "1", "2"] if ordered else ["a", "2", "1"]
    )
