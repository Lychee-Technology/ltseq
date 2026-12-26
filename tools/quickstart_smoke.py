"""Run the README's Quickstart against the installed seqframe (#328).

The release workflow runs this after installing a wheel into a clean
virtual environment, so the code a new user copies first is checked against
the artifact they would install, not against a development build.

It reads the first ``python`` block under "### Basic Usage" in the README's
"## Quick Start" section, copies the bundled ``examples/stock.csv`` into a
temporary directory, and runs the block there. The block must leave a
non-empty pandas DataFrame in ``df`` with the columns it selects.

    python tools/quickstart_smoke.py [README.md]

With ``--requirement`` it prints, instead, the requirement the ``pip
install`` line under "### Installation" names, and imports nothing. The
workflow installs exactly that before it runs the Quickstart, so the
Quickstart is checked with the dependencies a reader is told to install.

    python tools/quickstart_smoke.py --requirement [README.md]
"""

from __future__ import annotations

import re
import shlex
import shutil
import sys
import tempfile
from contextlib import chdir
from pathlib import Path

README = Path(__file__).resolve().parents[1] / "README.md"
COLUMNS = ["date", "close", "price_change", "ma_5"]


def _first_block(readme: str, heading: str, language: str) -> str:
    """The first ``language`` fence under Quick Start → ``heading``."""
    section = re.search(r"^## Quick Start$(.*?)(?=^## )", readme, re.M | re.S)
    if section is None:
        raise SystemExit("README has no '## Quick Start' section")
    sub = re.search(rf"^### {re.escape(heading)}$(.*?)(?=^### |\Z)", section.group(1), re.M | re.S)
    if sub is None:
        raise SystemExit(f"Quick Start has no '### {heading}' subsection")
    block = re.search(rf"^```{language}\n(.*?)^```", sub.group(1), re.M | re.S)
    if block is None:
        raise SystemExit(f"{heading} has no {language} code block")
    return block.group(1)


def quickstart_code(readme: str) -> str:
    """The first ``python`` fence under Quick Start → Basic Usage."""
    return _first_block(readme, "Basic Usage", "python")


def install_requirement(readme: str) -> str:
    """The one requirement the ``pip install`` line under Installation names."""
    commands = [
        shlex.split(line)
        for line in _first_block(readme, "Installation", "bash").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    if len(commands) != 1 or commands[0][:2] != ["pip", "install"] or len(commands[0]) != 3:
        raise SystemExit(f"Installation should hold one `pip install <requirement>` line, not {commands}")
    requirement = commands[0][2]
    if not re.fullmatch(r"seqframe(\[[a-z0-9,-]+\])?", requirement):
        raise SystemExit(f"Installation installs {requirement!r}, not seqframe")
    return requirement


def main(argv: list[str]) -> int:
    args = argv[1:]
    want_requirement = bool(args) and args[0] == "--requirement"
    if want_requirement:
        args = args[1:]
    readme = Path(args[0]) if args else README
    text = readme.read_text(encoding="utf-8")
    if want_requirement:
        print(install_requirement(text))
        return 0
    code = quickstart_code(text)

    import seqframe

    print(f"seqframe {seqframe.__version__} from {seqframe.__file__}")
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copy(readme.parent / "examples" / "stock.csv", tmp)
        with chdir(tmp):
            namespace: dict[str, object] = {"__name__": "__quickstart__"}
            exec(compile(code, "README.md (Quick Start)", "exec"), namespace)

    df = namespace.get("df")
    columns = list(getattr(df, "columns", []))
    if columns != COLUMNS:
        raise SystemExit(f"Quickstart's df has columns {columns}, expected {COLUMNS}")
    if len(df) == 0:  # type: ignore[arg-type]
        raise SystemExit("Quickstart's df is empty")
    print(f"Quickstart ran: {len(df)} rows, columns {columns}")  # type: ignore[arg-type]
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
