"""Run the README's Quickstart against the installed ltseq (#328).

The release workflow runs this after installing a wheel into a clean
virtual environment, so the code a new user copies first is checked against
the artifact they would install, not against a development build.

It reads the first ``python`` block under "### Basic Usage" in the README's
"## Quick Start" section, writes the ``stock.csv`` the block reads into a
temporary directory, and runs the block there. The block must leave a
non-empty pandas DataFrame in ``df`` with the columns it selects.

    python tools/quickstart_smoke.py [README.md]
"""

from __future__ import annotations

import csv
import datetime
import os
import re
import sys
import tempfile
from pathlib import Path

README = Path(__file__).resolve().parents[1] / "README.md"
COLUMNS = ["date", "close", "price_change", "ma_5"]


def quickstart_code(readme: str) -> str:
    """The first ``python`` fence under Quick Start → Basic Usage."""
    section = re.search(r"^## Quick Start$(.*?)(?=^## )", readme, re.M | re.S)
    if section is None:
        raise SystemExit("README has no '## Quick Start' section")
    usage = re.search(r"^### Basic Usage$(.*)", section.group(1), re.M | re.S)
    if usage is None:
        raise SystemExit("Quick Start has no '### Basic Usage' subsection")
    block = re.search(r"^```python\n(.*?)^```", usage.group(1), re.M | re.S)
    if block is None:
        raise SystemExit("Basic Usage has no python code block")
    return block.group(1)


def write_stock_csv(path: Path) -> None:
    """Thirty trading days whose close rises on some days and falls on others."""
    start = datetime.date(2024, 1, 1)
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "close", "volume"])
        for i in range(30):
            close = 100.0 + i + (3.0 if i % 3 == 0 else -2.0)
            writer.writerow([start + datetime.timedelta(days=i), close, 1000 + 10 * i])


def main(argv: list[str]) -> int:
    readme = Path(argv[1]) if len(argv) > 1 else README
    code = quickstart_code(readme.read_text(encoding="utf-8"))

    import ltseq

    print(f"ltseq {ltseq.__version__} from {ltseq.__file__}")
    cwd = os.getcwd()
    with tempfile.TemporaryDirectory() as tmp:
        write_stock_csv(Path(tmp) / "stock.csv")
        os.chdir(tmp)
        try:
            namespace: dict[str, object] = {"__name__": "__quickstart__"}
            exec(compile(code, "README.md (Quick Start)", "exec"), namespace)
        finally:
            os.chdir(cwd)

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
