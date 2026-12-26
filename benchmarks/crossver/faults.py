"""Wheels broken on purpose, to show that the harness refuses or reports them.

    python benchmarks/crossver/faults.py GOOD.whl OUT_DIR

Each variant is a copy of a good wheel, with a RECORD that matches its files
except where the variant is about that:

- ``behaviour``: a build whose calls go wrong. ``agg`` raises, ``filter`` keeps
  the wrong rows, ``group_ordered`` is gone, and so is ``tail``, which another
  adapter replaces.
- ``dependencies``: a build that needs a pyarrow the locked environment lacks.
- ``record``: a wheel whose package file was edited after it was built.
- ``truncated``: a wheel cut short.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import zipfile
from collections.abc import Callable
from pathlib import Path

BEHAVIOUR = b'''

def _break(table):
    keep = table.filter

    def agg(self, *args, **kwargs):
        raise RuntimeError("broken on purpose")

    table.agg = agg
    table.filter = lambda self, predicate: keep(self, lambda r: r.value > 400)
    for name in ("group_ordered", "tail"):
        for base in table.__mro__:
            if name in vars(base):
                delattr(base, name)


_break(globals().get("SeqFrame") or globals()["LTSeq"])
del _break
'''


def rewrite(good: Path, target: Path, suffix: str, edit: Callable[[bytes], bytes], *, fix_record: bool = True) -> None:
    """Copy ``good`` with the member whose name ends in ``suffix`` edited."""
    with zipfile.ZipFile(good) as source:
        members = {info.filename: source.read(info) for info in source.infolist() if not info.is_dir()}
    member = next(n for n in members if n.endswith(suffix))
    edited = edit(members[member])
    if edited == members[member]:
        raise SystemExit(f"{good.name}: nothing to edit in {member}")
    members[member] = edited
    if fix_record:
        record = next(n for n in members if n.endswith(".dist-info/RECORD"))
        digest = base64.urlsafe_b64encode(hashlib.sha256(edited).digest()).decode().rstrip("=")
        lines = [
            f"{member},sha256={digest},{len(edited)}" if line.startswith(f"{member},") else line
            for line in members[record].decode().splitlines()
        ]
        members[record] = ("\n".join(lines) + "\n").encode()
    with zipfile.ZipFile(target, "x", zipfile.ZIP_DEFLATED) as wheel:
        for filename, data in members.items():
            wheel.writestr(filename, data)


def make(good: Path, out: Path) -> dict[str, Path]:
    """Write every variant under ``out``, where none may exist, and return their paths."""
    paths = {name: out / name / good.name for name in ("behaviour", "dependencies", "record", "truncated")}
    for path in paths.values():
        path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(good) as wheel:
        package = next(n for n in wheel.namelist() if n in ("seqframe/__init__.py", "ltseq/__init__.py"))
    metadata = ".dist-info/METADATA"
    needs = b"\nRequires-Dist: pyarrow>=999\nRequires-Dist:"
    rewrite(good, paths["behaviour"], package, lambda data: data + BEHAVIOUR)
    rewrite(good, paths["dependencies"], metadata, lambda data: data.replace(b"\nRequires-Dist:", needs, 1))
    rewrite(good, paths["record"], package, lambda data: data + b"\n# edited\n", fix_record=False)
    data = good.read_bytes()
    with paths["truncated"].open("xb") as file:
        file.write(data[: len(data) // 2])
    return paths


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("good", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    try:
        variants = make(args.good, args.out)
    except (OSError, ValueError, StopIteration, zipfile.BadZipFile) as error:
        parser.error(str(error) or "missing required wheel member")
    for variant, path in variants.items():
        print(f"{variant}: {path}")
