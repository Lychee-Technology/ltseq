"""Check that Python imports the extension `maturin develop` built in this job (#435).

Each CI job that runs the Python suite builds the extension once: `uv sync
--locked --no-install-project` installs the locked dependencies without the
project, and `maturin develop --locked` builds the extension in the debug
profile and installs the package as editable. A `uv run` without
`--no-sync`, or a `uv sync` without `--no-install-project`, would install the
project again through maturin's PEP 517 backend, in the release profile,
and replace that extension. This check runs right after the build and again
after the last test step, so it fails when

- `seqframe` is imported from anywhere but the checkout's `py-seqframe/seqframe`,
  such as a copy installed into site-packages;
- the package directory holds more than one `seqframe_core` extension, so which
  one an import loads depends on the interpreter;
- the extension differs, byte for byte, from the library cargo left in
  `target/<profile>/`, that is, it is not the build of that profile, or a
  later build replaced it.

    python tools/check_extension_build.py [--profile debug]

Run it with the project environment's interpreter
(`uv run --no-sync python ...`). `CARGO_TARGET_DIR` is honoured as cargo
honours it. Only the standard library is used besides `seqframe` itself.
"""

from __future__ import annotations

import argparse
import importlib
import importlib.machinery
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "py-seqframe" / "seqframe"
LIBRARY = {"linux": "libseqframe_core.so", "darwin": "libseqframe_core.dylib"}


def same_bytes(a: Path, b: Path) -> bool:
    """Whether the two files hold the same bytes (a debug build is over 1 GB, so no hashing)."""
    if a.stat().st_size != b.stat().st_size:
        return False
    with a.open("rb") as fa, b.open("rb") as fb:
        while chunk := fa.read(1 << 22):
            if chunk != fb.read(len(chunk)):
                return False
    return True


def extensions(package: Path) -> list[Path]:
    """The `seqframe_core` extension modules in the package directory."""
    suffixes = importlib.machinery.EXTENSION_SUFFIXES
    return sorted(p for p in package.glob("seqframe_core.*") if any(p.name.endswith(s) for s in suffixes))


def problems(package: Path, imported: Path, extension: Path, built: Path) -> list[str]:
    """What is wrong with the imported package and its extension, if anything."""
    found = []
    if imported.parent != package:
        found.append(f"seqframe was imported from {imported}, not from {package}")
    if extension.parent != package:
        found.append(f"seqframe.seqframe_core was loaded from {extension}, not from {package}")
    others = [p for p in extensions(package) if p != extension]
    if others:
        found.append(f"{package} holds other seqframe_core extensions: {', '.join(p.name for p in others)}")
    if not built.is_file():
        found.append(f"cargo left no {built}")
    elif not same_bytes(extension, built):
        found.append(f"{extension.name} is not {built}: another build replaced it, or it was built in another profile")
    return found


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--profile", default="debug", help="the cargo profile directory under target/ (default: debug)")
    args = parser.parse_args(argv)

    library = LIBRARY.get(sys.platform)
    if library is None:
        print(f"unsupported platform {sys.platform}", file=sys.stderr)
        return 2
    target = Path(os.environ.get("CARGO_TARGET_DIR") or ROOT / "target")
    if not target.is_absolute():
        target = ROOT / target
    built = target / args.profile / library

    seqframe = importlib.import_module("seqframe")
    core = importlib.import_module("seqframe.seqframe_core")
    if seqframe.__file__ is None or core.__file__ is None:
        print("seqframe or seqframe.seqframe_core has no file: not the checkout's package", file=sys.stderr)
        return 1
    imported = Path(seqframe.__file__).resolve()
    extension = Path(core.__file__).resolve()

    print(f"interpreter: {sys.executable} (Python {sys.version.split()[0]})")
    print(f"seqframe {seqframe.__version__}: {imported}")
    print(f"extension: {extension} ({extension.stat().st_size} bytes)")
    found = problems(PACKAGE, imported, extension, built)
    for problem in found:
        print(f"error: {problem}", file=sys.stderr)
    if found:
        return 1
    print(f"the extension is the {args.profile} build at {built}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
