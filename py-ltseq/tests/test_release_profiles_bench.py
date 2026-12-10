"""The release-profile measurement driver records what it claims (#444).

`benchmarks/release_profiles/run.py` compares candidate `lto` and
`codegen-units` settings against the release profile `Cargo.toml` ships.
Pinned down here:

- Its reference variant is the shipped profile, so a report that calls it
  "production" is not comparing two candidates after the profile changes.
- A variant overrides only `lto` and `codegen-units`: `opt-level`, `strip`
  and the panic strategy (unwind, #242) come from the manifest.
- The flags it reads back from cargo's verbose log are the ones rustc got
  for `ltseq_core`, not a dependency's, and a bare `-C lto` reads as fat.
"""

from __future__ import annotations

import importlib.util
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def load_driver():
    path = ROOT / "benchmarks" / "release_profiles" / "run.py"
    spec = importlib.util.spec_from_file_location("ltseq_release_profiles", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


driver = load_driver()


def test_reference_variant_is_the_shipped_release_profile():
    release = tomllib.loads((ROOT / "Cargo.toml").read_text())["profile"]["release"]
    reference = driver.VARIANTS["fat-cgu1"]
    assert release["lto"] == reference["lto"]
    assert str(release["codegen-units"]) == reference["codegen-units"]
    # Nothing a variant leaves alone may make the panic strategy abort.
    assert "panic" not in release


def test_variants_override_only_lto_and_codegen_units():
    for name, settings in driver.VARIANTS.items():
        assert set(settings) == {"lto", "codegen-units"}, name
        assert settings["lto"] in {"fat", "thin", "off"}, name


def _log(*lines: str) -> str:
    return "\n".join(lines)


DEPENDENCY = "     Running `/x/rustc --crate-name arrow --edition=2021 -C opt-level=3 -C lto=off -C codegen-units=16`"


@pytest.mark.parametrize(
    "flags, expected",
    [
        ("-C lto -C codegen-units=1", {"lto": "fat", "codegen_units": "1"}),
        ("-C lto=thin -C codegen-units=1", {"lto": "thin", "codegen_units": "1"}),
        ("-C lto=off -C codegen-units=16", {"lto": "off", "codegen_units": "16"}),
        ("-C codegen-units=16", {"lto": None, "codegen_units": "16"}),
    ],
    ids=["bare-lto-is-fat", "thin", "off", "no-flag"],
)
def test_flags_are_read_from_the_ltseq_core_invocation(flags, expected):
    log = _log(
        DEPENDENCY,
        f"     Running `/x/rustc --crate-name ltseq_core --edition=2021 src/lib.rs -C opt-level=3 {flags} -C strip=symbols`",
    )
    assert driver._rustc_flags(log) == expected


def test_a_log_without_ltseq_core_is_refused():
    with pytest.raises(SystemExit):
        driver._rustc_flags(_log(DEPENDENCY))
