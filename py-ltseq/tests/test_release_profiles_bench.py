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
- `bench` has `bench_core.py` write each run to a file of its own, so a
  `benchmarks/results.json` of an earlier run survives it, failed or not.
- Each experiment's records live in a directory of their own with the
  environment they measure: a rerun from another commit, toolchain or
  machine is refused before it measures, and `summary` refuses records that
  do not match, so two experiments are never pooled into one median.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def load_script(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


driver = load_script("ltseq_release_profiles", ROOT / "benchmarks" / "release_profiles" / "run.py")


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


# --- isolation of the bench output and of experiments ---------------------

ENVIRONMENT = {
    "commit": "a" * 40,
    "dirty": False,
    "rustc": "rustc 1.0.0",
    "machine": "x86_64",
    "cpu_count": 8,
}


def _arg(command: list[str], flag: str) -> str:
    return command[command.index(flag) + 1]


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    """The driver pointed at a scratch checkout; bench_core.py and installs faked.

    The fake bench_core.py writes its results where `--output` names, or to
    `benchmarks/results.json` as the script does without the option.
    """
    root = tmp_path / "root"
    (root / "benchmarks").mkdir(parents=True)
    earlier = root / "benchmarks" / "results.json"
    earlier.write_text('{"an": "earlier bench_core.py run"}')
    state = {"environment": dict(ENVIRONMENT), "runs": 0, "fail": False}

    def run_measured(command, env, log, cwd=None):
        state["runs"] += 1
        assert command[2] == "child"
        script_args = command[command.index(str(root / "benchmarks" / "bench_core.py")) + 1 :]
        output = Path(_arg(script_args, "--output")) if "--output" in script_args else earlier
        output.write_text(
            json.dumps(
                {
                    "engine": {"target_partitions": 8},
                    "results": [{"name": "filter", "rows": 10, "time_ms": 1.5}],
                    "timestamp": "2026-12-10 00:00:00",
                }
            )
        )
        Path(_arg(command, "--peak-file")).write_text("2048")
        log.write_text("ran\n")
        return {"returncode": 1 if state["fail"] else 0, "wall_s": 1.0, "user_s": 1.0, "system_s": 0.0}

    monkeypatch.setattr(driver, "ROOT", root)
    monkeypatch.setattr(driver, "TARGETS", tmp_path / "targets")
    monkeypatch.setattr(driver, "_install", lambda variant: f"sha-{variant}")
    monkeypatch.setattr(driver, "_environment", lambda: dict(state["environment"]))
    monkeypatch.setattr(driver, "_run_measured", run_measured)
    state["root"] = root
    state["earlier"] = earlier
    state["results"] = tmp_path / "experiment"
    return state


def _bench(sandbox, trials: int = 2, *variants: str) -> int:
    return driver.main(["bench", "--trials", str(trials), "--results", str(sandbox["results"]), *variants])


def test_bench_leaves_an_earlier_results_json_alone(sandbox):
    before = sandbox["earlier"].read_text()
    assert _bench(sandbox, 2, "fat-cgu1", "thin-cgu1") == 0
    assert sandbox["earlier"].read_text() == before
    records = driver._load(sandbox["results"] / "bench.jsonl")
    assert [(r["trial"], r["variant"]) for r in records] == [
        (0, "fat-cgu1"),
        (0, "thin-cgu1"),
        (1, "thin-cgu1"),
        (1, "fat-cgu1"),
    ]
    assert all(r["results"] == {"filter@10": 1.5} for r in records)


def test_a_failed_bench_leaves_an_earlier_results_json_alone(sandbox):
    before = sandbox["earlier"].read_text()
    sandbox["fail"] = True
    with pytest.raises(SystemExit):
        _bench(sandbox, 1, "fat-cgu1")
    assert sandbox["earlier"].read_text() == before


def test_bench_core_writes_where_output_names(tmp_path):
    bench_core = load_script("ltseq_release_profiles_bench_core", ROOT / "benchmarks" / "bench_core.py")
    assert bench_core.parse_args([]).output == ROOT / "benchmarks" / "results.json"
    assert bench_core.parse_args(["--output", str(tmp_path / "r.json")]).output == tmp_path / "r.json"


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="the child reads /proc/self/status (Linux)")
def test_the_child_passes_the_script_its_arguments(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "argv", list(sys.argv))
    seen = tmp_path / "argv.json"
    script = tmp_path / "script.py"
    script.write_text(f"import json, sys\nopen({str(seen)!r}, 'w').write(json.dumps(sys.argv[1:]))\n")
    peak = tmp_path / "peak.txt"
    assert driver.main(["child", "--peak-file", str(peak), str(script), "--output", "x.json"]) == 0
    assert json.loads(seen.read_text()) == ["--output", "x.json"]
    assert int(peak.read_text()) > 0


@pytest.mark.parametrize("command", [["bench"], ["build", "fat-cgu1", "--kind", "cold"]], ids=["bench", "build"])
def test_measuring_needs_an_explicit_results_directory(command):
    with pytest.raises(SystemExit):
        driver.main(command)


def test_a_rerun_of_the_same_environment_continues_its_experiment(sandbox):
    _bench(sandbox, 1, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    assert len(driver._load(sandbox["results"] / "bench.jsonl")) == 2
    manifest = json.loads((sandbox["results"] / driver.MANIFEST).read_text())
    assert manifest == ENVIRONMENT


@pytest.mark.parametrize(
    "change",
    [{"commit": "b" * 40}, {"dirty": True}, {"rustc": "rustc 2.0.0"}, {"machine": "aarch64"}, {"cpu_count": 4}],
    ids=["commit", "dirty", "rustc", "machine", "cpu-count"],
)
def test_a_rerun_from_another_environment_is_refused_before_it_measures(sandbox, change):
    _bench(sandbox, 1, "fat-cgu1")
    recorded = (sandbox["results"] / "bench.jsonl").read_text()
    runs = sandbox["runs"]
    sandbox["environment"].update(change)
    with pytest.raises(SystemExit, match="another experiment"):
        _bench(sandbox, 1, "fat-cgu1")
    assert sandbox["runs"] == runs
    assert (sandbox["results"] / "bench.jsonl").read_text() == recorded


def test_a_build_from_another_environment_is_refused_before_it_deletes_anything(sandbox):
    _bench(sandbox, 1, "fat-cgu1")
    target = driver.TARGETS / "fat-cgu1"
    target.mkdir(parents=True)
    (target / "kept").write_text("")
    sandbox["environment"]["commit"] = "b" * 40
    with pytest.raises(SystemExit, match="another experiment"):
        driver.main(["build", "fat-cgu1", "--kind", "cold", "--results", str(sandbox["results"])])
    assert (target / "kept").exists()


def test_records_without_a_manifest_are_not_extended(sandbox):
    sandbox["results"].mkdir()
    (sandbox["results"] / "bench.jsonl").write_text('{"commit": "x"}\n')
    with pytest.raises(SystemExit, match="no run.json"):
        _bench(sandbox, 1, "fat-cgu1")


def test_summary_refuses_records_of_another_experiment(sandbox, capsys):
    _bench(sandbox, 1, "fat-cgu1", "thin-cgu1")
    assert driver.main(["summary", "--results", str(sandbox["results"])]) == 0
    capsys.readouterr()
    # Another commit's records appended by hand (or by the driver before #444's fix).
    with (sandbox["results"] / "bench.jsonl").open("a") as f:
        f.write(json.dumps({**json.loads((sandbox["results"] / "bench.jsonl").read_text().splitlines()[0]), "commit": "b" * 40}) + "\n")
    with pytest.raises(SystemExit, match=r"bench\.jsonl:3: a record of another experiment"):
        driver.main(["summary", "--results", str(sandbox["results"])])


def test_summary_refuses_a_directory_without_a_manifest(tmp_path):
    (tmp_path / "builds.jsonl").write_text("")
    with pytest.raises(SystemExit, match="no run.json"):
        driver.main(["summary", "--results", str(tmp_path)])


def test_the_published_records_are_one_experiment(capsys):
    assert driver.main(["summary"]) == 0
    out = capsys.readouterr().out
    assert "| fat-cgu1 | cold | 8 |" in out
    assert "| thin-cgu1 | 20 |" in out
