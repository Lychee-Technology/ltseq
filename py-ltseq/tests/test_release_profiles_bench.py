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
  identity they measure (commit, the content of every source input, the
  toolchain, the Python environment and the host): a rerun from another
  identity is refused before it measures, and `summary` refuses records that
  do not match, so two experiments are never pooled into one median.
- Each wheel carries the provenance `build` wrote for it, and every use of
  it goes through one check: a wheel left by a build of another identity,
  one without provenance or one whose bytes changed is refused before
  `bench` or `install` uses it, a build or trial during which the sources
  changed is not recorded, and `summary` refuses a bench record whose
  measured extension does not trace back to a build of its experiment.
- A build and a trial get only the environment the driver gives them, so
  no exported variable configures them, and what does configure a build
  from outside the sources (the cargo configuration files it reads, the
  toolchain's homes) is part of the identity, as is every program the
  build can run by name through its PATH and the Rust toolchain rustup
  selects. A build whose `ltseq_core` rustc did not get the variant's
  profile with the unwinding panic is refused.
- `bench` measures each variant's wheel unpacked outside the checkout and
  refuses a trial that imported another `ltseq_core`, so the checkout's own
  extension is the same after a run, finished or failed.
- `summary` never pools trials of different layouts (CPUs, engine
  settings, label) or builds on different CPU sets into one median.
- A warm build reuses a variant's target directory only when its
  `cache.json` binds it to the identity being measured, in every field,
  and the directory is as that build left it: never the dependencies of a
  cold build from another environment, of a failed build or of a cargo run
  the driver did not make.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tomllib
import zipfile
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


# --- isolation of the bench output, of experiments and of artifacts -------

ENVIRONMENT = {
    "commit": "a" * 40,
    "source_sha256": "1" * 64,
    "dirty": False,
    "rustc": "rustc 1.0.0",
    "maturin": "maturin 1.0.0",
    "python": "CPython 3.13.0",
    "python_packages_sha256": "2" * 64,
    "machine": "x86_64",
    "cpu_model": "Test CPU",
    "cpu_count": 8,
    "host_id": "3" * 32,
    "build_config_sha256": "9" * 64,
    "toolchain_sha256": "b" * 64,
}


def _other(value):
    """A value of the same kind as ``value`` that differs from it."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return value + 1
    return value + "-other"


def _arg(command: list[str], flag: str) -> str:
    return command[command.index(flag) + 1]


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    """The driver pointed at a scratch checkout, with cargo, bench_core.py and the host faked.

    A fake build writes a wheel whose extension depends on the variant and on
    the environment it was built in, as a real one does. The fake
    bench_core.py writes its results where `--output` names, or to
    `benchmarks/results.json` as the script does without the option.
    """
    root = tmp_path / "root"
    (root / "benchmarks").mkdir(parents=True)
    (root / "py-ltseq" / "ltseq").mkdir(parents=True)
    (root / "src").mkdir()
    (root / "src" / "lib.rs").write_text("")
    earlier = root / "benchmarks" / "results.json"
    earlier.write_text('{"an": "earlier bench_core.py run"}')
    state = {
        "environment": dict(ENVIRONMENT),
        "runs": 0,
        "builds": 0,
        "fail": False,
        "during_build": {},
        "during_bench": {},
        # What the fake cargo adds to ltseq_core's rustc invocation.
        "rustc_extra": "",
        "build_envs": [],
        "bench_envs": [],
        # How a trial runs: the CPUs it may use, the engine it reports and
        # the time each benchmark takes.
        "cpus": {0, 1, 2, 3},
        "cpus_during_bench": None,
        "engine": {"target_partitions": 4, "batch_size": 8192},
        "time_ms": 1.5,
        # The ltseq_core a trial imports; by default the staged one, as the
        # real child imports it from --package.
        "imported": None,
        "staged": [],
    }

    def fake_build(command, env, log):
        state["builds"] += 1
        state["build_envs"].append(dict(env))
        out = Path(_arg(command, "--out"))
        out.mkdir(parents=True, exist_ok=True)
        (Path(env["CARGO_TARGET_DIR"]) / "release").mkdir(exist_ok=True)
        # A dependency, compiled once and reused by later builds, as cargo does.
        dependency = Path(env["CARGO_TARGET_DIR"]) / "release" / "deps" / "libdependency.rlib"
        if not dependency.exists():
            dependency.parent.mkdir(parents=True, exist_ok=True)
            dependency.write_text(json.dumps(state["environment"], sort_keys=True))
        lto, cgu = env["CARGO_PROFILE_RELEASE_LTO"], env["CARGO_PROFILE_RELEASE_CODEGEN_UNITS"]
        extension = json.dumps([lto, cgu, state["environment"]], sort_keys=True).encode()
        with zipfile.ZipFile(out / "ltseq-0.1.0-cp313-abi3-linux_x86_64.whl", "w") as z:
            z.writestr("ltseq/__init__.py", "")
            z.writestr("ltseq/ltseq_core.abi3.so", extension)
        flag = "-C lto" if lto == "fat" else f"-C lto={lto}"
        log.write_text(
            f"     Running `/x/rustc --crate-name ltseq_core src/lib.rs {flag} -C codegen-units={cgu} -C metadata=0f{state['rustc_extra']}`\n"
            "    Finished `release` profile [optimized] target(s) in 1.00s\n"
        )
        state["environment"].update(state["during_build"])
        return {"returncode": 0, "wall_s": 1.0, "user_s": 1.0, "system_s": 0.0, "peak_process_rss_mib": 1}

    def run_measured(command, env, log, cwd=None):
        if command[0] == "maturin":
            return fake_build(command, env, log)
        state["runs"] += 1
        state["bench_envs"].append(dict(env))
        assert command[2] == "child"
        package = Path(_arg(command, "--package"))
        staged = package / "ltseq" / "ltseq_core.abi3.so"
        state["staged"].append(staged.read_bytes())
        script_args = command[command.index(str(root / "benchmarks" / "bench_core.py")) + 1 :]
        output = Path(_arg(script_args, "--output")) if "--output" in script_args else earlier
        output.write_text(
            json.dumps(
                {
                    "engine": state["engine"],
                    "results": [{"name": "filter", "rows": 10, "time_ms": state["time_ms"]}],
                    "timestamp": "2026-12-10 00:00:00",
                }
            )
        )
        imported = state["imported"] or staged
        Path(_arg(command, "--report")).write_text(json.dumps({"vmhwm_kib": 2048, "extension": str(imported)}))
        log.write_text("ran\n")
        state["environment"].update(state["during_bench"])
        if state["cpus_during_bench"] is not None:
            state["cpus"] = state["cpus_during_bench"]
        return {"returncode": 1 if state["fail"] else 0, "wall_s": 1.0, "user_s": 1.0, "system_s": 0.0}

    monkeypatch.setattr(driver, "ROOT", root)
    monkeypatch.setattr(driver, "TARGETS", tmp_path / "targets")
    monkeypatch.setattr(driver, "PACKAGE", root / "py-ltseq" / "ltseq")
    monkeypatch.setattr(driver, "_environment", lambda: dict(state["environment"]))
    monkeypatch.setattr(driver, "_run_measured", run_measured)
    # The driver measures on Linux; the records' affinity is faked elsewhere.
    monkeypatch.setattr(driver.os, "sched_getaffinity", lambda pid: set(state["cpus"]), raising=False)
    state["root"] = root
    state["earlier"] = earlier
    state["results"] = tmp_path / "experiment"
    state["tmp"] = tmp_path
    return state


def _build(sandbox, *variants: str, results: Path | None = None, kind: str = "cold") -> None:
    for variant in variants:
        driver.main(["build", variant, "--kind", kind, "--results", str(results or sandbox["results"])])


def _bench(sandbox, trials: int = 2, *variants: str, results: Path | None = None) -> int:
    return driver.main(["bench", "--trials", str(trials), "--results", str(results or sandbox["results"]), *variants])


def _installed(sandbox) -> list[Path]:
    return sorted((sandbox["root"] / "py-ltseq" / "ltseq").glob("*.so"))


def test_the_identity_covers_source_toolchain_runtime_and_host():
    assert set(ENVIRONMENT) == set(driver.IDENTITY)
    # A field one side lacks never matches.
    missing = {k: v for k, v in ENVIRONMENT.items() if k != "host_id"}
    assert set(driver._mismatch(ENVIRONMENT, missing)) == {"host_id"}


def test_bench_leaves_an_earlier_results_json_alone(sandbox):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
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
    _build(sandbox, "fat-cgu1")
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
    report = tmp_path / "report.json"
    # A staged package whose `ltseq_core` is a stand-in: the child imports it first.
    _write(tmp_path / "package" / "ltseq" / "__init__.py", "from . import ltseq_core\n")
    core = _write(tmp_path / "package" / "ltseq" / "ltseq_core.py", "")
    for name in [m for m in sys.modules if m == "ltseq" or m.startswith("ltseq.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setattr(sys, "path", list(sys.path))
    args = ["child", "--package", str(tmp_path / "package"), "--report", str(report), str(script), "--output", "x.json"]
    assert driver.main(args) == 0
    assert json.loads(seen.read_text()) == ["--output", "x.json"]
    assert sys.modules["ltseq"].__file__ == str(tmp_path / "package" / "ltseq" / "__init__.py")
    ran = json.loads(report.read_text())
    assert ran["vmhwm_kib"] > 0 and ran["extension"] == str(core)


@pytest.mark.parametrize("command", [["bench"], ["build", "fat-cgu1", "--kind", "cold"]], ids=["bench", "build"])
def test_measuring_needs_an_explicit_results_directory(command):
    with pytest.raises(SystemExit):
        driver.main(command)


def test_each_record_carries_the_provenance_of_what_it_measured(sandbox):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    manifest = json.loads((sandbox["results"] / driver.MANIFEST).read_text())
    assert manifest == {"schema": driver.SCHEMA, **ENVIRONMENT}
    (built,) = driver._load(sandbox["results"] / "builds.jsonl")
    (measured,) = driver._load(sandbox["results"] / "bench.jsonl")
    provenance = json.loads((driver.TARGETS / "fat-cgu1" / "wheels-out" / driver.PROVENANCE).read_text())
    assert provenance["environment"] == ENVIRONMENT
    assert provenance["extension_sha256"] == built["extension_sha256"] == measured["extension_sha256"]
    assert provenance["wheel_sha256"] == built["wheel_sha256"]
    assert measured["artifact"] == provenance
    # What the trial imported is that extension, staged outside the checkout.
    (staged,) = sandbox["staged"]
    assert driver._sha256(staged) == provenance["extension_sha256"]
    assert _installed(sandbox) == []


def test_a_rerun_of_the_same_environment_continues_its_experiment(sandbox):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    _build(sandbox, "fat-cgu1", kind="warm")
    _bench(sandbox, 1, "fat-cgu1")
    assert len(driver._load(sandbox["results"] / "builds.jsonl")) == 2
    assert len(driver._load(sandbox["results"] / "bench.jsonl")) == 2


@pytest.mark.parametrize("field", driver.IDENTITY)
def test_a_rerun_from_another_environment_is_refused_before_it_measures(sandbox, field):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    recorded = (sandbox["results"] / "bench.jsonl").read_text()
    runs = sandbox["runs"]
    sandbox["environment"][field] = _other(ENVIRONMENT[field])
    with pytest.raises(SystemExit, match="another experiment"):
        _bench(sandbox, 1, "fat-cgu1")
    assert sandbox["runs"] == runs
    assert (sandbox["results"] / "bench.jsonl").read_text() == recorded


def test_a_build_from_another_environment_is_refused_before_it_deletes_anything(sandbox):
    _build(sandbox, "fat-cgu1")
    target = driver.TARGETS / "fat-cgu1"
    (target / "kept").write_text("")
    builds = sandbox["builds"]
    sandbox["environment"]["commit"] = "b" * 40
    with pytest.raises(SystemExit, match="another experiment"):
        _build(sandbox, "fat-cgu1")
    assert (target / "kept").exists()
    assert sandbox["builds"] == builds


@pytest.mark.parametrize("field", driver.IDENTITY)
def test_a_stale_wheel_is_refused_before_it_is_measured_or_installed(sandbox, field):
    """A wheel built in another environment, benched into a new experiment."""
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    sandbox["environment"][field] = _other(ENVIRONMENT[field])
    fresh = sandbox["tmp"] / "fresh"
    with pytest.raises(SystemExit, match="thin-cgu1: .* built from another environment than the one measured"):
        _bench(sandbox, 1, "thin-cgu1", "fat-cgu1", results=fresh)
    assert sandbox["runs"] == 0
    assert not fresh.exists()
    assert _installed(sandbox) == []
    with pytest.raises(SystemExit, match="built from another environment"):
        driver.main(["install", "fat-cgu1"])
    assert _installed(sandbox) == []


def test_a_rebuilt_wheel_is_measured_in_its_new_environment(sandbox):
    _build(sandbox, "fat-cgu1")
    sandbox["environment"]["source_sha256"] = "4" * 64
    fresh = sandbox["tmp"] / "fresh"
    _build(sandbox, "fat-cgu1", results=fresh)
    assert _bench(sandbox, 1, "fat-cgu1", results=fresh) == 0
    (measured,) = driver._load(fresh / "bench.jsonl")
    assert measured["artifact"]["environment"]["source_sha256"] == "4" * 64
    assert driver.main(["summary", "--results", str(fresh)]) == 0


def test_a_wheel_without_provenance_is_refused(sandbox):
    _build(sandbox, "fat-cgu1")
    (driver.TARGETS / "fat-cgu1" / "wheels-out" / driver.PROVENANCE).unlink()
    with pytest.raises(SystemExit, match="no provenance.json"):
        _bench(sandbox, 1, "fat-cgu1")
    assert sandbox["runs"] == 0


def test_a_wheel_replaced_after_its_build_is_refused(sandbox):
    _build(sandbox, "fat-cgu1")
    wheel = driver._wheel("fat-cgu1")
    with zipfile.ZipFile(wheel, "w") as z:
        z.writestr("ltseq/ltseq_core.abi3.so", b"something else")
    with pytest.raises(SystemExit, match="not the wheel its provenance.json recorded"):
        _bench(sandbox, 1, "fat-cgu1")
    assert sandbox["runs"] == 0


def test_a_build_during_which_the_sources_changed_is_not_recorded(sandbox):
    sandbox["during_build"] = {"source_sha256": "5" * 64}
    with pytest.raises(SystemExit, match="changed during fat-cgu1's build"):
        _build(sandbox, "fat-cgu1")
    assert not (sandbox["results"] / "builds.jsonl").exists()
    # Nor is its wheel left for a later bench to measure.
    assert not (driver.TARGETS / "fat-cgu1" / "wheels-out").exists()


def test_a_trial_during_which_the_sources_changed_is_not_recorded(sandbox):
    _build(sandbox, "fat-cgu1")
    sandbox["during_bench"] = {"source_sha256": "6" * 64}
    with pytest.raises(SystemExit, match="changed during trial 0 of fat-cgu1"):
        _bench(sandbox, 1, "fat-cgu1")
    assert not (sandbox["results"] / "bench.jsonl").exists()


def test_records_without_a_manifest_are_not_extended(sandbox):
    sandbox["results"].mkdir()
    (sandbox["results"] / "bench.jsonl").write_text('{"commit": "x"}\n')
    with pytest.raises(SystemExit, match="no run.json"):
        _bench(sandbox, 1, "fat-cgu1")


def _rewrite_line(path: Path, line: int, change) -> None:
    records = driver._load(path)
    change(records[line - 1])
    path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in records))


def test_summary_refuses_records_of_another_experiment(sandbox, capsys):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    _bench(sandbox, 1, "fat-cgu1", "thin-cgu1")
    assert driver.main(["summary", "--results", str(sandbox["results"])]) == 0
    capsys.readouterr()
    # Another commit's records appended by hand (or by the driver before #444's fix).
    with (sandbox["results"] / "bench.jsonl").open("a") as f:
        f.write(json.dumps({**json.loads((sandbox["results"] / "bench.jsonl").read_text().splitlines()[0]), "commit": "b" * 40}) + "\n")
    with pytest.raises(SystemExit, match=r"bench\.jsonl:3: a record of another experiment"):
        driver.main(["summary", "--results", str(sandbox["results"])])


@pytest.mark.parametrize("name", ["builds.jsonl", "bench.jsonl"])
def test_summary_refuses_a_record_without_the_whole_identity(sandbox, name):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    _rewrite_line(sandbox["results"] / name, 1, lambda r: r.pop("host_id"))
    with pytest.raises(SystemExit, match=rf"{name}:1: a record of another experiment \(host_id"):
        driver.main(["summary", "--results", str(sandbox["results"])])


def test_summary_refuses_a_measurement_of_another_environments_artifact(sandbox):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 2, "fat-cgu1")
    _rewrite_line(sandbox["results"] / "bench.jsonl", 2, lambda r: r["artifact"]["environment"].update(source_sha256="7" * 64))
    with pytest.raises(SystemExit, match=r"bench\.jsonl:2: it measured an extension built from another environment"):
        driver.main(["summary", "--results", str(sandbox["results"])])


def test_summary_refuses_a_measurement_without_provenance(sandbox):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    _rewrite_line(sandbox["results"] / "bench.jsonl", 1, lambda r: r.pop("artifact"))
    with pytest.raises(SystemExit, match="does not carry the provenance"):
        driver.main(["summary", "--results", str(sandbox["results"])])


def test_summary_refuses_a_directory_without_a_manifest(tmp_path):
    (tmp_path / "builds.jsonl").write_text("")
    with pytest.raises(SystemExit, match="no run.json"):
        driver.main(["summary", "--results", str(tmp_path)])


# --- the published experiment, recorded before artifacts carried provenance


def test_the_published_records_are_one_experiment(capsys):
    assert driver.main(["summary"]) == 0
    out = capsys.readouterr().out
    assert "| fat-cgu1 | cold | 8 (1,3-5,8-11) |" in out
    assert "| fat-cgu1 | cold | 4 (3-4,9-10) |" in out
    assert "| thin-cgu1 | 20 |" in out


@pytest.fixture
def published_copy(tmp_path):
    copy = tmp_path / "published"
    copy.mkdir()
    for name in (driver.MANIFEST, "builds.jsonl", "bench.jsonl"):
        shutil.copy(driver.PUBLISHED / name, copy / name)
    return copy


@pytest.mark.parametrize("command", ["bench", "build"])
def test_the_published_experiment_takes_no_new_measurement(sandbox, published_copy, command):
    sandbox["environment"].update(json.loads((published_copy / driver.MANIFEST).read_text()))
    target = driver.TARGETS / "fat-cgu1"
    target.mkdir(parents=True)
    (target / "kept").write_text("")
    with pytest.raises(SystemExit, match=f"without schema {driver.SCHEMA} provenance"):
        if command == "bench":
            _bench(sandbox, 1, "fat-cgu1", results=published_copy)
        else:
            _build(sandbox, "fat-cgu1", results=published_copy)
    assert (target / "kept").exists()
    assert sandbox["runs"] == sandbox["builds"] == 0


def test_the_published_measurements_must_trace_to_its_builds(published_copy):
    assert driver.main(["summary", "--results", str(published_copy)]) == 0
    _rewrite_line(published_copy / "bench.jsonl", 5, lambda r: r.update(extension_sha256="8" * 64))
    with pytest.raises(SystemExit, match=r"bench\.jsonl:5: it measured a \S+ extension no build record"):
        driver.main(["summary", "--results", str(published_copy)])


# --- the source digest ------------------------------------------------------


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *args],
        cwd=repo,
        check=True,
        capture_output=True,
    )


def test_the_source_digest_tells_working_trees_apart(tmp_path):
    repo = tmp_path / "repo"
    (repo / "src").mkdir(parents=True)
    (repo / "py-ltseq" / "ltseq").mkdir(parents=True)
    (repo / ".gitignore").write_text("*.so\n/target\n")
    (repo / "src" / "lib.rs").write_text("fn a() {}\n")
    (repo / "Cargo.toml").write_text("[package]\n")
    (repo / "py-ltseq" / "ltseq" / "__init__.py").write_text("")
    (repo / "README.md").write_text("readme\n")
    _git(repo, "init", "-q")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "init")
    clean = driver._source_sha256(repo)
    assert driver._source_sha256(repo) == clean

    # Two different uncommitted trees of one commit differ, and from the clean one.
    (repo / "src" / "lib.rs").write_text("fn b() {}\n")
    one = driver._source_sha256(repo)
    (repo / "src" / "lib.rs").write_text("fn c() {}\n")
    other = driver._source_sha256(repo)
    assert len({clean, one, other}) == 3
    (repo / "src" / "lib.rs").write_text("fn a() {}\n")
    assert driver._source_sha256(repo) == clean

    # An untracked source counts; an ignored file (the installed extension,
    # the target directory) and a file no build reads do not.
    (repo / "py-ltseq" / "ltseq" / "ltseq_core.abi3.so").write_bytes(b"\0")
    (repo / "target").mkdir()
    (repo / "target" / "x").write_text("")
    (repo / "README.md").write_text("edited\n")
    assert driver._source_sha256(repo) == clean
    (repo / "src" / "new.rs").write_text("")
    assert driver._source_sha256(repo) != clean
    (repo / "src" / "new.rs").unlink()

    # A deleted source counts, as does a changed mode.
    (repo / "Cargo.toml").unlink()
    assert driver._source_sha256(repo) != clean
    _git(repo, "checkout", "--", "Cargo.toml")
    (repo / "src" / "lib.rs").chmod(0o755)
    assert driver._source_sha256(repo) != clean


# --- the build configuration -----------------------------------------------

# Variables that configure cargo, rustc, maturin, PyO3, a C compiler or the
# engine's threads; the driver lists none of them, it passes only PASSED.
INHERITED = {
    "RUSTFLAGS": "-C target-cpu=native",
    "CARGO_ENCODED_RUSTFLAGS": "-Cpanic=abort",
    "CARGO_BUILD_RUSTFLAGS": "-C opt-level=1",
    "CARGO_PROFILE_RELEASE_PANIC": "abort",
    "CARGO_PROFILE_RELEASE_OPT_LEVEL": "1",
    "RUSTC_WRAPPER": "sccache",
    "MATURIN_PEP517_ARGS": "--profile dev",
    "PYO3_PYTHON": "/elsewhere/python",
    "CC": "clang",
    "CFLAGS": "-O0",
    "RAYON_NUM_THREADS": "1",
    "LTSEQ_A_SETTING_NOBODY_HAS_YET": "1",
}
DRIVER_SET = {"CARGO_TARGET_DIR", "CARGO_PROFILE_RELEASE_LTO", "CARGO_PROFILE_RELEASE_CODEGEN_UNITS"}


def test_builds_and_trials_inherit_no_configuration_from_the_shell(sandbox, monkeypatch):
    for name, value in INHERITED.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("HOME", str(sandbox["tmp"]))
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    (build_env,) = sandbox["build_envs"]
    (bench_env,) = sandbox["bench_envs"]
    assert set(build_env) <= set(driver.PASSED) | DRIVER_SET
    assert set(bench_env) <= set(driver.PASSED)
    assert build_env["HOME"] == bench_env["HOME"] == str(sandbox["tmp"])
    assert build_env["CARGO_PROFILE_RELEASE_LTO"] == "fat"
    assert build_env["CARGO_PROFILE_RELEASE_CODEGEN_UNITS"] == "1"


def test_the_passed_variables_only_find_tools_and_their_homes():
    # A variable that sets a build option has no place here: it would
    # configure every build without being part of the identity.
    assert set(driver.CONFIGURING) <= set(driver.PASSED)
    assert not set(driver.PASSED) & set(INHERITED)
    assert all(not (n.startswith("CARGO_") or n.startswith("RUST")) or n in driver.CONFIGURING for n in driver.PASSED)


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def test_every_cargo_configuration_file_a_build_reads_is_part_of_its_configuration(tmp_path):
    root = tmp_path / "work" / "checkout"
    root.mkdir(parents=True)
    env = {"HOME": str(tmp_path / "home"), "PATH": "/bin"}
    assert driver._cargo_config_files(root, env) == []
    none = driver._build_configuration(root, env)

    own = _write(root / ".cargo" / "config.toml", "")
    parent = _write(tmp_path / "work" / ".cargo" / "config", '[build]\nrustflags = ["-C", "target-cpu=native"]\n')
    user = _write(tmp_path / "home" / ".cargo" / "config.toml", '[profile.release]\npanic = "abort"\n')
    assert driver._cargo_config_files(root, env) == [own, parent, user]
    configured = driver._build_configuration(root, env)
    assert configured != none

    # Any change to any of them is another configuration, whatever it sets.
    user.write_text('[target.x86_64-unknown-linux-gnu]\nlinker = "clang"\n')
    assert driver._build_configuration(root, env) != configured
    # As is another cargo home, or another toolchain.
    elsewhere = {**env, "CARGO_HOME": str(tmp_path / "cargo")}
    assert driver._cargo_config_files(root, elsewhere) == [own, parent]
    assert driver._build_configuration(root, {**env, "RUSTUP_TOOLCHAIN": "nightly"}) != driver._build_configuration(root, env)
    # What only finds the tools is not.
    assert driver._build_configuration(root, {**env, "PATH": "/usr/bin", "LANG": "C"}) == driver._build_configuration(
        root, env
    )


def test_the_identity_holds_the_build_configuration(tmp_path, monkeypatch):
    """Two builds that differ only in the user's cargo configuration are two experiments."""
    monkeypatch.setattr(driver, "_tool_version", lambda tool: f"{tool} 1.0.0")
    monkeypatch.setattr(driver, "_source_sha256", lambda root: "1" * 64)
    monkeypatch.setenv("CARGO_HOME", str(tmp_path / "cargo"))
    config = _write(tmp_path / "cargo" / "config.toml", "")
    plain = driver._environment()
    config.write_text('[profile.release]\npanic = "abort"\n')
    configured = driver._environment()
    assert set(driver._mismatch(plain, configured)) == {"build_config_sha256"}


def test_codegen_reads_every_option_rustc_got_for_ltseq_core():
    log = _log(
        DEPENDENCY,
        "     Running `/x/rustc --crate-name ltseq_core src/lib.rs -C opt-level=3 -C lto -C codegen-units=1 "
        "-Ctarget-cpu=native --codegen panic=abort -C metadata=0f -C extra-filename=-0f -C strip=symbols`",
    )
    assert driver._codegen(log) == {
        "opt-level": "3",
        "lto": None,
        "codegen-units": "1",
        "target-cpu": "native",
        "panic": "abort",
        "strip": "symbols",
    }


def test_a_build_keeps_the_unwinding_panic_and_records_what_rustc_got(sandbox):
    _build(sandbox, "thin-cgu1")
    provenance = json.loads((driver.TARGETS / "thin-cgu1" / "wheels-out" / driver.PROVENANCE).read_text())
    (record,) = driver._load(sandbox["results"] / "builds.jsonl")
    assert provenance["codegen"] == record["codegen"] == {"lto": "thin", "codegen-units": "1"}
    assert "panic" not in record["codegen"]


@pytest.mark.parametrize(
    "extra, refused",
    [
        (" -C panic=abort", "panic=abort, not the unwinding panic"),
        (" -Cpanic=abort", "panic=abort, not the unwinding panic"),
        (" -C codegen-units=4", "not the variant's"),
        (" -C lto=off", "not the variant's"),
    ],
    ids=["panic-abort", "panic-abort-joined", "other-codegen-units", "other-lto"],
)
def test_a_build_that_did_not_get_the_variants_profile_is_refused(sandbox, extra, refused):
    """Whatever put the option there: a cargo configuration file, a wrapper, a future variable."""
    sandbox["rustc_extra"] = extra
    with pytest.raises(SystemExit, match=refused):
        _build(sandbox, "thin-cgu1")
    assert not (sandbox["results"] / "builds.jsonl").exists()
    assert not (driver.TARGETS / "thin-cgu1" / "wheels-out").exists()


def test_an_explicit_unwinding_panic_is_kept(sandbox):
    sandbox["rustc_extra"] = " -C panic=unwind"
    _build(sandbox, "fat-cgu1")
    (record,) = driver._load(sandbox["results"] / "builds.jsonl")
    assert record["codegen"]["panic"] == "unwind"


# --- the layout of builds and trials ----------------------------------------


def _bench_in(sandbox, layout: dict, trials: int = 2, *variants: str, label: str = "core") -> None:
    sandbox.update(layout)
    driver.main(["bench", "--trials", str(trials), "--label", label, "--results", str(sandbox["results"]), *variants])


def _sections(out: str) -> list[str]:
    return out.split("Trials of one layout: ")[1:]


EIGHT = {"cpus": set(range(8)), "engine": {"target_partitions": 8, "batch_size": 8192}, "time_ms": 1.0}


@pytest.mark.parametrize(
    "other",
    [
        {"cpus": {0, 1, 2, 3}, "engine": {"target_partitions": 4, "batch_size": 8192}, "time_ms": 3.0},
        {"cpus": {4, 5, 6, 7, 8, 9, 10, 11}, "time_ms": 3.0},
        {"engine": {"target_partitions": 2, "batch_size": 8192}, "time_ms": 3.0},
        {"engine": {"target_partitions": 8, "batch_size": 1024}, "time_ms": 3.0},
    ],
    ids=["fewer-cpus", "other-cpus-same-count", "other-partitions", "other-batch-size"],
)
def test_trials_of_different_layouts_are_never_pooled(sandbox, capsys, other):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    _bench_in(sandbox, EIGHT, 2, "fat-cgu1", "thin-cgu1")
    # A rerun into the same experiment under another layout is measured...
    _bench_in(sandbox, {**EIGHT, **other}, 2, "fat-cgu1", "thin-cgu1")
    records = driver._load(sandbox["results"] / "bench.jsonl")
    assert len({json.dumps(r["layout"], sort_keys=True) for r in records}) == 2
    capsys.readouterr()
    assert driver.main(["summary", "--results", str(sandbox["results"])]) == 0
    sections = _sections(capsys.readouterr().out)
    # ...and summarized on its own: no median mixes 1.0 and 3.0 ms.
    assert len(sections) == 2
    for section in sections:
        assert "| fat-cgu1 | 2 |" in section and "| thin-cgu1 | 2 |" in section
        (row,) = [line for line in section.splitlines() if line.startswith("| filter@10 |")]
        assert row in {
            "| filter@10 | 1.00 (1.00–1.00) | 1.00 (1.00–1.00) ×1.00 |",
            "| filter@10 | 3.00 (3.00–3.00) | 3.00 (3.00–3.00) ×1.00 |",
        }
    assert sections[0].splitlines()[0] != sections[1].splitlines()[0]


def test_trials_of_different_labels_are_never_pooled(sandbox, capsys):
    _build(sandbox, "fat-cgu1")
    _bench_in(sandbox, EIGHT, 1, "fat-cgu1", label="quiet")
    _bench_in(sandbox, {**EIGHT, "time_ms": 3.0}, 1, "fat-cgu1", label="loaded")
    capsys.readouterr()
    driver.main(["summary", "--results", str(sandbox["results"])])
    assert len(_sections(capsys.readouterr().out)) == 2


def test_a_layout_without_reference_trials_gets_no_ratio(sandbox, capsys):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    _bench_in(sandbox, EIGHT, 1, "fat-cgu1", "thin-cgu1")
    _bench_in(sandbox, {"cpus": {0, 1}, "engine": {"target_partitions": 2, "batch_size": 8192}}, 1, "thin-cgu1")
    capsys.readouterr()
    driver.main(["summary", "--results", str(sandbox["results"])])
    two = next(s for s in _sections(capsys.readouterr().out) if s.startswith("CPUs 2 (0-1)"))
    assert "| thin-cgu1 | 1 |" in two and "no trial of the reference in this layout" in two
    assert "×" not in two


def test_a_trial_during_which_the_cpus_changed_is_not_recorded(sandbox):
    _build(sandbox, "fat-cgu1")
    sandbox["cpus_during_bench"] = {0, 1}
    with pytest.raises(SystemExit, match="CPUs changed during trial 0 of fat-cgu1"):
        _bench(sandbox, 1, "fat-cgu1")
    assert not (sandbox["results"] / "bench.jsonl").exists()


def test_builds_on_different_cpu_sets_are_different_rows(sandbox, capsys):
    _build(sandbox, "fat-cgu1")
    sandbox["cpus"] = {4, 5, 6, 7}
    _build(sandbox, "fat-cgu1")
    capsys.readouterr()
    driver.main(["summary", "--results", str(sandbox["results"])])
    out = capsys.readouterr().out
    assert "| fat-cgu1 | cold | 4 (0-3) | 1 |" in out
    assert "| fat-cgu1 | cold | 4 (4-7) | 1 |" in out


@pytest.mark.parametrize("name, field", [("bench.jsonl", "layout"), ("builds.jsonl", "affinity")])
def test_summary_refuses_a_record_that_does_not_say_how_it_ran(sandbox, name, field):
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    _rewrite_line(sandbox["results"] / name, 1, lambda r: r.pop(field))
    with pytest.raises(SystemExit, match=rf"{name}:1: the record does not say how it ran"):
        driver.main(["summary", "--results", str(sandbox["results"])])


# --- the toolchain a build can run ------------------------------------------


def _program(path: Path, text: str = "#!/bin/sh\n") -> Path:
    _write(path, text)
    path.chmod(0o755)
    return path


def test_every_program_on_path_is_resolved_as_execvp_resolves_it(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    cc = _program(second / "cc")
    _program(second / "python3.13")
    _write(first / "notes", "not a program")
    env = {"PATH": f"{first}:{second}"}
    programs = driver._path_programs(tmp_path, env)
    assert set(programs) == {"cc", "python3.13"}
    assert programs["cc"][0] == str(cc)
    # A program earlier on PATH shadows a later one of that name.
    shadow = _program(first / "cc")
    assert driver._path_programs(tmp_path, env)["cc"][0] == str(shadow)
    # An empty entry is the build's own directory.
    _program(tmp_path / "maturin")
    assert "maturin" in driver._path_programs(tmp_path, {"PATH": f":{second}"})



def test_an_entry_on_path_that_cannot_be_stated_is_skipped(tmp_path, monkeypatch):
    # On Python 3.13 `Path.is_file` raises instead of returning False when
    # stat is refused, as for /usr/sbin/weakpass_edit on macOS runners.
    directory = tmp_path / "bin"
    _program(directory / "cc")
    _program(directory / "guarded")
    is_file = Path.is_file

    def refusing(self, *args, **kwargs):
        if self.name == "guarded":
            raise PermissionError(13, "Permission denied", str(self))
        return is_file(self, *args, **kwargs)

    monkeypatch.setattr(Path, "is_file", refusing)
    assert set(driver._path_programs(tmp_path, {"PATH": str(directory)})) == {"cc"}

def test_a_tool_selected_through_path_is_another_toolchain(tmp_path):
    """Whichever name it has: a compiler, a linker, the python3.13 maturin builds for, a tool no build calls yet."""
    system, other, empty = tmp_path / "usr-bin", tmp_path / "other-bin", tmp_path / "empty"
    empty.mkdir()
    for name in ("cc", "ld", "python3.13", "some-future-tool"):
        _program(system / name)
    env = {"PATH": str(system)}
    base = driver._toolchain(tmp_path, env, None)
    # A PATH that resolves every name alike is the same toolchain.
    assert driver._toolchain(tmp_path, {"PATH": f"{empty}:{system}:{empty}"}, None) == base
    for name in ("cc", "ld", "python3.13", "some-future-tool"):
        _program(other / name)
        assert driver._toolchain(tmp_path, {"PATH": f"{other}:{system}"}, None) != base, name
        (other / name).unlink()
    # A program replaced in place, even with its old modification time.
    cc = system / "cc"
    stat = cc.stat()
    cc.write_text("#!/bin/sh\nexec clang \"$@\"\n")
    os.utime(cc, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert driver._toolchain(tmp_path, env, None) != base


def test_the_rust_toolchain_rustup_selects_is_part_of_the_toolchain(tmp_path):
    sysroot = tmp_path / "toolchains" / "stable"
    _program(sysroot / "bin" / "rustc")
    _write(sysroot / "lib" / "librustc_driver-0f.so", "driver")
    std = _write(sysroot / "lib" / "rustlib" / "x86_64-unknown-linux-gnu" / "lib" / "libstd-0f.rlib", "std")
    doc = _write(sysroot / "share" / "doc" / "rust" / "README.md", "docs")
    env = {"PATH": str(tmp_path / "nothing")}
    base = driver._toolchain(tmp_path, env, sysroot)
    assert driver._toolchain(tmp_path, env, None) != base
    assert set(base["rust_sysroot"]["files"]) == {
        "bin/rustc",
        "lib/librustc_driver-0f.so",
        "lib/rustlib/x86_64-unknown-linux-gnu/lib/libstd-0f.rlib",
    }
    doc.write_text("other docs")
    assert driver._toolchain(tmp_path, env, sysroot) == base
    std.write_text("another std")
    assert driver._toolchain(tmp_path, env, sysroot) != base


def test_the_identity_holds_the_programs_on_path(tmp_path, monkeypatch):
    """Two builds whose PATH selects another C compiler, with the same rustc and maturin, are two experiments."""
    monkeypatch.setattr(driver, "_tool_version", lambda tool: f"{tool} 1.0.0")
    monkeypatch.setattr(driver, "_source_sha256", lambda root: "1" * 64)
    monkeypatch.setattr(driver, "_rust_sysroot", lambda env: None)
    # git is not on the PATH under test.
    monkeypatch.setattr(driver, "_commit", lambda: "a" * 40)
    monkeypatch.setattr(driver, "_dirty", lambda: False)
    monkeypatch.setenv("CARGO_HOME", str(tmp_path / "cargo"))
    system = tmp_path / "system"
    _program(system / "cc")
    monkeypatch.setenv("PATH", str(system))
    plain = driver._environment()
    _program(tmp_path / "clang-bin" / "cc", "#!/bin/sh\nexec clang \"$@\"\n")
    monkeypatch.setenv("PATH", f"{tmp_path / 'clang-bin'}:{system}")
    other = driver._environment()
    assert set(driver._mismatch(plain, other)) == {"toolchain_sha256"}


def test_a_build_during_which_a_program_changed_is_not_recorded(sandbox):
    sandbox["during_build"] = {"toolchain_sha256": "c" * 64}
    with pytest.raises(SystemExit, match="toolchain_sha256"):
        _build(sandbox, "fat-cgu1")
    assert not (sandbox["results"] / "builds.jsonl").exists()
    assert not (driver.TARGETS / "fat-cgu1" / "wheels-out").exists()


# --- the warm build's cache --------------------------------------------------


def _cache_marker(variant: str = "fat-cgu1") -> Path:
    """The dependency the fake cargo compiled on the cold build: what a warm build reuses."""
    return driver.TARGETS / variant / "release" / "deps" / "libdependency.rlib"


@pytest.mark.parametrize("field", driver.IDENTITY)
def test_a_warm_build_after_an_incompatible_cold_build_is_refused(sandbox, field):
    """Cold under environment A, warm under B into B's own experiment: B never reuses A's cache."""
    _build(sandbox, "fat-cgu1")
    builds = sandbox["builds"]
    sandbox["environment"][field] = _other(ENVIRONMENT[field])
    fresh = sandbox["tmp"] / "fresh"
    lib_rs = sandbox["root"] / "src" / "lib.rs"
    touched = lib_rs.stat().st_mtime_ns
    with pytest.raises(SystemExit, match=f"fat-cgu1: its cached dependencies were built from another environment .*{field}"):
        _build(sandbox, "fat-cgu1", results=fresh, kind="warm")
    assert sandbox["builds"] == builds
    assert not fresh.exists()
    assert lib_rs.stat().st_mtime_ns == touched
    # A's wheel is left as it was: still A's, and refused for B.
    assert (driver.TARGETS / "fat-cgu1" / "wheels-out" / driver.PROVENANCE).exists()
    # B's own cold build binds the cache to B; B's warm build may then reuse it.
    _build(sandbox, "fat-cgu1", results=fresh)
    _build(sandbox, "fat-cgu1", results=fresh, kind="warm")
    cold, warm = driver._load(fresh / "builds.jsonl")
    assert warm["kind"] == "warm" and warm["cache_cold_built"] == cold["finished"]
    assert warm[field] == sandbox["environment"][field]


def test_a_warm_build_rebuilds_the_cache_of_its_own_experiments_cold_build(sandbox):
    _build(sandbox, "thin-cgu1")
    _build(sandbox, "thin-cgu1", kind="warm")
    _build(sandbox, "thin-cgu1", kind="warm")
    cold, *warm = driver._load(sandbox["results"] / "builds.jsonl")
    assert cold["cache_cold_built"] == cold["finished"]
    assert [w["cache_cold_built"] for w in warm] == [cold["finished"]] * 2
    provenance = json.loads((driver.TARGETS / "thin-cgu1" / "wheels-out" / driver.PROVENANCE).read_text())
    assert provenance["cache_cold_built"] == cold["finished"]


def test_a_warm_build_of_a_cache_nothing_bound_is_refused(sandbox):
    """A target directory a build of this driver did not bind: an older driver's, or cargo's own."""
    _build(sandbox, "fat-cgu1")
    (driver.TARGETS / "fat-cgu1" / driver.CACHE).unlink()
    builds = sandbox["builds"]
    with pytest.raises(SystemExit, match="has no cache.json, so what its cached dependencies were built from is unknown"):
        _build(sandbox, "fat-cgu1", kind="warm")
    assert sandbox["builds"] == builds


@pytest.mark.parametrize("during", [{"source_sha256": "5" * 64}, {"toolchain_sha256": "c" * 64}])
def test_a_warm_build_after_a_failed_build_is_refused(sandbox, during):
    """A build refused after cargo ran leaves a cache no identity binds, whatever it was."""
    _build(sandbox, "fat-cgu1")
    sandbox["during_build"] = during
    with pytest.raises(SystemExit, match="changed during"):
        _build(sandbox, "fat-cgu1", kind="warm")
    sandbox["during_build"] = {}
    sandbox["environment"] = dict(ENVIRONMENT)
    with pytest.raises(SystemExit, match="has no cache.json"):
        _build(sandbox, "fat-cgu1", kind="warm")


@pytest.mark.parametrize("change", ["added", "replaced", "removed"])
def test_a_warm_build_of_a_cache_changed_since_its_build_is_refused(sandbox, change):
    """Cargo run by hand into the variant's directory, under whatever environment, rewrote it."""
    _build(sandbox, "fat-cgu1")
    marker = _cache_marker()
    if change == "added":
        (marker.parent / "libother.rlib").write_bytes(b"built under B")
    elif change == "replaced":
        marker.write_bytes(b"built under B")
    else:
        marker.unlink()
    builds = sandbox["builds"]
    with pytest.raises(SystemExit, match="changed since the build cache.json records left it"):
        _build(sandbox, "fat-cgu1", kind="warm")
    assert sandbox["builds"] == builds


def test_a_cache_bound_to_another_variant_is_refused(sandbox):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    shutil.copy(driver.TARGETS / "thin-cgu1" / driver.CACHE, driver.TARGETS / "fat-cgu1" / driver.CACHE)
    with pytest.raises(SystemExit, match=f"does not bind a schema {driver.SCHEMA} cache of this variant's profile"):
        _build(sandbox, "fat-cgu1", kind="warm")


def test_the_outputs_of_a_build_are_not_its_cache(sandbox):
    """Reading the wheel or its log does not unbind the cache; only what cargo reads does."""
    _build(sandbox, "fat-cgu1")
    _bench(sandbox, 1, "fat-cgu1")
    (driver.TARGETS / "fat-cgu1" / "build-cold.log").write_text("rewritten")
    _build(sandbox, "fat-cgu1", kind="warm")


# --- the checkout's own extension -------------------------------------------


@pytest.fixture
def development_extension(sandbox):
    """What `maturin develop` leaves in the checkout's package."""
    package = sandbox["root"] / "py-ltseq" / "ltseq"
    so = package / "ltseq_core.cpython-313-x86_64-linux-gnu.so"
    so.write_bytes(b"the developer's own build")
    return {p.name: p.read_bytes() for p in package.iterdir()}


def _package(sandbox) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in (sandbox["root"] / "py-ltseq" / "ltseq").iterdir()}


def test_bench_leaves_the_checkouts_extension_alone(sandbox, development_extension):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    assert _bench(sandbox, 2, "fat-cgu1", "thin-cgu1") == 0
    assert _package(sandbox) == development_extension
    # Each trial measured its own variant's extension all the same.
    records = driver._load(sandbox["results"] / "bench.jsonl")
    assert [driver._sha256(s) for s in sandbox["staged"]] == [r["extension_sha256"] for r in records]
    assert len({r["extension_sha256"] for r in records}) == 2


@pytest.mark.parametrize("failure", ["bench-core-fails", "sources-change", "cpus-change"])
def test_a_failed_trial_leaves_the_checkouts_extension_alone(sandbox, development_extension, failure):
    _build(sandbox, "fat-cgu1", "thin-cgu1")
    if failure == "bench-core-fails":
        sandbox["fail"] = True
    elif failure == "sources-change":
        sandbox["during_bench"] = {"source_sha256": "6" * 64}
    else:
        sandbox["cpus_during_bench"] = {0}
    with pytest.raises(SystemExit):
        _bench(sandbox, 2, "fat-cgu1", "thin-cgu1")
    assert sandbox["runs"] == 1
    assert _package(sandbox) == development_extension


def test_a_trial_that_imported_another_extension_is_not_recorded(sandbox, development_extension):
    """The checkout's own extension, say, picked up through bench_core.py's sys.path entry."""
    _build(sandbox, "fat-cgu1")
    sandbox["imported"] = sandbox["root"] / "py-ltseq" / "ltseq" / "ltseq_core.cpython-313-x86_64-linux-gnu.so"
    with pytest.raises(SystemExit, match="trial 0 of fat-cgu1 imported ltseq_core from .*nothing recorded"):
        _bench(sandbox, 1, "fat-cgu1")
    assert not (sandbox["results"] / "bench.jsonl").exists()
    assert _package(sandbox) == development_extension
