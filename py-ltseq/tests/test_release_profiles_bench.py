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
"""

from __future__ import annotations

import importlib.util
import json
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
    }

    def fake_build(command, env, log):
        state["builds"] += 1
        out = Path(_arg(command, "--out"))
        out.mkdir(parents=True, exist_ok=True)
        (Path(env["CARGO_TARGET_DIR"]) / "release").mkdir(exist_ok=True)
        lto, cgu = env["CARGO_PROFILE_RELEASE_LTO"], env["CARGO_PROFILE_RELEASE_CODEGEN_UNITS"]
        extension = json.dumps([lto, cgu, state["environment"]], sort_keys=True).encode()
        with zipfile.ZipFile(out / "ltseq-0.1.0-cp313-abi3-linux_x86_64.whl", "w") as z:
            z.writestr("ltseq/__init__.py", "")
            z.writestr("ltseq/ltseq_core.abi3.so", extension)
        flag = "-C lto" if lto == "fat" else f"-C lto={lto}"
        log.write_text(
            f"     Running `/x/rustc --crate-name ltseq_core src/lib.rs {flag} -C codegen-units={cgu}`\n"
            "    Finished `release` profile [optimized] target(s) in 1.00s\n"
        )
        state["environment"].update(state["during_build"])
        return {"returncode": 0, "wall_s": 1.0, "user_s": 1.0, "system_s": 0.0, "peak_process_rss_mib": 1}

    def run_measured(command, env, log, cwd=None):
        if command[0] == "maturin":
            return fake_build(command, env, log)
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
        state["environment"].update(state["during_bench"])
        return {"returncode": 1 if state["fail"] else 0, "wall_s": 1.0, "user_s": 1.0, "system_s": 0.0}

    monkeypatch.setattr(driver, "ROOT", root)
    monkeypatch.setattr(driver, "TARGETS", tmp_path / "targets")
    monkeypatch.setattr(driver, "PACKAGE", root / "py-ltseq" / "ltseq")
    monkeypatch.setattr(driver, "_environment", lambda: dict(state["environment"]))
    monkeypatch.setattr(driver, "_run_measured", run_measured)
    # The driver measures on Linux; the records' affinity is faked elsewhere.
    monkeypatch.setattr(driver.os, "sched_getaffinity", lambda pid: {0, 1, 2, 3}, raising=False)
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
    peak = tmp_path / "peak.txt"
    assert driver.main(["child", "--peak-file", str(peak), str(script), "--output", "x.json"]) == 0
    assert json.loads(seen.read_text()) == ["--output", "x.json"]
    assert int(peak.read_text()) > 0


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
    # What was installed for the trial is that extension.
    (so,) = _installed(sandbox)
    assert driver._sha256(so.read_bytes()) == provenance["extension_sha256"]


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
    assert "| fat-cgu1 | cold | 8 |" in out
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
    with pytest.raises(SystemExit, match="without schema 2 provenance"):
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
