"""The cross-version benchmark harness (``benchmarks/crossver``, #599).

No test here builds a wheel or installs an environment: they check the
decisions the harness makes (what an input is, whether an import may be
trusted, when a ratio may be given) and that the foundation suite's adapters
answer their contracts on this checkout.
"""

from __future__ import annotations

import base64
import copy
import dataclasses
import hashlib
import json
import subprocess
import sys
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ltseq

BENCHMARKS = Path(__file__).resolve().parents[2] / "benchmarks"
if str(BENCHMARKS) not in sys.path:
    sys.path.insert(0, str(BENCHMARKS))

from crossver import (  # noqa: E402
    api,
    baselines,
    catalog,
    cli,
    compare,
    content,
    faults,
    reference,
    runner,
    stats,
    subjects,
    worker,
)

SUITE = runner.load_suite("foundation")
PUBLIC = runner.load_suite("public")
SMALL = [w for w in SUITE.workloads if w.dataset == "events-10k"]


# --- Inputs -------------------------------------------------------------------


def make_wheel(path: Path, *, name: str = "ltseq", extensions: tuple[str, ...] = ("ltseq_core.abi3.so",)) -> Path:
    """A wheel with the shape of LTSeq's and nothing that runs."""
    files = {"ltseq/__init__.py": b"class LTSeq: pass\n", **{f"ltseq/{e}": b"\x7fELF " + e.encode() for e in extensions}}
    info = f"{name}-9.9.dist-info"
    files[f"{info}/METADATA"] = f"Metadata-Version: 2.4\nName: {name}\nVersion: 9.9\nRequires-Dist: pyarrow>=1\n".encode()
    files[f"{info}/WHEEL"] = b"Wheel-Version: 1.0\nGenerator: maturin (1.14.1)\nTag: cp313-abi3-linux_x86_64\n"
    record = [
        f"{n},sha256={base64.urlsafe_b64encode(hashlib.sha256(d).digest()).decode().rstrip('=')},{len(d)}"
        for n, d in files.items()
    ]
    files[f"{info}/RECORD"] = "\n".join([*record, f"{info}/RECORD,,"]).encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as wheel:
        for filename, data in files.items():
            wheel.writestr(filename, data)
    return path


WHEEL = "ltseq-9.9-cp313-abi3-linux_x86_64.whl"


def test_a_wheel_is_known_by_its_digest_and_not_by_its_name(tmp_path):
    store = subjects.Store(tmp_path / "store")
    good = make_wheel(tmp_path / WHEEL)
    subject = subjects.resolve(store, tmp_path, f"a=wheel:{good}", print)
    assert subject["wheel_sha256"] == hashlib.sha256(good.read_bytes()).hexdigest()
    assert subject["version"] == "9.9"
    assert subject["extension"] == "ltseq/ltseq_core.abi3.so"
    # Nothing in a wheel says which commit it came from.
    assert subject["commit"] is None
    assert "not recorded" in subject["build_note"]
    again = subjects.resolve(store, tmp_path, f"b=wheel-sha256:{subject['wheel_sha256']}", print)
    assert again["extension_sha256"] == subject["extension_sha256"]


def test_a_wheel_this_store_built_has_its_commit(tmp_path):
    store = subjects.Store(tmp_path / "store")
    good = make_wheel(tmp_path / WHEEL)
    record = {"commit": "c" * 40, "wheel_sha256": subjects.sha256_file(good)}
    subjects.write_json(store.root / "builds" / "k.json", record)
    assert subjects.resolve(store, tmp_path, f"a=wheel:{good}", print)["commit"] == "c" * 40


def test_an_edited_stored_wheel_is_refused(tmp_path):
    store = subjects.Store(tmp_path / "store")
    digest = store.add_wheel(make_wheel(tmp_path / WHEEL))["wheel_sha256"]
    stored = store.wheel_path(digest)
    stored.chmod(0o644)
    stored.write_bytes(stored.read_bytes() + b"x")
    with pytest.raises(subjects.InvalidInput, match="was changed"):
        store.wheel_path(digest)


@pytest.mark.parametrize("variant, message", [("record", "does not match the wheel's RECORD"), ("truncated", "not a readable wheel")])
def test_broken_wheels_are_refused(tmp_path, variant, message):
    paths = faults.make(make_wheel(tmp_path / WHEEL), tmp_path / "faults")
    with pytest.raises(subjects.InvalidInput, match=message):
        subjects.read_wheel(paths[variant])


def test_fault_wheels_that_must_install_have_a_true_record(tmp_path):
    good = make_wheel(tmp_path / WHEEL)
    paths = faults.make(good, tmp_path / "faults")
    digests = {subjects.read_wheel(p)["wheel_sha256"] for p in (good, paths["behaviour"], paths["dependencies"])}
    assert len(digests) == 3


def test_wheels_of_another_shape_are_refused(tmp_path):
    with pytest.raises(subjects.InvalidInput, match="not ltseq"):
        subjects.read_wheel(make_wheel(tmp_path / "other.whl", name="other"))
    with pytest.raises(subjects.InvalidInput, match="holds 2 ltseq_core extensions"):
        subjects.read_wheel(make_wheel(tmp_path / WHEEL, extensions=("ltseq_core.abi3.so", "ltseq_core.cpython-313.so")))


@pytest.mark.parametrize("text", ["commit:HEAD", "a=HEAD", "a=worktree:.", "a b=commit:HEAD", "a=commit:"])
def test_a_subject_needs_a_label_and_a_kind(text):
    with pytest.raises(subjects.InvalidInput, match="LABEL="):
        subjects.parse(text)


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()

    def git(*args):
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        done = subprocess.run(["git", "-C", root, *identity, *args], capture_output=True, text=True, check=True)
        return done.stdout.strip()

    git("init", "-q")
    git("commit", "-q", "--allow-empty", "-m", "one")
    git("tag", "-a", "v1", "-m", "v1")
    git("branch", "only-a-branch")
    git("commit", "-q", "--allow-empty", "-m", "two")
    return root, git


def test_revisions_resolve_to_commits(repo):
    root, git = repo
    tag = subjects.resolve_commit(root, "tag", "v1")
    assert tag["commit"] == git("rev-parse", "HEAD~1")
    assert tag["tag_object"] == git("rev-parse", "v1") != tag["commit"]
    assert subjects.resolve_commit(root, "commit", "HEAD")["commit"] == git("rev-parse", "HEAD")


@pytest.mark.parametrize("kind, value", [("tag", "only-a-branch"), ("commit", "nowhere"), ("commit", "--all")])
def test_unknown_revisions_are_refused(repo, kind, value):
    with pytest.raises(subjects.InvalidInput):
        subjects.resolve_commit(repo[0], kind, value)


def test_no_two_builds_share_a_target_directory(repo, tmp_path, monkeypatch):
    """Cargo took one commit's extension for another's in a shared one, under a wheel recorded as the other."""
    root, git = repo
    (root / "Cargo.toml").write_text("[profile.release]\n")
    git("add", "Cargo.toml")
    git("commit", "-q", "-m", "three")
    git("commit", "-q", "--allow-empty", "-m", "four")
    targets = []
    execute = subjects.run

    def run(command, **options):
        if command[0] == "git" or command[0] == "tar":
            return execute(command, **options)
        if "maturin" in command:
            target = Path(options["env"]["CARGO_TARGET_DIR"])
            assert not target.exists()
            target.mkdir(parents=True)
            targets.append(target)
            assert "RUSTFLAGS" not in options["env"]
            make_wheel(Path(command[-1]) / WHEEL)
        return "stated"

    monkeypatch.setattr(subjects, "run", run)
    monkeypatch.setenv("RUSTFLAGS", "-Ctarget-cpu=native")
    store = subjects.Store(tmp_path / "store")
    for revision in ("HEAD", "HEAD~1", "HEAD"):
        subject = subjects.resolve(store, root, f"a=commit:{revision}", lambda message: None)
        assert subject["commit"] == git("rev-parse", revision)
    assert len(set(targets)) == len(targets) == 2  # The third is the first's, from its record.


def test_cargo_configuration_keeps_flags_and_drops_the_rest(tmp_path, monkeypatch):
    monkeypatch.setenv("CARGO_HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / "home" / "config.toml").write_text(
        '[registry]\ntoken = "hidden"\n[env]\nSECRET = "hidden"\n[build]\nrustflags = ["-Ctarget-cpu=native"]\n'
    )
    kept = subjects.cargo_configuration(tmp_path / "source")
    assert {"rustflags": ["-Ctarget-cpu=native"]} in kept["build"]
    assert "SECRET" in kept["env_names"]
    assert "hidden" not in json.dumps(kept)


# --- Identity of the import ---------------------------------------------------


@pytest.fixture
def installed(tmp_path):
    """An environment's site-packages with the package of a wheel in it, and the wheel's file digests."""
    identity = subjects.read_wheel(make_wheel(tmp_path / WHEEL))
    site = tmp_path / "site-packages"
    with zipfile.ZipFile(tmp_path / WHEEL) as wheel:
        wheel.extractall(site)
    return site, identity["files"]


def test_the_wheels_own_files_are_accepted(installed, tmp_path):
    site, files = installed
    (site / "ltseq" / "__pycache__").mkdir()
    (site / "ltseq" / "__pycache__" / "x.pyc").touch()
    assert worker.package_problems(files, site, [str(tmp_path / "elsewhere"), str(site)]) == []


def test_a_checkout_on_the_path_is_refused(installed, tmp_path):
    site, files = installed
    checkout = tmp_path / "py-ltseq"
    (checkout / "ltseq").mkdir(parents=True)
    # Refused after site-packages too, where it would not even win the import.
    for path in ([str(checkout), str(site)], [str(site), str(checkout)]):
        assert "also holds an ltseq" in worker.package_problems(files, site, path)[0]


def test_changed_missing_and_added_files_are_refused(installed):
    site, files = installed
    (site / "ltseq" / "ltseq_core.abi3.so").write_bytes(b"another build")
    (site / "ltseq" / "__init__.py").unlink()
    (site / "ltseq" / "extra.py").touch()
    assert worker.package_problems(files, site, [str(site)]) == [
        "ltseq/__init__.py is missing from the environment",
        "ltseq/extra.py is not in the wheel",
        "ltseq/ltseq_core.abi3.so differs from the wheel's",
    ]


def test_a_worker_refuses_the_checkouts_own_build(tmp_path):
    """This environment imports the checkout, so it stands for the accident the check is for."""
    request = {
        "suite_module": "crossver.suites.foundation",
        "identity": {"version": ltseq.__version__, "extension": "ltseq/ltseq_core.abi3.so", "files": {}},
    }
    (tmp_path / "request.json").write_text(json.dumps(request))
    script = BENCHMARKS / "crossver" / "worker.py"
    command = [sys.executable, "-I", script, tmp_path / "request.json", tmp_path / "response.json"]
    subprocess.run(command, check=True, cwd=tmp_path)
    response = json.loads((tmp_path / "response.json").read_text())
    assert response["status"] == "environment_mismatch"
    assert "samples" not in response


# --- The foundation suite on this checkout ------------------------------------


@pytest.fixture(scope="module")
def small_input(tmp_path_factory):
    dataset = SUITE.dataset("events-10k")
    path = tmp_path_factory.mktemp("crossver") / "events.parquet"
    table = dataset.generate(dataset)
    pq.write_table(table, path, row_group_size=dataset.row_group_rows)
    return path, table


def test_the_dataset_has_its_frozen_rows(small_input):
    """The file's own digest depends on pyarrow's version, so only a run checks it."""
    dataset = SUITE.dataset("events-10k")
    assert tuple((f.name, str(f.type)) for f in small_input[1].schema) == dataset.schema
    assert content.digest(small_input[1]) == dataset.content_sha256


@pytest.fixture(scope="module")
def taxi_input(tmp_path_factory):
    """Rows with the columns the public suite reads. The real ones are downloaded, so no test uses them."""
    path = tmp_path_factory.mktemp("crossver") / "taxi.parquet"
    zones = [1] * 700 + [4] * 5 + [7] * 1295
    table = pa.table(
        {
            "PULocationID": pa.array(zones, pa.int64()),
            "trip_distance": [(i * 37 % 200) / 10 for i in range(2000)],
            "total_amount": [(i * 7919 % 9000) / 100 for i in range(2000)],
        }
    )
    pq.write_table(table, path, row_group_size=512)
    return path, table


SMALL_PUBLIC = [w for w in PUBLIC.workloads if w.name.endswith("_small")]
ADAPTERS = [
    pytest.param(source, w, a, id=f"{w.name}-{a.name}")
    for source, chosen in (("small_input", SMALL), ("taxi_input", SMALL_PUBLIC))
    for w in chosen
    for a in w.adapters
]


@pytest.mark.parametrize("source, workload, adapter", ADAPTERS)
def test_every_adapter_answers_its_contract(request, tmp_path, source, workload, adapter):
    """A PR that changes an API these suites call fails here, not in the next measurement."""
    path, table = request.getfixturevalue(source)
    if worker.choose_adapter(ltseq, api.Workload(**{**vars(workload), "adapters": (adapter,)}), None)[0] is None:
        pytest.skip("this build does not support the adapter, by design of its probe")
    request = {"dataset": str(path), "warmups": 1, "trials": 2, "export": str(tmp_path / "out.arrow")}
    context, _, reason = worker.layout(ltseq, {"target_partitions": 2, "batch_size": 512})
    assert reason == ""
    with context:
        answer = worker.measure(ltseq, workload, adapter, request)
    assert answer["status"] == "measured"
    assert all(len(values) == 2 for values in answer["samples"].values())
    for plan, execute, wall in zip(*(answer["samples"][k] for k in ("plan_s", "execute_s", "wall_s")), strict=True):
        assert plan + execute == pytest.approx(wall)
    assert sorted(t for r in answer["results"] for t in r["trials"]) == [0, 1]
    assert workload.expected[adapter.contract](table).num_rows
    results = [
        {"workload": workload.name, "contract": adapter.contract, "path": worker.export_path(request["export"], i)}
        for i in range(len(answer["results"]))
    ]
    suite = PUBLIC if workload in PUBLIC.workloads else SUITE
    judged = reference.validate(suite, {"results": results, "datasets": {workload.dataset: str(path)}})
    assert judged["verdicts"] == [["valid", None]] * len(results)


def test_the_two_lanes_choose_different_adapters():
    """`pattern_count` without a declared order raises here (#573), so both lanes run `declared`."""
    pattern = SUITE.workload("pattern_count")
    assert worker.choose_adapter(ltseq, pattern, None)[0].name == "declared"
    tail = SUITE.workload("sort_tail")
    assert worker.choose_adapter(ltseq, tail, tail.contract)[0].name == "tail"


def test_a_build_without_the_api_is_unsupported():
    class Bare:
        LTSeq = object

    adapter, reason = worker.choose_adapter(Bare, SUITE.workload("sort_tail"), None)
    assert adapter is None
    assert "LTSeq.tail" in reason


def test_suites_that_could_be_misread_are_refused():
    good = SMALL[0]
    broken = api.Suite("s", 1, SUITE.datasets, (api.Workload(**{**vars(good), "expected": {}}),))
    with pytest.raises(api.SuiteError, match="no independent answer"):
        api.check_suite(broken)
    with pytest.raises(api.SuiteError, match="repeats a workload"):
        api.check_suite(api.Suite("s", 1, SUITE.datasets, (good, good)))
    with pytest.raises(api.SuiteError, match="interface"):
        api.check_suite(api.Suite("s", 1, SUITE.datasets, (good,), interface=0))


# --- The dataset catalog ------------------------------------------------------

REAL_MANIFESTS = Path(__file__).parent / "fixtures" / "dataset_catalog"
SOURCE, PREPARED = b"upstream bytes", b"UPSTREAM BYTES"
# What snapshot v0.1.0's tool prints before its report when a query takes seconds.
PROGRESS = "\n 48% \u2595\u2588\u2588\u258f (~2 seconds remaining)    \n100% \u2595\u2588\u2588\u2588\u258f (00:00:04.20 elapsed)     \n"
# Stands for the catalog's own tool: the same command line, cache layout, output
# and exit statuses. It "downloads" from the files beside it: the prepared one if
# the catalog has released it, and else the upstream one.
TOOL = """
import argparse, json, pathlib, sys
sys.stdout.reconfigure(encoding="utf-8")
print(PROGRESS)
p = argparse.ArgumentParser()
p.add_argument("command", choices=["materialize"])
p.add_argument("dataset")
for name in ("snapshot", "profile", "catalog-root", "cache-dir", "expected-manifest-digest"):
    p.add_argument("--" + name, required=True)
p.add_argument("--json", action="store_true", required=True)
p.add_argument("--offline", action="store_true")
a = p.parse_args()
root, cache = pathlib.Path(a.catalog_root), pathlib.Path(a.cache_dir)
manifest = json.loads((root / "manifests/snapshots" / a.snapshot / (a.dataset + ".json")).read_text())
(source,) = manifest["sources"]
raw = cache / "raw" / source["sha256"][:2] / source["sha256"] / source["filename"]
released = root / "released"
if not raw.exists() and not (released.exists() and not a.offline):
    if a.offline:
        print(json.dumps({"status": "missing_data", "reason_code": "CACHE_MISSING_OFFLINE", "message": "no source"}))
        sys.exit(2)
    raw.parent.mkdir(parents=True)
    raw.write_bytes((root / "upstream").read_bytes())
for name, variant in manifest["profiles"][a.profile]["variants"].items():
    out = cache / "prepared" / a.snapshot / a.dataset / a.expected_manifest_digest[:16] / a.profile / name
    out.mkdir(parents=True)
    (out / variant["filename"]).write_bytes(released.read_bytes() if released.exists() else raw.read_bytes().upper())
mode = "release_asset" if released.exists() else "rebuilt_from_source"
print(json.dumps({"status": "ok", "materialization_mode": mode, "timing_seconds": {"fetch": 0.5}}, indent=2))
""".replace("PROGRESS", ascii(PROGRESS))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def commit_catalog(repo, manifest, *, index_digest=None, **more):
    """Commit a catalog of one dataset and return its pin."""
    root, git = repo
    digest = catalog.canonical_digest(manifest)
    entry = {"dataset_id": "d", "manifest_file": "d.json", "manifest_digest": index_digest or digest}
    files = {
        "manifests/snapshots/v1/d.json": json.dumps(manifest, indent=2),
        "manifests/snapshots/v1/snapshot.json": json.dumps({"snapshot_id": "v1", "datasets": [entry]}),
        "src/ltseq_datasets/__init__.py": "",
        "src/ltseq_datasets/cli.py": TOOL,
        "upstream": SOURCE.decode(),
        **more,
    }
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    git("add", "-A")
    git("commit", "-q", "-m", "catalog")
    return api.CatalogDataset("t", str(root), git("rev-parse", "HEAD"), "v1", "d", "small", "ordered", digest)


@pytest.fixture
def manifest():
    """The real manifest's shape, about files small enough to make here."""
    value = json.loads((REAL_MANIFESTS / "manifests/snapshots/v0.1.0/nyc_tlc_yellow_2023.json").read_text())
    value.update(snapshot_id="v1", dataset_id="d")
    value["sources"][0].update(sha256=sha(SOURCE), size_bytes=len(SOURCE))
    for variant in value["profiles"]["small"]["variants"].values():
        variant["file_sha256"] = sha(PREPARED)
    return value


@pytest.fixture
def prepare(tmp_path, monkeypatch):
    """``catalog.prepare`` with a store and cache of its own, and no environment to install."""
    execute = catalog.run

    def run(command, **options):
        if command[0] != "uv":
            return execute(command, **options)
        python = Path(options["env"]["UV_PROJECT_ENVIRONMENT"]) / "bin" / "python"
        python.parent.mkdir(parents=True)
        python.symlink_to(sys.executable)
        return ""

    monkeypatch.setattr(catalog, "run", run)
    store = subjects.Store(tmp_path / "store")

    def prepare(dataset, *, offline=False, clone=None, cache=tmp_path / "cache"):
        return catalog.prepare(store, dataset, clone=clone, cache=cache, offline=offline)

    return prepare


def only(root, pattern):
    (found,) = (p for p in root.rglob(pattern) if p.is_file())
    return found


def test_the_public_suite_pins_the_catalogs_real_manifest(repo):
    """The fixture is a copy of the manifest at the pinned commit; the digest the suite pins says so."""
    root, git = repo
    subprocess.run(["cp", "-r", REAL_MANIFESTS / "manifests", root], check=True)
    git("add", "-A")
    git("commit", "-q", "-m", "copy")
    for pinned in PUBLIC.datasets:
        dataset = dataclasses.replace(pinned, commit=git("rev-parse", "HEAD"))
        described = catalog.describe(dataset, catalog.read_manifest(root, dataset))
        assert described["rows"] == {"small": 100_000, "large": 3_066_766}[dataset.profile]
        assert described["sources"][0]["sha256"].startswith("32df6f67578fa86c")
        assert described["catalog"]["snapshot"] == "v0.1.0"
        assert len(described["sha256"]) == 64
        assert ["PULocationID", "int64"] in described["schema"]
        assert described["physical_layout"]["writer"] == "catalog_package 0.1.0, duckdb 2.0.1, python 3.13.18"


def test_a_catalog_dataset_is_prepared_once_and_then_read_offline(repo, manifest, prepare, tmp_path, monkeypatch):
    dataset = commit_catalog(repo, manifest)
    path, described, how = prepare(dataset)
    assert path.read_bytes() == PREPARED
    # What a run records: version, profile, source digest, prepared digest and the pin.
    assert described["catalog"]["commit"] == dataset.commit
    assert described["catalog"]["manifest_digest"] == dataset.manifest_digest
    assert (described["catalog"]["snapshot"], described["catalog"]["profile"]) == ("v1", "small")
    assert (described["sources"][0]["sha256"], described["sha256"]) == (sha(SOURCE), sha(PREPARED))
    assert (how["from_prepared_cache"], how["tool_timing_s"]) == (False, {"fetch": 0.5})
    assert (how["obtained"], how["sources_checked"]) == ("rebuilt_from_source", ["yellow_tripdata_2023_01"])

    # Now neither the catalog, its tool nor the network is there.
    repo[0].rename(tmp_path / "gone")
    monkeypatch.setattr(catalog, "tool", None)
    again, same, how = prepare(dataset, offline=True)
    assert (again, same) == (path, described)
    assert (how["from_prepared_cache"], how["sources_checked"]) == (True, ["yellow_tripdata_2023_01"])
    assert how["obtained"] is None
    # A cache without the upstream file still has a verified prepared one.
    only(tmp_path / "cache" / "raw", "*").unlink()
    assert prepare(dataset, offline=True)[2]["sources_checked"] == []


def test_a_released_file_is_checked_and_its_sources_are_not_claimed(repo, manifest, prepare, tmp_path):
    path, _, how = prepare(commit_catalog(repo, manifest, released=PREPARED.decode()))
    assert path.read_bytes() == PREPARED
    assert (how["obtained"], how["sources_checked"]) == ("release_asset", [])
    assert not (tmp_path / "cache" / "raw").exists()


def test_a_released_file_of_other_bytes_is_refused(repo, manifest, prepare):
    with pytest.raises(subjects.InvalidInput, match="the prepared file in the cache"):
        prepare(commit_catalog(repo, manifest, released="other bytes"))


@pytest.mark.parametrize("before", ["", PROGRESS, "{progress} {\n"])
def test_the_tools_report_is_found_after_its_progress_bar(before):
    report = {"status": "ok", "variants": {"ordered": {"boundary_stats": {}}}}
    for indent in (None, 2):
        assert catalog.read_report(before + json.dumps(report, indent=indent) + "\n") == report
    assert catalog.read_report(before) == {}


def test_a_tool_that_dies_without_a_report_is_refused(repo, manifest, prepare):
    dataset = commit_catalog(repo, manifest, **{"src/ltseq_datasets/cli.py": "print('{', flush=True)\nraise SystemExit(7)\n"})
    with pytest.raises(subjects.InvalidInput, match="ended with 7 and no report"):
        prepare(dataset)


def test_offline_use_names_what_is_missing(repo, manifest, prepare):
    dataset = commit_catalog(repo, manifest)
    with pytest.raises(subjects.InvalidInput, match="lacks the catalog commit .* --catalog"):
        prepare(dataset, offline=True)
    # A clone gives the commit without a network, but not the data.
    with pytest.raises(subjects.InvalidInput, match="CACHE_MISSING_OFFLINE: no source"):
        prepare(dataset, offline=True, clone=repo[0])


def test_a_mismatched_catalog_is_refused(repo, manifest, prepare, tmp_path):
    dataset = commit_catalog(repo, manifest)
    refused = {
        "does not give the catalog commit": {"commit": "0" * 40},
        "the suite pins 0000": {"manifest_digest": "0" * 64},
        "cannot be read": {"snapshot": "v2"},
        "does not exist at": {"dataset": "e"},
        "no profile tiny": {"profile": "tiny"},
        "with a variant shuffled": {"variant": "shuffled"},
    }
    for message, change in refused.items():
        with pytest.raises(subjects.InvalidInput, match=message):
            prepare(dataclasses.replace(dataset, **change))
    # Another manifest under the pinned digest, at a commit that is there.
    manifest["profiles"]["small"]["variants"]["ordered"]["row_count"] += 1
    edited = commit_catalog(repo, manifest)
    with pytest.raises(subjects.InvalidInput, match="has the manifest digest"):
        prepare(dataclasses.replace(dataset, commit=edited.commit))
    manifest["title"] = "x"
    with pytest.raises(subjects.InvalidInput, match="its index says ffff"):
        prepare(commit_catalog(repo, manifest, index_digest="f" * 64))
    assert not (tmp_path / "cache").exists()


@pytest.mark.parametrize("offline", [False, True])
@pytest.mark.parametrize("kind, what", [("raw", "the source yellow_tripdata"), ("prepared/*/*/*/small/ordered", "the prepared file")])
def test_a_changed_cached_file_is_refused_and_kept(repo, manifest, prepare, tmp_path, kind, what, offline):
    dataset = commit_catalog(repo, manifest)
    prepare(dataset)
    (directory,) = (tmp_path / "cache").glob(kind)
    changed = only(directory, "*")
    changed.write_bytes(b"other bytes")
    with pytest.raises(subjects.InvalidInput, match=f"{what}.* in the cache has the digest {sha(b'other bytes')}"):
        prepare(dataset, offline=offline)
    assert changed.read_bytes() == b"other bytes"


def test_a_tool_whose_output_is_not_the_manifests_is_refused(repo, manifest, prepare):
    manifest["profiles"]["small"]["variants"]["ordered"]["file_sha256"] = "0" * 64
    with pytest.raises(subjects.InvalidInput, match="the prepared file in the cache"):
        prepare(commit_catalog(repo, manifest))


def test_a_suite_pins_a_commit_and_not_a_name():
    for change in ({"commit": "v0.1.0"}, {"commit": "9aaaeba"}, {"manifest_digest": "b94e09c8"}):
        dataset = dataclasses.replace(PUBLIC.datasets[0], **change)
        with pytest.raises(api.SuiteError, match="full commit SHA"):
            api.check_suite(dataclasses.replace(PUBLIC, datasets=(dataset, *PUBLIC.datasets[1:])))


def test_nothing_is_measured_when_the_catalog_is_refused(repo, manifest, prepare, tmp_path, monkeypatch):
    """The whole run, up to the refusal: no process of a build may start before the data is verified."""
    dataset = commit_catalog(repo, manifest)
    path, _, _ = prepare(dataset)
    path.write_bytes(b"other bytes")
    workload = dataclasses.replace(SMALL_PUBLIC[0], dataset=dataset.id)
    monkeypatch.setattr(runner, "load_suite", lambda name: api.Suite("s", 1, (dataset,), (workload,)))
    monkeypatch.setattr(runner, "environment", lambda store, wheel: Path("python"))
    monkeypatch.setattr(runner.Session, "call", lambda *args: pytest.fail("a process was started"))
    plan = {"lanes": ["equivalent"], "workloads": [workload.name], "blocks": 1, "warmups": 1, "trials": 1}
    options = runner.DataOptions(cache=tmp_path / "cache", offline=True)
    subject = {"label": "a", "wheel_sha256": "0" * 64}
    with pytest.raises(subjects.InvalidInput, match="the prepared file"):
        runner.execute("public", [subject], plan, subjects.Store(tmp_path / "store"), tmp_path, 9, print, options)


# --- Content ------------------------------------------------------------------


def test_the_digest_ignores_layout_and_sees_content():
    table = pa.table({"i": [1, None, 3], "s": ["a", None, "ccc"]})
    pieces = pa.concat_tables([table.slice(0, 1), table.slice(1)])
    views = pieces.set_column(1, "s", pieces["s"].cast(pa.string_view()))
    assert content.digest(table) == content.digest(pieces) == content.digest(views)
    others = [
        table.slice(0, 2),
        table.take([1, 0, 2]),
        table.set_column(0, "i", pa.array([1, 0, 3])),  # 0 is not NULL
        table.set_column(1, "s", pa.array(["a", "", "ccc"])),
        table.set_column(1, "s", pa.array(["ac", None, "cc"])),  # the same bytes, split elsewhere
        table.rename_columns(["j", "s"]),
    ]
    assert content.digest(table) not in {content.digest(t) for t in others}
    assert content.digest(table, ordered=False) == content.digest(others[1], ordered=False)


def test_the_difference_names_the_first_wrong_value():
    def differs(actual, expected, ordered=True, tol=None):
        return content.difference(pa.table({"x": actual}), pa.table({"x": expected}), ordered=ordered, float_rel_tol=tol)

    assert differs([1, None], [1, None]) is None
    assert differs([1, 2], [1, 3]) == "column x, row 1: 2, expected 3"
    assert differs([1, None], [1, 3]) == "column x, row 1: None, expected 3"
    assert differs([1], [1, 3]) == "1 rows, expected 2"
    assert "columns are" in (differs([1.0], [1]) or "")
    assert differs([2, 1], [1, 2], ordered=False) is None
    assert differs([1.0 + 1e-12], [1.0], tol=1e-9) is None
    assert differs([1.0 + 1e-12], [1.0]) is not None


# --- Comparison ---------------------------------------------------------------


ENGINE = {"target_partitions": 4, "batch_size": 8192, "default_target_partitions": 8, "default_batch_size": 8192}
DEFAULT_ENGINE = {**ENGINE, "target_partitions": 8}
DECLARED = {
    "dataset": "d",
    "contract": "c/1",
    "adapters": [{"name": n, "contract": c} for n, c in (("a", "c/1"), ("b", "c/1"), ("a", "c/0"))],
}


def observation(subject, lane, block, wall, **overrides):
    samples = {name: [wall, wall * 1.1] for name in compare.METRICS} | {"rows": [5, 5]}
    return {
        "block": block,
        "position": 0,
        "lane": lane,
        "workload": "w",
        "subject": subject,
        "status": "valid",
        "adapter": "a",
        "contract": "c/1",
        "engine": dict(ENGINE if lane == "equivalent" else DEFAULT_ENGINE),
        "setup_s": 0.001,
        "samples": samples,
        "results": [{"sha256": "e" * 64, "trials": [0, 1], "status": "valid"}],
        "other_cpu_cores": 0.0,
        **overrides,
    }


@pytest.fixture
def run():
    """A saved run of `old` and `new`, the latter twice as fast."""
    interpreter = {"python": "3.13.0", "implementation": "CPython", "dependencies": {"pyarrow": "26.0.1"}}
    subject = {"requested": {"kind": "wheel", "value": "x.whl"}, "version": "1", "commit": None, "status": "ready"}
    return {
        "schema": compare.RUN_SCHEMA,
        "suite": {
            "id": "s",
            "version": 1,
            "sha256": "0" * 64,
            "datasets": {"d": {"sha256": "1" * 64, "rows": 1000}},
            "workloads": {"w": copy.deepcopy(DECLARED)},
        },
        "host": {"cpu_model": "cpu", "usable_cpus": [0, 1], "os": "os", "kernel": "k"},
        "plan": {
            "lanes": list(compare.LANES),
            "workloads": ["w"],
            "blocks": 2,
            "warmups": 1,
            "trials": 2,
            "pin": {"target_partitions": 4, "batch_size": 8192},
            "cpus": None,
        },
        "subjects": {
            label: {**subject, "label": label, "wheel_sha256": digest * 64, "interpreter": copy.deepcopy(interpreter)}
            for label, digest in (("old", "a"), ("new", "b"))
        },
        "observations": [
            observation(label, lane, block, wall)
            for label, wall in (("old", 0.2), ("new", 0.1))
            for lane in compare.LANES
            for block in range(2)
        ],
    }


def diff_of(run, other=None):
    return compare.compare(run, "old", other or run, "new", ("r", "s" if other else "r"))


def settle(o, **overrides):
    """Change one observation; a status is that of its trials' results too."""
    o.update(overrides)
    if "status" in overrides:
        o["results"] = [{**r, "status": overrides["status"]} for r in o["results"]]


def edit(run, label, **overrides):
    """Change the observations of one subject in both lanes."""
    for o in run["observations"]:
        if o["subject"] == label:
            settle(o, **overrides)


def test_a_valid_pair_has_ratios(run):
    diff = diff_of(run)
    for lane in compare.LANES:
        (row,) = diff["lanes"][lane]
        assert row["status"] == "comparable"
        assert row["ratios"]["wall_s"] == pytest.approx(0.5)
        assert row["block_wall_ratios"]["n"] == 2
        assert row["base"]["rows_per_s"] == pytest.approx(1000 / 0.21)
    text = compare.render(diff)
    assert text.index("## Equivalent contracts") < text.index("## Defaults")
    assert "0.500" in text


@pytest.mark.parametrize("status", ["execution_failure", "wrong_result", "unverified"])
@pytest.mark.parametrize("label", ["old", "new"])
def test_an_invalid_side_suppresses_every_ratio(run, status, label):
    # One bad block is enough: the others ran the same build.
    bad = next(o for o in run["observations"] if o["subject"] == label and o["lane"] == "equivalent")
    settle(bad, status=status, reason="why")
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"]) == (status, None)
    assert "why" in row["reasons"][0]
    assert "suppressed" in compare.render(diff_of(run))


def test_a_build_without_the_api_is_unsupported_and_still_a_baseline(run, tmp_path):
    edit(run, "new", status="unsupported", reason="no api")
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"], row["reasons"]) == ("unsupported", None, ["candidate: no api"])
    baselines.save(tmp_path, "main", saved(run, tmp_path / "run.json"), "new", reason="x", replace=False)


def test_the_worst_problem_names_the_row(run):
    edit(run, "old", status="unsupported", reason="no api")
    edit(run, "new", status="wrong_result", reason="bad row")
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert row["status"] == "wrong_result"
    assert row["reasons"] == ["base: no api", "candidate: bad row"]


def test_another_contract_is_changed_semantics(run):
    edit(run, "old", contract="c/0", status="unverified", reason="defines no single answer")
    (row,) = diff_of(run)["lanes"]["defaults"]
    assert (row["status"], row["ratios"]) == ("changed_semantics", None)
    assert "c/0" in row["reasons"][0]


def test_another_adapter_of_the_contract_is_compared_and_said(run):
    edit(run, "new", adapter="b")
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert row["status"] == "equivalent_adapter"
    assert row["ratios"]["wall_s"] == pytest.approx(0.5)
    assert "the base ran a, the candidate b" in row["reasons"][0]


def test_a_layout_is_part_of_the_question_only_when_pinned(run):
    # Another pin, and a build with other defaults, each in a run that is whole.
    other = copy.deepcopy(run)
    other["plan"]["pin"]["batch_size"] = 1024
    for o in other["observations"]:
        o["engine"]["default_batch_size"] = 1024
        o["engine"]["batch_size"] = 1024
    lanes = diff_of(run, other)["lanes"]
    row = lanes["equivalent"][0]
    assert (row["status"], row["ratios"]) == ("environment_mismatch", None)
    assert row["reasons"] == ["pinned batch_size differs: 8192 against 1024"]
    assert lanes["defaults"][0]["status"] == "comparable"


def test_a_build_that_cannot_say_its_layout_has_only_the_defaults_lane(run):
    edit(run, "old", engine=None)
    lanes = diff_of(run)["lanes"]
    assert lanes["equivalent"][0]["status"] == "invalid_record"
    assert lanes["defaults"][0]["status"] == "comparable"


@pytest.mark.parametrize(
    "change, reason",
    [
        (lambda r: r["host"].update(cpu_model="other"), "host.cpu_model"),
        (lambda r: r["subjects"]["new"]["interpreter"]["dependencies"].update(pyarrow="1"), "interpreter.dependencies"),
        (lambda r: r["suite"]["datasets"]["d"].update(sha256="2" * 64), "dataset.d"),
        (lambda r: r["suite"].update(sha256="3" * 64), "suite digest"),
        (lambda r: r["plan"].update(warmups=9), "warmups"),
    ],
    ids=["cpu", "dependencies", "dataset", "suite", "warmups"],
)
def test_runs_of_different_environments_have_no_ratio(run, change, reason):
    other = copy.deepcopy(run)
    assert diff_of(run, other)["lanes"]["equivalent"][0]["status"] == "comparable"
    change(other)
    diff = diff_of(run, other)
    assert diff["interleaved"] is False
    for lane in compare.LANES:
        (row,) = diff["lanes"][lane]
        assert (row["status"], row["ratios"]) == ("environment_mismatch", None)
        assert any(r.startswith(reason) for r in row["reasons"])


def test_a_diff_names_the_catalogs_data(run):
    dataset = PUBLIC.datasets[0]
    pin = {k: v for k, v in dataclasses.asdict(dataset).items() if k != "id"}
    sources = [{"source_id": "january", "sha256": "5" * 64}]
    run["suite"]["datasets"]["d"].update(catalog=pin, sources=sources)
    diff = diff_of(run)
    assert diff["datasets"]["d"] == {"sha256": "1" * 64, "catalog": pin, "sources": {"january": "5" * 64}}
    text = compare.render(diff)
    for part in (dataset.commit[:12], dataset.manifest_digest[:16], "small/original", "v0.1.0", "1" * 16, "5" * 16):
        assert part in text
    assert compare.flatten(run)["records"][0]["dataset_provenance"] == diff["datasets"]["d"]


def test_data_no_compared_workload_read_is_no_mismatch(run):
    other = copy.deepcopy(run)
    other["suite"]["datasets"]["unread"] = {"sha256": "4" * 64, "rows": 1}
    assert diff_of(run, other)["lanes"]["equivalent"][0]["status"] == "comparable"


def test_a_build_that_could_not_be_installed_is_a_mismatch(run):
    run["subjects"]["new"].update(status="environment_mismatch", reason="needs pyarrow>=999")
    run["observations"] = [o for o in run["observations"] if o["subject"] == "old"]
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert row["status"] == "environment_mismatch"
    assert "pyarrow>=999" in row["reasons"][0]


def test_the_export_gives_a_reason_for_every_missing_metric(run):
    for o in run["observations"]:
        o["samples"]["first_output_s"] = [None, None]
    bad = [o for o in run["observations"] if o["subject"] == "new"]
    for o in bad:
        settle(o, status="wrong_result", reason="bad")
    records = compare.flatten(run)["records"]
    assert len(records) == 4
    for record in records:
        assert set(record["missing"]) == {name for name, value in record["metrics"].items() if value is None}
    assert records[0]["metrics"]["wall_s"] == pytest.approx(0.21)
    assert records[-1]["metrics"]["wall_s"] is None


def test_statistics():
    assert stats.summarize([None]) is None
    summary = stats.summarize([4.0, 1.0, 2.0, 3.0, None])
    assert summary == {"n": 4, "median": 2.5, "min": 1.0, "max": 4.0, "p25": 1.75, "p75": 3.25, "mad": 1.0}
    assert stats.ratio(1.0, 0) is None


def test_no_subject_always_runs_first():
    plan = {"blocks": 4, "workloads": ["w"], "lanes": ["equivalent"]}
    firsts = [label for _, _, _, position, label in runner.schedule(plan, ["a", "b"]) if position == 0]
    assert firsts == ["a", "b", "a", "b"]


# --- Saved artifacts ----------------------------------------------------------


def one_observation(run, label="old", lane="equivalent", block=0):
    return next(o for o in run["observations"] if (o["subject"], o["lane"], o["block"]) == (label, lane, block))


def drop_sample(o):
    o["samples"]["wall_s"].pop()


BAD_RECORDS = {
    "unfinished": (lambda r, o: o.update(status="measured"), "ended as 'measured'"),
    "unknown-status": (lambda r, o: o.update(status="fine"), "ended as 'fine'"),
    "no-status": (lambda r, o: o.pop("status"), "ended as None"),
    "own-label": (lambda r, o: o.update(status="invalid_record"), "ended as 'invalid_record'"),
    "missing-block": (lambda r, o: r["observations"].remove(o), "block 0 was not observed"),
    "duplicate-block": (lambda r, o: r["observations"].append(copy.deepcopy(o)), "block 0 was observed 2 times"),
    "block-twice-for-another": (lambda r, o: o.update(block=1), "block 0 was not observed"),
    "extra-block": (lambda r, o: r["observations"].append({**o, "block": 2}), "block 2 is not in the plan"),
    "no-samples": (lambda r, o: o.pop("samples"), "has no samples"),
    "no-metric": (lambda r, o: o["samples"].pop("cpu_s"), "2 samples of cpu_s"),
    "short-samples": (lambda r, o: drop_sample(o), "2 samples of wall_s"),
    "null-sample": (lambda r, o: o["samples"].update(wall_s=[0.1, None]), "wall_s that is no measurement"),
    "nan-sample": (lambda r, o: o["samples"].update(cpu_s=[0.1, float("nan")]), "cpu_s that is no measurement"),
    "text-sample": (lambda r, o: o["samples"].update(peak_rss_bytes=["1", 2]), "peak_rss_bytes that is no"),
    "no-setup": (lambda r, o: o.pop("setup_s"), "has no setup time"),
    "no-contract": (lambda r, o: o.update(contract=None), "does not name its adapter and contract"),
    "no-results": (lambda r, o: o.pop("results"), "what its trials returned"),
    "unjudged-trial": (lambda r, o: o["results"][0].update(trials=[0]), "one judged result for each trial"),
    "trial-judged-twice": (lambda r, o: o["results"][0].update(trials=[1, 1]), "one judged result for each trial"),
    "wrong-trial": (lambda r, o: o["results"][0].update(status="wrong_result"), "not every result"),
    "pending-subject": (lambda r, o: r["subjects"]["old"].update(status="pending"), "status is 'pending'"),
}


# One process that did not ask what the plan and the suite declare, whichever block it is.
BAD_QUESTIONS = {
    "no-engine": (lambda o: o.pop("engine"), "does not record its engine layout"),
    "null-engine": (lambda o: o.update(engine=None), "does not record its engine layout"),
    "text-engine": (lambda o: o.update(engine="4"), "does not record its engine layout"),
    "no-partitions": (lambda o: o["engine"].pop("target_partitions"), "does not record its engine layout"),
    "other-partitions": (lambda o: o["engine"].update(target_partitions=77), "not at the plan's pinned"),
    "other-batch": (lambda o: o["engine"].update(batch_size=1024), "not at the plan's pinned"),
    "other-default": (lambda o: o["engine"].update(default_batch_size=1), "differ in adapter or engine"),
    "other-contract": (lambda o: o.update(contract="c/0"), "answered c/0, not the equivalent lane's c/1"),
    "undeclared-contract": (lambda o: o.update(contract="c/9"), "ran a for c/9, which the suite does not"),
    "undeclared-adapter": (lambda o: o.update(adapter="z"), "ran z for c/1, which the suite does not"),
    "other-adapter": (lambda o: o.update(adapter="b"), "differ in adapter or engine"),
    "no-support": (lambda o: o.update(status="unsupported"), "differ in support"),
}


def in_block(change, block):
    def apply(run, o):
        change(one_observation(run, block=block))

    return apply


BAD_RECORDS |= {
    f"{name}-in-block-{block}": (in_block(change, block), reason)
    for name, (change, reason) in BAD_QUESTIONS.items()
    for block in range(2)
}


@pytest.mark.parametrize("change, reason", BAD_RECORDS.values(), ids=BAD_RECORDS)
def test_a_record_that_is_not_whole_gives_no_ratio_metric_or_baseline(run, tmp_path, change, reason):
    change(run, one_observation(run))
    diff = diff_of(run)
    row = diff["lanes"]["equivalent"][0]
    assert (row["status"], row["ratios"]) == ("invalid_record", None)
    assert any(reason in r for r in row["reasons"])
    assert "suppressed" in compare.render(diff)
    record = next(r for r in compare.flatten(run)["records"] if (r["subject"], r["lane"]) == ("old", "equivalent"))
    assert record["status"] == "invalid_record"
    assert all(value is None for value in record["metrics"].values())
    with pytest.raises(subjects.InvalidInput, match="invalid_record"):
        baselines.save(tmp_path, "main", saved(run, tmp_path / "1.json"), "old", reason="x", replace=False)
    # The other build's record is whole.
    baselines.save(tmp_path, "main", saved(run, tmp_path / "1.json"), "new", reason="x", replace=False)


def test_every_process_of_a_build_off_the_pin_is_no_side(run):
    """They agree with each other, and the two sides with each other, but not with the plan."""
    for label in ("old", "new"):
        edit(run, label, engine={**ENGINE, "target_partitions": 77})
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"]) == ("invalid_record", None)


@pytest.mark.parametrize(
    "change, reason",
    [
        (lambda o: o["engine"].update(target_partitions=4), "not at the build's default"),
        (lambda o: o["engine"].pop("default_batch_size"), "does not record its engine layout"),
        (lambda o: o.update(engine=None), "differ in adapter or engine"),
        (lambda o: o.update(adapter="b"), "differ in adapter or engine"),
        (lambda o: o.update(contract="c/9"), "which the suite does not declare"),
    ],
    ids=["pinned", "no-default", "one-without-engine", "adapter", "contract"],
)
def test_the_defaults_lane_holds_every_process_to_one_default(run, change, reason):
    change(one_observation(run, lane="defaults", block=1))
    lanes = diff_of(run)["lanes"]
    row = lanes["defaults"][0]
    assert (row["status"], row["ratios"]) == ("invalid_record", None)
    assert any(reason in r for r in row["reasons"])
    assert lanes["equivalent"][0]["status"] == "comparable"


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r["plan"].pop("pin"),
        lambda r: r["plan"].update(pin={}),
        lambda r: r["plan"]["pin"].pop("batch_size"),
        lambda r: r["plan"]["pin"].update(batch_size=None),
        lambda r: r["suite"]["workloads"]["w"].pop("contract"),
        lambda r: r["suite"]["workloads"]["w"].update(contract="c/9"),
        lambda r: r["suite"]["workloads"]["w"].pop("adapters"),
        lambda r: r["plan"].update(blocks=0),
        lambda r: r["plan"].pop("trials"),
        lambda r: r["plan"].update(lanes=["fastest"]),
        lambda r: r["plan"].update(workloads=["w", "unknown"]),
        lambda r: r.pop("observations"),
        lambda r: r["observations"][0].update(subject="another"),
        lambda r: r["observations"][0].update(workload="another"),
        lambda r: r["observations"][0].pop("lane"),
    ],
    ids=[
        "no-pin", "empty-pin", "part-of-a-pin", "null-pin", "no-contract", "stray-contract", "no-adapters",
        "no-blocks", "no-trials", "lane", "workload", "no-observations", "stray-subject", "stray-workload", "no-lane",
    ],
)
def test_a_run_that_contradicts_its_plan_is_refused(run, tmp_path, change):
    change(run)
    path = str(saved(run, tmp_path / "run.json"))
    assert cli.main(["compare", path, "--base", "old", "--candidate", "new"]) == 2
    assert cli.main(["export", path]) == 2
    assert cli.main(["run", "--like", path, "--out", str(tmp_path / "again")]) == 2
    save = ["baseline", "save", "main", path, "--subject", "old", "--reason", "x", "--root", str(tmp_path / "root")]
    assert cli.main(save) == 2
    assert not (tmp_path / "root").exists()


class InProcess:
    """A session whose reference runs here. The staging of a run is the committed runs' to show."""

    def __init__(self, suite):
        self.suite = suite

    def call(self, python, script, request):
        assert (script, request["action"]) == ("reference.py", "validate")
        return reference.validate(self.suite, request)


def measured_sums(small_input, tmp_path, wrong_trials):
    """``group_sum`` over five trials whose sums are off in ``wrong_trials``, judged as a run judges them."""
    workload = SUITE.workload("group_sum_10k")
    path, table = small_input
    right = workload.expected[workload.contract](table)
    calls = iter(range(-1, 5))  # The first is the warm-up.

    def plan(state):
        trial = next(calls)
        # A new last digit each time, as another order of the additions gives.
        amount = [v * (1 + trial * 1e-13) for v in right["amount"].to_pylist()]
        total = [v + (trial in wrong_trials) for v in right["total"].to_pylist()]
        return right.set_column(1, "total", pa.array(total)).set_column(3, "amount", pa.array(amount))

    adapter = api.Adapter("fake", workload.contract, lambda ltseq, path: None, plan)
    export = str(tmp_path / "out")
    request = {"dataset": str(path), "warmups": 1, "trials": 5, "export": export}
    o = {"workload": workload.name, "contract": workload.contract, "adapter": "fake", "export": export}
    o |= worker.measure(ltseq, workload, adapter, request)
    assert o["status"] == "measured"
    assert len(o["results"]) == 5
    runner.validate(InProcess(SUITE), Path(), {workload.dataset: path}, [o])
    return o


def test_sums_within_the_tolerance_are_valid_in_every_trial(small_input, tmp_path):
    o = measured_sums(small_input, tmp_path, wrong_trials=())
    assert (o["status"], [r["status"] for r in o["results"]]) == ("valid", ["valid"] * 5)


@pytest.mark.parametrize("wrong", [(0, 1, 2, 3), (2,), (4,)])
def test_one_wrong_trial_suppresses_the_ratio_and_the_baseline(run, small_input, tmp_path, wrong):
    """Only the last result of such a workload used to be judged, so four wrong trials gave a ratio."""
    o = measured_sums(small_input, tmp_path, wrong)
    assert o["status"] == "wrong_result"
    assert [i for i, r in enumerate(o["results"]) if r["status"] == "wrong_result"] == list(wrong)
    assert f"trials {wrong[0] + 1}: column total" in o["reason"]

    run["plan"].update(trials=5, blocks=1, lanes=["equivalent"])
    contract = SUITE.workload("group_sum_10k").contract
    run["suite"]["workloads"]["w"].update(contract=contract, adapters=[{"name": "fake", "contract": contract}])
    run["observations"] = [
        {**observation(label, "equivalent", 0, 0.1), **{k: v for k, v in source.items() if k != "workload"}}
        for label, source in (("old", measured_sums(small_input, tmp_path, ())), ("new", o))
    ]
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"], row["base"]["status"]) == ("wrong_result", None, "valid")
    path = saved(run, tmp_path / "1.json")
    with pytest.raises(subjects.InvalidInput, match="not a baseline"):
        baselines.save(tmp_path, "main", path, "new", reason="x", replace=False)
    baselines.save(tmp_path, "main", path, "old", reason="x", replace=False)


def test_equal_results_are_exported_once(small_input, tmp_path):
    table = small_input[1].select(["id", "value"])
    workload = SUITE.workload("filter_project_10k")
    adapter = api.Adapter("fake", workload.contract, lambda ltseq, path: None, lambda state: table)
    request = {"dataset": "", "warmups": 1, "trials": 3, "export": str(tmp_path / "out")}
    (result,) = worker.measure(ltseq, workload, adapter, request)["results"]
    assert result["trials"] == [0, 1, 2]
    assert [p.name for p in tmp_path.iterdir()] == ["out.0"]


def saved(run, path):
    path.write_text(json.dumps(run))
    return path


def test_a_baseline_is_replaced_and_never_edited(run, tmp_path):
    root, first = tmp_path / "baselines", saved(run, tmp_path / "1.json")
    baselines.save(root, "main", first, "old", reason="first", replace=False)
    with pytest.raises(subjects.InvalidInput, match="--replace"):
        baselines.save(root, "main", first, "new", reason="again", replace=False)
    run["started"] = "later"
    second = baselines.save(root, "main", saved(run, tmp_path / "2.json"), "new", reason="release", replace=True)
    loaded, digest, label = baselines.load(root, "main")
    assert (loaded["started"], digest, label) == ("later", second["run_sha256"], "new")
    entries = baselines.history(root, "main")
    assert [e["reason"] for e in entries] == ["first", "release"]
    assert (root / "main" / f"{entries[0]['run_sha256']}.json").read_bytes() == first.read_bytes()

    current = root / "main" / f"{digest}.json"
    current.chmod(0o644)
    current.write_text(current.read_text() + " ")
    with pytest.raises(subjects.InvalidInput, match="was edited"):
        baselines.load(root, "main")


def test_an_invalid_result_is_no_baseline(run, tmp_path):
    edit(run, "old", status="wrong_result", reason="bad")
    with pytest.raises(subjects.InvalidInput, match="not a baseline"):
        baselines.save(tmp_path, "main", saved(run, tmp_path / "1.json"), "old", reason="x", replace=False)


def test_a_diff_is_reproduced_from_its_runs(run, tmp_path, capsys):
    path = saved(run, tmp_path / "run.json")
    command = ["compare", str(path), "--base", "old", "--candidate", "new"]
    assert cli.main([*command, "--out", str(tmp_path / "diff")]) == 0
    assert (tmp_path / "diff.md").read_text() in capsys.readouterr().out
    assert cli.main([*command, "--check", str(tmp_path / "diff.json")]) == 0
    path.write_text(json.dumps({**run, "started": "edited"}))
    assert cli.main([*command, "--check", str(tmp_path / "diff.json")]) == 1


def test_unusable_inputs_exit_2(run, tmp_path):
    path = saved({**run, "schema": "ltseq-crossver-run/0"}, tmp_path / "run.json")
    assert cli.main(["compare", str(path), "--base", "old", "--candidate", "new"]) == 2
    assert cli.main(["compare", str(tmp_path / "none.json"), "--base", "old", "--candidate", "new"]) == 2
    path = saved(run, tmp_path / "run2.json")
    assert cli.main(["compare", str(path), "--base", "old", "--candidate", "absent"]) == 2


RESULTS = sorted((BENCHMARKS / "crossver" / "results").glob("*/run.json"))


# What a process records and no status depends on. A field that is not here has to be checked.
INFORMATIVE = {
    ("position",),
    ("peak_rss_method",),
    ("threads",),
    ("other_cpu_cores",),
    ("samples", "rss_before_bytes"),
}


def fields(value, path=()):
    """The path of every field of an observation, those of nested records included."""
    for key, inner in value.items() if isinstance(value, dict) else enumerate(value):
        if isinstance(value, dict):
            yield (*path, key)
        if isinstance(inner, dict) or isinstance(inner, list) and inner and isinstance(inner[0], dict):
            yield from fields(inner, (*path, key))


def accepted(run, o):
    """Whether a run is read and the side the observation belonged to is valid."""
    try:
        compare.check_run(run)
    except compare.IncompatibleRun:
        return False
    return compare.side(run, o["subject"], o["lane"], o["workload"])["status"] == "valid"


def with_only(run, o):
    """The run without the observations of other sides, and the place of ``o`` in it."""
    key = [o[k] for k in ("subject", "lane", "workload")]
    kept = [p for p in run["observations"] if [p[k] for k in ("subject", "lane", "workload")] == key]
    return {**run, "observations": kept}, next(i for i, p in enumerate(kept) if p is o)


@pytest.mark.parametrize("lane", compare.LANES)
def test_every_recorded_field_is_checked_or_said_to_be_informative(lane):
    """Fields come from a real record, so one the worker adds later fails here until it is classified."""
    run = json.loads((BENCHMARKS / "crossver" / "results" / "revisions" / "run.json").read_text())
    last = run["plan"]["blocks"] - 1
    o = next(o for o in run["observations"] if (o["lane"], o["block"], o["status"]) == (lane, last, "valid"))
    small, index = with_only(run, o)
    assert accepted(small, o)
    ignored = set()
    for path in fields(o):
        broken = copy.deepcopy(o)
        inner = broken
        for key in path[:-1]:
            inner = inner[key]
        del inner[path[-1]]
        observations = [*small["observations"][:index], broken, *small["observations"][index + 1 :]]
        if accepted({**small, "observations": observations}, o):
            ignored.add(path)
    assert ignored == INFORMATIVE


@pytest.mark.parametrize("path", RESULTS, ids=lambda p: p.parent.name)
def test_no_committed_process_can_leave_the_pin_or_the_contract(path):
    run = json.loads(path.read_text())
    judged = [o for o in run["observations"] if (o["lane"], o["status"]) == ("equivalent", "valid")]
    assert judged
    for o in judged:
        small, index = with_only(run, o)
        if not accepted(small, o):
            continue  # Another block of it failed.
        for change in (
            {"engine": None},
            {"engine": {**o["engine"], "target_partitions": 77}},
            {"engine": {**o["engine"], "batch_size": 77}},
            {"contract": "another/1"},
            {"adapter": "another"},
        ):
            observations = [*small["observations"][:index], {**o, **change}, *small["observations"][index + 1 :]]
            assert not accepted({**small, "observations": observations}, o), (o["block"], o["workload"], change)


@pytest.mark.parametrize("path", RESULTS, ids=lambda p: p.parent.name)
def test_the_committed_diffs_are_what_their_runs_give(path):
    diffs = sorted(path.parent.glob("diff-*.json"))
    assert diffs
    for diff_path in diffs:
        diff = json.loads(diff_path.read_text())
        base, candidate = diff["base"]["label"], diff["candidate"]["label"]
        command = ["compare", str(path), "--base", base, "--candidate", candidate, "--check", str(diff_path)]
        assert cli.main(command) == 0
        assert diff_path.with_suffix(".md").read_text() == compare.render(diff)
