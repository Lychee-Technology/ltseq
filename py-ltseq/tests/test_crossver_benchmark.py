"""The cross-version benchmark harness (``benchmarks/crossver``, #599).

No test here builds a wheel or installs an environment: they check the
decisions the harness makes (what an input is, whether an import may be
trusted, when a ratio may be given) and that the foundation suite's adapters
answer their contracts on this checkout.
"""

from __future__ import annotations

import base64
import copy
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

from crossver import api, baselines, cli, compare, content, faults, runner, stats, subjects, worker  # noqa: E402

SUITE = runner.load_suite("foundation")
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


@pytest.mark.parametrize("workload, adapter", [pytest.param(w, a, id=f"{w.name}-{a.name}") for w in SMALL for a in w.adapters])
def test_every_adapter_answers_its_contract(small_input, tmp_path, workload, adapter):
    """A PR that changes an API this suite calls fails here, not in the next measurement."""
    path, table = small_input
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
    with pa.memory_map(request["export"]) as source:
        actual = pa.ipc.open_file(source).read_all()
    expected = workload.expected[adapter.contract](table)
    assert expected.num_rows
    assert content.difference(actual, expected, ordered=workload.ordered, float_rel_tol=workload.float_rel_tol) is None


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


def observation(subject, lane, block, wall, **overrides):
    samples = {name: [wall, wall * 1.1] for name in (*compare.METRICS, "rows")}
    return {
        "block": block,
        "position": 0,
        "lane": lane,
        "workload": "w",
        "subject": subject,
        "status": "valid",
        "adapter": "a",
        "contract": "c/1",
        "engine": dict(ENGINE),
        "setup_s": 0.001,
        "samples": samples,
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
            "workloads": {"w": {"dataset": "d"}},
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


def edit(run, label, **overrides):
    """Change the observations of one subject in both lanes."""
    for o in run["observations"]:
        if o["subject"] == label:
            o.update(overrides)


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


@pytest.mark.parametrize("status", ["execution_failure", "wrong_result", "unsupported", "unverified"])
@pytest.mark.parametrize("label", ["old", "new"])
def test_an_invalid_side_suppresses_every_ratio(run, status, label):
    # One bad block is enough: the others ran the same build.
    bad = next(o for o in run["observations"] if o["subject"] == label and o["lane"] == "equivalent")
    bad.update(status=status, reason="why")
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"]) == (status, None)
    assert "why" in row["reasons"][0]
    assert "suppressed" in compare.render(diff_of(run))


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
    edit(run, "new", engine={**ENGINE, "batch_size": 1024})
    lanes = diff_of(run)["lanes"]
    assert lanes["equivalent"][0]["status"] == "environment_mismatch"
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
        o.update(status="wrong_result", reason="bad")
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
