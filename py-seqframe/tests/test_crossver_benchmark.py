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
import os
import subprocess
import sys
import threading
import types
import zipfile
import zlib
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import seqframe

BENCHMARKS = Path(__file__).resolve().parents[2] / "benchmarks"
if str(BENCHMARKS) not in sys.path:
    sys.path.insert(0, str(BENCHMARKS))

from crossver import (
    api,
    baselines,
    catalog,
    cli,
    compare,
    content,
    faults,
    host,
    output,
    record,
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


def make_wheel(path: Path, *, name: str = "seqframe", extensions: tuple[str, ...] | None = None) -> Path:
    """A wheel with the shape of SeqFrame's, or of an earlier build's, and nothing that runs."""
    table = api.PACKAGES.get(name, "SeqFrame")
    extensions = (f"{name}_core.abi3.so",) if extensions is None else extensions
    files = {f"{name}/__init__.py": f"class {table}: pass\n".encode(), **{f"{name}/{e}": b"\x7fELF " + e.encode() for e in extensions}}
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


WHEEL = "seqframe-9.9-cp313-abi3-linux_x86_64.whl"


def test_a_wheel_is_known_by_its_digest_and_not_by_its_name(tmp_path):
    store = subjects.Store(tmp_path / "store")
    good = make_wheel(tmp_path / WHEEL)
    subject = subjects.resolve(store, tmp_path, f"a=wheel:{good}", print)
    assert subject["wheel_sha256"] == hashlib.sha256(good.read_bytes()).hexdigest()
    assert subject["version"] == "9.9"
    assert subject["extension"] == "seqframe/seqframe_core.abi3.so"
    # Nothing in a wheel says which commit it came from.
    assert subject["commit"] is None
    assert "not recorded" in subject["build_note"]
    again = subjects.resolve(store, tmp_path, f"b=wheel-sha256:{subject['wheel_sha256']}", print)
    assert again["extension_sha256"] == subject["extension_sha256"]


def test_a_wheel_this_store_built_has_its_commit(tmp_path):
    store = subjects.Store(tmp_path / "store")
    good = make_wheel(tmp_path / WHEEL)
    recipe = {"commit": "c" * 40}
    record = {**recipe, "wheel_sha256": subjects.sha256_file(good)}
    output.keep(store.root / "builds" / f"{subjects.recipe_key(recipe)}.json", output.to_json(record))
    assert subjects.resolve(store, tmp_path, f"a=wheel:{good}", print)["commit"] == "c" * 40
    other = {"commit": "d" * 40}
    output.keep(store.root / "builds" / f"{subjects.recipe_key(other)}.json", output.to_json({**record, **other}))
    assert subjects.resolve(store, tmp_path, f"a=wheel:{good}", print)["commit"] is None


def test_renaming_a_wheel_never_changes_the_install_path(tmp_path):
    store = subjects.Store(tmp_path / "store")
    alias = make_wheel(tmp_path / "base.whl")
    subject = subjects.resolve(store, tmp_path, f"a=wheel:{alias}", print)
    digest = subject["wheel_sha256"]
    assert subject["requested"]["value"] == subject["wheel"] == "base.whl"
    path = store.wheel_path(digest)
    assert path.name == WHEEL
    path.rename(path.with_name(alias.name))  # An old store with only the alias.
    assert store.wheel_path(digest) == path
    assert store.add_wheel(alias.rename(tmp_path / WHEEL))["wheel_sha256"] == digest
    assert store.wheel_path(digest).read_bytes() == (tmp_path / WHEEL).read_bytes()


def test_wheel_names_preserve_compatibility_and_cannot_escape_the_store():
    assert subjects.wheel_filename("seqframe", "1.0", ["py3-none-any", "py2-none-any"], "1") == "seqframe-1.0-1-py2.py3-none-any.whl"
    for tags in ([], ["py3-none-../../x"], ["cp313-cp313-any", "cp314-cp314-any"]):
        with pytest.raises(subjects.InvalidInput):
            subjects.wheel_filename("seqframe", "1.0", tags, None)


def test_an_edited_stored_wheel_is_refused(tmp_path):
    store = subjects.Store(tmp_path / "store")
    digest = store.add_wheel(make_wheel(tmp_path / WHEEL))["wheel_sha256"]
    stored = store.wheel_path(digest)
    stored.chmod(0o644)
    stored.write_bytes(stored.read_bytes() + b"x")
    with pytest.raises(subjects.InvalidInput, match="was changed"):
        store.wheel_path(digest)


def test_a_changed_stored_wheel_is_not_taken_for_the_added_one(tmp_path):
    store = subjects.Store(tmp_path / "store")
    good = make_wheel(tmp_path / WHEEL)
    stored = store.wheel_path(store.add_wheel(good)["wheel_sha256"])
    store.add_wheel(good)  # The same bytes again are no conflict.
    stored.chmod(0o644)
    stored.write_bytes(changed := good.read_bytes() + b"x")
    with pytest.raises(output.OutputExists, match="not what its name says"):
        store.add_wheel(good)
    assert stored.read_bytes() == changed


def test_records_of_one_commit_are_as_good_as_one_and_a_saved_commit_chooses(tmp_path):
    store = subjects.Store(tmp_path / "store")
    digest = store.add_wheel(make_wheel(tmp_path / WHEEL))["wheel_sha256"]

    def add(commit, rustc):
        recipe = {"commit": commit * 40, "rustc": rustc}
        path = store.root / "builds" / f"{subjects.recipe_key(recipe)}.json"
        output.keep(path, output.to_json({**recipe, "wheel_sha256": digest}))

    def commit(saved=None):
        logged.clear()
        text = f"a=wheel-sha256:{digest}"
        return subjects.resolve_all(store, tmp_path, [text], logged.append, {"a": saved})[0]["commit"]

    logged = []
    add("c", "1")
    add("c", "2")
    assert commit() == commit("c" * 40) == "c" * 40 and not logged
    assert commit("e" * 40) == "c" * 40  # The same bytes, but not without a word.
    assert "e" * 40 in logged[0] and "c" * 40 in logged[0]
    add("d", "1")
    assert commit() is None
    assert commit("d" * 40) == "d" * 40
    assert commit("e" * 40) is None and "e" * 40 in logged[0]  # Nothing here says so.


def test_a_wheel_with_damaged_compressed_data_is_refused(tmp_path, capsys):
    good, bad = make_wheel(tmp_path / "good.whl"), tmp_path / WHEEL
    with zipfile.ZipFile(good) as source, zipfile.ZipFile(bad, "w", zipfile.ZIP_DEFLATED) as wheel:
        for name in source.namelist():
            wheel.writestr(name, source.read(name) * (50 if name.endswith(".so") else 1))
        member = next(i for i in wheel.infolist() if i.filename.endswith(".so"))
    data = bytearray(bad.read_bytes())
    data[member.header_offset + 30 + len(member.filename)] = 0xFF  # No deflate block begins so.
    bad.write_bytes(data)
    with pytest.raises(zlib.error), zipfile.ZipFile(bad) as wheel:
        wheel.read(member.filename)
    command = ["run", "--subject", f"a=wheel:{bad}", "--out", str(tmp_path / "out")]
    assert cli.main(["--store", str(tmp_path / "store"), *command]) == 2
    assert "not a readable wheel" in capsys.readouterr().err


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


def test_a_build_from_before_the_rename_is_a_subject_too(tmp_path):
    """v0.1.0 is the distribution `ltseq` (#606), and comparing with it is what the harness is for."""
    path = make_wheel(tmp_path / "any-name.whl", name="ltseq")
    identity = subjects.read_wheel(path)
    assert identity["wheel"] == "ltseq-9.9-cp313-abi3-linux_x86_64.whl"
    assert identity["extension"] == "ltseq/ltseq_core.abi3.so"
    site = tmp_path / "site-packages"
    with zipfile.ZipFile(path) as wheel:
        wheel.extractall(site)
    assert worker.package_problems("ltseq", identity["files"], site, [str(site)]) == []
    assert subjects.read_wheel(faults.make(path, tmp_path / "faults")["behaviour"])["extension"] == identity["extension"]
    # Each name with its own table class, so an adapter cannot reach for the other's.
    for name, table in api.PACKAGES.items():
        package = types.ModuleType(name)
        setattr(package, table, object())
        assert api.table_class(package) is getattr(package, table)


def test_wheels_of_another_shape_are_refused(tmp_path):
    with pytest.raises(subjects.InvalidInput, match="not seqframe or ltseq"):
        subjects.read_wheel(make_wheel(tmp_path / "other.whl", name="other"))
    with pytest.raises(subjects.InvalidInput, match="holds 2 seqframe_core extensions"):
        subjects.read_wheel(make_wheel(tmp_path / WHEEL, extensions=("seqframe_core.abi3.so", "seqframe_core.cpython-313.so")))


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


@pytest.mark.parametrize("kind, value", [("commit", "HEAD"), ("commit", "moving"), ("tag", "moving"), ("tag", "light")])
def test_a_revision_that_moves_while_it_is_read_keeps_one_identity(repo, monkeypatch, kind, value):
    root, git = repo

    def commit_and_name(content):
        (root / "file").write_text(content)
        git("add", "file")
        git("commit", "-q", "-m", content)
        git("branch", "-f", "moving")
        git("tag", "-f", "-a", "moving", "-m", content)
        git("tag", "-f", "light")

    commit_and_name("before")
    # `git rev-parse moving` alone would prefer the tag, as a commit: subject does.
    named = f"refs/tags/{value}" if kind == "tag" else value
    before = {"commit": git("rev-parse", "HEAD"), "tree": git("rev-parse", "HEAD^{tree}")}
    if kind == "tag":
        before["tag_object"] = git("rev-parse", named)
    calls = []

    def run_then_move(command, **options):
        done = run(command, **options)
        calls.append(command)
        commit_and_name(f"after {len(calls)}")
        return done

    run = subjects.run
    monkeypatch.setattr(subjects, "run", run_then_move)
    assert subjects.resolve_commit(root, kind, value) == before
    # The name did move, to another tree.
    assert git("rev-parse", f"{named}^{{tree}}") != before["tree"]


@pytest.mark.parametrize("kind, value", [("tag", "only-a-branch"), ("commit", "nowhere"), ("commit", "--all"), ("commit", "^HEAD")])
def test_unknown_revisions_are_refused(repo, kind, value):
    with pytest.raises(subjects.InvalidInput):
        subjects.resolve_commit(repo[0], kind, value)


def test_all_revisions_are_pinned_before_any_build(repo, tmp_path, monkeypatch):
    root, git = repo
    before = git("rev-parse", "HEAD")
    first = git("rev-parse", "v1^{commit}")
    store = subjects.Store(tmp_path / "store")
    wheel = store.add_wheel(make_wheel(tmp_path / WHEEL))

    def build(store, repo, resolved, log):
        git("commit", "-q", "--allow-empty", "-m", "next")
        git("tag", "-f", "v1")
        return {**resolved, "wheel_sha256": wheel["wheel_sha256"]}

    monkeypatch.setattr(subjects, "build", build)
    runs = subjects.resolve_all(store, root, ["a=commit:HEAD", "b=commit:HEAD", "c=tag:v1"], print)
    assert [s["commit"] for s in runs] == [before, before, first]


@pytest.mark.parametrize("text", ["wheel:absent.whl", f"wheel-sha256:{'0' * 64}"])
def test_all_wheels_are_checked_before_any_build(repo, tmp_path, monkeypatch, text):
    monkeypatch.setattr(subjects, "build", lambda *args: pytest.fail("built"))
    with pytest.raises(subjects.InvalidInput):
        subjects.resolve_all(subjects.Store(tmp_path / "store"), repo[0], ["a=commit:HEAD", f"b={text}"], print)


def test_git_uses_the_requested_repository_and_original_objects(repo, tmp_path, monkeypatch):
    root, git = repo
    before = subjects.resolve_commit(root, "commit", "HEAD")
    (root / "new").touch()
    git("add", "new")
    git("commit", "-qm", "new")
    git("replace", before["commit"], "HEAD")
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "absent"))
    assert subjects.resolve_commit(root, "commit", before["commit"]) == before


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
            assert "CC" not in options["env"]
            make_wheel(Path(command[-1]) / WHEEL)
        return "stated"

    monkeypatch.setattr(subjects, "run", run)
    monkeypatch.setenv("RUSTFLAGS", "-Ctarget-cpu=native")
    monkeypatch.setenv("CC", "another-compiler")
    store = subjects.Store(tmp_path / "store")
    for revision in ("HEAD", "HEAD~1", "HEAD"):
        subject = subjects.resolve(store, root, f"a=commit:{revision}", lambda message: None)
        assert subject["commit"] == git("rev-parse", revision)
    assert len(set(targets)) == len(targets) == 2  # The third is the first's, from its record.


def test_two_builds_of_one_recipe_at_once_leave_each_other_alone(tmp_path, repo, monkeypatch):
    """Both used one directory, which each of them deleted under the other. The first to finish is recorded."""
    root, git = repo
    (root / "Cargo.toml").write_text("[profile.release]\n")
    git("add", "Cargo.toml")
    git("commit", "-q", "-m", "three")
    store, execute = subjects.Store(tmp_path / "store"), subjects.run
    resolved = subjects.resolve_commit(root, "commit", "HEAD")
    compiling, first_is_done = threading.Barrier(2, timeout=30), threading.Event()
    made = {}

    def run(command, **options):
        if command[0] == "git" or command[0] == "tar":
            return execute(command, **options)
        if "maturin" in command:
            name = threading.current_thread().name
            out, target = Path(command[-1]), Path(options["env"]["CARGO_TARGET_DIR"])
            target.mkdir(parents=True)
            (target / name).touch()
            compiling.wait()  # Neither has found a record, and both have set up.
            if name.startswith("second"):
                assert first_is_done.wait(30)  # With its cleanup.
            assert [p.name for p in target.iterdir()] == [name]
            assert (options["cwd"] / "Cargo.toml").exists()
            # One recipe can give two wheels.
            made[name] = subjects.sha256_file(make_wheel(out / WHEEL, extensions=(f"seqframe_core.{name}.so",)))
        return "stated"

    def build():
        return subjects.build(store, root, resolved, lambda message: None)

    monkeypatch.setattr(subjects, "run", run)
    with ThreadPoolExecutor(1, "first") as one, ThreadPoolExecutor(1, "second") as other:
        first, second = one.submit(build), other.submit(build)
        built = first.result(60)
        first_is_done.set()
        assert second.result(60) == built
    assert len(set(made.values())) == 2
    assert built["wheel_sha256"] == made["first_0"]
    assert [json.loads(p.read_text()) for p in (store.root / "builds").iterdir()] == [built]
    assert list((store.root / "src").iterdir()) == []


@pytest.fixture
def two_builds(repo, tmp_path, monkeypatch):
    """A store that built HEAD and HEAD~1 into wheels of their own, and what to call after each compilation."""
    root, git = repo
    (root / "Cargo.toml").write_text("[profile.release]\n")
    git("add", "Cargo.toml")
    git("commit", "-q", "-m", "three")
    git("commit", "-q", "--allow-empty", "-m", "four")
    store, execute, compiled = subjects.Store(tmp_path / "store"), subjects.run, []

    def run(command, **options):
        if command[0] == "git" or command[0] == "tar":
            return execute(command, **options)
        if "maturin" in command:
            make_wheel(Path(command[-1]) / WHEEL, extensions=(f"seqframe_core.{len(compiled)}.so",))
            compiled.append(options["cwd"])
            for act in after_compiling:
                act()
        return "stated"

    def resolve(text):
        return subjects.resolve(store, root, f"a={text}", lambda message: None)

    after_compiling = []
    monkeypatch.setattr(subjects, "run", run)
    built = [resolve(f"commit:{git('rev-parse', revision)}") for revision in ("HEAD", "HEAD~1")]
    assert built[0]["commit"] != built[1]["commit"] and built[0]["wheel_sha256"] != built[1]["wheel_sha256"]
    recipes = [{k: v for k, v in s["build"].items() if k != "wheel_sha256"} for s in built]
    paths = [store.root / "builds" / f"{subjects.recipe_key(recipe)}.json" for recipe in recipes]
    assert sorted(paths) == sorted((store.root / "builds").iterdir())
    return resolve, built, paths, after_compiling


def test_exchanged_build_records_are_refused(two_builds):
    """Each is whole and its wheel is there, so one commit's wheel was measured as the other's."""
    resolve, built, (one, other), _ = two_builds
    spare = one.with_suffix(".spare")
    one.rename(spare)
    other.rename(one)
    spare.rename(other)
    for subject in built:
        for text in (f"commit:{subject['commit']}", f"wheel-sha256:{subject['wheel_sha256']}"):
            with pytest.raises(subjects.InvalidInput, match="not the record of the build it is named after"):
                resolve(text)


def test_a_build_record_copied_over_another_is_refused(two_builds):
    resolve, built, (one, other), _ = two_builds
    one.unlink()
    one.write_bytes(other.read_bytes())
    # The wheel whose record is gone would otherwise pass for one that was not built here.
    for text in (f"commit:{built[0]['commit']}", *(f"wheel-sha256:{s['wheel_sha256']}" for s in built)):
        with pytest.raises(subjects.InvalidInput, match="not the record of the build it is named after"):
            resolve(text)
    assert resolve(f"commit:{built[1]['commit']}") == built[1]
    one.unlink()  # As the refusal says.
    assert resolve(f"commit:{built[0]['commit']}")["commit"] == built[0]["commit"]


def test_missing_wheel_names_the_record_to_remove(two_builds):
    resolve, built, (one, _), _ = two_builds
    wheel = only(one.parents[1] / "wheels" / built[0]["wheel_sha256"], "*.whl")
    wheel.unlink()
    with pytest.raises(subjects.InvalidInput, match="delete this record") as error:
        resolve(f"commit:{built[0]['commit']}")
    assert str(one) in str(error.value)


def test_another_builds_record_that_appears_during_a_build_is_refused(two_builds):
    resolve, built, (one, other), after_compiling = two_builds
    one.unlink()
    after_compiling.append(lambda: one.write_bytes(other.read_bytes()))
    with pytest.raises(subjects.InvalidInput, match="not the record of the build it is named after"):
        resolve(f"commit:{built[0]['commit']}")


@pytest.mark.parametrize("text", ["", "[]", "{", '{"commit": "c"}'])
def test_a_broken_build_record_is_refused(two_builds, text):
    resolve, built, (one, _), _ = two_builds
    one.unlink()
    one.write_text(text)
    for asked in (f"commit:{built[0]['commit']}", f"wheel-sha256:{built[0]['wheel_sha256']}"):
        with pytest.raises(subjects.InvalidInput, match="build record|record of the build"):
            resolve(asked)


def test_an_environment_is_made_by_one_process_at_a_time(tmp_path, monkeypatch):
    """The second to come deleted the environment that the first was still installing."""
    store = subjects.Store(tmp_path / "store")
    digest = store.add_wheel(make_wheel(tmp_path / WHEEL))["wheel_sha256"]
    commands, others = [], []

    def run(command, **options):
        commands.append(command[1:3])
        if command[1] == "venv":
            (command[-1] / "bin").mkdir(parents=True)
            (command[-1] / "bin" / "python").touch()
            if not others:
                others.append(pool.submit(subjects.environment, store, digest))
                wait(others, timeout=0.5)  # Time enough to do harm.
        else:
            assert command[command.index("--python") + 1].exists()
        return ""

    monkeypatch.setattr(subjects, "run", run)
    with ThreadPoolExecutor(1) as pool:
        python = subjects.environment(store, digest)
        assert others[0].result(60) == python
    assert python.exists()
    assert [c[0] for c in commands] == ["venv", "pip", "pip", "pip"]
    python.unlink()
    assert subjects.environment(store, digest).is_file()
    assert [c[0] for c in commands] == ["venv", "pip", "pip", "pip"] * 2


@pytest.mark.parametrize("damage", [lambda p: p.unlink(), lambda p: (p.chmod(0o644), p.write_bytes(b"x"))], ids=["missing", "changed"])
def test_a_damaged_store_is_not_a_build_that_cannot_be_installed(tmp_path, monkeypatch, damage):
    store = subjects.Store(tmp_path / "store")
    digest = store.add_wheel(make_wheel(tmp_path / WHEEL))["wheel_sha256"]

    def run(command, **options):
        if "--no-deps" in command:
            raise subjects.InvalidInput("no matching platform")
        return ""

    monkeypatch.setattr(subjects, "run", run)
    with pytest.raises(subjects.EnvironmentMismatch, match="no matching platform"):
        subjects.environment(store, digest)
    damage(store.wheel_path(digest))
    with pytest.raises(subjects.InvalidInput):
        subjects.environment(store, digest)


def test_every_build_compiles_the_commits_own_sources(repo, tmp_path, monkeypatch):
    """A retry, or a rebuild with a new compiler, took the earlier attempt's sources as they had become."""
    root, git = repo
    committed = {"Cargo.toml": "[profile.release]\n", "src/lib.rs": "// committed\n"}
    (root / "src").mkdir()
    for name, text in committed.items():
        (root / name).write_text(text)
    git("add", ".")
    git("commit", "-q", "-m", "three")
    store = subjects.Store(tmp_path / "store")
    compiled = []
    compiler = "one"
    execute = subjects.run

    def sources(directory):
        return {str(p.relative_to(directory)): p.read_text() for p in directory.rglob("*") if p.is_file()}

    def change(directory):
        (directory / "src").mkdir(parents=True, exist_ok=True)
        (directory / "Cargo.toml").write_text("[profile.release]\nopt-level = 0\n")
        (directory / "src" / "lib.rs").write_text("// changed\n")
        (directory / "build.rs").write_text("// added\n")

    def run(command, **options):
        if command[0] == "git" or command[0] == "tar":
            return execute(command, **options)
        if "maturin" in command:
            compiled.append(sources(options["cwd"]))
            change(options["cwd"])
            if len(compiled) == 1:
                raise subjects.InvalidInput("the first attempt fails")
            out = Path(command[-1])
            out.mkdir(parents=True)
            make_wheel(out / WHEEL)
        return compiler

    monkeypatch.setattr(subjects, "run", run)
    # Where the harness once kept a commit's sources for the next build.
    change(store.root / "src" / git("rev-parse", "HEAD"))

    def resolve():
        return subjects.resolve(store, root, "a=commit:HEAD", lambda message: None)

    with pytest.raises(subjects.InvalidInput, match="the first attempt fails"):
        resolve()
    retried = resolve()
    assert resolve() == retried
    assert len(compiled) == 2  # A completed build is reused.
    compiler = "two"
    rebuilt = resolve()
    assert compiled == [committed] * 3
    assert rebuilt["build"]["rustc"] == "two"
    for subject in (retried, rebuilt):
        assert subject["commit"] == git("rev-parse", "HEAD")
        assert subject["build"]["release_profile"] == {}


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
    config = tmp_path / "home" / "config"
    config.write_text('[env]\nSECRET = "other"\n')
    changed = subjects.cargo_configuration(tmp_path / "source")
    assert "build" not in changed and changed["env_sha256"] != kept["env_sha256"]
    assert "other" not in json.dumps(changed)
    config.write_text('include = ["more.toml"]\n')
    with pytest.raises(subjects.InvalidInput, match="includes"):
        subjects.cargo_configuration(tmp_path / "source")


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
    (site / "seqframe" / "__pycache__").mkdir()
    (site / "seqframe" / "__pycache__" / "x.pyc").touch()
    assert worker.package_problems("seqframe", files, site, [str(tmp_path / "elsewhere"), str(site)]) == []


def test_a_checkout_on_the_path_is_refused(installed, tmp_path):
    site, files = installed
    checkout = tmp_path / "py-seqframe"
    (checkout / "seqframe").mkdir(parents=True)
    # Refused after site-packages too, where it would not even win the import.
    for path in ([str(checkout), str(site)], [str(site), str(checkout)]):
        assert "also holds seqframe" in worker.package_problems("seqframe", files, site, path)[0]


def test_changed_missing_and_added_files_are_refused(installed):
    site, files = installed
    (site / "seqframe" / "seqframe_core.abi3.so").write_bytes(b"another build")
    (site / "seqframe" / "__init__.py").unlink()
    (site / "seqframe" / "extra.py").touch()
    assert worker.package_problems("seqframe", files, site, [str(site)]) == [
        "seqframe/__init__.py is missing from the environment",
        "seqframe/extra.py is not in the wheel",
        "seqframe/seqframe_core.abi3.so differs from the wheel's",
    ]


def test_a_worker_refuses_the_checkouts_own_build(tmp_path):
    """This environment imports the checkout, so it stands for the accident the check is for."""
    request = {
        "suite_module": "crossver.suites.foundation",
        "identity": {"version": seqframe.__version__, "extension": "seqframe/seqframe_core.abi3.so", "files": {}},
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
    if worker.choose_adapter(seqframe, api.Workload(**{**vars(workload), "adapters": (adapter,)}), None)[0] is None:
        pytest.skip("this build does not support the adapter, by design of its probe")
    request = {"dataset": str(path), "warmups": 1, "trials": 2, "export": str(tmp_path / "out.arrow")}
    context, _, reason = worker.layout(seqframe, {"target_partitions": 2, "batch_size": 512})
    assert reason == ""
    with context:
        answer = worker.measure(seqframe, workload, adapter, request)
    assert answer["status"] == "measured"
    # What the worker writes is what the definition of a run asks for, so neither can change alone.
    place = {"block": 0, "position": 0, "lane": "defaults", "workload": workload.name, "subject": "a", "status": "valid"}
    ran = {"adapter": adapter.name, "contract": adapter.contract, "engine": worker.layout(seqframe, None)[1]}
    verdicts = [{**r, "status": "valid"} for r in answer["results"]]
    assert list(record.OBSERVATION["valid"]({**answer, **place, **ran, "results": verdicts}, "")) == []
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
    assert worker.choose_adapter(seqframe, pattern, None)[0].name == "declared"
    tail = SUITE.workload("sort_tail")
    assert worker.choose_adapter(seqframe, tail, tail.contract)[0].name == "tail"


def test_a_build_without_the_api_is_unsupported():
    for name, table in api.PACKAGES.items():
        bare = types.ModuleType(name)
        setattr(bare, table, object)
        adapter, reason = worker.choose_adapter(bare, SUITE.workload("sort_tail"), None)
        assert adapter is None
        assert f"{table}.tail" in reason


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


def test_a_catalog_dataset_is_prepared_by_one_process_at_a_time(repo, manifest, prepare, monkeypatch):
    dataset = commit_catalog(repo, manifest)
    execute, others = catalog.run, []

    def run(command, **options):
        if command[0] == "uv":
            assert not others  # The second to come finds the file.
            others.append(pool.submit(prepare, dataset))
            wait(others, timeout=0.5)
        return execute(command, **options)

    monkeypatch.setattr(catalog, "run", run)
    with ThreadPoolExecutor(1) as pool:
        path, described, how = prepare(dataset)
        again, same, replayed = others[0].result(60)
    assert (again, same) == (path, described)
    assert (how["from_prepared_cache"], replayed["from_prepared_cache"]) == (False, True)


def test_an_incomplete_catalog_tree_is_not_a_cache_hit(repo, manifest, tmp_path, monkeypatch):
    dataset = commit_catalog(repo, manifest)
    store = subjects.Store(tmp_path / "store")
    # A commit object alone can pass cat-file -e even though none of its trees exist.
    repository = store.root / "catalog.git"
    subjects.run(["git", "init", "--bare", repository])
    commit = subprocess.check_output(["git", "-C", repo[0], "cat-file", "commit", dataset.commit])
    oid = subprocess.check_output(["git", "-C", repository, "hash-object", "-w", "-t", "commit", "--stdin"], input=commit)
    assert oid.decode().strip() == dataset.commit
    monkeypatch.setenv("GIT_DIR", str(repo[0] / ".git"))
    with pytest.raises(subjects.InvalidInput, match="incomplete catalog tree") as error:
        catalog.pinned_repository(store, dataset, None, True)
    assert str(repository) in str(error.value)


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
    monkeypatch.setattr(runner, "load_suite", lambda *args: api.Suite("s", 1, (dataset,), (workload,)))
    monkeypatch.setattr(runner, "environment", lambda *args: Path("python"))
    monkeypatch.setattr(runner.Session, "call", lambda *args: pytest.fail("a process was started"))
    plan = {"lanes": ["equivalent"], "workloads": [workload.name], "blocks": 1, "warmups": 1, "trials": 1}
    options = runner.DataOptions(cache=tmp_path / "cache", offline=True)
    subject = {"label": "a", "wheel_sha256": "0" * 64}
    with (
        pytest.raises(subjects.InvalidInput, match="the prepared file"),
        closing(runner.Session("public", subjects.Store(tmp_path / "store"), tmp_path, 9)) as session,
    ):
        runner.execute(session, [subject], plan, print, options)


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


def test_floating_equality_distinguishes_null_from_nan():
    table = pa.table({"x": [float("nan"), None, -0.0]})
    same = pa.table({"x": [-float("nan"), None, 0.0]})
    changed = pa.table({"x": [None, float("nan"), 0.0]})
    assert content.digest(table) == content.digest(same) != content.digest(changed)
    for tolerance in (None, 1e-9):
        assert content.difference(table, same, ordered=True, float_rel_tol=tolerance) is None
        assert content.difference(table, changed, ordered=True, float_rel_tol=tolerance)


@pytest.mark.parametrize("kind", [pa.date32(), pa.timestamp("ms"), pa.decimal128(5, 2)], ids=str)
def test_wrong_column_types_reach_the_reference(kind):
    table = pa.table({"x": pa.array([1, None], type=kind)})
    assert content.digest(table) != content.digest(table.slice(1))
    assert "columns are" in content.difference(table, pa.table({"x": [1, None]}), ordered=True)


# --- Comparison ---------------------------------------------------------------


ENGINE = {"target_partitions": 4, "batch_size": 8192, "default_target_partitions": 8, "default_batch_size": 8192}
DEFAULT_ENGINE = {**ENGINE, "target_partitions": 8}
DECLARED = {
    "dataset": "d",
    "contract": "c/1",
    "ordered": True,
    "float_rel_tol": None,
    "adapters": [
        {"name": n, "contract": c, "terminal": "stream", "requires": []} for n, c in (("a", "c/1"), ("b", "c/1"), ("a", "c/0"))
    ],
}
FILE = {
    "origin": "generated",
    "generator_version": 1,
    "seed": 1,
    "rows": 1000,
    "schema": [["id", "int64"]],
    "physical_layout": {"format": "parquet", "files": 1, "row_group_rows": 100, "compression": "snappy", "writer": "w"},
    "sha256": "1" * 64,
    "content_sha256": "2" * 64,
}


def observation(subject, lane, block, wall, **overrides):
    samples = {name: [wall, wall * 1.1] for name in record.METRICS}
    samples |= {"plan_s": [0.0, 0.0], "peak_rss_bytes": [9, 9], "rss_before_bytes": [8, 8], "rows": [5, 5]}
    return {
        "block": block,
        "position": record.order(["old", "new"], block).index(subject) if subject in ("old", "new") else 0,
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
        "peak_rss_method": record.RESET,
        "threads": 4,
        "other_cpu_cores": 0.0,
        **overrides,
    }


def make_subject(label, digest):
    """A wheel from elsewhere: nothing is known of its commit or its build."""
    return {
        "label": label,
        "requested": {"kind": "wheel", "value": "x.whl"},
        "commit": None,
        "tag_object": None,
        "version": "1",
        "wheel": "x.whl",
        "wheel_sha256": digest * 64,
        "wheel_tags": ["any"],
        "wheel_generator": "maturin",
        "extension": "seqframe/seqframe_core.abi3.so",
        "extension_sha256": digest * 64,
        "build": None,
        "build_note": "not built here",
        "status": "ready",
        "reason": None,
        "interpreter": {"python": "3.13.0", "implementation": "CPython", "dependencies": {"pyarrow": "26.0.1"}},
    }


def build_here(subject, kind="commit"):
    """Make it a revision this harness built."""
    build = {
        "commit": "c" * 40,
        "tree": "d" * 40,
        **dict.fromkeys(("rustc", "cargo", "maturin", "command"), "stated"),
        "release_profile": {},
        "rustflags": None,
        "cargo_configuration": {},
        "wheel_sha256": subject["wheel_sha256"],
    }
    tag = "f" * 40 if kind == "tag" else None
    subject.update(requested={"kind": kind, "value": "v1"}, commit="c" * 40, tag_object=tag, build=build, build_note=None)


@pytest.fixture
def run():
    """A saved run of `old` and `new`, the latter twice as fast."""
    return {
        "schema": record.RUN_SCHEMA,
        "started": "2026-12-24T20:48:14+00:00",
        "suite": {
            "id": "s",
            "version": 1,
            "interface": api.INTERFACE_VERSION,
            "sha256": "0" * 64,
            "datasets": {"d": copy.deepcopy(FILE)},
            "workloads": {"w": copy.deepcopy(DECLARED)},
        },
        "preparation": {},
        "requirements_sha256": "3" * 64,
        "controller": {"python": "3.13.0"},
        "host": {
            "cpu_model": "cpu",
            "cpu_flags": ["avx"],
            "machine": "x86_64",
            "logical_cpus": 2,
            "usable_cpus": [0, 1],
            "cpu_governor": "none exposed",
            "memory_bytes": 1,
            "os": "os",
            "kernel": "k",
        },
        "plan": {
            "lanes": list(record.LANES),
            "workloads": ["w"],
            "blocks": 2,
            "warmups": 1,
            "trials": 2,
            "pin": {"target_partitions": 4, "batch_size": 8192},
            "cpus": None,
        },
        "subjects": {label: make_subject(label, digest) for label, digest in (("old", "a"), ("new", "b"))},
        "observations": [
            observation(label, lane, block, wall)
            for label, wall in (("old", 0.2), ("new", 0.1))
            for lane in record.LANES
            for block in range(2)
        ],
    }


def read(run):
    """The run as every command gets it: from the bytes of a file."""
    return record.Run(json.dumps(run).encode())


def diff_of(run, other=None, base="old", candidate="new"):
    return compare.compare(read(run), base, read(other or run), candidate)


def settle(o, **overrides):
    """Give one observation the shape of another outcome, that of its trials' results included."""
    status = overrides.get("status")
    if status in record.JUDGED and status != "valid":
        # Another verdict is of another result.
        judged = {"sha256": {"wrong_result": "7", "unverified": "8"}[status] * 64, "status": status, "reason": overrides["reason"]}
        o["results"] = [{**r, **judged} for r in o["results"]]
    elif status is not None:
        for name in set(o) - set(record.PLACE):
            del o[name]
    o.update(overrides)


def edit(run, label, **overrides):
    """Change the observations of one subject in both lanes."""
    for o in run["observations"]:
        if o["subject"] == label:
            settle(o, **overrides)


def test_a_valid_pair_has_ratios(run):
    diff = diff_of(run)
    for lane in record.LANES:
        (row,) = diff["lanes"][lane]
        assert row["status"] == "comparable"
        assert row["ratios"]["wall_s"] == pytest.approx(0.5)
        assert row["block_wall_ratios"]["n"] == 2
        assert row["base"]["rows_per_s"] == pytest.approx(1000 / 0.21)
    text = compare.render(diff)
    assert text.index("## Equivalent contracts") < text.index("## Defaults")
    assert "0.500" in text


def test_interleaved_ratios_pair_by_block_and_show_peak_load(run):
    # Blocks have ratios 2 and 1/2. Pooling gives 6 / 9 instead of 1.25.
    for o in run["observations"]:
        value = {"old": [1, 8], "new": [2, 4]}[o["subject"]][o["block"]]
        for name in ("wall_s", "execute_s", "cpu_s", "first_output_s", "peak_rss_bytes"):
            o["samples"][name] = [value, value]
    one_observation(run, "new", block=1)["other_cpu_cores"] = 2.75
    run["observations"].reverse()
    diff = diff_of(run)
    row = diff["lanes"]["equivalent"][0]
    assert row["block_wall_ratios"] == {"min": 0.5, "max": 2, "n": 2}
    assert row["ratios"] == {m: None if m == "plan_s" else 1.25 for m in record.METRICS}
    assert "0.000 / 2.750" in compare.render(diff)
    other = {**run, "started": "2026-12-25T00:00:00+00:00"}
    separate = diff_of(run, other)["lanes"]["equivalent"][0]
    assert separate["ratios"]["wall_s"] == pytest.approx(6 / 9)
    assert separate["block_wall_ratios"] is None


def test_a_subject_is_not_its_own_repetition(run):
    with pytest.raises(record.IncompatibleRun, match="two labels"):
        diff_of(run, candidate="old")


def test_two_run_report_names_omissions_and_both_plans(run):
    other = copy.deepcopy(run)
    other["plan"].update(blocks=1, lanes=["defaults"])
    other["observations"] = [o for o in other["observations"] if o["block"] == 0 and o["lane"] == "defaults"]
    diff = diff_of(run, other)
    assert diff["base"]["omitted_lanes"] == ["equivalent"]
    text = compare.render(diff)
    assert "2 blocks of" in text and "1 block of" in text and "Omitted lanes: equivalent" in text
    other["suite"]["id"] = "elsewhere"
    other["suite"]["workloads"]["v"] = other["suite"]["workloads"].pop("w")
    other["plan"]["workloads"] = ["v"]
    for o in other["observations"]:
        o["workload"] = "v"
    text = compare.render(diff_of(run, other))
    for phrase in ("elsewhere v1", "s v1", "Omitted workloads: w", "Omitted workloads: v", "No shared"):
        assert phrase in text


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
    # With another workload that it answers. Without one, no later run could be compared with it.
    alone = saved(run, tmp_path / "alone.json")
    with pytest.raises(subjects.InvalidInput, match="no valid result in either lane"):
        baselines.save(tmp_path, "main", alone, "new", reason="x", replace=False)
    assert not (tmp_path / "main").exists()
    run["plan"]["workloads"].append("v")
    run["suite"]["workloads"]["v"] = copy.deepcopy(DECLARED)
    run["observations"] += [
        {**observation(label, lane, block, 0.1), "workload": "v"} for label in ("old", "new") for lane in record.LANES for block in range(2)
    ]
    baselines.save(tmp_path, "main", saved(run, tmp_path / "run.json"), "new", reason="x", replace=False)


def test_a_build_with_valid_results_in_the_defaults_lane_only_is_a_baseline(run, tmp_path):
    for o in run["observations"]:
        if o["subject"] == "new" and o["lane"] == "equivalent":
            settle(o, status="unsupported", reason="its layout cannot be pinned")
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
    for lane in record.LANES:
        (row,) = diff["lanes"][lane]
        assert (row["status"], row["ratios"]) == ("environment_mismatch", None)
        assert any(r.startswith(reason) for r in row["reasons"])


def use_catalog(run):
    """Take the run's data from the catalog; its pin."""
    dataset = PUBLIC.datasets[0]
    pin = {k: v for k, v in dataclasses.asdict(dataset).items() if k != "id"}
    described = {k: v for k, v in FILE.items() if k not in ("generator_version", "seed", "content_sha256")}
    described |= {"origin": "catalog", "catalog": pin, "category": "public", "ordering": {"mode": "source"}}
    source = {"source_id": "january", "revision": "1", "size_bytes": 1, "sha256": "5" * 64}
    run["suite"]["datasets"]["d"] = {**described, "sources": [source], "row_order_digest": "6" * 64}
    how = {"offline": True, "from_prepared_cache": True, "obtained": None, "sources_checked": ["january"]}
    run["preparation"]["d"] = {**how, "tool_timing_s": None, "total_s": 0.1}
    return dataset, pin


def test_a_diff_names_the_catalogs_data(run):
    dataset, pin = use_catalog(run)
    diff = diff_of(run)
    assert diff["datasets"]["d"] == {"sha256": "1" * 64, "catalog": pin, "sources": {"january": "5" * 64}}
    text = compare.render(diff)
    for part in (dataset.commit[:12], dataset.manifest_digest[:16], "small/original", "v0.1.0", "1" * 16, "5" * 16):
        assert part in text
    assert compare.flatten(read(run))["records"][0]["dataset_provenance"] == diff["datasets"]["d"]


def test_data_no_compared_workload_read_is_no_mismatch(run):
    other = copy.deepcopy(run)
    other["suite"]["datasets"]["unread"] = {**FILE, "sha256": "4" * 64}
    other["suite"]["workloads"]["v"] = {**DECLARED, "dataset": "unread"}
    other["plan"]["workloads"].append("v")
    other["observations"] += [{**o, "workload": "v"} for o in other["observations"]]
    assert [row["status"] for row in diff_of(run, other)["lanes"]["equivalent"]] == ["comparable"]


def test_a_build_that_could_not_be_installed_is_a_mismatch(run):
    run["subjects"]["new"].update(status="environment_mismatch", reason="needs pyarrow>=999")
    del run["subjects"]["new"]["interpreter"]
    run["observations"] = [o for o in run["observations"] if o["subject"] == "old"]
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert row["status"] == "environment_mismatch"
    assert "pyarrow>=999" in row["reasons"][0]


def test_the_export_gives_a_reason_for_every_missing_metric(run):
    for adapter in run["suite"]["workloads"]["w"]["adapters"]:
        adapter["terminal"] = "scalar"
    for o in run["observations"]:
        o["samples"].update(first_output_s=[None, None], rows=[1, 1])
    bad = [o for o in run["observations"] if o["subject"] == "new"]
    for o in bad:
        settle(o, status="wrong_result", reason="bad")
    records = compare.flatten(read(run))["records"]
    assert len(records) == 4
    for flat in records:
        assert set(flat["missing"]) == {name for name, value in flat["metrics"].items() if value is None}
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
    "unhashable-status": (lambda r, o: o.update(status=["valid"]), "ended as ['valid']"),
    "no-status": (lambda r, o: o.pop("status"), "ended as None"),
    "own-label": (lambda r, o: o.update(status="invalid_record"), "ended as 'invalid_record'"),
    "missing-block": (lambda r, o: r["observations"].remove(o), "block 0 was not observed"),
    "duplicate-block": (lambda r, o: r["observations"].append(copy.deepcopy(o)), "block 0 was observed 2 times"),
    "block-twice-for-another": (lambda r, o: o.update(block=1), "block 0 was not observed"),
    "extra-block": (lambda r, o: r["observations"].append({**o, "block": 2}), "block 2 is not in the plan"),
    "true-block": (lambda r, o: one_observation(r, block=1).update(block=True), "block True is not in the plan"),
    "no-samples": (lambda r, o: o.pop("samples"), "samples is missing"),
    "no-metric": (lambda r, o: o["samples"].pop("cpu_s"), "samples.cpu_s is missing"),
    "short-samples": (lambda r, o: drop_sample(o), "2 samples of wall_s"),
    "null-sample": (lambda r, o: o["samples"].update(wall_s=[0.1, None]), "samples.wall_s[1] is None"),
    "nan-sample": (lambda r, o: o["samples"].update(cpu_s=[0.1, float("nan")]), "samples.cpu_s[1] is nan"),
    "text-sample": (lambda r, o: o["samples"].update(peak_rss_bytes=["1", 2]), "samples.peak_rss_bytes[0] is '1'"),
    "huge-sample": (lambda r, o: o["samples"].update(cpu_s=[0.1, 10**400]), "samples.cpu_s[1] is 1000"),
    "parts-of-another-time": (lambda r, o: o["samples"].update(execute_s=[9, 9]), "s in its parts"),
    "no-first-output": (lambda r, o: o["samples"].update(first_output_s=[None, None]), "has the first output None"),
    "late-first-output": (lambda r, o: o["samples"].update(first_output_s=[9, 9]), "after its end"),
    "no-peak": (lambda r, o: o["samples"].update(peak_rss_bytes=[9, None]), "no peak memory in trial 1"),
    "rows-of-another-result": (lambda r, o: o["samples"].update(rows=[5, 6]), "contradicts itself on the rows or the verdict"),
    "no-setup": (lambda r, o: o.pop("setup_s"), "setup_s is missing"),
    "no-contract": (lambda r, o: o.update(contract=None), "contract is None"),
    "no-results": (lambda r, o: o.pop("results"), "results is missing"),
    "unjudged-trial": (lambda r, o: o["results"][0].update(trials=[0]), "one judged result for each trial"),
    "trial-judged-twice": (lambda r, o: o["results"][0].update(trials=[1, 1]), "one judged result for each trial"),
    "wrong-trial": (lambda r, o: o["results"][0].update(status="wrong_result", reason="x"), "is valid, but the results"),
    "two-verdicts": (
        lambda r, o: o.update(results=[{**o["results"][0], "trials": [t]} for t in (0, 1)]),
        "two verdicts on one result",
    ),
    "no-reason": (lambda r, o: (settle(o, status="execution_failure", reason="x"), o.pop("reason")), "reason is missing"),
    "unsupported-at-the-pin": (lambda r, o: unsupport(o), "could run a at the layout asked for"),
    "other-position": (lambda r, o: o.update(position=1), "ran in position 1"),
    "unknown-field": (lambda r, o: o.update(spills=1), "spills is not a field of a run"),
}


def unsupport(o):
    kept = {name: o[name] for name in ("adapter", "contract", "engine")}
    settle(o, status="unsupported", reason="cannot pin", **kept)


# One process that did not ask what the plan and the suite declare, whichever block it is.
BAD_QUESTIONS = {
    "no-engine": (lambda o: o.pop("engine"), "engine is missing"),
    "null-engine": (lambda o: o.update(engine=None), "does not record its engine layout"),
    "text-engine": (lambda o: o.update(engine="4"), "engine is '4', not an object"),
    "no-partitions": (lambda o: o["engine"].pop("target_partitions"), "engine.target_partitions is missing"),
    "other-partitions": (lambda o: o["engine"].update(target_partitions=77), "not at the plan's pinned"),
    "other-batch": (lambda o: o["engine"].update(batch_size=1024), "not at the plan's pinned"),
    "other-default": (lambda o: o["engine"].update(default_batch_size=1), "contradicts itself on the default engine layout"),
    "other-contract": (lambda o: o.update(contract="c/0"), "answered c/0, not the equivalent lane's c/1"),
    "undeclared-contract": (lambda o: o.update(contract="c/9"), "ran a for c/9, which the suite does not"),
    "undeclared-adapter": (lambda o: o.update(adapter="z"), "ran z for c/1, which the suite does not"),
    "other-adapter": (lambda o: o.update(adapter="b"), "contradicts itself on the adapter, contract or engine"),
    "other-rows": (lambda o: o["samples"].update(rows=[1, 1]), "contradicts itself on the rows or the verdict"),
    "other-verdict": (
        lambda o: (settle(o, status="wrong_result", reason="x"), o["results"][0].update(sha256="e" * 64)),
        "contradicts itself on the rows or the verdict",
    ),
    "other-answer": (lambda o: o["results"][0].update(sha256="f" * 64), "contradicts itself on the right answer"),
    "no-support": (lambda o: settle(o, status="unsupported", reason="no api"), "differ in support"),
}


def in_block(change, block, lane="equivalent"):
    def apply(run, o):
        change(one_observation(run, lane=lane, block=block))

    return apply


BAD_RECORDS |= {
    f"{name}-in-block-{block}": (in_block(change, block), reason)
    for name, (change, reason) in BAD_QUESTIONS.items()
    for block in range(2)
}
# One question has one answer in both lanes, and one build one default layout.
BAD_RECORDS |= {
    f"{name}-in-the-other-lane": (in_block(BAD_QUESTIONS[name][0], 1, "defaults"), BAD_QUESTIONS[name][1])
    for name in ("other-default", "other-rows", "other-verdict", "other-answer")
}


@pytest.mark.parametrize("change, reason", BAD_RECORDS.values(), ids=BAD_RECORDS)
def test_a_record_that_is_not_whole_gives_no_ratio_metric_or_baseline(run, tmp_path, change, reason):
    change(run, one_observation(run))
    diff = diff_of(run)
    row = diff["lanes"]["equivalent"][0]
    assert (row["status"], row["ratios"]) == ("invalid_record", None)
    assert any(reason in r for r in row["reasons"])
    assert "suppressed" in compare.render(diff)
    flat = next(r for r in compare.flatten(read(run))["records"] if (r["subject"], r["lane"]) == ("old", "equivalent"))
    assert flat["status"] == "invalid_record"
    assert all(value is None for value in flat["metrics"].values())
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
        (lambda o: o["engine"].pop("default_batch_size"), "engine.default_batch_size is missing"),
        (lambda o: o.update(adapter="b"), "contradicts itself on the adapter, contract or engine"),
        (lambda o: o.update(contract="c/0"), "contradicts itself on the adapter, contract or engine"),
        (lambda o: o.update(contract="c/9"), "which the suite does not declare"),
    ],
    ids=["pinned", "no-default", "adapter", "contract", "undeclared-contract"],
)
def test_the_defaults_lane_holds_every_process_to_one_choice(run, change, reason):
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
        lambda r: r["observations"][0].pop("subject"),
        lambda r: r["observations"].append("text"),
        lambda r: r["plan"].update(lanes=["equivalent"] * 2),
        lambda r: r["plan"].update(cpus=[1]),
        lambda r: r["plan"].update(blocks=True),
        lambda r: r["suite"].update(interface=0),
        lambda r: r["suite"]["datasets"].update(unread=copy.deepcopy(FILE)),
        lambda r: r["suite"]["datasets"]["d"].update(origin="copied"),
        lambda r: r["preparation"].update(d={}),
        lambda r: r["host"].update(memory_bytes=float("inf")),
        lambda r: r.update(started="yesterday"),
        lambda r: r.update(note="added"),
    ],
    ids=[
        "no-pin", "empty-pin", "part-of-a-pin", "null-pin", "no-contract", "stray-contract", "no-adapters",
        "no-blocks", "no-trials", "lane", "workload", "no-observations", "stray-subject", "no-subject", "no-object",
        "lane-twice", "other-cpus", "true-blocks", "interface", "unread-data", "origin", "preparation", "infinite", "started", "unknown",
    ],
)
def test_a_run_that_contradicts_its_plan_is_refused(run, tmp_path, change):
    change(run)
    assert_no_command_reads(run, tmp_path)


def assert_no_command_reads(run, tmp_path):
    path, root = str(saved(run, tmp_path / "run.json")), tmp_path / "root"
    assert cli.main(["compare", path, "--base", "old", "--candidate", "new"]) == 2
    assert cli.main(["export", path]) == 2
    assert cli.main(["run", "--like", path, "--out", str(tmp_path / "again")]) == 2
    assert cli.main(["baseline", "save", "main", path, "--subject", "old", "--reason", "x", "--root", str(root)]) == 2
    assert not root.exists()


# The kinds of subject, each as a change to a wheel from elsewhere.
KINDS = {
    "wheel": lambda s: None,
    "wheel-sha256": lambda s: s.update(requested={"kind": "wheel-sha256", "value": s["wheel_sha256"]}),
    "commit": build_here,
    "tag": lambda s: build_here(s, "tag"),
    "known-wheel": lambda s: (requested := s["requested"], build_here(s), s.update(requested=requested)),
}


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("measured", [True, False])
def test_no_command_reads_a_subject_that_lacks_part_of_its_identity(run, tmp_path, kind, measured):
    """Each field in turn, of every kind of subject, whether it was measured or could not be installed."""
    subject = run["subjects"]["old"]
    KINDS[kind](subject)
    if not measured:
        subject.update(status="environment_mismatch", reason="why")
        del subject["interpreter"]
        run["observations"] = [o for o in run["observations"] if o["subject"] != "old"]
    whole = compare.identity(read(run).subject("old"))
    assert whole["commit"] == (None if kind.startswith("wheel") else "c" * 40)
    for name in list(subject):
        kept = subject.pop(name)
        assert_no_command_reads(run, tmp_path)
        values = [{"malformed": 1}]
        # A wheel need not say these. Everything else that is known has to be.
        values += [None] if kept is not None and name not in ("wheel_tags", "wheel_generator") else []
        for value in values:
            subject[name] = value
            assert_no_command_reads(run, tmp_path)
        subject[name] = kept
    read(run)


def test_runs_without_build_identities_are_not_one_build(run, tmp_path):
    """Two absent digests used to be equal, which made two revisions the same build."""
    for subject in run["subjects"].values():
        for name in ("wheel_sha256", "extension_sha256", "version", "commit"):
            del subject[name]
    assert_no_command_reads(run, tmp_path)


CONTRADICTIONS = {
    "another-label": lambda s: s.update(label="new"),
    "another-commit": lambda s: s.update(commit="9" * 40),
    "another-wheel-built": lambda s: s["build"].update(wheel_sha256="9" * 64),
    "no-build": lambda s: s.update(build=None),
    "note-on-a-build": lambda s: s.update(build_note="not built here"),
    "tag-of-a-commit": lambda s: s.update(tag_object="f" * 40),
    "commit-of-a-wheel": lambda s: s.update(make_subject("old", "a"), commit="c" * 40),
    "wheel-without-a-note": lambda s: s.update(make_subject("old", "a"), build_note=None),
    "another-file-asked-for": lambda s: s.update(make_subject("old", "a"), wheel="y.whl"),
    "another-digest-asked-for": lambda s: s.update(
        make_subject("old", "a"), requested={"kind": "wheel-sha256", "value": "9" * 64}
    ),
    "short-digest": lambda s: s.update(make_subject("old", "a"), wheel_sha256="a" * 63),
    "one-digest-of-two-wheels": lambda s: s.update(make_subject("old", "b"), extension_sha256="a" * 64),
    "unknown-kind": lambda s: s["requested"].update(kind="branch"),
    "unhashable-kind": lambda s: s["requested"].update(kind=[]),
    "unfinished": lambda s: s.update(status="pending"),
    "ready-with-a-reason": lambda s: s.update(reason="why"),
    "not-installed-but-ran": lambda s: s.update(status="environment_mismatch", reason="why"),
}


@pytest.mark.parametrize("change", CONTRADICTIONS.values(), ids=CONTRADICTIONS)
def test_a_subject_that_contradicts_itself_is_refused(run, tmp_path, change):
    build_here(run["subjects"]["old"])
    read(run)
    change(run["subjects"]["old"])
    assert_no_command_reads(run, tmp_path)


def test_a_wheel_of_unknown_commit_is_compared_by_its_digest(run):
    diff = diff_of(run)
    assert (diff["base"]["commit"], diff["same_build"]) == (None, False)
    assert diff["lanes"]["equivalent"][0]["status"] == "comparable"
    run["subjects"]["new"] = make_subject("new", "a")
    assert diff_of(run)["same_build"] is True
    # Another run that says something else about the same wheel.
    other = copy.deepcopy(run)
    for subject in other["subjects"].values():
        subject["version"] = "2"
    with pytest.raises(record.IncompatibleRun, match="disagree about what the wheel"):
        diff_of(run, other)


def test_what_neither_run_could_record_is_not_equal(run):
    run["host"]["cpu_model"] = None
    assert diff_of(run)["lanes"]["equivalent"][0]["status"] == "comparable"  # One run, one host.
    other = {**run, "started": "2026-12-25T00:00:00+00:00"}
    row = diff_of(run, other)["lanes"]["equivalent"][0]
    assert (row["status"], row["ratios"]) == ("environment_mismatch", None)
    assert row["reasons"] == ["host.cpu_model is not recorded for both"]


def test_a_build_whose_every_process_died_is_a_failure_and_no_mismatch(run):
    edit(run, "new", status="execution_failure", reason="the process ended with -11: ")
    del run["subjects"]["new"]["interpreter"]
    assert diff_of(run)["lanes"]["equivalent"][0]["status"] == "execution_failure"


def test_only_checked_runs_are_taken(run):
    whole = read(run)
    for use in (
        lambda: compare.compare(run, "old", whole, "new"),
        lambda: compare.compare(whole, "old", run, "new"),
        lambda: compare.flatten(run),
        lambda: compare.side(run, "old", "equivalent", "w"),
    ):
        with pytest.raises(AttributeError):
            use()
    twice = json.dumps(run).replace('"version": "1"', '"version": "0", "version": "1"', 1)
    for data in (b"", b"[]", b"{}", b"\xff", twice.encode()):
        with pytest.raises(record.IncompatibleRun):
            record.Run(data)


# --- One subject's defects are its own ---


def spoil_every_block(run):
    edit(run, "third", samples={})


THIRDS = {
    "no-samples": lambda r: one_observation(r, "third").pop("samples"),
    "no-wall": lambda r: one_observation(r, "third")["samples"].pop("wall_s"),
    "every-block": spoil_every_block,
    "not-observed": lambda r: r["observations"].remove(one_observation(r, "third")),
    "no-status": lambda r: one_observation(r, "third").pop("status"),
    "text-block": lambda r: one_observation(r, "third").update(block=["x"]),
    "off-the-pin": lambda r: one_observation(r, "third")["engine"].update(batch_size=1),
    "no-lane": lambda r: one_observation(r, "third").pop("lane"),
    "stray-workload": lambda r: one_observation(r, "third").update(workload="another"),
}


@pytest.fixture
def three(run):
    """The run with a third subject between the measurements of the other two."""
    run["subjects"]["third"] = make_subject("third", "c")
    run["observations"] += [observation("third", lane, block, 0.4) for lane in record.LANES for block in range(2)]
    for o in run["observations"]:
        o["position"] = record.order(list(run["subjects"]), o["block"]).index(o["subject"])
    return run


@pytest.mark.parametrize("change", THIRDS.values(), ids=THIRDS)
def test_a_third_subjects_defect_is_not_the_pairs(three, tmp_path, change):
    before = diff_of(three)
    assert before["lanes"]["equivalent"][0]["block_wall_ratios"]["n"] == 2
    change(three)
    after = diff_of(three)
    for diff in (before, after):
        for name in ("base", "candidate"):
            del diff[name]["run_sha256"]
    assert after == before
    for base, candidate in (("old", "third"), ("third", "new")):
        diff = diff_of(three, base=base, candidate=candidate)
        row = diff["lanes"]["equivalent"][0]
        assert (row["status"], row["ratios"], "block_wall_ratios" in row) == ("invalid_record", None, False)
        assert "suppressed" in compare.render(diff)
    states = {(r["subject"], r["status"]) for r in compare.flatten(read(three))["records"] if r["lane"] == "equivalent"}
    assert states == {("old", "valid"), ("new", "valid"), ("third", "invalid_record")}
    path = saved(three, tmp_path / "1.json")
    baselines.save(tmp_path, "main", path, "old", reason="x", replace=False)
    with pytest.raises(subjects.InvalidInput, match="invalid_record"):
        baselines.save(tmp_path, "main", path, "third", reason="x", replace=True)


def test_an_observation_nobody_can_place_spoils_its_whole_subject(three):
    three["observations"].append({**one_observation(three, "third"), "workload": "another"})
    lanes = diff_of(three, candidate="third")["lanes"]
    assert [lanes[lane][0]["status"] for lane in record.LANES] == ["invalid_record"] * 2


# --- One question has one answer ---


def test_only_a_tolerance_allows_two_right_answers(run):
    """The sums of floats differ from process to process. Their number of rows does not."""
    for i, o in enumerate(run["observations"]):
        o["results"] = [{"sha256": f"{2 * i + t:064x}", "trials": [t], "status": "valid"} for t in (0, 1)]
    for lane in record.LANES:
        assert diff_of(run)["lanes"][lane][0]["status"] == "invalid_record"
    run["suite"]["workloads"]["w"]["float_rel_tol"] = 1e-9
    read(run).require_whole()
    assert diff_of(run)["lanes"]["equivalent"][0]["status"] == "comparable"
    one_observation(run)["samples"]["rows"] = [6, 6]
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert row["status"] == "invalid_record"
    assert any("on the right answer: 6 rows (equivalent, block 0) against 5 rows" in r for r in row["reasons"])


def test_an_unverified_contract_may_give_any_number_of_results(run):
    for i, o in enumerate(run["observations"]):
        settle(o, status="unverified", reason="defines no single answer")
        o["results"][0]["sha256"] = f"{i:064x}"
        o["samples"]["rows"] = [i + 1] * 2
    read(run).require_whole()
    assert diff_of(run)["lanes"]["equivalent"][0]["status"] == "unverified"


def test_a_build_without_one_default_layout_has_no_side(three):
    """Each lane agrees with itself, and nothing shows which of the two is right."""
    for o in three["observations"]:
        if (o["subject"], o["lane"]) == ("third", "equivalent"):
            o["engine"]["default_target_partitions"] = 77
    for lane, (row,) in diff_of(three, candidate="third")["lanes"].items():
        assert (row["status"], row["ratios"]) == ("invalid_record", None), lane
    for lane, (row,) in diff_of(three)["lanes"].items():
        assert row["status"] == "comparable", lane


def same_result_with(status):
    def change(o):
        settle(o, status=status, reason="x")
        o["results"][0]["sha256"] = "e" * 64

    return change


# What a whole subject says in every process, against the others.
DISAGREEMENTS = {
    "rows": lambda o: o["samples"].update(rows=[1, 1]),
    "verdict": same_result_with("wrong_result"),
    "no-verdict": same_result_with("unverified"),
    "answer": lambda o: o["results"][0].update(sha256="f" * 64),
}


@pytest.mark.parametrize("change", DISAGREEMENTS.values(), ids=DISAGREEMENTS)
def test_two_whole_subjects_that_contradict_each_other_have_no_ratio(three, tmp_path, change):
    before = diff_of(three)["lanes"]
    for o in three["observations"]:
        if o["subject"] == "third":
            change(o)
    made = read(three)
    assert not any(made.defects("third", lane, "w") for lane in record.LANES)
    assert diff_of(three)["lanes"] == before  # Neither of these two contradicts the other.
    for base, candidate in (("old", "third"), ("third", "new")):
        diff = diff_of(three, base=base, candidate=candidate)
        for lane in record.LANES:
            (row,) = diff["lanes"][lane]
            assert (row["status"], row["ratios"]) == ("invalid_record", None)
            assert "they contradict each other on" in row["reasons"][0]
        assert "they contradict each other on" in compare.render(diff)
    for flat in compare.flatten(made)["records"]:
        assert flat["contradicted_by"] == (["old", "new"] if flat["subject"] == "third" else ["third"])
    path = saved(three, tmp_path / "1.json")
    for label in three["subjects"]:
        with pytest.raises(subjects.InvalidInput, match="not a baseline"):
            baselines.save(tmp_path / "root", "main", path, label, reason="x", replace=False)
    with pytest.raises(record.IncompatibleRun, match="old and third.*contradict each other"):
        made.require_whole()


def test_a_contradiction_is_only_on_the_question_both_answered(run):
    """Another contract is another question, and other data another run's question."""
    adapters = run["suite"]["workloads"]["w"]["adapters"]
    assert {"name": "a", "contract": "c/0", "terminal": "stream", "requires": []} in adapters
    for o in run["observations"]:
        if (o["subject"], o["lane"]) == ("old", "defaults"):
            o["contract"] = "c/0"
            o["samples"]["rows"] = [1, 1]
    lanes = diff_of(run)["lanes"]
    assert [lanes[lane][0]["status"] for lane in record.LANES] == ["comparable", "changed_semantics"]


def test_two_runs_that_contradict_each_other_have_no_ratio(run):
    other = copy.deepcopy(run)
    edit(other, "new", results=[{"sha256": "f" * 64, "trials": [0, 1], "status": "valid"}])
    (row,) = diff_of(run, other)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"]) == ("invalid_record", None)
    assert "on the right answer" in row["reasons"][0]
    other["suite"]["datasets"]["d"]["sha256"] = "4" * 64
    (row,) = diff_of(run, other)["lanes"]["equivalent"]
    assert row["status"] == "environment_mismatch"
    assert not any("contradict" in r for r in row["reasons"])


def test_one_committed_digest_with_two_numbers_of_rows(tmp_path):
    """R4-F1: one block of `main` claims another number of rows for the result all blocks returned."""
    run = json.loads((BENCHMARKS / "crossver" / "results" / "revisions" / "run.json").read_text())
    before = diff_of(run, base="v0.1.0", candidate="v0.1.0-again")["lanes"]
    where = ("main", "equivalent", "filter_project", 1)
    o = next(o for o in run["observations"] if (o["subject"], o["lane"], o["workload"], o["block"]) == where)
    assert o["samples"]["rows"] == [499358] * 5
    o["samples"]["rows"] = [1] * 5
    row = diff_of(run, base="v0.1.0", candidate="main")["lanes"]["equivalent"][0]
    assert (row["workload"], row["status"], row["ratios"]) == ("filter_project", "invalid_record", None)
    made = read(run)
    invalid = {(r["subject"], r["workload"]) for r in compare.flatten(made)["records"] if r["status"] == "invalid_record"}
    assert invalid == {("main", "filter_project")}
    path = saved(run, tmp_path / "run.json")
    with pytest.raises(subjects.InvalidInput, match="filter_project is invalid_record for main"):
        baselines.save(tmp_path, "b", path, "main", reason="x", replace=False)
    baselines.save(tmp_path, "b", path, "v0.1.0", reason="x", replace=False)
    assert diff_of(run, base="v0.1.0", candidate="v0.1.0-again")["lanes"] == before
    with pytest.raises(record.IncompatibleRun, match="main, equivalent, filter_project: the build contradicts itself"):
        made.require_whole()


def test_the_committed_pair_survives_a_damaged_repetition():
    run = json.loads((BENCHMARKS / "crossver" / "results" / "revisions" / "run.json").read_text())
    before = diff_of(run, base="v0.1.0", candidate="main")["lanes"]
    o = next(o for o in run["observations"] if (o["subject"], o["lane"]) == ("v0.1.0-again", "equivalent"))
    assert o["workload"] == "filter_project"
    del o["samples"]
    assert diff_of(run, base="v0.1.0", candidate="main")["lanes"] == before
    row = diff_of(run, base="v0.1.0", candidate="v0.1.0-again")["lanes"]["equivalent"][0]
    assert (row["workload"], row["status"], row["ratios"]) == ("filter_project", "invalid_record", None)


# --- The harness's own output ---


@pytest.fixture
def execute(run, tmp_path, monkeypatch):
    """``runner.execute`` on two wheels, with stand-ins for the environments, the data and the processes.

    ``answer`` may change what each measured process says.
    """
    data = tmp_path / "data"
    data.write_bytes(b"rows")
    described = {**FILE, "sha256": subjects.sha256_file(data)}
    workload = dataclasses.replace(SMALL[0], dataset="d", ordered=True)
    suite = dataclasses.replace(SUITE, workloads=(workload,))
    ran = {"adapter": workload.adapters[0].name, "contract": workload.contract}
    calls = []

    def start(answer=lambda response: None, frame=lambda subject: None, reference_error=None, log=lambda message: None):
        def call(self, python, script, request):
            calls.append(script)
            if script == "reference.py":
                if reference_error:
                    return {"status": "execution_failure", "reason": reference_error}
                return {"verdicts": [["valid", None]] * len(request["results"])}
            made = observation("a", "equivalent" if request["pin"] else "defaults", 0, 0.1, status="measured", **ran)
            made["results"] = [{"sha256": "e" * 64, "trials": [0, 1]}]
            made["interpreter"] = {"python": "3.13.0", "implementation": "CPython", "dependencies": {"numpy": "1"}}
            response = {k: v for k, v in made.items() if k not in record.PLACE or k == "status"}
            answer(response)
            return response

        monkeypatch.setattr(runner, "load_suite", lambda *args: suite)
        monkeypatch.setattr(runner, "environment", lambda *args: Path("python"))
        monkeypatch.setattr(runner, "prepare", lambda *args: ({"d": data}, {"d": described}, {}))
        monkeypatch.setattr(runner.Session, "call", call)
        measured = [{**make_subject(label, digest), "files": {}} for label, digest in (("a", "a"), ("b", "b"))]
        for subject in measured:
            del subject["interpreter"]
            frame(subject)
        plan = {**run["plan"], "workloads": [workload.name]}
        store = subjects.Store(tmp_path / "store")
        with closing(runner.Session("foundation", store, tmp_path / "repo", 9)) as session:
            return runner.execute(session, measured, plan, log)

    return start, calls, tmp_path / "store" / "refused"


def test_the_harness_makes_a_run_it_can_read(execute, tmp_path):
    start, _, refused = execute
    made = start()
    output.write_new({tmp_path / "run.json": made.data})
    assert baselines.read_run(tmp_path / "run.json").sha256 == made.sha256
    assert compare.compare(made, "a", made, "b")["lanes"]["equivalent"][0]["status"] == "comparable"
    assert not refused.exists()
    assert (tmp_path / "store" / "runs" / f"{made.sha256}.json").read_bytes() == made.data


def test_two_runs_on_this_machine_are_comparable(execute):
    """On the real host: whatever it cannot say of itself would keep every baseline from being used."""
    first = execute[0]()
    second = read({**json.loads(execute[0]().data), "started": "2027-01-01T00:00:00+00:00"})
    assert first.sha256 != second.sha256
    assert None not in first["host"].values()
    row = compare.compare(first, "a", second, "b")["lanes"]["equivalent"][0]
    assert (row["status"], row["reasons"]) == ("comparable", [])


def test_apple_silicon_names_its_features_by_key(monkeypatch):
    said = {
        ("-n", "machdep.cpu.features"): None,
        ("-n", "machdep.cpu.brand_string"): "Apple M1",
        ("hw.optional",): "hw.optional.arm.FEAT_AES: 1\nhw.optional.arm.FEAT_SME: 0\nhw.optional.arm.caps: 11\nhw.optional.neon: 1",
    }
    monkeypatch.setattr(host.sys, "platform", "darwin")
    monkeypatch.setattr(host, "_sysctl", lambda *arguments: said[arguments])
    assert host._cpu() == ("Apple M1", ["arm.FEAT_AES", "neon"])
    said["-n", "machdep.cpu.features"] = "SSE4.2 FMA"
    assert host._cpu()[1] == ["FMA", "SSE4.2"]
    said["-n", "machdep.cpu.features"] = said["hw.optional",] = None
    assert host._cpu()[1] is None


def test_late_reference_failure_preserves_only_unvalidated_measurements(execute, tmp_path):
    with pytest.raises(subjects.InvalidInput, match="no answer"):
        execute[0](reference_error="no answer within 9 s")
    checkpoint = only(tmp_path / "store", "*.json")
    pending = json.loads(checkpoint.read_bytes())
    assert len(pending["observations"]) == 8
    assert all(o["samples"]["wall_s"] and "export" not in o for o in pending["observations"])
    with pytest.raises(record.IncompatibleRun):
        baselines.read_run(checkpoint)


def test_a_full_disk_leaves_the_last_checkpoint(execute, tmp_path, monkeypatch):
    """The second block's checkpoint cannot be written; the first block's stays and is named."""
    start, calls, _ = execute
    replace, logged = output.replace_json, []

    def replace_json(path, value):
        if len(calls) > 4:
            raise OSError(28, "No space left on device")
        replace(path, value)

    monkeypatch.setattr(runner, "replace_json", replace_json)
    with pytest.raises(OSError, match="No space"):
        start(log=logged.append)
    checkpoint = only(tmp_path / "store", "*.json")
    pending = json.loads(checkpoint.read_bytes())
    assert [o["block"] for o in pending["observations"]] == [0] * 4
    assert str(checkpoint) in logged[-1]


def test_a_run_interrupted_in_a_block_keeps_the_blocks_before(execute, tmp_path):
    start, calls, _ = execute

    def answer(response):
        if len(calls) == 7:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        start(answer=answer)
    pending = json.loads(only(tmp_path / "store", "*.json").read_bytes())
    assert [o["block"] for o in pending["observations"]] == [0] * 4


@pytest.mark.parametrize("which", ["result", "response"])
def test_a_process_that_cannot_write_its_files_is_no_failure_of_the_build(tmp_path, monkeypatch, capsys, which):
    """A failed write of the harness ends the command. An error of the build stays an observation."""
    def measure(*args):
        if which == "result":
            worker.write_result(pa.table({"x": [1]}), str(tmp_path / "absent" / "out"), pa)
        return {"status": "measured"}

    monkeypatch.setattr(worker, "import_verified", lambda identity: (seqframe, []))
    monkeypatch.setattr(worker, "measure", measure)
    request = tmp_path / "request.json"
    asked = {"identity": {}, "suite_module": "crossver.suites.foundation", "workload": "filter_project_10k"}
    request.write_text(json.dumps({**asked, "contract": None, "pin": None}))
    response = tmp_path / ("response.json" if which == "result" else "absent/response.json")
    assert worker.main([str(request), str(response)]) == worker.SCRATCH_FAILED
    assert which in capsys.readouterr().err

    with closing(runner.Session("foundation", subjects.Store(tmp_path / "store"), tmp_path, 9)) as session:
        (session.directory / "crossver" / "full.py").write_text(f"exit({worker.SCRATCH_FAILED})")
        with pytest.raises(subjects.InvalidInput, match="could not write"):
            session.call(Path(sys.executable), "full.py", {})

    monkeypatch.setattr(worker, "measure", lambda *args: (_ for _ in ()).throw(OSError("the build's own")))
    assert worker.respond(json.loads(request.read_text()))["status"] == "execution_failure"


def test_changing_checkout_cannot_relabel_the_lock(execute, monkeypatch, tmp_path):
    lock = tmp_path / "requirements.txt"
    lock.write_bytes(b"original")
    monkeypatch.setattr(runner, "REQUIREMENTS", lock)
    made = execute[0](answer=lambda response: lock.unlink(missing_ok=True))
    assert made["requirements_sha256"] == sha(b"original")


@pytest.mark.parametrize("home", ["/", "用户"])
def test_local_paths_are_redacted_wherever_they_begin(tmp_path, monkeypatch, home):
    home = tmp_path / home
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(tmp_path)
    store = subjects.Store(tmp_path / "store")
    with closing(runner.Session("foundation", store, Path("."), 1)) as session:
        value = {str(tmp_path): [0.25, "v0.1.0", f"error: '{store.root}/file'", f"{tmp_path}/a", f"{tmp_path}2/b"]}
        assert session.scrub(value) == {"$REPO": [0.25, "v0.1.0", "error: '$STORE/file'", "$REPO/a", f"{tmp_path}2/b"]}
        if home != Path("/"):
            for text in ("--file={}/name", "-L{}/lib", "file://{}/x", "`{}`", "<{}>", "{}.", "in {}\n"):
                assert session.scrub(text.format(home)) == text.format("~")
            for sibling in (f"{home}x/a", f"{home}-fix/a", f"{home}_2"):
                assert str(home) in session.scrub(sibling) or session.scrub(sibling).startswith("$REPO/")
                assert "~" not in session.scrub(sibling)
        assert session.scrub("https://example.org/path") == "https://example.org/path"


def test_a_short_home_is_redacted_but_not_inside_other_names():
    pattern = runner.path_pattern(Path("/app"))
    for text in ("/app/x", "-L/app/lib", "file:///app/x", "a:/app", "`/app`"):
        assert pattern.sub("~", text) == text.replace("/app", "~")
    for text in ("feature/app", "https://example.org/app", "/apple", "/src/app/x"):
        assert pattern.sub("~", text) == text


def test_worker_crash_with_non_utf8_stderr_is_an_observation(tmp_path):
    with closing(runner.Session("foundation", subjects.Store(tmp_path), tmp_path, 9)) as session:
        (session.directory / "crossver" / "die.py").write_text("import os\nos.write(2, b'bad\\xff')\nexit(1)")
        result = session.call(Path(sys.executable), "die.py", {})
        assert result["status"] == "execution_failure" and "bad\ufffd" in result["reason"]


@pytest.mark.parametrize("name", [n for n in record.MEASURED if n not in record.PLACE])
def test_a_field_the_worker_stops_writing_fails_the_run(execute, name):
    start, calls, _ = execute
    with pytest.raises(record.IncompatibleRun, match=f"{name} is missing"):
        start(answer=lambda response: response.pop(name))
    assert calls == ["worker.py"]  # The first process is enough.


def test_a_build_that_contradicts_itself_is_kept_but_is_no_run(execute):
    start, calls, refused = execute
    with pytest.raises(record.IncompatibleRun, match="contradicts itself on the default engine layout.*its record is"):
        start(answer=lambda response: response["engine"].update(default_batch_size=len(calls)))
    (kept,) = refused.iterdir()
    assert len(json.loads(kept.read_text())["observations"]) == 8


def test_a_field_the_worker_starts_writing_needs_a_definition(execute):
    with pytest.raises(record.IncompatibleRun, match="spills is not a field"):
        execute[0](answer=lambda response: response.update(spills=0))


def test_an_incomplete_identity_fails_before_anything_is_measured(execute):
    start, calls, refused = execute
    with pytest.raises(record.IncompatibleRun, match="subjects.a.extension_sha256 is missing"):
        start(frame=lambda subject: subject.pop("extension_sha256"))
    assert calls == []
    assert not refused.exists()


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

    adapter = api.Adapter("fake", workload.contract, lambda seqframe, path: None, plan)
    export = str(tmp_path / "out")
    request = {"dataset": str(path), "warmups": 1, "trials": 5, "export": export}
    o = {"workload": workload.name, "contract": workload.contract, "adapter": "fake", "export": export}
    o |= worker.measure(seqframe, workload, adapter, request)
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
    adapter = {"name": "fake", "contract": contract, "terminal": "stream", "requires": []}
    run["suite"]["workloads"]["w"].update(contract=contract, adapters=[adapter], float_rel_tol=1e-9)
    run["observations"] = [
        {**observation(label, "equivalent", 0, 0.1), **{k: v for k, v in source.items() if k not in ("workload", "export")}}
        for label, source in (("old", measured_sums(small_input, tmp_path, ())), ("new", o))
    ]
    (row,) = diff_of(run)["lanes"]["equivalent"]
    assert (row["status"], row["ratios"], row["base"]["status"]) == ("wrong_result", None, "valid")
    path = saved(run, tmp_path / "1.json")
    with pytest.raises(subjects.InvalidInput, match="not a baseline"):
        baselines.save(tmp_path, "main", path, "new", reason="x", replace=False)
    baselines.save(tmp_path, "main", path, "old", reason="x", replace=False)


@pytest.mark.parametrize("name", ["group_sum_10k", "group_sum"])
def test_a_sum_may_differ_by_the_order_of_its_additions_and_by_no_row(name):
    workload = SUITE.workload(name)

    def differs(error):
        sums = [pa.table({"x": [v]}) for v in (1e6 * (1 + error), 1e6)]
        return content.difference(*sums, ordered=False, float_rel_tol=workload.float_rel_tol)

    assert not differs(1e-12)  # The most measured was 8.1e-13.
    assert differs(1e-10)


def test_equal_results_are_exported_once(small_input, tmp_path):
    table = small_input[1].select(["id", "value"])
    workload = SUITE.workload("filter_project_10k")
    adapter = api.Adapter("fake", workload.contract, lambda seqframe, path: None, lambda state: table)
    request = {"dataset": "", "warmups": 1, "trials": 3, "export": str(tmp_path / "out")}
    (result,) = worker.measure(seqframe, workload, adapter, request)["results"]
    assert result["trials"] == [0, 1, 2]
    assert [p.name for p in tmp_path.iterdir()] == ["out.0"]


def test_no_digest_until_all_peaks_and_no_truncation_of_counts(tmp_path, monkeypatch):
    workload = SUITE.workload("session_count_10k")
    counts = iter([4, 4, 4.9, 4])
    adapter = api.Adapter("fake", workload.contract, lambda *_: None, lambda _: lambda: next(counts), terminal=api.SCALAR)
    request = {"dataset": "", "warmups": 0, "trials": 4, "export": str(tmp_path / "out")}
    events = []
    digest = content.digest
    monkeypatch.setattr(worker, "peak_rss", lambda *_: events.append("peak") or 9)
    monkeypatch.setattr(content, "digest", lambda *a, **kw: events.append("digest") or digest(*a, **kw))
    answer = worker.measure(seqframe, workload, adapter, request)
    assert events == ["peak"] * 4 + ["digest"] * 4
    assert [r["trials"] for r in answer["results"]] == [[0, 1, 3], [2]]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["out.0", "out.1"]
    with pa.memory_map(str(tmp_path / "out.1")) as source:
        actual = pa.ipc.open_file(source).read_all()
        assert actual["count"].to_pylist() == [4.9]
        assert content.difference(actual, pa.table({"count": [4]}), ordered=True)


def test_only_the_lanes_own_contract_is_probed_and_only_the_defined_layout_recorded(monkeypatch):
    pattern = SUITE.workload("pattern_count")
    probes = []
    first, second = pattern.adapters
    probe = dataclasses.replace(first, probe=lambda _: probes.append("probe") or False)
    workload = dataclasses.replace(pattern, adapters=(probe, second))
    for contract in (None, workload.contract):
        assert worker.choose_adapter(seqframe, workload, contract)[0] == second
    assert first.contract != workload.contract
    assert probes == ["probe"]  # In the defaults lane alone, where that adapter could be chosen.
    testing = worker.importlib.import_module("seqframe._testing")
    original = testing.current_engine_config
    monkeypatch.setattr(testing, "current_engine_config", lambda: {**original(), "future_key": 42})
    for pin in (None, {"target_partitions": 1, "batch_size": 100}):
        _, layout, reason = worker.layout(seqframe, pin)
        assert not reason and set(layout) == set(ENGINE)


@pytest.mark.parametrize("contract", [None, SUITE.workload("pattern_count_10k").contract])
def test_every_process_uses_the_engine_once_before_it_probes(monkeypatch, contract):
    """Otherwise the first use is timed in ``setup_s`` of the builds whose probe runs no query."""
    events = []
    monkeypatch.setattr(worker, "import_verified", lambda identity: (seqframe, []))
    monkeypatch.setattr(worker, "first_use", lambda _: events.append("first use"))
    monkeypatch.setattr(worker, "choose_adapter", lambda *args: (events.append("choose"), (None, "none"))[1])
    request = {"identity": {}, "suite_module": "crossver.suites.foundation", "workload": "pattern_count_10k", "contract": contract}
    assert worker.respond(request)["status"] == "unsupported"
    assert events == ["first use", "choose"]


def test_the_first_use_is_a_query_and_never_the_verdict(monkeypatch):
    ran = []
    count = seqframe.SeqFrame.count
    monkeypatch.setattr(seqframe.SeqFrame, "count", lambda self: ran.append(count(self)) or ran[-1])
    worker.first_use(seqframe)
    assert ran == [1]
    worker.first_use(object())  # A build without the API is judged by its workload.


def saved(run, path):
    path.write_text(json.dumps(run))
    return path


def test_a_baseline_is_replaced_and_never_edited(run, tmp_path):
    root, first = tmp_path / "baselines", saved(run, tmp_path / "1.json")
    baselines.save(root, "main", first, "old", reason="first", replace=False)
    with pytest.raises(subjects.InvalidInput, match="--replace"):
        baselines.save(root, "main", first, "new", reason="again", replace=False)
    run["started"] = later = "2027-01-01T00:00:00+00:00"
    second = baselines.save(root, "main", saved(run, tmp_path / "2.json"), "new", reason="release", replace=True)
    loaded, label = baselines.load(root, "main")
    digest = loaded.sha256
    assert (loaded["started"], digest, label) == (later, second["run_sha256"], "new")
    entries = baselines.history(root, "main")
    assert [e["reason"] for e in entries] == ["first", "release"]
    assert (root / "main" / f"{entries[0]['run_sha256']}.json").read_bytes() == first.read_bytes()

    current = root / "main" / f"{digest}.json"
    current.chmod(0o644)
    current.write_text(current.read_text() + " ")
    with pytest.raises(subjects.InvalidInput, match="was edited"):
        baselines.load(root, "main")


@pytest.mark.parametrize("damage", [lambda data: data + b" ", lambda data: data[:-9], lambda data: b""], ids=["edited", "cut", "empty"])
@pytest.mark.parametrize("current", ["another run", "the same run", "none"])
def test_a_baseline_does_not_become_a_changed_stored_run(run, tmp_path, capsys, current, damage):
    """R9-F1: a stored run was taken for the intended one by its name, and the save that chose it succeeded."""
    root, first = tmp_path / "root", saved(run, tmp_path / "1.json")
    stored = root / "main" / f"{record.Run(first.read_bytes()).sha256}.json"
    baselines.save(root, "main", first, "old", reason="first", replace=False)
    if current == "another run":
        run["started"] = "2027-01-01T00:00:00+00:00"
        baselines.save(root, "main", saved(run, tmp_path / "2.json"), "new", reason="second", replace=True)
    elif current == "none":
        (root / "main" / "history.json").unlink()
    stored.chmod(0o644)
    stored.write_bytes(damage(first.read_bytes()))
    before = contents(root)
    save = ["baseline", "save", "main", str(first), "--subject", "new", "--reason", "third", "--root", str(root)]
    if current != "none":
        save.append("--replace")
    assert cli.main(save) == 2
    assert f"{stored} exists but is not what its name says" in capsys.readouterr().err
    assert contents(root) == before
    if current == "another run":
        loaded, label = baselines.load(root, "main")
        assert (loaded["started"], label) == (run["started"], "new")

    stored.unlink()  # As the refusal says.
    assert cli.main(save) == 0
    loaded, label = baselines.load(root, "main")
    assert (loaded.data, label) == (first.read_bytes(), "new")


# Another process that saves a baseline. Its first line is what became of the save, or that it has to wait.
ANOTHER_SAVE = """
import fcntl, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from crossver import baselines, subjects

flock = fcntl.flock

def tell(file, how):
    try:
        flock(file, how | fcntl.LOCK_NB)
    except BlockingIOError:
        print("waits", flush=True)
        flock(file, how)

fcntl.flock = tell
root, path, label, reason, replace = sys.argv[2:]
try:
    baselines.save(Path(root), "main", Path(path), label, reason=reason, replace=replace == "True")
    print("saved")
except subjects.InvalidInput as error:
    print(error)
"""


@pytest.mark.parametrize("replace", [False, True], ids=["first saves", "replacements"])
def test_concurrent_saves_of_a_baseline_take_turns(run, tmp_path, monkeypatch, replace):
    """R8-F1: both read the same history, both succeeded, and one entry was lost.

    The others start when this save has read the history, and it goes on when each
    has finished or has to wait. So the order is the same every time, and does not
    depend on how long anything takes.
    """
    root, path = tmp_path / "root", saved(run, tmp_path / "run.json")
    if replace:
        baselines.save(root, "main", path, "old", reason="before", replace=False)
    others, first_lines, read_history = [], [], baselines.history

    def read_then_let_others_try(*args):
        entries = read_history(*args)
        for reason in ("second", "third"):
            command = [sys.executable, "-c", ANOTHER_SAVE, BENCHMARKS, root, path, "new", reason, str(replace)]
            others.append(subprocess.Popen(command, stdout=subprocess.PIPE, text=True))
            first_lines.append(others[-1].stdout.readline().strip())
        return entries

    try:
        with monkeypatch.context() as patch:
            patch.setattr(baselines, "history", read_then_let_others_try)
            baselines.save(root, "main", path, "old", reason="first", replace=replace)
        ends = [other.communicate(timeout=60)[0].strip() for other in others]
    finally:
        for other in others:
            other.kill()
            other.wait()
    assert first_lines == ["waits", "waits"]
    reasons = [entry["reason"] for entry in baselines.history(root, "main")]
    if replace:
        assert ends == ["saved", "saved"]
        assert reasons[:2] == ["before", "first"] and sorted(reasons[2:]) == ["second", "third"]
    else:
        assert all("pass --replace" in end for end in ends)
        assert reasons == ["first"]


def test_a_refused_save_lets_the_next_one_in(run, tmp_path):
    path = saved(run, tmp_path / "run.json")
    baselines.save(tmp_path, "main", path, "old", reason="first", replace=False)
    with pytest.raises(subjects.InvalidInput, match="--replace"):
        baselines.save(tmp_path, "main", path, "new", reason="refused", replace=False)
    command = [sys.executable, "-c", ANOTHER_SAVE, BENCHMARKS, tmp_path, path, "new", "next", "True"]
    assert subprocess.run(command, capture_output=True, text=True, timeout=60, check=True).stdout == "saved\n"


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
    path.write_text(json.dumps({**run, "started": "2027-01-01T00:00:00+00:00"}))
    assert cli.main([*command, "--check", str(tmp_path / "diff.json")]) == 1


@pytest.mark.parametrize("spelling", ["plain", "dots", "relative", "symlinked directory", "symlink", "hard link"])
@pytest.mark.parametrize("role", ["run", "base run", "baseline", "another run"])
def test_a_diff_never_overwrites_a_saved_run(run, tmp_path, monkeypatch, capsys, role, spelling):
    """Whether or not the comparison reads that run, and however its path is written."""
    root, directory = tmp_path / "baselines", tmp_path / "runs"
    directory.mkdir()
    candidate, target = saved(run, tmp_path / "candidate.json"), saved(run, directory / "run.json")
    base = ["--base", "old"]
    if role == "run":
        candidate = target
    elif role == "base run":
        base += ["--base-run", str(target)]
    elif role == "baseline":
        baselines.save(root, "main", target, "old", reason="first", replace=False)
        (target,) = (p for p in (root / "main").glob("*.json") if p.read_bytes() == target.read_bytes())
        base = ["--baseline", "main", "--root", str(root)]
    out = target.with_suffix("")
    if spelling == "dots":
        out = target.parent / ".." / target.parent.name / target.stem
    elif spelling == "relative":
        monkeypatch.chdir(target.parent)
        out = Path(target.stem)
    elif spelling == "symlinked directory":
        (tmp_path / "link").symlink_to(target.parent)
        out = tmp_path / "link" / target.stem
    elif spelling == "symlink":
        out = tmp_path / "link"
        (tmp_path / "link.json").symlink_to(target)
    elif spelling == "hard link":
        out = tmp_path / "link"
        (tmp_path / "link.json").hardlink_to(target)
    before = target.read_bytes()
    files = sorted(tmp_path.rglob("*"))
    assert cli.main(["compare", str(candidate), *base, "--candidate", "new", "--out", str(out)]) == 2
    assert "exists; a file is never overwritten" in capsys.readouterr().err
    assert target.read_bytes() == before
    assert sorted(tmp_path.rglob("*")) == files


@pytest.mark.parametrize("dangling", [False, True], ids=["file", "dangling link"])
def test_a_diff_is_not_half_written_when_its_markdown_exists(run, tmp_path, dangling):
    path, markdown = saved(run, tmp_path / "run.json"), tmp_path / "diff.md"
    markdown.symlink_to(tmp_path / "elsewhere") if dangling else markdown.write_text("notes")
    command = ["compare", str(path), "--base", "old", "--candidate", "new", "--out", str(tmp_path / "diff")]
    assert cli.main(command) == 2
    assert not (tmp_path / "diff.json").exists() and not (tmp_path / "elsewhere").exists()
    assert dangling or markdown.read_text() == "notes"


def test_a_run_refuses_an_existing_diff_before_it_measures(tmp_path, monkeypatch):
    monkeypatch.setattr(subjects, "resolve_all", lambda *args: pytest.fail("built"))
    monkeypatch.setattr(cli.runner, "execute", lambda *a, **k: pytest.fail("measured"))
    kept = tmp_path / "diff-new.json"
    kept.write_text("a saved run")
    command = ["run", "--subject", "old=tag:a", "--subject", "new=tag:b", "--out", str(tmp_path)]
    assert cli.main(["--store", str(tmp_path / "store"), *command]) == 2
    assert kept.read_text() == "a saved run" and not (tmp_path / "run.json").exists()


def test_preflight_before_building(run, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(subjects, "resolve_all", lambda *args: pytest.fail("built"))
    path = saved(run, tmp_path / "file")
    command = ["--store", str(tmp_path / "store"), "run", "--subject", "a=commit:HEAD"]
    assert cli.main([*command, "--out", str(path)]) == 2
    assert cli.main([*command, "--subject", "a=tag:v1", "--out", str(tmp_path)]) == 2
    monkeypatch.setattr(output, "temporary", lambda *args: (_ for _ in ()).throw(PermissionError("denied")))
    assert cli.main([*command, "--out", str(tmp_path)]) == 2
    assert "denied" in capsys.readouterr().err


@pytest.mark.parametrize("seconds", ["0", "-1", "nan", "inf"])
def test_invalid_timeouts_are_usage_errors(tmp_path, seconds):
    with pytest.raises(SystemExit) as error:
        cli.main(["run", "--subject", "a=commit:HEAD", "--timeout", seconds, "--out", str(tmp_path)])
    assert error.value.code == 2


def test_unavailable_cpus_are_refused_for_new_and_replayed_plans(run, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(os, "sched_setaffinity", lambda *args: None, raising=False)
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {0, 2}, raising=False)
    monkeypatch.setattr(subjects, "resolve_all", lambda *args: pytest.fail("built"))
    run["plan"]["cpus"] = [0, 1]
    path = saved(run, tmp_path / "saved")
    command = ["--store", str(tmp_path), "run", "--out", str(tmp_path)]
    for options in (["--like", str(path)], ["--subject", "a=tag:a", "--cpus", "0-1"]):
        assert cli.main(command + options) == 2
        assert "outside the allowed set" in capsys.readouterr().err


def test_cli_does_not_silently_ignore_options_or_bad_input(run, tmp_path, monkeypatch):
    path = str(saved(run, tmp_path / "saved"))
    monkeypatch.setenv("HOME", str(tmp_path))
    like = ["--store", str(tmp_path), "run", "--like", path, "--out", str(tmp_path)]
    for opt, value in [("trials", "5"), ("blocks", "1"), ("workload", "*"), ("suite", "s"), ("lane", "defaults")]:
        assert cli.main([*like, f"--{opt}", value]) == 2
    globs = ["--workload", "filter_*", "--workload", "sesion_*"]  # One glob that matches does not excuse the other.
    monkeypatch.setattr(subjects, "resolve_all", lambda *args: pytest.fail("built"))
    assert cli.main(["--store", str(tmp_path), "run", "--subject", "a=commit:HEAD", *globs, "--out", str(tmp_path)]) == 2
    cmd = ["compare", path, "--base", "old", "--candidate", "new"]
    assert cli.main([*cmd, "--baseline", "release"]) == 2
    assert cli.main([*cmd, "--out", path, "--check", path]) == 2
    assert cli.main([*cmd, "--check", str(tmp_path / "absent")]) == 2
    history = ["baseline", "history", "release", "--root=~/b"]
    save = ["baseline", "save", "release", path, "--subject", "old", "--root=~/b", "--reason"]
    assert cli.main(history) == cli.main([*save, "  "]) == 2
    assert cli.main([*save, "first"]) == cli.main(history) == 0
    assert (tmp_path / "b" / "release" / "history.json").exists()


def test_like_uses_the_exact_cached_wheel_before_considering_a_build(run, tmp_path, monkeypatch):
    store = subjects.Store(tmp_path / "store")
    wheel = store.add_wheel(make_wheel(tmp_path / "renamed.whl"))
    run["suite"]["id"] = "foundation"
    run["plan"]["workloads"] = ["filter_project"]
    run["suite"]["workloads"]["filter_project"] = run["suite"]["workloads"].pop("w")
    for o in run["observations"]:
        o["workload"] = "filter_project"
    for s in run["subjects"].values():
        s.update({k: v for k, v in wheel.items() if k != "files"})
        build_here(s)
    path = saved(run, tmp_path / "saved")
    monkeypatch.setattr(subjects, "build", lambda *args: pytest.fail("built"))
    for commit in ("c" * 40, "d" * 40):  # Two commits gave this wheel; the saved run says which was meant.
        recipe = {"commit": commit}
        kept = store.root / "builds" / f"{subjects.recipe_key(recipe)}.json"
        output.keep(kept, output.to_json({**recipe, "wheel_sha256": wheel["wheel_sha256"]}))

    def execute(session, resolved, plan, log, data):
        assert [s["commit"] for s in resolved] == ["c" * 40] * 2
        assert [s["wheel_sha256"] for s in resolved] == [wheel["wheel_sha256"]] * 2
        return read(run)

    monkeypatch.setattr(runner, "execute", execute)
    assert cli.main(["--store", str(store.root), "run", "--like", str(path), "--out", str(tmp_path)]) == 0


@pytest.fixture
def measured(run, monkeypatch):
    """``cli.main(["run", ...])`` for the subjects old and new, whose measurement gives ``run``."""
    result = record.Run(json.dumps(run).encode())
    monkeypatch.setattr(subjects, "resolve_all", lambda *args: list(run["subjects"].values()))

    def start(directory, during=lambda: None):
        monkeypatch.setattr(runner, "execute", lambda *a, **k: (during(), result)[1])
        command = ["run", "--subject", "old=tag:a", "--subject", "new=tag:b", "--out", str(directory / "out")]
        return cli.main(["--store", str(directory / "store"), *command])

    return start


def contents(directory):
    return {p: p.is_symlink() or p.read_bytes() for p in directory.rglob("*") if p.is_symlink() or p.is_file()}


@pytest.mark.parametrize("linked", [False, True], ids=["file", "link to a saved run"])
def test_a_run_leaves_an_existing_partial_file_alone(run, measured, tmp_path, linked):
    """R7-F1: run.json.partial was truncated, or the record it pointed to replaced and published as a link."""
    kept, partial = saved(run, tmp_path / "kept.json"), tmp_path / "out" / "run.json.partial"
    partial.parent.mkdir()
    partial.symlink_to(kept) if linked else partial.write_text("someone's")
    before = contents(tmp_path)
    assert measured(tmp_path) == 0
    after = contents(tmp_path)
    assert {p: after[p] for p in before} == before
    assert {p.name for p in after.keys() - before.keys()} == {"run.json", "diff-new.json", "diff-new.md"}
    assert not (tmp_path / "out" / "run.json").is_symlink()


@pytest.mark.parametrize("name", ["run.json", "diff-new.json", "diff-new.md"])
@pytest.mark.parametrize("dangling", [False, True], ids=["file", "dangling link"])
def test_a_file_that_appears_during_the_measurement_is_kept(measured, tmp_path, capsys, name, dangling):
    path = tmp_path / "out" / name

    def appear():
        assert path.parent.is_dir()
        path.symlink_to(tmp_path / "elsewhere") if dangling else path.write_text("someone's")

    assert measured(tmp_path, appear) == 2
    assert f"{name} exists; a file is never overwritten" in capsys.readouterr().err
    assert path.is_symlink() and not path.exists() if dangling else path.read_text() == "someone's"
    assert {p.name for p in path.parent.iterdir()} == {name, "run.json"}


@pytest.mark.parametrize("links", [True, False], ids=["hard links", "no hard links"])
def test_a_name_taken_after_the_check_is_kept(tmp_path, monkeypatch, links):
    """What decides is the creation itself; a pair of which one name is taken leaves nothing."""
    if not links:
        monkeypatch.setattr(output.os, "link", lambda *a: (_ for _ in ()).throw(PermissionError("no hard links")))
    first, second = tmp_path / "a.json", tmp_path / "a.md"
    output.write_new({first: b"1", second: b"2"})
    assert (first.read_bytes(), second.read_bytes()) == (b"1", b"2")
    first.unlink()
    monkeypatch.setattr(output, "require_new", lambda paths: None)
    with pytest.raises(output.OutputExists):
        output.write_new({first: b"3", second: b"4"})
    assert contents(tmp_path) == {second: b"2"}


def test_a_baseline_is_not_written_through_a_link(run, tmp_path):
    path = saved(run, tmp_path / "run.json")
    kept = tmp_path / "root" / "main" / f"{record.Run(path.read_bytes()).sha256}.json"
    kept.parent.mkdir(parents=True)
    kept.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(output.OutputExists):
        baselines.save(tmp_path / "root", "main", path, "old", reason="x", replace=False)
    assert not (tmp_path / "elsewhere").exists() and baselines.history(tmp_path / "root", "main") == []


WRITES: list[tuple[str, str]] | None = None  # What the audit hook saw, while a test listens.


def _watch(event, args):
    if WRITES is None or not isinstance(args[0] if args else None, (str, os.PathLike)):
        return
    if event == "open" and isinstance(args[2], int) and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
        WRITES.append(("created" if args[2] & os.O_EXCL else "opened", os.fspath(args[0])))
    elif event == "os.rename":
        WRITES.append(("replaced", os.fspath(args[1])))


def test_no_command_writes_a_file_that_may_exist(run, measured, tmp_path, monkeypatch):
    """Whatever call a command writes with: every file is created exclusively, and only a history is replaced.

    A baseline's lock is opened as it is, and nothing is written to it.
    """
    sys.addaudithook(_watch)  # It cannot be removed, so it is told when to listen.
    monkeypatch.setattr(sys.modules[__name__], "WRITES", seen := [])
    out, root = tmp_path / "out" / "run.json", ["--root", str(tmp_path / "root")]
    save = ["baseline", "save", "main", str(out), "--subject", "old", "--reason", "x", *root]
    assert measured(tmp_path) == 0
    assert cli.main(["compare", str(out), "--base", "old", "--candidate", "new", "--out", str(tmp_path / "diff")]) == 0
    assert cli.main(save) == cli.main([*save, "--replace"]) == 0
    subjects.Store(tmp_path / "store").add_wheel(make_wheel_unwatched(tmp_path / WHEEL, monkeypatch))
    monkeypatch.setattr(sys.modules[__name__], "WRITES", None)
    ours = [(how, Path(path)) for how, path in seen if str(path).startswith(str(tmp_path))]
    # In addition to the nine published objects: output probe, staged files, suite and lock.
    assert len([path for how, path in ours if how == "created"]) == 9 + 1 + len(runner.STAGED) + 2
    history, lock = (tmp_path / "root" / "main" / name for name in ("history.json", ".lock"))
    assert {(how, path) for how, path in ours if how != "created"} == {("replaced", history), ("opened", lock)}
    assert lock.read_bytes() == b""


def make_wheel_unwatched(path, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(sys.modules[__name__], "WRITES", None)
        return make_wheel(path)


def test_unusable_inputs_exit_2(run, tmp_path):
    path = saved({**run, "schema": "ltseq-crossver-run/0"}, tmp_path / "run.json")
    assert cli.main(["compare", str(path), "--base", "old", "--candidate", "new"]) == 2
    assert cli.main(["compare", str(tmp_path / "none.json"), "--base", "old", "--candidate", "new"]) == 2
    path = saved(run, tmp_path / "run2.json")
    assert cli.main(["compare", str(path), "--base", "old", "--candidate", "absent"]) == 2


RESULTS = sorted((BENCHMARKS / "crossver" / "results").glob("*/run.json"))


# One workload of each committed run by what became of it, so that every form of a record is here.
EXAMPLES = [
    ("revisions", "pattern_count_10k"),  # tags and a commit; one result unverified
    ("public-data", "zone_totals_small"),  # the catalog's data; several results of one process
    ("broken-inputs", "filter_project_10k"),  # wheels, one not installed; a wrong result
    ("broken-inputs", "group_sum_10k"),  # a failure
    ("broken-inputs", "session_count_10k"),  # an unsupported workload
]
# Objects in which cargo or the catalog decides what else there is, and those whose names are data.
OPEN = (".build.release_profile.", ".build.cargo_configuration.", ".ordering.", ".physical_layout.")
NAMED = (".dependencies.", ".tool_timing_s.")
# What a failed process did not get to say, and a build that was never measured.
MAY_LACK = {"observations.*.traceback", "observations.*.engine", "subjects.*"}
MAY_BE_NULL = {
    "subjects.*.wheel_tags",
    "subjects.*.wheel_generator",
    "suite.workloads.*.float_rel_tol",
    *(f"host.{name}" for name in ("cpu_model", "cpu_flags", "logical_cpus", "usable_cpus", "cpu_governor")),
    *(f"preparation.*.{name}" for name in ("obtained", "tool_timing_s")),
    "observations.*.threads",
    "observations.*.other_cpu_cores",
    "observations.*.samples.rss_before_bytes.*",
}


def example(name, workload):
    """A committed run cut to one workload and one block."""
    run = json.loads((BENCHMARKS / "crossver" / "results" / name / "run.json").read_text())
    run["plan"].update(workloads=[workload], blocks=1)
    declared = run["suite"]["workloads"][workload]
    run["suite"]["workloads"] = {workload: declared}
    for part in (run["suite"]["datasets"], run["preparation"]):
        for other in part.keys() - {declared["dataset"]}:
            del part[other]
    run["observations"] = [o for o in run["observations"] if (o["workload"], o["block"]) == (workload, 0)]
    return run


def places(value, path=()):
    """Every place of a record: ``(container, key, path)``, with the names that are data as ``*``."""
    named = path[-1:] in (("subjects",), ("workloads",), ("datasets",), ("preparation",))
    for key in list(value) if isinstance(value, dict) else range(len(value)):
        where = (*path, "*" if named or isinstance(value, list) else key)
        yield value, key, ".".join(where)
        if isinstance(value[key], (dict, list)):
            yield from places(value[key], where)


def is_whole(run):
    try:
        read(run).require_whole()
    except record.IncompatibleRun:
        return False
    return True


def defined(paths, *elsewhere):
    """Those of the paths that this harness defines."""
    ours = {f".physical_layout.{name}" for name in record.PHYSICAL_LAYOUT} | {".ordering.mode"}
    return {p for p in paths if p.endswith(tuple(ours)) or not any(part in p for part in elsewhere)}


@pytest.mark.parametrize("name, workload", EXAMPLES, ids=lambda v: v)
def test_every_field_of_a_real_record_is_required_and_has_a_type(name, workload):
    """Fields come from real records, not from a list, so one added anywhere is checked here without being named."""
    run = example(name, workload)
    assert is_whole(run)
    lacking, malformed, null = set(), set(), set()
    seen = {}
    for container, key, path in places(run):
        # Each kind of place a few times: subjects and observations differ in form, samples do not.
        if seen.setdefault(path, 0) >= 8:
            continue
        seen[path] += 1
        kept = container[key]
        if isinstance(container, dict):
            names = list(container.items())
            del container[key]
            lacking |= {path} if is_whole(run) else set()
            container.clear()
            container.update(names)
        container[key] = {"malformed": []}
        malformed |= {path} if is_whole(run) else set()
        if kept is not None:
            container[key] = None
            null |= {path} if is_whole(run) else set()
        container[key] = kept
    assert is_whole(run)
    assert defined(lacking, *OPEN, *NAMED) <= MAY_LACK
    # A path that ends in an open object accepts any object there.
    assert {p for p in defined(malformed, *OPEN) if f".{p}.".endswith(OPEN) is False} == set()
    assert defined(null, *OPEN) <= MAY_BE_NULL


@pytest.mark.parametrize("path", RESULTS, ids=lambda p: p.parent.name)
def test_no_committed_process_can_leave_the_pin_or_the_contract(path):
    run = json.loads(path.read_text())
    judged = [o for o in run["observations"] if (o["lane"], o["status"]) == ("equivalent", "valid")]
    assert judged
    changes = (
        lambda o: {"engine": None},
        lambda o: {"engine": {**o["engine"], "target_partitions": 77}},
        lambda o: {"engine": {**o["engine"], "batch_size": 77}},
        lambda o: {"contract": "another/1"},
        lambda o: {"adapter": "another"},
    )
    for change in changes:
        # All at once: each process is one side's, and every side has to notice.
        broken = {id(o): {**o, **change(o)} for o in judged}
        read_back = read({**run, "observations": [broken.get(id(o), o) for o in run["observations"]]})
        for o in judged:
            defects = read_back.defects(o["subject"], o["lane"], o["workload"])
            assert any(d.startswith(f"block {o['block']} ") for d in defects), (o["block"], o["workload"])


@pytest.mark.parametrize("path", RESULTS, ids=lambda p: p.parent.name)
def test_no_committed_process_can_contradict_the_others_on_its_answer(path):
    """Whatever the workload, subject and lane, and whatever the verdict was."""
    run = json.loads(path.read_text())
    judged = [o for o in run["observations"] if o["status"] in record.JUDGED]
    changes = {
        "the rows or the verdict": lambda o: o["samples"].update(rows=[n + 1 + o["block"] for n in o["samples"]["rows"]]),
        "the default engine layout": lambda o: o["engine"].update(default_batch_size=1 + o["block"]),
        # Digests of their own are right only for a sum of floats.
        "the right answer": lambda o: [r.update(sha256=f"{o['block']:064x}") for r in o["results"][:1]],
    }
    for topic, change in changes.items():
        broken = {id(o): copy.deepcopy(o) for o in judged}
        for o in broken.values():
            change(o)
        read_back = read({**run, "observations": [broken.get(id(o), o) for o in run["observations"]]})
        for o in judged:
            tolerant = run["suite"]["workloads"][o["workload"]]["float_rel_tol"] is not None
            if topic == "the right answer" and (tolerant or o["status"] != "valid"):
                continue
            if topic == "the rows or the verdict" and len(o["results"]) + tolerant > 1:
                continue  # Its digests need not recur in another process.
            defects = read_back.defects(o["subject"], o["lane"], o["workload"])
            assert any(f"contradicts itself on {topic}" in d for d in defects), (topic, o["workload"], o["lane"])


@pytest.mark.parametrize("path", RESULTS, ids=lambda p: p.parent.name)
def test_the_committed_runs_are_whole(path):
    record.Run(path.read_bytes()).require_whole()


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
