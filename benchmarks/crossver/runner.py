"""Run a suite over resolved subjects in fresh processes, and validate every result."""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import re
import runpy
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import api, catalog, host
from .output import keep, replace_json
from .record import (
    EQUIVALENT,
    RUN_SCHEMA,
    VALID,
    IncompatibleRun,
    Run,
    check_answer,
    check_frame,
    order,
)
from .subjects import (
    REQUIREMENTS,
    EnvironmentMismatch,
    InvalidInput,
    Store,
    environment,
    sha256_file,
)
from .worker import SCRATCH_FAILED, export_path

HERE = Path(__file__).resolve().parent
# What the worker and the reference load. Their digest is part of the suite's
# identity, since a change to any of them can change what is measured.
STAGED = ("__init__.py", "api.py", "content.py", "worker.py", "reference.py", "suites/__init__.py")


def load_suite(name: str, root: Path = HERE) -> api.Suite:
    path = root / "suites" / f"{name}.py"
    if not name.isidentifier() or not path.is_file():
        raise InvalidInput(f"there is no suite {name}")
    suite = runpy.run_path(str(path)).get("SUITE")
    if not isinstance(suite, api.Suite):
        raise InvalidInput(f"there is no suite {name}")
    api.check_suite(suite)
    return suite


def stage(name: str, directory: Path) -> str:
    """Copy the measured half of the harness out of the checkout; the digest of what was copied."""
    digest = hashlib.sha256()
    for relative in (*STAGED, f"suites/{name}.py"):
        data = (HERE / relative).read_bytes()
        target = directory / "crossver" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as file:
            file.write(data)
        digest.update(f"{relative}\0{len(data)}\0".encode() + data)
    return digest.hexdigest()


def schedule(plan: dict[str, Any], labels: list[str]) -> Iterator[tuple[int, str, str, int, str]]:
    """``(block, workload, lane, position, subject)``: the subjects of a comparison run back to back."""
    for block in range(plan["blocks"]):
        for workload in plan["workloads"]:
            for lane in plan["lanes"]:
                for position, label in enumerate(order(labels, block)):
                    yield block, workload, lane, position, label


def path_pattern(path: Path) -> re.Pattern[str]:
    """Where ``path`` stands in a text, and not where a sibling with a longer name does.

    Whatever is before it does not matter (``-L/home/me``, ``file:///home/me``):
    a path too many replaced is harmless, one too few is published. Only a path
    of one component, such as ``/app``, is also found inside other names
    (``feature/app``), so it has to begin like a path or follow a flag or ``file://``.
    """
    before = r"" if len(path.parts) > 2 else r"(?:(?<![\w./-])|(?<=-[A-Za-z])|(?<=file://))"
    return re.compile(before + re.escape(str(path)) + r"(?![\w-])")


class Session:
    """The staged files and scratch space of one run."""

    def __init__(self, suite_name: str, store: Store, repo: Path, timeout: float) -> None:
        if not suite_name.isidentifier():
            raise InvalidInput(f"there is no suite {suite_name}")
        self.store, self.timeout = store, timeout
        paths = {Path.home(): "~", Path.home().resolve(): "~", repo.expanduser().resolve(): "$REPO", store.root: "$STORE"}
        self.prefixes = [
            (path_pattern(path), name)
            for path, name in sorted(paths.items(), key=lambda pair: -len(str(pair[0])))
            if path != path.parent
        ]
        (store.root / "tmp").mkdir(exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix="run-", dir=store.root / "tmp"))
        self.cwd = self.directory / "cwd"
        try:
            self.cwd.mkdir()
            self.suite_module = f"crossver.suites.{suite_name}"
            self.suite_sha256 = stage(suite_name, self.directory)
            self.suite = load_suite(suite_name, self.directory / "crossver")
            self.requirements = self.directory / "requirements.txt"
            with self.requirements.open("xb") as file:
                file.write(REQUIREMENTS.read_bytes())
        except BaseException:
            self.close()
            raise
        self.calls = 0

    def scrub(self, value: Any) -> Any:
        """Redact local path prefixes in messages and configuration before JSON encoding."""
        if isinstance(value, dict):
            return {self.scrub(key): self.scrub(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.scrub(item) for item in value]
        if isinstance(value, str):
            for pattern, name in self.prefixes:
                value = pattern.sub(name, value)
        return value

    def call(self, python: Path, script: str, request: dict[str, Any]) -> dict[str, Any]:
        """Run a staged script in ``python``; what it answered, or how it died."""
        self.calls += 1
        paths = [self.directory / f"{self.calls}.{kind}.json" for kind in ("request", "response")]
        paths[0].write_text(json.dumps({"suite_module": self.suite_module, **request}))
        kept = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "TZ")
        try:
            done = subprocess.run(
                [python, "-I", self.directory / "crossver" / script, *paths],
                cwd=self.cwd,
                env={k: os.environ[k] for k in kept if k in os.environ},
                capture_output=True,
                text=True,
                errors="replace",
                check=False,
                timeout=self.timeout,
            )
        except subprocess.TimeoutExpired:
            return {"status": "execution_failure", "reason": f"no answer within {self.timeout:g} s"}
        if done.returncode == SCRATCH_FAILED:
            # Not the build's fault, so it must not become an observation of the build.
            raise InvalidInput(f"a measured process could not write its files: {done.stderr.strip()[-2000:]}")
        if done.returncode or not paths[1].exists():
            tail = done.stderr.strip()[-2000:]
            return {"status": "execution_failure", "reason": f"the process ended with {done.returncode}: {tail}"}
        return json.loads(paths[1].read_text())

    def close(self) -> None:
        shutil.rmtree(self.directory, ignore_errors=True)


def generate(session: Session, reference: Path, dataset: api.Dataset) -> Path:
    """The dataset's file, regenerated if the store lacks it and refused unless its digests are the suite's."""
    path = session.store.root / "datasets" / f"{dataset.id}-{dataset.sha256[:16]}.parquet"
    if path.exists():
        if sha256_file(path) != dataset.sha256:
            raise InvalidInput(f"the stored file of {dataset.id} was changed; delete {path}")
        return path
    path.parent.mkdir(exist_ok=True)
    partial = session.directory / f"{dataset.id}.parquet"
    answer = session.call(reference, "reference.py", {"action": "dataset", "dataset": dataset.id, "path": str(partial)})
    if "sha256" not in answer:
        raise InvalidInput(f"{dataset.id} could not be generated: {answer['reason']}")
    frozen = {name: getattr(dataset, name) for name in ("content_sha256", "writer", "sha256")}
    if answer != frozen:
        raise InvalidInput(f"{dataset.id} regenerated as {answer}, but the suite froze {frozen}")
    partial.chmod(0o444)
    partial.replace(path)
    return path


def validate(session: Session, reference: Path, files: dict[str, Path], pending: list[dict[str, Any]]) -> None:
    """Replace the status ``measured`` of each pending observation by the reference's verdicts.

    Every distinct result of its timed trials is judged. One wrong trial makes
    the observation wrong, since its samples are summarized together.
    """
    if not pending:
        return
    judged = [(o, result) for o in pending for result in o["results"]]
    results = [
        {"workload": o["workload"], "contract": o["contract"], "path": export_path(o["export"], index)}
        for o in pending
        for index in range(len(o["results"]))
    ]
    answer = session.call(
        reference,
        "reference.py",
        {"action": "validate", "results": results, "datasets": {k: str(v) for k, v in files.items()}},
    )
    if "verdicts" not in answer:
        raise InvalidInput(f"the reference failed: {answer['reason']}")
    for (_, result), (status, reason) in zip(judged, answer["verdicts"], strict=True):
        result["status"] = status
        if reason:
            result["reason"] = reason
    for observation in pending:
        verdicts = observation["results"]
        worst = next((r for s in ("wrong_result", "unverified") for r in verdicts if r["status"] == s), None)
        observation["status"] = worst["status"] if worst else VALID
        if worst:
            which = f"trials {', '.join(str(t + 1) for t in worst['trials'])}: " if len(verdicts) > 1 else ""
            observation["reason"] = which + worst["reason"]


@dataclass(frozen=True)
class DataOptions:
    """Where catalog datasets come from. Generated ones need none of it."""

    clone: Path | None = None
    cache: Path = Path("~/.cache/ltseq-benchmark-datasets")
    offline: bool = False


def prepare(
    session: Session, reference: Path, suite: api.Suite, used: set[str], options: DataOptions, log: Callable[[str], None]
) -> tuple[dict[str, Path], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """The verified file, the description and the preparation record of each dataset used."""
    files, descriptions, preparation = {}, {}, {}
    for dataset in suite.datasets:
        if dataset.id not in used:
            continue
        if isinstance(dataset, api.CatalogDataset):
            log(f"preparing {dataset.id} from the dataset catalog")
            files[dataset.id], descriptions[dataset.id], preparation[dataset.id] = catalog.prepare(
                session.store, dataset, clone=options.clone, cache=options.cache, offline=options.offline
            )
        else:
            files[dataset.id] = generate(session, reference, dataset)
            descriptions[dataset.id] = api.describe_generated(dataset)
    return files, descriptions, preparation


def execute(
    session: Session,
    subjects: list[dict[str, Any]],
    plan: dict[str, Any],
    log: Callable[[str], None],
    data: DataOptions = DataOptions(),
) -> Run:
    """Run the plan and return the run, ready to be saved.

    Everything known before the first measured process is checked before it,
    each process when it ends, and the whole once the results are judged.
    """
    suite, store = session.suite, session.store
    checkpoint = store.root / "pending" / f"{session.directory.name}.json"
    try:
        requirements_sha256 = sha256_file(session.requirements)
        reference = environment(store, None, session.requirements)
        used = {suite.workload(name).dataset for name in plan["workloads"]}
        files, descriptions, preparation = prepare(session, reference, suite, used, data, log)
        pythons: dict[str, Path] = {}
        for subject in subjects:
            subject["status"], subject["reason"] = "ready", None
            try:
                pythons[subject["label"]] = environment(store, subject["wheel_sha256"], session.requirements)
            except EnvironmentMismatch as error:
                subject["status"], subject["reason"] = "environment_mismatch", str(error)
                log(f"{subject['label']} cannot be installed; it will not be measured")

        by_label = {s["label"]: s for s in subjects}
        observations: list[dict[str, Any]] = []

        machine = host.describe(plan["cpus"])

        def record() -> dict[str, Any]:
            run = {
                "schema": RUN_SCHEMA,
                "started": started.isoformat(timespec="seconds"),
                "suite": {**api.describe(suite, descriptions), "sha256": session.suite_sha256},
                "preparation": preparation,
                "requirements_sha256": requirements_sha256,
                "controller": {"python": sys.version.split()[0]},
                "host": machine,
                "plan": plan,
                "subjects": {s["label"]: {k: v for k, v in s.items() if k != "files"} for s in subjects},
                "observations": [{k: v for k, v in o.items() if k != "export"} for o in observations],
            }
            # Paths can be anywhere a message or a cargo configuration is.
            return session.scrub(run)

        def save_pending() -> None:
            # Keep what is measured if a later block, the disk or the reference
            # fails. It cannot pass for a run, even when no worker returned a
            # result to judge.
            replace_json(checkpoint, {**record(), "schema": "ltseq-crossver-pending/1"})

        started = datetime.datetime.now(datetime.UTC)
        check_frame(record())
        block_done = -1
        for block, name, lane, position, label in schedule(plan, list(by_label)):
            if block != block_done:
                if observations:
                    save_pending()
                log(f"block {block + 1} of {plan['blocks']}")
                block_done = block
            if label not in pythons:
                continue
            workload = suite.workload(name)
            subject = by_label[label]
            export = session.directory / f"{len(observations)}.arrow"
            answer = session.call(
                pythons[label],
                "worker.py",
                {
                    "identity": {k: subject[k] for k in ("version", "extension", "files")},
                    "workload": name,
                    "contract": workload.contract if lane == EQUIVALENT else None,
                    "pin": plan["pin"] if lane == EQUIVALENT else None,
                    "dataset": str(files[workload.dataset]),
                    "warmups": plan["warmups"],
                    "trials": plan["trials"],
                    "cpus": plan["cpus"],
                    "export": str(export),
                },
            )
            interpreter = answer.pop("interpreter", None)
            if interpreter is not None:
                subject["interpreter"] = interpreter
            where = {"block": block, "position": position, "lane": lane, "workload": name, "subject": label}
            check_answer({**where, **answer})  # Now, and not after hours of measuring.
            observations.append({**where, **answer, "export": str(export)})
        save_pending()
        validate(session, reference, files, [o for o in observations if o["status"] == "measured"])
        for dataset_id, path in files.items():
            if sha256_file(path) != descriptions[dataset_id]["sha256"]:
                raise InvalidInput(f"{dataset_id} changed during the run")
        result = finish(record(), store)
        kept = store.root / "runs" / f"{result.sha256}.json"
        keep(kept, result.data)
        log(f"stored run: {kept}")
        checkpoint.unlink()
        return result
    except BaseException:
        if checkpoint.exists():
            log(f"unvalidated measurements of the finished blocks: {checkpoint}")
        raise


def finish(record: dict[str, Any], store: Store) -> Run:
    """The harness's own output as a run, held to what every reader holds it to.

    A record that is not whole here is a defect of the harness, or a build whose
    processes contradict each other. It is kept for whoever looks into it, but
    not as a run.
    """
    data = (json.dumps(record) + "\n").encode()
    try:
        run = Run(data)
        run.require_whole()
    except IncompatibleRun as error:
        kept = store.root / "refused" / f"{hashlib.sha256(data).hexdigest()}.json"
        keep(kept, data)
        raise IncompatibleRun(f"{error}. It was measured but is no run; its record is {kept}") from error
    return run
