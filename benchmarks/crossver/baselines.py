"""Named baselines: saved runs that are never edited, with the history of which one is current.

``<root>/<name>/<sha256>.json`` is the run, byte for byte, and
``<root>/<name>/history.json`` lists every run the name has pointed at, the
last being current. Replacing a baseline appends to that list with a reason
and leaves the old run in place. One process at a time does so for a name, from
reading the list to replacing it, so that no entry is lost and a name that got
its first run meanwhile is not taken for a new one.
"""

from __future__ import annotations

import datetime
import json
import re
from pathlib import Path
from typing import Any

from .compare import identity, side
from .output import keep, locked, replace_json
from .record import EQUIVALENT, LANES, VALID, Run
from .subjects import InvalidInput


def read_run(path: Path) -> Run:
    """The run in a file, checked."""
    try:
        return Run(path.read_bytes())
    except OSError as error:
        raise InvalidInput(f"{path} is not a readable run: {error}") from error


def _directory(root: Path, name: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9][\w.-]*", name):
        raise InvalidInput(f"{name!r} is not a baseline name")
    return root / name


def history(root: Path, name: str) -> list[dict[str, Any]]:
    path = _directory(root, name) / "history.json"
    if not path.exists():
        return []
    entries = json.loads(path.read_text())
    if not isinstance(entries, list) or not all(
        isinstance(e, dict) and isinstance(e.get("subject"), str)
        and isinstance(e.get("run_sha256"), str) and re.fullmatch("[a-f0-9]{64}", e["run_sha256"])
        for e in entries
    ):
        raise InvalidInput(f"malformed baseline history: {path}")
    return entries


def save(root: Path, name: str, run_path: Path, label: str, *, reason: str, replace: bool) -> dict[str, Any]:
    """Make a subject of a run the current baseline of ``name``."""
    if not reason.strip():
        raise InvalidInput("give a nonempty --reason")
    run = read_run(run_path)
    subject = run.subject(label)
    if EQUIVALENT not in run["plan"]["lanes"]:
        raise InvalidInput("a baseline needs the equivalent-contract lane")
    for workload in run["plan"]["workloads"]:
        outcome = side(run, label, EQUIVALENT, workload)
        if outcome["status"] not in (VALID, "unsupported"):
            raise InvalidInput(f"{workload} is {outcome['status']} for {label}: not a baseline")
        if others := run.contradicting(label, EQUIVALENT, workload):
            # Its own record is whole, but the run holds evidence that it may be the wrong one.
            raise InvalidInput(f"{workload} of {label} is contradicted by {', '.join(others)}: not a baseline")
    if not any(
        side(run, label, lane, workload)["status"] == VALID and not run.contradicting(label, lane, workload)
        for lane in LANES
        if lane in run["plan"]["lanes"]
        for workload in run["plan"]["workloads"]
    ):
        # Either lane will do: a build whose layout cannot be pinned has only the defaults lane.
        raise InvalidInput(f"{label} has no valid result in either lane, so nothing could be compared with it: not a baseline")
    directory = _directory(root, name)
    with locked(directory):
        entries = history(root, name)
        if entries and not replace:
            raise InvalidInput(f"the baseline {name} exists; pass --replace with a reason to supersede it")
        keep(directory / f"{run.sha256}.json", run.data)
        entry = {
            "run_sha256": run.sha256,
            "subject": label,
            "build": identity(subject),
            "reason": reason,
            "saved": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"),
        }
        replace_json(directory / "history.json", [*entries, entry])
    return entry


def load(root: Path, name: str) -> tuple[Run, str]:
    """The current run of a baseline and its subject, refusing an edited file."""
    entries = history(root, name)
    if not entries:
        raise InvalidInput(f"there is no baseline {name} under {root}")
    current = entries[-1]
    run = read_run(_directory(root, name) / f"{current['run_sha256']}.json")
    if run.sha256 != current["run_sha256"]:
        raise InvalidInput(f"the baseline {name} was edited: its run is {run.sha256}, not {current['run_sha256']}")
    return run, current["subject"]
