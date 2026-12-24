"""Compare two subjects of saved runs. Pure: the same runs always give the same diff.

A ratio is computed only between results that answer the same question, were
both validated, and ran in the same environment. Anything else gets a status
and its reasons instead. Nothing here judges a ratio: there is no threshold.
"""

from __future__ import annotations

from typing import Any

from .stats import ratio, summarize

RUN_SCHEMA = "ltseq-crossver-run/1"
DIFF_SCHEMA = "ltseq-crossver-diff/1"
FLAT_SCHEMA = "ltseq-crossver-flat/1"

EQUIVALENT = "equivalent"
DEFAULTS = "defaults"
LANES = (EQUIVALENT, DEFAULTS)

# The statuses of a comparison. The first two have ratios.
COMPARABLE = "comparable"
EQUIVALENT_ADAPTER = "equivalent_adapter"
CHANGED_SEMANTICS = "changed_semantics"
# A side's own status, worst first. The worst of either side is the comparison's.
SIDE_PROBLEMS = ("environment_mismatch", "execution_failure", "wrong_result", "unsupported", "unverified")
VALID = "valid"

METRICS = ("wall_s", "cpu_s", "plan_s", "execute_s", "first_output_s", "peak_rss_bytes")


class IncompatibleRun(ValueError):
    """A file that is not a run this version reads, or that lacks the subject asked for."""


def subject_of(run: dict[str, Any], label: str) -> dict[str, Any]:
    if run.get("schema") != RUN_SCHEMA:
        raise IncompatibleRun(f"the run has the schema {run.get('schema')!r}, not {RUN_SCHEMA!r}")
    if label not in run["subjects"]:
        raise IncompatibleRun(f"the run has no subject {label!r}, only {', '.join(run['subjects'])}")
    return run["subjects"][label]


def side(run: dict[str, Any], label: str, lane: str, workload: str) -> dict[str, Any]:
    """One subject's outcome on one workload: its status and the summary of its samples."""
    subject = subject_of(run, label)
    observations = [
        o
        for o in run["observations"]
        if (o["subject"], o["lane"], o["workload"]) == (label, lane, workload)
    ]
    problems = [(o["status"], o.get("reason") or "") for o in observations if o["status"] != VALID]
    if subject["status"] != "ready":
        problems.append((subject["status"], subject.get("reason") or ""))
    elif not observations:
        problems.append(("execution_failure", "the run holds no observation"))
    status = next((s for s in SIDE_PROBLEMS if any(p[0] == s for p in problems)), VALID)
    result: dict[str, Any] = {
        "status": status,
        "reasons": sorted({reason for s, reason in problems if s == status}),
        "adapters": sorted({o["adapter"] for o in observations if o.get("adapter")}),
        "contracts": sorted({o["contract"] for o in observations if o.get("contract")}),
        "engine": next((o["engine"] for o in observations if o.get("engine")), None),
    }
    if status not in (VALID, "unverified"):
        return result  # Its timings measure something else, so they are not summarized.
    metrics = {
        name: summarize([v for o in observations for v in o["samples"][name]]) for name in METRICS
    }
    metrics["setup_s"] = summarize([o["setup_s"] for o in observations])
    dataset = run["suite"]["workloads"][workload]["dataset"]
    rows = run["suite"]["datasets"][dataset]["rows"]
    wall = metrics["wall_s"]
    result["metrics"] = metrics
    result["input_rows"] = rows
    result["rows_per_s"] = rows / wall["median"] if wall and wall["median"] else None
    result["other_cpu_cores_max"] = max(
        (o["other_cpu_cores"] for o in observations if o.get("other_cpu_cores") is not None), default=None
    )
    return result


def environment(run: dict[str, Any], label: str) -> dict[str, Any]:
    """Everything but the data that must be equal for two timings to differ only by the build."""
    host = {f"host.{k}": v for k, v in run["host"].items()}
    interpreter = subject_of(run, label).get("interpreter") or {}
    return {
        "suite": [run["suite"]["id"], run["suite"]["version"]],
        "suite digest": run["suite"]["sha256"],
        "warmups": run["plan"]["warmups"],
        "trials": run["plan"]["trials"],
        **host,
        **{f"interpreter.{k}": v for k, v in interpreter.items()},
    }


def dataset_of(run: dict[str, Any], workload: str) -> dict[str, Any]:
    """The digest of the data a workload read. Runs of other workloads may lack the suite's other data."""
    name = run["suite"]["workloads"][workload]["dataset"]
    return {f"dataset.{name}": run["suite"]["datasets"][name]["sha256"]}


def environment_differences(base: dict[str, Any], candidate: dict[str, Any]) -> list[str]:
    found = []
    for name in sorted(base.keys() | candidate.keys()):
        a, b = base.get(name), candidate.get(name)
        if a != b:
            detail = "" if len(repr((a, b))) > 160 else f": {a} against {b}"
            found.append(f"{name} differs{detail}")
    return found


def block_ratios(run: dict[str, Any], base: str, candidate: str, lane: str, workload: str) -> list[float]:
    """The wall-time ratio within each block, where the two ran next to each other."""
    medians: dict[tuple[int, str], float] = {}
    for o in run["observations"]:
        if o["lane"] == lane and o["workload"] == workload and o["status"] == VALID:
            summary = summarize(o["samples"]["wall_s"])
            assert summary is not None
            medians[o["block"], o["subject"]] = summary["median"]
    ratios = (
        ratio(medians.get((block, candidate)), medians.get((block, base)))
        for block in range(run["plan"]["blocks"])
    )
    return [r for r in ratios if r is not None]


def compare_sides(
    base: dict[str, Any], candidate: dict[str, Any], mismatches: list[str], lane: str
) -> tuple[str, list[str]]:
    """The status of a comparison and why."""
    statuses = [base["status"], candidate["status"]]
    reasons = [
        f"{name}: {reason}"
        for name, s in (("base", base), ("candidate", candidate))
        for reason in s["reasons"]
    ]
    if mismatches:
        return "environment_mismatch", [*mismatches, *reasons]
    # The pinned layout is part of the equivalent lane's question; in the
    # defaults lane each build's own layout is part of the answer.
    if lane == EQUIVALENT and base["engine"] and candidate["engine"]:
        effective = [
            {k: v for k, v in s["engine"].items() if not k.startswith("default_")} for s in (base, candidate)
        ]
        if effective[0] != effective[1]:
            return "environment_mismatch", [f"engine layout differs: {effective[0]} against {effective[1]}", *reasons]
    for problem in SIDE_PROBLEMS[:-1]:
        if problem in statuses:
            return problem, reasons
    if base["contracts"] != candidate["contracts"]:
        contracts = [" and ".join(s["contracts"]) for s in (base, candidate)]
        return CHANGED_SEMANTICS, [f"the base answers {contracts[0]}, the candidate {contracts[1]}", *reasons]
    if "unverified" in statuses:
        return "unverified", reasons
    if base["adapters"] != candidate["adapters"]:
        adapters = [" and ".join(s["adapters"]) for s in (base, candidate)]
        return EQUIVALENT_ADAPTER, [f"the base ran {adapters[0]}, the candidate {adapters[1]}"]
    return COMPARABLE, []


def identity(subject: dict[str, Any]) -> dict[str, Any]:
    """The part of a subject that names its build."""
    names = ("label", "requested", "version", "commit", "wheel", "wheel_sha256", "extension_sha256")
    result = {name: subject.get(name) for name in names}
    recorded = subject.get("build") or {}
    result["rustc"] = (recorded.get("rustc") or "").split("\n")[0] or None
    result["release_profile"] = recorded.get("release_profile")
    return result


def compare(
    base_run: dict[str, Any],
    base: str,
    candidate_run: dict[str, Any],
    candidate: str,
    digests: tuple[str, str],
) -> dict[str, Any]:
    """The diff of two subjects. ``digests`` are those of the run files, which it cites."""
    subjects = subject_of(base_run, base), subject_of(candidate_run, candidate)
    mismatches: list[str] = []
    if all(s["status"] == "ready" for s in subjects):
        mismatches = environment_differences(environment(base_run, base), environment(candidate_run, candidate))
    interleaved = digests[0] == digests[1]
    lanes: dict[str, Any] = {}
    for lane in LANES:
        rows = []
        planned = [p["workloads"] for p in (base_run["plan"], candidate_run["plan"]) if lane in p["lanes"]]
        if len(planned) < 2:
            continue
        for workload in (w for w in planned[0] if w in planned[1]):
            sides = side(base_run, base, lane, workload), side(candidate_run, candidate, lane, workload)
            data = environment_differences(dataset_of(base_run, workload), dataset_of(candidate_run, workload))
            status, reasons = compare_sides(*sides, [*mismatches, *data], lane)
            row: dict[str, Any] = {"workload": workload, "status": status, "reasons": reasons, "ratios": None}
            if status in (COMPARABLE, EQUIVALENT_ADAPTER):
                medians = [{m: (s["metrics"][m] or {}).get("median") for m in METRICS} for s in sides]
                row["ratios"] = {m: ratio(medians[1][m], medians[0][m]) for m in METRICS}
                blocks = block_ratios(base_run, base, candidate, lane, workload) if interleaved else []
                row["block_wall_ratios"] = {"min": min(blocks), "max": max(blocks), "n": len(blocks)} if blocks else None
            rows.append({**row, "base": sides[0], "candidate": sides[1]})
        lanes[lane] = rows
    return {
        "schema": DIFF_SCHEMA,
        "suite": {k: base_run["suite"][k] for k in ("id", "version", "sha256")},
        "base": {**identity(subjects[0]), "run_sha256": digests[0]},
        "candidate": {**identity(subjects[1]), "run_sha256": digests[1]},
        "same_build": subjects[0].get("wheel_sha256") == subjects[1].get("wheel_sha256"),
        "interleaved": interleaved,
        "plan": base_run["plan"],
        "host": {k: base_run["host"][k] for k in ("cpu_model", "usable_cpus", "os", "kernel")},
        "lanes": lanes,
    }


# --- Markdown -----------------------------------------------------------------


def _seconds(value: float) -> str:
    return f"{value * 1000:.2f} ms" if value < 1 else f"{value:.3f} s"


def _side(s: dict[str, Any]) -> str:
    wall = (s.get("metrics") or {}).get("wall_s")
    if s["status"] != VALID or wall is None:
        return s["status"].replace("_", " ")
    return f"{_seconds(wall['median'])} ({_seconds(wall['p25'])} to {_seconds(wall['p75'])})"


def _ratio(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.3f}"


def _build(name: str, s: dict[str, Any]) -> str:
    commit = f"commit `{s['commit']}`" if s["commit"] else "commit not recorded"
    asked = f"{s['requested']['kind']}:{s['requested']['value']}"
    return (
        f"- {name} `{s['label']}` (`{asked}`): ltseq {s['version']}, {commit}, "
        f"wheel `{(s['wheel_sha256'] or 'none')[:16]}`, {s['rustc'] or 'compiler not recorded'}; run `{s['run_sha256'][:16]}`"
    )


LANE_TEXT = {
    EQUIVALENT: (
        "## Equivalent contracts",
        "Both builds answer the same contract at the same pinned engine layout.",
    ),
    DEFAULTS: (
        "## Defaults",
        "Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.",
    ),
}


def render(diff: dict[str, Any]) -> str:
    """The diff as Markdown."""
    plan = diff["plan"]
    lines = [
        f"# {diff['suite']['id']} v{diff['suite']['version']}: `{diff['base']['label']}` against `{diff['candidate']['label']}`",
        "",
        _build("Base", diff["base"]),
        _build("Candidate", diff["candidate"]),
        f"- Same build: {'yes, so every ratio below is noise' if diff['same_build'] else 'no'}",
        f"- Interleaved: {'yes' if diff['interleaved'] else 'no, two separate runs, so drift between them is in the ratios'}",
        f"- {plan['blocks']} blocks of {plan['trials']} trials after {plan['warmups']} warm-ups, each block a new process",
        f"- {diff['host']['cpu_model']}, {len(diff['host']['usable_cpus'] or [])} usable CPUs, {diff['host']['os']}",
        "",
        "Times are medians with the 25th to 75th percentile. A ratio is candidate over base, below 1 where the",
        "candidate is faster; the block range is its spread over the blocks. No ratio is given where the two",
        "results do not answer the same, validated question. No threshold is applied.",
    ]
    for lane, rows in diff["lanes"].items():
        title, text = LANE_TEXT[lane]
        lines += ["", title, "", text, ""]
        if pin := plan["pin"] if lane == EQUIVALENT else None:
            lines += [f"Layout: {', '.join(f'{k} {v}' for k, v in pin.items())}.", ""]
        lines += [
            "| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        notes: dict[str, list[str]] = {}
        for row in rows:
            cells = [row["workload"], row["status"].replace("_", " "), _side(row["base"]), _side(row["candidate"])]
            if row["ratios"]:
                blocks = row["block_wall_ratios"]
                cells += [
                    _ratio(row["ratios"]["wall_s"]),
                    f"{blocks['min']:.3f} to {blocks['max']:.3f}" if blocks else "n/a",
                    *(_ratio(row["ratios"][m]) for m in ("cpu_s", "first_output_s", "peak_rss_bytes")),
                ]
            else:
                cells += ["suppressed", "", "", "", ""]
            lines.append(f"| {' | '.join(cells)} |")
            for reason in row["reasons"]:
                notes.setdefault(" ".join(reason.split())[:300], []).append(row["workload"])
        if notes:
            lines.append("")
        for reason, workloads in notes.items():
            where = "every workload" if len(workloads) == len(rows) > 1 else ", ".join(f"`{w}`" for w in workloads)
            lines.append(f"- {where}: {reason}")
    return "\n".join(lines) + "\n"


# --- Export -------------------------------------------------------------------

# What no build reports yet, by the name a consumer would look for.
MISSING = {
    "physical_planning_s": "DataFusion plans when the terminal runs, so this time is inside execute_s",
    "operator_metrics": "the engine does not return per-operator rows, time or spills",
    "kernel": "whether a specialized kernel ran, and why it declined, is not reported",
    "bytes_read": "neither the engine nor the harness counts storage reads",
}


def flatten(run: dict[str, Any]) -> dict[str, Any]:
    """One flat record per subject, lane and workload, for consumers outside this harness (#230).

    A metric is always present: a number, or ``None`` with its reason under ``missing``.
    """
    records = []
    for label, subject in run["subjects"].items():
        for lane in run["plan"]["lanes"]:
            for workload in run["plan"]["workloads"]:
                s = side(run, label, lane, workload)
                metrics: dict[str, Any] = dict.fromkeys(MISSING)
                missing = dict(MISSING)
                for name in (*METRICS, "setup_s"):
                    summary = (s.get("metrics") or {}).get(name)
                    metrics[name] = summary and summary["median"]
                    if summary is None:
                        missing[name] = (
                            f"the result is {s['status']}"
                            if "metrics" not in s
                            else "a scalar result has no first batch"
                            if name == "first_output_s"
                            else "not supported on this platform"
                        )
                metrics["rows_per_s"] = s.get("rows_per_s")
                if metrics["rows_per_s"] is None:
                    missing["rows_per_s"] = f"the result is {s['status']}"
                records.append(
                    {
                        "suite": f"{run['suite']['id']}/{run['suite']['version']}",
                        "subject": label,
                        "commit": subject.get("commit"),
                        "wheel_sha256": subject.get("wheel_sha256"),
                        "lane": lane,
                        "workload": workload,
                        "contract": " ".join(s["contracts"]) or None,
                        "adapter": " ".join(s["adapters"]) or None,
                        "status": s["status"],
                        "metrics": metrics,
                        "missing": missing,
                    }
                )
    return {"schema": FLAT_SCHEMA, "records": records}
