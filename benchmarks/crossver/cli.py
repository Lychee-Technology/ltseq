#!/usr/bin/env python3
"""Cross-version benchmarks of LTSeq builds (#599). Needs git and uv, and cargo to build a revision.

    python benchmarks/crossver/cli.py run --subject old=tag:v0.1.0 --subject new=commit:HEAD --out DIR
    python benchmarks/crossver/cli.py compare DIR/run.json --base old --candidate new
    python benchmarks/crossver/cli.py baseline save NAME DIR/run.json --subject old --reason "first"
    python benchmarks/crossver/cli.py export DIR/run.json

The controller uses the standard library only and never imports ``ltseq``.
docs/BENCHMARK_CROSS_VERSION.md describes the method, the statuses and how
to choose and replace a baseline.

Exit status: 0 when the command did its work, whatever the ratios are; 1 when
``compare --check`` finds another diff; 2 when an input cannot be used.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import sys
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    # This directory holds modules named like common packages; only its parent is needed.
    here = str(Path(__file__).resolve().parent)
    sys.path[:] = [entry for entry in sys.path if entry != here]
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from crossver import baselines, compare, record, runner, subjects
else:
    from . import baselines, compare, record, runner, subjects

REPO = Path(__file__).resolve().parents[2]


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def default_store() -> Path:
    return Path(os.environ.get("XDG_CACHE_HOME") or "~/.cache") / "ltseq-bench"


def default_dataset_cache() -> Path:
    """The default of the catalog's own command, so that both use one download."""
    return Path(os.environ.get("XDG_CACHE_HOME") or "~/.cache") / "ltseq-benchmark-datasets"


def parse_cpus(text: str) -> list[int]:
    """``0-3,6`` as a list of CPU numbers."""
    cpus: set[int] = set()
    for part in text.split(","):
        first, _, last = part.partition("-")
        cpus.update(range(int(first), int(last or first) + 1))
    if not cpus:
        raise ValueError(text)
    return sorted(cpus)


def new_diff_files(stem: Path) -> tuple[Path, Path]:
    """The two files of a diff, neither of which may exist.

    Any existing file is refused, not only this command's inputs: it can be a
    run or a saved baseline under any name, path or link, and nothing else
    holds a run's observations.
    """
    files = stem.with_name(stem.name + ".json"), stem.with_name(stem.name + ".md")
    for path in files:
        if os.path.lexists(path):
            raise subjects.InvalidInput(f"{path} exists; a diff never overwrites a file")
    return files


def write_diff(diff: dict[str, Any], stem: Path) -> None:
    as_json, as_markdown = new_diff_files(stem)
    subjects.write_json(as_json, diff)
    as_markdown.write_text(compare.render(diff))


def make_plan(args: argparse.Namespace) -> dict[str, Any]:
    suite = runner.load_suite(args.suite)
    names = [w.name for w in suite.workloads if any(fnmatch.fnmatch(w.name, p) for p in args.workload or ["*"])]
    if not names:
        raise subjects.InvalidInput(f"no workload of {args.suite} matches {args.workload}")
    if args.cpus and not hasattr(os, "sched_setaffinity"):
        raise subjects.InvalidInput("--cpus needs CPU affinity, which this platform lacks")
    return {
        "lanes": list(dict.fromkeys(args.lane or record.LANES)),
        "workloads": names,
        "blocks": args.blocks,
        "warmups": args.warmups,
        "trials": args.trials,
        "pin": {"target_partitions": args.target_partitions, "batch_size": args.batch_size},
        "cpus": args.cpus,
    }


def run(args: argparse.Namespace) -> int:
    store = subjects.Store(args.store)
    texts = args.subject or []
    if args.like:
        before = baselines.read_run(args.like)
        suite, plan = before["suite"]["id"], before["plan"]
        texts = [
            f"{label}=commit:{s['commit']}" if s["commit"] else f"{label}=wheel-sha256:{s['wheel_sha256']}"
            for label, s in before["subjects"].items()
        ]
    else:
        suite, plan = args.suite, make_plan(args)
    out = args.out / "run.json"
    if out.exists():
        raise subjects.InvalidInput(f"{out} exists; a run is never overwritten")
    resolved = [subjects.resolve(store, args.repo, text, log) for text in texts]
    labels = [s["label"] for s in resolved]
    if not labels or len(set(labels)) != len(labels):
        raise subjects.InvalidInput("give at least one --subject, each with a label of its own")
    for candidate in labels[1:]:
        new_diff_files(args.out / f"diff-{candidate}")  # Before the measurement, not after it.
    data = runner.DataOptions(args.catalog, args.dataset_cache, args.offline)
    result = runner.execute(suite, resolved, plan, store, args.repo, args.timeout, log, data)
    runner.save(result, out)
    log(f"run: {out}")
    for candidate in labels[1:]:
        diff = compare.compare(result, labels[0], result, candidate)
        write_diff(diff, args.out / f"diff-{candidate}")
        print(compare.render(diff))
    return 0


def compare_runs(args: argparse.Namespace) -> int:
    candidate_run = baselines.read_run(args.run)
    if args.baseline:
        base_run, base = baselines.load(args.root or args.store / "baselines", args.baseline)
    elif args.base:
        base_run = baselines.read_run(args.base_run) if args.base_run else candidate_run
        base = args.base
    else:
        raise subjects.InvalidInput("name the base with --base or --baseline")
    diff = compare.compare(base_run, base, candidate_run, args.candidate)
    if args.check:
        same = json.loads(args.check.read_text()) == diff
        print(f"{args.check} {'is' if same else 'is NOT'} what these runs give")
        return 0 if same else 1
    if args.out:
        write_diff(diff, args.out)
    print(compare.render(diff))
    return 0


def baseline(args: argparse.Namespace) -> int:
    root = args.root or args.store / "baselines"
    if args.action == "save":
        entry = baselines.save(root, args.name, args.run, args.subject, reason=args.reason, replace=args.replace)
        print(json.dumps(entry, indent=1))
    else:
        print(json.dumps(baselines.history(root, args.name), indent=1))
    return 0


def export(args: argparse.Namespace) -> int:
    print(json.dumps(compare.flatten(baselines.read_run(args.run)), indent=1))
    return 0


def resolve(args: argparse.Namespace) -> int:
    subject = subjects.resolve(subjects.Store(args.store), args.repo, args.subject, log)
    print(json.dumps({k: v for k, v in subject.items() if k != "files"}, indent=1))
    return 0


def positive(text: str) -> int:
    if (value := int(text)) < 1:
        raise ValueError(text)
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--store", type=Path, default=default_store(), help="builds, environments and datasets")
    parser.add_argument("--repo", type=Path, default=REPO, help="the repository revisions are resolved in")
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("run", help="measure subjects against each other; the first is the base")
    p.add_argument("--suite", default="foundation")
    given = p.add_mutually_exclusive_group(required=True)
    given.add_argument("--subject", action="append", metavar="LABEL=KIND:VALUE", help="commit:, tag:, wheel: or wheel-sha256:")
    given.add_argument("--like", type=Path, metavar="RUN", help="measure a saved run's builds again with its plan")
    p.add_argument("--workload", action="append", metavar="GLOB")
    p.add_argument("--lane", action="append", choices=record.LANES)
    p.add_argument("--blocks", type=positive, default=4, help="repetitions of the whole schedule")
    p.add_argument("--warmups", type=positive, default=2, help="untimed executions in each process")
    p.add_argument("--trials", type=positive, default=5, help="timed executions in each process")
    p.add_argument("--target-partitions", type=positive, default=4, help="of the equivalent lane")
    p.add_argument("--batch-size", type=positive, default=8192, help="of the equivalent lane")
    p.add_argument("--cpus", type=parse_cpus, help="CPUs measured processes may use, such as 0-3 (Linux)")
    p.add_argument("--catalog", type=Path, metavar="CLONE", help="take the pinned catalog commit from this clone, not the network")
    p.add_argument("--dataset-cache", type=Path, default=default_dataset_cache(), help="the dataset catalog's cache")
    p.add_argument("--offline", action="store_true", help="fetch no catalog commit, source file or preparation tool")
    p.add_argument("--timeout", type=float, default=600, help="seconds one process may take")
    p.add_argument("--out", type=Path, required=True, help="a directory without a run.json or these diffs")
    p.set_defaults(action_of=run)

    p = commands.add_parser("compare", help="diff two subjects of saved runs")
    p.add_argument("run", type=Path, help="the candidate's run")
    p.add_argument("--candidate", required=True)
    p.add_argument("--base", help="a subject of the same run, or of --base-run")
    p.add_argument("--base-run", type=Path)
    p.add_argument("--baseline", help="a saved baseline")
    p.add_argument("--root", type=Path, help="where baselines are (default: in the store)")
    p.add_argument("--out", type=Path, help="write OUT.json and OUT.md, neither of which may exist")
    p.add_argument("--check", type=Path, metavar="DIFF", help="check that DIFF is what these runs give")
    p.set_defaults(action_of=compare_runs)

    p = commands.add_parser("baseline", help="save a baseline or list its history")
    actions = p.add_subparsers(dest="action", required=True)
    q = actions.add_parser("save")
    q.add_argument("name")
    q.add_argument("run", type=Path)
    q.add_argument("--subject", required=True)
    q.add_argument("--reason", required=True)
    q.add_argument("--replace", action="store_true")
    q.add_argument("--root", type=Path)
    q = actions.add_parser("history")
    q.add_argument("name")
    q.add_argument("--root", type=Path)
    p.set_defaults(action_of=baseline)

    p = commands.add_parser("export", help="print one flat record per subject, lane and workload")
    p.add_argument("run", type=Path)
    p.set_defaults(action_of=export)

    p = commands.add_parser("resolve", help="build or store one subject and print its identity")
    p.add_argument("subject", metavar="LABEL=KIND:VALUE")
    p.set_defaults(action_of=resolve)

    args = parser.parse_args(argv)
    args.store = args.store.expanduser()
    try:
        return args.action_of(args)
    except (subjects.InvalidInput, record.IncompatibleRun) as error:
        log(f"error: {error}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
