"""What a saved run is: the definition of the whole record, and the only way to read one.

``Run`` is made from the bytes of a run file, and making one is the check, so
whatever takes a ``Run`` (a comparison, an export, a baseline) cannot be given
an unchecked record. The harness makes one of its own output too, so a field
that it stops writing, or writes without a definition here, fails in the run
that changed it.

The check has two outcomes:

- The record itself is not whole: ``IncompatibleRun``. That is everything but
  the observations, and an observation that belongs to no subject.
- Observations of one subject are not whole: ``Run.defects`` says why, and only
  what uses that subject has no result.

Two whole subjects can still contradict each other. Nothing shows which of them
is wrong, so that belongs to the pair: ``Run.contradictions``.

An accepted record is complete, well formed and consistent with its own plan,
suite and subjects. It is not proof against forgery: a run is neither signed
nor sealed, and one edited into another complete and consistent record is
accepted.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import math
import re
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from itertools import combinations, islice
from typing import Any, NamedTuple

from .api import INTERFACE_VERSION, SCALAR, STREAM

# Version 1 did not record which trials were judged, so its runs are refused.
RUN_SCHEMA = "ltseq-crossver-run/2"

EQUIVALENT = "equivalent"
DEFAULTS = "defaults"
LANES = (EQUIVALENT, DEFAULTS)
# The engine settings a plan pins. A process records each, and its default as ``default_*``.
LAYOUT = ("target_partitions", "batch_size")
METRICS = ("wall_s", "cpu_s", "plan_s", "execute_s", "first_output_s", "peak_rss_bytes")

READY = "ready"
MISMATCH = "environment_mismatch"
VALID = "valid"
# The statuses of an observation whose timed trials all returned a result that was judged.
JUDGED = (VALID, "unverified", "wrong_result")

RESET, ONCE = "VmHWM reset before each trial", "ru_maxrss after the first trial"


class IncompatibleRun(ValueError):
    """A file that is not a whole run this version reads, or that lacks the subject asked for."""


# --- The vocabulary of the definition -----------------------------------------

# Yields what is wrong with a value found at a path.
Check = Callable[[Any, str], Iterator[str]]


def _short(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= 80 else f"{text[:80]}..."


def _that(accepts: Callable[[Any], object], what: str) -> Check:
    def check(value: Any, path: str) -> Iterator[str]:
        if not accepts(value):
            yield f"{path} is {_short(value)}, not {what}"

    return check


def _matching(pattern: str, what: str) -> Check:
    return _that(lambda v: isinstance(v, str) and re.fullmatch(pattern, v), what)


def _one_of(*values: Any) -> Check:
    # The type too, since True == 1.
    return _that(lambda v: any(type(v) is type(w) and v == w for w in values), " or ".join(map(repr, values)))


def _maybe(inner: Check) -> Check:
    """``null`` says that the value is not known or does not apply. The field itself is never left out."""

    def check(value: Any, path: str) -> Iterator[str]:
        if value is not None:
            yield from inner(value, path)

    return check


def _list(inner: Check, *, empty: bool = False, unique: bool = False) -> Check:
    def check(value: Any, path: str) -> Iterator[str]:
        if not isinstance(value, list) or not (value or empty):
            yield f"{path} is {_short(value)}, not a list{'' if empty else ' of at least one'}"
            return
        problems = [p for i, item in enumerate(value) for p in inner(item, f"{path}[{i}]")]
        yield from problems
        if unique and not problems and len(_distinct(value)) != len(value):
            yield f"{path} repeats a value"

    return check


def _map(inner: Check, *, empty: bool = False) -> Check:
    """An object whose names are data."""

    def check(value: Any, path: str) -> Iterator[str]:
        if not isinstance(value, dict) or not (value or empty) or "" in value:
            yield f"{path} is {_short(value)}, not an object{'' if empty else ' of at least one entry'}"
            return
        for name, item in value.items():
            yield from inner(item, f"{path}.{name}")

    return check


def _fields(required: dict[str, Check], optional: dict[str, Check] | None = None, *, more: bool = False) -> Check:
    """An object with these fields. Others are allowed only with ``more``, where someone else defines them."""
    known = {**required, **(optional or {})}

    def check(value: Any, path: str) -> Iterator[str]:
        if not isinstance(value, dict):
            yield f"{path or 'the run'} is {_short(value)}, not an object"
            return
        for name, inner in known.items():
            where = f"{path}.{name}" if path else name
            if name in value:
                yield from inner(value[name], where)
            elif name in required:
                yield f"{where} is missing"
        if not more:
            yield from (f"{path + '.' if path else ''}{name} is not a field of a run" for name in value.keys() - known.keys())

    return check


def _by(field: str, forms: dict[str, Check]) -> Check:
    """An object whose fields depend on the value of one of them."""
    choice = _one_of(*forms)

    def check(value: Any, path: str) -> Iterator[str]:
        if not isinstance(value, dict):
            yield f"{path} is {_short(value)}, not an object"
        elif field not in value:
            yield f"{path}.{field} is missing"
        elif problems := list(choice(value[field], f"{path}.{field}")):
            yield from problems
        else:
            yield from forms[value[field]](value, path)

    return check


def _is_moment(value: Any) -> bool:
    try:
        return isinstance(value, str) and datetime.datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


LIMIT = 2**63  # Also keeps NaN, the infinities and integers no float holds out of the arithmetic.
ANY: Check = _that(lambda v: True, "anything")
NULL = _that(lambda v: v is None, "null")
TEXT = _that(lambda v: isinstance(v, str) and v.strip(), "a text")
FLAG = _one_of(True, False)
INTEGER = _that(lambda v: type(v) is int and -LIMIT < v < LIMIT, "an integer")
COUNT = _that(lambda v: type(v) is int and 0 < v < LIMIT, "a positive integer")
INDEX = _that(lambda v: type(v) is int and 0 <= v < LIMIT, "an integer from 0")
AMOUNT = _that(lambda v: type(v) in (int, float) and 0 <= v < LIMIT, "a number from 0")
POSITIVE = _that(lambda v: type(v) in (int, float) and 0 < v < LIMIT, "a positive number")
DIGEST = _matching("[0-9a-f]{64}", "a SHA-256 digest")
OBJECT_ID = _matching("[0-9a-f]{40}", "a full git object id")
CPUS = _maybe(_list(INDEX, unique=True))


# --- The definition -----------------------------------------------------------

LAYOUT_PINNED = _fields(dict.fromkeys(LAYOUT, COUNT))

WORKLOAD = _fields(
    {
        "dataset": TEXT,
        "contract": TEXT,
        "ordered": FLAG,
        "float_rel_tol": _maybe(POSITIVE),
        "adapters": _list(
            _fields({"name": TEXT, "contract": TEXT, "terminal": _one_of(STREAM, SCALAR), "requires": _list(TEXT, empty=True)})
        ),
    }
)

FILE = {
    "rows": COUNT,
    "schema": _list(_that(lambda v: isinstance(v, list) and len(v) == 2 and all(isinstance(t, str) and t for t in v), "a name and a type")),
    "sha256": DIGEST,
}
PHYSICAL_LAYOUT = {"format": TEXT, "files": COUNT, "row_group_rows": COUNT, "compression": TEXT, "writer": TEXT}
DATASET = _by(
    "origin",
    {
        "generated": _fields(
            {
                **FILE,
                "origin": TEXT,
                "generator_version": COUNT,
                "seed": INTEGER,
                "physical_layout": _fields(PHYSICAL_LAYOUT),
                "content_sha256": DIGEST,
            }
        ),
        "catalog": _fields(
            {
                **FILE,
                "origin": TEXT,
                "catalog": _fields(
                    {
                        **dict.fromkeys(("repository", "snapshot", "dataset", "profile", "variant"), TEXT),
                        "commit": OBJECT_ID,
                        "manifest_digest": DIGEST,
                    }
                ),
                "category": TEXT,
                "sources": _list(_fields({"source_id": TEXT, "revision": TEXT, "size_bytes": COUNT, "sha256": DIGEST})),
                # The catalog's manifest defines what else these two say.
                "ordering": _fields({"mode": TEXT}, more=True),
                "physical_layout": _fields(PHYSICAL_LAYOUT, more=True),
                "row_order_digest": DIGEST,
            }
        ),
    },
)

BUILD = _fields(
    {
        "commit": OBJECT_ID,
        "tree": OBJECT_ID,
        **dict.fromkeys(("rustc", "cargo", "maturin", "command"), TEXT),
        # What Cargo.toml and cargo's configuration hold is cargo's to define.
        "release_profile": _map(ANY, empty=True),
        "rustflags": NULL,  # A build never has them: ``subjects.BUILD_VARIABLES``.
        "cargo_configuration": _map(ANY, empty=True),
        "wheel_sha256": DIGEST,
    }
)

# What every subject records: which wheel it is, and what is known of its origin.
SUBJECT = {
    "label": TEXT,
    "version": TEXT,
    "wheel": TEXT,
    "wheel_sha256": DIGEST,
    "wheel_tags": _maybe(_list(TEXT)),
    "wheel_generator": _maybe(TEXT),
    "extension": TEXT,
    "extension_sha256": DIGEST,
}
# What depends on how it was asked for. A wheel does not say where it came from.
OF_REVISION = {"commit": OBJECT_ID, "build": BUILD, "build_note": NULL}
OF_WHEEL = {"commit": _maybe(OBJECT_ID), "tag_object": NULL, "build": _maybe(BUILD), "build_note": _maybe(TEXT)}
OF_KIND = {
    "commit": {**OF_REVISION, "tag_object": NULL},
    "tag": {**OF_REVISION, "tag_object": OBJECT_ID},
    "wheel": OF_WHEEL,
    "wheel-sha256": OF_WHEEL,
}
REQUESTED = _by("kind", dict.fromkeys(OF_KIND, _fields({"kind": TEXT, "value": TEXT})))
INTERPRETER = _fields({"python": TEXT, "implementation": TEXT, "dependencies": _map(TEXT)})
# What depends on whether it could be installed. A process that dies says nothing of its interpreter.
OF_STATUS: dict[str, tuple[dict[str, Check], dict[str, Check]]] = {
    READY: ({"reason": NULL}, {"interpreter": INTERPRETER}),
    MISMATCH: ({"reason": TEXT}, {}),
}


def _subject(value: Any, path: str) -> Iterator[str]:
    """A subject, whose fields depend on both the kind of its input and its status."""

    def of_kind(kind: str) -> Check:
        return _by(
            "status",
            {
                status: _fields({**SUBJECT, "requested": REQUESTED, "status": TEXT, **OF_KIND[kind], **more}, optional)
                for status, (more, optional) in OF_STATUS.items()
            },
        )

    requested = value.get("requested") if isinstance(value, dict) else None
    kind = requested.get("kind") if isinstance(requested, dict) else None
    # Without a kind the checks of any one still name what is wrong, the kind included.
    yield from of_kind(kind if isinstance(kind, str) and kind in OF_KIND else "commit")(value, path)


# Everything but the observations, which are judged one subject at a time.
RUN = _fields(
    {
        "schema": _one_of(RUN_SCHEMA),
        "started": _that(_is_moment, "a time with its zone"),
        "suite": _fields(
            {
                "id": TEXT,
                "version": COUNT,
                "interface": _one_of(INTERFACE_VERSION),
                "datasets": _map(DATASET),
                "workloads": _map(WORKLOAD),
                "sha256": DIGEST,
            }
        ),
        "preparation": _map(
            _fields(
                {
                    "offline": FLAG,
                    "from_prepared_cache": FLAG,
                    "obtained": _maybe(TEXT),
                    "sources_checked": _list(TEXT, empty=True, unique=True),
                    "tool_timing_s": _maybe(_map(AMOUNT, empty=True)),
                    "total_s": AMOUNT,
                }
            ),
            empty=True,
        ),
        "requirements_sha256": DIGEST,
        "controller": _fields({"python": TEXT}),
        "host": _fields(
            {
                "cpu_model": _maybe(TEXT),
                "cpu_flags": _maybe(_list(TEXT)),
                "machine": TEXT,
                "logical_cpus": _maybe(COUNT),
                "usable_cpus": CPUS,
                "cpu_governor": _maybe(TEXT),
                "memory_bytes": COUNT,
                "os": TEXT,
                "kernel": TEXT,
            }
        ),
        "plan": _fields(
            {
                "lanes": _list(_one_of(*LANES), unique=True),
                "workloads": _list(TEXT, unique=True),
                "blocks": COUNT,
                "warmups": COUNT,
                "trials": COUNT,
                "pin": LAYOUT_PINNED,
                "cpus": CPUS,
            }
        ),
        "subjects": _map(_subject),
        "observations": _list(_that(lambda v: isinstance(v, dict), "an object"), empty=True),
    }
)

ENGINE = _maybe(_fields(dict.fromkeys([*LAYOUT, *(f"default_{name}" for name in LAYOUT)], COUNT)))
PLACE = {"block": INDEX, "position": INDEX, "lane": TEXT, "workload": TEXT, "subject": TEXT, "status": TEXT}
RAN = {"adapter": TEXT, "contract": TEXT, "engine": ENGINE}
SAMPLES = _fields(
    {
        "wall_s": _list(POSITIVE),
        **dict.fromkeys(("cpu_s", "plan_s", "execute_s"), _list(AMOUNT)),
        # A terminal or a platform can lack these. ``_sample_problems`` says when.
        "first_output_s": _list(_maybe(POSITIVE)),
        "peak_rss_bytes": _list(_maybe(COUNT)),
        "rss_before_bytes": _list(_maybe(COUNT)),
        "rows": _list(INDEX),
    }
)
MEASURED = {
    **PLACE,
    **RAN,
    "setup_s": AMOUNT,
    "samples": SAMPLES,
    "results": _list(
        _by(
            "status",
            {
                status: _fields(
                    {"sha256": DIGEST, "trials": _list(INDEX), "status": TEXT, **({} if status == VALID else {"reason": TEXT})}
                )
                for status in JUDGED
            },
        )
    ),
    "peak_rss_method": _one_of(RESET, ONCE),
    "threads": _maybe(COUNT),
    "other_cpu_cores": _maybe(AMOUNT),
}
# An observation by how it ended. No other outcome is final.
OBSERVATION: dict[str, Check] = {
    VALID: _fields(MEASURED),
    "unverified": _fields({**MEASURED, "reason": TEXT}),
    "wrong_result": _fields({**MEASURED, "reason": TEXT}),
    # It has an adapter when that could run but not at the pinned layout.
    "unsupported": _fields({**PLACE, "reason": TEXT}, RAN),
    # It has whatever was known when the process failed.
    "execution_failure": _fields({**PLACE, "reason": TEXT}, {**RAN, "traceback": TEXT}),
    MISMATCH: _fields({**PLACE, "reason": TEXT}),
}
# A measured process before the reference has judged its results.
MEASUREMENT = _fields({**MEASURED, "results": _list(_fields({"sha256": DIGEST, "trials": _list(INDEX)}))})


# --- Consistency --------------------------------------------------------------

# These read a record whose fields the definition has accepted.


def _distinct(values: Iterable[Any]) -> list[Any]:
    """The different values, in order. They come from a file, so they need not be hashable."""
    found: list[Any] = []
    for value in values:
        if value not in found:
            found.append(value)
    return found


def order(labels: list[str], block: int) -> list[str]:
    """The subjects rotated by one place each block, so that none is always first."""
    shift = block % len(labels)
    return labels[shift:] + labels[:shift]


def wheel_contents(subject: dict[str, Any]) -> dict[str, Any]:
    """What the wheel's own digest decides, so that one digest cannot come with two of them."""
    return {k: subject[k] for k in ("version", "wheel_tags", "wheel_generator", "extension", "extension_sha256")}


def _suite_problems(run: dict[str, Any]) -> Iterator[str]:
    suite, plan = run["suite"], run["plan"]
    if unknown := [w for w in plan["workloads"] if w not in suite["workloads"]]:
        yield f"plan.workloads names {', '.join(unknown)}, which the suite does not declare"
        return
    for name, workload in suite["workloads"].items():
        pairs = [(a["name"], a["contract"]) for a in workload["adapters"]]
        if len(set(pairs)) != len(pairs):
            yield f"suite.workloads.{name} declares an adapter twice"
        if workload["contract"] not in [contract for _, contract in pairs]:
            yield f"suite.workloads.{name} declares no adapter for its contract"
    used = {suite["workloads"][w]["dataset"] for w in plan["workloads"]}
    if used != suite["datasets"].keys():
        yield f"suite.datasets describes {sorted(suite['datasets'])}, but the plan's workloads read {sorted(used)}"
    catalog = {name: d for name, d in suite["datasets"].items() if d["origin"] == "catalog"}
    if catalog.keys() != run["preparation"].keys():
        yield f"preparation is of {sorted(run['preparation'])}, but the catalog's data is {sorted(catalog)}"
        return
    for name, dataset in catalog.items():
        sources = [s["source_id"] for s in dataset["sources"]]
        if len(set(sources)) != len(sources):
            yield f"suite.datasets.{name}.sources repeats a source"
        if not set(run["preparation"][name]["sources_checked"]) <= set(sources):
            yield f"preparation.{name}.sources_checked names a source the dataset does not have"
    if plan["cpus"] is not None and plan["cpus"] != run["host"]["usable_cpus"]:
        yield "host.usable_cpus are not the CPUs of the plan"


def _subject_problems(subjects: dict[str, dict[str, Any]]) -> Iterator[str]:
    wheels: dict[str, tuple[str, dict[str, Any]]] = {}
    for label, s in subjects.items():
        path, build, requested = f"subjects.{label}", s["build"], s["requested"]
        if s["label"] != label:
            yield f"{path}.label is {s['label']!r}"
        if s["commit"] != (build and build["commit"]):
            yield f"{path}.commit is {s['commit']}, but that of its build is {build and build['commit']}"
        if build and build["wheel_sha256"] != s["wheel_sha256"]:
            yield f"{path}.build made the wheel {build['wheel_sha256']}, not {s['wheel_sha256']}"
        if (build is None) != (s["build_note"] is not None):
            yield f"{path}.build_note does not agree with its build"
        named = {"wheel": s["wheel"], "wheel-sha256": s["wheel_sha256"]}.get(requested["kind"])
        if named is not None and requested["value"] != named:
            yield f"{path} is the wheel {named}, but {requested['value']} was asked for"
        other, contents = wheels.setdefault(s["wheel_sha256"], (label, wheel_contents(s)))
        if contents != wheel_contents(s):
            yield f"{path} and subjects.{other} have one wheel digest, but not one content"


def _sample_problems(o: dict[str, Any], trials: int, terminal: str) -> Iterator[str]:
    """Why the samples and verdicts of a judged observation do not belong together."""
    samples, results = o["samples"], o["results"]
    if short := [name for name, values in samples.items() if len(values) != trials]:
        yield f"does not have {trials} samples of {', '.join(short)}"
        return
    if sorted(t for r in results for t in r["trials"]) != list(range(trials)):
        yield "does not have one judged result for each trial"
        return
    if len({r["sha256"] for r in results}) != len(results):
        yield "has two verdicts on one result"
    statuses = {r["status"] for r in results}
    if statuses != {o["status"]} and not (o["status"] == "wrong_result" and statuses == {VALID, "wrong_result"}):
        yield f"is {o['status']}, but the results of its trials are {' and '.join(sorted(statuses))}"
    for trial in range(trials):
        wall, plan, execute, first, rows, peak = (
            samples[name][trial] for name in ("wall_s", "plan_s", "execute_s", "first_output_s", "rows", "peak_rss_bytes")
        )
        if not math.isclose(plan + execute, wall, rel_tol=1e-6):
            yield f"took {wall} s in trial {trial}, but {plan} and {execute} s in its parts"
        if first is not None and first > wall:
            yield f"has a first output in trial {trial} after its end"
        # A stream gives its first batch with rows; a scalar has no batches, and is one row.
        if (first is not None) != (terminal == STREAM and rows > 0):
            yield f"has the first output {first} in trial {trial}, a {terminal} of {rows} rows"
        if terminal == SCALAR and rows != 1:
            yield f"has a scalar of {rows} rows in trial {trial}"
        if peak is None and (trial == 0 or o["peak_rss_method"] == RESET):
            yield f"has no peak memory in trial {trial}, against its method"


def _question_problems(run: dict[str, Any], o: dict[str, Any]) -> Iterator[str]:
    """Why an observation did not ask what its lane, the plan and the suite declare."""
    if missing := [name for name in ("adapter", "contract") if name not in o]:
        if len(missing) == 1 or "engine" in o:
            yield f"does not name its {' and '.join(missing)}"
        return
    declared = run["suite"]["workloads"][o["workload"]]
    pinned = o["lane"] == EQUIVALENT
    adapter = next((a for a in declared["adapters"] if (a["name"], a["contract"]) == (o["adapter"], o["contract"])), None)
    if adapter is None:
        yield f"ran {o['adapter']} for {o['contract']}, which the suite does not declare"
        return
    if pinned and o["contract"] != declared["contract"]:
        yield f"answered {o['contract']}, not the equivalent lane's {declared['contract']}"
    if o["status"] in JUDGED:
        yield from _sample_problems(o, run["plan"]["trials"], adapter["terminal"])
    if "engine" not in o:
        if o["status"] == "unsupported":
            yield "does not record its engine layout"
        return  # The process failed before it could tell.
    engine = o["engine"]
    if o["status"] == "unsupported":
        # It has an adapter, so only a pin that did not take can be the reason.
        if not pinned or engine and {name: engine[name] for name in LAYOUT} == run["plan"]["pin"]:
            yield f"is unsupported, but could run {o['adapter']} at the layout asked for"
        return
    if engine is None:
        # A build without the hook cannot say. Only the defaults lane asks nothing of its layout.
        if pinned:
            yield "does not record its engine layout"
        return
    effective = {name: engine[name] for name in LAYOUT}
    wanted = run["plan"]["pin"] if pinned else {name: engine[f"default_{name}"] for name in LAYOUT}
    if effective != wanted:
        whose = "the plan's pinned" if pinned else "the build's default"
        yield f"ran at the engine layout {effective}, not at {whose} {wanted}"


def _form_problems(o: dict[str, Any]) -> list[str]:
    """Why an observation is not in the form of its outcome. Nothing else reads one that is not."""
    form = OBSERVATION.get(o["status"]) if isinstance(o.get("status"), str) else None
    if form is None:
        return [f"ended as {o.get('status')!r}, which is no outcome"]
    if problems := list(form(o, "")):
        return [f"has a malformed record: {'; '.join(problems[:3])}"]
    return []


def _observation_problems(run: dict[str, Any], o: dict[str, Any]) -> list[str]:
    """What is wrong with one observation on its own, its place in the plan aside."""
    found = list(_question_problems(run, o))
    if o["position"] != (expected := order(list(run["subjects"]), o["block"]).index(o["subject"])):
        found.append(f"ran in position {o['position']}, not in the plan's {expected}")
    return found


class Topic(NamedTuple):
    """Something that more than one observation speaks of, on which all of them must say the same.

    With a contract it is part of the answer to a question, which is a workload
    with its contract, and every subject must say the same. Without one it is
    about the build, and each subject speaks for itself.
    """

    what: str
    workload: str | None = None
    lane: str | None = None
    contract: str | None = None


# What was said on each topic, and which observation said it first.
Said = dict[Topic, dict[str, str]]


def _statements(run: dict[str, Any], o: dict[str, Any]) -> Iterator[tuple[Topic, str]]:
    """Everything a well-formed observation says that another one could contradict.

    This is the only list of what must agree. It is read from one observation,
    and whoever compares two takes all of it, so a rule cannot hold within a
    process or a lane and be forgotten between them.
    """
    workload = o["workload"]
    if "engine" in o:
        engine = o["engine"]
        # A build without the hook has none in any process, so ``None`` is a statement too.
        layout, default = (
            engine and ", ".join(f"{name} {engine[prefix + name]}" for name in LAYOUT) for prefix in ("", "default_")
        )
        yield Topic("the default engine layout"), default or "none recorded"
        if "adapter" in o and "contract" in o:
            what = f"{o['adapter']} for {o['contract']} at {layout or 'no recorded layout'}"
            yield Topic("the adapter, contract or engine layout", workload, o["lane"]), what
    if o["status"] not in JUDGED:
        return
    contract, all_rows = o["contract"], o["samples"]["rows"]
    tolerant = run["suite"]["workloads"][workload]["float_rel_tol"] is not None
    for r in o["results"]:
        verdict = f"{r['status']}: {r['reason']}" if "reason" in r else r["status"]
        for rows in sorted({all_rows[t] for t in r["trials"] if t < len(all_rows)}):
            # The digest covers the number of rows, and the reference judges content alone.
            topic = f"the rows or the verdict of the result {r['sha256']}"
            yield Topic(topic, workload, contract=contract), f"{rows} rows, {verdict}"
            if r["status"] == VALID:
                # Each was found equal to one answer. Only a tolerance lets equal results differ, and never in rows.
                answer = f"{rows} rows" if tolerant else f"{rows} rows, {r['sha256']}"
                yield Topic("the right answer", workload, contract=contract), answer


def _against(said: dict[str, str]) -> str:
    """The first two things said on a topic, for a reader."""
    texts = (f"{text if len(text) <= 120 else text[:120] + '...'} ({where})" for text, where in said.items())
    return " against ".join(islice(texts, 2))


def _side(run: dict[str, Any], label: str, observations: list[dict[str, Any]]) -> tuple[list[str], Said]:
    """Why the observations of one subject, lane and workload are not what the plan calls for, and what they say.

    Each is held to the definition and the declarations on its own. Whether
    they agree is for ``Run`` to judge, over all sides of the subject.
    """
    if run["subjects"][label]["status"] != READY:
        return (["a build that was not measured has observations"] if observations else []), {}
    blocks = Counter(repr(o.get("block")) for o in observations)
    planned = range(run["plan"]["blocks"])
    # A few of the missing are enough, whatever number of blocks the file claims.
    found = [f"block {b} was not observed" for b in islice((b for b in planned if not blocks[repr(b)]), 5)]
    found += [f"block {b} was observed {n} times" for b, n in blocks.items() if n > 1]
    outside = (b for b in (o.get("block") for o in observations) if type(b) is not int or b not in planned)
    found += [f"block {_short(b)} is not in the plan" for b in _distinct(outside)]
    said: Said = {}
    judged = False
    for o in observations:
        malformed = _form_problems(o)
        problems = malformed or _observation_problems(run, o)
        found += [f"block {o.get('block')} {why}" for why in problems[:3]]
        judged = judged or (o.get("status") in JUDGED and not problems)
        for topic, text in () if malformed else _statements(run, o):
            said.setdefault(topic, {}).setdefault(text, f"{o['lane']}, block {o['block']}")
    if judged and (without := [o.get("block") for o in observations if o.get("status") == "unsupported"]):
        found.append(f"its processes differ in support: a result was judged, but not in blocks {without}")
    return found, said


# --- Reading ------------------------------------------------------------------


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value = dict(pairs)
    if len(value) != len(pairs):
        repeated = [name for name, n in Counter(name for name, _ in pairs).items() if n > 1]
        raise ValueError(f"an object gives {', '.join(repeated)} twice")
    return value


def _refuse(problems: Iterable[str]) -> None:
    if found := list(problems):
        more = f" (and {len(found) - 5} more)" if len(found) > 5 else ""
        raise IncompatibleRun(f"the run is not whole: {'; '.join(found[:5])}{more}")


def check_frame(run: Any) -> None:
    """Raise ``IncompatibleRun`` unless everything but the observations is whole."""
    if isinstance(run, dict) and run.get("schema") != RUN_SCHEMA:
        raise IncompatibleRun(f"the run has the schema {_short(run.get('schema'))}, not {RUN_SCHEMA!r}")
    _refuse(RUN(run, ""))
    _refuse([*_suite_problems(run), *_subject_problems(run["subjects"])])


def check_answer(o: dict[str, Any]) -> None:
    """Raise ``IncompatibleRun`` unless a process that just ended recorded all its outcome is defined to have."""
    forms = {**OBSERVATION, "measured": MEASUREMENT}
    if form := forms.get(o["status"]):
        _refuse(form(o, "the observation"))


class Run:
    """A run that was checked. There is no other way to make one."""

    def __init__(self, data: bytes) -> None:
        try:
            run = json.loads(data, object_pairs_hook=_object)
        except (ValueError, RecursionError) as error:
            raise IncompatibleRun(f"it is not a readable run: {error}") from error
        check_frame(run)
        self.data = data
        self.sha256 = hashlib.sha256(data).hexdigest()
        self._run = run
        self._sides: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        self._defects: dict[tuple[str, str, str], list[str]] = {}
        self._said: dict[tuple[str, str, str], Said] = {}
        self._check_observations()

    def _check_observations(self) -> None:
        subjects, plan = self["subjects"], self["plan"]
        astray: dict[str, list[str]] = {label: [] for label in subjects}
        sides = {(s, lane, w): [] for s in subjects for lane in plan["lanes"] for w in plan["workloads"]}
        for o in self["observations"]:
            label, *where = (o.get(name) for name in ("subject", "lane", "workload"))
            if not isinstance(label, str) or label not in subjects:
                raise IncompatibleRun(f"the run holds an observation of {_short(label)}, which is none of its subjects")
            if where[0] in plan["lanes"] and where[1] in plan["workloads"]:
                sides[label, where[0], where[1]].append(o)
            else:  # It is missing somewhere, and nothing says where.
                astray[label].append(f"an observation is of the lane and workload {_short(where)}, outside the plan")
        self._sides = sides
        for key, observations in sides.items():
            found, self._said[key] = _side(self._run, key[0], observations)
            self._defects[key] = [*astray[key[0]], *found]
        for label in subjects:
            own = [key for key in sides if key[0] == label]
            for topic, texts in self._merged(own).items():
                if len(texts) > 1:  # Any side that speaks of it can be the one that is wrong.
                    for key in own:
                        if topic in self._said[key]:
                            self._defects[key].append(f"the build contradicts itself on {topic.what}: {_against(texts)}")
        for label, subject in subjects.items():
            # Every process that lives to answer says what it runs with, whatever else it found.
            answered = any(
                o["status"] != "execution_failure" or "traceback" in o
                for key, observations in sides.items()
                if key[0] == label and not self._defects[key]
                for o in observations
            )
            if answered and "interpreter" not in subject:
                raise IncompatibleRun(f"the run is not whole: subjects.{label}.interpreter is missing")

    def _merged(self, keys: Iterable[tuple[str, str, str]]) -> Said:
        merged: Said = {}
        for key in keys:
            for topic, texts in self._said[key].items():
                for text, where in texts.items():
                    merged.setdefault(topic, {}).setdefault(text, where)
        return merged

    def __getitem__(self, name: str) -> Any:
        return self._run[name]

    def subject(self, label: str) -> dict[str, Any]:
        if label not in self["subjects"]:
            raise IncompatibleRun(f"the run has no subject {label!r}, only {', '.join(self['subjects'])}")
        return self["subjects"][label]

    def observations(self, label: str, lane: str, workload: str) -> list[dict[str, Any]]:
        """Those of one side. They are known to be whole only where it has no ``defects``."""
        return self._sides[label, lane, workload]

    def defects(self, label: str, lane: str, workload: str) -> list[str]:
        """Why nothing may be concluded from the observations of one side; empty when they are whole."""
        return self._defects[label, lane, workload]

    def contradictions(self, label: str, lane: str, workload: str, other: Run, other_label: str) -> list[str]:
        """Why two whole sides cannot both be right, whether of this run or of another on the same data and suite.

        It takes every lane in which the two answered the questions of this one:
        a question has one answer, whatever layout it was computed at.
        """
        sides = ((self, label), (other, other_label))
        if any(run.defects(name, lane, workload) for run, name in sides):
            return []  # Such a side has no result of its own, and what it says proves nothing about the other.
        asked = {o["contract"] for run, name in sides for o in run.observations(name, lane, workload) if "contract" in o}
        said, other_said = (
            run._merged(k for k in run._sides if (k[0], k[2]) == (name, workload) and not run._defects[k])
            for run, name in sides
        )
        return [
            f"they contradict each other on {topic.what}: {_against(texts)} against {_against(other_said[topic])}"
            for topic, texts in said.items()
            if topic.contract in asked and topic in other_said and texts.keys() != other_said[topic].keys()
        ]

    def contradicting(self, label: str, lane: str, workload: str) -> list[str]:
        """The other subjects of the run that contradict this one here."""
        return [s for s in self["subjects"] if s != label and self.contradictions(label, lane, workload, self, s)]

    def require_whole(self) -> None:
        """Raise ``IncompatibleRun`` if there is any defect or contradiction. The harness asks this of its own output."""
        _refuse(f"{label}, {lane}, {w}: {why}" for (label, lane, w), found in self._defects.items() for why in found)
        _refuse(
            f"{a} and {b}, {lane}, {w}: {why}"
            for a, b in combinations(self["subjects"], 2)
            for lane in self["plan"]["lanes"]
            for w in self["plan"]["workloads"]
            for why in self.contradictions(a, lane, w, self, b)
        )
