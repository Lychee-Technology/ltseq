"""The installed-API reference, the support matrix and the known limitations (#327).

`tools/api_reference.py` generates `docs/reference/api.md` from the imported
package, its stubs, `docs/reference/api.toml` and the v0.5 inventory, and
`docs/reference/support.md` from `docs/reference/support.toml`;
`docs/reference/limitations.md` is written by hand. These tests fail when:

- a generated page is stale (regenerate with `python tools/api_reference.py`);
- the reference misses a public name, lists one the package lacks, or leaves
  a baseline name of the v0.5 inventory unaccounted for;
- the stubs and the runtime disagree (parameters, a default value a stub
  states, or a call an overload allows) anywhere `api.toml` does not record;
- a name reached only through the expression catch-all stops working;
- an example on the pages prints anything but its expected output;
- a link on the pages, or on the entry pages that lead to them, is broken;
- the support matrix states a platform, Python version or requirement that
  the release workflow, ci.yml or pyproject.toml does not, or claims
  release-candidate evidence it does not record;
- a limitation entry lacks a field, or the frozen API archives change.

They run against whichever `seqframe` is imported: the checkout's build in CI,
the installed wheel in the release workflow (`release-platform.yml`).
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import inspect
import io
import re
import sys
import tomllib
from pathlib import Path

import pytest

import seqframe
from seqframe import SeqFrame

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS = REPO_ROOT / "docs"
REFERENCE = DOCS / "reference"
WORKFLOWS = REPO_ROOT / ".github" / "workflows"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


api_reference = _load("api_reference", REPO_ROOT / "tools" / "api_reference.py")
notebook_check = _load("notebook_check", REPO_ROOT / "tutorials" / "notebook_check.py")

CONFIG = api_reference.load_config()
SUPPORT = api_reference.load_support()


@pytest.fixture(scope="module")
def model():
    return api_reference.build(CONFIG)


# --------------------------------------------------------------------------
# Generated pages


def test_generated_pages_are_current():
    stale = [
        str(path.relative_to(REPO_ROOT))
        for path, text in api_reference.generated_pages().items()
        if not path.exists() or path.read_text(encoding="utf-8") != text
    ]
    assert not stale, f"stale: {stale}; run `python tools/api_reference.py`"


def test_generation_does_not_depend_on_dict_or_set_order(model):
    assert api_reference.render_api(model) == api_reference.render_api(api_reference.build(CONFIG))


# --------------------------------------------------------------------------
# The inventory of public names


def _entries(model, namespace: str) -> dict[str, object]:
    ns = next(n for n in model.namespaces if n.id == namespace)
    return {e.name: e for e in ns.entries}


def test_every_runtime_export_is_listed(model):
    listed = set(_entries(model, "seqframe"))
    assert {n for n in seqframe.__all__ if not n.startswith("_")} <= listed
    expr_listed = set(_entries(model, "seqframe.expr")) | listed
    assert {n for n in seqframe.expr.__all__ if not n.startswith("_")} <= expr_listed


def test_every_exported_class_has_a_namespace_or_is_an_exception(model):
    documented = {id(ns.obj) for ns in model.namespaces}
    excluded = {e["member"] for e in CONFIG.get("exclude", [])}
    missing = []
    for module in (seqframe, seqframe.expr):
        for name in module.__all__:
            value = getattr(module, name)
            if not inspect.isclass(value) or issubclass(value, Exception):
                continue
            if id(value) not in documented and f"{module.__name__}.{name}" not in excluded:
                missing.append(f"{module.__name__}.{name}")
    assert missing == []


def test_every_listed_member_exists_at_runtime(model):
    for ns in model.namespaces:
        for entry in ns.entries:
            if entry.kind is api_reference.Kind.DYNAMIC:
                continue
            assert hasattr(ns.obj, entry.name), f"{ns.id}.{entry.name} is listed but not in the package"


def test_every_public_member_of_a_namespace_is_listed(model):
    excluded = {e["member"] for e in CONFIG.get("exclude", [])}
    for ns_config, ns in zip(CONFIG["namespace"], model.namespaces):
        if inspect.ismodule(ns.obj):
            continue
        base = api_reference.resolve(ns_config["base"]) if "base" in ns_config else None
        listed = {e.name for e in ns.entries}
        for name in api_reference.class_members(ns.obj):
            inherited = base is not None and name in api_reference.class_members(base) and (
                inspect.getattr_static(ns.obj, name) is inspect.getattr_static(base, name)
            )
            if inherited or f"{ns.id}.{name}" in excluded:
                continue
            assert name in listed, f"{ns.id}.{name} is public and not listed"


def test_baseline_names_are_all_accounted_for(model):
    """Every name the v0.5 inventory lists at the review baseline is in the
    package, or recorded as removed, internal or not a name."""
    assert model.unaccounted == []


def test_excluded_names_exist_and_removed_names_do_not():
    for entry in CONFIG.get("exclude", []):
        owner, _, name = entry["member"].rpartition(".")
        target = seqframe if owner == "seqframe" else getattr(seqframe, owner, None) or seqframe
        if owner == "seqframe" and name == "seqframe_core":
            importlib.import_module("seqframe.seqframe_core")
        assert hasattr(target, name), f"[[exclude]] {entry['member']} is not in the package"
        assert entry["reason"].strip()
    for entry in CONFIG.get("removed", []):
        owner, _, name = entry["member"].rpartition(".")
        assert not hasattr(getattr(seqframe, owner), name), f"[[removed]] {entry['member']} is still in the package"
    assert not hasattr(SeqFrame, "align")


def test_notes_and_row_overrides_name_listed_members(model):
    listed = {f"{ns.id}.{e.name}" for ns in model.namespaces for e in ns.entries}
    for note in CONFIG.get("note", []):
        assert note["member"] in listed, f"[[note]] for {note['member']}, which is not listed"
    for row in CONFIG.get("row", []):
        assert row["member"] in listed, f"[[row]] for {row['member']}, which is not listed"


def test_planned_v05_names_in_the_package_are_listed(model):
    """A v0.5 ADD name the package already has is reported as in this package,
    and the page never calls a planned name available unless it is."""
    for planned in model.planned:
        status = api_reference.planned_status(model, planned.row.final)
        if planned.present:
            assert status is True, f"{planned.name} is in the package, not listed"
        if status is True and not planned.present:
            assert "=" in planned.row.final, f"{planned.name} is called available but is not in the package"


@pytest.mark.parametrize("dyn", CONFIG.get("dynamic", []), ids=lambda d: f"{d['namespace']}.{d['name']}")
def test_catch_all_names_run(dyn):
    """A name reached through the catch-all has no attribute to inspect; run it."""
    t = SeqFrame.from_dict({"k": [3, 1, 2, 4], "g": ["a", "a", "b", "b"], "v": [2.0, 1.0, 4.0, 8.0]})
    s = t.sort("k")
    result = eval(dyn["smoke"], {"t": t, "s": s})
    assert isinstance(result.to_dicts(), list)
    owner = api_reference.resolve(next(n["object"] for n in CONFIG["namespace"] if n["id"] == dyn["namespace"]))
    assert dyn["name"] not in vars(owner), f"{dyn['namespace']}.{dyn['name']} is a real member; drop it from [[dynamic]]"


# A value for every argument a catch-all call documents, none of them a default,
# and names such a call might be given by mistake.
ARGUMENTS = {"n": 2, "window": 2, "p": 0.9, "k": 2, "default": 0, "partition_by": "g"}
STRAY_KEYWORDS = {"periods": 2, "by": "g", "where": True}


def _catch_all_result(dyn, args, kwargs):
    """The column the `smoke` of ``dyn`` computes once its call is given these arguments."""
    import ast

    tree = ast.parse(dyn["smoke"], mode="eval")
    call = next(n for n in ast.walk(tree)
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == dyn["name"])
    call.args = [ast.Constant(a) for a in args]
    call.keywords = [ast.keyword(k, ast.Constant(v)) for k, v in kwargs.items()]
    t = SeqFrame.from_dict({"k": [3, 1, 2, 4], "g": ["a", "a", "b", "b"], "v": [2.0, 1.0, 4.0, 8.0]})
    code = compile(ast.fix_missing_locations(tree), "<smoke>", "eval")
    rows = eval(code, {"t": t, "s": t.sort("k")}).to_dicts()
    return sorted((row["out"] for row in rows), key=repr) if "group_by" in dyn["smoke"] else [r["out"] for r in rows]


def _call_problems(dyn) -> list[str]:
    """Where the `call` documented for a catch-all name and the engine disagree.

    The signature is a Python one, so Python says which calls it binds: those
    must run, every other must be refused, and an argument must change the
    result, which a value the engine ignores does not.
    """
    scope: dict = {}
    exec(f"def {dyn['call']}: pass", scope)
    function = scope[dyn["name"]]
    params = inspect.signature(function).parameters.values()
    values = [ARGUMENTS[p.name] for p in params if p.kind is not p.KEYWORD_ONLY and p.name in ARGUMENTS]
    keywords = ARGUMENTS | STRAY_KEYWORDS
    problems, results = [], {}
    for count in range(3):
        args = (values + [1, 1])[:count]
        for name in (None, *keywords):
            kwargs = {} if name is None else {name: keywords[name]}
            try:
                function(*args, **kwargs)
                documented = True
            except TypeError:
                documented = False
            try:
                results[count, name] = _catch_all_result(dyn, args, kwargs)
                runs = True
            except (TypeError, ValueError):
                runs = False
            if documented != runs:
                call = ", ".join([*map(repr, args), *(f"{k}={v!r}" for k, v in kwargs.items())])
                problems.append(f"{dyn['name']}({call}): documented {documented}, runs {runs}")
    for p in params:
        required = any(q.default is q.empty for q in params if q is not p)
        with_it, without = results.get((int(required), p.name)), results.get((int(required), None))
        if with_it is not None and with_it == without:
            problems.append(f"{p.name}= does not change the result")
        if p.kind is p.POSITIONAL_OR_KEYWORD and results.get((0, p.name)) != results.get((1, None)):
            problems.append(f"{p.name} by position and by name differ")
    return problems


@pytest.mark.parametrize("dyn", CONFIG.get("dynamic", []), ids=lambda d: f"{d['namespace']}.{d['name']}")
def test_catch_all_calls_bind_as_documented(dyn):
    """The documented signature is the one the engine binds (#536)."""
    assert api_reference.dynamic_call(dyn["call"]).name == dyn["name"]
    assert _call_problems(dyn) == []


@pytest.mark.parametrize(
    "name, wrong, problem",
    [
        ("shift", "shift(n=1, /, *, default=None, partition_by=None)", "shift(n=2): documented False, runs True"),
        ("shift", "shift(periods=1, *, default=None, partition_by=None)", "shift(periods=2): documented True, runs False"),
        ("shift", "shift(n=1, default=None, *, partition_by=None)", "shift(2, 0): documented True, runs False"),
        ("shift", "shift(n=1, *, default=None)", "shift(partition_by='g'): documented False, runs True"),
        ("shift", "shift(n=1, *, default=None, partition_by=None, **kwargs)", "shift(where=True): documented True, runs False"),
        ("rolling", "rolling(window=3, *, partition_by=None)", "rolling(): documented True, runs False"),
        ("percentile", "percentile(p)", "percentile(): documented False, runs True"),
        ("top_k", "top_k()", "top_k(k=2): documented False, runs True"),
        ("sum", "sum(*, where=None)", "sum(where=True): documented True, runs False"),
    ],
)
def test_the_catch_all_check_catches_a_wrong_signature(name, wrong, problem):
    dyn = next(d for d in CONFIG["dynamic"] if d["namespace"] == "ColumnExpr" and d["name"] == name)
    assert problem in _call_problems(dyn | {"call": wrong})


def test_the_catch_all_check_catches_an_ignored_argument(monkeypatch):
    """An engine that ran `shift(n=2)` as `shift()`, as before #536, fails the check."""
    run = _catch_all_result
    monkeypatch.setitem(
        globals(), "_catch_all_result",
        lambda dyn, args, kwargs: run(dyn, args, {k: v for k, v in kwargs.items() if k != "n"}),
    )
    dyn = next(d for d in CONFIG["dynamic"] if d["namespace"] == "ColumnExpr" and d["name"] == "shift")
    problems = _call_problems(dyn)
    assert "n= does not change the result" in problems
    assert "n by position and by name differ" in problems


# Each documented catch-all form with its result on WINDOW_DATA, worked out by
# hand from the documented meaning (not by running it): v is 1, 2, 4, 8, 16 in
# k order, in groups a, a, a, b, b.
WINDOW_DATA = {"k": [1, 2, 3, 4, 5], "g": ["a", "a", "a", "b", "b"], "v": [1, 2, 4, 8, 16]}
WINDOW_FORMS = [
    ("r.v.shift()", [None, 1, 2, 4, 8]),
    ("r.v.shift(1)", [None, 1, 2, 4, 8]),
    ("r.v.shift(2)", [None, None, 1, 2, 4]),
    ("r.v.shift(n=2)", [None, None, 1, 2, 4]),
    ("r.v.shift(-1)", [2, 4, 8, 16, None]),
    ("r.v.shift(1, default=0)", [0, 1, 2, 4, 8]),
    ("r.v.shift(1, partition_by='g')", [None, 1, 2, None, 8]),
    ("r.v.shift(2, default=0, partition_by='g')", [0, 0, 1, 0, 0]),
    ("r.v.diff()", [None, 1, 2, 4, 8]),
    ("r.v.diff(2)", [None, None, 3, 6, 12]),
    ("r.v.diff(n=2)", [None, None, 3, 6, 12]),
    ("r.v.diff(1, partition_by='g')", [None, 1, 2, None, 8]),
    ("r.v.rolling(2).sum()", [1, 3, 6, 12, 24]),
    ("r.v.rolling(window=2).sum()", [1, 3, 6, 12, 24]),
    ("r.v.cum_sum(partition_by='g')", [1, 3, 7, 8, 24]),
    ("r.v.rolling(3).max()", [1, 2, 4, 8, 16]),
    ("r.v.rolling(3).count()", [1, 2, 3, 3, 3]),
    ("r.v.rolling(2, partition_by='g').sum()", [1, 3, 6, 8, 24]),
    ("r.v.rolling(2).sum().shift(1)", [None, 1, 3, 6, 12]),
    ("r.v.rolling(2).sum().shift(2, default=0)", [0, 0, 1, 3, 6]),
]


@pytest.mark.parametrize("form, expected", WINDOW_FORMS, ids=[f for f, _ in WINDOW_FORMS])
def test_documented_window_forms_give_their_documented_result(form, expected):
    t = SeqFrame.from_dict(WINDOW_DATA).sort("k")
    rows = t.derive(out=eval(f"lambda r: {form}")).to_dicts()
    assert [row["out"] for row in rows] == expected


def test_documented_rolling_mean_and_aggregates_give_their_documented_result():
    t = SeqFrame.from_dict(WINDOW_DATA).sort("k")
    means = [row["out"] for row in t.derive(out=lambda r: r.v.rolling(2).mean()).to_dicts()]
    assert means == pytest.approx([1.0, 1.5, 3.0, 6.0, 12.0])
    # The median of 1, 2, 4, 8, 16 is 4; the two largest are 16 and 8.
    [row] = t.agg(median=lambda g: g.v.percentile(0.5), top=lambda g: g.v.top_k(2)).to_dicts()
    assert row["median"] == pytest.approx(4.0)
    assert row["top"] == "16;8"
    by_group = {r["g"]: r["top"] for r in t.group_by("g").agg(top=lambda g: g.v.top_k(1)).to_dicts()}
    assert by_group == {"a": "4", "b": "16"}


# --------------------------------------------------------------------------
# Stubs


def test_stub_mismatches_are_exactly_the_recorded_ones(model):
    found = {(m.member, m.kind) for m in model.mismatches}
    recorded = {(r["member"], r["kind"]) for r in CONFIG.get("stub_mismatch", [])}
    assert sorted(found - recorded) == [], "a stub mismatch is not recorded in api.toml (or fix the stub)"
    assert sorted(recorded - found) == [], "a recorded stub mismatch is gone: remove it from api.toml"


def test_parity_check_catches_a_signature_difference():
    """The comparison itself: a stub with another parameter list is a mismatch."""
    import ast

    stub = api_reference.StubDef("f", api_reference.Kind.METHOD, ast.parse("def f(self, a, *, b=...): ...").body[0])

    class C:
        def f(self, a, b=None):
            pass

    found = api_reference.compare_member("C.f", api_reference.Kind.METHOD, C.f, stub)
    assert [m.kind for m in found] == ["signature"]
    same = api_reference.StubDef("f", api_reference.Kind.METHOD, ast.parse("def f(self, a, b=...): ...").body[0])
    assert api_reference.compare_member("C.f", api_reference.Kind.METHOD, C.f, same) == []


def _stub(source: str):
    """A StubDef from stub source: `@overload` defs become overloads, the other def the implementation."""
    import ast

    defs = api_reference._collect_defs(ast.parse(source).body, in_class=False)
    assert len(defs) == 1
    return next(iter(defs.values()))


def _compare(stub_source: str, runtime) -> list[tuple[str, str]]:
    found = api_reference.compare_member("f", api_reference.Kind.FUNCTION, runtime, _stub(stub_source))
    return [(m.kind, m.detail) for m in found]


def test_parity_check_compares_stated_stub_defaults():
    """A stub that states a default must state the runtime's; `...` states none."""

    def f(x=1):
        pass

    [(kind, detail)] = _compare("def f(x=2): ...", f)
    assert kind == "default" and "x=2" in detail and "x=1" in detail
    assert _compare("def f(x=1): ...", f) == []
    assert _compare("def f(x=...): ...", f) == []
    # Same value, other type: True == 1 in Python, but not as a default.
    assert [k for k, _ in _compare("def f(x=True): ...", f)] == ["default"]
    # A default the check cannot evaluate is reported, not passed.
    assert [k for k, _ in _compare("def f(x=SOME.CONSTANT): ...", f)] == ["default"]

    def g(*, flag=None):
        pass

    assert _compare("def f(*, flag=None): ...", g) == []
    assert [k for k, _ in _compare("def f(*, flag=False): ...", g)] == ["default"]


def test_parity_check_checks_overloads_without_an_implementation():
    """Overload-only stubs: every call an overload allows must bind to the runtime."""

    def f(x=1):
        pass

    [(kind, detail)] = _compare("@overload\ndef f(x, y): ...", f)
    assert kind == "overload" and "(x, y)" in detail
    assert _compare("@overload\ndef f(x): ...\n@overload\ndef f(): ...", f) == []
    # A concrete default in an overload is compared too.
    assert [k for k, _ in _compare("@overload\ndef f(x=2): ...", f)] == ["overload"]
    # A keyword the runtime takes only by position.

    def g(x, /):
        pass

    assert [k for k, _ in _compare("@overload\ndef f(x): ...", g)] == ["overload"]
    assert _compare("@overload\ndef f(__x): ...", g) == []
    # A required runtime parameter an overload leaves out.

    def h(x, y):
        pass

    assert [k for k, _ in _compare("@overload\ndef f(x): ...", h)] == ["overload"]


def test_parity_check_checks_overloads_next_to_an_implementation():
    """The implementation can agree with the runtime while an overload does not."""

    def f(*args, **kwargs):
        pass

    ok = "@overload\ndef f(__fn): ...\n@overload\ndef f(**kwargs): ...\ndef f(*args, **kwargs): ..."
    assert _compare(ok, f) == []

    def g(fn=None, /, **kwargs):
        pass

    bad = "@overload\ndef f(__fn, __other): ...\ndef f(fn=..., /, **kwargs): ..."
    assert [k for k, _ in _compare(bad, g)] == ["overload"]


def test_parity_check_checks_variadic_overloads():
    """`*args` / `**kwargs` in an overload allow unboundedly many calls; all must bind (R2-F1)."""

    def f(a=0, b=0):
        pass

    [(kind, detail)] = _compare("@overload\ndef f(*args): ...", f)
    assert kind == "overload" and "(arg, arg, arg)" in detail

    def g(*, _overload_extra_keyword=None):
        pass

    [(kind, detail)] = _compare("@overload\ndef f(**kwargs): ...", g)
    assert kind == "overload" and "other=arg" in detail
    # Mixed kinds: a keyword the runtime binds twice once it is passed by position.

    def h(x, **kwargs):
        pass

    assert _compare("@overload\ndef f(x, **kwargs): ...", h) == []
    assert [k for k, _ in _compare("@overload\ndef f(__x, **kwargs): ...", h)] == ["overload"]
    assert _compare("@overload\ndef f(*args, **kwargs): ...", lambda *a, **k: None) == []
    # The stated-default check still runs next to the call-shape check.
    assert [k for k, _ in _compare("@overload\ndef f(*args, a=1): ...", lambda *args, a=0: None)] == ["overload"]


def _shapes(names: str):
    """Every parameter list of up to two positional and one keyword-only
    parameter, with or without `*args` and `**kwargs`, named from `names`."""
    P = inspect.Parameter
    positional_kinds = [(P.POSITIONAL_ONLY, False), (P.POSITIONAL_ONLY, True),
                        (P.POSITIONAL_OR_KEYWORD, False), (P.POSITIONAL_OR_KEYWORD, True)]
    for count in range(3):
        for kinds in __import__("itertools").product(positional_kinds, repeat=count):
            # Python's order: positional-only first, then no required after a default.
            if [k for k, _ in kinds] != sorted(k for k, _ in kinds):
                continue
            if any(kinds[i][1] and not kinds[i + 1][1] for i in range(count - 1)):
                continue
            for var in (False, True):
                for keyword in (None, False, True):
                    for var_kw in (False, True):
                        params = [(names[i], k, d) for i, (k, d) in enumerate(kinds)]
                        if var:
                            params.append(("args", P.VAR_POSITIONAL, False))
                        if keyword is not None:
                            params.append((names[count], P.KEYWORD_ONLY, keyword))
                        if var_kw:
                            params.append(("kwargs", P.VAR_KEYWORD, False))
                        yield params


def _function(params):
    """A real function with these parameters: Python's binding, not `inspect.Signature.bind`'s,
    which accepts a positional-only parameter with a default passed by keyword."""
    signature = inspect.Signature([
        inspect.Parameter(n, k, default=None if d else inspect.Parameter.empty) for n, k, d in params
    ])
    scope: dict = {}
    exec(f"def f{signature}: pass", scope)
    return scope["f"]


def _binds(function, count: int, keywords) -> bool:
    try:
        function(*[0] * count, **dict.fromkeys(keywords, 0))
    except TypeError:
        return False
    return True


def test_call_shape_check_agrees_with_binding_every_call():
    """`refused_call` against calls Python makes, for every pair of small signatures.

    Every call is enumerated up to equivalence: positional counts past the
    longest signature behave alike, and so do keyword names neither signature
    names (`other`). So "no refused call" must mean that no call is refused.
    """
    import itertools

    overloads = list(_shapes("abc"))
    runtimes = list(_shapes("bac"))
    names = ["a", "b", "c", "args", "kwargs", "other"]
    keyword_sets = [s for r in range(len(names) + 1) for s in itertools.combinations(names, r)]
    checked = 0
    for over in overloads:
        over_sig = _function(over)
        accepted = [(n, ks) for n in range(5) for ks in keyword_sets if _binds(over_sig, n, ks)]
        for run in runtimes:
            run_sig = _function(run)
            refused = [(n, ks) for n, ks in accepted if not _binds(run_sig, n, ks)]
            got = api_reference.refused_call(api_reference.CallShape.of(over), api_reference.CallShape.of(run))
            assert (got is None) == (not refused), (over, run, got, refused[:3])
            if got is not None:
                n, ks, _ = got
                assert _binds(over_sig, n, ks) and not _binds(run_sig, n, ks), (over, run, got)
            checked += 1
    assert checked > 10_000


# --------------------------------------------------------------------------
# The package version


def _distribution(site: Path, version: str, files: dict[str, str]) -> None:
    info = site / f"seqframe-{version}.dist-info"
    info.mkdir(parents=True)
    (info / "METADATA").write_text(f"Metadata-Version: 2.1\nName: seqframe\nVersion: {version}\n", encoding="utf-8")
    for name, text in files.items():
        (site / name).parent.mkdir(parents=True, exist_ok=True)
        (site / name).write_text(text, encoding="utf-8")
    (info / "RECORD").write_text("".join(f"{name},,\n" for name in files), encoding="utf-8")


def test_reference_version_is_the_imported_distributions(tmp_path, monkeypatch):
    """The page states the installed distribution's version and fails on one the checkout does not state (R2-F2)."""
    checkout = api_reference.checkout_version()
    wheel = tmp_path / "wheel"
    _distribution(wheel, "0.0.1", {"seqframe/__init__.py": ""})
    module = wheel / "seqframe" / "__init__.py"
    assert api_reference.installed_version(module, [str(wheel)]) == "0.0.1"
    with pytest.raises(SystemExit, match=rf"is version 0\.0\.1, .*states {re.escape(checkout)}"):
        api_reference.package_version(module, [str(wheel)])
    # The release workflow links the checkout's package to the wheel's.
    link = tmp_path / "checkout" / "seqframe"
    link.parent.mkdir()
    link.symlink_to(wheel / "seqframe")
    assert api_reference.installed_version(link / "__init__.py", [str(wheel)]) == "0.0.1"

    # An editable install names the source directory in a .pth file.
    editable = tmp_path / "editable"
    source = tmp_path / "src"
    (source / "seqframe").mkdir(parents=True)
    (source / "seqframe" / "__init__.py").write_text("", encoding="utf-8")
    _distribution(editable, checkout, {"seqframe.pth": f"{source}\n"})
    assert api_reference.package_version(source / "seqframe" / "__init__.py", [str(editable)]) == checkout

    # A distribution that did not install the imported files does not label them.
    with pytest.raises(SystemExit, match="no installed distribution"):
        api_reference.installed_version(source / "seqframe" / "__init__.py", [str(wheel)])

    # build() reads it through the same check: an older wheel on the path fails.
    monkeypatch.setattr(api_reference, "installed_version", lambda module_file, path=None: "0.0.1")
    with pytest.raises(SystemExit, match=r"is version 0\.0\.1"):
        api_reference.build(CONFIG)


def test_reference_states_the_imported_package_version(model):
    assert model.version == seqframe.__version__ == api_reference.checkout_version()


# --------------------------------------------------------------------------
# Examples


PAGES = [REFERENCE / "api.md", REFERENCE / "limitations.md"]


def _examples(path: Path) -> list[tuple[str, str, str]]:
    """(id, code, expected block) for each ```python fence followed by an expected-output block."""
    text = path.read_text(encoding="utf-8")
    found = []
    for i, match in enumerate(re.finditer(r"```python\n(.*?)\n```\n\n((?:>[^\n]*\n)+)", text, re.DOTALL)):
        block = match.group(2)
        if notebook_check.is_expected_block(block):
            found.append((f"{path.name}-{i}", match.group(1), block))
    return found


EXAMPLES = [ex for page in PAGES for ex in _examples(page)]


def test_pages_have_examples():
    assert len(_examples(REFERENCE / "api.md")) == len(CONFIG["example"])
    assert _examples(REFERENCE / "limitations.md")


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda e: e[0])
def test_example_prints_its_expected_output(example, tmp_path, monkeypatch):
    _, code, block = example
    monkeypatch.chdir(tmp_path)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        exec(compile(code, example[0], "exec"), {"__name__": "__main__"})
    expected = notebook_check.parse_expected(block)
    diff = notebook_check.compare(expected, [{"output_type": "stream", "name": "stdout", "text": out.getvalue()}])
    assert diff is None, diff


# --------------------------------------------------------------------------
# Links and navigation


LINKED_PAGES = [
    REFERENCE / "api.md",
    REFERENCE / "support.md",
    REFERENCE / "limitations.md",
    DOCS / "api.md",
    DOCS / "api.cn.md",
    DOCS / "README.md",
    REPO_ROOT / "README.md",
]
REPO_URL = re.compile(r"https://github\.com/seqframe/seqframe/(?:blob|tree)/main/([^)#\s]*)(#[^)\s]*)?")


def _anchors(path: Path) -> set[str]:
    anchors: dict[str, int] = {}
    fenced = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith("```"):
            fenced = not fenced
        if fenced or not line.startswith("#"):
            continue
        base = api_reference._anchor(re.sub(r"`", "", line.lstrip("#")))
        n = anchors.get(base, 0)
        anchors[base] = n + 1
        if n:
            anchors[f"{base}-{n}"] = 1
    return set(anchors)


def _links(path: Path) -> list[str]:
    text = re.sub(r"```.*?```", "", path.read_text(encoding="utf-8"), flags=re.DOTALL)
    text = re.sub(r"`[^`\n]*`", "", text)
    inline = re.findall(r"\]\(([^)\s]+)\)", text)
    reference = re.findall(r"^\[[^\]]+\]:\s*(\S+)", text, re.MULTILINE)
    return inline + reference


def _broken(page: Path) -> list[str]:
    broken = []
    for link in _links(page):
        repo = REPO_URL.fullmatch(link)
        if repo:
            target, anchor = REPO_ROOT / repo.group(1), (repo.group(2) or "")[1:]
        elif re.match(r"[a-z]+:", link):
            continue
        else:
            path, _, anchor = link.partition("#")
            target = (page.parent / path).resolve() if path else page
        if not target.exists():
            broken.append(link)
        elif anchor and target.suffix == ".md" and anchor not in _anchors(target):
            broken.append(link)
    return broken


@pytest.mark.parametrize("page", LINKED_PAGES, ids=lambda p: str(p.relative_to(REPO_ROOT)))
def test_links_resolve(page):
    assert _broken(page) == []


@pytest.mark.parametrize("page", [DOCS / "api.md", DOCS / "api.cn.md", DOCS / "README.md", REPO_ROOT / "README.md"],
                         ids=lambda p: str(p.relative_to(REPO_ROOT)))
def test_entry_pages_lead_to_the_three_pages(page):
    links = " ".join(_links(page))
    for target in ("reference/api.md", "reference/support.md", "reference/limitations.md"):
        assert target in links, f"{page.name} does not link {target}"


ARCHIVES = {
    "pre-v0.5-api.md": "3fe2cd6668b1911eee5322b32b7fe96fca53a7236f91da2641a3946c78c4d3e9",
    "pre-v0.5-api.cn.md": "80d04bfbc841223e49642006051a881f77e85694a4e6317a7336eb0062abeb98",
}


def test_archives_are_frozen():
    """Both pre-v0.5 archives stay byte for byte as they were at 504a1f8 (#280, #327)."""
    for name, digest in ARCHIVES.items():
        assert hashlib.sha256((DOCS / "archive" / name).read_bytes()).hexdigest() == digest, name


# --------------------------------------------------------------------------
# Known limitations

FIELDS = ["Affects", "Precondition", "Behavior", "Workaround", "Class", "Owner", "Evidence", "Checked"]
CLASSES = ("deliberate", "trusted precondition", "accepted", "defect", "unsupported environment")


def _limitations() -> dict[str, str]:
    text = (REFERENCE / "limitations.md").read_text(encoding="utf-8")
    active = text.split("## Active limitations", 1)[1].split("\n## ", 1)[0]
    parts = re.split(r"^### (.+)$", active, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))


def test_every_active_limitation_has_every_field_in_order():
    entries = _limitations()
    assert entries
    for title, body in entries.items():
        fields = re.findall(r"^- \*\*(\w[\w ]*):\*\*", body, re.MULTILINE)
        assert fields == FIELDS, f"{title}: fields {fields}"
        klass = re.search(r"^- \*\*Class:\*\* (.*)$", body, re.MULTILINE).group(1)
        assert klass.startswith(CLASSES), f"{title}: class {klass!r}"


def test_resolved_issues_are_not_active_limitations():
    active = " ".join(_limitations().values())
    for issue in ("#296", "#297", "#317", "#535", "#536", "#541"):
        assert issue not in active, f"{issue} is resolved and must not be an active limitation"


# --------------------------------------------------------------------------
# Support matrix against the files that state the same facts


def _platforms_in_release_yml() -> list[tuple[str, str, str | None]]:
    text = (WORKFLOWS / "release.yml").read_text(encoding="utf-8")
    found = []
    for match in re.finditer(r"^\s*- \{ os: ([\w.-]+), target: (\w+)(?:, manylinux: \"([\w]+)\")? \}", text, re.MULTILINE):
        found.append((match.group(1), match.group(2), match.group(3)))
    return found


def _matrix_pythons(text: str) -> list[list[str]]:
    return [re.findall(r'"([\d.]+)"', m) for m in re.findall(r"python-version: \[([^\]]*)\]", text)]


def test_platforms_are_the_release_workflows():
    arch = {"x86_64": "x86_64", "aarch64": "aarch64", "arm64": "aarch64"}
    ours = sorted((p["runner"], arch[p["arch"]], p.get("manylinux")) for p in SUPPORT["platform"])
    assert ours == sorted(_platforms_in_release_yml())


def test_python_versions_are_the_release_workflows_and_the_classifiers():
    versions = SUPPORT["python"]["versions"]
    assert _matrix_pythons((WORKFLOWS / "release-platform.yml").read_text(encoding="utf-8")) == [versions]
    project = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    classified = [c.rsplit(" :: ", 1)[1] for c in project["classifiers"]
                  if re.fullmatch(r"Programming Language :: Python :: 3\.\d+", c)]
    assert classified == versions
    assert project["requires-python"] == SUPPORT["python"]["requires"] == f">={versions[0]}"


def test_wheel_tags_and_floors_follow_the_workflow():
    platform_yml = (WORKFLOWS / "release-platform.yml").read_text(encoding="utf-8")
    target = re.search(r'MACOSX_DEPLOYMENT_TARGET: "([\d.]+)"', platform_yml).group(1)
    assert "--features pyo3/abi3-py313" in platform_yml
    for p in SUPPORT["platform"]:
        assert p["wheel_tag"].startswith("cp313-abi3-")
        if p["os"] == "macOS":
            assert p["macos_target"] == target and p["floor"] == f"macOS {target}"
            assert p["wheel_tag"] == f"cp313-abi3-macosx_{target.replace('.', '_')}_arm64"
        else:
            assert p["wheel_tag"] == f"cp313-abi3-manylinux_{p['manylinux']}_{p['arch']}"
            assert p["floor"] == "glibc " + p["manylinux"].replace("_", ".")


def test_source_build_cells_are_ci_ymls_and_macos_ymls():
    # ci.yml tests the source build on Linux, macos.yml on macOS (and on
    # Linux again, for the skip comparison), each job on the same versions.
    [linux] = _matrix_pythons((WORKFLOWS / "ci.yml").read_text(encoding="utf-8"))
    macos_yml = (WORKFLOWS / "macos.yml").read_text(encoding="utf-8")
    reference, macos, compared = _matrix_pythons(macos_yml)
    assert reference == macos == compared
    assert "runs-on: macos-15" in macos_yml
    # Not one status for both: a green pull request says nothing about macOS.
    tested = {(c["platform"], c["python"], c["status"]) for c in SUPPORT["cell"] if c["method"] == "source"}
    assert {t for t in tested if t[2].startswith("ci")} == {("linux-x86_64", v, "ci") for v in linux} | {
        ("macos-arm64", v, "ci-tag") for v in macos
    }


def test_requirements_are_pyprojects_and_the_toolchains():
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    cargo = tomllib.loads((REPO_ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    toolchain = tomllib.loads((REPO_ROOT / "rust-toolchain.toml").read_text(encoding="utf-8"))
    package = SUPPORT["package"]
    assert pyproject["project"]["dependencies"] == package["dependencies"]
    assert pyproject["project"]["optional-dependencies"]["pandas"] == package["pandas_extra"]
    assert pyproject["build-system"]["requires"] == [package["build_backend"]]
    assert cargo["package"]["rust-version"] == package["rust_version"]
    assert toolchain["toolchain"]["channel"] == package["rust_toolchain"]
    page = (REFERENCE / "support.md").read_text(encoding="utf-8")
    for fact in (*package["dependencies"], *package["pandas_extra"], package["rust_toolchain"], package["rust_version"]):
        assert fact in page


def test_every_wheel_cell_is_stated_and_cites_evidence():
    platforms = {p["id"] for p in SUPPORT["platform"]}
    versions = set(SUPPORT["python"]["versions"])
    evidence = {e["id"] for e in SUPPORT["evidence"]}
    wheel = {(c["platform"], c["python"]) for c in SUPPORT["cell"] if c["method"] == "wheel"}
    assert wheel == {(p, v) for p in platforms for v in versions}
    for cell in SUPPORT["cell"]:
        assert cell["platform"] in platforms and cell["python"] in versions
        assert cell["status"] in api_reference.STATUS_TEXT
        assert cell["status"] in SUPPORT["status"]
        if cell["status"] not in ("untested", "unsupported"):
            assert cell.get("evidence") and set(cell["evidence"]) <= evidence


def test_no_cell_is_rc_verified_without_a_recorded_candidate():
    """Fail closed: RC-verified needs the candidate's wheel hashes on the page."""
    rc_cells = [c for c in SUPPORT["cell"] if c["status"] == "rc-verified"]
    if rc_cells:
        hashes = re.findall(r"\b[0-9a-f]{64}\b", SUPPORT["rc"]["text"])
        assert len(hashes) >= len(SUPPORT["platform"]), "RC-verified cells need the candidate's wheel SHA-256s"
    else:
        assert SUPPORT["rc"]["text"].strip().startswith("**Pending.**")
