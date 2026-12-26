"""The shipped `.pyi` stubs declare what the package has (#146).

Two interfaces, checked apart because their names need not agree (the
facade's `how` is the extension's `join_type`):

- the public API. `test_api_reference.py` holds every public name and
  signature to the stubs, with the deliberate differences in `api.toml`. Here:
  the private and internal declarations that page leaves out, and the names
  the stubs used to declare and the package never had.
- the native extension, `seqframe_core`: every name, parameter, default and
  static or instance method, in both directions, with no exception allowed.

`tools/api_reference.py` does the comparing. The package tested is the one
that is imported: the checkout's build in CI, the wheel in the release
workflow. What a checker makes of the same calls is in
`py-seqframe/typecheck_tests/`.
"""

from __future__ import annotations

import ast
import importlib
import importlib.util
import inspect
import shutil
import sys
from pathlib import Path

import pytest

import seqframe
from seqframe import SeqFrame, seqframe_core, when
from seqframe.expr import CallExpr, ColumnExpr, Expr, WhenChain

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE = Path(seqframe.__file__).resolve().parent

_spec = importlib.util.spec_from_file_location("stub_parity_api_reference", REPO_ROOT / "tools" / "api_reference.py")
api_reference = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = api_reference
_spec.loader.exec_module(api_reference)

CONFIG = api_reference.load_config()
STUBS = api_reference.load_stubs(PACKAGE)
Kind = api_reference.Kind


# --------------------------------------------------------------------------
# What is installed


def test_the_installed_package_ships_every_stub():
    """A wheel without its stubs or `py.typed` would type as `Any` and fail nothing else."""
    assert (PACKAGE / "py.typed").is_file()
    assert set(STUBS) == {
        "seqframe",
        "seqframe.aggregation",
        "seqframe.cursor",
        "seqframe.exceptions",
        "seqframe.expr",
        "seqframe.expr.accessors",
        "seqframe.expr.base",
        "seqframe.expr.core_types",
        "seqframe.expr.lookup_expr",
        "seqframe.expr.proxy",
        "seqframe.expr.types",
        "seqframe.grouping.nested_table",
        "seqframe.linking",
        "seqframe.seqframe_core",
        "seqframe.partitioning",
    }


def test_the_stubs_and_the_extension_come_from_one_package():
    assert Path(seqframe_core.__file__).resolve().parent == PACKAGE


# --------------------------------------------------------------------------
# The native extension


def test_native_stub_matches_the_extension():
    assert [f"{m.member}: {m.detail}" for m in api_reference.native_mismatches(STUBS)] == []


def _native_calls() -> dict[str, tuple[object, list]]:
    """Each native function and bound method that takes arguments, with its stub's parameters."""
    stub = STUBS[api_reference.NATIVE_MODULE]
    table = seqframe_core.SeqFrameTable()
    found = {name: (getattr(seqframe_core, name), d) for name, d in stub.functions.items()}
    for name, d in stub.classes["SeqFrameTable"].members.items():
        if name != "__new__":
            found[f"SeqFrameTable.{name}"] = (getattr(table, name), d)
    calls = {name: (function, api_reference.stub_parameters(d.node, drop_first=True))
             for name, (function, d) in found.items()}
    return {name: call for name, call in sorted(calls.items()) if call[1]}


NATIVE_CALLS = _native_calls()


def _binding_error(function, names: list[str]) -> str | None:
    """Why the extension refuses these argument names, or None when it binds them.

    Every argument is a bare `object()`, which no parameter converts, so a call
    whose names bind fails on a value and runs nothing.
    """
    try:
        function(**{name: object() for name in names})
    except TypeError as e:
        message = str(e)
        return message if "keyword argument" in message or "required positional argument" in message else None
    except (AttributeError, ValueError):
        return None
    return None


@pytest.mark.parametrize("name", NATIVE_CALLS)
def test_native_calls_bind_by_the_stubs_names(name):
    """PyO3's own argument binding, not the signature text it prints, accepts what the stub says."""
    function, params = NATIVE_CALLS[name]
    every = [p for p, _, _ in params]
    required = [p for p, _, has_default in params if not has_default]
    assert _binding_error(function, every) is None
    if required:
        assert _binding_error(function, required) is None
    for left_out in required:
        assert _binding_error(function, [p for p in every if p != left_out]), f"{left_out} is not required"
    assert _binding_error(function, [*every, "no_such_parameter"])


def test_the_cursor_has_no_constructor():
    """Its stub declares one that no call satisfies; a cursor comes from `scan_csv` or `scan_parquet`."""
    for args in ((), (object(),)):
        with pytest.raises(TypeError, match="cannot create"):
            seqframe_core.SeqFrameCursor(*args)


CURSOR_NEW = "def __new__(cls, never: Never, /) -> SeqFrameCursor: ..."

# Each drift #146 reported, put back into the stub: the check must name it.
DRIFT = [
    ("def slice(self, offset: int, length: int | None)", "def slice(self, offset: int = ..., length: int | None = ...)",
     ("SeqFrameTable.slice", "signature")),
    ("def search_first(self, expr_dict:", "def search_first(self, predicate:", ("SeqFrameTable.search_first", "signature")),
    ("group_expr: dict[str, Any] | None, agg_dict: dict[str, dict[str, Any]]",
     "agg_dict: dict[str, dict[str, Any]], group_expr: dict[str, Any] | None", ("SeqFrameTable.agg", "signature")),
    ("    @staticmethod\n    def from_parquet(path", "    @classmethod\n    def from_parquet(cls, path",
     ("SeqFrameTable.from_parquet", "kind")),
    ("    @staticmethod\n    def from_parquet(path", "    def from_parquet(self, path", ("SeqFrameTable.from_parquet", "kind")),
    ("    def explain_plan(self)", "    def explain(self)", ("SeqFrameTable.explain_plan", "missing-in-stub")),
    ("    def rvs(self)", "    def drop_columns(self, cols: list[str]) -> SeqFrameTable: ...\n    def rvs(self)",
     ("SeqFrameTable.drop_columns", "stub-only")),
    ("def from_csv(path: str, has_header: bool = True)", "def from_csv(path: str, has_header: bool = False)",
     ("SeqFrameTable.from_csv", "default")),
    ("def from_csv(path: str, has_header: bool = True)", "def from_csv(path: str, has_header: bool = ...)",
     ("SeqFrameTable.from_csv", "default")),
    ("avoid: list[str] = ...", "avoid: list[str] = []", ("SeqFrameTable.group_id", "default")),
    ("    def __new__(cls) -> SeqFrameTable: ...", "    def __new__(cls, path: str) -> SeqFrameTable: ...",
     ("SeqFrameTable.__new__", "signature")),
    # Each of these lets a checker accept `SeqFrameCursor()`; the first one by declaring no constructor.
    (f"    {CURSOR_NEW}\n", "", ("SeqFrameCursor.__new__", "signature")),
    (CURSOR_NEW, "def __new__(cls) -> SeqFrameCursor: ...", ("SeqFrameCursor.__new__", "signature")),
    (CURSOR_NEW, "def __init__(self) -> None: ...", ("SeqFrameCursor.__new__", "signature")),
    (CURSOR_NEW, "def __new__(cls, *args: Never) -> SeqFrameCursor: ...", ("SeqFrameCursor.__new__", "signature")),
    (CURSOR_NEW, "def __new__(cls, never: Never = ..., /) -> SeqFrameCursor: ...", ("SeqFrameCursor.__new__", "signature")),
    (CURSOR_NEW, "@overload\n    def __new__(cls) -> SeqFrameCursor: ...\n    @overload\n    " + CURSOR_NEW,
     ("SeqFrameCursor.__new__", "signature")),
    ("class SeqFrameCursor:", "class Cursor:", ("SeqFrameCursor", "no-stub-class")),
    ("class SeqFrameCursor:", "class Cursor: ...\n\n\nclass SeqFrameCursor:", ("Cursor", "stub-only")),
    ("def _engine_config()", "def _engine()", ("_engine_config", "missing-in-stub")),
    ("def _engine_config()", "def _engine()", ("_engine", "stub-only")),
]


@pytest.mark.parametrize("now, drifted, expected", DRIFT, ids=[f"{m}-{k}-{i}" for i, (_, _, (m, k)) in enumerate(DRIFT)])
def test_the_native_check_catches_drift(tmp_path, now, drifted, expected):
    source = (PACKAGE / "seqframe_core.pyi").read_text(encoding="utf-8")
    assert source.count(now) == 1
    package = tmp_path / "seqframe"
    package.mkdir()
    (package / "seqframe_core.pyi").write_text(source.replace(now, drifted), encoding="utf-8")
    found = {(m.member, m.kind) for m in api_reference.native_mismatches(api_reference.load_stubs(package))}
    assert expected in found


def test_the_native_check_does_not_pass_an_unreadable_signature():
    """A method PyO3 prints no signature for would otherwise compare as equal."""

    class Opaque:
        __signature__ = 1  # not a signature: `inspect.signature` raises

        def __call__(self): ...

    stub = api_reference._collect_defs(ast.parse("def f(x): ...").body, in_class=False)["f"]
    assert api_reference.compare_member("f", Kind.FUNCTION, Opaque(), stub) == []
    [found] = api_reference._compare_native("f", Kind.FUNCTION, Opaque(), stub)
    assert found.detail == "the extension gives no signature to compare"


# --------------------------------------------------------------------------
# The Python modules' stubs

# Declared for a checker, absent at run time.
TYPING_ONLY = {
    "seqframe.expr.accessors.DateDiffUnit": "the alias `dt.diff`'s unit is annotated with",
    "seqframe.expr.proxy._SchemaAttr": "types `r.<alias>.<column>`; at run time `r.<name>` is a `ColumnExpr` or a proxy",
}

# Created at run time, refused by the stub, with the one difference allowed.
# `api.toml` records why, and `typecheck_tests/when_chains.py` checks the refusal.
FACTORY_ONLY = {"seqframe.expr.base.WhenChain.__init__": "runtime (branches), stub (never, /)"}


def _python_stub_problems() -> dict[str, str]:
    """Every function, class, method and property of the Python stubs, private ones included,
    against the module it describes. An attribute set in `__init__`, such as `BinOpExpr.op`, is
    not on the class and is not compared."""
    caught = {(d["namespace"], d["name"]) for d in CONFIG["dynamic"]}
    problems: dict[str, str] = {}
    for module_name, stub in STUBS.items():
        if module_name == api_reference.NATIVE_MODULE:
            continue
        module = importlib.import_module(module_name)
        if module_name not in ("seqframe", "seqframe.expr"):  # those two are on the reference page
            problems |= {m.member: m.detail for m in api_reference.compare_exports(module_name, module, stub)}
        for name, declared in stub.functions.items():
            qualname = f"{module_name}.{name}"
            if not hasattr(module, name):
                problems[qualname] = "absent at run time"
                continue
            found = api_reference.compare_member(qualname, Kind.FUNCTION, getattr(module, name), declared)
            problems |= {m.member: m.detail for m in found}
        for class_name, klass in stub.classes.items():
            cls = getattr(module, class_name, None)
            if cls is None:
                problems[f"{module_name}.{class_name}"] = "absent at run time"
                continue
            # Compared whether or not the stub declares one, so not among the members below.
            problems |= {f"{module_name}.{m.member}": m.detail
                         for m in api_reference.compare_constructor(STUBS, cls, klass)}
            for name, declared in klass.members.items():
                if name in api_reference.CONSTRUCTORS:
                    continue
                qualname = f"{module_name}.{class_name}.{name}"
                raw = inspect.getattr_static(cls, name, None)
                if raw is None:
                    if (class_name, name) not in caught:
                        problems[qualname] = "absent at run time"
                    continue
                kinds = {property: Kind.PROPERTY, classmethod: Kind.CLASSMETHOD, staticmethod: Kind.STATICMETHOD}
                found = api_reference.compare_member(
                    qualname, kinds.get(type(raw), Kind.METHOD), getattr(cls, name), declared
                )
                problems |= {m.member: m.detail for m in found}
    return problems


def test_every_declaration_of_the_python_stubs_exists():
    problems = _python_stub_problems()
    assert {k: v for k, v in problems.items() if k not in TYPING_ONLY} == FACTORY_ONLY
    assert set(TYPING_ONLY) <= set(problems), "an exception is gone: remove it from TYPING_ONLY"


def test_the_python_check_catches_a_ghost(monkeypatch):
    ghost = ast.parse("class GroupBy:\n    def stateful_scan(self): ...\ndef gone(): ...\nclass Gone: ...\n")
    stub = STUBS["seqframe.aggregation"]
    members = api_reference._collect_defs(ghost.body[0].body, in_class=True)
    monkeypatch.setitem(stub.classes["GroupBy"].members, "stateful_scan", members["stateful_scan"])
    monkeypatch.setitem(stub.functions, "gone", api_reference._collect_defs(ghost.body, in_class=False)["gone"])
    monkeypatch.setitem(stub.classes, "Gone", api_reference.StubClass("Gone", stub.name, [], {}))
    assert {"seqframe.aggregation.GroupBy.stateful_scan", "seqframe.aggregation.gone", "seqframe.aggregation.Gone"} <= set(
        _python_stub_problems()
    )


def _class_and_stub(runtime: str, stub: str):
    """The last class of some package source, and its stub."""
    scope = {"__name__": "seqframe.fake"}
    exec("import abc\nfrom abc import ABC, abstractmethod\n" + runtime, scope)
    classes = {
        node.name: api_reference.StubClass(node.name, "seqframe.fake", [ast.unparse(b) for b in node.bases],
                                           api_reference._collect_defs(node.body, in_class=True))
        for node in ast.parse(stub).body if isinstance(node, ast.ClassDef)
    }
    name = list(classes)[-1]
    return {"seqframe.fake": api_reference.StubModule("seqframe.fake", {}, classes, None)}, scope[name], classes[name]


TAKES_X = "class C:\n    def __init__(self, x): ...\n"
NO_ARGUMENTS = "class C:\n    def __init__(self): ...\n"
EMPTY = "class C: ...\n"
ABSTRACT = "class C(ABC):\n    @abstractmethod\n    def f(self): ...\n"


@pytest.mark.parametrize(
    "runtime, stub",
    [
        (EMPTY, EMPTY),
        (EMPTY, NO_ARGUMENTS),
        (NO_ARGUMENTS, EMPTY),
        (TAKES_X, TAKES_X),
        (TAKES_X, "class C:\n    def __new__(cls, x) -> C: ...\n"),
        (TAKES_X + "class D(C): ...\n", TAKES_X + "class D(C): ...\n"),
        ("class C(Exception): ...\n", "class C(Exception): ...\n"),
        (ABSTRACT, ABSTRACT),
        (ABSTRACT + "class D(C):\n    def f(self): ...\n", ABSTRACT + "class D(C):\n    def f(self): ...\n"),
    ],
)
def test_the_constructor_check_accepts(runtime, stub):
    stubs, cls, klass = _class_and_stub(runtime, stub)
    assert api_reference.compare_constructor(stubs, cls, klass) == []


@pytest.mark.parametrize(
    "runtime, stub, detail",
    [
        # What a checker makes of a class without a constructor: `C()`.
        (TAKES_X, EMPTY, "runtime (x), the stub declares none"),
        (TAKES_X.replace("x", "x=1"), EMPTY, "runtime (x=), the stub declares none"),
        ("class C:\n    def __new__(cls, x): ...\n", EMPTY, "runtime (x), the stub declares none"),
        # Inherited on one side, or on both from classes that differ.
        (TAKES_X + "class D(C): ...\n", TAKES_X + "class D: ...\n", "runtime (x), the stub declares none"),
        ("class C: ...\nclass D:\n    def __init__(self, y): ...\n", TAKES_X + "class D(C): ...\n",
         "runtime (y), stub (x)"),
        ("class C(Exception): ...\n", EMPTY, "no signature"),
        (TAKES_X, "class C(Exception): ...\n", "inherits Exception's"),
        (TAKES_X, "class C(Unknown): ...\n", "inherits from `Unknown`"),
        # `object.__init__` prints `(*args, **kwargs)` and takes none.
        (EMPTY, "class C:\n    def __init__(self, *args, **kwargs): ...\n", "runtime (), stub (*args, **kwargs)"),
        (EMPTY, TAKES_X, "runtime (), stub (x)"),
        # Abstract on one side only.
        (ABSTRACT, "class C:\n    def f(self): ...\n", "runtime ['f'], stub none"),
        (ABSTRACT, ABSTRACT.replace("(ABC)", ""), "runtime ['f'], stub none"),
        (ABSTRACT + "class D(C):\n    def f(self): ...\n", ABSTRACT + "class D(C): ...\n", "runtime none, stub ['f']"),
    ],
)
def test_the_constructor_check_catches(runtime, stub, detail):
    stubs, cls, klass = _class_and_stub(runtime, stub)
    [found] = api_reference.compare_constructor(stubs, cls, klass)
    assert found.kind == "constructor"
    assert detail in found.detail


NEEDS_ARGUMENTS = sorted(
    (module, name)
    for module, stub in STUBS.items() if module != api_reference.NATIVE_MODULE
    for name, klass in stub.classes.items() if "__init__" in klass.members
    and any(not has_default for _, _, has_default in
            api_reference.stub_parameters(klass.members["__init__"].node, drop_first=True))
)


@pytest.mark.parametrize("module, name", NEEDS_ARGUMENTS, ids=[f"{m}.{n}" for m, n in NEEDS_ARGUMENTS])
def test_dropping_any_stub_constructor_is_caught(monkeypatch, module, name):
    """For every class that requires arguments, not only those a review has named."""
    constructor = f"{module}.{name}.__init__"
    monkeypatch.delitem(STUBS[module].classes[name].members, "__init__")
    # Not the difference an exception allows either.
    assert _python_stub_problems().get(constructor) not in (None, FACTORY_ONLY.get(constructor))


def test_the_reference_compares_the_constructors_of_public_classes(monkeypatch):
    """The same check in the comparison `api.toml` records exceptions for."""
    stubs = api_reference.load_stubs(PACKAGE)
    del stubs["seqframe.expr.base"].classes["WhenChain"].members["__init__"]
    stubs["seqframe.exceptions"].classes["SortRequiredError"].bases[:] = []
    monkeypatch.setattr(api_reference, "load_stubs", lambda package: stubs)
    found = {m.member: m.detail for m in api_reference.build(CONFIG).mismatches if m.kind == "constructor"}
    assert set(found) == {"WhenChain.__init__", "SortRequiredError.__init__"}
    assert "the stub declares none" in found["WhenChain.__init__"]  # not the recorded exception


@pytest.mark.parametrize(
    "source, importable",
    [
        ("from .cursor import Cursor\n", set()),  # private to the stub (PEP 484)
        ("from .cursor import Cursor as Cursor\n", {"Cursor"}),
        ("from .cursor import Cursor\n__all__ = ['Cursor']\n", {"Cursor"}),
        ("JoinHow = str\n_Private = str\n", {"JoinHow"}),
        ("__version__: str\nlimit: int\n", {"limit"}),
        ("def f(): ...\nclass C: ...\ndef _g(): ...\n", {"f", "C"}),
    ],
)
def test_a_stubs_importable_names(source, importable):
    assert api_reference._importable(ast.parse(source)) == importable


def test_the_export_check_catches_both_directions(tmp_path):
    package = tmp_path / "fake"
    package.mkdir()
    (package / "__init__.pyi").write_text("from .a import kept, ghost\nAlias = int\n__all__ = ['kept', 'ghost']\n")
    stub = api_reference.load_stubs(package)["fake"]
    module = type(ast)("fake")
    module.kept = module.new = 1
    module.__all__ = ["kept", "new"]
    found = {(m.member, m.kind) for m in api_reference.compare_exports("fake", module, stub)}
    assert found == {("fake.ghost", "stub-export"), ("fake.Alias", "stub-export"), ("fake.new", "runtime-export")}


@pytest.mark.parametrize(
    "module, lost, kept",
    [
        ("seqframe", {"ColumnExpr", "when", "if_else", "GroupBy"}, {"SeqFrame", "SeqFrameError"}),
        ("seqframe.expr", {"ColumnExpr", "when", "gcd", "LiteralExpr"}, set()),
    ],
)
def test_the_export_check_catches_a_stub_that_loses_its_all(tmp_path, module, lost, kept):
    """Without `__all__`, the names a stub imports are private to it (PEP 484): a checker refuses each import."""
    package = tmp_path / "seqframe"
    shutil.copytree(PACKAGE, package, ignore=lambda folder, names: [
        n for n in names if not n.endswith(".pyi") and not (Path(folder) / n).is_dir()])
    path = package.joinpath(*module.split(".")[1:], "__init__.pyi")
    source = path.read_text(encoding="utf-8")
    [listed] = [n for n in ast.parse(source).body if isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) == "__all__"]
    lines = source.splitlines(keepends=True)
    path.write_text("".join(lines[: listed.lineno - 1] + lines[listed.end_lineno :]), encoding="utf-8")

    found = {(m.member, m.kind) for m in api_reference.compare_exports(
        module, importlib.import_module(module), api_reference.load_stubs(package)[module])}
    recorded = {(r["member"], r["kind"]) for r in CONFIG["stub_mismatch"]}
    unrecorded = found - recorded  # what `test_stub_mismatches_are_exactly_the_recorded_ones` fails on
    assert {(f"{module}.{name}", "runtime-export") for name in lost} <= unrecorded
    assert not {(f"{module}.{name}", "runtime-export") for name in kept} & found


# --------------------------------------------------------------------------
# What #146 reported, at run time


GHOST_EXPORTS = ["gcd", "lcm", "factorial", "str_char", "char", "concat_ws", "LiteralExpr", "LookupExpr", "Cursor",
                 "SQLPartitionedTable", "NestedSchemaProxy"]


@pytest.mark.parametrize("name", GHOST_EXPORTS)
def test_ghost_exports_stay_out_of_both_sides(name):
    """The stub lost these names; the package does not gain them (#146)."""
    assert not hasattr(seqframe, name)
    assert name not in STUBS["seqframe"].names


def test_stateful_scan_is_gone_from_both_sides():
    assert not hasattr(SeqFrame, "stateful_scan")
    assert "stateful_scan" not in STUBS["seqframe"].classes["SeqFrame"].members


@pytest.mark.parametrize("name", ["var", "median", "first", "last"])
def test_undeclared_rolling_aggregates_are_refused(name):
    assert name not in STUBS["seqframe.expr.types"].classes["CallExpr"].members
    t = SeqFrame.from_dict({"k": [1, 2, 3], "v": [1.0, 2.0, 4.0]}).sort("k")
    with pytest.raises(ValueError):
        t.derive(out=lambda r: getattr(r.v.rolling(2), name)()).to_dicts()


def test_search_first_returns_an_empty_table_when_no_row_matches():
    t = SeqFrame.from_dict({"k": [1, 2, 3], "v": [10, 20, 30]}).sort("k")
    assert t.search_first(lambda r: r.v > 15).to_dicts() == [{"k": 2, "v": 20}]
    missing = t.search_first(lambda r: r.v > 99)
    assert isinstance(missing, SeqFrame)
    assert (missing.count(), missing.columns) == (0, ["k", "v"])
    # The inline annotation says so too.
    assert inspect.signature(SeqFrame.search_first).return_annotation == "SeqFrame"


def test_calls_the_stub_refuses_raise():
    """`WhenChain.then` and `ColumnExpr.over` are declared to take `Never`: no call is valid."""
    with pytest.raises(TypeError, match="already received its value"):
        when(ColumnExpr("v") > 1, "a").then("b")
    with pytest.raises(ValueError, match="only for window expressions"):
        ColumnExpr("v").over(partition_by="g")


def test_classes_the_stub_gives_no_zero_argument_constructor_refuse_one():
    with pytest.raises(TypeError, match="branches"):
        WhenChain()
    with pytest.raises(TypeError, match="abstract"):
        Expr()


def test_only_a_chain_from_when_is_sure_to_give_an_expression():
    """Why the stub refuses `WhenChain(...)`: a chain without a branch has nothing to fold."""
    default = object()
    assert WhenChain([]).otherwise(default) is default
    with pytest.raises(AttributeError, match="serialize"):
        WhenChain([]).otherwise(0).serialize()
    v = ColumnExpr("v")
    chains = [when(v > 1, "a"), when(v > 1).then("a"), when(v > 1, "a").when(v > 2, "b"),
              when(v > 1, "a").when(v > 2).then("b")]
    assert [type(chain) for chain in chains] == [WhenChain] * 4
    assert [type(chain.otherwise(0)) for chain in chains] == [CallExpr] * 4


def test_both_when_spellings_give_the_same_result():
    t = SeqFrame.from_dict({"k": [1, 2, 3], "v": [1, 2, 3]}).sort("k")
    rows = t.derive(
        a=lambda r: when(r.v > 2, "high").when(r.v > 1, "mid").otherwise("low"),
        b=lambda r: when(r.v > 2).then("high").when(r.v > 1).then("mid").otherwise("low"),
    ).to_dicts()
    assert [row["a"] for row in rows] == [row["b"] for row in rows] == ["low", "mid", "high"]
