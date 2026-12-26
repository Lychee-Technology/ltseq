"""Architecture guard for table-returning query APIs."""

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]

FILES_TO_CHECK = {
    "py-seqframe/seqframe/advanced_ops.py": {
        "AdvancedOpsMixin": {"search_first", "pivot"},
        "SetOpsMixin": {"union", "intersect", "except_", "xunion", "rvs", "step"},
    },
    "py-seqframe/seqframe/joins.py": {
        "JoinMixin": {"_execute_join", "join", "_join_with_sort_validation", "asof_join", "semi_join", "anti_join"},
    },
    "py-seqframe/seqframe/mutation_mixin.py": {
        "MutationMixin": {"insert", "delete", "update", "modify"},
    },
    "py-seqframe/seqframe/partitioning.py": {
        "SQLPartitionedTable": {"__getitem__", "map"},
        "PartitionedTable": {"map"},
    },
    "py-seqframe/seqframe/grouping/nested_table.py": {
        "NestedTable": {"first", "last", "flatten", "filter", "derive"},
    },
    "py-seqframe/seqframe/transforms.py": {
        "TransformMixin": {"filter", "select", "derive", "rename", "sort", "distinct", "slice"},
    },
    "py-seqframe/seqframe/aggregation.py": {
        "GroupBy": {"agg"},
        "AggregationMixin": {"cum_sum", "group_ordered", "group_sorted", "agg"},
    },
    "py-seqframe/seqframe/linking.py": {
        "LinkedTable": {"_ensure_join_plan", "to_ltseq", "filter", "select", "derive", "sort", "slice", "distinct", "link"},
    },
}

FORBIDDEN_INSTANCE_CALLS = {"to_pandas", "to_arrow", "_from_rows"}
FORBIDDEN_SEQFRAME_CLASS_CALLS = {"from_arrow", "from_pandas", "_from_rows"}


class ForbiddenMaterializationVisitor(ast.NodeVisitor):
    def __init__(self) -> None:
        self.matches: list[tuple[int, str]] = []

    def visit_Call(self, node: ast.Call) -> None:
        target = node.func

        if isinstance(target, ast.Attribute):
            if target.attr in FORBIDDEN_INSTANCE_CALLS:
                self.matches.append((node.lineno, f".{target.attr}()"))
            elif (
                isinstance(target.value, ast.Name)
                and target.value.id == "SeqFrame"
                and target.attr in FORBIDDEN_SEQFRAME_CLASS_CALLS
            ):
                self.matches.append((node.lineno, f"SeqFrame.{target.attr}()"))

        self.generic_visit(node)


def _function_node(module: ast.Module, class_name: str, function_name: str) -> ast.FunctionDef:
    for node in module.body:
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for inner in node.body:
                if isinstance(inner, ast.FunctionDef) and inner.name == function_name:
                    return inner
    raise AssertionError(f"Could not find {class_name}.{function_name}")


def test_table_returning_query_apis_do_not_materialize() -> None:
    violations: list[str] = []

    for rel_path, classes in FILES_TO_CHECK.items():
        source_path = REPO_ROOT / rel_path
        module = ast.parse(source_path.read_text())

        for class_name, function_names in classes.items():
            for function_name in sorted(function_names):
                fn = _function_node(module, class_name, function_name)
                visitor = ForbiddenMaterializationVisitor()
                visitor.visit(fn)

                for lineno, call in visitor.matches:
                    violations.append(
                        f"{rel_path}:{lineno} {class_name}.{function_name} uses forbidden materialization via {call}"
                    )

    assert not violations, "\n".join(violations)


# =============================================================================
# Rust-side guard (issue #91): table-returning ops must not round-trip through
# "collect → MemTable → session.sql() → collect".
#
# Function-level allowlist per the issue's matrix. Modules still on the SQL
# path are strict-xfail: when a migration PR lands, its xpass forces the
# marker's removal, turning the guard into the module's acceptance lock.
# =============================================================================

import re

import pytest

# Tokens that indicate a SQL round-trip / temp-table materialization.
RUST_ROUNDTRIP_TOKENS = (
    "session.sql",
    ".sql(&",
    "execute_sql_query(",
    "MemTable::try_new",
    "register_table(",
)

# Matches only column-0 `fn` declarations. Assumption (holds for all scanned
# ops modules): helpers are top-level fns, not methods in `impl` blocks.
# Anything between two top-level fns — including an indented `impl` block —
# is attributed to the PRECEDING fn's segment, so its tokens are still
# scanned (just reported under that fn's name); text before the first fn is
# scanned as "<module-prelude>". A token can therefore never hide entirely,
# but if an impl block ever follows an allowlisted fn, move it or split the
# allowlist entry.
_RUST_FN_RE = re.compile(r"^(?:pub(?:\(crate\))? )?(?:async )?fn (\w+)", re.M)


def _rust_functions(source: str) -> list[tuple[str, str]]:
    """Split a Rust source file into (name, segment) chunks covering the file."""
    matches = list(_RUST_FN_RE.finditer(source))
    out = []
    if matches and matches[0].start() > 0:
        out.append(("<module-prelude>", source[: matches[0].start()]))
    elif not matches:
        out.append(("<module-prelude>", source))
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(source)
        out.append((m.group(1), source[m.start():end]))
    return out


_RUST_LINE_COMMENT_RE = re.compile(r"//[^\n]*")

# A column-0 `#[cfg(test)]` module, through the `}` that rustfmt puts at
# column 0 to close it. Test fixtures may build MemTables; the rule governs
# the ops. Left in, the module would be scanned as part of the fn before it,
# and only that fn's allowlist entry would keep it from failing. Code after
# the module is still scanned.
_RUST_TEST_MOD_RE = re.compile(r"^#\[cfg\(test\)\]\nmod \w+ \{\n.*?^\}", re.M | re.S)


def _rust_violations(source: str, allowed_fns: set) -> list[str]:
    # Strip line comments so documentation may mention the forbidden tokens.
    source = _RUST_LINE_COMMENT_RE.sub("", source)
    source = _RUST_TEST_MOD_RE.sub("", source)
    violations = []
    for fn_name, body in _rust_functions(source):
        if fn_name in allowed_fns:
            continue
        for token in RUST_ROUNDTRIP_TOKENS:
            if token in body:
                violations.append(f"fn {fn_name} uses {token}")
    return violations


def test_rust_guard_skips_test_modules_only() -> None:
    source = (
        "fn parse() { session.sql(&q) }\n"
        "fn helper() {}\n"
        "#[cfg(test)]\n"
        "mod tests {\n"
        "    fn fixture() { MemTable::try_new(s, b) }\n"
        "}\n"
        "fn after_tests() { register_table(t) }\n"
    )
    assert _rust_violations(source, {"parse"}) == ["fn after_tests uses register_table("]


RUST_GUARD_PARAMS = [
    # (file, allowlisted fns, xfail reason or None)
    pytest.param(
        "src/ops/aggregation.rs",
        set(),
        id="aggregation",
    ),
    pytest.param(
        "src/ops/window.rs",
        set(),
        id="window",
    ),
    pytest.param(
        "src/ops/grouping.rs",
        set(),
        id="grouping",
    ),
    pytest.param(
        "src/ops/group_window.rs",
        set(),
        id="group_window",
    ),
    pytest.param(
        "src/ops/set_ops.rs",
        set(),
        id="set_ops",
    ),
    pytest.param(
        "src/ops/common.rs",
        set(),
        id="common",
    ),
    pytest.param(
        "src/ops/pivot.rs",
        set(),
        id="pivot",
    ),
]


@pytest.mark.parametrize("rel_path,allowed_fns", RUST_GUARD_PARAMS)
def test_rust_table_ops_do_not_sql_roundtrip(rel_path: str, allowed_fns: set) -> None:
    violations = _rust_violations((REPO_ROOT / rel_path).read_text(), allowed_fns)
    assert not violations, "\n".join(f"{rel_path}: {v}" for v in violations)


# =============================================================================
# pivot (#155): the distinct pivot values name the output columns, so finding
# them executes at the call, as ADR 0005 records. The aggregate does not: the
# result is its plan, executed by whatever reads it. Before #155 pivot also
# collected the aggregate into a MemTable, which neither guard above caught.
# =============================================================================

# Tokens of an execution, or of a table built from collected batches.
RUST_EXECUTION_TOKENS = (
    "block_on(",
    ".collect().await",
    "from_batches(",
    "from_collected(",
    "read_collected(",
    "read_batch(",
    "MemTable",
)


def _executing_fns(source: str) -> set[str]:
    source = _RUST_LINE_COMMENT_RE.sub("", source)
    source = _RUST_TEST_MOD_RE.sub("", source)
    return {
        fn_name
        for fn_name, body in _rust_functions(source)
        if any(token in body for token in RUST_EXECUTION_TOKENS)
    }


def test_executing_fns_finds_executions_and_tables_of_batches() -> None:
    source = (
        "fn lazy() { df.aggregate(g, a) }\n"
        "fn eager() { RUNTIME.block_on(df.collect()) }\n"
        "fn rebuilt() { SeqFrameTable::from_batches(s, b, schema, specs) }\n"
        "// fn commented() { block_on(x) }\n"
    )
    assert _executing_fns(source) == {"eager", "rebuilt"}


def test_pivot_executes_only_to_discover_its_columns() -> None:
    source = (REPO_ROOT / "src/ops/pivot.rs").read_text()
    assert _executing_fns(source) == {"discover_pivot_columns"}


def test_pivot_result_is_the_aggregate_plan() -> None:
    import pyarrow as pa

    from seqframe import SeqFrame

    t = SeqFrame.from_arrow(
        pa.table({"k": [1, 1, 2], "c": ["a", "b", "a"], "v": [1.0, 2.0, 3.0]})
    )
    logical, physical = t.pivot(index="k", columns="c", values="v")._inner.explain_plan()
    # The aggregate is in the result's plan, over the source's scan, rather
    # than run at the call and its rows read back from memory.
    assert "Aggregate:" in logical, logical
    assert "AggregateExec" in physical, physical
