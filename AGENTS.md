# AGENTS.md

Guidance for Claude Code (claude.ai/code) and other coding agents working in this repository.

## Build and development commands

```bash
# Build the Rust extension (required after Rust changes)
maturin develop

# Run all tests
pytest py-seqframe/tests/ -v

# Run a single test file
pytest py-seqframe/tests/test_derive.py -v

# Run a specific test by keyword
pytest py-seqframe/tests/test_derive.py -k test_derive_count -v

# Run the peak-memory harness (Linux; slow, so deselected by default)
pytest py-seqframe/tests/memory -m memory -v

# Execute the tutorial notebooks and check their expected output (CI runs this too)
pytest tutorials/ -v

# Regenerate the tutorials' Markdown pages after editing a notebook (CI checks them with --check)
python tutorials/render_markdown.py

# Regenerate the installed-API reference and the support matrix after changing a public name,
# a signature, a docstring's first paragraph, a stub or docs/reference/*.toml (test_api_reference.py checks them)
python tools/api_reference.py

# Check Rust code compiles
cargo check

# Check Rust formatting (CI runs this; `cargo fmt` applies it)
cargo fmt --check

# Run Rust tests (if any)
cargo test
```

## Architecture overview

SeqFrame is a sequence-oriented data processing library with a Rust core and Python bindings. It treats data as ordered sequences rather than unordered sets, which is what makes window functions, sequential grouping, and ordered searches possible.

### Technology stack

- Rust core: DataFusion 56.0 (SQL engine), Apache Arrow (columnar format), PyO3 0.29 (Python bindings)
- Python layer: thin wrapper with an expression DSL and mixin-based API organization
- Build system: Maturin compiles the Rust extension for Python
- Rust toolchain: follows DataFusion. A PR that upgrades DataFusion also sets our Rust toolchain to the channel in DataFusion's `rust-toolchain.toml` at that release's tag (1.99.1 for 56.0.0). DataFusion's CI builds that release with that compiler, and the toolchain then changes only in a PR made to change it. The pin is `rust-toolchain.toml` (#473), with `clippy` and `rustfmt`; rustup installs it on the first cargo call in the checkout. Every CI job that runs cargo installs it through `tools/install_rust_toolchain.sh`, which fails when cargo would run another compiler, and `release-platform.yml` builds the wheels with the channel named in the sdist's copy of the file. `test_rust_toolchain.py` checks both. The `datafusion` crate does not ship its `rust-toolchain.toml`, so no test can check that the pin is DataFusion's; the upgrade PR reads it from DataFusion's tag.

### Code organization

```
src/                           # Rust kernel
├── lib.rs                     # SeqFrameTable struct + single #[pymethods] block
├── engine.rs                  # DataFusion session/context management
├── ops/                       # Operation implementations (helper functions)
│   ├── basic.rs              # filter, select, search_first
│   ├── derive.rs             # derive, cum_sum
│   ├── window.rs             # shift, rolling, diff
│   ├── join.rs               # semi_join, anti_join
│   ├── asof_join.rs          # as-of joins
│   ├── set_ops.rs            # union, intersect, diff, distinct
│   ├── aggregation.rs        # native GROUP BY aggregation
│   ├── grouping.rs           # group_ordered / group_id helpers
│   ├── linear_scan.rs        # linear-scan fast path for ordered predicates
│   ├── pivot.rs              # pivoting
│   └── ...                   # io, mutation, pattern_match, sort, ...
├── transpiler/               # PyExpr → DataFusion Expr conversion
│   ├── mod.rs                # Main transpilation logic
│   ├── window_native.rs      # Native window expression builders
│   ├── resolve.rs            # Expression types from DataFusion's own coercion
│   ├── literal_policy.rs     # How a literal reads next to a typed value
│   ├── literals.rs           # Literal placement in comparisons, is_in and values
│   ├── exact.rs              # Exact casts and placement of literal values
│   └── floor_div.rs          # Python floor-division semantics
└── cursor.rs                 # Streaming cursor for large datasets

py-seqframe/seqframe/               # Python package
├── core.py                   # SeqFrame class (combines mixins)
├── expr/                     # Expression DSL
│   ├── proxy.py              # SchemaProxy for lambda capture
│   ├── base.py               # Expr base class
│   ├── accessors.py          # .s (string) and .dt (datetime) accessors
│   └── lookup_expr.py        # cross-table lookup expressions
├── grouping/                 # NestedTable for group_ordered()
│   └── proxies/              # DeriveGroupProxy (derive exprs) / FilterGroupProxy (group predicates)
├── linking.py                # LinkedTable for lazy prefix-aliased joins
├── partitioning.py           # PartitionedTable for partition()
├── io_ops.py                 # IOMixin
├── transforms.py             # TransformMixin
├── joins.py                  # JoinMixin
├── aggregation.py            # AggregationMixin
├── advanced_ops.py           # SetOpsMixin, AdvancedOpsMixin
├── mutation_mixin.py         # MutationMixin
└── lookup.py                 # LookupMixin (mixed into TransformMixin)
```

### Key design patterns

**PyO3 single #[pymethods] constraint**: Rust only allows one `#[pymethods]` block per struct. Most methods are defined in `lib.rs` as thin delegation stubs (1-3 lines) that call helper functions in `src/ops/`; constructors, IO/terminal methods, and a few basics remain inline (see ADR 0012). Don't assume the logic lives in `lib.rs`.

**GIL release around execution** (ADR 0016): any pymethod that executes or does I/O runs that work through `gil::detached`, which releases the GIL. Parse Python objects (`Bound<PyDict>` → `PyExpr`, dict values → `ScalarValue`) under the GIL first; the execution half of the op takes plain Rust values and returns `Result<_, SeqFrameError>`, never `PyResult`, because building or formatting a `PyErr` re-attaches the GIL. Plan-only transforms (`filter`, `select`, `sort`, `join`, ...) are synchronous and must not be wrapped in `block_on`. The cursor takes its stream mutex inside the detached section; never wait on that mutex while holding the GIL.

**Stack for deep expressions** (#335, `src/stack.rs`): an expression may be at most `MAX_EXPR_DEPTH` (1000) levels deep, and everything that recurses through one runs on a stack deep enough for it. The deserializers (`types::dict_to_py_expr`, the group dialect's `dict_to_group_node`) keep their own stack instead of recursing and refuse a deeper expression. An op that takes expressions parses them first, then runs the rest through `stack::planned`, and moves what it parsed into the guarded closure so it drops there; until then, parsed expressions that a later parse or check can abandon are held in `stack::Parsed` (or collected by `stack::parse_each`), which drops them on a guarded stack; so does every op on a table's plan, even one that takes no expression (`slice`, `rename`, `union`, a join, `count`'s clone, `explain_plan`'s ordering), since cloning, ordering, joining, printing and dropping a plan recurse through the expressions it holds. `stack::planned` switches to a larger stack when the thread has less left than the deepest expression deserialized so far needs (the deserializers record it); `gil::detached`, a table's drop and SeqFrame's lowering do the same, and the Tokio workers get `stack::WORKER_STACK`. A Rust test that builds a deep `PyExpr` without deserializing it calls `stack::saw_depth` first. A guarded closure must not run Python (from 3.14 CPython checks recursion against the thread's own stack), so it takes no `Bound`, returns `SeqFrameError` rather than `PyErr`, and an Arrow C stream from Python is read through `gil::detached_on_own_stack`. A new op that plans an expression or works on a table's plan follows the same split, or a deep expression crashes it on a small thread.

**Expression transpilation**: Python lambdas → SchemaProxy captures → serialized dict → Rust deserializes → DataFusion Expr. The `_capture_expr()` method in Python and `dict_to_py_expr()` in Rust handle this pipeline.

**Mixin composition**: The `SeqFrame` class combines multiple mixins (IOMixin, TransformMixin, JoinMixin, etc.) so operations are organized by category while users still see a single class.

**Lazy evaluation**: LinkedTable and NestedTable are deferred wrappers. Constructing one does no join or grouping work; the cost lands when something consumes them. What that consumption costs varies by operation, and the split does not follow the wrapper boundary: most relational transforms stay on the lazy DataFusion plan, while several documented paths collect mid-plan. Two that are easy to misjudge: keyed `distinct` on a linked table snapshots the joined plan (`set_ops.rs::snapshot_single_partition`), and `first().count()` on a linear-scan-eligible predicate outside pre-sorted Parquet runs `linear_scan_group_id`, which collects (eligibility is `can_linear_scan`: a supported expression tree that also contains `shift(1)` on a column; anything else raises and Python falls back to materializing). So do not infer from "the wrapper is lazy" that a given call is. ADR 0005 inventories the eager boundaries of the relational transforms it governs, and ADR 0010 records the partitioning ones; check both before estimating the cost of a pipeline rather than relying on this summary.

**No materialization rule**: Ordinary relational-transform APIs (filter, select, derive, sort, slice, join, group, link) that return `SeqFrame`, `NestedTable`, `LinkedTable`, or `PartitionedTable` must stay on the Rust/DataFusion query path. Do not call `to_pandas()`, `to_arrow()`, `from_arrow()`, `from_pandas()`, or `_from_rows()` inside table-returning query APIs. Internal materialization is only allowed in explicit export or construction APIs such as `to_pandas()`, `to_arrow()`, `to_dicts()`, `collect()`, `from_arrow()`, and `from_pandas()`. There are two documented exceptions. First, physical-position ops (`rvs`, `step`, keyed `distinct`) snapshot the table into a single in-order partition (collect, then read the batches back as one stream) before assigning row positions, because an unordered or partitioned window over a lazy multi-partition plan does not preserve input order; the snapshot is required for correctness, not a shortcut (see `set_ops.rs::snapshot_single_partition`). Second, `fold()` runs a user-supplied Python callback `fn(state, row)` per row to thread sequential state; arbitrary Python cannot be expressed as a DataFusion plan, so the row-wise Python path (`to_arrow()` → Python rows → accumulate → `from_arrow()` of the same Arrow table plus the new column) is inherent to the operation, not a shortcut. Its docstring flags it as a non-lazy slow path; the archived pre-v0.5 API reference (`docs/archive/pre-v0.5-api.md`) and ADR 0005 compare it to Polars `cumulative_eval`. These are the two correctness exceptions; ADR 0005 inventories the eager boundaries within its scope, including implementation-status ones such as non-Parquet `assume_sorted`, `asof_join`, `pivot`, the mutations by position (`insert`, `modify`, `delete(pos)`), `search_pattern`, and the general `linear_scan` path. That inventory is not exhaustive over every table-returning API, and ADR 0005 says so itself: partitioning's eager behavior is recorded in ADR 0010 instead, where discovering the partition keys executes `to_arrow()` and `PartitionedTable.map()` returns a non-lazy `_PrecomputedPartitionedTable` (`partitioning.py`).

### Expression system

The expression DSL allows Pythonic lambdas that get serialized and executed in Rust:

```python
# Lambda captured by SchemaProxy
t.filter(lambda r: r.age > 18)

# Becomes serialized dict
{"type": "BinOp", "op": ">", "left": {"type": "Column", "name": "age"}, "right": {"type": "Literal", "value": 18}}

# Transpiled to DataFusion in Rust
col("age").gt(lit(18))
```

Sequence window functions default to table order and require a prior `.sort()`, or `.assume_sorted()` for data that is already physically sorted. Ranking functions and windows with an explicit `.over(order_by=...)` carry their own order and need no prior sort. The declared order is owned by the Rust kernel (`sort_specs`); Python's `_sort_keys` reads it over FFI.

The declared order is also the order rows come back in (#311). DataFusion keeps a sort's order only up to the next operator it chooses to repartition, so code that reads a table's rows in table order (a terminal, a writer, a positional operation, an internal collect that counts positions) executes `SeqFrameTable::ordered_df()`, which requires `sort_specs` at the plan's root, not `require_df()`. Because that root sort reorders rows by whatever `sort_specs` claims, an op may keep a spec only while the column's values are unchanged.

## Testing

Tests are in `py-seqframe/tests/`. Key test files:
- `test_core_api.py`, `test_derive.py`, `test_expr.py` - Basic operations and the expression DSL
- `test_window_over.py`, `test_window_partition_by.py`, `test_ranking.py` - Window functions
- `test_linking_*.py` - Lazy prefix-aliased join (link) tests
- `test_group_ordered.py`, `test_group_sorted.py` - Sequential grouping
- `test_set_ops.py` - Union, intersect, diff
- `test_no_materialization_rule.py` - Guards the no-materialization rule described above
- `boundary_kernel/` - The independent suite of the ordered boundary kernel, run on test doubles until #557 connects the kernel (`docs/ORDERED_BOUNDARY_SUITE.md`; its Rust half is `src/ordered_boundary_suite.rs`)

Agents: don't let the full suite outlast your harness's idle limit. Run serially, it took 73–75 minutes on four CPUs in #436's measurement, before #472 optimized the dependencies (which cut CI's parallel run to 5–8 minutes; the local serial time was not remeasured), and an unattended harness can kill an agent that writes nothing for 30 minutes, which is how #369's fix attempts died at 89%. In Claude Code (seen on CLI 2.1.319), a foreground `Bash` call that reaches its timeout (10 minutes at most) moves to the background and is stopped 10 minutes later, and ending your turn or waiting on `Monitor` while a background task runs writes nothing to the output stream. So run the tests your change affects and leave the rest to CI, which runs the whole suite on every PR. When you do need the full suite, use one of these and don't end your turn until it finishes:

- `pytest py-seqframe/tests/ -n 4 --dist worksteal`, 27–33 minutes on four CPUs in #436's measurement; give `-n` the number of CPUs you have. `pytest-xdist` is in the `dev` group.
- Start the suite with `run_in_background`, writing to a log and creating a done file when it exits, then wait in repeated foreground calls that each end before their timeout, such as `timeout 540 bash -c 'until [ -e "$DONE" ]; do sleep 5; done'` with a `Bash` timeout of 600000. A foreground call reports progress every 30 seconds, which keeps the stream active.

Linux and macOS are the supported platforms; Windows users run the Linux build in WSL2. `ci.yml` is Linux only. macOS has a workflow of its own, `.github/workflows/macos.yml`, which runs on version tags and by hand (`gh workflow run macos.yml --ref BRANCH`), never on a pull request or a push to `main`: the owner decided so on 2026-12-26, because runs in which GitHub had no macOS runner to give failed the required gate (`docs/CI_CHANGE_AWARE.md`, "macOS runs outside the gate"). So a green pull request says nothing about macOS. Run the workflow by hand on a change to macOS-only code, file semantics or anything that depends on the CPU count, and on `main` before tagging a release: nothing waits for a tag's own run, and `release.yml` tests the macOS wheel but not clippy, the Rust tests or the skips. Its `macos` job (Apple Silicon) runs the full Python suite on 3.13 and 3.14, and clippy and the Rust tests in the 3.13 entry only, like the Linux job (#329); its `linux` job runs the same suite on the same commit. Its `platform-skips` job then compares the two runs' JUnit reports (`tools/check_platform_skips.py`): a test may skip on macOS only when it also skipped on Linux with the same reason, or when its skip reason names Linux, as the tests of `/proc`, POSIX ACLs, the `LD_PRELOAD` shim and mount namespaces do. A Linux skip for another reason does not count (the macOS ACL tests skip on Linux with `macOS ACLs`), and a reason naming macOS never passes on macOS. So a test that can only run on Linux says so in its reason, and a macOS failure is fixed rather than skipped. A Rust test that recurses through a deep expression, like the two `lowering_coerces_each_node_once` tests, runs its body as an operation plans one, through `stack::guarded` (`as_planned` in `src/transpiler/mod.rs`); called directly, the recursion needed more than the 2 MiB a debug test thread gets on arm64 macOS. Code under `cfg(target_os = "macos")`, such as the ACL handling in `src/ops/io.rs`, compiles only there, so a `cargo clippy` on Linux does not check it.

CI runs the Python suite in pytest-xdist workers, one per CPU with work stealing (`-n 4` on Linux, `-n 3` on macOS in `macos.yml`), since #472 verified that policy on GitHub's runners on both Python versions; the memory harness and the tutorials stay serial (`docs/CI_PARALLEL_TESTS.md`). Because the suite runs in parallel in CI and locally, a test must not share a file, a fixed path or other process-wide state with another test (use `tmp_path`), and its parametrize IDs must be the same in every process: xdist refuses to run when its workers collect different node IDs, which an ID built from an object's default `repr` (it holds an address) breaks. `docs/CI_PARALLEL_TESTS.md` records the measurements, local and on the runners, and what they do not show.

Every test has a 600 s limit (#456), set in `pyproject.toml` with pytest's own faulthandler plugin (`faulthandler_timeout`, `faulthandler_exit_on_timeout`). Past it, every thread's Python stack is dumped to stderr and the test's process ends. Under xdist, as CI runs the suite, xdist then fails the test as `worker 'gwN' crashed while running '<node ID>'`, starts a new worker and goes on, so the step fails with the stacks in its log, the JUnit report is uploaded, and `platform-skips`, which runs unless the run was cancelled, still compares the skips. Run serially (the release suite, the tutorials, the memory harness, a local run without `-n`), the run ends at that test with its stacks and writes no JUnit report. The slowest test took 38 s in a local eight-worker run at `6e40d3f` (`test_expression_depth.py`'s staged draws), and the memory harness 33 s in all, so the limit leaves a slow runner room while a hang costs ten minutes. A test that needs longer is split, as #437 split the deep-expression tests; the limit is global, with no per-test marker. pytest's `--pdb` and `breakpoint()` cancel it; under another debugger, such as `ipdb.set_trace()`, pass `-o faulthandler_timeout=0`. pytest-timeout was not used: its `signal` method cannot interrupt a main thread blocked in Rust with the GIL released (ADR 0016), and its `thread` method writes the stacks through the worker's terminal, which xdist drops, so it names the test but loses the stacks. Both need the GIL, while faulthandler's watchdog is a C thread that does not.

Every job in `ci.yml` and `macos.yml`, and `release-platform.yml`'s `test` job, has a `timeout-minutes`, which caps a hang the per-test limit misses (one outside a test, such as in collection) far below GitHub's 6 hours: 90 min for `build-and-test` and `macos.yml`'s two suite jobs, whose cold-cache run took 48 min in all (`docs/CI_TEST_PROFILE.md`, "Adopted in #472"); 60 for `memory-harness`, which builds no Rust tests; 120 for the release suite, which runs serially (the local eight-worker run above summed to 43 min of test time); and 10 for the jobs that only read reports. `test_ci_timeouts.py` checks that each job has one and that the per-test limit is at most a quarter of each suite job's, so a hung test ends before its job does. A job that raises its limit, or a suite that grows past it, updates this paragraph.

A test whose node ID is longer than 4096 characters fails to collect (`py-seqframe/tests/node_ids.py`). pytest builds a parametrized test's ID from its values in full and `-v` prints it on one line; #447's 10 MB `bytes` value made a 10-million-character line that stopped the GitHub Actions runner: no log was kept, no `if: always()` step ran, and the job ran until GitHub's 6-hour limit. Give such a parametrization `ids=`.

`tools/pytest_shard.py` (#441) splits the suite into shards by recorded duration: `PYTHONPATH=tools pytest py-seqframe/tests/ -p pytest_shard --shards N --shard-index I --shard-durations REPORT.xml --shard-run-id RUN --shard-manifest shard-I.json --junitxml=shard-I.xml`, then `python tools/pytest_shard.py merge --shards N --run-id RUN shard-*.json`, which fails unless every shard ran in this attempt, passed and together they ran each collected test exactly once. RUN is one value for all shards of an attempt and a new one for every attempt, so that a manifest left by an earlier run cannot stand in for a shard. Every shard computes the same plan from the collection, so a test's node ID must be the same in every shard, as it must under xdist. Modules stay whole on one shard by default. A module whose tests share an expensive per-process cache costs more the more workers its tests are spread over (`docs/CI_SHARDING.md`). CI does not shard yet; that page has the local measurements and what adopting it still needs.

`ci.yml` cancels a pull request's superseded runs (#438): a new push to a pull request cancels that pull request's run in progress, while a re-run, like a push to `main`, is a concurrency group of its own keyed by its run ID, so it neither cancels nor is cancelled or replaced, and no `release.yml` run is either. The group is keyed by the pull request's number, not its head branch, and `test_ci_concurrency.py` checks the policy; `docs/CI_CONCURRENCY.md` gives the reasons and what is still unverified on GitHub. A new trigger in `ci.yml` needs a case there.

`ci.yml`'s `ci-gate` job (#442) needs every other job, runs with `if: always()`, and passes only when each of them succeeded: a failed, cancelled, skipped or missing job fails it (`tools/ci_gate.py`), so it is the one check `main` requires: since 2026-12-17 a ruleset (`main: require ci-gate`) requires it alone, as reported by GitHub Actions, with no bypass and without requiring the branch to be up to date with `main`. A pull request merges only once it passes, and a direct push to `main` is refused unless its commit already has a passing `ci-gate`. A new job in `ci.yml` goes into the gate's `needs` and its `--expect` list, except `ci-report`, which needs the gate and so can never affect it, and no job or step uses `continue-on-error`, which would hide a failure from it; `test_ci_gate.py` checks both. No job is skipped on any change: every job is a gate the owner approved, and `docs/CI_CHANGE_AWARE.md` has the evidence against a skip policy and the design one would follow. `tools/ci_changes.py` holds that design's path rules, which list the documentation no check reads, so a test that starts reading such a file (a page under `docs/`, `CHANGELOG.md`, ...) moves it out of that list in the same PR.

Each CI job that runs Python builds the extension once, in the debug profile (#435), whose dependencies `Cargo.toml` compiles at `opt-level = 2` without debug info while `seqframe_core` stays unoptimized (#472; a cold build takes 10–15 minutes, and most of the suite's time is in those dependencies): `uv sync --locked --group dev --no-install-project` installs the locked dependencies without the project, `uv run --no-sync maturin develop --locked` builds the extension, and every later `uv run` passes `--no-sync`. Installing the project, through a `uv sync` without `--no-install-project` or a `uv run` without `--no-sync`, would build the extension again in the release profile (fat LTO, one codegen unit) only for `maturin develop` to replace it. The Linux jobs run `tools/check_extension_build.py` after the build and after their last test step, to check that Python imports the checkout's package and that its extension is still the debug build cargo left in `target/debug`. `test_ci_extension_build.py` checks the workflow's commands, so a new step in `ci.yml` follows the same rules.

`ci.yml`'s `ci-report` job (#445) runs after `ci-gate` unless the run was cancelled, with a read-only token and no secret: `tools/ci_report.py` summarises the run (wall time, critical path, queue, runner minutes, cargo cache, step and suite times, failures, test inventory) into the `ci-run-summary` artifact, compares it with the earlier runs of its cohort read back from their artifacts, and writes the trend and any regression it flags to the job summary. It never fails on a regression, and a fork's summaries are never read as history. A change to `ci.yml`'s job names or matrix (a job added, removed or renamed) starts a new cohort, while an added or renamed step keeps it and is compared once 5 of the cohort's latest 10 earlier runs hold it; `docs/CI_REPORTING.md` has the cohorts, the advisory rule, the API budget and the refresh policy. `test_ci_report.py` checks the tool and the job.

`ci.yml`'s cargo cache keys each entry by the runner image, the Python version where a job builds pyo3 for more than one (#401), `rust-toolchain.toml` (the compiler, #473) and `Cargo.toml` with `Cargo.lock` (the manifest holds the profiles, #472). Its restore key keeps the toolchain's hash, so a new pin starts cold instead of restoring artifacts no build of the new compiler can reuse. `test_ci_rust_cache.py` checks those keys and that no workflow lets a fork save into `main`'s cache scope. #439 compared it locally with `Swatinem/rust-cache` and left it unchanged until a candidate is measured on GitHub's runners. `docs/CI_RUST_CACHE.md` has the measurements and the GitHub run still needed.

`.github/workflows/release.yml` (#328) builds the sdist, builds every wheel from it (the Linux ones in a `manylinux_2_28` container), installs each wheel into a clean virtual environment on its own platform, and runs `tools/quickstart_smoke.py` and the suite there, on Python 3.13, 3.14 and 3.15; a version tag then publishes to TestPyPI and PyPI through Trusted Publishing. It builds one `abi3-py313` wheel per platform (#476), which installs on 3.13 and every later CPython; a new Python version needs a test-matrix entry, not a new wheel. Each platform is a pipeline of its own (#443): `release.yml` calls `.github/workflows/release-platform.yml` once per platform, which builds that platform's wheel and then tests it, so a platform's tests wait for its own wheel only; the publish jobs, and the only OIDC permission, stay in `release.yml` and wait for every call. A step changed in the build or test half goes into `release-platform.yml`, which does not inherit `release.yml`'s `env`. Neither file uses a cache, so a published wheel is built from a clean tree; `docs/CI_RELEASE.md` records why the manylinux builds stay uncached, and `test_release_workflow.py` checks the job graph. It also runs, without publishing, on a manual run, building and testing exactly what a tag would publish, and on a PR that changes the packaging files it lists, where it leaves macOS out. So a PR that changes how the macOS wheel is built also gets a manual run on its branch (`gh workflow run release.yml --ref BRANCH`). No job in either file uses `continue-on-error`. The Quickstart runs after installing exactly the README's Installation line (`quickstart_smoke.py --requirement`), and the suite after adding pytest and the notebook stack. A publish job re-run uploads only the files the index lacks (`tools/pending_uploads.py`). The suite reads the package's sources by path and pytest puts `py-seqframe/` on `sys.path`, so the job replaces the checkout's `py-seqframe/seqframe` with a link to the installed package. The sdist's contents come from `Cargo.toml`'s `include` plus the Python package, and the workflow fails on any other file. `pyproject.toml` and `Cargo.toml` state the same version, which `test_packaging.py` checks.

The default partition count is the CPU count, so a result that depends on it passes on a small machine and fails on a large one (#148). `conftest.py` and `layouts.py` pin it (#274): `engine_layout` runs a test at partition counts 1, 2 and twice the CPU count, crossed with batch sizes 1, 7 and the default; `engine_config` pins one layout; `data_layout` reads a test's rows back as one or many batches, Parquet files, row groups and CSV files. They go through `seqframe._testing.pinned_engine`, a test-only override that benchmarks also use (`bench_core.py --target-partitions`). A table keeps the layout in effect when its reader or constructor ran, so build tables inside the test. `memory/` holds the peak-memory harness for contract row R3: each run is a subprocess, and the tests carry the `memory` marker.

`tutorials/` holds the Jupyter tutorials, the same 28 cases in `en/` and `cn/` (#308). They teach the API on `main` and follow it through the v0.5 migration, and CI executes every notebook. A PR that breaks one, for example by removing an API it uses, updates both languages in the same PR. Code cells are committed without outputs; the expected output after each cell is hand-written Markdown, a block quote headed `> **Expected output**` (`> **预期输出**`) holding a ```` ```text ```` fence, in the Markdown cell right after it. `pytest tutorials/` executes each notebook once, each in a temporary directory of its own because the notebooks write their data files into the working directory, and fails when a code cell prints anything other than its block, or prints anything at all without one (#319; `tutorials/conftest.py`, rules in `tutorials/notebook_check.py`). It compares stdout and stderr as Jupyter displays them, joining the chunks the kernel splits a stream into, plus the `text/plain` of displayed values; trailing spaces and blank lines at the start or end do not count. A line that legitimately varies between runs, such as case 12's cursor batch sizes, is marked by an HTML comment in the block's Markdown cell naming the line's start, `<!-- varies: first 3 batch sizes: -->`; that line then matches any printed line with the same start, and a marker that names no line of its block fails. Only a comment on a line of its own, outside the block quote and any fence, is a marker; the same text in the fenced output or in a code span is content. Fences are read by their delimiters as CommonMark reads them, so an output line such as ```` ```example ```` stays part of the block. Every code cell with source must run and none may raise: `tutorials/notebook_run.py` sets nbclient's `force_raise_errors` and rejects a cell it skipped, so neither a `skip-execution` nor a `raises-exception` tag excuses a cell. Mark such lines in both languages; `tutorials/test_notebook_check.py` checks the two agree. So a PR that changes what a cell prints updates its block in both languages. The check replaces `pytest --nbmake`, and nbmake is no longer a dependency: running both would execute every notebook twice. `tutorials/markdown/` renders each notebook as a Markdown page; it is generated by `tutorials/render_markdown.py`, so edit the notebook and rerun the script rather than editing a page.

`docs/reference/` (#327) describes the installed package: `api.md` and `support.md` are generated by `tools/api_reference.py` (never edit them by hand), `limitations.md` is written by hand. The reference reads names, signatures and descriptions from the package, the v0.5 action of each name from `docs/proposals/v0.5/review/inventory.md`, and everything else from `docs/reference/api.toml`: a new public class goes in a `[[namespace]]`, a name the expression catch-all accepts in `[[dynamic]]`, a removed name in `[[removed]]` and a stub that disagrees with the runtime on purpose in `[[stub_mismatch]]` (otherwise fix the stub). The stub of the native extension, `seqframe_core.pyi`, may not disagree at all: a PR that adds, removes or changes a `#[pymethods]` signature updates it, and `test_stub_parity.py` compares the two (#146). `test_api_reference.py` fails on any drift, so a removal PR updates the reference, the stubs, the examples, the lifecycle and the CHANGELOG together. A limitation added to `limitations.md` has every field of the others; a silent wrong result, lost order, data loss or crash in an advertised workflow is a release blocker under #321, not a limitation to document.

## Non-code artifacts

During the v0.5 transition, follow contract §1.4 (`docs/proposals/v0.5/contract/overview.md`): implementation PRs record behavior changes in `CHANGELOG.md` (Unreleased), affected docstrings and shipped `.pyi` stubs. Keep the API entry pages accurate about implementation status; do not update the frozen pre-v0.5 archives. M28 rewrites both entry pages after M1–M27.

Issues, PR descriptions, specs, plans, reviews, and every other non-code artifact give readers the
context and judgment the diff cannot, not a narrated diff or filler, and are published in full on
GitHub. The full rules:

@docs/non-code-rules.md

## PR rules

- Do not merge a PR unless I explicitly ask you to.
- When reviewing a PR, post everything (findings, spec and standards checks, assessment, observations, verification, summary) as one comment on the PR.
- When I ask you to merge a PR, squash-merge by default unless I ask for something else.
- After a PR is merged, clean up local branches and worktrees, fast-forward main, then update and close related issues.

## Git conventions

Never include AI attribution in commit messages, PR titles, or PR descriptions, in any form. That means no

- `Co-Authored-By: ...`
- `Generated with ...` footers
- sign-offs or footers naming an LLM or AI agent (OpenAI, GPT, Claude, Anthropic, and the like)

When squash-merging, write a clean commit message that describes only the change itself.
