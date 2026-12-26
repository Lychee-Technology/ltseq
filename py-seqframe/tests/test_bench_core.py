"""bench_core measures what each benchmark names (issue #151).

Pinned down here:

- The timed region must execute the result. SeqFrame transforms are lazy, so an
  unexecuted result times plan construction only (search_first used to), and
  ``len()`` lets DataFusion drop derived columns and sorts.
- Operator benchmarks must not read their source file inside the timed
  region; only the read and end-to-end benchmarks may.
- Order-dependent operators get inputs whose order DataFusion can see, so
  their timed plans do not sort the input again.
- Saved results name the engine layout they ran at, and the layout flags
  pin the whole run (#274).
"""

from __future__ import annotations

import importlib.util
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa
import pytest

from seqframe import SeqFrame
from seqframe._testing import current_engine_config, pinned_engine


def load_bench_core():
    repo_root = Path(__file__).resolve().parents[2]
    path = repo_root / "benchmarks" / "bench_core.py"
    spec = importlib.util.spec_from_file_location("seqframe_bench_core", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


bench_core = load_bench_core()


def small_table() -> SeqFrame:
    return SeqFrame.from_arrow(pa.table({"id": list(range(100))}))


# A column or sort key that fails only when it is evaluated: len() would
# return 100 for both without raising.
UNEVALUATED_BY_LEN = {
    "derived column": lambda t: t.derive(boom=lambda r: r.id / 0),
    "sort key": lambda t: t.sort(lambda r: r.id / 0),
}


@pytest.mark.parametrize("build", UNEVALUATED_BY_LEN.values(), ids=UNEVALUATED_BY_LEN)
def test_timed_region_executes_the_whole_result(tmp_path, build):
    bench = bench_core.Benchmarks(str(tmp_path))
    t = small_table()

    # collect() raises the ValueError every terminal gives a failed execution (#152).
    with pytest.raises(ValueError, match="Divide by zero"):
        bench.run_benchmark(
            "boom", 100, lambda: build(t), group=bench_core.OPERATOR, warmup=0
        )


def test_lazy_wrappers_are_rejected_instead_of_timed_as_no_ops(tmp_path):
    bench = bench_core.Benchmarks(str(tmp_path))
    t = small_table().sort("id")

    with pytest.raises(TypeError, match="NestedTable"):
        bench.run_benchmark(
            "nested",
            100,
            lambda: t.group_ordered(lambda r: r.id),
            group=bench_core.OPERATOR,
            warmup=0,
        )


@pytest.mark.parametrize("value", [None, 7])
def test_terminal_results_need_no_execution(tmp_path, value):
    bench = bench_core.Benchmarks(str(tmp_path))

    result = bench.run_benchmark(
        "terminal", 1, lambda: value, group=bench_core.IO, warmup=0, iterations=1
    )

    assert result.group == bench_core.IO


def reads_its_source(name: str, group: str) -> bool:
    return group == bench_core.END_TO_END or name.startswith("read_")


@dataclass
class SuiteRun:
    results: list
    # Benchmark name -> types its op returned, and the physical plan of the
    # last SeqFrame it returned.
    returned: dict[str, set[type]] = field(default_factory=dict)
    plans: dict[str, str] = field(default_factory=dict)


@pytest.fixture
def suite_run(tmp_path, monkeypatch) -> SuiteRun:
    """Run the whole suite at tiny sizes, corrupting every CSV in the temp
    dir while a benchmark that should not read it is being timed, and record
    what each benchmark's op returned."""
    run = SuiteRun(results=[])
    current: list[str] = []

    original_consume = bench_core.consume

    def recording_consume(result):
        name = current[-1]
        run.returned.setdefault(name, set()).add(type(result))
        if isinstance(result, SeqFrame):
            run.plans[name] = result.explain_plan()[1]
        original_consume(result)

    original_run = bench_core.Benchmarks.run_benchmark

    def guarded_run(self, name, rows, op, *, group, **kwargs):
        current.append(name)
        csvs = {} if reads_its_source(name, group) else {
            p: p.read_bytes() for p in Path(self.temp_dir).glob("*.csv")
        }
        for p in csvs:
            p.write_text("not,the\nbenchmark,input,at,all\n")
        try:
            return original_run(self, name, rows, op, group=group, **kwargs)
        except RuntimeError as e:
            if csvs and "Csv error" in str(e):
                pytest.fail(f"{name} parsed its source CSV inside the timed region: {e}")
            raise
        finally:
            for p, content in csvs.items():
                p.write_bytes(content)

    monkeypatch.setattr(bench_core, "consume", recording_consume)
    monkeypatch.setattr(bench_core.Benchmarks, "run_benchmark", guarded_run)

    bench = bench_core.Benchmarks(str(tmp_path))
    bench_core.run_suite(bench, small=20, medium=40, large=60)
    run.results = bench.results
    return run


def test_only_reads_and_end_to_end_benchmarks_touch_the_csv(suite_run):
    # Reaching this point means no other benchmark parsed a corrupted CSV.
    timed_without_source = [
        r for r in suite_run.results if not reads_its_source(r.name, r.group)
    ]

    assert {r.name for r in timed_without_source} >= {
        "filter_60",
        "chain_60",
        "sort_60",
        "search_first_40",
        "write_parquet_40",
    }


def test_every_benchmark_hands_its_result_to_the_harness(suite_run):
    for r in suite_run.results:
        expected = type(None) if r.name.startswith("write_parquet") else SeqFrame
        assert suite_run.returned[r.name] == {expected}, r.name


def test_order_dependent_operators_do_not_sort_their_input(suite_run):
    # Their input is sorted before timing; a sort on the declared key inside
    # the timed plan would time that sort again.
    declared_key = {"window_lag": "id", "window_cumsum": "id", "group_ordered": "category"}
    checked = []
    for name, plan in suite_run.plans.items():
        for prefix, key in declared_key.items():
            if name.startswith(prefix):
                assert f"SortExec: expr=[{key}@" not in plan, f"{name}:\n{plan}"
                checked.append(name)

    assert len(checked) == 6


def test_groups_and_names_agree(suite_run, tmp_path):
    results = suite_run.results

    for r in results:
        assert r.group in bench_core.GROUP_DESCRIPTIONS, r.name
        assert r.name.startswith("e2e_") == (r.group == bench_core.END_TO_END), r.name
    assert {r.group for r in results} == set(bench_core.GROUP_DESCRIPTIONS)

    out = tmp_path / "results.json"
    bench_core.save_results(results, str(out))
    saved = json.loads(out.read_text())["results"]
    assert [row["group"] for row in saved] == [r.group for r in results]


def test_saved_results_record_the_pinned_engine_layout(tmp_path):
    # #251 compares runs at fixed partition counts through the #274 override.
    out = tmp_path / "results.json"
    with pinned_engine(target_partitions=3, batch_size=5):
        bench_core.save_results([], str(out))
    engine = json.loads(out.read_text())["engine"]
    assert (engine["target_partitions"], engine["batch_size"]) == (3, 5)


def test_layout_flags_pin_the_run_and_the_saved_layout(monkeypatch):
    # main() parses the arguments it is given, not pytest's command line.
    layouts = []

    def record_layout(*args, **kwargs):
        layouts.append(current_engine_config())

    monkeypatch.setattr(bench_core, "run_suite", record_layout)
    monkeypatch.setattr(bench_core, "print_results", lambda results: None)
    monkeypatch.setattr(bench_core, "save_results", record_layout)
    before = current_engine_config()

    bench_core.main(["--target-partitions", "2", "--batch-size", "7"])

    assert [(c["target_partitions"], c["batch_size"]) for c in layouts] == [(2, 7), (2, 7)]
    assert current_engine_config() == before


# ---------------------------------------------------------------------------
# The sorted-slice suite (#580): --suite topk
# ---------------------------------------------------------------------------

TOPK_N = 200


def topk_layout(monkeypatch, target_partitions: int) -> tuple[dict, dict[str, set[type]], list[str]]:
    """One tiny layout of the topk suite with the sweep, recording what each
    timed call returned and which calls counted rows inside the timer."""
    returned: dict[str, set[type]] = {}
    counted_in_timer: list[str] = []
    current: list[str] = []
    timing = [False]

    original_timer = bench_core.timer

    @bench_core.contextmanager
    def flagging_timer():
        timing[0] = True
        try:
            with original_timer() as t:
                yield t
        finally:
            timing[0] = False

    original_len = SeqFrame.__len__

    def recording_len(self):
        if timing[0]:
            counted_in_timer.append(current[-1])
        return original_len(self)

    original_consume = bench_core.consume

    def recording_consume(result):
        if timing[0]:
            returned.setdefault(current[-1], set()).add(type(result))
        original_consume(result)

    original_cases = bench_core.topk_cases
    original_sweep = bench_core.sweep_cases

    def named(cases):
        def wrap(case):
            def op(t):
                current.append(case.name)
                return case.op(t)

            return bench_core.SliceCase(case.name, op, case.offset, case.length)

        return [wrap(c) for c in cases]

    monkeypatch.setattr(bench_core, "timer", flagging_timer)
    monkeypatch.setattr(SeqFrame, "__len__", recording_len)
    monkeypatch.setattr(bench_core, "consume", recording_consume)
    monkeypatch.setattr(bench_core, "topk_cases", lambda n: named(original_cases(n)))
    monkeypatch.setattr(bench_core, "sweep_cases", lambda n: named(original_sweep(n)))

    layout = bench_core.run_topk_layout(
        bench_core.topk_input(TOPK_N, 7),
        target_partitions=target_partitions,
        batch_size=None,
        sweep=True,
        warmup=0,
        iterations=2,
    )
    return layout, returned, counted_in_timer


@pytest.mark.parametrize("target_partitions", [1, 2])
def test_topk_suite_times_every_case_through_collect(monkeypatch, target_partitions):
    layout, returned, counted_in_timer = topk_layout(monkeypatch, target_partitions)
    rows = {r["name"]: r for r in layout["results"]}

    assert layout["input_partitions"] == 1
    assert layout["engine"]["target_partitions"] == target_partitions
    counts = {"len_input", "len_sort"}
    for name, r in rows.items():
        expected = int if name in counts else SeqFrame
        assert returned[name] == {expected}, name
        assert len(r["samples_ms"]) == 2, name
        assert r["min_ms"] <= r["median_ms"] <= r["max_ms"], name
        assert (r["physical_plan"] is None) == (name in counts), name
    # tail() returns a plan and counts nothing (#582); only the counts count.
    assert set(counted_in_timer) == counts
    assert "slice_n_minus_5_5" not in counted_in_timer
    assert rows["sort"]["ratio_to_sort"] == 1
    sweep = [r for r in layout["results"] if r["name"].startswith("sweep_")]
    assert [r["k"] for r in sweep] == bench_core.sweep_ks(TOPK_N)
    assert layout["crossover"]["points"][-1]["k"] == TOPK_N - 10


def test_topk_cases_return_the_slices_they_name():
    data = bench_core.topk_input(TOPK_N, 7)
    keys = sorted(data["a"].to_pylist())
    assert data["a"].num_chunks == 1
    assert bench_core.topk_input(TOPK_N, 7).equals(data)

    t = SeqFrame.from_arrow(data)
    for case in bench_core.topk_cases(TOPK_N) + bench_core.sweep_cases(TOPK_N):
        result = case.op(t)
        if case.k is None:
            continue
        assert result.to_arrow()["a"].to_pylist() == keys[case.offset : case.k], case.name
    cases = {c.name: c for c in bench_core.topk_cases(TOPK_N)}
    assert cases["len_sort"].op(t) == TOPK_N
    assert cases["sort"].op(t).to_arrow()["a"].to_pylist() == keys


def test_sweep_runs_from_small_prefixes_through_nearly_every_row():
    n = 5_000_000
    ks = bench_core.sweep_ks(n)
    assert ks == sorted(set(ks))
    assert ks[0] == 15 and ks[-1] == n - 10
    assert all(bench_core.TOPK_SWEEP_OFFSET < k <= n - 10 for k in ks)
    assert all(c.offset == 10 and c.k == k for c, k in zip(bench_core.sweep_cases(n), ks))


@pytest.mark.parametrize(
    "sweep, faster_through, slower_from, conclusive",
    [
        # Bracketed by neighbours: conclusive.
        ([(10, [1, 2]), (20, [3, 4]), (30, [20, 21]), (40, [30, 31])], 20, 30, True),
        # An overlapping K between them: inconclusive.
        ([(10, [1, 2]), (20, [9, 11]), (30, [20, 21])], 10, 30, False),
        # Faster at every K: no crossing.
        ([(10, [1, 2]), (20, [3, 4])], 20, None, True),
        # Slower at every K: no crossing either.
        ([(10, [20, 21]), (20, [30, 31])], None, 10, True),
        # Never clearly faster or slower.
        ([(10, [9, 11]), (20, [9.5, 10.5])], None, None, False),
        # Faster again after a slower K: not a crossing.
        ([(10, [1, 2]), (20, [20, 21]), (30, [1, 2])], 10, None, False),
    ],
)
def test_crossover_needs_separated_samples(sweep, faster_through, slower_from, conclusive):
    result = bench_core.crossover([8, 10, 12], sweep)

    assert result["faster_through"] == faster_through
    assert result["slower_from"] == slower_from
    assert result["conclusive"] == conclusive
    assert [p["k"] for p in result["points"]] == [k for k, _ in sweep]


@pytest.mark.parametrize(
    "sweep, summary",
    [
        (
            [(10, [1, 2]), (20, [3, 4]), (30, [20, 21]), (40, [30, 31])],
            "crosses between K=20 and K=30",
        ),
        ([(10, [1, 2]), (20, [3, 4])], "no crossing: every K through 20 is faster than the full sort"),
        # Slower at every K: no overlap to blame.
        ([(10, [20, 21]), (20, [30, 31])], "no crossing: every K from 10 is slower than the full sort"),
        # Overlap only: the samples are to blame.
        (
            [(10, [1, 2]), (20, [9, 11]), (30, [20, 21])],
            "inconclusive between K=10 and K=30: the samples at K=20 overlap the full sort's",
        ),
        (
            [(10, [9, 11]), (20, [9.5, 10.5])],
            "inconclusive between the smallest K and the largest K: "
            "the samples at K=10 and K=20 overlap the full sort's",
        ),
        # The one-partition shape of #580: faster, slower, faster, slower, with
        # every K separated from the full sort. Not an overlap.
        (
            [(10_000, [1, 2]), (15_000, [20, 21]), (20_000, [1, 2]), (30_000, [20, 21])],
            "inconclusive between K=10000 and K=30000: the verdicts are not monotonic "
            "in K (slower at K=15000, faster at K=20000)",
        ),
        (
            [(10, [1, 2]), (20, [20, 21]), (30, [1, 2])],
            "inconclusive between K=10 and the largest K: the verdicts are not monotonic "
            "in K (slower at K=20, faster at K=30)",
        ),
        # Both at once: each is named.
        (
            [(10, [1, 2]), (20, [9, 11]), (30, [1, 2]), (40, [20, 21])],
            "inconclusive between K=10 and K=40: the samples at K=20 overlap the full "
            "sort's; the verdicts are not monotonic in K (faster at K=30)",
        ),
    ],
)
def test_crossover_summary_names_why_it_is_inconclusive(sweep, summary):
    result = bench_core.crossover([8, 10, 12], sweep)

    assert result["summary"] == summary
    assert result["conclusive"] == (not summary.startswith("inconclusive"))
    if not any(p["verdict"] == "overlap" for p in result["points"]):
        assert "overlap" not in summary


def test_plan_outline_tells_a_topk_from_a_full_sort():
    physical = (
        "SortPreservingMergeExec: [a@0 ASC NULLS LAST], fetch=15\n"
        "  SortExec: TopK(fetch=15), expr=[a@0 ASC NULLS LAST], preserve_partitioning=[true]\n"
        "    StreamingTableExec: partition_sizes=1\n"
    )
    assert bench_core.plan_outline(physical) == (
        "SortPreservingMergeExec[fetch=15] <- SortExec[TopK(fetch=15)] <- StreamingTableExec"
    )


def test_topk_flags_need_the_topk_suite():
    with pytest.raises(SystemExit):
        bench_core.parse_args(["--sweep"])
    with pytest.raises(SystemExit):
        bench_core.parse_args(["--suite", "topk", "--rows", "50"])
    assert bench_core.parse_args([]).output == bench_core.DEFAULT_OUTPUT
    args = bench_core.parse_args(["--suite", "topk", "--sweep"])
    assert args.output == bench_core.DEFAULT_TOPK_OUTPUT
    assert (args.rows, args.seed, args.iterations) == (5_000_000, 580, 5)
    args = bench_core.parse_args(["--suite", "topk", "--rows", "5000000", "--iterations", "5"])
    assert (args.rows, args.seed, args.iterations) == (5_000_000, 580, 5)


@pytest.mark.parametrize(
    "flag, value",
    [("--iterations", "5"), ("--rows", "5000000"), ("--seed", "580"), ("--iterations", "2")],
)
def test_topk_flags_given_at_their_default_still_need_the_topk_suite(flag, value, capsys):
    with pytest.raises(SystemExit):
        bench_core.parse_args([flag, value])
    assert f"{flag} only apply to --suite topk" in capsys.readouterr().err


@pytest.mark.parametrize("suite", ["core", "topk"])
@pytest.mark.parametrize("flag", ["--target-partitions", "--batch-size"])
@pytest.mark.parametrize("value", ["0", "-1"])
def test_layout_flags_below_one_are_refused_before_anything_runs(
    suite, flag, value, monkeypatch, capsys
):
    def must_not_run(*args, **kwargs):
        raise AssertionError("a refused layout must not start a run")

    monkeypatch.setattr(bench_core, "run_topk_layout", must_not_run)
    monkeypatch.setattr(bench_core, "run_suite", must_not_run)
    with pytest.raises(SystemExit):
        bench_core.main(["--suite", suite, flag, value])
    assert f"{flag} must be at least 1" in capsys.readouterr().err


def test_topk_suite_runs_an_explicit_zero_partition_layout_instead_of_the_defaults(
    monkeypatch, tmp_path
):
    # Past argument validation (a caller building the namespace itself), a
    # zero count is still the one layout asked for, which the engine refuses,
    # never a request for the default layouts.
    monkeypatch.setattr(
        bench_core, "topk_input", lambda rows, seed: pa.table({bench_core.TOPK_KEY: [1]})
    )
    seen = []

    def record(data, *, target_partitions, **kwargs):
        seen.append(target_partitions)
        with pinned_engine(target_partitions=target_partitions):
            pass

    monkeypatch.setattr(bench_core, "run_topk_layout", record)
    args = bench_core.parse_args(["--suite", "topk", "--output", str(tmp_path / "out.json")])
    args.target_partitions = 0
    with pytest.raises(ValueError):
        bench_core.run_topk_suite(args)
    assert seen == [0]


def test_topk_suite_saves_samples_plans_and_the_layouts(tmp_path):
    out = tmp_path / "topk.json"
    before = current_engine_config()

    bench_core.main(
        ["--suite", "topk", "--rows", "100", "--iterations", "2",
         "--target-partitions", "3", "--output", str(out)]
    )

    saved = json.loads(out.read_text())
    assert saved["input"]["rows"] == 100 and saved["input"]["chunks"] == 1
    assert saved["iterations"] == 2 and saved["sweep_offset"] is None
    [layout] = saved["layouts"]
    assert layout["engine"]["target_partitions"] == 3
    assert layout["crossover"] is None
    assert {r["name"] for r in layout["results"]} == {
        c.name for c in bench_core.topk_cases(100)
    }
    assert current_engine_config() == before
