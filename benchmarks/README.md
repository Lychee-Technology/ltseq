# SeqFrame Benchmarks

本目录存放 SeqFrame 的性能基准：核心算子微基准、与 DuckDB 的 ClickBench 对比，以及评估一次性能改动的 baseline/candidate 对比与 keep/discard 评估工具（`autoresearch/`）。

This directory holds SeqFrame's performance benchmarks: core-operation micro-benchmarks, a ClickBench comparison against DuckDB, and tools that judge one performance change by comparing a baseline with a candidate and giving a keep/discard decision (`autoresearch/`).

## 文件速览 / Files at a glance

| 文件 / File | 用途 / Purpose | 需要数据 / Needs data |
|---|---|---|
| `run_all.py` | 一键编排：按序运行 build → 核心基准 → ClickBench 对比，并打印 PASS/SKIP/FAIL 摘要 | 否（自带门控）/ No (gated) |
| `bench_core.py` | SeqFrame 单引擎核心基准，10K/100K/1M 三档，分三组：算子（输入先解析进内存，计时区只含算子的构建与执行）、I/O、端到端（`e2e_csv_*`，含 CSV 解析）；`--suite topk` 另测已排序表的 `tail`/`head`/`slice` 与全排序在各 TopK fetch 大小下的对比（#580，`--sweep` 扫描 K） / Core suite in three groups: operators on in-memory input, I/O, and end-to-end CSV pipelines (`e2e_csv_*`); `--suite topk` times sorted `tail`/`head`/`slice` against the full sort across TopK fetch sizes (#580; `--sweep` sweeps K) | 否（内部生成临时数据）/ No |
| `bench_arrow_boundary.py` | Python↔Rust Arrow 边界：`from_arrow` / `to_arrow` / `pa.table(t)` / cursor 的耗时与峰值 RSS 增量，每项在独立子进程中测量（#143） / Arrow boundary transfer time and peak-RSS growth, one subprocess per op | 否（内部生成）/ No |
| `bench_fold.py` | `fold` 把 Arrow 行转换成 Python 对象的方式对比：整表一次、按批，以及保证转换错误先于回调出现的几种做法；每项在独立子进程中测量耗时、峰值 RSS 增量与 `tracemalloc` 峰值（#552） / Ways for `fold` to convert its Arrow rows to Python: the whole table at once, in batches, and variants that keep conversion errors ahead of the callback; time, peak-RSS growth and `tracemalloc` peak, in fresh subprocesses | 否（内部生成）/ No |
| `bench_partition_keys.py` | 多列 `partition()` 的键构造：逐行按下标取值与 `zip` 的对比，以及当前代码从 distinct 查询到键列表的端到端耗时（#548） / Building multi-column `partition()` keys: indexing each row against `zip`, and the checkout's end-to-end key discovery | 否（内部生成）/ No |
| `boundary_inputs.py` | 有序边界内核（#557）基准的输入：均匀、交替、偏斜、含 NULL 与碎片化五种数据及其已知的段起点；只生成数据，不计时（#597、#158） / Inputs for benchmarks of the ordered boundary kernel (#557): uniform, alternating, skewed, nullable and fragmented data with the known starts of their runs; builds data and times nothing (#597, #158) | 否（内部生成）/ No |
| `bench_materialization.py` | #155 改动的算子：`show(10)`、`pivot` 的构建与读取、位置操作（`rvs`/`step`/带键 `distinct`）的快照与 `asof_join`；在一个提交上运行，两个提交的结果用 `--compare` 对比；每项在独立子进程中测耗时中位数与峰值 RSS 增量 / The operations #155 changes: `show(10)`, building and reading a `pivot`, the snapshot of the positional operations (`rvs`, `step`, keyed `distinct`) and `asof_join`; run on one commit, compare two with `--compare`; median time and peak RSS growth, in fresh subprocesses | 否（内部生成）/ No |
| `bench_writer_fsync.py` | 写出器在重命名前刷盘（`fsync`，macOS 为 `F_FULLFSYNC`）的开销，三档输出大小，中位数与 p95；Linux 下 `--shim` 在写出器内部计时并给出不刷盘的对照（#259） / Cost of the writers' flush before the rename at three output sizes, median and p95; on Linux `--shim` times it inside the writer and gives a no-flush baseline | 否（内部生成）/ No |
| `crossver/` | 跨版本对比（#599）：把标签、提交或 wheel 解析为不可变的发布构建，在相互隔离的环境与进程中交错运行同一套件，独立校验结果后才给出比值；不设阈值。说明见 `docs/BENCHMARK_CROSS_VERSION.md`，已提交的示例在 `crossver/results/` / Comparison of SeqFrame builds (#599): resolves tags, commits and wheels to immutable release builds, runs one suite over them interleaved in isolated environments and processes, and gives a ratio only between independently validated results; no threshold. See `docs/BENCHMARK_CROSS_VERSION.md`; committed examples are in `crossver/results/` | 否（内部生成，或按固定提交与摘要取自 `ltseq-benchmark-datasets`）/ No (generated, or taken from `ltseq-benchmark-datasets` at a pinned commit and digest) |
| `bench_vs.py` | SeqFrame vs DuckDB 的 ClickBench 三轮对比（Top URLs / Sessionization / Funnel）；R2/R3 的 SeqFrame 耗时来自只对特定查询形状生效的快路径 / R2 and R3 SeqFrame timings come from shape-specific fast paths | 是 / Yes |
| `prepare_data.py` | 下载 ClickBench `hits.parquet`（约 14GB）并生成预排序数据集与 1M 采样 | — |
| `verify_parquet_order.py` | 校验 parquet 文件是否按指定列物理有序 | 传入的 parquet |
| `CLICKBENCH_MAPPING.md` | 三轮设计与标准 ClickBench（43 条查询）的对应关系及 R2/R3 快路径的适用条件 | — |
| `autoresearch/` | 性能剖析（火焰图、热点）与 baseline/candidate 对比、keep/discard 评估；退出码 0 keep、1 discard、2 输入无法评估 / Profiling (flamegraphs, hotspots) and baseline/candidate comparison with a keep/discard evaluation; exit 0 keep, 1 discard, 2 inputs cannot be evaluated | 是 / Yes |
| `m0/` | v0.5 契约高成本承诺的可行性测量（#251、#306）；原型（`m0` cargo feature）、测量框架与原始 JSON 已移除（#486，可在 `5fb8160` 查看），保留报告 `m0/REPORT.md` 与 `results/` 下的表格 / Feasibility measurements of the costly v0.5 contract commitments (#251, #306); the prototypes (the `m0` cargo feature), the harness and the raw JSON are removed (#486, see `5fb8160`), the report `m0/REPORT.md` and the tables under `results/` are kept | — |
| `stream_errors/` | v0.5 流错误路径的 spike（#256）：`to_batches()` 与 C stream 上的异常类、errno 与消息，`close()` 是否停止执行，以及 Rust 迭代器的开销；spike 代码已移除（#296，可在 `291aa14` 查看），保留报告 `stream_errors/REPORT.md` 与 `results/` / Spike of the v0.5 stream error paths (#256): the exception class, errno and message on `to_batches()` and the C stream, whether `close()` stops the execution, and what the Rust iterator costs; the spike's code was removed (#296, readable at `291aa14`), its report `stream_errors/REPORT.md` and `results/` remain | 否 / No |
| `datafusion56/` | DataFusion 56 兼容性与复合 IN 列表正确性的 spike（#411）：#296 反例矩阵（投影与过滤，三值逻辑参照）、代表性用例的完整计划、对 DataFusion 的直接探针（运行时项与易变值）、迁移补丁与锁定的依赖图、守卫消融与性能对比；脚本、补丁、探针 crate 与原始结果已移除（#487，可在 `5fb8160` 查看），保留报告 `datafusion56/REPORT.md` 与 `results/` 下的 Markdown，`datafusion56-stable/` 同此 / Spike of DataFusion 56 compatibility and compound IN-list correctness (#411): #296's counterexample matrix (projections and filters against a three-valued reference), full plans of representative cases, a direct DataFusion probe (runtime items and volatile values), the migration patch and its locked dependency graph, guard ablations and a performance comparison; the scripts, patches, probe crates and raw results were removed (#487, readable at `5fb8160`), the report `datafusion56/REPORT.md` and the Markdown under `results/` remain, and the same holds for `datafusion56-stable/` | 否 / No |
| `release_profiles/` | 发布构建配置的对比（#444）：当前的 fat LTO + 1 个 codegen unit 与 thin LTO、更多 codegen unit 及不做 LTO 的对照，测冷/热构建时间、构建峰值内存、wheel 大小、`bench_core.py` 运行时间与完整测试套件；只测量，不改 `[profile.release]`；驱动脚本 `run.py`、它的测试与原始结果已移除（#487，可在 `5fb8160` 查看），保留报告 `release_profiles/REPORT.md` / Comparison of release build profiles (#444): today's fat LTO with one codegen unit against thin LTO, more codegen units and a no-LTO control, measuring cold and warm build time, peak build memory, wheel size, `bench_core.py` runtimes and the full suite; measurement only, `[profile.release]` unchanged; the driver `run.py`, its test and the raw results were removed (#487, readable at `5fb8160`), the report `release_profiles/REPORT.md` remains | 否 / No |

## 快速开始 / Quick start

先构建 Rust 扩展：

```bash
maturin develop --release
```

> ClickBench 对比（`bench_vs.py`）和数据准备（`prepare_data.py`）依赖
> `duckdb` + `psutil`，它们在可选的 `bench` 依赖组里。用 `uv run --group bench`
> 激活该组,duckdb/psutil 才会被同步进 venv 供子进程步骤使用。
> **不要**用 `uv sync --group bench` 一次性安装后再跑普通 `uv run`——后者会重新
> 同步并把这两个包卸载掉。只跑核心微基准（`--only core`）时不需要这个组。

跑一遍采样冒烟（构建 + 核心基准 + 1M 采样的 ClickBench 对比）：

```bash
uv run --group bench python benchmarks/run_all.py --sample
```

`run_all.py` 常用开关：

```bash
uv run --group bench python benchmarks/run_all.py --full        # ClickBench 用完整 sorted 数据集
uv run --group bench python benchmarks/run_all.py --skip-build  # 扩展已最新，跳过重新构建
uv run python benchmarks/run_all.py --only core                 # 只跑核心微基准（无需 bench 组）
uv run --group bench python benchmarks/run_all.py --only vs     # 只跑 ClickBench 对比
uv run --group bench python benchmarks/run_all.py --prepare     # 运行前显式准备数据（可能下载 ~14GB）
```

`bench_core.py` 默认按 CPU 核数分区。`--target-partitions N` 和 `--batch-size N` 通过 #274 的测试专用开关固定整次运行的分区数与批大小，结果 JSON 的 `engine` 字段记录实际取值；按分区数比较扩展性（如 #251）时用它们。

`bench_core.py` runs at the CPU count's partitions by default. `--target-partitions N` and `--batch-size N` pin the partition count and batch size for the whole run through #274's test-only override, and the results JSON records them under `engine`. Use them to compare scaling across partition counts (#251).

```bash
uv run python benchmarks/bench_core.py --target-partitions 2
```

`bench_core.py --suite topk` 用 5,000,000 个带种子的随机 Int64 键（单个内存分区），在 1 和 8 个目标分区下测 `sort`、已排序的 `tail(5)`、`head(5)`、`slice(10, 5)`、`slice(10, N - 20)` 与 `len(t.sort("a"))`；`--sweep` 另扫描 K 并报告与全排序的交叉点，较慢，需显式开启。说明见 `docs/BENCHMARK.md`。

`bench_core.py --suite topk` times `sort`, sorted `tail(5)`, `head(5)`, `slice(10, 5)`, `slice(10, N - 20)` and `len(t.sort("a"))` on 5,000,000 seeded random Int64 keys in one in-memory partition, at target partitions 1 and 8; the slow `--sweep` adds the K sweep and reports where it crosses the full sort. See `docs/BENCHMARK.md`.

```bash
uv run python benchmarks/bench_core.py --suite topk --sweep
```

`run_all.py` **不会**自动下载约 14GB 的 ClickBench 数据集。若对比所需的 parquet 不存在，`bench_vs` 步骤会被标记为 SKIP 并给出准备数据的指引；只有显式传 `--prepare` 或先手动运行 `prepare_data.py` 才会准备数据。

## 准备 ClickBench 数据 / Preparing ClickBench data

```bash
# 完整数据集 + 1M 采样（约 14GB 下载）
uv run --group bench python benchmarks/prepare_data.py

# 仅采样（用于冒烟）
uv run --group bench python benchmarks/prepare_data.py --sample-only

# 覆盖内存上限（容器内存较小、排序被 OOM-kill 时）；默认取 cgroup/宿主内存的 60%
uv run --group bench python benchmarks/prepare_data.py --mem-limit 8GB

# 校验物理有序
uv run --group bench python benchmarks/verify_parquet_order.py \
  benchmarks/data/hits_sorted.parquet userid eventtime watchid
```

数据文件落在 `benchmarks/data/`（已被 `.gitignore` 忽略）。

## 生成产物 / Generated outputs

运行基准会写出结果 JSON，这些是**运行产物**，已被 `.gitignore` 忽略、不纳入版本控制：

- `results.json` — 来自 `bench_core.py`
- `clickbench_results.json` — 来自 `bench_vs.py`

## 延伸阅读 / See also

- [`docs/BENCHMARK.md`](../docs/BENCHMARK.md) — 完整运行说明、可复现性约定、各轮次细节、核心基准的分组与计时口径、R2/R3 快路径的适用条件
- [`docs/BENCHMARK_CROSS_VERSION.md`](../docs/BENCHMARK_CROSS_VERSION.md) — 跨版本对比：构建身份、套件接口、指标、状态与基线 / Cross-version comparison: build identity, suite interface, metrics, statuses and baselines
- [`docs/BENCHMARK_AUTORESEARCH.md`](../docs/BENCHMARK_AUTORESEARCH.md) — baseline/candidate 对比流程、评估契约、阈值的局限与校准方法 / Comparison workflow, evaluation contract, the thresholds' limits and how to calibrate them
- [`CLICKBENCH_MAPPING.md`](CLICKBENCH_MAPPING.md) — 三轮设计原理与和标准 ClickBench 的对应
