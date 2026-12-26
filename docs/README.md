# SeqFrame Documentation Guide / SeqFrame 文档索引

This directory contains user, contributor, architecture, API, and performance documentation for SeqFrame.

本目录包含 SeqFrame 的用户文档、贡献者文档、架构文档、API 文档和性能研究文档。

## Recommended Reading Paths

### New to SeqFrame

Start here:

1. [Tutorials: 28 worked examples](../tutorials/README.md)
2. [User model](USER_MODEL.md)
3. [API documentation](api.md), and for the package you have installed the [installed-API reference](reference/api.md), the [support matrix](reference/support.md) and the [known limitations](reference/limitations.md)
4. [Linking guide](LINKING_GUIDE.md)

### Contributing to SeqFrame

Start here:

1. `docs/ARCHITECTURE.md`
2. `docs/MODULE_GUIDE.md`
3. `docs/DESIGN_SUMMARY.md`
4. relevant tests in `py-seqframe/tests/`

### Reviewing design and performance decisions

Start here:

1. `docs/adr/` (Architecture Decision Records, see `docs/adr/README.md`)
2. `docs/DESIGN_SUMMARY.md`
3. `docs/BENCHMARK.md`
4. `docs/BENCHMARK_AUTORESEARCH.md`
5. `benchmarks/` (see `benchmarks/README.md`)

## 推荐阅读路径

### 初次了解 SeqFrame

建议按以下顺序阅读：

1. [教程：28 个实战案例](../tutorials/README.md)
2. [用户指南](USER_MODEL.cn.md)
3. [API 文档](api.cn.md)，以及描述你所安装的包的[已安装 API 参考](reference/api.md)、[支持矩阵](reference/support.md)和[已知限制](reference/limitations.md)（仅有英文版）
4. [关联表指南](LINKING_GUIDE.cn.md)

### 参与 SeqFrame 开发

建议按以下顺序阅读：

1. `docs/ARCHITECTURE.cn.md`
2. `docs/MODULE_GUIDE.cn.md`
3. `docs/DESIGN_SUMMARY.md`
4. `py-seqframe/tests/` 中对应能力的测试文件

### 阅读设计与性能决策

建议按以下顺序阅读：

1. `docs/adr/`（架构决策记录，见 `docs/adr/README.md`）
2. `docs/DESIGN_SUMMARY.cn.md`
3. `docs/BENCHMARK.md`
4. `docs/BENCHMARK_AUTORESEARCH.md`
5. `benchmarks/`（见 `benchmarks/README.md`）

## Core Documents

- `docs/ARCHITECTURE.md`: system architecture, runtime layers, execution model, and major constraints
- `docs/MODULE_GUIDE.md`: contributor-oriented codebase tour and file-by-file navigation
- `docs/USER_MODEL.md`: user-facing mental model for working with SeqFrame
- `docs/DESIGN_SUMMARY.md`: current architecture summary and historical design archive
- `docs/api.md`: API documentation entry point, linking the installed-version pages below, the v0.5 API contract (the target API, not yet implemented) and the archived pre-v0.5 API reference
- `docs/reference/api.md`: the installed-API reference, generated from the package, its stubs and the v0.5 inventory by `tools/api_reference.py`, with each name's v0.5 lifecycle
- `docs/reference/support.md`: the support matrix: platforms, Python versions and install methods, and the evidence for each
- `docs/reference/limitations.md`: the known limitations of the installed package, each with its workaround, owning issue and evidence
- `docs/api.cn.md`: the Chinese API documentation entry point
- `docs/NUMERIC_PRECISION.md`: what numeric results guarantee, what exact results were measured to cost, the decisions taken, and the options when you need more precision
- `docs/LINKING_GUIDE.md`: focused guide for prefix-aliased linking
- `docs/BENCHMARK.md`: how to run the core and ClickBench benchmarks (see also `benchmarks/README.md`)
- `docs/BENCHMARK_CROSS_VERSION.md`: comparing SeqFrame builds (tags, commits, wheels) reproducibly
- `docs/BENCHMARK_AUTORESEARCH.md`: baseline/candidate benchmark comparison, keep/discard evaluation and profiling
- `docs/ORDERED_BOUNDARY_SUITE.md`: the independent test suite of the ordered boundary kernel (#597): what a kernel must answer, how to run the suite and connect a kernel to it, and what it was checked against
- `docs/CI_BASELINE.md`: how CI's run times, caches and test durations are collected (`tools/ci_baseline.py`), the workflow inventory and critical path, and the proposed CI targets
- `docs/CI_PARALLEL_TESTS.md`: measurements of the Python suite in pytest-xdist workers (`tools/xdist_bench.py`), the recommended worker policy and why CI does not adopt it yet, and what a test must do to run safely in parallel
- `docs/CI_TEST_PROFILE.md`: where the slowest test files spend their time (engine planning and execution), the two tests split into cases, and the larger savings left to the owner because they change coverage or the build
- `docs/CI_CHANGE_AWARE.md`: the `ci-gate` job that fails unless every CI job succeeded, why no job is skipped on documentation-only changes, the path rules and audit behind that (`tools/ci_changes.py`), and the design a skip policy would follow
- `docs/CI_RELEASE.md`: the release workflow's per-platform build and test pipelines, what they preserve and what is still unmeasured, and why the manylinux builds stay uncached
- `docs/CI_REPORTING.md`: the per-run CI summary and trend the `ci-report` job writes (`tools/ci_report.py`), the cohorts and advisory regression rule, its trust model and overhead, and the ownership and baseline refresh policy

## 核心文档

- `docs/ARCHITECTURE.cn.md`：中文架构文档
- `docs/MODULE_GUIDE.cn.md`：中文模块导览
- `docs/USER_MODEL.cn.md`：中文用户心智模型
- `docs/DESIGN_SUMMARY.cn.md`：中文设计摘要与设计归档
- `docs/DESIGN_SUMMARY.md`：当前架构摘要与设计归档
- `docs/api.cn.md`：中文 API 文档入口，链接下列描述已安装版本的页面、v0.5 API 契约（目标 API，尚未实现，仅有英文版）和归档的 v0.5 之前的 API 参考
- `docs/reference/api.md`：已安装 API 参考，由 `tools/api_reference.py` 根据包本身、存根和 v0.5 清单生成，并标出每个名称在 v0.5 中的处理（仅有英文版）
- `docs/reference/support.md`：支持矩阵：平台、Python 版本和安装方式，以及每一项的依据（仅有英文版）
- `docs/reference/limitations.md`：已安装包的已知限制，每项附变通办法、负责的 issue 和依据（仅有英文版）
- `docs/NUMERIC_PRECISION.cn.md`：数值结果的保证、精确计算的实测代价、相关决定，以及需要更高精度时的办法
- `docs/LINKING_GUIDE.cn.md`：中文 Linking 指南
- `docs/BENCHMARK.md`：核心基准与 ClickBench 对比的运行说明（另见 `benchmarks/README.md`）
- `docs/BENCHMARK_CROSS_VERSION.md`：可复现地对比 SeqFrame 的不同构建（标签、提交、wheel）（仅有英文版）
- `docs/BENCHMARK_AUTORESEARCH.md`：baseline/candidate 基准对比、keep/discard 评估与性能剖析
- `docs/ORDERED_BOUNDARY_SUITE.md`：有序边界内核的独立测试套件（#597）：内核必须给出的结果、如何运行该套件并接入内核，以及套件本身的验证依据（仅有英文版）
- `docs/CI_BASELINE.md`：CI 运行时间、缓存与测试耗时的采集方法（`tools/ci_baseline.py`）、工作流清单与关键路径，以及拟定的 CI 目标（仅有英文版）
- `docs/CI_PARALLEL_TESTS.md`：以 pytest-xdist 并行运行 Python 测试套件的测量（`tools/xdist_bench.py`）、推荐的 worker 策略及 CI 暂不采用的原因，以及测试在并行下安全运行的要求（仅有英文版）
- `docs/CI_TEST_PROFILE.md`：最慢的测试文件的耗时分布（引擎的规划与执行）、拆分为多个用例的两个测试，以及因会改变覆盖范围或构建方式而留给负责人决定的更大节省（仅有英文版）
- `docs/CI_CHANGE_AWARE.md`：除非每个 CI 作业都成功否则失败的 `ci-gate` 作业、为何不对仅改文档的变更跳过任何作业、其背后的路径规则与审计（`tools/ci_changes.py`），以及跳过策略将遵循的设计（仅有英文版）
- `docs/CI_RELEASE.md`：发布工作流按平台拆分的构建与测试流水线、其保留的行为与尚未测量的内容，以及 manylinux 构建不使用缓存的原因（仅有英文版）
- `docs/CI_REPORTING.md`：`ci-report` 作业每次运行写出的 CI 摘要与趋势（`tools/ci_report.py`）、对比分组与仅作提示的回归规则、其信任模型与开销，以及归属与基线刷新策略（仅有英文版）

## How These Documents Fit Together

- Read `USER_MODEL.md` to understand how SeqFrame is meant to be used.
- Read `ARCHITECTURE.md` to understand how the system is built.
- Read `MODULE_GUIDE.md` when you need to change code.
- Read `DESIGN_SUMMARY.md` for rationale, tradeoffs, and design history.
- Start at `api.md` or `api.cn.md` for exact user-facing method behavior: the installed-API reference, support matrix and known limitations for the package you have, the v0.5 contract for the target API, the archived reference for the API before v0.5.

## 这些文档如何配合使用

- 先读 `USER_MODEL.cn.md`，理解 SeqFrame 希望你如何使用它。
- 再读 `ARCHITECTURE.cn.md`，理解系统是如何构建的。
- 需要改代码时读 `MODULE_GUIDE.cn.md`。
- 想了解设计取舍和历史决策时读 `DESIGN_SUMMARY.md`。
- 需要精确确认方法行为时，从 `api.md` 或 `api.cn.md` 进入：你安装的包看已安装 API 参考、支持矩阵和已知限制，目标 API 看 v0.5 契约，v0.5 之前的 API 看归档参考。
