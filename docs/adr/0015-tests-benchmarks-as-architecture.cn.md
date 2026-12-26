# ADR 0015: 测试与基准是架构层的一部分

- 状态：已采纳（Accepted）
- 决策日期：早于本记录 · 记录日期：2026-07-26 · 修订日期：2026-11-11（受监督的 autoresearch 控制器退役；gate 保留其 JSON 契约，并增加退出码与输入校验，#174）

[English](0015-tests-benchmarks-as-architecture.md)

## 背景

这个代码库里最难的反复出现的问题都是实证性的：DataFusion 在哪儿够用、物化在哪儿占主导、专用 Rust 何时值得、一次架构改动是否真的改善了真实工作负载（[ADR 0006](0006-multi-path-execution-strategy.cn.md)）。回答这些问题要求把验证与性能度量当作系统的一部分，“而不只是工程卫生”。

## 决策

把系统建模为四层：在 API、编排、执行之外，加上**验证与性能层**（`py-seqframe/tests/`、`benchmarks/`、baseline/candidate 评估工作流）。

### 测试组织

- 测试**按产品能力/行为组织，而非按源码文件**，这是一个架构选择。测试套件兼作产品能力地图和重构护栏；`MODULE_GUIDE.md` 把它推为首要导航工具（“先找最具体的相关测试，再追进实现”）。
- 架构不变量有专属测试，如 `test_no_materialization_rule.py`（[ADR 0005](0005-no-materialization-rule.cn.md)）。
- 五条贡献者启发式被固化为约束：除非 API 明确是终端的，否则保持惰性执行；不要随意破坏排序元数据传播；返回表的 API 内部不做 Python 侧物化；保持 Python `_schema` 与 Rust schema 一致（#93 之后应读作：不要绕过 Rust 持有的元数据，见 [ADR 0009](0009-metadata-single-source-of-truth.cn.md)）；优先小而局部的改动而非横切式重构。

### 基准协议

- 共同原则：计时前先预热（默认 1 + 3 轮）；SeqFrame 的数据加载与 `assume_sorted` 声明发生在计时轮**之前**并单独报告；结果输出为机器可读 JSON；适用可复现规则（同机低负载、重建 `maturin develop --release`、“把抽样结果当作冒烟测试证据，而非全量数据集上的性能决策依据”）。
- 当前实际是**两套协议**而非一套：**ClickBench 对比**（`bench_vs.py`）报告**中位数**、记录 RSS 内存增量、且**每轮用 DuckDB 校验**正确性；**核心套件**（`bench_core.py`）报告各轮**平均值**，不记录逐样本数据、RSS 或校验结果。commit/工具链版本记录在核心套件的 host info 中，ClickBench 的 system info 反而没有。操作性参数（轮次、阈值、结果 schema）以 `BENCHMARK.md` 为准。
- 工作负载检验序列论题：Top-URL 聚合、用户会话切分、顺序 URL 漏斗匹配，外加 10K/100K/1M 行的核心套件。

### 基准门控的评估

一次性能改动通过 ClickBench 各轮上的 baseline → candidate → gate 对比来评判（`benchmarks/autoresearch/pilot/`）。gate 以机器可读 JSON 做决定（`benchmark-diff.json`、`evaluation.json`、带原因码的 `keep`/`discard`；基础设施故障持久化为 `infra_failure`，而非从 stdout 解析），退出码表达同一结论：0 keep、1 discard、2 输入无法评估。它拒绝无法信任的比较：数据集、迭代次数或 warmup 不同，baseline 无效，缺少工作负载或指标。目标工作负载须在中位数和 p95 上都达到该目标的改进门槛（默认 3%）；受保护工作负载的中位数或 p95 任一回归达到其门槛（默认 5%）即被拒绝。这些默认值未经统计验证，`docs/BENCHMARK_AUTORESEARCH.md` 给出了在依赖某个目标的结论之前所需的 A/A 校准方法。

由谁提出改动不属于本系统：可以是人，也可以是通用的编码 agent。项目最初运行过自己的受监督 LLM agent 闭环（在隔离 git worktree 中运行 OpenCode，每轮一个候选，受限的可编辑范围，运行台账，以及任何自动 commit 之前的毕业标准）。该控制器于 2026-11-11 退役：它要求 Bash 4.3+，导致其测试在 macOS 上无法通过（#174，macOS CI #329 的前置条件），而维护一层 agent 编排不是本项目的工作。本决策保留的是它所调用的 gate、采集与性能剖析工具。

## 影响与取舍

- 性能研究变成“可重复的工程实践”，而非临时调优。
- 按能力组织的测试能在源码文件重组的重构中存活。
- keep/discard 结论的可信度取决于其背后的阈值；在某个目标完成校准之前，评审者应阅读各项增量，而不只看推荐结论。

## 来源

- `docs/ARCHITECTURE.md`: 分层架构 §4、Testing Strategy、Benchmarks and Performance Research
- `docs/DESIGN_SUMMARY.cn.md`: §6.1、§6.2
- `docs/MODULE_GUIDE.md`: Test Suite as a Navigation Tool、Contributor Heuristics
- `docs/BENCHMARK.md`、`docs/BENCHMARK_AUTORESEARCH.md`
