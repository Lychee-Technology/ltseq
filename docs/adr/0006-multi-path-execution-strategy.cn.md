# ADR 0006: 有意为之的多路径（混合）执行策略

- 状态：已采纳（Accepted）
- 决策日期：早于本记录 · 记录日期：2026-07-26 · 修订：2026-11-28（专用序列路径与 DataFusion 原生路径共享表达式执行；[ADR 0020](0020-shared-expression-execution-for-sequence-operations.cn.md)，#188 上的 D3）

[English](0006-multi-path-execution-strategy.md)

## 背景

SeqFrame 不是 DataFusion 的纯包装。有些操作能干净地映射到原生逻辑计划；有些序列工作负载（漏斗匹配、as-of join、物理位置操作）用专用算法远胜通用规划器。设计教训 §7.3：“DataFusion 很强，但并非万能。”

## 决策

维持**两条并存的执行策略**，按问题选择。这个混合是有意的，不是不一致。

1. **DataFusion 原生优先（默认）**：原生逻辑计划与表达式，含原生窗口构建（`transpiler/window_native.rs`）。
2. **专用序列路径**：自定义算法胜过通用规划的场景用专用 Rust 实现：线性扫描（`src/ops/linear_scan.rs`）、并行扫描（`src/ops/parallel_scan.rs`）、as-of join 匹配（`src/ops/asof_join.rs`）、连续行模式/漏斗匹配（`src/ops/pattern_match.rs`）。这些路径需要 collect 输入才能运行，因此属于 [ADR 0005](0005-no-materialization-rule.cn.md) 中已记录的 eager 边界。专用路径拥有的是算法，而不是表达式语义：它经共享 lowering 求值谓词，或拒绝并转到通用路径，不保留自己的表达式解释器（[ADR 0020](0020-shared-expression-execution-for-sequence-operations.cn.md)）。

Rust 内核已不再使用 SQL。最后一处是 `src/ops/aggregation.rs` 中的一个内部方法：它对**空表**调用 `session.sql()`，纯粹当 WHERE 子句解析器用，再把解析出的原生表达式应用到惰性的 `DataFrame::filter()`。它在库中唯一的调用方 `SQLPartitionedTable.__getitem__` 把分区键格式化成 SQL 文本，日期会被误读，时间戳、二进制和 NaN 键也无从书写（#258）；该调用方改为按带类型的键值取分区（#347）后，这个方法被移除（#348），新的调用方也就无法再把值格式化进 SQL。

排序元数据参与策略选择：`SeqFrameTable` 携带可选的源 Parquet 路径，使已排序的 Parquet 输入可以走直接扫描快速路径而非完整规划（[ADR 0008](0008-explicit-sort-metadata.cn.md)）。

### 演进：已退役的 SQL fallback 路径

早期存在第三条策略：生成 SQL + 临时表（`transpiler/sql_gen.rs`），作为对原生表达别扭的分组/窗口式变换的“兼容与实现便利层”。该路径已被移除，原因正是 SQL 往返（`collect → MemTable → session.sql() → collect`）是物化黑洞；如今 `src/transpiler/` 只剩原生 lowering（`mod.rs`、`window_native.rs`）及其类型与字面量 helper，`test_no_materialization_rule.py` 现在专门防止该模式回归。`ARCHITECTURE.md` 与 `DESIGN_SUMMARY.md` 曾描述三路径版本；两者现已将 SQL fallback 路径表述为已退役，并说明 WHERE 子句 helper 已被移除（#348）。

## 影响与取舍

- 有序/顺序算子（`search_pattern`/`search_pattern_count`、`asof_join`）获得了通用计划无法表达的算法级收益。注意 `search_first` **不在**其中：尽管旧文档声称二分搜索，它当前的实现是原生惰性的 `filter(...).limit(1)`（`src/ops/basic.rs`），无排序要求；排序数据上的二分快速路径仍是愿景，不是实现。
- 一个长期的判断题被列为压力点：何时专用执行相对 DataFusion 原生计划是合理的。
- 基准层的存在部分正是为了用实证回答这些问题（[ADR 0015](0015-tests-benchmarks-as-architecture.cn.md)）。

## 来源

- `docs/ARCHITECTURE.md`: Multi-Path Execution Strategy（将 SQL fallback 路径表述为已退役）、设计目标 #5
- `docs/DESIGN_SUMMARY.cn.md`: §5.1–5.3、§7.3
- `docs/MODULE_GUIDE.md`: `src/ops/*` 导览
- 代码：`src/transpiler/`、`src/ops/basic.rs`（`search_first`）、`py-seqframe/tests/test_no_materialization_rule.py`
