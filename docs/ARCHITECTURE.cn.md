# SeqFrame 架构文档

相关文档：

- `docs/README.md`：文档索引
- `docs/ARCHITECTURE.md`：英文架构文档
- `docs/MODULE_GUIDE.cn.md`：面向贡献者的代码导览
- `docs/USER_MODEL.cn.md`：面向用户的设计理念与使用模型
- `docs/DESIGN_SUMMARY.cn.md`：中文设计摘要
- `docs/api.cn.md`：中文 API 文档入口

## 概览

SeqFrame 是一个面向有序序列的数据处理库，采用 Python 用户接口层与 Rust 执行内核的双层设计。传统 DataFrame 系统把表视为无序集合，SeqFrame 则把行顺序视为数据模型的一部分。这一个选择决定了 API 设计、元数据维护、执行策略和测试策略。

从整体上看：

- Python 定义公共 API 并捕获用户表达式
- Rust 负责查询规划与执行
- DataFusion 和 Arrow 提供执行底座
- 测试和 benchmark 保护行为正确性与架构约束

---

## 设计目标

SeqFrame 的架构主要围绕五个目标展开：

1. 将顺序语义作为一等概念保留
2. 保持 Python API 的流畅性与表达力
3. 通过懒执行让 DataFusion 有机会优化查询计划
4. 避免在返回表对象的 API 中发生意外物化
5. 在通用查询规划不足时允许专用快速路径

仓库里大部分结构设计都由此而来。

---

## 分层架构

整个系统可以分为四层。

### 1. 用户 API 层

用户主要与以下 Python 对象交互：

- `SeqFrame`
- `NestedTable`
- `LinkedTable`
- `PartitionedTable`

这一层提供链式调用、基于 lambda 的表达式能力，以及通过返回类型表达语义上下文的机制。

### 2. Python 编排层

`py-seqframe/seqframe/` 下的 Python 包有意保持轻量，主要职责是：

- 通过 mixin 组织公共 API
- 从持有 schema 与排序元数据的 Rust 内核读取它们（见 ADR 0009）；Python 只缓存 schema，自身不保存排序状态
- 将 lambda 捕获为可序列化表达式树
- 决定高层 API 应返回哪种对象类型
- 作为 Rust 绑定的调用桥梁

这一层尽量不承担重型数据计算。

### 3. Rust 执行层

`src/` 中的 Rust crate 通过 PyO3 暴露 `SeqFrameTable`。它负责：

- 构造并转换懒执行的 DataFusion 计划
- 将序列化表达式转换为 DataFusion 表达式
- 维护序列语义所需的排序元数据
- 执行 count、collect、display、export 等终结操作
- 为序列密集型场景提供专门实现

### 4. 验证与性能层

仓库把测试和 benchmark 视作架构的一部分，而非工程卫生。

- `py-seqframe/tests/`：验证能力行为与架构约束
- `benchmarks/`：评估典型有序工作负载下的性能
- `docs/BENCHMARK_AUTORESEARCH.md`：说明 benchmark 研究流程

---

## 主要运行时对象

### `SeqFrame`

`SeqFrame` 定义于 `py-seqframe/seqframe/core.py`，是用户可见的主表对象。它通过 `_inner` 持有一个 Rust `SeqFrameTable`，后者持有表的 schema 与声明顺序。Python 侧只保留：

- `_schema`：Rust schema 的惰性缓存
- `_sort_keys`：对 Rust 声明顺序的即时读取，不是保存的状态
- `_name`：lookup 使用的表名

它通过 mixin 组合行为，而不是把所有逻辑放进单一巨型类中。

### `SeqFrameTable`

`SeqFrameTable` 定义于 `src/lib.rs`，是通过 PyO3 暴露给 Python 的 Rust 核心对象。它持有：

- `SessionContext`
- 可选的懒 `DataFrame`
- 可选的 Arrow schema
- `sort_specs`（声明的行序）
- 用于排序扫描优化的可选 Parquet 源路径

它是大多数 Python 操作背后的权威执行对象。

### `NestedTable`

定义于 `py-seqframe/seqframe/grouping/nested_table.py`。`NestedTable` 表示带有顺序分组上下文的表，而不是已经拍平成聚合结果的普通表。它适用于组身份和组内顺序都重要的场景。

### `LinkedTable`

定义于 `py-seqframe/seqframe/linking.py`。`LinkedTable` 表示到另一张表的惰性前缀别名化 join：join 计划在首次消费时按需构建并缓存，所有变换都在 join 后的计划上运行并返回普通 `SeqFrame`，在终端调用之前不物化。

### `PartitionedTable`

定义于 `py-seqframe/seqframe/partitioning.py`。它暴露逻辑分区视图，并尽量维持项目范围内的 query-first 设计。

---

## Python 包结构

Python 包通过 mixin 组合顶层 API：

- `core.py`：主 `SeqFrame` 类和公共辅助方法
- `io_ops.py`：读写、构造、Arrow/pandas 互操作
- `transforms.py`：filter/select/derive/sort/distinct/slice 等变换
- `joins.py`：join、sorted join、as-of join 入口
- `aggregation.py`：聚合、分组入口、分区入口
- `advanced_ops.py`：高级操作和集合操作
- `mutation_mixin.py`：copy-on-write 变更辅助
- `lookup.py`：在 derive 中把 lookup 表达式重写为 join 逻辑

这种组织方式在保持公共 API 宽度的同时，避免了单一实现文件变得过于庞大。

---

## Rust 包结构

Rust crate 采用明确拆分：

- `src/lib.rs`：PyO3 入口、`SeqFrameTable`、面向 Python 的薄方法层
- `src/engine.rs`：运行时和 `SessionContext` 创建
- `src/cursor.rs`：流式 cursor 支持
- `src/types.rs`：`PyExpr` 和表达式反序列化
- `src/error.rs`：内部错误模型和 Python 错误映射
- `src/transpiler/`：表达式转换与优化
- `src/ops/`：按能力拆分的操作实现

结构上最要紧的一点：`lib.rs` 保持薄外壳，`src/ops/*` 持有真正的执行逻辑。

---

## 表达式链路

lambda 捕获链路是决定 SeqFrame 架构形态的部件之一。

### Python 侧

用户会写出如下表达式：

```python
t.filter(lambda r: r.age > 18)
```

这个 lambda 并不是对真实行值执行，而是对 `SchemaProxy` 执行。代理对象的属性访问和运算符重载会构造表达式节点，再序列化为字典。

关键文件：

- `py-seqframe/seqframe/expr/proxy.py`
- `py-seqframe/seqframe/expr/base.py`
- `py-seqframe/seqframe/expr/types.py`
- `py-seqframe/seqframe/expr/transforms.py`

### Rust 侧

序列化字典在 `src/types.rs` 中转换为 `PyExpr`，然后走以下两类路径之一：

- 原生 DataFusion `Expr`
- 原生窗口表达式构造

关键文件：

- `src/transpiler/mod.rs`
- `src/transpiler/window_native.rs`
- `src/transpiler/resolve.rs`（表达式类型）与 `src/transpiler/literals.rs`（字面量放置）

Python 负责表达语法，Rust 负责执行语义。这条分界贯穿整个架构。

---

## 懒执行模型

大多数 SeqFrame 操作只是对查询计划做惰性变换。一个新表对象通常意味着：

- 复用同一个 session
- 包装一个新的 DataFusion 计划
- 保留或更新 schema 元数据
- 根据操作类型保留或失效排序元数据

会触发真正执行的通常是：

- `show()`
- `count()`
- `to_arrow()` / `__arrow_c_stream__()`
- `to_pandas()`
- `collect()`
- 文件写出

项目依赖 DataFusion 做计划优化和执行，同时保留对目标序列操作绕过通用执行路径的能力。

---

## 排序元数据与顺序语义

SeqFrame 不会隐式推断顺序，而是显式跟踪排序状态。声明排序由 Rust 内核持有（`sort_specs`，issue #93 后的唯一事实源）；Python 侧的 `_sort_keys` 是对 `get_sort_keys()` 的 FFI 读取，不单独维护状态。

这些元数据支持：

- 对序列操作进行验证
- 对 merge-style sorted join 进行验证
- 在安全变换中保留排序状态
- 行返回的顺序：终端操作、写出操作和按位置的操作都在计划根部要求声明顺序（`SeqFrameTable::ordered_df`，#311）
- 基于排序 Parquet 的优化和直接扫描快速路径

规则是：依赖顺序的操作必须建立在已知顺序之上。顺序未知时 SeqFrame 直接报错，而不是悄悄给出误导性结果。

---

## No-Materialization Rule

凡是返回 `SeqFrame`、`NestedTable`、`LinkedTable`、`PartitionedTable` 的查询 API，都应尽量停留在懒执行的 Rust/DataFusion 路径上，不应偷偷通过 pandas、Arrow 往返或 Python 逐行逻辑完成计算。物化应只发生在显式导出或终结 API 中。

这条规则一是为了性能可预测，二是为了 `SeqFrame`、`NestedTable`、`LinkedTable`、`PartitionedTable` 之间的语义一致。仓库用专门的测试保护它，不只依赖约定。
