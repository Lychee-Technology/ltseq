<!-- v0.5-modular:header -->

# v0.5 contract: Ordering contract (§9)

[Index](../README.md) › Contract · Previous: [Expression DSL (§8)](expressions.md) · Next: [Windows and ordered grouping (§10–§11)](windows-and-grouping.md)

**Normative.** One module of the LTSeq v0.5 public API contract. It uses the BCP 14 key words as the contract's [status block](../README.md#ltseq-v05-public-api-contract) declares, and [§1.6] names the section that owns each cross-cutting rule.

**Scope.** The order model: order state and how each operation propagates it, the order requirements, `sort`, `assume_sorted`, order inspection, positional selection and `with_row_index`.

**Most cited from here.** [§10] Windows and ordered computation · [§4] Loading · [§20] Errors · [§6] Schema and types

<!-- /v0.5-modular:header -->

## 9. Ordering contract

### 9.1 Order state

Every `LTSeq` carries an order state that is known at plan time:

- **`is_ordered`**: whether the table has a *defined order*. A defined order is a sequence of the rows that every terminal delivers (`to_arrow`, `to_batches`, iteration, writers, the PyCapsule stream, `pickle`) and that every positional operation ([§9.3]) uses. It is reproducible: the same plan over the same input data yields the same sequence, except for unspecified ties.
- **`sort_keys`**: either `None` or a non-empty tuple of `SortKey(column, descending, nulls_last)`. When it is not `None`, the table has a defined order and that order satisfies the keys: for adjacent rows, the key tuple of the first does not sort after that of the second under [§9.4]. The one exception is a table declared with `assume_sorted(..., check="none")` over rows that violate the keys, and every table derived from it: there `sort_keys` states what the caller declared, not what the rows satisfy ([§9.5]). `sort_keys` never names a column the table does not have.

*Unspecified ties* arise in exactly two places: rows that compare equal on every key of a `sort` (or `.over(order_by=)`, [§10.4]) whose input order was undefined, and the matching right rows of one left row in a `join` whose right input order was undefined ([§12.1]). Their relative order is not specified and MAY differ between executions. So is every value computed from a row's position within a run of ties: `row_number`, `cum_sum`, `shift` and the other window methods, `with_row_index`, `slice`, `first` and `last`, `distinct(keep="first")`, and the right row `asof_join` takes among equal times. Each such result equals the operation applied to some order of each run, and that order MAY differ between executions. Everywhere else a defined order is fully determined.

An *undefined* order means rows may arrive in any sequence, which MAY differ between executions. A table with undefined order is a bag: every terminal still works, and positional operations refuse to run.

### 9.2 Sources and propagation

| Operation | Result order | Result `sort_keys` |
|---|---|---|
| `read_csv`, `read_parquet`, `from_arrow`, `from_pandas`, `from_dict`, `from_rows` | Defined ([§4]) | `None` |
| `LTSeq.range` | Defined | `(SortKey(name, step < 0, True),)` ([§4.7]) |
| `filter`, `delete`, `distinct`, `head`, `tail`, `slice`, `step`, `search_first`, `search_pattern`, `fold`, `collect`, `partition` values | Input's | Input's |
| `select`, `derive`, `NestedTable.derive`, `update`, `rename`, `drop`, window expressions | Input's (windows never reorder rows, #202) | Input's, carried, renamed or truncated as [§7] states |
| `insert` | Input's (MUST be defined) | `None` |
| `sort` | Defined | The sort keys |
| `assume_sorted` | Input's (MUST be defined) | The declared keys |
| `reverse` | Reversed input order (MUST be defined) | Each key with `descending` and `nulls_last` both flipped |
| `with_row_index` | Input's (MUST be defined) | Input's if not `None`, else `(index ascending)` |
| `NestedTable.first`, `.last`, `.flatten` | Input's | Input's |
| `NestedTable.agg` | Group order (defined) | `None` |
| `LTSeq.agg` | Defined (one row) | `None` |
| `GroupBy.agg`, `pivot` | Undefined | `None` |
| `join` with `how` in `inner`, `left`, `cross`; `semi_join`, `anti_join`, `asof_join` | Left input's | Left input's |
| `join` with `how` in `right`, `full` | Undefined | `None` |
| `concat` | Defined if every input's is, else undefined | `None` |
| `intersect`, `difference` | Left input's | Left input's |

"Input's" means: defined if and only if the input's order is defined, and in that case the same relative order of the surviving rows.

Truncation: when an operation removes or replaces a column named in `sort_keys`, the result keeps the keys before it and drops it and every later key. If no key is left, `sort_keys` is `None` and the order stays defined. `select`, `derive` and `NestedTable.derive` apply this through [§7.3]'s rule for carrying keys, under which a replaced key column is not truncated while a result column still holds it: `derive(x=lambda r: r.x)` keeps `x`'s key, and the swap `derive(a=lambda r: r.b, b=lambda r: r.a)` turns `sort_keys` `(a, b)` into `(b, a)`. Their truncation comes before the first key that no result column holds.

### 9.3 Order requirements

Operations that depend on order belong to one of two tiers. Both checks happen at plan time.

| Tier | Requires | Operations | Error otherwise |
|---|---|---|---|
| Positional | A defined order | `tail`, `slice`, `step`, `reverse`, `with_row_index`, `insert`, `delete(int)`, `update(int, ...)`, `search_first`, `distinct` with `keep="first"` or `"last"`, the `first`, `last` and `string_agg` aggregates, `assume_sorted`, `is_sorted_by`, the right input of `asof_join` | `SortRequiredError` |
| Sequence | `sort_keys` is not `None` | Window methods and ranking functions without `.over(order_by=)` ([§10]), `group_ordered` ([§11]), `search_pattern` ([§10.6]), `fold` ([§10.7]) | `SortRequiredError` |

The sequence tier asks for declared keys, not just a defined order, so that a computation over "the previous row" always names what "previous" means. To use the order a source was read in, write `t.with_row_index()` (which declares `(index ascending)`) or `t.assume_sorted(...)` with the key the file is sorted by.

`head` and `show` are not in either tier: on a table with undefined order they return some `n` rows, so that any table can be inspected.

### 9.4 `sort`

```python
def sort(self, *keys: str, descending: bool | Sequence[bool] = False,
         nulls_last: bool | Sequence[bool] = True) -> LTSeq
```

- **Behavior.** Orders rows by the key columns, first key most significant. The sort is **stable**: rows equal on every key keep their input order when it is defined (otherwise they are unspecified ties, [§9.1]).
- **Arguments.** `descending` and `nulls_last` are one `bool` for all keys or one per key; a sequence of the wrong length raises `LTSeqValueError`. No keys raise `LTSeqValueError`. Keys MUST be column names; to sort by a computed value, `derive` it first.
- **Value order.** NULL is placed last when `nulls_last` is `True` and first otherwise, in either direction. Among non-NULL values:
  - Numbers by value; for floats, every NaN is greater than `+inf`, whatever its sign bit and payload (on x86-64, `inf - inf` gives a NaN with the sign bit set), and `-0.0` and `0.0` are equal.
  - Strings by Unicode code point (equal to UTF-8 byte order); binary by byte.
  - `False < True`.
  - Dates and naive timestamps chronologically; time-zone-aware timestamps by instant; durations by length.
- **Order and schema.** Same schema. Defined order; `sort_keys` is the given keys.
- **Errors.** An unknown key raises `ColumnNotFoundError`. A key of a pass-through type ([§6.2]) raises `LTSeqTypeError`.
- **Example.** `t.sort("symbol", "ts", descending=[False, True])`

NULL placement is a change from v0.4, which sorted NULL as the largest value (first when descending). `nulls_last=True` in both directions matches pandas `sort_values` and DuckDB's default.

### 9.5 `assume_sorted`

```python
def assume_sorted(self, *keys: str, descending: bool | Sequence[bool] = False,
                  nulls_last: bool | Sequence[bool] = True,
                  check: Literal["stats", "full", "none"] = "stats") -> LTSeq
```

- **Behavior.** Declares that the table's defined order already satisfies the keys, without sorting. Plan-building for every source.
- **Validation.** `check` sets how much of the declaration an execution verifies. The declaration itself reads nothing: a check runs while an execution reads the table's rows, so a call that reads none checks nothing. A violation raises `OrderViolationError` naming the key and where the violation was found: a pair of rows that violates the keys is reported at the position of its later row, and a violation found in row-group statistics (`"stats"`, below) at the two row groups compared, with no row. At every level, an execution MUST NOT skip reading a row on the strength of the declaration (for example by ending a filter once the key passes a bound). Stopping at a limit is not skipping: `head(n)` reads *n* rows of its input at every level, also where the declaration let the execution remove a `sort` below it.
  - **`check="full"`.** Adjacent rows *k* and *k + 1* that violate the keys are a failure of row *k + 1*, checked whenever row *k + 1* is read ([§20.2]), including pairs that straddle batch, file and partition boundaries. A terminal that reads the whole table, `count()` among them, checks every pair; `head(n)`, `show(n)`, `search_first`, `count()` over `head(n)` or `search_first`, and an iteration stopped early check only the rows they read. A filter above the declaration demands its predicate on every row it reaches ([§20.2]), so the declared table is read without gaps up to where the terminal stops, and every pair read is checked: Parquet statistics pruning and predicate pushdown into the scan are not applied below the declaration, even though they could not make a result wrong, because they would leave pairs unchecked. A violation can therefore make a result raise but never makes it wrong. With row groups `x = [1, 5]` and `x = [3, 7]`, `.assume_sorted("x", check="full").filter(lambda r: r.x >= 6)` raises on every path.
  - **`check="stats"`, the default.** A `filter` that directly follows the declaration and whose predicate holds no window expression ([§10]), or a chain of such filters, is applied before the check: the rows that pass are checked as `"full"` checks a table's rows, each against the passing row before it, so `t.assume_sorted(k).filter(p)` checks the pairs that `t.filter(p).assume_sorted(k, check="full")` checks, and statistics pruning and predicate pushdown apply below the declaration as below any other table. Every other operation above the declaration receives rows that are in the declared order, or the execution raises; a violation between rows the filter removes is not reported by this part of the check. A filter whose predicate holds a window expression, with or without `over`, ends the chain and is such an operation: it reads rows other than its own, so the check runs below it and `.assume_sorted("x").filter(lambda r: r.x.shift(1) > r.x)` over `x = [2, 1]` raises. Where the declaration is applied directly to the table `read_parquet` returns, with no operation between the two, the execution also checks the first key's row-group statistics, read from the footers: for every row group of the scan when the terminal reads the whole table, and otherwise for the row groups that end at or before the row at which the terminal stops, whether or not a row of them is read. A row group the terminal stops inside is left to the row check, because its statistics describe rows the terminal never reaches: with row groups `x = [1, 5]` and `x = [6, 3]`, `.assume_sorted("x").head(3)` returns `[1, 5, 6]`. A declaration applied to anything else has no statistics check, a Parquet table that was filtered, derived, reordered or concatenated first among them, because the footers no longer describe its rows. In the declared direction of the first key a row group has a first bound and a last bound: its `min` and `max` when the key is ascending, its `max` and `min` when it is descending. Row groups are taken in the scan's order, across files, and one without rows is passed over. Each group with exact bounds is compared with the nearest group before it that has them, and the declaration is violated when the later group's first bound sorts before the earlier group's last bound ([§9.4]): `later.min < earlier.max` ascending, `later.max > earlier.min` descending. Such a violation is a failure of the later row group, not of a row: it joins the errors the execution may raise ([§20.2]) whenever that group is among those checked, whether or not a row of either group is read or passes a filter. Its error names the first key and the two row groups, each by its file and its index in that file, and no row position: the statistics do not say which row is out of order (`[1, 5]`, `[6, 3]` and `[1, 5]`, `[3, 6]` have the same bounds, and the inversion ends at the fourth row of one and the third of the other), and an execution MUST NOT read a row it would otherwise skip in order to find it. Under `.assume_sorted("x").filter(lambda r: r.x >= 7).count()` both layouts raise the same error, though every row group can be pruned. NULL placement is checked from the null counts in the same way, each group that records one against the nearest before it that does: under `nulls_last=True` a group that holds a NULL key before a group that holds a non-NULL one is a violation, and under `nulls_last=False` a group that holds a non-NULL key before a group that holds a NULL one; it is reported in the same way. Only exact bounds are used: a row group without statistics, a truncated or inexact bound, and a float key, whose statistics omit NaN ([§18]), are not checked, and such a group is passed over like an empty one. What is checked does not depend on which row groups an execution prunes, so the result is the same on every path ([§21.2]). It does depend on how the rows are stored: the statistics report a violation that the rows contain and never one they do not, but the same violating rows raise in two row groups and pass in one row group, in a file without statistics and in a table from memory. So over rows that satisfy the keys every layout gives the same result, and over rows that violate them a layout, a `collect()` or a pickle can add the statistics' `OrderViolationError` to the errors an execution may raise ([§20.2]) or remove it, and changes nothing else: where no other demanded value fails, that is the difference between this error and a result ([§24.2], P2 and P6). With row groups `x = [1, 5]` and `x = [3, 7]`, `.assume_sorted("x").filter(lambda r: r.x >= 6)` raises from the statistics, with pruning on or off; over the same rows in a table built by `from_arrow`, which has no statistics, it returns `[7]`, and `.assume_sorted("x").to_arrow()` raises for both.
  - **`check="none"`.** Nothing is checked: the caller vouches for the order, and an execution MAY rely on it wherever a validated declaration would let it, for example to remove a `sort`, to stream an `asof_join`, or to evaluate a window, an ordered grouping, a `group_by`, a `distinct` or a join in one pass. Over rows that violate the keys no error reports it, and the result of every operation applied to the declared table is unspecified in its rows, values and order (principle 9, [§1.3]). The contract names no operation that is unaffected there, because which ones rely on the order is the implementation's choice and may differ between execution paths. Three things stay specified: reading the declared table itself returns its rows as they are; schemas are unchanged; and `sort_keys` and `is_ordered` report the declaration ([§9.1]). `is_sorted_by` on the declared table, for the declared keys, returns `True` without reading a row, whatever the rows hold ([§9.6]); a caller who wants the rows checked calls it before declaring, or declares at another level. This is the one place where a declaration the data does not satisfy can make a result wrong.
  - To check the rows a filter keeps as they are read, even if a later filter discards some of them, use `.filter(p).assume_sorted(k, check="full")`. At the default a simple filter that directly follows the declaration is applied before the check, and `"none"` checks nothing.
- **Order requirement.** Positional tier.
- **Errors.** Arguments as `sort`; a `check` that is a string other than the three values raises `LTSeqValueError`, and one that is not a string `LTSeqTypeError` ([§22]), both at plan time. `OrderViolationError` during execution.
- **Example.** `LTSeq.read_parquet("ticks/").assume_sorted("ts")`

### 9.6 `is_sorted_by`

```python
def is_sorted_by(self, *keys: str, descending: bool | Sequence[bool] = False,
                 nulls_last: bool | Sequence[bool] = True) -> bool
```

Executes and returns whether the defined order satisfies the keys (adjacent rows non-decreasing under [§9.4]). `True` for 0 or 1 rows. One call does not execute: applied directly to the table that `assume_sorted(..., check="none")` returns, for keys that are that declaration's keys or a leading part of them with the same `descending` and `nulls_last`, it returns `True` without reading a row ([§9.5]). Nothing below the declaration is executed, so no error or check there is raised, on any path; this is the call's defined result, not a fast path ([§20.2]). A check below is skipped by this call only, not removed: with `u = t.assume_sorted("x", check="full").assume_sorted("y", check="none")` over rows whose `x` is out of order, `u.is_sorted_by("y")` returns `True`, and `u.count()` and `u.to_arrow()`, which read the rows, raise `OrderViolationError`. For other keys, and with any operation between the declaration and the call, it executes as above. Positional tier. Arguments as `sort`.

### 9.7 `sort_keys` and `is_ordered`

```python
@property
def sort_keys(self) -> tuple[SortKey, ...] | None
@property
def is_ordered(self) -> bool
```

Neither executes. `t.sort("a", descending=True).sort_keys == (SortKey("a", True, True),)`.

### 9.8 Positional selection

```python
def head(self, n: SupportsIndex = 10) -> LTSeq
def tail(self, n: SupportsIndex = 10) -> LTSeq
def slice(self, offset: SupportsIndex = 0, length: SupportsIndex | None = None) -> LTSeq
def step(self, n: SupportsIndex, offset: SupportsIndex = 0) -> LTSeq
def reverse(self) -> LTSeq
```

| Method | Rows | Requires |
|---|---|---|
| `head(n)` | The first `n` rows; any `n` rows if the order is undefined | Nothing |
| `tail(n)` | The last `n` rows | Positional tier |
| `slice(offset, length)` | Rows `offset` … `offset + length - 1`; to the end when `length` is `None` | Positional tier |
| `step(n, offset)` | Rows `offset`, `offset + n`, `offset + 2n`, …, as `rows[offset::n]` | Positional tier |
| `reverse()` | All rows, last first | Positional tier |

- Fewer rows than requested is not an error.
- `n`, `offset` and `length` MUST be non-negative and `step`'s `n` at least 1; otherwise `LTSeqValueError`. Negative values are refused instead of being given pandas' "all but the last n" meaning, because that meaning needs the row count and has no counterpart in `slice` or `step`.
- `rvs` is renamed `reverse`.

### 9.9 `with_row_index`

```python
def with_row_index(self, name: str = "index", *, offset: SupportsIndex = 0) -> LTSeq
```

- **Behavior.** Adds an `int64` column holding each row's 0-based position plus `offset`, as the first column.
- **Order.** Positional tier. Keeps order. Keeps `sort_keys` if not `None`; otherwise declares `(SortKey(name, False, True),)`.
- **Errors.** A `name` that is already a column raises `LTSeqValueError`.

<!-- v0.5-modular:footer -->

---

Previous: [Expression DSL (§8)](expressions.md) · [Index](../README.md) · Next: [Windows and ordered grouping (§10–§11)](windows-and-grouping.md)

<!-- /v0.5-modular:footer -->

<!-- v0.5-modular:links -->

[§1.3]: overview.md#13-design-principles
[§1.6]: overview.md#16-rule-ownership
[§4]: loading-and-laziness.md#4-loading
[§4.7]: loading-and-laziness.md#47-ltseqrange
[§6]: schema-and-table-operations.md#6-schema-and-types
[§6.2]: schema-and-table-operations.md#62-supported-types
[§7]: schema-and-table-operations.md#7-basic-table-operations
[§7.3]: schema-and-table-operations.md#73-derive
[§9.1]: #91-order-state
[§9.3]: #93-order-requirements
[§9.4]: #94-sort
[§9.5]: #95-assume_sorted
[§9.6]: #96-is_sorted_by
[§10]: windows-and-grouping.md#10-windows-and-ordered-computation
[§10.4]: windows-and-grouping.md#104-over
[§10.6]: windows-and-grouping.md#106-search_pattern
[§10.7]: windows-and-grouping.md#107-fold
[§11]: windows-and-grouping.md#11-ordered-grouping
[§12.1]: joins-and-sets.md#121-join
[§18]: numeric-null-temporal.md#18-null-nan-and-boolean-logic
[§20]: errors-and-performance.md#20-errors
[§20.2]: errors-and-performance.md#202-stages
[§21.2]: errors-and-performance.md#212-fast-paths
[§22]: api-reference.md#22-complete-canonical-api-reference
[§24.2]: acceptance.md#242-properties

<!-- /v0.5-modular:links -->
