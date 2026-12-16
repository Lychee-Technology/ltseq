# LTSeq known limitations

**For the package built from this commit (version 0.1.0); read this page at a release's tag for that release.** It goes with the [installed-API reference](api.md) and the [support matrix](support.md). The [v0.5 contract](../proposals/v0.5/README.md) removes several of these limitations, but it is not implemented, so nothing it promises applies here.

Each active entry states what it affects, when it applies, what happens, the workaround if there is one, its class, the issue that owns it, the evidence, and when it was last checked. The classes are:

- **deliberate**: the behavior is the design, documented as such;
- **trusted precondition**: the caller promises something the package does not check, and a broken promise gives wrong results;
- **accepted**: an owner decision accepts the limitation for this release;
- **defect**: wrong or missing behavior that has an owning issue and no owner decision accepting it;
- **unsupported environment**: see the [support matrix](support.md).

Listing an entry here waives nothing. A silent wrong result, a lost promised order, data loss or a crash in an advertised workflow is a release blocker under #321 (G1) until it is fixed or the owner removes that workflow from the release's scope; this page records such cases, it does not accept them. Entries marked **needs triage** are waiting for that decision.

Code blocks followed by an **Expected output** block run in `test_api_reference.py` and must print exactly that output.

## Active limitations

### Computed sort keys declare no order

- **Affects:** `sort`, `assume_sorted`, and the APIs that need a declared order (`shift`, `rolling`, `diff`, the `cum_*` windows, `cum_sum`, `group_ordered`, `fold`, `search_pattern`).
- **Precondition:** a sort key given as a lambda, such as `sort(lambda r: r.x * 2)`.
- **Behavior:** the rows are sorted, but the declared order (`sort_keys`) keeps only the column keys before the first computed one, so a computed-only sort declares none. The rows come back in the computed order only when read straight after the sort; after a filter, a computed column or a window they can come back in any order, and the ordered APIs raise `SortRequiredError`.
- **Workaround:** derive the key as a column and sort by its name, as below.
- **Class:** accepted (owner decision OD-L15, [#327](https://github.com/Lychee-Technology/ltseq/issues/327#issuecomment-6335011658)). v0.5 refuses computed sort keys (contract §9.4).
- **Owner:** #327; tracking a computed key's order is deferred past 0.3.0.
- **Evidence:** the `sort()` docstring and the CHANGELOG entry of PR #337; the audit reproduced the reordering on `main` (PR #337, comment 6334987505); the example below.
- **Checked:** `e5ca1f0`, 2026-12-13, by the example below.

```python
from ltseq import LTSeq, SortRequiredError

t = LTSeq.from_dict({"x": [3, 1, 2], "v": [30, 10, 20]})
computed = t.sort(lambda r: r.x * 2)
print(computed.sort_keys)
try:
    computed.derive(prev=lambda r: r.v.shift(1)).to_dicts()
except SortRequiredError:
    print("no declared order")
keyed = t.derive(k=lambda r: r.x * 2).sort("k")
print(keyed.sort_keys)
print([row["prev"] for row in keyed.derive(prev=lambda r: r.v.shift(1)).to_dicts()])
```

> **Expected output**
>
> ```text
> None
> no declared order
> [('k', False)]
> [None, 10, 20]
> ```

### head, slice and search_first without a declared order

- **Affects:** `head(n)`, `slice(0, n)` and `search_first`, alone or after a `filter`.
- **Precondition:** a Parquet source whose order is not declared (no `sort` or `assume_sorted`).
- **Behavior:** the rows returned need not be the first in file order. A directory is read in the order the filesystem lists its files, not by name; after a filter, even on one file, DataFusion's reader can skip a row group the filter matches only in part when later row groups hold enough rows for the limit; and a file of 1 MiB or more read by two or more partitions can return rows from its middle.
- **Workaround:** declare the order: `sort(key)`, or `assume_sorted(key)` on a source whose files, by name, and rows are already in key order. Either returns the first rows at every partition count (#325, fixed by #343).
- **Class:** deliberate: a table without a declared order promises no row order.
- **Owner:** #325 (its second criterion, stating this here, stays with #327).
- **Evidence:** measured on PR #343's head `097e72f`, whose tree is what merged as `712f1f4`, at 1, 2 and 16 partitions ([#327 comment](https://github.com/Lychee-Technology/ltseq/issues/327#issuecomment-6374344014)); the declared case is tested by `test_declared_order.py` (`test_a_limit_reads_the_first_rows_of_declared_parquet`). The undeclared cases depend on directory listing order and file size and have no test.
- **Checked:** against the merged change, 2026-10-24; needs re-measuring on the release candidate.

### assume_sorted is trusted

- **Affects:** `assume_sorted` and everything that reads the declared order it sets (windows, `group_ordered`, `head`, `search_first`, `asof_join(is_sorted=True)`, merge joins, the terminals).
- **Precondition:** declaring an order the data does not have.
- **Behavior:** on a table read straight from Parquet the declaration is metadata only and is not checked, so results computed in the declared order are wrong. Any other table (CSV, in-memory, the result of a transform) is first collected in its declared order if it has one, otherwise on one partition in file, row-group and batch order, and the declaration then describes the rows in that order, again unchecked. `is_sorted_by` compares declarations, not data.
- **Workaround:** declare only what the producer guarantees; otherwise `sort`.
- **Class:** trusted precondition. v0.5 adds validation and `OrderViolationError` (contract §9.5), not implemented here.
- **Owner:** #527 (v0.5 implementation).
- **Evidence:** the `assume_sorted()` docstring ("Incorrect metadata will produce wrong results").
- **Checked:** `e5ca1f0`, 2026-12-13, by reading the docstring and source; needs rechecking on the release candidate.

### Order of rows tied on every sort key

- **Affects:** `sort` followed by a computed `derive` or a window.
- **Precondition:** rows equal on every sort key.
- **Behavior:** the sort is stable, and its tie order holds where the sorted table is read directly and after a `filter` or `select`. Whether it also holds after a computed `derive` or a window is stated two ways: the `sort()` docstring says such a step may still reorder tied rows, while the CHANGELOG entry of #273 says the tie order holds through a later `derive`, `filter`, window and read. A probe on `e5ca1f0` (20,000 rows, 21 key values, 1, 2 and 16 partitions, batch sizes 7 and 8192) found the order held through each; `test_sort_order.py` covers the read and filter cases.
- **Workaround:** to depend on the order of tied rows after a derive or window, add a tie-breaking key such as a row index column.
- **Class:** defect (documentation): the docstring and the CHANGELOG disagree. Until they are reconciled, with a test for the stronger statement, this page promises only what both say.
- **Owner:** #327.
- **Evidence:** the `sort()` docstring, the CHANGELOG (Unreleased → Fixed, #273), `test_sort_order.py`.
- **Checked:** `e5ca1f0`, 2026-12-13.

### File writers

- **Affects:** `write_csv` and `write_parquet`.
- **Precondition:** see each point.
- **Behavior:** a regular file (or one that does not exist yet) is written to a hidden `.ltseq-*.tmp` file in the same directory, flushed, and renamed over `path`, so readers see the old file or the new one. The guarantee's limits:
  - The rename itself is not flushed, so after a power loss a write that had returned can read as the old file. Whether to flush the directory is decided separately in #334.
  - A process killed during a write leaves its `.ltseq-*.tmp` file behind.
  - What a rename cannot replace is written in place, and a failed write there can leave part of the output: a device or pipe (`/dev/null`, `/dev/stdout` on a terminal or pipe), a deleted file reached through `/proc/self/fd/N` on Linux, and any `/dev/fd/N` on macOS, so `/dev/stdout` redirected to a file is written in place on macOS and replaced on Linux.
  - A file that is itself a mount point, such as a Docker single-file bind mount, cannot be renamed over: the write fails with `EBUSY` after the whole table is written and leaves the file as it was. Mount its directory instead.
  - The file is replaced, not rewritten: replacing it needs write access to its directory; it keeps its mode, group and ACL (POSIX on Linux, extended on macOS), but a writer who is not a member of that group gets a file only its owner can open; it belongs to the writer; other extended attributes are dropped, and on macOS so are file flags and Finder metadata; hard links to the old file keep the old contents.
  - `path` is resolved when the call starts; renaming the destination's directory, retargeting a link on the way, or removing write access during the write can make it fail and leave the temporary file, or put the file where the link pointed at the start.
  - On a mounted Windows drive under WSL2 (`/mnt/c`) the permissions and atomic replacement above are not available; see the [support matrix](support.md).
- **Workaround:** write to a regular file on a local filesystem; mount a directory, not a file.
- **Class:** accepted: the limits of the fix that closed #259, as merged.
- **Owner:** #320 (merged as `2075c03`); directory durability #334.
- **Evidence:** the `write_csv()` and `write_parquet()` docstrings; the CHANGELOG (Unreleased → Fixed, #259); `test_atomic_writers.py`.
- **Checked:** `e5ca1f0`, 2026-12-13, against the docstrings and the CHANGELOG.

### Expression names outside the reference

- **Affects:** any method name that the [reference](api.md) does not list, called on a column (`r.v.foobar()`) or on the result of another call (`r.v.shift(1).foobar()`). `foobar` stands for any such name.
- **Precondition:** a name not starting with `_`. `ColumnExpr` and `CallExpr` capture every such name as a call (the catch-all), and the engine decides when the plan is built whether it knows it.
- **Behavior:** an unknown name raises `ValueError` when the plan is built, not where it is written. The engine also accepts a few names the reference does not list as methods, such as `g.v.skew()`, `g.v.corr(g.w)` and `g.s.concat_agg("-")`, the method forms of listed functions.
- **Workaround:** use only the names the reference lists, in the form it lists them.
- **Class:** deliberate: the catch-all is how `r.col.method()` is captured (the `ColumnExpr.__getattr__` docstring).
- **Owner:** #509 (the closed set of method names planned for v0.5).
- **Evidence:** `src/ops/aggregation.rs` (`pyexpr_to_agg_plan`); `test_statistical_aggs.py`.
- **Checked:** `0c08ee3` with `mode()` removed, 2026-12-16.

### Window and aggregate arguments passed by keyword

- **Affects:** `shift`, `diff` and `rolling` on a column or a call result, and `percentile` and `top_k` in an aggregation, when their value argument (`n`, `window`, `p`, `k`) is passed by keyword: `r.v.shift(n=2)`, `r.v.diff(n=2)`, `r.v.rolling(window=2)`, `g.v.percentile(p=0.9)`, `g.v.top_k(k=2)`. Also any keyword these calls do not take, such as `r.v.shift(periods=2)` or `r.v.cum_sum(by="g")`.
- **Precondition:** the value is passed by name. The [reference](api.md) shows these values as positional-only (`shift(n=1, /, *, default=None, partition_by=None)`), but the shipped stubs declare them as ordinary parameters, so a type checker accepts the keyword form (recorded as [stub mismatches](api.md#stub-mismatches)).
- **Behavior:** the expression catch-all records the call as written, and the engine reads the value only by position and only the options it knows by name. A keyword value is therefore ignored without an error: `shift(n=2)` shifts by one, `diff(n=2)` differences over one row, `percentile(p=0.9)` returns the median and `top_k(k=2)` returns every value. `rolling(window=2)` raises `ValueError` ("rolling() requires a window size"). An unknown keyword on `shift`, `diff`, a `cum_*` window, `percentile` or `top_k` is ignored too; `rolling` refuses one.
- **Workaround:** pass the value by position, as the reference shows: `shift(2)`, `diff(2)`, `rolling(2)`, `percentile(0.9)`, `top_k(2)`. Only `default` (on `shift`) and `partition_by` are read by name. `test_api_reference.py` checks the positional forms against independently written results.
- **Class:** defect, **needs triage** under #321 G1: the stubs and the earlier signatures on this page advertised the keyword form, and it returns a wrong result silently. This page does not waive it; fixing it changes the runtime, which this documentation work does not.
- **Owner:** #321 (triage); #146 (the stubs).
- **Evidence:** the example below; `src/transpiler/window_native.rs` reads the `shift` offset and the `diff` periods from `args` only; reproduced on `5e3892a`, 2026-12-13.
- **Checked:** `5e3892a`, 2026-12-13, by the example below.

```python
from ltseq import LTSeq

t = LTSeq.from_dict({"k": [1, 2, 3, 4, 5], "v": [1, 2, 4, 8, 16]}).sort("k")


def column(window):
    return [row["out"] for row in t.derive(out=window).to_dicts()]


print(column(lambda r: r.v.shift(2)))
print(column(lambda r: r.v.shift(n=2)))
print(column(lambda r: r.v.diff(n=2)))
try:
    column(lambda r: r.v.rolling(window=2).sum())
except ValueError:
    print("rolling(window=2) refused")
print(t.agg(out=lambda g: g.v.top_k(2)).to_dicts()[0]["out"])
print(t.agg(out=lambda g: g.v.top_k(k=2)).to_dicts()[0]["out"])
```

> **Expected output**
>
> ```text
> [None, None, 1, 2, 4]
> [None, 1, 2, 4, 8]
> [None, 1, 2, 4, 8]
> rolling(window=2) refused
> 16;8
> 16;8;4;2;1
> ```

### Rolling aggregates other than mean, sum, min, max, count and std

- **Affects:** `r.v.rolling(n).var()`, `.median()`, `.first()` and `.last()`.
- **Precondition:** none; the stubs declare these methods, so they type-check.
- **Behavior:** they raise `ValueError` ("cannot take a window expression's result in the same derive yet") when the plan is built. Nothing wrong is returned.
- **Workaround:** none in this package; v0.5 adds `Rolling.var()` (contract §10.1).
- **Class:** defect (stubs): the stubs declare names the runtime refuses; see [stub mismatches](api.md#stub-mismatches).
- **Owner:** #146.
- **Evidence:** reproduced on `e5ca1f0`, 2026-12-13; `CallExpr.var`, `median`, `first` and `last` are recorded as stub-only in `api.toml`.
- **Checked:** `e5ca1f0`, 2026-12-13.

### Names the stubs export that ltseq does not

- **Affects:** `from ltseq import gcd` (also `lcm`, `factorial`, `char`, `str_char`, `concat_ws`, `LiteralExpr`, `LookupExpr`, `NestedSchemaProxy`, `SQLPartitionedTable`, `Cursor`), and `LTSeq.stateful_scan`.
- **Precondition:** none.
- **Behavior:** the shipped `ltseq` stub exports these names, so a type checker accepts the import, but `ltseq` does not bind them and the import raises `ImportError`. `stateful_scan` was removed before the review baseline and only the stub declares it.
- **Workaround:** import the functions and classes from `ltseq.expr` (`from ltseq.expr import gcd`); `Cursor` and `SQLPartitionedTable` are returned by `LTSeq.scan` and `LTSeq.partition`, and need no import.
- **Class:** defect (stubs).
- **Owner:** #146.
- **Evidence:** [stub mismatches](api.md#stub-mismatches), which `test_api_reference.py` keeps equal to what the package and its stubs show.
- **Checked:** `e5ca1f0`, 2026-12-13.

### Eager steps in lazy pipelines

- **Affects:** `fold`, `rvs`, `step`, keyed `distinct`, `partition` (key discovery and `map`), `assume_sorted` on a non-Parquet table, `asof_join`, `pivot`, the mutation methods, `search_pattern`, and the general `group_ordered(...).first().count()` path.
- **Precondition:** none; these collect the table, or part of it, when called or when the plan runs.
- **Behavior:** correct results, at the cost of materializing data the rest of the pipeline would stream. `fold` runs a Python callback per row.
- **Workaround:** prefer expression forms (`cum_sum`, `shift`, `when`) where they express the computation.
- **Class:** deliberate: ADR 0005 inventories the eager boundaries of the relational transforms and ADR 0010 those of partitioning.
- **Owner:** ADR 0005, ADR 0010.
- **Evidence:** [ADR 0005](../adr/0005-no-materialization-rule.md), [ADR 0010](../adr/0010-four-table-object-types.md), `test_no_materialization_rule.py`.
- **Checked:** `e5ca1f0`, 2026-12-13, against the ADRs.

## Resolved

These were limitations or defects of earlier versions and no longer apply. They stay listed so that a reader of an older page or issue finds where each went.

- **Results under DataFusion 55 (#296, #297).** Resolved upstream and verified on DataFusion 56.0.0, which LTSeq now builds on; no scope exclusion was needed. The CHANGELOG (Unreleased → Changed, #296) lists what DataFusion 56 and arrow 60 changed.
- **`align` with missing keys (#317).** Repaired and verified, then `align` itself was removed by #491 (#488). It appears only in the reference's [migration list](api.md#removed-since-the-v05-review-baseline).
- **`head`, `slice` and `search_first` on declared Parquet (#325).** Fixed by #343 (`712f1f4`): with a declared order they return the first rows at every partition count. The undeclared case is the active entry above.
- **A sort or window after an offset `slice` (#339).** Fixed: they work on the slice's rows (CHANGELOG, Unreleased → Fixed).
- **Writers truncating the destination first (#259).** Fixed by #320; what remains is the [file writers](#file-writers) entry.
- **Unstable sort, NULL first in descending sorts (#268, #402, #273).** The sort is stable and puts NULL last in both directions by default, configurable with `nulls_last`.
- **`mode()` returning the minimum (#535).** `g.v.mode()` in an aggregation returned the group's minimum without an error: `1.0` on `[1.0, 4.0, 4.0, 8.0]`. It now raises `ValueError` (`Unknown aggregate function: mode`) when the plan is built, as any other name the engine does not know does. LTSeq has no mode aggregate; #510 tracks adding one. Until then, count the values with `group_by("v").agg(n=lambda g: g.count())` and take the one with the largest count.
