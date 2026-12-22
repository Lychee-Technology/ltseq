# LTSeq known limitations

**For the package built from this commit (version 0.1.0); read this page at a release's tag for that release.** It goes with the [installed-API reference](api.md) and the [support matrix](support.md). The [v0.5 contract](../proposals/v0.5/README.md) removes several of these limitations, but it is not implemented, so nothing it promises applies here.

Each active entry states what it affects, when it applies, what happens, the workaround if there is one, its class, the issue that owns it, the evidence, and when it was last checked. The classes are:

- **deliberate**: the behavior is the design, documented as such;
- **trusted precondition**: the caller promises something the package does not check, and a broken promise gives wrong results;
- **accepted**: an owner decision accepts the limitation for this release;
- **defect**: wrong or missing behavior that has an owning issue and no owner decision accepting it;
- **unsupported environment**: see the [support matrix](support.md).

Listing an entry here waives nothing. A silent wrong result, a lost promised order, data loss or a crash in an advertised workflow is a release blocker under #321 (G1) until it is fixed or the owner removes that workflow from the release's scope; this page records such cases, it does not accept them. Entries marked **needs triage** are waiting for that decision.

The "audit wheel" below is the one #563 re-audited this page with: a release-profile abi3 wheel built from the sdist at `28dc317` and installed on Linux x86-64. It is not the release candidate, so each entry is checked again on the candidate's own wheels.

Code blocks followed by an **Expected output** block run in `test_api_reference.py` and must print exactly that output.

## Active limitations

### Computed sort keys declare no order

- **Affects:** `sort`, `assume_sorted`, and the APIs that need a declared order (`shift`, `rolling`, `diff`, the `cum_*` windows, `cum_sum`, `group_ordered`, `fold`, `search_pattern`).
- **Precondition:** a sort key given as a lambda, such as `sort(lambda r: r.x * 2)`.
- **Behavior:** the rows are sorted, but the declared order (`sort_keys`) keeps only the column keys before the first computed one, so a computed-only sort declares none. The rows come back in the computed order only when read straight after the sort; after a filter, a computed column or a window they can come back in any order, and the ordered APIs raise `SortRequiredError`, except `search_pattern`, which [runs without one](#search_pattern-accepts-a-table-without-a-declared-order).
- **Workaround:** derive the key as a column and sort by its name, as below.
- **Class:** accepted (owner decision OD-L15, [#327](https://github.com/Lychee-Technology/ltseq/issues/327#issuecomment-6335011658)). v0.5 refuses computed sort keys (contract §9.4).
- **Owner:** #327; tracking a computed key's order is deferred past 0.3.0.
- **Evidence:** the `sort()` docstring and the CHANGELOG entry of PR #337; the audit reproduced the reordering on `main` (PR #337, comment 6334987505); the example below.
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel: the example below, the same APIs after `assume_sorted` with a computed key, and the reordering, which a computed `derive` showed at 16 partitions on 200,000 rows.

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

- **Affects:** `head(n)`, `slice` and `search_first`, alone or after a `filter`. A whole read (`to_arrow()`, `to_pandas()`, the writers) has the same cause: it returns every row, but not in file order. `tail` no longer does: since #582 it reads the table on one partition, as `sort` reads its input, and `test_lazy_tail.py` gets the last rows in row and file order from memory and from Parquet files at every partition count. A `filter` or `derive` after such a `tail` can still return the tail's rows in another order.
- **Precondition:** a table whose order is not declared (no `sort` or `assume_sorted`), from Parquet, CSV or memory.
- **Behavior:** the rows returned need not be the first, and two identical calls can return different ones. They are always rows of the table that pass the filter, none twice. What was seen:
  - On one partition, only Parquet is affected. `head` and `slice` on a directory can start at any of its files. After a filter, even on one file, DataFusion's reader can skip a row group the filter matches only in part when later row groups hold enough rows for the limit.
  - On two or more partitions, a limit can also start at any file of a Parquet or CSV directory, however small, or in the middle of one file of 1 MiB or more.
  - On two or more partitions, a limit after a filter on a 200,000-row in-memory table can start in its middle. Without a filter, `head` and `slice(0, n)` on an in-memory table returned the first rows every time.
- **Workaround:** declare the order: `sort(key)`, or `assume_sorted(key)` on a source whose files, by name, and rows are already in key order. Either returns the first rows at every partition count (#325, fixed by #343), on every source measured.
- **Class:** deliberate: a table without a declared order promises no row order.
- **Owner:** #325 (its second criterion, stating this here, stays with #327).
- **Evidence:** `test_undeclared_order.py` reads each source with and without a declared order at 1, 2 and 16 partitions on eight CPUs. It asserts the first rows where the order is declared, and where it is not only that the rows belong to the table and pass the filter; run with `-s`, it prints which rows came back. The cases above come from 20 repeats of each read, with directories on tmpfs and ZFS whose files were created in three orders. `test_declared_order.py` (`test_a_limit_reads_the_first_rows_of_declared_parquet`) tests declared Parquet further. An earlier measurement, on PR #343 ([#327 comment](https://github.com/Lychee-Technology/ltseq/issues/327#issuecomment-6374344014)), covered Parquet only.
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel; no read of a declared order returned other rows than the first.

### search_pattern accepts a table without a declared order

- **Affects:** `search_pattern` and `search_pattern_count`.
- **Precondition:** a table whose order is not declared, including one sorted only by a computed key, at any partition count.
- **Behavior:** the other sequence operations (`shift`, `group_ordered`, `fold`, ...) raise `SortRequiredError` on such a table; these two do not check and run. The steps then match rows that happen to be read next to each other, so matches can be missed or invented without an error, and the result can change from call to call. What was seen:
  - On one partition, after `slice(0, 60)` on a directory of four 25-row Parquet files: the limit can take other files than the first ones by name, so both methods missed matches from the last row of one file to the first row of the next, and found matches between files that do not follow each other. A whole Parquet or CSV directory was read in file-name order on one partition, and its results were right.
  - On two or more partitions, without a limit: on 200,000 rows with 49,934 matches in file order, `search_pattern_count` gave 49,931 to 49,934 on a Parquet file, 49,933 to 49,935 on a CSV file and 49,932 to 49,934 on an in-memory table after a filter.
  - After a sort by a computed key every count measured was right, but that order is not declared either.
- **Workaround:** declare the order first, with `sort(key)`, or `assume_sorted(key)` on data already in order; every count was then right.
- **Class:** defect, **needs triage**: a silent wrong result. The launch demos and the Quickstart are not exposed, because the demos declare their order before the search and the Quickstart does not use it; the docstring's own example does not mention the order. Whether to refuse such a table before the release candidate, as v0.5 does (contract §9.3), or to accept this is the owner's decision.
- **Owner:** #321 (G1), escalated by #563; a fix needs an issue of its own.
- **Evidence:** repeated counts at 1, 2 and 16 partitions; for the one-partition directory, 20 repeats of both methods on tmpfs and ZFS, with files created in three orders. `test_undeclared_order.py` asserts the declared results, the one-partition directory's included, and, run with `-s`, prints the undeclared ones.
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel; the one-partition directory the same day on a CPython 3.13 release build of the same package source.

### assume_sorted is trusted

- **Affects:** `assume_sorted` and everything that reads the declared order it sets (windows, `group_ordered`, `head`, `search_first`, `asof_join(is_sorted=True)`, merge joins, the terminals).
- **Precondition:** declaring an order the data does not have.
- **Behavior:** on a table read straight from Parquet the declaration is metadata only and is not checked, so results computed in the declared order are wrong. Any other table (CSV, in-memory, the result of a transform) is first collected in its declared order if it has one, otherwise on one partition in file, row-group and batch order, and the declaration then describes the rows in that order, again unchecked. `is_sorted_by` compares declarations, not data.
- **Workaround:** declare only what the producer guarantees; otherwise `sort`.
- **Class:** trusted precondition. v0.5 adds validation and `OrderViolationError` (contract §9.5), not implemented here.
- **Owner:** #527 (v0.5 implementation).
- **Evidence:** the `assume_sorted()` docstring ("Incorrect metadata will produce wrong results"); with `x = [3, 1, 2]`, `assume_sorted("x")` raised nothing, `shift(1)` read the rows as they lay and `is_sorted_by("x")` was true, from Parquet, CSV and memory alike.
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel.

### Order of rows tied on every sort key

- **Affects:** `sort` followed by a window with `partition_by` or with its own `order_by`; on more than one partition, `sort` followed by a window after a computed `derive`, or by a `filter` or computed `derive` after a window; and any `.over(order_by=...)` whose `order_by` values tie.
- **Precondition:** rows equal on every sort key, or on a window's `order_by`.
- **Behavior:** the sort is stable, and its tie order, with the values of the windows that read it, holds where the sorted table is read directly; through `filter`, `select` and computed `derive` steps; and through windows over the table's order (`shift`, `cum_sum`, ...) taken straight after the sort or after filters, alone, side by side or one over another, up to a `select` or a read. Elsewhere tied rows can be read and returned in another order:
  - A window with `partition_by` sorts again by its partition and the declared keys, unstably, at every partition count. After `sort("k")`, `shift(1, partition_by="g")` can read a tied row other than the one before it in input order (21 rows on one partition were enough), and the rows come back with each run of ties grouped by `g`; `row_number().over(partition_by="g")` likewise.
  - A window with its own `order_by` returns tied rows in that window's order, and a window over the table's order in a later `derive` reads them in it.
  - On more than one partition, once the sorted rows span several batches, DataFusion splits the stably sorted stream round-robin above a computed `derive` or a window and merges it back by the declared keys alone, which interleaves tied rows. Over `i = 0..7` and `k = i % 2` at 2 partitions and batch size 7, `sort("k").derive(y=lambda r: r.i + 1).derive(p=lambda r: r.i.shift(1))` returned `i = [0, 2, 4, 6, 1, 7, 3, 5]` and `p = 1` for `i = 7`, where the input order gives `[0, 2, 4, 6, 1, 3, 5, 7]` and `p = 5`. At the default batch size, 20,000 rows at 2 partitions do the same.
  - Rows tied on a window's own `order_by` are numbered in any order even where the table's order is defined: on a table sorted by `i`, `row_number().over(order_by="v")` does not number tied `v` in `i` order.

  In every case measured the rows still come back in the declared order, each once. A window taken before the step that reorders keeps the oracle's values row by row, as does `rank().over(order_by=...)`. A window that reads the reordered ties gives the values of key order with each run of ties in some order: the "unspecified ties" of contract §9.1, which allows them only where the input order is undefined.
- **Workaround:** add a tie-breaking key, such as a row index column, to the sort and to a window's `order_by`.
- **Class:** defect, **needs triage**: lost order and window values the contract (§9.1, §9.4) fixes otherwise, in workflows the CHANGELOG of #273 promised (a later derive, filter, window and read). #562 found it while reconciling the `sort()` docstring with that entry and escalates it under #321 (G1, conditional P0). The docstring and the CHANGELOG now state only what the tests verify, which narrows #273's promise; this entry records the gap as a blocker, not as an accepted limitation. Whether to fix it before the release candidate or to accept the narrower statement is the owner's decision.
- **Owner:** #321 (G1), escalated by #562; a fix needs an issue of its own.
- **Evidence:** `test_sort_tie_order.py`: an oracle independent of the implementation (stable order by an explicit position comparison, window values computed from it) over 1, 2 and 16 partitions, batch sizes 7 and 8192, one batch, several batches and several Parquet files, and three orders (ascending, descending with NULL first, two keys of mixed direction with NULL). What holds is asserted. Each case above is an `xfail` that expects only the lost tie order (`raises=TieOrderLost`), and the same test first asserts at every layout the weaker guarantee: the oracle's rows, each once, in the declared order; the oracle's values row by row for a window taken before the step that reorders (`shift` before a `filter`, `cum_sum` before a computed `derive`, `shift` beside a `rank`) and for `rank`; and for a window that reads reordered ties, values that one order of the rows it read gives, key order with each run of ties in some order, reconstructed per partition from the `shift`'s predecessors and from the cumulative sums, also where a later `filter` dropped some of those rows; for `row_number().over(order_by="v")` on a table sorted by a unique column, every row once in table order, numbered 1 to N in ascending `v`. Tests on results built by hand show these checks refuse a predecessor from another partition, numbers out of the window's order and NULL or impossible window values. Every expected failure of the module is one marker, and a test that reads the module's code refuses any other `xfail` or `skip`. The probe on `e5ca1f0` that this entry cited before, which found the order held, did not record its pipelines; each step this module takes alone straight after the sort, other than a window with `partition_by` or its own `order_by`, holds here too.
- **Checked:** `763eeaa`, 2026-12-18, and again at `28dc317`, 2026-12-20, on the audit wheel: the module gave its 291 expected failures and no other. The launch demos and the Quickstart sort by keys that are unique in their data, so no tie arises there.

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
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel, by `test_atomic_writers.py` (Linux; its macOS cases skip there) and by a write killed midway, which left its temporary file and no output. The power-loss and `/mnt/c` points were not exercised.

### Expression names outside the reference

- **Affects:** any method name that the [reference](api.md) does not list, called on a column (`r.v.foobar()`) or on the result of another call (`r.v.shift(1).foobar()`). `foobar` stands for any such name.
- **Precondition:** a name not starting with `_`. `ColumnExpr` and `CallExpr` capture every such name as a call (the catch-all), and the engine decides when the plan is built whether it knows it.
- **Behavior:** an unknown name raises `ValueError` when the plan is built, not where it is written. The engine also accepts a few names the reference does not list as methods, such as `g.v.skew()`, `g.v.corr(g.w)` and `g.s.concat_agg("-")`, the method forms of listed functions. A name it knows refuses, with `ValueError`, an argument or a receiver it would not read.
- **Workaround:** use only the names the reference lists, in the form it lists them.
- **Class:** deliberate: the catch-all is how `r.col.method()` is captured (the `ColumnExpr.__getattr__` docstring).
- **Owner:** #509 (the closed set of method names planned for v0.5).
- **Evidence:** `src/ops/aggregation.rs` (`pyexpr_to_agg_plan`); `test_statistical_aggs.py`.
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel: the unknown names raise and the three unlisted ones run.

### Rolling aggregates other than mean, sum, min, max, count and std

- **Affects:** `r.v.rolling(n).var()`, `.median()`, `.first()` and `.last()`.
- **Precondition:** none. A type checker accepts them, as it accepts any name the [catch-all](#expression-names-outside-the-reference) captures; the stubs do not declare them.
- **Behavior:** they raise `ValueError` ("cannot take a window expression's result in the same derive yet") when the plan is built. Nothing wrong is returned.
- **Workaround:** none in this package; v0.5 adds `Rolling.var()` (contract §10.1).
- **Class:** deliberate: the engine runs the six aggregates named above over a window and refuses any other name with an error.
- **Owner:** #509 (the closed set of method names planned for v0.5).
- **Evidence:** `test_stub_parity.py` (`test_undeclared_rolling_aggregates_are_refused`).
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel: the four raise and the six run.

### Eager steps in lazy pipelines

- **Affects:** `fold`, `rvs`, `step`, keyed `distinct`, `partition` (key discovery and `map`), `assume_sorted` on a non-Parquet table, `asof_join`, `pivot`, the mutations by position (`insert`, `modify` and `delete(pos)`), `search_pattern`, and the general `group_ordered(...).first().count()` path.
- **Precondition:** none; these collect the table, or part of it, when called or when the plan runs.
- **Behavior:** correct results, at the cost of materializing data the rest of the pipeline would stream. `fold` runs a Python callback per row.
- **Workaround:** prefer expression forms (`cum_sum`, `shift`, `when`) where they express the computation.
- **Class:** deliberate: ADR 0005 inventories the eager boundaries of the relational transforms and ADR 0010 those of partitioning.
- **Owner:** ADR 0005, ADR 0010.
- **Evidence:** [ADR 0005](../adr/0005-no-materialization-rule.md), [ADR 0010](../adr/0010-four-table-object-types.md), `test_no_materialization_rule.py`.
- **Checked:** `28dc317`, 2026-12-20, on the audit wheel, by calling each on an input whose execution fails: an eager step raises at the call. `update` and `delete(predicate)` did not, so they are lazy and were removed from this entry, which had followed ADR 0005 (now corrected). The `first().count()` path was checked in the source only.

### `fold` over dictionary columns in very short chunks

- **Affects:** the speed of `fold` on a table with a dictionary column, nested ones included.
- **Precondition:** all of these: the engine runs on one partition, the default on a machine with one CPU; the input comes in chunks of a few to some tens of rows, such as an Arrow table built from tiny batches or a Parquet file with tiny row groups; nothing before `fold` regroups the rows, as `sort` does and `assume_sorted` does not; and the table has more than 4,096 rows.
- **Behavior:** correct results, more slowly than before `fold` converted its rows in batches (#552): 1.6 times the time with 7-row chunks and 1.1 times with 64-row chunks or 50-row row groups, on 200,000 rows. `fold` joins other columns' short chunks before converting them. It leaves dictionary chunks apart, because joining them would merge every dictionary entry, used or not.
- **Workaround:** join the chunks first, with `table.combine_chunks()` in pyarrow before `from_arrow`, or write the Parquet file with larger row groups.
- **Class:** accepted: the combination is rare and costs only time, and handling it would need a separate path for dictionaries.
- **Owner:** owner decision of 2026-12-20 on #569.
- **Evidence:** `_join_chunks` in `py-ltseq/ltseq/transforms.py`; the timings are from a one-off run, recorded on #569.
- **Checked:** `68096fb`, 2026-12-20, for the ratios; `28dc317`, the same day, on the audit wheel, where 7-row chunks took 1.3 s and the same rows joined first 0.3 s.

### A short tail can keep its input in memory

- **Affects:** the memory held by the result of `tail(n)`, for as long as that result, a slice of it or a selection of its columns is in use. The rows are correct.
- **Precondition:** a column that `tail` returns as a slice of the input, or whose storage it shares: a dictionary that is ordered, has no more values than the tail has rows, or is inside another type; a list view; a string or binary view inside another type; a dense union; a run-end encoded array inside another type; a union inside a list; or any column whose chunks share storage, such as a repeated chunk (`pa.concat_tables([t] * 128)`), when copies of the chunks would take more memory than the input. Other columns are copied, and their input is freed.
- **Behavior:** the storage of such a column stays in memory whole, up to the size of the input, however few of its rows the tail has. Deleting the input does not free it, and neither does keeping only a slice or other columns of the result: a one-row slice, and the `id` column alone, each still held 8.3 MB of an 8.3 MB input. `to_pandas()` can hold it too. It is freed when nothing refers to the result any more.
- **Workaround:** a result that is used and dropped needs none. To keep one for long, in a cache for example, keep a copy instead: `rows = result.to_pylist()` on the pyarrow table holds nothing of the input.
- **Class:** accepted: a slice never holds more than the input, while the copies could be many times larger, and avoiding both needs code for each Arrow layout. v0.5 decodes dictionary and run-end encoded columns and turns list views into lists (contract §6.2).
- **Owner:** owner decisions of 2026-12-22 on #582.
- **Evidence:** `test_a_tail_holds_no_more_than_its_input` and `test_chunks_that_share_storage_are_not_copied_apart` in `test_lazy_tail.py`; the 8.3 MB are from a one-off run.
- **Checked:** `b67af14`, 2026-12-22, on #584's debug build.

### tail of an ordered dictionary column after assume_sorted

- **Affects:** `tail(n)` on a table with an ordered dictionary column, a pandas ordered categorical.
- **Precondition:** the table's order was declared with `assume_sorted`. Without a declared order the flag is kept, and after `sort` it is gone before `tail` reads it.
- **Behavior:** the column comes back with `ordered=False`. Its values and the order of its categories do not change, but pandas then refuses `min`, `max` and comparisons with a `TypeError`, and the schema differs from the input's. `derive` drops the flag in the same way. A flag nested in a struct or list is kept.
- **Workaround:** after `to_pandas()`, `column.cat.as_ordered()` restores it.
- **Class:** accepted: DataFusion's projection rebuilds the field without the flag, keeping it would need an optimizer rule of its own, and v0.5 decodes dictionary columns (contract §6.2, #515).
- **Owner:** owner decision of 2026-12-22 on #584; #515 removes the case.
- **Evidence:** `test_a_declared_order_loses_the_ordered_flag_not_the_categories` in `test_lazy_tail.py`.
- **Checked:** 2026-12-22, on #584's debug build.

## Resolved

These were limitations or defects of earlier versions and no longer apply. They stay listed so that a reader of an older page or issue finds where each went.

- **Results under DataFusion 55 (#296, #297).** Resolved upstream and verified on DataFusion 56.0.0, which LTSeq now builds on; no scope exclusion was needed. The CHANGELOG (Unreleased → Changed, #296) lists what DataFusion 56 and arrow 60 changed.
- **`align` with missing keys (#317).** Repaired and verified, then `align` itself was removed by #491 (#488). It appears only in the reference's [migration list](api.md#removed-since-the-v05-review-baseline).
- **`head`, `slice` and `search_first` on declared Parquet (#325).** Fixed by #343 (`712f1f4`): with a declared order they return the first rows at every partition count. The undeclared case is the active entry above.
- **A sort or window after an offset `slice` (#339).** Fixed: they work on the slice's rows (CHANGELOG, Unreleased → Fixed).
- **Writers truncating the destination first (#259).** Fixed by #320; what remains is the [file writers](#file-writers) entry.
- **Unstable sort, NULL first in descending sorts (#268, #402, #273).** The sort is stable and puts NULL last in both directions by default, configurable with `nulls_last`.
- **`mode()` returning the minimum (#535).** `g.v.mode()` in an aggregation returned the group's minimum without an error: `1.0` on `[1.0, 4.0, 4.0, 8.0]`. It now raises `ValueError` (`Unknown aggregate function: mode`) when the plan is built, as any other name the engine does not know does. LTSeq has no mode aggregate; #510 tracks adding one. Until then, count the values with `group_by("v").agg(n=lambda g: g.count())` and take the one with the largest count.
- **Window and aggregate arguments passed by keyword (#536).** `shift(n=2)` shifted by one, `diff(n=2)` differenced over one row, `percentile(p=0.9)` gave the median, `top_k(k=2)` gave up to ten values and `rolling(window=2)` raised; a keyword the call does not take, such as `shift(periods=2)`, `cum_sum(by="g")` or `sum(where=...)`, was ignored. The value now counts the same by position or by name, and any argument the call does not take raises `ValueError`. So does a receiver the engine would ignore: `g.a.sum_if(...)` and `r.a.rank()` (`sum_if` and `rank` are functions, not methods), and `g.v.abs().count()`, which counted the rows.
- **Row functions ignoring an argument or their receiver (#541).** A row function reached through the catch-all, such as `r.a.gcd(r.b, r.c)`, read the arguments it needed and ignored the rest: that call gave `gcd(a, b)`. `r.a.coalesce(r.b)`, `r.a.if_else(...)` and `r.s.str_concat_ws(...)` ignored what they were called on, so `r.a.coalesce(r.b)` gave `b` on every row. Each now raises `ValueError` when the plan is built; `gcd(r.a, r.b)`, `r.a.gcd(r.b)` and `coalesce(r.a, r.b)` keep their results.
- **Names the stubs declared and the package lacked (#146).** A type checker accepted `from ltseq import gcd` (also `lcm`, `factorial`, `char`, `str_char`, `concat_ws`, `LiteralExpr`, `LookupExpr`, `NestedSchemaProxy`, `SQLPartitionedTable` and `Cursor`), which raises `ImportError`, and `LTSeq.stateful_scan`, which does not exist. The stubs no longer declare them, so a checker reports them. Import the functions and expression classes from `ltseq.expr`; `LTSeq.scan` returns the `Cursor` and `LTSeq.partition` the `SQLPartitionedTable`. What still differs, on purpose, is under [stub mismatches](api.md#stub-mismatches).
