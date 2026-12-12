<!-- v0.5-modular:header -->

# v0.5 review history: M0 budgets and decisions (U)

[Index](../../README.md) › Review history · Previous: [Temporal follow-ups (T)](temporal-follow-up-closure.md)

**Non-normative, historical.** A dated record of the [review](../../README.md#ltseq-v05-api-review), kept as written. Later records name the earlier records they change. [Deliverable Q] is the decision register. This record applies its row D9 (budgets are set from M0's baselines), modifies D7 and settles OD-W, with the answers the owner gave on 2026-12-11.

**Scope.** The eight questions that close the M0 feasibility report (`benchmarks/m0/REPORT.md`, #497): the owner's answer to each, the budget it sets, the one contract change among them ([§9.5]), and what is still to be measured (#528).

**Most cited from here.** [§9.5] `assume_sorted` · [§14.2] Aggregate expressions · [§20.2] Stages · [§21.1] Materialization

<!-- /v0.5-modular:header -->

## U. M0 budgets and decisions

M0 priced the contract's costly commitments with prototypes before any of them was built, so that a cost the owner would not accept could change the contract instead of a finished implementation. Its report ends with eight questions and says that recording a budget for each gated item is the owner's step. The owner answered all eight on 2026-12-11 (#497). One answer changes the contract: [§9.5]. The others choose an implementation strategy inside rules the contract already has, and none changes code.

A budget below is the most the contract's version may cost against the same build with the feature off, as a ratio of median times on the report's cells. The report's two machines and its warm page cache limit every figure; a new measurement states its machine and reruns today's plan beside it.

### Decisions and budgets

| # | Item | Decision | Budget | Contract |
|---|---|---|---|---|
| 1 | D7, M3 | `assume_sorted` takes `check`, with three levels: `"stats"`, the default, which keeps pruning; `"full"`, the rule D7 first applied; `"none"`, where the caller vouches for the order | Full scan 1.8×. `"full"` on a sort-key lookup has no bound (156–604× measured), being opt-in. `"stats"` on that lookup is unmeasured (#528 E1) | [§9.5] rewritten, with the signature in [§22]; principle 9 gains a seventh exception ([§1.3]); [§9.1]'s `sort_keys` invariant, [§9.6], ADR 0006's row in [§1.4] and the parity rules of [§20.2] and [§21.2] are qualified for `"none"`; O4, O5, P2, P6 and the scope of [§24.2] |
| 2 | D10a, M16 | A sort, grouping or aggregate key is classified by its operand types, and one that cannot fail keeps today's pushdown. Proving more keys infallible from statistics is deferred | None where the key cannot fail by type. No bound where it can; users filter first (#528 E2) | None: [§20.2] already forbids only a rewrite that leaves a fallible key unevaluated |
| 3 | D10, M16 | Errors are kept as masks (the report's `errors` strategy) | Within noise without failing rows; 1.6× with them, for one `&` or `\|`. Nesting is priced as M16's first step (#528 E3) | None |
| 4 | OD-W, M4 and M13 | Window statistics stay exact, rounded once. Statistics over many groups get no budget exception; a leaner accumulator comes first | Rolling `sum` 1.3×, `mean` 2.3×, `std` 3.8×, to be lowered by a cheaper exact finish (#528 E4). Global `var`, `std`, `cov`, `corr` 2.0×; `sum` and `mean` 4.1×, about 12 ms per 10M rows. Few groups 1.9×. Many groups undecided (#528 E5) | None: [§14.2] is kept |
| 5 | M1 | A budget per reader. The merge that restores file order bounds its read-ahead in bytes: one budget of 32 MiB shared by the units in flight, with the unit at the head always admitted; `target_partitions + 2` units in flight; CSV read in 4 MiB chunks through the same merge | Parquet 1.2× and CSV 1.2× at the CPU count, where one unit's output fits the budget; a unit that does not fit may cost up to 1.7× and is documented, not budgeted | None: [§21.1] bounds memory and names no value |
| 6 | M18 | `string_view` is normalized at the scan. Choosing by estimated selectivity is not pursued | 1.3× on a pipeline that filters or groups most of its strings; no slower than today on an export, which is stricter than the prototype met (0.8 to 1.12× on a string-heavy export, and 1.2 to 1.3× for `url_title` at 12 partitions in every run) | None |
| 7 | M6 | The guarded fallback: a row is computed in 128 bits and again in 256 where its rescaling overflows. `%` goes through the same intermediate as `/` | `/` 1.1× and `%` 1.3× on rows that fit; rows that need 256 bits, which raise today, 2.6× and 4.1× | None |
| 8 | M13 | The exact `quantile`'s budget is `percentile_cont`'s time and memory. A quantile over a window is priced before M13 decides whether to include it (#528 E8) | 1.0× `percentile_cont` | None so far; dropping a windowed quantile would be one |
| – | M5 | No question covered checked integer arithmetic; the owner set a budget just above the report's worst cell | 1.45×, against a measured 1.06 to 1.43× for a grouped `sum` over 100,000 groups at 1M rows; `+ - *` measured within noise | None |

### Judgment

**The default level is defined by the plan, not by what the scan happened to skip.** The owner asked for a default that keeps pruning. The obvious wording, "check the rows that are read", would make an error appear or disappear with the execution path: the same file raises when a row group is read and passes when statistics prune it, which [§20.2]'s parity rule forbids. So [§9.5] defines the default by the plan: a filter that directly follows the declaration is applied first, and the rows that pass are checked against each other. Whether a removed row was pruned in the footer, skipped by a row filter or read and dropped then makes no difference, and pruning and pushdown become ordinary rewrites below the declaration. `t.assume_sorted(k).filter(p)` checks exactly what `t.filter(p).assume_sorted(k, check="full")` checks.

**What the default still guarantees.** Every operation above the declaration other than such a filter receives rows that are in the declared order, or the execution raises. A window, an ordered grouping or an as-of join therefore never computes over rows out of order, which is the harm validation exists to prevent. What the default gives up is the report of a violation that lies wholly among rows the filter removes.

**Row-group statistics recover part of that, on every path.** The owner chose the variant that also checks skipped row groups through their statistics. To keep parity it is stated for every row group of the scan, read or not: the footers are read anyway, and a rule about "the skipped ones" would again depend on the path. When a terminal stops early, only the row groups that end at or before the row it stops at are compared; the group it stops inside is left to the row check, because its `min` or `max` may belong to a row the terminal never reaches, and `head(n)` must not fail on a violation after row *n*. It keeps [§9.5]'s own example raising: row groups `[1, 5]` and `[3, 7]` under `filter(r.x >= 6)` fail because 3 sorts before 5, with pruning on or off. The check applies only to a declaration made directly on `read_parquet`: after a filter, a `derive` of the key, a `reverse` or a `sort`, the footers describe other rows, and checking them would raise on tables that are in order. The comparison is stated per direction, on the group's first and last bound in the declared order, and passes over empty groups and groups without exact bounds. A violation found this way is reported at the two row groups compared and names no row: the footers prove an inversion without locating it, and reading rows to locate it would undo the pruning the level exists to keep. Only exact bounds count. A truncated string bound is a bound, not a value of the group, and comparing two of them proves nothing; a float column's statistics omit NaN ([§18]), and LTSeq already discards them as unreliable. For those keys, for a file written without statistics and for a table from memory, the default checks the passing rows only.

**The statistics check makes an error depend on how violating rows are stored, and the contract now says so.** Two row groups can raise where the same rows in one row group, in memory after `collect()`, or after a pickle round trip pass. That is the price of the variant the owner chose, and it has one direction only: statistics report a violation the rows contain and never one they do not, so over rows that satisfy the keys nothing depends on layout. P2 (staged parity) and P6 (splitting into files) each allow this one difference, stated as the statistics' `OrderViolationError` joining or leaving the set of errors an execution may raise, so it also covers an execution where another demanded value fails; neither is weakened for valid data.

**`"none"` is a seventh exception to principle 9, stated as one.** It is the only place where the contract lets a caller trade principle 1 (no silent wrong results) for speed: over rows that violate the keys, the result of every operation applied to the declared table is unspecified and nothing reports it. [§9.5] does not list operations that are safe there. A list would have to name every place an execution may use the order (a removed `sort`, a streamed `asof_join`, a one-pass `group_by`, `distinct` or join), and it would bind the optimizer to it on every path; "everything above the declaration" is the only boundary an implementer can apply without one. The owner confirmed on 2026-12-12 that no operation is guaranteed there, `is_sorted_by` included: the level is for callers who sorted the data elsewhere and want no overhead, and a caller who wants a check calls `is_sorted_by` before declaring. Two things stay fixed: the declared table reads back as stored, and schemas hold. `sort_keys` reports the declaration, which is why [§9.1]'s invariant, ADR 0006's row, the parity rules of [§20.2] and [§21.2] and the properties of [§24.2] now except this case, and only for rows that violate the declaration. `is_sorted_by` directly on such a declaration, for its keys, returns `True` without reading a row; the owner chose that on 2026-12-12 over a version that skipped only the comparison, since a caller who vouches for the order wants no read at all. It is written as the call's defined result, the same on every path, so an error below the declaration that this call never raises is not a parity difference. A check runs only while rows are read, so a stricter declaration below the unchecked one is not checked by this call; it is checked by every call that reads the table, `count()` and `to_arrow()` among them, and the owner accepted that; [§24.2] excludes it once, for every property, instead of in P2, P3, P5 and P7 separately. The owner asked for the level for callers who know their data is sorted. It is not the default, and the exception is confined to data that breaks what the caller vouched for.

**`"full"` stays because it is the only level that reports every violation an execution reads past.** It is D7 as first applied, and its cost is the report's measurement 5: 156 to 604 times today's time on a repeated lookup by the sort key. A caller who needs that guarantee asks for it.

**Only a filter directly above the declaration, with a predicate that reads its own row, is applied first.** A predicate that holds a window expression reads other rows, and applying it before the check would let a violation decide which rows survive and then vanish (`x.shift(1) > x` over `[2, 1]` keeps `[1]`); such a filter ends the chain and receives checked rows, with or without `over`, since the narrower rule can be widened later. A `select` or `derive` between the two keeps the check below the filter, so `t.assume_sorted(k).select(...).filter(p)` checks every row and prunes nothing at the default. Widening the rule to filters that commute with what lies between is possible later, since it only removes checks the narrower rule makes; starting wide and narrowing would turn passing programs into failing ones.

**Decision 5 uses measurements made after the report.** The report's good figures for the row-group merge came from a buffer counted in batches that happened to hold a whole row group. A sweep on the same prototype (#528, first comment) showed that the cost depends on whether the buffer holds one unit's output, 2 to 26 MiB in the inputs measured, that a bound in bytes gives the same result at every batch size where a bound in batches does not, and that CSV read in 1 to 4 MiB chunks through the same merge costs 0.95 to 1.18 times today's time where the report's only CSV schedule cost 2 to 4. The 32 MiB shared budget follows DuckDB, Polars and Arrow, which bound read-ahead with one budget across units and always admit the unit at the head; it sits between DuckDB's 10 MiB and the 64 MiB of the R3 memory test, of which today's plan uses 25 to 33 MiB at 8 to 16 partitions.

**Decisions 2, 3, 7 and 8 follow the report's own reading.** For decision 3 that is a trade across cells, not a minimum in each: at 12 partitions `errors` measured 0.90 to 1.27× without failing rows and up to 1.60× with them, where `select` reached 2.99× and 3.12×, but where 1% of rows demand the fallible operand `errors` is the dearer of the two in ten of the twelve cells, by most in `guard_and_fallible` with failing rows (1.49× against 0.94×). The other two are the pipelines with two fallible operands and failing rows, where `select` is dearer (2.25× against 1.60× for `&`, 1.23× against 1.04× for `|`). For decision 4 the owner kept exactness although compensated windows measured cheaper (1.4–1.6× against 2.0–3.8×), because the prototype finishes every exact row through a big-integer division or square root that the measurement did not separate from accumulation; the exact finish is to be made cheaper before exactness is reconsidered.

### Checks

- This pass changes no code. A budget is a limit the owner accepted, not a measurement: each was set from figures in `benchmarks/m0/REPORT.md` or the sweeps in #528, and not every one is at or above the worst cell it covers. M5's 1.45× is rounded up from a measured 1.43×. Decision 6's export target is below what m6 measured: decoding plain strings at the scan cost 1.02 to 1.12× on `all_columns.to_arrow` and 1.2 to 1.3× on `url_title.to_arrow` at 12 partitions, so M18 has to close that gap or bring the target back to the owner. Decision 4's 1.3× for a rolling `sum` is the report's reading; its latest run measured 1.28 to 1.43× and did not find why earlier runs gave 1.14 to 1.20×. Nothing was measured for this record.
- The `"stats"` level has no prototype. Its rule was checked against [§9.5]'s example and the cases now in O4 by reasoning only.
- The shared byte budget of decision 5 was not measured: the prototype bounds each unit separately.
- Every `[§N]` reference in the modules this pass changed resolves to a heading.
- The review of this record's pull request (#529, 2026-12-12) found the first wording of [§9.5] inconsistent with O4, P2, P3, P5, P6, P7, [§9.1], [§20.2], [§21.2] and ADR 0006's row, its statistics comparison wrong for a descending key and for the row group a terminal stops inside, and its filter-first rule unsafe for a window predicate; it also found that a violation proved by statistics had no position to report, and that the advice to filter first promised a check the default and `"none"` do not make. The text above and the contract are as corrected.

### Earlier records this pass changes

- [Deliverable Q]'s Accepted table: D7 (strict checking, no pruning below the declaration) is modified to the three levels of `check`, and D9 is applied. Its Deferred table: OD-W is settled, exact. Q is kept as written, with a pointer under its Deferred table.
- [Deliverable J] and [Deliverable K] applied D7's strict rule and recorded V10. They stay as written.
- [Deliverable D]'s decision on declared order, the trade-off record's two rows on validating a declared order and its three rule rows that name `assume_sorted`, and the impact map's rows M0 and M3 ([Deliverable G]) now state the levels.
- [Deliverable S] kept OD-W "as written, pending the owner's answer to the M0 report's question 4". That answer is decision 4.

### Open

- **The default level's cost and its statistics rule** (#528 E1). The statistics rule covers the first key only and a declaration made directly on `read_parquet`, and a filter separated from the declaration by a `select` prunes nothing. Both should be revisited with a prototype.
- **Experiments the budgets wait for** (#528): the shared read-ahead budget, nested error masks, a fallible sort key, a cheaper exact finish, a leaner accumulator for many groups, dictionary and run-end-encoded columns, windowed quantiles. A result above its budget comes back to the owner before the item continues.
- **Measurements M0 never covered** (#528, second list), among them the cost of a join that keeps left order ([§12.1]) and of the commitments together.
- Every row is a specification until its M item implements it.

<!-- v0.5-modular:footer -->

---

Previous: [Temporal follow-ups (T)](temporal-follow-up-closure.md) · [Index](../../README.md)

<!-- /v0.5-modular:footer -->

<!-- v0.5-modular:links -->

[§1.3]: ../../contract/overview.md#13-design-principles
[§1.4]: ../../contract/overview.md#14-relation-to-earlier-decisions
[§9.1]: ../../contract/ordering.md#91-order-state
[§9.5]: ../../contract/ordering.md#95-assume_sorted
[§9.6]: ../../contract/ordering.md#96-is_sorted_by
[§12.1]: ../../contract/joins-and-sets.md#121-join
[§14.2]: ../../contract/aggregation.md#142-aggregate-expressions
[§18]: ../../contract/numeric-null-temporal.md#18-null-nan-and-boolean-logic
[§20.2]: ../../contract/errors-and-performance.md#202-stages
[§21.1]: ../../contract/errors-and-performance.md#211-materialization
[§21.2]: ../../contract/errors-and-performance.md#212-fast-paths
[§22]: ../../contract/api-reference.md#22-complete-canonical-api-reference
[§24.2]: ../../contract/acceptance.md#242-properties
[Deliverable D]: ../decisions.md#d-decisions-on-the-eleven-open-semantic-issues
[Deliverable G]: ../impact-map.md#g-implementation-impact-map
[Deliverable J]: review-gate.md#j-api-review-gate
[Deliverable K]: review-gate.md#k-contract-closure-pass
[Deliverable Q]: owner-decision-closure.md#q-owner-decision-closure
[Deliverable S]: numeric-follow-up-closure.md#s-numeric-follow-ups

<!-- /v0.5-modular:links -->
