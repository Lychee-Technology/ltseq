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
| 1 | D7, M3 | `assume_sorted` takes `check`, with three levels: `"stats"`, the default, which keeps pruning; `"full"`, the rule D7 first applied; `"none"`, where the caller vouches for the order | Full scan 1.8×. `"full"` on a sort-key lookup has no bound (156–604× measured), being opt-in. `"stats"` on that lookup is unmeasured (#528 E1) | [§9.5] rewritten; principle 9 gains a seventh exception ([§1.3]); O4, P2 |
| 2 | D10a, M16 | A sort, grouping or aggregate key is classified by its operand types, and one that cannot fail keeps today's pushdown. Proving more keys infallible from statistics is deferred | None where the key cannot fail by type. No bound where it can; users filter first (#528 E2) | None: [§20.2] already forbids only a rewrite that leaves a fallible key unevaluated |
| 3 | D10, M16 | Errors are kept as masks (the report's `errors` strategy) | Within noise without failing rows; 1.6× with them, for one `&` or `\|`. Nesting is priced as M16's first step (#528 E3) | None |
| 4 | OD-W, M4 and M13 | Window statistics stay exact, rounded once. Statistics over many groups get no budget exception; a leaner accumulator comes first | Rolling `sum` 1.3×, `mean` 2.3×, `std` 3.8×, to be lowered by a cheaper exact finish (#528 E4). Global `var`, `std`, `cov`, `corr` 2.0×; `sum` and `mean` 4.1×, about 12 ms per 10M rows. Few groups 1.9×. Many groups undecided (#528 E5) | None: [§14.2] is kept |
| 5 | M1 | A budget per reader. The merge that restores file order bounds its read-ahead in bytes: one budget of 32 MiB shared by the units in flight, with the unit at the head always admitted; `target_partitions + 2` units in flight; CSV read in 4 MiB chunks through the same merge | Parquet 1.2× and CSV 1.2× at the CPU count, where one unit's output fits the budget; a unit that does not fit may cost up to 1.7× and is documented, not budgeted | None: [§21.1] bounds memory and names no value |
| 6 | M18 | `string_view` is normalized at the scan. Choosing by estimated selectivity is not pursued | 1.3× on a pipeline that filters or groups most of its strings; no slower than today on an export | None |
| 7 | M6 | The guarded fallback: a row is computed in 128 bits and again in 256 where its rescaling overflows. `%` goes through the same intermediate as `/` | `/` 1.1× and `%` 1.3× on rows that fit; rows that need 256 bits, which raise today, 2.6× and 4.1× | None |
| 8 | M13 | The exact `quantile`'s budget is `percentile_cont`'s time and memory. A quantile over a window is priced before M13 decides whether to include it (#528 E8) | 1.0× `percentile_cont` | None so far; dropping a windowed quantile would be one |
| – | M5 | No question covered checked integer arithmetic; the owner accepted the report's worst cell as its budget | 1.45× (a grouped `sum` over 100,000 groups at 1M rows); within noise for `+ - *` | None |

### Judgment

**The default level is defined by the plan, not by what the scan happened to skip.** The owner asked for a default that keeps pruning. The obvious wording, "check the rows that are read", would make an error appear or disappear with the execution path: the same file raises when a row group is read and passes when statistics prune it, which [§20.2]'s parity rule forbids. So [§9.5] defines the default by the plan: a filter that directly follows the declaration is applied first, and the rows that pass are checked against each other. Whether a removed row was pruned in the footer, skipped by a row filter or read and dropped then makes no difference, and pruning and pushdown become ordinary rewrites below the declaration. `t.assume_sorted(k).filter(p)` checks exactly what `t.filter(p).assume_sorted(k, check="full")` checks.

**What the default still guarantees.** Every operation above the declaration other than such a filter receives rows that are in the declared order, or the execution raises. A window, an ordered grouping or an as-of join therefore never computes over rows out of order, which is the harm validation exists to prevent. What the default gives up is the report of a violation that lies wholly among rows the filter removes.

**Row-group statistics recover part of that, on every path.** The owner chose the variant that also checks skipped row groups through their statistics. To keep parity it is stated for every row group of the scan, read or not: the footers are read anyway, and a rule about "the skipped ones" would again depend on the path. It keeps [§9.5]'s own example raising: row groups `[1, 5]` and `[3, 7]` under `filter(r.x >= 6)` fail because 3 sorts before 5, with pruning on or off. Only exact bounds count. A truncated string bound is a bound, not a value of the group, and comparing two of them proves nothing; a float column's statistics omit NaN ([§18]), and LTSeq already discards them as unreliable. For those keys, for a file written without statistics and for a table from memory, the default checks the passing rows only.

**`"none"` is a seventh exception to principle 9, stated as one.** It is the only place where the contract lets a caller trade principle 1 (no silent wrong results) for speed: over data that violates the keys, an operation that depends on the order returns an unspecified result and nothing reports it. The owner asked for it for callers who know their data is sorted. It is not the default, and the exception is confined to data that breaks what the caller vouched for.

**`"full"` stays because it is the only level that reports every violation an execution reads past.** It is D7 as first applied, and its cost is the report's measurement 5: 156 to 604 times today's time on a repeated lookup by the sort key. A caller who needs that guarantee asks for it.

**Only a filter directly above the declaration is applied first.** A `select` or `derive` between the two keeps the check below the filter, so `t.assume_sorted(k).select(...).filter(p)` checks every row and prunes nothing at the default. Widening the rule to filters that commute with what lies between is possible later, since it only removes checks the narrower rule makes; starting wide and narrowing would turn passing programs into failing ones.

**Decision 5 uses measurements made after the report.** The report's good figures for the row-group merge came from a buffer counted in batches that happened to hold a whole row group. A sweep on the same prototype (#528, first comment) showed that the cost depends on whether the buffer holds one unit's output, 2 to 26 MiB in the inputs measured, that a bound in bytes gives the same result at every batch size where a bound in batches does not, and that CSV read in 1 to 4 MiB chunks through the same merge costs 0.95 to 1.18 times today's time where the report's only CSV schedule cost 2 to 4. The 32 MiB shared budget follows DuckDB, Polars and Arrow, which bound read-ahead with one budget across units and always admit the unit at the head; it sits between DuckDB's 10 MiB and the 64 MiB of the R3 memory test, of which today's plan uses 25 to 33 MiB at 8 to 16 partitions.

**Decisions 2, 3, 7 and 8 follow the report's own reading.** Each picks the strategy the report measured as cheapest in every cell. For decision 4 the owner kept exactness although compensated windows measured cheaper (1.4–1.6× against 2.0–3.8×), because the prototype finishes every exact row through a big-integer division or square root that the measurement did not separate from accumulation; the exact finish is to be made cheaper before exactness is reconsidered.

### Checks

- This pass changes no code. Every budget is a figure from `benchmarks/m0/REPORT.md` or from the sweeps in #528; none was measured for this record.
- The `"stats"` level has no prototype. Its rule was checked against [§9.5]'s example and the cases now in O4 by reasoning only.
- The shared byte budget of decision 5 was not measured: the prototype bounds each unit separately.
- Every `[§N]` reference in the modules this pass changed resolves to a heading.

### Earlier records this pass changes

- [Deliverable Q]'s Accepted table: D7 (strict checking, no pruning below the declaration) is modified to the three levels of `check`, and D9 is applied. Its Deferred table: OD-W is settled, exact. Q is kept as written, with a pointer under its Deferred table.
- [Deliverable J] and [Deliverable K] applied D7's strict rule and recorded V10. They stay as written.
- [Deliverable D]'s decision on declared order, the trade-off record's two rows on validating a declared order and its three rule rows that name `assume_sorted`, and the impact map's rows M0 and M3 ([Deliverable G]) now state the levels.
- [Deliverable S] kept OD-W "as written, pending the owner's answer to the M0 report's question 4". That answer is decision 4.

### Open

- **The default level's cost and its statistics rule** (#528 E1). The rule for several keys, descending keys and NULL placement is stated for the first key only, and a filter separated from the declaration by a `select` prunes nothing. Both should be revisited with a prototype.
- **Experiments the budgets wait for** (#528): the shared read-ahead budget, nested error masks, a fallible sort key, a cheaper exact finish, a leaner accumulator for many groups, dictionary and run-end-encoded columns, windowed quantiles. A result above its budget comes back to the owner before the item continues.
- **Measurements M0 never covered** (#528, second list), among them the cost of a join that keeps left order ([§12.1]) and of the commitments together.
- Every row is a specification until its M item implements it.

<!-- v0.5-modular:footer -->

---

Previous: [Temporal follow-ups (T)](temporal-follow-up-closure.md) · [Index](../../README.md)

<!-- /v0.5-modular:footer -->

<!-- v0.5-modular:links -->

[§1.3]: ../../contract/overview.md#13-design-principles
[§9.5]: ../../contract/ordering.md#95-assume_sorted
[§12.1]: ../../contract/joins-and-sets.md#121-join
[§14.2]: ../../contract/aggregation.md#142-aggregate-expressions
[§18]: ../../contract/numeric-null-temporal.md#18-null-nan-and-boolean-logic
[§20.2]: ../../contract/errors-and-performance.md#202-stages
[§21.1]: ../../contract/errors-and-performance.md#211-materialization
[Deliverable D]: ../decisions.md#d-decisions-on-the-eleven-open-semantic-issues
[Deliverable G]: ../impact-map.md#g-implementation-impact-map
[Deliverable J]: review-gate.md#j-api-review-gate
[Deliverable K]: review-gate.md#k-contract-closure-pass
[Deliverable Q]: owner-decision-closure.md#q-owner-decision-closure
[Deliverable S]: numeric-follow-up-closure.md#s-numeric-follow-ups

<!-- /v0.5-modular:links -->
