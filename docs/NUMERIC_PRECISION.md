# Numeric precision

What SeqFrame's numbers guarantee today, what exact results were measured to cost, what was decided, and what to do if you need more precision than the package gives.

Written on 2026-12-24, after the decisions it records. The behavior was checked on the published 0.1.0 wheel (Linux x86-64, pyarrow 25.0.1). The [Chinese version](NUMERIC_PRECISION.cn.md) says the same.

## In short

- Float results are ordinary `float64` results. For data of similar magnitude the error is around the 16th digit, and most analysis needs nothing more.
- Three cases are wrong by far more than that, without an error: a rolling window over values of very different size, a sum that cancels large values, and an integer or `decimal128` sum that overflows.
- If those can occur in your data, use decimal columns or compute the last step exactly in Python. [Options](#if-you-need-more-precision) lists the ways that work today.

## What you get today

| Operation | Result |
|---|---|
| Float `sum`, `mean` | `float64`, rounded at each addition. The result depends on the order in which partitions are added: 15 reads of one 200,000-row sum gave 3 different values, all within 5e-16 of the exact one (relative) |
| Float `sum` with cancellation | `sum` of `[1e16, 1.0, -1e16]` is `0.0`; the exact sum is `1.0` |
| Float `rolling(n)` | The window adds the new value and subtracts the old one, so an error stays in it. `rolling(2).sum()` over `[1e16, 1, 1, 1]` ends in `0.0, 0.0`; the exact values are `2.0, 2.0`. `mean` and `std` have the same problem, and `std` can become `NaN` |
| `median` | Selected from all values, not approximated |
| `percentile(p)` | An approximation (t-digest). The 0.25 percentile of 1 to 10 is `3.0`, where linear interpolation gives `3.25` |
| Integer `+ - *`, `sum`, `cum_sum`, `diff`, rolling sum | Exact until `int64` overflows, then wraps to a wrong value without an error |
| Decimal `sum`, `cum_sum`, `rolling(n).sum()` | Exact while the result fits. Beyond the range of `decimal128` all three wrap without an error |
| Decimal `/`, `mean` | A decimal with a fixed number of digits: `1/3` on scale-2 columns is `0.333333`. `/` raises when an intermediate value overflows, even if the result would fit |
| Decimal `var`, `std`, `percentile` | Computed in `float64` |
| `time64[ns]` in `to_dicts`, iteration, `fold` | Cut to microseconds without an error (#567) |

## What exact results cost

M0 built prototypes to price exact arithmetic before anyone implemented it. The figures are run time as a multiple of the ordinary computation, on 10 million rows in memory with DataFusion 55, across 1 to 12 partitions (1 to 8 in the last two rows). The first five rows and the last two come from different machines, so compare a row with 1.0, not with another row. [The report](../benchmarks/m0/REPORT.md) has every cell and its caveats.

| Computation | Exact, rounded once |
|---|---|
| Checked integer `+ - *`; grouped `sum` | no measurable cost; up to 1.43× over 100,000 groups |
| Float `sum`, `mean` over the whole table | 1.2 to 4.1×, about 12 ms more per 10M rows |
| Float `var`, `std`, `corr`; `cov` | 0.9 to 1.4×; 1.4 to 2.0× |
| Float statistics per group | 1.7 to 1.9× over 5 groups; 3.1 to 4.9× and nearly three times the memory over 100,000 groups |
| Rolling `sum` / `mean` / `std` | 1.3× / 2.0 to 2.3× / 3.3 to 3.8× |
| Decimal `/` and `%`, going to 256 bits only on the rows that need it | 1.0 to 1.1× and 1.1 to 1.3×; the rows that need it take 2 to 4× |
| Quantile | as fast as DataFusion's `percentile_cont`; against today's `percentile`, faster over many groups and on one partition, 1.2 to 1.8× slower over the whole table on 4 and 8 |

Exactness is therefore cheap for integers, decimals and quantiles. It is expensive for rolling `mean` and `std` and for float statistics over many groups.

Compensated summation, a common middle way, cost 1.1 to 1.6× on windows. It is not exact, and on whole-table aggregates it was slower than the exact method.

## What was decided

- **The current package does not compute exact float statistics.** The 0.3.0 preview keeps the behavior above.
- **v0.5 still specifies exact results** ([contract §14.2](proposals/v0.5/contract/aggregation.md#142-aggregate-expressions)). The owner kept that on 2026-12-11 with a [cost budget per operation](proposals/v0.5/review/history/m0-budget-closure.md). Two parts wait for cheaper designs (#528): rolling statistics and statistics over many groups. This page changes nothing in the contract.
- **The prototypes were removed on 2026-12-10** (#486, PR #489). Their numbers had served the decision, and more than 7,000 lines of Rust had to keep compiling on every change. Commit `5fb8160` is the last that has them.
- **0.3.0 accepts integer overflow, `decimal128` sum overflow and the rolling float error** ([owner decision](https://github.com/seqframe/seqframe/issues/333#issuecomment-8023635526)) as [known limitations](reference/limitations.md#integer-overflow). #502 and #501 correct them in v0.5.
- **`time64[ns]` truncation is accepted for 0.3.0** ([owner decision](https://github.com/seqframe/seqframe/issues/333#issuecomment-8016638981)). It needs values finer than a microsecond, and the exact value stays readable through `to_arrow()`. v0.5 raises an error instead.
- **Release checks record only what can decide something.** PR #595 would have printed, in each of the nine release cells, which rows `head` returns from a table without a declared order. No two cells printed the same rows, and nothing says which would be right, so the PR was closed on 2026-12-24. The suite already asserts what does have to hold.

The rule behind removing the prototypes, the `time64[ns]` decision and closing #595: extra precision, in a result or in the evidence for it, has to change a decision or a user's outcome to be worth its upkeep.

## If you need more precision

Start with the first option that covers your case.

**1. Money and other decimal quantities: use a decimal column.** `sum`, `cum_sum` and rolling sums are then exact and do not depend on row order.

```python
import pyarrow as pa
from decimal import Decimal
from seqframe import SeqFrame

amount = pa.array([Decimal("1.10"), Decimal("2.20")], pa.decimal128(20, 2))
t = SeqFrame.from_arrow(pa.table({"g": [1, 1], "amount": amount}))
t.group_by("g").agg(total=lambda g: g.amount.sum())   # 3.30, exactly
```

- Build the column from strings, `Decimal` values or integers. `read_csv` reads `1.10` as `float64`, so read such a file with pyarrow and give the column a decimal type.
- An expression that mixes a decimal column with a float literal returns `float64`. Write `Decimal("1.1")`, not `1.1`.
- If a sum could pass 38 digits, use `pa.decimal256(60, s)`: `decimal128` wraps there without an error.

**2. Integers that may overflow: cast them to a decimal first.** Cast the column with `pa.decimal128(38, 0)` in pyarrow before `from_arrow`.

**3. An exact float sum or mean: finish in Python.** Let SeqFrame filter and group, then round once with `math.fsum`. This converts every remaining value to a Python float, so reduce the data first.

```python
import math

math.fsum(t.to_arrow()["x"].to_pylist())
t.to_pandas().groupby("g")["x"].agg(math.fsum)
```

**4. The same float sum on every read, not necessarily the exact one: cast to a decimal.** `pa.decimal128(38, 20)` keeps 20 decimal places and 18 digits before the point. Each value is rounded once in the cast; the sum then adds nothing to that error and does not depend on order.

**5. A rolling float sum over values of very different size.** Use a decimal column. For a short window, add the shifted columns instead, which subtracts nothing: `r.x + r.x.shift(1)` equals `rolling(2).sum()`, except that the first row is NULL.

**6. An exact percentile.** `np.quantile(t.to_arrow()["x"].to_numpy(), 0.9)` interpolates between the two nearest values. It holds the whole column in memory.

**7. Decimal division that raises on overflow, or more digits in the quotient.** Give the columns a smaller scale, or `decimal256`. For full control, divide the exported `Decimal` values in Python under `decimal.localcontext()`.

**8. A running value in exact arithmetic.** `fold` carries any Python object as its state, such as a `Decimal`. It calls Python for every row, so it is much slower than `cum_sum` on a decimal column, which is also exact.

**9. Nanoseconds in a `time64[ns]` column.** Read them through `to_arrow()`, or cast the column to `int64` in pyarrow.

If none of these fits, open an issue that gives the data's range, the operation, the error you can accept and the time you can spend. A real case can move the work forward: float statistics and quantiles are #510, windows #501, checked integers and decimals #502, decimal division #503. The prototypes at `5fb8160` show one way to do it. They were written to measure cost and are not ready to ship.
