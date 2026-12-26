# Demo A: returns, moving averages and drawdown per symbol

[`time_series.py`](time_series.py) computes, for three symbols' daily closes,
the daily return, 5- and 20-day moving averages, 20-day volatility, the
running peak and drawdown, and the days the 5-day average crosses above the
20-day one (a "golden cross"). It then summarizes each symbol.

This is familiar ground. pandas and Polars express the same pipeline in about
as many lines, shown below. What the demo shows is that SeqFrame does it
correctly: the order is declared once with `sort("sym", "day")`, each window
stays inside its symbol through `partition_by="sym"`, and the filtered golden
crosses come back in that order without a second sort.

## The pipeline

```python
def indicators(prices: SeqFrame) -> SeqFrame:
    return (
        prices.sort("sym", "day")
        .derive(lambda r: {
            "ret": r.close.diff(1, partition_by="sym") / r.close.shift(1, partition_by="sym"),
            "ma_5": r.close.rolling(5, partition_by="sym").mean(),
            "ma_20": r.close.rolling(20, partition_by="sym").mean(),
            "peak": r.close.cum_max(partition_by="sym"),
        })
        .derive(lambda r: {
            "vol_20": r.ret.rolling(20, partition_by="sym").std(),
            "dd": r.close / r.peak - 1,
            "golden": (r.day >= 20)
            & (r.ma_5 > r.ma_20)
            & (r.ma_5.shift(1, partition_by="sym") <= r.ma_20.shift(1, partition_by="sym")),
        })
    )

crosses = ind.filter(lambda r: r.golden).select("sym", "day", "close", "ma_5", "ma_20")
summary = ind.group_by("sym").agg(
    days=lambda g: g.close.count(),
    max_drawdown=lambda g: g.dd.min(),
    worst_day=lambda g: g.ret.min(),
    vol=lambda g: g.ret.std(),
).sort("sym")
```

`rolling(n)` covers the current row and up to `n - 1` preceding rows of the
same symbol, so the first days of a symbol average fewer rows; the golden
cross ignores the first 20 days for that reason. `group_by()` returns its
groups in no particular order, so the summary is sorted.

The return is written as `diff / shift` because `pct_change()` takes no
`partition_by` yet: on the whole table it would compare each symbol's first
day with the previous symbol's last.

## Output

`python examples/launch/time_series.py` prints:

```text
last three days of CCC:
+-----+-----+--------+---------+---------+--------+---------+
| sym | day | close  | ret     | ma_5    | vol_20 | dd      |
+-----+-----+--------+---------+---------+--------+---------+
| CCC | 247 | 141.45 | 0.0186  | 139.532 | 0.0235 | -0.0442 |
| CCC | 248 | 142.89 | 0.0102  | 140.322 | 0.0232 | -0.0345 |
| CCC | 249 | 142.53 | -0.0025 | 141.01  | 0.0232 | -0.0369 |
+-----+-----+--------+---------+---------+--------+---------+

golden crosses: 21
+-----+-----+--------+---------+---------+
| sym | day | close  | ma_5    | ma_20   |
+-----+-----+--------+---------+---------+
| AAA | 30  | 101.31 | 99.736  | 99.0995 |
| AAA | 58  | 99.32  | 97.192  | 96.011  |
| AAA | 84  | 90.47  | 87.782  | 86.795  |
| AAA | 101 | 91.81  | 90.372  | 89.8245 |
| AAA | 123 | 96.97  | 94.168  | 94.15   |
| AAA | 150 | 108.15 | 107.034 | 106.898 |
+-----+-----+--------+---------+---------+

+-----+------+--------------+-----------+--------+
| sym | days | max_drawdown | worst_day | vol    |
+-----+------+--------------+-----------+--------+
| AAA | 250  | -0.2296      | -0.0543   | 0.0204 |
| BBB | 250  | -0.3606      | -0.0541   | 0.0204 |
| CCC | 250  | -0.1514      | -0.0686   | 0.0195 |
+-----+------+--------------+-----------+--------+
```

The script rounds floats to four places for display. The moving averages are
computed with a sliding sum and can differ from the exact average in the last
digits (`139.5320000000002` instead of `139.532`), so round them before
showing or comparing them for equality.

## pandas and Polars

The same indicators in pandas. `py-seqframe/tests/test_launch_demos.py` checks
SeqFrame against the same computation in pandas, row for row, to 1e-9 relative:

```python
df = prices.sort_values(["sym", "day"]).reset_index(drop=True)
g = df.groupby("sym").close
df["ret"] = g.pct_change()
df["ma_5"] = g.transform(lambda s: s.rolling(5, min_periods=1).mean())
df["ma_20"] = g.transform(lambda s: s.rolling(20, min_periods=1).mean())
df["dd"] = df.close / g.cummax() - 1
df["vol_20"] = df.groupby("sym").ret.transform(lambda s: s.rolling(20, min_periods=1).std())
prev = df.groupby("sym")[["ma_5", "ma_20"]].shift()
df["golden"] = (df.day >= 20) & (df.ma_5 > df.ma_20) & (prev.ma_5 <= prev.ma_20)
summary = df.groupby("sym").agg(days=("close", "count"), max_drawdown=("dd", "min"),
                                worst_day=("ret", "min"), vol=("ret", "std"))
```

And in Polars:

```python
ind = (
    pl.read_parquet("prices.parquet").sort("sym", "day")
    .with_columns(
        ret=pl.col("close").pct_change().over("sym"),
        ma_5=pl.col("close").rolling_mean(5, min_samples=1).over("sym"),
        ma_20=pl.col("close").rolling_mean(20, min_samples=1).over("sym"),
        dd=pl.col("close") / pl.col("close").cum_max().over("sym") - 1,
    )
    .with_columns(
        vol_20=pl.col("ret").rolling_std(20, min_samples=1).over("sym"),
        golden=(pl.col("day") >= 20) & (pl.col("ma_5") > pl.col("ma_20"))
        & (pl.col("ma_5").shift(1).over("sym") <= pl.col("ma_20").shift(1).over("sym")),
    )
)
```

Both give the same 21 golden crosses and the same summary on this data
(pandas 3, Polars 2.2). Neither is longer than the SeqFrame version, and
both read more naturally to someone who already knows them; SeqFrame has no
advantage here beyond keeping the order it was given.
