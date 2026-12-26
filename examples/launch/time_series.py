#!/usr/bin/env python3
"""Demo A: per-symbol time-series indicators on daily closes.

Returns, 5- and 20-day moving averages, 20-day volatility, the running peak
and drawdown, and golden-cross events (the 5-day average crossing above the
20-day one), per symbol, in one lazy SeqFrame pipeline. The page next to this
script, time_series.md, shows the pandas equivalent.
"""

import random

from seqframe import SeqFrame


def make_prices(n_days=250, syms=("AAA", "BBB", "CCC"), seed=7):
    """Synthetic daily closes: a random walk per symbol, rounded to cents."""
    rng = random.Random(seed)
    cols = {"sym": [], "day": [], "close": []}
    for sym in syms:
        px = 100.0
        for day in range(n_days):
            px = max(1.0, px * (1 + rng.gauss(0.0003, 0.02)))
            cols["sym"].append(sym)
            cols["day"].append(day)
            cols["close"].append(round(px, 2))
    return cols


def indicators(prices: SeqFrame) -> SeqFrame:
    """One row per (sym, day) with the indicators, in (sym, day) order."""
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


def golden_crosses(ind: SeqFrame) -> SeqFrame:
    """Days the 5-day average closed above the 20-day one for the first time
    in a run. The rows keep the (sym, day) order sort() declared: no re-sort."""
    return ind.filter(lambda r: r.golden).select("sym", "day", "close", "ma_5", "ma_20")


def summary(ind: SeqFrame) -> SeqFrame:
    """One row per symbol. group_by() returns groups in no particular order,
    so the result is sorted by symbol."""
    return (
        ind.group_by("sym")
        .agg(
            days=lambda g: g.close.count(),
            max_drawdown=lambda g: g.dd.min(),
            worst_day=lambda g: g.ret.min(),
            vol=lambda g: g.ret.std(),
        )
        .sort("sym")
    )


def report(prices: SeqFrame):
    ind = indicators(prices)
    return ind, golden_crosses(ind), summary(ind)


def rounded(table: SeqFrame, digits: int = 4) -> SeqFrame:
    """Round every float column for display. A moving average computed with a
    sliding sum can differ from the exact value in its last digits."""
    floats = [name for name, kind in table.schema.items() if kind.startswith("float")]
    return table.derive(lambda r: {name: getattr(r, name).round(digits) for name in floats})


if __name__ == "__main__":
    ind, crosses, per_sym = report(SeqFrame.from_dict(make_prices()))
    print("last three days of CCC:")
    rounded(ind.select("sym", "day", "close", "ret", "ma_5", "vol_20", "dd").tail(3)).show()
    print("golden crosses:", crosses.count())
    rounded(crosses).show(6)
    rounded(per_sym).show()
