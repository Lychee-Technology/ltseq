# pyright: reportUnnecessaryTypeIgnoreComment=true
"""Window and aggregate methods take their value either way, options by keyword.

The engine binds `n`, `window`, `p` and `k` by position or by name, takes
default= and partition_by= by keyword only, and refuses anything else (#536).
The stubs agree, and each refused call below carries an ignore for the error it
has to produce; if the stubs start accepting it, pyright reports the ignore as
unnecessary and this check fails.
"""

from seqframe import SeqFrame, rank

t = SeqFrame.from_rows([{"user": "a", "ts": 1}, {"user": "a", "ts": 2}]).sort("ts")

shifted = t.derive(prev=lambda r: r.ts.shift(1, partition_by="user"))
defaulted = t.derive(prev=lambda r: r.ts.shift(1, default=0, partition_by="user"))
diffed = t.derive(gap=lambda r: r.ts.diff(1, partition_by=r.user))
rolled = t.derive(avg=lambda r: r.ts.rolling(2, partition_by="user").mean())
chained = t.derive(prev=lambda r: r.ts.rolling(2).mean().shift(1, partition_by="user"))
ranked = t.derive(rk=lambda r: rank().over(partition_by="user", order_by="ts"))
by_name = t.derive(
    prev=lambda r: r.ts.shift(n=2, default=0),
    gap=lambda r: r.ts.diff(n=2, partition_by="user"),
    avg=lambda r: r.ts.rolling(window=2).mean().shift(n=1),
    total=lambda r: r.ts.cum_sum(partition_by="user"),
)
aggregated = t.agg(p90=lambda g: g.ts.percentile(p=0.9), top=lambda g: g.ts.top_k(k=2))


def positional_keywords(t: SeqFrame) -> None:
    t.derive(v=lambda r: r.ts.shift(1, 0))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.shift(1, None, "user"))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.diff(1, "user"))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.rolling(2, "user").mean())  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.rolling(2).mean().shift(1, 0))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.rolling(2).mean().shift(1, None, "user"))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.cum_sum("user"))  # pyright: ignore[reportCallIssue]


def unknown_keywords(t: SeqFrame) -> None:
    t.derive(v=lambda r: r.ts.shift(periods=2))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.diff(periods=2))  # pyright: ignore[reportCallIssue]
    t.derive(v=lambda r: r.ts.cum_sum(by="user"))  # pyright: ignore[reportCallIssue]
    t.agg(v=lambda g: g.ts.percentile(q=0.9))  # pyright: ignore[reportCallIssue]
    t.agg(v=lambda g: g.ts.top_k(n=2))  # pyright: ignore[reportCallIssue]
    t.agg(v=lambda g: g.ts.sum(where=True))  # pyright: ignore[reportCallIssue]
