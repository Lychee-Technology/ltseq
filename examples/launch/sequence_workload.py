#!/usr/bin/env python3
"""Demo C: one reproducible click-log workload, three queries.

The data is a synthetic click log written as one Parquet file sorted by
(userid, eventtime). Q1 counts the top pages, a plain aggregation and the
control query: it needs no order, and SeqFrame is not expected to beat a SQL
engine on it. Q2 counts 30-minute sessions; Q3 counts strict
product -> cart -> checkout runs per user. No timings are taken.

Usage: sequence_workload.py [PATH] [N_USERS]. Without PATH the file is
written to a temporary directory and removed afterwards.
"""

import random
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from seqframe import SeqFrame, if_else

SITE = "http://shop.example"
GAP = 1800  # seconds without a click that end a session

NEXT = {
    "/home": ["/search", "/product/", "/help", "/cart"],
    "/search": ["/product/", "/search", "/home"],
    "/product/": ["/cart", "/product/", "/search"],
    "/cart": ["/checkout", "/product/", "/home"],
    "/checkout": ["/home", "/search"],
    "/help": ["/home", "/checkout"],
}


def make_hits(n_users=10_000, seed=1) -> pa.Table:
    """Synthetic clicks, sorted by (userid, eventtime)."""
    rng = random.Random(seed)
    uid, ts, url = [], [], []
    for user in range(n_users):
        t, page = rng.randrange(86_400), "/home"
        for _ in range(rng.randrange(2, 40)):
            uid.append(user)
            ts.append(t)
            url.append(SITE + page + (str(rng.randrange(50)) if page == "/product/" else ""))
            t += rng.randrange(1, 900) if rng.random() < 0.9 else rng.randrange(1_801, 20_000)
            page = rng.choice(NEXT[page])
    return pa.table({"userid": uid, "eventtime": ts, "url": url})


def write_hits(path, n_users=10_000, seed=1, row_group_size=65_536) -> int:
    hits = make_hits(n_users, seed)
    pq.write_table(hits, path, row_group_size=row_group_size)
    return hits.num_rows


def q1_top_pages(t: SeqFrame, n=5) -> list[dict]:
    """The n most visited URLs, ties broken by URL."""
    return (
        t.agg(by=lambda r: r.url, hits=lambda g: g.url.count())
        .sort("hits", "url", desc=[True, False])
        .slice(0, n)
        .to_dicts()
    )


def q2_sessions(t: SeqFrame) -> int:
    """Sessions: a user's first click, or a click after 30 idle minutes,
    starts one. t must be in (userid, eventtime) order."""
    return (
        t.derive(new=lambda r: if_else(
            r.userid.shift(1).is_null()
            | (r.userid != r.userid.shift(1))
            | (r.eventtime - r.eventtime.shift(1) > GAP),
            1,
            0,
        ))
        .cum_sum("new")
        .group_ordered(lambda r: r.new_cumsum)
        .first()
        .count()
    )


def q3_funnel(t: SeqFrame) -> int:
    """Product page, then cart, then checkout, on three consecutive clicks
    of one user. t must be in (userid, eventtime) order."""
    return t.search_pattern_count(
        lambda r: r.url.s.starts_with(SITE + "/product/"),
        lambda r: r.url.s.starts_with(SITE + "/cart"),
        lambda r: r.url.s.starts_with(SITE + "/checkout"),
        partition_by="userid",
    )


def run(path, n_users=10_000):
    print("rows:", write_hits(path, n_users))
    # The file is already in (userid, eventtime) order: declare it, don't sort.
    hits = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")
    print("Q1 top pages:")
    for row in q1_top_pages(hits):
        print(f"  {row['hits']:>6}  {row['url']}")
    print("Q2 sessions:", q2_sessions(hits))
    print("Q3 product -> cart -> checkout:", q3_funnel(hits))


if __name__ == "__main__":
    users = int(sys.argv[2]) if len(sys.argv) > 2 else 10_000
    if len(sys.argv) > 1:
        run(sys.argv[1], users)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            run(Path(tmp) / "hits.parquet", users)
