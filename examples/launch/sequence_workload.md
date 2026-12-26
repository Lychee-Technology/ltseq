# Demo C: top pages, sessions and a funnel on a sorted Parquet click log

[`sequence_workload.py`](sequence_workload.py) writes a reproducible
synthetic click log, about 200,000 rows of `(userid, eventtime, url)` from
10,000 users, as one Parquet file sorted by `userid` and `eventtime`. It then
runs three queries on it:

- **Q1, top pages.** The five most visited URLs. This is a plain
  aggregation that needs no order. It is the control query: a SQL engine such
  as DuckDB is expected to beat SeqFrame on it.
- **Q2, sessions.** How many 30-minute sessions there are.
- **Q3, a funnel.** How often a product page, the cart and the checkout are
  a user's three consecutive clicks.

The demo takes no timings and makes no performance claim. Run it with a path
to keep the file, and a user count to change its size:
`python examples/launch/sequence_workload.py hits.parquet 50000`.

## The code

```python
hits = SeqFrame.read_parquet(path).assume_sorted("userid", "eventtime")

top_pages = (
    hits.agg(by=lambda r: r.url, hits=lambda g: g.url.count())
    .sort("hits", "url", desc=[True, False])
    .slice(0, 5)
    .to_dicts()
)

sessions = (
    hits.derive(new=lambda r: if_else(
        r.userid.shift(1).is_null()
        | (r.userid != r.userid.shift(1))
        | (r.eventtime - r.eventtime.shift(1) > 1800),
        1,
        0,
    ))
    .cum_sum("new")
    .group_ordered(lambda r: r.new_cumsum)
    .first()
    .count()
)

funnels = hits.search_pattern_count(
    lambda r: r.url.s.starts_with("http://shop.example/product/"),
    lambda r: r.url.s.starts_with("http://shop.example/cart"),
    lambda r: r.url.s.starts_with("http://shop.example/checkout"),
    partition_by="userid",
)
```

The file is written in order, so `assume_sorted` declares the order instead
of sorting. On a file that is not in that order the declaration is wrong and
so are Q2 and Q3; use `sort("userid", "eventtime")` there.

`group_ordered` can also take the session-start predicate itself, as in
`group_ordered(lambda r: (r.userid != r.userid.shift(1)) | (r.eventtime -
r.eventtime.shift(1) > 1800))`. When its key holds a window function such as
`shift`, it starts a new group wherever the key is true, instead of grouping
runs of equal values, and gives the same count here. The demo uses the flag →
`cum_sum` → key form of Demo B, whose meaning does not change with the key.

## Output

`python examples/launch/sequence_workload.py` prints:

```text
rows: 203672
Q1 top pages:
   50823  http://shop.example/search
   47122  http://shop.example/home
   27787  http://shop.example/cart
   14119  http://shop.example/checkout
   11286  http://shop.example/help
Q2 sessions: 29267
Q3 product -> cart -> checkout: 5123
```

## SQL

The same three queries in SQL, which DuckDB 1.5.6 answers with the same
numbers on this file:

```sql
SELECT url, COUNT(*) AS hits FROM hits GROUP BY url ORDER BY hits DESC, url LIMIT 5;

SELECT COUNT(*) FROM (
  SELECT eventtime - LAG(eventtime) OVER (PARTITION BY userid ORDER BY eventtime) AS gap
  FROM hits
) WHERE gap IS NULL OR gap > 1800;

SELECT COUNT(*) FROM (
  SELECT url, LEAD(url, 1) OVER w AS next1, LEAD(url, 2) OVER w AS next2
  FROM hits WINDOW w AS (PARTITION BY userid ORDER BY eventtime)
)
WHERE starts_with(url, 'http://shop.example/product/')
  AND starts_with(next1, 'http://shop.example/cart')
  AND starts_with(next2, 'http://shop.example/checkout');
```

Q1 is the same query in both and SeqFrame has nothing to add to it. Q2 counts
session starts with one `LAG` in SQL, about as short as the SeqFrame version.
Q3 is where the forms differ, as in Demo B: SQL adds a `LEAD` column per extra
step, SeqFrame takes one predicate per step.

`py-seqframe/tests/test_launch_demos.py` checks the three answers against a
pandas computation on a smaller log, through both `assume_sorted` and
`sort`, from in-memory data, CSV and Parquet in several partition, batch,
file and row-group layouts.
