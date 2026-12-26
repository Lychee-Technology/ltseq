# Demo B: sessions and a view → cart → order funnel

[`event_sequences.py`](event_sequences.py) takes a clickstream of
`(ts, user, event)` rows in arrival order, users interleaved, and answers two
ordered questions:

- **Sessions.** A user's session ends after 30 minutes without an event. How
  many sessions are there, and when does each start and end?
- **A strict funnel.** How often does a user view, then add to cart, then
  order, on three consecutive events with nothing in between?

It then finds the first session, in user and time order, with 20 or more
events.

## The code

```python
ev = events.sort("user", "ts")

sessions = (
    ev.derive(new=lambda r: if_else(
        r.ts.shift(1).is_null()
        | (r.user != r.user.shift(1))
        | (r.ts - r.ts.shift(1) > 1800),
        1,
        0,
    ))
    .cum_sum("new")  # adds new_cumsum: a running session id
    .group_ordered(lambda r: r.new_cumsum)
    .agg(lambda g: {
        "user": g.first().user,
        "start": g.first().ts,
        "end": g.last().ts,
        "events": g.count(),
    })
)

steps = (
    lambda r: r.event == "view",
    lambda r: r.event == "cart",
    lambda r: r.event == "order",
)
funnel_starts = ev.search_pattern(*steps, partition_by="user")
n_funnels = ev.search_pattern_count(*steps, partition_by="user")

first_long = sessions.sort("user", "start").search_first(lambda r: r.events >= 20)
```

The session key is a flag (1 where a session starts) summed into a running
id; `group_ordered` then groups the runs of equal ids. This is the form to
use: the flag says in one place what starts a session.

`search_pattern` returns the row where step 1 matched, and with
`partition_by="user"` a match never spans two users. It and
`search_pattern_count` match consecutive rows, so they raise
`SortRequiredError` on a table with no declared order. `search_first` does
not: on a table that was never sorted it can return any matching row. Here
every search runs on a sorted table.

## Output

`python examples/launch/event_sequences.py` prints:

```text
events: 4225  sessions: 793
+------+-------+-------+--------+
| user | start | end   | events |
+------+-------+-------+--------+
| 0    | 31190 | 35026 | 12     |
| 0    | 38024 | 39441 | 5      |
| 0    | 46927 | 46927 | 1      |
| 0    | 53789 | 54418 | 4      |
| 0    | 60278 | 60351 | 2      |
+------+-------+-------+--------+

view -> cart -> order runs: 239  users with one: 135
+-------+------+-------+
| ts    | user | event |
+-------+------+-------+
| 60351 | 0    | view  |
| 46470 | 2    | view  |
| 61204 | 5    | view  |
| 73582 | 6    | view  |
| 80021 | 6    | view  |
+-------+------+-------+

first session with 20 or more events:
+------+-------+-------+--------+
| user | start | end   | events |
+------+-------+-------+--------+
| 4    | 66804 | 74115 | 23     |
+------+-------+-------+--------+
```

## pandas and SQL

The same in pandas. `py-seqframe/tests/test_launch_demos.py` checks SeqFrame
against the same computation in pandas, rows and order included:

```python
ev = events.sort_values(["user", "ts"]).reset_index(drop=True)
gap = ev.ts - ev.groupby("user").ts.shift()
session = (gap.isna() | (gap > 1800)).cumsum()
sessions = ev.groupby(session).agg(user=("user", "first"), start=("ts", "first"),
                                   end=("ts", "last"), events=("ts", "size"))
nxt = ev.groupby("user").event
funnel_starts = ev[(ev.event == "view") & (nxt.shift(-1) == "cart") & (nxt.shift(-2) == "order")]
```

In SQL the sessions are the gaps-and-islands pattern, `LAG` for the gap and a
running `SUM` for the id, and the funnel needs one `LEAD` column per step
after the first:

```sql
WITH flagged AS (
  SELECT *, CASE WHEN ts - LAG(ts) OVER (PARTITION BY "user" ORDER BY ts) <= 1800
                 THEN 0 ELSE 1 END AS new
  FROM events
), numbered AS (
  SELECT *, SUM(new) OVER (ORDER BY "user", ts) AS session FROM flagged
)
SELECT "user", MIN(ts) AS start, MAX(ts) AS "end", COUNT(*) AS events
FROM numbered GROUP BY session, "user" ORDER BY "user", start;

SELECT ts, "user", event FROM (
  SELECT *, LEAD(event, 1) OVER w AS next1, LEAD(event, 2) OVER w AS next2
  FROM events WINDOW w AS (PARTITION BY "user" ORDER BY ts)
)
WHERE event = 'view' AND next1 = 'cart' AND next2 = 'order'
ORDER BY "user", ts;
```

Both give 793 sessions and 239 funnel starts from 135 users on this data
(pandas 3; DuckDB 1.5.6 for the SQL).

The sessions are no shorter in SeqFrame than in pandas or SQL: each tool needs
the previous row and a running sum. The funnel is where the approaches part.
pandas and SQL shift the event column once per extra step and compare the
shifted columns, so a five-step funnel needs four shifted or `LEAD` columns.
SeqFrame takes the step predicates as they are, one lambda per step. SQL's
`MATCH_RECOGNIZE` states a pattern directly too, but DuckDB 1.5.6 does not
support it; other SQL engines were not checked.
