#!/usr/bin/env python3
"""Demo B: clickstream sessions and a strict view -> cart -> order funnel.

A session ends after 30 minutes without an event. The funnel counts a view
immediately followed by a cart and then an order, by the same user, with
nothing in between. The page next to this script, event_sequences.md, shows
the pandas and SQL equivalents.
"""

import random

from seqframe import SeqFrame, if_else

GAP = 1800  # seconds without an event that end a session

NEXT = {
    "view": ["view", "view", "cart", "exit"],
    "cart": ["order", "view", "exit"],
    "order": ["pay", "view", "exit"],
    "pay": ["view", "exit"],
}


def make_events(n_users=200, seed=3):
    """Synthetic events in arrival order: by time, users interleaved."""
    rng = random.Random(seed)
    rows = []
    for user in range(n_users):
        ts, ev = rng.randrange(86_400), "view"
        for _ in range(rng.randrange(3, 40)):
            rows.append((ts, user, ev))
            ts += rng.randrange(5, 600) if rng.random() < 0.85 else rng.randrange(1_900, 9_000)
            ev = rng.choice(NEXT[ev])
            ev = "view" if ev == "exit" else ev
    rows.sort()
    return {
        "ts": [r[0] for r in rows],
        "user": [r[1] for r in rows],
        "event": [r[2] for r in rows],
    }


def sessions(events: SeqFrame) -> SeqFrame:
    """One row per session, in (user, start) order."""
    return (
        events.sort("user", "ts")
        # 1 where a session starts: a user's first event, or a gap over 30 minutes
        .derive(new=lambda r: if_else(
            r.ts.shift(1).is_null()
            | (r.user != r.user.shift(1))
            | (r.ts - r.ts.shift(1) > GAP),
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


FUNNEL = (
    lambda r: r.event == "view",
    lambda r: r.event == "cart",
    lambda r: r.event == "order",
)


def funnel_starts(events: SeqFrame) -> SeqFrame:
    """The view row of each view -> cart -> order run, in (user, ts) order."""
    return events.sort("user", "ts").search_pattern(*FUNNEL, partition_by="user")


def funnel_count(events: SeqFrame) -> int:
    return events.sort("user", "ts").search_pattern_count(*FUNNEL, partition_by="user")


def first_long_session(sess: SeqFrame, min_events=20) -> SeqFrame:
    """The first session, in (user, start) order, with at least min_events."""
    return sess.sort("user", "start").search_first(lambda r: r.events >= min_events)


if __name__ == "__main__":
    events = SeqFrame.from_dict(make_events())
    sess = sessions(events)
    print("events:", events.count(), " sessions:", sess.count())
    sess.show(5)
    starts = funnel_starts(events)
    print(
        "view -> cart -> order runs:", funnel_count(events),
        " users with one:", starts.distinct("user").count(),
    )
    starts.show(5)
    print("first session with 20 or more events:")
    first_long_session(sess).show()
