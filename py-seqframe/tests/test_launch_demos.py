"""The three launch demos give pandas' answer on every layout (#330).

Each demo in ``examples/launch/`` is imported and run on small data under
``engine_layout`` (partition counts and batch sizes) crossed with
``data_layout`` (one or many batches, Parquet files and row groups, CSV
files), and from ``from_dict`` and ``from_pandas``. Its output, rows and
order included, must equal the pandas reference written here: keys exactly,
floats to 1e-9 relative. Demo A reads its rows without re-sorting them after
``filter``/``select`` (#311), and Demo B compares a Parquet string column
with a string literal (#188).

Each demo page holds the output of running its script; the last test runs
the scripts and compares.
"""

from __future__ import annotations

import importlib.util
import math
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from seqframe import SeqFrame

from .layouts import plain_types

LAUNCH = Path(__file__).resolve().parents[2] / "examples" / "launch"
DEMOS = ("time_series", "event_sequences", "sequence_workload")


def _load(name):
    spec = importlib.util.spec_from_file_location(f"launch_{name}", LAUNCH / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


time_series = _load("time_series")
event_sequences = _load("event_sequences")
sequence_workload = _load("sequence_workload")

CONSTRUCTORS = ("from_dict", "from_pandas")


def construct(constructor: str, rows: pa.Table) -> SeqFrame:
    if constructor == "from_dict":
        return SeqFrame.from_dict(rows.to_pydict())
    return SeqFrame.from_pandas(rows.to_pandas())


def rows_of(table: SeqFrame) -> list[dict]:
    return plain_types(table.to_arrow()).to_pylist()


def records(df) -> list[dict]:
    """``df``'s rows as Python values, with NaN as None, as SeqFrame returns NULL."""
    out = []
    for row in pd.DataFrame(df).to_dict("records"):
        out.append({key: _python(value) for key, value in row.items()})
    return out


def _python(value):
    if isinstance(value, np.generic):
        value = value.item()
    return None if isinstance(value, float) and math.isnan(value) else value


def assert_same_rows(actual: list[dict], expected: list[dict]):
    assert len(actual) == len(expected)
    for index, (got, want) in enumerate(zip(actual, expected)):
        assert list(got) == list(want), f"columns of row {index}"
        for key, value in want.items():
            if isinstance(value, float):
                assert got[key] == pytest.approx(value, rel=1e-9, abs=1e-12), (
                    f"row {index}, {key}: {got[key]!r} != {value!r}"
                )
            else:
                assert got[key] == value, f"row {index}, {key}: {got[key]!r} != {value!r}"


# --- Demo A: time series -------------------------------------------------

A_ROWS = pa.table(time_series.make_prices(n_days=60))


def a_reference(prices: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    df = prices.sort_values(["sym", "day"], kind="stable").reset_index(drop=True)
    close = df.groupby("sym", sort=False).close

    def per_sym(series, fn):
        return fn(series.groupby(df.sym, sort=False)).reset_index(level=0, drop=True)

    df["ret"] = close.diff() / close.shift()
    df["ma_5"] = per_sym(df.close, lambda g: g.rolling(5, min_periods=1).mean())
    df["ma_20"] = per_sym(df.close, lambda g: g.rolling(20, min_periods=1).mean())
    df["peak"] = close.cummax()
    df["vol_20"] = per_sym(df.ret, lambda g: g.rolling(20, min_periods=1).std())
    df["dd"] = df.close / df.peak - 1
    by_sym = df.groupby("sym", sort=False)
    df["golden"] = (
        (df.day >= 20)
        & (df.ma_5 > df.ma_20)
        & (by_sym.ma_5.shift() <= by_sym.ma_20.shift())
    )
    crosses = pd.DataFrame(df[df.golden][["sym", "day", "close", "ma_5", "ma_20"]])
    summary = (
        df.groupby("sym", sort=True)
        .agg(
            days=("close", "count"),
            max_drawdown=("dd", "min"),
            worst_day=("ret", "min"),
            vol=("ret", "std"),
        )
        .reset_index()
    )
    return df, crosses, summary


A_IND, A_CROSSES, A_SUMMARY = a_reference(A_ROWS.to_pandas())


def check_a(prices: SeqFrame):
    ind, crosses, summary = time_series.report(prices)
    assert_same_rows(rows_of(ind), records(A_IND))
    assert_same_rows(rows_of(crosses), records(A_CROSSES))
    assert_same_rows(rows_of(summary), records(A_SUMMARY))


def test_a_reference_is_not_vacuous():
    assert len(A_CROSSES) >= 3
    assert A_CROSSES.sym.nunique() >= 2


def test_a_time_series_layouts(engine_layout, data_layout):
    check_a(data_layout(A_ROWS))


@pytest.mark.parametrize("constructor", CONSTRUCTORS)
def test_a_time_series_constructors(engine_layout, constructor):
    check_a(construct(constructor, A_ROWS))


# --- Demo B: event sequences ---------------------------------------------

B_ROWS = pa.table(event_sequences.make_events(n_users=25))
B_MIN_EVENTS = 20


def b_reference(events: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    df = events.sort_values(["user", "ts"], kind="stable").reset_index(drop=True)
    prev_ts = df.groupby("user").ts.shift()
    new = prev_ts.isna() | (df.ts - prev_ts > event_sequences.GAP)
    sessions = pd.DataFrame(
        df.groupby(new.cumsum())
        .agg(user=("user", "first"), start=("ts", "first"), end=("ts", "last"),
             events=("ts", "size"))
        .reset_index(drop=True)
    )
    by_user = df.groupby("user").event
    funnel = (
        (df.event == "view")
        & (by_user.shift(-1) == "cart")
        & (by_user.shift(-2) == "order")
    )
    starts = pd.DataFrame(df[funnel])
    first_long = pd.DataFrame(sessions[sessions.events >= B_MIN_EVENTS]).head(1)
    return sessions, starts, first_long


B_SESSIONS, B_STARTS, B_FIRST_LONG = b_reference(B_ROWS.to_pandas())


def check_b(events: SeqFrame):
    sessions = event_sequences.sessions(events)
    assert_same_rows(rows_of(sessions), records(B_SESSIONS))
    starts = event_sequences.funnel_starts(events)
    assert_same_rows(rows_of(starts), records(B_STARTS))
    assert event_sequences.funnel_count(events) == len(B_STARTS)
    assert starts.distinct("user").count() == B_STARTS.user.nunique()
    first_long = event_sequences.first_long_session(sessions, B_MIN_EVENTS)
    assert_same_rows(rows_of(first_long), records(B_FIRST_LONG))


def test_b_reference_is_not_vacuous():
    # Sessions split within users, several funnels, and a first long
    # session that is not the first session.
    assert len(B_SESSIONS) > B_ROWS.to_pandas().user.nunique()
    assert len(B_STARTS) >= 3
    assert len(B_FIRST_LONG) == 1 and B_FIRST_LONG.index.tolist() != [0]


def test_b_event_sequences_layouts(engine_layout, data_layout):
    check_b(data_layout(B_ROWS))


@pytest.mark.parametrize("constructor", CONSTRUCTORS)
def test_b_event_sequences_constructors(engine_layout, constructor):
    check_b(construct(constructor, B_ROWS))


# --- Demo C: reproducible workload ---------------------------------------

C_ROWS = sequence_workload.make_hits(n_users=60)
SITE = sequence_workload.SITE


def c_reference(hits: pd.DataFrame):
    counts = hits.url.value_counts().rename_axis("url").reset_index(name="hits")
    top = counts.sort_values(["hits", "url"], ascending=[False, True]).head(5)
    same_user = hits.userid == hits.userid.shift()
    new = ~same_user | (hits.eventtime - hits.eventtime.shift() > sequence_workload.GAP)
    url = hits.url
    funnel = (
        url.str.startswith(SITE + "/product/")
        & url.shift(-1).fillna("").str.startswith(SITE + "/cart")
        & (hits.userid.shift(-1) == hits.userid)
        & url.shift(-2).fillna("").str.startswith(SITE + "/checkout")
        & (hits.userid.shift(-2) == hits.userid)
    )
    return records(top[["url", "hits"]]), int(new.sum()), int(funnel.sum())


C_TOP, C_SESSIONS, C_FUNNEL = c_reference(C_ROWS.to_pandas())


def check_c(hits: SeqFrame, order: str):
    if order == "assume_sorted":
        hits = hits.assume_sorted("userid", "eventtime")
    else:
        hits = hits.sort("userid", "eventtime")
    assert sequence_workload.q1_top_pages(hits) == C_TOP
    assert sequence_workload.q2_sessions(hits) == C_SESSIONS
    assert sequence_workload.q3_funnel(hits) == C_FUNNEL


def test_c_reference_is_not_vacuous():
    assert C_SESSIONS > 60 and C_FUNNEL >= 3
    assert C_TOP[0]["hits"] > C_TOP[-1]["hits"]


@pytest.mark.parametrize("order", ["assume_sorted", "sort"])
def test_c_sequence_workload_layouts(engine_layout, data_layout, order):
    check_c(data_layout(C_ROWS), order)


@pytest.mark.parametrize("order", ["assume_sorted", "sort"])
@pytest.mark.parametrize("constructor", CONSTRUCTORS)
def test_c_sequence_workload_constructors(engine_layout, constructor, order):
    check_c(construct(constructor, C_ROWS), order)


# --- Published output ----------------------------------------------------


@pytest.mark.parametrize("demo", DEMOS)
def test_page_shows_the_scripts_output(demo, tmp_path):
    """The output block on each demo's page is what its script prints."""
    page = (LAUNCH / f"{demo}.md").read_text(encoding="utf-8")
    blocks = re.findall(r"^```text\n(.*?)^```", page, re.M | re.S)
    assert len(blocks) == 1, f"{demo}.md must hold exactly one ```text block"
    run = subprocess.run(
        [sys.executable, LAUNCH / f"{demo}.py"],
        cwd=tmp_path, check=True, capture_output=True, text=True,
    )
    # show() ends with a blank line, which the page's block leaves out.
    assert run.stdout.rstrip("\n") == blocks[0].rstrip("\n")
