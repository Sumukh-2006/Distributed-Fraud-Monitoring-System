"""The endless replay behaves like live traffic, including after a restart or an outage."""
import json
from datetime import date, datetime, timedelta

import pandas as pd
import pytest

from generate_v2 import V1_COLUMNS, generate
from replay import SPAN, chunks_as_is, next_events, rate_payment

START = date(2026, 11, 30)


@pytest.fixture(scope="module")
def df():
    return generate(seed=5, start=START, days=14, tps=0.1, accounts=2000)


def when(e):
    return datetime.fromisoformat(e["event_timestamp"].replace("Z", ""))


NOW = datetime(2027, 1, 20, 9, 30, 0)


def test_events_are_recent_and_never_in_the_future(df):
    events = next_events(df, NOW, NOW - timedelta(seconds=50))
    assert events
    assert all(NOW - timedelta(seconds=50) < when(e) <= NOW for e in events)


def test_hour_of_day_is_preserved(df):
    original = df.set_index("transaction_id").event_timestamp
    for e in next_events(df, NOW, NOW - timedelta(seconds=50)):
        assert original[e["transaction_id"].split("-")[1]].time() == when(e).time()


def test_restart_at_the_same_moment_repeats_the_same_ids(df):
    last = NOW - timedelta(seconds=30)
    assert next_events(df, NOW, last) == next_events(df, NOW, last)


def test_consecutive_calls_miss_nothing_and_repeat_nothing(df):
    whole = next_events(df, NOW, NOW - timedelta(seconds=60))
    pieces = [e for s in range(60) for e in
              next_events(df, NOW - timedelta(seconds=59 - s), NOW - timedelta(seconds=60 - s))]
    assert pieces == whole


def test_an_outage_does_not_cause_a_flood(df):
    assert next_events(df, NOW, NOW - timedelta(hours=6)) == next_events(df, NOW, NOW - timedelta(seconds=60))


def test_next_cycle_has_new_ids(df):
    one = {e["transaction_id"] for e in next_events(df, NOW, NOW - timedelta(seconds=60))}
    two = {e["transaction_id"] for e in next_events(df, NOW + SPAN, NOW + SPAN - timedelta(seconds=60))}
    assert {i.split("-")[1] for i in one} == {i.split("-")[1] for i in two} and not one & two


def test_seam_between_cycles(df):
    seam = datetime(2026, 11, 30) + 3 * SPAN
    assert {e["transaction_id"][:2] for e in next_events(df, seam + timedelta(seconds=25), seam - timedelta(seconds=35))} <= {"L2", "L3"}


def test_labels_are_never_sent(df):
    events = next_events(df, NOW, NOW - timedelta(seconds=60)) + next(chunks_as_is(df))
    assert all(set(e) == set(V1_COLUMNS) for e in events)
    assert "fraud" not in json.dumps(events)


def test_as_is_chunks_keep_every_row_in_order_and_are_short(df):
    part = df.head(300)
    chunks = list(chunks_as_is(part))
    assert [e["transaction_id"] for c in chunks for e in c] == list(part.transaction_id)
    assert all((when(c[-1]) - when(c[0])).total_seconds() < 20 for c in chunks)
    assert pd.Timestamp(chunks[0][0]["event_timestamp"]).tz_localize(None) == part.event_timestamp.iloc[0]


def test_late_payments_are_held_back_and_none_is_lost():
    from datetime import date

    from generate_v2 import generate
    from replay import chunks_as_is

    df = generate(seed=3, start=date(2026, 11, 30), days=1, tps=0.05, accounts=300).head(1000)
    normal = [e for c in chunks_as_is(df) for e in c]
    held = [e for c in chunks_as_is(df, late_every=100, late_by=3600) for e in c]
    assert sorted(e["transaction_id"] for e in held) == sorted(e["transaction_id"] for e in normal)
    late = {normal[i]["transaction_id"] for i in range(99, 1000, 100)}
    newest, behind = "", set()
    for e in held:
        if e["event_timestamp"] < newest:
            behind.add(e["transaction_id"])
        newest = max(newest, e["event_timestamp"])
    assert behind and behind <= late


def test_a_faster_rate_can_mean_more_customers_not_busier_ones():
    rows = [{"source_account": 1, "destination_account": 2, "amount": 5.0}, {"source_account": 3, "destination_account": 1, "amount": 6.0}]
    sent = [rate_payment(rows, i, 3) for i in range(6)]
    assert len({r["source_account"] for r in sent}) == 6  # nobody pays twice
    assert [r["amount"] for r in sent] == [5, 5, 5, 6, 6, 6]
    assert all(r["source_account"] // 1_000_000 == r["destination_account"] // 1_000_000 for r in sent)
    assert [rate_payment(rows, i, 1) for i in range(3)] == [rows[0], rows[1], rows[0]]
