"""Features must not depend on batching, the future, or having seen the account before."""
import math
import random
from datetime import date, datetime, timedelta

import pandas as pd
import pytest

from app.features import FEATURE_COLS, HISTORY_SECONDS, RULE_COLS, build_features
from app.profiles import build_profiles
from generate_v2 import generate

START = date(2026, 11, 30)
OUT = ["transaction_id", *FEATURE_COLS, *RULE_COLS]


@pytest.fixture(scope="module")
def data(spark):
    pdf = generate(seed=3, start=START, days=3, tps=0.05, accounts=300)
    # Same-second payments from one account are the awkward case, so add some.
    twins = pdf.iloc[5000:5040].assign(transaction_id=lambda d: "X" + d.transaction_id, amount=77.0)
    pdf = pd.concat([pdf, twins]).sort_values("event_timestamp", kind="stable").reset_index(drop=True)
    return spark.createDataFrame(pdf).cache()


def to_dict(df):
    return {r[0]: tuple(r)[1:] for r in df.select(*OUT).collect()}


def test_batches_equal_the_whole_day(spark, data):
    day = START + timedelta(days=2)
    profiles = build_profiles(data, day).cache()
    today = data.where(f"event_timestamp >= '{day}'").toPandas()
    whole = to_dict(build_features(spark.createDataFrame(today), data.where(f"event_timestamp < '{day}'"), profiles))
    pieces, rng, i = {}, random.Random(1), 0
    while i < len(today):
        n = rng.randint(300, 1200)
        batch = today.iloc[i:i + n]
        seen = data.where(f"event_timestamp <= '{batch.event_timestamp.max()}'").join(
            spark.createDataFrame(today.iloc[i + n:][["transaction_id"]]) if i + n < len(today)
            else spark.createDataFrame([], "transaction_id string"), "transaction_id", "left_anti")
        pieces.update(to_dict(build_features(spark.createDataFrame(batch), seen, profiles)))
        i += n
    assert pieces == whole and len(whole) == len(today)


def row(tid, seconds, amount=100.0, dest=2, device="d1", city="Pune", src=1):
    at = datetime(2026, 12, 3, 12, 0, 0) + timedelta(seconds=seconds)
    return (tid, src, dest, at, amount, "INR", device, city, 400)


SCHEMA = ("transaction_id string, source_account long, destination_account long, event_timestamp timestamp, "
          "amount double, currency string, device_id string, location string, account_age_days int")


def features(spark, events, past=()):
    past = spark.createDataFrame(list(past), SCHEMA)
    out = build_features(spark.createDataFrame(events, SCHEMA), past, build_profiles(past, date(2026, 12, 3)))
    return {r.transaction_id: r for r in out.collect()}


def test_the_future_never_changes_the_past(spark):
    early = [row("a", 0), row("b", 30)]
    assert features(spark, early)["b"] == features(spark, early + [row("c", 31, 9e5), row("d", 60)])["b"]


def test_counts_and_rule_flags(spark):
    f = features(spark, [row(f"t{i}", i * 20) for i in range(8)])
    assert [f[f"t{i}"].cnt_2m for i in range(8)] == [1, 2, 3, 4, 5, 6, 6, 6]  # 120 s back is outside the window
    assert [f[f"t{i}"].r2_now for i in (3, 4)] == [0, 1]
    assert [f[f"t{i}"].r4_now for i in (1, 2)] == [0, 1]
    assert f["t7"].cnt_15m == 8 and f["t7"].dests_15m == 1 and f["t7"].sum_15m == 800
    big = features(spark, [row("x", 0, 310_000.0), row("y", 10, 310_000.0), row("z", 500, 49_999.0)])
    assert (big["x"].r1_now, big["x"].r3_now, big["y"].r3_now, big["z"].r1_now) == (1, 0, 1, 0)


def test_known_account_is_compared_with_its_own_past(spark):
    past = [row(f"p{i}", -86400 * 2 + i * 60, 100.0 + i) for i in range(20)]
    f = features(spark, [row("same", 0, 105.0), row("odd", 2000, 4000.0, device="d9", city="Lagos")], past)
    assert (f["same"].is_new_device, f["same"].is_new_city, f["same"].has_profile) == (0, 0, 1)
    assert (f["odd"].is_new_device, f["odd"].is_new_city) == (1, 1)
    assert f["odd"].amount_ratio > 30 and f["odd"].amount_z > 3 and abs(f["same"].amount_z) < 1


def test_unknown_account_and_missing_fields_still_get_finite_features(spark):
    r = features(spark, [("u", 7, None, datetime(2026, 12, 3, 1, 2, 3), 50.0, "", None, None, None)])["u"]
    assert (r.has_profile, r.amount_ratio, r.amount_z, r.is_new_device, r.is_new_city) == (0, 1.0, 0.0, 0, 0)
    assert all(math.isfinite(r[c]) for c in [*FEATURE_COLS, *RULE_COLS])


def test_identical_past_amounts_give_a_finite_z(spark):
    past = [row(f"p{i}", -86400 + i, 100.0) for i in range(5)]
    assert math.isfinite(features(spark, [row("e", 0, 5000.0)], past)["e"].amount_z)


def test_history_constant_covers_the_longest_window():
    assert HISTORY_SECONDS == 900
