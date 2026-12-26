"""Bounded history must give exactly the answers that full history gives."""
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from app.history import LOAD_SECONDS, WRITE_SECONDS, load_history, restrict_writes
from app.rules import evaluate_batch

DATA = Path(__file__).resolve().parents[2] / "data"
COLS = ["transaction_id", "source_account", "destination_account", "event_timestamp", "amount", "currency"]


def read(name):
    return pd.read_csv(DATA / name, dtype=str, keep_default_na=False)


@pytest.fixture(scope="module")
def tx():
    df = read("transactions.csv").drop_duplicates("transaction_id")
    df = df.astype({"source_account": "int64", "destination_account": "int64", "amount": "float64"})[COLS]
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"]).dt.tz_localize(None)
    return df.reset_index(drop=True)


def wrong(decisions, alert_ids):
    """(wrong decisions, missing alerts, extra alerts) against the v1 answer key."""
    truth = read("ground_truth_transaction_decisions.csv").set_index("transaction_id")
    expected_alerts = set(read("ground_truth_account_risk_alerts.csv").alert_id)
    flags = ["r1_triggered", "r2_triggered", "r3_triggered", "r4_triggered", "r5_risk_score", "decision"]
    bad = 0
    for tid, t in truth.iterrows():
        d = decisions.get(tid)
        bad += not (
            d is not None
            and all(str(d[c]).lower() == str(t[c]).lower() for c in flags)
            and sorted(json.loads(d["related_alert_ids"])) == sorted(json.loads(t["related_alert_ids"]))
        )
    return bad, len(expected_alerts - alert_ids), len(alert_ids - expected_alerts)


def random_batches(tx, seed, largest):
    rng, out, i = random.Random(seed), [], 0
    while i < len(tx):
        n = rng.randint(1, largest)
        out.append(tx.iloc[i:i + n])
        i += n
    return out


def late_batches(tx, n, late):
    out, held = [], tx.iloc[0:0]
    for i in range(0, len(tx), n):
        chunk = tx.iloc[i:i + n]
        out.append(pd.concat([held, chunk.iloc[:-late]]))
        held = chunk.iloc[-late:]
    return out + [held]


def run_bounded(batches, load, write):
    stored, decisions, alerts = None, {}, set()
    for batch in batches:
        if batch.empty:
            continue
        lo, hi = batch.event_timestamp.min(), batch.event_timestamp.max()
        stored = batch if stored is None else pd.concat([stored, batch])
        reach = pd.Timedelta(seconds=load)
        near = stored[stored.event_timestamp.between(lo - reach, hi + reach)]
        d, a = evaluate_batch(near.reset_index(drop=True))
        d, a = restrict_writes(d, a, lo, hi, write)
        decisions.update({r["transaction_id"]: r for r in d.to_dict("records")})
        alerts |= set(a["alert_id"]) if len(a) else set()
    return decisions, alerts


@pytest.mark.parametrize("make", [
    lambda t: random_batches(t, 2, 20), lambda t: random_batches(t, 3, 200), lambda t: late_batches(t, 7, 3),
], ids=["small", "large", "late"])
def test_bounded_equals_ground_truth(tx, make):
    assert wrong(*run_bounded(make(tx), LOAD_SECONDS, WRITE_SECONDS)) == (0, 0, 0)


def test_120_seconds_of_history_is_not_enough(tx):
    """Guards the constant: a neighbour being updated needs its own full window."""
    assert wrong(*run_bounded(late_batches(tx, 7, 3), 120, WRITE_SECONDS))[0] > 0


def test_load_history_reads_only_the_range(spark):
    at = datetime(2026, 10, 27, 12, 0, 0)
    rows = [(str(s), at + timedelta(seconds=s)) for s in (-241, -240, 0, 300, 540, 541)]
    spark.createDataFrame(rows, "id string, event_timestamp timestamp") \
        .writeTo("iceberg.default.hist").using("iceberg").createOrReplace()
    got = load_history(spark, "iceberg.default.hist", at, at + timedelta(seconds=300))
    assert {r.id for r in got.collect()} == {"-240", "0", "300", "540"}
