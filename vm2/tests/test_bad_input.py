"""One broken message must never stop the stream."""
import json
from datetime import datetime

from app.ingest import parse, split_valid

KAFKA = "value string, timestamp timestamp, topic string, partition int, offset long"
GOOD = {"transaction_id": "T1", "source_account": "1", "destination_account": "2",
        "event_timestamp": "2026-10-27T08:00:00Z", "amount": "10.5", "currency": "INR"}


def test_bad_rows_are_set_aside_with_a_reason(spark):
    messages = [
        json.dumps(GOOD),
        "not json",
        json.dumps({**GOOD, "transaction_id": "T2", "amount": None}),
        json.dumps({**GOOD, "transaction_id": "T3", "amount": "NaN"}),
        json.dumps({k: v for k, v in GOOD.items() if k != "event_timestamp"}),
        json.dumps({**GOOD, "transaction_id": "T4", "source_account": ""}),
        json.dumps({**GOOD, "transaction_id": "T5", "event_timestamp": "2099-01-01T00:00:00Z"}),
    ]
    now = datetime(2026, 12, 26, 12, 0, 0)
    raw = spark.createDataFrame([(m, now, "t", 0, i) for i, m in enumerate(messages)], KAFKA)
    valid, rejected = split_valid(parse(raw))
    assert [r.transaction_id for r in valid.collect()] == ["T1"]
    assert {r.offset: r.reason for r in rejected.collect()} == {
        1: "missing transaction_id", 2: "bad amount", 3: "bad amount", 4: "bad event_timestamp",
        5: "bad source_account", 6: "event_timestamp in the future",
    }


def test_blank_currency_is_kept_as_in_v1(spark):
    raw = spark.createDataFrame(
        [(json.dumps({**GOOD, "currency": c}), datetime(2026, 12, 26), "t", 0, i) for i, c in enumerate(["", None])], KAFKA)
    valid, rejected = split_valid(parse(raw))
    assert [r.currency for r in valid.collect()] == ["", ""] and rejected.count() == 0
