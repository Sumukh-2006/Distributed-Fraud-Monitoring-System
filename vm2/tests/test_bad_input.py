"""One broken message must never stop the stream."""
import json
from datetime import datetime

from app.ingest import parse, split_valid
from app.writers import initialize_rejects_table, write_rejects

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


def test_a_clock_that_runs_ahead_cannot_push_out_everyone_else(spark):
    """The watermark trails the newest payment by one minute, so nothing may be further ahead than that."""
    now = datetime(2026, 12, 26, 12, 0, 0)
    times = ["2026-12-26T12:00:20Z", "2026-12-26T12:01:00Z", "2026-12-26T12:09:30Z"]
    raw = spark.createDataFrame([(json.dumps({**GOOD, "event_timestamp": t}), now, "t", 0, i) for i, t in enumerate(times)], KAFKA)
    valid, rejected = split_valid(parse(raw))
    assert [r.offset for r in valid.collect()] == [0] and rejected.count() == 2


def test_currency_is_read_the_way_v1_reads_it(spark):
    raw = spark.createDataFrame([(json.dumps({**GOOD, "currency": " inr"}), datetime(2026, 12, 26), "t", 0, 0)], KAFKA)
    assert split_valid(parse(raw))[0].first().currency == "INR"


def test_a_broken_message_in_a_real_stream_is_stored_once(spark, tmp_path):
    """A stream runs in a session of its own. Batches made by hand do not, which hid a crash here."""
    table = "iceberg.default.rejects_stream"
    initialize_rejects_table(spark, table)
    (tmp_path / "in").mkdir()
    rows = [{"value": v, "timestamp": "2026-12-26T12:00:00Z", "topic": "t", "partition": 0, "offset": i}
            for i, v in enumerate([json.dumps(GOOD), "not json"])]
    (tmp_path / "in" / "a.json").write_text("\n".join(json.dumps(r) for r in rows))
    for attempt in ("one", "again"):
        _, rejected = split_valid(parse(spark.readStream.schema(KAFKA).json(str(tmp_path / "in"))))
        query = (rejected.writeStream.foreachBatch(lambda df, _: write_rejects(df, table))
                 .option("checkpointLocation", str(tmp_path / attempt)).trigger(availableNow=True).start())
        query.awaitTermination()
    spark.sql(f"REFRESH TABLE {table}")  # the test session caches tables; the live job does not
    assert [(r.offset, r.raw_value) for r in spark.table(table).collect()] == [(1, "not json")]
