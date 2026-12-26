"""Rules spread over Spark partitions, writing to real Iceberg tables, match the v1 answer key."""
import pandas as pd
import pytest

from app.rules import evaluate_batch
from app.rules_distributed import apply_rules_batch, evaluate_distributed
from app.writers import initialize_iceberg_tables
from test_history import late_batches, random_batches, tx, wrong  # noqa: F401


def frame(spark, pdf):
    return spark.createDataFrame(pdf)


def collected(decisions, alerts):
    return ({r["transaction_id"]: r.asDict() for r in decisions.collect()}, {r["alert_id"] for r in alerts.collect()})


@pytest.mark.parametrize("partitions", [1, 4])
def test_same_answers_however_the_work_is_split(spark, tx, partitions):  # noqa: F811
    result = evaluate_distributed(frame(spark, tx).repartition(partitions), partitions)
    assert wrong(*collected(result.decisions, result.alerts)) == (0, 0, 0)
    result.cached.unpersist()


@pytest.mark.parametrize("name,make", [
    ("inorder", lambda t: random_batches(t, 5, 500)), ("late", lambda t: late_batches(t, 400, 3)),
])
def test_batches_through_iceberg(spark, tx, name, make):  # noqa: F811
    d, a = f"iceberg.default.dec_{name}", f"iceberg.default.al_{name}"
    initialize_iceberg_tables(spark, d, a)
    batches = [b for b in make(tx) if len(b)]
    for i, batch in enumerate(batches):
        apply_rules_batch(spark, frame(spark, batch), i, d, a)
    apply_rules_batch(spark, frame(spark, batches[-1]), len(batches), d, a)  # a retried batch changes nothing
    assert spark.table(d).count() == 1990
    assert wrong(*collected(spark.table(d), spark.table(a))) == (0, 0, 0)


def test_r4_tie_is_settled_by_destination():
    at = pd.Timestamp("2026-10-27 12:00:00")
    rows = [(f"T{i}", 1, dest, at + pd.Timedelta(seconds=i), 10.0, "INR") for i, dest in enumerate([9, 9, 9, 5, 5, 5])]
    df = pd.DataFrame(rows, columns=["transaction_id", "source_account", "destination_account",
                                     "event_timestamp", "amount", "currency"])
    for order in (df, df.iloc[::-1]):
        _, alerts = evaluate_batch(order.reset_index(drop=True))
        r4 = alerts[alerts.rule_id == "R4"]
        tied = r4[r4.window_start == at - pd.Timedelta(seconds=60)]
        assert list(tied.destination_account) == [5]
