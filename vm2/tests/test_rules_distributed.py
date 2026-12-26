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
        apply_rules_batch(frame(spark, batch), i, d, a)
    apply_rules_batch(frame(spark, batches[-1]), len(batches), d, a)  # a retried batch changes nothing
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


def busy_payments(seed, rows=1500):
    """Few accounts in a short time, so every rule fires and many windows sit right at a limit."""
    import numpy as np

    rng = np.random.default_rng(seed)
    return pd.DataFrame({
        "transaction_id": [f"F{seed}-{i}" for i in range(rows)],
        "source_account": rng.integers(1, 130, rows), "destination_account": rng.integers(1, 5, rows),
        "event_timestamp": pd.Timestamp("2026-10-27 12:00:00") + pd.to_timedelta(rng.integers(0, 1500, rows), unit="s"),
        "amount": rng.choice([100.0, 49999.99, 50000.0, 200000.0, 300000.0, 300000.01], rows),
        "currency": rng.choice(["INR", " inr", "USD"], rows, p=[.6, .2, .2]),
    })


@pytest.mark.parametrize("seed", range(4))
def test_the_shortcut_gives_exactly_the_engines_answer(seed):
    from app.rules_distributed import evaluate_quickly

    df, at = busy_payments(seed), pd.Timestamp("2026-10-27 13:00:00")
    want, got = evaluate_batch(df, evaluated_at=at), evaluate_quickly(df, at)
    assert set(want[1].rule_id) == {"R2", "R3", "R4"} and want[0].decision.nunique() == 3
    for w, g, key in zip(want, got, ("transaction_id", "alert_id")):
        w, g = (x.sort_values(key).reset_index(drop=True) for x in (w, g))
        pd.testing.assert_frame_equal(g[w.columns], w, check_dtype=False)


def test_results_stay_fixed_while_the_table_they_came_from_changes(spark, tx):  # noqa: F811
    """Spark rebuilds a cached result when a table behind it changes, which ran the rules twice per batch."""
    columns = "transaction_id source_account destination_account event_timestamp amount currency".split()
    first, second = tx[columns].iloc[:50], tx[columns].iloc[50:100]
    frame(spark, first).writeTo("iceberg.default.rules_source").createOrReplace()
    result = evaluate_distributed(spark.table("iceberg.default.rules_source"), 2)
    assert result.decisions.count() == 50
    frame(spark, second).writeTo("iceberg.default.rules_source").append()
    assert result.decisions.count() == 50
    result.cached.unpersist()


def test_old_table_versions_do_not_pile_up(spark, tx):  # noqa: F811
    """Each commit writes a file listing every version. Kept forever, they fill the disk within days."""
    d, a = "iceberg.default.dec_versions", "iceberg.default.al_versions"
    initialize_iceberg_tables(spark, d, a)
    for table in (d, a):
        properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert properties["write.metadata.delete-after-commit.enabled"] == "true"
        assert int(properties["write.metadata.previous-versions-max"]) <= 20
