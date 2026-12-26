"""How much stored history a micro-batch needs, and which results it may write back.

A new payment at time t can change the result of a neighbour up to one window (120 s)
away. Re-checking that neighbour needs the neighbour's own windows, which reach a
further 120 s. So results are written within 120 s, but history is loaded within 240 s.
Loading only 120 s silently drops real alerts; vm2/tests/test_history.py proves it.
"""
from datetime import datetime, timedelta

WRITE_SECONDS = 120
LOAD_SECONDS = 2 * WRITE_SECONDS


def sql_ts(t: datetime) -> str:
    """A literal, so Iceberg can skip files using their min/max statistics."""
    return f"TIMESTAMP '{t.strftime('%Y-%m-%d %H:%M:%S.%f')}'"


def load_history(spark, table: str, lo: datetime, hi: datetime, seconds: int = LOAD_SECONDS):
    reach = timedelta(seconds=seconds)
    return spark.table(table).where(
        f"event_timestamp >= {sql_ts(lo - reach)} AND event_timestamp <= {sql_ts(hi + reach)}"
    )


def restrict_writes(decisions, alerts, lo: datetime, hi: datetime, seconds: int = WRITE_SECONDS):
    """Keep only results a payment in [lo, hi] can affect. Works on pandas and Spark frames."""
    reach = timedelta(seconds=seconds)
    ts = decisions["event_timestamp"]
    decisions = decisions[(ts > lo - reach) & (ts < hi + reach)]
    if not len(alerts.columns):  # pandas gives a column-less frame when nothing fired
        return decisions, alerts
    return decisions, alerts[(alerts["window_end"] > lo) & (alerts["window_start"] <= hi)]
