"""Hourly housekeeping. A streaming job writes many small files and table versions; without this it slows down.

It runs between batches in the streaming job, so there is only ever one writer.
"""
import logging
from datetime import datetime, timedelta

from app.history import sql_ts

logger = logging.getLogger("FraudMaintenance")
KEEP_VERSIONS = timedelta(hours=24)
RETENTION = {  # key -> (time column, days kept). Events must outlive the 14-day profile window.
    "events": ("event_timestamp", 16), "transaction_scores": ("event_timestamp", 30),
    "graph_features": ("snapshot_ts", 2), "account_profiles": ("profile_day", 3),
}


def run_maintenance(spark, names: dict, v1_tables: list, now: datetime) -> None:
    for key, (column, days) in RETENTION.items():
        until = datetime.combine((now - timedelta(days=days)).date(), datetime.min.time())
        literal = f"DATE '{until.date()}'" if key == "account_profiles" else sql_ts(until)
        spark.sql(f"DELETE FROM {names[key]} WHERE {column} < {literal}")
    for table in [*names.values(), *v1_tables]:
        catalog, rest = table.split(".", 1)
        spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{rest}', "
                  "options => map('min-input-files', '10', 'partial-progress.enabled', 'false'))")
        spark.sql(f"CALL {catalog}.system.expire_snapshots(table => '{rest}', "
                  f"older_than => {sql_ts(now - KEEP_VERSIONS)}, retain_last => 5)")
    logger.info("maintenance finished")
