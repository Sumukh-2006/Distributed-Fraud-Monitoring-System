"""What the dashboard reads: a few small files, replaced as one.

The driver keeps the last two hours in memory and writes them to a new folder, then moves
the `current` link. A reader that follows the link once always sees one complete version.
"""
import json
import os
import shutil
import tempfile
from collections import deque
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

KEEP = timedelta(hours=2)
SIMULATED = "SIM-"


class LiveView:
    def __init__(self, out_dir: str):
        self.out_dir = out_dir
        self.scores = pd.DataFrame()
        self.latency = deque(maxlen=500)  # about 15 minutes, so a slow restart is soon forgotten
        self.batches = deque(maxlen=360)
        os.makedirs(out_dir, exist_ok=True)

    def seed(self, spark, scores_table: str, now: datetime) -> None:
        """After a restart, pick up the last two hours from storage."""
        since = (now - KEEP).strftime("%Y-%m-%d %H:%M:%S")
        self.scores = spark.table(scores_table).where(f"event_timestamp >= TIMESTAMP '{since}'").toPandas()

    def add(self, rows: pd.DataFrame, finished: datetime, seconds: float) -> None:
        if len(rows):
            self.latency.extend((pd.Timestamp(finished) - rows.kafka_ts).dt.total_seconds())
            both = pd.concat([self.scores, rows], ignore_index=True) if len(self.scores) else rows
            both = both.drop_duplicates("transaction_id")
            self.scores = both[both.event_timestamp >= both.event_timestamp.max() - KEEP]
        self.batches.append({"at": finished.isoformat(), "payments": len(rows), "seconds": round(seconds, 2)})

    def status(self, now: datetime, **extra) -> dict:
        def p(values, q):
            return round(float(np.percentile(values, q)), 2) if len(values) else None

        times = [b["seconds"] for b in self.batches]
        return {"updated_at": now.isoformat(), "latency_p50": p(self.latency, 50), "latency_p95": p(self.latency, 95),
                "batch_p50": p(times, 50), "batch_p95": p(times, 95), "batches": list(self.batches)[-120:], **extra}

    def publish(self, status: dict) -> None:
        folder = tempfile.mkdtemp(prefix="v-", dir=self.out_dir)
        os.chmod(folder, 0o755)
        rows = self.scores.copy()
        if len(rows):
            rows["features"] = [json.dumps(dict(f)) for f in rows.features]
            rows["reasons"] = [json.dumps(list(r), ensure_ascii=False) for r in rows.reasons]
        rows.to_parquet(os.path.join(folder, "scores.parquet"), index=False)
        with open(os.path.join(folder, "status.json"), "w") as f:
            json.dump(status, f)
        link = os.path.join(self.out_dir, ".next")
        if os.path.lexists(link):
            os.remove(link)
        os.symlink(os.path.basename(folder), link)
        os.replace(link, os.path.join(self.out_dir, "current"))
        self._clean(os.path.basename(folder))

    def _clean(self, newest: str) -> None:
        """Keep a few old versions, so a slow reader can finish."""
        old = [os.path.join(self.out_dir, d) for d in os.listdir(self.out_dir) if d.startswith("v-") and d != newest]
        for path in sorted(old, key=os.path.getmtime)[:-4]:
            shutil.rmtree(path, ignore_errors=True)
