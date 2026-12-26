#!/usr/bin/env python3
"""How much can it handle? Sends payments at fixed rates and measures time to a decision.

Runs its own copy of the system next to nothing else: stop the live one first.

  python3 deploy/bench.py                       all steps, about 30 minutes
  python3 deploy/bench.py --only ladder         rates 50 to 1000, 4 partitions, 2 workers
"""
import argparse
import csv
import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "evidence" / "v2_speed"
SERVICES = ["kafka1", "namenode", "datanode1", "spark-master", "worker1"]
MEASURE = """
import sys
from pyspark.sql import functions as F
from app.stream_job import build_spark_session
s = build_spark_session(); s.sparkContext.setLogLevel("OFF")
t = s.table("iceberg.default.transaction_scores_" + sys.argv[1]).where(F.col("transaction_id").startswith(sys.argv[2]))
r = t.agg(F.count("*").alias("n"), F.expr("percentile(%s, array(0.5, 0.95))" % "cast(scored_at as double) - cast(kafka_ts as double)").alias("p"),
          (F.max("scored_at").cast("double") - F.max("kafka_ts").cast("double")).alias("drain")).first()
print("MEASURED", r.n, *(r.p or [0, 0]), r.drain)
"""


class Bench:
    def __init__(self, partitions, workers, squeeze=False):
        self.run = f"bench_{int(time.time())}"
        self.env = {**os.environ, "COMPOSE_PROJECT_NAME": "fraudbench", "RUN_ID": self.run, "TOPIC": self.run,
                    "PARTITIONS": str(partitions), "MAX_OFFSETS_PER_TRIGGER": "10000"}
        self.partitions, self.workers, self.squeeze = partitions, workers, squeeze

    def dc(self, *args, **kw):
        p = subprocess.run(["docker", "compose", "-f", "deploy/compose.yml", "--progress", "quiet", *args],
                           cwd=ROOT, env=self.env, text=True, **kw)
        if p.returncode:
            raise SystemExit(f"failed with {p.returncode}: {' '.join(args)[:200]}\n{(p.stdout or '')[-2000:]}")
        return p

    def logs(self, since=None):
        extra = ["--since", since] if since else []
        p = subprocess.run(["docker", "logs", *extra, "fraudbench-stream-1"], capture_output=True, text=True)
        return p.stdout + p.stderr

    def start(self):
        self.dc("up", "-d", *SERVICES, *(["worker2"] if self.workers == 2 else []))
        self.dc("run", "--rm", "topics", stdout=subprocess.DEVNULL)
        self.dc("up", "-d", "--no-deps", "stream")
        self.wait("Streaming query started", 420)
        # The first batches also start Python and compile code, so they are not measured
        self.measure("WARM-", self.send(20, 60, "WARM-"))

    def wait(self, text, seconds):
        until = time.time() + seconds
        while text not in self.logs():
            if time.time() > until:
                raise SystemExit(f"gave up waiting for: {text}\n{self.logs()[-3000:]}")
            time.sleep(3)

    def send(self, rate, seconds, tag):
        p = self.dc("run", "--rm", "--no-deps", "-T", "replay", "python3", "vm1/replay.py", "--input", "/data/live.parquet",
                    "--mode", "rate", "--rate", str(rate), "--seconds", str(seconds), "--tag", tag,
                    "--copies", str(1 if self.squeeze else max(1, round(rate / 50))),
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        return int(re.search(r"done: (\d+) payments", p.stdout).group(1))

    def measure(self, tag, expect):
        for _ in range(40):
            p = self.dc("run", "--rm", "--no-deps", "-T", "-w", "/work/vm2", "-e", "SPARK_MASTER_URL=local[1]", "stream",
                        "python3", "-c", MEASURE, self.run, tag, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            n, p50, p95, drain = re.search(r"MEASURED (\S+) (\S+) (\S+) (\S+)", p.stdout).groups()
            if int(n) >= expect:
                return float(p50), float(p95), float(drain)
            time.sleep(5)
        raise SystemExit(f"only {n} of {expect} payments were scored")

    def step(self, rate, seconds):
        tag, since = f"B{rate}-", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        sent = self.send(rate, seconds, tag)
        if sent < rate * seconds * .95:
            raise SystemExit(f"the sender managed only {sent / seconds:.0f} of {rate} payments a second")
        time.sleep(15)
        p50, p95, drain = self.measure(tag, sent)
        took = sorted(float(s) for n, s in re.findall(r"Job: \[Batch \d+\] (\d+) payments in ([\d.]+) s", self.logs(since)) if int(n))
        row = {"rate": rate, "accounts": "same" if self.squeeze else "grow with rate", "partitions": self.partitions, "workers": self.workers, "payments": sent,
               "p50_s": round(p50, 1), "p95_s": round(p95, 1), "batch_p95_s": took[int(len(took) * .95)],
               "seconds_to_finish_after_last": round(drain, 1), "keeps_up": drain < 25}
        print(json.dumps(row), flush=True)
        return row

    def stop(self):
        self.dc("down", "-v")


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--only", choices=["ladder", "partitions", "workers"])
    a.add_argument("--squeeze", action="store_true", help="keep 20,000 accounts at every rate, so each pays more often")
    a.add_argument("--rates", type=int, nargs="+", default=[50, 200, 500, 1000])
    a.add_argument("--seconds", type=int, default=180)
    a.add_argument("--compare-at", type=int, default=500, help="rate for the 1-partition and 1-worker runs")
    o = a.parse_args()
    plans = {"ladder": (4, 2, o.rates), "partitions": (1, 2, [o.compare_at]), "workers": (4, 1, [o.compare_at])}
    OUT.mkdir(parents=True, exist_ok=True)
    rows = []
    for name, (partitions, workers, rates) in plans.items():
        if o.only and o.only != name:
            continue
        bench = Bench(partitions, workers, o.squeeze)
        try:
            bench.start()
            for rate in rates:
                rows.append(bench.step(rate, o.seconds))
                with open(OUT / f"results_{o.only or 'all'}{'_squeeze' if o.squeeze else ''}.csv", "w", newline="") as f:
                    w = csv.DictWriter(f, rows[0].keys())
                    w.writeheader()
                    w.writerows(rows)
                if not rows[-1]["keeps_up"]:
                    break  # a faster rate would only wait longer
        finally:
            bench.stop()


if __name__ == "__main__":
    main()
