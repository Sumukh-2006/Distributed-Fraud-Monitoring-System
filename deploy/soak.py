#!/usr/bin/env python3
"""Writes one line a minute about the running site, then sums it up.

On the server:  python3 deploy/soak.py log /var/tmp/soak.jsonl      Anywhere:  python3 deploy/soak.py report soak.jsonl
"""
import json
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

STATUS = "import json;s=json.load(open('/snapshot/current/status.json'));print(json.dumps(s))"
KEEP = ("updated_at", "latency_p50", "latency_p95", "batch_p50", "batch_p95", "executors", "rejected", "late_dropped", "last_payment")


def sh(*command):
    return subprocess.run(command, capture_output=True, text=True, timeout=50).stdout.strip()


def sample():
    row = {"at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")}
    try:
        status = json.loads(sh("docker", "exec", "fraud-web-1", "python3", "-c", STATUS))
        row.update({k: status.get(k) for k in KEEP})
        row["age_s"] = round((datetime.now(timezone.utc).replace(tzinfo=None) - datetime.fromisoformat(status["updated_at"])).total_seconds())
        row["restarts"] = {n: int(c) for n, c in (line.split() for line in sh(
            "docker", "inspect", "-f", "{{.Name}} {{.RestartCount}}", *sh("docker", "ps", "-aq", "--filter", "name=fraud-").split()
        ).splitlines())}
        row["disk_used_mb"] = shutil.disk_usage(Path.home()).used // 2**20
        row["memory_mb"] = {n: m.split("/")[0].strip() for n, m in (
            line.split(" ", 1) for line in sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}").splitlines())}
    except Exception as error:  # a failed sample is a finding, not a reason to stop
        row["error"] = repr(error)[:200]
    return row


def report(path):
    rows = [json.loads(line) for line in open(path)]
    good = [r for r in rows if "error" not in r]
    fresh = [r for r in good if r["age_s"] <= 60]
    span = datetime.fromisoformat(rows[-1]["at"]) - datetime.fromisoformat(rows[0]["at"])

    def over(key, group):
        values = sorted(r[key] for r in group if r.get(key) is not None)
        return values[len(values) // 2] if values else None

    hours = max(span.total_seconds() / 3600, .01)
    tenth = max(1, len(good) // 10)
    print(json.dumps({
        "from": rows[0]["at"], "to": rows[-1]["at"], "hours": round(hours, 1), "samples": len(rows),
        "page_fresh_share": round(len(fresh) / len(rows), 4), "failed_samples": len(rows) - len(good),
        "restarts_at_end": sum(good[-1]["restarts"].values()),
        "batch_p95_first_tenth": over("batch_p95", good[:tenth]), "batch_p95_last_tenth": over("batch_p95", good[-tenth:]),
        "batch_p95_worst": max(r["batch_p95"] or 0 for r in good),
        "latency_p95_typical": over("latency_p95", good), "rejected": good[-1]["rejected"], "late_dropped": good[-1]["late_dropped"],
        "disk_mb_per_hour": round((good[-1]["disk_used_mb"] - good[0]["disk_used_mb"]) / hours, 1)}, indent=2))


if __name__ == "__main__":
    if sys.argv[1] == "report":
        report(sys.argv[2])
    else:
        while True:
            with open(sys.argv[2], "a") as f:
                f.write(json.dumps(sample()) + "\n")
            time.sleep(60)
