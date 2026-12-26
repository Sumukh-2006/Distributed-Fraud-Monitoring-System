"""Where the pages get their data: the live system's latest files, or a saved run.

LIVE_DIR points at the folder the Spark job publishes to. Without it, or while nothing has
been published there yet, the pages show the recorded run and say so.
"""
import json
import os
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
STALE_SECONDS = 60
IST = timedelta(hours=5, minutes=30)
SIM = "SIM-"
LIVE_SITE = os.getenv("LIVE_SITE", "https://fraudwatch-sumukh.indiasouthcentral.cloudapp.azure.com")


@dataclass
class Feed:
    kind: str  # live, delayed, recorded or empty
    age: float  # seconds since the live system last published
    now: datetime  # the moment the page describes, UTC
    scores: pd.DataFrame  # everything, demo payments included
    status: dict

    @property
    def real(self) -> pd.DataFrame:
        """Without demo payments. Every count and chart uses this."""
        return self.scores[~self.scores.transaction_id.str.startswith(SIM)] if len(self.scores) else self.scores

    @property
    def is_live(self) -> bool:
        return self.kind in ("live", "delayed")


@st.cache_data(max_entries=3, show_spinner=False)
def _read(folder: str):
    path = Path(folder)
    status = json.loads((path / "status.json").read_text())
    scores = pd.read_parquet(path / "scores.parquet")
    if len(scores):
        scores["reasons"] = [json.loads(r) for r in scores.reasons]
        scores["features"] = [json.loads(f) for f in scores.features]
        scores["time_ist"] = scores.event_timestamp + IST
        scores = scores.sort_values("event_timestamp").reset_index(drop=True)
    return scores, status


def load() -> Feed:
    utcnow = datetime.now(timezone.utc).replace(tzinfo=None)
    live = os.getenv("LIVE_DIR")
    if live:
        for _ in range(3):  # a version can be replaced between finding it and reading it
            try:
                scores, status = _read(os.path.realpath(Path(live) / "current"))
                age = max(0.0, (utcnow - datetime.fromisoformat(status["updated_at"])).total_seconds())
                return Feed("live" if age <= STALE_SECONDS else "delayed", age, utcnow, scores, status)
            except (OSError, ValueError, KeyError):
                continue
    try:
        scores, status = _read(os.getenv("RECORDED_DIR", str(HERE / "recorded")))
        return Feed("recorded", 0, datetime.fromisoformat(status["updated_at"]), scores, status)
    except (OSError, ValueError, KeyError):
        return Feed("empty", 0, utcnow, pd.DataFrame(), {})


@st.cache_data(ttl=60, show_spinner=False)
def live_site_is_on() -> bool:
    """The live machine is switched on for demos only, so ask before offering a link to it."""
    try:
        with urllib.request.urlopen(f"{LIVE_SITE}/_stcore/health", timeout=2) as reply:
            return reply.status == 200
    except (OSError, ValueError):
        return False


def results():
    path = ROOT / "evidence" / "v2_results" / "results.json"
    return json.loads(path.read_text()) if path.exists() else None


@st.cache_resource
def launcher():
    """One launcher for every visitor. None when this site is not connected to Kafka."""
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    if not servers or not os.getenv("LIVE_DIR"):
        return None
    import sys

    sys.path.append(str(ROOT / "vm1"))
    from replay import Sender
    from scenarios import Launcher

    return Launcher(Sender(servers, os.getenv("KAFKA_TOPIC", "transactions-live")).send)


def groups(scores: pd.DataFrame) -> list:
    """Groups of three or more accounts joined by flagged payments, newest first.

    Adds the unflagged payments those accounts made to each other, so the picture is complete.
    """
    if not len(scores):
        return []
    parent = {}

    def root(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    flagged = scores[scores.final_decision != "APPROVE"]
    for a, b in zip(flagged.source_account, flagged.destination_account):
        parent[root(a)] = root(b)
    members = {}
    for x in list(parent):
        members.setdefault(root(x), set()).add(x)
    out = []
    for accounts in members.values():
        if len(accounts) < 3:
            continue
        rows = scores[scores.source_account.isin(accounts) & scores.destination_account.isin(accounts)]
        mine = rows[rows.final_decision != "APPROVE"]
        near = rows.event_timestamp.between(mine.event_timestamp.min() - timedelta(minutes=15),
                                            mine.event_timestamp.max() + timedelta(minutes=15))
        rows = rows[near]
        out.append({"accounts": len(accounts), "payments": rows, "total": float(rows.amount.sum()),
                    "last": rows.event_timestamp.max(), "demo": bool(rows.transaction_id.str.startswith(SIM).any())})
    return sorted(out, key=lambda g: g["last"], reverse=True)
