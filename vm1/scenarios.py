#!/usr/bin/env python3
"""Three fixed fraud stories a visitor can launch. Nothing a visitor types ever reaches Kafka.

Each launch uses its own set of reserved accounts, so stories never mix with each other or
with the generated customers. The reserved accounts also make ordinary payments every day
(`add_baseline`), because an account with no history cannot act out of character.

Usage: python vm1/scenarios.py --add-baseline data/v2/live.parquet
"""
import argparse
import threading
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd

RESERVED = 5_900_000_000
SLOTS = 20  # account sets; one is reused after 20 launches, at least 40 minutes later
COOLDOWN = 120
HOME, AWAY = "Pune", "Lagos"
BURST, TAKEOVER, RING, MULES, COLLECTOR, OTHER = 0, 1, 2, range(3, 10), 10, 11
SCENARIOS = {
    "takeover": {"title": "Stolen phone", "about": "One payment, 8 times the usual amount, from a new device and city.",
                 "takes": "about 30 seconds"},
    "burst": {"title": "Rapid payments", "about": "Eight payments from one account within 40 seconds.",
              "takes": "about 1 minute"},
    "ring": {"title": "Mule ring", "about": "One account pays seven others, and each passes the money on.",
             "takes": "4 to 5 minutes"},
}


def account(slot: int, role: int) -> int:
    return RESERVED + slot % SLOTS * 100 + role


def steps(name: str) -> list:
    """(seconds after launch, sender, receiver, amount, away) for one story."""
    if name == "takeover":
        return [(0, TAKEOVER, OTHER, 11_800.0, True)]
    if name == "burst":
        return [(i * 5, BURST, OTHER, 1_450.0 + 35 * i, False) for i in range(8)]
    if name == "ring":
        out = []
        for i, mule in enumerate(MULES):
            amount = 9_000.0 + 650 * i
            out.append((i * 33, RING, mule, amount, False))
            out.append((i * 33 + 75, mule, COLLECTOR, round(amount * 0.95, 2), False))
        return sorted(out)
    raise ValueError(f"unknown scenario: {name!r}")


def event(launch: str, number: int, slot: int, step: tuple, now: datetime) -> dict:
    _, sender, receiver, amount, away = step
    src, dst = account(slot, sender), account(slot, receiver)
    tid = f"{launch}-{number:02d}"
    return {
        "event_id": f"E-{tid}", "transaction_id": tid, "user_id": f"U{src}", "customer_id": f"CUST{src}",
        "source_account": src, "destination_account": dst, "merchant_id": "",
        "device_id": f"new-{launch}" if away else f"home-{src}", "event_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "amount": amount, "currency": "INR", "transaction_type": "TRANSFER", "location": AWAY if away else HOME,
        "channel": "MOBILE_APP", "account_age_days": 900,
    }


class Launcher:
    """One launch at a time and one every two minutes, shared by every visitor."""

    def __init__(self, send, clock=time.time, sleep=time.sleep):
        self.send, self.clock, self.sleep = send, clock, sleep
        self.lock, self.last, self.current = threading.Lock(), None, None

    def wait_seconds(self) -> int:
        return 0 if self.last is None else max(0, int(np.ceil(self.last + COOLDOWN - self.clock())))

    def launch(self, name: str):
        """Starts a story in the background and returns its details, or None if it is too soon."""
        plan = steps(name)  # refuses unknown names before anything is locked or sent
        with self.lock:
            if self.wait_seconds():
                return None
            self.last = self.clock()
            slot = int(self.last // COOLDOWN) % SLOTS
            self.current = {"id": f"SIM-{name}-{int(self.last)}", "name": name, "started": self.last,
                            "total": len(plan), "sent": 0, "failed": False}
        threading.Thread(target=self._play, args=(self.current, plan, slot), daemon=True).start()
        return self.current

    def _play(self, run: dict, plan: list, slot: int):
        for number, step in enumerate(plan):
            self.sleep(max(0, run["started"] + step[0] - self.clock()))
            payment = event(run["id"], number, slot, step, datetime.now(timezone.utc))
            for _ in range(5):
                if self.send([payment]):
                    run["sent"] += 1
                    break
                self.sleep(2)
            else:
                run["failed"] = True
                return


def baseline(first_day: pd.Timestamp, days: int, columns, seed: int = 11) -> pd.DataFrame:
    """One or two ordinary payments a day from every reserved account."""
    rng, rows = np.random.default_rng(seed), []
    for slot in range(SLOTS):
        for role in range(12):
            for day in range(days):
                for _ in range(int(rng.integers(1, 3))):
                    at = first_day + pd.Timedelta(days=day, seconds=int(rng.integers(3 * 3600, 17 * 3600)))
                    step = (0, role, OTHER, round(float(np.exp(rng.normal(7.2, 0.5))), 2), False)
                    e = event("BASE", 0, slot, step, at)
                    e |= {"event_timestamp": at, "destination_account": 5_000_000_000 + int(rng.integers(0, 1000)),
                          "transaction_type": "CARD_PURCHASE", "account_age_days": 900 + day,
                          "is_fraud": False, "fraud_pattern": ""}
                    number = len(rows)
                    e |= {"transaction_id": f"BASE{number:06d}", "event_id": f"E-BASE{number:06d}"}
                    rows.append(e)
    return pd.DataFrame(rows)[list(columns)]


def add_baseline(path: str) -> int:
    df = pd.read_parquet(path)
    if (df.source_account >= RESERVED).any():
        return 0
    first = df.event_timestamp.min().normalize()
    extra = baseline(first, (df.event_timestamp.max().normalize() - first).days + 1, df.columns)
    both = pd.concat([df, extra], ignore_index=True).sort_values(["event_timestamp", "transaction_id"], kind="stable")
    both.to_parquet(path, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    return len(extra)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--add-baseline", required=True, metavar="FILE")
    print("added", add_baseline(a.parse_args().add_baseline), "ordinary payments from reserved accounts")
