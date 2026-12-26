#!/usr/bin/env python3
"""Synthetic payments whose fraud labels come from how each payment was made, not from the rules.

Normal life is simulated first: people with habits, shops, salary runs, shared bills, new
phones and trips. Fraud is inserted afterwards. `is_fraud` is the label a bank would hold,
with a few mistakes before the test days. `fraud_pattern` is the truth. It is for analysis
only and must never reach a model or a Kafka message.

Usage: python vm1/generate_v2.py --out data/v2/train.parquet --seed 42
       python vm1/generate_v2.py --out data/v2/live.parquet --seed 4242
"""
import argparse
import os
from datetime import date

import numpy as np
import pandas as pd

V1_COLUMNS = ["event_id", "transaction_id", "user_id", "customer_id", "source_account", "destination_account",
              "merchant_id", "device_id", "event_timestamp", "amount", "currency", "transaction_type", "location",
              "channel", "account_age_days"]
# Share of fraudulent payments per pattern.
PATTERNS = {"velocity_burst": 0.20, "large_amount": 0.10, "account_takeover": 0.25, "mule_ring": 0.33,
            "round_trip": 0.12}
TEST_DAYS = 2
CITIES = np.array(["Mumbai", "Delhi", "Bengaluru", "Hyderabad", "Chennai", "Kolkata", "Pune", "Ahmedabad",
                   "Dubai", "Singapore", "London", "Lagos"])
CITY_P = np.array([.17, .16, .16, .11, .11, .1, .09, .08, .005, .005, .005, .005])
CHANNELS = np.array(["MOBILE_APP", "UPI", "WEB"])
# Payments per hour of the day in India, relative. Timestamps are stored in UTC.
HOURS_IST = np.array([3, 2, 1.5, 1, 1, 2, 5, 9, 14, 18, 20, 20, 21, 20, 18, 17, 18, 21, 24, 25, 22, 16, 10, 6])
IST_OFFSET = 19800
FIRST_ACCOUNT = 5_000_000_000


class Population:
    """The same people for every payment seed, so the live set matches the training set."""

    def __init__(self, n: int, seed: int = 7):
        rng = np.random.default_rng(seed)
        self.n = n
        self.shops = np.arange(int(n * 0.05))  # the first 5% of accounts are shops
        self.is_shop = np.arange(n) < len(self.shops)
        self.city = rng.choice(len(CITIES), n, p=CITY_P / CITY_P.sum())
        self.device = np.arange(n)
        family = rng.choice(np.arange(len(self.shops), n), int(n * 0.06), replace=False)
        half = len(family) // 2
        self.device[family[:half]] = self.device[family[half:2 * half]]
        self.spend = rng.normal(6.6, 0.8, n)  # log of a typical amount; about 735 INR in the middle
        self.spread = rng.uniform(0.5, 1.1, n)
        self.activity = rng.lognormal(0, 0.8, n)
        self.age = rng.integers(20, 4000, n)
        self.contacts = rng.integers(len(self.shops), n, (n, 8))
        self.shop_p = 1 / np.arange(8, 8 + len(self.shops)) ** 0.9
        self.shop_p /= self.shop_p.sum()


def _times(rng, day_starts, n):
    """Random event times in UTC seconds, following the Indian daily rhythm."""
    hours = rng.choice(24, n, p=HOURS_IST / HOURS_IST.sum())
    ist = hours * 3600 + rng.integers(0, 3600, n)
    return rng.choice(day_starts, n) + (ist - IST_OFFSET) % 86400


def _rows(t, src, dst, amount, pattern="", device=None, city=None):
    n = len(t)
    return pd.DataFrame({
        "t": np.asarray(t, dtype="int64"), "src": np.asarray(src, dtype="int64"), "dst": np.asarray(dst, dtype="int64"),
        "amount": np.asarray(amount, dtype=float), "pattern": pattern,
        "device": np.full(n, -1) if device is None else device, "city": np.full(n, -1) if city is None else city,
    })


def _everyday(rng, pop, days, n):
    src = rng.choice(pop.n, n, p=pop.activity / pop.activity.sum())
    to_shop = rng.random(n) < 0.4
    dst = np.where(to_shop, rng.choice(pop.shops, n, p=pop.shop_p), pop.contacts[src, rng.integers(0, 8, n)])
    stranger = rng.random(n) < 0.08
    dst = np.where(stranger, rng.integers(0, pop.n, n), dst)
    amount = np.minimum(np.exp(rng.normal(pop.spend[src], pop.spread[src])), 48_000)
    big = rng.random(n) < 0.002  # genuine rent, fees, a used scooter
    amount = np.where(big, rng.uniform(50_000, 300_000, n), amount)
    device = np.where(rng.random(n) < 0.01, 10_000_000 + rng.integers(0, 5_000_000, n), -1)  # a new phone
    city = np.where(rng.random(n) < 0.03, rng.integers(0, len(CITIES), n), -1)  # a trip
    return _rows(_times(rng, days, n), src, dst, amount, device=device, city=city)


def _salary_runs(rng, pop, days, count):
    out = []
    for t in _times(rng, days, count):
        staff = rng.integers(len(pop.shops), pop.n, rng.integers(8, 40))
        out.append(_rows(t + np.sort(rng.integers(0, 240, len(staff))), np.full(len(staff), rng.choice(pop.shops)),
                         staff, rng.uniform(8_000, 45_000, len(staff))))
    return out


def _shared_bills(rng, pop, days, count):
    """Friends pay one person, who pays the restaurant. Harmless, but shaped like a mule."""
    out = []
    for t in _times(rng, days, count):
        host = int(rng.integers(len(pop.shops), pop.n))
        friends = rng.integers(len(pop.shops), pop.n, rng.integers(3, 7))
        share = np.round(rng.uniform(200, 6_000), 0)
        paid = t + np.sort(rng.integers(0, 300, len(friends)))
        out.append(_rows(paid, friends, np.full(len(friends), host), np.full(len(friends), share)))
        out.append(_rows([paid[-1] + rng.integers(20, 240)], [host], [rng.choice(pop.shops)],
                         [share * (len(friends) + rng.choice([0, 1]))]))
    return out


def _people(rng, pop, k):
    return rng.choice(np.arange(len(pop.shops), pop.n), k, replace=False)


def _velocity_burst(rng, pop, t):
    k = int(rng.integers(6, 15))
    who, a, b = _people(rng, pop, 3)
    dst = np.where(rng.random(k) < 0.75, a, b)
    amount = np.exp(rng.normal(pop.spend[who], 0.5, k))
    return _rows(t + np.sort(rng.integers(0, 110, k)), np.full(k, who), dst, np.minimum(amount, 45_000))


def _large_amount(rng, pop, t):
    who, to = _people(rng, pop, 2)
    if rng.random() < 0.7:
        return _rows([t], [who], [to], [rng.uniform(50_000, 450_000)])
    return _rows([t, t + int(rng.integers(15, 80))], [who, who], [to, to], rng.uniform(310_000, 500_000, 2))


def _account_takeover(rng, pop, t):
    who = int(rng.choice(np.flatnonzero((pop.age > 365) & ~pop.is_shop)))
    k = int(rng.integers(1, 4))
    if rng.random() < 0.7:  # mostly between midnight and 5 a.m. in India
        t = (t + IST_OFFSET) // 86400 * 86400 - IST_OFFSET + int(rng.integers(0, 5 * 3600))
    amount = np.minimum(np.exp(pop.spend[who]) * rng.uniform(3, 10, k), 48_000 * rng.uniform(0.8, 1, k))
    city = (pop.city[who] + int(rng.integers(1, len(CITIES)))) % len(CITIES)
    return _rows(t + np.cumsum(rng.integers(130, 900, k)), np.full(k, who), _people(rng, pop, k), amount,
                 device=np.full(k, 20_000_000 + int(rng.integers(0, 5_000_000))), city=np.full(k, city))


def _mule_ring(rng, pop, t):
    k = int(rng.integers(5, 11))
    who = _people(rng, pop, k + 3)
    victim, mules, collectors = who[0], who[1:k + 1], who[k + 1:k + 1 + int(rng.integers(1, 3))]
    got = rng.uniform(1_500, 20_000, k)
    at = t + np.cumsum(rng.integers(32, 46, k))  # slow enough to stay under the five-in-two-minutes rule
    return pd.concat([
        _rows(at, np.full(k, victim), mules, got),
        _rows(at + rng.integers(60, 200, k), mules, rng.choice(collectors, k), got * rng.uniform(0.90, 0.98, k)),
    ])


def _round_trip(rng, pop, t):
    a, b, c = _people(rng, pop, 3)
    first = rng.uniform(3_000, 30_000)
    fee = rng.uniform(0.97, 0.99, 2)
    return _rows(t + np.cumsum(rng.integers(100, 280, 3)), [a, b, c], [b, c, a],
                 [first, first * fee[0], first * fee[0] * fee[1]])


MAKERS = {"velocity_burst": _velocity_burst, "large_amount": _large_amount, "account_takeover": _account_takeover,
          "mule_ring": _mule_ring, "round_trip": _round_trip}


def generate(seed: int, start: date, days: int = 14, tps: float = 0.5, accounts: int = 20000,
             fraud_rate: float = 0.01, label_noise: float = 0.02) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    pop = Population(accounts)
    begin = int(pd.Timestamp(start).timestamp())
    end = begin + days * 86400
    day_starts = begin + 86400 * np.arange(days)
    total = int(tps * 86400 * days)

    parts = _salary_runs(rng, pop, day_starts, total // 4000) + _shared_bills(rng, pop, day_starts, total // 400)
    for pattern, share in PATTERNS.items():
        made, goal = 0, total * fraud_rate * share
        while made < goal:
            # Walk through the days evenly, so every split contains every pattern.
            t = int(_times(rng, day_starts[int(made / goal * days):][:1], 1)[0])
            rows = MAKERS[pattern](rng, pop, t).assign(pattern=pattern)
            rows = rows if rows.t.between(begin, end - 1).all() else rows.iloc[0:0]
            parts.append(rows)
            made += len(rows)
    parts.append(_everyday(rng, pop, day_starts, total - sum(map(len, parts))))

    df = pd.concat(parts, ignore_index=True)
    df = df[(df.src != df.dst) & df.t.between(begin, end - 1)]
    df = df.sort_values(["t", "src", "dst", "amount"], kind="stable").reset_index(drop=True)
    n, src, dst = len(df), df.src.to_numpy(), df.dst.to_numpy()

    truth = (df.pattern != "").to_numpy()
    label = truth.copy()
    before_test = (df.t < end - TEST_DAYS * 86400).to_numpy() if days > TEST_DAYS else np.zeros(n, bool)
    frauds, normal = np.flatnonzero(truth & before_test), np.flatnonzero(~truth & before_test)
    flips = int(round(len(frauds) * label_noise))
    label[rng.choice(frauds, flips, replace=False)] = False
    label[rng.choice(normal, flips, replace=False)] = True

    device = np.where(df.device < 0, pop.device[src], df.device)
    city = np.where(df.city < 0, pop.city[src], df.city)
    to_shop = pop.is_shop[dst]
    kind = np.where(to_shop, rng.choice(["CARD_PURCHASE", "PAYMENT", "BILL_PAYMENT"], n), "TRANSFER")
    number = pd.Series(np.arange(1, n + 1)).astype(str).str.zfill(8)
    return pd.DataFrame({
        "event_id": "E" + number, "transaction_id": "TXN" + number,
        "user_id": [f"U{s:06d}" for s in src], "customer_id": [f"CUST{s:07d}" for s in src],
        "source_account": FIRST_ACCOUNT + src, "destination_account": FIRST_ACCOUNT + dst,
        "merchant_id": np.where(to_shop, [f"MRC{d:05d}" for d in dst], ""),
        "device_id": [f"d{d:08d}" for d in device],
        "event_timestamp": pd.to_datetime(df.t, unit="s"), "amount": df.amount.round(2), "currency": "INR",
        "transaction_type": kind, "location": CITIES[city], "channel": rng.choice(CHANNELS, n, p=[.5, .35, .15]),
        "account_age_days": pop.age[src] + (df.t.to_numpy() - begin) // 86400,
        "is_fraud": label, "fraud_pattern": df.pattern,
    })


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--out", required=True)
    a.add_argument("--seed", type=int, default=42)
    a.add_argument("--start", type=date.fromisoformat, default=date(2026, 11, 30))
    a.add_argument("--days", type=int, default=14)
    a.add_argument("--tps", type=float, default=0.5)
    a.add_argument("--accounts", type=int, default=20000)
    o = a.parse_args()
    df = generate(o.seed, o.start, o.days, o.tps, o.accounts)
    os.makedirs(os.path.dirname(o.out) or ".", exist_ok=True)
    # Spark 3.3 reads microsecond timestamps, not nanoseconds.
    df.to_parquet(o.out, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    print(f"{o.out}: {len(df):,} payments, {(df.fraud_pattern != '').mean():.2%} fraud")
    print(df.fraud_pattern.replace("", "normal").value_counts().to_string())


if __name__ == "__main__":
    main()
