#!/usr/bin/env python3
"""Sends generated payments to Kafka, keyed by source account.

live    (default) forever, dated to the present. Whole days are added, so 9 a.m. stays 9 a.m.
as-is   a fixed file once, original dates, for failure experiments that compare two runs
rate    --rate N payments per second dated now, for the speed test only

Every message is acknowledged before the clock moves on. If a send fails, the same payments
are sent again; Spark removes repeats by transaction_id.
"""
import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

log = logging.getLogger("replay")
CATCH_UP = timedelta(seconds=60)
SPAN = timedelta(days=14)
CHUNK_SECONDS = 20  # shorter than the 30 s the graph waits for slower partitions
LABELS = ["is_fraud", "fraud_pattern"]


def _messages(rows: pd.DataFrame, shift: timedelta = timedelta(0), prefix: str = "") -> list:
    rows = rows.drop(columns=[c for c in LABELS if c in rows])
    rows = rows.assign(
        transaction_id=prefix + rows.transaction_id,
        event_timestamp=(rows.event_timestamp + shift).dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    return rows.to_dict("records")


def next_events(df: pd.DataFrame, now: datetime, last_sent: datetime) -> list:
    """Payments dated in (last_sent, now], reaching back at most 60 seconds."""
    since = max(last_sent, now - CATCH_UP)
    origin = df.event_timestamp.iloc[0].normalize().to_pydatetime()
    out = []
    for cycle in range((since - origin) // SPAN, (now - origin) // SPAN + 1):
        shift = cycle * SPAN
        ts = df.event_timestamp
        first, last = ts.searchsorted(since - shift, "right"), ts.searchsorted(now - shift, "right")
        if last > first:
            out += _messages(df.iloc[first:last], shift, f"L{cycle}-")
    return out


def chunks_as_is(df: pd.DataFrame, late_every: int = 0, late_by: int = 0):
    """The file in order, cut where event time crosses a 20 s boundary.

    With late_every=100 and late_by=40, every 100th payment is sent 40 s of event time too late.
    """
    due = df.event_timestamp.astype("datetime64[ns]").astype("int64") // 1_000_000_000
    if late_every:
        due = due + (np.arange(len(df)) % late_every == late_every - 1) * late_by
        order = np.argsort(due.to_numpy(), kind="stable")
        df, due = df.iloc[order], due.iloc[order]
    for _, rows in df.groupby(due // CHUNK_SECONDS, sort=False):
        yield _messages(rows)


class Sender:
    def __init__(self, servers: str, topic: str):
        self.servers, self.topic, self.producer = servers, topic, None

    def _connect(self):
        from kafka import KafkaProducer

        self.producer = KafkaProducer(
            bootstrap_servers=self.servers.split(","), acks="all", retries=5, linger_ms=5, batch_size=262_144,
            max_in_flight_requests_per_connection=1,  # a retry cannot overtake a later message
            key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode(),
        )

    def send(self, events: list) -> bool:
        """True only when every message is stored on all in-sync brokers."""
        try:
            if self.producer is None:
                self._connect()
            pending = [self.producer.send(self.topic, key=str(e["source_account"]), value=e) for e in events]
            for f in pending:
                f.get(timeout=30)
            return True
        except Exception as error:  # broker down, leader election, timeout: try the same payments again
            log.warning("send failed, will retry: %r", error)
            if self.producer is not None:
                self.producer.close(timeout=1)
                self.producer = None
            return False

    def send_until_stored(self, events: list):
        while not self.send(events):
            time.sleep(2)


COPY_STEP = 1_000_000  # account numbers between two copies of the population


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run_live(df, sender):
    last, sent = utcnow(), 0
    while True:
        now = utcnow().replace(microsecond=0)
        events = next_events(df, now, last)
        if not events or sender.send(events):
            last, sent = now, sent + len(events)
            if events and sent % 100 < len(events):
                log.info("sent %d payments", sent)
        time.sleep(1)


def run_as_is(df, sender, pace, twice=False, late_every=0, late_by=0):
    sent = 0
    for events in chunks_as_is(df, late_every, late_by):
        sender.send_until_stored(events)
        if twice:
            sender.send_until_stored(events)
        sent += len(events)
        time.sleep(len(events) / pace)
    log.info("done: %d payments", sent)


def rate_payment(rows, i, copies):
    """Payment number i of a rate run. With several copies, each is a separate population of accounts making the
    same payments, so that more traffic means more customers and not the same customers paying more often."""
    row = rows[(i // copies) % len(rows)]
    shift = (i % copies) * COPY_STEP
    return {**row, "source_account": row["source_account"] + shift, "destination_account": row["destination_account"] + shift}


def run_rate(df, sender, rate, seconds, tag, copies=1):
    began, sent = time.time(), 0
    rows = df.head(50_000).drop(columns=[c for c in LABELS if c in df]).to_dict("records")
    while time.time() - began < seconds:
        due = int((time.time() - began) * rate) - sent
        now = utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
        sender.send_until_stored([
            {**rate_payment(rows, sent + i, copies), "transaction_id": f"{tag}{sent + i}", "event_timestamp": now}
            for i in range(due)
        ])
        sent += due
        time.sleep(0.1)
    log.info("done: %d payments in %.1f s", sent, time.time() - began)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.ERROR)
    a = argparse.ArgumentParser()
    a.add_argument("--input", required=True)
    a.add_argument("--mode", choices=["live", "as-is", "rate"], default="live")
    a.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    a.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "transactions-live"))
    a.add_argument("--rate", type=float, default=100, help="payments per second (as-is and rate modes)")
    a.add_argument("--seconds", type=int, default=180, help="length of a rate run")
    a.add_argument("--copies", type=int, default=1, help="rate mode: separate populations of accounts to spread payments over")
    a.add_argument("--tag", default=utcnow().strftime("R%H%M%S-"), help="start of every transaction_id in a rate run")
    a.add_argument("--limit", type=int, default=0)
    a.add_argument("--since", type=pd.Timestamp, help="skip payments before this time")
    a.add_argument("--twice", action="store_true", help="as-is mode: send every payment two times")
    a.add_argument("--late-every", type=int, default=0, help="as-is mode: hold back every Nth payment")
    a.add_argument("--late-by", type=int, default=0, help="as-is mode: seconds of event time to hold it back")
    o = a.parse_args()
    df = pd.read_parquet(o.input)
    df = df[df.event_timestamp >= o.since] if o.since else df
    df = df.head(o.limit) if o.limit else df
    sender = Sender(o.bootstrap, o.topic)
    if o.mode == "live":
        run_live(df, sender)
    elif o.mode == "as-is":
        run_as_is(df, sender, o.rate, o.twice, o.late_every, o.late_by)
    else:
        run_rate(df, sender, o.rate, o.seconds, o.tag, o.copies)


if __name__ == "__main__":
    main()
