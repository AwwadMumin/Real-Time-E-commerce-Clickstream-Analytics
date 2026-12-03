"""Replay the e-commerce CSV into Kafka in event_time order.          Owner: Mu'min

Usage (from repo root):
    python -m producer.producer --file data/sample/events_sample.csv --speedup 600
    python -m producer.producer --file data/raw/sample_5M.csv --rate 3000
    python -m producer.producer --file data/sample/events_sample.csv --dry-run --limit 5

--speedup 600 means 10 minutes of dataset time are sent in 1 second of real time.
--speedup 0 sends as fast as possible (no sleeping).
--rate 3000 sends 3,000 events per second of real time, ignoring the gaps between event times.
Events keep their original event_time in both modes.
"""
import argparse
import csv
import hashlib
import json
import sys
import time
from datetime import datetime, timezone

from common import config
from common.schema import EVENT_TYPES

TIME_FMT = "%Y-%m-%d %H:%M:%S"


def make_event_id(row: dict) -> str:
    key = f"{row['user_session']}|{row['event_time']}|{row['event_type']}|{row['product_id']}"
    return hashlib.sha1(key.encode()).hexdigest()[:16]


def _int_or_none(v):
    return int(v) if v not in (None, "") else None


def _float_or_none(v):
    return float(v) if v not in (None, "") else None


def to_event(row: dict) -> dict | None:
    """CSV row -> contract event (docs/CONTRACTS.md §2). Returns None for rows we drop."""
    if row.get("event_type") not in EVENT_TYPES:
        return None
    event_time = row["event_time"].replace(" UTC", "").strip()  # Kaggle format: '2019-10-01 00:00:00 UTC'
    row = {**row, "event_time": event_time}
    return {
        "event_id": make_event_id(row),
        "event_time": event_time,
        "event_type": row["event_type"],
        "product_id": _int_or_none(row.get("product_id")),
        "category_id": _int_or_none(row.get("category_id")),
        "category_code": row.get("category_code") or None,
        "brand": row.get("brand") or None,
        "price": _float_or_none(row.get("price")),
        "user_id": _int_or_none(row.get("user_id")),
        "user_session": row.get("user_session") or None,
    }


def build_producer():
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        key_serializer=lambda k: str(k).encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=20,
        acks=1,
        retries=5,
    )


class Delivery:
    """Counts what Kafka confirmed. `send` alone does not say whether the event arrived."""

    def __init__(self):
        self.delivered = 0
        self.failed = 0
        self.first_error = None

    def ok(self, _metadata):
        self.delivered += 1

    def error(self, exc):
        self.failed += 1
        if self.first_error is None:
            self.first_error = exc


def due_after(sent: int, elapsed_event_time: float, speedup: float, rate: float | None) -> float:
    """Seconds after the start of the replay at which the next event should be sent."""
    if rate:
        return sent / rate
    return elapsed_event_time / speedup if speedup > 0 else 0.0


def replay(path: str, speedup: float, limit: int | None, dry_run: bool, rate: float | None = None) -> int:
    """Sends the file to Kafka. Returns the number of events Kafka did not confirm."""
    producer = None if dry_run else build_producer()
    delivery = Delivery()
    sent = 0
    first_event_ts = None
    start_wall = time.monotonic()

    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            event = to_event(row)
            if event is None:
                continue

            ts = datetime.strptime(event["event_time"], TIME_FMT).replace(tzinfo=timezone.utc).timestamp()
            if first_event_ts is None:
                first_event_ts = ts
            due = due_after(sent, ts - first_event_ts, speedup, rate)
            delay = due - (time.monotonic() - start_wall)
            if delay > 0:
                time.sleep(delay)

            if dry_run:
                print(json.dumps(event))
            else:
                future = producer.send(config.TOPIC_EVENTS, key=event["user_id"], value=event)
                future.add_callback(delivery.ok)
                future.add_errback(delivery.error)

            sent += 1
            if sent % 10_000 == 0:
                average = sent / max(time.monotonic() - start_wall, 1e-9)
                print(f"sent={sent:,}  rate={average:,.0f} ev/s  at={event['event_time']}", file=sys.stderr)
            if limit and sent >= limit:
                break

    if producer:
        producer.flush()
        producer.close()
    seconds = max(time.monotonic() - start_wall, 1e-9)
    print(f"done: {sent:,} events in {seconds:,.1f} s ({sent / seconds:,.0f} ev/s)", file=sys.stderr)
    if producer:
        print(f"delivered: {delivery.delivered:,}  failed: {delivery.failed:,}", file=sys.stderr)
        if delivery.failed:
            print(f"first error: {delivery.first_error!r}", file=sys.stderr)
    return delivery.failed


def positive_float(text: str) -> float:
    value = float(text)
    if not value > 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return value


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--file", required=True)
    pace = p.add_mutually_exclusive_group()
    pace.add_argument("--speedup", type=float, default=600, help="replay event time this many times faster")
    pace.add_argument("--rate", type=positive_float, default=None, help="fixed number of events per second")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending to Kafka")
    args = p.parse_args()
    failed = replay(args.file, args.speedup, args.limit, args.dry_run, args.rate)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
