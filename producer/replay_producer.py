"""
Replay NYC TLC High Volume FHV trips into a Kafka topic (Confluent Cloud).

Each trip is emitted as a JSON event when the trip COMPLETES (dropoff_datetime),
in true time order, but compressed in time: with --speed 600, ten minutes of
real trip time pass every real second.

Deliberate messiness (so the Silver layer has real work to do):
  - duplicates : the same event is sent twice
  - late events: the event is held back and arrives thousands of events later
  - malformed  : the JSON is truncated (Silver should quarantine these)

Examples (run from the project root, venv active):
  python producer/replay_producer.py --dry-run --max-events 20
  python producer/replay_producer.py --max-events 10000 --speed 2000
  python producer/replay_producer.py --start 2025-11-01 --days 2 --speed 600
"""
import argparse
import glob
import heapq
import json
import os
import random
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow.parquet as pq

EVENT_TIME_COL = "dropoff_datetime"
TS_COLS = ["request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime"]
CHUNK = 50_000


def parse_args():
    p = argparse.ArgumentParser(description="Replay TLC trips into Kafka")
    p.add_argument("--data-dir", default="data/raw", help="folder with fhvhv_tripdata_YYYY-MM.parquet files")
    p.add_argument("--start", default="2025-11-01", help="first day to replay (YYYY-MM-DD)")
    p.add_argument("--days", type=float, default=1, help="how many days of trips to replay")
    p.add_argument("--speed", type=float, default=600,
                   help="simulated seconds per real second (0 = no pacing, as fast as possible)")
    p.add_argument("--max-events", type=int, default=0, help="stop after this many source events (0 = all)")
    p.add_argument("--dup-rate", type=float, default=0.01, help="fraction of events sent twice")
    p.add_argument("--late-rate", type=float, default=0.005, help="fraction of events delivered late")
    p.add_argument("--bad-rate", type=float, default=0.002, help="fraction of events sent as truncated JSON")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dry-run", action="store_true", help="do not connect to Kafka; print sample messages")
    return p.parse_args()


def month_keys(start, end):
    """YYYY-MM keys from the month before `start` through the month of `end`."""
    first = (start.replace(day=1) - timedelta(days=1)).replace(day=1)
    keys, cur = [], first
    while cur <= end:
        keys.append(cur.strftime("%Y-%m"))
        cur = (cur.replace(day=28) + timedelta(days=4)).replace(day=1)
    return set(keys)


def load_slice(data_dir, start, end):
    keys = month_keys(start, end)
    frames = []
    for f in sorted(glob.glob(os.path.join(data_dir, "fhvhv_tripdata_*.parquet"))):
        m = re.search(r"(\d{4}-\d{2})\.parquet$", f)
        if not m or m.group(1) not in keys:
            continue
        t = pq.read_table(f, filters=[(EVENT_TIME_COL, ">=", start), (EVENT_TIME_COL, "<", end)])
        print(f"  read {os.path.basename(f)}: {t.num_rows:,} rows in window")
        frames.append(t.to_pandas())
    if not frames:
        sys.exit(f"No parquet files found in {data_dir} for the requested window")
    df = pd.concat(frames, ignore_index=True)
    df = df.sort_values(EVENT_TIME_COL, kind="stable").reset_index(drop=True)
    return df


def to_payloads(chunk):
    out = chunk.copy()
    for c in TS_COLS:
        out[c] = out[c].dt.strftime("%Y-%m-%dT%H:%M:%S")
    out = out.astype(object).where(out.notna(), None)
    return out.to_dict("records")


def _default(o):
    if hasattr(o, "item"):
        return o.item()
    raise TypeError(f"not JSON serializable: {type(o)}")


class DryRunProducer:
    """Stands in for the Kafka producer so you can test without any connection."""

    def __init__(self):
        self.shown = 0

    def produce(self, topic, key=None, value=None, callback=None):
        if self.shown < 3:
            print(f"  [dry-run] key={key} value={value[:220]}...")
            self.shown += 1
        if callback:
            callback(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=0):
        return 0


def make_producer(dry_run):
    if dry_run:
        return DryRunProducer()
    from dotenv import load_dotenv
    from confluent_kafka import Producer

    load_dotenv()
    return Producer({
        "bootstrap.servers": os.environ["CONFLUENT_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["CONFLUENT_API_KEY"],
        "sasl.password": os.environ["CONFLUENT_API_SECRET"],
        "linger.ms": 50,
        "compression.type": "lz4",
        "enable.idempotence": True,
    })


class Stats:
    def __init__(self):
        self.sent = self.delivered = self.failed = 0
        self.dups = self.late = self.bad = 0

    def callback(self, err, msg):
        if err:
            self.failed += 1
            if self.failed <= 5:
                print("delivery failed:", err)
        else:
            self.delivered += 1


def send(producer, topic, key, value, stats):
    while True:
        try:
            producer.produce(topic, key=key, value=value, callback=stats.callback)
            break
        except BufferError:
            producer.poll(0.5)
    stats.sent += 1
    producer.poll(0)


def main():
    args = parse_args()
    start = datetime.strptime(args.start, "%Y-%m-%d")
    end = start + timedelta(days=args.days)
    topic = os.environ.get("TOPIC_RAW", "trips.raw")
    if not args.dry_run:
        from dotenv import load_dotenv
        load_dotenv()
        topic = os.environ.get("TOPIC_RAW", "trips.raw")

    print(f"Loading trips completed between {start} and {end} ...")
    df = load_slice(args.data_dir, start, end)
    n = len(df) if not args.max_events else min(len(df), args.max_events)
    print(f"Replaying {n:,} events to topic '{topic}' "
          f"({'dry run' if args.dry_run else 'LIVE'}), speed={args.speed}x")

    rel = (df[EVENT_TIME_COL] - df[EVENT_TIME_COL].iloc[0]).dt.total_seconds().to_numpy()
    producer = make_producer(args.dry_run)
    stats = Stats()
    rng = random.Random(args.seed)
    held = []  # heap of (release_index, source_index, key, value)
    t0 = time.monotonic()

    try:
        for chunk_start in range(0, n, CHUNK):
            chunk = df.iloc[chunk_start:min(chunk_start + CHUNK, n)]
            for j, rec in enumerate(to_payloads(chunk)):
                i = chunk_start + j

                while held and held[0][0] <= i:
                    _, _, hkey, hval = heapq.heappop(held)
                    send(producer, topic, hkey, hval, stats)

                if args.speed > 0:
                    ahead = rel[i] / args.speed - (time.monotonic() - t0)
                    if ahead > 0.002:
                        time.sleep(ahead)

                rec["event_id"] = f"{args.start}-{i:08d}"
                rec["event_ts"] = rec[EVENT_TIME_COL]
                rec["produced_ts"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                key = str(rec["PULocationID"])
                value = json.dumps(rec, default=_default)

                r = rng.random()
                if r < args.bad_rate:
                    send(producer, topic, key, value[: int(len(value) * 0.6)], stats)
                    stats.bad += 1
                elif r < args.bad_rate + args.late_rate:
                    heapq.heappush(held, (i + rng.randint(2000, 20000), i, key, value))
                    stats.late += 1
                else:
                    send(producer, topic, key, value, stats)
                    if rng.random() < args.dup_rate:
                        send(producer, topic, key, value, stats)
                        stats.dups += 1

                if (i + 1) % 50_000 == 0:
                    el = time.monotonic() - t0
                    print(f"  {i + 1:,}/{n:,} events | event time {rec['event_ts']} | "
                          f"{stats.sent / max(el, 1e-9):,.0f} msg/s | elapsed {el:,.0f}s")

        while held:
            _, _, hkey, hval = heapq.heappop(held)
            send(producer, topic, hkey, hval, stats)
    except KeyboardInterrupt:
        print("\nInterrupted, flushing what is buffered ...")

    producer.flush(60)
    print(f"\nDone. produced={stats.sent:,} delivered={stats.delivered:,} failed={stats.failed:,} "
          f"| duplicates={stats.dups:,} late={stats.late:,} malformed={stats.bad:,} "
          f"| {time.monotonic() - t0:,.0f}s")


if __name__ == "__main__":
    main()