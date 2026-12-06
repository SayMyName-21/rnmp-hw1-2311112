import argparse
import heapq
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

FLUSH_SENSOR_ID = "__FLUSH__"
FLUSH_TS_MS = int(datetime(2100, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
DEFAULT_CSV = Path(__file__).resolve().parent.parent / "data" / "2026-09_pms5003.csv"


def parse_args():
    p = argparse.ArgumentParser(description="Replay Sensor.Community PMS5003 CSV into Kafka")
    p.add_argument("--csv", default=str(DEFAULT_CSV))
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="sensor-raw")
    p.add_argument("--speedup", type=float, default=60.0,
                   help="event-time seconds per wall second; 0 = as fast as possible")
    p.add_argument("--late-prob", type=float, default=0.0,
                   help="probability that a record is held back and sent out of order")
    p.add_argument("--max-delay-sec", type=float, default=120.0,
                   help="max event-time delay of a held-back record")
    p.add_argument("--limit", type=int, default=0, help="max number of records, 0 = all")
    p.add_argument("--start", default=None, help="UTC start, e.g. 2026-09-01T00:00:00")
    p.add_argument("--end", default=None, help="UTC end (exclusive), e.g. 2026-09-02T00:00:00")
    p.add_argument("--sensors", default=None, help="comma separated sensor_id filter")
    p.add_argument("--flush", action="store_true",
                   help="send a far-future marker to every partition at the end")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--log-every", type=int, default=50000)
    return p.parse_args()


def to_ms(value):
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return int(round(ts.timestamp() * 1000))


def load(args):
    df = pd.read_csv(
        args.csv,
        sep=";",
        usecols=["sensor_id", "lat", "lon", "timestamp", "P1", "P2", "P0"],
        dtype={"sensor_id": "string"},
        low_memory=False,
    )
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce", format="ISO8601")
    df = df.dropna(subset=["ts", "sensor_id"])
    df["ts"] = df["ts"].dt.as_unit("ms").astype("int64")
    for c in ["lat", "lon", "P1", "P2", "P0"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    if args.start:
        df = df[df["ts"] >= to_ms(args.start)]
    if args.end:
        df = df[df["ts"] < to_ms(args.end)]
    if args.sensors:
        wanted = {s.strip() for s in args.sensors.split(",") if s.strip()}
        df = df[df["sensor_id"].isin(wanted)]
    df = df.sort_values(["ts", "sensor_id"], kind="stable")
    if args.limit and args.limit > 0:
        df = df.head(args.limit)
    return df.drop(columns=["timestamp"]).reset_index(drop=True)


def num(v):
    return None if pd.isna(v) else float(v)


def make_record(row):
    return {
        "sensor_id": row.sensor_id,
        "ts": int(row.ts),
        "p1": num(row.P1),
        "p2": num(row.P2),
        "p0": num(row.P0),
        "lat": num(row.lat),
        "lon": num(row.lon),
    }


def encode_key(key):
    return key.encode("utf-8")


def encode_value(value):
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


class Pacer:
    def __init__(self, speedup):
        self.speedup = speedup
        self.wall0 = None
        self.event0 = None

    def wait(self, event_ts):
        if self.speedup <= 0:
            return
        if self.wall0 is None:
            self.wall0 = time.monotonic()
            self.event0 = event_ts
            return
        target = self.wall0 + (event_ts - self.event0) / 1000.0 / self.speedup
        delay = target - time.monotonic()
        if delay > 0:
            time.sleep(delay)


def main():
    args = parse_args()
    rng = random.Random(args.seed)

    t0 = time.time()
    df = load(args)
    if df.empty:
        print("No records after filtering", file=sys.stderr)
        return 1
    print(f"Loaded {len(df):,} records, {df['sensor_id'].nunique():,} sensors, "
          f"{datetime.fromtimestamp(df['ts'].iloc[0] / 1000, timezone.utc):%Y-%m-%d %H:%M} .. "
          f"{datetime.fromtimestamp(df['ts'].iloc[-1] / 1000, timezone.utc):%Y-%m-%d %H:%M} UTC "
          f"in {time.time() - t0:.1f}s")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        linger_ms=20,
        batch_size=256 * 1024,
        acks=1,
    )

    pacer = Pacer(args.speedup)
    held = []
    seq = 0
    sent = 0
    delayed = 0
    max_delay_ms = int(args.max_delay_sec * 1000)
    start_wall = time.time()

    def send(rec):
        nonlocal sent
        producer.send(args.topic, key=encode_key(rec["sensor_id"]), value=encode_value(rec))
        sent += 1
        if args.log_every and sent % args.log_every == 0:
            ev = datetime.fromtimestamp(rec["ts"] / 1000, timezone.utc)
            print(f"sent={sent:,} delayed={delayed:,} held={len(held)} event_time={ev:%Y-%m-%d %H:%M:%S}")

    try:
        for row in df.itertuples(index=False):
            rec = make_record(row)
            ts = rec["ts"]
            while held and held[0][0] <= ts:
                _, _, late_rec = heapq.heappop(held)
                send(late_rec)
            pacer.wait(ts)
            if args.late_prob > 0 and max_delay_ms > 0 and rng.random() < args.late_prob:
                release = ts + rng.randint(1000, max(1000, max_delay_ms))
                heapq.heappush(held, (release, seq, rec))
                seq += 1
                delayed += 1
                continue
            send(rec)
        while held:
            release, _, late_rec = heapq.heappop(held)
            pacer.wait(release)
            send(late_rec)

        if args.flush:
            partitions = sorted(producer.partitions_for(args.topic) or [0])
            for p in partitions:
                producer.send(args.topic, key=encode_key(FLUSH_SENSOR_ID), partition=p,
                              value=encode_value({"sensor_id": FLUSH_SENSOR_ID, "ts": FLUSH_TS_MS, "flush": True}))
            print(f"Flush marker ts={FLUSH_TS_MS} sent to partitions {partitions}")
    except KeyboardInterrupt:
        print("Interrupted")
    finally:
        producer.flush()
        producer.close()

    print(f"Done: sent={sent:,} delayed={delayed:,} wall={time.time() - start_wall:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
