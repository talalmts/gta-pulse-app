"""Load test: replay archived launch data into Kafka at N x real speed (or flat out).

Writes to a separate `loadtest.*` topic by default so real data is never polluted.
Reports producer throughput and broker-ack latency (p50/p95/p99).

  python -m scripts.replay --topic raw.twitch.chat --speed 10
  python -m scripts.replay --topic raw.twitch.chat --max        # as fast as possible
  python -m scripts.replay --topic raw.twitch.chat --date 2026-11-19 --speed 20
"""
from __future__ import annotations

import argparse
import statistics
import time
from pathlib import Path

import pyarrow.dataset as ds
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from common.kafka_io import env


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True, help="archived source topic, e.g. raw.twitch.chat")
    ap.add_argument("--target", help="destination topic (default loadtest.<topic>)")
    ap.add_argument("--date", help="only replay this date=YYYY-MM-DD partition")
    ap.add_argument("--speed", type=float, default=10.0, help="multiple of real time")
    ap.add_argument("--max", action="store_true", help="ignore timing, send as fast as possible")
    ap.add_argument("--archive", default=env("ARCHIVE_DIR", "/data/archive"))
    args = ap.parse_args()

    target = args.target or "loadtest." + args.topic.removeprefix("raw.")
    src = Path(args.archive) / args.topic
    if args.date:
        src = src / f"date={args.date}"
    table = ds.dataset(src, format="parquet", partitioning="hive").to_table(
        columns=["kafka_ts_ms", "key", "value"]).sort_by("kafka_ts_ms")
    rows = table.num_rows
    print(f"replaying {rows:,} messages from {src} -> {target}")

    bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092")
    AdminClient({"bootstrap.servers": bootstrap}).create_topics(
        [NewTopic(target, num_partitions=6, replication_factor=1)])
    time.sleep(1)
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 20,
                  "compression.type": "zstd", "queue.buffering.max.messages": 1_000_000})

    latencies: list[float] = []

    def on_ack(err, _msg, sent_at):
        if err is None:
            latencies.append((time.perf_counter() - sent_at) * 1000)

    ts, keys, vals = (table.column(c).to_pylist() for c in ("kafka_ts_ms", "key", "value"))
    t0_data, t0_wall = ts[0], time.perf_counter()
    for i in range(rows):
        if not args.max:
            due = t0_wall + (ts[i] - t0_data) / 1000 / args.speed
            if (delay := due - time.perf_counter()) > 0:
                time.sleep(delay)
        sent_at = time.perf_counter()
        while True:
            try:
                p.produce(target, vals[i].encode(), key=keys[i].encode() if keys[i] else None,
                          on_delivery=lambda e, m, s=sent_at: on_ack(e, m, s))
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    p.flush(60)
    elapsed = time.perf_counter() - t0_wall

    q = statistics.quantiles(latencies, n=100) if len(latencies) >= 100 else None
    print(f"\nsent {len(latencies):,}/{rows:,} in {elapsed:.1f}s -> {len(latencies) / elapsed:,.0f} msgs/sec")
    if q:
        print(f"ack latency ms: p50={q[49]:.1f}  p95={q[94]:.1f}  p99={q[98]:.1f}")


if __name__ == "__main__":
    main()
