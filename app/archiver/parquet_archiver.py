"""Archives every raw.* topic to hourly-partitioned Parquet files.

This is the insurance policy: launch week can't be re-captured, but from this
archive you can rebuild ClickHouse, change the Spark job, or replay for load tests.

Layout:  /data/archive/<topic>/date=YYYY-MM-DD/hour=HH/part-<epoch>-<n>.parquet
Columns: kafka_partition, kafka_offset, kafka_ts_ms, key, value (raw JSON string)

Schema-agnostic on purpose (raw JSON string), so a producer change never breaks the archive.
At-least-once: offsets are committed only after the Parquet file is safely written.
"""
from __future__ import annotations

import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

from common.kafka_io import env, setup_logging

log = logging.getLogger("archiver")
ROOT = Path(env("ARCHIVE_DIR", "/data/archive"))
FLUSH_SECONDS = 60
FLUSH_ROWS = 50_000

SCHEMA = pa.schema([
    ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()),
    ("kafka_ts_ms", pa.int64()),
    ("key", pa.string()),
    ("value", pa.string()),
])


def flush(buffers: dict, seq: int) -> int:
    for (topic, date, hour), rows in buffers.items():
        if not rows:
            continue
        out = ROOT / topic / f"date={date}" / f"hour={hour}"
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"part-{int(time.time())}-{seq:06d}.parquet"
        tmp = path.with_suffix(".tmp")
        table = pa.Table.from_pydict({k: [r[i] for r in rows] for i, k in enumerate(SCHEMA.names)}, schema=SCHEMA)
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, path)     # atomic: readers never see half-written files
        seq += 1
        log.info("wrote %s rows -> %s", len(rows), path.relative_to(ROOT))
    buffers.clear()
    return seq


def main() -> None:
    setup_logging()
    c = Consumer({
        "bootstrap.servers": env("KAFKA_BOOTSTRAP", "localhost:9092"),
        "group.id": "archiver",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe(["^raw\\..*"])
    buffers: dict[tuple, list] = defaultdict(list)
    pending, seq, last_flush = 0, 0, time.time()

    while True:
        msg = c.poll(1.0)
        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("consumer error: %s", msg.error())
            else:
                ts = msg.timestamp()[1]
                dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
                buffers[(msg.topic(), dt.strftime("%Y-%m-%d"), dt.strftime("%H"))].append((
                    msg.partition(), msg.offset(), ts,
                    msg.key().decode() if msg.key() else None,
                    msg.value().decode("utf-8", errors="replace"),
                ))
                pending += 1
        if pending and (pending >= FLUSH_ROWS or time.time() - last_flush >= FLUSH_SECONDS):
            seq = flush(buffers, seq)
            c.commit(asynchronous=False)
            pending, last_flush = 0, time.time()


if __name__ == "__main__":
    main()
