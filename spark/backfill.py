"""One-off batch backfill from the Parquet archive (e.g. after the Kafka/ClickHouse volumes
were lost). Reuses pipeline.py's own transformations, so hashes, masks and per-minute
numbers are identical to what the live job would have produced.

  archive raw.twitch.chat    -> pii.twitch.chat        (ClickHouse: twitch_chat)
                             -> agg.twitch.chat_1m     (ClickHouse: chat_1m)
  archive raw.twitch.streams -> agg.twitch.viewers_1m  (ClickHouse: viewers_1m, platform twitch)
  archive raw.kick.streams   -> agg.kick.viewers_1m    (ClickHouse: viewers_1m, platform kick)
  every raw topic            -> $BACKFILL_OUT/<topic>/ as JSON lines, for loading the raw-fed
                                tables (twitch_streams, kick_streams, twitch_chat_identified)
                                straight into ClickHouse

It deliberately writes NOTHING to raw.* topics: the archiver would re-archive those
messages and the live Spark job would process them a second time.

Not idempotent for twitch_chat (plain MergeTree): run it once per date range. The agg
tables are ReplacingMergeTree keyed on the window, so re-running those is harmless.

Usage (from the repo root; the spark image only bakes in pipeline.py, so mount this file):
  docker compose --profile pipeline run --rm --no-deps \
    -v "$PWD/spark/backfill.py:/opt/app/backfill.py:ro" \
    -v "$PWD/data/archive:/archive:ro" -v "$PWD/data/backfill:/backfill-out" \
    spark /opt/spark/bin/spark-submit --master 'local[4]' /opt/app/backfill.py --dates 2026-11-19
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import BOOTSTRAP, CHAT, STREAMS, chat_1m, parse, pii_twitch_chat, viewers_1m

ARCHIVE = os.getenv("ARCHIVE_DIR", "/archive")
OUT = os.getenv("BACKFILL_OUT", "/backfill-out")


def load(spark: SparkSession, topic: str, dates: list[str]) -> DataFrame:
    """Archived messages for `topic` on `dates`, de-duplicated: the archiver is
    at-least-once, and (partition, offset) identifies a message within one Kafka run."""
    paths = [f"{ARCHIVE}/{topic}/date={d}" for d in dates]
    df = (spark.read.option("recursiveFileLookup", "true").option("pathGlobFilter", "*.parquet")
          .parquet(*paths))
    return df.dropDuplicates(["kafka_partition", "kafka_offset"]).select("value")


def to_kafka(df: DataFrame, topic: str) -> int:
    out = df.select(F.to_json(F.struct(*df.columns)).alias("value")).cache()
    n = out.count()
    (out.write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", topic).save())
    out.unpersist()
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dates", required=True, help="comma-separated archive dates, e.g. 2026-11-19")
    dates = ap.parse_args().dates.split(",")

    spark = (SparkSession.builder.appName("gta-pulse-backfill")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = {t: load(spark, t, dates).cache() for t in ("raw.twitch.chat", "raw.twitch.streams", "raw.kick.streams")}
    for topic, df in raw.items():
        n = df.count()
        df.write.mode("overwrite").text(f"{OUT}/{topic}")
        print(f"BACKFILL raw {topic}: {n} unique messages -> {OUT}/{topic}")

    chat = parse(raw["raw.twitch.chat"], CHAT, "ts_ms")
    results = {
        "pii.twitch.chat": to_kafka(pii_twitch_chat(chat), "pii.twitch.chat"),
        "agg.twitch.chat_1m": to_kafka(chat_1m(chat, streaming=False), "agg.twitch.chat_1m"),
        "agg.twitch.viewers_1m": to_kafka(
            viewers_1m(parse(raw["raw.twitch.streams"], STREAMS, "polled_at_ms"), streaming=False),
            "agg.twitch.viewers_1m"),
        "agg.kick.viewers_1m": to_kafka(
            viewers_1m(parse(raw["raw.kick.streams"], STREAMS, "polled_at_ms"), streaming=False),
            "agg.kick.viewers_1m"),
    }
    for topic, n in results.items():
        print(f"BACKFILL kafka {topic}: {n} rows")
    spark.stop()


if __name__ == "__main__":
    main()
