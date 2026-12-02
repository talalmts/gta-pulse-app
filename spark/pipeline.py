"""GTA Pulse streaming job (PySpark Structured Streaming).

  1. PII layer   : raw.twitch.chat  -> pii.twitch.chat   (salted SHA-256 + masked, raw username dropped)
                   raw.reddit.posts -> pii.reddit.posts  (author hashed)
  2. Aggregates  : 1-minute tumbling windows on event time, emitted once per window
                   (append mode) after the watermark passes.
                   raw.twitch.streams -> agg.twitch.viewers_1m · raw.twitch.chat -> agg.twitch.chat_1m
                   raw.kick.streams   -> agg.kick.viewers_1m

Output topics and JSON shapes are the contract ClickHouse reads (infra/clickhouse/init).

Offsets live in Spark checkpoints (/checkpoints/<query>), not in Kafka consumer groups.
On a query's FIRST start (no checkpoint yet):
  - PII queries start from the committed offsets of $SEED_OFFSETS_FROM_GROUP when set
    (the old Flink group), else from earliest. twitch_chat in ClickHouse is a plain
    MergeTree, so re-reading would duplicate rows.
  - Aggregate queries always start from earliest: their ClickHouse tables are
    ReplacingMergeTree keyed on the window, so recomputing history is idempotent and
    gives complete first windows.
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s pipeline: %(message)s")
log = logging.getLogger("pipeline")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
CHECKPOINTS = Path(os.getenv("CHECKPOINT_DIR", "/checkpoints"))
TRIGGER = os.getenv("TRIGGER_INTERVAL", "10 seconds")
# The chat PII stream feeds the dashboard's live feed, so it runs on a short trigger of its
# own. The 1-minute aggregates keep TRIGGER: their output only changes once a minute.
CHAT_TRIGGER = os.getenv("CHAT_TRIGGER_INTERVAL", "1 second")
SEED_GROUP = os.getenv("SEED_OFFSETS_FROM_GROUP", "")
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "200000")
SALT = os.getenv("PII_SALT") or ""
if not SALT:
    raise SystemExit("PII_SALT must be set (see .env)")

# ------------------------------------------------------------------ source schemas
CHAT = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("channel", T.StringType()),
    T.StructField("username", T.StringType()),
    T.StructField("message", T.StringType()),
])
STREAMS = T.StructType([
    T.StructField("poll_id", T.StringType()),
    T.StructField("polled_at_ms", T.LongType()),
    T.StructField("stream_id", T.StringType()),
    T.StructField("user_login", T.StringType()),
    T.StructField("viewer_count", T.IntegerType()),
])
REDDIT = T.StructType([
    T.StructField("created_utc", T.DoubleType()),
    T.StructField("fetched_at_ms", T.LongType()),
    T.StructField("kind", T.StringType()),
    T.StructField("id", T.StringType()),
    T.StructField("subreddit", T.StringType()),
    T.StructField("author", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("body", T.StringType()),
    T.StructField("score", T.IntegerType()),
    T.StructField("num_comments", T.IntegerType()),
])


# ------------------------------------------------------------------ PII helpers
def salted_hash(col: Column) -> Column:
    return F.sha2(F.concat(F.lit(SALT), F.lower(col)), 256)


def masked(col: Column) -> Column:
    """'username' -> 'u***e'; 1-2 char names -> '***'."""
    return (F.when(F.length(col) <= 2, F.lit("***"))
             .otherwise(F.concat(F.substring(col, 1, 1), F.lit("***"), F.substring(col, -1, 1))))


# ------------------------------------------------------------------ transformations (stream or batch)
def parse(raw: DataFrame, schema: T.StructType, required: str) -> DataFrame:
    """Kafka value -> typed columns. Unparseable records (all-null) are dropped, like
    Flink's json.ignore-parse-errors; producers already route invalid data to dlq.invalid."""
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("r"))
               .select("r.*").where(F.col(required).isNotNull()))


def pii_twitch_chat(chat: DataFrame) -> DataFrame:
    u = F.col("username")
    return chat.where(u.isNotNull()).select(
        "ts_ms", "channel",
        salted_hash(u).alias("username_hash"),
        masked(u).alias("username_masked"),
        "message",
    )


def pii_reddit_posts(posts: DataFrame) -> DataFrame:
    a = F.col("author")
    # '[deleted]' identifies no one, keep it readable.
    return posts.select(
        "created_utc", "fetched_at_ms", "kind", "id", "subreddit",
        F.when(a == "[deleted]", a).otherwise(salted_hash(a)).alias("author_hash"),
        "title", "body", "score", "num_comments",
    )


def viewers_1m(streams: DataFrame, streaming: bool = True) -> DataFrame:
    df = streams.withColumn("event_time", F.timestamp_millis("polled_at_ms"))
    if streaming:
        df = df.withWatermark("event_time", "30 seconds")
    # Dividing by distinct polls makes this robust to 0, 1 or 2 polls landing in one minute.
    # Streaming Spark has no COUNT(DISTINCT); size(collect_set) is the exact equivalent.
    g = df.groupBy(F.window("event_time", "1 minute")).agg(
        F.sum(F.col("viewer_count").cast("long")).alias("viewers_sum"),
        F.size(F.collect_set("poll_id")).alias("polls"),
        F.size(F.collect_set("stream_id")).alias("live_streams"),
    )
    return g.select(
        F.date_format("window.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
        F.expr("viewers_sum div polls").alias("total_viewers"),
        F.col("live_streams").cast("long").alias("live_streams"),
    )


def chat_1m(chat: DataFrame, streaming: bool = True) -> DataFrame:
    df = chat.withColumn("event_time", F.timestamp_millis("ts_ms"))
    if streaming:
        df = df.withWatermark("event_time", "10 seconds")
    g = df.groupBy(F.window("event_time", "1 minute"), "channel").agg(
        F.count(F.lit(1)).alias("messages"),
        F.size(F.collect_set(F.lower("username"))).alias("unique_chatters"),
    )
    return g.select(
        F.date_format("window.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
        "channel",
        "messages",
        F.col("unique_chatters").cast("long").alias("unique_chatters"),
    )


# ------------------------------------------------------------------ I/O
def has_checkpoint(query: str) -> bool:
    d = CHECKPOINTS / query / "offsets"
    return d.is_dir() and any(d.iterdir())


def group_offsets(topic: str, group: str) -> str:
    """Committed offsets of `group` as a Spark startingOffsets JSON. Partitions without
    a commit start from earliest (-2). Reads only: never joins or commits to the group."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False})
    try:
        parts = c.list_topics(topic, timeout=15).topics[topic].partitions
        committed = c.committed([TopicPartition(topic, p) for p in parts], timeout=15)
    finally:
        c.close()
    offsets = {str(tp.partition): (tp.offset if tp.offset >= 0 else -2) for tp in committed}
    return json.dumps({topic: offsets})


def read(spark: SparkSession, topic: str, query: str, seed: bool) -> DataFrame:
    start = "earliest"
    if seed and SEED_GROUP and not has_checkpoint(query):
        start = group_offsets(topic, SEED_GROUP)
        log.info("%s: first start, seeding offsets from group %r: %s", query, SEED_GROUP, start)
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", start)
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
            .option("failOnDataLoss", "false")
            .load())


def to_kafka(df: DataFrame, topic: str, query: str, mode: str, trigger: str = TRIGGER):
    return (df.select(F.to_json(F.struct(*df.columns)).alias("value"))
              .writeStream.queryName(query)
              .format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP)
              .option("topic", topic)
              .option("checkpointLocation", str(CHECKPOINTS / query))
              .outputMode(mode)
              .trigger(processingTime=trigger)
              .start())


def main() -> None:
    spark = (SparkSession.builder.appName("gta-pulse")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    chat = lambda q, seed: parse(read(spark, "raw.twitch.chat", q, seed), CHAT, "ts_ms")  # noqa: E731

    to_kafka(pii_twitch_chat(chat("pii_twitch_chat", True)), "pii.twitch.chat", "pii_twitch_chat", "append",
             CHAT_TRIGGER)
    to_kafka(pii_reddit_posts(parse(read(spark, "raw.reddit.posts", "pii_reddit_posts", True), REDDIT, "id")),
             "pii.reddit.posts", "pii_reddit_posts", "append")
    to_kafka(viewers_1m(parse(read(spark, "raw.twitch.streams", "agg_viewers_1m", False), STREAMS, "polled_at_ms")),
             "agg.twitch.viewers_1m", "agg_viewers_1m", "append")
    to_kafka(chat_1m(chat("agg_chat_1m", False)), "agg.twitch.chat_1m", "agg_chat_1m", "append")

    # Kick: same snapshot shape as Twitch, so the same per-minute logic. Separate query and
    # topic: adding a source to an existing checkpointed query isn't allowed in Spark.
    to_kafka(viewers_1m(parse(read(spark, "raw.kick.streams", "agg_kick_viewers_1m", False), STREAMS, "polled_at_ms")),
             "agg.kick.viewers_1m", "agg_kick_viewers_1m", "append")

    log.info("%d streaming queries running: %s", len(spark.streams.active), [q.name for q in spark.streams.active])
    spark.streams.awaitAnyTermination()  # any query failing exits the container -> compose restarts it


if __name__ == "__main__":
    main()
