#!/usr/bin/env bash
# Low-latency chat ingest. Idempotent: runs on a fresh volume after 001-003, and via
# `make migrate` on an existing one (captured data is kept).
#
# The Kafka engine flushes a block to its materialized view every stream_flush_interval_ms
# (7.5 s by default), which alone made chat show up 0-7.5 s late. 1 s is plenty for chat
# volume (~100 msg/s) and keeps ClickHouse parts reasonably sized.
#
# Kafka-engine settings can't be ALTERed, so the Kafka table and its MV are recreated.
# Offsets live in the Kafka consumer group (kafka_group_name), not in the table: anything
# produced during the swap is read once the new table attaches, so nothing is lost.
set -euo pipefail

ch() { clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"; }

has_setting() {
  ch -q "SELECT count() FROM system.tables WHERE database='pulse' AND name='$1'
         AND create_table_query LIKE '%kafka_flush_interval_ms%'"
}

if [ "$(has_setting kafka_pii_twitch_chat)" = "0" ]; then
  echo "recreating pulse.kafka_pii_twitch_chat with kafka_flush_interval_ms = 1000"
  ch --multiquery <<'SQL'
DROP VIEW IF EXISTS pulse.mv_twitch_chat;
DROP TABLE IF EXISTS pulse.kafka_pii_twitch_chat;
CREATE TABLE pulse.kafka_pii_twitch_chat
(
    ts_ms UInt64, channel String, username_hash String, username_masked String, message String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'pii.twitch.chat',
         kafka_group_name = 'ch_pii_twitch_chat', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100, kafka_flush_interval_ms = 1000;
CREATE MATERIALIZED VIEW pulse.mv_twitch_chat TO pulse.twitch_chat AS
SELECT fromUnixTimestamp64Milli(toInt64(ts_ms), 'UTC') AS event_time,
       channel, username_hash, username_masked, message
FROM pulse.kafka_pii_twitch_chat;
SQL
fi

if [ "$(has_setting kafka_raw_twitch_chat)" = "0" ]; then
  echo "recreating pulse.kafka_raw_twitch_chat with kafka_flush_interval_ms = 1000"
  ch --multiquery <<'SQL'
DROP VIEW IF EXISTS pulse.mv_twitch_chat_identified;
DROP TABLE IF EXISTS pulse.kafka_raw_twitch_chat;
CREATE TABLE pulse.kafka_raw_twitch_chat
(
    ts_ms UInt64, channel String, username String, message String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'raw.twitch.chat',
         kafka_group_name = 'ch_raw_twitch_chat', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100, kafka_flush_interval_ms = 1000;
CREATE MATERIALIZED VIEW pulse.mv_twitch_chat_identified TO pulse.twitch_chat_identified AS
SELECT fromUnixTimestamp64Milli(toInt64(ts_ms), 'UTC') AS event_time, channel, username, message
FROM pulse.kafka_raw_twitch_chat;
SQL
fi

echo "low-latency chat migration done"
