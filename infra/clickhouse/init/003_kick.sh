#!/usr/bin/env bash
# Kick + multi-platform aggregates. Idempotent, so it serves both paths:
#   - fresh volume:    runs automatically after 001_schema.sql / 002_roles.sh
#   - existing volume: `make migrate` (captured data is kept)
#
# 1. viewers_1m gets a `platform` column IN ITS SORTING KEY (ReplacingMergeTree dedupes on
#    the key, so without it a Kick and a Twitch row for the same minute would collapse).
#    ClickHouse can't add a defaulted column to a sorting key in place, so: build a new
#    table, copy rows as 'twitch', swap names, re-point the Twitch MV.
# 2. Kick tables: stream snapshots (raw.kick.streams) and per-minute viewers (agg.kick.viewers_1m).
set -euo pipefail

ch() { clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"; }

has_platform=$(ch -q "SELECT count() FROM system.columns WHERE database='pulse' AND table='viewers_1m' AND name='platform'")
if [ "$has_platform" = "0" ]; then
  echo "migrating pulse.viewers_1m -> platform-aware sorting key"
  ch --multiquery <<'SQL'
DROP TABLE IF EXISTS pulse.viewers_1m_new;
CREATE TABLE pulse.viewers_1m_new
(
    window_start  DateTime('UTC'),
    total_viewers UInt64,
    live_streams  UInt32,
    platform      LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY (window_start, platform);

-- Stop the Twitch MV first so no rows land in the old table mid-copy. Its Kafka engine
-- table keeps the consumer-group offset, so nothing is lost: the new MV resumes from it.
DROP VIEW IF EXISTS pulse.mv_viewers_1m;
INSERT INTO pulse.viewers_1m_new SELECT window_start, total_viewers, live_streams, 'twitch' FROM pulse.viewers_1m FINAL;
EXCHANGE TABLES pulse.viewers_1m AND pulse.viewers_1m_new;
DROP TABLE pulse.viewers_1m_new;

CREATE MATERIALIZED VIEW pulse.mv_viewers_1m TO pulse.viewers_1m AS
SELECT parseDateTimeBestEffort(window_start, 'UTC') AS window_start, total_viewers, live_streams, 'twitch' AS platform
FROM pulse.kafka_viewers_1m;
SQL
else
  echo "pulse.viewers_1m already platform-aware"
fi

ch --multiquery <<'SQL'
-- ============================================================ Kick stream snapshots
-- Broadcaster slugs are public channel handles, not viewer PII (same as twitch_streams).
CREATE TABLE IF NOT EXISTS pulse.kick_streams
(
    polled_at    DateTime64(3, 'UTC'),
    stream_id    String,
    user_login   LowCardinality(String),
    title        String,
    viewer_count UInt32,
    language     LowCardinality(String),
    started_at   DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(polled_at)
ORDER BY (polled_at, user_login);

CREATE TABLE IF NOT EXISTS pulse.kafka_kick_streams
(
    polled_at_ms UInt64, stream_id String, user_login String, title String,
    viewer_count UInt32, language String, started_at String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'raw.kick.streams',
         kafka_group_name = 'ch_kick_streams', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.mv_kick_streams TO pulse.kick_streams AS
SELECT fromUnixTimestamp64Milli(toInt64(polled_at_ms), 'UTC') AS polled_at,
       stream_id, user_login, title, viewer_count, language,
       parseDateTime64BestEffortOrZero(started_at, 3, 'UTC') AS started_at
FROM pulse.kafka_kick_streams;

-- ============================================================ Kick per-minute viewers (from Spark)
CREATE TABLE IF NOT EXISTS pulse.kafka_kick_viewers_1m
(
    window_start String, total_viewers UInt64, live_streams UInt32
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'agg.kick.viewers_1m',
         kafka_group_name = 'ch_kick_viewers_1m', kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.mv_kick_viewers_1m TO pulse.viewers_1m AS
SELECT parseDateTimeBestEffort(window_start, 'UTC') AS window_start, total_viewers, live_streams, 'kick' AS platform
FROM pulse.kafka_kick_viewers_1m;

-- ============================================================ grants (role_admin already has pulse.*)
GRANT SELECT ON pulse.viewers_1m   TO role_analyst, role_public;
GRANT SELECT ON pulse.kick_streams TO role_analyst, role_public;
SQL

echo "kick migration done"
