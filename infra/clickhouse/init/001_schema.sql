-- GTA Pulse ClickHouse schema.
-- Pattern per source: Kafka engine table (consumer) -> materialized view -> MergeTree (storage).
-- Runs once, on first container start with an empty volume.

CREATE DATABASE IF NOT EXISTS pulse;

-- ============================================================ Twitch stream snapshots (raw, no chatter PII)
-- Streamer logins are public broadcaster handles, not viewer PII.
CREATE TABLE pulse.twitch_streams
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

CREATE TABLE pulse.kafka_twitch_streams
(
    polled_at_ms UInt64, stream_id String, user_login String, title String,
    viewer_count UInt32, language String, started_at String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'raw.twitch.streams',
         kafka_group_name = 'ch_twitch_streams', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW pulse.mv_twitch_streams TO pulse.twitch_streams AS
SELECT fromUnixTimestamp64Milli(toInt64(polled_at_ms), 'UTC') AS polled_at,
       stream_id, user_login, title, viewer_count, language,
       parseDateTime64BestEffortOrZero(started_at, 3, 'UTC') AS started_at
FROM pulse.kafka_twitch_streams;

-- ============================================================ Twitch chat: PII-SAFE (from Spark)
CREATE TABLE pulse.twitch_chat
(
    event_time      DateTime64(3, 'UTC'),
    channel         LowCardinality(String),
    username_hash   FixedString(64),
    username_masked String,
    message         String
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (channel, event_time);

CREATE TABLE pulse.kafka_pii_twitch_chat
(
    ts_ms UInt64, channel String, username_hash String, username_masked String, message String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'pii.twitch.chat',
         kafka_group_name = 'ch_pii_twitch_chat', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100, kafka_flush_interval_ms = 1000;  -- 1s flush: see 004

CREATE MATERIALIZED VIEW pulse.mv_twitch_chat TO pulse.twitch_chat AS
SELECT fromUnixTimestamp64Milli(toInt64(ts_ms), 'UTC') AS event_time,
       channel, username_hash, username_masked, message
FROM pulse.kafka_pii_twitch_chat;

-- ============================================================ Twitch chat: IDENTIFIED (admin only, 30-day TTL)
-- Real usernames, read straight from the restricted raw topic. Short TTL = data minimisation.
CREATE TABLE pulse.twitch_chat_identified
(
    event_time DateTime64(3, 'UTC'),
    channel    LowCardinality(String),
    username   String,
    message    String
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (channel, event_time)
TTL toDateTime(event_time) + INTERVAL 30 DAY DELETE;

CREATE TABLE pulse.kafka_raw_twitch_chat
(
    ts_ms UInt64, channel String, username String, message String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'raw.twitch.chat',
         kafka_group_name = 'ch_raw_twitch_chat', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100, kafka_flush_interval_ms = 1000;  -- 1s flush: see 004

CREATE MATERIALIZED VIEW pulse.mv_twitch_chat_identified TO pulse.twitch_chat_identified AS
SELECT fromUnixTimestamp64Milli(toInt64(ts_ms), 'UTC') AS event_time, channel, username, message
FROM pulse.kafka_raw_twitch_chat;

-- ============================================================ Spark aggregates
CREATE TABLE pulse.viewers_1m
(
    window_start  DateTime('UTC'),
    total_viewers UInt64,
    live_streams  UInt32
)
ENGINE = ReplacingMergeTree
ORDER BY window_start;

CREATE TABLE pulse.kafka_viewers_1m
(
    window_start String, total_viewers UInt64, live_streams UInt32
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'agg.twitch.viewers_1m',
         kafka_group_name = 'ch_viewers_1m', kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW pulse.mv_viewers_1m TO pulse.viewers_1m AS
SELECT parseDateTimeBestEffort(window_start, 'UTC') AS window_start, total_viewers, live_streams
FROM pulse.kafka_viewers_1m;

CREATE TABLE pulse.chat_1m
(
    window_start    DateTime('UTC'),
    channel         LowCardinality(String),
    messages        UInt64,
    unique_chatters UInt64
)
ENGINE = ReplacingMergeTree
ORDER BY (window_start, channel);

CREATE TABLE pulse.kafka_chat_1m
(
    window_start String, channel String, messages UInt64, unique_chatters UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'agg.twitch.chat_1m',
         kafka_group_name = 'ch_chat_1m', kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW pulse.mv_chat_1m TO pulse.chat_1m AS
SELECT parseDateTimeBestEffort(window_start, 'UTC') AS window_start, channel, messages, unique_chatters
FROM pulse.kafka_chat_1m;

-- ============================================================ Reddit
CREATE TABLE pulse.reddit_posts
(
    created_at DateTime('UTC'),
    fetched_at DateTime64(3, 'UTC'),
    kind       LowCardinality(String),   -- post | comment
    id         String,
    subreddit  LowCardinality(String),
    author_hash FixedString(64),
    title      String,
    body       String,
    score      Int32,
    num_comments UInt32
)
ENGINE = ReplacingMergeTree(fetched_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY (subreddit, id);

-- Reddit authors arrive already hashed by Spark (pii.reddit.posts). No identified Reddit table exists.
CREATE TABLE pulse.kafka_pii_reddit_posts
(
    created_utc Float64, fetched_at_ms UInt64, kind String, id String, subreddit String,
    author_hash String, title String, body String, score Int32, num_comments UInt32
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'pii.reddit.posts',
         kafka_group_name = 'ch_pii_reddit_posts', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW pulse.mv_reddit_posts TO pulse.reddit_posts AS
SELECT toDateTime(toUInt32(created_utc), 'UTC') AS created_at,
       fromUnixTimestamp64Milli(toInt64(fetched_at_ms), 'UTC') AS fetched_at,
       kind, id, subreddit, author_hash, title, body, score, num_comments
FROM pulse.kafka_pii_reddit_posts;

-- ============================================================ YouTube
CREATE TABLE pulse.youtube_videos
(
    polled_at     DateTime64(3, 'UTC'),
    video_id      String,
    title         String,
    channel_title LowCardinality(String),
    view_count    UInt64,
    like_count    UInt64,
    comment_count UInt64
)
ENGINE = MergeTree
ORDER BY (video_id, polled_at);

CREATE TABLE pulse.kafka_youtube_videos
(
    polled_at_ms UInt64, video_id String, title String, channel_title String,
    view_count UInt64, like_count UInt64, comment_count UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'raw.youtube.videos',
         kafka_group_name = 'ch_youtube_videos', kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW pulse.mv_youtube_videos TO pulse.youtube_videos AS
SELECT fromUnixTimestamp64Milli(toInt64(polled_at_ms), 'UTC') AS polled_at,
       video_id, title, channel_title, view_count, like_count, comment_count
FROM pulse.kafka_youtube_videos;

-- ============================================================ Audit log
CREATE TABLE pulse.audit_access
(
    ts         DateTime64(3, 'UTC'),
    viewer     String,
    role       LowCardinality(String),
    action     LowCardinality(String),
    resource   String,
    columns    Array(String)
)
ENGINE = MergeTree
ORDER BY ts
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE;

CREATE TABLE pulse.kafka_audit_access
(
    ts_ms UInt64, viewer String, role String, action String, resource String, columns Array(String)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092', kafka_topic_list = 'audit.access',
         kafka_group_name = 'ch_audit_access', kafka_format = 'JSONEachRow';

CREATE MATERIALIZED VIEW pulse.mv_audit_access TO pulse.audit_access AS
SELECT fromUnixTimestamp64Milli(toInt64(ts_ms), 'UTC') AS ts, viewer, role, action, resource, columns
FROM pulse.kafka_audit_access;
