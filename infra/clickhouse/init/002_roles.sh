#!/usr/bin/env bash
# Role-based access, enforced by ClickHouse itself (not just the UI):
#
#   role_admin    everything, including real Twitch usernames + the audit log
#   role_analyst  hashed usernames (can count unique users, can't identify them)
#   role_public   masked usernames only (u***3), no hashes, no audit log
#
# The Kafka-engine tables (kafka_*) are never granted to anyone but admin:
# SELECTing from them consumes messages.
set -euo pipefail

clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<SQL
CREATE ROLE IF NOT EXISTS role_admin;
CREATE ROLE IF NOT EXISTS role_analyst;
CREATE ROLE IF NOT EXISTS role_public;

-- admin
GRANT SELECT ON pulse.* TO role_admin;

-- analyst: full PII-safe tables, nothing identified
GRANT SELECT ON pulse.twitch_streams  TO role_analyst;
GRANT SELECT ON pulse.twitch_chat     TO role_analyst;
GRANT SELECT ON pulse.viewers_1m      TO role_analyst;
GRANT SELECT ON pulse.chat_1m         TO role_analyst;
GRANT SELECT ON pulse.reddit_posts    TO role_analyst;
GRANT SELECT ON pulse.youtube_videos  TO role_analyst;

-- public: column-level grants, no username_hash / author_hash
GRANT SELECT ON pulse.twitch_streams  TO role_public;
GRANT SELECT(event_time, channel, username_masked, message) ON pulse.twitch_chat TO role_public;
GRANT SELECT ON pulse.viewers_1m      TO role_public;
GRANT SELECT ON pulse.chat_1m         TO role_public;
GRANT SELECT(created_at, fetched_at, kind, id, subreddit, title, body, score, num_comments) ON pulse.reddit_posts TO role_public;
GRANT SELECT ON pulse.youtube_videos  TO role_public;

CREATE USER IF NOT EXISTS analyst_user IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_ANALYST_PASSWORD}'
    DEFAULT ROLE role_analyst SETTINGS readonly = 1;
CREATE USER IF NOT EXISTS public_user  IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_PUBLIC_PASSWORD}'
    DEFAULT ROLE role_public  SETTINGS readonly = 1;
GRANT role_analyst TO analyst_user;
GRANT role_public  TO public_user;
SQL

echo "roles + users created"
