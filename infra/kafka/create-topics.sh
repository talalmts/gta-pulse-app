#!/usr/bin/env bash
# Idempotent topic setup. Raw topics keep data forever (retention.ms=-1):
# the launch-week capture is irreplaceable, so nothing ages out by accident.
set -euo pipefail
BS=kafka:19092
KT=/opt/kafka/bin/kafka-topics.sh

create() {  # name partitions retention_ms
  $KT --bootstrap-server "$BS" --create --if-not-exists \
      --topic "$1" --partitions "$2" --replication-factor 1 \
      --config retention.ms="$3" --config compression.type=zstd
}

FOREVER=-1
WEEK=$((7*24*3600*1000))
DAYS90=$((90*24*3600*1000))

# raw: restricted, may contain usernames (PII). Only pipeline + archiver read these.
create raw.twitch.streams   3 $FOREVER
create raw.twitch.chat      6 $FOREVER
create raw.reddit.posts     3 $FOREVER
create raw.youtube.videos   1 $FOREVER
create raw.kick.streams     3 $FOREVER

# pii-safe: produced by Spark, usernames hashed + masked, raw username dropped.
create pii.twitch.chat      6 $WEEK
create pii.reddit.posts     3 $WEEK

# aggregates: produced by Spark windows.
create agg.twitch.viewers_1m 1 $WEEK
create agg.twitch.chat_1m    3 $WEEK
create agg.kick.viewers_1m   1 $WEEK

# governance: who looked at what, as which role; and records that failed schema validation.
create dlq.invalid           1 $DAYS90
create audit.access         1 $DAYS90

$KT --bootstrap-server "$BS" --list
