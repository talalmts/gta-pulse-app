# 📡 GTA Pulse

**Real-time analytics on the GTA VI launch across Twitch and Kick. Data streams through Kafka and Spark Structured Streaming into ClickHouse, and PII masking is part of the pipeline, enforced per role.**

> ⚠️ **Unofficial fan project.** It isn't affiliated with, endorsed by or connected to Rockstar Games or Take-Two Interactive. "Grand Theft Auto" is their trademark. The project uses no game assets and processes only public data from official APIs.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/stack-dark.png">
  <img alt="GTA Pulse stack: Twitch and Kick into Python producers, Kafka with Karapace, Spark Structured Streaming, ClickHouse and a Taipy dashboard, with a Parquet archive" src="docs/images/stack.png">
</picture>

Everything here is open source: Apache Kafka, Karapace, Apache Spark (PySpark), ClickHouse and Taipy, all in one Docker Compose file.

## Dashboard

![GTA Pulse dashboard: live viewers on Twitch and Kick, chat velocity and the top live streams](docs/images/dashboard.png)

## What it does

- **Twitch streams:** captures every live GTA VI stream (viewers, title) once a minute through the Helix API.
- **Twitch chat:** reads chat from the top 20 streams in real time over anonymous IRC, so no user token is needed.
- **Kick streams:** captures every live GTA VI stream once a minute through the official KICK Developer API, so viewers can be compared across platforms.
- **Spark Structured Streaming** computes 1-minute event-time windows (total viewers per platform, chat velocity, unique chatters) and **masks PII in the stream**: a salted SHA-256 for analysts, `u***3` for the public.
- **ClickHouse** enforces **role-based access** with column-level grants. The dashboard connects as a different database user for each role, so the database decides who sees what.
- **Audit:** every dashboard query is written to an `audit.access` topic.
- **Archive:** raw data is written to **hourly Parquet** files, so launch day can be replayed or backfilled later.

At launch (19 Nov 2026, 21:20 UTC) the pipeline was tracking about **2.36M** Twitch viewers and **1.55M** Kick viewers at once, and ingested about 417K chat messages in the first 80 minutes.

See [docs/architecture.md](docs/architecture.md) for the detailed flow, the topic catalogue and the access matrix.

## Quickstart

You need Docker Desktop with about 6 GB of RAM for the whole stack.

```bash
make setup        # creates .env with generated secrets
# edit .env: add TWITCH_CLIENT_ID and TWITCH_CLIENT_SECRET (Kick is optional)

make up           # Kafka, Karapace, ClickHouse
make capture      # producers + Parquet archiver
make pipeline     # PySpark streaming job
make dashboard    # http://localhost:8501
make down         # stop everything, keep the data
```

| UI | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Spark UI | http://localhost:4040 (localhost only) |
| Schema registry | http://localhost:8081/subjects |
| ClickHouse HTTP | http://localhost:8123 (`make ch` for a SQL shell) |

Useful: `make logs s=twitch-chat`, `make logs s=spark`, `make tail-chat`, `make ps`, `make keepawake`.

## API keys

| Source | Required? | Where | Notes |
|---|---|---|---|
| Twitch | **yes** | [dev.twitch.tv/console](https://dev.twitch.tv/console): Register Your Application (OAuth redirect `http://localhost`, category "Analytics Tool") | Uses the client-credentials flow, so no user login. Chat uses anonymous IRC. |
| Kick | optional | [kick.com/settings/developer](https://kick.com/settings/developer) (requires 2FA): create an app with redirect `http://localhost` and no scopes | Uses a client-credentials app token (valid 60 days) and reads public data only. Chat isn't captured: the official API delivers chat only through webhooks to a public URL. |

The tracked category is set in `.env` with `TWITCH_GAME_NAME=Grand Theft Auto VI` and `KICK_CATEGORY_NAME=Grand Theft Auto VI (GTA)`. Point them at any other game to reuse the pipeline.

## PII governance

| Layer | What happens |
|---|---|
| Producers | Validate records against JSON Schemas registered in Karapace. PII fields are tagged `x-pii`. Bad records go to `dlq.invalid` instead of being silently dropped. |
| Kafka | `raw.*` topics are the only place raw usernames exist. |
| Spark | `pii.*` topics hold `SHA256(salt ‖ lower(username))` plus a masked form. The raw username is dropped. |
| ClickHouse | `role_public`, `role_analyst` and `role_admin` get column-level grants. The identified table has a 30-day TTL (data minimisation). |
| Dashboard | The role switcher connects as a different DB user. The Governance tab shows a live "access denied" from ClickHouse. All reads are audited. |

## Backfill from the archive

If the Kafka or ClickHouse volumes are lost, [spark/backfill.py](spark/backfill.py) rebuilds a day from the Parquet archive. It reuses `pipeline.py`'s own transformations, so hashes, masks and per-minute numbers match what the live job would have produced:

```bash
docker compose --profile pipeline run --rm --no-deps \
  -v "$PWD/spark/backfill.py:/opt/app/backfill.py:ro" \
  -v "$PWD/data/archive:/archive:ro" \
  -v "$PWD/data/backfill:/backfill-out" \
  spark /opt/spark/bin/spark-submit --master 'local[4]' /opt/app/backfill.py --dates 2026-11-19
```

The raw messages also land in `data/backfill/<topic>/` as JSON lines, for loading the raw-fed tables (`twitch_streams`, `kick_streams`, `twitch_chat_identified`) straight into ClickHouse.

It writes to the `pii.*` and `agg.*` topics, never to `raw.*`, so nothing is archived or processed twice. Run it **once per date**: `twitch_chat` is a plain MergeTree and would get duplicate rows.

## Load test

Replays archived launch traffic into a separate `loadtest.*` topic and reports throughput and broker-ack latency:

```bash
make replay args="--topic raw.twitch.chat --date 2026-11-19 --speed 20"
make replay args="--topic raw.twitch.chat --max"
```

## Repo layout

```
docker-compose.yml        all services (profiles: capture, pipeline, dashboard)
infra/kafka/              topic creation (retention, partitions)
infra/clickhouse/init/    schema (Kafka engine → MV → MergeTree), roles and grants, Kick and low-latency migrations
spark/pipeline.py         PII masking + windowed aggregates (PySpark)
spark/backfill.py         one-off batch rebuild from the Parquet archive
app/producers/            twitch_streams, twitch_chat, kick_streams
app/archiver/             raw.* → hourly Parquet
app/dashboard/            Taipy, role-aware (own image)
app/schemas/              JSON Schema data contracts
app/scripts/replay.py     load test
docs/                     architecture notes, diagram source and images
```

## Roadmap

- [ ] Avro serdes with the schema registry end to end
- [ ] Spike detection in Spark (`transformWithState`) instead of the dashboard
- [ ] Sentiment scoring on chat
- [ ] Kick chat through webhooks
- [ ] Custom real-time web UI (WebSocket from Kafka)

## License

Code is [MIT](LICENSE). Brand logos in the diagram belong to their owners.
