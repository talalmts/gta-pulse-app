# Architecture

The overview picture is in the [README](../README.md); its source is [diagram/stack.src.html](diagram/stack.src.html) (built with stack-diagram). The flow below adds topic-level detail.

```mermaid
flowchart LR
    subgraph Sources
        TH[Twitch Helix API<br/>streams, 60s poll]
        TC[Twitch chat<br/>anonymous IRC/TLS]
        KS[KICK Developer API<br/>livestreams, 60s poll]
    end

    subgraph Kafka["Kafka (KRaft) + Karapace schema registry"]
        RAW[(raw.* topics<br/>RESTRICTED, retention forever)]
        PII[(pii.* topics<br/>hashed + masked)]
        AGG[(agg.* topics<br/>1-min windows)]
        AUD[(audit.access)]
        DLQ[(dlq.invalid)]
    end

    TH & TC & KS -->|JSON validated<br/>vs JSON Schema| RAW
    TH & TC & KS -.->|schema violations| DLQ
    RAW --> ARC[Parquet archiver<br/>hourly partitions] --> PQ[(data/archive)]
    RAW --> FL[PySpark Structured Streaming<br/>salted SHA-256 · masking<br/>tumbling windows]
    FL --> PII & AGG

    subgraph ClickHouse["ClickHouse (Kafka engine → MV → MergeTree)"]
        T1[twitch_chat<br/>hash + masked]
        T2[twitch_chat_identified<br/>admin only · 30d TTL]
        T3[viewers_1m per platform · chat_1m]
        T4[twitch_streams · kick_streams]
        T5[audit_access · 90d TTL]
    end
    PII --> T1
    RAW -->|admin tier| T2
    RAW --> T4
    AGG --> T3
    AUD --> T5

    ClickHouse -->|per-role DB user| DB[Taipy dashboard<br/>public · analyst · admin]
    DB -->|every query| AUD
    PQ -.->|replay N× speed| LT[Load test → loadtest.* topics]
```

## Topic catalogue

| Topic | Producer | Contains PII | Retention | Readers |
|---|---|---|---|---|
| `raw.twitch.streams` | twitch-streams | no (broadcaster handles) | forever | Spark, archiver, ClickHouse |
| `raw.twitch.chat` | twitch-chat | **yes, usernames** | forever | Spark, archiver, ClickHouse admin tier |
| `raw.kick.streams` | kick-streams | no (broadcaster handles) | forever | Spark, archiver, ClickHouse |
| `pii.twitch.chat` | Spark | hashed / masked | 7d | ClickHouse |
| `agg.twitch.viewers_1m` | Spark | no | 7d | ClickHouse |
| `agg.twitch.chat_1m` | Spark | no | 7d | ClickHouse |
| `agg.kick.viewers_1m` | Spark | no | 7d | ClickHouse (`viewers_1m`, platform=kick) |
| `audit.access` | dashboard | viewer names | 90d | ClickHouse admin |
| `dlq.invalid` | all producers | maybe | 90d | humans |

## Access matrix (enforced by ClickHouse grants)

| Table | public | analyst | admin |
|---|---|---|---|
| `twitch_chat.username_masked` | ✅ | ✅ | ✅ |
| `twitch_chat.username_hash` | ❌ | ✅ | ✅ |
| `twitch_chat_identified.username` | ❌ | ❌ | ✅ |
| aggregates, Twitch + Kick streams | ✅ | ✅ | ✅ |
| `audit_access` | ❌ | ❌ | ✅ |

## Design decisions

- **Capture first.** Producers and the Parquet archiver have no dependency on Spark or ClickHouse. If the registry is down, producers log and keep going.
- **Masking in the stream, not the warehouse.** The PII-safe topics never contain the raw value, so any downstream consumer (not just ClickHouse) is safe by default.
- **Salted hash, not plain hash.** Twitch usernames are guessable, so an unsalted SHA-256 can be reversed with a dictionary. The salt lives only in `.env`.
- **Event time, not processing time.** Chat uses Twitch's `tmi-sent-ts`; windows use watermarks, so replays produce the same numbers as live.
- **At-least-once + idempotent storage.** Kafka sinks are at-least-once; ClickHouse `ReplacingMergeTree` collapses duplicates for aggregates.
- **Spark offsets live in checkpoints** (`spark-checkpoints` volume), not consumer groups. Aggregates are emitted once per window (append mode) after the watermark passes. On a query's first start, the PII queries can continue from an existing consumer group's offsets (`SEED_OFFSETS_FROM_GROUP`) so `twitch_chat` (plain MergeTree) gets no duplicates; aggregate queries recompute from the earliest offset, which is idempotent.
- **One aggregate table, a `platform` column.** `viewers_1m` is keyed on `(window_start, platform)`, so Twitch and Kick rows for the same minute never collapse in the ReplacingMergeTree. Each platform has its own Spark query and topic; ClickHouse MVs stamp the platform.
- **Exact distinct counts.** Streaming Spark has no `COUNT(DISTINCT)`; `size(collect_set(...))` per 1-minute window is exact and small.
- **Backfill reuses the stream code.** `spark/backfill.py` runs the same `parse` / `pii_twitch_chat` / `viewers_1m` / `chat_1m` functions in batch mode over the Parquet archive and writes only to `pii.*` / `agg.*`, never `raw.*`.
- **ClickHouse over a cloud warehouse.** Sub-second queries on constantly arriving inserts, native Kafka engine, free to self-host. In a GCP shop, BigQuery would sit beside it for historical analysis, fed from the same topics.
