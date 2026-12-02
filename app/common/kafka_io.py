"""Shared Kafka producer: JSON on the wire, validated against a JSON Schema that is
also registered in Karapace (the schema registry acts as the data contract).

Invalid records are NOT dropped silently: they go to `dlq.invalid` with the error,
so bad data is visible and replayable.

Capture-first principle: if the registry is down, producers keep running. Losing
launch-day events is worse than a delayed schema registration.
"""
from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

import requests
from confluent_kafka import Producer
from jsonschema import Draft7Validator

log = logging.getLogger(__name__)

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"
DLQ_TOPIC = "dlq.invalid"


def setup_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def env(name: str, default: str | None = None, required: bool = False) -> str | None:
    val = os.getenv(name, default)
    if required and not val:
        raise SystemExit(f"Missing required env var {name} (see .env.example)")
    return val


def now_ms() -> int:
    return int(time.time() * 1000)


def register_schema(topic: str, schema: dict, attempts: int = 10) -> None:
    url = f"{env('SCHEMA_REGISTRY_URL', 'http://localhost:8081')}/subjects/{topic}-value/versions"
    body = {"schemaType": "JSON", "schema": json.dumps(schema)}
    for i in range(attempts):
        try:
            r = requests.post(url, json=body, timeout=5,
                              headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
            if r.ok:
                log.info("schema registered for %s (id=%s)", topic, r.json().get("id"))
                return
            log.warning("schema registry rejected %s: %s %s", topic, r.status_code, r.text[:300])
            return  # incompatible schema is a real error; don't retry, but don't stop capture
        except requests.RequestException as e:
            log.info("schema registry not reachable yet (%s), retry %d/%d", e.__class__.__name__, i + 1, attempts)
            time.sleep(min(2 ** i, 15))
    log.warning("could not register schema for %s; continuing without registry", topic)


class JsonProducer:
    def __init__(self, topic: str, client_id: str):
        self.topic = topic
        self._p = Producer({
            "bootstrap.servers": env("KAFKA_BOOTSTRAP", "localhost:9092"),
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 50,
        })
        schema_path = SCHEMA_DIR / f"{topic}.json"
        self._validator = None
        if schema_path.exists():
            schema = json.loads(schema_path.read_text())
            self._validator = Draft7Validator(schema)
            register_schema(topic, schema)
        self.sent = 0
        self.invalid = 0

    def _on_delivery(self, err, msg):
        if err is not None:
            log.error("delivery failed for %s: %s", msg.topic(), err)

    def send(self, record: dict, key: str | None = None) -> None:
        if self._validator is not None:
            errors = sorted(self._validator.iter_errors(record), key=lambda e: e.path)
            if errors:
                self.invalid += 1
                dlq = {"source_topic": self.topic, "error": errors[0].message,
                       "record": record, "ts_ms": now_ms()}
                self._p.produce(DLQ_TOPIC, json.dumps(dlq, default=str).encode(), on_delivery=self._on_delivery)
                self._p.poll(0)
                return
        self._p.produce(
            self.topic,
            json.dumps(record, ensure_ascii=False).encode(),
            key=key.encode() if key else None,
            on_delivery=self._on_delivery,
        )
        self.sent += 1
        self._p.poll(0)

    def flush(self, timeout: float = 10) -> None:
        self._p.flush(timeout)
