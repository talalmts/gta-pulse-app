"""Polls every live stream in the GTA Kick category once a minute (official KICK API).

One message per stream per poll -> raw.kick.streams. Same shape conventions as
raw.twitch.streams: all messages of one poll share `poll_id` and `polled_at_ms`,
so Spark's per-minute total is robust to 0, 1 or 2 polls landing in one minute.
Broadcaster names are public channel handles, not viewer PII.
"""
import logging
import time
import uuid

from common.kafka_io import JsonProducer, now_ms, setup_logging
from common.kick import Kick

log = logging.getLogger("kick_streams")
TOPIC = "raw.kick.streams"
POLL_SECONDS = 60


def main() -> None:
    setup_logging()
    kick = Kick()
    category_id = kick.category_id()
    producer = JsonProducer(TOPIC, client_id="kick-streams")

    while True:
        started = time.time()
        poll_id, polled_at = str(uuid.uuid4()), now_ms()
        n = viewers = 0
        seen: set[str] = set()
        try:
            for s in kick.livestreams(category_id):
                if s["id"] in seen:  # cursor pages can overlap while streams start/stop
                    continue
                seen.add(s["id"])
                user = s.get("broadcaster_user") or {}
                producer.send({
                    "poll_id": poll_id,
                    "polled_at_ms": polled_at,
                    "stream_id": s["id"],
                    "broadcaster_user_id": user.get("id"),
                    "user_login": (s.get("channel") or {}).get("slug") or user.get("username", ""),
                    "title": s.get("title", ""),
                    "viewer_count": s.get("viewer_count", 0),
                    "language": s.get("language_code", ""),
                    "started_at": s.get("started_at", ""),
                    "tags": s.get("tags") or [],
                    "is_mature": bool(s.get("has_mature_content", False)),
                    "category_id": (s.get("category") or {}).get("id"),
                }, key=s["id"])
                n += 1
                viewers += s.get("viewer_count", 0)
            producer.flush()
            log.info("poll %s: %d streams, %d viewers (%.1fs)", poll_id[:8], n, viewers, time.time() - started)
        except Exception:
            log.exception("poll failed; retrying next cycle")
        time.sleep(max(1.0, POLL_SECONDS - (time.time() - started)))


if __name__ == "__main__":
    main()
