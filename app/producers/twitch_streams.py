"""Polls every live stream in the GTA VI Twitch category once a minute.

One message per stream per poll -> raw.twitch.streams. All messages from the same
poll share `poll_id` and `polled_at_ms`, which lets Spark compute an accurate
"total viewers per minute" even if two polls land in the same minute.
"""
import logging
import time
import uuid

from common.kafka_io import JsonProducer, now_ms, setup_logging
from common.twitch import Helix

log = logging.getLogger("twitch_streams")
TOPIC = "raw.twitch.streams"
POLL_SECONDS = 60


def main() -> None:
    setup_logging()
    helix = Helix()
    game_id = helix.game_id()
    producer = JsonProducer(TOPIC, client_id="twitch-streams")

    while True:
        started = time.time()
        poll_id, polled_at = str(uuid.uuid4()), now_ms()
        n = viewers = 0
        try:
            for s in helix.streams(game_id):
                producer.send({
                    "poll_id": poll_id,
                    "polled_at_ms": polled_at,
                    "stream_id": s["id"],
                    "user_id": s["user_id"],
                    "user_login": s["user_login"],
                    "title": s.get("title", ""),
                    "viewer_count": s.get("viewer_count", 0),
                    "language": s.get("language", ""),
                    "started_at": s.get("started_at", ""),
                    "tags": s.get("tags") or [],
                    "is_mature": bool(s.get("is_mature", False)),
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
