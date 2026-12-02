"""Tracks view/like/comment velocity on GTA VI YouTube videos.

Quota budget (free tier = 10,000 units/day):
  videos.list  = 1 unit   x every 5 min  = 288 units/day
  search.list  = 100 units x every hour  = 2,400 units/day   (optional discovery)

Tracked videos = YOUTUBE_VIDEO_IDS (pinned, e.g. trailers) + top search results, max 50.
Output: raw.youtube.videos
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone

import requests

from common.kafka_io import JsonProducer, env, now_ms, setup_logging

log = logging.getLogger("youtube")
TOPIC = "raw.youtube.videos"
API = "https://www.googleapis.com/youtube/v3"
POLL_SECONDS = 300
SEARCH_EVERY_SECONDS = 3600
MAX_TRACKED = 50


def main() -> None:
    setup_logging()
    key = env("YOUTUBE_API_KEY")
    if not key:
        log.warning("YOUTUBE_API_KEY not set: YouTube producer idle. Add it to .env and restart.")
        while True:
            time.sleep(3600)

    pinned = [v.strip() for v in (env("YOUTUBE_VIDEO_IDS", "") or "").split(",") if v.strip()]
    query = env("YOUTUBE_SEARCH_QUERY", "GTA 6")
    discovered: list[str] = []
    next_search = 0.0
    producer = JsonProducer(TOPIC, client_id="youtube")
    s = requests.Session()

    while True:
        started = time.time()
        try:
            if query and started >= next_search:
                since = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
                r = s.get(f"{API}/search", timeout=15, params={
                    "key": key, "part": "id", "q": query, "type": "video",
                    "order": "viewCount", "publishedAfter": since, "maxResults": 25,
                })
                r.raise_for_status()
                discovered = [i["id"]["videoId"] for i in r.json().get("items", [])]
                next_search = started + SEARCH_EVERY_SECONDS
                log.info("search '%s' -> %d videos", query, len(discovered))

            ids = list(dict.fromkeys(pinned + discovered))[:MAX_TRACKED]
            if ids:
                r = s.get(f"{API}/videos", timeout=15, params={
                    "key": key, "part": "snippet,statistics", "id": ",".join(ids),
                })
                r.raise_for_status()
                polled = now_ms()
                for v in r.json().get("items", []):
                    st, sn = v.get("statistics", {}), v.get("snippet", {})
                    producer.send({
                        "polled_at_ms": polled,
                        "video_id": v["id"],
                        "title": sn.get("title", ""),
                        "channel_title": sn.get("channelTitle", ""),
                        "published_at": sn.get("publishedAt", ""),
                        "view_count": int(st.get("viewCount", 0)),
                        "like_count": int(st.get("likeCount", 0)),
                        "comment_count": int(st.get("commentCount", 0)),
                    }, key=v["id"])
                producer.flush()
                log.info("polled %d videos", len(ids))
        except Exception:
            log.exception("youtube poll failed")
        time.sleep(max(1.0, POLL_SECONDS - (time.time() - started)))


if __name__ == "__main__":
    main()
