"""Polls new posts and comments from GTA subreddits via Reddit's OAuth API.

- App-only OAuth (client credentials) with a "script" app.
- Posts are re-emitted every poll so score/comment counts update
  (ClickHouse ReplacingMergeTree keeps the latest). Comments are emitted once (deduped).
- If Reddit credentials are missing, the producer idles instead of crash-looping:
  Reddit is optional, Twitch is the core.

Output: raw.reddit.posts (contains author names; Spark hashes them downstream).
"""
from __future__ import annotations

import logging
import time
from collections import OrderedDict

import requests

from common.kafka_io import JsonProducer, env, now_ms, setup_logging

log = logging.getLogger("reddit")
TOPIC = "raw.reddit.posts"
POLL_SECONDS = 30
SEEN_MAX = 50_000


class Reddit:
    def __init__(self, client_id: str, secret: str, user_agent: str):
        self.auth = (client_id, secret)
        self.s = requests.Session()
        self.s.headers["User-Agent"] = user_agent
        self._token, self._exp = None, 0.0

    def _bearer(self) -> str:
        if self._token and time.time() < self._exp - 60:
            return self._token
        r = self.s.post("https://www.reddit.com/api/v1/access_token", auth=self.auth,
                        data={"grant_type": "client_credentials"}, timeout=10)
        r.raise_for_status()
        d = r.json()
        self._token, self._exp = d["access_token"], time.time() + d.get("expires_in", 3600)
        return self._token

    def listing(self, path: str) -> list[dict]:
        r = self.s.get(f"https://oauth.reddit.com{path}", params={"limit": 100, "raw_json": 1},
                       headers={"Authorization": f"bearer {self._bearer()}"}, timeout=15)
        if r.status_code == 429:
            log.warning("Reddit rate limited; backing off")
            time.sleep(int(float(r.headers.get("x-ratelimit-reset", 30))))
            return []
        r.raise_for_status()
        return [c["data"] for c in r.json()["data"]["children"]]


def to_record(d: dict, kind: str) -> dict:
    return {
        "created_utc": float(d.get("created_utc", 0)),
        "fetched_at_ms": now_ms(),
        "kind": kind,
        "id": d["name"],                      # t3_xxx (post) / t1_xxx (comment)
        "subreddit": d.get("subreddit", ""),
        "author": d.get("author") or "[deleted]",
        "title": d.get("title") or d.get("link_title") or "",
        "body": d.get("selftext") or d.get("body") or "",
        "score": int(d.get("score", 0)),
        "num_comments": int(d.get("num_comments", 0) or 0),
        "permalink": d.get("permalink", ""),
    }


def main() -> None:
    setup_logging()
    cid, secret = env("REDDIT_CLIENT_ID"), env("REDDIT_CLIENT_SECRET")
    if not cid or not secret:
        log.warning("REDDIT_CLIENT_ID/SECRET not set: Reddit producer idle. Add them to .env and restart.")
        while True:
            time.sleep(3600)

    reddit = Reddit(cid, secret, env("REDDIT_USER_AGENT", "gta-pulse-app/0.1"))
    subs = [s.strip() for s in env("REDDIT_SUBREDDITS", "GTA6,GTA").split(",") if s.strip()]
    producer = JsonProducer(TOPIC, client_id="reddit")
    seen_comments: OrderedDict[str, None] = OrderedDict()

    while True:
        started = time.time()
        try:
            for sub in subs:
                posts = reddit.listing(f"/r/{sub}/new")
                for p in posts:
                    producer.send(to_record(p, "post"), key=p["name"])
                new_comments = 0
                for c in reddit.listing(f"/r/{sub}/comments"):
                    if c["name"] in seen_comments:
                        continue
                    seen_comments[c["name"]] = None
                    if len(seen_comments) > SEEN_MAX:
                        seen_comments.popitem(last=False)
                    producer.send(to_record(c, "comment"), key=c["name"])
                    new_comments += 1
                log.info("r/%s: %d posts, %d new comments", sub, len(posts), new_comments)
            producer.flush()
        except Exception:
            log.exception("reddit poll failed")
        time.sleep(max(1.0, POLL_SECONDS - (time.time() - started)))


if __name__ == "__main__":
    main()
