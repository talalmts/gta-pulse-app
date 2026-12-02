"""Minimal Twitch Helix client (app access token, client-credentials flow)."""
from __future__ import annotations

import logging
import time
from typing import Iterator

import requests

from .kafka_io import env

log = logging.getLogger(__name__)

TOKEN_URL = "https://id.twitch.tv/oauth2/token"
HELIX = "https://api.twitch.tv/helix"


class Helix:
    def __init__(self) -> None:
        self.client_id = env("TWITCH_CLIENT_ID", required=True)
        self.client_secret = env("TWITCH_CLIENT_SECRET", required=True)
        self._token: str | None = None
        self._expires_at = 0.0
        self.s = requests.Session()

    def _auth(self) -> str:
        if self._token and time.time() < self._expires_at - 300:
            return self._token
        r = self.s.post(TOKEN_URL, data={
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "grant_type": "client_credentials",
        }, timeout=10)
        r.raise_for_status()
        data = r.json()
        self._token = data["access_token"]
        self._expires_at = time.time() + data.get("expires_in", 3600)
        log.info("obtained Twitch app token (expires in %ss)", data.get("expires_in"))
        return self._token

    def get(self, path: str, params: dict | list) -> dict:
        for attempt in range(5):
            r = self.s.get(f"{HELIX}{path}", params=params, timeout=10, headers={
                "Client-Id": self.client_id,
                "Authorization": f"Bearer {self._auth()}",
            })
            if r.status_code == 401:
                self._token = None
                continue
            if r.status_code == 429:
                reset = int(r.headers.get("Ratelimit-Reset", time.time() + 5))
                time.sleep(max(1, reset - time.time()))
                continue
            if r.status_code >= 500:
                time.sleep(2 ** attempt)
                continue
            r.raise_for_status()
            return r.json()
        raise RuntimeError(f"Helix {path} failed after retries")

    def game_id(self) -> str:
        if gid := env("TWITCH_GAME_ID"):
            return gid
        name = env("TWITCH_GAME_NAME", "Grand Theft Auto VI")
        data = self.get("/games", {"name": name})["data"]
        if not data:
            raise SystemExit(f"Twitch category '{name}' not found. Set TWITCH_GAME_ID explicitly.")
        log.info("Twitch category '%s' -> game_id=%s", name, data[0]["id"])
        return data[0]["id"]

    def streams(self, game_id: str, max_pages: int = 50) -> Iterator[dict]:
        """All live streams in a category, highest viewers first."""
        cursor = None
        for _ in range(max_pages):
            params = {"game_id": game_id, "first": 100}
            if cursor:
                params["after"] = cursor
            page = self.get("/streams", params)
            yield from page["data"]
            cursor = page.get("pagination", {}).get("cursor")
            if not cursor or not page["data"]:
                return
