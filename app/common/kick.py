"""Minimal client for the official KICK Developer API (app access token, client-credentials flow).

Docs: https://docs.kick.com  ·  Only public data is read; no scopes, no user login.
"""
from __future__ import annotations

import logging
import time
from typing import Iterator

import requests

from .kafka_io import env

log = logging.getLogger(__name__)

TOKEN_URL = "https://id.kick.com/oauth/token"
API = "https://api.kick.com/public"


class Kick:
    def __init__(self) -> None:
        self.client_id = env("KICK_CLIENT_ID", required=True)
        self.client_secret = env("KICK_CLIENT_SECRET", required=True)
        self._token: str | None = None
        self._expires_at = 0.0
        self.s = requests.Session()
        # Identify honestly as this project; Kick's edge rejects Python's default UA.
        self.s.headers["User-Agent"] = "gta-pulse/0.1 (+open-source analytics; KICK Developer API)"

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
        log.info("obtained Kick app token (expires in %ss)", data.get("expires_in"))
        return self._token

    def get(self, path: str, params: dict) -> dict:
        for attempt in range(5):
            r = self.s.get(f"{API}{path}", params=params, timeout=15,
                           headers={"Authorization": f"Bearer {self._auth()}"})
            if r.status_code == 401:
                self._token = None
                continue
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
                continue
            if r.status_code >= 500:
                time.sleep(2 ** attempt)
                continue
            r.raise_for_status()
            return r.json()
        raise RuntimeError(f"Kick {path} failed after retries")

    def category_id(self) -> int:
        if cid := env("KICK_CATEGORY_ID"):
            return int(cid)
        name = env("KICK_CATEGORY_NAME", "Grand Theft Auto VI (GTA)")
        found = self.get("/v1/categories", {"q": name})["data"] or []
        exact = [c for c in found if c["name"].lower() == name.lower()]
        if not exact:
            raise SystemExit(f"Kick category '{name}' not found (got {[c['name'] for c in found][:8]}). "
                             "Set KICK_CATEGORY_ID explicitly.")
        log.info("Kick category '%s' -> category_id=%s", name, exact[0]["id"])
        return exact[0]["id"]

    def livestreams(self, category_id: int, max_pages: int = 100) -> Iterator[dict]:
        """Every live stream in a category (v2 endpoint, cursor-paginated, unordered)."""
        cursor = None
        for _ in range(max_pages):
            params: dict = {"category_id": category_id, "limit": 100}
            if cursor:
                params["cursor"] = cursor
            page = self.get("/v2/livestreams", params)
            yield from page["data"] or []
            cursor = (page.get("pagination") or {}).get("next_cursor")
            if not cursor or not page["data"]:
                return
