"""Reads Twitch chat for the top-N GTA VI streams over anonymous IRC (TLS).

- Anonymous login (justinfan) needs no user token: read-only, public chat only.
- Every 5 minutes the channel list is refreshed from Helix (top streams by viewers),
  joining new channels and leaving ones that dropped out.
- Requests IRCv3 tags so each message carries Twitch's own message id and
  server timestamp (tmi-sent-ts), which become event_id and event time.

Output: raw.twitch.chat (RESTRICTED: contains real usernames; Spark masks them downstream).
"""
from __future__ import annotations

import logging
import random
import socket
import ssl
import time

from common.kafka_io import JsonProducer, env, now_ms, setup_logging
from common.twitch import Helix

log = logging.getLogger("twitch_chat")
TOPIC = "raw.twitch.chat"
HOST, PORT = "irc.chat.twitch.tv", 6697
REFRESH_SECONDS = 300


def parse_tags(raw: str) -> dict:
    tags = {}
    for part in raw.split(";"):
        k, _, v = part.partition("=")
        tags[k] = v
    return tags


def parse_privmsg(line: str) -> dict | None:
    """@tags :user!user@user.tmi.twitch.tv PRIVMSG #channel :message"""
    tags = {}
    if line.startswith("@"):
        raw_tags, _, line = line[1:].partition(" ")
        tags = parse_tags(raw_tags)
    if " PRIVMSG #" not in line or not line.startswith(":"):
        return None
    prefix, _, rest = line[1:].partition(" PRIVMSG #")
    channel, _, message = rest.partition(" :")
    username = prefix.split("!", 1)[0]
    ts = int(tags["tmi-sent-ts"]) if tags.get("tmi-sent-ts", "").isdigit() else now_ms()
    return {
        "event_id": tags.get("id") or f"{channel}-{ts}-{username}",
        "ts_ms": ts,
        "ingest_ts_ms": now_ms(),
        "channel": channel,
        "username": username,
        "message": message,
    }


class ChatClient:
    def __init__(self, producer: JsonProducer, helix: Helix, game_id: str, top_n: int):
        self.producer, self.helix, self.game_id, self.top_n = producer, helix, game_id, top_n
        self.sock: ssl.SSLSocket | None = None
        self.joined: set[str] = set()

    def connect(self) -> None:
        raw = socket.create_connection((HOST, PORT), timeout=15)
        self.sock = ssl.create_default_context().wrap_socket(raw, server_hostname=HOST)
        self.sock.settimeout(1.0)
        nick = f"justinfan{random.randint(10000, 99999)}"
        self._send("CAP REQ :twitch.tv/tags")
        self._send("PASS SCHMOOPIIE")   # any value works for anonymous logins
        self._send(f"NICK {nick}")
        self.joined = set()
        log.info("connected to Twitch IRC as %s", nick)

    def _send(self, line: str) -> None:
        assert self.sock is not None
        self.sock.sendall((line + "\r\n").encode())

    def refresh_channels(self) -> None:
        wanted = []
        for s in self.helix.streams(self.game_id, max_pages=1):
            wanted.append(s["user_login"].lower())
            if len(wanted) >= self.top_n:
                break
        wanted_set = set(wanted)
        for ch in sorted(self.joined - wanted_set):
            self._send(f"PART #{ch}")
        to_join = [c for c in wanted if c not in self.joined]
        # Twitch limit for anonymous/unverified: 20 JOINs per 10s. Stay well under.
        for i in range(0, len(to_join), 10):
            self._send("JOIN " + ",".join(f"#{c}" for c in to_join[i:i + 10]))
            time.sleep(6)
        self.joined = wanted_set
        log.info("watching %d channels: %s", len(self.joined), ", ".join(wanted[:10]) + ("..." if len(wanted) > 10 else ""))

    def run(self) -> None:
        self.connect()
        self.refresh_channels()
        next_refresh = time.time() + REFRESH_SECONDS
        buf = ""
        last_report, count = time.time(), 0
        while True:
            try:
                chunk = self.sock.recv(65536).decode("utf-8", errors="replace")
                if not chunk:
                    raise ConnectionError("server closed connection")
                buf += chunk
            except socket.timeout:
                pass
            *lines, buf = buf.split("\r\n")
            for line in lines:
                if line.startswith("PING"):
                    self._send("PONG" + line[4:])
                elif " RECONNECT" in line:
                    raise ConnectionError("server asked us to reconnect")
                elif (msg := parse_privmsg(line)) is not None:
                    self.producer.send(msg, key=msg["channel"])
                    count += 1
            now = time.time()
            if now >= next_refresh:
                self.refresh_channels()
                next_refresh = now + REFRESH_SECONDS
            if now - last_report >= 60:
                log.info("%.1f msgs/sec over last minute (%d total sent, %d invalid)",
                         count / (now - last_report), self.producer.sent, self.producer.invalid)
                last_report, count = now, 0


def main() -> None:
    setup_logging()
    helix = Helix()
    game_id = helix.game_id()
    producer = JsonProducer(TOPIC, client_id="twitch-chat")
    client = ChatClient(producer, helix, game_id, int(env("TWITCH_CHAT_TOP_N", "20")))
    backoff = 1
    while True:
        try:
            client.run()
        except Exception as e:
            log.warning("chat connection dropped (%s); reconnecting in %ss", e, backoff)
            producer.flush()
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)
        else:
            backoff = 1


if __name__ == "__main__":
    main()
