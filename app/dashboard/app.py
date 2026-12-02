"""GTA Pulse dashboard (Taipy).

The role switcher connects to ClickHouse as a DIFFERENT DATABASE USER per role,
so masking is enforced by ClickHouse grants, not by this UI. Every query is
written to the `audit.access` Kafka topic (who, role, table, columns).

Every browser tab is its own Taipy `state` (own role, own viewer name). A
background thread re-runs the live queries for every connected tab every 15s.

Demo note: in production the role would come from SSO, not a toggle.
"""
from __future__ import annotations

import json
import re
import logging
import os
import threading
import time

import clickhouse_connect
import pandas as pd
from confluent_kafka import Producer
from taipy.gui import Gui, State, notify

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s dashboard: %(message)s")
log = logging.getLogger("dashboard")

ROLES = {
    "public":  ("public_user",  "CLICKHOUSE_PUBLIC_PASSWORD"),
    "analyst": ("analyst_user", "CLICKHOUSE_ANALYST_PASSWORD"),
    "admin":   (os.getenv("CLICKHOUSE_ADMIN_USER", "pulse_admin"), "CLICKHOUSE_ADMIN_PASSWORD"),
}
ROLE_NOTES = {k: f"**{k.title()}** sees {v} Each role is its own ClickHouse user, so the database does the masking."
              for k, v in {
    "public":  "masked usernames (`u***3`), no hashes and no audit log.",
    "analyst": "salted SHA-256 hashes: enough to count people, not to identify them.",
    "admin":   "real usernames (kept 30 days) and the audit log.",
}.items()}
GAME = os.getenv("TWITCH_GAME_NAME", "GTA VI")
SPIKE_RATIO = 1.3
REFRESH_SECONDS = 15
# Chat feed: polled every FEED_TICK_SECONDS but shown FEED_DELAY_SECONDS behind real time.
# Messages reach ClickHouse in bursts (Spark micro-batch + Kafka-engine flush, measured
# 1-7s behind since the 1s Spark trigger and 1s Kafka-engine flush); a fixed delay larger than that jitter releases them second by second,
# so the feed scrolls smoothly instead of jumping every few seconds.
FEED_TICK_SECONDS = float(os.getenv("FEED_TICK_SECONDS", "1"))
FEED_DELAY_SECONDS = int(os.getenv("FEED_DELAY_SECONDS", "7"))
FEED_ROWS = 20

# ------------------------------------------------------------------ backends (shared by all tabs)
_clients: dict[str, object] = {}
_clients_lock = threading.Lock()
_producer: Producer | None = None


def ch_client(role: str):
    with _clients_lock:
        if role not in _clients:
            user, pw_env = ROLES[role]
            # No session id: the client is shared across tabs and threads, and ClickHouse
            # rejects concurrent queries inside one session.
            _clients[role] = clickhouse_connect.get_client(
                host=os.getenv("CLICKHOUSE_HOST", "localhost"), port=8123,
                username=user, password=os.getenv(pw_env, ""), database="pulse",
                autogenerate_session_id=False,
            )
        return _clients[role]


def audit(viewer: str, role: str, resource: str, columns: list[str], action: str = "query") -> None:
    global _producer
    try:
        if _producer is None:
            _producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"), "linger.ms": 100})
        _producer.produce("audit.access", json.dumps({
            "ts_ms": int(time.time() * 1000), "viewer": viewer, "role": role,
            "action": action, "resource": resource, "columns": columns,
        }).encode())
        _producer.poll(0)
    except Exception:
        pass  # auditing must never take the dashboard down


def q(state: State, sql: str, resource: str, columns: list[str], params: dict | None = None,
      audited: bool = True) -> pd.DataFrame:
    if audited:
        audit(state.viewer, state.role, resource, columns)
    return ch_client(state.role).query_df(sql, parameters=params or {})


# ------------------------------------------------------------------ per-tab state (initial values)
role = "public"
viewer = "demo"
role_note = ROLE_NOTES[role]
status = ""

viewers_now = streams_now = chat_now = twitch_now = kick_now = "–"
viewers_delta = "–"
streams_split = ""
spikes = "None"
spike_class = "stat"
alerts = ""

# ------------------------------------------------------------------ visual tokens (mirror app.css)
INK, MUTED, RULE, PAPER = "#142033", "#5A6678", "#D5DBE3", "#FFFFFF"
TWITCH, KICK = "#7C3AED", "#1F9D0E"
FONT = "Archivo, system-ui, sans-serif"
PLOT_CONFIG = {"displayModeBar": False, "responsive": True}
STYLEKIT = {  # Taipy's MUI theme; app.css handles everything the theme can't reach
    "color_primary": INK, "color_secondary": TWITCH,
    "color_error": "#D93A2B", "color_warning": "#C77700", "color_success": "#1F9D0E",
    "color_background_light": "#EEF1F4", "color_paper_light": PAPER,
    "color_background_dark": "#EEF1F4", "color_paper_dark": PAPER,
    "font_family": FONT, "border_radius": 6, "root_margin": "0",
}


def chart_layout(**overrides) -> dict:
    """Shared Plotly layout: quiet axes, horizontal gridlines only, no legend (the
    stat row above each chart doubles as its key)."""
    base = {
        "font": {"family": FONT, "size": 12, "color": MUTED},
        "margin": {"l": 52, "r": 12, "t": 8, "b": 36},
        "paper_bgcolor": "rgba(0,0,0,0)", "plot_bgcolor": "rgba(0,0,0,0)",
        "showlegend": False, "hovermode": "x unified",
        "hoverlabel": {"bgcolor": PAPER, "bordercolor": RULE, "font": {"family": FONT, "color": INK}},
        "xaxis": {"showgrid": False, "linecolor": RULE, "ticks": "outside", "tickcolor": RULE, "title": {"text": ""}},
        "yaxis": {"gridcolor": "#E7EBF0", "zeroline": False, "tickformat": "~s", "title": {"text": ""}},
    }
    for k, v in overrides.items():
        base[k] = {**base[k], **v} if isinstance(v, dict) and isinstance(base.get(k), dict) else v
    return base


line_layout = chart_layout()
hero_layout = chart_layout(yaxis={"rangemode": "tozero"})
# Ranked bars: names sit 12px off the axis, the value is printed at the bar end, so the
# x axis (ticks, grid) is redundant and hidden.
rank_layout = chart_layout(
    # overlay, not stack: Plotly only prints "outside" labels on unstacked bars. Each row has
    # one non-empty platform column, so overlaid bars never cover each other.
    barmode="overlay", bargap=0.38, barcornerradius=4, hovermode="closest",
    margin={"l": 8, "r": 56, "t": 4, "b": 4},
    font={"size": 13, "color": INK},
    xaxis={"visible": False, "showgrid": False, "fixedrange": True},
    yaxis={"autorange": "reversed", "showgrid": False, "tickformat": "", "ticklabelstandoff": 12,
           "automargin": True, "linecolor": "rgba(0,0,0,0)", "ticks": "", "fixedrange": True},
)
stack_layout = chart_layout(barmode="stack", bargap=0.25)
# Labels use textposition "auto" (set through the chart's text_anchor, which Taipy writes over
# `options`): white inside bars long enough to hold them, ink just past shorter ones. A static
# layout is deliberate: changing the axis range per update raced with the data update and
# Plotly intermittently dropped the labels.
bar_label_opts = {"texttemplate": "%{x:.3~s}", "cliponaxis": False, "insidetextanchor": "end",
                  "insidetextfont": {"color": "#FFFFFF", "family": FONT, "size": 13},
                  "outsidetextfont": {"color": INK, "family": FONT, "size": 13},
                  "hovertemplate": "%{y}: %{x:,}<extra></extra>"}
# split-platform charts take their label text from the *_txt columns (see by_platform)
split_label_opts = {k: v for k, v in bar_label_opts.items() if k != "texttemplate"}
gain_label_opts = {**split_label_opts, "hovertemplate": "%{y}: +%{x:,} viewers<extra></extra>"}
ratio_label_opts = {**bar_label_opts, "texttemplate": "%{x:.1f}",
                    "hovertemplate": "%{y}: %{x:.1f} messages/min per 1k viewers<extra></extra>"}
count_label_opts = {**bar_label_opts, "texttemplate": "%{x}", "hovertemplate": "%{y}: %{x} messages<extra></extra>"}
spike_opts = {"marker": {"size": 9, "color": "#D93A2B", "line": {"color": "#FFFFFF", "width": 2}},
              "hovertemplate": "Spike: %{y:,.0f}<extra></extra>"}
chatter_opts = {"line": {"width": 1.5, "shape": "spline", "smoothing": 0.4, "dash": "dot"}}
total_opts = {"line": {"width": 2.5, "shape": "spline", "smoothing": 0.4}, "connectgaps": True}
platform_opts = {"line": {"width": 1.5, "shape": "spline", "smoothing": 0.4}, "connectgaps": True}
area_opts = {"line": {"width": 1.5, "shape": "spline", "smoothing": 0.4}, "fill": "tozeroy", "fillcolor": "rgba(20,32,51,0.06)"}

def empty(text: str = "", num: str = "", ts: str = "", flt: str = "") -> pd.DataFrame:
    """Typed empty placeholder. Taipy keeps the column types of the first value it renders;
    a bare `pd.DataFrame({"x": []})` is float64 and later string data floods the browser
    console with number-format warnings."""
    cols = {c: pd.Series(dtype="object") for c in text.split()}
    cols |= {c: pd.Series(dtype="int64") for c in num.split()}
    cols |= {c: pd.Series(dtype="float64") for c in flt.split()}
    cols |= {c: pd.Series(dtype="datetime64[ns]") for c in ts.split()}
    return pd.DataFrame(cols)


def mark_spikes(series: pd.Series) -> pd.Series:
    """Same rule as the spike stat (minute >= SPIKE_RATIO x trailing 15-minute mean), applied
    to every minute so the charts can mark where spikes happened. NaN where there was none."""
    s = series.astype("float64")
    base = s.shift(1).rolling(15, min_periods=15).mean()
    return s.where((base > 0) & (s / base >= SPIKE_RATIO))


def by_platform(df: pd.DataFrame, value: str, prefix: str = "") -> pd.DataFrame:
    """One column per platform so each bar takes its platform's colour. Labels are
    pre-formatted per column, blank for the other platform: a Plotly texttemplate would
    print "0" for the empty half of every row."""
    v = df[value].astype("float64")
    tw, kk = df.platform == "twitch", df.platform == "kick"
    label = v.map(lambda x: prefix + compact(x).lower())
    return pd.DataFrame({"channel": df.channel, "twitch": v.where(tw), "kick": v.where(kk),
                         "twitch_txt": label.where(tw, ""), "kick_txt": label.where(kk, "")}).reset_index(drop=True)


def ago(seconds: float | None) -> str:
    if seconds is None or seconds > 30 * 86400:
        return "No data"
    seconds = max(0, int(seconds))
    return f"{seconds}s ago" if seconds < 90 else f"{seconds // 60} min ago" if seconds < 3600 else f"{seconds // 3600} h ago"


# Pipeline health: (key, label, OK if newer than s, slow if newer than s; else stalled)
HEALTH = [
    ("twitch_chat", "Twitch chat", 30, 120),
    ("twitch_streams", "Twitch streams", 150, 600),
    ("kick_streams", "Kick streams", 150, 600),
    ("chat_1m", "Spark chat windows", 180, 600),
    ("viewers_1m", "Spark viewer windows", 180, 600),
    ("youtube", "YouTube", 2700, 7200),
    ("reddit", "Reddit", 900, 3600),
]
for _k, *_ in HEALTH:
    globals()[f"health_{_k}"] = "–"
    globals()[f"health_{_k}_class"] = "health"
HEALTH_MARKUP = "\n".join(
    f"<|part|class_name={{health_{k}_class}}|\n<|{label}|text|class_name=health-name|>\n\n"
    f"<|{{health_{k}}}|text|class_name=health-age|>\n|>" for k, label, *_ in HEALTH)


def compact(n: float) -> str:
    """Twitch-style counts: 950, 175.4K, 3.9M. Truncates like Twitch (175,499 -> 175.4K, never 175.5K)."""
    n = int(n)
    for div, suffix in ((1_000_000_000, "B"), (1_000_000, "M"), (1_000, "K")):
        if abs(n) >= div:
            return f"{int(n * 10 / div) / 10:g}{suffix}"
    return str(n)


PLATFORMS = ("twitch", "kick")
viewers_df = empty(ts="window_start", flt="total twitch kick spike")
chat_df = empty(ts="window_start", num="messages chatters", flt="spike")
top_df = empty(text="channel", num="messages")
feed_md = ""
top10_df = empty(text="channel twitch_txt kick_txt", flt="twitch kick")
streams_top_df = empty(text="platform channel", num="viewers")  # top 10 per platform; the toggle filters it
top_platform = "All"
rising_df = empty(text="channel twitch_txt kick_txt", flt="twitch kick")
intensity_df = empty(text="channel", flt="per_1k")
words_df = empty(text="word", num="mentions")
live_md = ""
spike_note = ""
chatters_label = "Unique chatters, summed across channels"
ALL_CHANNELS = "All streamers"
chat_channel = ALL_CHANNELS
chat_channels = [ALL_CHANNELS]
chat_scope = "all tracked streamers"

tab = "Reddit"
reddit_hourly_df = empty(ts="hour", num="posts comments")
reddit_top_df = empty(text="created_at subreddit title", num="score num_comments")
yt_df = empty(text="title channel_title", num="views views_gained_24h")
audit_df = empty(text="time_utc viewer as_role event table_name columns_read")
gov_result = ""
has_reddit = has_youtube = False

REDDIT_COLS = {"created_at": {"title": "Posted (UTC)"}, "subreddit": {"title": "Subreddit"},
               "title": {"title": "Title"}, "score": {"title": "Score"}, "num_comments": {"title": "Comments"}}
YT_COLS = {"title": {"title": "Video"}, "channel_title": {"title": "Channel"},
           "views": {"title": "Views"}, "views_gained_24h": {"title": "Gained, 24 h"}}
AUDIT_COLS = {"time_utc": {"title": "Time, UTC"}, "viewer": {"title": "Viewer"}, "as_role": {"title": "Role"},
              "event": {"title": "Event"}, "table_name": {"title": "Table"}, "columns_read": {"title": "Columns read"}}


# ------------------------------------------------------------------ data loading
# Timestamps in tables are formatted as UTC strings in SQL: Taipy tables otherwise convert
# to the browser's time zone (mismatching the UTC charts) and blank out DateTime64/Array cells.
def refresh_live(state: State) -> None:
    try:
        v = q(state, """
            SELECT window_start, platform, max(total_viewers) AS viewers, max(live_streams) AS streams
            FROM viewers_1m FINAL WHERE window_start > now() - INTERVAL 6 HOUR
            GROUP BY window_start, platform ORDER BY window_start""", "viewers_1m", ["*"])
        # Latest row per channel over the last 3 min, NOT "rows of max(polled_at)": a Kick poll
        # takes ~65s to send and ClickHouse ingests it in blocks, so the newest poll is often
        # half-loaded and would hide channels. 3 min always spans at least one complete poll.
        streams = q(state, """
            SELECT platform, user_login AS channel, argMax(viewer_count, polled_at) AS viewers
            FROM (
                SELECT 'twitch' AS platform, user_login, title, viewer_count, polled_at FROM twitch_streams
                WHERE polled_at > now() - INTERVAL 3 MINUTE
                UNION ALL
                SELECT 'kick', user_login, title, viewer_count, polled_at FROM kick_streams
                WHERE polled_at > now() - INTERVAL 3 MINUTE
            ) GROUP BY platform, user_login ORDER BY viewers DESC LIMIT 10 BY platform""", "twitch_streams,kick_streams",
            ["user_login", "viewer_count"])
        c = q(state, """
            SELECT window_start, sum(messages) AS messages, sum(unique_chatters) AS chatters
            FROM chat_1m FINAL WHERE window_start > now() - INTERVAL 6 HOUR
            GROUP BY window_start ORDER BY window_start""", "chat_1m", ["window_start", "messages", "unique_chatters"])
        top = q(state, """
            SELECT channel, sum(messages) AS messages, max(unique_chatters) AS peak_chatters_per_min
            FROM chat_1m FINAL WHERE window_start > now() - INTERVAL 15 MINUTE
            GROUP BY channel ORDER BY messages DESC LIMIT 10""", "chat_1m", ["channel", "messages", "unique_chatters"])

        # Rising: latest viewers minus the earliest poll ~15 min ago, channels live at both ends.
        rising = q(state, """
            SELECT platform, channel, gain FROM (
                SELECT platform, user_login AS channel,
                       toInt64(argMax(viewer_count, polled_at)) - toInt64(argMin(viewer_count, polled_at)) AS gain,
                       min(polled_at) AS first_seen, max(polled_at) AS last_seen
                FROM (
                    SELECT 'twitch' AS platform, user_login, viewer_count, polled_at FROM twitch_streams
                    WHERE polled_at > now() - INTERVAL 16 MINUTE
                    UNION ALL
                    SELECT 'kick', user_login, viewer_count, polled_at FROM kick_streams
                    WHERE polled_at > now() - INTERVAL 16 MINUTE
                ) GROUP BY platform, user_login)
            WHERE first_seen < now() - INTERVAL 12 MINUTE AND last_seen > now() - INTERVAL 3 MINUTE AND gain > 0
            ORDER BY gain DESC LIMIT 8""", "twitch_streams,kick_streams", ["user_login", "viewer_count", "polled_at"])
        # Intensity: chat messages per minute per 1,000 viewers. 1k-viewer floor so a 12-viewer
        # stream with 3 chatters doesn't top the chart.
        intensity = q(state, """
            SELECT c.channel AS channel, (c.msgs / 15) * 1000 / s.viewers AS per_1k
            FROM (SELECT channel, sum(messages) AS msgs FROM chat_1m FINAL
                  WHERE window_start > now() - INTERVAL 15 MINUTE GROUP BY channel) AS c
            INNER JOIN (SELECT lower(user_login) AS channel, argMax(viewer_count, polled_at) AS viewers
                        FROM twitch_streams WHERE polled_at > now() - INTERVAL 3 MINUTE GROUP BY channel) AS s
                ON c.channel = s.channel
            WHERE s.viewers >= 1000 ORDER BY per_1k DESC LIMIT 10""", "chat_1m,twitch_streams",
            ["channel", "messages", "user_login", "viewer_count"])
        went_live = q(state, """
            SELECT platform, channel, viewers, dateDiff('minute', started, now()) AS mins FROM (
                SELECT platform, user_login AS channel, argMax(viewer_count, polled_at) AS viewers,
                       max(started_at) AS started
                FROM (
                    SELECT 'twitch' AS platform, user_login, viewer_count, started_at, polled_at FROM twitch_streams
                    WHERE polled_at > now() - INTERVAL 3 MINUTE
                    UNION ALL
                    SELECT 'kick', user_login, viewer_count, started_at, polled_at FROM kick_streams
                    WHERE polled_at > now() - INTERVAL 3 MINUTE
                ) GROUP BY platform, user_login)
            WHERE started > now() - INTERVAL 15 MINUTE ORDER BY viewers DESC LIMIT 8""",
            "twitch_streams,kick_streams", ["user_login", "viewer_count", "started_at"])
        health = q(state, """
            SELECT
              dateDiff('second', (SELECT max(event_time) FROM twitch_chat), now64()) AS twitch_chat,
              dateDiff('second', (SELECT max(polled_at) FROM twitch_streams), now64()) AS twitch_streams,
              dateDiff('second', (SELECT max(polled_at) FROM kick_streams), now64()) AS kick_streams,
              dateDiff('second', (SELECT max(window_start) FROM chat_1m) + INTERVAL 1 MINUTE, now()) AS chat_1m,
              dateDiff('second', (SELECT max(window_start) FROM viewers_1m) + INTERVAL 1 MINUTE, now()) AS viewers_1m,
              dateDiff('second', (SELECT max(polled_at) FROM youtube_videos), now64()) AS youtube,
              dateDiff('second', (SELECT max(fetched_at) FROM reddit_posts), now64()) AS reddit""",
            "twitch_chat,twitch_streams,kick_streams,chat_1m,viewers_1m,youtube_videos,reddit_posts",
            ["event_time", "polled_at", "window_start", "fetched_at"])
        channels = q(state, """
            SELECT channel FROM chat_1m FINAL WHERE window_start > now() - INTERVAL 30 MINUTE
            GROUP BY channel ORDER BY sum(messages) DESC""", "chat_1m", ["channel", "messages"])
    except Exception as e:
        state.status = f"ClickHouse query failed, retrying in {REFRESH_SECONDS}s: `{str(e).splitlines()[0][:200]}`"
        return

    # One column per platform. `total` only where every platform has that minute: Spark
    # emits each platform's window independently, so the newest minute can be one-sided.
    wide = (v.astype({"viewers": "int64", "streams": "int64"})  # UInt64 would wrap on subtraction
             .pivot_table(index="window_start", columns="platform", values=["viewers", "streams"], aggfunc="max")
            if len(v) else None)
    tot = pd.Series(dtype="float64")
    if wide is not None:
        vw = wide["viewers"].reindex(columns=PLATFORMS)
        sw = wide["streams"].reindex(columns=PLATFORMS)
        present = [p for p in PLATFORMS if vw[p].notna().any()]
        tot = vw[present].dropna().sum(axis=1)
        latest_v = {p: int(vw[p].dropna().iloc[-1]) for p in present}
        latest_s = {p: int(sw[p].dropna().iloc[-1]) for p in present}
        state.viewers_now = compact(sum(latest_v.values()))
        state.twitch_now = compact(latest_v["twitch"]) if "twitch" in latest_v else "–"
        state.kick_now = compact(latest_v["kick"]) if "kick" in latest_v else "–"
        state.streams_now = compact(sum(latest_s.values()))
        state.streams_split = ", ".join(f"{p.title()} {compact(n)}" for p, n in latest_s.items())
        if len(tot):
            delta = int(tot.iloc[-1]) - int(tot.iloc[max(0, len(tot) - 16)])
            state.viewers_delta = f"{'+' if delta >= 0 else '−'}{compact(abs(delta))}"
        frame = vw.assign(total=tot)
        frame["spike"] = mark_spikes(frame["total"]) if len(tot) else float("nan")
        state.viewers_df = frame.reset_index()[["window_start", "total", *PLATFORMS, "spike"]]
        n = int(frame["spike"].notna().sum())
        state.spike_note = f"{n} spike{'s' if n != 1 else ''} in the last 6 hours" if n else "No spikes in the last 6 hours"
    if len(c):
        state.chat_now = compact(int(c.messages.iloc[-1]))

    # Spike detection: last complete minute vs trailing 15-minute average.
    found = []
    for name, series in (("Viewers", tot), ("Chat", c["messages"] if len(c) else pd.Series(dtype="float64"))):
        if len(series) >= 17:
            last, base = series.iloc[-2], series.iloc[-17:-2].mean()
            if base > 0 and last / base >= SPIKE_RATIO:
                found.append(f"**{name} spike**: {compact(last)} in the last minute against a "
                             f"{compact(base)} average (x{last / base:.2f})")
    state.spikes = f"{len(found)} now" if found else "None"
    state.spike_class = "stat stat-alert" if found else "stat"
    state.alerts = "\n\n".join(found)

    if len(streams):
        state.streams_top_df = streams
    filter_top10(state)
    if len(rising):
        state.rising_df = by_platform(rising, "gain", prefix="+")
    else:
        state.rising_df = rising_df
    if len(intensity):
        state.intensity_df = intensity
    state.live_md = (
        "\n\n".join(f"**{int(r.mins)} min** *{md_escape(r.channel)}* `{r.platform.title()}` {compact(r.viewers)} watching"
                     for r in went_live.itertuples())
        if len(went_live) else "No streams went live in the last 15 minutes.")
    if len(health):
        row = health.iloc[0]
        for k, _, ok, slow in HEALTH:
            sec = row[k]
            sec = None if pd.isna(sec) else float(sec)
            state.assign(f"health_{k}", ago(sec))
            level = ("none" if sec is None or sec > 30 * 86400 else
                     "ok" if sec <= ok else "slow" if sec <= slow else "stalled")
            state.assign(f"health_{k}_class", f"health health-{level}")
    state.top_df = top if len(top) else top_df
    names = channels.channel.tolist() if len(channels) else []
    if state.chat_channel != ALL_CHANNELS and state.chat_channel not in names:
        names.append(state.chat_channel)  # keep the viewer's pick even if that chat went quiet
    state.chat_channels = [ALL_CHANNELS, *names]
    refresh_chat(state, all_chat=c)
    state.status = f"Live, updated {time.strftime('%H:%M:%S', time.gmtime())} UTC"


def refresh_chat(state: State, all_chat: pd.DataFrame | None = None) -> None:
    """Per-minute chart of the 'Chat by streamer' tile, on the 15s cadence. Also writes the
    audit record for the feed, whose 1s ticks are not audited one by one."""
    ch = state.chat_channel
    one = ch != ALL_CHANNELS
    try:
        if one or all_chat is None:
            per_min = q(state, f"""
                SELECT window_start, sum(messages) AS messages, sum(unique_chatters) AS chatters FROM chat_1m FINAL
                WHERE window_start > now() - INTERVAL 6 HOUR {"AND channel = {ch:String}" if one else ""}
                GROUP BY window_start ORDER BY window_start""", "chat_1m",
                ["window_start", "channel", "messages", "unique_chatters"], {"ch": ch} if one else None)
        else:
            per_min = all_chat
        # Trending: words used in the most messages over 5 min (each word once per message),
        # grouped case-insensitively. Words with < > & are dropped: Plotly renders a subset
        # of HTML (including links) in tick labels, and chat is untrusted.
        words = q(state, f"""
            SELECT topK(1)(w)[1] AS word, count() AS mentions FROM (
                SELECT arrayJoin(arrayDistinct(splitByWhitespace(message))) AS w FROM twitch_chat
                WHERE event_time > now() - INTERVAL 5 MINUTE {"AND channel = {ch:String}" if one else ""})
            WHERE lengthUTF8(w) >= 3 AND NOT match(w, '^[@!]|^https?://|[<>&]')
              AND lowerUTF8(w) NOT IN {STOPWORDS}
            GROUP BY lowerUTF8(w) ORDER BY mentions DESC LIMIT 10""", "twitch_chat",
            ["event_time", "channel", "message"], {"ch": ch} if one else None)
    except Exception as e:
        state.status = f"ClickHouse query failed: `{str(e).splitlines()[0][:200]}`"
        return
    if len(per_min):
        per_min = per_min.astype({"messages": "int64", "chatters": "int64"})
        per_min["spike"] = mark_spikes(per_min["messages"])
    state.chat_df = or_empty(per_min, chat_df)
    state.words_df = or_empty(words, words_df)
    state.chatters_label = "Unique chatters" if one else "Unique chatters, summed across channels"
    state.chat_scope = ch if one else "all tracked streamers"
    refresh_feed(state, audited=True)


# Filler words in the main chat languages (en/es/pt/de/fr), as a ClickHouse tuple literal.
STOPWORDS = str(tuple(sorted(set("""
the and you that this for are was but not with have what just its his her she they them him
your all can get got has had too lol why who how out now one yes yeah like dont im
que los las por con una para del pero como esta est mas más eso hay muy sin sus
não nao uma pra com por mas tem tá ele ela isso
und die der das ist nicht ich ein eine mit auf den von sie
les des une pas est que qui pour dans sur avec mais
""".split()))))
_MD_SPECIAL = re.compile(r"([\\`*_{}\[\]()#+\-.!|<>~])")


def md_escape(text: str) -> str:
    """Chat is untrusted: escape every markdown control character so a message can't
    become a link, image or heading. (Taipy's markdown renderer already drops raw HTML.)"""
    return _MD_SPECIAL.sub(r"\\\1", " ".join(str(text).split()))


def feed_markdown(df: pd.DataFrame) -> str:
    """One paragraph per message: **time** *channel* `user` message. app.css lays the
    three marks out as fixed-width columns, so it reads like a chat log, not prose."""
    if not len(df):
        return "No messages in the last few minutes."
    return "\n\n".join(
        f"**{r.time}** *{md_escape(r.channel)}* `{str(r.user).replace('`', '')}` {md_escape(r.message)}"
        for r in df.itertuples())


def refresh_feed(state: State, audited: bool = False) -> None:
    """Latest messages, FEED_DELAY_SECONDS behind real time (see FEED_DELAY_SECONDS). The
    query names only columns the role's DB user is granted, so masking stays in ClickHouse."""
    ch = state.chat_channel
    one = ch != ALL_CHANNELS
    user_col, table, audit_col = {
        "admin": ("username", "twitch_chat_identified", "username"),
        "analyst": ("substring(username_hash, 1, 12)", "twitch_chat", "username_hash"),
    }.get(state.role, ("username_masked", "twitch_chat", "username_masked"))
    try:
        recent = q(state, f"""
            SELECT formatDateTime(event_time, '%H:%i:%S') AS time, channel, {user_col} AS user, message
            FROM {table}
            WHERE event_time > now() - INTERVAL 3 MINUTE
              AND event_time <= now64(3) - toIntervalSecond({FEED_DELAY_SECONDS})
              {"AND channel = {ch:String}" if one else ""}
            ORDER BY event_time DESC LIMIT {FEED_ROWS}""", table,
            ["event_time", "channel", audit_col, "message"], {"ch": ch} if one else None, audited=audited)
    except Exception as e:
        if audited:  # a failed 1s tick just waits for the next one
            state.status = f"ClickHouse query failed: `{str(e).splitlines()[0][:200]}`"
        return
    state.feed_md = feed_markdown(recent)


def filter_top10(state: State) -> None:
    df = state.streams_top_df
    if state.top_platform != "All":
        df = df[df.platform == state.top_platform.lower()]
    df = df.sort_values("viewers", ascending=False).head(10)
    if len(df):
        state.top10_df = by_platform(df, "viewers")


def or_empty(df: pd.DataFrame, fallback: pd.DataFrame) -> pd.DataFrame:
    """clickhouse-connect returns a zero-row result with NO columns; Taipy then warns
    'data property of unsupported type'. Keep the typed placeholder instead."""
    return df if len(df) else fallback


def refresh_tabs(state: State) -> None:
    try:
        if state.tab == "Reddit":
            state.reddit_hourly_df = or_empty(q(state, """
                SELECT toStartOfHour(created_at) AS hour, countIf(kind='post') AS posts, countIf(kind='comment') AS comments
                FROM reddit_posts FINAL WHERE created_at > now() - INTERVAL 48 HOUR
                GROUP BY hour ORDER BY hour""", "reddit_posts", ["created_at", "kind"]), reddit_hourly_df)
            state.reddit_top_df = or_empty(q(state, """
                SELECT toString(created_at) AS created_at, subreddit, title, score, num_comments FROM reddit_posts FINAL
                WHERE kind='post' ORDER BY score DESC LIMIT 15""", "reddit_posts",
                ["created_at", "subreddit", "title", "score", "num_comments"]), reddit_top_df)
            state.has_reddit = len(state.reddit_top_df) > 0 or len(state.reddit_hourly_df) > 0
        elif state.tab == "YouTube":
            state.yt_df = or_empty(q(state, """
                SELECT title, channel_title, argMax(view_count, polled_at) AS views,
                       argMax(view_count, polled_at) - argMin(view_count, polled_at) AS views_gained_24h
                FROM youtube_videos WHERE polled_at > now() - INTERVAL 24 HOUR
                GROUP BY video_id, title, channel_title ORDER BY views_gained_24h DESC LIMIT 20""",
                "youtube_videos", ["*"]), yt_df)
            state.has_youtube = len(state.yt_df) > 0
        elif state.tab == "Governance" and state.role == "admin":
            # Columns flattened to strings: Taipy tables render DateTime64 / Array cells blank.
            state.audit_df = q(state, "SELECT toString(ts) AS time_utc, viewer, role AS as_role, action AS event, "
                                      "resource AS table_name, arrayStringConcat(columns, ', ') AS columns_read "
                                      "FROM audit_access ORDER BY ts DESC LIMIT 100", "audit_access", ["*"])
            state.audit_df = or_empty(state.audit_df, audit_df)
    except Exception as e:
        state.status = f"ClickHouse query failed: `{str(e).splitlines()[0][:200]}`"


# ------------------------------------------------------------------ callbacks
def on_init(state: State) -> None:
    refresh_live(state)
    refresh_tabs(state)


def on_change(state: State, var_name: str, value) -> None:
    if var_name == "role":
        state.role_note = ROLE_NOTES[value]
        state.gov_result = ""
        refresh_live(state)
        refresh_tabs(state)
    elif var_name == "tab":
        refresh_tabs(state)
    elif var_name == "chat_channel":
        refresh_chat(state)
    elif var_name == "top_platform":
        filter_top10(state)



def try_forbidden(state: State) -> None:
    audit(state.viewer, state.role, "twitch_chat", ["username_hash"], action="attempt")
    try:
        ch_client(state.role).query("SELECT username_hash FROM twitch_chat LIMIT 1")
        state.gov_result = f"**Allowed.** ClickHouse let **{state.role}** read `username_hash`."
        notify(state, "success", f"Allowed for {state.role}")
    except Exception as e:
        state.gov_result = (f"**Denied.** ClickHouse refused **{state.role}**, not this app:\n\n"
                            f"`{str(e).splitlines()[0][:300]}`")
        notify(state, "error", f"Denied for {state.role} by ClickHouse")


# ------------------------------------------------------------------ page
page = f"""
<|part|class_name=topbar|
<|part|class_name=brand|
<|GTA Pulse|text|class_name=wordmark|>
<|{{status}}|text|mode=md|class_name=status|>
|>
<|part|class_name=rolebar|
<|View as|text|class_name=rolebar-label|>
<|{{role}}|toggle|lov=public;analyst;admin|class_name=role-toggle|>
|>
|>

<|part|class_name=role-note|
<|{{role_note}}|text|mode=md|>
|>

<|part|class_name=hero|
<|part|class_name=readout|
<|{{viewers_now}}|text|class_name=readout-num|> <|watching {GAME} right now|text|class_name=readout-label|>
|>
<|part|class_name=key|
<|Total|text|class_name=key-item key-total|> <|Twitch|text|class_name=key-item key-twitch|> <|{{twitch_now}}|text|class_name=key-num|> <|Kick|text|class_name=key-item key-kick|> <|{{kick_now}}|text|class_name=key-num|> <|{{spike_note}}|text|class_name=key-item key-spike|>
|>
<|{{viewers_df}}|chart|mode=lines|x=window_start|y[1]=total|y[2]=twitch|y[3]=kick|y[4]=spike|mode[4]=markers|color[1]={INK}|color[2]={TWITCH}|color[3]={KICK}|color[4]=#D93A2B|options[1]={{total_opts}}|options[2]={{platform_opts}}|options[3]={{platform_opts}}|options[4]={{spike_opts}}|layout={{hero_layout}}|plot_config={{PLOT_CONFIG}}|height=340px|class_name=hero-chart|>
|>

<|layout|columns=1 1 1 1|gap=0|class_name=band|
<|part|class_name=stat|
<|Viewers vs 15 min ago|text|class_name=stat-label|>

<|{{viewers_delta}}|text|class_name=stat-num|>
|>
<|part|class_name=stat|
<|Live streams|text|class_name=stat-label|>

<|{{streams_now}}|text|class_name=stat-num|>

<|{{streams_split}}|text|class_name=stat-sub|>
|>
<|part|class_name=stat|
<|Twitch chat messages per minute|text|class_name=stat-label|>

<|{{chat_now}}|text|class_name=stat-num|>
|>
<|part|class_name={{spike_class}}|
<|Spikes, 30% above the 15 min average|text|class_name=stat-label|>

<|{{spikes}}|text|class_name=stat-num|>
|>
|>

<|part|render={{alerts != ""}}|class_name=alerts|
<|{{alerts}}|text|mode=md|>
|>

<|layout|columns=1 1|gap=24px|class_name=section|
<|part|class_name=tile|
<|part|class_name=tile-head|
<|part|
### Top 10 streamers right now
<|Viewers, latest poll|text|class_name=caption-line|>
|>
<|{{top_platform}}|toggle|lov=All;Twitch;Kick|class_name=tile-toggle|>
|>
<|{{top10_df}}|chart|type=bar|orientation=h|y=channel|x[1]=twitch|x[2]=kick|text[1]=twitch_txt|text[2]=kick_txt|color[1]={TWITCH}|color[2]={KICK}|options[1]={{split_label_opts}}|options[2]={{split_label_opts}}|text_anchor[1]=auto|text_anchor[2]=auto|layout={{rank_layout}}|plot_config={{PLOT_CONFIG}}|height=380px|>
|>
<|part|class_name=tile|
<|part|class_name=tile-head|
<|part|
### Rising streams
<|Viewers gained in the last 15 minutes|text|class_name=caption-line|>
|>
<|part|class_name=key|
<|Twitch|text|class_name=key-item key-twitch key-bar|><|Kick|text|class_name=key-item key-kick key-bar|>
|>
|>
<|{{rising_df}}|chart|type=bar|orientation=h|y=channel|x[1]=twitch|x[2]=kick|text[1]=twitch_txt|text[2]=kick_txt|color[1]={TWITCH}|color[2]={KICK}|options[1]={{gain_label_opts}}|options[2]={{gain_label_opts}}|text_anchor[1]=auto|text_anchor[2]=auto|layout={{rank_layout}}|plot_config={{PLOT_CONFIG}}|height=380px|>
|>
|>

<|layout|columns=1 1|gap=24px|class_name=section|
<|part|class_name=tile|
<|part|class_name=tile-head|
<|part|
### Busiest Twitch chats
<|Messages in the last 15 minutes. Kick chat isn't captured yet.|text|class_name=caption-line|>
|>
|>
<|{{top_df}}|chart|type=bar|orientation=h|x=messages|y=channel|color={TWITCH}|options={{bar_label_opts}}|text_anchor=auto|layout={{rank_layout}}|plot_config={{PLOT_CONFIG}}|height=320px|>
|>
<|part|class_name=tile|
<|part|class_name=tile-head|
<|part|
### Chat intensity
<|Messages per minute per 1,000 viewers, last 15 minutes. Streams under 1k viewers left out.|text|class_name=caption-line|>
|>
|>
<|{{intensity_df}}|chart|type=bar|orientation=h|x=per_1k|y=channel|color={INK}|options={{ratio_label_opts}}|text_anchor=auto|layout={{rank_layout}}|plot_config={{PLOT_CONFIG}}|height=320px|>
|>
|>

<|part|class_name=section tile|
<|part|class_name=tile-head|
<|part|
### Chat by streamer
<|Messages per minute and the live feed from |text|class_name=caption-line inline|><|{{chat_scope}}|text|class_name=caption-line inline strong|>
|>
<|{{chat_channel}}|selector|lov={{chat_channels}}|dropdown|label=Streamer|class_name=streamer-select|>
|>
<|part|class_name=key|
<|Messages|text|class_name=key-item key-total|><|{{chatters_label}}|text|class_name=key-item key-dotted|><|Spike|text|class_name=key-item key-spike|>
|>
<|{{chat_df}}|chart|x=window_start|y[1]=messages|y[2]=chatters|y[3]=spike|mode[1]=lines|mode[2]=lines|mode[3]=markers|color[1]={INK}|color[2]=#7A8699|color[3]=#D93A2B|options[1]={{area_opts}}|options[2]={{chatter_opts}}|options[3]={{spike_opts}}|layout={{line_layout}}|plot_config={{PLOT_CONFIG}}|height=240px|>

<|layout|columns=2 1|gap=24px|
<|part|
<|part|class_name=subhead|
<|Live chat, as seen by|text|> <|{{role}}|text|class_name=role-chip|> <|about {FEED_DELAY_SECONDS}s behind live so it streams smoothly|text|class_name=muted feed-note|>
|>
<|{{feed_md}}|text|mode=md|class_name=feed|>
|>
<|part|
<|part|class_name=subhead|
<|Trending in chat|text|> <|last 5 minutes|text|class_name=muted feed-note|>
|>
<|{{words_df}}|chart|type=bar|orientation=h|x=mentions|y=word|color={INK}|options={{count_label_opts}}|text_anchor=auto|layout={{rank_layout}}|plot_config={{PLOT_CONFIG}}|height=420px|>
|>
|>
|>

<|layout|columns=1 1|gap=24px|class_name=section|
<|part|class_name=tile|
<|part|class_name=tile-head|
<|part|
### Just went live
<|Streams that started in the last 15 minutes, biggest first|text|class_name=caption-line|>
|>
|>
<|{{live_md}}|text|mode=md|class_name=feed rows-live|>
|>
<|part|class_name=tile|
<|part|class_name=tile-head|
<|part|
### Pipeline health
<|Newest data in ClickHouse per source. Green is on schedule.|text|class_name=caption-line|>
|>
|>
<|part|class_name=health-grid|
{HEALTH_MARKUP}
|>
|>
|>

<|part|class_name=section tile sources|
<|part|class_name=tile-head|
<|part|
### Other sources
<|Reddit, YouTube, and who can see what|text|class_name=caption-line|>
|>
<|{{tab}}|toggle|lov=Reddit;YouTube;Governance|class_name=tile-toggle|>
|>

<|part|render={{tab == "Reddit" and has_reddit}}|
<|part|class_name=key|
<|Posts|text|class_name=key-item key-total|> <|Comments|text|class_name=key-item key-soft|> <|per hour in r/GTA6 and r/GTA, last 48 hours|text|class_name=muted|>
|>
<|{{reddit_hourly_df}}|chart|type=bar|x=hour|y[1]=posts|y[2]=comments|color[1]={INK}|color[2]=#9AA6B6|layout={{stack_layout}}|plot_config={{PLOT_CONFIG}}|height=260px|>

<|{{reddit_top_df}}|table|show_all|width=100%|columns={{REDDIT_COLS}}|class_name=data-table|>
|>
<|part|render={{tab == "Reddit" and not has_reddit}}|class_name=empty|
No Reddit posts yet. Add `REDDIT_CLIENT_ID` and `REDDIT_CLIENT_SECRET` to `.env`, then run `make capture`.
|>

<|part|render={{tab == "YouTube" and has_youtube}}|
<|Launch videos ranked by views gained in the last 24 hours|text|class_name=caption-line|>

<|{{yt_df}}|table|show_all|width=100%|columns={{YT_COLS}}|class_name=data-table|>
|>
<|part|render={{tab == "YouTube" and not has_youtube}}|class_name=empty|
No YouTube videos tracked in the last 24 hours. Add `YOUTUBE_API_KEY` to `.env`, then run `make capture`.
|>

<|part|render={{tab == "Governance"}}|
<|part|class_name=gov|
<|part|class_name=audit-name|
<|Your name in the audit log|text|class_name=rolebar-label|>
<|{{viewer}}|input|class_name=viewer-input|>
<|Every query this page runs is logged with this name and your role. Without a login it stands in for who you are.|text|class_name=muted audit-hint|>
|>

Access is enforced by ClickHouse, not by this page. Try a query your role may not be granted:

<|Run SELECT username_hash FROM twitch_chat|button|on_action=try_forbidden|class_name=gov-button|>

<|{{gov_result}}|text|mode=md|class_name=gov-result|>
|>

<|part|render={{role == "admin"}}|
#### Audit log, last 100 queries
<|{{audit_df}}|table|show_all|width=100%|columns={{AUDIT_COLS}}|class_name=data-table|>
|>
<|part|render={{role != "admin"}}|
<|Switch to admin to read the audit log.|text|class_name=muted|>
|>
|>
|>

<|Unofficial fan project. Not affiliated with Rockstar Games or Take-Two Interactive.|text|class_name=footnote|>
"""

gui = Gui(page)  # Taipy auto-loads app.css next to this file


def _ticker() -> None:
    while True:
        time.sleep(REFRESH_SECONDS)
        try:
            gui.broadcast_callback(refresh_live)
        except Exception as e:  # server not up yet, or no tabs connected
            log.debug("refresh skipped: %s", e)


def _feed_ticker() -> None:
    while True:
        time.sleep(FEED_TICK_SECONDS)
        try:
            gui.broadcast_callback(refresh_feed)
        except Exception as e:
            log.debug("feed tick skipped: %s", e)


if __name__ == "__main__":
    threading.Thread(target=_ticker, daemon=True, name="refresh").start()
    threading.Thread(target=_feed_ticker, daemon=True, name="feed").start()
    # threading mode: the refresh thread above is a plain OS thread, which gevent wouldn't
    # cooperate with. Werkzeug is fine for a local, single-host demo dashboard.
    gui.run(host="0.0.0.0", port=8501, title="GTA Pulse", run_browser=False,
            use_reloader=False, debug=False, async_mode="threading", watermark="",
            allow_unsafe_werkzeug=True, dark_mode=False, stylekit=STYLEKIT)
