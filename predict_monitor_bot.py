import os
import asyncio
import bisect
import html
import logging
import math
import random
import re
import time
import json
import csv
import hashlib
import hmac
import secrets
import sqlite3
import statistics
import threading
import zlib
from collections import deque
from contextlib import contextmanager
from io import BytesIO, StringIO
from pathlib import Path
from dataclasses import dataclass, field
from datetime import datetime
from email.utils import parsedate_to_datetime
from urllib.parse import quote

import aiohttp
from aiohttp import web
import httpx  # python-telegram-bot's HTTP client (installed with it)
from telegram import (
    Update,
    BotCommand,
    BotCommandScopeChat,
    ForceReply,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputFile,
)
from telegram.error import (
    BadRequest,
    ChatMigrated,
    Forbidden,
    NetworkError,
    RetryAfter,
    TelegramError,
    TimedOut,
)
from telegram.ext import (
    Application,
    BaseUpdateProcessor,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    TypeHandler,
    filters,
)
from telegram.request import HTTPXRequest

# ==================== Config ====================

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
PREDICT_API_KEY = os.environ.get("PREDICT_API_KEY", "")
PREDICT_API = "https://api.predict.fun"
# When this process started (the dashboard shows the uptime).
BOT_STARTED_AT = time.time()
# Optional: the admin chat — the one chat that may use the admin commands
# (/raw, /apistatus, /speedtest, /dashboard, the whitelist). Leave unset to
# disable them.
_raw_admin = os.environ.get("ADMIN_CHAT_ID", "").strip()
ADMIN_CHAT_ID = int(_raw_admin) if _raw_admin.lstrip("-").isdigit() else None
# Watch quotas. Free chats get DEFAULT_WATCH_LIMIT addresses; admin can grant
# the higher WHITELIST_WATCH_LIMIT cap to specific chats via the whitelist.
# When a non-admin / non-whitelist chat hits the cap, /watch points them to
# the invite code + upgrade contact below.
try:
    DEFAULT_WATCH_LIMIT = max(1, int(os.environ.get("DEFAULT_WATCH_LIMIT", "10") or 10))
except ValueError:
    DEFAULT_WATCH_LIMIT = 10
try:
    WHITELIST_WATCH_LIMIT = max(
        DEFAULT_WATCH_LIMIT,
        int(os.environ.get("WHITELIST_WATCH_LIMIT", "30") or 30),
    )
except ValueError:
    WHITELIST_WATCH_LIMIT = 30
INVITE_CODE = os.environ.get("INVITE_CODE", "B00EA").strip() or "B00EA"
INVITE_LINK = (
    os.environ.get("INVITE_LINK", "").strip()
    or f"https://predict.fun?ref={INVITE_CODE}"
)
UPGRADE_CONTACT = os.environ.get("UPGRADE_CONTACT", "@xiaoc888").strip() or "@xiaoc888"
# Companion whale-watcher bot: surfaced as a one-tap entry on the /start
# keyboard so users can jump straight into the large-trade feed. Override
# WHALE_BOT_URL to point at a different t.me handle if needed.
WHALE_BOT_URL = os.environ.get("WHALE_BOT_URL", "https://t.me/predict_whale_bot").strip() or "https://t.me/predict_whale_bot"


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default


# Fill polling cadence. Every watched address has its own poll loop and is
# asked for new fills (/v1/orders/matches) once per interval; a fill is seen,
# on average, half an interval after the API exposes it — so the interval is
# the part of the alert delay the bot controls. It is
#
#     max(POLL_INTERVAL_MIN, addresses / POLL_BUDGET_RPS)
#
#   POLL_INTERVAL_MIN  fastest cadence — what a fleet small enough for the
#                      request budget gets.
#   POLL_BUDGET_RPS    /v1/orders/matches requests per second that polling
#                      may spend across all wallets: with the default, 120
#                      wallets or fewer are polled every second, 240 every
#                      2 s, 480 every 4 s. It is an upper bound: when the API
#                      reports its own quota in the rate-limit headers and
#                      that allows less, polling keeps to what the quota
#                      allows (see RL_MIN_REMAINING_PCT).
#   POLL_INTERVAL      the cautious cadence (the classic fixed 2 s). After an
#                      HTTP 429 from the API nothing is polled faster than
#                      this for POLL_FAST_COOLDOWN_S. When the next 429
#                      follows soon after speeding up again the hold doubles
#                      (up to POLL_FAST_COOLDOWN_MAX_S), so a quota tighter
#                      than expected is probed ever more rarely instead of
#                      being hit every few minutes.
# POLL_INTERVAL_MIN=2 (equal to POLL_INTERVAL) gives the old fixed cadence.
POLL_INTERVAL = max(0.2, _env_float("POLL_INTERVAL", 2.0))
POLL_INTERVAL_MIN = min(POLL_INTERVAL, max(0.2, _env_float("POLL_INTERVAL_MIN", 1.0)))
POLL_BUDGET_RPS = max(1.0, _env_float("POLL_BUDGET_RPS", 120.0))
POLL_FAST_COOLDOWN_S = max(0.0, _env_float("POLL_FAST_COOLDOWN_S", 600.0))
POLL_FAST_COOLDOWN_MAX_S = max(POLL_FAST_COOLDOWN_S, 6 * 3600.0)
# /v1/positions requests per second, on top of the fills budget. Scheduled
# refreshes (the POSITIONS_POLL_INTERVAL_S cadence) wait for it: they are
# bookkeeping, and when more are due at once than this covers (start-up,
# wallets leaving a 429 backoff together, position cards on a big fleet) the
# surplus runs a poll or two later instead of piling onto the fills traffic
# — whoever was turned away first goes first. The refresh a new fill
# triggers never waits, but it is counted, like every further page of a
# large wallet, and the scheduled ones make room for it.
POSITIONS_BUDGET_RPS = max(
    1.0, _env_float("POSITIONS_BUDGET_RPS", POLL_BUDGET_RPS / 2)
)
# POLL_INTERVAL_MIN and POLL_BUDGET_RPS can also be set from Telegram:
# /speedtest measures the deployment (API and Telegram round trips, the
# request quota, where the time of real alerts goes) and offers the values
# that fit it. A value set that way is stored in the database and replaces
# the environment's one until it is reset.
_POLL_TUNING_ENV = (POLL_INTERVAL_MIN, POLL_BUDGET_RPS)
_POSITIONS_BUDGET_PINNED = bool(os.environ.get("POSITIONS_BUDGET_RPS", "").strip())
POLL_INTERVAL_MIN_LIMITS = (0.2, 60.0)
POLL_BUDGET_RPS_LIMITS = (1.0, 2000.0)


def set_poll_tuning(
    interval_min: float | None = None, budget_rps: float | None = None
) -> None:
    """Set the cadence knobs for the running bot; ``None`` puts a knob back
    to the environment's value. The poll supervisor follows within a second."""
    global POLL_INTERVAL_MIN, POLL_BUDGET_RPS, POSITIONS_BUDGET_RPS
    env_min, env_budget = _POLL_TUNING_ENV
    lo, hi = POLL_INTERVAL_MIN_LIMITS
    POLL_INTERVAL_MIN = (
        env_min if interval_min is None else min(max(lo, float(interval_min)), hi)
    )
    lo, hi = POLL_BUDGET_RPS_LIMITS
    POLL_BUDGET_RPS = (
        env_budget if budget_rps is None else min(max(lo, float(budget_rps)), hi)
    )
    if not _POSITIONS_BUDGET_PINNED:
        POSITIONS_BUDGET_RPS = max(1.0, POLL_BUDGET_RPS / 2)


def poll_tuning_is_default() -> bool:
    """True while the cadence knobs are the environment's own."""
    return (POLL_INTERVAL_MIN, POLL_BUDGET_RPS) == _POLL_TUNING_ENV


# How often the poll supervisor re-reads the watch lists (a newly watched
# address gets its first poll within this long).
POLL_SUPERVISE_S = 1.0
# A poll with no fill to announce stops waiting for a slow /v1/positions
# refresh this long before the wallet's next poll is due (a quarter of the
# interval if that is less), so that it is done by then.
POLL_WRAP_UP_S = 0.2
# Fills requests that may be in flight at the same moment. The cadence above
# sets the request rate; this only keeps a slow API from being buried under
# hundreds of open requests.
try:
    POLL_CONCURRENCY = max(1, int(os.environ.get("POLL_CONCURRENCY", "64") or 64))
except ValueError:
    POLL_CONCURRENCY = 64
# Connections the poll loop may hold open: one for every fills request
# allowed in flight, as many again for /v1/positions, the rest for markets.
POLL_CONNECTIONS = max(100, POLL_CONCURRENCY * 2 + 16)
# /v1/positions refreshes that may be in flight at once. If that endpoint
# hangs (its requests time out after 15 s) while fills still answer, every
# wallet would otherwise end up holding one, all of the loop's connections
# would be taken, and the fills requests would queue behind them. What the
# fills requests and the (at most eight) market fetches need stays free; the
# scheduled refreshes stop a little earlier still and leave the last few to
# the refreshes that new fills trigger.
POSITIONS_RUNNING_LIMIT = POLL_CONNECTIONS - POLL_CONCURRENCY - 8
POSITIONS_RUNNING_MAX = POSITIONS_RUNNING_LIMIT - 8
# A fill card shows the wallet's total holding, which needs a /v1/positions
# refresh taken after the fill (and, for a market never seen before, its
# /v1/markets payload for the title and link). The alert waits for those at
# most this long; past it the card goes out without the holdings line rather
# than being held back by a slow endpoint. 0 = never wait.
FILL_POSITIONS_WAIT_S = max(0.0, _env_float("FILL_POSITIONS_WAIT_S", 2.5))
# The fill feed: /v1/orders/matches without a wallet filter lists the latest
# fills of the whole platform, newest first. Asked for every FEED_INTERVAL_S
# seconds, it tells within that long which watched wallets have a new fill —
# however many wallets are watched — and those are polled at once. The
# wallet-by-wallet polling goes on as before with what the feed leaves of the
# budget, and catches whatever the feed misses. 0 turns the feed off; an API
# that refuses the request is asked again after FEED_RETRY_S. On a quota too
# small for it the feed asks less often (see FEED_BUDGET_SHARE).
FEED_INTERVAL_S = _env_float("FEED_INTERVAL_S", 0.5)
FEED_INTERVAL_S = 0.0 if FEED_INTERVAL_S <= 0 else max(0.1, FEED_INTERVAL_S)
FEED_FIRST = 100           # fills per feed request
FEED_MAX_PAGES = 4         # pages one feed poll goes back, where the API has a cursor
FEED_RETRY_S = 900.0
FEED_SEEN_MAX = 20000      # fills the feed remembers having listed
# A wallet poll the feed asked for that does not list the fill yet (the API's
# per-wallet listing can be a moment behind) is repeated after these delays.
FEED_RECHECK_S = (0.5, 1.5)
# The polls the feed asks for take at most this share of the fills budget
# (in bursts of up to a second's worth), so that a busy market cannot have
# them run past the API's quota. They usually take far less: one per new
# fill of a watched wallet.
FEED_TRIGGER_SHARE = 0.5
# The feed's own requests take at most this share of the fills requests per
# second the API's quota allows in the long run (or of the budget, when that
# is less) — every FEED_INTERVAL_S where that leaves room, less often (up to
# FEED_INTERVAL_MAX_S) on a small quota.
FEED_BUDGET_SHARE = 0.5
FEED_INTERVAL_MAX_S = 10.0
# Connections to Telegram. httpx drops an idle connection after 5 s, so an
# alert sent more than a few seconds after the previous message had to open a
# new one first: a TCP + TLS handshake, two or three round trips to Telegram,
# in front of exactly the alerts that arrive out of the blue. Idle connections
# are now kept for TELEGRAM_KEEPALIVE_EXPIRY_S, and a getMe ping every
# TELEGRAM_KEEPWARM_S seconds keeps TELEGRAM_WARM_CONNECTIONS of them from
# ever sitting idle that long (0 turns the ping off).
TELEGRAM_KEEPWARM_S = max(0.0, _env_float("TELEGRAM_KEEPWARM_S", 20.0))
TELEGRAM_WARM_CONNECTIONS = 2
TELEGRAM_KEEPALIVE_EXPIRY_S = max(60.0, TELEGRAM_KEEPWARM_S * 2.5)
TELEGRAM_POOL_SIZE = 256
TX_EXPLORER_BASE = os.environ.get("TX_EXPLORER_BASE", "https://bscscan.com/tx/")
# Fallback dust floor used when a wallet has no per-wallet `min_fill_usd` set.
# Set MIN_FILL_USD=0 to disable by default (every fill shows, even $0.04 dust).
# Sub-threshold fills are folded into a "💨 N 笔小额共 $X" summary line at the
# end of the 订单成交 block rather than dropped.
try:
    MIN_FILL_USD = float(os.environ.get("MIN_FILL_USD", "1") or 1)
except ValueError:
    MIN_FILL_USD = 1.0
# Address /speedtest asks the API about while no wallet is watched (with
# watched wallets it uses those). Defaults to a known active wallet so the
# call returns a realistic, non-empty payload; override via env var if that
# wallet ever quietens down.
SPEEDTEST_ADDRESS = os.environ.get(
    "SPEEDTEST_ADDRESS",
    "0x4338bcDA5038Eb9efCdF53Be48d74b2aA04Be27A",
).strip() or "0x4338bcDA5038Eb9efCdF53Be48d74b2aA04Be27A"
# Fallback dust-summary flush interval (seconds). Defaults to 8 hours so
# micro-fill summaries batch instead of firing on every poll. Set to 0 to
# restore the legacy "flush every poll" behavior globally, or override per
# wallet via /dustinterval.
try:
    DUST_INTERVAL = int(os.environ.get("DUST_INTERVAL", "28800") or 28800)
except ValueError:
    DUST_INTERVAL = 28800
if DUST_INTERVAL < 0:
    DUST_INTERVAL = 0
# Maximum age (seconds) of the most recent on-chain fill for a position to
# still count as "freshly opened/changed". When a position appears in the
# positions API but has no matching fill within this window, we treat it as
# a stale entry (likely caused by a snapshot wipe, missed initial fetch, or
# a re-appearing closed position) and suppress the 新开仓 / 持仓变化 card so
# users don't get pinged about trades that happened yesterday. Set to 0 to
# disable the freshness gate and restore the legacy behavior.
try:
    STALE_TRADE_S = int(os.environ.get("STALE_TRADE_S", "3600") or 3600)
except ValueError:
    STALE_TRADE_S = 3600
if STALE_TRADE_S < 0:
    STALE_TRADE_S = 0
# Position-diff cards (新开仓 / 持仓变化 / 已平仓) are derived from snapshot
# diffs of /v1/positions, which lag and flicker; next to the on-chain 订单成交
# (buy/sell) cards they proved noisy and duplicative, so they are disabled by
# default — only fill notifications (plus resolution notices) are sent. Set
# POSITION_CARDS=1 to re-enable the legacy position-diff notifications; the
# snapshot bookkeeping itself always runs so flipping the flag needs no
# migration.
POSITION_CARDS = (
    os.environ.get("POSITION_CARDS", "0").strip().lower()
    in ("1", "true", "yes", "on")
)
# The fill feed (/v1/orders/matches) is what drives the buy/sell cards, so it
# is fetched on every poll (see POLL_INTERVAL_MIN). /v1/positions only feeds
# 已平仓 bookkeeping, price alerts and the (default-off) position-diff cards,
# and it lags the chain anyway — so it is refreshed every
# POSITIONS_POLL_INTERVAL_S seconds, plus immediately whenever a new fill
# shows up for the wallet, instead of on every poll. That removes a large
# share of the bot's API traffic without delaying fill alerts. With position
# cards enabled the default drops back to 0 (every poll) so the legacy cards
# stay responsive.
try:
    POSITIONS_POLL_INTERVAL_S = max(
        0.0,
        float(
            os.environ.get(
                "POSITIONS_POLL_INTERVAL_S", "0" if POSITION_CARDS else "12"
            )
            or 0
        ),
    )
except ValueError:
    POSITIONS_POLL_INTERVAL_S = 0.0 if POSITION_CARDS else 12.0
# The API's own request quota. predict.fun reports it in rate-limit response
# headers — so many requests per window (a minute), how many are left and
# when the window ends — and this is the share of every window that is left
# unused. Fill polling is spread evenly over what the rest allows: a budget
# (POLL_BUDGET_RPS) larger than the quota would otherwise use it up in the
# first part of every window and leave the wallets unpolled for the rest of
# it, and every fill from those seconds would be reported that much later.
# Should less than a quarter of the reserve be left before a window ends
# anyway (something else used the key), polling sits the rest of it out
# instead of running into 429s and the per-wallet backoff. When the headers
# do not say when the window ends, that pause is all there is, and it starts
# at the full reserve. 0 ignores the headers; 429 handling stays in place
# regardless.
try:
    RL_MIN_REMAINING_PCT = max(
        0.0, min(90.0, float(os.environ.get("RL_MIN_REMAINING_PCT", "10") or 10))
    )
except ValueError:
    RL_MIN_REMAINING_PCT = 10.0
# predict.fun's positions endpoint paginates Relay-style (first/after with a
# top-level ``cursor``) and caps each page well below a large wallet's full
# holdings. We page through with a generous ``first`` and follow the cursor so
# both the /pos view and the poll-loop diff see every position — otherwise
# holdings past the first page render as missing and get mis-flagged as
# 已平仓 every cycle. POSITIONS_MAX_PAGES bounds the loop so a misbehaving
# cursor can't spin forever.
try:
    POSITIONS_FETCH_LIMIT = int(os.environ.get("POSITIONS_FETCH_LIMIT", "100") or 100)
except ValueError:
    POSITIONS_FETCH_LIMIT = 100
if POSITIONS_FETCH_LIMIT < 1:
    POSITIONS_FETCH_LIMIT = 100
try:
    POSITIONS_MAX_PAGES = int(os.environ.get("POSITIONS_MAX_PAGES", "20") or 20)
except ValueError:
    POSITIONS_MAX_PAGES = 20
if POSITIONS_MAX_PAGES < 1:
    POSITIONS_MAX_PAGES = 20
# /pos display: rows per page and the minimum notional (USD) a position must
# be worth to show up. Dust below this floor is hidden from the count, total
# and list so the summary only surfaces meaningful holdings. Set to 0 to show
# every position regardless of size.
POS_PAGE_SIZE = 20
try:
    POS_MIN_VALUE_USD = float(os.environ.get("POS_MIN_VALUE_USD", "1") or 1)
except ValueError:
    POS_MIN_VALUE_USD = 1.0
if POS_MIN_VALUE_USD < 0:
    POS_MIN_VALUE_USD = 0.0
PREDICT_WEB_BASE = os.environ.get("PREDICT_WEB_BASE", "https://predict.fun/market/")
GUIDE_IMAGE_PATH = os.environ.get("GUIDE_IMAGE_PATH", os.path.join(os.path.dirname(__file__), "images", "guide_deposit_address.png"))

# How many consecutive polling failures before we alert the chat. We alert once
# per error burst — the counter resets when a request succeeds.
ERROR_ALERT_THRESHOLD = 5
# Command-side fetches (/watch, /pos, /orders) retry a few times before giving
# up so one timeout / 5xx doesn't bounce the user back to re-pasting the
# address. The poll loop keeps its own failure counter and does not use this.
CMD_FETCH_ATTEMPTS = 3
CMD_FETCH_BACKOFF_S = (1.0, 2.0)
# A 429 inside a command is only worth waiting out when the server asks for a
# short pause; beyond this we surface the rate-limit message instead.
CMD_FETCH_MAX_RETRY_AFTER_S = 5.0
# Fallback wait we suggest in the rate-limit message when no Retry-After came.
CMD_RATE_LIMIT_DEFAULT_WAIT_S = 15
LIST_PAGE_SIZE = 8
# The poll loop only writes a wallet row when its persisted state actually
# changed; this interval forces a periodic checkpoint anyway so last_check
# survives restarts without paying a full-table write every cycle.
WATCH_PERSIST_INTERVAL_S = 300

# Categories for the /help browser. Keys are i18n-less identifiers; labels and
# command help strings live in I18N under `help_cat_<id>` and `help_cmd_<name>`.
# Kept in lock-step with set_my_commands so the feature guide only shows what
# the menu bar shows. Handlers for removed commands (/alert /export /mute etc.)
# are still registered so typing them continues to work.
HELP_CATEGORIES: list[tuple[str, list[str]]] = [
    ("watch", ["watch", "unwatch", "list", "stop"]),
    ("query", ["pos", "orders"]),
    ("other", ["settings", "defaults", "digest", "start"]),
]


def resolve_sqlite_path() -> str:
    explicit = os.environ.get("SQLITE_PATH", "").strip()
    if explicit:
        # Support values like "$RAILWAY_VOLUME_MOUNT_PATH/bot_state.db".
        return os.path.expandvars(explicit)

    for env_key in ("RAILWAY_VOLUME_MOUNT_PATH", "RAILWAY_VOLUME_PATH"):
        mount = os.environ.get(env_key, "").strip()
        if mount:
            return str(Path(mount) / "bot_state.db")

    for candidate in ("/data", "/app/data", "/bot-volume", "/volume"):
        p = Path(candidate)
        if p.exists() and p.is_dir():
            return str(p / "bot_state.db")

    return "bot_state.db"


SQLITE_PATH = resolve_sqlite_path()

logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)
for noisy_logger in ("httpx", "httpcore", "telegram", "telegram.ext"):
    logging.getLogger(noisy_logger).setLevel(logging.WARNING)

# ==================== Data ====================

@dataclass
class WatchedWallet:
    address: str
    chat_id: int
    note: str = ""
    position_snapshot: dict = field(default_factory=dict)
    # match_key → None for fills that were already seen, in the order they
    # were first seen (oldest first). A bounded history rather than just the
    # latest API window, so one empty / partial matches response cannot make
    # recent fills look new again (see _remember_match_keys).
    order_match_snapshot: dict[str, None] = field(default_factory=dict)
    last_check: float = 0
    # Whether this wallet is muted (polled, but notifications suppressed).
    muted: bool = False
    # Cache of market titles keyed by pos_key so "closed" notifications can
    # show the human-readable title instead of a market_id key.
    position_titles: dict = field(default_factory=dict)
    # Suppress position-change notifications where the share delta is smaller
    # than this percent (0 disables the filter).
    change_threshold_pct: float = 0.0
    # Per-wallet poll interval in seconds (0 = use global POLL_INTERVAL).
    poll_interval_s: int = 0
    # Per-wallet minimum fill USD value. Fills below this notional fold into a
    # "💨 N 笔小额共 $X" summary line instead of firing individual cards. 0
    # falls back to the global MIN_FILL_USD env default.
    min_fill_usd: float = 0.0
    # Per-wallet dust-summary flush interval in seconds. 0 (default) = use
    # global DUST_INTERVAL. When the effective value is 0 the dust summary
    # fires every poll (legacy); when >0, dust fills accumulate in memory
    # and the 💨 summary is emitted once per interval.
    dust_interval_s: int = 0
    # Wall-clock of the last real activity (emitted notification). Powers the
    # "stale" badge in /list.
    last_activity: float = 0
    # Cache of market resolution state keyed by market_id so we only alert
    # once on resolution transitions.
    resolved_markets: dict = field(default_factory=dict)
    # Transient runtime counters (not persisted).
    fetch_errors: int = 0
    error_notified: bool = False
    # Rate-limit cooldown state (transient). `rate_limit_until` is a wall-clock
    # epoch second; while now < rate_limit_until, the polling loop skips this
    # wallet entirely. `rate_limit_level` counts consecutive 429s and drives
    # the exponential backoff fallback when no Retry-After header is present.
    rate_limit_until: float = 0
    rate_limit_level: int = 0
    rate_limit_notified: bool = False
    # Transient dust-summary accumulator. Holds match dicts for dust fills
    # that haven't been flushed yet (only used when the effective
    # dust_interval > 0). Not persisted — on restart the snapshot dedupe
    # logic keeps old fills out of the queue.
    pending_dust_fills: list = field(default_factory=list)
    last_dust_flush: float = 0
    # Transient 已平仓 debounce map: pos_key → epoch second of the first poll
    # where the position was missing from /v1/positions. A close card only
    # fires once the key stays missing on the *next* poll too; a reappearance
    # in between cancels the pending close silently. Not persisted — after a
    # restart a real close simply takes one extra poll to confirm.
    pending_closed: dict = field(default_factory=dict)
    # Wall-clock of the last successful persist (transient). Lets the poll
    # loop skip no-change DB writes while still checkpointing last_check
    # every WATCH_PERSIST_INTERVAL_S.
    last_saved: float = 0
    # Fetch time of the /v1/positions payload this watcher diffed last
    # (transient). The poll loop reuses one payload for several cycles; the
    # diff / snapshot refresh / 已平仓 debounce only run when it is new.
    positions_seen: float = 0
    # Highest poll-state level changed in memory but not yet written to
    # SQLite (transient; see POLL_SAVE_*). Survives a failed write so the
    # next cycle retries it.
    unsaved: int = 0


@dataclass
class DigestEntry:
    """One market+outcome aggregate inside a chat's pending digest.

    Multiple buy/sell fills, plus added/closed/resolved lifecycle events,
    on the same wallet+market+outcome collapse into a single entry so the
    summary stays compact even when a wallet hammers one market.
    """
    wallet_addr: str
    wallet_note: str = ""
    market_id: str = ""
    outcome_index: int | None = None
    title: str = ""
    outcome: str = ""
    slug: str | None = None
    # Aggregated fills over the window.
    net_shares: float = 0.0  # buy +, sell -
    gross_volume_usd: float = 0.0  # sum of |usd value| across all fills
    fill_count: int = 0
    first_ts: float = 0.0
    last_ts: float = 0.0
    # Lifecycle flags during the window.
    opened: bool = False
    closed: bool = False
    resolved: bool = False
    resolved_winner: int | None = None
    held_idx: int | None = None
    # Most recent snapshot of the live position (latest poll seen).
    latest_shares: float | None = None
    latest_value_usd: float | None = None


@dataclass
class DigestState:
    """Per-chat digest config + buffered entries.

    ``interval_s`` of 0 disables the digest. ``last_sent_ts`` anchors when
    the next digest is due (set on enable and after each flush). ``entries``
    is in-memory only — on restart we lose the in-flight window, which is
    fine because the live notifications already covered the same events.
    """
    interval_s: int = 0
    last_sent_ts: float = 0.0
    entries: dict[str, DigestEntry] = field(default_factory=dict)


watched: dict[int, dict[str, WatchedWallet]] = {}
# Market cache: str(market_id) -> (fetched_at_epoch_s, payload, terminal,
# ttl_jitter). Unresolved markets expire after MARKET_CACHE_TTL_S so
# resolution transitions and price updates are actually observed by the poll
# loop; resolved markets (terminal) stay cached until evicted by the size
# cap. ttl_jitter scales the TTL a little per entry so markets fetched in the
# same burst don't all expire — and get refetched — in the same cycle. Keys
# are always strings: the API hands the same id out as a number in one
# payload and as text in another (and SQLite stores alert ids as TEXT).
# Read via _market_cache_get.
market_cache: dict[str, tuple[float, dict, bool, float]] = {}
# Title / slug / outcome names never change, and resolution transitions are
# also visible in the nested ``market`` object /v1/positions returns (which
# invalidates the cache entry early — see _invalidate_resolved_markets), so
# the general TTL can be generous. Markets with an active price alert use the
# shorter MARKET_CACHE_ALERT_TTL_S so mark prices stay fresh where a user
# actually asked for them.
try:
    MARKET_CACHE_TTL_S = max(
        5.0, float(os.environ.get("MARKET_CACHE_TTL_S", "300") or 300)
    )
except ValueError:
    MARKET_CACHE_TTL_S = 300.0
try:
    MARKET_CACHE_ALERT_TTL_S = max(
        5.0,
        min(
            MARKET_CACHE_TTL_S,
            float(os.environ.get("MARKET_CACHE_ALERT_TTL_S", "60") or 60),
        ),
    )
except ValueError:
    MARKET_CACHE_ALERT_TTL_S = min(MARKET_CACHE_TTL_S, 60.0)
MARKET_CACHE_MAX = 4000
# Market ids that currently have at least one price alert; rebuilt by the
# poll supervisor (about once a second) from alerts_cache so
# _market_cache_get can pick the short TTL without scanning every alert on
# every lookup.
_alert_market_ids: set[str] = set()
chat_lang: dict[int, str] = {}
# Per-chat notification mode: "split" (default — one message per block) or
# "merged" (legacy T13 — position changes + fills + resolution joined by
# ───── into a single Telegram message).
chat_notify: dict[int, str] = {}
# Per-chat defaults for micro-fill settings. Keyed by chat_id; value has
# "min_fill_usd" (0 = inherit env MIN_FILL_USD) and "dust_interval_s"
# (0 = inherit env DUST_INTERVAL, -1 = every poll, >0 = that many seconds).
chat_defaults: dict[int, dict] = {}
# Per-chat activity-digest state. interval_s=0 (or absent) means no digest;
# otherwise the digest_loop flushes entries to Telegram every interval_s.
chat_digests: dict[int, DigestState] = {}
# In-memory bulk-selection state for the watch list. Selecting checkboxes in
# /list lives here only — never persisted. Keyed by chat_id.
bulk_selection: dict[int, set[str]] = {}
# Chats that the admin has granted the higher WHITELIST_WATCH_LIMIT cap to.
# Persisted in the chat_whitelist table; load_state populates it on startup.
whitelisted_chats: set[int] = set()
# Chats Telegram refuses to deliver to (bot blocked or removed, chat deleted
# or migrated): chat_id -> epoch seconds the pause began. Their wallets are
# skipped by the poll loop until the chat talks to the bot again — see
# _pause_chat / _resume_chat. Persisted in the chat_paused table.
paused_chats: dict[int, float] = {}
# In-memory mirror of the alerts table, keyed by chat_id and kept sorted by
# created_at. Populated by load_state and kept in sync by insert_alert /
# delete_alert so the poll loop never hits SQLite just to learn "no alerts".
alerts_cache: dict[int, list[dict]] = {}
# Rolling per-endpoint API status counts, one [minute, {label: count}] entry
# per minute with traffic, label ∈ {"ok", "429", "5xx", "timeout", "other"}.
# Powers /apistatus, /speedtest and the dashboard, which looks back up to a
# day. (This used to be a log of the last 2000 requests per endpoint — less
# than a minute of polling on a busy bot, so the "last 30 min" figures and
# any 429 older than that were silently lost.)
API_STATS_MINUTES = 24 * 60 + 1
api_stats: dict[str, deque] = {
    "positions": deque(maxlen=API_STATS_MINUTES),
    "matches": deque(maxlen=API_STATS_MINUTES),
    "markets": deque(maxlen=API_STATS_MINUTES),
    # The fill feed (see FEED_INTERVAL_S). Its requests go to the same
    # endpoint as "matches" and count against the same quota.
    "feed": deque(maxlen=API_STATS_MINUTES),
}
# (epoch_s, milliseconds) of the most recent successful requests per endpoint
# — time to the response headers.
api_latency: dict[str, deque] = {
    "positions": deque(maxlen=1500),
    "matches": deque(maxlen=1500),
    "markets": deque(maxlen=1500),
    "feed": deque(maxlen=1500),
}
# Responses per endpoint since the start, and the 429s among them (the
# dashboard draws its request rates from their growth).
api_totals: dict[str, int] = {"positions": 0, "matches": 0, "markets": 0, "feed": 0, "429": 0}
# (epoch_s, milliseconds) of the keep-warm pings to Telegram (see
# telegram_keepwarm_loop): the dashboard's Telegram round trip.
telegram_latency: deque = deque(maxlen=500)
NOTIFY_MODES = ("split", "merged")
db_lock = threading.Lock()

I18N = {
    "en": {
        "choose_lang": "🌐 Choose language:",
        "btn_watch_wallet": "➕ Watch wallet",
        "btn_watch_guide": "📖 How to find wallet address",
        "watch_reply_prompt": (
            "📝 <b>Reply with a wallet address to watch</b>\n"
            "<i>Paste a single 0x… address, or one per line for a batch "
            "(optionally <code>&lt;addr&gt; note</code>). No /watch prefix.</i>"
        ),
        "watch_reply_invalid": (
            "❌ That's not a valid wallet address.\n\n"
            "Please reply with a valid Ethereum address starting with <code>0x</code> (42 characters)."
        ),
        "pos_reply_prompt": (
            "📊 <b>Reply with a wallet address to view its positions</b>\n"
            "<i>Paste a 0x… address or the note / alias of a watched wallet. No /pos prefix.</i>"
        ),
        "unwatch_reply_prompt": (
            "🛑 <b>Reply with the wallet to stop watching</b>\n"
            "<i>Paste a 0x… address or the note / alias of a watched wallet. No /unwatch prefix.</i>"
        ),
        "orders_reply_prompt": (
            "📜 <b>Reply with a wallet address to view recent fills</b>\n"
            "<i>Paste a 0x… address or the note / alias of a watched wallet. No /orders prefix.</i>"
        ),
        "portfolio_reply_prompt": (
            "📊 <b>Reply with a wallet address for the portfolio card</b>\n"
            "<i>Paste a 0x… address or the note / alias of a watched wallet. No /portfolio prefix.</i>"
        ),
        "watch_guide_caption": (
            "📖 <b>How to find your Predict.fun wallet address</b>\n\n"
            "1. Go to Predict.fun and log in\n"
            "2. Click <b>Deposit</b> in the top right\n"
            "3. Find your <b>Predict Smart Wallet</b> address\n"
            "4. Click the <b>Copy</b> button to copy the address\n"
            "5. Use /watch <code>0xYourAddress</code> to start monitoring"
        ),
        "watch_guide_text": (
            "📖 <b>How to find your Predict.fun wallet address</b>\n\n"
            "1. Go to Predict.fun and log in\n"
            "2. Click <b>Deposit</b> in the top right\n"
            "3. Find your <b>Predict Smart Wallet</b> address\n"
            "4. Click the <b>Copy</b> button to copy the address\n"
            "5. Use /watch <code>0xYourAddress</code> to start monitoring"
        ),
        "usage_watch": "Usage: /watch 0xAddress",
        "invalid_address": "Invalid address",
        "already_watching": "Already watching <code>{addr}</code>",
        "loading_positions": "Loading positions...",
        "watching_ok": "Watching <code>{addr}</code>\nPositions: {count}\nInterval: {interval}s",
        "usage_unwatch": "Usage: /unwatch 0xAddress — or send /unwatch alone and reply with the address",
        "removed": "Removed <code>{addr}</code>",
        "not_found": "Not found",
        "no_watched_wallets": "No watched wallets",
        "watch_list": (
            "<b>Watch List</b>\n"
            "<i>💡 Tap a row button: 📊 positions · 📜 fills · ✏️ edit note · "
            "🔕/🔔 mute toggle · 🛑 unwatch.</i>\n"
        ),
        "usage_pos": "Usage: /pos 0xAddress",
        "usage_orders": "Usage: /orders 0xAddress",
        "orders_header": "<code>{addr}</code>\nRecent fills ({count})",
        "no_orders": "No recent fills",
        "stopped": "Stopped {count} watches",
        "usage_note": "Usage: /note 0xAddress your remark",
        "note_saved": "Saved note for <code>{addr}</code>: {note}",
        "note_not_found": "Address is not in watch list",
        "lang_usage": "Usage: /lang en|zh",
        "lang_set": "Language switched to English 🇺🇸",
        "fmt_no_positions": "No positions",
        "fmt_positions_header": "{count} positions | ${total:,.2f}\n\n",
        "fmt_new": "🟢 New",
        "fmt_changed": "🔄 Changed",
        "fmt_closed": "🔴 Closed",
        "fmt_more": "\n\n...and {count} more",
        "poll_header": "<b>Predict.fun</b> <code>{addr}</code>{note}\n\n",
        "closed_item": "Closed: {key}",
        "fills_header": "<b>Order Fill</b> <code>{addr}</code>{note}\n\n",
        "label_size": "Size",
        "label_value": "Value",
        "label_tx": "Tx",
        "shares_unit": "Shares",
        "side_bid": "Buy",
        "side_ask": "Sell",
        "view_tx": "View Tx",
        "label_delay": "delay",
        "label_order_hash": "OrderHash",
        "btn_view_positions": "📊 Pos",
        "btn_view_orders": "📜 Fills",
        "btn_unwatch": "🛑 Unwatch",
        "btn_mute": "🔕 Mute",
        "btn_unmute": "🔔 Unmute",
        "btn_refresh": "🔄 Refresh",
        "btn_market_link": "🌐 Market",
        "btn_bulk_enter": "☑️ Multi-select",
        "btn_bulk_exit": "↩ Exit",
        "btn_bulk_all": "Select page",
        "btn_bulk_clear": "Clear",
        "btn_bulk_unwatch": "🛑 Unwatch ({n})",
        "btn_copy_addrs": "📋 Copy addrs",
        "copy_addrs_caption": "{count} addresses (long-press to copy)",
        "bulk_unwatch_done": "Unwatched {count} wallet(s).",
        "bulk_no_selection": "No wallets selected.",
        "label_fill": "Fill",
        "label_total_pos": "Total position",
        "label_prev_shares": "Prev",
        "label_last_check": "Last check",
        "label_muted_flag": "🔕 muted",
        "label_watching_flag": "👁 watching",
        "watching_multi": "Added {added} new, skipped {skipped} already-watching / invalid.",
        "watch_limit_hit": "You can monitor at most {limit} addresses. DM {contact} to raise the limit.",
        "watch_limit_partial": (
            "⚠️ Quota reached at {limit} — added {added}, dropped {dropped}.\n"
            "You can monitor at most {limit} addresses. DM {contact} to raise the limit."
        ),
        "btn_admin_whitelist": "👑 Whitelist management",
        "btn_whale_bot": "🐋 Predict.fun whale alerts",
        "admin_only": "⛔ Admin only.",
        "dash_link": (
            "🖥 <b>Dashboard</b>\n"
            "Tap the button to sign in. The link works once, within {minutes} "
            "minutes; that browser then stays signed in for {days} days.\n"
            "<i>Keep this message to yourself. /dashboard logout signs out every "
            "browser.</i>"
        ),
        "dash_open": "🖥 Open dashboard",
        "dash_revoked": (
            "✅ Every browser is signed out of the dashboard. /dashboard sends a "
            "new sign-in link."
        ),
        "dash_off": (
            "🖥 The web dashboard is off: the bot is not listening on a port.\n\n"
            "<b>Railway</b>: in the service's Settings → Networking, tap "
            "<b>Generate Domain</b>, then redeploy. Railway sets PORT and the "
            "domain, and the bot picks both up.\n"
            "<b>Elsewhere</b>: set <code>DASHBOARD_URL</code> to the address "
            "browsers will use (such as https://bot.example.com), make port "
            "<code>DASHBOARD_PORT</code> (8080 by default) reachable there, and "
            "restart."
        ),
        "dash_failed": (
            "⚠️ The dashboard could not start on port {port}: <code>{error}</code>\n"
            "Set <code>DASHBOARD_PORT</code> to a free port (0 turns the dashboard "
            "off) and restart."
        ),
        "dash_no_url": (
            "🖥 The dashboard is running on port {port}, but the bot does not know "
            "the address browsers reach it at.\n\n"
            "<b>Railway</b>: Settings → Networking → <b>Generate Domain</b> (port "
            "{port}), then redeploy.\n"
            "<b>Elsewhere</b>: set <code>DASHBOARD_URL</code> (such as "
            "https://bot.example.com) and restart."
        ),
        "admin_wl_header": (
            "<b>👑 Whitelist ({count})</b>\n"
            "Free cap: {free} · Whitelisted cap: {wl}\n\n"
        ),
        "admin_wl_empty": "<i>No whitelisted chats yet.</i>",
        "admin_wl_usage": (
            "Usage:\n"
            "<code>/wl_add &lt;chat_id&gt;</code>\n"
            "<code>/wl_rm &lt;chat_id&gt;</code>\n"
            "<code>/wl_list</code>"
        ),
        "admin_wl_added": "✅ Whitelisted chat <code>{chat_id}</code>.",
        "admin_wl_already": "ℹ️ Chat <code>{chat_id}</code> is already whitelisted.",
        "admin_wl_removed": "🗑 Removed chat <code>{chat_id}</code> from whitelist.",
        "admin_wl_not_found": "Chat <code>{chat_id}</code> is not whitelisted.",
        "admin_wl_bad_id": "Chat id must be an integer.",
        "speedtest_running": "🧪 Measuring…",
        "speedtest_ramp_running": (
            "🧪 Quota test running, about {seconds}s. Polling is paused "
            "meanwhile; fills from these seconds are reported right after."
        ),
        "speedtest_busy": "A speed test is already running.",
        "speedtest_title": "<b>🧪 Speed test</b>",
        "speedtest_cadence": (
            "<b>📡 Polling now</b>\n"
            "{wallets} wallets · each checked for fills every {interval}s · "
            "≈{rate} API requests/s in total ({fills} of them for fills)\n"
            "Settings: minimum interval {floor}s · fills budget {budget} req/s"
        ),
        "speedtest_cadence_feed": (
            "<b>📡 Polling now</b>\n"
            "{wallets} wallets · fill feed every {feed}s: a wallet with a new "
            "fill is checked at once · besides, each wallet is checked every "
            "{interval}s · ≈{rate} API requests/s in total ({fills} for "
            "wallets' fills, {feed_rps} for the feed)\n"
            "Settings: minimum interval {floor}s · fills budget {budget} req/s"
        ),
        "speedtest_stalled": (
            "\n⚠️ This quota window is all but spent ({remaining} left, it "
            "resets in {left}s): the wallet-by-wallet checks are {now} for "
            "now (usually every {usual}s){feed}."
        ),
        "speedtest_stalled_every": "down to one every {interval}s per wallet",
        "speedtest_stalled_paused": "stopped",
        "speedtest_stalled_feed": "; the fill feed carries on",
        "speedtest_stalled_nofeed": "; new fills wait for the window to reset",
        "speedtest_quota": (
            "\nAPI quota (from its response headers): {limit} fills requests "
            "per {window}s ≈ {rps} req/s; {remaining} left in this window"
        ),
        "speedtest_quota_reset": ", which resets in {left}s",
        "speedtest_quota_shared": (
            "; about {other} req/s of it go to other requests on the same "
            "counter"
        ),
        "speedtest_quota_others_now": " ({now} req/s in this window so far)",
        "speedtest_quota_history": (
            "\nLast 30 min, {windows} windows: other requests on the same "
            "counter took {avg} req/s on average, {max} at most"
        ),
        "speedtest_quota_stalls": (
            "\n⚠️ In the last 30 min the wallet-by-wallet checks were held "
            "back for {seconds}s in all because a window was spent early{feed}."
        ),
        "speedtest_quota_fitted": (
            "\n⚠️ The budget of {budget} req/s is more than that allows: "
            "polling is spread evenly at <b>{eff} req/s</b> ({pct}% of every "
            "window is left unused as a reserve)."
        ),
        "speedtest_quota_pauses": (
            "\n⚠️ Polling sat out the rest of a quota window {count}× in the "
            "last 30 min ({seconds}s in all)."
        ),
        "speedtest_cadence_tuned": (
            "\n(set with /speedtest — the environment says {floor}s / "
            "{budget} req/s)"
        ),
        "speedtest_cadence_hold": (
            "\n⚠️ After a recent 429 nothing is polled faster than every "
            "{floor}s for another {minutes} min."
        ),
        "speedtest_recent_429": "\n⚠️ HTTP 429 in the last 30 min: {count}",
        "speedtest_rl_headers": (
            "\nAPI rate-limit headers: limit {limit}, remaining {remaining}"
        ),
        "speedtest_rtt_title": (
            "<b>⏱ Round trips</b> (recent real requests; * = measured just now)"
        ),
        "speedtest_pipe_title": (
            "<b>🔔 Where the time of the last {count} new fills went</b>"
        ),
        "speedtest_stage_chain_api": "on-chain → visible in the API",
        "speedtest_stage_api_seen": "visible → seen by the bot",
        "speedtest_stage_chain_seen": "on-chain → seen by the bot",
        "speedtest_stage_seen_queued": "seen → card ready",
        "speedtest_stage_queued_sent": "card → delivered (Telegram)",
        "speedtest_stage_total": "total: on-chain → delivered",
        "speedtest_pipe_noholdings": (
            "{count} of {total} cards went out without the holdings line "
            "(positions took longer than {wait}s)."
        ),
        "speedtest_pipe_late": (
            "⚠️ {count} of them were seen late — the wallet had not been "
            "checked for a while: {reasons}. On-chain → delivered for these: "
            "p50 {p50}, longest {max} (they are part of the total)."
        ),
        "speedtest_late_quota": "{n} while polling sat out a quota window",
        "speedtest_late_backoff": "{n} during a 429 backoff",
        "speedtest_late_own": "{n} on wallets with a longer interval of their own",
        "speedtest_late_test": "{n} during a quota test",
        "speedtest_late_other": "{n} after failed or slow requests",
        "speedtest_pipe_none": (
            "<b>🔔 Alert timing</b>\n"
            "No new fill since the bot started — the breakdown appears "
            "after the first one."
        ),
        "speedtest_ramp_title": (
            "<b>🚦 Quota test</b> (orders/matches, one second per rate)"
        ),
        "speedtest_ramp_not_run": (
            "<b>🚦 Quota test</b>: not run. It steps the request rate up to "
            "{top} req/s, one second per step (about {seconds}s, polling "
            "paused meanwhile), and shows where the API starts answering 429."
        ),
        "speedtest_ramp_known": (
            "<b>🚦 Quota test</b>: not run, and not needed — the API states "
            "its quota in the response headers and polling keeps to it. "
            "(/speedtest full still runs it: it shows what a one-second "
            "burst gets away with, not what can be kept up.)"
        ),
        "speedtest_ramp_clean": "✅ No 429 up to {rate} req/s.",
        "speedtest_ramp_hit": (
            "⚠️ 429 from {rate} req/s on; highest rate without one: {clean} "
            "req/s. The API answered normally again {recovered} later."
        ),
        "speedtest_ramp_hit_first": (
            "⚠️ 429 already at {rate} req/s, the lowest rate tried ({ok} "
            "requests got through in that second). The API answered normally "
            "again {recovered} later."
        ),
        "speedtest_ramp_stuck": (
            "⚠️ 429 from {rate} req/s on, and still throttled {seconds}s "
            "later{retry}. The quota is evidently not counted per second, so "
            "the rates above cannot be kept up — set the budget by hand "
            "(/speedtest set)."
        ),
        "speedtest_ramp_errors": (
            "⚠️ Too many failed requests at {rate} req/s (not 429s): the API "
            "or this host's network did not keep up. That says nothing about "
            "the quota."
        ),
        "speedtest_feed_ok": (
            "<b>🛰 Fills of all wallets in one request</b>: the API serves "
            "them — {count} per request, spanning the last {span} (≈{rate} "
            "fills/s on the whole platform), the newest {age} old."
        ),
        "speedtest_feed_thin": (
            "<b>🛰 Fills of all wallets in one request</b>: the API serves "
            "them ({count} returned)."
        ),
        "speedtest_feed_watched": " {n} of them are of watched wallets.",
        "speedtest_feed_disabled": (
            " (The fill feed is off: FEED_INTERVAL_S=0. With 0.5 a new fill "
            "would have its wallet checked within half a second, however "
            "many wallets are watched.)"
        ),
        "speedtest_feed_no": (
            "<b>🛰 Fills of all wallets in one request</b>: the API does not "
            "serve them ({status}) — fills can only be asked for wallet by "
            "wallet."
        ),
        "speedtest_feed_live": (
            "<b>🛰 Fill feed</b>: on — every {interval}s the latest {count} "
            "fills of the whole platform (the last {span}, ≈{rate} fills/s), "
            "round trip p50 {rtt}. Wallets checked at once on its word in "
            "the last 30 min: {triggers}, plus {rechecks} second looks "
            "(the wallet's own listing was a moment behind)."
        ),
        "speedtest_feed_live_thin": (
            "<b>🛰 Fill feed</b>: on — every {interval}s, round trip p50 "
            "{rtt}. Wallets checked at once on its word in the last 30 min: "
            "{triggers}, plus {rechecks} second looks."
        ),
        "speedtest_feed_starting": "<b>🛰 Fill feed</b>: starting.",
        "speedtest_feed_quota": (
            "<b>🛰 Fill feed</b>: sitting out the rest of a spent quota window."
        ),
        "speedtest_feed_refused": (
            "<b>🛰 Fill feed</b>: the API refused it (HTTP {status}); asked "
            "again in {minutes} min. Until then alerts come from the "
            "wallet-by-wallet checks only."
        ),
        "speedtest_feed_error": (
            "<b>🛰 Fill feed</b>: no usable answer for {seconds}s; alerts "
            "come from the wallet-by-wallet checks only until it is back."
        ),
        "speedtest_pipe_via": (
            "{feed} of them were spotted by the fill feed first, {sweep} by "
            "the regular checks."
        ),
        "speedtest_rec_title": "<b>✅ Recommendation</b>",
        "speedtest_rec_no_data": "Not enough measurements yet.",
        "speedtest_rec_change": (
            "Minimum interval <b>{floor}s</b>, fills budget <b>{budget} "
            "req/s</b> → each wallet checked every <b>{interval}s</b> (now "
            "{now}s), ≈{rate} fills requests/s; average wait for the next "
            "check {wait_now}s → {wait_new}s."
        ),
        "speedtest_rec_keep": (
            "The current settings fit what was measured: each wallet is "
            "checked every {interval}s (average wait {wait}s)."
        ),
        "speedtest_rec_keep_feed": (
            "The current settings fit what was measured: the fill feed has a "
            "wallet with a new fill checked within {feed}s (average wait "
            "about {wait}s); the regular checks, every {interval}s per "
            "wallet, catch what it misses."
        ),
        "speedtest_rec_feed_bound": (
            "• The regular checks' interval is set by the API's quota "
            "({wallets} wallets ÷ {rate} req/s), but alerts no longer wait "
            "for it — only a fill the feed misses does."
        ),
        "speedtest_rec_basis_floor": (
            "• Minimum interval: about twice the fills round trip ({rtt}); "
            "checking more often than that gains little."
        ),
        "speedtest_rec_basis_budget": (
            "• Budget: half of the {clean} req/s the quota test proved; the "
            "rest is for positions, markets, commands and headroom."
        ),
        "speedtest_rec_budget_bound": (
            "• The interval is set by the budget ({wallets} wallets ÷ "
            "{budget} req/s), not by the minimum interval."
        ),
        "speedtest_rec_budget_more": (
            " A higher budget needs a quota test that proves a higher rate: "
            "/speedtest full &lt;max req/s&gt;."
        ),
        "speedtest_rec_budget_room": (
            " The API's quota has room for more (about {cap} req/s): "
            "/speedtest set {floor} {budget} uses it."
        ),
        "speedtest_rec_quota_bound": (
            "• The interval is set by the API's quota ({wallets} wallets ÷ "
            "{rate} req/s): {limit} fills requests per {window}s, {pct}% of "
            "them kept in reserve. Only a higher quota from Predict, or "
            "fewer wallets, makes it shorter — a higher budget does not."
        ),
        "speedtest_hint_quota_pauses": (
            "• Polling keeps using up the API's quota and then sits out the "
            "rest of the window, which delays alerts by that long. The "
            "budget is more than the API allows: lower it step by step with "
            "<code>/speedtest set {floor} &lt;budget&gt;</code> until this "
            "stops."
        ),
        "speedtest_hint_429": (
            "• There were 429s during normal polling: run the quota test to "
            "see what the API really allows."
        ),
        "speedtest_hint_lag": (
            "• on-chain → visible in the API ({lag}) is the API's own "
            "indexing delay: the largest part, and nothing on the bot's "
            "side shortens it."
        ),
        "speedtest_hint_positions": (
            "• Cards wait {wait} for the positions after a fill (at most "
            "{limit}s). A lower FILL_POSITIONS_WAIT_S sends them sooner, "
            "more often without the holdings line."
        ),
        "speedtest_hint_positions_queue": (
            "• {waiting} of {wallets} wallets are waiting in line for their "
            "regular positions refresh: more are due than "
            "POSITIONS_BUDGET_RPS={budget}/s covers. Fill alerts are not "
            "affected; holdings, price alerts and resolution checks are "
            "later. A higher budget (after a quota test) or a longer "
            "POSITIONS_POLL_INTERVAL_S evens it out."
        ),
        "speedtest_hint_api_far": (
            "• An API round trip takes {ms} ms: this host is far from the "
            "API. A server closer to it gains more than any setting."
        ),
        "speedtest_hint_tg_far": (
            "• A Telegram round trip takes {ms} ms. The Bot API is served "
            "from Europe (Amsterdam); a host closer to it delivers sooner — "
            "if it is not that much further from the Predict API, which an "
            "alert needs two or three round trips to."
        ),
        "speedtest_hint_concurrency": (
            "• POLL_CONCURRENCY={value} carries only about {rate} fills "
            "requests/s at this round trip — raise it."
        ),
        "speedtest_note": (
            "<i>/speedtest full [max req/s] — with the quota test · "
            "/speedtest set &lt;seconds&gt; [budget] · /speedtest reset</i>"
        ),
        "speedtest_applied": (
            "✅ Applied: minimum interval {floor}s, fills budget {budget} "
            "req/s. In effect within a second, kept across restarts."
        ),
        "speedtest_applied_quota": (
            " The API's quota only has room for about {eff} req/s, though: "
            "that is what polling uses."
        ),
        "speedtest_reset_done": (
            "↩️ Back to the environment's settings: minimum interval "
            "{floor}s, fills budget {budget} req/s."
        ),
        "speedtest_usage": (
            "Usage:\n"
            "/speedtest — report\n"
            "/speedtest full [max req/s] — with the quota test\n"
            "/speedtest set <seconds 0.2-60> [budget 1-2000 req/s]\n"
            "/speedtest reset — back to the environment's settings"
        ),
        "btn_speedtest_ramp": "🚦 Run the quota test",
        "btn_speedtest_apply": "✅ Apply {floor}s / {budget} req/s",
        "btn_speedtest_reset": "↩️ Reset to the environment's settings",
        "btn_wl_add": "➕ Add chat",
        "btn_wl_back": "⬅ Back",
        "wl_add_prompt": (
            "Reply with the chat id to whitelist (one integer)."
        ),
        "usage_mute": "Usage: /mute addr|alias",
        "usage_unmute": "Usage: /unmute addr|alias",
        "muted_ok": "🔕 Muted <code>{addr}</code>",
        "unmuted_ok": "🔔 Unmuted <code>{addr}</code>",
        "settings_title": "<b>Settings</b>",
        "settings_lang": "🌐 Language: {lang}",
        "settings_interval": "⏱ Poll interval: {interval}s (global)",
        "settings_watches": "👁 Watches: {count} ({muted} muted)",
        "settings_notify": "🔔 Notify mode: {mode}",
        "notify_split": "split (one block per message)",
        "notify_merged": "merged (all blocks in one message with ─────)",
        "btn_notify_split": "🔔 Split messages",
        "btn_notify_merged": "🧩 Merge into one",
        "notify_switched": "Notification mode set to: {mode}",
        "export_caption": "Your watch list ({count} wallets)",
        "fetch_error_alert": "⚠️ Failed to reach Predict.fun API {count}× for <code>{addr}</code>. Will keep retrying silently.",
        "fetch_error_msg": "⚠️ Predict.fun API is unavailable right now. Try again in a moment.",
        "loading_retry": "⏳ Predict.fun is slow to respond, retrying ({n}/{total})…",
        "watch_fetch_failed": "⚠️ Still couldn't reach the Predict.fun API after {n} attempts, so <code>{addr}</code> was not added.\nTap the button below to retry — no need to paste the address again.",
        "watch_fetch_failed_multi": "⚠️ Added {added}, skipped {skipped}. {failed} address(es) could not be fetched after {n} attempts.\nTap the button below to retry just those.",
        "watch_rate_limited": "🚦 Predict.fun is rate-limiting requests, so <code>{addr}</code> was not added.\nWait about {wait}s, then tap the button below to retry.",
        "watch_in_progress": "⏳ <code>{addr}</code> is already being added — hang on, no need to resend it.",
        "btn_retry_watch": "🔄 Retry",
        "rate_limited_alert": "🚦 Predict.fun rate-limited <code>{addr}</code>. Pausing {backoff}s; will auto-resume.",
        "rate_limit_recovered": "✅ Rate limit cleared for <code>{addr}</code>.",
        "relt_never": "never",
        "relt_just_now": "just now",
        "relt_seconds": "{n}s ago",
        "relt_minutes": "{n}m ago",
        "relt_hours": "{n}h ago",
        "relt_days": "{n}d ago",
        "list_page_indicator": "{page}/{total}",
        "fills_merged_suffix": " ({count} fills)",
        "close_fallback": "(market {key})",
        "start": (
            "<b>Predict.fun Monitor Bot</b>\n\n"
            "/help - feature guide\n"
            "/watch <code>0xAddr ...</code> - monitor one or more wallets\n"
            "/unwatch <code>addr|alias</code> - stop watching\n"
            "/list - watched list\n"
            "/pos <code>addr|alias</code> - view positions\n"
            "/orders <code>addr|alias</code> - recent fills\n"
            "/settings - preferences\n"
            "/digest <code>minutes</code> - periodic deduped activity digest\n"
            "/stop - stop all"
        ),
        # --- PnL, sorting, portfolio ---
        "label_pnl": "P&L",
        "label_total_pnl": "Total P&L",
        "label_sorted_by": "sorted by",
        "label_largest_pos": "Largest",
        "sort_value": "value",
        "sort_size": "size",
        "sort_alpha": "alpha",
        "btn_sort": "↕ Sort: {label}",
        "btn_portfolio": "📊 Portfolio card",
        "btn_hide_portfolio": "⬅ Hide card",
        "portfolio_title": "<b>Portfolio · {addr}</b>",
        "portfolio_capital": "💰 Deployed: <b>${amount:,.2f}</b>",
        "portfolio_positions": "📦 Positions: <b>{count}</b>",
        "portfolio_pnl": "📈 Unrealized P&L: {arrow} <b>{sign}${amount:,.2f}</b>",
        "portfolio_largest": "🏆 Largest: <b>{title}</b> (${amount:,.2f})",
        # --- Resolution ---
        "resolve_win": "🏆 The held outcome won",
        "resolve_lose": "💀 The held outcome lost",
        "label_resolve_outcome": "Winning outcome",
        "poll_resolve_header": "🏁 <b>Market resolved</b> <code>{addr}</code>{note}\n\n",
        # --- Threshold / interval ---
        "usage_threshold": "Usage: /threshold addr|alias pct",
        "threshold_set": "🎚 Min-change filter for <code>{addr}</code>: {pct}%",
        "usage_interval": "Usage: /interval addr|alias seconds (0 = global)",
        "interval_set": "⏱ Poll interval for <code>{addr}</code>: {sec}s",
        "interval_too_small": "Interval must be 0 (global) or ≥ 5 seconds.",
        "usage_dustinterval": (
            "Usage: /dustinterval addr|alias seconds|off  "
            "(0 = global default, off = every poll, suffix m/h allowed)"
        ),
        "dustinterval_set": (
            "💨 Dust-summary interval for <code>{addr}</code>: {sec}s "
            "(0 = global default)"
        ),
        "dustinterval_off": (
            "💨 Dust batching disabled for <code>{addr}</code> — "
            "every poll fires a summary."
        ),
        "dustinterval_too_small": (
            "Dust interval must be 0 (global default), off, or ≥ 30 seconds."
        ),
        "usage_minfill": "Usage: /minfill addr|alias [usd]  (no amount → picker)",
        "minfill_set": "💨 Dust floor for <code>{addr}</code>: ${usd:.2f}",
        "minfill_bad_amount": "Amount must be ≥ 0.",
        "minfill_bad_number": "Reply must be a non-negative number (e.g. 1.5).",
        "dust_summary": "💨 {count} dust fills folded (${usd:,.2f} total)",
        # --- Activity digest ---
        "usage_digest": "Usage: /digest &lt;minutes&gt; (1–1440) · /digest off · /digest to view",
        "digest_status_off": "📋 <b>Digest</b>: off\n\nUse <code>/digest 60</code> to get a deduped summary every hour, or any minute count between 1 and 1440.",
        "digest_status_on": (
            "📋 <b>Digest</b>: every {interval}\n"
            "Buffered events: <b>{entries}</b>\n"
            "Next flush in ~{remaining}\n\n"
            "<code>/digest off</code> to disable."
        ),
        "digest_picker_off": (
            "📋 <b>Digest</b>: off\n\n"
            "Tap a preset to start getting a per-market deduped activity "
            "summary, or ✏️ to pick a custom interval (1–1440 min)."
        ),
        "digest_picker_on": (
            "📋 <b>Digest</b>: every {interval}\n"
            "Buffered: <b>{entries}</b> · next flush in ~{remaining}\n\n"
            "Tap to change cadence, or 🚫 to turn off."
        ),
        "digest_btn_off": "🚫 Off",
        "digest_btn_custom": "✏️ Custom",
        "digest_custom_prompt": "Reply with a minute count between 1 and 1440 (e.g. <code>90</code>).",
        "digest_invalid": "Pass a minute count between 1 and 1440, or <code>off</code>.",
        "digest_set": "📋 Digest enabled: a deduped summary every {interval}.",
        "digest_off_ok": "📋 Digest disabled.",
        "digest_header": (
            "📋 <b>Activity digest · last {window}</b>\n"
            "<i>{markets} markets · {fills} fills · {wallets} wallets</i>\n\n"
        ),
        "digest_entry_addr": "<code>{addr}</code>{note}",
        "digest_entry_note": " · {note}",
        "digest_entry_flow_buy": "🟢 net buy {shares} · {fills} fills · ${gross:,.2f} flow",
        "digest_entry_flow_sell": "🔴 net sell {shares} · {fills} fills · ${gross:,.2f} flow",
        "digest_entry_flow_flat": "⚪ {fills} fills · ${gross:,.2f} flow (flat)",
        "digest_entry_holding": "📦 holding {shares} = ${value:,.2f}",
        "digest_entry_opened": "🆕 opened",
        "digest_entry_closed": "🔴 closed",
        "digest_entry_resolved": "🏁 resolved · winner #{winner}",
        "digest_entry_more": "\n\n…and {count} more markets",
        "minfill_picker_title": "💨 <b>Micro-fill settings</b> · <code>{addr}</code>",
        "minfill_picker_floor": "💰 <b>Floor:</b> ${usd:.2f}{fallback} — fills below this fold into a summary",
        "minfill_picker_interval": "⏱ <b>Summary every:</b> {interval}{fallback}",
        "minfill_picker_fallback": " <i>(global default)</i>",
        "minfill_picker_hint": "Tap a preset to change — ✏️ for custom.",
        "minfill_preset_off": "$0 off",
        "btn_minfill_custom": "✏️",
        "minfill_custom_prompt": "Reply with a USD amount (e.g. <code>1.5</code>). 0 = off.",
        "btn_dust": "💨 Micro-fills",
        "btn_dustinterval_custom": "✏️",
        "btn_dustinterval_default": "🌐 Default",
        "dustinterval_preset_every_poll": "Every poll",
        "dustinterval_custom_prompt": (
            "Reply with an interval: "
            "<code>30m</code>, <code>8h</code>, <code>3600</code> (seconds), "
            "<code>off</code> = every poll, <code>default</code> = use global."
        ),
        "dustinterval_bad_input": (
            "Unrecognized. Try e.g. <code>30m</code>, <code>8h</code>, "
            "<code>off</code>, or <code>default</code>. Minimum custom value is 30s."
        ),
        "dustinterval_set_default": (
            "💨 <code>{addr}</code> will follow the global dust-summary default."
        ),
        "dust_label_every_poll": "every poll (no batching)",
        "dust_label_hours": "every {hours}h",
        "dust_label_minutes": "every {mins}m",
        "dust_label_seconds": "every {sec}s",
        "dust_btn_hours": "{hours}h",
        "dust_btn_minutes": "{mins}m",
        "dust_btn_seconds": "{sec}s",
        "btn_chatdef_open": "💨 Micro-fill defaults",
        "chatdef_picker_title": "💨 <b>Micro-fill defaults</b> (this chat)",
        "chatdef_picker_floor": "💰 <b>Default floor:</b> ${usd:.2f}{fallback} — applies to wallets that haven't set their own",
        "chatdef_picker_interval": "⏱ <b>Default summary every:</b> {interval}{fallback}",
        "chatdef_picker_fallback": " <i>(env fallback)</i>",
        "chatdef_picker_hint": "Wallet-level /minfill still overrides.",
        "chatdef_saved": "💨 Defaults saved.",
        # --- Alerts ---
        "usage_alert": "Usage: /alert addr|alias outcome >=|<= price(0-100)",
        "alert_bad_outcome": "Outcome not found for this wallet's position.",
        "alert_bad_op": "Operator must be >= or <=.",
        "alert_bad_price": "Price must be between 0 and 100 (cents).",
        "alert_created": "🔔 Alert #{id} set: {outcome} {op} {threshold:.2f}c",
        "alerts_empty": "No alerts.",
        "alerts_header": "<b>Alerts ({count})</b>\n\n",
        "alerts_line": "#{id} · {outcome} {op} {threshold:.2f}c · {title}",
        "usage_unalert": "Usage: /unalert id",
        "unalert_not_found": "Alert not found.",
        "unalert_ok": "🗑 Removed alert #{id}.",
        "alert_fired": "🔔 <b>Price alert</b> <code>{addr}</code>\n\n{title}\n{outcome} {op} {threshold:.2f}c · now <b>{price:.2f}c</b>",
        # --- Import / export ---
        "import_no_file": "Reply to a JSON document with /import to bulk-add wallets.",
        "import_done": "Imported {added} new · {skipped} skipped (dup/invalid).",
        "import_parse_error": "Could not parse the JSON file.",
        "import_too_big": "File too large (max 256 KB).",
        # --- Duplicate-watch handling ---
        "btn_overwrite_note": "✏️ Overwrite note",
        "btn_cancel": "Cancel",
        "dup_watch_prompt": "<code>{addr}</code> is already watched with note <b>{old}</b>. Overwrite with <b>{new}</b>?",
        "dup_watch_overwritten": "Note overwritten.",
        "dup_watch_cancelled": "Cancelled.",
        # --- /list stale badge & fresh badge ---
        "label_stale_flag": "💤 dormant",
        "label_fresh_flag": "🌱 just added",
        # --- Recovery ---
        "api_recovered": "✅ Predict.fun API recovered for <code>{addr}</code>.",
        # --- Note-edit flow ---
        "btn_edit_note": "✏️ Note",
        "edit_note_prompt": "Reply with the new note for <code>{addr}</code> (send empty to clear):",
        "edit_note_saved": "Note for <code>{addr}</code> → {note}",
        "watch_example": (
            "💡 <b>Format examples</b>\n"
            "<code>/watch 0x1234…abcd</code>  — single wallet\n"
            "<code>/watch 0x1234…abcd alice</code>  — with note\n"
            "<code>/watch 0xAAA 0xBBB 0xCCC</code>  — multiple"
        ),
        # --- /help browser ---
        "help_title": "📖 <b>Feature guide</b>\n\nPick a category to browse commands:",
        "help_cmd_title": "<b>{cmd}</b>\n\n",
        "btn_back": "⬅ Back",
        "btn_help": "📖 Feature guide",
        "help_cat_watch": "📡 Watch management",
        "help_cat_query": "🔎 Queries",
        "help_cat_alert": "🔔 Alerts",
        "help_cat_filter": "🎚 Filters",
        "help_cat_other": "⚙ Other",
        "help_cat_header_watch": "📡 <b>Watch management</b>\n\n",
        "help_cat_header_query": "🔎 <b>Queries</b>\n\n",
        "help_cat_header_alert": "🔔 <b>Alerts</b>\n\n",
        "help_cat_header_filter": "🎚 <b>Filters</b>\n\n",
        "help_cat_header_other": "⚙ <b>Other</b>\n\n",
        # Per-command help blurbs.
        "help_cmd_start": "<b>/start</b> — Welcome screen\n\nShows the welcome message, language picker, and the wallet-discovery guide.",
        "help_cmd_watch": (
            "<b>/watch</b> — Start monitoring one or more wallets\n\n"
            "Subscribes to position changes, new fills and market resolutions for the given wallet(s). "
            "Calling /watch without arguments opens the wallet-discovery guide.\n\n"
            "<b>Usage</b>\n"
            "• <code>/watch 0x1234…abcd</code>\n"
            "• <code>/watch 0x1234…abcd alice</code>  (with note)\n"
            "• <code>/watch 0xAAA 0xBBB 0xCCC</code>  (bulk)"
        ),
        "help_cmd_unwatch": (
            "<b>/unwatch</b> — Stop watching a wallet\n\n"
            "Accepts either the raw address or its note (alias).\n\n"
            "<b>Usage</b>\n"
            "• <code>/unwatch 0x1234…abcd</code>\n"
            "• <code>/unwatch alice</code>\n"
            "• Send <code>/unwatch</code> alone, then reply with the address / alias\n"
            "• Reply to a fill / position notification with <code>/unwatch</code>"
        ),
        "help_cmd_list": (
            "<b>/list</b> — Watched wallets\n\n"
            "One row per wallet with full address, note, position count and last-check time. "
            "Each row has inline buttons for 📊 positions, 📜 fills, ✏️ edit-note, 🔕/🔔 mute toggle and 🛑 unwatch. "
            "Paginates at 8 wallets per page."
        ),
        "help_cmd_pos": (
            "<b>/pos</b> — Positions for a wallet\n\n"
            "Shows current holdings with cost basis, mark price, unrealized P&L per position and in total. "
            "Buttons let you refresh, switch to fills, change sort order (value / size / alpha), "
            "or expand the portfolio summary card.\n\n"
            "<b>Usage</b>\n"
            "• <code>/pos 0x1234…abcd</code>\n"
            "• <code>/pos alice</code>"
        ),
        "help_cmd_portfolio": (
            "<b>/portfolio</b> — Portfolio summary card\n\n"
            "Same as /pos but opens with the portfolio card expanded (deployed capital, largest holding, total P&L). "
            "You can also reach it from the 📊 Portfolio card button inside /pos."
        ),
        "help_cmd_orders": (
            "<b>/orders</b> — Recent fills\n\n"
            "Up to 30 fills paginated 8 per page. Partial fills of the same order are merged into one line with a "
            "(N fills) suffix. Each fill shows the executed price, USD value, the wallet's total holding in that market, "
            "and a link to the on-chain transaction."
        ),
        "help_cmd_note": (
            "<b>/note</b> — Set a note / alias\n\n"
            "After setting, you can use the note instead of the full 0x address in every other command.\n\n"
            "<b>Usage</b>\n"
            "• <code>/note 0x1234…abcd alice</code>\n\n"
            "💡 Tip: in /list you can tap the ✏️ button next to a wallet to edit its note inline."
        ),
        "help_cmd_mute": (
            "<b>/mute</b> — Silence alerts for a wallet\n\n"
            "The wallet is still polled, but position/fill notifications are suppressed. Price alerts still fire.\n\n"
            "<b>Usage</b>\n• <code>/mute alice</code>\n\n"
            "💡 Tip: the 🔕 button in /list toggles mute."
        ),
        "help_cmd_unmute": (
            "<b>/unmute</b> — Resume alerts for a wallet\n\n"
            "<b>Usage</b>\n• <code>/unmute alice</code>\n\n"
            "💡 Tip: the 🔔 button in /list toggles unmute."
        ),
        "help_cmd_stop": (
            "<b>/stop</b> — Remove every watched wallet\n\n"
            "Nukes all monitoring for this chat. Price alerts for those wallets also go away."
        ),
        "help_cmd_alert": (
            "<b>/alert</b> — Set a one-shot price alert\n\n"
            "Fires a single notification when the market price of the wallet's position in that outcome crosses a "
            "threshold. The rule is automatically deleted after firing.\n\n"
            "<b>Usage</b>\n"
            "• <code>/alert alice YES &gt;= 80</code>  (in cents, 0–100)\n"
            "• <code>/alert 0xAddr NO &lt;= 25</code>"
        ),
        "help_cmd_alerts": (
            "<b>/alerts</b> — List active alerts\n\n"
            "<b>Usage</b>\n"
            "• <code>/alerts</code>  (all alerts)\n"
            "• <code>/alerts alice</code>  (alerts for one wallet)"
        ),
        "help_cmd_unalert": (
            "<b>/unalert</b> — Delete an alert by id\n\n"
            "Get the id from /alerts.\n\n"
            "<b>Usage</b>\n• <code>/unalert 42</code>"
        ),
        "help_cmd_threshold": (
            "<b>/threshold</b> — Min-change filter per wallet\n\n"
            "Suppresses position-change notifications whose share delta is smaller than the given percent. "
            "0 disables the filter (default).\n\n"
            "<b>Usage</b>\n• <code>/threshold alice 5</code>  (ignore &lt;5% rebalances)"
        ),
        "help_cmd_interval": (
            "<b>/interval</b> — Per-wallet poll interval\n\n"
            "0 (default) means use the global interval. Minimum when set is 5 seconds.\n\n"
            "<b>Usage</b>\n• <code>/interval alice 60</code>  (poll every 60s)"
        ),
        "help_cmd_dustinterval": (
            "<b>/dustinterval</b> — Batch dust-fill summaries\n\n"
            "Sub-threshold fills accumulate and flush together once the window elapses, "
            "instead of firing a 💨 summary every poll. "
            "The default is <b>8 hours</b>; 0 falls back to the global default, "
            "<code>off</code> disables batching on that wallet (fires every poll), "
            "minimum when overridden is 30 seconds. Suffix m/h allowed.\n\n"
            "<b>Usage</b>\n"
            "• <code>/dustinterval alice 8h</code>  (one summary every 8 hours)\n"
            "• <code>/dustinterval alice 5m</code>  (one summary every 5 minutes)\n"
            "• <code>/dustinterval alice off</code>  (disable batching — every poll)\n"
            "• <code>/dustinterval alice 0</code>  (use the global default)"
        ),
        "help_cmd_settings": (
            "<b>/settings</b> — Preferences card\n\n"
            "Shows current language, global poll interval, watch count and muted count. "
            "Language buttons toggle EN/中文 in place."
        ),
        "help_cmd_defaults": (
            "<b>/defaults</b> — Chat-wide micro-fill defaults\n\n"
            "Set the default dust floor and dust-summary interval that apply to every "
            "wallet in this chat that hasn't been customized via the 💨 button on its "
            "watch card. Wallet-level overrides always win."
        ),
        "help_cmd_digest": (
            "<b>/digest</b> — Periodic activity digest\n\n"
            "Collapses every fill, position change and market resolution from the last "
            "window into a single deduped summary so you don't miss anything when the "
            "live stream is too busy. Same wallet+market+outcome events fold into one "
            "row showing the net share delta, fill count, gross USD flow, current "
            "holding and any 🆕 / 🔴 / 🏁 lifecycle tag. Independent of the live "
            "notifications — both can run side by side, or you can /mute wallets and "
            "rely on the digest alone.\n\n"
            "<b>Usage</b>\n"
            "• <code>/digest 60</code> — every 60 minutes\n"
            "• <code>/digest 5</code> — every 5 minutes (range 1–1440)\n"
            "• <code>/digest off</code> — disable\n"
            "• <code>/digest</code> — show cadence, pending entries, time to next flush"
        ),
        "help_cmd_lang": (
            "<b>/lang</b> — Switch bot language\n\n"
            "<b>Usage</b>\n"
            "• <code>/lang en</code>\n"
            "• <code>/lang zh</code>\n\n"
            "💡 Tip: /start and /settings both have language buttons."
        ),
        "help_cmd_export": (
            "<b>/export</b> — Download your watch list\n\n"
            "Default emits a <code>predict_watches.json</code> file with every watched address, note and muted flag. "
            "Use /import to restore it later.\n\n"
            "Pass a format to get a paste-friendly file instead:\n"
            "• <code>/export txt</code> — one address per line\n"
            "• <code>/export csv</code> — address,note,muted,positions,last_check"
        ),
        "help_cmd_import": (
            "<b>/import</b> — Bulk-import a watch list\n\n"
            "Reply to a <code>predict_watches.json</code> file (or any JSON document with the same shape) with /import "
            "to add the wallets in bulk. Duplicates are skipped. Max size 256 KB."
        ),
    },
    "zh": {
        "choose_lang": "🌐 选择语言：",
        "btn_watch_wallet": "➕ 关注钱包",
        "btn_watch_guide": "📖 如何找到钱包地址",
        "watch_reply_prompt": (
            "📝 <b>回复这条消息，发送要关注的钱包地址</b>\n"
            "<i>一行一个 0x 地址，可在地址后面跟备注（空格、- 或 ：分隔）。"
            "不用再输入 /watch。</i>"
        ),
        "watch_reply_invalid": (
            "❌ 这不是一个有效的钱包地址。\n\n"
            "请发送以 <code>0x</code> 开头的有效以太坊地址（42 个字符）。"
        ),
        "pos_reply_prompt": (
            "📊 <b>回复这条消息，发送要查询持仓的钱包地址</b>\n"
            "<i>0x 地址或已关注钱包的备注 / 别名都行，不用再输入 /pos。</i>"
        ),
        "unwatch_reply_prompt": (
            "🛑 <b>回复这条消息，发送要取消监控的钱包地址</b>\n"
            "<i>0x 地址或已关注钱包的备注 / 别名都行，不用再输入 /unwatch。</i>"
        ),
        "orders_reply_prompt": (
            "📜 <b>回复这条消息，发送要查询最近成交的钱包地址</b>\n"
            "<i>0x 地址或已关注钱包的备注 / 别名都行，不用再输入 /orders。</i>"
        ),
        "portfolio_reply_prompt": (
            "📊 <b>回复这条消息，发送要查看资产卡片的钱包地址</b>\n"
            "<i>0x 地址或已关注钱包的备注 / 别名都行，不用再输入 /portfolio。</i>"
        ),
        "watch_guide_caption": (
            "📖 <b>如何找到你的 Predict.fun 钱包地址</b>\n\n"
            "1. 打开 Predict.fun 并登录\n"
            "2. 点击右上角的 <b>Deposit</b>（存款）\n"
            "3. 找到你的 <b>Predict Smart Wallet</b> 地址\n"
            "4. 点击 <b>Copy</b>（复制）按钮复制地址\n"
            "5. 使用 /watch <code>0x你的地址</code> 开始监控"
        ),
        "watch_guide_text": (
            "📖 <b>如何找到你的 Predict.fun 钱包地址</b>\n\n"
            "1. 打开 Predict.fun 并登录\n"
            "2. 点击右上角的 <b>Deposit</b>（存款）\n"
            "3. 找到你的 <b>Predict Smart Wallet</b> 地址\n"
            "4. 点击 <b>Copy</b>（复制）按钮复制地址\n"
            "5. 使用 /watch <code>0x你的地址</code> 开始监控"
        ),
        "usage_watch": "用法：/watch 0x地址",
        "invalid_address": "地址格式无效",
        "already_watching": "已在监控 <code>{addr}</code>",
        "loading_positions": "正在加载持仓...",
        "watching_ok": "开始监控 <code>{addr}</code>\n持仓数：{count}\n轮询间隔：{interval} 秒",
        "usage_unwatch": "用法：/unwatch 0x地址，或只发 /unwatch 再回复地址",
        "removed": "已移除 <code>{addr}</code>",
        "not_found": "未找到该地址",
        "no_watched_wallets": "当前没有监控的钱包",
        "watch_list": (
            "<b>监控列表</b>\n"
            "<i>💡 每行按钮：📊 查看持仓 · 📜 查看成交 · ✏️ 编辑备注 · "
            "🔕/🔔 静音切换 · 🛑 取消监控。</i>\n"
        ),
        "usage_pos": "用法：/pos 0x地址",
        "usage_orders": "用法：/orders 0x地址",
        "orders_header": "<code>{addr}</code>\n最近成交（{count}）",
        "no_orders": "暂无最近成交",
        "stopped": "已停止 {count} 个监控",
        "usage_note": "用法：/note 0x地址 备注",
        "note_saved": "已保存 <code>{addr}</code> 的备注：{note}",
        "note_not_found": "该地址不在监控列表中",
        "lang_usage": "用法：/lang en|zh",
        "lang_set": "语言已切换为中文 🇨🇳",
        "fmt_no_positions": "暂无持仓",
        "fmt_positions_header": "{count} 个持仓 | ${total:,.2f}\n\n",
        "fmt_new": "🟢 新开仓",
        "fmt_changed": "🔄 持仓变化",
        "fmt_closed": "🔴 已平仓",
        "fmt_more": "\n\n...还有 {count} 条变动",
        "poll_header": "<b>Predict.fun</b> <code>{addr}</code>{note}\n\n",
        "closed_item": "已平仓：{key}",
        "fills_header": "<b>订单成交</b> <code>{addr}</code>{note}\n\n",
        "label_size": "数量",
        "label_value": "价值",
        "label_tx": "哈希",
        "shares_unit": "份额",
        "side_bid": "买入",
        "side_ask": "卖出",
        "view_tx": "查看交易",
        "label_delay": "延迟",
        "label_order_hash": "订单哈希",
        "btn_view_positions": "📊 持仓",
        "btn_view_orders": "📜 成交",
        "btn_unwatch": "🛑 取消",
        "btn_mute": "🔕 静音",
        "btn_unmute": "🔔 提醒",
        "btn_refresh": "🔄 刷新",
        "btn_market_link": "🌐 查看市场",
        "btn_bulk_enter": "☑️ 多选",
        "btn_bulk_exit": "↩ 退出多选",
        "btn_bulk_all": "本页全选",
        "btn_bulk_clear": "清空",
        "btn_bulk_unwatch": "🛑 取消选中 ({n})",
        "btn_copy_addrs": "📋 复制地址",
        "copy_addrs_caption": "{count} 个地址（长按复制）",
        "bulk_unwatch_done": "已取消监控 {count} 个钱包。",
        "bulk_no_selection": "未选择任何钱包。",
        "label_fill": "本次成交",
        "label_total_pos": "总持仓",
        "label_prev_shares": "原持仓",
        "label_last_check": "最后检查",
        "label_muted_flag": "🔕 已静音",
        "label_watching_flag": "👁 监控中",
        "watching_multi": "新增 {added} 个监控，跳过 {skipped} 个（已存在或格式错误）。",
        "watch_limit_hit": "当前最多可监控 {limit} 个地址，需要提升联系 {contact}",
        "watch_limit_partial": (
            "⚠️ 已达上限 {limit}：本次新增 {added} 个，跳过 {dropped} 个。\n"
            "当前最多可监控 {limit} 个地址，需要提升联系 {contact}"
        ),
        "btn_admin_whitelist": "👑 白名单管理",
        "btn_whale_bot": "🐋 Predict.fun 大额交易监控",
        "admin_only": "⛔ 仅管理员可用。",
        "dash_link": (
            "🖥 <b>管理看板</b>\n"
            "点下方按钮登录。链接只能用一次，{minutes} 分钟内有效；登录后这个浏览器 "
            "{days} 天内不用再登录。\n"
            "<i>请勿转发这条消息。发 /dashboard logout 可以让所有浏览器退出登录。</i>"
        ),
        "dash_open": "🖥 打开看板",
        "dash_revoked": "✅ 所有浏览器都已退出看板。发 /dashboard 获取新的登录链接。",
        "dash_off": (
            "🖥 网页看板没有开启：机器人没有监听端口。\n\n"
            "<b>Railway</b>：在服务的 Settings → Networking 里点 <b>Generate "
            "Domain</b>，然后重新部署。Railway 会提供 PORT 和域名，机器人会自动用上。\n"
            "<b>其他平台</b>：把 <code>DASHBOARD_URL</code> 设为浏览器访问的地址"
            "（例如 https://bot.example.com），让端口 <code>DASHBOARD_PORT</code>"
            "（默认 8080）能从外面访问，然后重启。"
        ),
        "dash_failed": (
            "⚠️ 看板无法在端口 {port} 上启动：<code>{error}</code>\n"
            "把 <code>DASHBOARD_PORT</code> 设为一个空闲端口（设为 0 可关闭看板），"
            "然后重启。"
        ),
        "dash_no_url": (
            "🖥 看板已在端口 {port} 上运行，但机器人不知道浏览器该用哪个地址访问。\n\n"
            "<b>Railway</b>：Settings → Networking → <b>Generate Domain</b>"
            "（端口填 {port}），然后重新部署。\n"
            "<b>其他平台</b>：设置 <code>DASHBOARD_URL</code>（例如 "
            "https://bot.example.com），然后重启。"
        ),
        "admin_wl_header": (
            "<b>👑 白名单（{count}）</b>\n"
            "免费上限：{free} · 白名单上限：{wl}\n\n"
        ),
        "admin_wl_empty": "<i>暂无白名单成员。</i>",
        "admin_wl_usage": (
            "用法：\n"
            "<code>/wl_add &lt;chat_id&gt;</code>\n"
            "<code>/wl_rm &lt;chat_id&gt;</code>\n"
            "<code>/wl_list</code>"
        ),
        "admin_wl_added": "✅ 已开通 <code>{chat_id}</code> 白名单。",
        "admin_wl_already": "ℹ️ <code>{chat_id}</code> 已在白名单内。",
        "admin_wl_removed": "🗑 已移除 <code>{chat_id}</code> 白名单。",
        "admin_wl_not_found": "<code>{chat_id}</code> 不在白名单中。",
        "admin_wl_bad_id": "chat id 必须是整数。",
        "speedtest_running": "🧪 测速中…",
        "speedtest_ramp_running": (
            "🧪 限额压测中，约 {seconds} 秒。期间暂停轮询，"
            "这几秒内的成交会在压测结束后立即补发。"
        ),
        "speedtest_busy": "已有测速在进行中。",
        "speedtest_title": "<b>🧪 测速报告</b>",
        "speedtest_cadence": (
            "<b>📡 当前轮询</b>\n"
            "{wallets} 个钱包 · 每个钱包每 {interval} 秒查一次成交 · "
            "全部 API 请求约 {rate} 次/秒（其中成交查询 {fills}）\n"
            "设置：最小间隔 {floor} 秒 · 成交查询预算 {budget} 次/秒"
        ),
        "speedtest_cadence_feed": (
            "<b>📡 当前轮询</b>\n"
            "{wallets} 个钱包 · 全站成交流每 {feed} 秒一次，有新成交的钱包立即查询 · "
            "另外每个钱包每 {interval} 秒例行查一次 · "
            "全部 API 请求约 {rate} 次/秒（钱包成交查询 {fills}，全站成交流 {feed_rps}）\n"
            "设置：最小间隔 {floor} 秒 · 成交查询预算 {budget} 次/秒"
        ),
        "speedtest_stalled": (
            "\n⚠️ 本窗口的成交查询额度快用完了（还剩 {remaining} 次，{left} 秒后重置）："
            "逐个钱包的查询暂时{now}（平时每 {usual} 秒一次）{feed}。"
        ),
        "speedtest_stalled_every": "放慢到每个钱包 {interval} 秒一次",
        "speedtest_stalled_paused": "停止",
        "speedtest_stalled_feed": "，全站成交流照常",
        "speedtest_stalled_nofeed": "，这段时间的新成交要等窗口重置后才能发现",
        "speedtest_quota": (
            "\nAPI 限额（来自响应头）：成交查询每 {window} 秒 {limit} 次"
            " ≈ {rps} 次/秒；本窗口还剩 {remaining} 次"
        ),
        "speedtest_quota_reset": "，{left} 秒后重置",
        "speedtest_quota_shared": "；同一计数器上的其他请求约占 {other} 次/秒",
        "speedtest_quota_others_now": "（本窗口到现在约 {now} 次/秒）",
        "speedtest_quota_history": (
            "\n最近 30 分钟共 {windows} 个窗口：同一计数器上的其他请求平均 {avg} 次/秒，"
            "最多 {max} 次/秒"
        ),
        "speedtest_quota_stalls": (
            "\n⚠️ 最近 30 分钟共有 {seconds} 秒，逐个钱包的查询因窗口额度提前用完而放慢{feed}。"
        ),
        "speedtest_quota_fitted": (
            "\n⚠️ 预算 {budget} 次/秒超出了这个限额："
            "已自动按 <b>{eff} 次/秒</b>均匀轮询（每个窗口留 {pct}% 不用，作为余量）。"
        ),
        "speedtest_quota_pauses": (
            "\n⚠️ 最近 30 分钟有 {count} 次因额度用尽而暂停轮询到窗口结束"
            "（共 {seconds} 秒）。"
        ),
        "speedtest_cadence_tuned": (
            "\n（已用 /speedtest 调整；环境变量原值 {floor} 秒 / {budget} 次/秒）"
        ),
        "speedtest_cadence_hold": (
            "\n⚠️ 近期出现过 429：未来 {minutes} 分钟内轮询不会快于每 {floor} 秒一次。"
        ),
        "speedtest_recent_429": "\n⚠️ 最近 30 分钟 HTTP 429：{count} 次",
        "speedtest_rl_headers": (
            "\nAPI 限流响应头：limit {limit}，remaining {remaining}"
        ),
        "speedtest_rtt_title": "<b>⏱ 往返耗时</b>（近期真实请求；* 为现场测量）",
        "speedtest_pipe_title": "<b>🔔 最近 {count} 笔新成交的时间花在哪</b>",
        "speedtest_stage_chain_api": "链上成交 → API 可查",
        "speedtest_stage_api_seen": "API 可查 → 机器人发现",
        "speedtest_stage_chain_seen": "链上成交 → 机器人发现",
        "speedtest_stage_seen_queued": "发现 → 卡片生成",
        "speedtest_stage_queued_sent": "卡片 → Telegram 送达",
        "speedtest_stage_total": "合计：链上成交 → 送达",
        "speedtest_pipe_noholdings": (
            "其中 {count}/{total} 张卡片没带持仓行（持仓接口超过 {wait} 秒未返回）。"
        ),
        "speedtest_pipe_late": (
            "⚠️ 其中 {count} 笔发现得晚（钱包有一阵子没被查询）：{reasons}。"
            "这些成交从链上到送达 p50 {p50}、最长 {max}，已计入“合计”。"
        ),
        "speedtest_late_quota": "额度用尽暂停期间 {n} 笔",
        "speedtest_late_backoff": "429 退避期间 {n} 笔",
        "speedtest_late_own": "钱包自定义了更长间隔 {n} 笔",
        "speedtest_late_test": "限额压测期间 {n} 笔",
        "speedtest_late_other": "请求失败或过慢之后 {n} 笔",
        "speedtest_pipe_none": (
            "<b>🔔 提醒耗时</b>\n"
            "机器人启动后还没有发现新成交，出现第一笔后这里会显示各环节耗时。"
        ),
        "speedtest_ramp_title": "<b>🚦 限额压测</b>（orders/matches，每档 1 秒）",
        "speedtest_ramp_not_run": (
            "<b>🚦 限额压测</b>：未运行。会逐档加压到 {top} 次/秒"
            "（每档 1 秒，共约 {seconds} 秒，期间暂停轮询），"
            "找出 API 从哪一档开始返回 429。"
        ),
        "speedtest_ramp_known": (
            "<b>🚦 限额压测</b>：未运行，也不需要——API 已在响应头里给出限额，"
            "轮询会自动按它来。（/speedtest full 仍可运行："
            "它测的是 1 秒内的突发，不代表能长期维持的速率。）"
        ),
        "speedtest_ramp_clean": "✅ 一直到 {rate} 次/秒都没有 429。",
        "speedtest_ramp_hit": (
            "⚠️ {rate} 次/秒开始出现 429；没有 429 的最高一档是 {clean} 次/秒。"
            "{recovered} 后 API 恢复正常。"
        ),
        "speedtest_ramp_hit_first": (
            "⚠️ 最低一档 {rate} 次/秒就出现 429（这一秒只通过了 {ok} 个请求）。"
            "{recovered} 后 API 恢复正常。"
        ),
        "speedtest_ramp_stuck": (
            "⚠️ {rate} 次/秒开始出现 429，并且 {seconds} 秒后仍在限流{retry}。"
            "说明限额不是按秒计的，上表各档速率无法长期维持——"
            "请手动设置预算（/speedtest set）。"
        ),
        "speedtest_ramp_errors": (
            "⚠️ {rate} 次/秒这一档失败请求过多（不是 429）："
            "API 或本机网络跟不上，这不能说明限额。"
        ),
        "speedtest_feed_ok": (
            "<b>🛰 一次请求取全站成交</b>：API 支持——每次 {count} 笔，"
            "覆盖最近 {span}（全站约 {rate} 笔/秒），最新一笔在 {age} 前。"
        ),
        "speedtest_feed_thin": (
            "<b>🛰 一次请求取全站成交</b>：API 支持（返回 {count} 笔）。"
        ),
        "speedtest_feed_watched": "其中 {n} 笔属于已监控的钱包。",
        "speedtest_feed_disabled": (
            "（全站成交流已关闭：FEED_INTERVAL_S=0。设为 0.5 时，新成交会在半秒内触发对应钱包的查询，"
            "不受监控钱包数量影响。）"
        ),
        "speedtest_feed_no": (
            "<b>🛰 一次请求取全站成交</b>：API 不支持（{status}）——"
            "只能按钱包逐个查询。"
        ),
        "speedtest_feed_live": (
            "<b>🛰 全站成交流</b>：运行中——每 {interval} 秒取一次全站最新 {count} 笔"
            "（覆盖最近 {span}，全站约 {rate} 笔/秒），往返 p50 {rtt}。"
            "最近 30 分钟据此立即查询钱包 {triggers} 次，另有 {rechecks} 次补查"
            "（钱包自己的成交列表慢了一点）。"
        ),
        "speedtest_feed_live_thin": (
            "<b>🛰 全站成交流</b>：运行中——每 {interval} 秒一次，往返 p50 {rtt}。"
            "最近 30 分钟据此立即查询钱包 {triggers} 次，另有 {rechecks} 次补查。"
        ),
        "speedtest_feed_starting": "<b>🛰 全站成交流</b>：启动中。",
        "speedtest_feed_quota": "<b>🛰 全站成交流</b>：本窗口额度将尽，暂停到窗口重置。",
        "speedtest_feed_refused": (
            "<b>🛰 全站成交流</b>：API 拒绝了请求（HTTP {status}），{minutes} 分钟后再试；"
            "在此之前提醒只靠逐个钱包查询。"
        ),
        "speedtest_feed_error": (
            "<b>🛰 全站成交流</b>：已有 {seconds} 秒没有可用的回复，"
            "恢复之前提醒只靠逐个钱包查询。"
        ),
        "speedtest_pipe_via": "其中 {feed} 笔先由全站成交流发现，{sweep} 笔由例行查询发现。",
        "speedtest_rec_title": "<b>✅ 建议</b>",
        "speedtest_rec_no_data": "测量数据还不够。",
        "speedtest_rec_change": (
            "最小间隔 <b>{floor} 秒</b>、成交查询预算 <b>{budget} 次/秒</b> → "
            "每个钱包每 <b>{interval} 秒</b>查一次（现在 {now} 秒），"
            "成交查询约 {rate} 次/秒；"
            "等到下一次查询的平均时间 {wait_now} 秒 → {wait_new} 秒。"
        ),
        "speedtest_rec_keep": (
            "当前设置与实测相符：每个钱包每 {interval} 秒查一次（平均等待 {wait} 秒）。"
        ),
        "speedtest_rec_keep_feed": (
            "当前设置与实测相符：全站成交流会在 {feed} 秒内触发有新成交的钱包查询"
            "（平均等待约 {wait} 秒）；例行查询每个钱包每 {interval} 秒一次，"
            "用来补上它漏掉的成交。"
        ),
        "speedtest_rec_feed_bound": (
            "• 例行查询的间隔由 API 限额决定（{wallets} 个钱包 ÷ {rate} 次/秒），"
            "但提醒已不再等它：只有全站成交流漏掉的成交才要等例行查询。"
        ),
        "speedtest_rec_basis_floor": (
            "• 最小间隔：约为成交查询往返耗时（{rtt}）的 2 倍，再快收益很小。"
        ),
        "speedtest_rec_basis_budget": (
            "• 预算：取压测验证过的 {clean} 次/秒的一半，"
            "其余留给持仓、市场、命令和余量。"
        ),
        "speedtest_rec_budget_bound": (
            "• 该间隔由预算决定（{wallets} 个钱包 ÷ {budget} 次/秒），"
            "而不是最小间隔。"
        ),
        "speedtest_rec_budget_more": (
            "要提高预算，需先用压测证明更高的速率可行："
            "/speedtest full &lt;最高次/秒&gt;。"
        ),
        "speedtest_rec_budget_room": (
            "API 限额还有余量（成交查询约可到 {cap} 次/秒）："
            "/speedtest set {floor} {budget} 即可用上。"
        ),
        "speedtest_rec_quota_bound": (
            "• 该间隔由 API 限额决定（{wallets} 个钱包 ÷ {rate} 次/秒）："
            "成交查询每 {window} 秒 {limit} 次，其中 {pct}% 留作余量。"
            "想更快只能向 Predict 申请更高的限额，或减少监控的钱包——调高预算没有用。"
        ),
        "speedtest_hint_quota_pauses": (
            "• 轮询反复把 API 额度用尽，然后暂停到窗口结束，提醒会因此晚到同样长的时间。"
            "预算高于 API 实际允许的速率：请用 "
            "<code>/speedtest set {floor} &lt;预算&gt;</code> 逐步调低，直到不再暂停。"
        ),
        "speedtest_hint_429": (
            "• 正常轮询中出现过 429：建议跑一次限额压测，确认 API 实际允许多少。"
        ),
        "speedtest_hint_lag": (
            "• “链上成交 → API 可查”（{lag}）是 API 自身的索引延迟，"
            "占大头，机器人这边无法缩短。"
        ),
        "speedtest_hint_positions": (
            "• 成交后卡片要等持仓接口 {wait}（上限 {limit} 秒）。"
            "调小 FILL_POSITIONS_WAIT_S 可以更快发出，但会更常缺少持仓行。"
        ),
        "speedtest_hint_positions_queue": (
            "• {wallets} 个钱包中有 {waiting} 个在排队等定时持仓刷新："
            "到期的刷新超过了 POSITIONS_BUDGET_RPS={budget} 次/秒。"
            "成交提醒不受影响，但持仓、价格提醒和结算检查会变慢。"
            "提高预算（先做限额压测）或调大 POSITIONS_POLL_INTERVAL_S 可缓解。"
        ),
        "speedtest_hint_api_far": (
            "• API 往返要 {ms} ms：服务器离 API 较远，"
            "换到更近的机房比调任何参数都有效。"
        ),
        "speedtest_hint_tg_far": (
            "• Telegram 往返要 {ms} ms。Bot API 服务器在欧洲（阿姆斯特丹），"
            "离它近的服务器推送更快——前提是到 Predict API 的往返不会因此慢更多"
            "（一条提醒要走 2～3 次 API 往返，只走 1 次 Telegram）。"
        ),
        "speedtest_hint_concurrency": (
            "• POLL_CONCURRENCY={value} 在当前往返耗时下大约只能支撑 "
            "{rate} 次/秒的成交查询，建议调大。"
        ),
        "speedtest_note": (
            "<i>/speedtest full [最高次/秒] 含限额压测 · "
            "/speedtest set &lt;秒&gt; [预算] 手动设置 · /speedtest reset 恢复</i>"
        ),
        "speedtest_applied": (
            "✅ 已应用：最小间隔 {floor} 秒，成交查询预算 {budget} 次/秒。"
            "1 秒内生效，重启后保留。"
        ),
        "speedtest_applied_quota": (
            "不过 API 限额只允许约 {eff} 次/秒，轮询实际按这个速率进行。"
        ),
        "speedtest_reset_done": (
            "↩️ 已恢复环境变量的设置：最小间隔 {floor} 秒，"
            "成交查询预算 {budget} 次/秒。"
        ),
        "speedtest_usage": (
            "用法：\n"
            "/speedtest — 测速报告\n"
            "/speedtest full [最高次/秒] — 含限额压测\n"
            "/speedtest set <秒 0.2-60> [预算 1-2000 次/秒] — 手动设置\n"
            "/speedtest reset — 恢复环境变量的设置"
        ),
        "btn_speedtest_ramp": "🚦 运行限额压测",
        "btn_speedtest_apply": "✅ 应用 {floor} 秒 / {budget} 次/秒",
        "btn_speedtest_reset": "↩️ 恢复环境变量的设置",
        "btn_wl_add": "➕ 添加",
        "btn_wl_back": "⬅ 返回",
        "wl_add_prompt": "回复要开通白名单的 chat id（一个整数）。",
        "usage_mute": "用法：/mute 地址或备注",
        "usage_unmute": "用法：/unmute 地址或备注",
        "muted_ok": "🔕 已静音 <code>{addr}</code>",
        "unmuted_ok": "🔔 已恢复提醒 <code>{addr}</code>",
        "settings_title": "<b>偏好设置</b>",
        "settings_lang": "🌐 语言：{lang}",
        "settings_interval": "⏱ 轮询间隔：{interval} 秒（全局）",
        "settings_watches": "👁 监控数：{count}（已静音 {muted}）",
        "settings_notify": "🔔 通知模式：{mode}",
        "notify_split": "分开发（每类事件一条消息）",
        "notify_merged": "合并发（一条消息里用 ───── 拼接）",
        "btn_notify_split": "🔔 分开发",
        "btn_notify_merged": "🧩 合并发",
        "notify_switched": "通知模式已设为：{mode}",
        "export_caption": "监控列表（{count} 个钱包）",
        "fetch_error_alert": "⚠️ 连续 {count} 次无法访问 Predict.fun API：<code>{addr}</code>。会继续静默重试。",
        "fetch_error_msg": "⚠️ Predict.fun API 暂时无响应，请稍后再试。",
        "loading_retry": "⏳ Predict.fun 响应较慢，正在自动重试（{n}/{total}）…",
        "watch_fetch_failed": "⚠️ 已自动重试 {n} 次仍无法连接 Predict.fun API，<code>{addr}</code> 暂未加入监控。\n点下方按钮即可重试，不用重新粘贴地址。",
        "watch_fetch_failed_multi": "⚠️ 已添加 {added} 个，跳过 {skipped} 个；另有 {failed} 个地址重试 {n} 次后仍拉取失败。\n点下方按钮只重试失败的地址。",
        "watch_rate_limited": "🚦 Predict.fun 正在限流，<code>{addr}</code> 暂未加入监控。\n请等约 {wait} 秒后点下方按钮重试。",
        "watch_in_progress": "⏳ <code>{addr}</code> 正在添加中，请稍候，不用重复发送。",
        "btn_retry_watch": "🔄 重试",
        "rate_limited_alert": "🚦 Predict.fun 限流：<code>{addr}</code>，暂停 {backoff} 秒后自动恢复。",
        "rate_limit_recovered": "✅ <code>{addr}</code> 限流已恢复。",
        "relt_never": "未执行",
        "relt_just_now": "刚刚",
        "relt_seconds": "{n} 秒前",
        "relt_minutes": "{n} 分钟前",
        "relt_hours": "{n} 小时前",
        "relt_days": "{n} 天前",
        "list_page_indicator": "{page}/{total}",
        "fills_merged_suffix": "（共 {count} 笔）",
        "close_fallback": "（市场 {key}）",
        "start": (
            "<b>Predict.fun 监控机器人</b>\n\n"
            "/help - 功能介绍\n"
            "/watch <code>0xAddr ...</code> - 监控钱包，可一次多个\n"
            "/unwatch <code>地址或备注</code> - 停止监控\n"
            "/list - 查看监控列表\n"
            "/pos <code>地址或备注</code> - 查看持仓\n"
            "/orders <code>地址或备注</code> - 查看最近成交\n"
            "/settings - 偏好设置\n"
            "/digest <code>分钟</code> - 摘要汇总（按市场去重，防遗漏）\n"
            "/stop - 清空全部监控"
        ),
        "label_pnl": "浮动盈亏",
        "label_total_pnl": "总浮动盈亏",
        "label_sorted_by": "排序",
        "label_largest_pos": "最大仓",
        "sort_value": "价值",
        "sort_size": "数量",
        "sort_alpha": "字母",
        "btn_sort": "↕ 排序：{label}",
        "btn_portfolio": "📊 汇总卡片",
        "btn_hide_portfolio": "⬅ 收起",
        "portfolio_title": "<b>组合 · {addr}</b>",
        "portfolio_capital": "💰 已投入：<b>${amount:,.2f}</b>",
        "portfolio_positions": "📦 持仓数：<b>{count}</b>",
        "portfolio_pnl": "📈 浮动盈亏：{arrow} <b>{sign}${amount:,.2f}</b>",
        "portfolio_largest": "🏆 最大仓：<b>{title}</b>（${amount:,.2f}）",
        "resolve_win": "🏆 持仓方向命中",
        "resolve_lose": "💀 持仓方向未命中",
        "label_resolve_outcome": "获胜结果",
        "poll_resolve_header": "🏁 <b>市场已结算</b> <code>{addr}</code>{note}\n\n",
        "usage_threshold": "用法：/threshold 地址或备注 百分比",
        "threshold_set": "🎚 <code>{addr}</code> 最小变动过滤：{pct}%",
        "usage_interval": "用法：/interval 地址或备注 秒（0 = 使用全局）",
        "interval_set": "⏱ <code>{addr}</code> 轮询间隔：{sec} 秒",
        "interval_too_small": "间隔必须为 0（使用全局）或 ≥ 5 秒。",
        "usage_dustinterval": (
            "用法：/dustinterval 地址或备注 秒|off"
            "（0 = 使用全局默认，off = 每次轮询都发，可加 m/h 后缀）"
        ),
        "dustinterval_set": (
            "💨 <code>{addr}</code> 小额汇总间隔：{sec} 秒（0 = 全局默认）"
        ),
        "dustinterval_off": (
            "💨 <code>{addr}</code> 已关闭小额节流——每次轮询都发汇总。"
        ),
        "dustinterval_too_small": "小额汇总间隔必须为 0（全局默认）、off，或 ≥ 30 秒。",
        "usage_minfill": "用法：/minfill 地址或备注 [金额]（不填金额弹选择器）",
        "minfill_set": "💨 <code>{addr}</code> 小额阈值：${usd:.2f}",
        "minfill_bad_amount": "金额必须 ≥ 0。",
        "minfill_bad_number": "回复必须是非负数字（例如 1.5）。",
        "dust_summary": "💨 今次有 {count} 笔小额，共 ${usd:,.2f}",
        # --- 摘要汇总 ---
        "usage_digest": "用法：/digest &lt;分钟&gt;（1–1440）· /digest off 关闭 · /digest 查看当前",
        "digest_status_off": "📋 <b>摘要</b>：未开启\n\n用 <code>/digest 60</code> 让 Bot 每 1 小时汇总一次（按市场去重），分钟数 1–1440 自选。",
        "digest_status_on": (
            "📋 <b>摘要</b>：每 {interval} 一次\n"
            "本轮待发条目：<b>{entries}</b>\n"
            "下次约 {remaining} 后发送\n\n"
            "<code>/digest off</code> 关闭。"
        ),
        "digest_picker_off": (
            "📋 <b>摘要</b>：未开启\n\n"
            "点下方按钮开启「按市场去重」的活动汇总，每隔一段时间发一次。"
            "✏️ 可填 1–1440 分钟自定义。"
        ),
        "digest_picker_on": (
            "📋 <b>摘要</b>：每 {interval} 一次\n"
            "待发：<b>{entries}</b> · 下次约 {remaining} 后\n\n"
            "点按钮换间隔，🚫 关闭。"
        ),
        "digest_btn_off": "🚫 关闭",
        "digest_btn_custom": "✏️ 自定义",
        "digest_custom_prompt": "回复一个 1–1440 的分钟数（例如 <code>90</code>）。",
        "digest_invalid": "请填 1–1440 的分钟数，或 <code>off</code>。",
        "digest_set": "📋 摘要已开启：每 {interval} 汇总一次（按市场去重）。",
        "digest_off_ok": "📋 摘要已关闭。",
        "digest_header": (
            "📋 <b>活动摘要 · 最近 {window}</b>\n"
            "<i>{markets} 个市场 · {fills} 笔成交 · {wallets} 个钱包</i>\n\n"
        ),
        "digest_entry_addr": "<code>{addr}</code>{note}",
        "digest_entry_note": " · {note}",
        "digest_entry_flow_buy": "🟢 净买入 {shares} 份 · {fills} 笔 · ${gross:,.2f} 流水",
        "digest_entry_flow_sell": "🔴 净卖出 {shares} 份 · {fills} 笔 · ${gross:,.2f} 流水",
        "digest_entry_flow_flat": "⚪ {fills} 笔 · ${gross:,.2f} 流水（净额为零）",
        "digest_entry_holding": "📦 当前持仓 {shares} 份 = ${value:,.2f}",
        "digest_entry_opened": "🆕 新开仓",
        "digest_entry_closed": "🔴 已平仓",
        "digest_entry_resolved": "🏁 已结算 · 获胜结果 #{winner}",
        "digest_entry_more": "\n\n…还有 {count} 个市场",
        "minfill_picker_title": "💨 <b>小额提醒设置</b> · <code>{addr}</code>",
        "minfill_picker_floor": "💰 <b>成交额小于多少美元不单独提醒：</b>${usd:.2f}{fallback}",
        "minfill_picker_interval": "⏱ <b>这些小额多久合并提醒一次：</b>{interval}{fallback}",
        "minfill_picker_fallback": "<i>（跟随默认）</i>",
        "minfill_picker_hint": (
            "例：金额 $1、间隔 8 小时 = 小于 $1 的成交不立刻提醒，"
            "攒够 8 小时合并成一条「💨 今次有 N 笔小额，共 $X」。\n"
            "点按钮改，✏️ 自定义。"
        ),
        "minfill_preset_off": "🌐 默认",
        "btn_minfill_custom": "✏️",
        "minfill_custom_prompt": "回复一个美元数（例如 <code>1.5</code>）。填 0 = 跟随默认。",
        "btn_dust": "💨 小额提醒",
        "btn_dustinterval_custom": "✏️",
        "btn_dustinterval_default": "🌐 默认",
        "dustinterval_preset_every_poll": "每笔都发",
        "dustinterval_custom_prompt": (
            "回复一个间隔："
            "<code>30m</code>、<code>8h</code>、<code>3600</code>（秒）、"
            "<code>off</code>（每次都发）、<code>default</code>（回到全局默认）。"
        ),
        "dustinterval_bad_input": (
            "看不懂。试试 <code>30m</code>、<code>8h</code>、"
            "<code>off</code> 或 <code>default</code>，自定义数值最少 30 秒。"
        ),
        "dustinterval_set_default": (
            "💨 <code>{addr}</code> 已改回跟随全局小额汇总默认。"
        ),
        "dust_label_every_poll": "不合并，每笔都发",
        "dust_label_hours": "每 {hours} 小时一次",
        "dust_label_minutes": "每 {mins} 分钟一次",
        "dust_label_seconds": "每 {sec} 秒一次",
        "dust_btn_hours": "{hours} 小时",
        "dust_btn_minutes": "{mins} 分钟",
        "dust_btn_seconds": "{sec} 秒",
        "btn_chatdef_open": "💨 小额提醒默认",
        "chatdef_picker_title": "💨 <b>小额提醒 · 本聊天默认</b>",
        "chatdef_picker_floor": "💰 <b>成交额小于多少美元不单独提醒：</b>${usd:.2f}{fallback}",
        "chatdef_picker_interval": "⏱ <b>这些小额多久合并提醒一次：</b>{interval}{fallback}",
        "chatdef_picker_fallback": "<i>（当前使用系统内置值）</i>",
        "chatdef_picker_hint": (
            "例：金额 $1、间隔 8 小时 = 小于 $1 的成交不立刻提醒，"
            "攒够 8 小时合并成一条「💨 今次有 N 笔小额，共 $X」。\n\n"
            "这是本聊天所有钱包的默认；单钱包在 /list 的 💨 按钮里"
            "自己调过的会优先。点按钮改，✏️ 自定义。"
        ),
        "chatdef_saved": "💨 默认已保存。",
        "usage_alert": "用法：/alert 地址或备注 结果名 >=|<= 价格(0-100)",
        "alert_bad_outcome": "该钱包当前持仓中未找到该结果。",
        "alert_bad_op": "运算符只能是 >= 或 <=。",
        "alert_bad_price": "价格必须是 0~100（cents）。",
        "alert_created": "🔔 已创建警报 #{id}：{outcome} {op} {threshold:.2f}c",
        "alerts_empty": "暂无警报。",
        "alerts_header": "<b>警报（{count}）</b>\n\n",
        "alerts_line": "#{id} · {outcome} {op} {threshold:.2f}c · {title}",
        "usage_unalert": "用法：/unalert id",
        "unalert_not_found": "未找到该警报。",
        "unalert_ok": "🗑 已删除警报 #{id}。",
        "alert_fired": "🔔 <b>价格警报</b> <code>{addr}</code>\n\n{title}\n{outcome} {op} {threshold:.2f}c · 当前 <b>{price:.2f}c</b>",
        "import_no_file": "请回复一个 JSON 文件并附带 /import 来批量导入钱包。",
        "import_done": "导入完成：新增 {added} · 跳过 {skipped}（重复或无效）。",
        "import_parse_error": "JSON 文件解析失败。",
        "import_too_big": "文件过大（最大 256 KB）。",
        "btn_overwrite_note": "✏️ 覆盖备注",
        "btn_cancel": "取消",
        "dup_watch_prompt": "<code>{addr}</code> 已在监控，当前备注 <b>{old}</b>。要覆盖为 <b>{new}</b> 吗？",
        "dup_watch_overwritten": "备注已覆盖。",
        "dup_watch_cancelled": "已取消。",
        "label_stale_flag": "💤 休眠",
        "label_fresh_flag": "🌱 刚添加",
        "api_recovered": "✅ <code>{addr}</code> 的 Predict.fun API 已恢复。",
        "btn_edit_note": "✏️ 备注",
        "edit_note_prompt": "回复此消息以设置 <code>{addr}</code> 的新备注（发空即清除）：",
        "edit_note_saved": "<code>{addr}</code> 备注已更新为：{note}",
        "watch_example": (
            "💡 <b>格式示例</b>\n"
            "<code>/watch 0x1234…abcd</code>  — 单个钱包\n"
            "<code>/watch 0x1234…abcd 张三</code>  — 带备注\n"
            "<code>/watch 0xAAA 0xBBB 0xCCC</code>  — 批量"
        ),
        # --- /help 浏览器 ---
        "help_title": "📖 <b>功能介绍</b>\n\n请选择分类，查看命令详情：",
        "help_cmd_title": "<b>{cmd}</b>\n\n",
        "btn_back": "⬅ 返回",
        "btn_help": "📖 功能介绍",
        "help_cat_watch": "📡 监控管理",
        "help_cat_query": "🔎 查询",
        "help_cat_alert": "🔔 警报",
        "help_cat_filter": "🎚 过滤",
        "help_cat_other": "⚙ 其他",
        "help_cat_header_watch": "📡 <b>监控管理</b>\n\n",
        "help_cat_header_query": "🔎 <b>查询</b>\n\n",
        "help_cat_header_alert": "🔔 <b>警报</b>\n\n",
        "help_cat_header_filter": "🎚 <b>过滤</b>\n\n",
        "help_cat_header_other": "⚙ <b>其他</b>\n\n",
        "help_cmd_start": "<b>/start</b> — 欢迎页\n\n显示欢迎信息、语言切换，以及「如何找到钱包地址」图文指南。",
        "help_cmd_watch": (
            "<b>/watch</b> — 开始监控钱包\n\n"
            "对给定地址订阅持仓变化、新成交和市场结算通知。不带参数调用会直接弹出「如何找到钱包地址」指南。\n\n"
            "<b>用法</b>\n"
            "• <code>/watch 0x1234…abcd</code>\n"
            "• <code>/watch 0x1234…abcd 张三</code>（带备注）\n"
            "• <code>/watch 0xAAA 0xBBB 0xCCC</code>（批量）"
        ),
        "help_cmd_unwatch": (
            "<b>/unwatch</b> — 取消监控某个钱包\n\n"
            "地址或备注都可以。\n\n"
            "<b>用法</b>\n"
            "• <code>/unwatch 0x1234…abcd</code>\n"
            "• <code>/unwatch 张三</code>\n"
            "• 只发 <code>/unwatch</code>，再回复地址或备注（和 /watch 一样）\n"
            "• 直接回复某条订单成交/持仓消息，发送 <code>/unwatch</code>"
        ),
        "help_cmd_list": (
            "<b>/list</b> — 查看所有被监控的钱包\n\n"
            "每行显示完整地址、备注、持仓数和最后检查时间。每行配 📊 持仓 / 📜 成交 / ✏️ 编辑备注 / 🔕🔔 静音切换 / 🛑 取消监控 按钮，超过 8 个自动分页。"
        ),
        "help_cmd_pos": (
            "<b>/pos</b> — 查询钱包当前持仓\n\n"
            "显示每个仓位的成本、现价、浮动盈亏，以及总盈亏。按钮支持 🔄 刷新 / 📜 查看成交 / ↕ 切换排序（价值/数量/字母）/ 📊 汇总卡片。\n\n"
            "<b>用法</b>\n"
            "• <code>/pos 0x1234…abcd</code>\n"
            "• <code>/pos 张三</code>"
        ),
        "help_cmd_portfolio": (
            "<b>/portfolio</b> — 持仓汇总卡片\n\n"
            "和 /pos 功能一样，但默认展开「汇总卡片」：已投入、最大仓、总浮动盈亏。也可以从 /pos 的「📊 汇总卡片」按钮进入。"
        ),
        "help_cmd_orders": (
            "<b>/orders</b> — 最近成交\n\n"
            "最多 30 条，每页 8 条翻页。相同订单的分段成交合并成一条（带「共 N 笔」后缀）。每条显示成交价格、USD 价值、钱包在该市场的总持仓以及链上交易哈希。"
        ),
        "help_cmd_note": (
            "<b>/note</b> — 设置地址备注/别名\n\n"
            "设置后，所有命令里都可以用备注代替地址输入。\n\n"
            "<b>用法</b>\n• <code>/note 0x1234…abcd 张三</code>\n\n"
            "💡 提示：在 /list 里点 ✏️ 按钮可以直接就地修改备注。"
        ),
        "help_cmd_mute": (
            "<b>/mute</b> — 暂停某钱包的提醒\n\n"
            "轮询继续，但持仓/成交的通知会被压掉。价格警报仍然生效。\n\n"
            "<b>用法</b>\n• <code>/mute 张三</code>\n\n"
            "💡 提示：/list 里 🔕 按钮可以一键切换。"
        ),
        "help_cmd_unmute": (
            "<b>/unmute</b> — 恢复提醒\n\n"
            "<b>用法</b>\n• <code>/unmute 张三</code>\n\n"
            "💡 提示：/list 里 🔔 按钮可以一键切换。"
        ),
        "help_cmd_stop": (
            "<b>/stop</b> — 清空当前会话的全部监控\n\n"
            "会一并删掉这些钱包的价格警报。请谨慎使用。"
        ),
        "help_cmd_alert": (
            "<b>/alert</b> — 单次价格警报\n\n"
            "当指定钱包在指定结果上的市场价跨越阈值时推送一次通知，然后自动删除。\n\n"
            "<b>用法</b>\n"
            "• <code>/alert 张三 YES &gt;= 80</code>（cents，0–100）\n"
            "• <code>/alert 0x地址 NO &lt;= 25</code>"
        ),
        "help_cmd_alerts": (
            "<b>/alerts</b> — 查看已设置的警报\n\n"
            "<b>用法</b>\n"
            "• <code>/alerts</code>（全部）\n"
            "• <code>/alerts 张三</code>（单个钱包）"
        ),
        "help_cmd_unalert": (
            "<b>/unalert</b> — 按 id 删除警报\n\n"
            "id 可以从 /alerts 的输出里找到。\n\n"
            "<b>用法</b>\n• <code>/unalert 42</code>"
        ),
        "help_cmd_threshold": (
            "<b>/threshold</b> — 单钱包最小变动过滤\n\n"
            "份额变动小于设定百分比的通知会被丢掉。0 = 关闭过滤（默认）。\n\n"
            "<b>用法</b>\n• <code>/threshold 张三 5</code>（&lt; 5% 的调仓不提醒）"
        ),
        "help_cmd_interval": (
            "<b>/interval</b> — 单钱包独立轮询间隔\n\n"
            "0（默认）使用全局间隔。设置时最小 5 秒。\n\n"
            "<b>用法</b>\n• <code>/interval 张三 60</code>（60 秒一次）"
        ),
        "help_cmd_dustinterval": (
            "<b>/dustinterval</b> — 小额汇总节流\n\n"
            "低于阈值的小额成交会累积在内存里，到达间隔后才合并成一条 💨 汇总提醒，"
            "不再每次轮询都打扰。默认 <b>8 小时</b>；填 0 = 使用全局默认；"
            "填 <code>off</code> = 该钱包彻底关掉节流（每次轮询都发）；"
            "自定义时最小 30 秒；可加 m/h 后缀。\n\n"
            "<b>用法</b>\n"
            "• <code>/dustinterval 张三 8h</code>（每 8 小时汇总一次）\n"
            "• <code>/dustinterval 张三 5m</code>（每 5 分钟汇总一次）\n"
            "• <code>/dustinterval 张三 off</code>（关闭节流，每次轮询都发）\n"
            "• <code>/dustinterval 张三 0</code>（回到全局默认）"
        ),
        "help_cmd_settings": (
            "<b>/settings</b> — 偏好面板\n\n"
            "显示当前语言、全局轮询间隔、监控数和静音数，下面有语言切换按钮。"
        ),
        "help_cmd_defaults": (
            "<b>/defaults</b> — 小额提醒默认\n\n"
            "<b>小于某个美元的成交不单独提醒</b>，而是攒起来每隔一段时间"
            "合并成一条「💨 今次有 N 笔小额，共 $X」，免得刷屏。\n\n"
            "这里设两个数字：\n"
            "• <b>多小算小额</b>（例：$1 = 交易额 &lt; $1 的成交不单独提醒）\n"
            "• <b>多久合并一次</b>（例：8 小时 = 攒 8 小时发一条汇总）\n\n"
            "设好后，本聊天所有没单独调过的钱包都跟这个默认。"
            "想给某个钱包单独调，去 /list 点它的 💨 按钮。"
        ),
        "help_cmd_digest": (
            "<b>/digest</b> — 摘要汇总（防遗漏）\n\n"
            "把一段时间内的成交、持仓变化、市场结算 <b>按市场去重</b> 合并成一条总结。"
            "同一钱包在同一市场+同一结果上反复操作只占 <b>一行</b>，显示净持仓变动、"
            "笔数、流水总额、当前持仓，以及 🆕 新开仓 / 🔴 已平仓 / 🏁 已结算 标签。\n\n"
            "和实时通知 <b>并行</b>，不会替代。想清静的话可以 /mute 某些钱包只看摘要。\n\n"
            "<b>用法</b>\n"
            "• <code>/digest 60</code> — 每 60 分钟发一次\n"
            "• <code>/digest 5</code> — 每 5 分钟（可填 1–1440）\n"
            "• <code>/digest off</code> — 关闭\n"
            "• <code>/digest</code> — 查看当前间隔、已缓冲条数、距下次还多久"
        ),
        "help_cmd_lang": (
            "<b>/lang</b> — 切换机器人语言\n\n"
            "<b>用法</b>\n"
            "• <code>/lang zh</code>\n"
            "• <code>/lang en</code>\n\n"
            "💡 提示：/start 和 /settings 里都有 🇺🇸/🇨🇳 按钮可以切换。"
        ),
        "help_cmd_export": (
            "<b>/export</b> — 导出监控列表\n\n"
            "默认生成 <code>predict_watches.json</code>，包含每个钱包的地址、备注、静音状态。可以用 /import 恢复。\n\n"
            "也可以指定格式得到便于复制 / 导入其他工具的文件：\n"
            "• <code>/export txt</code> — 每行一个地址\n"
            "• <code>/export csv</code> — address,note,muted,positions,last_check"
        ),
        "help_cmd_import": (
            "<b>/import</b> — 批量导入监控列表\n\n"
            "回复一个 <code>predict_watches.json</code> 文件（或相同格式的 JSON），附带 /import 即可批量添加。重复的会跳过，最大 256 KB。"
        ),
    },
}

# ==================== API ====================


# A single process-wide aiohttp session shared by all command handlers, so
# every /pos, /watch, /import, etc. reuses one connection pool + keep-alive
# sockets instead of paying a fresh TLS handshake per invocation. The poll
# loop keeps its own long-lived session (it's hot and self-contained).
_http_session: "aiohttp.ClientSession | None" = None


async def get_http_session() -> aiohttp.ClientSession:
    """Lazily create (and reuse) the shared command-side aiohttp session.

    Created inside the running event loop on first use; recreated if a prior
    instance was closed.
    """
    global _http_session
    if _http_session is None or _http_session.closed:
        _http_session = aiohttp.ClientSession()
    return _http_session


class _shared_session:
    """Drop-in for ``aiohttp.ClientSession()`` at call sites that do
    ``async with ... as session:`` — yields the shared session and, crucially,
    does NOT close it on exit so it stays alive for the next handler."""

    async def __aenter__(self) -> aiohttp.ClientSession:
        return await get_http_session()

    async def __aexit__(self, *exc) -> bool:
        return False


# One process-wide SQLite connection, created on first use and shared by
# every helper below (always under db_lock, which also serialises the poll
# loop's worker-thread writes against the handlers). Opening a connection
# per statement — the previous approach — re-parsed the schema on every
# write and, because WAL checkpoints when its last connection closes, turned
# each small write into a full checkpoint + WAL file teardown.
_db: sqlite3.Connection | None = None


@contextmanager
def db_conn():
    """Yield the shared connection; commit on success, roll back on error.

    Call as ``with db_lock, db_conn() as conn:``. After a SQLite error the
    connection is dropped so the next call starts from a fresh one instead
    of reusing a handle that may be stuck mid-transaction.
    """
    global _db
    if _db is None:
        _db = sqlite3.connect(SQLITE_PATH, check_same_thread=False)
    conn = _db
    try:
        yield conn
        conn.commit()
    except BaseException as exc:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        if isinstance(exc, sqlite3.Error):
            _db = None
            try:
                conn.close()
            except sqlite3.Error:
                pass
        raise


def db_close() -> None:
    """Close the shared connection (clean shutdown)."""
    global _db
    with db_lock:
        conn, _db = _db, None
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass


def init_db():
    db_path = Path(SQLITE_PATH)
    if db_path.parent and str(db_path.parent) not in ("", "."):
        db_path.parent.mkdir(parents=True, exist_ok=True)
    with db_lock, db_conn() as conn:
        # WAL keeps readers and the frequent poll-loop writers from blocking
        # each other. The mode is sticky per database file, so setting it
        # once at startup covers every later db_conn().
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS watches (
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                note TEXT NOT NULL DEFAULT '',
                position_snapshot TEXT NOT NULL DEFAULT '{}',
                order_match_snapshot TEXT NOT NULL DEFAULT '[]',
                last_check REAL NOT NULL DEFAULT 0,
                muted INTEGER NOT NULL DEFAULT 0,
                position_titles TEXT NOT NULL DEFAULT '{}',
                change_threshold_pct REAL NOT NULL DEFAULT 0,
                poll_interval_s INTEGER NOT NULL DEFAULT 0,
                last_activity REAL NOT NULL DEFAULT 0,
                resolved_markets TEXT NOT NULL DEFAULT '{}',
                min_fill_usd REAL NOT NULL DEFAULT 0,
                dust_interval_s INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chat_id, address)
            )
            """
        )
        # Tolerate upgrades from older schemas that pre-date these columns.
        for ddl in (
            "ALTER TABLE watches ADD COLUMN muted INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE watches ADD COLUMN position_titles TEXT NOT NULL DEFAULT '{}'",
            "ALTER TABLE watches ADD COLUMN change_threshold_pct REAL NOT NULL DEFAULT 0",
            "ALTER TABLE watches ADD COLUMN poll_interval_s INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE watches ADD COLUMN last_activity REAL NOT NULL DEFAULT 0",
            "ALTER TABLE watches ADD COLUMN resolved_markets TEXT NOT NULL DEFAULT '{}'",
            "ALTER TABLE watches ADD COLUMN min_fill_usd REAL NOT NULL DEFAULT 0",
            "ALTER TABLE watches ADD COLUMN dust_interval_s INTEGER NOT NULL DEFAULT 0",
        ):
            try:
                conn.execute(ddl)
            except sqlite3.OperationalError:
                # Column already exists — ignore.
                pass
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_lang (
                chat_id INTEGER PRIMARY KEY,
                lang TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_notify (
                chat_id INTEGER PRIMARY KEY,
                mode TEXT NOT NULL
            )
            """
        )
        # Chat-level defaults for the micro-fill picker. These sit between
        # per-wallet overrides and the global env fallbacks: wallets whose
        # own value is "inherit" (min_fill_usd==0 / dust_interval_s==0)
        # pick these up before falling back to MIN_FILL_USD / DUST_INTERVAL.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_defaults (
                chat_id INTEGER PRIMARY KEY,
                default_min_fill_usd REAL NOT NULL DEFAULT 0,
                default_dust_interval_s INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        # Periodic activity-digest config per chat. interval_s of 0 = disabled.
        # last_sent_ts anchors the next-due moment so the in-memory buffer
        # only flushes once per interval, independent of bot restarts.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_digests (
                chat_id INTEGER PRIMARY KEY,
                interval_s INTEGER NOT NULL DEFAULT 0,
                last_sent_ts REAL NOT NULL DEFAULT 0
            )
            """
        )
        # Admin-managed whitelist: chats that get the higher
        # WHITELIST_WATCH_LIMIT instead of DEFAULT_WATCH_LIMIT for /watch.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_whitelist (
                chat_id INTEGER PRIMARY KEY,
                granted_at REAL NOT NULL DEFAULT 0,
                granted_by INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_paused (
                chat_id INTEGER PRIMARY KEY,
                since REAL NOT NULL DEFAULT 0
            )
            """
        )
        # Bot-wide settings changed from Telegram (see set_poll_tuning).
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS bot_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                market_id TEXT NOT NULL,
                outcome_index INTEGER NOT NULL,
                op TEXT NOT NULL,
                threshold REAL NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS alerts_by_chat ON alerts(chat_id, address)"
        )
        # Alerts used to outlive their wallet (nothing removed them on
        # /unwatch or /stop). Such rows can never fire — alerts are evaluated
        # against a watched wallet's position — so clear out the leftovers.
        conn.execute(
            """
            DELETE FROM alerts WHERE NOT EXISTS (
                SELECT 1 FROM watches w
                WHERE w.chat_id = alerts.chat_id
                  AND lower(w.address) = lower(alerts.address)
            )
            """
        )
        conn.commit()


def _upsert_watch(conn: sqlite3.Connection, w: WatchedWallet) -> None:
    conn.execute(
        """
        INSERT INTO watches(
          chat_id, address, note, position_snapshot, order_match_snapshot,
          last_check, muted, position_titles, change_threshold_pct,
          poll_interval_s, last_activity, resolved_markets, min_fill_usd,
          dust_interval_s
        )
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(chat_id, address) DO UPDATE SET
          note=excluded.note,
          position_snapshot=excluded.position_snapshot,
          order_match_snapshot=excluded.order_match_snapshot,
          last_check=excluded.last_check,
          muted=excluded.muted,
          position_titles=excluded.position_titles,
          change_threshold_pct=excluded.change_threshold_pct,
          poll_interval_s=excluded.poll_interval_s,
          last_activity=excluded.last_activity,
          resolved_markets=excluded.resolved_markets,
          min_fill_usd=excluded.min_fill_usd,
          dust_interval_s=excluded.dust_interval_s
        """,
        (
            w.chat_id,
            w.address,
            w.note,
            json.dumps(w.position_snapshot, ensure_ascii=False),
            # Insertion order (oldest first) is meaningful — keep it.
            json.dumps(list(w.order_match_snapshot), ensure_ascii=False),
            w.last_check,
            1 if w.muted else 0,
            json.dumps(w.position_titles, ensure_ascii=False),
            float(w.change_threshold_pct or 0),
            int(w.poll_interval_s or 0),
            float(w.last_activity or 0),
            json.dumps(w.resolved_markets, ensure_ascii=False),
            float(w.min_fill_usd or 0),
            int(w.dust_interval_s or 0),
        ),
    )


def save_watch(w: WatchedWallet):
    """Write the whole wallet row (insert or update). Used by the command
    handlers; the poll loop goes through persist_poll_state instead."""
    with db_lock, db_conn() as conn:
        _upsert_watch(conn, w)
    w.last_saved = time.time()


# What the poll loop has to write back for a wallet, smallest first. The
# loop is the only writer of these columns, so it updates just them instead
# of re-serialising the entire row (titles, snapshots, settings) on every
# fill and every checkpoint.
POLL_SAVE_CHECK = 0     # periodic checkpoint: last_check only
POLL_SAVE_ACTIVITY = 1  # a fill / notification: + match history, last_activity
POLL_SAVE_FULL = 2      # holdings or resolutions changed: + the JSON snapshots
_POLL_SAVE_SQL = {
    POLL_SAVE_CHECK: "UPDATE watches SET last_check=? WHERE chat_id=? AND address=?",
    POLL_SAVE_ACTIVITY: (
        "UPDATE watches SET last_check=?, last_activity=?, order_match_snapshot=? "
        "WHERE chat_id=? AND address=?"
    ),
    POLL_SAVE_FULL: (
        "UPDATE watches SET last_check=?, last_activity=?, order_match_snapshot=?, "
        "position_snapshot=?, position_titles=?, resolved_markets=? "
        "WHERE chat_id=? AND address=?"
    ),
}


def poll_state_params(w: WatchedWallet, level: int) -> tuple:
    """Bind parameters for _POLL_SAVE_SQL[level]. Built on the event loop so
    the worker thread never serialises dicts the loop may be mutating."""
    params: list = [w.last_check]
    if level >= POLL_SAVE_ACTIVITY:
        params.append(float(w.last_activity or 0))
        params.append(json.dumps(list(w.order_match_snapshot), ensure_ascii=False))
    if level >= POLL_SAVE_FULL:
        params.append(json.dumps(w.position_snapshot, ensure_ascii=False))
        params.append(json.dumps(w.position_titles, ensure_ascii=False))
        params.append(json.dumps(w.resolved_markets, ensure_ascii=False))
    params.extend((w.chat_id, w.address))
    return tuple(params)


def persist_poll_state(w: WatchedWallet, level: int, params: tuple) -> None:
    """Apply a poll-state UPDATE (runs in a worker thread).

    An UPDATE cannot bring back a row that /unwatch deleted while the poll
    was in flight. If the row is missing although the wallet is still
    watched (its insert failed earlier) the full row is written instead, so
    state still heals itself the way the old upsert-everything write did.
    Handlers drop the wallet from ``watched`` *before* deleting its row, so
    checking membership here, under db_lock, cannot race a delete.
    """
    with db_lock, db_conn() as conn:
        cur = conn.execute(_POLL_SAVE_SQL[level], params)
        if cur.rowcount == 0 and watched.get(w.chat_id, {}).get(w.address) is w:
            _upsert_watch(conn, w)


def _forget_alerts(chat_id: int, address: str | None = None) -> None:
    """Drop a chat's alerts (all, or one wallet's) from the in-memory mirror."""
    bucket = alerts_cache.get(chat_id)
    if not bucket:
        alerts_cache.pop(chat_id, None)
        return
    if address is None:
        kept = []
    else:
        want = address.lower()
        kept = [a for a in bucket if str(a["address"]).lower() != want]
    if kept:
        alerts_cache[chat_id] = kept
    else:
        alerts_cache.pop(chat_id, None)


def delete_watch(chat_id: int, address: str):
    """Remove a wallet row together with its price alerts — an alert is
    evaluated against the watched wallet's position, so it can never fire
    once the wallet is gone."""
    with db_lock, db_conn() as conn:
        conn.execute("DELETE FROM watches WHERE chat_id=? AND lower(address)=lower(?)", (chat_id, address))
        conn.execute("DELETE FROM alerts WHERE chat_id=? AND lower(address)=lower(?)", (chat_id, address))
    _forget_alerts(chat_id, address)


def delete_all_watches(chat_id: int):
    with db_lock, db_conn() as conn:
        conn.execute("DELETE FROM watches WHERE chat_id=?", (chat_id,))
        conn.execute("DELETE FROM alerts WHERE chat_id=?", (chat_id,))
    _forget_alerts(chat_id)


def save_chat_lang(chat_id: int, lang: str):
    with db_lock, db_conn() as conn:
        conn.execute(
            """
            INSERT INTO chat_lang(chat_id, lang) VALUES(?,?)
            ON CONFLICT(chat_id) DO UPDATE SET lang=excluded.lang
            """,
            (chat_id, lang),
        )
        conn.commit()


def save_chat_notify(chat_id: int, mode: str):
    with db_lock, db_conn() as conn:
        conn.execute(
            """
            INSERT INTO chat_notify(chat_id, mode) VALUES(?,?)
            ON CONFLICT(chat_id) DO UPDATE SET mode=excluded.mode
            """,
            (chat_id, mode),
        )
        conn.commit()


def save_chat_defaults(chat_id: int):
    """Persist the in-memory chat_defaults entry for this chat."""
    row = chat_defaults.get(chat_id, {})
    min_fill = float(row.get("min_fill_usd", 0) or 0)
    dust_interval = int(row.get("dust_interval_s", 0) or 0)
    with db_lock, db_conn() as conn:
        conn.execute(
            """
            INSERT INTO chat_defaults(chat_id, default_min_fill_usd, default_dust_interval_s)
            VALUES(?,?,?)
            ON CONFLICT(chat_id) DO UPDATE SET
                default_min_fill_usd=excluded.default_min_fill_usd,
                default_dust_interval_s=excluded.default_dust_interval_s
            """,
            (chat_id, min_fill, dust_interval),
        )
        conn.commit()


def save_chat_digest(chat_id: int) -> None:
    """Persist the in-memory chat_digests entry (interval + anchor) for this chat."""
    state = chat_digests.get(chat_id)
    interval_s = int(state.interval_s) if state else 0
    last_sent_ts = float(state.last_sent_ts) if state else 0.0
    with db_lock, db_conn() as conn:
        conn.execute(
            """
            INSERT INTO chat_digests(chat_id, interval_s, last_sent_ts)
            VALUES(?,?,?)
            ON CONFLICT(chat_id) DO UPDATE SET
                interval_s=excluded.interval_s,
                last_sent_ts=excluded.last_sent_ts
            """,
            (chat_id, interval_s, last_sent_ts),
        )
        conn.commit()


# --- whitelist persistence -----------------------------------------------


def db_add_whitelist(chat_id: int, granted_by: int = 0) -> None:
    with db_lock, db_conn() as conn:
        conn.execute(
            """
            INSERT INTO chat_whitelist(chat_id, granted_at, granted_by)
            VALUES(?,?,?)
            ON CONFLICT(chat_id) DO UPDATE SET
                granted_at=excluded.granted_at,
                granted_by=excluded.granted_by
            """,
            (int(chat_id), time.time(), int(granted_by or 0)),
        )
        conn.commit()


def db_remove_whitelist(chat_id: int) -> None:
    with db_lock, db_conn() as conn:
        conn.execute("DELETE FROM chat_whitelist WHERE chat_id=?", (int(chat_id),))
        conn.commit()


def db_load_whitelist() -> set[int]:
    with db_lock, db_conn() as conn:
        try:
            return {
                int(cid)
                for (cid,) in conn.execute("SELECT chat_id FROM chat_whitelist")
            }
        except sqlite3.OperationalError:
            # Table not yet present (first boot before init_db ran).
            return set()


# --- paused chats ----------------------------------------------------------


def db_set_chat_paused(chat_id: int, since: float) -> None:
    with db_lock, db_conn() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO chat_paused(chat_id, since) VALUES(?, ?)",
            (int(chat_id), float(since)),
        )


def db_clear_chat_paused(chat_id: int) -> None:
    with db_lock, db_conn() as conn:
        conn.execute("DELETE FROM chat_paused WHERE chat_id=?", (int(chat_id),))


# --- bot-wide settings ------------------------------------------------------


def db_load_settings() -> dict[str, str]:
    with db_lock, db_conn() as conn:
        try:
            return {
                str(k): str(v)
                for k, v in conn.execute("SELECT key, value FROM bot_settings")
            }
        except sqlite3.OperationalError:
            return {}


def db_save_settings(values: dict[str, str | None]) -> None:
    """Store bot-wide settings; a ``None`` value removes the key."""
    with db_lock, db_conn() as conn:
        for key, value in values.items():
            if value is None:
                conn.execute("DELETE FROM bot_settings WHERE key=?", (key,))
            else:
                conn.execute(
                    "INSERT OR REPLACE INTO bot_settings(key, value) VALUES(?, ?)",
                    (key, str(value)),
                )


def load_poll_tuning() -> None:
    """Apply the cadence stored by /speedtest, if any."""
    stored = db_load_settings()

    def _num(key: str) -> float | None:
        try:
            value = float(stored[key])
        except (KeyError, ValueError):
            return None
        return value if value > 0 else None

    interval_min, budget_rps = _num("poll_interval_min"), _num("poll_budget_rps")
    if interval_min is None and budget_rps is None:
        return
    set_poll_tuning(interval_min, budget_rps)
    logger.info(
        "Cadence tuned from Telegram: at least %gs between polls of a wallet, "
        "budget %g req/s (environment: %gs, %g req/s)",
        POLL_INTERVAL_MIN,
        POLL_BUDGET_RPS,
        *_POLL_TUNING_ENV,
    )


def save_poll_tuning(interval_min: float | None, budget_rps: float | None) -> None:
    """Set the cadence and remember it across restarts (``None`` = back to
    the environment's value)."""
    set_poll_tuning(interval_min, budget_rps)
    # The admin's decision also ends a 429 hold, so that it takes effect now
    # and not minutes later. If the API still objects, the next 429 starts a
    # new hold.
    _fast_hold.update(until=0.0, length=POLL_FAST_COOLDOWN_S)
    # What /speedtest shows about the time of alerts is about the cadence
    # they were sent under: start over with the new one.
    alert_traces.clear()
    db_save_settings(
        {
            "poll_interval_min": None if interval_min is None else f"{POLL_INTERVAL_MIN:g}",
            "poll_budget_rps": None if budget_rps is None else f"{POLL_BUDGET_RPS:g}",
        }
    )


# --- alerts + events persistence -----------------------------------------


def insert_alert(
    chat_id: int,
    address: str,
    market_id: str,
    outcome_index: int,
    op: str,
    threshold_cents: float,
) -> int:
    """Persist a new price alert and return its id."""
    created_at = time.time()
    with db_lock, db_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO alerts(chat_id, address, market_id, outcome_index, op, threshold, created_at)
            VALUES(?,?,?,?,?,?,?)
            """,
            (
                chat_id,
                address,
                market_id,
                int(outcome_index),
                op,
                float(threshold_cents),
                created_at,
            ),
        )
        conn.commit()
        alert_id = int(cur.lastrowid or 0)
    # Keep the in-memory mirror in sync (appending preserves created_at order).
    alerts_cache.setdefault(chat_id, []).append(
        {
            "id": alert_id,
            "chat_id": chat_id,
            "address": address,
            "market_id": market_id,
            "outcome_index": int(outcome_index),
            "op": op,
            "threshold": float(threshold_cents),
            "created_at": created_at,
        }
    )
    return alert_id


def list_alerts(chat_id: int, address: str | None = None) -> list[dict]:
    """Read alerts from the in-memory mirror (see alerts_cache).

    Backed entirely by memory so the poll loop can call this every cycle
    without touching SQLite; load_state seeds the mirror on startup.
    """
    alerts = alerts_cache.get(chat_id, [])
    if address:
        want = address.lower()
        alerts = [a for a in alerts if str(a["address"]).lower() == want]
    return list(alerts)


def _forget_alert(chat_id: int, alert_id: int) -> None:
    """Drop one alert from the in-memory mirror (event-loop side)."""
    bucket = alerts_cache.get(chat_id)
    if not bucket:
        return
    kept = [a for a in bucket if a["id"] != alert_id]
    if kept:
        alerts_cache[chat_id] = kept
    else:
        alerts_cache.pop(chat_id, None)


def db_delete_alert(chat_id: int, alert_id: int) -> bool:
    """Delete one alert row; safe to run in a worker thread (touches SQLite
    only, never the in-memory mirror)."""
    with db_lock, db_conn() as conn:
        cur = conn.execute(
            "DELETE FROM alerts WHERE chat_id=? AND id=?", (chat_id, alert_id)
        )
        return cur.rowcount > 0


def delete_alert(chat_id: int, alert_id: int) -> bool:
    deleted = db_delete_alert(chat_id, alert_id)
    _forget_alert(chat_id, alert_id)
    return deleted


def load_state():
    loaded_at = time.time()
    load_poll_tuning()
    whitelisted_chats.clear()
    whitelisted_chats.update(db_load_whitelist())
    with db_lock, db_conn() as conn:
        for chat_id, lang in conn.execute("SELECT chat_id, lang FROM chat_lang"):
            chat_lang[int(chat_id)] = lang

        try:
            for chat_id, mode in conn.execute("SELECT chat_id, mode FROM chat_notify"):
                if mode in NOTIFY_MODES:
                    chat_notify[int(chat_id)] = mode
        except sqlite3.OperationalError:
            # Upgrading from a pre-chat_notify DB; init_db will have created
            # the table by the time we're here, so this should be rare.
            pass

        try:
            for cid, min_fill, dust_int in conn.execute(
                "SELECT chat_id, default_min_fill_usd, default_dust_interval_s FROM chat_defaults"
            ):
                chat_defaults[int(cid)] = {
                    "min_fill_usd": float(min_fill or 0),
                    "dust_interval_s": int(dust_int or 0),
                }
        except sqlite3.OperationalError:
            pass

        try:
            for cid, interval_s, last_sent in conn.execute(
                "SELECT chat_id, interval_s, last_sent_ts FROM chat_digests"
            ):
                interval_int = int(interval_s or 0)
                if interval_int <= 0:
                    continue
                chat_digests[int(cid)] = DigestState(
                    interval_s=interval_int,
                    last_sent_ts=float(last_sent or 0),
                )
        except sqlite3.OperationalError:
            pass

        paused_chats.clear()
        try:
            for cid, since in conn.execute("SELECT chat_id, since FROM chat_paused"):
                paused_chats[int(cid)] = float(since or 0)
        except sqlite3.OperationalError:
            pass

        alerts_cache.clear()
        try:
            for r in conn.execute(
                "SELECT id, chat_id, address, market_id, outcome_index, op, threshold, created_at "
                "FROM alerts ORDER BY created_at ASC"
            ):
                alerts_cache.setdefault(int(r[1]), []).append(
                    {
                        "id": r[0],
                        "chat_id": int(r[1]),
                        "address": r[2],
                        "market_id": r[3],
                        "outcome_index": r[4],
                        "op": r[5],
                        "threshold": r[6],
                        "created_at": r[7],
                    }
                )
        except sqlite3.OperationalError:
            pass

        for row in conn.execute(
            """
            SELECT chat_id, address, note, position_snapshot, order_match_snapshot,
                   last_check, muted, position_titles, change_threshold_pct,
                   poll_interval_s, last_activity, resolved_markets, min_fill_usd,
                   dust_interval_s
            FROM watches
            """
        ):
            # Tolerate a corrupt row (bad JSON, wrong types) by skipping it
            # instead of taking the whole bot down at startup.
            try:
                (
                    chat_id,
                    address,
                    note,
                    pos_json,
                    matches_json,
                    last_check,
                    muted,
                    titles_json,
                    change_threshold_pct,
                    poll_interval_s,
                    last_activity,
                    resolved_json,
                    min_fill_usd,
                    dust_interval_s,
                ) = row
                if int(chat_id) not in watched:
                    watched[int(chat_id)] = {}
                watched[int(chat_id)][address] = WatchedWallet(
                    address=address,
                    chat_id=int(chat_id),
                    note=note or "",
                    position_snapshot=json.loads(pos_json or "{}"),
                    order_match_snapshot=dict.fromkeys(
                        str(k) for k in json.loads(matches_json or "[]")
                    ),
                    last_check=float(last_check or 0),
                    muted=bool(muted),
                    position_titles=json.loads(titles_json or "{}"),
                    change_threshold_pct=float(change_threshold_pct or 0),
                    poll_interval_s=int(poll_interval_s or 0),
                    last_activity=float(last_activity or 0),
                    resolved_markets=json.loads(resolved_json or "{}"),
                    min_fill_usd=float(min_fill_usd or 0),
                    dust_interval_s=int(dust_interval_s or 0),
                    # Stagger the periodic last_check checkpoints across the
                    # interval; otherwise every wallet is written in the same
                    # cycle right after startup and again every interval.
                    last_saved=loaded_at
                    - random.uniform(0, WATCH_PERSIST_INTERVAL_S),
                )
            except Exception as e:
                logger.warning("Skipping corrupt watch row %r: %s", row[:2], e)


def db_counts() -> tuple[int, int]:
    with db_lock, db_conn() as conn:
        chats = conn.execute("SELECT COUNT(*) FROM chat_lang").fetchone()[0]
        watches_count = conn.execute("SELECT COUNT(*) FROM watches").fetchone()[0]
    return int(chats), int(watches_count)

def _headers():
    return {
        "Content-Type": "application/json",
        "x-api-key": PREDICT_API_KEY,
    }


@dataclass
class RateLimited:
    """Sentinel returned by fetch_* helpers when the API responded with 429.

    Carries the parsed Retry-After hint (seconds) when the server provided one.
    The polling loop uses this to set a per-wallet cooldown.
    """
    retry_after_s: float | None = None


# /speedtest's quota test. While it runs the address loops sit out
# (``hold_until``, monotonic) so that it measures the API and not itself plus
# the polling, and the 429s it provokes on purpose are not taken as a verdict
# on the bot's own cadence (``guard_until``, wall clock).
_probe: dict = {"hold_until": 0.0, "guard_until": 0.0}

# The fast cadence's hold (see POLL_INTERVAL): ``until`` is the wall-clock
# time polling may speed up again, ``length`` the current hold in seconds.
_fast_hold: dict = {"until": 0.0, "length": POLL_FAST_COOLDOWN_S}


def _note_429(now: float) -> None:
    """An HTTP 429 from the API puts the fast cadence on hold."""
    if now < _probe["guard_until"]:
        return
    hold = _fast_hold
    if now >= hold["until"]:
        # Polling was at full speed when this one came in. Shortly after the
        # previous hold ended, the speed-up itself is the likely cause: stay
        # slow twice as long this time. Otherwise start over.
        if hold["until"] and (now - hold["until"]) < hold["length"]:
            hold["length"] = min(hold["length"] * 2, POLL_FAST_COOLDOWN_MAX_S)
        else:
            hold["length"] = POLL_FAST_COOLDOWN_S
    hold["until"] = now + hold["length"]


def _record_api(endpoint: str, label: str, started: float | None = None) -> None:
    """Count one API response in the rolling api_stats; ``started`` (the
    monotonic time the request was sent) also records its latency."""
    now = time.time()
    if label == "429":
        _note_429(now)
        api_totals["429"] += 1
    if endpoint in api_totals:
        api_totals[endpoint] += 1
    bucket = api_stats.get(endpoint)
    if bucket is not None:
        minute = int(now // 60)
        if not bucket or bucket[-1][0] != minute:
            bucket.append([minute, {}])
        counts = bucket[-1][1]
        counts[label] = counts.get(label, 0) + 1
    if started is not None and label == "ok":
        samples = api_latency.get(endpoint)
        if samples is not None:
            samples.append((now, (time.monotonic() - started) * 1000.0))


def api_counts(endpoint: str, window_s: float, now: float | None = None) -> dict:
    """Responses per label for ``endpoint`` over the last ``window_s``
    seconds (to the minute)."""
    now = time.time() if now is None else now
    first_minute = int((now - window_s) // 60)
    out: dict[str, int] = {}
    for minute, counts in reversed(api_stats.get(endpoint) or ()):
        if minute < first_minute:
            break
        for label, n in counts.items():
            out[label] = out.get(label, 0) + n
    return out


def api_request_rate(now: float | None = None, endpoint: str | None = None) -> float:
    """Requests per second sent to the API (to ``endpoint`` only, when given)
    over the last full minute (the current one when it is the only one with
    traffic)."""
    now = time.time() if now is None else now
    minute = int(now // 60)
    last_full = current = 0
    for name, bucket in api_stats.items():
        if endpoint is not None and name != endpoint:
            continue
        for m, counts in reversed(bucket):
            if m < minute - 1:
                break
            if m == minute - 1:
                last_full += sum(counts.values())
            elif m == minute:
                current += sum(counts.values())
    # (Only the part of a minute the bot was running counts; min(): a clock
    # set back after the start.)
    started = min(BOT_STARTED_AT, now)
    if last_full:
        return last_full / (60.0 - min(59.0, max(0.0, started - (minute - 1) * 60)))
    return current / max(1.0, now - max(minute * 60, started))


def poll_fast_hold_s(now: float | None = None) -> float:
    """Seconds the fast cadence stays on hold after a 429 (0 = not held)."""
    now = time.time() if now is None else now
    return max(0.0, _fast_hold["until"] - now)


def fills_budget(now: float | None = None) -> float:
    """/v1/orders/matches requests per second polling may plan with right
    now: POLL_BUDGET_RPS, or what the API's own quota leaves room for when
    that is less (see quota_allows)."""
    budget = POLL_BUDGET_RPS
    allowed = quota_allows("matches", now)
    if allowed is not None and allowed < budget:
        budget = max(allowed, QUOTA_MIN_RPS)
    return budget


def poll_interval_for(
    addresses: int, now: float | None = None, budget: float | None = None
) -> float:
    """Seconds between two fill polls of the same address for a fleet of
    ``addresses`` unique wallets (see POLL_INTERVAL_MIN / POLL_BUDGET_RPS).
    ``budget``: the requests per second to plan with instead of what the
    wallet-by-wallet polling has now (``sweep_budget``)."""
    floor = POLL_INTERVAL_MIN
    if poll_fast_hold_s(now) > 0:
        floor = max(floor, POLL_INTERVAL)
    if budget is None:
        budget = sweep_budget(now)
    return max(floor, addresses / budget)


# Token bucket behind POSITIONS_BUDGET_RPS: [tokens, monotonic time of the
# last refill].
_positions_bucket: list[float] = [0.0, float("-inf")]
# The line for scheduled refreshes. An address that was turned away stays in
# it until its refresh starts: address -> (when it was first turned away,
# when it is expected to ask again), and the same pairs, the other way round,
# in the order in which they are expected. (Monotonic times. The poll
# supervisor drops addresses that are no longer watched.)
_positions_waiting: dict[str, tuple[float, float]] = {}
_positions_expected: list[tuple[float, float]] = []


def _positions_refill(full: float) -> float:
    """Bring the token bucket up to date and return what it holds."""
    now = time.monotonic()
    bucket = _positions_bucket
    bucket[0] = min(full, bucket[0] + (now - bucket[1]) * POSITIONS_BUDGET_RPS)
    bucket[1] = now
    return bucket[0]


def _positions_leave(addr_key: str) -> float | None:
    """Take the address out of the line (its refresh is on its way, or it is
    not watched any more). Returns when it was first turned away — None if it
    was not in line."""
    entry = _positions_waiting.pop(addr_key, None)
    if entry is None:
        return None
    since, again = entry
    expected = _positions_expected
    place = bisect.bisect_left(expected, (again, since))
    if place < len(expected) and expected[place] == (again, since):
        del expected[place]
    return since


def _positions_slot(
    addr_key: str, running: int = 0, again_in: float | None = None
) -> bool:
    """May the scheduled /v1/positions refresh of this address start now?
    (``running``: scheduled and triggered refreshes in flight; ``again_in``:
    seconds until the address's next poll, one poll interval if not given.)
    One that may not stays due and asks again on that next poll.

    Whoever has waited longer goes first. Every address asks at its own
    fixed place in each turn of the poll clock, so on a plain first come,
    first served basis the same early ones would take every token whenever
    there are fewer tokens than askers, and the rest would never be
    refreshed. So an address leaves in the bucket what the addresses need
    that have been waiting longer than itself and are about to ask — "about
    to" being the time in which the bucket refills its lower half, which is
    as much as is ever held back: the tokens of those who ask later are yet
    to come. It leaves them as many of the requests allowed in flight, too.
    """
    rate = POSITIONS_BUDGET_RPS
    full = max(8.0, rate / 4)
    tokens = _positions_refill(full)
    now = _positions_bucket[1]
    reserve = full / 2
    window = reserve / rate
    since = _positions_leave(addr_key)
    expected = _positions_expected
    ahead = 0
    for place in range(bisect.bisect_left(expected, (now - window,)), len(expected)):
        again, waiting_since = expected[place]
        if again > now + window or ahead >= reserve:
            break
        if since is None or waiting_since < since:
            ahead += 1
    if (
        tokens < 1.0 + min(ahead, reserve)
        or running >= POSITIONS_RUNNING_MAX - min(ahead, POSITIONS_RUNNING_MAX // 4)
    ):
        entry = (
            now if since is None else since,
            now + (again_in or poll_state["interval"]),
        )
        _positions_waiting[addr_key] = entry
        bisect.insort(expected, entry[::-1])
        return False
    _positions_bucket[0] = tokens - 1.0
    return True


def positions_in_line() -> int:
    """Addresses whose scheduled /v1/positions refresh is waiting for the
    budget right now (those that have not asked for a while — a wallet in a
    429 backoff — are not counted)."""
    horizon = time.monotonic() - 3 * poll_state["interval"]
    return sum(1 for _since, again in _positions_waiting.values() if again > horizon)


def _positions_charge(requests: float = 1.0) -> None:
    """Count /v1/positions requests that did not wait for a token (the
    refresh a new fill triggers, the further pages of a large wallet). The
    scheduled refreshes make room for them — for at most five seconds' worth,
    so that a burst of fills cannot put them off for long."""
    rate = POSITIONS_BUDGET_RPS
    tokens = _positions_refill(max(8.0, rate / 4))
    _positions_bucket[0] = max(tokens - requests, -5.0 * rate)


# What the poll loop is doing right now (shown by /settings and /apistatus):
# the effective per-address interval and how many unique addresses it polls.
poll_state: dict = {"interval": POLL_INTERVAL_MIN, "addresses": 0}
# The fills budget it plans with (req/s): POLL_BUDGET_RPS unless the API's
# quota allows less (see fills_budget).
poll_budget_now: list[float] = [POLL_BUDGET_RPS]
# When the wallet-by-wallet polling was held far below its usual pace because
# the current quota window had (nearly) nothing left: (epoch seconds, seconds).
poll_stalls: deque = deque(maxlen=4000)

# The fill feed (see FEED_INTERVAL_S), as /speedtest and /apistatus show it:
#   status    "off" (FEED_INTERVAL_S = 0), "starting", "on", "quota" (sitting
#             out the end of a spent quota window), "refused" (the API
#             answered the request with ``http``; asked again at
#             ``retry_at``), "error" (no usable answer for a while)
#   since     when the status last changed (epoch seconds)
#   last_ok   when the last page arrived
#   count, span_s  fills on that page and the seconds between its oldest and
#             newest
feed_state: dict = {
    "status": "off",
    "since": 0.0,
    "http": None,
    "retry_at": 0.0,
    "last_ok": 0.0,
    "count": 0,
    "span_s": None,
}
# What the feed did: (epoch seconds, kind) with kind "page" (one of its
# requests), "trigger" (a wallet poll it asked for) or "recheck" (the same,
# repeated because the wallet's own listing did not show the fill yet).
feed_log: deque = deque(maxlen=20000)
# Fills the feed has listed (match key -> None, oldest first), and for their
# transactions when the feed request that listed them first was sent and
# when the one before it was: (sent, prev).
feed_seen: dict[str, None] = {}
feed_tx: dict[str, tuple[float, float | None]] = {}
# Below this share of the quota reserve (RL_MIN_REMAINING_PCT) the feed sits
# out the rest of a quota window, as the wallet polls do below a quarter.
FEED_QUOTA_RESERVE = 0.05


def feed_interval_s(now: float | None = None) -> float:
    """Seconds between two requests of the fill feed: FEED_INTERVAL_S, or
    longer where the fills quota is too small for that (see
    FEED_BUDGET_SHARE). Goes by what the quota allows in the long run, not by
    what is left of the current window: a window spent early is when the feed
    matters most. 0 when the feed is off."""
    if FEED_INTERVAL_S <= 0:
        return 0.0
    cap = quota_sustained("matches", now)
    usual = POLL_BUDGET_RPS if cap is None else min(POLL_BUDGET_RPS, cap)
    if usual * FEED_BUDGET_SHARE <= 1.0 / FEED_INTERVAL_MAX_S:
        return FEED_INTERVAL_MAX_S
    return min(FEED_INTERVAL_MAX_S, max(FEED_INTERVAL_S, 1.0 / (usual * FEED_BUDGET_SHARE)))


def feed_window_gap_s(now: float | None = None) -> float:
    """Seconds the fill feed leaves between two of its requests for the rest
    of the current quota window, so that it takes no more than
    FEED_BUDGET_SHARE of what that window has left above the feed's last
    reserve (FEED_QUOTA_RESERVE) — the rest stays for the polls it asks for.
    0 when the window is unknown. It stays below FEED_INTERVAL_S, and so
    changes nothing, while the window has more than 1 / (FEED_INTERVAL_S *
    FEED_BUDGET_SHARE) requests to spare for every second it still has to go
    (4 at the defaults)."""
    if RL_MIN_REMAINING_PCT <= 0:
        return 0.0
    q = api_quota.get("matches")
    if q is None or q["reset_at"] is None or not q["confirmed"]:
        return 0.0
    now = time.time() if now is None else now
    left = q["reset_at"] - now
    if left <= 0 or now - q["seen_at"] > QUOTA_STALE_S:
        return 0.0
    spare = q["remaining"] - q["limit"] * RL_MIN_REMAINING_PCT / 100.0 * FEED_QUOTA_RESERVE
    if spare <= 0:
        return 0.0      # (the feed sits the window out: see _feed_loop)
    return min(left, left / (spare * FEED_BUDGET_SHARE))


def feed_share_rps(now: float | None = None) -> float:
    """Fills requests per second that go to the fill feed — its own requests
    and the wallet polls it asks for: what it plans or, when more, what it
    took over the last minute. 0 while it does not run."""
    if FEED_INTERVAL_S <= 0 or feed_state["status"] not in ("on", "quota"):
        return 0.0
    now = time.time() if now is None else now
    recent = 0
    for at, _kind in reversed(feed_log):
        if now - at > 60.0:
            break
        recent += 1
    return max(1.0 / feed_interval_s(now), recent / 60.0)


def sweep_budget(now: float | None = None) -> float:
    """Fills requests per second the wallet-by-wallet polling may use: the
    fills budget (see fills_budget) less what the fill feed takes."""
    return max(QUOTA_MIN_RPS, fills_budget(now) - feed_share_rps(now))


def _match_signers(match: dict) -> set[str]:
    """The (lowercased) wallets that signed the orders of a fill: its taker
    and its makers."""
    taker = match.get("taker") if isinstance(match.get("taker"), dict) else {}
    makers = match.get("makers") if isinstance(match.get("makers"), list) else []
    signers = {str(taker.get("signer") or "").lower()}
    signers.update(
        str(maker.get("signer") or "").lower() for maker in makers if isinstance(maker, dict)
    )
    signers.discard("")
    return signers


class PollClock:
    """The fleet's poll clock. It turns once per poll interval, and every
    address polls each time the clock passes that address's own place on it
    (a fixed fraction of a turn) — so the requests of the fleet form one
    evenly spread stream instead of arriving in bursts.

    A new interval changes how fast the clock turns from now on, not where
    it stands: no address skips or repeats a poll, none of them move
    relative to each other, and the stream goes straight from one evenly
    spread rate to the other.
    """

    def __init__(self, interval: float) -> None:
        self.interval = interval
        self._turns = 0.0            # turns completed at ``_since``
        self._since = time.monotonic()
        # Set (and replaced) when the cadence changes, to wake the address
        # loops that are waiting for their turn: its time has moved.
        self.changed = asyncio.Event()

    def turns(self, mono: float) -> float:
        """Turns completed at monotonic time ``mono``."""
        return self._turns + (mono - self._since) / self.interval

    def when(self, turns: float) -> float:
        """Monotonic time at which the clock gets to ``turns``."""
        return self._since + (turns - self._turns) * self.interval

    def set_interval(self, interval: float) -> None:
        if interval == self.interval:
            return
        mono = time.monotonic()
        self._turns, self._since = self.turns(mono), mono
        self.interval = interval
        changed, self.changed = self.changed, asyncio.Event()
        changed.set()


async def _wait_either(a: asyncio.Event, b: asyncio.Event, timeout: float) -> None:
    """Wait until one of the two events is set, ``timeout`` seconds at most."""
    waiters = [asyncio.ensure_future(a.wait()), asyncio.ensure_future(b.wait())]
    try:
        await asyncio.wait(waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for waiter in waiters:
            waiter.cancel()


# Snapshot of the most recent rate-limit headers predict.fun returned. The
# header names are not documented, so a handful of common spellings are
# accepted; the first response that carries any of them is logged once so
# the actual names can be confirmed from the logs.
rate_limit_state: dict = {
    "limit": None,      # requests allowed per window
    "remaining": None,  # requests left in the current window
    "reset_at": None,   # epoch seconds when the window resets (if known)
    "seen_at": 0.0,     # epoch seconds of the last response with headers
    "logged": False,
}
_RL_LIMIT_HEADERS = ("x-ratelimit-limit", "ratelimit-limit", "x-rate-limit-limit")
_RL_REMAINING_HEADERS = (
    "x-ratelimit-remaining",
    "ratelimit-remaining",
    "x-rate-limit-remaining",
)
_RL_RESET_HEADERS = ("x-ratelimit-reset", "ratelimit-reset", "x-rate-limit-reset")
# The same per endpoint ("matches", "positions", "markets" — the API counts
# each of them on its own), with what it takes to keep polling within it:
#   limit, remaining  as reported; ``remaining`` is the lowest of the window
#   reset_at     when the current window ends (epoch seconds; the earliest of
#                the window's readings, because a header in whole seconds is
#                up to a second late) — None when the headers don't say
#   end_lo       the earliest it can end, going by the same readings
#   confirmed    a second answer, asked for after the window was seen open,
#                agreed with it; until then nothing is planned with it
#   seen_at      when the last reading arrived
#   window_s     how long a window is: taken where one was seen to open
#   window_new   the same for the current window, until it is confirmed
#   count        readings used for this endpoint
#   mark         (time, remaining, count) at the start of the current window
#   other_rps    requests per second that somebody else made against the
#                same counter during the last window: other endpoints if
#                they share one after all, another program using the key
#   early        answers in a row that contradict the current window (see
#                _note_quota)
#   distrust_until  the reset header has turned out not to be a time in
#                seconds and is left alone until then
api_quota: dict[str, dict] = {}
# Polling never plans with less than this many requests per second, however
# little the quota leaves.
QUOTA_MIN_RPS = 0.05
# A reading older than this says nothing about the quota any more.
QUOTA_STALE_S = 600.0
# The longest window polling is fitted to. A reset header that claims more
# is in another unit (milliseconds, say) or about something else.
QUOTA_MAX_WINDOW_S = 3600.0
# With less than this left of a window, its rest is not planned again: a
# request more or less would swing the rate.
QUOTA_GUARD_MIN_S = 2.0
# How far off the end of a window can be, either way, when it is worked out
# from one answer: the header is in whole seconds, rounded up or down.
QUOTA_END_SLACK_S = 2.0
# Answers in a row that contradict the window polling goes by before the
# reset header is taken to be no time in seconds, and for how long it is
# then left alone.
QUOTA_DISTRUST_AFTER = 8
QUOTA_DISTRUST_S = 600.0
# When polling sat out the rest of a window: (epoch seconds, seconds).
quota_pauses: deque = deque(maxlen=400)
# The fills quota's past windows, as far as they were seen: (epoch seconds of
# the first reading, seconds to the last, our requests, other requests, the
# least that was left). A day of one-minute windows (the dashboard's charts).
quota_history: deque = deque(maxlen=2000)


def quota_others_now(endpoint: str = "matches") -> float | None:
    """Requests per second somebody else has taken from ``endpoint``'s
    counter since the current window was seen to open (None when that is
    less than 5 s or unknown)."""
    q = api_quota.get(endpoint)
    if q is None:
        return None
    since, left_then, count_then = q["mark"]
    span = q["seen_at"] - since
    if span < 5.0:
        return None
    ours = q["count"] - count_then
    return max(0.0, left_then - q["remaining"] - ours) / span


def _first_header(headers, names) -> tuple[str | None, str | None]:
    for name in names:
        value = headers.get(name)
        if value is not None and str(value).strip() != "":
            return name, str(value).strip()
    return None, None


def _note_quota(
    endpoint: str,
    limit: int,
    remaining: int,
    reset_at: float | None,
    now: float,
    took: float = 0.0,
) -> None:
    """Keep ``api_quota`` up to date with one answer's rate-limit headers
    (``took``: seconds from sending the request to this answer).

    The quota is counted in windows. An answer was produced somewhere between
    its request and now, so it places the end of its window to within a few
    seconds — less exactly the longer it took. One whose window must end
    after the window being tracked opens a new one; one whose window ended
    before it is a late answer from the window before and is left out. When
    answers that were asked for after the window was seen open keep naming an
    earlier end, the header is no time in seconds (or the quota is not
    counted in fixed windows): it is then left alone for a while.
    """
    if limit <= 0:
        return
    took = max(0.0, took)
    if reset_at is not None and not (0.0 < reset_at - now <= QUOTA_MAX_WINDOW_S):
        reset_at = None
    q = api_quota.get(endpoint)
    if q is not None and (
        q["limit"] != limit
        # The clock was set back.
        or now < q["seen_at"] - 5.0
        # The header that named the end of the windows is gone.
        or (reset_at is None and q["reset_at"] is not None and now - q["seen_at"] > 120.0)
    ):
        q = None
    first = q is None
    if first:
        q = api_quota[endpoint] = {
            "limit": limit,
            "remaining": remaining,
            "reset_at": None,
            "end_lo": None,
            "confirmed": False,
            "seen_at": now,
            "window_s": None,
            "window_new": None,
            "count": 0,
            "mark": (now, remaining, 0),
            "other_rps": 0.0,
            "early": 0,
            "distrust_until": 0.0,
        }
    if now < q["distrust_until"]:
        reset_at = None
    sent = now - took
    known = q["reset_at"]
    slack = QUOTA_END_SLACK_S
    if first:
        new_window = True
    elif known is None:
        # No end of the window to go by so far: an answer that names one
        # starts over, and so does the counter jumping back up.
        new_window = reset_at is not None or (
            remaining > q["remaining"] + max(5, limit // 5)
        )
    elif reset_at is None:
        if q["confirmed"]:
            # Nothing to place this answer with (the last moment of a window
            # can read "0 seconds").
            return
        # The end one answer named was never confirmed, and this one names
        # none: go without.
        q["reset_at"] = q["end_lo"] = q["window_new"] = None
        new_window = remaining > q["remaining"] + max(5, limit // 5)
    elif sent >= known + slack or reset_at - took - slack > known + slack:
        new_window = True
    elif reset_at + slack < q["end_lo"]:
        if sent > q["mark"][0]:
            # Asked for after this window was seen open, and still about an
            # earlier end: no late answer.
            q["early"] += 1
            if q["early"] >= QUOTA_DISTRUST_AFTER:
                q["early"] = 0
                q["distrust_until"] = now + QUOTA_DISTRUST_S
                q["reset_at"] = q["end_lo"] = None
                q["window_s"] = q["window_new"] = None
                q["confirmed"] = False
                logger.warning(
                    "The rate-limit reset header of %s does not tell when its "
                    "window ends; polling is not fitted to that quota",
                    endpoint,
                )
        return
    else:
        new_window = False
    q["early"] = 0
    if new_window:
        if not first:
            since, left_then, count_then = q["mark"]
            span = q["seen_at"] - since
            if span >= 10.0:
                # What the counter lost over the window, less our own
                # requests, is somebody else's. Per second of a window: the
                # part of it that was seen is not taken for much less than a
                # window, because readings stop coming in when polling has
                # all but stopped — and a burst early in the window, divided
                # by those few seconds, would hold polling down for the next
                # window too, and so on.
                ours = q["count"] - count_then
                others = max(0.0, left_then - q["remaining"] - ours)
                if q["window_s"]:
                    span = max(span, 0.9 * q["window_s"])
                q["other_rps"] = others / span
                if endpoint == "matches":
                    quota_history.append((since, span, ours, others, q["remaining"]))
        q["count"] += 1
        q["remaining"] = remaining
        q["reset_at"] = reset_at
        q["end_lo"] = None if reset_at is None else reset_at - took - slack
        q["mark"] = (now, remaining, q["count"])
        q["confirmed"] = False
        # Seen from (nearly) its first request on: that long is a window.
        q["window_new"] = (
            reset_at - now
            if reset_at is not None and limit - remaining <= max(20, limit // 50)
            else None
        )
    else:
        # Answers arrive out of order; the counter only goes down.
        q["count"] += 1
        q["remaining"] = min(q["remaining"], remaining)
        if reset_at is not None:
            q["reset_at"] = min(known, reset_at)
            q["end_lo"] = max(q["end_lo"], reset_at - took - slack)
            if not q["confirmed"] and sent > q["mark"][0]:
                q["confirmed"] = True
                if q["window_new"]:
                    q["window_s"] = q["window_new"]
    q["seen_at"] = now


def _note_rate_limit_headers(
    headers, endpoint: str | None = None, started: float | None = None
) -> None:
    """Record limit / remaining / reset from a response's rate-limit headers
    (for ``endpoint``, when given, also in ``api_quota``; ``started``: the
    monotonic time at which the request was sent).

    Tolerates the usual spellings and both "seconds until reset" and
    "epoch seconds/ms" reset formats. A response without any such header is
    ignored so a CDN error page can't wipe a good reading.
    """
    try:
        _, limit_raw = _first_header(headers, _RL_LIMIT_HEADERS)
        _, remaining_raw = _first_header(headers, _RL_REMAINING_HEADERS)
        _, reset_raw = _first_header(headers, _RL_RESET_HEADERS)
        if remaining_raw is None and limit_raw is None:
            return
        now = time.time()
        st = rate_limit_state
        limit = remaining = None
        if limit_raw is not None:
            try:
                limit = st["limit"] = int(float(limit_raw))
            except ValueError:
                pass
        if remaining_raw is not None:
            try:
                remaining = st["remaining"] = int(float(remaining_raw))
            except ValueError:
                pass
        reset_at: float | None = None
        if reset_raw is not None:
            try:
                v = float(reset_raw)
                if v > 1e12:          # epoch milliseconds
                    v /= 1000.0
                if v > 1e9:           # epoch seconds
                    # By the server's own clock where it shows one (the Date
                    # header): this host's may be off by more than a window
                    # has seconds to spare.
                    reset_at = v
                    try:
                        served = parsedate_to_datetime(headers.get("Date")).timestamp()
                        if abs(served - now) < 86400:
                            reset_at = now + (v - served)
                    except (TypeError, ValueError):
                        pass
                else:                 # seconds until reset
                    reset_at = now + v
            except ValueError:
                dt = _parse_retry_after(reset_raw)
                if dt is not None:
                    reset_at = now + dt
            if reset_at is not None:
                st["reset_at"] = reset_at
        st["seen_at"] = now
        if endpoint is not None and limit is not None and remaining is not None:
            took = 0.0 if started is None else time.monotonic() - started
            _note_quota(endpoint, limit, remaining, reset_at, now, took)
        if not st["logged"]:
            st["logged"] = True
            names = [
                n for n in (
                    _first_header(headers, _RL_LIMIT_HEADERS)[0],
                    _first_header(headers, _RL_REMAINING_HEADERS)[0],
                    _first_header(headers, _RL_RESET_HEADERS)[0],
                ) if n
            ]
            logger.info(
                "Rate-limit headers detected: %s (limit=%s remaining=%s)",
                ", ".join(names), st["limit"], st["remaining"],
            )
    except Exception:
        pass


def quota_sustained(endpoint: str, now: float | None = None) -> float | None:
    """Requests per second ``endpoint``'s quota allows window after window:
    a window's worth less the reserve (RL_MIN_REMAINING_PCT), spread over a
    window, less what somebody else takes from the same counter. None until
    the length of a window is known."""
    if RL_MIN_REMAINING_PCT <= 0:
        return None
    q = api_quota.get(endpoint)
    if q is None or not q["window_s"]:
        return None
    now = time.time() if now is None else now
    if now - q["seen_at"] > QUOTA_STALE_S:
        return None
    keep = q["limit"] * RL_MIN_REMAINING_PCT / 100.0
    return max(0.0, (q["limit"] - keep) / q["window_s"] - q["other_rps"])


def quota_allows(endpoint: str, now: float | None = None) -> float | None:
    """Requests per second the API's quota leaves room for on ``endpoint``
    right now: what it allows in the long run (quota_sustained), or — when
    less — what is left of the current window, spread over the time until it
    ends. Something that used the quota up early (the bot's own start in the
    middle of a window, a /speedtest quota test, another program on the same
    key) then slows polling down for the rest of that window instead of
    stopping it. None when the headers do not say enough."""
    if RL_MIN_REMAINING_PCT <= 0:
        return None
    q = api_quota.get(endpoint)
    if q is None:
        return None
    now = time.time() if now is None else now
    if now - q["seen_at"] > QUOTA_STALE_S:
        return None
    allowed = quota_sustained(endpoint, now)
    reset_at = q["reset_at"]
    if reset_at is None or not q["confirmed"]:
        return allowed
    left = reset_at - now
    keep = q["limit"] * RL_MIN_REMAINING_PCT / 100.0
    rest = None
    if left >= QUOTA_GUARD_MIN_S:
        # What somebody else will still take of this window: at their pace
        # of the last one — or, once the length of a window is known, what
        # they took of a whole one less what they have taken of this one
        # since it was seen to open (the same at a steady pace; a burst
        # early in the window is not counted twice).
        others_left = q["other_rps"] * left
        if q["window_s"] and q["other_rps"] > 0:
            _since, left_then, count_then = q["mark"]
            taken = max(0.0, left_then - q["remaining"] - (q["count"] - count_then))
            others_left = max(0.0, q["other_rps"] * q["window_s"] - taken)
        rest = max(0.0, (q["remaining"] - keep - others_left) / left)
    elif left > 0 and q["remaining"] <= keep:
        # The last moments of a window that has nothing to spare.
        rest = 0.0
    if rest is not None:
        allowed = rest if allowed is None else min(allowed, rest)
    return allowed


def _rate_limit_pause_s(
    now: float | None = None, endpoint: str | None = None, reserve: float = 1.0
) -> float:
    """Seconds to stay off the API so that its remaining quota isn't burned
    to zero: the time until the window ends, once less than ``reserve`` times
    RL_MIN_REMAINING_PCT percent of it is left. ``endpoint``: go by that
    endpoint's own counter (0 while there is no reading of it) instead of the
    latest reading of any. 0 when enough is left, the headers are unknown,
    the last reading is stale, or it is from a window that is over."""
    if RL_MIN_REMAINING_PCT <= 0:
        return 0.0
    if endpoint is None:
        st = rate_limit_state
    else:
        st = api_quota.get(endpoint)
        if st is None:
            return 0.0
    limit, remaining = st.get("limit"), st.get("remaining")
    if not limit or remaining is None:
        return 0.0
    now = time.time() if now is None else now
    seen_at = float(st.get("seen_at") or 0.0)
    if now - seen_at > 120:
        return 0.0
    if remaining >= limit * RL_MIN_REMAINING_PCT / 100.0 * reserve:
        return 0.0
    # (An endpoint's window counts once it is confirmed, see _note_quota.)
    reset_at = st.get("reset_at") if st.get("confirmed", True) else None
    if reset_at is not None and reset_at > now:
        wait = reset_at - now
    elif reset_at is not None and seen_at < reset_at:
        # That window is over; the next one starts full.
        return 0.0
    else:
        # No telling when the window ends: a short breather is enough for a
        # fresh reading to arrive.
        wait = 5.0
    return max(0.0, min(wait, 60.0))


def quota_window_ending(endpoint: str, now: float | None = None) -> bool:
    """Whether ``endpoint``'s current quota window ends within
    QUOTA_GUARD_MIN_S: a cadence fitted to the quota gets there with the
    reserve left, and polling is held for those moments by design (see
    quota_allows) — nothing was spent early."""
    q = api_quota.get(endpoint)
    if q is None or q["reset_at"] is None or not q["confirmed"]:
        return False
    now = time.time() if now is None else now
    return q["reset_at"] - now <= QUOTA_GUARD_MIN_S


def fills_quota_pause_s(now: float | None = None) -> float:
    """Seconds fill polling should sit out for the API's quota (see
    RL_MIN_REMAINING_PCT): none while the cadence is fitted to the quota and
    that works out, the rest of the window otherwise."""
    q = api_quota.get("matches")
    fitted = q is not None and q["reset_at"] is not None and q["confirmed"]
    return _rate_limit_pause_s(now, "matches", 0.25 if fitted else 1.0)


def _parse_retry_after(value: str | None) -> float | None:
    """Parse an HTTP Retry-After header value (seconds or HTTP-date)."""
    if not value:
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if dt is None:
        return None
    return max(0.0, dt.timestamp() - time.time())


async def fetch_positions(
    session: aiohttp.ClientSession, address: str, budgeted: bool = False
) -> list[dict] | RateLimited | None:
    """Return the wallet's full positions list, ``RateLimited`` on 429, or
    ``None`` on other errors.

    An empty list means the wallet genuinely has no positions; ``None`` lets
    callers track consecutive failures for alerting; a ``RateLimited`` instance
    signals the caller should back off polling for this wallet.

    predict.fun caps each positions page, so we follow its Relay-style
    ``cursor`` (passing it back as ``after``) until the wallet is fully
    drained. Positions are de-duplicated by ``pos_key`` and the loop is
    bounded by ``POSITIONS_MAX_PAGES`` with a cursor-progress check, so an
    endpoint that ignores ``after`` (and replays page one) terminates after a
    single extra request instead of spinning. A failure mid-pagination returns
    whatever was collected so far rather than discarding a good first page.

    ``budgeted`` (the poll loop's refreshes) counts every page after the
    first against POSITIONS_BUDGET_RPS; the first is the caller's business.
    """
    base_url = f"{PREDICT_API}/v1/positions/{address}"
    collected: list[dict] = []
    seen_keys: set[str] = set()
    cursor: str | None = None
    prev_cursor: str | None = None
    try:
        for _ in range(POSITIONS_MAX_PAGES):
            params = {"first": str(POSITIONS_FETCH_LIMIT)}
            if cursor:
                params["after"] = cursor
                if budgeted:
                    _positions_charge()
            started = time.monotonic()
            async with session.get(
                base_url,
                params=params,
                headers=_headers(),
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                _note_rate_limit_headers(resp.headers, "positions", started)
                if resp.status == 200:
                    _record_api("positions", "ok", started)
                    data = await resp.json()
                    if not data.get("success"):
                        break
                    batch = data.get("data") or []
                    added = 0
                    for p in batch:
                        k = pos_key(p)
                        if k in seen_keys:
                            continue
                        seen_keys.add(k)
                        collected.append(p)
                        added += 1
                    cursor = data.get("cursor")
                    # Stop when the page was empty, contributed nothing new
                    # (endpoint replaying page one), or the cursor is gone /
                    # not advancing — all signal there's nothing left to page.
                    if not batch or added == 0 or not cursor or cursor == prev_cursor:
                        break
                    prev_cursor = cursor
                    continue

                if resp.status == 429:
                    _record_api("positions", "429")
                    logger.warning(f"Positions API 429 (rate limited) for {address}")
                    if collected:
                        return collected
                    return RateLimited(_parse_retry_after(resp.headers.get("Retry-After")))

                label = "5xx" if resp.status >= 500 else "other"
                _record_api("positions", label)
                logger.warning(f"Positions API {resp.status} for {address}")
                return collected if collected else None
        return collected
    except asyncio.TimeoutError:
        _record_api("positions", "timeout")
        logger.error(f"fetch_positions timeout for {address}")
        return collected if collected else None
    except Exception as e:
        _record_api("positions", "other")
        logger.error(f"fetch_positions error: {e}")
        return collected if collected else None


def _market_cache_get(
    market_id, allow_stale: bool = False, now: float | None = None
) -> dict | None:
    """Read a market from the cache, honoring the freshness rules.

    Resolved markets (with a recorded winner) are terminal state and never
    expire; unresolved markets expire after MARKET_CACHE_TTL_S so status /
    price transitions are actually observed. ``allow_stale=True`` bypasses
    the TTL — used for display-only lookups and as a fallback when a
    refetch fails.
    """
    key = market_id if type(market_id) is str else str(market_id)
    entry = market_cache.get(key)
    if entry is None:
        return None
    fetched_at, data, terminal, jitter = entry
    if allow_stale or terminal:
        return data
    ttl = (
        MARKET_CACHE_ALERT_TTL_S
        if key in _alert_market_ids
        else MARKET_CACHE_TTL_S
    )
    if ((time.time() if now is None else now) - fetched_at) > ttl * jitter:
        return None
    return data


def _refresh_alert_market_ids() -> None:
    """Rebuild the set of market ids that have a live price alert (called
    once per poll cycle) so those markets get the short cache TTL."""
    ids: set[str] = set()
    for alerts in alerts_cache.values():
        for a in alerts:
            mid = a.get("market_id")
            if mid:
                ids.add(str(mid))
    _alert_market_ids.clear()
    _alert_market_ids.update(ids)


# How soon a market that /v1/positions reports as resolved, but whose own
# payload carries no winner yet, may be refetched again. The first sighting
# refreshes right away; while the market stays in that limbo the interval
# doubles up to MARKET_CACHE_TTL_S. market id -> (next_allowed_at, interval).
MARKET_RESOLVE_RECHECK_S = 30.0
_market_recheck: dict[str, tuple[float, float]] = {}


def _invalidate_resolved_markets(positions: list[dict]) -> None:
    """/v1/positions embeds a ``market`` object per position. When that copy
    says the market resolved but our cached /v1/markets/{id} payload has no
    winner yet, expire the cached entry so the next lookup refetches now
    rather than waiting for the (long) TTL — keeps 市场已结算 notices prompt
    even with a multi-minute market cache.

    Only the entry's timestamp is zeroed; the payload stays so the poll loop
    can keep rendering from it while the refresh is in flight. Trading can
    end hours or days before a winner is recorded, and a market sitting in
    that limbo is rechecked on a doubling interval instead of on every
    positions refresh of every wallet that holds it.
    """
    now = time.time()
    if len(_market_recheck) > MARKET_CACHE_MAX:
        _market_recheck.clear()
    for p in positions:
        nested = p.get("market")
        if not isinstance(nested, dict):
            continue
        mid = p.get("marketId") or nested.get("id")
        if not mid:
            continue
        key = str(mid)
        entry = market_cache.get(key)
        if entry is None or entry[2] or entry[0] <= 0:
            # Unknown, already settled, or already marked for a refresh.
            continue
        if not market_resolution(nested)[0]:
            continue
        recheck = _market_recheck.get(key)
        if recheck is not None and now < recheck[0]:
            continue
        interval = (
            MARKET_RESOLVE_RECHECK_S
            if recheck is None
            else min(recheck[1] * 2, max(MARKET_RESOLVE_RECHECK_S, MARKET_CACHE_TTL_S))
        )
        _market_recheck[key] = (now + interval, interval)
        market_cache[key] = (0.0, entry[1], False, entry[3])


def _market_cache_put(market_id, data: dict) -> None:
    key = str(market_id)
    if len(market_cache) >= MARKET_CACHE_MAX and key not in market_cache:
        # Evict the oldest ~10% in one pass so insertion stays cheap and the
        # cache can't grow without bound over months of uptime.
        for k in sorted(market_cache, key=lambda k: market_cache[k][0])[
            : MARKET_CACHE_MAX // 10
        ]:
            market_cache.pop(k, None)
            _market_recheck.pop(k, None)
    resolved, winning = market_resolution(data)
    terminal = bool(resolved and winning is not None)
    if terminal:
        _market_recheck.pop(key, None)
    # ±15% per-entry TTL jitter: see the market_cache comment.
    market_cache[key] = (time.time(), data, terminal, random.uniform(0.85, 1.15))


# Bounds concurrent /v1/markets/{id} refetches so a wallet holding dozens of
# markets doesn't burst-trigger the IP rate limit when its TTLs expire together.
_market_fetch_sem = asyncio.Semaphore(8)
# One request per market id however many callers want it: wallets polled in
# the same cycle (or a command racing the poll loop) share the fetch.
_market_inflight: dict[str, asyncio.Task] = {}
# After a failed fetch the id is left alone for a while — doubling per
# consecutive failure up to the cap — instead of being retried by every poll
# cycle; a delisted or erroring market used to cost one request per
# POLL_INTERVAL, forever. market id -> (retry_not_before, failures).
MARKET_FETCH_RETRY_S = 15.0
MARKET_FETCH_RETRY_MAX_S = 60.0
_market_retry: dict[str, tuple[float, int]] = {}


async def _refresh_market(session: aiohttp.ClientSession, key: str) -> dict:
    """One /v1/markets/{id} round-trip. Never raises: on failure the id goes
    on a short retry hold and the stale copy (better than dropping titles and
    slugs from every card) or an empty dict is returned."""
    url = f"{PREDICT_API}/v1/markets/{key}"
    retry_after: float | None = None
    try:
        async with _market_fetch_sem:
            started = time.monotonic()
            async with session.get(
                url,
                headers=_headers(),
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                _note_rate_limit_headers(resp.headers, "markets", started)
                if resp.status == 200:
                    _record_api("markets", "ok", started)
                    data = await resp.json()
                    if data.get("success"):
                        payload = data.get("data", {}) or {}
                        _market_cache_put(key, payload)
                        _market_retry.pop(key, None)
                        return payload
                elif resp.status == 429:
                    _record_api("markets", "429")
                    retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
                else:
                    _record_api("markets", "5xx" if resp.status >= 500 else "other")
    except asyncio.TimeoutError:
        _record_api("markets", "timeout")
    except Exception:
        _record_api("markets", "other")

    now = time.time()
    fails = _market_retry.get(key, (0.0, 0))[1] + 1
    hold = min(MARKET_FETCH_RETRY_S * (2 ** min(fails - 1, 8)), MARKET_FETCH_RETRY_MAX_S)
    if retry_after:
        hold = max(hold, min(retry_after, MARKET_FETCH_RETRY_MAX_S))
    if len(_market_retry) > MARKET_CACHE_MAX:
        for k in [k for k, v in _market_retry.items() if v[0] <= now]:
            _market_retry.pop(k, None)
    _market_retry[key] = (now + hold, fails)
    stale = _market_cache_get(key, allow_stale=True)
    return stale if stale is not None else {}


def _market_lookup(
    session: aiohttp.ClientSession, market_id, stale_ok: bool, now: float
):
    """Answer a market lookup from memory when possible.

    Returns the payload dict, or — when the caller has to wait for the
    network — the shared asyncio.Task that is fetching it.
    """
    key = market_id if type(market_id) is str else str(market_id)
    entry = market_cache.get(key)
    stale = None
    if entry is not None:
        fetched_at, data, terminal, jitter = entry
        if terminal:
            return data
        ttl = (
            MARKET_CACHE_ALERT_TTL_S
            if key in _alert_market_ids
            else MARKET_CACHE_TTL_S
        )
        if (now - fetched_at) <= ttl * jitter:
            return data
        stale = data
    hold = _market_retry.get(key)
    if hold is not None and now < hold[0]:
        # Failed moments ago: don't hammer it, serve what we have.
        return stale if stale is not None else {}
    task = _market_inflight.get(key)
    if task is None:
        task = asyncio.create_task(_refresh_market(session, key), name=f"market:{key}")
        _market_inflight[key] = task

        def _done(t: asyncio.Task, key: str = key) -> None:
            if _market_inflight.get(key) is t:
                del _market_inflight[key]

        task.add_done_callback(_done)
    if stale is not None and stale_ok:
        return stale
    return task


async def _fetch_markets(
    session: aiohttp.ClientSession,
    market_ids,
    *,
    stale_ok: bool = False,
    timeout: float | None = None,
) -> dict:
    """Resolve a batch of markets, keyed by the ids exactly as passed in.

    Cached entries are answered synchronously — no task, no await — and only
    genuine misses wait for the network (bounded by _market_fetch_sem).

    ``stale_ok=True`` is the poll loop's mode: an expired entry is returned
    as it is while its refresh runs in the background, so a slow or failing
    markets endpoint cannot hold up a fill alert (the refreshed payload is
    picked up on the next poll). Commands leave it off and wait for fresh
    data.

    ``timeout`` bounds the wait for the misses; a market that has not
    answered by then resolves to its stale copy (or ``{}``) while its fetch
    carries on and fills the cache for the next caller.
    """
    now = time.time()
    out: dict = {}
    waiting: list = []
    for mid in market_ids:
        if not mid or mid in out:
            continue
        found = _market_lookup(session, mid, stale_ok, now)
        out[mid] = found
        if not isinstance(found, dict):
            waiting.append(mid)
    if waiting:
        # asyncio.wait() never cancels what it waits on: the fetches are
        # shared, so neither a cancelled caller nor an expired timeout takes
        # them down for everyone else waiting on the same market.
        await asyncio.wait({out[mid] for mid in waiting}, timeout=timeout)
        for mid in waiting:
            task = out[mid]
            payload = None
            if task.done() and not task.cancelled() and task.exception() is None:
                payload = task.result()
            if not isinstance(payload, dict):
                payload = _market_cache_get(mid, allow_stale=True) or {}
            out[mid] = payload
    return out


async def fetch_market(
    session: aiohttp.ClientSession, market_id, *, stale_ok: bool = False
) -> dict:
    markets = await _fetch_markets(session, (market_id,), stale_ok=stale_ok)
    return markets.get(market_id, {})


async def fetch_order_matches(
    session: aiohttp.ClientSession,
    address: str,
    first: int = 20,
) -> list[dict] | RateLimited | None:
    url = f"{PREDICT_API}/v1/orders/matches"
    params = {
        "signerAddress": address,
        "first": str(first),
    }
    started = time.monotonic()
    try:
        async with session.get(
            url,
            params=params,
            headers=_headers(),
            timeout=aiohttp.ClientTimeout(total=12),
        ) as resp:
            _note_rate_limit_headers(resp.headers, "matches", started)
            if resp.status == 200:
                _record_api("matches", "ok", started)
                data = await resp.json()
                return data.get("data", []) if data.get("success") else []

            if resp.status == 429:
                _record_api("matches", "429")
                logger.warning(f"Orders matches API 429 (rate limited) for {address}")
                return RateLimited(_parse_retry_after(resp.headers.get("Retry-After")))

            label = "5xx" if resp.status >= 500 else "other"
            _record_api("matches", label)
            logger.warning(f"Orders matches API {resp.status} for {address}")
            return None
    except asyncio.TimeoutError:
        _record_api("matches", "timeout")
        logger.error(f"fetch_order_matches timeout for {address}")
        return None
    except Exception as e:
        _record_api("matches", "other")
        logger.error(f"fetch_order_matches error: {e}")
        return None


async def fetch_fill_feed(
    session: aiohttp.ClientSession,
    first: int = FEED_FIRST,
    after: str | None = None,
) -> tuple[list[dict], str | None] | RateLimited | int | None:
    """One page of the fill feed: the latest fills of all wallets, newest
    first (/v1/orders/matches without a wallet filter; ``after``: the cursor
    of the page before).

    Returns ``(fills, cursor of the next page or None)``; ``RateLimited`` on
    a 429; the HTTP status when the API refuses the request (200 when it
    answers without success); None when there was no usable answer."""
    params = {"first": str(first)}
    if after:
        params["after"] = after
    started = time.monotonic()
    try:
        async with session.get(
            f"{PREDICT_API}/v1/orders/matches",
            params=params,
            headers=_headers(),
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            # (The same endpoint, and the same quota, as a wallet's fills.)
            _note_rate_limit_headers(resp.headers, "matches", started)
            if resp.status == 200:
                body = await resp.json()
                fills = body.get("data") if isinstance(body, dict) else None
                if not isinstance(body, dict) or not body.get("success") or not isinstance(
                    fills, list
                ):
                    _record_api("feed", "other")
                    return 200
                _record_api("feed", "ok", started)
                cursor = body.get("cursor")
                return [m for m in fills if isinstance(m, dict)], (
                    str(cursor) if cursor else None
                )
            if resp.status == 429:
                _record_api("feed", "429")
                return RateLimited(_parse_retry_after(resp.headers.get("Retry-After")))
            if resp.status >= 500:
                _record_api("feed", "5xx")
                return None
            _record_api("feed", "other")
            return resp.status
    except asyncio.TimeoutError:
        _record_api("feed", "timeout")
        return None
    except (aiohttp.ClientError, ValueError, OSError) as e:
        _record_api("feed", "other")
        logger.debug("fetch_fill_feed error: %s", e)
        return None


async def _fetch_with_retry(fn, *args, on_retry=None, **kwargs):
    """Run a ``fetch_*`` helper up to ``CMD_FETCH_ATTEMPTS`` times.

    Retries on ``None`` (timeout / 5xx / network error) with a short backoff,
    and on ``RateLimited`` only when the server's Retry-After hint is short
    enough to simply wait out. The last result is returned unchanged so
    callers keep their existing ``None`` / ``RateLimited`` handling.

    ``on_retry(attempt, total)`` is awaited before each retry so the caller
    can tell the user we're still working instead of looking hung.
    """
    result = None
    for attempt in range(CMD_FETCH_ATTEMPTS):
        result = await fn(*args, **kwargs)
        if result is not None and not isinstance(result, RateLimited):
            return result
        if attempt == CMD_FETCH_ATTEMPTS - 1:
            break
        if isinstance(result, RateLimited):
            wait = result.retry_after_s
            # No hint (or a long one): hammering again just burns quota.
            if wait is None or wait > CMD_FETCH_MAX_RETRY_AFTER_S:
                break
            delay = max(wait, 0.5)
        else:
            delay = CMD_FETCH_BACKOFF_S[min(attempt, len(CMD_FETCH_BACKOFF_S) - 1)]
        if on_retry is not None:
            try:
                await on_retry(attempt + 2, CMD_FETCH_ATTEMPTS)
            except Exception:
                pass
        await asyncio.sleep(delay)
    return result


async def _speedtest_probe(
    session: aiohttp.ClientSession,
    address: str,
    endpoint: str = "matches",
    timeout_s: float = 12.0,
) -> tuple[str, float, float | None]:
    """Fire one request for /speedtest — the fills request polling sends, or
    with ``endpoint="positions"`` the positions one.

    Returns ``(label, latency_ms, retry_after_s)`` where label is one of
    ``"ok"``, ``"429"``, or ``"err"`` and the latency is the time to the
    response headers (as in ``api_latency``). Deliberately bypasses
    ``_record_api`` so synthetic load doesn't pollute the regular /apistatus
    counters.
    """
    if endpoint == "positions":
        url = f"{PREDICT_API}/v1/positions/{address}"
        params = {"first": str(POSITIONS_FETCH_LIMIT)}
    else:
        url = f"{PREDICT_API}/v1/orders/matches"
        params = {"signerAddress": address, "first": "20"}
    started = time.monotonic()
    try:
        async with session.get(
            url,
            params=params,
            headers=_headers(),
            timeout=aiohttp.ClientTimeout(total=timeout_s),
        ) as resp:
            elapsed_ms = (time.monotonic() - started) * 1000.0
            # (They do count against the API's quota, like any request.)
            _note_rate_limit_headers(resp.headers, endpoint, started)
            if resp.status == 200:
                # Drain the body so the connection can be reused.
                await resp.read()
                return ("ok", elapsed_ms, None)
            if resp.status == 429:
                retry = _parse_retry_after(resp.headers.get("Retry-After"))
                return ("429", elapsed_ms, retry)
            return ("err", elapsed_ms, None)
    except Exception:
        return ("err", (time.monotonic() - started) * 1000.0, None)


def get_lang(chat_id: int) -> str:
    return chat_lang.get(chat_id, "en")


def t(chat_id: int, key: str, **kwargs) -> str:
    lang = get_lang(chat_id)
    template = I18N.get(lang, I18N["en"]).get(key, I18N["en"].get(key, key))
    return template.format(**kwargs)

# ==================== Helpers ====================

_ADDR_RE = re.compile(r"0x[0-9a-fA-F]{40}")


def _is_wallet_addr(a: str) -> bool:
    """True for a well-formed 0x + 40 hex chars address. (The old check only
    looked at the prefix and the length, so any 42-char junk starting with
    "0x" was sent to the API and reported back as a fetch failure.)"""
    return isinstance(a, str) and _ADDR_RE.fullmatch(a) is not None


def resolve_addr(chat_id: int, arg: str) -> str | None:
    """Map a user-supplied argument to a canonical watched address.

    Accepts either the raw 0x address or a previously saved note/alias
    (case-insensitive match on either). Returns the canonical stored
    address, or ``None`` if nothing matched and the arg isn't a well-formed
    0x address.
    """
    if not arg:
        return None
    arg_lower = arg.lower().strip()
    wallets = watched.get(chat_id, {})
    for a, w in wallets.items():
        if a.lower() == arg_lower:
            return a
        if w.note and w.note.lower() == arg_lower:
            return a
    arg = arg.strip()
    if _is_wallet_addr(arg):
        return arg
    return None


def is_admin(chat_id: int) -> bool:
    return ADMIN_CHAT_ID is not None and int(chat_id) == ADMIN_CHAT_ID


def is_whitelisted(chat_id: int) -> bool:
    return int(chat_id) in whitelisted_chats


def watch_limit_for(chat_id: int) -> int:
    """How many addresses this chat is allowed to monitor."""
    if is_admin(chat_id) or is_whitelisted(chat_id):
        return WHITELIST_WATCH_LIMIT
    return DEFAULT_WATCH_LIMIT


def _watch_quota_exceeded(chat_id: int) -> bool:
    """True when this chat may not add another watch. Admin and whitelisted
    chats are exempt from the cap entirely."""
    if is_admin(chat_id) or is_whitelisted(chat_id):
        return False
    return len(watched.get(chat_id, {})) >= watch_limit_for(chat_id)


def watch_limit_message(chat_id: int) -> str:
    """Localized prompt shown when a chat tries to exceed its quota."""
    return t(
        chat_id,
        "watch_limit_hit",
        limit=DEFAULT_WATCH_LIMIT,
        upgrade_limit=WHITELIST_WATCH_LIMIT,
        code=INVITE_CODE,
        link=INVITE_LINK,
        contact=UPGRADE_CONTACT,
    )


def _extract_slug(*sources) -> str | None:
    """Return the first slug-like field found across the given market dicts.

    The API surfaces the slug under several names depending on endpoint and
    version; every caller wants the same preference order, so it lives here.
    """
    for d in sources:
        if not isinstance(d, dict):
            continue
        slug = (
            d.get("slug")
            or d.get("marketSlug")
            or d.get("categorySlug")
            or d.get("category_slug")
        )
        if slug:
            return slug
    return None


def market_url(market: dict | None) -> str | None:
    if not isinstance(market, dict):
        return None
    # predict.fun's public URL is /market/<slug>. The bare ``id`` field
    # (numeric or UUID) does NOT resolve to a market page — /market/1565
    # and /market/<uuid> both hit a placeholder/404 — so we omit the link
    # entirely when no slug-like field is available instead of producing a
    # link that 404s when the user taps it.
    slug = _extract_slug(market)
    if not slug:
        return None
    return f"{PREDICT_WEB_BASE.rstrip('/')}/{slug}?ref={quote(INVITE_CODE, safe='')}"


# Short connector words kept lowercase when reconstructing a title from a
# kebab-case slug (everything else is title-cased). Lossy but readable: the
# slug "bitcoin-200k-by-june-30-2026" comes back as "Bitcoin 200k by June
# 30 2026", which is much more informative than the bare "June 30, 2026"
# leaf the orders API sometimes hands us.
_SLUG_LOWERCASE_WORDS = {
    "a", "an", "and", "as", "at", "by", "for", "from", "in", "is", "of",
    "on", "or", "the", "to", "vs", "with",
}


def _slug_to_title(slug: str | None) -> str:
    """Turn a URL slug into a human-readable title.

    Returns "" for empty/None/numeric/UUID-ish inputs so callers can use it
    as an opportunistic fallback without worrying about leaking raw IDs as
    titles.
    """
    if not slug or not isinstance(slug, str):
        return ""
    s = slug.strip().strip("/")
    if not s or "/" in s or s.isdigit() or len(s) < 3:
        return ""
    parts = re.split(r"[-_]+", s)
    out: list[str] = []
    for i, p in enumerate(parts):
        if not p:
            continue
        if i > 0 and p.lower() in _SLUG_LOWERCASE_WORDS:
            out.append(p.lower())
        else:
            out.append(p[:1].upper() + p[1:])
    return " ".join(out)


def _resolve_title(market: dict | None, api_title: str | None) -> tuple[str, str]:
    """Return (primary_title, secondary_title) for a market.

    When the URL slug expands into something noticeably longer than the
    API title (i.e. the API title is a per-trade leaf like "June 30, 2026"
    and the slug encodes the parent question), promote the slug-derived
    text to the primary line and keep the API title as the secondary
    label. Otherwise use the API title as-is and leave the secondary
    empty so the renderer can suppress the redundant line.
    """
    primary = (api_title or "").strip()
    if not isinstance(market, dict):
        return primary, ""
    slug = _extract_slug(market)
    slug_title = _slug_to_title(slug if isinstance(slug, str) else None)
    if slug_title and len(slug_title) > len(primary) + 4:
        return slug_title, primary
    return primary, ""


def _relative_time(chat_id: int, ts: float) -> str:
    if not ts:
        return t(chat_id, "relt_never")
    delta = max(0, time.time() - ts)
    if delta < 10:
        return t(chat_id, "relt_just_now")
    if delta < 60:
        return t(chat_id, "relt_seconds", n=int(delta))
    if delta < 3600:
        return t(chat_id, "relt_minutes", n=int(delta / 60))
    if delta < 86400:
        return t(chat_id, "relt_hours", n=int(delta / 3600))
    return t(chat_id, "relt_days", n=int(delta / 86400))


def mark_price_cents(pos: dict, market: dict | None = None) -> float | None:
    """Return the current market (mark) price in cents for a position.

    Distinct from entry/avg price in `display_fields`, which is what the user
    paid. The mark price drives unrealized P&L and price-alert triggers.
    """
    market = market or {}
    outcome_obj = pos.get("outcome") if isinstance(pos.get("outcome"), dict) else {}
    market_obj = pos.get("market") if isinstance(pos.get("market"), dict) else {}

    raw = (
        pos.get("currentPrice")
        or outcome_obj.get("price")
        or outcome_obj.get("currentPrice")
    )
    if raw is None:
        idx = pos.get("outcomeIndex")
        if idx is None:
            idx = outcome_obj.get("index")
        if idx is not None:
            prices = (
                market_obj.get("outcomePrices")
                or market_obj.get("prices")
                or market.get("outcomePrices")
                or market.get("prices")
                or []
            )
            try:
                i = int(idx)
                if isinstance(prices, list) and 0 <= i < len(prices):
                    raw = prices[i]
            except (ValueError, TypeError):
                pass

    return _norm_price_to_cents(raw)


def pnl_of(pos: dict, market: dict | None = None) -> tuple[float | None, float | None, float | None]:
    """Compute unrealized PnL for a position.

    Returns ``(pnl_usd, pnl_pct, mark_price_cents)``. Any component can be
    ``None`` when the underlying data is missing (no mark price, zero entry).
    """
    shares_num = _norm_amount_to_shares(
        pos.get("shares") or pos.get("quantity") or pos.get("amount")
    )
    if not shares_num or shares_num <= 0:
        return None, None, None

    # Re-use the same entry-price resolution as display_fields so PnL is
    # computed against the user's cost basis, not the live mark.
    _, _, _, entry_text = display_fields(pos, market)
    try:
        entry_c = float(entry_text)
    except (ValueError, TypeError):
        entry_c = None

    mark_c = mark_price_cents(pos, market)
    if entry_c is None or mark_c is None:
        return None, None, mark_c

    pnl_usd = shares_num * (mark_c - entry_c) / 100
    pnl_pct = ((mark_c - entry_c) / entry_c * 100) if entry_c > 0 else None
    return pnl_usd, pnl_pct, mark_c


def market_resolution(market: dict | None) -> tuple[bool, int | None]:
    """Detect whether a market is resolved and, if so, which outcome won.

    Returns ``(is_resolved, winning_index_or_None)``.
    """
    if not isinstance(market, dict):
        return False, None
    status = str(market.get("status") or market.get("state") or "").lower()
    resolved = bool(market.get("resolved")) or status in ("resolved", "closed", "settled")
    winning = market.get("resolvedOutcome")
    if winning is None:
        winning = market.get("winningOutcome")
    if winning is None:
        winning = market.get("winningOutcomeIndex")
    try:
        winning_idx = int(winning) if winning is not None else None
    except (ValueError, TypeError):
        winning_idx = None
    return resolved, winning_idx


def consolidate_fills(matches: list[dict], address: str | None = None) -> list[dict]:
    """Merge partial fills of the same order into a single synthetic entry.

    Predict.fun can report a single user order as several separate matches
    (taker side partial fills). Displaying each as its own notification is
    noisy, so we collapse them into one entry summed across amounts. When
    ``address`` is provided we also sum just the user's own side amount —
    that's the figure the user cares about when they're a maker on a
    multi-maker fill (where the top-level ``amountFilled`` reflects the
    taker's full order, not our wallet's portion).
    """
    groups: dict[str, list[dict]] = {}
    order: list[str] = []
    for m in matches:
        taker = m.get("taker") if isinstance(m.get("taker"), dict) else {}
        key = (
            m.get("orderHash")
            or taker.get("orderHash")
            or m.get("transactionHash")
            or match_key(m)
        )
        key = str(key)
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(m)

    result = []
    for key in order:
        parts = groups[key]
        if len(parts) == 1:
            single = parts[0]
            ts = _executed_ts(single)
            if ts is not None:
                single = dict(single)
                single["_latest_executed_ts"] = ts
            result.append(single)
            continue
        merged = dict(parts[0])
        shares_sum = 0.0
        taker_sum = 0.0
        maker_sum = 0.0
        user_sum = 0.0
        user_seen = False
        latest_ts: float | None = None
        for p in parts:
            s = _norm_amount_to_shares(p.get("amountFilled"))
            t_ = _norm_amount_to_shares(p.get("takerAmountFilled"))
            ma = _norm_amount_to_shares(p.get("makerAmountFilled"))
            if s is not None:
                shares_sum += s
            if t_ is not None:
                taker_sum += t_
            if ma is not None:
                maker_sum += ma
            if address:
                ours = _pick_user_side(p, address)
                u = _norm_amount_to_shares(ours.get("amount"))
                if u is not None:
                    user_sum += u
                    user_seen = True
            ts = _executed_ts(p)
            if ts is not None and (latest_ts is None or ts > latest_ts):
                latest_ts = ts
        # Store merged amounts as pre-scaled floats so _norm_amount_to_shares
        # leaves them unchanged downstream.
        merged["amountFilled"] = shares_sum
        merged["takerAmountFilled"] = taker_sum
        merged["makerAmountFilled"] = maker_sum
        if user_seen:
            merged["_user_amount_filled"] = user_sum
        if latest_ts is not None:
            merged["_latest_executed_ts"] = latest_ts
        merged["_merged_count"] = len(parts)
        result.append(merged)
    return result


# ==================== Diff ====================

def pos_key(pos: dict) -> str:
    market_obj = pos.get("market") if isinstance(pos.get("market"), dict) else {}
    outcome_obj = pos.get("outcome") if isinstance(pos.get("outcome"), dict) else {}
    market_id = pos.get("marketId") or market_obj.get("id") or ""
    outcome_index = pos.get("outcomeIndex")
    if outcome_index is None:
        outcome_index = outcome_obj.get("index", "")
    return f"{market_id}_{outcome_index}"


def pos_size(pos: dict) -> float | None:
    """Return current share count for a position, normalized to a float."""
    return _norm_amount_to_shares(pos.get("shares") or pos.get("quantity") or pos.get("amount"))


def _coerce_snapshot_value(v):
    """Legacy snapshots stored md5 hashes (strings); new ones store share counts (floats).

    Returns a float for new-style entries, or None for legacy/unknown entries so
    the first poll after an upgrade silently migrates without spamming the chat.
    """
    if isinstance(v, (int, float)):
        return float(v)
    return None


def diff_positions(
    old: dict,
    new_list: list[dict],
    threshold_pct: float = 0.0,
):
    """Compute added/changed/closed positions.

    For ``changed`` entries we return ``(position, previous_shares)`` so the
    notification can display the delta (e.g. "5 → 12"). ``previous_shares`` is
    ``None`` when migrating from the legacy hash-based snapshot.

    ``threshold_pct`` (0–100) suppresses small share-count changes: a change
    that represents less than this percent of the previous size won't be
    reported. ``0`` disables the filter (default).
    """
    added: list[dict] = []
    changed: list[tuple[dict, float | None]] = []
    closed: list[str] = []

    new_map = {pos_key(p): pos_size(p) for p in new_list}

    for p in new_list:
        k = pos_key(p)
        if k not in old:
            added.append(p)
            continue
        old_val = _coerce_snapshot_value(old[k])
        new_val = new_map[k]
        if old_val is None:
            # Legacy snapshot — refresh silently without a notification.
            continue
        if new_val is None:
            continue
        if abs(new_val - old_val) <= 1e-9:
            continue
        if threshold_pct and old_val:
            rel = abs(new_val - old_val) / abs(old_val) * 100.0
            if rel < threshold_pct:
                continue
        changed.append((p, old_val))

    for k in old:
        if k not in new_map:
            closed.append(k)

    return added, changed, closed

# ==================== Format ====================

def fmt_addr(addr: str) -> str:
    return f"{addr[:6]}…{addr[-4:]}"


def _safe_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _pos_cost_usd(pos: dict) -> float | None:
    """Total USD cost the API recorded for a position, under any of the
    field names it has used over time. None when no cost field is present."""
    return _safe_float(
        pos.get("costUsd")
        or pos.get("cost_usd")
        or pos.get("totalCost")
        or pos.get("totalCostUsd")
        or pos.get("initialValue")
        or pos.get("initialValueUsd")
    )


def _norm_price_to_cents(price):
    p = _safe_float(price)
    if p is None:
        return None
    # predict.fun returns prices as 18-decimal probability fractions
    # (e.g. 2000000000000000 → 0.002 → 0.2¢). Decimal-string prices
    # like "0.002" or "0.997" skip the scaling step and go straight to ×100.
    if abs(p) >= 1e6:
        p = p / 1e18
    if 0 <= p <= 1:
        p = p * 100
    return p


def _norm_amount_to_shares(amount):
    a = _safe_float(amount)
    if a is None:
        return None
    # API may return token amount as wei string.
    if abs(a) > 1e9:
        a = a / 1e18
    return a


def _fmt_num(v, digits=4):
    if v is None:
        return "?"
    s = f"{v:.{digits}f}".rstrip("0").rstrip(".")
    return s if s else "0"


def _fmt_shares(v) -> str:
    """Share count with scale-adaptive precision.

    Large holdings don't need four decimals — "76,422" reads cleaner than
    "76421.9982". Mid-range fills cap at 2 decimals so "5.5556" renders as
    "5.56", and only sub-share dust keeps four decimals so "0.0123" stays
    distinguishable from "0.0124".
    """
    if v is None:
        return "?"
    try:
        f = float(v)
    except (TypeError, ValueError):
        return "?"
    if abs(f) >= 1000:
        return f"{f:,.0f}"
    if abs(f) >= 100:
        return f"{f:,.1f}".rstrip("0").rstrip(".")
    if abs(f) >= 1:
        return _fmt_num(f, digits=2)
    return _fmt_num(f, digits=4)


def _executed_ts(match: dict) -> float | None:
    """Best-effort UTC seconds for when the match cleared on-chain.

    The matches API has used both ISO-8601 strings and unix epochs (seconds
    or milliseconds) over time, so we sniff the type and rescale ms → s.
    Falls back to ``None`` when the field is missing or unparseable so
    callers can hide the latency line instead of showing "?".
    """
    raw = (
        match.get("_latest_executed_ts")
        or match.get("executedAt")
        or match.get("executed_at")
        or match.get("matchedAt")
        or match.get("createdAt")
    )
    if raw is None:
        return None
    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
    elif isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            v = float(s)
        except ValueError:
            try:
                return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
            except (ValueError, TypeError):
                return None
    else:
        return None
    # Heuristic: epoch ms vs s. 1e12 ≈ year 33658 in seconds, so anything
    # above is millisecond-scale.
    return v / 1000.0 if v > 1e12 else v


def _fmt_delay(seconds: float) -> str:
    """Render a positive duration into a compact unit-suffixed string."""
    if seconds is None:
        return "?"
    s = max(0.0, float(seconds))
    if s < 60:
        return f"{s:.0f}s"
    if s < 3600:
        return f"{s / 60:.0f}m"
    if s < 86400:
        return f"{s / 3600:.1f}h"
    return f"{s / 86400:.1f}d"


def display_fields(pos: dict, market: dict | None = None) -> tuple[str, str, str, str]:
    market = market or {}
    market_obj = pos.get("market") if isinstance(pos.get("market"), dict) else {}
    outcome_obj = pos.get("outcome") if isinstance(pos.get("outcome"), dict) else {}
    market_id = pos.get("marketId") or market_obj.get("id") or market.get("id") or "?"

    title = (
        pos.get("title")
        or market_obj.get("title")
        or market_obj.get("question")
        or market.get("title")
        or market.get("question")
        or market_id
    )

    outcome = pos.get("outcomeName") or outcome_obj.get("name") or outcome_obj.get("title")
    idx = pos.get("outcomeIndex")
    if idx is None:
        idx = outcome_obj.get("index")

    if outcome in (None, "") and idx is not None:
        outcomes = (
            market_obj.get("outcomes")
            or market_obj.get("outcomeNames")
            or market.get("outcomes")
            or market.get("outcomeNames")
            or []
        )
        try:
            i = int(idx)
            if isinstance(outcomes, list) and 0 <= i < len(outcomes):
                o = outcomes[i]
                outcome = o.get("name") if isinstance(o, dict) else str(o)
        except (ValueError, TypeError):
            pass
    if outcome in (None, ""):
        outcome = str(idx if idx is not None else "?")

    shares_num = _norm_amount_to_shares(pos.get("shares") or pos.get("quantity") or pos.get("amount"))
    shares = _fmt_num(shares_num, digits=4) if shares_num is not None else "0"

    # Prefer the user's entry/average cost basis over the current mark price.
    # Position-change notifications are about what the watched wallet did, so
    # "价值" should reflect what they actually spent on those shares rather
    # than today's market quote (which may have already drifted).
    price_raw = (
        pos.get("avgPrice")
        or pos.get("averagePrice")
        or pos.get("entryPrice")
        or pos.get("avgEntryPrice")
        or pos.get("costBasis")
    )
    price_c = _norm_price_to_cents(price_raw)

    # If no explicit entry/avg field is available, derive the cost basis from
    # the USD cost recorded for the position. Done before falling back to the
    # current mark price so 总持仓 reflects what the wallet actually paid,
    # not the (possibly drifted) market quote.
    if price_c is None:
        cost_usd = _pos_cost_usd(pos)
        if cost_usd is not None and shares_num and shares_num > 0:
            price_c = cost_usd / shares_num * 100

    # Mark-price fallbacks — only used when neither an explicit cost-basis
    # field nor a USD cost total is available from the API.
    if price_c is None:
        mark_raw = pos.get("currentPrice") or outcome_obj.get("price")
        if mark_raw is None and idx is not None:
            prices = (
                market_obj.get("outcomePrices")
                or market_obj.get("prices")
                or market.get("outcomePrices")
                or market.get("prices")
                or []
            )
            try:
                i = int(idx)
                if isinstance(prices, list) and 0 <= i < len(prices):
                    mark_raw = prices[i]
            except (ValueError, TypeError):
                pass
        price_c = _norm_price_to_cents(mark_raw)

    # Last-resort: derive from a generic USD value field (may be mark value
    # rather than cost). Accepted only when every other signal is missing so
    # we at least render *something* instead of "?".
    if price_c is None:
        value_usd = _safe_float(pos.get("valueUsd") or pos.get("value_usd"))
        if value_usd is not None and shares_num and shares_num > 0:
            price_c = value_usd / shares_num * 100

    price = f"{price_c:.2f}" if price_c is not None else "?"
    return title, outcome, shares, price


def _html_escape(s) -> str:
    if not isinstance(s, str):
        s = "" if s is None else str(s)
    return (
        s
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def _title_html(title: str, market: dict | None) -> str:
    """Render a market title, turning it into a hyperlink when possible."""
    safe_title = _html_escape(title or "?")
    url = market_url(market)
    if url:
        return f'<a href="{_html_escape(url)}">{safe_title}</a>'
    return safe_title


def _title_cache_entry(pos: dict, market: dict | None = None) -> dict:
    """Build the per-position cache record used for 已平仓 notifications.

    Stores title + outcome + slug so the 已平仓 card can still render the
    outcome label and a clickable market link after the position disappears
    from /v1/positions.
    """
    title, outcome, _, _ = display_fields(pos, market or {})
    combined = market or pos.get("_market") or {}
    nested = pos.get("market") if isinstance(pos.get("market"), dict) else {}
    slug = _extract_slug(combined, nested)
    return {
        "title": (title or "")[:80],
        "outcome": outcome or "",
        "slug": slug,
    }


def _pnl_line(chat_id: int, pnl_usd: float | None, pnl_pct: float | None) -> str:
    if pnl_usd is None or pnl_pct is None:
        return ""
    arrow = "🟢" if pnl_usd > 0 else ("🔴" if pnl_usd < 0 else "⚪")
    sign = "+" if pnl_usd >= 0 else "−"
    return (
        f"\n📈 {t(chat_id, 'label_pnl')}: {arrow} "
        f"<b>{sign}${abs(pnl_usd):,.2f}</b> ({sign}{abs(pnl_pct):.2f}%)"
    )


def fmt_pos(
    pos: dict,
    label: str,
    chat_id: int,
    market: dict | None = None,
    prev_shares: float | None = None,
    match: dict | None = None,
) -> str:
    title, outcome, shares, avg = display_fields(pos, market)

    # Use the API's own USD cost when exposed — avoids drift from rounding
    # `avg` to 2dp when the real avg has more precision (e.g. 0.333…¢).
    cost_usd_raw = _pos_cost_usd(pos)
    if cost_usd_raw is not None:
        val = f"${cost_usd_raw:,.2f}"
    else:
        try:
            # avg is in cents, convert to USD.
            val = f"${float(shares) * float(avg) / 100:,.2f}"
        except (ValueError, TypeError):
            val = "N/A"

    emojis = {
        "added": t(chat_id, "fmt_new"),
        "changed": t(chat_id, "fmt_changed"),
        "closed": t(chat_id, "fmt_closed"),
    }
    emoji = emojis.get(label, "📊")

    # When the size changed, surface the delta so the user can see whether the
    # wallet added to or trimmed an existing position.
    try:
        new_num = float(shares)
    except (ValueError, TypeError):
        new_num = None
    shares_disp = _fmt_shares(new_num) if new_num is not None else shares
    size_line = f"💹 {t(chat_id, 'label_size')}: <code>{shares_disp}</code> {t(chat_id, 'shares_unit')} @ <code>{avg}c</code>"
    if label == "changed" and prev_shares is not None and new_num is not None:
        delta = new_num - prev_shares
        arrow = "▲" if delta > 0 else ("▼" if delta < 0 else "=")
        prev_text = _fmt_shares(prev_shares)
        delta_text = _fmt_shares(abs(delta))
        size_line = (
            f"💹 {t(chat_id, 'label_size')}: <code>{prev_text}</code> → "
            f"<code>{shares_disp}</code> {t(chat_id, 'shares_unit')} "
            f"({arrow}{delta_text}) @ <code>{avg}c</code>"
        )

    combined_market = market or pos.get("_market")
    # Fall back to the position's nested ``market`` dict so the title link
    # still renders when /v1/markets/{id} returned nothing (empty _market).
    nested_market = pos.get("market") if isinstance(pos.get("market"), dict) else {}
    if isinstance(combined_market, dict):
        link_market = {**nested_market, **combined_market}
    else:
        link_market = nested_market
    pnl_usd, pnl_pct, _ = pnl_of(pos, combined_market)
    pnl_line = _pnl_line(chat_id, pnl_usd, pnl_pct) if label != "closed" else ""

    tx_line = ""
    if match:
        tx = match.get("transactionHash")
        if isinstance(tx, str) and tx.startswith("0x"):
            tx_url = _html_escape(f"{TX_EXPLORER_BASE.rstrip('/')}/{tx}")
            tx_line = f'\n🔗 <a href="{tx_url}">{t(chat_id, "view_tx")}</a>'

    # Slug-derived parent title fallback: same logic as fmt_match — when
    # the API hands us a leaf label like "June 30, 2026", the URL slug
    # ("bitcoin-200k-by-june-30-2026") is the only place the parent
    # question survives, so promote it.
    primary_title, slug_secondary = _resolve_title(link_market, title)
    sub_line = ""
    if slug_secondary:
        sub_norm = slug_secondary.strip()
        if (
            sub_norm
            and sub_norm != (primary_title or "").strip()
            and sub_norm.lower() != (outcome or "").strip().lower()
        ):
            sub_line = f"\n↳ <b>{_html_escape(sub_norm)}</b> — {_html_escape(outcome)}"
    return (
        f"{emoji} <b>{_title_html(primary_title, link_market)}</b>{sub_line}\n"
        f"✅ <b>{_html_escape(outcome)}</b>\n"
        f"{size_line}\n"
        f"💰 {t(chat_id, 'label_value')}: <b>{val}</b>"
        f"{pnl_line}"
        f"{tx_line}"
    )


def fmt_resolution(
    chat_id: int,
    market: dict | None,
    winning_outcome: int | None,
    held_outcome: int | None,
) -> str:
    title = "?"
    if isinstance(market, dict):
        title = market.get("title") or market.get("question") or market.get("id") or "?"
    outcomes = []
    if isinstance(market, dict):
        outcomes = market.get("outcomes") or market.get("outcomeNames") or []

    def _outcome_name(idx):
        if idx is None:
            return "?"
        try:
            i = int(idx)
            if isinstance(outcomes, list) and 0 <= i < len(outcomes):
                o = outcomes[i]
                return o.get("name") if isinstance(o, dict) else str(o)
        except (ValueError, TypeError):
            pass
        return str(idx)

    winner = _outcome_name(winning_outcome)
    verdict = ""
    if held_outcome is not None and winning_outcome is not None:
        if int(held_outcome) == int(winning_outcome):
            verdict = f"\n{t(chat_id, 'resolve_win')}"
        else:
            verdict = f"\n{t(chat_id, 'resolve_lose')}"
    return (
        f"🏁 <b>{_title_html(title, market)}</b>\n"
        f"{t(chat_id, 'label_resolve_outcome')}: <b>{_html_escape(winner)}</b>"
        f"{verdict}"
    )


def _position_value_usd(p: dict) -> float:
    """Notional USD value of a position (shares × price), 0.0 when unknown.

    Uses the same nested+fetched market merge as the row renderer so the
    grand total matches the sum of the displayed rows.
    """
    nested = p.get("market") if isinstance(p.get("market"), dict) else {}
    fetched = p.get("_market") if isinstance(p.get("_market"), dict) else {}
    _, _, shares, price = display_fields(p, {**nested, **fetched})
    try:
        return float(shares) * float(price) / 100
    except (ValueError, TypeError):
        return 0.0


def _visible_positions(positions: list[dict]) -> list[dict]:
    """Drop dust positions worth less than POS_MIN_VALUE_USD.

    Keeps the /pos count, total and list focused on meaningful holdings.
    A floor of 0 keeps everything.
    """
    if POS_MIN_VALUE_USD <= 0:
        return list(positions)
    return [p for p in positions if _position_value_usd(p) >= POS_MIN_VALUE_USD]


def _sort_positions(positions: list[dict], sort_key: str) -> list[dict]:
    def _size(p):
        s = pos_size(p)
        return s if s is not None else 0.0

    def _title(p):
        title, _, _, _ = display_fields(p, p.get("_market"))
        return (title or "").lower()

    if sort_key == "size":
        return sorted(positions, key=_size, reverse=True)
    if sort_key == "alpha":
        return sorted(positions, key=_title)
    # Default: sort by notional value descending.
    return sorted(positions, key=_position_value_usd, reverse=True)


def fmt_summary(
    positions: list[dict],
    chat_id: int,
    sort_key: str = "value",
    include_portfolio: bool = False,
    page: int = 0,
) -> str:
    """Render the positions summary for one page.

    ``positions`` is expected to already be filtered to the holdings worth
    showing (see ``_visible_positions``). The header count, grand total and
    P&L are computed across the full filtered set; only the per-row list is
    sliced to ``page`` (``POS_PAGE_SIZE`` rows each).
    """
    if not positions:
        return t(chat_id, "fmt_no_positions")

    ordered = _sort_positions(positions, sort_key)

    # Grand totals span every (filtered) position, not just the current page,
    # so the header stays accurate as the user flips through pages.
    total = 0.0
    total_pnl = 0.0
    total_pnl_known = False
    largest_val = 0.0
    largest_title = ""
    for p in ordered:
        v = _position_value_usd(p)
        total += v
        if v > largest_val:
            largest_val = v
            title, _, _, _ = display_fields(p, p.get("_market"))
            largest_title = (title or "")[:40]
        pnl_usd, _, _ = pnl_of(p, p.get("_market"))
        if pnl_usd is not None:
            total_pnl += pnl_usd
            total_pnl_known = True

    total_pages = max(1, (len(ordered) + POS_PAGE_SIZE - 1) // POS_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    chunk = ordered[page * POS_PAGE_SIZE : (page + 1) * POS_PAGE_SIZE]

    lines = []
    for p in chunk:
        # Merge the position's nested market (returned by /v1/positions)
        # with the cached /v1/markets/{id} payload so the title link still
        # finds a slug when the markets call failed or returned a stub. The
        # cached payload wins on conflict — it's the canonical record.
        nested_market = p.get("market") if isinstance(p.get("market"), dict) else {}
        fetched_market = p.get("_market") if isinstance(p.get("_market"), dict) else {}
        link_market = {**nested_market, **fetched_market}
        title, outcome, shares, price = display_fields(p, link_market)
        title = str(title)[:40]
        outcome = _html_escape(outcome)
        title_html = _title_html(title, link_market)
        pnl_usd, pnl_pct, _ = pnl_of(p, link_market)

        try:
            # price is in cents, convert to USD.
            v = float(shares) * float(price) / 100
            pnl_tail = ""
            if pnl_usd is not None and pnl_pct is not None:
                sign = "+" if pnl_usd >= 0 else "−"
                arrow = "🟢" if pnl_usd > 0 else ("🔴" if pnl_usd < 0 else "⚪")
                pnl_tail = f"  {arrow} {sign}${abs(pnl_usd):,.2f} ({sign}{abs(pnl_pct):.2f}%)"
            lines.append(f"• {outcome} | {shares} @ {price}c = ${v:,.2f}{pnl_tail}\n  {title_html}")
        except (ValueError, TypeError):
            lines.append(f"• {outcome} | {shares} @ {price}c\n  {title_html}")

    header = t(chat_id, "fmt_positions_header", count=len(ordered), total=total)
    if total_pnl_known:
        sign = "+" if total_pnl >= 0 else "−"
        arrow = "🟢" if total_pnl > 0 else ("🔴" if total_pnl < 0 else "⚪")
        header += f"{t(chat_id, 'label_total_pnl')}: {arrow} <b>{sign}${abs(total_pnl):,.2f}</b>\n\n"

    if include_portfolio and largest_title:
        header += (
            f"{t(chat_id, 'label_largest_pos')}: <b>{_html_escape(largest_title)}</b> "
            f"(${largest_val:,.2f})\n\n"
        )

    sort_label = t(chat_id, f"sort_{sort_key}")
    header += f"<i>{t(chat_id, 'label_sorted_by')}: {sort_label}</i>"
    if total_pages > 1:
        header += f"  ·  {t(chat_id, 'list_page_indicator', page=page + 1, total=total_pages)}"
    header += "\n\n"

    return header + "\n\n".join(lines)


def match_key(match: dict) -> str:
    tx = match.get("transactionHash", "")
    executed_at = match.get("executedAt", "")
    amount = str(match.get("amountFilled", ""))
    return f"{tx}:{executed_at}:{amount}"


def _match_history(matches: list[dict]) -> dict[str, None]:
    """Seen-fills history for a wallet that is being added: the fills the
    API returns right now (newest first), stored oldest first."""
    return dict.fromkeys(match_key(m) for m in reversed(matches))


def _side_text(side: str, chat_id: int) -> str:
    s = (side or "").lower()
    if s == "bid":
        return t(chat_id, "side_bid")
    if s == "ask":
        return t(chat_id, "side_ask")
    return side or "?"


def _position_lookup_key(market_id, outcome_index) -> str:
    return f"{market_id or ''}_{outcome_index if outcome_index is not None else ''}"


def _pick_user_side(match: dict, address: str | None) -> dict:
    """Return the side (maker entry or taker) belonging to ``address``.

    predict.fun's matches API reports each fill with two complementary
    sides — our user is usually the maker (listed in ``makers[]``) but can
    also be the taker. For neg-risk markets, the two sides can even hold
    different outcomes (user sells Yes at 0.3¢ while counter-taker sells No
    at 99.7¢ and they merge). We must identify OUR side by ``signer`` so the
    quoteType/outcome/price reflect the user's actual trade — not the
    complementary leg.

    Falls back to the taker when no address is provided or no side matches,
    preserving the pre-fix behavior as a safety net.
    """
    taker = match.get("taker") if isinstance(match.get("taker"), dict) else {}
    makers = match.get("makers") if isinstance(match.get("makers"), list) else []
    if address:
        addr_lower = address.lower()
        for m in makers:
            if not isinstance(m, dict):
                continue
            if str(m.get("signer") or "").lower() == addr_lower:
                return m
        if str(taker.get("signer") or "").lower() == addr_lower:
            return taker
    # No match — fall back to taker, or first maker if taker missing.
    if taker:
        return taker
    return makers[0] if makers and isinstance(makers[0], dict) else {}


def _fill_usd_value(match: dict, address: str | None) -> float | None:
    """USD notional of a fill from the user's perspective.

    Mirrors the shares × price math inside ``fmt_match`` so the poll loop can
    cheaply filter dust fills before formatting.
    """
    our_side = _pick_user_side(match, address)
    shares = _norm_amount_to_shares(match.get("amountFilled"))
    if shares is None:
        shares = _norm_amount_to_shares(our_side.get("amount"))
    price_c = _norm_price_to_cents(our_side.get("price"))
    if price_c is None:
        price_c = _norm_price_to_cents(match.get("priceExecuted"))
    if shares is None or price_c is None:
        return None
    return shares * price_c / 100


def _match_market_view(match: dict) -> dict:
    """Return the best market dict for a trade record.

    The orders API returns two shapes depending on endpoint/version: a nested
    ``match["market"]`` dict (carrying an id plus sometimes a parent question
    like "Metamask FDV above ___ one day after launch?") and/or flat per-trade
    fields ``market_id`` / ``market_title`` / ``category_slug``. The flat
    ``market_title`` is the specific item the trade was against (e.g. "Chelsea"
    or "$700M") — useful, but ambiguous on its own when the parent question
    isn't visible. We keep both: ``title`` carries the nested/parent text and
    ``_sub_title`` carries the per-trade label so renderers can show full
    context (matching the "<parent> — <sub>" style users see elsewhere).
    Falls back to the flat title when nothing nested is available, so
    rendering still works when /v1/markets/{id} hasn't been merged in yet.
    Never mutates input.
    """
    nested = match.get("market") if isinstance(match.get("market"), dict) else {}
    out = dict(nested)
    flat_id = match.get("market_id")
    if flat_id is not None and not out.get("id"):
        out["id"] = flat_id
    flat_title = match.get("market_title")
    if flat_title:
        out["_sub_title"] = flat_title
        if not out.get("title"):
            out["title"] = flat_title
    flat_slug = match.get("category_slug") or match.get("categorySlug")
    if flat_slug:
        out["slug"] = flat_slug
    return out


def _match_market_id(match: dict):
    """The id ``_match_market_view(match)`` would report, without building
    the merged dict (the poll loop asks for every match on every cycle)."""
    nested = match.get("market")
    if isinstance(nested, dict):
        mid = nested.get("id")
        if mid:
            return mid
    return match.get("market_id")


def _backfill_match_market(m: dict, fresh: dict | None) -> None:
    """Fold the flat match fields and the cached /v1/markets/{id} payload into
    ``m["market"]`` so downstream helpers (title, slug, URL) see the richest
    possible dict regardless of which API shape the upstream returned.

    Prefers the parent question from /v1/markets/{id} for the main title while
    preserving the per-trade label as ``_sub_title`` for the secondary line.
    """
    view = _match_market_view(m)
    merged = {**view, **(fresh or {})}
    if view.get("_sub_title"):
        merged["_sub_title"] = view["_sub_title"]
    if not merged.get("title") and view.get("title"):
        merged["title"] = view["title"]
    if view.get("slug"):
        merged["slug"] = view["slug"]
    if merged:
        m["market"] = merged


def _fill_market_outcome_key(match: dict, address: str | None = None) -> str | None:
    """Stable ``marketId_outcomeIndex`` key to match fills against positions.

    With ``address`` the outcome is taken from that wallet's own side of the
    match: on neg-risk markets the two sides of one fill can hold different
    outcomes, and keying by the taker's would point at a position the
    watched wallet doesn't hold. Falls back to the taker / first maker.
    """
    market_id = _match_market_id(match) or ""
    taker = match.get("taker") if isinstance(match.get("taker"), dict) else {}
    outcome_obj = None
    if address:
        ours = _pick_user_side(match, address)
        if isinstance(ours.get("outcome"), dict):
            outcome_obj = ours["outcome"]
    if outcome_obj is not None:
        pass
    elif isinstance(taker.get("outcome"), dict):
        outcome_obj = taker["outcome"]
    else:
        makers = match.get("makers") if isinstance(match.get("makers"), list) else []
        for m in makers:
            if isinstance(m, dict) and isinstance(m.get("outcome"), dict):
                outcome_obj = m["outcome"]
                break
    idx = outcome_obj.get("index") if outcome_obj else None
    if not market_id and idx is None:
        return None
    return _position_lookup_key(market_id, idx)


def fmt_match(
    match: dict,
    chat_id: int,
    positions_by_key: dict | None = None,
    address: str | None = None,
) -> str:
    market = _match_market_view(match)

    our_side = _pick_user_side(match, address)
    outcome_obj = our_side.get("outcome") if isinstance(our_side.get("outcome"), dict) else {}

    title = market.get("title") or market.get("question") or str(market.get("id", "?"))
    outcome = (
        outcome_obj.get("name")
        or match.get("outcome_name")
        or match.get("outcomeName")
        or "?"
    )
    quote_type = (our_side.get("quoteType") or "").lower()
    side = _side_text(our_side.get("quoteType", "?"), chat_id)
    # Color the side to match the rest of the UI (🟢 gain / 🔴 loss). Bid adds
    # exposure so it mirrors "new position green"; ask reduces it like "closed
    # red". Falls back to a neutral marker for unknown quoteTypes.
    side_emoji = "🟢" if quote_type == "bid" else ("🔴" if quote_type == "ask" else "⚪")
    # Prefer the user's own filled amount: ``_user_amount_filled`` is the
    # summed maker-side amount across consolidated parts (set by
    # consolidate_fills when address is known); ``our_side.amount`` is this
    # match's user portion. Both ignore the unrelated counterparties that
    # share the same multi-maker fill, so we don't overcount when the wallet
    # is one of N makers. ``match.amountFilled`` is the taker's full order
    # total — kept only as a last-resort fallback when neither side carries
    # an amount.
    shares = _norm_amount_to_shares(match.get("_user_amount_filled"))
    if shares is None:
        shares = _norm_amount_to_shares(our_side.get("amount"))
    if shares is None:
        shares = _norm_amount_to_shares(match.get("amountFilled"))
    shares_text = _fmt_shares(shares)

    # Price/value come directly from the user's own side entry. ``price`` is
    # an 18-decimal probability fraction (e.g. 2000000000000000 → 0.002 →
    # 0.2¢). Value is shares × price — what the user paid (Bid) or received
    # (Ask), before fees.
    price_c = _norm_price_to_cents(our_side.get("price"))
    if price_c is None:
        # Very old cached fills without a side.price still fall back to the
        # top-level priceExecuted, which always reflects the taker's price.
        price_c = _norm_price_to_cents(match.get("priceExecuted"))
    fill_value_usd = None
    if shares is not None and price_c is not None:
        fill_value_usd = shares * price_c / 100
        value_text = f"${fill_value_usd:,.2f}"
    else:
        value_text = "N/A"

    price_text = f"{price_c:.2f}" if price_c is not None else "?"
    tx = match.get("transactionHash") or "N/A"
    if isinstance(tx, str) and tx.startswith("0x"):
        tx_url = _html_escape(f"{TX_EXPLORER_BASE.rstrip('/')}/{tx}")
        tx_line = f'🔗 <a href="{tx_url}">{t(chat_id, "view_tx")}</a>'
    else:
        tx_short = f"{tx[:10]}...{tx[-6:]}" if isinstance(tx, str) and len(tx) > 20 else str(tx)
        tx_line = f"🔗 <code>{_html_escape(tx_short)}</code>"
    # End-to-end latency: time between on-chain executedAt and the moment
    # this card is rendered. Surfaces poll-cycle + Telegram send delay so
    # users can see how stale the alert is.
    exec_ts = _executed_ts(match)
    if exec_ts is not None:
        delay_s = max(0.0, time.time() - exec_ts)
        tx_line += f" · {t(chat_id, 'label_delay')} {_fmt_delay(delay_s)}"

    # If we have the wallet's current positions, surface the total holding for
    # this market+outcome so the user can distinguish "this fill" from "what
    # they now hold in total" — especially when adding to an existing stake.
    # Also computes the before→after delta and floating PnL so a single fill
    # line subsumes the separate 持仓变化 notification.
    total_line = ""
    pnl_line = ""
    if positions_by_key:
        market_id = market.get("id") or ""
        outcome_idx = outcome_obj.get("index")
        lookup_key = _position_lookup_key(market_id, outcome_idx)
        current_pos = positions_by_key.get(lookup_key)
        if current_pos:
            total_shares = pos_size(current_pos)
            _, _, _, total_price = display_fields(
                current_pos, current_pos.get("_market")
            )
            total_shares_text = _fmt_shares(total_shares)
            # Prefer the API's own USD cost for the total, so rounding the
            # displayed avg price to 2dp (e.g. 0.33¢ for 0.333…¢) doesn't
            # drift the total by several dollars on large positions.
            cost_usd_raw = _pos_cost_usd(current_pos)
            if cost_usd_raw is not None:
                total_val = f"${cost_usd_raw:,.2f}"
            else:
                try:
                    total_val = f"${float(total_shares) * float(total_price) / 100:,.2f}" if total_shares is not None else "N/A"
                except (ValueError, TypeError):
                    total_val = "N/A"
            # Show avg-cost vs live mark when they diverge (>2% gap) so users
            # can see unrealized drift without opening /pos.
            price_detail = f"<code>{total_price}c</code>"
            pnl_usd, pnl_pct, mark_c = pnl_of(current_pos, current_pos.get("_market"))
            try:
                avg_c = float(total_price)
            except (ValueError, TypeError):
                avg_c = None
            if avg_c and mark_c and avg_c > 0 and abs(mark_c - avg_c) / avg_c > 0.02:
                price_detail = f"<code>{total_price}c</code> → <code>{mark_c:.2f}c</code>"
            if total_shares is not None:
                total_line = (
                    f"\n📦 {t(chat_id, 'label_total_pos')}: "
                    f"<b>{total_shares_text}</b> {t(chat_id, 'shares_unit')} "
                    f"@ {price_detail} = <b>{total_val}</b>"
                )
            pnl_line = _pnl_line(chat_id, pnl_usd, pnl_pct)

    merged_suffix = ""
    merged_count = match.get("_merged_count")
    if isinstance(merged_count, int) and merged_count > 1:
        merged_suffix = t(chat_id, "fills_merged_suffix", count=merged_count)

    # Pick the most informative parent title: when the URL slug encodes
    # a fuller question than the API title (e.g. slug
    # "bitcoin-200k-by-june-30-2026" vs API title "June 30, 2026"), promote
    # the slug-derived text and keep the bare API title as the secondary
    # label. Falls back to the per-trade _sub_title set in
    # _match_market_view (e.g. "$700M") when the slug isn't longer.
    primary_title, slug_secondary = _resolve_title(market, title)
    title_html = _title_html(primary_title, market)
    sub_candidate = (
        slug_secondary
        or (market.get("_sub_title") if isinstance(market, dict) else None)
    )
    sub_line = ""
    if sub_candidate:
        sub_norm = sub_candidate.strip()
        if (
            sub_norm
            and sub_norm != (primary_title or "").strip()
            and sub_norm.lower() != (outcome or "").strip().lower()
        ):
            sub_line = f"\n↳ <b>{_html_escape(sub_norm)}</b> — {_html_escape(outcome)}"
    return (
        f"{side_emoji} {_html_escape(side)} {_html_escape(outcome)} | "
        f"{t(chat_id, 'label_fill')} <b>{shares_text}</b> {t(chat_id, 'shares_unit')} "
        f"@ {price_text}c = <b>{value_text}</b>{merged_suffix}\n"
        f"{title_html}{sub_line}{total_line}{pnl_line}\n"
        f"{tx_line}"
    )

# ==================== Telegram ====================


async def _safe_edit(query, text: str, **kwargs) -> bool:
    """edit_message_text that treats BadRequest (stale message, message too
    old) as a soft failure. Returns True on success so callers can fall back
    to sending a fresh message when needed.

    "Message is not modified" counts as success: the message already shows
    exactly this content, and reporting a failure made callers post a
    duplicate (e.g. every tap on 🔄 Refresh with unchanged positions)."""
    try:
        await query.edit_message_text(text, **kwargs)
        return True
    except BadRequest as e:
        return "not modified" in str(e).lower()


def _start_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton("🇺🇸 English", callback_data="lang_en"),
            InlineKeyboardButton("🇨🇳 中文", callback_data="lang_zh"),
        ],
        [InlineKeyboardButton(t(chat_id, "btn_watch_wallet"), callback_data="watch_prompt")],
        # Companion bot link — `url=` opens t.me/<handle> in the Telegram
        # client without leaving a callback in our handler.
        [InlineKeyboardButton(t(chat_id, "btn_whale_bot"), url=WHALE_BOT_URL)],
        [
            InlineKeyboardButton(
                t(chat_id, "btn_chatdef_open"), callback_data="cdef:open"
            ),
            InlineKeyboardButton(t(chat_id, "btn_help"), callback_data="help_root"),
        ],
    ]
    if is_admin(chat_id):
        rows.append(
            [
                InlineKeyboardButton(
                    t(chat_id, "btn_admin_whitelist"), callback_data="admin:wl"
                )
            ]
        )
    return InlineKeyboardMarkup(rows)


async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    await update.message.reply_text(
        t(chat_id, "start") + "\n\n" + t(chat_id, "choose_lang"),
        parse_mode="HTML",
        reply_markup=_start_keyboard(chat_id),
    )


async def _fetch_positions_with_markets(session, addr):
    """Fetch positions + their markets, returning (positions, positions_by_key).

    ``positions`` is ``None`` when the upstream call failed (vs ``[]`` for a
    wallet that legitimately has none).
    """
    positions = await _fetch_with_retry(fetch_positions, session, addr)
    if positions is None or isinstance(positions, RateLimited):
        return None, {}
    market_ids = {p.get("marketId") for p in positions if p.get("marketId")}
    markets = await _fetch_markets(session, market_ids)
    for p in positions:
        p["_market"] = markets.get(p.get("marketId"), {})
    return positions, {pos_key(p): p for p in positions}


SORT_CYCLE = ("value", "size", "alpha")


def _next_sort(current: str) -> str:
    try:
        return SORT_CYCLE[(SORT_CYCLE.index(current) + 1) % len(SORT_CYCLE)]
    except ValueError:
        return SORT_CYCLE[0]


ORDERS_PAGE_SIZE = 8
ORDERS_FETCH_LIMIT = 30

# Data behind the /pos and /orders views, kept briefly so paging, re-sorting
# and the portfolio toggle re-render what the user is already looking at
# instead of refetching the wallet for every tap (which also made page 2 a
# page of a different list whenever the wallet traded in between). Opening a
# view and its 🔄 button always fetch fresh data.
VIEW_CACHE_TTL_S = 60.0
VIEW_CACHE_MAX = 64
_view_cache: dict[tuple[str, str], tuple[float, object]] = {}


def _view_cache_get(kind: str, addr: str):
    entry = _view_cache.get((kind, addr.lower()))
    if entry is not None and (time.monotonic() - entry[0]) <= VIEW_CACHE_TTL_S:
        return entry[1]
    return None


def _view_cache_put(kind: str, addr: str, value) -> None:
    key = (kind, addr.lower())
    _view_cache.pop(key, None)
    _view_cache[key] = (time.monotonic(), value)
    while len(_view_cache) > VIEW_CACHE_MAX:
        del _view_cache[next(iter(_view_cache))]


async def _render_positions(
    chat_id: int,
    addr: str,
    sort_key: str = "value",
    portfolio: bool = False,
    page: int = 0,
    fresh: bool = True,
) -> tuple[str, InlineKeyboardMarkup]:
    positions = None if fresh else _view_cache_get("pos", addr)
    if positions is None:
        async with _shared_session() as session:
            positions, _ = await _fetch_positions_with_markets(session, addr)
        if positions is not None:
            _view_cache_put("pos", addr, positions)
    total_pages = 1
    if positions is None:
        text = t(chat_id, "fetch_error_msg")
        page = 0
    else:
        visible = _visible_positions(positions)
        total_pages = max(1, (len(visible) + POS_PAGE_SIZE - 1) // POS_PAGE_SIZE)
        page = max(0, min(page, total_pages - 1))
        text = (
            f"<code>{addr}</code>\n\n"
            f"{fmt_summary(visible, chat_id, sort_key=sort_key, include_portfolio=portfolio, page=page)}"
        )
    sort_label = t(chat_id, f"sort_{_next_sort(sort_key)}")
    portfolio_btn_key = "btn_hide_portfolio" if portfolio else "btn_portfolio"
    portfolio_flag = 1 if portfolio else 0
    rows = [
        [
            InlineKeyboardButton(
                t(chat_id, "btn_refresh"),
                callback_data=f"refresh_pos:{addr}:{sort_key}:{portfolio_flag}",
            ),
            InlineKeyboardButton(
                t(chat_id, "btn_view_orders"), callback_data=f"orders:{addr}:0"
            ),
        ],
        [
            InlineKeyboardButton(
                t(chat_id, "btn_sort", label=sort_label),
                callback_data=f"sortpos:{addr}:{_next_sort(sort_key)}:{portfolio_flag}",
            ),
            InlineKeyboardButton(
                t(chat_id, portfolio_btn_key),
                callback_data=f"sortpos:{addr}:{sort_key}:{0 if portfolio else 1}",
            ),
        ],
    ]
    if total_pages > 1:
        nav: list[InlineKeyboardButton] = []
        if page > 0:
            nav.append(
                InlineKeyboardButton(
                    "⬅", callback_data=f"posp:{addr}:{sort_key}:{portfolio_flag}:{page - 1}"
                )
            )
        nav.append(
            InlineKeyboardButton(
                t(chat_id, "list_page_indicator", page=page + 1, total=total_pages),
                callback_data="noop",
            )
        )
        if page < total_pages - 1:
            nav.append(
                InlineKeyboardButton(
                    "➡", callback_data=f"posp:{addr}:{sort_key}:{portfolio_flag}:{page + 1}"
                )
            )
        rows.append(nav)
    return text, InlineKeyboardMarkup(rows)


async def _load_orders_view(addr: str) -> tuple[list[dict], dict] | None:
    """Fetch what the /orders view renders: ``(consolidated fills,
    positions_by_key)``, or None when neither upstream call succeeded."""
    async with _shared_session() as session:
        # Fills and positions are independent reads — fetch them together.
        matches, (positions, positions_by_key) = await asyncio.gather(
            _fetch_with_retry(
                fetch_order_matches, session, addr, first=ORDERS_FETCH_LIMIT
            ),
            _fetch_positions_with_markets(session, addr),
        )
        if isinstance(matches, RateLimited):
            matches = None
        # The orders API returns a stub market on each match (sometimes just
        # an id, sometimes a flat market_id/market_title/category_slug trio),
        # which leaves market_url() without a proper slug and produces
        # /market/{uuid} links that 404. Backfill with the cached
        # /v1/markets/{id} payload so title + slug line up with the page the
        # user actually traded.
        fresh_markets = await _fetch_markets(
            session, [_match_market_id(m) for m in matches or []]
        )
        for m in matches or []:
            _backfill_match_market(m, fresh_markets.get(_match_market_id(m)))
    if matches is None and positions is None:
        return None
    return consolidate_fills(matches or [], address=addr), positions_by_key


async def _render_orders(
    chat_id: int, addr: str, page: int = 0, fresh: bool = True
) -> tuple[str, InlineKeyboardMarkup | None]:
    view = None if fresh else _view_cache_get("orders", addr)
    if view is None:
        view = await _load_orders_view(addr)
        if view is None:
            return t(chat_id, "fetch_error_msg"), None
        _view_cache_put("orders", addr, view)
    matches, positions_by_key = view
    if not matches:
        return f"<code>{addr}</code>\n\n{t(chat_id, 'no_orders')}", None

    total_pages = max(1, (len(matches) + ORDERS_PAGE_SIZE - 1) // ORDERS_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    start = page * ORDERS_PAGE_SIZE
    chunk = matches[start : start + ORDERS_PAGE_SIZE]

    lines = [t(chat_id, "orders_header", addr=addr, count=len(matches)), ""]
    lines.extend(fmt_match(m, chat_id, positions_by_key, address=addr) for m in chunk)

    nav: list[InlineKeyboardButton] = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅", callback_data=f"ordp:{addr}:{page - 1}"))
    nav.append(
        InlineKeyboardButton(
            t(chat_id, "list_page_indicator", page=page + 1, total=total_pages),
            callback_data="noop",
        )
    )
    if page < total_pages - 1:
        nav.append(InlineKeyboardButton("➡", callback_data=f"ordp:{addr}:{page + 1}"))
    markup = InlineKeyboardMarkup([nav]) if total_pages > 1 else None
    return "\n\n".join(lines), markup


async def _prompt_watch_reply(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int):
    """Ask the user to reply with a wallet address to watch."""
    _set_pending_watch(ctx, chat_id)
    await ctx.bot.send_message(
        chat_id=chat_id,
        text=t(chat_id, "watch_reply_prompt"),
        parse_mode="HTML",
        reply_markup=ForceReply(selective=True),
    )


async def _prompt_addr_reply(
    ctx: ContextTypes.DEFAULT_TYPE, chat_id: int, kind: str
):
    """Ask the user to reply with a wallet address for a query command.

    `kind` is one of "pos" / "orders" / "portfolio" / "unwatch" — picked up by on_message
    to route the reply back into the matching cmd_* handler. Mirrors the
    /watch reply flow so users don't have to retype the slash command.
    """
    ctx.user_data["pending_addr_query"] = {"chat_id": chat_id, "kind": kind}
    await ctx.bot.send_message(
        chat_id=chat_id,
        text=t(chat_id, f"{kind}_reply_prompt"),
        parse_mode="HTML",
        reply_markup=ForceReply(selective=True),
    )


_NOTE_SEP_CHARS = "-—–:：·｜|,，;；"


def _addr_from_reply(update: Update) -> str | None:
    """Pull the first 0x… address out of the message the user replied to.

    Lets commands like ``/unwatch`` work by simply replying to a fill /
    position notification (whose header carries the full wallet address)
    instead of retyping the address. Returns ``None`` when the command is
    not a reply or the replied-to message carries no address.
    """
    msg = update.message
    target = msg.reply_to_message if msg else None
    if not target:
        return None
    for chunk in (target.text, target.caption):
        if not chunk:
            continue
        m = _ADDR_RE.search(chunk)
        if m:
            return m.group(0)
    # Fall back to link entities (e.g. the "view trade" URL carries the address).
    for ent in list(target.entities or []) + list(target.caption_entities or []):
        url = getattr(ent, "url", None)
        if url:
            m = _ADDR_RE.search(url)
            if m:
                return m.group(0)
    return None


def _parse_watch_pairs(text: str) -> list[tuple[str, str]]:
    """Parse /watch (or watch-reply) input into (address, note) pairs.

    Rule: **one line = one address**. For every non-blank line we pull the
    first 0x… address off the line and treat everything after it as the
    note. Duplicate addresses within the same input (case-insensitive) are
    folded together so pasting the same wallet twice won't double-count.

    Supported shapes:
      - "<addr>"                              → 1 pair, no note
      - "<addr> <note words>"                 → 1 pair with note
      - Multi-line "<addr>[ sep note]" per    → N pairs, one per line
        line (common separators - — – : ： · ｜ | , ， ; ； are trimmed
        off the note).

    Back-compat: a single-line "<addr1> <addr2> …" paste (the legacy
    multi-address form) is still accepted — any extra 0x addresses on
    that one line each become their own pair with an empty note.
    """
    if not text:
        return []
    text = text.lstrip()
    # Drop a leading slash command ("/watch ..." or "/watch@bot ...") on
    # the first line so the first address isn't shadowed by it.
    if text.startswith("/"):
        head, _, tail = text.partition("\n")
        head_after = head.split(maxsplit=1)
        head_remainder = head_after[1] if len(head_after) > 1 else ""
        text = head_remainder + (("\n" + tail) if tail else "")

    def _strip_note(raw: str) -> str:
        raw = raw.strip()
        # Eat any leading separator chars (and the whitespace after them) so
        # "addr - 备注" / "addr：备注" / "addr | 备注" all yield "备注".
        while raw and raw[0] in _NOTE_SEP_CHARS:
            raw = raw[1:].lstrip()
        return raw

    pairs: list[tuple[str, str]] = []
    seen: set[str] = set()

    lines = [ln for ln in text.splitlines() if ln.strip()]
    is_multi_line = len(lines) > 1
    for line in lines:
        matches = list(_ADDR_RE.finditer(line))
        if not matches:
            continue
        first = matches[0]
        addr = first.group(0)
        # Note = the slice between this address and the next one on the
        # same line (so a stray second address never leaks into the note
        # text). EOL when there's only one address on the line.
        if len(matches) > 1:
            note_slice = line[first.end() : matches[1].start()]
        else:
            note_slice = line[first.end() :]
        note = _strip_note(note_slice)

        key = addr.lower()
        if key not in seen:
            seen.add(key)
            pairs.append((addr, note))

        # Extra 0x addresses on a single-line paste → each gets its own
        # pair with an empty note. Ignored on multi-line pastes to honor
        # the one-address-per-line rule.
        if not is_multi_line:
            for m in matches[1:]:
                extra = m.group(0)
                ek = extra.lower()
                if ek in seen:
                    continue
                seen.add(ek)
                pairs.append((extra, ""))

    return pairs


# Addresses whose /watch snapshot fetch is currently running, per chat. Users
# who see no reply for a couple of seconds tend to paste the address again;
# without this guard every paste spawns another pair of API calls (and, when
# the API is flaky, another error bubble — see the screenshot that prompted
# this) and the duplicates can even race each other into the watch list.
_watch_inflight: dict[int, set[str]] = {}


def _retry_watch_keyboard(chat_id: int, token: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton(t(chat_id, "btn_retry_watch"), callback_data=f"watchretry:{token}")]]
    )


async def _watch_add_pairs(
    chat_id: int,
    pairs: list[tuple[str, str]],
    set_status,
) -> dict:
    """Fetch snapshots for each (address, note) pair and add the good ones.

    Shared by /watch and the "🔄 Retry" button. ``set_status(text)`` is an
    async callable that updates the user-facing progress message; it's
    called on every automatic retry so the user knows the bot is still
    working rather than hung.

    Returns a dict of counters plus ``failed`` (the pairs whose snapshots
    couldn't be established and are worth retrying) and ``rate_limited``
    (the longest Retry-After seen, or None).
    """
    watched.setdefault(chat_id, {})
    existing_lower = {a.lower() for a in watched[chat_id]}
    inflight = _watch_inflight.setdefault(chat_id, set())
    res = {
        "added": 0,
        "skipped": 0,
        "in_progress": 0,
        "quota_dropped": 0,
        "last_addr": "",
        "last_count": 0,
        "failed": [],
        "rate_limited": None,
    }

    async def _on_retry(attempt: int, total: int) -> None:
        await set_status(t(chat_id, "loading_retry", n=attempt, total=total))

    async with _shared_session() as session:
        for addr, note in pairs:
            if not _is_wallet_addr(addr):
                res["skipped"] += 1
                continue
            key = addr.lower()
            if key in existing_lower:
                res["skipped"] += 1
                continue
            if key in inflight:
                res["in_progress"] += 1
                continue
            # Per-add cap check (handles batches that straddle the limit).
            # Admin/whitelisted chats are exempt; everyone else stops at
            # `limit` total entries and we report the dropped count below.
            if _watch_quota_exceeded(chat_id):
                res["quota_dropped"] += 1
                continue

            inflight.add(key)
            try:
                positions, matches = await asyncio.gather(
                    _fetch_with_retry(fetch_positions, session, addr, on_retry=_on_retry),
                    _fetch_with_retry(
                        fetch_order_matches, session, addr, first=30, on_retry=_on_retry
                    ),
                )
            finally:
                inflight.discard(key)
            for r in (positions, matches):
                if isinstance(r, RateLimited):
                    wait = r.retry_after_s or CMD_RATE_LIMIT_DEFAULT_WAIT_S
                    res["rate_limited"] = max(res["rate_limited"] or 0, wait)
            if isinstance(positions, RateLimited):
                positions = None
            if isinstance(matches, RateLimited):
                matches = None
            if positions is None or matches is None:
                # Refuse to add unless BOTH snapshots were established. A
                # missing matches snapshot (e.g. a 429 while batch-adding)
                # used to store an empty set — and the next poll would then
                # replay the wallet's entire visible fill history as "new"
                # trade cards. Same story for positions and phantom 新开仓.
                res["failed"].append((addr, note))
                continue

            snapshot = {pos_key(p): pos_size(p) for p in positions}
            title_cache = {pos_key(p): _title_cache_entry(p) for p in positions}
            wallet = WatchedWallet(
                address=addr,
                chat_id=chat_id,
                note=note,
                position_snapshot=snapshot,
                position_titles=title_cache,
                order_match_snapshot=_match_history(matches),
                last_check=time.time(),
            )
            # setdefault: the chat's dict may have been dropped (/stop, bulk
            # delete) while the snapshots were being fetched.
            watched.setdefault(chat_id, {})[addr] = wallet
            save_watch(wallet)
            # Keep the running set in sync so a batch that lists the same
            # address twice skips the duplicate without an O(n) rescan.
            existing_lower.add(key)
            res["added"] += 1
            res["last_addr"] = addr
            res["last_count"] = len(positions)
    return res


def _watch_result_message(
    chat_id: int,
    ctx: ContextTypes.DEFAULT_TYPE,
    pairs: list[tuple[str, str]],
    res: dict,
) -> tuple[str, InlineKeyboardMarkup | None]:
    """Turn ``_watch_add_pairs`` counters into the final reply.

    When some addresses failed to fetch, the reply carries a Retry button.
    The failed (address, note) pairs are stashed in ``user_data`` under a
    token (callback_data is capped at 64 bytes, so the note can't ride
    along) and replayed by the ``watchretry:`` callback.
    """
    multi_mode = len(pairs) > 1
    first_addr = pairs[0][0] if pairs else ""
    added = res["added"]
    skipped = res["skipped"]
    failed = res["failed"]
    markup = None

    if failed:
        token = failed[0][0]
        ctx.user_data.setdefault("pending_watchretry", {})[token] = list(failed)
        markup = _retry_watch_keyboard(chat_id, token)

    if res["quota_dropped"]:
        # Mid-batch cap hit: report partial progress + upgrade hint.
        text = t(
            chat_id,
            "watch_limit_partial",
            limit=watch_limit_for(chat_id),
            added=added,
            dropped=res["quota_dropped"],
            code=INVITE_CODE,
            link=INVITE_LINK,
            contact=UPGRADE_CONTACT,
        )
    elif multi_mode and failed:
        text = t(
            chat_id,
            "watch_fetch_failed_multi",
            added=added,
            skipped=skipped,
            failed=len(failed),
            n=CMD_FETCH_ATTEMPTS,
        )
    elif multi_mode:
        text = t(chat_id, "watching_multi", added=added, skipped=skipped)
    elif added == 1:
        text = t(
            chat_id,
            "watching_ok",
            addr=fmt_addr(res["last_addr"]),
            count=res["last_count"],
            interval=f"{poll_state['interval']:g}",
        )
    elif failed:
        # Couldn't establish the snapshots — say so honestly (and how hard
        # we tried) instead of pretending the address is watched or invalid,
        # and hand the user a one-tap retry.
        addr = fmt_addr(failed[0][0])
        if res["rate_limited"] is not None:
            text = t(
                chat_id,
                "watch_rate_limited",
                addr=addr,
                wait=int(round(res["rate_limited"])),
            )
        else:
            text = t(chat_id, "watch_fetch_failed", addr=addr, n=CMD_FETCH_ATTEMPTS)
    elif res["in_progress"] and added == 0 and _is_wallet_addr(first_addr):
        text = t(chat_id, "watch_in_progress", addr=fmt_addr(first_addr))
    elif skipped == 1 and added == 0 and _is_wallet_addr(first_addr):
        text = t(chat_id, "already_watching", addr=fmt_addr(first_addr))
    else:
        text = t(chat_id, "invalid_address")
    return text, markup


async def cmd_watch(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id

    if not ctx.args:
        # No args — show the full visual guide (image + numbered steps +
        # format examples) so new users still learn how to find their
        # wallet address, then follow up with a compact ForceReply so
        # experienced users can just paste the address and go.
        await _send_watch_guide(ctx, chat_id)
        await _prompt_watch_reply(ctx, chat_id)
        return

    # Parse the raw message text — using ctx.args alone collapses multi-line
    # input ("addr - note" per line) into a flat token stream, which used to
    # silently keep only the first address.
    pairs = _parse_watch_pairs(update.message.text or "")
    _is_addr = _is_wallet_addr

    # Fallback for code paths that hand us ctx.args without a real message
    # body (callbacks, programmatic invocations).
    if not pairs and ctx.args:
        raw_args = [a.strip() for a in ctx.args if a.strip()]
        if raw_args:
            if len(raw_args) > 1 and all(_is_addr(a) for a in raw_args):
                pairs = [(a, "") for a in raw_args]
            else:
                addr = raw_args[0]
                note = " ".join(raw_args[1:]).strip()
                while note and note[0] in _NOTE_SEP_CHARS:
                    note = note[1:].lstrip()
                pairs = [(addr, note)]

    if not pairs:
        await update.message.reply_text(
            t(chat_id, "invalid_address"), parse_mode="HTML"
        )
        return

    multi_mode = len(pairs) > 1
    first_addr, first_note = pairs[0]

    # Duplicate-note handling (T12): single-address case where the address
    # is already watched and the supplied note differs — ask before
    # overwriting instead of silently skipping.
    if (
        not multi_mode
        and first_note
        and _is_addr(first_addr)
        and first_addr in watched.get(chat_id, {})
        and watched[chat_id][first_addr].note != first_note
    ):
        existing = watched[chat_id][first_addr]
        # Stash the proposed note in user_data instead of the callback payload:
        # Telegram caps callback_data at 64 bytes and "watchover:" + a 42-char
        # address already eats 53, so even a short note (≈4 Chinese chars at
        # 3 bytes each) overflows and Telegram rejects the whole message with
        # BadRequest, leaving the user with no reply. Keyed by address so
        # concurrent prompts don't clobber each other.
        ctx.user_data.setdefault("pending_watchover", {})[first_addr] = first_note
        keyboard = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        t(chat_id, "btn_overwrite_note"),
                        callback_data=f"watchover:ok:{first_addr}",
                    ),
                    InlineKeyboardButton(
                        t(chat_id, "btn_cancel"),
                        callback_data=f"watchover:cancel:{first_addr}",
                    ),
                ]
            ]
        )
        await update.message.reply_text(
            t(
                chat_id,
                "dup_watch_prompt",
                addr=fmt_addr(first_addr),
                old=_html_escape(existing.note or "(none)"),
                new=_html_escape(first_note),
            ),
            parse_mode="HTML",
            reply_markup=keyboard,
        )
        return

    watched.setdefault(chat_id, {})
    # Refuse early when the chat is already at the cap and the request would
    # add at least one fresh address — saves a /v1/positions round-trip and
    # lets the user see the upgrade hint immediately. Pure no-ops (only
    # duplicates or invalid addresses) fall through to the regular flow.
    existing_lower = {a.lower() for a in watched[chat_id]}
    has_new = any(_is_addr(a) and a.lower() not in existing_lower for a, _ in pairs)
    if has_new and _watch_quota_exceeded(chat_id):
        await update.message.reply_text(
            watch_limit_message(chat_id),
            parse_mode="HTML",
            disable_web_page_preview=True,
        )
        return

    # The "loading…" placeholder is sent while the snapshots are already
    # being fetched (the fetch used to wait for the placeholder's round trip
    # to Telegram first).
    placeholder = _spawn_reply(
        update.message.reply_text(t(chat_id, "loading_positions"))
    )

    async def _set_status(text: str) -> None:
        try:
            status = await placeholder
        except TelegramError:
            # No placeholder to update; the final reply reports the outcome.
            return
        try:
            await status.edit_text(text)
        except BadRequest:
            # "message is not modified" when both fetches retry in the same
            # round — harmless.
            pass

    res = await _watch_add_pairs(chat_id, pairs, _set_status)
    final_text, markup = _watch_result_message(chat_id, ctx, pairs, res)
    await _finish_reply(update, placeholder, final_text, markup)


async def cmd_unwatch(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id

    # Bare /unwatch sent as a reply to a fill / position notification: take
    # the wallet address from the replied-to message. Otherwise mirror the
    # /watch flow and ask the user to reply with the address / alias.
    arg = ctx.args[0] if ctx.args else _addr_from_reply(update)
    if not arg:
        await _prompt_addr_reply(ctx, chat_id, "unwatch")
        return

    addr = resolve_addr(chat_id, arg)
    if not addr or addr not in watched.get(chat_id, {}):
        await update.message.reply_text(t(chat_id, "not_found"))
        return

    del watched[chat_id][addr]
    delete_watch(chat_id, addr)
    await update.message.reply_text(
        t(chat_id, "removed", addr=fmt_addr(addr)),
        parse_mode="HTML",
    )


STALE_THRESHOLD_S = 14 * 24 * 3600  # 14 days with no activity → 💤
FRESH_THRESHOLD_S = 60  # watch added less than 60s ago → 🌱


def _wallet_badge(chat_id: int, w: WatchedWallet) -> str:
    now = time.time()
    if w.muted:
        return t(chat_id, "label_muted_flag")
    # Fresh badge: brand-new wallet with no positions yet and checked just now.
    if (
        not w.position_snapshot
        and w.last_check
        and (now - w.last_check) < FRESH_THRESHOLD_S
        and not w.last_activity
    ):
        return t(chat_id, "label_fresh_flag")
    # Dormant badge: no activity for a long time and no positions.
    if (
        not w.position_snapshot
        and w.last_activity
        and (now - w.last_activity) > STALE_THRESHOLD_S
    ):
        return t(chat_id, "label_stale_flag")
    if (
        not w.position_snapshot
        and not w.last_activity
        and w.last_check
        and (now - w.last_check) > STALE_THRESHOLD_S
    ):
        return t(chat_id, "label_stale_flag")
    return t(chat_id, "label_watching_flag")


def _render_list_page(
    chat_id: int,
    page: int,
    select_mode: bool = False,
) -> tuple[str, InlineKeyboardMarkup | None]:
    wallets = list(watched.get(chat_id, {}).items())
    total_pages = max(1, (len(wallets) + LIST_PAGE_SIZE - 1) // LIST_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    start = page * LIST_PAGE_SIZE
    chunk = wallets[start : start + LIST_PAGE_SIZE]

    selected = bulk_selection.get(chat_id, set())
    # Drop addresses that no longer exist (e.g. unwatched elsewhere) so the
    # selection count never goes stale.
    if selected:
        live_addrs = set(watched.get(chat_id, {}).keys())
        stale = selected - live_addrs
        if stale:
            selected -= stale
            bulk_selection[chat_id] = selected
    page_suffix = ":s" if select_mode else ""

    lines = [t(chat_id, "watch_list")]
    keyboard: list[list[InlineKeyboardButton]] = []
    for addr, w in chunk:
        flag = _wallet_badge(chat_id, w)
        note = f" · <b>{_html_escape(w.note)}</b>" if w.note else ""
        relt = _relative_time(chat_id, w.last_check)
        # In select mode, prefix each line with the checkbox state so the
        # text body itself shows what's currently selected (the buttons can
        # only fit one row per wallet).
        prefix = ""
        if select_mode:
            prefix = ("☑️ " if addr in selected else "☐ ")
        lines.append(
            f"{prefix}{flag} <code>{addr}</code>{note}\n"
            f"    {len(w.position_snapshot)} pos · {t(chat_id, 'label_last_check')}: {relt}"
        )
        label_title = (w.note or fmt_addr(addr))[:18]
        if select_mode:
            mark = "☑️" if addr in selected else "☐"
            keyboard.append(
                [
                    InlineKeyboardButton(
                        f"{mark} {label_title}",
                        callback_data=f"bulk:tog:{addr}:{page}",
                    ),
                ]
            )
        else:
            mute_label = t(chat_id, "btn_unmute") if w.muted else t(chat_id, "btn_mute")
            # Row 1: Positions · Fills · ✏️ (edit note)
            keyboard.append(
                [
                    InlineKeyboardButton(
                        f"{t(chat_id, 'btn_view_positions')} {label_title}",
                        callback_data=f"pos:{addr}",
                    ),
                    InlineKeyboardButton(
                        t(chat_id, "btn_view_orders"), callback_data=f"orders:{addr}"
                    ),
                    InlineKeyboardButton(
                        t(chat_id, "btn_edit_note"), callback_data=f"editnote:{addr}"
                    ),
                ]
            )
            # Row 2: mute toggle · 💨 dust picker · unwatch (page-scoped so
            # the list returns to the same page after the action).
            keyboard.append(
                [
                    InlineKeyboardButton(
                        mute_label, callback_data=f"togglemute:{addr}:{page}"
                    ),
                    InlineKeyboardButton(
                        t(chat_id, "btn_dust"), callback_data=f"minfill:open:{addr}"
                    ),
                    InlineKeyboardButton(
                        t(chat_id, "btn_unwatch"),
                        callback_data=f"unwatch:{addr}:{page}",
                    ),
                ]
            )
    if total_pages > 1:
        nav = []
        if page > 0:
            nav.append(
                InlineKeyboardButton(
                    "⬅",
                    callback_data=f"list_page:{page - 1}{page_suffix}",
                )
            )
        nav.append(
            InlineKeyboardButton(
                t(chat_id, "list_page_indicator", page=page + 1, total=total_pages),
                callback_data="noop",
            )
        )
        if page < total_pages - 1:
            nav.append(
                InlineKeyboardButton(
                    "➡",
                    callback_data=f"list_page:{page + 1}{page_suffix}",
                )
            )
        keyboard.append(nav)

    if select_mode:
        keyboard.append(
            [
                InlineKeyboardButton(
                    t(chat_id, "btn_bulk_all"),
                    callback_data=f"bulk:all:{page}",
                ),
                InlineKeyboardButton(
                    t(chat_id, "btn_bulk_clear"),
                    callback_data=f"bulk:clear:{page}",
                ),
                InlineKeyboardButton(
                    t(chat_id, "btn_bulk_exit"),
                    callback_data=f"bulk:exit:{page}",
                ),
            ]
        )
        keyboard.append(
            [
                InlineKeyboardButton(
                    t(chat_id, "btn_bulk_unwatch", n=len(selected)),
                    callback_data=f"bulk:del:{page}",
                ),
            ]
        )
    elif wallets:
        keyboard.append(
            [
                InlineKeyboardButton(
                    t(chat_id, "btn_bulk_enter"),
                    callback_data=f"bulk:enter:{page}",
                ),
                InlineKeyboardButton(
                    t(chat_id, "btn_copy_addrs"),
                    callback_data="listcopy",
                ),
            ]
        )

    markup = InlineKeyboardMarkup(keyboard) if keyboard else None
    return "\n".join(lines), markup


async def cmd_list(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not watched.get(chat_id):
        await update.message.reply_text(t(chat_id, "no_watched_wallets"))
        return
    text, markup = _render_list_page(chat_id, 0)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)


def _spawn_reply(coro) -> asyncio.Task:
    """Start a Telegram call that the handler awaits later, so it runs next
    to the handler's own work instead of in front of it."""
    task = asyncio.ensure_future(coro)
    # Whatever happens to the handler, the task's outcome counts as seen (no
    # "exception was never retrieved" noise for a reply nobody waited for).
    task.add_done_callback(lambda f: f.cancelled() or f.exception())
    return task


async def _finish_reply(
    update: Update, placeholder: asyncio.Task, text: str, markup
) -> None:
    """Replace the "loading…" placeholder with the final text. When the
    placeholder never made it, or can no longer be edited, the text goes out
    as a message of its own."""
    try:
        status = await placeholder
    except TelegramError:
        status = None
    if status is not None:
        try:
            await status.edit_text(
                text,
                parse_mode="HTML",
                reply_markup=markup,
                disable_web_page_preview=True,
            )
            return
        except BadRequest:
            pass
    await update.message.reply_text(
        text, parse_mode="HTML", reply_markup=markup, disable_web_page_preview=True
    )


async def _reply_when_ready(update: Update, chat_id: int, render) -> None:
    """Answer a command with the "loading…" placeholder, then replace it
    with the (text, markup) the ``render`` coroutine produces.

    The two run side by side: the API fetch no longer waits for the
    placeholder's round trip to Telegram.
    """
    placeholder = _spawn_reply(
        update.message.reply_text(t(chat_id, "loading_positions"))
    )
    text, markup = await render
    await _finish_reply(update, placeholder, text, markup)


async def cmd_pos(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not ctx.args:
        await _prompt_addr_reply(ctx, chat_id, "pos")
        return

    addr = resolve_addr(chat_id, ctx.args[0])
    if not addr:
        await update.message.reply_text(t(chat_id, "invalid_address"))
        return

    await _reply_when_ready(update, chat_id, _render_positions(chat_id, addr))


async def cmd_orders(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not ctx.args:
        await _prompt_addr_reply(ctx, chat_id, "orders")
        return

    addr = resolve_addr(chat_id, ctx.args[0])
    if not addr:
        await update.message.reply_text(t(chat_id, "invalid_address"))
        return

    await _reply_when_ready(update, chat_id, _render_orders(chat_id, addr, page=0))


async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    n = len(watched.pop(chat_id, {}))
    delete_all_watches(chat_id)
    await update.message.reply_text(t(chat_id, "stopped", count=n))


async def cmd_lang(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not ctx.args or ctx.args[0].lower() not in ("en", "zh"):
        await update.message.reply_text(t(chat_id, "lang_usage"))
        return

    lang = ctx.args[0].lower()
    chat_lang[chat_id] = lang
    save_chat_lang(chat_id, lang)
    await update.message.reply_text(t(chat_id, "lang_set"))


async def cmd_note(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if len(ctx.args) < 2:
        await update.message.reply_text(t(chat_id, "usage_note"))
        return

    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "note_not_found"))
        return

    target.note = " ".join(ctx.args[1:]).strip()
    save_watch(target)
    await update.message.reply_text(
        t(chat_id, "note_saved", addr=fmt_addr(addr), note=_html_escape(target.note)),
        parse_mode="HTML",
    )


async def _set_mute(update: Update, ctx: ContextTypes.DEFAULT_TYPE, muted: bool):
    chat_id = update.effective_chat.id
    usage_key = "usage_mute" if muted else "usage_unmute"
    if not ctx.args:
        await update.message.reply_text(t(chat_id, usage_key))
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "not_found"))
        return
    target.muted = muted
    save_watch(target)
    key = "muted_ok" if muted else "unmuted_ok"
    await update.message.reply_text(
        t(chat_id, key, addr=fmt_addr(addr)), parse_mode="HTML"
    )


async def cmd_mute(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _set_mute(update, ctx, True)


async def cmd_unmute(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _set_mute(update, ctx, False)


def _settings_body(chat_id: int) -> str:
    wallets = watched.get(chat_id, {})
    muted_count = sum(1 for w in wallets.values() if w.muted)
    lang_label = "🇨🇳 中文" if get_lang(chat_id) == "zh" else "🇺🇸 English"
    mode = chat_notify.get(chat_id, "split")
    mode_label = t(chat_id, f"notify_{mode}")
    return "\n".join(
        [
            t(chat_id, "settings_title"),
            "",
            t(chat_id, "settings_lang", lang=lang_label),
            t(chat_id, "settings_interval", interval=f"{poll_state['interval']:g}"),
            t(chat_id, "settings_watches", count=len(wallets), muted=muted_count),
            t(chat_id, "settings_notify", mode=mode_label),
        ]
    )


def _settings_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    mode = chat_notify.get(chat_id, "split")
    # Show the opposite of the current mode as the toggle target.
    target = "merged" if mode == "split" else "split"
    target_label_key = "btn_notify_merged" if target == "merged" else "btn_notify_split"
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🇺🇸 English", callback_data="lang_en"),
                InlineKeyboardButton("🇨🇳 中文", callback_data="lang_zh"),
            ],
            [
                InlineKeyboardButton(
                    t(chat_id, target_label_key), callback_data=f"notify:{target}"
                )
            ],
            [
                InlineKeyboardButton(
                    t(chat_id, "btn_chatdef_open"), callback_data="cdef:open"
                )
            ],
        ]
    )


async def cmd_settings(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    await update.message.reply_text(
        _settings_body(chat_id),
        parse_mode="HTML",
        reply_markup=_settings_keyboard(chat_id),
    )


async def cmd_defaults(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Open the chat-level micro-fill defaults picker."""
    chat_id = update.effective_chat.id
    await _show_chatdef_picker(ctx, chat_id)


async def cmd_export(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    wallets = watched.get(chat_id, {})
    fmt = (ctx.args[0].lower() if ctx.args else "json").strip()
    if fmt not in {"json", "txt", "csv"}:
        fmt = "json"

    if fmt == "txt":
        # One address per line — paste-friendly for other tools / scripts.
        body = "\n".join(addr for addr in wallets.keys())
        filename = "predict_watches.txt"
    elif fmt == "csv":
        # Quote notes through csv so commas / newlines in备注 don't break rows.
        out = StringIO()
        writer = csv.writer(out)
        writer.writerow(["address", "note", "muted", "positions", "last_check"])
        for a, w in wallets.items():
            writer.writerow(
                [a, w.note, int(bool(w.muted)), len(w.position_snapshot), int(w.last_check)]
            )
        body = out.getvalue()
        filename = "predict_watches.csv"
    else:
        payload = {
            "chat_id": chat_id,
            "lang": get_lang(chat_id),
            "exported_at": int(time.time()),
            "watches": [
                {
                    "address": a,
                    "note": w.note,
                    "muted": w.muted,
                    "positions": len(w.position_snapshot),
                    "last_check": w.last_check,
                }
                for a, w in wallets.items()
            ],
        }
        body = json.dumps(payload, indent=2, ensure_ascii=False)
        filename = "predict_watches.json"

    buf = BytesIO(body.encode("utf-8"))
    buf.seek(0)
    await ctx.bot.send_document(
        chat_id=chat_id,
        document=InputFile(buf, filename=filename),
        caption=t(chat_id, "export_caption", count=len(wallets)),
    )


def _format_whitelist_panel(chat_id: int) -> str:
    """Body text for the admin whitelist panel (header + sorted entries)."""
    entries = sorted(whitelisted_chats)
    text = t(
        chat_id,
        "admin_wl_header",
        count=len(entries),
        free=DEFAULT_WATCH_LIMIT,
        wl=WHITELIST_WATCH_LIMIT,
    )
    if not entries:
        return text + t(chat_id, "admin_wl_empty")
    lines = [f"• <code>{cid}</code>" for cid in entries]
    return text + "\n".join(lines)


def _whitelist_panel_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(
                t(chat_id, "btn_wl_add"), callback_data="admin:wl:add"
            )
        ]
    ]
    # One remove button per entry, capped to keep the keyboard compact.
    for cid in sorted(whitelisted_chats)[:20]:
        rows.append(
            [
                InlineKeyboardButton(
                    f"🗑 {cid}", callback_data=f"admin:wl:rm:{cid}"
                )
            ]
        )
    return InlineKeyboardMarkup(rows)


async def cmd_wl_list(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not is_admin(chat_id):
        await update.message.reply_text(t(chat_id, "admin_only"))
        return
    await update.message.reply_text(
        _format_whitelist_panel(chat_id),
        parse_mode="HTML",
        reply_markup=_whitelist_panel_keyboard(chat_id),
        disable_web_page_preview=True,
    )


def _parse_chat_id_arg(args: list[str]) -> int | None:
    if not args:
        return None
    raw = args[0].strip()
    try:
        return int(raw)
    except ValueError:
        return None


async def cmd_wl_add(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not is_admin(chat_id):
        await update.message.reply_text(t(chat_id, "admin_only"))
        return
    target = _parse_chat_id_arg(ctx.args or [])
    if target is None:
        await update.message.reply_text(
            t(chat_id, "admin_wl_usage"), parse_mode="HTML"
        )
        return
    if target in whitelisted_chats:
        await update.message.reply_text(
            t(chat_id, "admin_wl_already", chat_id=target), parse_mode="HTML"
        )
        return
    whitelisted_chats.add(target)
    db_add_whitelist(target, granted_by=chat_id)
    await update.message.reply_text(
        t(chat_id, "admin_wl_added", chat_id=target), parse_mode="HTML"
    )


async def cmd_wl_rm(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not is_admin(chat_id):
        await update.message.reply_text(t(chat_id, "admin_only"))
        return
    target = _parse_chat_id_arg(ctx.args or [])
    if target is None:
        await update.message.reply_text(
            t(chat_id, "admin_wl_usage"), parse_mode="HTML"
        )
        return
    if target not in whitelisted_chats:
        await update.message.reply_text(
            t(chat_id, "admin_wl_not_found", chat_id=target), parse_mode="HTML"
        )
        return
    whitelisted_chats.discard(target)
    db_remove_whitelist(target)
    await update.message.reply_text(
        t(chat_id, "admin_wl_removed", chat_id=target), parse_mode="HTML"
    )


async def cmd_chatid(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Echo the caller's chat id. Handy for filling ADMIN_CHAT_ID on deploys."""
    chat_id = update.effective_chat.id
    user = update.effective_user
    uid = user.id if user else "?"
    await update.message.reply_text(
        f"chat_id: <code>{chat_id}</code>\nuser_id: <code>{uid}</code>",
        parse_mode="HTML",
    )


async def cmd_raw(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Admin-only: dump the raw matches + one position JSON for debugging.

    Usage: /raw 0xAddress [count]
    Gated by the ADMIN_CHAT_ID env var. Returns a .json file so nothing is
    clipped by Telegram's 4096-char message limit.
    """
    chat_id = update.effective_chat.id
    if ADMIN_CHAT_ID is None or chat_id != ADMIN_CHAT_ID:
        return
    if not ctx.args:
        await update.message.reply_text("Usage: /raw 0xAddress [count]")
        return
    addr = ctx.args[0].strip()
    if not _is_wallet_addr(addr):
        await update.message.reply_text("Invalid address")
        return
    try:
        count = int(ctx.args[1]) if len(ctx.args) > 1 else 10
    except ValueError:
        count = 10
    count = max(1, min(count, 50))

    async with _shared_session() as session:
        matches_url = f"{PREDICT_API}/v1/orders/matches"
        matches_params = {"signerAddress": addr, "first": str(count)}
        positions_url = f"{PREDICT_API}/v1/positions/{addr}"
        try:
            async with session.get(
                matches_url,
                params=matches_params,
                headers=_headers(),
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                matches_status = r.status
                matches_body = await r.text()
        except Exception as e:
            matches_status = 0
            matches_body = f"error: {e}"
        try:
            async with session.get(
                positions_url,
                headers=_headers(),
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                positions_status = r.status
                positions_body = await r.text()
        except Exception as e:
            positions_status = 0
            positions_body = f"error: {e}"

    def _parse(body: str):
        try:
            return json.loads(body)
        except Exception:
            return body

    payload = {
        "address": addr,
        "requested_at": int(time.time()),
        "matches": {
            "url": matches_url,
            "params": matches_params,
            "status": matches_status,
            "body": _parse(matches_body),
        },
        "positions": {
            "url": positions_url,
            "status": positions_status,
            "body": _parse(positions_body),
        },
    }
    buf = BytesIO(json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8"))
    buf.seek(0)
    await ctx.bot.send_document(
        chat_id=chat_id,
        document=InputFile(buf, filename=f"raw_{addr[:10]}.json"),
        caption=f"raw matches(first={count}) + positions for {addr[:10]}…{addr[-4:]}",
    )


async def cmd_apistatus(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Admin-only diagnostic: show recent Predict.fun API status counts and
    any wallets currently in rate-limit cooldown.

    Usage: /apistatus
    Gated by ADMIN_CHAT_ID like /raw. Aggregates the last 30 minutes of the
    rolling api_stats deque.
    """
    chat_id = update.effective_chat.id
    if ADMIN_CHAT_ID is None or chat_id != ADMIN_CHAT_ID:
        return

    now = time.time()
    window_s = 30 * 60
    labels = ("ok", "429", "5xx", "timeout", "other")

    lines = [f"API stats (last {window_s // 60} min, rolling)"]
    for endpoint in ("positions", "matches", "markets", "feed"):
        counts = {lbl: 0 for lbl in labels}
        counts.update(api_counts(endpoint, window_s, now))
        if endpoint == "feed" and not any(counts.values()):
            continue
        lines.append(
            f"{endpoint:<9} {counts['ok']} ok · {counts['429']} rate-limited · "
            f"{counts['5xx']} 5xx · {counts['timeout']} timeout · {counts['other']} other"
        )

    throttled = []
    for cid, wallets in watched.items():
        for addr_, w in wallets.items():
            if w.rate_limit_until and w.rate_limit_until > now:
                throttled.append((w.rate_limit_until - now, addr_, cid, w.rate_limit_level))
    throttled.sort()

    lines.append("")
    interval = poll_state["interval"]
    hold_s = poll_fast_hold_s(now)
    hold_txt = (
        f", no faster than {POLL_INTERVAL:g}s for {int(hold_s)}s after a 429"
        if hold_s > 0
        else ""
    )
    lines.append(
        f"Cadence: fills every {_fmt_secs(interval)}s ({poll_state['addresses']} wallets, "
        f"budget {POLL_BUDGET_RPS:g} req/s{hold_txt}) · positions every "
        f"{POSITIONS_POLL_INTERVAL_S or interval:g}s (+ on new fill) · "
        f"market cache {MARKET_CACHE_TTL_S:g}s / {MARKET_CACHE_ALERT_TTL_S:g}s with alert"
    )
    if FEED_INTERVAL_S <= 0:
        lines.append("Fill feed: off (FEED_INTERVAL_S=0)")
    else:
        fs = feed_state
        kinds = [kind for at, kind in feed_log if now - at <= window_s]
        detail = {
            "on": (
                f"{fs['count']} fills per page"
                + (f" over {fs['span_s']:.1f}s" if fs["span_s"] else "")
                + f", last page {now - fs['last_ok']:.0f}s ago"
            ),
            "quota": "sitting out the rest of a spent quota window",
            "refused": f"HTTP {fs['http']}, asked again in {max(0, fs['retry_at'] - now):.0f}s",
            "error": f"no usable answer since {now - (fs['last_ok'] or fs['since']):.0f}s",
        }.get(fs["status"], "")
        lines.append(
            f"Fill feed: {fs['status']}, every {feed_interval_s(now):.2g}s"
            + (f" ({detail})" if detail else "")
            + f"; {kinds.count('trigger')} wallet polls asked for"
            + f" (+{kinds.count('recheck')} rechecks), takes {feed_share_rps(now):.1f} req/s"
        )
    st = rate_limit_state
    if api_quota:
        for endpoint in ("matches", "positions", "markets"):
            quota = api_quota.get(endpoint)
            if quota is None:
                continue
            age = int(now - quota["seen_at"])
            reset_at = quota["reset_at"]
            window_txt = (
                f" per {quota['window_s']:.0f}s" if quota["window_s"] else ""
            )
            reset_txt = (
                f", resets in {int(reset_at - now)}s"
                if reset_at and reset_at > now
                else ""
            )
            other_txt = (
                f", others use {quota['other_rps']:.0f} req/s of it"
                if quota["other_rps"] >= 1.0
                else ""
            )
            distrust_txt = (
                ", its reset header is not a time in seconds"
                if quota["distrust_until"] > now
                else ""
            )
            lines.append(
                f"API quota {endpoint}: {quota['remaining']}/{quota['limit']}"
                f"{window_txt} left ({age}s ago{reset_txt}{other_txt}{distrust_txt})"
            )
        budget = fills_budget(now)
        share = feed_share_rps(now)
        pauses = [seconds for at, seconds in quota_pauses if now - at <= window_s]
        stalled = sum(seconds for at, seconds in poll_stalls if now - at <= window_s)
        lines.append(
            f"Fills budget: {budget:.3g} req/s"
            + (
                f" (the quota allows no more; configured {POLL_BUDGET_RPS:g})"
                if budget < POLL_BUDGET_RPS
                else ""
            )
            + (
                f", {max(QUOTA_MIN_RPS, budget - share):.3g} of it wallet by wallet"
                if share
                else ""
            )
            + f"; reserve {RL_MIN_REMAINING_PCT:g}% of a window"
            + (
                f"; sat out a window {len(pauses)}x ({sum(pauses):.0f}s)"
                if pauses
                else ""
            )
            + (f"; held back {stalled:.0f}s by spent windows" if stalled else "")
        )
        others_now = quota_others_now()
        if others_now is not None and others_now >= 1.0:
            lines.append(f"Others on the fills counter this window: {others_now:.0f} req/s")
    elif st.get("limit") and st.get("remaining") is not None:
        age = int(now - float(st.get("seen_at") or 0.0))
        reset_at = st.get("reset_at")
        reset_txt = (
            f", resets in {int(reset_at - now)}s"
            if reset_at and reset_at > now
            else ""
        )
        lines.append(
            f"API quota: {st['remaining']}/{st['limit']} remaining "
            f"({age}s ago{reset_txt}); pause below {RL_MIN_REMAINING_PCT:g}%"
        )
    else:
        lines.append("API quota: no rate-limit headers seen yet")
    watched_addrs = len(_addr_positions)
    lines.append(
        f"Positions cache: {watched_addrs} wallets "
        f"({len(_positions_inflight)} refreshing, {positions_in_line()} in line "
        f"for the {POSITIONS_BUDGET_RPS:g}/s budget) · markets cached: {len(market_cache)}"
    )
    held = sum(1 for until, _fails in _market_retry.values() if until > now)
    if held or _market_inflight:
        lines.append(
            f"Markets: {len(_market_inflight)} refreshing · {held} on retry hold"
        )
    queued = sum(len(q) for q in _outbox.values())
    lines.append(
        f"Telegram outbox: {queued} queued · {outbox_stats['sent']} sent · "
        f"{outbox_stats['retried']} retries · {outbox_stats['dropped']} dropped · "
        f"{outbox_stats['plain']} sent as plain text (since start)"
    )
    if paused_chats:
        paused_wallets = sum(len(watched.get(cid) or ()) for cid in paused_chats)
        shown = ", ".join(str(cid) for cid in list(paused_chats)[:10])
        more = f" … +{len(paused_chats) - 10}" if len(paused_chats) > 10 else ""
        lines.append(
            f"Paused chats (unreachable): {len(paused_chats)} with "
            f"{paused_wallets} wallets — {shown}{more}"
        )

    lines.append("")
    if throttled:
        lines.append(f"Currently throttled: {len(throttled)} wallets")
        for remaining, addr_, cid, level in throttled[:20]:
            lines.append(
                f"  • {addr_[:10]}…{addr_[-4:]} (chat {cid}) "
                f"— retry in {int(remaining)}s (level {level})"
            )
        if len(throttled) > 20:
            lines.append(f"  … and {len(throttled) - 20} more")
    else:
        lines.append("Currently throttled: none")

    body = "\n".join(lines)
    await update.message.reply_text(f"<pre>{body}</pre>", parse_mode="HTML")


# ---- /speedtest ------------------------------------------------------------
#
# What decides how soon an alert arrives, and which part the bot controls:
#   on-chain -> visible in the API   the API's indexing delay (nothing to tune)
#   visible  -> seen by the bot      the poll cadence + one API round trip
#   seen     -> card ready           the post-fill /v1/positions refresh
#   ready    -> delivered            Telegram
# /speedtest reports each of them from the bot's own traffic, measures the
# round trips, can step the request rate up to find where the API starts to
# answer 429, and works out the cadence that fits (one tap applies it).

# Quota test: request rates tried for one second each, lowest first, until
# the first 429. By default it stops at the 240 req/s an API key allows;
# "/speedtest full N" goes on to N.
SPEEDTEST_RAMP_LEVELS: tuple[int, ...] = (30, 60, 120, 180, 210, 240)
SPEEDTEST_RAMP_LIMIT = 600
# Polling stops this long before the first rate, for the requests already on
# their way to come back.
SPEEDTEST_SETTLE_S = 1.0
# After a 429 the test asks once a second, for at most this long, until the
# API answers again. With a per-second quota that is the first try; if it
# takes longer the quota is counted over a longer window, and a rate that
# was clean for one second says nothing about what can be kept up.
SPEEDTEST_RECOVERY_S = 12.0
# Requests measured on the spot when there is no live traffic to read the
# round trips from, and getMe round trips to Telegram.
SPEEDTEST_RTT_PROBES = 6
SPEEDTEST_TG_PROBES = 5
SPEEDTEST_RTT_WINDOW_S = 600.0
# Share of the request rate the quota test proved clean that fill polling
# may plan with. Scheduled positions refreshes take half as much again
# (POSITIONS_BUDGET_RPS); the rest is headroom for markets, commands and
# jitter.
SPEEDTEST_BUDGET_SHARE = 0.5
# Minimum poll intervals on offer. The fastest one that is at least twice a
# typical fills round trip is recommended: below that the wait for the next
# poll is already the smaller part, and every halving doubles the requests.
SPEEDTEST_FLOORS: tuple[float, ...] = (0.25, 0.5, 1.0, 2.0)
# A fill counts as seen late when the poll before the one that found it was
# longer ago than this, and than two and a half turns of the poll clock (see
# the trace in _poll_address): its wallet sat out polls then. For the others
# the "visible in the API" time is taken as the middle between those two
# polls.
ALERT_TRACE_GAP_S = 5.0
ALERT_TRACE_WINDOW_S = 24 * 3600.0
# A fill first seen later than this after it happened is not a latency
# sample: an old fill the API listed again, or one from before a long outage.
ALERT_TRACE_STALE_S = 600.0
_speedtest_lock = asyncio.Lock()
# The last measurement, so the report can be redrawn after a button tap.
_speedtest_last: dict = {}


def _percentile(values: list[float], pct: float) -> float | None:
    """Small-sample-tolerant percentile: returns max() when n < 10 so a
    5-sample p95 doesn't collapse to the same number as p50 via interpolation
    artifacts in ``statistics.quantiles``."""
    if not values:
        return None
    if len(values) < 10:
        if pct >= 0.95:
            return max(values)
        if pct <= 0.5:
            return statistics.median(values)
        return sorted(values)[max(0, int(len(values) * pct) - 1)]
    qs = statistics.quantiles(values, n=100)
    idx = max(0, min(len(qs) - 1, int(pct * 100) - 1))
    return qs[idx]


def _fmt_dur(seconds: float | None) -> str:
    """Compact duration for the /speedtest tables."""
    if seconds is None:
        return "-"
    if seconds < 0.9995:
        return f"{seconds * 1000:.0f}ms"
    if seconds < 99.95:
        return f"{seconds:.1f}s"
    return f"{seconds:.0f}s"


def _fmt_ms(ms: float | None) -> str:
    return _fmt_dur(None if ms is None else ms / 1000.0)


def _fmt_secs(seconds: float) -> str:
    """A poll interval for the reports: at most three digits below 100 s,
    whole seconds above (never "5.38e+03")."""
    return f"{seconds:.3g}" if seconds < 99.5 else f"{seconds:.0f}"


def _latency_window(endpoint: str, window_s: float, now: float) -> list[float]:
    """Latencies (ms) of the endpoint's successful requests in the window."""
    return [ms for ts, ms in api_latency.get(endpoint) or () if now - ts <= window_s]


def _trace_stages(tr: dict) -> dict:
    """The stages of one traced alert, in seconds (see alert_trace_stats)."""
    out = {"chain_seen": max(0.0, tr["seen"] - tr["exec"])}
    prev = tr["prev"]
    if not tr.get("late") and prev is not None:
        # Visible in the API somewhere between the poll that did not see it
        # yet and the one that did: taken as the middle.
        visible = min(max((prev + tr["sent"]) / 2, tr["exec"]), tr["seen"])
        out["chain_api"] = visible - tr["exec"]
        out["api_seen"] = tr["seen"] - visible
    if tr["queued"] is not None:
        out["seen_queued"] = max(0.0, tr["queued"] - tr["seen"])
        if tr["delivered"] is not None:
            out["queued_sent"] = max(0.0, tr["delivered"] - tr["queued"])
            out["total"] = max(0.0, tr["delivered"] - tr["exec"])
    return out



def alert_trace_stats(now: float | None = None) -> dict:
    """Split the delay of the recent fill alerts into its stages (seconds)."""
    now = time.time() if now is None else now
    stages: dict[str, list[float]] = {
        "chain_api": [],
        "api_seen": [],
        "chain_seen": [],
        "seen_queued": [],
        "queued_sent": [],
        "total": [],
    }
    count = carded = no_holdings = 0
    # Fills seen late (the wallet had not been polled for much longer than
    # the cadence says), by reason, and how long those took in all.
    late: dict[str, int] = {}
    late_total: list[float] = []
    # Who listed them first: the fill feed or the wallet's own poll.
    via: dict[str, int] = {}
    for tr in alert_traces:
        if now - tr["seen"] > ALERT_TRACE_WINDOW_S:
            continue
        if tr["seen"] - tr["exec"] > ALERT_TRACE_STALE_S:
            continue
        count += 1
        source = tr.get("via") or "sweep"
        via[source] = via.get(source, 0) + 1
        traced = _trace_stages(tr)
        for stage, seconds in traced.items():
            stages[stage].append(seconds)
        reason = tr.get("late")
        if reason:
            late[reason] = late.get(reason, 0) + 1
        if tr["queued"] is None:
            continue
        carded += 1
        if not tr["holdings"]:
            no_holdings += 1
        if reason and "total" in traced:
            late_total.append(traced["total"])
    return {
        "count": count,
        "carded": carded,
        "no_holdings": no_holdings,
        "stages": stages,
        "late": late,
        "late_total": late_total,
        "via": via,
    }


def _speedtest_levels(top: int | None = None) -> tuple[int, ...]:
    """The quota test's request rates, up to ``top`` req/s when given."""
    base = SPEEDTEST_RAMP_LEVELS
    if not top:
        return base
    top = max(base[0], min(int(top), SPEEDTEST_RAMP_LIMIT))
    levels = [rate for rate in base if rate <= top]
    rate = base[-1] + 60
    while rate < top:
        levels.append(rate)
        rate += 60
    if levels[-1] != top:
        levels.append(top)
    return tuple(levels)


def _speedtest_ramp_seconds(levels: tuple[int, ...]) -> int:
    """Roughly how long a quota test over ``levels`` keeps polling paused."""
    return round(SPEEDTEST_SETTLE_S + len(levels) * 1.5 + 1.0)


def _speedtest_addresses() -> list[str]:
    """The wallets the probes ask about: the watched ones, like polling."""
    by_key: dict[str, str] = {}
    for wallets in watched.values():
        for w in wallets.values():
            by_key.setdefault(w.address.lower(), w.address)
    return sorted(by_key.values()) or [SPEEDTEST_ADDRESS]


async def _speedtest_ramp(addresses: list[str], levels: tuple[int, ...]) -> dict:
    """One second of requests at each rate, lowest first, until the first
    429. Polling sits the test out (see ``_probe``), so the rates are what
    the API gets from this bot and no wallet backs off because of it."""
    # Its own connections, as many as a rate needs: the pools of the poll
    # loop and of the commands are sized for their own traffic and would cap
    # the higher rates. (A request that opens a new connection also pays for
    # the handshake, which shows in the latency columns.)
    session = aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=0, ttl_dns_cache=300)
    )
    rows: list[dict] = []
    retry_after = 0.0
    recovered: float | None = None

    def _hold(seconds: float) -> None:
        _probe["hold_until"] = time.monotonic() + seconds
        _probe["guard_until"] = time.time() + seconds + 2.0

    try:
        _hold(15.0)
        await asyncio.sleep(SPEEDTEST_SETTLE_S)
        for rate in levels:
            _hold(15.0)

            async def _one(i: int, rate: int = rate):
                await asyncio.sleep(i / rate)
                return await _speedtest_probe(
                    session, addresses[i % len(addresses)], timeout_s=8.0
                )

            results = await asyncio.gather(*(_one(i) for i in range(rate)))
            row = {"rate": rate, "ok": 0, "n429": 0, "err": 0}
            latencies: list[float] = []
            for label, latency_ms, retry in results:
                if label == "ok":
                    row["ok"] += 1
                    latencies.append(latency_ms)
                elif label == "429":
                    row["n429"] += 1
                    retry_after = max(retry_after, retry or 0.0)
                else:
                    row["err"] += 1
            row["p50"] = _percentile(latencies, 0.5)
            row["p95"] = _percentile(latencies, 0.95)
            row["bad"] = row["err"] > rate * 0.3
            rows.append(row)
            if row["n429"] or row["bad"]:
                break
            await asyncio.sleep(0.3)
        if rows and rows[-1]["n429"]:
            since = time.monotonic()
            while time.monotonic() - since < SPEEDTEST_RECOVERY_S:
                await asyncio.sleep(1.0)
                _hold(15.0)
                label, _latency_ms, retry = await _speedtest_probe(
                    session, addresses[0], timeout_s=8.0
                )
                if label == "ok":
                    recovered = time.monotonic() - since
                    break
                if label == "429":
                    retry_after = max(retry_after, retry or 0.0)
    finally:
        # Polling resumes, whatever happened. (If the API is still refusing
        # requests by then, that is no longer an artefact of the test and is
        # handled like any other 429.)
        _hold(0.5)
        await session.close()
    last = rows[-1] if rows else None
    clean = [row["rate"] for row in rows if not row["n429"] and not row["bad"]]
    return {
        "rows": rows,
        "clean": max(clean) if clean else None,
        "hit": last["rate"] if last and last["n429"] else None,
        "failed": last["rate"] if last and last["bad"] and not last["n429"] else None,
        "recovered": recovered,
        "retry_after": retry_after,
    }


# How many of everybody's latest fills /speedtest asks for when it looks
# whether the API serves them without a wallet filter.
SPEEDTEST_FEED_FIRST = 100


async def _speedtest_feed(session: aiohttp.ClientSession) -> dict:
    """Ask once for the latest fills of all wallets — /v1/orders/matches
    without a wallet filter — to see whether the API serves that, and how
    busy the platform is. (Where it does, one request can tell which wallets
    have a new fill, however many are watched.)

    Returns ``{"status": the HTTP status, 0 for no answer}`` and, for an
    answer that could be read, ``"ok"`` (the API said success), ``"count"``
    (fills returned), ``"span_s"`` (seconds between the oldest and the newest
    of them), ``"age_s"`` (seconds since the newest) and ``"watched"`` (how
    many of them involve a watched wallet)."""
    status, body = 0, None
    # (A 400 may be about the size of the page: ask again for as many as a
    # wallet's poll does.)
    for first in (SPEEDTEST_FEED_FIRST, 20):
        started = time.monotonic()
        try:
            async with session.get(
                f"{PREDICT_API}/v1/orders/matches",
                params={"first": str(first)},
                headers=_headers(),
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                # (It counts against the API's quota, like any request.)
                _note_rate_limit_headers(resp.headers, "matches", started)
                status = resp.status
                if status == 200:
                    body = await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            return {"status": 0}
        if status != 400:
            break
    if status != 200:
        return {"status": status}
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(body, dict) or not body.get("success") or not isinstance(data, list):
        return {"status": 200, "ok": False}
    fills = [m for m in data if isinstance(m, dict)]
    stamps = sorted(ts for m in fills if (ts := _executed_ts(m)) is not None)
    ours = {addr.lower() for wallets in list(watched.values()) for addr in list(wallets)}
    involved = sum(1 for m in fills if _match_signers(m) & ours)
    return {
        "status": 200,
        "ok": True,
        "count": len(fills),
        "span_s": stamps[-1] - stamps[0] if len(stamps) >= 2 else None,
        "age_s": max(0.0, time.time() - stamps[-1]) if stamps else None,
        "watched": involved,
    }


async def _speedtest_measure(bot, ramp_levels: tuple[int, ...] | None = None) -> dict:
    """Take the measurements of one /speedtest run."""
    now = time.time()
    addresses = _speedtest_addresses()
    snap: dict = {"at": now, "probe": {}, "tg_ms": [], "ramp": None}
    # API round trips: read from the bot's own polling when there is some,
    # measured on the spot otherwise.
    session = await get_http_session()
    warm = False
    for endpoint in ("matches", "positions"):
        if len(_latency_window(endpoint, SPEEDTEST_RTT_WINDOW_S, now)) >= SPEEDTEST_RTT_PROBES:
            continue
        if not warm:
            # Not measured: it may have to open the connection first.
            await _speedtest_probe(session, addresses[0])
            warm = True
        samples: list[float] = []
        for i in range(SPEEDTEST_RTT_PROBES):
            label, latency_ms, _retry = await _speedtest_probe(
                session, addresses[i % len(addresses)], endpoint
            )
            if label == "ok":
                samples.append(latency_ms)
            elif label == "429":
                break
        snap["probe"][endpoint] = samples
    for _ in range(SPEEDTEST_TG_PROBES):
        started = time.monotonic()
        try:
            await bot.get_me()
        except TelegramError:
            continue
        snap["tg_ms"].append((time.monotonic() - started) * 1000.0)
    if feed_state["status"] not in ("on", "quota"):
        # (While the fill feed runs, its own figures say more.)
        snap["feed"] = await _speedtest_feed(session)
    if ramp_levels:
        snap["ramp"] = await _speedtest_ramp(addresses, ramp_levels)
    return snap


def _speedtest_recommend(
    rtt_p50_ms: float | None, clean_rps: float | None
) -> tuple[float, float]:
    """(minimum poll interval, fills budget in req/s) that fit what was
    measured. Without a quota test the budget stays as it is; without a
    round-trip figure so does the interval. The interval is only ever
    recommended downwards: a slow round trip makes polls skip turns, which
    costs nothing, while a longer interval would make every alert later."""
    budget = POLL_BUDGET_RPS
    if clean_rps:
        budget = max(5.0, math.floor(clean_rps * SPEEDTEST_BUDGET_SHARE / 5) * 5.0)
        budget = min(budget, POLL_BUDGET_RPS_LIMITS[1])
    floor = POLL_INTERVAL_MIN
    if rtt_p50_ms is not None:
        need_s = 2 * rtt_p50_ms / 1000.0
        step = next((f for f in SPEEDTEST_FLOORS if f >= need_s), SPEEDTEST_FLOORS[-1])
        floor = min(floor, step)
    return floor, budget


def _speedtest_report(chat_id: int, snap: dict, notice: str = ""):
    """Render a measurement as (text, keyboard)."""
    now = time.time()
    n_addr = poll_state["addresses"]
    parts: list[str] = [t(chat_id, "speedtest_title")]
    if notice:
        parts.append(notice)

    # --- polling right now --------------------------------------------------
    # What the API's quota allows fill polling in the long run (None when
    # its headers don't say), and what a budget comes to under it.
    quota = api_quota.get("matches")
    quota_cap = quota_sustained("matches", now)

    def under_quota(budget: float) -> float:
        if quota_cap is None:
            return budget
        return min(budget, max(quota_cap, QUOTA_MIN_RPS))

    # The wallet-by-wallet checks get what the fill feed leaves of a budget.
    feed_on = FEED_INTERVAL_S > 0 and feed_state["status"] in ("on", "quota")
    share = feed_share_rps(now)

    def sweep_of(budget: float) -> float:
        return max(QUOTA_MIN_RPS, under_quota(budget) - share)

    # The cadence the settings make for, and the one right now: the rest of
    # the current quota window can hold it down further.
    interval_plan = poll_interval_for(n_addr, now, budget=sweep_of(POLL_BUDGET_RPS))
    interval_now = poll_interval_for(n_addr, now)
    if feed_on:
        cadence = t(
            chat_id,
            "speedtest_cadence_feed",
            wallets=n_addr,
            feed=f"{feed_interval_s(now):.2g}",
            interval=_fmt_secs(interval_plan),
            rate=f"{api_request_rate(now):.0f}",
            fills=f"{api_request_rate(now, 'matches'):.0f}",
            feed_rps=f"{api_request_rate(now, 'feed'):.0f}",
            floor=f"{POLL_INTERVAL_MIN:g}",
            budget=f"{POLL_BUDGET_RPS:g}",
        )
    else:
        cadence = t(
            chat_id,
            "speedtest_cadence",
            wallets=n_addr,
            interval=_fmt_secs(interval_plan),
            rate=f"{api_request_rate(now):.0f}",
            fills=f"{api_request_rate(now, 'matches'):.0f}",
            floor=f"{POLL_INTERVAL_MIN:g}",
            budget=f"{POLL_BUDGET_RPS:g}",
        )
    if (
        n_addr
        and interval_now > 1.5 * interval_plan + 0.5
        and not quota_window_ending("matches", now)
    ):
        reset_at = quota.get("reset_at") if quota else None
        cadence += t(
            chat_id,
            "speedtest_stalled",
            remaining=quota["remaining"] if quota else "?",
            left=f"{max(0.0, reset_at - now):.0f}" if reset_at else "?",
            now=(
                t(chat_id, "speedtest_stalled_paused")
                if interval_now > 300
                else t(chat_id, "speedtest_stalled_every", interval=_fmt_secs(interval_now))
            ),
            usual=_fmt_secs(interval_plan),
            feed=t(chat_id, "speedtest_stalled_feed" if feed_on else "speedtest_stalled_nofeed"),
        )
    if not poll_tuning_is_default():
        cadence += t(
            chat_id,
            "speedtest_cadence_tuned",
            floor=f"{_POLL_TUNING_ENV[0]:g}",
            budget=f"{_POLL_TUNING_ENV[1]:g}",
        )
    hold_s = poll_fast_hold_s(now)
    if hold_s > 0:
        cadence += t(
            chat_id,
            "speedtest_cadence_hold",
            floor=f"{max(POLL_INTERVAL, POLL_INTERVAL_MIN):g}",
            minutes=max(1, round(hold_s / 60)),
        )
    recent_429 = sum(api_counts(ep, 1800.0, now).get("429", 0) for ep in api_stats)
    if recent_429:
        cadence += t(chat_id, "speedtest_recent_429", count=recent_429)
    if quota_cap is not None:
        cadence += t(
            chat_id,
            "speedtest_quota",
            limit=quota["limit"],
            window=f"{quota['window_s']:.0f}",
            rps=f"{quota['limit'] / quota['window_s']:.0f}",
            remaining=quota["remaining"],
        )
        if quota["reset_at"] and quota["confirmed"] and quota["reset_at"] > now:
            cadence += t(chat_id, "speedtest_quota_reset", left=f"{quota['reset_at'] - now:.0f}")
        others_now = quota_others_now()
        if quota["other_rps"] >= 1.0 or (others_now or 0.0) >= 5.0:
            cadence += t(
                chat_id, "speedtest_quota_shared", other=f"{quota['other_rps']:.0f}"
            )
            if others_now is not None and others_now >= max(5.0, 2 * quota["other_rps"]):
                cadence += t(chat_id, "speedtest_quota_others_now", now=f"{others_now:.0f}")
        if quota_cap < POLL_BUDGET_RPS:
            cadence += t(
                chat_id,
                "speedtest_quota_fitted",
                budget=f"{POLL_BUDGET_RPS:g}",
                eff=f"{under_quota(POLL_BUDGET_RPS):.3g}",
                pct=f"{RL_MIN_REMAINING_PCT:g}",
            )
        history = [h for h in quota_history if now - h[0] <= 1800.0]
        rates = [others / span for _at, span, _ours, others, _least in history]
        if len(rates) >= 3 and max(rates) >= 5.0:
            cadence += t(
                chat_id,
                "speedtest_quota_history",
                windows=len(rates),
                avg=f"{statistics.fmean(rates):.0f}",
                max=f"{max(rates):.0f}",
            )
    stalled_s = sum(seconds for at, seconds in poll_stalls if now - at <= 1800.0)
    if stalled_s >= 5.0:
        cadence += t(
            chat_id,
            "speedtest_quota_stalls",
            seconds=f"{stalled_s:.0f}",
            feed=t(chat_id, "speedtest_stalled_feed" if feed_on else "speedtest_stalled_nofeed"),
        )
    elif rate_limit_state.get("limit") and now - rate_limit_state.get("seen_at", 0.0) < 600:
        cadence += t(
            chat_id,
            "speedtest_rl_headers",
            limit=rate_limit_state["limit"],
            remaining=rate_limit_state.get("remaining"),
        )
    pauses = [seconds for at, seconds in quota_pauses if now - at <= 1800.0]
    if pauses:
        cadence += t(
            chat_id,
            "speedtest_quota_pauses",
            count=len(pauses),
            seconds=f"{sum(pauses):.0f}",
        )
    parts.append(cadence)

    # --- round trips --------------------------------------------------------
    rtt: dict[str, tuple[float, float]] = {}
    rows = [f"{'p50':>7} {'p95':>7} {'n':>6}"]
    for endpoint in ("matches", "positions", "markets"):
        samples = _latency_window(endpoint, SPEEDTEST_RTT_WINDOW_S, now)
        mark = ""
        if len(samples) < SPEEDTEST_RTT_PROBES and snap["probe"].get(endpoint):
            samples, mark = snap["probe"][endpoint], " *"
        if not samples:
            continue
        p50, p95 = _percentile(samples, 0.5), _percentile(samples, 0.95)
        rtt[endpoint] = (p50, p95)
        rows.append(
            f"{_fmt_ms(p50):>7} {_fmt_ms(p95):>7} {len(samples):>6}  {endpoint}{mark}"
        )
    tg_p50 = _percentile(snap["tg_ms"], 0.5)
    if tg_p50 is not None:
        rows.append(
            f"{_fmt_ms(tg_p50):>7} {_fmt_ms(max(snap['tg_ms'])):>7} "
            f"{len(snap['tg_ms']):>6}  telegram *"
        )
    parts.append(
        t(chat_id, "speedtest_rtt_title") + "\n<pre>" + "\n".join(rows) + "</pre>"
    )

    # --- where an alert's time goes ---------------------------------------
    stats = alert_trace_stats(now)
    stages = stats["stages"]
    lag_p50 = wait_p50 = card_p50 = None
    if stats["count"]:
        split = len(stages["chain_api"]) >= max(3, stats["count"] // 2)
        shown = (["chain_api", "api_seen"] if split else ["chain_seen"]) + [
            "seen_queued",
            "queued_sent",
            "total",
        ]
        rows = [f"{'p50':>7} {'p90':>7}"]
        for stage in shown:
            values = stages[stage]
            if not values:
                continue
            rows.append(
                f"{_fmt_dur(_percentile(values, 0.5)):>7} "
                f"{_fmt_dur(_percentile(values, 0.9)):>7}  "
                f"{t(chat_id, 'speedtest_stage_' + stage)}"
            )
        if split:
            lag_p50 = _percentile(stages["chain_api"], 0.5)
            wait_p50 = _percentile(stages["api_seen"], 0.5)
        card_p50 = _percentile(stages["seen_queued"], 0.5)
        block = (
            t(chat_id, "speedtest_pipe_title", count=stats["count"])
            + "\n<pre>" + "\n".join(rows) + "</pre>"
        )
        if stats["no_holdings"]:
            block += "\n" + t(
                chat_id,
                "speedtest_pipe_noholdings",
                count=stats["no_holdings"],
                total=stats["carded"],
                wait=f"{FILL_POSITIONS_WAIT_S:g}",
            )
        if stats["late"]:
            reasons = [
                t(chat_id, "speedtest_late_" + reason, n=stats["late"][reason])
                for reason in ("quota", "backoff", "own", "test", "other")
                if stats["late"].get(reason)
            ]
            block += "\n" + t(
                chat_id,
                "speedtest_pipe_late",
                count=sum(stats["late"].values()),
                reasons=", ".join(reasons),
                p50=_fmt_dur(_percentile(stats["late_total"], 0.5)),
                max=_fmt_dur(max(stats["late_total"], default=None)),
            )
        if stats["via"].get("feed") or feed_on:
            block += "\n" + t(
                chat_id,
                "speedtest_pipe_via",
                feed=stats["via"].get("feed", 0),
                sweep=stats["via"].get("sweep", 0),
            )
        parts.append(block)
    else:
        parts.append(t(chat_id, "speedtest_pipe_none"))

    # --- request quota ------------------------------------------------------
    ramp = snap.get("ramp")
    clean_rps: float | None = None
    if ramp and ramp["rows"]:
        rows = [f"{'req/s':>5} {'ok':>4} {'429':>4} {'err':>4} {'p50':>7} {'p95':>7}"]
        for row in ramp["rows"]:
            rows.append(
                f"{row['rate']:>5} {row['ok']:>4} {row['n429']:>4} {row['err']:>4} "
                f"{_fmt_ms(row['p50']):>7} {_fmt_ms(row['p95']):>7}"
            )
        if ramp["hit"] is not None and ramp["recovered"] is None:
            retry = ramp["retry_after"]
            verdict = t(
                chat_id,
                "speedtest_ramp_stuck",
                rate=ramp["hit"],
                seconds=f"{SPEEDTEST_RECOVERY_S:g}",
                retry=f" (Retry-After {retry:.0f}s)" if retry else "",
            )
        elif ramp["hit"] is not None and ramp["clean"] is not None:
            clean_rps = ramp["clean"]
            verdict = t(
                chat_id,
                "speedtest_ramp_hit",
                rate=ramp["hit"],
                clean=ramp["clean"],
                recovered=_fmt_dur(ramp["recovered"]),
            )
        elif ramp["hit"] is not None:
            # Refused at the lowest rate already: what did get through in
            # that second is the best figure there is.
            clean_rps = ramp["rows"][-1]["ok"] or None
            verdict = t(
                chat_id,
                "speedtest_ramp_hit_first",
                rate=ramp["hit"],
                ok=ramp["rows"][-1]["ok"],
                recovered=_fmt_dur(ramp["recovered"]),
            )
        elif ramp["failed"] is not None:
            clean_rps = ramp["clean"]
            verdict = t(chat_id, "speedtest_ramp_errors", rate=ramp["failed"])
        else:
            clean_rps = ramp["clean"]
            verdict = t(chat_id, "speedtest_ramp_clean", rate=ramp["clean"])
        parts.append(
            t(chat_id, "speedtest_ramp_title")
            + "\n<pre>" + "\n".join(rows) + "</pre>\n" + verdict
        )
    elif quota_cap is not None:
        parts.append(t(chat_id, "speedtest_ramp_known"))
    else:
        parts.append(
            t(
                chat_id,
                "speedtest_ramp_not_run",
                top=SPEEDTEST_RAMP_LEVELS[-1],
                seconds=_speedtest_ramp_seconds(SPEEDTEST_RAMP_LEVELS),
            )
        )

    # --- the fill feed -------------------------------------------------------
    status = feed_state["status"]
    feed_lines: list[str] = []
    if feed_on and status == "quota":
        feed_lines.append(t(chat_id, "speedtest_feed_quota"))
    elif feed_on:
        rtt_feed = _percentile(_latency_window("feed", SPEEDTEST_RTT_WINDOW_S, now), 0.5)
        kinds = [kind for at, kind in feed_log if now - at <= 1800.0]
        count, span = feed_state["count"], feed_state["span_s"]
        fields = {
            "interval": f"{feed_interval_s(now):.2g}",
            "rtt": _fmt_ms(rtt_feed),
            "triggers": kinds.count("trigger"),
            "rechecks": kinds.count("recheck"),
        }
        if count >= 2 and span:
            feed_lines.append(
                t(
                    chat_id,
                    "speedtest_feed_live",
                    count=count,
                    span=_fmt_dur(span),
                    rate=f"{(count - 1) / span:.2g}",
                    **fields,
                )
            )
        else:
            feed_lines.append(t(chat_id, "speedtest_feed_live_thin", **fields))
    elif FEED_INTERVAL_S > 0 and status == "refused":
        feed_lines.append(
            t(
                chat_id,
                "speedtest_feed_refused",
                status=feed_state["http"],
                minutes=max(1, round((feed_state["retry_at"] - now) / 60)),
            )
        )
    elif FEED_INTERVAL_S > 0 and status == "error":
        feed_lines.append(
            t(
                chat_id,
                "speedtest_feed_error",
                seconds=f"{now - (feed_state['last_ok'] or feed_state['since']):.0f}",
            )
        )
    elif FEED_INTERVAL_S > 0:
        feed_lines.append(t(chat_id, "speedtest_feed_starting"))
    # What one request for everybody's fills got just now (asked only while
    # the feed does not run).
    feed = snap.get("feed")
    if feed and status == "refused" and not feed.get("ok") and FEED_INTERVAL_S > 0:
        feed = None
    if not feed_on and feed and feed.get("status"):
        if feed.get("ok"):
            span = feed.get("span_s")
            if feed["count"] >= 2 and span:
                block = t(
                    chat_id,
                    "speedtest_feed_ok",
                    count=feed["count"],
                    span=_fmt_dur(span),
                    rate=f"{(feed['count'] - 1) / span:.2g}",
                    age=_fmt_dur(feed.get("age_s")),
                )
            else:
                block = t(chat_id, "speedtest_feed_thin", count=feed["count"])
            if feed.get("watched"):
                block += t(chat_id, "speedtest_feed_watched", n=feed["watched"])
            if FEED_INTERVAL_S <= 0:
                block += t(chat_id, "speedtest_feed_disabled")
        else:
            block = t(
                chat_id,
                "speedtest_feed_no",
                status=f"HTTP {feed['status']}"
                + (", success=false" if feed["status"] == 200 else ""),
            )
        feed_lines.append(block)
    if feed_lines:
        parts.append("\n".join(feed_lines))

    # --- recommendation -----------------------------------------------------
    m_p50, m_p95 = rtt.get("matches", (None, None))
    rec_floor, rec_budget = _speedtest_recommend(m_p50, clean_rps)
    if abs(under_quota(rec_budget) - under_quota(POLL_BUDGET_RPS)) <= 1e-9:
        # Under the API's quota both come to the same: no point in changing
        # the setting (which also follows the quota should it be raised).
        rec_budget = POLL_BUDGET_RPS
    # What the settings plan for, leaving a 429 hold aside.
    plan_now = max(POLL_INTERVAL_MIN, n_addr / sweep_of(POLL_BUDGET_RPS))
    rec_interval = max(rec_floor, n_addr / sweep_of(rec_budget))
    budget_changed = abs(rec_budget - POLL_BUDGET_RPS) > 1e-9
    floor_changed = abs(rec_floor - POLL_INTERVAL_MIN) > 1e-9
    changed = budget_changed or abs(rec_interval - plan_now) > 1e-9
    rec_lines = [t(chat_id, "speedtest_rec_title")]
    if m_p50 is None and not clean_rps:
        rec_lines.append(t(chat_id, "speedtest_rec_no_data"))
        changed = False
    elif changed:
        rec_lines.append(
            t(
                chat_id,
                "speedtest_rec_change",
                floor=f"{rec_floor:g}",
                budget=f"{rec_budget:g}",
                interval=_fmt_secs(rec_interval),
                now=_fmt_secs(plan_now),
                rate=f"{n_addr / rec_interval:.0f}",
                wait_now=f"{plan_now / 2:.2g}",
                wait_new=f"{rec_interval / 2:.2g}",
            )
        )
        if floor_changed and m_p50 is not None:
            rec_lines.append(t(chat_id, "speedtest_rec_basis_floor", rtt=_fmt_ms(m_p50)))
        if budget_changed:
            rec_lines.append(
                t(chat_id, "speedtest_rec_basis_budget", clean=f"{clean_rps:g}")
            )
    elif feed_on:
        rec_lines.append(
            t(
                chat_id,
                "speedtest_rec_keep_feed",
                feed=f"{feed_interval_s(now):.2g}",
                wait=f"{feed_interval_s(now) / 2:.2g}",
                interval=_fmt_secs(plan_now),
            )
        )
    else:
        rec_lines.append(
            t(
                chat_id,
                "speedtest_rec_keep",
                interval=_fmt_secs(plan_now),
                wait=f"{plan_now / 2:.2g}",
            )
        )
    if n_addr and n_addr / sweep_of(rec_budget) > rec_floor + 1e-9:
        if quota_cap is not None and quota_cap < rec_budget and feed_on:
            bound = t(
                chat_id,
                "speedtest_rec_feed_bound",
                wallets=n_addr,
                rate=f"{sweep_of(rec_budget):.3g}",
            )
        elif quota_cap is not None and quota_cap < rec_budget:
            bound = t(
                chat_id,
                "speedtest_rec_quota_bound",
                wallets=n_addr,
                rate=f"{sweep_of(rec_budget):.3g}",
                limit=quota["limit"],
                window=f"{quota['window_s']:.0f}",
                pct=f"{RL_MIN_REMAINING_PCT:g}",
            )
        else:
            bound = t(
                chat_id,
                "speedtest_rec_budget_bound",
                wallets=n_addr,
                budget=f"{rec_budget:g}",
            )
            room = (
                0.0
                if quota_cap is None
                else min(math.floor(quota_cap / 5) * 5.0, POLL_BUDGET_RPS_LIMITS[1])
            )
            if room > rec_budget:
                # (No more than polling at the minimum interval can use.)
                need = math.ceil(n_addr / rec_floor / 5) * 5.0
                bound += t(
                    chat_id,
                    "speedtest_rec_budget_room",
                    cap=f"{room:g}",
                    budget=f"{max(rec_budget, min(room, need)):g}",
                    floor=f"{rec_floor:g}",
                )
            elif quota_cap is None and not pauses and (
                not ramp or (ramp["hit"] is None and ramp["failed"] is None)
            ):
                # No limit found (yet): a longer test could prove a higher
                # rate.
                bound += t(chat_id, "speedtest_rec_budget_more")
        rec_lines.append(bound)
    if pauses and quota_cap is None:
        # Sitting windows out although the cadence could not be fitted to
        # the quota (its headers don't say when a window ends).
        rec_lines.append(
            t(chat_id, "speedtest_hint_quota_pauses", floor=f"{POLL_INTERVAL_MIN:g}")
        )
    if recent_429 and not (ramp and ramp["rows"]):
        rec_lines.append(t(chat_id, "speedtest_hint_429"))
    if lag_p50 is not None and wait_p50 is not None and lag_p50 >= 2 * max(wait_p50, 0.05):
        rec_lines.append(t(chat_id, "speedtest_hint_lag", lag=_fmt_dur(lag_p50)))
    if card_p50 is not None and card_p50 >= 0.5:
        rec_lines.append(
            t(
                chat_id,
                "speedtest_hint_positions",
                wait=_fmt_dur(card_p50),
                limit=f"{FILL_POSITIONS_WAIT_S:g}",
            )
        )
    in_line = positions_in_line()
    if n_addr and in_line >= max(5, n_addr // 5):
        rec_lines.append(
            t(
                chat_id,
                "speedtest_hint_positions_queue",
                waiting=in_line,
                wallets=n_addr,
                budget=f"{POSITIONS_BUDGET_RPS:g}",
            )
        )
    if m_p50 is not None and m_p50 >= 250:
        rec_lines.append(t(chat_id, "speedtest_hint_api_far", ms=f"{m_p50:.0f}"))
    if tg_p50 is not None and tg_p50 >= 150:
        rec_lines.append(t(chat_id, "speedtest_hint_tg_far", ms=f"{tg_p50:.0f}"))
    if m_p95 is not None and n_addr:
        # Fills requests in flight at the recommended cadence.
        in_flight = (n_addr / rec_interval) * (m_p95 / 1000.0)
        if POLL_CONCURRENCY < in_flight * 1.5:
            rec_lines.append(
                t(
                    chat_id,
                    "speedtest_hint_concurrency",
                    value=POLL_CONCURRENCY,
                    rate=f"{POLL_CONCURRENCY / (m_p95 / 1000.0):.0f}",
                )
            )
    parts.append("\n".join(rec_lines))
    parts.append(t(chat_id, "speedtest_note"))

    buttons = []
    if not (ramp and ramp["rows"]) and quota_cap is None:
        buttons.append(
            [InlineKeyboardButton(t(chat_id, "btn_speedtest_ramp"), callback_data="st:ramp")]
        )
    if changed:
        buttons.append(
            [
                InlineKeyboardButton(
                    t(
                        chat_id,
                        "btn_speedtest_apply",
                        floor=f"{rec_floor:g}",
                        budget=f"{rec_budget:g}",
                    ),
                    callback_data=f"st:apply:{rec_floor:g}:{rec_budget:g}",
                )
            ]
        )
    if not poll_tuning_is_default():
        buttons.append(
            [InlineKeyboardButton(t(chat_id, "btn_speedtest_reset"), callback_data="st:reset")]
        )
    return "\n\n".join(parts), (InlineKeyboardMarkup(buttons) if buttons else None)


def _speedtest_applied(chat_id: int) -> str:
    """The confirmation of a cadence set from Telegram."""
    text = t(
        chat_id,
        "speedtest_applied",
        floor=f"{POLL_INTERVAL_MIN:g}",
        budget=f"{POLL_BUDGET_RPS:g}",
    )
    quota_cap = quota_sustained("matches")
    if quota_cap is not None and quota_cap < POLL_BUDGET_RPS:
        text += t(
            chat_id,
            "speedtest_applied_quota",
            eff=f"{max(quota_cap, QUOTA_MIN_RPS):.3g}",
        )
    return text


def _speedtest_tuning_args(args: list[str]) -> tuple[float, float] | None:
    """Parse "<seconds> [budget]" (/speedtest set, the apply button); None
    when malformed or out of range."""
    try:
        floor = float(args[0])
        budget = float(args[1]) if len(args) > 1 else POLL_BUDGET_RPS
    except (IndexError, ValueError):
        return None
    lo, hi = POLL_INTERVAL_MIN_LIMITS
    if not (lo <= floor <= hi):
        return None
    lo, hi = POLL_BUDGET_RPS_LIMITS
    if not (lo <= budget <= hi):
        return None
    return floor, budget


async def cmd_speedtest(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Admin-only: measure this deployment and say which cadence fits it.

    /speedtest                    report: round trips, where the time of
                                  real alerts goes, recommendation
    /speedtest full [max req/s]   the same plus the quota test
    /speedtest set <s> [budget]   set the cadence by hand
    /speedtest reset              back to the environment's settings

    The probes bypass _record_api, so the synthetic load neither shows up in
    /apistatus nor puts the fast cadence on hold.
    """
    chat_id = update.effective_chat.id
    if not is_admin(chat_id):
        await update.message.reply_text(t(chat_id, "admin_only"))
        return
    args = [a.lower() for a in (ctx.args or [])]
    mode = args[0] if args else ""

    if mode == "reset":
        save_poll_tuning(None, None)
        await update.message.reply_text(
            t(
                chat_id,
                "speedtest_reset_done",
                floor=f"{POLL_INTERVAL_MIN:g}",
                budget=f"{POLL_BUDGET_RPS:g}",
            )
        )
        return
    if mode == "set":
        tuning = _speedtest_tuning_args(args[1:])
        if tuning is None:
            await update.message.reply_text(t(chat_id, "speedtest_usage"))
            return
        save_poll_tuning(*tuning)
        await update.message.reply_text(_speedtest_applied(chat_id))
        return
    ramp_levels = None
    if mode in ("full", "ramp", "quota"):
        top = int(args[1]) if len(args) > 1 and args[1].isdigit() else None
        ramp_levels = _speedtest_levels(top)
    elif mode:
        await update.message.reply_text(t(chat_id, "speedtest_usage"))
        return

    if _speedtest_lock.locked():
        await update.message.reply_text(t(chat_id, "speedtest_busy"))
        return
    async with _speedtest_lock:
        if ramp_levels:
            running = t(
                chat_id,
                "speedtest_ramp_running",
                seconds=_speedtest_ramp_seconds(ramp_levels),
            )
        else:
            running = t(chat_id, "speedtest_running")
        progress = await update.message.reply_text(running)
        snap = await _speedtest_measure(ctx.bot, ramp_levels)
        _speedtest_last.clear()
        _speedtest_last.update(snap)
    text, markup = _speedtest_report(chat_id, snap)
    try:
        await progress.edit_text(
            text, parse_mode="HTML", reply_markup=markup, disable_web_page_preview=True
        )
    except Exception:
        # Edit can fail if the message is too old or content too long; fall
        # back to a fresh send so the admin still sees results.
        await update.message.reply_text(
            text, parse_mode="HTML", reply_markup=markup, disable_web_page_preview=True
        )


async def _speedtest_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE, data: str):
    """The buttons under the /speedtest report: st:ramp,
    st:apply:<seconds>:<budget> and st:reset."""
    query = update.callback_query
    chat_id = update.effective_chat.id
    if not is_admin(chat_id):
        await ctx.bot.send_message(chat_id=chat_id, text=t(chat_id, "admin_only"))
        return
    parts = data.split(":")
    action = parts[1] if len(parts) > 1 else ""
    notice = ""
    if action == "ramp":
        if _speedtest_lock.locked():
            await ctx.bot.send_message(chat_id=chat_id, text=t(chat_id, "speedtest_busy"))
            return
        async with _speedtest_lock:
            await _safe_edit(
                query,
                t(
                    chat_id,
                    "speedtest_ramp_running",
                    seconds=_speedtest_ramp_seconds(SPEEDTEST_RAMP_LEVELS),
                ),
            )
            snap = await _speedtest_measure(ctx.bot, SPEEDTEST_RAMP_LEVELS)
            _speedtest_last.clear()
            _speedtest_last.update(snap)
    elif action == "apply":
        tuning = _speedtest_tuning_args(parts[2:])
        if tuning is None:
            return
        save_poll_tuning(*tuning)
        notice = _speedtest_applied(chat_id)
    elif action == "reset":
        save_poll_tuning(None, None)
        notice = t(
            chat_id,
            "speedtest_reset_done",
            floor=f"{POLL_INTERVAL_MIN:g}",
            budget=f"{POLL_BUDGET_RPS:g}",
        )
    else:
        return
    snap = _speedtest_last or {"at": time.time(), "probe": {}, "tg_ms": [], "ramp": None}
    text, markup = _speedtest_report(chat_id, snap, notice)
    if not await _safe_edit(
        query, text, parse_mode="HTML", reply_markup=markup, disable_web_page_preview=True
    ):
        await ctx.bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode="HTML",
            reply_markup=markup,
            disable_web_page_preview=True,
        )


async def cmd_threshold(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if len(ctx.args) < 2:
        await update.message.reply_text(t(chat_id, "usage_threshold"))
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "not_found"))
        return
    try:
        pct = float(ctx.args[1])
    except ValueError:
        await update.message.reply_text(t(chat_id, "usage_threshold"))
        return
    pct = max(0.0, min(100.0, pct))
    target.change_threshold_pct = pct
    save_watch(target)
    await update.message.reply_text(
        t(chat_id, "threshold_set", addr=fmt_addr(addr), pct=f"{pct:g}"),
        parse_mode="HTML",
    )


async def cmd_interval(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if len(ctx.args) < 2:
        await update.message.reply_text(t(chat_id, "usage_interval"))
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "not_found"))
        return
    try:
        sec = int(ctx.args[1])
    except ValueError:
        await update.message.reply_text(t(chat_id, "usage_interval"))
        return
    if sec != 0 and sec < 5:
        await update.message.reply_text(t(chat_id, "interval_too_small"))
        return
    target.poll_interval_s = sec
    save_watch(target)
    await update.message.reply_text(
        t(chat_id, "interval_set", addr=fmt_addr(addr), sec=sec),
        parse_mode="HTML",
    )


DIGEST_PRESET_MINUTES: tuple[int, ...] = (15, 30, 60, 120, 240, 720)


def _digest_card(chat_id: int) -> tuple[str, InlineKeyboardMarkup]:
    """Build the picker card text + inline keyboard for /digest.

    Off → an explanatory blurb plus the preset row.
    On  → cadence / pending / next-flush summary plus the preset row with
          the active interval marked ✅.
    """
    state = chat_digests.get(chat_id)
    active_min = (
        state.interval_s // 60 if state and state.interval_s > 0 else 0
    )
    if active_min > 0:
        now = time.time()
        elapsed = max(0.0, now - state.last_sent_ts) if state.last_sent_ts > 0 else 0
        remaining = max(0.0, state.interval_s - elapsed)
        text = t(
            chat_id,
            "digest_picker_on",
            interval=_fmt_delay(state.interval_s),
            entries=len(state.entries),
            remaining=_fmt_delay(remaining),
        )
    else:
        text = t(chat_id, "digest_picker_off")

    # Preset rows — keep at most 3 buttons per row so labels stay readable.
    rows: list[list[InlineKeyboardButton]] = []
    row: list[InlineKeyboardButton] = []
    for minutes in DIGEST_PRESET_MINUTES:
        if minutes % 60 == 0:
            label = f"{minutes // 60}h"
        else:
            label = f"{minutes}m"
        if minutes == active_min:
            label = f"✅ {label}"
        row.append(
            InlineKeyboardButton(label, callback_data=f"dgst:set:{minutes}")
        )
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    # Off + custom row.
    off_label = t(chat_id, "digest_btn_off")
    if active_min == 0:
        off_label = f"✅ {off_label}"
    rows.append([
        InlineKeyboardButton(off_label, callback_data="dgst:set:0"),
        InlineKeyboardButton(
            t(chat_id, "digest_btn_custom"), callback_data="dgst:custom"
        ),
    ])
    return text, InlineKeyboardMarkup(rows)


def _digest_apply(chat_id: int, minutes: int) -> None:
    """Enable (minutes > 0) or disable (minutes == 0) the digest for this chat
    and persist the new config."""
    if minutes <= 0:
        if chat_id in chat_digests:
            del chat_digests[chat_id]
        save_chat_digest(chat_id)
        return
    interval_s = minutes * 60
    state = chat_digests.get(chat_id)
    if state is None:
        state = DigestState(interval_s=interval_s, last_sent_ts=time.time())
        chat_digests[chat_id] = state
    else:
        state.interval_s = interval_s
        # Re-anchor so the new cadence starts now rather than firing
        # immediately if the previous window already elapsed.
        state.last_sent_ts = time.time()
    save_chat_digest(chat_id)


def _set_pending_digest(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int) -> None:
    ctx.user_data["pending_digest"] = {"chat_id": chat_id}


def _pop_pending_digest(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_digest", None)


async def cmd_digest(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Configure the periodic activity digest for this chat.

    /digest             — open the tap-to-pick card
    /digest off | 0     — disable
    /digest <minutes>   — enable with that cadence (1–1440)
    """
    chat_id = update.effective_chat.id
    if not ctx.args:
        text, markup = _digest_card(chat_id)
        await update.message.reply_text(
            text, parse_mode="HTML", reply_markup=markup
        )
        return

    arg = ctx.args[0].strip().lower()
    if arg in ("off", "关闭", "停", "0"):
        _digest_apply(chat_id, 0)
        await update.message.reply_text(t(chat_id, "digest_off_ok"), parse_mode="HTML")
        return

    try:
        minutes = int(arg)
    except ValueError:
        await update.message.reply_text(t(chat_id, "digest_invalid"), parse_mode="HTML")
        return
    if not (1 <= minutes <= 1440):
        await update.message.reply_text(t(chat_id, "digest_invalid"), parse_mode="HTML")
        return

    _digest_apply(chat_id, minutes)
    await update.message.reply_text(
        t(chat_id, "digest_set", interval=_fmt_delay(minutes * 60)),
        parse_mode="HTML",
    )


async def cmd_dustinterval(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Set per-wallet dust-summary flush interval.

    Accepts an integer number of seconds, or a trailing unit: "5m" = 300s,
    "1h" = 3600s. Stored sentinels: 0 = fall back to global default, -1 =
    explicitly disabled (every poll). Users can also pass "off" / "关闭"
    to disable batching on a single wallet.
    """
    chat_id = update.effective_chat.id
    if len(ctx.args) < 2:
        await update.message.reply_text(t(chat_id, "usage_dustinterval"))
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "not_found"))
        return
    sec = _parse_dust_interval_raw(ctx.args[1])
    if sec is None:
        await update.message.reply_text(t(chat_id, "dustinterval_too_small"))
        return
    await _apply_dust_interval(ctx, chat_id, addr, target, sec)


async def _apply_dust_interval(
    ctx: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    addr: str,
    target: WatchedWallet,
    sec: int,
):
    """Persist a new dust interval and send the right confirmation message."""
    target.dust_interval_s = sec
    # Switching to 0/-1 lets the next poll drain; a new positive value
    # restarts the batch window so it honors the new duration.
    if sec > 0 and target.pending_dust_fills:
        target.last_dust_flush = time.time()
    save_watch(target)
    if sec == -1:
        reply = t(chat_id, "dustinterval_off", addr=fmt_addr(addr))
    elif sec == 0:
        reply = t(chat_id, "dustinterval_set_default", addr=fmt_addr(addr))
    else:
        reply = t(chat_id, "dustinterval_set", addr=fmt_addr(addr), sec=sec)
    await ctx.bot.send_message(chat_id=chat_id, text=reply, parse_mode="HTML")


MINFILL_PRESETS: tuple[float, ...] = (0.0, 0.5, 1.0, 5.0)
# Dust-interval presets, in seconds. -1 is the "every poll" sentinel; 0 is
# not a preset because it means "follow global default" (available via the
# dedicated Default button).
DUSTINTERVAL_PRESETS: tuple[int, ...] = (-1, 1800, 3600, 28800)


def _fmt_dust_interval(chat_id: int, sec: int) -> str:
    """Human-readable label for an effective dust-interval (used in the body).

    `sec == 0` here represents "every poll" (effective); callers that need to
    distinguish "follow global" should pass the resolved value in.
    """
    if sec <= 0:
        return t(chat_id, "dust_label_every_poll")
    if sec % 3600 == 0:
        return t(chat_id, "dust_label_hours", hours=sec // 3600)
    if sec % 60 == 0:
        return t(chat_id, "dust_label_minutes", mins=sec // 60)
    return t(chat_id, "dust_label_seconds", sec=sec)


def _effective_dust_interval(target: WatchedWallet) -> int:
    """Resolve the effective interval honoring -1/0/positive sentinels.

    Lookup order: wallet override (0 = inherit) → chat-level default
    (same -1/0/>0 sentinels) → env DUST_INTERVAL.
    """
    if target.dust_interval_s < 0:
        return 0
    if target.dust_interval_s > 0:
        return target.dust_interval_s
    cd = chat_defaults.get(target.chat_id, {})
    chat_val = int(cd.get("dust_interval_s", 0) or 0)
    if chat_val < 0:
        return 0
    if chat_val > 0:
        return chat_val
    return DUST_INTERVAL


def _effective_min_fill(target: WatchedWallet) -> float:
    """Resolve the effective dust floor.

    Lookup order: wallet override (>0 = use it) → chat-level default
    (>0 = use it) → env MIN_FILL_USD.
    """
    if target.min_fill_usd > 0:
        return target.min_fill_usd
    cd = chat_defaults.get(target.chat_id, {})
    chat_val = float(cd.get("min_fill_usd", 0) or 0)
    if chat_val > 0:
        return chat_val
    return MIN_FILL_USD


def _minfill_body(chat_id: int, addr: str, target: WatchedWallet) -> str:
    """Picker body: shows both dust floor and dust-summary interval."""
    floor = _effective_min_fill(target)
    floor_fallback = (
        t(chat_id, "minfill_picker_fallback")
        if target.min_fill_usd == 0 and floor > 0
        else ""
    )
    interval_sec = _effective_dust_interval(target)
    interval_label = _fmt_dust_interval(chat_id, interval_sec)
    interval_fallback = (
        t(chat_id, "minfill_picker_fallback") if target.dust_interval_s == 0 else ""
    )
    return "\n".join(
        [
            t(chat_id, "minfill_picker_title", addr=fmt_addr(addr)),
            "",
            t(chat_id, "minfill_picker_floor", usd=floor, fallback=floor_fallback),
            t(
                chat_id,
                "minfill_picker_interval",
                interval=interval_label,
                fallback=interval_fallback,
            ),
            "",
            t(chat_id, "minfill_picker_hint"),
        ]
    )


def _dust_preset_label(chat_id: int, sec: int) -> str:
    """Short label for an interval preset button — keeps buttons compact."""
    if sec < 0:
        return t(chat_id, "dustinterval_preset_every_poll")
    if sec % 3600 == 0:
        return t(chat_id, "dust_btn_hours", hours=sec // 3600)
    if sec % 60 == 0:
        return t(chat_id, "dust_btn_minutes", mins=sec // 60)
    return t(chat_id, "dust_btn_seconds", sec=sec)


def _minfill_keyboard(chat_id: int, addr: str, target: WatchedWallet) -> InlineKeyboardMarkup:
    # Row 1 — dust-floor presets (💰).
    current = target.min_fill_usd
    floor_row = []
    for usd in MINFILL_PRESETS:
        if usd == 0:
            label = t(chat_id, "minfill_preset_off")
        else:
            label = f"${usd:g}"
        if abs(current - usd) < 1e-6:
            label = f"✅ {label}"
        floor_row.append(
            InlineKeyboardButton(label, callback_data=f"minfill:set:{addr}:{usd:g}")
        )
    floor_row.append(
        InlineKeyboardButton(
            t(chat_id, "btn_minfill_custom"),
            callback_data=f"minfill:custom:{addr}",
        )
    )

    # Row 2 — dust-interval presets (⏱).
    interval_row = []
    for sec in DUSTINTERVAL_PRESETS:
        label = _dust_preset_label(chat_id, sec)
        if sec == target.dust_interval_s:
            label = f"✅ {label}"
        interval_row.append(
            InlineKeyboardButton(label, callback_data=f"minfill:dset:{addr}:{sec}")
        )
    interval_row.append(
        InlineKeyboardButton(
            t(chat_id, "btn_dustinterval_custom"),
            callback_data=f"minfill:dcustom:{addr}",
        )
    )

    # Row 3 — follow-global + back.
    default_label = t(chat_id, "btn_dustinterval_default")
    if target.dust_interval_s == 0:
        default_label = f"✅ {default_label}"
    bottom_row = [
        InlineKeyboardButton(default_label, callback_data=f"minfill:ddefault:{addr}"),
        InlineKeyboardButton(
            t(chat_id, "btn_back"), callback_data=f"minfill:close:{addr}"
        ),
    ]
    return InlineKeyboardMarkup([floor_row, interval_row, bottom_row])


def _chatdef_body(chat_id: int) -> str:
    """Body for the chat-level defaults picker."""
    cd = chat_defaults.get(chat_id, {})
    floor_raw = float(cd.get("min_fill_usd", 0) or 0)
    dust_raw = int(cd.get("dust_interval_s", 0) or 0)
    floor = floor_raw if floor_raw > 0 else MIN_FILL_USD
    floor_fallback = (
        t(chat_id, "chatdef_picker_fallback") if floor_raw == 0 and floor > 0 else ""
    )
    if dust_raw < 0:
        interval_sec = 0
    elif dust_raw > 0:
        interval_sec = dust_raw
    else:
        interval_sec = DUST_INTERVAL
    interval_label = _fmt_dust_interval(chat_id, interval_sec)
    interval_fallback = (
        t(chat_id, "chatdef_picker_fallback") if dust_raw == 0 else ""
    )
    return "\n".join(
        [
            t(chat_id, "chatdef_picker_title"),
            "",
            t(chat_id, "chatdef_picker_floor", usd=floor, fallback=floor_fallback),
            t(
                chat_id,
                "chatdef_picker_interval",
                interval=interval_label,
                fallback=interval_fallback,
            ),
            "",
            t(chat_id, "chatdef_picker_hint"),
        ]
    )


def _chatdef_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    cd = chat_defaults.get(chat_id, {})
    floor_raw = float(cd.get("min_fill_usd", 0) or 0)
    dust_raw = int(cd.get("dust_interval_s", 0) or 0)

    # Row 1 — floor presets.
    floor_row = []
    for usd in MINFILL_PRESETS:
        label = (
            t(chat_id, "minfill_preset_off") if usd == 0 else f"${usd:g}"
        )
        if abs(floor_raw - usd) < 1e-6:
            label = f"✅ {label}"
        floor_row.append(
            InlineKeyboardButton(label, callback_data=f"cdef:set:{usd:g}")
        )
    floor_row.append(
        InlineKeyboardButton(
            t(chat_id, "btn_minfill_custom"),
            callback_data="cdef:custom",
        )
    )

    # Row 2 — interval presets.
    interval_row = []
    for sec in DUSTINTERVAL_PRESETS:
        label = _dust_preset_label(chat_id, sec)
        if sec == dust_raw:
            label = f"✅ {label}"
        interval_row.append(
            InlineKeyboardButton(label, callback_data=f"cdef:dset:{sec}")
        )
    interval_row.append(
        InlineKeyboardButton(
            t(chat_id, "btn_dustinterval_custom"),
            callback_data="cdef:dcustom",
        )
    )

    # Row 3 — back.
    return InlineKeyboardMarkup(
        [
            floor_row,
            interval_row,
            [InlineKeyboardButton(t(chat_id, "btn_back"), callback_data="cdef:close")],
        ]
    )


async def _show_chatdef_picker(
    ctx: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    *,
    query=None,
):
    body = _chatdef_body(chat_id)
    markup = _chatdef_keyboard(chat_id)
    if query is not None and await _safe_edit(
        query, body, parse_mode="HTML", reply_markup=markup
    ):
        return
    await ctx.bot.send_message(
        chat_id=chat_id, text=body, parse_mode="HTML", reply_markup=markup
    )


async def _show_minfill_picker(
    update: Update | None,
    ctx: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    addr: str,
    *,
    query=None,
):
    target = watched.get(chat_id, {}).get(addr)
    if not target:
        if query is not None:
            await _safe_edit(query, t(chat_id, "not_found"))
        elif update is not None and update.message is not None:
            await update.message.reply_text(t(chat_id, "not_found"))
        return
    body = _minfill_body(chat_id, addr, target)
    markup = _minfill_keyboard(chat_id, addr, target)
    if query is not None and await _safe_edit(
        query, body, parse_mode="HTML", reply_markup=markup
    ):
        return
    if update is not None and update.message is not None:
        await update.message.reply_text(
            body, parse_mode="HTML", reply_markup=markup
        )
    else:
        await ctx.bot.send_message(
            chat_id=chat_id, text=body, parse_mode="HTML", reply_markup=markup
        )


def _set_pending_minfill(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int, addr: str):
    ctx.user_data["pending_minfill"] = {"chat_id": chat_id, "address": addr}


def _pop_pending_minfill(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_minfill", None)


def _set_pending_dustinterval(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int, addr: str):
    ctx.user_data["pending_dustinterval"] = {"chat_id": chat_id, "address": addr}


def _pop_pending_dustinterval(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_dustinterval", None)


def _set_pending_chatdef_floor(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int):
    ctx.user_data["pending_chatdef_floor"] = {"chat_id": chat_id}


def _pop_pending_chatdef_floor(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_chatdef_floor", None)


def _set_pending_chatdef_interval(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int):
    ctx.user_data["pending_chatdef_interval"] = {"chat_id": chat_id}


def _pop_pending_chatdef_interval(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_chatdef_interval", None)


def _parse_dust_interval_raw(raw: str) -> int | None:
    """Parse a user-supplied interval string into a stored sentinel value.

    Returns the integer seconds to persist (-1 = off, 0 = follow global,
    positive = custom). Returns None when the input is unparseable or the
    value is out of range (nonzero positive below 30s).
    """
    raw = raw.strip().lower().lstrip("=")
    if not raw:
        return None
    if raw in ("off", "disable", "disabled", "关闭", "每次"):
        return -1
    if raw in ("default", "global", "默认", "全局"):
        return 0
    mult = 1
    if raw.endswith("m"):
        raw, mult = raw[:-1], 60
    elif raw.endswith("h"):
        raw, mult = raw[:-1], 3600
    elif raw.endswith("s"):
        raw = raw[:-1]
    try:
        sec = int(raw) * mult
    except ValueError:
        return None
    if sec < -1:
        return None
    if sec > 0 and sec < 30:
        return None
    return sec


async def cmd_minfill(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if len(ctx.args) < 1:
        await update.message.reply_text(t(chat_id, "usage_minfill"))
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "not_found"))
        return
    # /minfill <addr> — open picker.
    if len(ctx.args) == 1:
        await _show_minfill_picker(update, ctx, chat_id, addr)
        return
    try:
        usd = float(ctx.args[1])
    except ValueError:
        await update.message.reply_text(t(chat_id, "usage_minfill"))
        return
    if usd < 0:
        await update.message.reply_text(t(chat_id, "minfill_bad_amount"))
        return
    target.min_fill_usd = usd
    save_watch(target)
    await update.message.reply_text(
        t(chat_id, "minfill_set", addr=fmt_addr(addr), usd=usd),
        parse_mode="HTML",
    )


def _find_outcome_index(
    chat_id: int, addr: str, outcome_name: str
) -> tuple[str | None, int | None]:
    """Search the wallet's cached titles / positions for an outcome match.

    Returns (market_id, outcome_index). We scan the live poll snapshot so the
    user can reference outcomes by name (e.g. "YES"/"NO"/"Trump") rather than
    having to know the internal market ID. Returns (None, None) when nothing
    matches.
    """
    w = watched.get(chat_id, {}).get(addr)
    if not w:
        return None, None
    want = outcome_name.lower()
    # position_titles keys are pos_key == "<market_id>_<idx>". We don't have
    # the outcome name in there, so fall back to looking at the live market
    # cache for any outcome whose name matches.
    for k in w.position_snapshot.keys():
        market_id, _, idx_str = k.rpartition("_")
        if not market_id:
            continue
        market = _market_cache_get(market_id, allow_stale=True) or {}
        outcomes = market.get("outcomes") or market.get("outcomeNames") or []
        try:
            idx = int(idx_str)
        except ValueError:
            continue
        if isinstance(outcomes, list) and 0 <= idx < len(outcomes):
            o = outcomes[idx]
            name = (o.get("name") if isinstance(o, dict) else str(o)) or ""
            if name.lower() == want:
                return market_id, idx
    # Second pass: any outcome in market_cache for any of the user's markets.
    for k in w.position_snapshot.keys():
        market_id, _, _ = k.rpartition("_")
        market = _market_cache_get(market_id, allow_stale=True) or {}
        outcomes = market.get("outcomes") or market.get("outcomeNames") or []
        if isinstance(outcomes, list):
            for i, o in enumerate(outcomes):
                name = (o.get("name") if isinstance(o, dict) else str(o)) or ""
                if name.lower() == want:
                    return market_id, i
    return None, None


async def cmd_alert(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if len(ctx.args) < 4:
        await update.message.reply_text(t(chat_id, "usage_alert"))
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    target = watched.get(chat_id, {}).get(addr) if addr else None
    if not target:
        await update.message.reply_text(t(chat_id, "not_found"))
        return
    outcome_name = ctx.args[1]
    op = ctx.args[2]
    if op not in (">=", "<="):
        await update.message.reply_text(t(chat_id, "alert_bad_op"))
        return
    try:
        threshold = float(ctx.args[3])
    except ValueError:
        await update.message.reply_text(t(chat_id, "alert_bad_price"))
        return
    if not (0 <= threshold <= 100):
        await update.message.reply_text(t(chat_id, "alert_bad_price"))
        return

    market_id, outcome_index = _find_outcome_index(chat_id, addr, outcome_name)
    if not market_id or outcome_index is None:
        await update.message.reply_text(t(chat_id, "alert_bad_outcome"))
        return

    alert_id = insert_alert(chat_id, addr, market_id, outcome_index, op, threshold)
    await update.message.reply_text(
        t(
            chat_id,
            "alert_created",
            id=alert_id,
            outcome=_html_escape(outcome_name),
            op=_html_escape(op),
            threshold=threshold,
        ),
        parse_mode="HTML",
    )


async def cmd_alerts(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    addr = None
    if ctx.args:
        addr = resolve_addr(chat_id, ctx.args[0])
    alerts = list_alerts(chat_id, addr)
    if not alerts:
        await update.message.reply_text(t(chat_id, "alerts_empty"))
        return
    lines = [t(chat_id, "alerts_header", count=len(alerts))]
    for a in alerts:
        market = _market_cache_get(a["market_id"], allow_stale=True) or {}
        outcomes = market.get("outcomes") or market.get("outcomeNames") or []
        outcome_name = "?"
        try:
            idx = int(a["outcome_index"])
            if isinstance(outcomes, list) and 0 <= idx < len(outcomes):
                o = outcomes[idx]
                outcome_name = o.get("name") if isinstance(o, dict) else str(o)
        except (ValueError, TypeError):
            pass
        title = str(market.get("title") or market.get("question") or a["market_id"])[:45]
        lines.append(
            t(
                chat_id,
                "alerts_line",
                id=a["id"],
                outcome=_html_escape(str(outcome_name)),
                op=_html_escape(a["op"]),
                threshold=a["threshold"],
                title=_html_escape(title),
            )
        )
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


async def cmd_unalert(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if not ctx.args:
        await update.message.reply_text(t(chat_id, "usage_unalert"))
        return
    try:
        alert_id = int(ctx.args[0])
    except ValueError:
        await update.message.reply_text(t(chat_id, "usage_unalert"))
        return
    ok = delete_alert(chat_id, alert_id)
    key = "unalert_ok" if ok else "unalert_not_found"
    await update.message.reply_text(
        t(chat_id, key, id=alert_id),
        parse_mode="HTML",
    )


async def cmd_portfolio(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Reuse /pos rendering but open with the portfolio card expanded."""
    chat_id = update.effective_chat.id
    if not ctx.args:
        await _prompt_addr_reply(ctx, chat_id, "portfolio")
        return
    addr = resolve_addr(chat_id, ctx.args[0])
    if not addr:
        await update.message.reply_text(t(chat_id, "invalid_address"))
        return
    await _reply_when_ready(
        update,
        chat_id,
        _render_positions(chat_id, addr, sort_key="value", portfolio=True),
    )


# ---- /help browser ----------------------------------------------------


def _help_root_markup(chat_id: int) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for cat_id, _ in HELP_CATEGORIES:
        rows.append(
            [
                InlineKeyboardButton(
                    t(chat_id, f"help_cat_{cat_id}"),
                    callback_data=f"help_cat:{cat_id}",
                )
            ]
        )
    return InlineKeyboardMarkup(rows)


def _help_category_markup(chat_id: int, cat_id: str) -> InlineKeyboardMarkup:
    cmds = next((cs for cid, cs in HELP_CATEGORIES if cid == cat_id), [])
    rows: list[list[InlineKeyboardButton]] = []
    row: list[InlineKeyboardButton] = []
    for c in cmds:
        row.append(
            InlineKeyboardButton(f"/{c}", callback_data=f"help_cmd:{c}:{cat_id}")
        )
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton(t(chat_id, "btn_back"), callback_data="help_root")])
    return InlineKeyboardMarkup(rows)


def _help_command_markup(chat_id: int, cat_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton(t(chat_id, "btn_back"), callback_data=f"help_cat:{cat_id}")]]
    )


def _help_category_text(chat_id: int, cat_id: str) -> str:
    cmds = next((cs for cid, cs in HELP_CATEGORIES if cid == cat_id), [])
    # Tiny one-liner per command — first line of each help blurb.
    lines = [t(chat_id, f"help_cat_header_{cat_id}")]
    for c in cmds:
        blurb = t(chat_id, f"help_cmd_{c}")
        first = blurb.split("\n", 1)[0]
        lines.append(f"• {first}")
    lines.append("")
    lines.append("👇")
    return "\n".join(lines)


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    await update.message.reply_text(
        t(chat_id, "help_title"),
        parse_mode="HTML",
        reply_markup=_help_root_markup(chat_id),
        disable_web_page_preview=True,
    )


# ---- /import: either reply-to a JSON document OR forward a JSON document.

MAX_IMPORT_BYTES = 256 * 1024


async def cmd_import(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    msg = update.message
    target_msg = msg.reply_to_message if msg and msg.reply_to_message else msg
    doc = getattr(target_msg, "document", None) if target_msg else None
    if not doc:
        await msg.reply_text(t(chat_id, "import_no_file"))
        return
    if doc.file_size and doc.file_size > MAX_IMPORT_BYTES:
        await msg.reply_text(t(chat_id, "import_too_big"))
        return
    try:
        tg_file = await doc.get_file()
        buf = BytesIO()
        await tg_file.download_to_memory(out=buf)
        buf.seek(0)
        payload = json.loads(buf.read().decode("utf-8"))
    except Exception as e:
        logger.warning(f"/import parse failed: {e}")
        await msg.reply_text(t(chat_id, "import_parse_error"))
        return

    records = payload.get("watches") if isinstance(payload, dict) else payload
    if not isinstance(records, list):
        await msg.reply_text(t(chat_id, "import_parse_error"))
        return

    added = 0
    skipped = 0
    quota_dropped = 0
    watched.setdefault(chat_id, {})
    limit = watch_limit_for(chat_id)
    existing_lower = {a.lower() for a in watched[chat_id]}
    async with _shared_session() as session:
        for rec in records:
            if not isinstance(rec, dict):
                skipped += 1
                continue
            addr = str(rec.get("address") or "").strip()
            if not _is_wallet_addr(addr):
                skipped += 1
                continue
            if addr.lower() in existing_lower:
                skipped += 1
                continue
            if _watch_quota_exceeded(chat_id):
                quota_dropped += 1
                continue

            positions, matches = await asyncio.gather(
                fetch_positions(session, addr),
                fetch_order_matches(session, addr, first=30),
            )
            if isinstance(positions, RateLimited):
                positions = None
            if isinstance(matches, RateLimited):
                matches = None
            if positions is None or matches is None:
                # Both snapshots must be established — a half-failed add
                # replays historical fills / positions as "new" on the next
                # poll (see cmd_watch).
                skipped += 1
                continue
            snapshot = {pos_key(p): pos_size(p) for p in positions}
            title_cache = {pos_key(p): _title_cache_entry(p) for p in positions}
            wallet = WatchedWallet(
                address=addr,
                chat_id=chat_id,
                note=str(rec.get("note") or ""),
                muted=bool(rec.get("muted", False)),
                position_snapshot=snapshot,
                position_titles=title_cache,
                order_match_snapshot=_match_history(matches),
                last_check=time.time(),
            )
            watched.setdefault(chat_id, {})[addr] = wallet
            save_watch(wallet)
            existing_lower.add(addr.lower())
            added += 1

    await msg.reply_text(
        t(chat_id, "import_done", added=added, skipped=skipped), parse_mode="HTML"
    )
    if quota_dropped:
        await msg.reply_text(
            t(
                chat_id,
                "watch_limit_partial",
                limit=limit,
                added=added,
                dropped=quota_dropped,
                code=INVITE_CODE,
                link=INVITE_LINK,
                contact=UPGRADE_CONTACT,
            ),
            parse_mode="HTML",
            disable_web_page_preview=True,
        )


# ---- Inline note editing (reply-based) ----

# Maps chat_id to address awaiting a note reply. Tracked in user_data, but we
# also keep a module-level fallback for group chats where user_data is keyed
# differently.
def _set_pending_note_edit(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int, addr: str):
    ctx.user_data["pending_note_edit"] = {"chat_id": chat_id, "address": addr}


def _pop_pending_note_edit(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_note_edit", None)


def _set_pending_watch(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int):
    ctx.user_data["pending_watch"] = {"chat_id": chat_id}


def _pop_pending_watch(ctx: ContextTypes.DEFAULT_TYPE) -> dict | None:
    return ctx.user_data.pop("pending_watch", None)


async def on_message(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Handle free-text replies to bot prompts (note-edit / watch-address)."""
    if not update.message or update.message.text is None:
        return
    chat_id = update.effective_chat.id

    # Reply-to-watch flow: user tapped the "➕ Watch wallet" button or sent
    # /watch with no args, then replied to our ForceReply prompt with an
    # address.
    pending_watch = ctx.user_data.get("pending_watch")
    if pending_watch and pending_watch.get("chat_id") == chat_id:
        tokens = [tok for tok in update.message.text.split() if tok.strip()]
        first = tokens[0] if tokens else ""
        if not _is_wallet_addr(first):
            # Keep the pending state so the next reply is still captured.
            await update.message.reply_text(
                t(chat_id, "watch_reply_invalid"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        _pop_pending_watch(ctx)
        ctx.args = tokens
        await cmd_watch(update, ctx)
        return

    # Reply-to-query flow: /pos, /orders, /portfolio without args sends a
    # ForceReply prompt; the next text reply is routed back into the same
    # handler with ctx.args populated.
    pending_query = ctx.user_data.get("pending_addr_query")
    if pending_query and pending_query.get("chat_id") == chat_id:
        kind = pending_query.get("kind")
        token = (update.message.text or "").strip().split(maxsplit=1)
        first = token[0] if token else ""
        # Accept either a raw 0x address or a known alias / note from the
        # watch list — resolve_addr handles both transparently.
        addr = resolve_addr(chat_id, first) if first else None
        if not addr:
            await update.message.reply_text(
                t(chat_id, "watch_reply_invalid"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        ctx.user_data.pop("pending_addr_query", None)
        ctx.args = [addr]
        if kind == "orders":
            await cmd_orders(update, ctx)
        elif kind == "portfolio":
            await cmd_portfolio(update, ctx)
        elif kind == "unwatch":
            await cmd_unwatch(update, ctx)
        else:
            await cmd_pos(update, ctx)
        return

    # Dust-floor custom-amount reply.
    pending_minfill = ctx.user_data.get("pending_minfill")
    if pending_minfill and pending_minfill.get("chat_id") == chat_id:
        addr = pending_minfill.get("address") or ""
        target = watched.get(chat_id, {}).get(addr)
        if not target:
            _pop_pending_minfill(ctx)
            await update.message.reply_text(t(chat_id, "note_not_found"))
            return
        raw = (update.message.text or "").strip().lstrip("$").replace(",", "")
        try:
            usd = float(raw)
        except ValueError:
            await update.message.reply_text(
                t(chat_id, "minfill_bad_number"),
                reply_markup=ForceReply(selective=True),
            )
            return
        if usd < 0:
            await update.message.reply_text(
                t(chat_id, "minfill_bad_number"),
                reply_markup=ForceReply(selective=True),
            )
            return
        _pop_pending_minfill(ctx)
        target.min_fill_usd = usd
        save_watch(target)
        await update.message.reply_text(
            t(chat_id, "minfill_set", addr=fmt_addr(addr), usd=usd),
            parse_mode="HTML",
        )
        return

    # Digest custom-cadence reply (from the picker's ✏️ button).
    pending_digest = ctx.user_data.get("pending_digest")
    if pending_digest and pending_digest.get("chat_id") == chat_id:
        raw = (update.message.text or "").strip()
        try:
            minutes = int(raw)
        except ValueError:
            await update.message.reply_text(
                t(chat_id, "digest_invalid"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        if not (1 <= minutes <= 1440):
            await update.message.reply_text(
                t(chat_id, "digest_invalid"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        _pop_pending_digest(ctx)
        _digest_apply(chat_id, minutes)
        text, markup = _digest_card(chat_id)
        await update.message.reply_text(
            text, parse_mode="HTML", reply_markup=markup
        )
        return

    # Dust-interval custom reply (from the picker's ✏️ button).
    pending_dust = ctx.user_data.get("pending_dustinterval")
    if pending_dust and pending_dust.get("chat_id") == chat_id:
        addr = pending_dust.get("address") or ""
        target = watched.get(chat_id, {}).get(addr)
        if not target:
            _pop_pending_dustinterval(ctx)
            await update.message.reply_text(t(chat_id, "note_not_found"))
            return
        sec = _parse_dust_interval_raw(update.message.text or "")
        if sec is None:
            await update.message.reply_text(
                t(chat_id, "dustinterval_bad_input"),
                reply_markup=ForceReply(selective=True),
            )
            return
        _pop_pending_dustinterval(ctx)
        await _apply_dust_interval(ctx, chat_id, addr, target, sec)
        return

    # Chat-default floor custom reply.
    pending_cdef_floor = ctx.user_data.get("pending_chatdef_floor")
    if pending_cdef_floor and pending_cdef_floor.get("chat_id") == chat_id:
        raw = (update.message.text or "").strip().lstrip("$").replace(",", "")
        try:
            usd = float(raw)
        except ValueError:
            await update.message.reply_text(
                t(chat_id, "minfill_bad_number"),
                reply_markup=ForceReply(selective=True),
            )
            return
        if usd < 0:
            await update.message.reply_text(
                t(chat_id, "minfill_bad_number"),
                reply_markup=ForceReply(selective=True),
            )
            return
        _pop_pending_chatdef_floor(ctx)
        cd = chat_defaults.setdefault(chat_id, {"min_fill_usd": 0.0, "dust_interval_s": 0})
        cd["min_fill_usd"] = usd
        save_chat_defaults(chat_id)
        await _show_chatdef_picker(ctx, chat_id)
        return

    # Chat-default interval custom reply.
    pending_cdef_int = ctx.user_data.get("pending_chatdef_interval")
    if pending_cdef_int and pending_cdef_int.get("chat_id") == chat_id:
        sec = _parse_dust_interval_raw(update.message.text or "")
        if sec is None:
            await update.message.reply_text(
                t(chat_id, "dustinterval_bad_input"),
                reply_markup=ForceReply(selective=True),
            )
            return
        _pop_pending_chatdef_interval(ctx)
        cd = chat_defaults.setdefault(chat_id, {"min_fill_usd": 0.0, "dust_interval_s": 0})
        cd["dust_interval_s"] = sec
        save_chat_defaults(chat_id)
        await _show_chatdef_picker(ctx, chat_id)
        return

    # Admin whitelist add — reply with a chat id after tapping ➕ in the panel.
    pending_wl = ctx.user_data.get("pending_wl_add")
    if pending_wl and pending_wl.get("chat_id") == chat_id:
        if not is_admin(chat_id):
            ctx.user_data.pop("pending_wl_add", None)
            return
        raw = (update.message.text or "").strip().split()
        token = raw[0] if raw else ""
        try:
            target = int(token)
        except ValueError:
            await update.message.reply_text(
                t(chat_id, "admin_wl_bad_id"),
                reply_markup=ForceReply(selective=True),
            )
            return
        ctx.user_data.pop("pending_wl_add", None)
        if target in whitelisted_chats:
            await update.message.reply_text(
                t(chat_id, "admin_wl_already", chat_id=target), parse_mode="HTML"
            )
        else:
            whitelisted_chats.add(target)
            db_add_whitelist(target, granted_by=chat_id)
            await update.message.reply_text(
                t(chat_id, "admin_wl_added", chat_id=target), parse_mode="HTML"
            )
        await update.message.reply_text(
            _format_whitelist_panel(chat_id),
            parse_mode="HTML",
            reply_markup=_whitelist_panel_keyboard(chat_id),
            disable_web_page_preview=True,
        )
        return

    pending = _pop_pending_note_edit(ctx)
    if not pending or pending.get("chat_id") != chat_id:
        return
    addr = pending.get("address") or ""
    target = watched.get(chat_id, {}).get(addr)
    if not target:
        await update.message.reply_text(t(chat_id, "note_not_found"))
        return
    target.note = update.message.text.strip()
    save_watch(target)
    await update.message.reply_text(
        t(chat_id, "edit_note_saved", addr=fmt_addr(addr), note=_html_escape(target.note)),
        parse_mode="HTML",
    )


async def on_paste_watch(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Start monitoring from a plain pasted address — no /watch, no reply.

    Casual users routinely just paste a wallet address into the chat. We only
    engage when the message *leads* with a 0x address so ordinary chat that
    merely mentions one isn't hijacked. Notes, multi-line input and batch
    pastes go through the exact same /watch pipeline (dedupe, limit, snapshot).
    """
    if not update.message or not update.message.text:
        return
    stripped = update.message.text.lstrip()
    if not _ADDR_RE.match(stripped):
        return
    pairs = _parse_watch_pairs(update.message.text)
    if not pairs:
        return
    # Drop any dangling watch prompt so it can't re-capture the next message.
    ctx.user_data.pop("pending_watch", None)
    # cmd_watch re-parses the message body; ctx.args just needs to be truthy
    # so it takes the watch path instead of showing the onboarding guide.
    ctx.args = [a for a, _ in pairs]
    await cmd_watch(update, ctx)


# ==================== Callback handling ====================


async def _show_positions_via_callback(
    query,
    ctx,
    chat_id: int,
    addr: str,
    edit: bool,
    sort_key: str = "value",
    portfolio: bool = False,
    page: int = 0,
    fresh: bool = True,
):
    text, markup = await _render_positions(
        chat_id, addr, sort_key=sort_key, portfolio=portfolio, page=page, fresh=fresh
    )
    if edit and await _safe_edit(
        query,
        text,
        parse_mode="HTML",
        reply_markup=markup,
        disable_web_page_preview=True,
    ):
        return
    await ctx.bot.send_message(
        chat_id=chat_id,
        text=text,
        parse_mode="HTML",
        reply_markup=markup,
        disable_web_page_preview=True,
    )


async def _ack_callback(query) -> None:
    """Acknowledge a button tap so the client stops its loading spinner. A
    callback that's already expired ("query is too old") or a transient
    network blip makes answer() raise; swallowed, so the button's real work
    is unaffected."""
    try:
        await query.answer()
    except Exception:
        pass


async def on_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data or ""
    # The acknowledgement travels while the button's work is already under
    # way — it used to be a full round trip to Telegram in front of every
    # tap. Two buttons answer with a toast of their own; a query can be
    # answered only once, so those are left to their branch (their toasts
    # were being swallowed by the blanket acknowledgement).
    own_answer = update.effective_chat is not None and (
        data == "listcopy" or data.split(":")[:2] == ["bulk", "del"]
    )
    ack = None if own_answer else asyncio.ensure_future(_ack_callback(query))
    try:
        await _handle_callback(update, ctx)
    except Exception:
        if own_answer:
            # Its branch failed, possibly before its toast: the client's
            # loading spinner is stopped all the same.
            await _ack_callback(query)
        raise
    finally:
        if ack is not None:
            await ack


async def _handle_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    # effective_chat stays valid even when query.message is inaccessible/None
    # (deleted or very old message), where query.message.chat_id would raise.
    chat = update.effective_chat
    if chat is None:
        return
    chat_id = chat.id
    data = query.data or ""

    if data == "noop":
        return

    if data in ("lang_en", "lang_zh"):
        lang = data.split("_")[1]
        chat_lang[chat_id] = lang
        save_chat_lang(chat_id, lang)
        await _safe_edit(
            query,
            t(chat_id, "start") + "\n\n" + t(chat_id, "choose_lang"),
            parse_mode="HTML",
            reply_markup=_start_keyboard(chat_id),
        )
        return

    # st:* — the buttons under the admin's /speedtest report.
    if data.startswith("st:"):
        await _speedtest_callback(update, ctx, data)
        return

    # admin:wl[*] — admin-only whitelist panel (root, add prompt, remove).
    if data.startswith("admin:wl"):
        if not is_admin(chat_id):
            await ctx.bot.send_message(chat_id=chat_id, text=t(chat_id, "admin_only"))
            return
        # admin:wl                — open / refresh the panel
        # admin:wl:add            — set up a ForceReply for a chat id
        # admin:wl:rm:<chat_id>   — remove a single entry
        rest = data[len("admin:wl"):]
        if rest.startswith(":rm:"):
            try:
                target = int(rest[4:])
            except ValueError:
                target = None
            if target is not None and target in whitelisted_chats:
                whitelisted_chats.discard(target)
                db_remove_whitelist(target)
        elif rest == ":add":
            ctx.user_data["pending_wl_add"] = {"chat_id": chat_id}
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=t(chat_id, "wl_add_prompt"),
                reply_markup=ForceReply(selective=True),
            )
            return
        if not await _safe_edit(
            query,
            _format_whitelist_panel(chat_id),
            parse_mode="HTML",
            reply_markup=_whitelist_panel_keyboard(chat_id),
            disable_web_page_preview=True,
        ):
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=_format_whitelist_panel(chat_id),
                parse_mode="HTML",
                reply_markup=_whitelist_panel_keyboard(chat_id),
                disable_web_page_preview=True,
            )
        return

    # notify:<split|merged> — toggle the per-chat notification layout.
    if data.startswith("notify:"):
        mode = data.split(":", 1)[1].strip()
        if mode not in NOTIFY_MODES:
            return
        chat_notify[chat_id] = mode
        save_chat_notify(chat_id, mode)
        await _safe_edit(
            query,
            _settings_body(chat_id),
            parse_mode="HTML",
            reply_markup=_settings_keyboard(chat_id),
        )
        return

    # pos:<addr> | refresh_pos:<addr>[:sort[:portfolio]] | sortpos:<addr>:<sort>:<portfolio>
    # | posp:<addr>:<sort>:<portfolio>:<page>  (page navigation)
    if (
        data.startswith("pos:")
        or data.startswith("refresh_pos:")
        or data.startswith("sortpos:")
        or data.startswith("posp:")
    ):
        parts = data.split(":")
        addr = parts[1].strip() if len(parts) > 1 else ""
        sort_key = parts[2] if len(parts) > 2 else "value"
        portfolio = bool(int(parts[3])) if len(parts) > 3 and parts[3].isdigit() else False
        page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0
        if sort_key not in SORT_CYCLE:
            sort_key = "value"
        if not _is_wallet_addr(addr):
            await ctx.bot.send_message(chat_id=chat_id, text=t(chat_id, "invalid_address"))
            return
        edit = (
            data.startswith("refresh_pos:")
            or data.startswith("sortpos:")
            or data.startswith("posp:")
        )
        # Re-sorting, the portfolio toggle and paging re-render the data the
        # user is looking at; opening the view and 🔄 fetch it fresh.
        fresh = not data.startswith(("sortpos:", "posp:"))
        await _show_positions_via_callback(
            query,
            ctx,
            chat_id,
            addr,
            edit=edit,
            sort_key=sort_key,
            portfolio=portfolio,
            page=page,
            fresh=fresh,
        )
        return

    # orders:<addr>[:page] — open the fills view (always fetched fresh)
    # ordp:<addr>:<page>   — page navigation inside it (cached data is fine)
    if data.startswith(("orders:", "ordp:")):
        parts = data.split(":")
        addr = parts[1].strip() if len(parts) > 1 else ""
        try:
            page = int(parts[2]) if len(parts) > 2 else 0
        except ValueError:
            page = 0
        if not _is_wallet_addr(addr):
            await ctx.bot.send_message(chat_id=chat_id, text=t(chat_id, "invalid_address"))
            return
        text, markup = await _render_orders(
            chat_id, addr, page=page, fresh=data.startswith("orders:")
        )
        # B2: edit the existing message if the button came from an existing
        # orders view (page > 0 or tapping again). Fall back to sending new.
        if not await _safe_edit(
            query,
            text,
            parse_mode="HTML",
            reply_markup=markup,
            disable_web_page_preview=True,
        ):
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="HTML",
                reply_markup=markup,
                disable_web_page_preview=True,
            )
        return

    if data.startswith("unwatch:"):
        # unwatch:<addr>[:<page>] — keep the user on the same page after the
        # row disappears instead of jumping back to page 1.
        parts = data.split(":")
        addr = parts[1].strip() if len(parts) > 1 else ""
        try:
            page = int(parts[2]) if len(parts) > 2 else 0
        except ValueError:
            page = 0
        if addr in watched.get(chat_id, {}):
            del watched[chat_id][addr]
            delete_watch(chat_id, addr)
            bulk_selection.get(chat_id, set()).discard(addr)
        # Refresh the list in place; clamping in _render_list_page handles
        # the "removed last item on the last page" case.
        if watched.get(chat_id):
            text, markup = _render_list_page(chat_id, page)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
        else:
            bulk_selection.pop(chat_id, None)
            await _safe_edit(query, t(chat_id, "no_watched_wallets"))
        return

    if data.startswith("togglemute:"):
        parts = data.split(":")
        addr = parts[1].strip() if len(parts) > 1 else ""
        try:
            page = int(parts[2]) if len(parts) > 2 else 0
        except ValueError:
            page = 0
        target = watched.get(chat_id, {}).get(addr)
        if target:
            target.muted = not target.muted
            save_watch(target)
            text, markup = _render_list_page(chat_id, page)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
        else:
            await ctx.bot.send_message(
                chat_id=chat_id, text=t(chat_id, "note_not_found")
            )
        return

    if data.startswith("list_page:"):
        # list_page:<page>[:s] — :s suffix preserves multi-select mode while
        # paging.
        parts = data.split(":")
        try:
            page = int(parts[1])
        except (ValueError, IndexError):
            return
        select_mode = len(parts) > 2 and parts[2] == "s"
        text, markup = _render_list_page(chat_id, page, select_mode=select_mode)
        await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
        return

    if data == "listcopy":
        addrs = list(watched.get(chat_id, {}).keys())
        if not addrs:
            try:
                await query.answer(t(chat_id, "no_watched_wallets"), show_alert=False)
            except Exception:
                pass
            return
        try:
            await query.answer()
        except Exception:
            pass
        joined = "\n".join(addrs)
        # <pre> renders as a tap-to-copy block on Telegram clients. Stay clear
        # of the 4096-char message ceiling (43 chars per address × ~95 fits
        # comfortably; anything bigger goes out as a .txt attachment).
        if len(joined) <= 3800:
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=f"<pre>{_html_escape(joined)}</pre>",
                parse_mode="HTML",
            )
        else:
            buf = BytesIO(joined.encode("utf-8"))
            buf.seek(0)
            await ctx.bot.send_document(
                chat_id=chat_id,
                document=InputFile(buf, filename="predict_addresses.txt"),
                caption=t(chat_id, "copy_addrs_caption", count=len(addrs)),
            )
        return

    if data.startswith("bulk:"):
        parts = data.split(":")
        action = parts[1] if len(parts) > 1 else ""

        def _page_arg(idx: int) -> int:
            try:
                return int(parts[idx])
            except (ValueError, IndexError):
                return 0

        if action == "enter":
            page = _page_arg(2)
            bulk_selection.setdefault(chat_id, set())
            text, markup = _render_list_page(chat_id, page, select_mode=True)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
            return

        if action == "exit":
            page = _page_arg(2)
            bulk_selection.pop(chat_id, None)
            text, markup = _render_list_page(chat_id, page, select_mode=False)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
            return

        if action == "tog":
            addr = parts[2] if len(parts) > 2 else ""
            page = _page_arg(3)
            if addr in watched.get(chat_id, {}):
                sel = bulk_selection.setdefault(chat_id, set())
                if addr in sel:
                    sel.discard(addr)
                else:
                    sel.add(addr)
            text, markup = _render_list_page(chat_id, page, select_mode=True)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
            return

        if action == "all":
            page = _page_arg(2)
            wallets = list(watched.get(chat_id, {}).items())
            start = page * LIST_PAGE_SIZE
            chunk = wallets[start : start + LIST_PAGE_SIZE]
            sel = bulk_selection.setdefault(chat_id, set())
            sel.update(addr for addr, _ in chunk)
            text, markup = _render_list_page(chat_id, page, select_mode=True)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
            return

        if action == "clear":
            page = _page_arg(2)
            bulk_selection[chat_id] = set()
            text, markup = _render_list_page(chat_id, page, select_mode=True)
            await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
            return

        if action == "del":
            page = _page_arg(2)
            sel = bulk_selection.get(chat_id, set())
            if not sel:
                try:
                    await query.answer(
                        t(chat_id, "bulk_no_selection"), show_alert=False
                    )
                except Exception:
                    pass
                return
            removed = 0
            for addr in list(sel):
                if addr in watched.get(chat_id, {}):
                    del watched[chat_id][addr]
                    delete_watch(chat_id, addr)
                    removed += 1
            bulk_selection.pop(chat_id, None)
            try:
                await query.answer(
                    t(chat_id, "bulk_unwatch_done", count=removed),
                    show_alert=False,
                )
            except Exception:
                pass
            if watched.get(chat_id):
                text, markup = _render_list_page(chat_id, page, select_mode=False)
                await _safe_edit(query, text, parse_mode="HTML", reply_markup=markup)
            else:
                await _safe_edit(query, t(chat_id, "no_watched_wallets"))
            return

        return

    # editnote:<addr> — prompt the user to reply with the new note.
    if data.startswith("editnote:"):
        addr = data.split(":", 1)[1].strip()
        if addr not in watched.get(chat_id, {}):
            # Stale row (wallet was unwatched elsewhere) — tell the user
            # instead of leaving the tap with no response at all.
            await ctx.bot.send_message(
                chat_id=chat_id, text=t(chat_id, "note_not_found")
            )
            return
        _set_pending_note_edit(ctx, chat_id, addr)
        await ctx.bot.send_message(
            chat_id=chat_id,
            text=t(chat_id, "edit_note_prompt", addr=fmt_addr(addr)),
            parse_mode="HTML",
            reply_markup=ForceReply(selective=True),
        )
        return

    # watchover:<ok|cancel>:<addr> — confirm overwriting an existing note. The
    # proposed note lives in user_data["pending_watchover"] (keeping it out of
    # the callback payload, which is limited to 64 bytes).
    if data.startswith("watchover:"):
        parts = data.split(":", 2)
        action = parts[1] if len(parts) > 1 else ""
        addr = parts[2].strip() if len(parts) > 2 else ""
        pending = ctx.user_data.get("pending_watchover", {})
        new_note = pending.pop(addr, None)
        target = watched.get(chat_id, {}).get(addr)
        if target and action == "ok" and new_note is not None:
            target.note = new_note
            save_watch(target)
            await _safe_edit(query, t(chat_id, "dup_watch_overwritten"))
        else:
            await _safe_edit(query, t(chat_id, "dup_watch_cancelled"))
        return

    # watchretry:<token> — the "🔄 Retry" button under a failed /watch. The
    # failed (address, note) pairs live in user_data["pending_watchretry"];
    # if that's gone (bot restarted) fall back to the bare address so the
    # button still does something useful.
    if data.startswith("watchretry:"):
        token = data.split(":", 1)[1].strip()
        pending = ctx.user_data.get("pending_watchretry", {})
        pairs = pending.pop(token, None)
        if not pairs:
            if not _is_wallet_addr(token):
                return
            pairs = [(token, "")]
        # Drop the button right away so a double-tap can't queue two runs.
        await _safe_edit(query, t(chat_id, "loading_positions"))

        async def _set_status(text: str) -> None:
            await _safe_edit(query, text)

        res = await _watch_add_pairs(chat_id, pairs, _set_status)
        text, markup = _watch_result_message(chat_id, ctx, pairs, res)
        if not await _safe_edit(
            query,
            text,
            parse_mode="HTML",
            disable_web_page_preview=True,
            reply_markup=markup,
        ):
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="HTML",
                disable_web_page_preview=True,
                reply_markup=markup,
            )
        return

    if data == "watch_guide":
        await _send_watch_guide(ctx, chat_id)
        return

    if data == "watch_prompt":
        await _prompt_watch_reply(ctx, chat_id)
        return

    # Dust picker: minfill:{open|set|custom|close|dset|dcustom|ddefault}:{addr}[:{value}]
    # (the prefix is "minfill" for legacy reasons; the picker now covers both
    # the dust floor and the dust-summary interval)
    # dgst:set:<minutes>  (0 = off) | dgst:custom (prompts for free input)
    if data.startswith("dgst:"):
        parts = data.split(":")
        action = parts[1] if len(parts) > 1 else ""
        if action == "custom":
            _set_pending_digest(ctx, chat_id)
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=t(chat_id, "digest_custom_prompt"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        if action == "set" and len(parts) >= 3:
            try:
                minutes = int(parts[2])
            except ValueError:
                return
            if minutes < 0 or minutes > 1440:
                return
            _digest_apply(chat_id, minutes)
            text, markup = _digest_card(chat_id)
            if not await _safe_edit(
                query, text, parse_mode="HTML", reply_markup=markup
            ):
                await ctx.bot.send_message(
                    chat_id=chat_id,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=markup,
                )
            return
        return

    if data.startswith("minfill:"):
        parts = data.split(":", 3)
        action = parts[1] if len(parts) > 1 else ""
        addr = parts[2] if len(parts) > 2 else ""
        target = watched.get(chat_id, {}).get(addr)
        if not target:
            await _safe_edit(query, t(chat_id, "not_found"))
            return
        if action == "open":
            await _show_minfill_picker(None, ctx, chat_id, addr, query=query)
            return
        if action == "set" and len(parts) >= 4:
            try:
                usd = float(parts[3])
            except ValueError:
                return
            if usd < 0:
                return
            target.min_fill_usd = usd
            save_watch(target)
            await _show_minfill_picker(None, ctx, chat_id, addr, query=query)
            return
        if action == "custom":
            _set_pending_minfill(ctx, chat_id, addr)
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=t(chat_id, "minfill_custom_prompt"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        if action == "dset" and len(parts) >= 4:
            try:
                sec = int(parts[3])
            except ValueError:
                return
            if sec < -1 or (sec > 0 and sec < 30):
                return
            prev = target.dust_interval_s
            target.dust_interval_s = sec
            # Restart the batch window if we just switched to a new positive
            # interval while dust was buffered; switching to 0/-1 lets the
            # next poll drain naturally.
            if sec > 0 and target.pending_dust_fills and prev != sec:
                target.last_dust_flush = time.time()
            save_watch(target)
            await _show_minfill_picker(None, ctx, chat_id, addr, query=query)
            return
        if action == "ddefault":
            target.dust_interval_s = 0
            save_watch(target)
            await _show_minfill_picker(None, ctx, chat_id, addr, query=query)
            return
        if action == "dcustom":
            _set_pending_dustinterval(ctx, chat_id, addr)
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=t(chat_id, "dustinterval_custom_prompt"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        if action == "close":
            await _safe_edit(
                query,
                t(
                    chat_id,
                    "minfill_set",
                    addr=fmt_addr(addr),
                    usd=_effective_min_fill(target),
                ),
                parse_mode="HTML",
            )
            return
        return

    # Chat-level micro-fill defaults picker: cdef:{open|set|custom|close|dset|dcustom}[:{value}]
    if data.startswith("cdef:"):
        parts = data.split(":", 2)
        action = parts[1] if len(parts) > 1 else ""
        payload = parts[2] if len(parts) > 2 else ""
        cd = chat_defaults.setdefault(chat_id, {"min_fill_usd": 0.0, "dust_interval_s": 0})
        if action == "open":
            await _show_chatdef_picker(ctx, chat_id, query=query)
            return
        if action == "set":
            try:
                usd = float(payload)
            except ValueError:
                return
            if usd < 0:
                return
            cd["min_fill_usd"] = usd
            save_chat_defaults(chat_id)
            await _show_chatdef_picker(ctx, chat_id, query=query)
            return
        if action == "dset":
            try:
                sec = int(payload)
            except ValueError:
                return
            if sec < -1 or (sec > 0 and sec < 30):
                return
            cd["dust_interval_s"] = sec
            save_chat_defaults(chat_id)
            await _show_chatdef_picker(ctx, chat_id, query=query)
            return
        if action == "custom":
            _set_pending_chatdef_floor(ctx, chat_id)
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=t(chat_id, "minfill_custom_prompt"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        if action == "dcustom":
            _set_pending_chatdef_interval(ctx, chat_id)
            await ctx.bot.send_message(
                chat_id=chat_id,
                text=t(chat_id, "dustinterval_custom_prompt"),
                parse_mode="HTML",
                reply_markup=ForceReply(selective=True),
            )
            return
        if action == "close":
            await _safe_edit(query, t(chat_id, "chatdef_saved"), parse_mode="HTML")
            return
        return

    # /help browser callbacks.
    if data == "help_root":
        await _safe_edit(
            query,
            t(chat_id, "help_title"),
            parse_mode="HTML",
            reply_markup=_help_root_markup(chat_id),
            disable_web_page_preview=True,
        )
        return

    if data.startswith("help_cat:"):
        cat_id = data.split(":", 1)[1]
        if cat_id not in {cid for cid, _ in HELP_CATEGORIES}:
            return
        await _safe_edit(
            query,
            _help_category_text(chat_id, cat_id),
            parse_mode="HTML",
            reply_markup=_help_category_markup(chat_id, cat_id),
            disable_web_page_preview=True,
        )
        return

    if data.startswith("help_cmd:"):
        parts = data.split(":")
        cmd = parts[1] if len(parts) > 1 else ""
        back_cat = parts[2] if len(parts) > 2 else "other"
        i18n_key = f"help_cmd_{cmd}"
        # Safety net: if someone passes an unknown command, bounce back.
        if i18n_key not in I18N.get(get_lang(chat_id), {}) and i18n_key not in I18N["en"]:
            return
        await _safe_edit(
            query,
            t(chat_id, i18n_key),
            parse_mode="HTML",
            reply_markup=_help_command_markup(chat_id, back_cat),
            disable_web_page_preview=True,
        )
        return


async def _send_watch_guide(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int):
    """Send the wallet-discovery guide (image + caption, or text fallback)."""
    guide_path = Path(GUIDE_IMAGE_PATH)
    example = t(chat_id, "watch_example")
    if guide_path.exists():
        with open(guide_path, "rb") as photo:
            await ctx.bot.send_photo(
                chat_id=chat_id,
                photo=photo,
                caption=t(chat_id, "watch_guide_caption") + "\n\n" + example,
                parse_mode="HTML",
            )
    else:
        await ctx.bot.send_message(
            chat_id=chat_id,
            text=t(chat_id, "watch_guide_text") + "\n\n" + example,
            parse_mode="HTML",
        )

# ==================== Outbound notifications ====================
#
# Everything the background loops send (fill cards, position changes,
# resolution notices, price alerts, digests) goes through a per-chat outbox
# instead of being awaited where it is produced:
#   * the poll loop never waits on Telegram — a slow or flood-limited chat
#     used to hold up the wallet being processed and everything queued behind
#     it on the same poll slot;
#   * a 429 from Telegram or a network blip is retried instead of the message
#     being logged and lost;
#   * a message over Telegram's size limit is split instead of rejected;
#   * a chat that can't be reached at all is paused (see _pause_chat) so its
#     wallets stop spending API quota on alerts nobody can receive.
# Order is preserved per chat: one worker per chat, first in first out.

# Telegram counts the 4096 limit in UTF-16 code units after entity parsing;
# split a little below it.
TG_SPLIT_LIMIT = 3900
# Simultaneous sendMessage calls across all chats.
TG_SEND_CONCURRENCY = 16
# Messages waiting per chat; beyond this the oldest is dropped.
OUTBOX_MAX_PER_CHAT = 200
# A message is always tried once. Retries (flood wait, network errors) stop
# once it has been waiting this long.
OUTBOX_TTL_S = 300.0
# A timed-out send may still have been delivered, so those are retried only
# this many times (a duplicate beats a lost alert, but not an endless one).
TG_TIMEOUT_RETRIES = 2
# Separator between blocks in "merged" notification mode; also the first
# place an oversized message is split.
BLOCK_SEPARATOR = "\n\n─────\n\n"

_outbox: dict[int, deque] = {}
_outbox_workers: dict[int, asyncio.Task] = {}
_outbox_overflowing: set[int] = set()
_tg_send_sem = asyncio.Semaphore(TG_SEND_CONCURRENCY)
outbox_stats = {"sent": 0, "retried": 0, "dropped": 0, "plain": 0}

# How often a paused chat is probed (sendChatAction) in case the update that
# would have resumed it never arrived, and how many are probed per sweep.
PAUSED_PROBE_INTERVAL_S = 6 * 3600
PAUSED_PROBES_PER_SWEEP = 3
_paused_probe_at: dict[int, float] = {}

_SEND_OK, _SEND_DROPPED, _SEND_GONE = "ok", "dropped", "gone"

_TG_TAG_RE = re.compile(
    r"</?(?:b|strong|i|em|u|ins|s|strike|del|a|code|pre|span|tg-spoiler"
    r"|tg-emoji|blockquote)\b[^>]*>",
    re.IGNORECASE,
)
_SPLIT_SEPARATORS = (BLOCK_SEPARATOR, "\n\n", "\n")


def _html_to_plain(text: str) -> str:
    """The text Telegram would display for an HTML-mode message."""
    return html.unescape(_TG_TAG_RE.sub("", text))


def _tg_len(text: str) -> int:
    """Length of an HTML-mode message the way Telegram counts it."""
    return len(_html_to_plain(text).encode("utf-16-le")) // 2


def _fits(text: str, limit: int) -> bool:
    # A code point is at most two UTF-16 units and markup only ever shrinks,
    # so short texts don't need the exact count.
    return len(text) * 2 <= limit or _tg_len(text) <= limit


def _split_message(text: str, limit: int = TG_SPLIT_LIMIT, _level: int = 0) -> list[str]:
    """Split an HTML message into parts Telegram accepts, cutting at the
    coarsest boundary available: between blocks, then between cards
    (blank line), then between lines. Markup never spans those boundaries
    in what the bot renders; a single line that is still too long is sent as
    escaped plain text in fixed-size pieces."""
    if _fits(text, limit):
        return [text]
    if _level >= len(_SPLIT_SEPARATORS):
        plain = _html_to_plain(text)
        step = max(1, limit // 2)
        return [
            html.escape(plain[i : i + step], quote=False)
            for i in range(0, len(plain), step)
        ]
    sep = _SPLIT_SEPARATORS[_level]
    parts: list[str] = []
    current = ""
    for piece in text.split(sep):
        candidate = f"{current}{sep}{piece}" if current else piece
        if _fits(candidate, limit):
            current = candidate
            continue
        if current:
            parts.append(current)
        if _fits(piece, limit):
            current = piece
        else:
            sub = _split_message(piece, limit, _level + 1)
            parts.extend(sub[:-1])
            current = sub[-1]
    if current:
        parts.append(current)
    return parts


def _retry_after_s(err: RetryAfter) -> float:
    value = err.retry_after
    if hasattr(value, "total_seconds"):
        return float(value.total_seconds())
    return float(value)


def _pause_chat(chat_id: int, reason: str) -> None:
    """Stop polling for a chat Telegram refuses to deliver to (bot blocked or
    removed, chat deleted or migrated). Its wallets used to be polled — and
    every alert attempted and rejected — forever. Undone by _resume_chat."""
    queue = _outbox.get(chat_id)
    if queue:
        queue.clear()
    if chat_id in paused_chats or not watched.get(chat_id):
        return
    now = time.time()
    paused_chats[chat_id] = now
    logger.warning(
        "Chat %s is unreachable (%s): pausing its %d wallet(s) until it "
        "contacts the bot again",
        chat_id,
        reason,
        len(watched.get(chat_id) or ()),
    )
    try:
        db_set_chat_paused(chat_id, now)
    except sqlite3.Error as e:
        logger.warning("Could not persist the pause of chat %s: %s", chat_id, e)


def _resume_chat(chat_id: int, reason: str) -> None:
    if paused_chats.pop(chat_id, None) is None:
        return
    _paused_probe_at.pop(chat_id, None)
    logger.info(
        "Chat %s is reachable again (%s): resuming its wallets", chat_id, reason
    )
    try:
        db_clear_chat_paused(chat_id)
    except sqlite3.Error as e:
        logger.warning("Could not clear the pause of chat %s: %s", chat_id, e)


async def _probe_paused_chats(app: Application) -> None:
    """Safety net for paused chats: normally any update from the chat (a
    message, a button, the bot being re-added or unblocked) resumes it at
    once; this covers the case where that update was never delivered."""
    if not paused_chats:
        return
    now = time.time()
    due = [
        cid
        for cid, since in paused_chats.items()
        if now - max(since, _paused_probe_at.get(cid, 0.0)) >= PAUSED_PROBE_INTERVAL_S
    ]
    for cid in due[:PAUSED_PROBES_PER_SWEEP]:
        _paused_probe_at[cid] = now
        if not watched.get(cid):
            _resume_chat(cid, "no wallets left")
            continue
        try:
            await app.bot.send_chat_action(chat_id=cid, action="typing")
        except TelegramError:
            continue
        _resume_chat(cid, "probe succeeded")


async def _send_chunk(app: Application, chat_id: int, text: str, deadline: float) -> str:
    """Send one message, riding out flood limits and network errors."""
    plain = False
    timeouts = 0
    net_errors = 0
    while True:
        try:
            async with _tg_send_sem:
                await app.bot.send_message(
                    chat_id=chat_id,
                    text=text,
                    parse_mode=None if plain else "HTML",
                    disable_web_page_preview=True,
                )
            outbox_stats["sent"] += 1
            return _SEND_OK
        except RetryAfter as e:
            delay = _retry_after_s(e) + 0.5
            err: Exception = e
        except (Forbidden, ChatMigrated) as e:
            _pause_chat(chat_id, str(e))
            return _SEND_GONE
        except BadRequest as e:
            if not plain and "can't parse entities" in str(e).lower():
                # Never lose a notification to a markup problem: resend the
                # same content without formatting.
                logger.warning(
                    "Telegram rejected the markup of a message for chat %s "
                    "(%s); resending as plain text",
                    chat_id,
                    e,
                )
                outbox_stats["plain"] += 1
                plain = True
                text = _html_to_plain(text)
                continue
            if "chat not found" in str(e).lower():
                # Deleted chat, or one this bot has never been started in.
                _pause_chat(chat_id, str(e))
                return _SEND_GONE
            outbox_stats["dropped"] += 1
            logger.warning(f"Failed to send to chat {chat_id}: {e}")
            return _SEND_DROPPED
        except TimedOut as e:
            timeouts += 1
            if timeouts > TG_TIMEOUT_RETRIES:
                outbox_stats["dropped"] += 1
                logger.warning(f"Failed to send to chat {chat_id}: {e}")
                return _SEND_DROPPED
            delay = 1.0 * timeouts
            err = e
        except NetworkError as e:
            net_errors += 1
            delay = min(2.0 * net_errors, 15.0)
            err = e
        except TelegramError as e:
            outbox_stats["dropped"] += 1
            logger.warning(f"Failed to send to chat {chat_id}: {e}")
            return _SEND_DROPPED
        if time.monotonic() + delay > deadline:
            outbox_stats["dropped"] += 1
            logger.warning(
                f"Failed to send to chat {chat_id}: {err} (gave up retrying)"
            )
            return _SEND_DROPPED
        outbox_stats["retried"] += 1
        await asyncio.sleep(delay)


async def _deliver(app: Application, chat_id: int, text: str, deadline: float) -> str:
    """Send one queued notification, in parts if it is too long. Returns
    _SEND_OK only when all of it went out, _SEND_GONE when the chat turned
    out to be unreachable."""
    status = _SEND_OK
    for chunk in _split_message(text):
        if not chunk.strip():
            continue
        sent = await _send_chunk(app, chat_id, chunk, deadline)
        if sent == _SEND_GONE:
            return _SEND_GONE
        if sent != _SEND_OK:
            status = sent
    return status


async def _outbox_worker(app: Application, chat_id: int, queue: deque) -> None:
    try:
        while queue:
            queued_at, text, on_sent = queue.popleft()
            try:
                status = await _deliver(
                    app, chat_id, text, queued_at + OUTBOX_TTL_S
                )
                if status == _SEND_GONE:
                    queue.clear()
                elif status == _SEND_OK and on_sent is not None:
                    await on_sent()
            except Exception as e:
                outbox_stats["dropped"] += 1
                logger.exception(f"Failed to send to chat {chat_id}: {e}")
    finally:
        # No await between the emptiness check above and this cleanup, so a
        # concurrent notify() either saw this worker alive (and its message
        # was picked up by the loop) or finds no worker and starts a new one.
        if _outbox_workers.get(chat_id) is asyncio.current_task():
            del _outbox_workers[chat_id]
        if not queue and _outbox.get(chat_id) is queue:
            del _outbox[chat_id]
            _outbox_overflowing.discard(chat_id)


def notify(app: Application, chat_id: int, text: str, on_sent=None) -> None:
    """Queue a background notification for a chat and return immediately.

    ``on_sent`` (an async callable) runs once the message has been delivered
    in full — for bookkeeping that must not get ahead of the delivery.
    """
    if not text or chat_id in paused_chats:
        return
    queue = _outbox.get(chat_id)
    if queue is None:
        queue = _outbox[chat_id] = deque()
    if len(queue) >= OUTBOX_MAX_PER_CHAT:
        queue.popleft()
        outbox_stats["dropped"] += 1
        if chat_id not in _outbox_overflowing:
            _outbox_overflowing.add(chat_id)
            logger.warning(
                "Outbox for chat %s is full (%d waiting); dropping the oldest "
                "notifications",
                chat_id,
                OUTBOX_MAX_PER_CHAT,
            )
    queue.append((time.monotonic(), text, on_sent))
    worker = _outbox_workers.get(chat_id)
    if worker is None or worker.done():
        _outbox_workers[chat_id] = _spawn_background(
            _outbox_worker(app, chat_id, queue), f"outbox:{chat_id}"
        )


async def _drain_outbox(timeout_s: float) -> set[int]:
    """Give queued notifications a moment to go out (clean shutdown).
    Returns the chats that still had something undelivered."""
    workers = {
        cid: w for cid, w in _outbox_workers.items() if not w.done()
    }
    if not workers:
        return set()
    _done, pending = await asyncio.wait(workers.values(), timeout=timeout_s)
    undelivered = {cid for cid, w in workers.items() if w in pending}
    if pending:
        logger.warning(
            "Shutting down with undelivered notifications for %d chat(s)",
            len(pending),
        )
        for w in pending:
            w.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
    return undelivered


# ==================== Poll Loop ====================

def _evaluate_alerts(
    app: Application,
    chat_id: int,
    w: WatchedWallet,
    positions_by_key: dict,
) -> None:
    """Check each stored price alert for this wallet; fire and delete matches.

    Reads come from the in-memory alerts mirror (free); only the delete after
    a delivered alert touches SQLite, off the event loop.
    """
    bucket = alerts_cache.get(chat_id)
    if not bucket:
        return
    want = w.address.lower()
    for a in [a for a in bucket if str(a["address"]).lower() == want]:
        pos = positions_by_key.get(
            _position_lookup_key(a["market_id"], a["outcome_index"])
        )
        if pos is None:
            # Position no longer held — can't evaluate against mark price.
            continue
        market = pos.get("_market")
        mark = mark_price_cents(pos, market)
        if mark is None:
            continue
        op = a["op"]
        thr = float(a["threshold"])
        hit = (op == ">=" and mark >= thr) or (op == "<=" and mark <= thr)
        if not hit:
            continue
        title, outcome, _, _ = display_fields(pos, market)
        # An alert fires once: drop it from the mirror right away so the
        # next cycle can't fire it again while this one is still on its way
        # out. Its row is deleted only once the message was delivered, so an
        # alert that could not be sent comes back after a restart instead of
        # being lost. It is sent even for a muted wallet — mute only silences
        # the automatic fill / position cards, and an alert consumed without
        # a message is simply gone.
        _forget_alert(chat_id, a["id"])

        async def _delivered(alert_id: int = a["id"]) -> None:
            await asyncio.to_thread(db_delete_alert, chat_id, alert_id)

        notify(
            app,
            chat_id,
            t(
                chat_id,
                "alert_fired",
                addr=fmt_addr(w.address),
                title=_title_html(title, market),
                outcome=_html_escape(outcome),
                op=_html_escape(op),
                threshold=thr,
                price=mark,
            ),
            on_sent=_delivered,
        )


def _detect_resolutions(
    w: WatchedWallet,
    markets: dict,
    old_titles: dict,
    positions_by_key: dict,
) -> list[tuple[dict, int | None, int | None, str]]:
    """Scan watched markets for a resolved transition we haven't alerted on yet.

    Returns a list of ``(market, winning_idx, held_idx, title)`` for markets
    that have newly resolved. Mutates ``w.resolved_markets`` to record the
    new state so we fire only once per resolution.
    """
    newly: list[tuple[dict, int | None, int | None, str]] = []
    for mid, market in markets.items():
        resolved, winning = market_resolution(market)
        if not resolved:
            continue
        # predict.fun flips `status` to "closed" when trading ends, which can
        # happen hours or days before the winning outcome is recorded. Firing
        # a 市场已结算 alert at that point produces "获胜结果: ?" and, worse,
        # stamps resolved_markets so the real resolution never alerts. Wait
        # until a winning index is actually present.
        if winning is None:
            continue
        key = str(mid)
        prior = w.resolved_markets.get(key)
        # Re-alert if an older build stamped a stub entry with winning=None
        # before this guard existed — otherwise those wallets would silently
        # miss the real resolution.
        if isinstance(prior, dict) and prior.get("winning") is not None:
            continue
        # Try to find which outcome (if any) this wallet held.
        held_idx: int | None = None
        for p in positions_by_key.values():
            if str(p.get("marketId") or (p.get("market") or {}).get("id")) == key:
                oi = p.get("outcomeIndex")
                if oi is None:
                    oi = (p.get("outcome") or {}).get("index")
                try:
                    held_idx = int(oi)
                except (ValueError, TypeError):
                    held_idx = None
                break
        title = market.get("title") or market.get("question") or key
        # Also check old_titles (in case the position just closed this cycle).
        if held_idx is None:
            prefix = f"{key}_"
            for k in old_titles:
                if k.startswith(prefix):
                    try:
                        held_idx = int(k.rsplit("_", 1)[-1])
                    except ValueError:
                        pass
                    break
        w.resolved_markets[key] = {"winning": winning, "ts": time.time()}
        newly.append((market, winning, held_idx, title))
    return newly


# ==================== Activity digest ====================

DIGEST_DISPLAY_CAP = 25
DIGEST_SWEEP_INTERVAL_S = 30


def _digest_key(addr: str, market_id: str, outcome_index) -> str:
    oi = outcome_index if outcome_index is not None else ""
    return f"{(addr or '').lower()}_{market_id}_{oi}"


def _digest_entry_for(
    state: DigestState,
    addr: str,
    note: str,
    market_id: str,
    outcome_index,
    title: str,
    outcome: str,
    slug: str | None,
) -> DigestEntry:
    k = _digest_key(addr, market_id, outcome_index)
    e = state.entries.get(k)
    if e is None:
        oi_int = outcome_index if isinstance(outcome_index, int) else None
        e = DigestEntry(
            wallet_addr=addr,
            wallet_note=note,
            market_id=str(market_id),
            outcome_index=oi_int,
            title=title or "",
            outcome=outcome or "",
            slug=slug,
        )
        state.entries[k] = e
        return e
    # Refresh display data — later events may carry richer titles/slugs.
    if title and not e.title:
        e.title = title
    if outcome and not e.outcome:
        e.outcome = outcome
    if slug and not e.slug:
        e.slug = slug
    if note and not e.wallet_note:
        e.wallet_note = note
    return e


def _digest_feed(
    chat_id: int,
    w: WatchedWallet,
    added: list[dict],
    changed: list[tuple[dict, float | None]],
    closed: list[str],
    new_fills: list[dict],
    dust_fills: list[dict],
    resolutions: list,
    markets: dict,
    merged_titles: dict,
) -> None:
    """Aggregate this poll's events into the chat's pending digest buffer.

    No-op when the chat hasn't enabled a digest. Same wallet+market+outcome
    fills are collapsed into one ``DigestEntry`` so the eventual message
    shows one row per market regardless of how many times the wallet
    re-fired against it.
    """
    state = chat_digests.get(chat_id)
    if not state or state.interval_s <= 0:
        return

    addr = w.address
    note = w.note or ""

    for m in list(new_fills or []) + list(dust_fills or []):
        market = _match_market_view(m)
        market_id = market.get("id") or ""
        if not market_id:
            continue
        our_side = _pick_user_side(m, addr)
        outcome_obj = our_side.get("outcome") if isinstance(our_side.get("outcome"), dict) else {}
        outcome_index = outcome_obj.get("index")
        if outcome_index is None:
            taker = m.get("taker") if isinstance(m.get("taker"), dict) else {}
            t_out = taker.get("outcome") if isinstance(taker, dict) else None
            if isinstance(t_out, dict):
                outcome_index = t_out.get("index")
        try:
            outcome_index_int = int(outcome_index) if outcome_index is not None else None
        except (TypeError, ValueError):
            outcome_index_int = None
        outcome_name = outcome_obj.get("name") or outcome_obj.get("title") or ""
        fresh = markets.get(market_id) if isinstance(markets, dict) else None
        link_market = {**market, **(fresh or {})}
        title = link_market.get("title") or link_market.get("question") or market.get("_sub_title") or ""
        slug = _extract_slug(link_market)

        shares = _norm_amount_to_shares(m.get("amountFilled"))
        if shares is None:
            shares = _norm_amount_to_shares(our_side.get("amount"))
        price_c = _norm_price_to_cents(our_side.get("price"))
        if price_c is None:
            price_c = _norm_price_to_cents(m.get("priceExecuted"))
        if shares is None or price_c is None:
            continue
        usd = shares * price_c / 100.0
        side = (our_side.get("quoteType") or "").lower()
        if side == "bid":
            signed = shares
        elif side == "ask":
            signed = -shares
        else:
            signed = 0.0

        e = _digest_entry_for(
            state, addr, note, market_id, outcome_index_int,
            title, outcome_name, slug,
        )
        e.net_shares += signed
        e.gross_volume_usd += abs(usd)
        e.fill_count += 1
        ts = _executed_ts(m) or time.time()
        if e.first_ts == 0 or ts < e.first_ts:
            e.first_ts = ts
        if ts > e.last_ts:
            e.last_ts = ts

    def _feed_position(p: dict, flag_opened: bool) -> None:
        market_id = p.get("marketId") or (p.get("market") or {}).get("id") or ""
        if not market_id:
            return
        outcome_index = p.get("outcomeIndex")
        if outcome_index is None:
            outcome_index = (p.get("outcome") or {}).get("index")
        try:
            outcome_index_int = int(outcome_index) if outcome_index is not None else None
        except (TypeError, ValueError):
            outcome_index_int = None
        nested = p.get("market") if isinstance(p.get("market"), dict) else {}
        fetched = p.get("_market") if isinstance(p.get("_market"), dict) else {}
        link_market = {**nested, **fetched}
        title, outcome_name, _, _ = display_fields(p, link_market)
        slug = _extract_slug(link_market)
        e = _digest_entry_for(
            state, addr, note, market_id, outcome_index_int,
            title, outcome_name, slug,
        )
        if flag_opened:
            e.opened = True
        s = pos_size(p)
        if s is not None:
            e.latest_shares = s
            e.latest_value_usd = _position_value_usd(p)

    for p in added or []:
        _feed_position(p, flag_opened=True)
    for p, _prev in changed or []:
        _feed_position(p, flag_opened=False)

    for k in closed or []:
        entry_cache = merged_titles.get(k) if isinstance(merged_titles, dict) else None
        market_id, _, outcome_index_str = k.partition("_")
        try:
            outcome_index_int = int(outcome_index_str) if outcome_index_str else None
        except ValueError:
            outcome_index_int = None
        if isinstance(entry_cache, dict):
            title = entry_cache.get("title") or ""
            outcome_name = entry_cache.get("outcome") or ""
            slug = entry_cache.get("slug")
        else:
            title = entry_cache if isinstance(entry_cache, str) else ""
            outcome_name = ""
            slug = None
        e = _digest_entry_for(
            state, addr, note, market_id, outcome_index_int,
            title, outcome_name, slug,
        )
        e.closed = True
        e.latest_shares = 0.0
        e.latest_value_usd = 0.0

    for market, winning_idx, held_idx, _title in resolutions or []:
        mid = str(market.get("id") or "")
        if not mid:
            continue
        for e in state.entries.values():
            if e.wallet_addr.lower() == addr.lower() and e.market_id == mid:
                e.resolved = True
                if winning_idx is not None:
                    e.resolved_winner = winning_idx
                if held_idx is not None:
                    e.held_idx = held_idx

    # Anchor the digest window on first activity if it hasn't been set yet,
    # so the very first flush still respects the configured interval rather
    # than firing on the next sweep.
    if state.last_sent_ts <= 0:
        state.last_sent_ts = time.time()
        save_chat_digest(chat_id)


def _render_digest(chat_id: int, state: DigestState, window_s: float) -> str:
    entries = sorted(
        state.entries.values(),
        key=lambda e: (
            -e.gross_volume_usd,
            -e.fill_count,
            0 if e.closed else 1,
            0 if e.opened else 1,
        ),
    )
    total_fills = sum(e.fill_count for e in entries)
    wallets = {e.wallet_addr.lower() for e in entries}
    header = t(
        chat_id, "digest_header",
        window=_fmt_delay(window_s),
        markets=len(entries),
        fills=total_fills,
        wallets=len(wallets),
    )

    lines: list[str] = []
    for e in entries[:DIGEST_DISPLAY_CAP]:
        title_html = _title_html(
            (e.title or "?")[:60],
            {"slug": e.slug} if e.slug else None,
        )
        outcome_html = _html_escape(e.outcome or "?")
        addr_short = fmt_addr(e.wallet_addr)
        note_part = (
            t(chat_id, "digest_entry_note", note=_html_escape(e.wallet_note))
            if e.wallet_note
            else ""
        )
        addr_line = t(chat_id, "digest_entry_addr", addr=addr_short, note=note_part)

        flow_line = ""
        if e.fill_count > 0:
            shares_abs = abs(e.net_shares)
            shares_text = _fmt_num(shares_abs, digits=4) if shares_abs else "0"
            if e.net_shares > 1e-9:
                flow_line = t(
                    chat_id, "digest_entry_flow_buy",
                    shares=shares_text, fills=e.fill_count, gross=e.gross_volume_usd,
                )
            elif e.net_shares < -1e-9:
                flow_line = t(
                    chat_id, "digest_entry_flow_sell",
                    shares=shares_text, fills=e.fill_count, gross=e.gross_volume_usd,
                )
            else:
                flow_line = t(
                    chat_id, "digest_entry_flow_flat",
                    fills=e.fill_count, gross=e.gross_volume_usd,
                )

        holding_line = ""
        if (
            not e.closed
            and e.latest_shares is not None
            and e.latest_value_usd is not None
            and e.latest_shares > 0
        ):
            holding_line = t(
                chat_id, "digest_entry_holding",
                shares=_fmt_num(e.latest_shares, digits=4),
                value=e.latest_value_usd,
            )

        tags: list[str] = []
        if e.opened:
            tags.append(t(chat_id, "digest_entry_opened"))
        if e.closed:
            tags.append(t(chat_id, "digest_entry_closed"))
        if e.resolved:
            winner = e.resolved_winner if e.resolved_winner is not None else "?"
            tags.append(t(chat_id, "digest_entry_resolved", winner=winner))

        parts = [f"• {outcome_html} — {title_html}", addr_line]
        if flow_line:
            parts.append(flow_line)
        if holding_line:
            parts.append(holding_line)
        if tags:
            parts.append("  ".join(tags))
        lines.append("\n".join(parts))

    body = "\n\n".join(lines)
    if len(entries) > DIGEST_DISPLAY_CAP:
        body += t(chat_id, "digest_entry_more", count=len(entries) - DIGEST_DISPLAY_CAP)
    return header + body


async def digest_loop(app: Application):
    """Sweep every DIGEST_SWEEP_INTERVAL_S and flush any chat whose
    configured digest interval has elapsed since the last flush.

    Empty windows are skipped (no spammy "nothing happened" messages) but
    the anchor still advances so the next non-empty digest fires on the
    same cadence rather than dumping a backlog.
    """
    await asyncio.sleep(5)
    logger.info("Digest loop started")
    while True:
        try:
            now = time.time()
            for chat_id, state in list(chat_digests.items()):
                if state.interval_s <= 0 or chat_id in paused_chats:
                    continue
                if state.last_sent_ts > 0 and (now - state.last_sent_ts) < state.interval_s:
                    continue
                if not state.entries:
                    if state.last_sent_ts <= 0:
                        state.last_sent_ts = now
                        await asyncio.to_thread(save_chat_digest, chat_id)
                    continue
                window_s = (
                    now - state.last_sent_ts
                    if state.last_sent_ts > 0
                    else state.interval_s
                )
                # Queued like every other notification: retried on flood
                # limits, and split when a busy window outgrows one message
                # (Telegram used to reject those digests outright).
                notify(app, chat_id, _render_digest(chat_id, state, window_s))
                state.entries = {}
                state.last_sent_ts = now
                await asyncio.to_thread(save_chat_digest, chat_id)
            await _probe_paused_chats(app)
        except Exception as e:
            logger.exception(f"digest_loop iteration error: {e}")
        await asyncio.sleep(DIGEST_SWEEP_INTERVAL_S)


# Per-address poll state shared across polls (keyed by lowercased address):
#   _addr_positions   -> (fetched_at, positions, positions_by_key, market_ids)
#                        from the last successful /v1/positions fetch, reused
#                        on polls where the positions refresh isn't due.
#                        fetched_at (when the request was sent) doubles as
#                        the payload's identity (see
#                        WatchedWallet.positions_seen).
#   _addr_match_keys  -> match keys seen on the previous poll, so a new fill
#                        can trigger an immediate positions refresh.
#   _positions_inflight -> (started_at, task) of the address's /v1/positions
#                        refresh while one is running — never more than one
#                        per address. Its result is picked up by that
#                        address's poll (the one that started it, or a later
#                        one when it was slow).
#   _positions_stale  -> when the address's latest fill was first seen, for
#                        as long as no positions payload requested since then
#                        has arrived: until one does, the cached holdings may
#                        predate the fill (they are not quoted on fill cards,
#                        and a refresh is owed).
#   _addr_poll_sent   -> when the address's last successful fills request
#                        was sent: a fill that first shows up in the next
#                        response became visible in the API after that.
# All five are pruned by the poll supervisor to the addresses still watched.
_addr_positions: dict[str, tuple[float, list[dict], dict[str, dict], frozenset]] = {}
_addr_match_keys: dict[str, set[str]] = {}
_positions_inflight: dict[str, tuple[float, asyncio.Task]] = {}
_positions_stale: dict[str, float] = {}
_addr_poll_sent: dict[str, float] = {}
# The transactions of the fills the address's last successful fills request
# listed (the fill feed asks for no poll for those).
_addr_txs: dict[str, set[str]] = {}

# Where the time between a fill on-chain and its card in Telegram went, for
# the most recent alerts (/speedtest reports it). One dict per poll that
# found new fills:
#   exec       on-chain time of the newest of them (its executedAt)
#   prev       when the last request that did not list the fill yet was
#              sent; None if unknown
#   sent       when the first request that listed it was sent — the
#              wallet's own fills request, or a request of the fill feed
#   via        which of the two: "sweep" or "feed"
#   seen       when the wallet's fills request that returned it was answered
#   queued     when the card was handed to the Telegram outbox (None when
#              there was nothing to send: muted wallet, dust, ...)
#   delivered  when Telegram confirmed it (the first chat's copy)
#   holdings   whether the card could quote the post-fill holdings
#   late       why the wallet had not been polled for longer than the
#              cadence says, if so (see _poll_address)
#   addr       the wallet (lowercased)
#   fills      how many new fills that poll found
ALERT_TRACE_MAX = 400
alert_traces: deque = deque(maxlen=ALERT_TRACE_MAX)


def _trace_delivered(trace: dict):
    """Outbox callback stamping the delivery time of a traced alert."""

    async def _stamp() -> None:
        if trace["delivered"] is None:
            trace["delivered"] = time.time()

    return _stamp


# Fill cards per 订单成交 message. A bigger burst goes out as several messages
# (it used to be cut off after the first five, silently).
FILLS_PER_MESSAGE = 5
# Size of a wallet's seen-fills history. Must stay above the number of
# matches fetched per request (20 while polling, 30 when a watch is added).
MATCH_HISTORY_MAX = 60
# resolved_markets keeps one entry per settled market so a resolution is
# announced only once. Past this many entries the ones older than
# RESOLVED_KEEP_S whose market the wallet no longer touches are dropped.
RESOLVED_PRUNE_ABOVE = 200
RESOLVED_KEEP_S = 90 * 86400


def _remember_match_keys(seen: dict, keys: list[str]) -> bool:
    """Record the match keys of the latest API window (newest first) in a
    wallet's seen-history. Returns True when at least one of them was new.

    The history is what makes a fill "already announced". It used to be
    replaced by each response's window, so a single empty or truncated
    response (the API answering ``success: false``, an indexer hiccup) wiped
    it and every fill of the last hour was announced a second time.

    Whenever something new arrives the whole window is re-appended oldest
    first, so the keys the API currently returns are always the newest
    entries and trimming can never evict a fill that is still in the feed.
    """
    if all(k in seen for k in keys):
        return False
    for k in reversed(keys):
        seen.pop(k, None)
        seen[k] = None
    excess = len(seen) - max(MATCH_HISTORY_MAX, len(keys))
    if excess > 0:
        for k in list(seen)[:excess]:
            del seen[k]
    return True


def _market_settled(market: dict | None) -> bool:
    resolved, winning = market_resolution(market)
    return resolved and winning is not None


def _prune_resolved_markets(w: WatchedWallet, markets: dict, now: float) -> None:
    if len(w.resolved_markets) <= RESOLVED_PRUNE_ABOVE:
        return
    live = {str(mid) for mid in markets}
    for mid in [
        mid
        for mid, info in w.resolved_markets.items()
        if mid not in live
        and now - float((info.get("ts") if isinstance(info, dict) else 0) or 0)
        > RESOLVED_KEEP_S
    ]:
        del w.resolved_markets[mid]


async def poll_loop(app: Application):
    """Watch every address for fills.

    Each unique address runs its own small loop (_address_loop), so a
    wallet's alert latency depends on that wallet's requests only. The
    previous design polled the whole fleet as one cycle and
    waited for the slowest wallet — one hung request (timeouts are 12–15 s)
    or one whale paging through its positions delayed every other wallet's
    next poll, and with dozens of wallets some request is always the slow
    one. This coroutine is the supervisor: it keeps the address → watchers
    index and the cadence current and starts a loop for each new address.
    """
    await asyncio.sleep(3)
    logger.info(
        "Poll loop started (fills every %gs per wallet, slower only when the "
        "fleet needs more than %g req/s; positions every %gs + on new fill; "
        "market cache %ss/%ss alert; up to %d fills requests in flight)",
        POLL_INTERVAL_MIN,
        POLL_BUDGET_RPS,
        POSITIONS_POLL_INTERVAL_S or POLL_INTERVAL_MIN,
        int(MARKET_CACHE_TTL_S),
        int(MARKET_CACHE_ALERT_TTL_S),
        POLL_CONCURRENCY,
    )
    sem = asyncio.Semaphore(POLL_CONCURRENCY)
    # address (lowercased) -> [(chat_id, wallet)], rebuilt by the supervisor.
    groups: dict[str, list[tuple[int, WatchedWallet]]] = {}
    loops: dict[str, asyncio.Task] = {}
    clock = PollClock(poll_state["interval"])
    rl_pause_logged_until = [0.0]
    # Addresses that sat out polls since their last one, and for what: the
    # API's quota ("quota") or a /speedtest quota test ("test").
    sat_out: dict[str, str] = {}
    # Whether the API's quota holds the fills budget down, and the budget
    # that was logged for it.
    quota_fitted: list = [False, POLL_BUDGET_RPS]
    # The fill feed asks an address's loop for a poll out of turn by setting
    # its event; what it asks for waits in feed_wants ({"txs", "tries"}).
    feed_pokes: dict[str, asyncio.Event] = {}
    feed_wants: dict[str, dict] = {}
    feed_jobs: set[asyncio.Task] = set()   # rechecks waiting for their time
    feed_task: list = [None]
    # When the next poll the feed asks for may go out (monotonic; see
    # _trigger_wait), and the quota window whose early end was logged.
    trigger_next = [0.0]
    stall_logged: list = [None]

    connector = aiohttp.TCPConnector(
        limit=POLL_CONNECTIONS,
        # Connections are reused poll after poll; resolving the API host
        # again is only needed when a new one has to be opened.
        ttl_dns_cache=300,
        keepalive_timeout=30,
    )
    async with aiohttp.ClientSession(connector=connector) as session:

        def _process_watcher(
            chat_id: int,
            w: WatchedWallet,
            *,
            rl_hit: bool,
            rl_retry_after: float,
            fetch_failed: bool,
            clean: bool,
            positions_ok: bool,
            matches_ok: bool,
            positions: list[dict],
            positions_stamp: float,
            positions_by_key: dict,
            card_positions: dict,
            matches: list[dict],
            match_keys: list[str],
            markets: dict,
            settled: dict,
            trace: dict | None = None,
        ) -> bool:
            """Diff + notify one (chat, wallet) pair from the shared
            per-address fetch (see _poll_address). Returns False when there
            was no data at all to work with.

            ``positions_by_key`` is the latest positions payload (possibly
            one fetched a few polls ago); ``card_positions`` is what fill
            cards may quote holdings from — empty when that payload was
            requested before the fill was seen and so may not include it.
            """
            # 429 handling: apply exponential backoff (preferring the
            # server's Retry-After hint) and emit a one-shot Telegram alert
            # once we've been throttled twice in a row.
            if rl_hit:
                w.rate_limit_level += 1
                backoff = (
                    rl_retry_after
                    if rl_retry_after > 0
                    else min(30 * (2 ** (w.rate_limit_level - 1)), 300)
                )
                w.rate_limit_until = time.time() + backoff
                # Rate-limit alerts are intentionally silent: backoff still
                # applies, but no Telegram message is sent (they were too
                # noisy when many wallets throttled at once).
                if w.rate_limit_level >= 2:
                    logger.info(
                        f"Rate-limited {w.address} (level {w.rate_limit_level}), "
                        f"backing off {int(backoff)}s"
                    )

            # B1 fix: count as failure if EITHER call failed
            # (``fetch_failed``). Reset only after a poll in which
            # everything that was asked for came back (``clean`` — a
            # positions refresh still in flight is neither).
            if fetch_failed:
                w.fetch_errors += 1
                # Fetch-error alerts are intentionally silent, like the
                # rate-limit ones: with many wallets an API outage flooded
                # chats. Failures are only logged; polling retries as before.
                if w.fetch_errors >= ERROR_ALERT_THRESHOLD and not w.error_notified:
                    w.error_notified = True
                    logger.warning(
                        f"Failed to reach Predict.fun API {w.fetch_errors}x "
                        f"for {w.address}; retrying silently"
                    )
            if not positions_ok and not matches_ok:
                # No data at all — can't meaningfully diff.
                return False

            # Both succeeded → recover state (silently).
            if clean:
                w.fetch_errors = 0
                w.error_notified = False

                # Clear rate-limit cooldown after a clean poll (silently —
                # recovery messages were as noisy as the alerts themselves).
                if w.rate_limit_level or w.rate_limit_until:
                    w.rate_limit_level = 0
                    w.rate_limit_until = 0
                    w.rate_limit_notified = False

            _now_ts = time.time()

            # Only diff / refresh snapshots for endpoints that actually
            # returned data. A transient 5xx on one call used to be coerced
            # to [], which flagged every holding as "closed" and then
            # re-announced them all as "new" on the next successful poll.
            #
            # The positions payload is shared by every cycle until its next
            # refresh (POSITIONS_POLL_INTERVAL_S, or a new fill), so the diff
            # and everything derived from it only runs when this watcher has
            # not processed this payload yet — re-diffing the same list was
            # pure overhead, and it let the 已平仓 debounce "confirm" a close
            # against the very response that raised it.
            positions_new = positions_ok and positions_stamp != w.positions_seen
            if positions_new:
                added, changed, closed = diff_positions(
                    w.position_snapshot,
                    positions,
                    threshold_pct=w.change_threshold_pct,
                )
            else:
                added, changed, closed = [], [], []

            dust_fills: list[dict] = []
            if matches_ok:
                seen_keys = w.order_match_snapshot
                new_fills = [
                    m for m, k in zip(matches, match_keys)
                    if k not in seen_keys
                ]
                # Freshness gate for fills (backstop): when the match
                # snapshot lost track of history — a failed fetch when the
                # watch was added, a lost DB row, long downtime — every
                # historical fill in the API window suddenly looks "new"
                # and would replay as fresh trade cards. Silently absorb
                # fills older than STALE_TRADE_S into the snapshot instead
                # of announcing them. Fills without a parseable timestamp
                # are kept (never suppress on missing data).
                if STALE_TRADE_S > 0 and new_fills:
                    new_fills = [
                        m for m in new_fills
                        if (
                            (_ts := _executed_ts(m)) is None
                            or (_now_ts - _ts) <= STALE_TRADE_S
                        )
                    ]
                # Dust filter: fills whose USD notional is below the
                # effective floor fold into a single summary line instead
                # of firing full cards. Lookup order is wallet → chat
                # default → env fallback, via _effective_min_fill.
                effective_min = _effective_min_fill(w)
                if effective_min > 0 and new_fills:
                    kept: list[dict] = []
                    for m in new_fills:
                        v = _fill_usd_value(m, w.address)
                        if v is not None and v < effective_min:
                            dust_fills.append(m)
                        else:
                            kept.append(m)
                    new_fills = kept
            else:
                new_fills = []

            if positions_new:
                # Refresh the shares snapshot + the title cache. Hold onto
                # the old titles so "closed" notifications can show a real
                # market name even though the position is gone now, and onto
                # the old snapshot: the 已平仓 debounce below needs the old
                # share count to re-seed a deferred key so a one-poll API
                # flicker doesn't fire phantom close/open cards.
                new_titles: dict[str, dict] = {
                    k: _title_cache_entry(p, p.get("_market"))
                    for k, p in positions_by_key.items()
                }
                new_snapshot = {k: pos_size(p) for k, p in positions_by_key.items()}
                old_titles = w.position_titles
                old_snapshot = w.position_snapshot
                # Preserve titles for keys that have disappeared this
                # poll so we can still render their resolution notice.
                merged_titles = {**old_titles, **new_titles}
                if new_snapshot != old_snapshot or new_titles != old_titles:
                    w.unsaved = POLL_SAVE_FULL
                w.position_titles = new_titles
                w.position_snapshot = new_snapshot
                w.positions_seen = positions_stamp

                # 已平仓 debounce: /v1/positions occasionally drops a live
                # position for a single poll (indexing lag, cursor flakiness),
                # which used to fire a phantom 已平仓 followed by a duplicate
                # 新开仓 when it came back. Defer the first miss — keep the key
                # in the snapshot and title cache so a reappearance next poll
                # is a silent no-op — and only announce once the key has been
                # missing from two consecutive positions responses.
                for k in list(w.pending_closed):
                    if k in new_snapshot:
                        # Position came back — the "close" was a flicker.
                        del w.pending_closed[k]
                confirmed_closed: list[str] = []
                for k in closed:
                    if w.pending_closed.pop(k, None) is not None:
                        confirmed_closed.append(k)
                    else:
                        w.pending_closed[k] = _now_ts
                        if k in old_snapshot:
                            w.position_snapshot[k] = old_snapshot[k]
                        if k in old_titles:
                            w.position_titles[k] = old_titles[k]
                closed = confirmed_closed
            else:
                merged_titles = w.position_titles
            w.last_check = _now_ts
            display_addr = w.address
            display_note = f" · {_html_escape(w.note)}" if w.note else ""

            # --- Detect market resolutions (fires once per market) ---
            resolutions = (
                _detect_resolutions(w, settled, merged_titles, positions_by_key)
                if settled
                else []
            )
            if resolutions:
                w.unsaved = POLL_SAVE_FULL
                _prune_resolved_markets(w, markets, _now_ts)

            blocks: list[str] = []  # For merged combined message.
            fills_block_at: int | None = None  # index of the first fills block

            added_visible: list[dict] = []
            changed_visible: list[tuple[dict, float | None]] = []
            if POSITION_CARDS and (added or changed or closed):
                # Markets that have a brand-new fill will already be
                # fully described by the 订单成交 block (which now
                # shows total holding + delta + PnL). Suppress the
                # duplicate 持仓变化 entry for the same market+outcome
                # to avoid two near-identical messages in a row.
                # Dust fills count too: their position delta is tiny
                # and already represented by the summary line.
                fill_market_keys: set[str] = set()
                for m in new_fills + dust_fills:
                    k = _fill_market_outcome_key(m, w.address)
                    if k:
                        fill_market_keys.add(k)
                changed_visible = [
                    (p, prev) for (p, prev) in changed
                    if pos_key(p) not in fill_market_keys
                ]
                added_visible = [
                    p for p in added
                    if pos_key(p) not in fill_market_keys
                ]
                # Map market+outcome → most recent fill so 新开仓 /
                # 持仓变化 cards can surface the on-chain tx hash even
                # when the fill itself wasn't emitted separately (e.g.
                # suppressed as dust or already seen in a prior poll).
                # ``matches`` arrives newest-first from the API, so the
                # first entry per key is the freshest.
                matches_by_key: dict[str, dict] = {}
                for m in matches:
                    k = _fill_market_outcome_key(m, w.address)
                    if k and k not in matches_by_key:
                        matches_by_key[k] = m

                # Freshness gate: a position can show up in
                # ``added``/``changed``/``closed`` without a
                # corresponding fresh fill when the snapshot drifts
                # (e.g. a missed initial fetch, a transient empty
                # positions response, or a previously-closed
                # position re-appearing). Those phantom entries
                # were causing 新开仓 / 已平仓 cards for trades
                # that actually happened a day or more ago — or in
                # the close case, for positions that never
                # actually closed but momentarily vanished from
                # /v1/positions. If STALE_TRADE_S is enabled and
                # the most recent on-chain fill for this
                # market+outcome is older than that window (or
                # absent entirely from the matches feed),
                # suppress the card — the snapshot was already
                # refreshed above so we won't keep alerting on
                # the same ghost.
                def _is_fresh_key(k: str) -> bool:
                    m = matches_by_key.get(k)
                    if not m:
                        return False
                    ts = _executed_ts(m)
                    if ts is None:
                        return False
                    return (_now_ts - ts) <= STALE_TRADE_S

                def _closed_by_recent_sell(k: str) -> bool:
                    # Only a recent *sell* fill justifies a close card: a
                    # recent buy means the position was just opened, so its
                    # disappearance is an API flicker, not a close (this was
                    # letting phantom 已平仓 through for brand-new positions,
                    # whose opening buy passed the plain freshness check).
                    # With no recent fill at all the "close" is a stale ghost.
                    if not _is_fresh_key(k):
                        return False
                    our_side = _pick_user_side(
                        matches_by_key.get(k) or {}, w.address
                    )
                    return (our_side.get("quoteType") or "").lower() != "bid"

                if STALE_TRADE_S > 0 and matches_ok:
                    added_visible = [
                        p for p in added_visible if _is_fresh_key(pos_key(p))
                    ]
                    changed_visible = [
                        (p, prev) for (p, prev) in changed_visible
                        if _is_fresh_key(pos_key(p))
                    ]
                    closed = [k for k in closed if _closed_by_recent_sell(k)]

                if added_visible or changed_visible or closed:
                    parts = []
                    for p in added_visible:
                        parts.append(
                            fmt_pos(
                                p,
                                "added",
                                chat_id,
                                markets.get(p.get("marketId")),
                                match=matches_by_key.get(pos_key(p)),
                            )
                        )
                    for p, prev_size in changed_visible:
                        parts.append(
                            fmt_pos(
                                p,
                                "changed",
                                chat_id,
                                markets.get(p.get("marketId")),
                                prev_shares=prev_size,
                                match=matches_by_key.get(pos_key(p)),
                            )
                        )
                    for k in closed:
                        entry = merged_titles.get(k)
                        if isinstance(entry, dict):
                            title = entry.get("title") or t(
                                chat_id, "close_fallback", key=k
                            )
                            outcome = entry.get("outcome") or ""
                            slug = entry.get("slug")
                            market_stub = (
                                {"slug": slug} if slug else None
                            )
                            title_html = _title_html(title, market_stub)
                        else:
                            # Legacy cache entry (plain title string).
                            title_html = _html_escape(
                                entry
                                or t(chat_id, "close_fallback", key=k)
                            )
                            outcome = ""
                        closed_line = (
                            f"{t(chat_id, 'fmt_closed')} <b>{title_html}</b>"
                        )
                        if outcome:
                            closed_line += (
                                f"\n✅ <b>{_html_escape(outcome)}</b>"
                            )
                        parts.append(closed_line)
                    block = t(chat_id, "poll_header", addr=display_addr, note=display_note) + "\n\n".join(parts[:8])
                    if len(parts) > 8:
                        block += t(chat_id, "fmt_more", count=len(parts) - 8)
                    blocks.append(block)
            else:
                # Position cards are off (or nothing moved): closes only
                # matter for the bookkeeping done above.
                closed = []

            # Dust-summary batching: when the effective dust
            # interval is >0, defer this poll's dust fills into
            # w.pending_dust_fills and only flush after the
            # interval has elapsed since the batch window
            # started. Effective value of 0 = flush every poll.
            # Resolution (see _effective_dust_interval): wallet
            # override → chat default → env DUST_INTERVAL.
            # last_dust_flush==0 means "no active batch window";
            # it's stamped when the first dust of a batch
            # arrives and reset on flush.
            dust_to_emit: list[dict] = []
            if dust_fills or w.pending_dust_fills:
                effective_dust_interval = _effective_dust_interval(w)
                if dust_fills:
                    if effective_dust_interval > 0:
                        if not w.pending_dust_fills:
                            w.last_dust_flush = _now_ts
                        w.pending_dust_fills.extend(dust_fills)
                    else:
                        dust_to_emit.extend(dust_fills)
                if w.pending_dust_fills:
                    if effective_dust_interval == 0:
                        # Batching turned off while buffer was full —
                        # drain immediately.
                        dust_to_emit.extend(w.pending_dust_fills)
                        w.pending_dust_fills = []
                        w.last_dust_flush = 0
                    elif (_now_ts - w.last_dust_flush) >= effective_dust_interval:
                        dust_to_emit.extend(w.pending_dust_fills)
                        w.pending_dust_fills = []
                        w.last_dust_flush = 0

            if new_fills or dust_to_emit:
                merged_fills = consolidate_fills(new_fills, address=w.address) if new_fills else []
                cards = [
                    fmt_match(m, chat_id, card_positions, address=w.address)
                    for m in merged_fills
                ]
                # Every fill is announced: FILLS_PER_MESSAGE cards per
                # message, as many messages as the burst needs. The dust
                # summary rides on the last one.
                card_groups = [
                    cards[i : i + FILLS_PER_MESSAGE]
                    for i in range(0, len(cards), FILLS_PER_MESSAGE)
                ] or [[]]
                if dust_to_emit:
                    dust_total = sum(
                        (v for m in dust_to_emit
                         if (v := _fill_usd_value(m, w.address)) is not None),
                        0.0,
                    )
                    card_groups[-1].append(
                        t(
                            chat_id,
                            "dust_summary",
                            count=len(dust_to_emit),
                            usd=dust_total,
                        )
                    )
                fills_header = t(
                    chat_id, "fills_header", addr=display_addr, note=display_note
                )
                if cards:
                    fills_block_at = len(blocks)
                for group in card_groups:
                    blocks.append(fills_header + "\n\n".join(group))

            if resolutions:
                lines = [
                    fmt_resolution(chat_id, market, winning_idx, held_idx)
                    for market, winning_idx, held_idx, _title in resolutions
                ]
                blocks.append(
                    t(chat_id, "poll_resolve_header", addr=display_addr, note=display_note)
                    + "\n\n".join(lines)
                )

            # Tee the same events into the chat's digest buffer
            # before sending. Independent of mute (digest is its
            # own opt-in channel) and runs even when blocks is
            # empty so an active digest window keeps anchoring.
            try:
                _digest_feed(
                    chat_id,
                    w,
                    added_visible,
                    changed_visible,
                    closed,
                    new_fills,
                    dust_to_emit,
                    resolutions,
                    markets,
                    merged_titles,
                )
            except Exception as feed_err:
                logger.warning(
                    f"digest feed error for {w.address} in chat {chat_id}: {feed_err}"
                )

            # Honor the chat's notification mode:
            #   "split"  (default) — one Telegram message per
            #            block (position changes / fills /
            #            resolution).
            #   "merged" — all blocks glued together with ───── so
            #            one poll produces at most one message.
            # In-block batching always applies: up to FILLS_PER_MESSAGE
            # fills per 订单成交 block, up to 8 position changes per
            # 持仓变化 block. This is about cross-block layout only.
            #
            # Messages are handed to the per-chat outbox, not awaited here:
            # the poll loop must never wait on Telegram.
            if blocks and not w.muted:
                mode = chat_notify.get(chat_id, "split")
                if mode == "merged":
                    outgoing = [BLOCK_SEPARATOR.join(blocks)]
                else:
                    outgoing = blocks
                for i, msg in enumerate(outgoing):
                    on_sent = None
                    if (
                        trace is not None
                        and trace["queued"] is None
                        and fills_block_at is not None
                        and i == (0 if mode == "merged" else fills_block_at)
                    ):
                        # The first chat's card stands for the alert in the
                        # latency statistics.
                        trace["queued"] = time.time()
                        on_sent = _trace_delivered(trace)
                    notify(app, chat_id, msg, on_sent)
                w.last_activity = time.time()
                w.unsaved = max(w.unsaved, POLL_SAVE_ACTIVITY)

            # Price-alert evaluation runs regardless of mute state
            # (alerts are explicit user-configured; mute only
            # silences auto-detected change/fill spam).
            _evaluate_alerts(app, chat_id, w, positions_by_key)

            if matches_ok and _remember_match_keys(w.order_match_snapshot, match_keys):
                w.unsaved = max(w.unsaved, POLL_SAVE_ACTIVITY)
            # Nothing in this function awaits: one watcher's diff, its queued
            # messages and its in-memory state change as a unit, and every
            # watcher of an address is told before anything is written back
            # (see _persist_watcher).
            return True

        async def _persist_watcher(chat_id: int, w: WatchedWallet) -> None:
            """Write back what _process_watcher changed.

            Persist only when something stored actually changed, plus a
            periodic checkpoint so last_check survives restarts — and then
            only the columns that changed (see POLL_SAVE_*).

            The row is what marks a fill / resolution as announced across
            restarts, so it is written only once the chat's outbox has
            drained (normally by the next poll): if the process dies in
            between, the alert is repeated after the restart instead of
            lost. A wallet that was removed meanwhile (or removed and
            re-added, i.e. a different object) is never written.
            """
            level = w.unsaved
            if (
                (level or (time.time() - w.last_saved) >= WATCH_PERSIST_INTERVAL_S)
                and chat_id not in _outbox
                and watched.get(chat_id, {}).get(w.address) is w
            ):
                params = poll_state_params(w, level)
                w.unsaved = POLL_SAVE_CHECK
                try:
                    await asyncio.to_thread(persist_poll_state, w, level, params)
                except BaseException:
                    # Keep the change pending so the next poll retries it.
                    w.unsaved = max(w.unsaved, level)
                    raise
                w.last_saved = time.time()

        def _next_poll_in(watchers: list[tuple[int, WatchedWallet]]) -> float:
            """Seconds until an address is polled again: one turn of the poll
            clock, or — when every watcher has a longer interval of its own —
            the turn on which the first of them is due."""
            interval = poll_state["interval"]
            own = min((w.poll_interval_s or 0) for _chat_id, w in watchers)
            if own <= interval:
                return interval
            return math.ceil((own - interval / 2) / interval) * interval

        positions_running = [0]     # refreshes in flight (tasks not done)

        def _positions_finished(_task: asyncio.Task) -> None:
            positions_running[0] -= 1

        def _start_positions(
            addr_key: str, address: str, triggered: bool = False
        ) -> tuple[float, asyncio.Task]:
            """Start the (one) /v1/positions refresh of an address.
            ``triggered``: by a new fill, i.e. without having waited for its
            turn (see _positions_slot) — it is counted all the same."""
            if triggered:
                _positions_charge()
                _positions_leave(addr_key)
            task = asyncio.create_task(
                fetch_positions(session, address, budgeted=True),
                name=f"positions:{addr_key}",
            )
            positions_running[0] += 1
            task.add_done_callback(_positions_finished)
            refresh = (time.time(), task)
            _positions_inflight[addr_key] = refresh
            return refresh

        # ---- the fill feed ---------------------------------------------------

        def _feed_ask(addr_key: str, txs: set[str], tries: int = 0) -> None:
            """Have the address polled out of turn, for the fills of these
            transactions (see _address_loop)."""
            want = feed_wants.get(addr_key)
            if want is None:
                feed_wants[addr_key] = {"txs": set(txs), "tries": tries}
            else:
                want["txs"] |= txs
                want["tries"] = min(want["tries"], tries)
            feed_pokes.setdefault(addr_key, asyncio.Event()).set()

        async def _feed_recheck(addr_key: str, txs: set[str], tries: int, delay: float) -> None:
            await asyncio.sleep(delay)
            # (Listed by a poll in between: nothing left to ask for.)
            txs = {tx for tx in txs if tx not in _addr_txs.get(addr_key, ())}
            if txs and addr_key in groups:
                _feed_ask(addr_key, txs, tries)

        def _feed_recheck_later(addr_key: str, txs: set[str], tries: int, delay: float) -> None:
            job = asyncio.ensure_future(_feed_recheck(addr_key, txs, tries, delay))
            feed_jobs.add(job)
            job.add_done_callback(feed_jobs.discard)

        def _trigger_wait() -> float:
            """Seconds a poll the feed asked for waits before it goes out
            (see FEED_TRIGGER_SHARE): a second's worth go at once, the rest
            are spaced out evenly."""
            rate = max(1.0, FEED_TRIGGER_SHARE * fills_budget())
            mono = time.monotonic()
            start = max(trigger_next[0], mono - 1.0)
            trigger_next[0] = start + 1.0 / rate
            return max(0.0, start - mono)

        def _feed_status(status: str, http: int | None = None) -> None:
            old = feed_state["status"]
            if status == old and (http is None or http == feed_state["http"]):
                return
            feed_state["status"] = status
            feed_state["since"] = time.time()
            if http is not None:
                feed_state["http"] = http
            if status == "on" and old in ("starting", "off"):
                logger.info(
                    "Fill feed on: the latest fills of all wallets every %.2gs; "
                    "wallets with a new one are polled at once",
                    feed_interval_s(),
                )
            elif status == "on":
                logger.info("Fill feed working again (was %s)", old)
            elif status == "refused":
                logger.warning(
                    "The API refused the fill feed (HTTP %s): polling wallet by "
                    "wallet only; asking again in %.0f min",
                    http,
                    FEED_RETRY_S / 60,
                )
            elif status == "error":
                logger.warning(
                    "The fill feed gets no usable answer: alerts wait for the "
                    "wallet-by-wallet polling until it does"
                )

        async def _feed_loop() -> None:
            """Ask for the latest fills of the whole platform every
            FEED_INTERVAL_S and have the watched wallets among them polled
            at once (see FEED_INTERVAL_S)."""
            prev_sent: float | None = None
            primed = False
            failures = 0
            limited = 0
            next_at = time.monotonic()
            _feed_status("starting")
            while True:
                delay = next_at - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                next_at = max(
                    next_at + max(feed_interval_s(), feed_window_gap_s()),
                    time.monotonic(),
                )
                hold_s = _probe["hold_until"] - time.monotonic()
                if hold_s > 0:
                    # A /speedtest quota test is under way.
                    await asyncio.sleep(hold_s)
                    next_at = time.monotonic()
                    continue
                # The last of a spent quota window is left alone, as the
                # wallet polls leave it (FEED_QUOTA_RESERVE).
                pause_s = _rate_limit_pause_s(None, "matches", FEED_QUOTA_RESERVE)
                if pause_s > 0:
                    _feed_status("quota")
                    await asyncio.sleep(pause_s)
                    next_at = time.monotonic()
                    continue
                sent = time.time()
                feed_log.append((sent, "page"))
                result = await fetch_fill_feed(session)
                if isinstance(result, RateLimited):
                    _feed_status("quota")
                    limited += 1
                    wait = result.retry_after_s
                    if wait is None:
                        wait = _rate_limit_pause_s(None, "matches") or 5.0
                    # (Longer while the 429s keep coming — 1, 2, 4, 8, 10 s
                    # — whatever the hint says: a server that keeps asking
                    # for one second is not asked every second.)
                    wait = max(wait, min(10.0, 2.0 ** (limited - 1)))
                    await asyncio.sleep(min(max(wait, 1.0), 60.0))
                    next_at = time.monotonic()
                    continue
                if isinstance(result, int):
                    # This API does not list everybody's fills (not to this
                    # key, at least): poll wallet by wallet, ask again later.
                    feed_state["retry_at"] = time.time() + FEED_RETRY_S
                    _feed_status("refused", http=result)
                    primed, prev_sent, failures = False, None, 0
                    await asyncio.sleep(FEED_RETRY_S)
                    next_at = time.monotonic()
                    continue
                if result is None:
                    failures += 1
                    if failures >= 3:
                        _feed_status("error")
                    if failures >= 5:
                        # (Less often while it keeps failing.)
                        next_at = time.monotonic() + min(
                            30.0, feed_interval_s() * 2 ** (failures - 4)
                        )
                    continue
                failures = limited = 0
                page, cursor = result
                stamps = [ts for m in page if (ts := _executed_ts(m)) is not None]
                feed_state["count"] = len(page)
                feed_state["span_s"] = max(stamps) - min(stamps) if len(stamps) >= 2 else None
                fresh = [(m, match_key(m)) for m in page]
                fresh = [(m, k) for m, k in fresh if k not in feed_seen]
                all_new = bool(page) and len(fresh) == len(page)
                pages = 1
                # A page that is new from top to bottom may not reach back to
                # what the last one listed: go further back where the API
                # gives a cursor. (Whatever is still missing, the wallet's own
                # polls catch.)
                while primed and all_new and cursor and pages < FEED_MAX_PAGES:
                    feed_log.append((time.time(), "page"))
                    more = await fetch_fill_feed(session, after=cursor)
                    if not isinstance(more, tuple):
                        break
                    page, cursor = more
                    pages += 1
                    older = [(m, match_key(m)) for m in page]
                    older = [(m, k) for m, k in older if k not in feed_seen]
                    fresh.extend(older)
                    all_new = bool(page) and len(older) == len(page)
                asks: dict[str, set[str]] = {}
                for m, k in fresh:
                    if k in feed_seen:
                        continue                # (listed twice in one go)
                    feed_seen[k] = None
                    tx = m.get("transactionHash")
                    if not tx:
                        continue
                    if tx not in feed_tx:
                        feed_tx[tx] = (sent, prev_sent)
                    if primed:
                        for signer in _match_signers(m):
                            if signer in groups:
                                asks.setdefault(signer, set()).add(tx)
                for store in (feed_seen, feed_tx):
                    while len(store) > FEED_SEEN_MAX:
                        del store[next(iter(store))]
                for addr_key, txs in asks.items():
                    # (Not those its own poll has listed already.)
                    txs = {tx for tx in txs if tx not in _addr_txs.get(addr_key, ())}
                    if txs:
                        _feed_ask(addr_key, txs)
                primed = True
                prev_sent = sent
                feed_state["last_ok"] = time.time()
                _feed_status("on")

        async def _poll_address(
            addr_key: str,
            watchers: list[tuple[int, WatchedWallet]],
            idle_until: float,
            want: dict | None = None,
        ) -> None:
            """One poll of one address: fetch its fills (and its positions
            when due) once and fan the result out to every due (chat, wallet)
            watcher — a wallet watched by N chats costs one set of API calls,
            not N. ``idle_until`` (monotonic) is how long a poll with no fill
            to announce may wait for a slow positions refresh and still be
            done in time for the address's next turn. ``want``: the fill
            feed asked for this poll, for the fills of these transactions
            (``{"txs": set, "tries": int}``)."""
            now = time.time()
            # Polls come up once per turn of the poll clock, so a wallet
            # with an interval of its own is due on the turn nearest to it.
            # Without the slack, the time its last poll took would push every
            # one of them a whole turn further.
            slack = poll_state["interval"] / 2
            due: list[tuple[int, WatchedWallet]] = []
            for chat_id, w in watchers:
                # ``watchers`` is the supervisor's index, up to a moment old:
                # a /unwatch (or bulk delete) that landed since must not be
                # polled — or written back later.
                if watched.get(chat_id, {}).get(w.address) is not w:
                    continue
                # Per-wallet interval gating (0 = use global).
                if (
                    w.poll_interval_s
                    and (now - w.last_check) < w.poll_interval_s - slack
                ):
                    continue
                # Rate-limit cooldown gate: skip until the backoff window
                # (set on a 429) expires.
                if w.rate_limit_until and now < w.rate_limit_until:
                    continue
                due.append((chat_id, w))
            if not due:
                return
            address = due[0][1].address

            async with sem:
                # Positions are refreshed on their own (slower) cadence and
                # right after a new fill; fills are fetched on every poll. A
                # refresh that is due goes out alongside the fills request —
                # they're independent reads of the same wallet.
                cached_pos = _addr_positions.get(addr_key)
                refresh = _positions_inflight.get(addr_key)
                if (
                    refresh is None
                    and (
                        cached_pos is None
                        or POSITIONS_POLL_INTERVAL_S <= 0
                        or (now - cached_pos[0]) >= POSITIONS_POLL_INTERVAL_S
                        # Still owed since a fill (the refresh sent for it
                        # failed, or an older one was on its way).
                        or addr_key in _positions_stale
                        # With position cards on, a close waiting for its
                        # confirming response shouldn't sit out the cadence.
                        or (POSITION_CARDS and any(w.pending_closed for _, w in due))
                    )
                    # Not with the last of the endpoint's quota: that is
                    # for the refresh a new fill needs.
                    and _rate_limit_pause_s(now, "positions") <= 0
                    # These are paced; one that gets no slot now asks again
                    # on the next poll, ahead of those that had theirs.
                    and _positions_slot(
                        addr_key, positions_running[0], _next_poll_in(watchers)
                    )
                ):
                    refresh = _start_positions(addr_key, address)

                poll_sent = time.time()
                matches_raw = await fetch_order_matches(session, address, first=20)
            seen_at = time.time()
            matches_ok = isinstance(matches_raw, list)
            matches: list[dict] = matches_raw if matches_ok else []
            match_keys = [match_key(m) for m in matches]
            listed = {tx for m in matches if (tx := m.get("transactionHash"))}
            if want is not None:
                # Fills the feed listed that the wallet's own listing does
                # not show yet: ask again a moment later.
                missing = {tx for tx in want["txs"] if tx not in listed}
                if missing and want["tries"] < len(FEED_RECHECK_S):
                    _feed_recheck_later(
                        addr_key, missing, want["tries"] + 1, FEED_RECHECK_S[want["tries"]]
                    )
            addr_new = False
            trace: dict | None = None
            if matches_ok:
                prev_keys = _addr_match_keys.get(addr_key)
                addr_new = prev_keys is not None and any(
                    k not in prev_keys for k in match_keys
                )
                _addr_match_keys[addr_key] = set(match_keys)
                _addr_txs[addr_key] = listed
                prev_sent = _addr_poll_sent.get(addr_key)
                _addr_poll_sent[addr_key] = poll_sent
                sat_out_for = sat_out.pop(addr_key, None)
                if addr_new:
                    new_fills = [
                        (ts, m.get("transactionHash"))
                        for m, k in zip(matches, match_keys)
                        if k not in prev_keys and (ts := _executed_ts(m)) is not None
                    ]
                    if new_fills:
                        newest, newest_tx = max(new_fills, key=lambda f: f[0])
                        # Who listed it first: the feed (in a request sent
                        # before this one), or this poll.
                        via, prev, sent = "sweep", prev_sent, poll_sent
                        looks = feed_tx.get(newest_tx) if newest_tx else None
                        if looks is not None and looks[0] <= poll_sent:
                            via, (sent, prev) = "feed", looks
                        # Seen late — the poll before this one was much
                        # longer ago than the cadence says — and why.
                        late = None
                        if (
                            via == "sweep"
                            and prev_sent is not None
                            and poll_sent - prev_sent
                            > max(ALERT_TRACE_GAP_S, 2.5 * poll_state["interval"])
                        ):
                            if sat_out_for:
                                late = sat_out_for
                            elif any(w.rate_limit_until for _c, w in due):
                                late = "backoff"
                            elif min(
                                (w.poll_interval_s or 0) for _c, w in watchers
                            ) > poll_state["interval"]:
                                late = "own"
                            else:
                                late = "other"
                        trace = {
                            "exec": newest,
                            "prev": prev,
                            "sent": sent,
                            "via": via,
                            "seen": seen_at,
                            "queued": None,
                            "delivered": None,
                            "holdings": False,
                            "late": late,
                            "addr": addr_key,
                            "fills": len(new_fills),
                        }
                        alert_traces.append(trace)
            # Fills some due watcher has not announced yet — the ones that
            # are about to be rendered.
            fresh = [
                m
                for m, k in zip(matches, match_keys)
                if any(k not in w.order_match_snapshot for _, w in due)
            ]
            if addr_new:
                _positions_stale[addr_key] = now
            if (
                (addr_new or (fresh and cached_pos is None))
                and refresh is None
                # (With the endpoint hanging and that many requests stuck on
                # it, one more would not come back in time for the card
                # either: it goes out without its holdings line, and the
                # refresh follows on the scheduled path.)
                and positions_running[0] < POSITIONS_RUNNING_LIMIT
                # (Nor with the endpoint's quota all but used up: a 429 from
                # it would send the wallet into its backoff.)
                and _rate_limit_pause_s(now, "positions", 0.25) <= 0
            ):
                # A fill we haven't seen changes the holdings right now —
                # refresh positions immediately (never paced) so the card's
                # total and the 已平仓 / alert bookkeeping don't wait for the
                # cadence.
                refresh = _start_positions(addr_key, address, triggered=True)
            # Only a payload requested since the fill showed up can describe
            # the holdings after it.
            stale_since = _positions_stale.get(addr_key, 0.0)
            mono = time.monotonic()
            if fresh:
                # An alert in hand is never held hostage by a slow endpoint.
                # What its card would still like to have — the post-fill
                # positions, and for a market never seen before the payload
                # with its title and link — is fetched in parallel and gets
                # FILL_POSITIONS_WAIT_S, no more.
                wait_until = mono
                waits: list = []
                if (
                    refresh is not None
                    and refresh[0] >= stale_since
                    and not refresh[1].done()
                ):
                    waits.append(refresh[1])
                unseen = [
                    mid
                    for m in fresh
                    if (mid := _match_market_id(m)) and str(mid) not in market_cache
                ]
                warm_up = None
                if unseen:
                    warm_up = asyncio.ensure_future(
                        _fetch_markets(session, unseen, stale_ok=True)
                    )
                    waits.append(warm_up)
                if waits:
                    await asyncio.wait(waits, timeout=FILL_POSITIONS_WAIT_S)
                if warm_up is not None and not warm_up.done():
                    # Only this wait is given up; the market fetches
                    # themselves are shared and carry on.
                    warm_up.cancel()
            else:
                # With no fill waiting, the refresh and any market payload
                # not in the cache yet get the time this address would spend
                # idle anyway. What is slower than that is picked up by a
                # later poll, and the fills keep being checked on schedule
                # (``idle_until`` leaves this poll time to wrap up before the
                # address's next turn).
                wait_until = min(mono + FILL_POSITIONS_WAIT_S, idle_until)
                if refresh is not None and not refresh[1].done() and wait_until > mono:
                    await asyncio.wait([refresh[1]], timeout=wait_until - mono)

            # ---- the positions refresh, if one finished ------------------
            fetched = None
            refresh_done = False
            refresh_pending = False
            if refresh is not None:
                if refresh[1].done():
                    refresh_done = True
                    if _positions_inflight.get(addr_key) is refresh:
                        del _positions_inflight[addr_key]
                    if not refresh[1].cancelled():
                        fetched = refresh[1].result()
                else:
                    refresh_pending = True

            rl_results = [
                r for r in (fetched, matches_raw) if isinstance(r, RateLimited)
            ]
            rl_hit = bool(rl_results)
            rl_retry_after = max(
                ((r.retry_after_s or 0) for r in rl_results),
                default=0.0,
            )
            if rl_hit and refresh_pending:
                # The wallet backs off now and is not polled until that is
                # over. The refresh still on its way would only be looked at
                # then — and should it come back with a 429 of its own, that
                # stale answer would count as a new one and send the wallet
                # straight into a second, longer backoff.
                if _positions_inflight.get(addr_key) is refresh:
                    del _positions_inflight[addr_key]
                refresh[1].cancel()

            # Anything but a list (None / RateLimited) is a failed fetch for
            # the diff + error accounting downstream.
            if isinstance(fetched, list):
                positions = fetched
                positions_by_key = {pos_key(p): p for p in positions}
                pos_market_ids = frozenset(
                    p.get("marketId") for p in positions if p.get("marketId")
                )
                positions_stamp = refresh[0]
                positions_ok = True
                _addr_positions[addr_key] = (
                    positions_stamp, positions, positions_by_key, pos_market_ids
                )
                if positions_stamp >= stale_since:
                    _positions_stale.pop(addr_key, None)
                # Let a resolution seen in the positions payload expire
                # the cached market early (see _invalidate_resolved_markets).
                _invalidate_resolved_markets(positions)
            elif refresh_done:
                positions, positions_by_key = [], {}
                pos_market_ids = frozenset()
                positions_stamp = 0.0
                positions_ok = False
            else:
                # No refresh this poll, or one still on its way: work from
                # the last good payload so the diff / alert logic sees a
                # stable list.
                cached_pos = _addr_positions.get(addr_key)
                if cached_pos is not None:
                    (
                        positions_stamp, positions, positions_by_key, pos_market_ids
                    ) = cached_pos
                    positions_ok = True
                else:
                    positions, positions_by_key = [], {}
                    pos_market_ids = frozenset()
                    positions_stamp = 0.0
                    positions_ok = False
            fetch_failed = not matches_ok or (refresh_done and not positions_ok)
            clean = not fetch_failed and not refresh_pending
            # A fill card quotes the holding only from a payload requested
            # since the fill showed up: an older one may predate it.
            card_positions = positions_by_key if positions_stamp >= stale_since else {}
            if trace is not None:
                trace["holdings"] = positions_stamp >= stale_since

            # Annotate positions/matches with their market payloads exactly
            # once — the dicts are shared by every watcher. Cached markets
            # cost a dict lookup, an expired one is used as is while it
            # refreshes in the background, and one never seen before is
            # waited for briefly (it carries the title and link of the card).
            market_ids = [
                *pos_market_ids,
                *(mid for m in matches if (mid := _match_market_id(m))),
            ]
            markets = await _fetch_markets(
                session,
                market_ids,
                stale_ok=True,
                timeout=max(0.0, wait_until - time.monotonic()),
            )
            for p in positions:
                p["_market"] = markets.get(p.get("marketId"), {})
            # Only matches some watcher hasn't seen yet get rendered, so
            # only those need the merged market dict.
            for m in fresh:
                mid = _match_market_id(m)
                payload = markets.get(mid)
                if not payload:
                    # Its market payload is late: the copy nested in the
                    # wallet's position has the title and slug as well.
                    payload = next(
                        (
                            p["market"]
                            for p in positions
                            if p.get("marketId") == mid
                            and isinstance(p.get("market"), dict)
                        ),
                        None,
                    )
                _backfill_match_market(m, payload)
            settled = {
                mid: mk for mid, mk in markets.items() if _market_settled(mk)
            }

            notified: list[tuple[int, WatchedWallet]] = []
            for chat_id, w in due:
                # The fetches above yield to the handlers: skip a wallet that
                # was removed, or whose chat was paused, meanwhile.
                if (
                    watched.get(chat_id, {}).get(w.address) is not w
                    or chat_id in paused_chats
                ):
                    continue
                try:
                    if _process_watcher(
                        chat_id,
                        w,
                        rl_hit=rl_hit,
                        rl_retry_after=rl_retry_after,
                        fetch_failed=fetch_failed,
                        clean=clean,
                        positions_ok=positions_ok,
                        matches_ok=matches_ok,
                        positions=positions,
                        positions_stamp=positions_stamp,
                        positions_by_key=positions_by_key,
                        card_positions=card_positions,
                        matches=matches,
                        match_keys=match_keys,
                        markets=markets,
                        settled=settled,
                        trace=trace,
                    ):
                        notified.append((chat_id, w))
                except Exception as e:
                    logger.exception(
                        f"Poll error {w.address} (chat {chat_id}): {e}"
                    )
            # Every chat has been told; now the (slower) bookkeeping.
            for chat_id, w in notified:
                try:
                    await _persist_watcher(chat_id, w)
                except Exception as e:
                    logger.exception(
                        f"Poll error {w.address} (chat {chat_id}): {e}"
                    )

        async def _address_loop(addr_key: str) -> None:
            """Poll one address, once per turn of the poll clock, until
            nobody watches it.

            The address has a fixed place on the clock — ``phase``, a
            fraction of a turn derived from the address — and polls each
            time the clock passes it. Whatever happened before (a start-up
            batch, a pause, an API stall that releases every request at
            once), the fleet falls back into the same evenly spread stream
            of requests instead of staying bunched up and hitting the API in
            bursts.
            """
            phase = zlib.crc32(addr_key.encode()) / 2**32
            last_turn = float("-inf")
            # Set by the fill feed for a poll out of turn (see _feed_ask).
            poke = feed_pokes.setdefault(addr_key, asyncio.Event())
            while True:
                # Pre-emptive throttle: if the API says the quota of its
                # current window is nearly spent, sit the window out instead
                # of burning the last requests and tripping the 429 backoff
                # of every wallet at once. (The cadence is fitted to the
                # quota — see fills_budget — so this is for the case that
                # something else used it up.)
                pause_s = fills_quota_pause_s()
                if pause_s > 0:
                    mono = time.monotonic()
                    if mono >= rl_pause_logged_until[0]:
                        rl_pause_logged_until[0] = mono + pause_s
                        quota_pauses.append((time.time(), pause_s))
                        quota = api_quota.get("matches") or rate_limit_state
                        logger.info(
                            "Rate-limit budget low (%s/%s remaining); pausing "
                            "polling %.1fs",
                            quota.get("remaining"),
                            quota.get("limit"),
                            pause_s,
                        )
                    sat_out[addr_key] = "quota"
                    await asyncio.sleep(pause_s)
                # The next time the clock passes this address — never the
                # turn just used. A poll that took longer than a turn waits
                # for its place like everyone else. The fill feed can ask
                # for one before then.
                earliest = max(clock.turns(time.monotonic()), last_turn + 0.5)
                turn = math.floor(earliest - phase) + 1 + phase
                while (delay := clock.when(turn) - time.monotonic()) > 0 and not poke.is_set():
                    # Woken early when the cadence changes (the turn stays,
                    # the time it comes up has moved) or the feed asks.
                    if FEED_INTERVAL_S > 0:
                        await _wait_either(clock.changed, poke, delay)
                    else:
                        try:
                            await asyncio.wait_for(clock.changed.wait(), delay)
                        except asyncio.TimeoutError:
                            pass
                if _probe["hold_until"] > time.monotonic():
                    # A /speedtest quota test is under way: sit it out and
                    # take the next turn after it. (Short naps: the test
                    # ends earlier than the hold it sets while it runs.)
                    sat_out.setdefault(addr_key, "test")
                    while (hold_s := _probe["hold_until"] - time.monotonic()) > 0:
                        await asyncio.sleep(min(hold_s, 0.25))
                    continue
                if fills_quota_pause_s() > 0:
                    # The quota ran low while this address waited for its
                    # turn: sit the window out first (above). A poll the feed
                    # asked for stays asked for.
                    continue
                want = None
                if poke.is_set():
                    poke.clear()
                    want = feed_wants.pop(addr_key, None)
                    if want is not None and all(
                        tx in _addr_txs.get(addr_key, ()) for tx in want["txs"]
                    ):
                        want = None     # (listed by the poll that just ended)
                    if want is None and clock.when(turn) > time.monotonic():
                        continue        # nothing to ask for before the turn
                if want is not None:
                    wait_s = _trigger_wait()
                    if wait_s > 0:
                        await asyncio.sleep(wait_s)
                        if fills_quota_pause_s() > 0:
                            # (The same, for the time it waited for its slot.)
                            _feed_ask(addr_key, want["txs"], want["tries"])
                            continue
                    feed_log.append((time.time(), "recheck" if want["tries"] else "trigger"))
                    # Polled out of turn: the next turn on the clock comes no
                    # sooner than half a turn from now.
                    last_turn = max(last_turn, clock.turns(time.monotonic()))
                    after = math.floor(last_turn + 0.5 - phase) + 1 + phase
                else:
                    last_turn = turn
                    after = turn + 1
                watchers = groups.get(addr_key)
                if not watchers:
                    # Unwatched (or only by paused chats). The supervisor
                    # starts a new loop if that changes.
                    return
                try:
                    await _poll_address(
                        addr_key,
                        watchers,
                        clock.when(after) - min(POLL_WRAP_UP_S, clock.interval / 4),
                        want,
                    )
                except Exception as e:
                    logger.exception(f"Poll error {addr_key}: {e}")

        fast_on_hold = False
        try:
            while True:
                try:
                    # Who watches what. A wallet watched by N chats is one
                    # address, fetched once per poll.
                    index: dict[str, list[tuple[int, WatchedWallet]]] = {}
                    for chat_id, wallets in list(watched.items()):
                        if chat_id in paused_chats:
                            # Telegram won't deliver to this chat (see
                            # _pause_chat); don't spend API quota on it.
                            continue
                        for addr, w in list(wallets.items()):
                            index.setdefault(addr.lower(), []).append((chat_id, w))
                    groups = index

                    # The fills budget: the configured one, or what the
                    # API's quota leaves room for. (Left alone while it moves
                    # by a hair, so that the clock keeps an even pace.)
                    budget = fills_budget()
                    if (
                        budget < POLL_BUDGET_RPS
                        and abs(budget - poll_budget_now[0]) <= 0.02 * poll_budget_now[0]
                    ):
                        budget = poll_budget_now[0]
                    poll_budget_now[0] = budget
                    fitted = budget < POLL_BUDGET_RPS
                    if (
                        fitted != quota_fitted[0]
                        or (fitted and abs(budget - quota_fitted[1]) > 0.2 * quota_fitted[1])
                    ) and not quota_window_ending("matches"):
                        # (Logged when it starts, ends, or moves a lot — not
                        # for the last moments of a window, which a cadence
                        # fitted to the quota ends with its reserve.)
                        quota = api_quota.get("matches") or {}
                        if fitted:
                            logger.info(
                                "API quota for fills: %s requests per %s — "
                                "polling with %.1f req/s instead of the "
                                "configured %g",
                                quota.get("limit"),
                                f"{quota['window_s']:.0f}s"
                                if quota.get("window_s")
                                else "window",
                                budget,
                                POLL_BUDGET_RPS,
                            )
                        elif quota_fitted[0]:
                            logger.info(
                                "API quota for fills no longer limits polling "
                                "(%g req/s)",
                                budget,
                            )
                        quota_fitted[:] = [fitted, budget]

                    # Held far below its usual rate: the current window has
                    # (nearly) nothing left to spare.
                    cap = quota_sustained("matches")
                    usual = POLL_BUDGET_RPS if cap is None else min(
                        POLL_BUDGET_RPS, max(cap, QUOTA_MIN_RPS)
                    )
                    if budget < 0.5 * usual and not quota_window_ending("matches"):
                        poll_stalls.append((time.time(), POLL_SUPERVISE_S))
                        quota = api_quota.get("matches")
                        if quota is not None and stall_logged[0] != quota["mark"][0]:
                            # (Once a window: who spent it.)
                            stall_logged[0] = quota["mark"][0]
                            since, left_then, count_then = quota["mark"]
                            ours = quota["count"] - count_then
                            reset_at = quota["reset_at"]
                            logger.info(
                                "Fills quota window spent early: %s of %s left %s; "
                                "since it was seen to open %.0fs ago, %d requests "
                                "were ours and %d somebody else's. Polling "
                                "wallet by wallet at %.2f req/s until it resets%s",
                                quota["remaining"],
                                quota["limit"],
                                f"with {reset_at - time.time():.0f}s to go"
                                if reset_at
                                else "(end of the window unknown)",
                                quota["seen_at"] - since,
                                ours,
                                max(0, left_then - quota["remaining"] - ours),
                                max(QUOTA_MIN_RPS, budget - feed_share_rps()),
                                "; the fill feed carries on"
                                if feed_state["status"] in ("on", "quota")
                                else "",
                            )

                    # What the wallet-by-wallet polling gets of it: the fill
                    # feed's share comes first.
                    sweep = max(QUOTA_MIN_RPS, budget - feed_share_rps())
                    interval = poll_interval_for(len(index), budget=sweep)
                    clock.set_interval(interval)
                    poll_state["interval"] = interval
                    poll_state["addresses"] = len(index)
                    hold_s = poll_fast_hold_s()
                    on_hold = hold_s > 0 and interval > poll_interval_for(
                        len(index), now=float("inf"), budget=sweep
                    )
                    if on_hold != fast_on_hold:
                        fast_on_hold = on_hold
                        if on_hold:
                            logger.info(
                                "API answered 429: polling every %gs for the "
                                "next %ds before speeding up again",
                                interval,
                                int(hold_s),
                            )
                        else:
                            logger.info(
                                "Polling every %gs again (%d wallets)",
                                interval,
                                len(index),
                            )

                    # Housekeeping: refresh which markets carry price alerts
                    # (short market-cache TTL) and drop per-address state of
                    # wallets nobody watches anymore.
                    _refresh_alert_market_ids()
                    for stale_addr in [a for a in _addr_positions if a not in index]:
                        _addr_positions.pop(stale_addr, None)
                    for stale_addr in [a for a in _addr_match_keys if a not in index]:
                        _addr_match_keys.pop(stale_addr, None)
                    for stale_addr in [a for a in _positions_inflight if a not in index]:
                        _positions_inflight.pop(stale_addr)[1].cancel()
                    for stale_addr in [a for a in _positions_stale if a not in index]:
                        _positions_stale.pop(stale_addr, None)
                    for stale_addr in [a for a in _addr_poll_sent if a not in index]:
                        _addr_poll_sent.pop(stale_addr, None)
                    for stale_addr in [a for a in _positions_waiting if a not in index]:
                        _positions_leave(stale_addr)
                    for stale_addr in [a for a in sat_out if a not in index]:
                        sat_out.pop(stale_addr, None)
                    for stale_addr in [a for a in _addr_txs if a not in index]:
                        _addr_txs.pop(stale_addr, None)
                    for stale_addr in [a for a in feed_wants if a not in index]:
                        feed_wants.pop(stale_addr, None)

                    for addr_key, task in list(loops.items()):
                        if task.done():
                            del loops[addr_key]
                            if not task.cancelled() and task.exception() is not None:
                                logger.error(
                                    "Poll loop of %s died: %r", addr_key, task.exception()
                                )
                    # (An address's loop holds on to its event while it runs.)
                    for stale_addr in [
                        a for a in feed_pokes if a not in index and a not in loops
                    ]:
                        feed_pokes.pop(stale_addr, None)
                    for addr_key in index:
                        if addr_key not in loops:
                            loops[addr_key] = asyncio.create_task(
                                _address_loop(addr_key), name=f"poll:{addr_key}"
                            )
                    task = feed_task[0]
                    if FEED_INTERVAL_S > 0 and (task is None or task.done()):
                        if task is not None and not task.cancelled() and task.exception():
                            logger.error("Fill feed died: %r", task.exception())
                        feed_task[0] = asyncio.create_task(_feed_loop(), name="feed")
                except Exception as e:
                    # Never let a supervisor hiccup stop the polling.
                    logger.exception(f"poll_loop supervisor error: {e}")
                await asyncio.sleep(POLL_SUPERVISE_S)
        finally:
            children = [
                *loops.values(),
                *(task for _started, task in _positions_inflight.values()),
                *feed_jobs,
                *([feed_task[0]] if feed_task[0] is not None else []),
            ]
            for task in children:
                task.cancel()
            if children:
                await asyncio.gather(*children, return_exceptions=True)
            _positions_inflight.clear()
            _positions_stale.clear()
            _positions_waiting.clear()
            _positions_expected.clear()
            feed_state["status"] = "off"


# ==================== Web dashboard ====================
#
# A status page for the admin, served by the bot itself: what /apistatus and
# /speedtest report, live, and the last 24 hours as charts. Only the admin
# gets in. The page and its data need a session cookie, and the one way to
# get one is a sign-in link the bot sends to the admin chat (/dashboard). A
# link works once, within DASHBOARD_LINK_TTL_S; the cookie it sets lasts
# DASHBOARD_SESSION_DAYS and is signed with a secret kept in SQLite, so a
# restart keeps the admin signed in. "/dashboard logout" signs every browser
# out. The dashboard only reads the bot's state: it sends nothing to the
# Predict API.
#
#   DASHBOARD_PORT   port to listen on; 0 turns the dashboard off. Default:
#                    PORT (Railway sets it), else 8080 when the public
#                    address is known, else off.
#   DASHBOARD_URL    the address browsers open it at, such as
#                    https://bot.example.com. Default: the service's
#                    Railway domain (RAILWAY_PUBLIC_DOMAIN, set once a domain
#                    is generated under Settings → Networking).
#   DASHBOARD_HOST   interface to listen on (default 0.0.0.0).


def _dashboard_url_env() -> str | None:
    url = os.environ.get("DASHBOARD_URL", "").strip()
    if not url:
        url = os.environ.get("RAILWAY_PUBLIC_DOMAIN", "").strip()
    if not url:
        return None
    if "://" not in url:
        url = "https://" + url
    return url.rstrip("/")


def _dashboard_port_env() -> int | None:
    for name in ("DASHBOARD_PORT", "PORT"):
        raw = os.environ.get(name, "").strip()
        if not raw:
            continue
        port = int(raw) if raw.isascii() and raw.isdigit() else -1
        if 0 < port < 65536:
            return port
        if name == "DASHBOARD_PORT":
            return None     # 0 (or no port at all): off
    return 8080 if _dashboard_url_env() else None


DASHBOARD_URL = _dashboard_url_env()
DASHBOARD_PORT = _dashboard_port_env()
DASHBOARD_HOST = os.environ.get("DASHBOARD_HOST", "").strip() or "0.0.0.0"
# How long a sign-in link from /dashboard works (it works once).
DASHBOARD_LINK_TTL_S = 600.0
# How long a browser stays signed in.
DASHBOARD_SESSION_S = max(1.0 / 24, _env_float("DASHBOARD_SESSION_DAYS", 30.0)) * 86400.0
DASHBOARD_COOKIE = "pmb_dash"
# The page: one self-contained file (nothing is loaded from anywhere else).
DASHBOARD_PAGE_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "web", "dashboard.html"
)
# The history behind the charts: one sample every DASH_SAMPLE_S, for the
# last DASH_HISTORY_S. In memory only — a restart starts it afresh.
DASH_SAMPLE_S = 10.0
DASH_HISTORY_S = 24 * 3600.0
# At most this many points per chart line, however long the range.
DASH_POINTS = 360
# Alerts and log lines the page gets at most.
DASH_ALERTS_MAX = 400
DASH_EVENTS_MAX = 200
# (epoch seconds, requests to matches / feed / positions / markets so far,
# 429s so far, the fills quota's remaining / limit / sustained req/s, the
# fill poll interval, wallets).
dash_history: deque = deque(maxlen=int(DASH_HISTORY_S / DASH_SAMPLE_S) + 2)
# The bot's own log lines, INFO and up: (epoch seconds, level, text).
dash_events: deque = deque(maxlen=500)
_dash: dict = {
    "runner": None,     # the aiohttp AppRunner while the server runs
    "error": None,      # why it could not start, if so
    "secret": b"",      # key of the session cookies (bot_settings)
    "gen": 1,           # sessions of an earlier generation are void
    "page": None,       # the page template, once read
}
# Sign-in links not used yet: sha256 of the token -> when it expires.
_dash_links: dict[str, float] = {}
# Where the database lives (on_startup fills it in; the page warns when it
# is not on a persistent volume).
_dash_db: dict = {"on_volume": None, "volume": False}


class _DashboardLog(logging.Handler):
    """Keeps the bot's recent log lines for the dashboard, with the bot token
    and the API key blanked out."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            text = record.getMessage()
            exc = record.exc_info[1] if record.exc_info else None
            if exc is not None:
                text += f" — {type(exc).__name__}: {exc}"
            for secret in (TELEGRAM_BOT_TOKEN, PREDICT_API_KEY):
                if secret and len(secret) >= 6:
                    text = text.replace(secret, "•••")
            dash_events.append((time.time(), record.levelname, text[:1000]))
        except Exception:
            self.handleError(record)


logger.addHandler(_DashboardLog(logging.INFO))


def _dashboard_load_secret() -> None:
    stored = db_load_settings()
    try:
        key = bytes.fromhex(stored.get("dashboard_secret", ""))
    except ValueError:
        key = b""
    if len(key) < 32:
        key = secrets.token_bytes(32)
        db_save_settings({"dashboard_secret": key.hex()})
    gen = stored.get("dashboard_gen", "")
    _dash["secret"] = key
    _dash["gen"] = int(gen) if gen.isascii() and gen.isdigit() else 1


def dashboard_revoke() -> None:
    """Sign every browser out, and void the links not used yet."""
    _dash["gen"] += 1
    _dash_links.clear()
    db_save_settings({"dashboard_gen": str(_dash["gen"])})


def _dash_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def dashboard_new_link(now: float | None = None) -> str:
    """A new one-time sign-in token (see DASHBOARD_LINK_TTL_S)."""
    now = time.time() if now is None else now
    for key, until in list(_dash_links.items()):
        if until <= now:
            del _dash_links[key]
    while len(_dash_links) >= 20:
        del _dash_links[next(iter(_dash_links))]
    token = secrets.token_urlsafe(32)
    _dash_links[_dash_hash(token)] = now + DASHBOARD_LINK_TTL_S
    return token


def _dash_take_link(token: str, now: float) -> bool:
    """Use up a sign-in token: True if it was valid."""
    if not token or len(token) > 128:
        return False
    until = _dash_links.pop(_dash_hash(token), None)
    return until is not None and until > now


def _dash_sign(payload: str) -> str:
    return hmac.new(_dash["secret"], payload.encode(), hashlib.sha256).hexdigest()


def _dash_new_session(now: float) -> str:
    payload = f"{_dash['gen']}.{int(now + DASHBOARD_SESSION_S)}.{secrets.token_hex(8)}"
    return f"{payload}.{_dash_sign(payload)}"


def _dash_session_ok(value: str | None, now: float) -> bool:
    """Whether a session cookie is ours, current and not signed out."""
    if not value or not _dash["secret"] or len(value) > 256:
        return False
    payload, _, sig = value.rpartition(".")
    if not hmac.compare_digest(sig.encode(), _dash_sign(payload).encode()):
        return False
    gen, expires, _sid = payload.split(".")
    return int(gen) == _dash["gen"] and int(expires) > now


# --- the state the page shows ---------------------------------------------


def _n(value, digits: int = 3):
    """A number for the page: rounded; None when missing or not finite."""
    if value is None:
        return None
    value = float(value)
    return round(value, digits) if math.isfinite(value) else None


def _short_addr(addr: str) -> str:
    return f"{addr[:6]}…{addr[-4:]}" if len(addr) > 12 else addr


def dashboard_sample(now: float | None = None) -> None:
    """Add one point to the charts' history."""
    now = time.time() if now is None else now
    q = api_quota.get("matches")
    fresh = q is not None and now - q["seen_at"] <= QUOTA_STALE_S
    dash_history.append(
        (
            now,
            api_totals["matches"],
            api_totals["feed"],
            api_totals["positions"],
            api_totals["markets"],
            api_totals["429"],
            q["remaining"] if fresh else None,
            q["limit"] if fresh else None,
            quota_sustained("matches", now),
            poll_state["interval"] if poll_state["addresses"] else None,
            poll_state["addresses"],
        )
    )


async def dashboard_sample_loop() -> None:
    while True:
        await asyncio.sleep(DASH_SAMPLE_S)
        try:
            dashboard_sample()
        except Exception as e:
            logger.warning("Dashboard: sampling failed: %r", e)


def dashboard_history(range_s: float, now: float) -> dict:
    """The history over the last ``range_s`` seconds, in at most DASH_POINTS
    buckets: requests per second by kind and the number of 429s (from the
    counters' growth over the bucket); from the fills quota's windows that
    overlap the bucket, the requests per second somebody else took from it
    and the least it had left (from the samples when no window is known);
    its limit and what it allows in the long run, the longest poll interval
    and the wallets."""
    start = now - range_s
    q = api_quota.get("matches")
    # (A point spans a quota window at least: what somebody else took is
    # known per window, and the quota is a limit per window.)
    window = float(q["window_s"]) if q is not None and q.get("window_s") else 0.0
    step = max(DASH_SAMPLE_S, range_s / DASH_POINTS, window)
    # The fills quota's windows, the current one so far included; each one
    # counts until the next one opens.
    wins = list(quota_history)
    if q is not None:
        since, left_then, count_then = q["mark"]
        seen = q["seen_at"] - since
        if seen >= 5.0 and (not wins or since > wins[-1][0]):
            ours = q["count"] - count_then
            others = max(0.0, left_then - q["remaining"] - ours)
            span = max(seen, 0.9 * q["window_s"]) if q["window_s"] else seen
            wins.append((since, span, ours, others, q["remaining"]))
    ends = [w[0] for w in wins[1:]] + ([wins[-1][0] + wins[-1][1]] if wins else [])
    wi = 0
    keys = ("matches", "feed", "positions", "markets", "n429")
    out: dict = {
        "step": step,
        "t": [],
        **{k: [] for k in keys},
        "others": [],
        "remaining": [],
        "limit": [],
        "sustained": [],
        "interval": [],
        "wallets": [],
    }
    base = None          # the last sample before the current bucket
    bucket: list = []

    def flush(index: int) -> None:
        nonlocal wi
        last = bucket[-1]
        first = base if base is not None else (bucket[0] if len(bucket) > 1 else None)
        out["t"].append(_n(last[0], 1))
        span = last[0] - first[0] if first is not None else 0.0
        for i, key in enumerate(keys, start=1):
            if span <= 0:
                out[key].append(None)
            elif key == "n429":
                out[key].append(last[i] - first[i])
            else:
                out[key].append(_n((last[i] - first[i]) / span, 2))
        lo, hi = start + index * step, start + (index + 1) * step
        while wi < len(wins) and ends[wi] <= lo:
            wi += 1
        # Somebody else's requests per second: the windows' rates, weighted
        # by how much of the point each one covers.
        weighted = covered = 0.0
        left = []
        j = wi
        while j < len(wins) and wins[j][0] < hi:
            since, span, _ours, others, low = wins[j]
            overlap = min(hi, ends[j]) - max(lo, since)
            if overlap > 0:
                weighted += others / span * overlap
                covered += overlap
                left.append(low)
            j += 1
        out["others"].append(_n(weighted / covered, 2) if covered > 0 else None)
        if not left:
            left = [row[6] for row in bucket if row[6] is not None]
        out["remaining"].append(min(left) if left else None)
        out["limit"].append(last[7])
        out["sustained"].append(_n(last[8], 2))
        waits = [row[9] for row in bucket if row[9] is not None]
        out["interval"].append(_n(max(waits), 2) if waits else None)
        out["wallets"].append(last[10])

    index = None
    for row in dash_history:
        if row[0] < start:
            base = row
            continue
        i = int((row[0] - start) // step)
        if index is not None and i != index:
            flush(index)
            base = bucket[-1]
            bucket = []
        index = i
        bucket.append(row)
    if bucket:
        flush(index)
    return out


def _dash_pcts(values: list[float]) -> dict | None:
    if not values:
        return None
    return {
        "p50": _n(_percentile(values, 0.5)),
        "p90": _n(_percentile(values, 0.9)),
        "n": len(values),
    }


def dashboard_state(range_s: float, now: float | None = None) -> dict:
    """Everything the page shows, as JSON-ready data. ``range_s``: how far
    back the charts, the alerts and the log go."""
    now = time.time() if now is None else now
    since = now - range_s
    n_addr = poll_state["addresses"]

    # --- the fill poll cadence, worked out as /speedtest does --------------
    share = feed_share_rps(now)
    cap = quota_sustained("matches", now)
    usual = POLL_BUDGET_RPS if cap is None else min(POLL_BUDGET_RPS, max(cap, QUOTA_MIN_RPS))
    sweep_usual = max(QUOTA_MIN_RPS, usual - share)
    plan = poll_interval_for(n_addr, now, budget=sweep_usual) if n_addr else None
    current = poll_interval_for(n_addr, now) if n_addr else None
    hold_s = poll_fast_hold_s(now)
    if hold_s > 0:
        limited_by = "hold"
    elif n_addr and n_addr / sweep_usual > POLL_INTERVAL_MIN:
        limited_by = "quota" if cap is not None and cap < POLL_BUDGET_RPS else "budget"
    else:
        limited_by = "floor"
    stalled = bool(
        n_addr
        and current > 1.5 * plan + 0.5
        and not quota_window_ending("matches", now)
    )
    pauses = [seconds for at, seconds in quota_pauses if now - at <= 1800.0]
    stalled_s = sum(seconds for at, seconds in poll_stalls if now - at <= 1800.0)

    # --- the fill feed -------------------------------------------------------
    kinds: dict[str, int] = {}
    for at, kind in reversed(feed_log):
        if now - at > 1800.0:
            break
        kinds[kind] = kinds.get(kind, 0) + 1
    fs = feed_state

    # --- quotas ------------------------------------------------------------
    quotas: dict = {}
    for endpoint in ("matches", "positions", "markets"):
        q = api_quota.get(endpoint)
        if q is None:
            continue
        reset_at = q["reset_at"]
        quotas[endpoint] = {
            "limit": q["limit"],
            "remaining": q["remaining"],
            "window_s": _n(q["window_s"], 1),
            "reset_in": (
                _n(reset_at - now, 1)
                if reset_at and q["confirmed"] and reset_at > now
                else None
            ),
            "age_s": _n(now - q["seen_at"], 1),
            "other_rps": _n(q["other_rps"], 2),
            "others_now": _n(quota_others_now(endpoint), 2),
            "sustained": _n(quota_sustained(endpoint, now), 2),
            "allows": _n(quota_allows(endpoint, now), 2),
            "reserve": _n(q["limit"] * RL_MIN_REMAINING_PCT / 100.0, 1),
            "distrust": q["distrust_until"] > now,
        }
    headers = None
    st = rate_limit_state
    if not quotas and st.get("limit") and st.get("remaining") is not None:
        headers = {
            "limit": st["limit"],
            "remaining": st["remaining"],
            "age_s": _n(now - float(st.get("seen_at") or 0.0), 1),
        }

    # --- round trips ---------------------------------------------------------
    rtt: dict = {}
    for endpoint in ("matches", "feed", "positions", "markets"):
        samples = _latency_window(endpoint, SPEEDTEST_RTT_WINDOW_S, now)
        if samples:
            rtt[endpoint] = {
                "p50": _n(_percentile(samples, 0.5), 1),
                "p95": _n(_percentile(samples, 0.95), 1),
                "n": len(samples),
            }
    tg = [ms for at, ms in telegram_latency if now - at <= 3600.0]
    if tg:
        rtt["telegram"] = {
            "p50": _n(_percentile(tg, 0.5), 1),
            "p95": _n(_percentile(tg, 0.95), 1),
            "n": len(tg),
        }

    # --- alerts --------------------------------------------------------------
    notes = {
        a: w.note for a, w in (watched.get(ADMIN_CHAT_ID) or {}).items() if w.note
    }
    stats24 = alert_trace_stats(now)
    items: list[dict] = []
    for tr in reversed(alert_traces):
        if tr["seen"] < since or tr["seen"] > now:
            continue
        if tr["seen"] - tr["exec"] > ALERT_TRACE_STALE_S:
            continue
        addr_key = tr.get("addr") or ""
        item = {
            "exec": _n(tr["exec"]),
            "seen": _n(tr["seen"]),
            "queued": _n(tr["queued"]),
            "delivered": _n(tr["delivered"]),
            "via": tr.get("via") or "sweep",
            "late": tr.get("late"),
            "holdings": bool(tr["holdings"]),
            "fills": tr.get("fills"),
            "wallet": _short_addr(addr_key) if addr_key else None,
            "note": notes.get(addr_key),
            "chats": sum(1 for wallets in watched.values() if addr_key in wallets),
        }
        item.update({k: _n(v) for k, v in _trace_stages(tr).items()})
        items.append(item)
        if len(items) >= DASH_ALERTS_MAX:
            break
    stage_keys = ("chain_api", "api_seen", "chain_seen", "seen_queued", "queued_sent", "total")
    via: dict[str, int] = {}
    late: dict[str, int] = {}
    for item in items:
        via[item["via"]] = via.get(item["via"], 0) + 1
        if item["late"]:
            late[item["late"]] = late.get(item["late"], 0) + 1

    # --- wallets held back after a 429 ---------------------------------------
    throttled: dict[str, dict] = {}
    for wallets in watched.values():
        for addr_key, w in wallets.items():
            if w.rate_limit_until and w.rate_limit_until > now:
                row = throttled.setdefault(
                    addr_key,
                    {"wallet": _short_addr(addr_key), "retry_in": 0.0, "level": 0, "chats": 0},
                )
                row["retry_in"] = max(row["retry_in"], _n(w.rate_limit_until - now, 1))
                row["level"] = max(row["level"], w.rate_limit_level)
                row["chats"] += 1
    throttled_rows = sorted(throttled.values(), key=lambda r: -r["retry_in"])

    return {
        "v": 1,
        "now": _n(now),
        "range": range_s,
        "started": _n(BOT_STARTED_AT),
        "lang": get_lang(ADMIN_CHAT_ID) if ADMIN_CHAT_ID is not None else "en",
        "version": (os.environ.get("RAILWAY_GIT_COMMIT_SHA", "").strip()[:7] or None),
        "history_from": _n(dash_history[0][0]) if dash_history else None,
        "sample_s": DASH_SAMPLE_S,
        "db": dict(_dash_db),
        "wallets": {
            "addresses": n_addr,
            "chats": sum(1 for wallets in watched.values() if wallets),
            "paused_chats": len(paused_chats),
            "paused_wallets": sum(len(watched.get(cid) or ()) for cid in paused_chats),
        },
        "settings": {
            "floor": POLL_INTERVAL_MIN,
            "budget": POLL_BUDGET_RPS,
            "cautious": POLL_INTERVAL,
            "tuned": not poll_tuning_is_default(),
            "env_floor": _POLL_TUNING_ENV[0],
            "env_budget": _POLL_TUNING_ENV[1],
            "feed": FEED_INTERVAL_S,
            "reserve_pct": RL_MIN_REMAINING_PCT,
            "positions_every": POSITIONS_POLL_INTERVAL_S,
            "positions_budget": POSITIONS_BUDGET_RPS,
        },
        "cadence": {
            "interval": _n(current, 2),
            "plan": _n(plan, 2),
            "limited_by": limited_by,
            "stalled": stalled,
            "hold_s": _n(hold_s, 1),
            "budget": _n(usual, 2),
            "budget_now": _n(fills_budget(now), 2),
            "sweep": _n(sweep_usual, 2),
            "stalled_s": _n(stalled_s, 1),
            "pauses": len(pauses),
            "paused_s": _n(sum(pauses), 1),
            "window_ending": quota_window_ending("matches", now),
        },
        "rates": {endpoint: _n(api_request_rate(now, endpoint), 2) for endpoint in api_stats},
        "n429": sum(api_counts(endpoint, 1800.0, now).get("429", 0) for endpoint in api_stats),
        "feed": {
            "enabled": FEED_INTERVAL_S > 0,
            "status": fs["status"],
            "interval": _n(feed_interval_s(now), 2),
            "count": fs["count"],
            "span_s": _n(fs["span_s"], 1),
            "last_ok_ago": _n(now - fs["last_ok"], 1) if fs["last_ok"] else None,
            "http": fs["http"],
            "retry_in": (
                _n(max(0.0, fs["retry_at"] - now), 1) if fs["status"] == "refused" else None
            ),
            "share": _n(share, 2),
            "triggers": kinds.get("trigger", 0),
            "rechecks": kinds.get("recheck", 0),
        },
        "quota": quotas,
        "headers": headers,
        "rtt": rtt,
        "outbox": {
            "queued": sum(len(q) for q in _outbox.values()),
            **outbox_stats,
        },
        "positions": {
            "cached": len(_addr_positions),
            "refreshing": len(_positions_inflight),
            "in_line": positions_in_line(),
        },
        "markets": {
            "cached": len(market_cache),
            "refreshing": len(_market_inflight),
            "held": sum(1 for until, _fails in _market_retry.values() if until > now),
        },
        "throttled": {"count": len(throttled_rows), "top": throttled_rows[:10]},
        "history": dashboard_history(range_s, now),
        "api": {endpoint: api_counts(endpoint, range_s, now) for endpoint in api_stats},
        "alerts": {
            "items": items,
            "stages": {k: _dash_pcts([i[k] for i in items if i.get(k) is not None]) for k in stage_keys},
            "count": len(items),
            "carded": sum(1 for i in items if i["queued"] is not None),
            "no_holdings": sum(1 for i in items if i["queued"] is not None and not i["holdings"]),
            "via": via,
            "late": late,
        },
        "alerts24": {
            "count": stats24["count"],
            "total": _dash_pcts(stats24["stages"]["total"]),
            "via": stats24["via"],
        },
        "events": [
            {"t": _n(at), "level": level, "text": text}
            for at, level, text in reversed(dash_events)
            if since <= at
        ][:DASH_EVENTS_MAX],
    }


def _dash_dumps(data) -> str:
    try:
        return json.dumps(data, separators=(",", ":"), allow_nan=False)
    except ValueError:
        # (A number that is not finite slipped through: send it as null
        # rather than fail the whole page.)
        def clean(value):
            if isinstance(value, float) and not math.isfinite(value):
                return None
            if isinstance(value, dict):
                return {k: clean(v) for k, v in value.items()}
            if isinstance(value, (list, tuple)):
                return [clean(v) for v in value]
            return value

        return json.dumps(clean(data), separators=(",", ":"), allow_nan=False)


# --- the web server ----------------------------------------------------------

# The small pages around the dashboard (signed out, signing in, link used up)
# are in both languages: they are shown before the bot knows who is asking.
_DASH_PAGE = """<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex, nofollow">
<title>{title}</title>
<style nonce="{nonce}">
:root{{color-scheme:light;--page:#f9f9f9;--surface:#fff;--ink:#191919;--ink2:#666;--line:rgba(11,11,11,.1);--accent:#257de0}}
@media (prefers-color-scheme:dark){{:root{{color-scheme:dark;--page:#0b0b0b;--surface:#191919;--ink:#efefef;--ink2:#9c9c9c;--line:rgba(255,255,255,.1);--accent:#338ced}}}}
body{{margin:0;min-height:100vh;display:grid;place-items:center;background:var(--page);color:var(--ink);font:16px/1.6 system-ui,-apple-system,"Segoe UI",sans-serif}}
main{{max-width:440px;margin:24px;padding:28px;background:var(--surface);border:1px solid var(--line);border-radius:12px}}
h1{{font-size:20px;margin:0 0 14px;font-weight:600}}
p{{margin:0 0 10px}}
p.en{{color:var(--ink2);font-size:14px}}
button{{font:inherit;margin-top:8px;padding:10px 20px;border:0;border-radius:8px;background:var(--accent);color:#fff;cursor:pointer}}
</style></head><body><main>{body}</main>{script}</body></html>"""

_DASH_TEXT = {
    "locked": (
        "看板 · Dashboard",
        (
            "<h1>🔒 仅管理员可用 · Admin only</h1>"
            "<p>在 Telegram 的管理员聊天里给机器人发送 /dashboard，点它回复里的按钮登录。</p>"
            '<p class="en">Send /dashboard to the bot from the admin chat in Telegram, '
            "then tap the button in its reply.</p>"
        ),
    ),
    "login": (
        "登录 · Sign in",
        (
            "<h1>正在登录… · Signing in…</h1>"
            '<form method="post" action="/login">'
            '<input type="hidden" name="t" value="{token}">'
            "<p>如果没有自动跳转，请点下面的按钮。</p>"
            '<p class="en">If nothing happens, tap the button.</p>'
            '<button type="submit">继续 · Continue</button></form>'
        ),
    ),
    "expired": (
        "链接已失效 · Link expired",
        (
            "<h1>链接已失效 · Link expired</h1>"
            "<p>登录链接只能用一次，并且只在 {minutes} 分钟内有效。请在管理员聊天里再发一次 /dashboard。</p>"
            '<p class="en">A sign-in link works once, within {minutes} minutes. '
            "Send /dashboard again from the admin chat.</p>"
        ),
    ),
    "missing": (
        "看板 · Dashboard",
        (
            "<h1>看板页面缺失 · Page missing</h1>"
            "<p>部署里没有 web/dashboard.html。请确认 Dockerfile 复制了 web 目录，然后重新部署。</p>"
            '<p class="en">web/dashboard.html is not in the deployment. Make sure '
            "the Dockerfile copies the web directory, then redeploy.</p>"
        ),
    ),
}


def _dash_simple(kind: str, nonce: str, token: str = "") -> str:
    title, body = _DASH_TEXT[kind]
    script = ""
    if kind == "login":
        body = body.replace("{token}", html.escape(token, quote=True))
        script = f'<script nonce="{nonce}">document.forms[0].submit();</script>'
    body = body.replace("{minutes}", f"{DASHBOARD_LINK_TTL_S / 60:g}")
    return _DASH_PAGE.format(title=title, nonce=nonce, body=body, script=script)


def _dash_page_template() -> str | None:
    if _dash["page"] is None:
        try:
            with open(DASHBOARD_PAGE_PATH, encoding="utf-8") as f:
                _dash["page"] = f.read()
        except OSError as e:
            logger.error("Dashboard page missing (%s): %s", DASHBOARD_PAGE_PATH, e)
            _dash["page"] = ""
    return _dash["page"] or None


def _dash_https(request: web.Request) -> bool:
    proto = request.headers.get("X-Forwarded-Proto", "").split(",")[0].strip().lower()
    return proto == "https" or request.secure


def _dash_client(request: web.Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or request.remote or "?"


def _dash_html(text: str, status: int = 200) -> web.Response:
    return web.Response(text=text, status=status, content_type="text/html", charset="utf-8")


@web.middleware
async def _dash_guard(request: web.Request, handler):
    """Security headers on every answer: the page may run only its own
    script and style (by nonce), talk only to this server, and never be
    framed, cached or indexed."""
    nonce = secrets.token_urlsafe(16)
    request["nonce"] = nonce

    def _secure(headers) -> None:
        headers["Content-Security-Policy"] = (
            f"default-src 'none'; script-src 'nonce-{nonce}'; "
            f"style-src 'nonce-{nonce}'; img-src 'self' data:; "
            "connect-src 'self'; base-uri 'none'; form-action 'self'; "
            "frame-ancestors 'none'"
        )
        headers["X-Content-Type-Options"] = "nosniff"
        headers["X-Frame-Options"] = "DENY"
        headers["Referrer-Policy"] = "no-referrer"
        headers["Cache-Control"] = "no-store"
        headers["Cross-Origin-Opener-Policy"] = "same-origin"
        headers["Cross-Origin-Resource-Policy"] = "same-origin"
        headers["X-Robots-Tag"] = "noindex, nofollow"
        if _dash_https(request):
            headers["Strict-Transport-Security"] = "max-age=31536000"

    try:
        resp = await handler(request)
    except web.HTTPException as exc:
        _secure(exc.headers)
        raise
    _secure(resp.headers)
    return resp


def _dash_signed_in(request: web.Request) -> bool:
    return _dash_session_ok(request.cookies.get(DASHBOARD_COOKIE), time.time())


async def _dash_index(request: web.Request) -> web.Response:
    if not _dash_signed_in(request):
        return _dash_html(_dash_simple("locked", request["nonce"]))
    page = _dash_page_template()
    if page is None:
        return _dash_html(_dash_simple("missing", request["nonce"]), status=500)
    return _dash_html(page.replace("__NONCE__", request["nonce"]))


async def _dash_login_page(request: web.Request) -> web.Response:
    # The link only shows a form that sends the token back by POST: a link
    # preview or a scanner that fetches the address does not use it up.
    token = request.query.get("t", "")
    if not token:
        raise web.HTTPSeeOther("/")
    if len(token) > 128:
        return _dash_html(_dash_simple("expired", request["nonce"]), status=403)
    return _dash_html(_dash_simple("login", request["nonce"], token=token))


async def _dash_login(request: web.Request) -> web.Response:
    form = await request.post()
    now = time.time()
    if not _dash_take_link(str(form.get("t") or ""), now):
        logger.info("Dashboard: refused a sign-in link that was used or expired")
        return _dash_html(_dash_simple("expired", request["nonce"]), status=403)
    resp = web.Response(status=303, headers={"Location": "/"})
    resp.set_cookie(
        DASHBOARD_COOKIE,
        _dash_new_session(now),
        max_age=int(DASHBOARD_SESSION_S),
        path="/",
        secure=_dash_https(request),
        httponly=True,
        samesite="Lax",
    )
    logger.info("Dashboard: signed in from %s", _dash_client(request))
    return resp


async def _dash_logout(request: web.Request) -> web.Response:
    resp = web.Response(status=303, headers={"Location": "/"})
    resp.del_cookie(DASHBOARD_COOKIE, path="/")
    return resp


async def _dash_api_state(request: web.Request) -> web.Response:
    now = time.time()
    if not _dash_session_ok(request.cookies.get(DASHBOARD_COOKIE), now):
        return web.json_response({"error": "signed_out"}, status=401)
    try:
        range_s = float(request.query.get("range", "7200"))
    except ValueError:
        range_s = 7200.0
    if not math.isfinite(range_s):
        range_s = 7200.0
    range_s = min(max(range_s, 300.0), DASH_HISTORY_S)
    resp = web.json_response(dashboard_state(range_s, now), dumps=_dash_dumps)
    resp.enable_compression()
    return resp


async def _dash_health(request: web.Request) -> web.Response:
    return web.Response(text="ok")


def dashboard_app() -> web.Application:
    app = web.Application(middlewares=[_dash_guard], client_max_size=16 * 1024)
    app.router.add_get("/", _dash_index)
    app.router.add_get("/login", _dash_login_page)
    app.router.add_post("/login", _dash_login)
    app.router.add_post("/logout", _dash_logout)
    app.router.add_get("/api/state", _dash_api_state)
    app.router.add_get("/healthz", _dash_health)
    return app


async def dashboard_start() -> None:
    """Start the dashboard's web server when it is on (DASHBOARD_PORT). If it
    cannot start, the bot carries on without it (/dashboard says why)."""
    if DASHBOARD_PORT is None:
        return
    runner = None
    try:
        await asyncio.to_thread(_dashboard_load_secret)
        _dash_page_template()
        runner = web.AppRunner(dashboard_app(), access_log=None, shutdown_timeout=3.0)
        await runner.setup()
        await web.TCPSite(runner, DASHBOARD_HOST, DASHBOARD_PORT).start()
    except Exception as e:
        _dash["error"] = f"{type(e).__name__}: {e}"
        logger.error("Dashboard could not start on port %s: %s", DASHBOARD_PORT, _dash["error"])
        if runner is not None:
            try:
                await runner.cleanup()
            except Exception as cleanup_error:
                logger.debug("Dashboard: cleanup after the failed start: %r", cleanup_error)
        return
    _dash["runner"] = runner
    dashboard_sample()
    _spawn_background(dashboard_sample_loop(), "dashboard_sampler")
    logger.info(
        "Dashboard on port %d: %s",
        DASHBOARD_PORT,
        DASHBOARD_URL
        or "its public address is unknown (set DASHBOARD_URL, or generate a Railway domain)",
    )


async def dashboard_stop() -> None:
    runner, _dash["runner"] = _dash["runner"], None
    if runner is not None:
        try:
            await runner.cleanup()
        except Exception as e:
            logger.warning("Dashboard: stopping the web server failed: %r", e)


async def cmd_dashboard(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Admin only: a one-time sign-in link to the web dashboard.
    "/dashboard logout" signs every browser out."""
    chat_id = update.effective_chat.id
    if not is_admin(chat_id):
        await update.message.reply_text(t(chat_id, "admin_only"))
        return
    arg = ctx.args[0].lower() if ctx.args else ""
    if arg in ("logout", "signout", "revoke", "退出"):
        await asyncio.to_thread(dashboard_revoke)
        await update.message.reply_text(t(chat_id, "dash_revoked"), parse_mode="HTML")
        return
    if _dash["runner"] is None:
        if _dash["error"]:
            text = t(
                chat_id,
                "dash_failed",
                port=DASHBOARD_PORT,
                error=html.escape(_dash["error"][:300]),
            )
        else:
            text = t(chat_id, "dash_off")
        await update.message.reply_text(text, parse_mode="HTML", disable_web_page_preview=True)
        return
    if not DASHBOARD_URL:
        await update.message.reply_text(
            t(chat_id, "dash_no_url", port=DASHBOARD_PORT),
            parse_mode="HTML",
            disable_web_page_preview=True,
        )
        return
    url = f"{DASHBOARD_URL}/login?t={dashboard_new_link()}"
    text = t(
        chat_id,
        "dash_link",
        minutes=f"{DASHBOARD_LINK_TTL_S / 60:g}",
        days=f"{DASHBOARD_SESSION_S / 86400:g}",
    )
    markup = InlineKeyboardMarkup([[InlineKeyboardButton(t(chat_id, "dash_open"), url=url)]])
    try:
        await update.message.reply_text(
            text, parse_mode="HTML", reply_markup=markup, disable_web_page_preview=True
        )
    except BadRequest:
        # Telegram takes no button for some addresses (http://localhost, a
        # bare IP): the link goes in the text then.
        safe = html.escape(url, quote=True)
        await update.message.reply_text(
            f'{text}\n\n<a href="{safe}">{safe}</a>',
            parse_mode="HTML",
            disable_web_page_preview=True,
        )
    logger.info("Dashboard: sign-in link sent to the admin chat")


# ==================== Main ====================

# Strong references to the background loops. asyncio only keeps weak
# references to tasks, so without this set a running loop can be garbage
# collected mid-flight; the done callback also surfaces a crashed loop in
# the logs instead of the bot silently going quiet.
_background_tasks: set[asyncio.Task] = set()
# Updates handled at the same time (one chat's updates stay sequential — see
# PerChatUpdateProcessor).
UPDATE_CONCURRENCY = 64


def _spawn_background(coro, name: str) -> asyncio.Task:
    task = asyncio.create_task(coro, name=name)
    _background_tasks.add(task)

    def _done(t: asyncio.Task) -> None:
        _background_tasks.discard(t)
        if not t.cancelled() and t.exception() is not None:
            logger.error("Background task %s died: %r", name, t.exception())

    task.add_done_callback(_done)
    return task


async def on_error(update: object, ctx: ContextTypes.DEFAULT_TYPE):
    """Last-resort handler for exceptions raised inside other handlers.

    Without this, python-telegram-bot swallows handler exceptions after
    logging them at DEBUG, so a failed button or command just looks like
    "the bot didn't respond". Logging at ERROR with the offending update
    makes those silent failures visible.
    """
    logger.error("Unhandled exception while processing update: %s", update, exc_info=ctx.error)


# A command Telegram did not tag as one: "/dashboard" pasted with its
# formatting (monospace text copied from a chat or a document arrives as
# code, and code carries no bot_command entity, which CommandHandler
# requires), or typed with a full-width slash (／, Chinese keyboards). Such
# messages fell through to the paste handler and got no answer at all.
_LOOSE_COMMAND_RE = re.compile(r"^[/／]([A-Za-z0-9_]{1,32})(?:@([A-Za-z0-9_]+))?(?=\s|$)")


def _loose_command_handler(app: Application) -> MessageHandler:
    """A handler that runs the command handlers registered so far for a known
    command written without the command tag. Register it after them and
    before the plain-text handlers."""
    handlers: dict[str, CommandHandler] = {}
    for handler in app.handlers.get(0, ()):
        if isinstance(handler, CommandHandler):
            for name in handler.commands:
                handlers.setdefault(name, handler)
    names = "|".join(sorted(handlers, key=len, reverse=True))
    known = re.compile(rf"^[/／](?:{names})(?:@[A-Za-z0-9_]+)?(?=\s|$)", re.IGNORECASE)

    async def on_loose_command(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        text = update.message.text or ""
        m = _LOOSE_COMMAND_RE.match(text)
        if m is None:
            return
        if m.group(2) and m.group(2).lower() != (ctx.bot.username or "").lower():
            return      # meant for another bot
        handler = handlers.get(m.group(1).lower())
        if handler is None or not handler.filters.check_update(update):
            return
        ctx.args = text.split()[1:]
        await handler.callback(update, ctx)

    return MessageHandler(
        filters.UpdateType.MESSAGE & filters.TEXT & ~filters.COMMAND & filters.Regex(known),
        on_loose_command,
    )


def _telegram_request() -> HTTPXRequest:
    """The bot's connection pool to Telegram: the library's default size,
    with idle connections kept much longer than httpx's 5 s (see
    TELEGRAM_KEEPWARM_S)."""
    return HTTPXRequest(
        connection_pool_size=TELEGRAM_POOL_SIZE,
        httpx_kwargs={
            "limits": httpx.Limits(
                max_connections=TELEGRAM_POOL_SIZE,
                max_keepalive_connections=TELEGRAM_POOL_SIZE,
                keepalive_expiry=TELEGRAM_KEEPALIVE_EXPIRY_S,
            )
        },
    )


async def _timed_get_me(bot) -> None:
    """One keep-warm ping; its round trip goes to telegram_latency."""
    started = time.monotonic()
    await bot.get_me()
    telegram_latency.append((time.time(), (time.monotonic() - started) * 1000.0))


async def telegram_keepwarm_loop(app: Application) -> None:
    """Keep a few connections to Telegram open and ready, so an alert never
    starts with a TLS handshake (see TELEGRAM_KEEPWARM_S). Concurrent pings
    each occupy a connection of their own — the same ones the pool hands to
    the next messages."""
    while True:
        await asyncio.sleep(TELEGRAM_KEEPWARM_S)
        results = await asyncio.gather(
            *(_timed_get_me(app.bot) for _ in range(TELEGRAM_WARM_CONNECTIONS)),
            return_exceptions=True,
        )
        failed = [r for r in results if isinstance(r, Exception)]
        if failed:
            # Telegram unreachable or throttling: the outbox deals with that
            # for real messages; the next ping simply tries again.
            logger.debug("Telegram keep-warm ping failed: %r", failed[0])


class PerChatUpdateProcessor(BaseUpdateProcessor):
    """Handle updates from different chats concurrently, and the updates of
    one chat strictly in the order they arrived.

    The default processor handles one update at a time for the whole bot, so
    a single slow command (a /pos against a struggling API, a large /import,
    /speedtest) froze every other user's commands and buttons until it
    finished. Plain ``concurrent_updates(True)`` would fix that but lets two
    updates of the same chat race each other (a /note overtaking the /watch
    it refers to, a double-tapped button running twice in parallel); keeping
    each chat sequential avoids that whole class of problems.
    """

    def __init__(self, max_concurrent_updates: int):
        super().__init__(max_concurrent_updates)
        self._chat_locks: dict[int, asyncio.Lock] = {}
        self._chat_users: dict[int, int] = {}

    async def do_process_update(self, update: object, coroutine) -> None:
        chat = update.effective_chat if isinstance(update, Update) else None
        if chat is None:
            await coroutine
            return
        key = chat.id
        lock = self._chat_locks.get(key)
        if lock is None:
            lock = self._chat_locks[key] = asyncio.Lock()
        self._chat_users[key] = self._chat_users.get(key, 0) + 1
        try:
            # asyncio.Lock wakes waiters first-in-first-out, and the update
            # tasks are started in arrival order, so order is preserved.
            async with lock:
                await coroutine
        except BaseException:
            # Cancelled while still queued behind the lock: the handler
            # coroutine never started; close it instead of leaking it.
            if asyncio.iscoroutine(coroutine):
                coroutine.close()
            raise
        finally:
            users = self._chat_users[key] - 1
            if users:
                self._chat_users[key] = users
            else:
                del self._chat_users[key]
                del self._chat_locks[key]

    async def initialize(self) -> None:
        pass

    async def shutdown(self) -> None:
        pass


async def on_chat_state(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Runs ahead of every other handler: tracks whether the chat can still
    be delivered to.

    The bot being blocked, removed or kicked pauses the chat right away
    (otherwise that is only learnt from the next failed alert); any other
    update from a paused chat — a message, a button, the bot being re-added
    or unblocked — resumes it.
    """
    chat = update.effective_chat
    if chat is None:
        return
    member_update = update.my_chat_member
    if member_update is not None and member_update.new_chat_member.status in (
        "left",
        "kicked",
    ):
        _pause_chat(chat.id, f"bot {member_update.new_chat_member.status}")
    elif chat.id in paused_chats:
        _resume_chat(chat.id, "new update from the chat")


def _flush_unsaved_watches(skip_chats: set[int]) -> int:
    """Write every wallet whose in-memory state is ahead of its row, except
    in chats with undelivered notifications — those are re-detected (and
    announced) after the restart rather than recorded as sent."""
    flushed = 0
    for chat_id, wallets in list(watched.items()):
        if chat_id in skip_chats:
            continue
        for w in list(wallets.values()):
            if not w.unsaved:
                continue
            try:
                save_watch(w)
                w.unsaved = POLL_SAVE_CHECK
                flushed += 1
            except Exception as e:
                logger.warning("Could not flush %s on shutdown: %s", w.address, e)
    return flushed


async def _cancel_tasks(tasks: list[asyncio.Task]) -> None:
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def on_stop(app: Application):
    """Clean stop, while the bot can still send: halt the loops, let queued
    notifications go out, and write back state that only lives in memory."""
    outbox_tasks = set(_outbox_workers.values())
    await _cancel_tasks([t for t in _background_tasks if t not in outbox_tasks])
    undelivered = await _drain_outbox(5.0)
    await _cancel_tasks(list(_market_inflight.values()))
    flushed = await asyncio.to_thread(_flush_unsaved_watches, undelivered)
    if flushed:
        logger.info("Flushed %d wallet(s) with unsaved poll state", flushed)


async def on_shutdown(app: Application):
    """Last step of every exit path (also after a failed start): make sure
    no background task survives, then close the shared aiohttp session and
    the SQLite connection."""
    global _http_session
    await dashboard_stop()
    await _cancel_tasks(list(_background_tasks))
    await _cancel_tasks(list(_market_inflight.values()))
    if _http_session is not None and not _http_session.closed:
        await _http_session.close()
        _http_session = None
    await asyncio.to_thread(db_close)


async def on_startup(app: Application):
    init_db()
    load_state()
    chats, watches_count = db_counts()
    db_path = Path(SQLITE_PATH).resolve()
    volume_mount = (
        os.environ.get("RAILWAY_VOLUME_MOUNT_PATH", "").strip()
        or os.environ.get("RAILWAY_VOLUME_PATH", "").strip()
    )
    on_volume = bool(volume_mount) and str(db_path).startswith(str(Path(volume_mount).resolve()))
    _dash_db.update(on_volume=on_volume, volume=bool(volume_mount))
    logger.info(
        "DB path check | path=%s exists=%s parent_writable=%s railway_volume=%s on_volume=%s",
        db_path,
        db_path.exists(),
        os.access(db_path.parent, os.W_OK),
        volume_mount or "-",
        on_volume,
    )
    logger.info(
        f"SQLite ready at {SQLITE_PATH} | chats={chats} watches={watches_count} "
        f"paused_chats={len(paused_chats)}"
    )
    if "$" in SQLITE_PATH:
        logger.warning("SQLITE_PATH still contains '$'; check env var expansion in deployment settings")
    if not volume_mount:
        logger.warning("No railway volume env detected; set SQLITE_PATH to a mounted volume to keep data across deploys")
    elif not on_volume:
        logger.warning("SQLite path is not under railway volume mount; data may be lost after redeploy")
    # Trimmed to a daily-use core. Commands not in this list still work if
    # typed directly (mute/note/portfolio/lang/etc. are also exposed as inline
    # buttons in /list, /pos and /settings).
    default_commands = [
        BotCommand("start", "开始 / Start"),
        BotCommand("help", "功能介绍 / Help"),
        BotCommand("watch", "监控地址 / Watch wallet(s)"),
        BotCommand("unwatch", "取消监控 / Unwatch wallet"),
        BotCommand("list", "监控列表 / Watch list"),
        BotCommand("pos", "查询持仓 / View positions"),
        BotCommand("orders", "最近成交 / Recent fills"),
        BotCommand("settings", "偏好设置 / Settings"),
        BotCommand("defaults", "小额默认 / Micro-fill defaults"),
        BotCommand("digest", "摘要汇总 / Activity digest"),
        BotCommand("stop", "停止全部监控 / Stop all"),
    ]
    await app.bot.set_my_commands(default_commands)
    # Admin-only command menu: Telegram lets us register a separate command
    # list scoped to a single chat (BotCommandScopeChat). The chat-scoped list
    # fully overrides the default for that chat, so we re-include the regular
    # commands and append the admin entries. Other users still see only the
    # default menu.
    if ADMIN_CHAT_ID is not None:
        try:
            await app.bot.set_my_commands(
                default_commands
                + [
                    BotCommand("wl_list", "👑 白名单：列表 / List"),
                    BotCommand("wl_add", "👑 白名单：开通 / Add chat_id"),
                    BotCommand("wl_rm", "👑 白名单：移除 / Remove chat_id"),
                    BotCommand("dashboard", "👑 管理看板 / Dashboard"),
                ],
                scope=BotCommandScopeChat(chat_id=ADMIN_CHAT_ID),
            )
        except Exception as e:
            # Common when the admin hasn't started a private chat with the
            # bot yet (Telegram refuses to set scope-chat commands for an
            # unknown chat). Falls back gracefully — admin can still type
            # /wl_* manually.
            logger.warning(
                "Skipping admin scope commands for %s: %s", ADMIN_CHAT_ID, e
            )
    _spawn_background(poll_loop(app), "poll_loop")
    _spawn_background(digest_loop(app), "digest_loop")
    if TELEGRAM_KEEPWARM_S > 0:
        _spawn_background(telegram_keepwarm_loop(app), "telegram_keepwarm")
    await dashboard_start()


def main():
    if not TELEGRAM_BOT_TOKEN:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN")
    if not PREDICT_API_KEY:
        raise RuntimeError("Missing PREDICT_API_KEY")

    app = (
        Application.builder()
        .token(TELEGRAM_BOT_TOKEN)
        .request(_telegram_request())
        .concurrent_updates(PerChatUpdateProcessor(UPDATE_CONCURRENCY))
        .build()
    )
    # Before everything else (group -1): keep track of chats the bot can no
    # longer / can again deliver to.
    app.add_handler(TypeHandler(Update, on_chat_state), group=-1)
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("watch", cmd_watch))
    app.add_handler(CommandHandler("unwatch", cmd_unwatch))
    app.add_handler(CommandHandler("list", cmd_list))
    app.add_handler(CommandHandler("pos", cmd_pos))
    app.add_handler(CommandHandler("positions", cmd_pos))
    app.add_handler(CommandHandler("orders", cmd_orders))
    app.add_handler(CommandHandler("note", cmd_note))
    app.add_handler(CommandHandler("mute", cmd_mute))
    app.add_handler(CommandHandler("unmute", cmd_unmute))
    app.add_handler(CommandHandler("settings", cmd_settings))
    app.add_handler(CommandHandler("defaults", cmd_defaults))
    app.add_handler(CommandHandler("export", cmd_export))
    app.add_handler(CommandHandler("import", cmd_import))
    app.add_handler(CommandHandler("raw", cmd_raw))
    app.add_handler(CommandHandler("apistatus", cmd_apistatus))
    app.add_handler(CommandHandler("speedtest", cmd_speedtest))
    app.add_handler(CommandHandler("dashboard", cmd_dashboard))
    app.add_handler(CommandHandler("chatid", cmd_chatid))
    app.add_handler(CommandHandler("wl_list", cmd_wl_list))
    app.add_handler(CommandHandler("wl_add", cmd_wl_add))
    app.add_handler(CommandHandler("wl_rm", cmd_wl_rm))
    app.add_handler(CommandHandler("threshold", cmd_threshold))
    app.add_handler(CommandHandler("interval", cmd_interval))
    app.add_handler(CommandHandler("dustinterval", cmd_dustinterval))
    app.add_handler(CommandHandler("digest", cmd_digest))
    app.add_handler(CommandHandler("minfill", cmd_minfill))
    app.add_handler(CommandHandler("alert", cmd_alert))
    app.add_handler(CommandHandler("alerts", cmd_alerts))
    app.add_handler(CommandHandler("unalert", cmd_unalert))
    app.add_handler(CommandHandler("portfolio", cmd_portfolio))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("lang", cmd_lang))
    # After the commands and before the plain-text handlers: the same
    # commands when they arrive without Telegram's command tag.
    app.add_handler(_loose_command_handler(app))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_error_handler(on_error)
    # Reply-based note edit capture (must not match /-commands).
    app.add_handler(
        MessageHandler(filters.REPLY & filters.TEXT & ~filters.COMMAND, on_message)
    )
    # Plain (non-reply) text that leads with a 0x address → start monitoring,
    # so users can just paste an address without typing /watch.
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND & ~filters.REPLY, on_paste_watch
        )
    )

    app.post_init = on_startup
    app.post_stop = on_stop
    app.post_shutdown = on_shutdown

    logger.info("Bot starting...")
    # Ask explicitly for the update types the handlers use. Leaving this
    # unset keeps whatever a previous run or tool configured, which may not
    # include my_chat_member (how the bot learns it was blocked or removed).
    app.run_polling(
        allowed_updates=[
            Update.MESSAGE,
            Update.EDITED_MESSAGE,
            Update.CHANNEL_POST,
            Update.EDITED_CHANNEL_POST,
            Update.CALLBACK_QUERY,
            Update.MY_CHAT_MEMBER,
        ]
    )


if __name__ == "__main__":
    main()
