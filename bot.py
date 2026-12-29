import asyncio
import gc
import json
import logging
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread

from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, MediaCaptionTooLongError
from telethon.sessions import StringSession
from telethon.tl.types import (
    MessageEntityTextUrl,
    MessageMediaEmpty,
    MessageMediaUnsupported,
    MessageMediaWebPage,
)
from telethon.utils import get_peer_id

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
    force=True,
)
logger = logging.getLogger("teleflow-worker")

# ---------------------------------------------------------------------------
# Environment Variables (automatically injected by TeleFlow Cloud via Render)
# ---------------------------------------------------------------------------
RAW_API_ID = os.environ.get("API_ID", "").strip()
API_HASH = os.environ.get("API_HASH", "").strip()
SESSION_STRING = os.environ.get("SESSION_STRING", "").strip()
RAW_SOURCE_CHANNEL = os.environ.get("SOURCE_CHANNEL", "").strip()
RAW_SOURCE_CHANNEL_2 = os.environ.get("SOURCE_CHANNEL_2", "").strip()
RAW_SOURCE_CHANNEL_3 = os.environ.get("SOURCE_CHANNEL_3", "").strip()
RAW_SOURCE_CHANNEL_4 = os.environ.get("SOURCE_CHANNEL_4", "").strip()
RAW_SOURCE_CHANNEL_5 = os.environ.get("SOURCE_CHANNEL_5", "").strip()
RAW_SOURCE_CHANNEL_6 = os.environ.get("SOURCE_CHANNEL_6", "").strip()
RAW_SOURCE_CHANNEL_7 = os.environ.get("SOURCE_CHANNEL_7", "").strip()
RAW_SOURCE_CHANNEL_8 = os.environ.get("SOURCE_CHANNEL_8", "").strip()
RAW_SOURCE_CHANNEL_9 = os.environ.get("SOURCE_CHANNEL_9", "").strip()
RAW_SOURCE_CHANNEL_10 = os.environ.get("SOURCE_CHANNEL_10", "").strip()
RAW_SOURCE_ROUTES = os.environ.get("SOURCE_ROUTES_JSON", "{}").strip()
RAW_CONVERTER_BOT = os.environ.get("CONVERTER_BOT", "").strip()
RAW_TERABOX_CONVERTER_BOT = os.environ.get("TERABOX_CONVERTER_BOT", "").strip()
RAW_BACKUP_CHANNEL_1 = os.environ.get("BACKUP_CHANNEL_1", "").strip()
RAW_BACKUP_CHANNEL_2 = os.environ.get("BACKUP_CHANNEL_2", "").strip()
RAW_TARGETS = os.environ.get("TARGET_CHANNELS_JSON", "[]").strip()
USER_UID = os.environ.get("USER_UID", "").strip()
FIREBASE_PROJECT_ID = os.environ.get("FIREBASE_PROJECT_ID", "").strip()
FIRESTORE_DATABASE_ID = os.environ.get("FIRESTORE_DATABASE_ID", "").strip()
APP_PUBLIC_URL = (
    os.environ.get("APP_PUBLIC_URL", "https://teleflowcloud.unaux.com").strip().rstrip("/")
    or "https://teleflowcloud.unaux.com"
)
PROMO_LANDING_URL = (
    APP_PUBLIC_URL if APP_PUBLIC_URL.endswith("/start") else f"{APP_PUBLIC_URL}/start"
)
TRIAL_PROMO_FOOTER = (
    f"\n\n⚡ Auto-Forwarded 24/7 via TeleFlow Cloud\n"
    f"🔗 Start Free 3-Day Trial: {PROMO_LANDING_URL}"
)
SUBSCRIPTION_CHECK_INTERVAL_SECONDS = 300
PORT = int(os.environ.get("PORT", "10000") or "10000")

# Matches full http(s) URLs, t.me links, and bare domain/path links
# (e.g. diskwala.com/app/abc, teraboxapp.com/s/123, www.example.com/x)
URL_REGEX = re.compile(
    r"(?:https?://\S+|(?:www\.)?(?:t\.me|diskwala\w*\.\w+|terabox\w*\.\w+|1024terabox\.\w+|1024tera\.\w+|freeterabox\.\w+|terashare\w*\.\w+|mirrobox\.\w+|nephobox\.\w+|4funbox\.\w+|momerybox\.\w+|tibibox\.\w+|terafileshare\.\w+|mdisk\w*\.\w+|pdisk\w*\.\w+|bit\.ly|tinyurl\.com|[a-z0-9-]+\.(?:com|in|net|org|io|co|me|app|link|xyz|site|online|vip|live|pro|click|top))/\S+)",
    re.IGNORECASE,
)

DISKWALA_URL_RE = re.compile(r"diskwala", re.IGNORECASE)

TERABOX_URL_RE = re.compile(
    r"(?:terabox|1024tera|freeterabox|terashare|mirrobox|nephobox|4funbox|momerybox|tibibox|terafileshare)",
    re.IGNORECASE,
)

TRANSIENT_BOT_RE = re.compile(
    r"(processing|converting|please wait|generating|fetching|loading|shortening|working on it|wait a (?:sec|second|moment)|⏳|🔄)",
    re.IGNORECASE,
)

TELEGRAM_URL_RE = re.compile(
    r"(?:https?://(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)(?:/\S*)?|(?<!\w)(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/\S+|tg://\S+)",
    re.IGNORECASE,
)

MENTION_RE = re.compile(
    r"(?<![A-Za-z0-9._%+-])@[A-Za-z][A-Za-z0-9_]{2,31}\b"
)

DANGLING_PROMO_LINE_RE = re.compile(
    r"^\s*(?:"
    r"join(?:\s+(?:our|now|here|us|fast|more|for|new|daily|all|main|backup|channel|group|telegram|tg|link|links|below))*"
    r"|backup(?:\s*(?:channel|link|group|id))?\s*\d*"
    r"|telegram(?:\s*(?:channel|group|link|id))?"
    r"|tg(?:\s*(?:channel|group|link|id))?"
    r"|channel(?:\s*(?:link|id))?"
    r"|follow(?:\s+(?:us|me|here|now|for))*"
    r"|credit(?:\s*to)?|credits?"
    r"|source|via|admin|contact|owner|dm(?:\s+(?:for|me|now))?|promo(?:tion)?|ads?"
    r"|subscribe(?:\s+(?:to|now|here|channel))*"
    r"|for\s+more(?:\s+(?:videos?|links?|updates?|content))*"
    r"|share(?:\s+(?:and|&)\s+join)?"
    r")[\s:;\-–—|•·~=>👉👇➡️🔗📢📲⚡🔥✨⭐💥🎉🚀✅🆕]*$",
    re.IGNORECASE,
)

TRAILING_PUNCT = ".,;:!?)]}>\"'"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_url_token(raw: str) -> str:
    url = raw.strip().rstrip(TRAILING_PUNCT)
    return url


def ensure_url_scheme(url: str) -> str:
    if re.match(r"^https?://", url, flags=re.IGNORECASE):
        return url
    return f"https://{url}"


def normalize_bot_username(raw: str) -> str:
    value = raw.strip()
    value = re.sub(r"^https?://(?:www\.)?t\.me/", "", value, flags=re.IGNORECASE)
    value = value.split("?")[0].strip("/")
    return value.lstrip("@")


def normalize_peer_value(raw: str) -> int | str | None:
    value = str(raw).strip()
    if not value:
        return None
    value = re.sub(r"^https?://(?:www\.)?t\.me/", "", value, flags=re.IGNORECASE)
    value = value.split("?")[0].strip("/")
    if value.startswith("@"):
        return value.lstrip("@")
    if re.fullmatch(r"-?\d+", value):
        # Fix accidental doubled -100100... prefix
        if re.fullmatch(r"-100100\d{8,}", value):
            return int(f"-100{value[7:]}")
        # User omitted leading '-' on a -100... channel ID (e.g. 1004392242798)
        if re.fullmatch(r"100\d{8,}", value):
            return int(f"-{value}")
        num = int(value)
        if num > 0 and len(value) >= 9:
            return int(f"-100{value}")
        return num
    return value


def peer_match_candidates(peer: int | str) -> set[int | str]:
    candidates: set[int | str] = {peer}
    if isinstance(peer, int):
        s = str(peer)
        if s.startswith("-100100") and len(s) >= 15 and s[7:].isdigit():
            fixed = int(f"-100{s[7:]}")
            candidates.add(fixed)
            candidates.add(int(s[7:]))
        elif s.startswith("-100"):
            base = s[4:]
            if base.isdigit():
                candidates.add(int(base))
                candidates.add(-int(base))
        elif s.startswith("100") and len(s) >= 11:
            candidates.add(-peer)
            candidates.add(int(s[3:]))
        elif peer > 0:
            candidates.add(int(f"-100{peer}"))
            candidates.add(-peer)
    return candidates


def load_active_targets(raw_json: str) -> list[dict]:
    try:
        items = json.loads(raw_json)
        if not isinstance(items, list):
            return []
        active = []
        for ch in items:
            if not isinstance(ch, dict):
                continue
            if not ch.get("active", False):
                continue
            peer = normalize_peer_value(str(ch.get("channelId", "")))
            if peer is None:
                logger.warning("Skipping invalid channelId: %s", ch.get("channelId"))
                continue
            active.append(
                {
                    "name": str(ch.get("name", peer)),
                    "rawId": str(ch.get("channelId", "")).strip(),
                    "peer": peer,
                    "matchIds": peer_match_candidates(peer),
                }
            )
        return active
    except Exception as exc:
        logger.error("Failed parsing TARGET_CHANNELS_JSON: %s", exc)
        return []


def load_source_routes(raw_json: str) -> dict[str, set[int | str]]:
    """Parse SOURCE_ROUTES_JSON mapping source1..source10 -> set of allowed target matchIds.
    Sources absent from the map forward to all active target channels (backwards-compatible).
    Sources explicitly mapped to [] skip forwarding.
    """
    if not raw_json:
        return {}
    try:
        data = json.loads(raw_json)
        if not isinstance(data, dict):
            return {}
        routes: dict[str, set[int | str]] = {}
        for key in (
            "source1",
            "source2",
            "source3",
            "source4",
            "source5",
            "source6",
            "source7",
            "source8",
            "source9",
            "source10",
        ):
            if key not in data:
                continue
            val = data[key]
            if not isinstance(val, list):
                continue
            allowed: set[int | str] = set()
            for item in val:
                peer = normalize_peer_value(str(item or ""))
                if peer is not None:
                    allowed |= peer_match_candidates(peer)
            routes[key] = allowed
        return routes
    except Exception as exc:
        logger.error("Failed parsing SOURCE_ROUTES_JSON: %s", exc)
        return {}


def is_sendable_media(msg) -> bool:
    """Return True only for real uploadable/forwardable media (skip web previews)."""
    media = getattr(msg, "media", None)
    if media is None:
        return False
    if isinstance(media, (MessageMediaWebPage, MessageMediaEmpty, MessageMediaUnsupported)):
        return False
    return True


def extract_text_and_urls(msg) -> tuple[str, list[str]]:
    text = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
    raw_urls: list[str] = []

    if text:
        raw_urls.extend(URL_REGEX.findall(text))

    for entity in getattr(msg, "entities", None) or []:
        if isinstance(entity, MessageEntityTextUrl) and getattr(entity, "url", None):
            raw_urls.append(str(entity.url))

    markup = getattr(msg, "reply_markup", None)
    for row in getattr(markup, "rows", None) or []:
        for btn in getattr(row, "buttons", None) or []:
            btn_url = getattr(btn, "url", None)
            if btn_url:
                raw_urls.append(str(btn_url))

    seen: set[str] = set()
    unique_urls: list[str] = []
    for raw in raw_urls:
        cleaned = clean_url_token(raw)
        if not cleaned:
            continue
        if cleaned not in seen:
            seen.add(cleaned)
            unique_urls.append(cleaned)

    # Include hidden hyperlink / inline-button non-Telegram URLs in text if not visibly present
    missing_urls = [
        u for u in unique_urls if u not in text and not is_telegram_url(u)
    ]
    if missing_urls:
        suffix = "\n".join(missing_urls)
        text = f"{text}\n\n{suffix}".strip() if text else suffix

    return text, unique_urls


def is_transient_bot_status(text: str, urls: list[str]) -> bool:
    cleaned = (text or "").strip()
    if not cleaned:
        return True
    if urls:
        return False
    return bool(TRANSIENT_BOT_RE.search(cleaned)) and len(cleaned) <= 220


def replace_url_in_text(text: str, old_url: str, new_url: str) -> str:
    """Replace old_url in text (exact first, then scheme-optional / case-insensitive)."""
    if not text or not old_url or not new_url:
        return text
    if old_url in text:
        return text.replace(old_url, new_url)
    bare_old = re.sub(r"^https?://", "", old_url, flags=re.IGNORECASE)
    pattern = re.compile(r"(?:https?://)?" + re.escape(bare_old), re.IGNORECASE)
    return pattern.sub(lambda _m: new_url, text)


def pick_replacement_urls(original_urls: list[str], bot_reply_urls: list[str]) -> list[str]:
    """Select the converted URLs from the bot reply without letting t.me promo links
    break 1-to-1 replacement or wipe out the original post text.
    """
    if not bot_reply_urls:
        return []
    if len(bot_reply_urls) == len(original_urls):
        return list(bot_reply_urls)
    # Prefer DiskWala links if the bot appended extra promo/group links
    dw_only = [u for u in bot_reply_urls if is_diskwala_url(u)]
    if len(dw_only) == len(original_urls):
        return dw_only
    # Next prefer non-Telegram links (exclude t.me / telegram.me / tg:// promos)
    non_tg = [u for u in bot_reply_urls if not is_telegram_url(u)]
    if len(non_tg) == len(original_urls):
        return non_tg
    # Fallback: use DiskWala links if present, else non-Telegram links, else raw bot_reply_urls
    return dw_only or non_tg or list(bot_reply_urls)


def apply_converted_reply(
    original_text: str,
    original_urls: list[str],
    bot_reply_text: str,
    bot_reply_urls: list[str],
) -> str:
    """
    Always preserve the original post's text/caption while swapping the original
    link(s) for the converted link(s). Never replace the original caption with
    the converter bot's promo/reply text when original_text is present.
    """
    if not original_text:
        return bot_reply_text

    replacement_urls = pick_replacement_urls(original_urls, bot_reply_urls)
    if not replacement_urls:
        return original_text

    updated = original_text
    pair_count = min(len(original_urls), len(replacement_urls))
    for old_url, new_url in zip(original_urls[:pair_count], replacement_urls[:pair_count]):
        updated = replace_url_in_text(updated, old_url, new_url)

    # If the bot returned extra converted links beyond original_urls, append them
    if len(replacement_urls) > len(original_urls):
        extras = [u for u in replacement_urls[len(original_urls):] if u not in updated]
        if extras:
            updated = f"{updated}\n" + "\n".join(extras)

    # Ensure every selected converted URL actually appears if replacement missed it
    if updated == original_text:
        missing = [u for u in replacement_urls if u not in updated]
        if missing:
            updated = f"{original_text}\n\n" + "\n".join(missing)

    return updated


STATS_LOCK = Lock()


def record_event(message: str) -> None:
    logger.info(message)
    with STATS_LOCK:
        RUNTIME_STATS["recentEvents"].appendleft({"at": utc_now_iso(), "msg": message})


def is_telegram_url(url: str) -> bool:
    return bool(TELEGRAM_URL_RE.search(url or ""))


def normalize_backup_channel_url(raw: str) -> str:
    value = (raw or "").strip()
    if not value:
        return ""
    if re.fullmatch(r"@[A-Za-z][A-Za-z0-9_]{3,31}", value):
        return f"https://t.me/{value.lstrip('@')}"
    if re.match(r"^(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/", value, flags=re.IGNORECASE):
        stripped = re.sub(r"^www\.", "", value, flags=re.IGNORECASE)
        return f"https://{stripped}"
    if re.match(r"^http://(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/", value, flags=re.IGNORECASE):
        return re.sub(r"^http://", "https://", value, flags=re.IGNORECASE)
    return value


def strip_telegram_links_and_mentions(text: str) -> str:
    """Remove all Telegram channel/invite links and @username mentions from post text,
    while preserving the original post text and DiskWala/TeraBox links.
    """
    if not text:
        return ""
    cleaned_lines: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line
        had_tg = bool(TELEGRAM_URL_RE.search(line))
        if had_tg:
            line = TELEGRAM_URL_RE.sub("", line)
        had_mention = bool(MENTION_RE.search(line))
        if had_mention:
            line = MENTION_RE.sub("", line)
        modified = had_tg or had_mention
        # Clean stray inline separators/spacing left behind where a link or @handle was removed
        line = re.sub(r"[ \t]{2,}", " ", line).strip()
        if modified:
            line = re.sub(r"^[\s:;,\-–—|•·~]+|[\s:;,\-–—|•·~]+$", "", line).strip()
            if not line:
                continue
            if not re.search(r"[A-Za-z0-9\u0900-\u097F]", line):
                continue
            if DANGLING_PROMO_LINE_RE.match(line):
                continue
        elif DANGLING_PROMO_LINE_RE.match(line) and re.search(r"[:\-–—|]\s*$", line):
            continue
        cleaned_lines.append(line)

    result = "\n".join(cleaned_lines)
    result = re.sub(r"\n{3,}", "\n\n", result).strip()
    return result


def append_backup_channels(
    text: str,
    backup1: str | None = None,
    backup2: str | None = None,
) -> str:
    """Append Backup Channel 1 and Backup Channel 2 links to every forwarded post."""
    b1 = BACKUP_CHANNEL_1 if backup1 is None else normalize_backup_channel_url(backup1)
    b2 = BACKUP_CHANNEL_2 if backup2 is None else normalize_backup_channel_url(backup2)
    base = (text or "").strip()
    footer_lines: list[str] = []
    if b1 and b1 not in base:
        footer_lines.append(f"Join Backup Channel 1: {b1}")
    if b2 and b2 not in base:
        footer_lines.append(f"Join Backup Channel 2: {b2}")
    if not footer_lines:
        return base
    footer = "\n".join(footer_lines)
    return f"{base}\n\n{footer}".strip() if base else footer


def is_diskwala_url(url: str) -> bool:
    return bool(DISKWALA_URL_RE.search(url or ""))


def is_terabox_url(url: str) -> bool:
    return bool(TERABOX_URL_RE.search(url or ""))


def filter_convertible_urls(urls: list[str], has_terabox_bot: bool) -> list[str]:
    """Keep only DiskWala links (and TeraBox links when a TeraBox->DiskWala bot is set).
    Ignores t.me promo links, @usernames, and photo/text-only posts without a DiskWala link.
    """
    matched: list[str] = []
    for u in urls:
        if is_diskwala_url(u) or (has_terabox_bot and is_terabox_url(u)):
            matched.append(u)
    return matched


def split_urls_by_bot(
    urls: list[str], has_diskwala_bot: bool, has_terabox_bot: bool
) -> tuple[list[str], list[str]]:
    """Return (diskwala_urls, terabox_urls) based on URL domain and active bots."""
    diskwala_urls: list[str] = []
    terabox_urls: list[str] = []
    for u in urls:
        if is_terabox_url(u):
            if has_terabox_bot:
                terabox_urls.append(u)
            elif has_diskwala_bot:
                diskwala_urls.append(u)
        else:
            if has_diskwala_bot:
                diskwala_urls.append(u)
            elif has_terabox_bot:
                terabox_urls.append(u)
    return diskwala_urls, terabox_urls


def build_subscription_status_url() -> str | None:
    if not (USER_UID and FIREBASE_PROJECT_ID and FIRESTORE_DATABASE_ID):
        return None
    proj = urllib.parse.quote(FIREBASE_PROJECT_ID, safe="")
    db_id = urllib.parse.quote(FIRESTORE_DATABASE_ID, safe="")
    uid = urllib.parse.quote(USER_UID, safe="")
    return (
        f"https://firestore.googleapis.com/v1/projects/{proj}"
        f"/databases/{db_id}/documents/subscription_status/{uid}"
    )


def parse_firestore_status_payload(
    payload: dict, now_ms: int | None = None
) -> dict:
    """Parse a Firestore REST document from /subscription_status/{USER_UID}."""
    fields = payload.get("fields") or {}
    raw_status = (fields.get("planStatus") or {}).get("stringValue", "")
    plan_status = str(raw_status).strip().lower() or "unknown"

    expiry_field = fields.get("expiryTimestamp") or {}
    expiry_ms: int | None = None
    if "integerValue" in expiry_field:
        try:
            expiry_ms = int(expiry_field["integerValue"])
        except (TypeError, ValueError):
            expiry_ms = None
    elif "doubleValue" in expiry_field:
        try:
            expiry_ms = int(float(expiry_field["doubleValue"]))
        except (TypeError, ValueError):
            expiry_ms = None

    current_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    expired = plan_status == "expired" or (
        expiry_ms is not None and current_ms >= expiry_ms
    )
    return {
        "planStatus": plan_status,
        "expiryTimestamp": expiry_ms,
        "expired": expired,
    }


def fetch_subscription_status_sync() -> tuple[str, dict | None, str | None]:
    url = build_subscription_status_url()
    if not url:
        return "unconfigured", None, None
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "TeleFlowWorker/1.0"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw_body = resp.read().decode("utf-8")
        payload = json.loads(raw_body)
        return "ok", parse_firestore_status_payload(payload), None
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return (
                "missing",
                None,
                "subscription_status doc missing; tap Update & Start Worker in TeleFlow Cloud.",
            )
        return "error", None, f"HTTP {exc.code} reading subscription_status"
    except Exception as exc:
        return "error", None, str(exc)


CONVERTER_BOT = normalize_bot_username(RAW_CONVERTER_BOT)
TERABOX_CONVERTER_BOT = normalize_bot_username(RAW_TERABOX_CONVERTER_BOT)
BACKUP_CHANNEL_1 = normalize_backup_channel_url(RAW_BACKUP_CHANNEL_1)
BACKUP_CHANNEL_2 = normalize_backup_channel_url(RAW_BACKUP_CHANNEL_2)
SOURCE_SPECS = [
    ("source1", RAW_SOURCE_CHANNEL, normalize_peer_value(RAW_SOURCE_CHANNEL)),
    ("source2", RAW_SOURCE_CHANNEL_2, normalize_peer_value(RAW_SOURCE_CHANNEL_2)),
    ("source3", RAW_SOURCE_CHANNEL_3, normalize_peer_value(RAW_SOURCE_CHANNEL_3)),
    ("source4", RAW_SOURCE_CHANNEL_4, normalize_peer_value(RAW_SOURCE_CHANNEL_4)),
    ("source5", RAW_SOURCE_CHANNEL_5, normalize_peer_value(RAW_SOURCE_CHANNEL_5)),
    ("source6", RAW_SOURCE_CHANNEL_6, normalize_peer_value(RAW_SOURCE_CHANNEL_6)),
    ("source7", RAW_SOURCE_CHANNEL_7, normalize_peer_value(RAW_SOURCE_CHANNEL_7)),
    ("source8", RAW_SOURCE_CHANNEL_8, normalize_peer_value(RAW_SOURCE_CHANNEL_8)),
    ("source9", RAW_SOURCE_CHANNEL_9, normalize_peer_value(RAW_SOURCE_CHANNEL_9)),
    ("source10", RAW_SOURCE_CHANNEL_10, normalize_peer_value(RAW_SOURCE_CHANNEL_10)),
]
SOURCE_PEER = SOURCE_SPECS[0][2]
SOURCE_PEER_2 = SOURCE_SPECS[1][2]
SOURCE_ROUTES = load_source_routes(RAW_SOURCE_ROUTES)
ACTIVE_TARGETS = load_active_targets(RAW_TARGETS)

SUBSCRIPTION_STATE: dict = {
    "enabled": bool(USER_UID and FIREBASE_PROJECT_ID and FIRESTORE_DATABASE_ID),
    "expired": False,
    "planStatus": "unknown",
}

RUNTIME_STATS: dict = {
    "status": "starting",
    "startedAt": utc_now_iso(),
    "connectedAs": None,
    "subscriptionCheckEnabled": SUBSCRIPTION_STATE["enabled"],
    "subscriptionStatus": "unconfigured" if not SUBSCRIPTION_STATE["enabled"] else "pending",
    "subscriptionExpiresAt": None,
    "subscriptionCheckedAt": None,
    "subscriptionExpired": False,
    "sourceChannelInput": RAW_SOURCE_CHANNEL,
    "sourceChannel2Input": RAW_SOURCE_CHANNEL_2,
    "sourceResolvedId": None,
    "sourceTitle": None,
    "sources": [],
    "customRouteCount": len(SOURCE_ROUTES),
    "sourceLatestMsgId": None,
    "lastPollAt": None,
    "converterBot": f"@{CONVERTER_BOT}" if CONVERTER_BOT else None,
    "converterBotId": None,
    "converterResolved": False,
    "teraboxConverterBot": f"@{TERABOX_CONVERTER_BOT}" if TERABOX_CONVERTER_BOT else None,
    "teraboxConverterBotId": None,
    "teraboxConverterResolved": False,
    "backupChannel1Set": bool(BACKUP_CHANNEL_1),
    "backupChannel2Set": bool(BACKUP_CHANNEL_2),
    "activeTargets": len(ACTIVE_TARGETS),
    "resolvedTargets": [],
    "postsSeen": 0,
    "postsSkippedNoLink": 0,
    "postsSentToBot": 0,
    "postsConverted": 0,
    "postsForwarded": 0,
    "lastPostAt": None,
    "lastBotReplyAt": None,
    "lastBotReplyPreview": None,
    "lastForwardedAt": None,
    "lastError": None,
    "recentEvents": deque(maxlen=20),
}


# ---------------------------------------------------------------------------
# Lightweight HTTP Health & Diagnostics Server (Render free Web Service)
# ---------------------------------------------------------------------------
MEDIA_TEMP_DIR = os.path.join(tempfile.gettempdir(), "teleflow_media")
os.makedirs(MEDIA_TEMP_DIR, exist_ok=True)


def clear_orphan_temp_files() -> None:
    try:
        for entry in os.listdir(MEDIA_TEMP_DIR):
            path = os.path.join(MEDIA_TEMP_DIR, entry)
            if os.path.isfile(path):
                try:
                    os.remove(path)
                except OSError:
                    pass
    except OSError:
        pass


class HealthHandler(BaseHTTPRequestHandler):
    def send_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type")

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_cors_headers()
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_cors_headers()
        self.end_headers()

    def do_GET(self):
        with STATS_LOCK:
            snapshot = {
                **RUNTIME_STATS,
                "recentEvents": list(RUNTIME_STATS["recentEvents"]),
            }
        payload = json.dumps(snapshot, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_cors_headers()
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args):
        return  # Keep logs clean


def start_health_server():
    server = ThreadingHTTPServer(("0.0.0.0", PORT), HealthHandler)
    logger.info("Health server listening on port %s", PORT)
    server.serve_forever()


# ---------------------------------------------------------------------------
# Queue-Based Converter Bridge (supports DiskWala + TeraBox->DiskWala bots)
# ---------------------------------------------------------------------------
converter_lock = asyncio.Lock()
converter_reply_queues: dict[str, asyncio.Queue] = {
    "diskwala": asyncio.Queue(),
    "terabox": asyncio.Queue(),
}
tracked_bot_ids: dict[str, set[int]] = {
    "diskwala": set(),
    "terabox": set(),
}


def all_tracked_converter_ids() -> set[int]:
    return tracked_bot_ids["diskwala"] | tracked_bot_ids["terabox"]


def drain_queue(q: asyncio.Queue) -> None:
    while not q.empty():
        try:
            q.get_nowait()
        except asyncio.QueueEmpty:
            break


async def wait_for_converter_reply(
    min_msg_id: int,
    timeout_seconds: float = 35.0,
    client: TelegramClient | None = None,
    converter_entity=None,
    bot_key: str = "diskwala",
    bot_username: str = "",
) -> tuple[str, list[str], bool]:
    """Wait on the bot reply queue (with direct get_messages polling fallback)."""
    queue = converter_reply_queues[bot_key]
    label = bot_username or CONVERTER_BOT or bot_key
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    tracked_transient_ids: set[int] = set()
    last_text = ""
    last_urls: list[str] = []

    def inspect_reply(kind: str, reply_msg) -> tuple[bool, str, list[str]]:
        nonlocal last_text, last_urls, deadline
        msg_id = getattr(reply_msg, "id", 0)
        if kind == "new" and msg_id <= min_msg_id:
            return False, "", []
        if kind == "edit" and msg_id <= min_msg_id and msg_id not in tracked_transient_ids:
            return False, "", []

        reply_text, reply_urls = extract_text_and_urls(reply_msg)
        RUNTIME_STATS["lastBotReplyAt"] = utc_now_iso()
        RUNTIME_STATS["lastBotReplyPreview"] = (reply_text or "")[:160]

        if is_transient_bot_status(reply_text, reply_urls):
            tracked_transient_ids.add(msg_id)
            record_event(
                f"Bot @{label} status ({kind}): {(reply_text or '<empty>')[:80]}"
            )
            return False, "", []

        last_text = reply_text
        last_urls = reply_urls
        if reply_urls:
            return True, reply_text, reply_urls

        deadline = min(deadline, loop.time() + 4.0)
        return False, "", []

    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        wait_slice = min(remaining, 3.0) if (client and converter_entity) else remaining
        try:
            kind, reply_msg = await asyncio.wait_for(
                queue.get(), timeout=wait_slice
            )
            done, r_text, r_urls = inspect_reply(kind, reply_msg)
            if done:
                return r_text, r_urls, True
        except asyncio.TimeoutError:
            if client and converter_entity:
                try:
                    polled = await client.get_messages(
                        converter_entity, min_id=min_msg_id, limit=5
                    )
                    for reply_msg in sorted(polled, key=lambda m: getattr(m, "id", 0)):
                        if getattr(reply_msg, "out", False):
                            continue
                        done, r_text, r_urls = inspect_reply("poll", reply_msg)
                        if done:
                            return r_text, r_urls, True
                except Exception as poll_exc:
                    logger.debug("Bot poll fallback error (%s): %s", label, poll_exc)

    return last_text, last_urls, bool(last_text)


async def send_and_wait_bot(
    client: TelegramClient,
    converter_entity,
    payload_text: str,
    timeout_seconds: float = 35.0,
    bot_key: str = "diskwala",
    bot_username: str = "",
) -> tuple[str, list[str], bool]:
    label = bot_username or CONVERTER_BOT or bot_key
    drain_queue(converter_reply_queues[bot_key])
    sent_msg = await client.send_message(
        converter_entity,
        payload_text,
        link_preview=False,
    )
    RUNTIME_STATS["postsSentToBot"] += 1
    record_event(f"Sent to @{label} (msg_id={sent_msg.id}): {payload_text[:80]}")
    return await wait_for_converter_reply(
        sent_msg.id,
        timeout_seconds=timeout_seconds,
        client=client,
        converter_entity=converter_entity,
        bot_key=bot_key,
        bot_username=label,
    )


async def convert_via_bot(
    client: TelegramClient,
    converter_entity,
    original_text: str,
    urls: list[str],
    bot_key: str = "diskwala",
    bot_username: str = "",
    allow_full_text_fallback: bool = True,
) -> tuple[str, bool]:
    label = bot_username or (TERABOX_CONVERTER_BOT if bot_key == "terabox" else CONVERTER_BOT)
    if not converter_entity:
        record_event(f"Skipping conversion: @{label or bot_key} not resolved.")
        return original_text, False
    if not urls:
        return original_text, False

    async with converter_lock:
        try:
            normalized_urls = [ensure_url_scheme(u) for u in urls]
            url_payload = "\n".join(normalized_urls)
            reply_text, reply_urls, ok = await send_and_wait_bot(
                client,
                converter_entity,
                url_payload,
                timeout_seconds=35.0,
                bot_key=bot_key,
                bot_username=label,
            )
            if ok and reply_urls:
                final_text = apply_converted_reply(
                    original_text, urls, reply_text, reply_urls
                )
                return final_text, True

            if (
                allow_full_text_fallback
                and original_text.strip()
                and original_text.strip() != url_payload.strip()
            ):
                record_event(
                    f"No URL from @{label} on Pass 1; retrying with full post text..."
                )
                reply_text2, reply_urls2, ok2 = await send_and_wait_bot(
                    client,
                    converter_entity,
                    original_text,
                    timeout_seconds=30.0,
                    bot_key=bot_key,
                    bot_username=label,
                )
                if ok2 and reply_urls2:
                    final_text2 = apply_converted_reply(
                        original_text, urls, reply_text2, reply_urls2
                    )
                    return final_text2, True
                if ok2 and reply_text2 and not original_text.strip():
                    return reply_text2, True

            if ok and reply_text and allow_full_text_fallback and not original_text.strip():
                return reply_text, True

            RUNTIME_STATS["lastError"] = (
                f"Converter @{label} returned no converted URL."
            )
            record_event(
                f"WARNING: @{label} returned no converted URL; forwarding original links."
            )
        except FloodWaitError as exc:
            RUNTIME_STATS["lastError"] = f"FloodWait {exc.seconds}s on @{label}"
            record_event(f"FloodWait ({exc.seconds}s) while messaging @{label}.")
            await asyncio.sleep(min(exc.seconds, 30))
        except Exception as exc:
            RUNTIME_STATS["lastError"] = f"Converter @{label}: {exc}"
            record_event(f"Converter @{label} error: {exc}")

    return original_text, False


async def resolve_peer_safe(client: TelegramClient, peer: int | str, label: str):
    if peer is None:
        return None
    attempts: list[int | str] = []
    for candidate in [peer]:
        if candidate not in attempts:
            attempts.append(candidate)
    if isinstance(peer, int):
        s = str(peer)
        extra: list[int] = []
        if s.startswith("-100100") and len(s) >= 15 and s[7:].isdigit():
            extra.extend([int(f"-100{s[7:]}"), int(s[7:])])
        elif s.startswith("-100") and s[4:].isdigit():
            extra.append(int(s[4:]))
        elif s.startswith("100") and len(s) >= 11:
            extra.extend([-peer, int(s[3:])])
        elif peer > 0:
            extra.append(int(f"-100{peer}"))
        for c in extra:
            if c not in attempts:
                attempts.append(c)

    last_exc = None
    for candidate in attempts:
        try:
            return await client.get_entity(candidate)
        except Exception as exc:
            last_exc = exc

    logger.warning("Could not resolve %s (%s): %s", label, peer, last_exc)
    if label == "SOURCE_CHANNEL":
        RUNTIME_STATS["lastError"] = (
            "Make sure this Telegram account has joined the source channel"
        )
    elif label == "CONVERTER_BOT":
        RUNTIME_STATS["lastError"] = (
            f"Could not reach converter bot (@{CONVERTER_BOT}). "
            "Open Telegram on your connected account and send /start once."
        )
    else:
        RUNTIME_STATS["lastError"] = (
            f"Could not access {label} ({peer}). "
            "Make sure this Telegram account is an Admin with post permission."
        )
    return None


def apply_trial_branding(text: str, has_file: bool) -> str:
    if SUBSCRIPTION_STATE.get("planStatus") != "trial":
        return text
    clean = text or ""
    if "Auto-Forwarded 24/7 via TeleFlow Cloud" in clean:
        return clean
    if not clean.strip():
        return TRIAL_PROMO_FOOTER.lstrip() if has_file else ""
    return f"{clean}{TRIAL_PROMO_FOOTER}"


async def send_to_target(
    client: TelegramClient,
    dest_entity,
    dest_label: str,
    downloaded_path: str | None,
    final_text: str,
) -> bool:
    has_file = bool(downloaded_path and os.path.exists(downloaded_path))
    if not has_file and not (final_text or "").strip():
        record_event(f"Skipping empty post -> {dest_label} (no media or text)")
        return False
    final_text = apply_trial_branding(final_text, has_file)
    try:
        if has_file:
            if len(final_text) <= 1024:
                await client.send_file(
                    dest_entity,
                    file=downloaded_path,
                    caption=final_text,
                )
            else:
                await client.send_file(
                    dest_entity,
                    file=downloaded_path,
                    caption="",
                )
                await client.send_message(dest_entity, final_text, link_preview=True)
        elif final_text:
            await client.send_message(dest_entity, final_text, link_preview=True)
        else:
            record_event(f"Skipping empty post -> {dest_label} (no media or text)")
            return False
        return True
    except MediaCaptionTooLongError:
        if has_file:
            await client.send_file(dest_entity, file=downloaded_path, caption="")
        if final_text:
            await client.send_message(dest_entity, final_text, link_preview=True)
        return True
    except FloodWaitError as exc:
        logger.warning("FloodWait %ss sending to %s; waiting...", exc.seconds, dest_label)
        await asyncio.sleep(min(exc.seconds, 30))
        try:
            if has_file:
                if len(final_text) <= 1024:
                    await client.send_file(
                        dest_entity,
                        file=downloaded_path,
                        caption=final_text,
                    )
                else:
                    await client.send_file(
                        dest_entity,
                        file=downloaded_path,
                        caption="",
                    )
                    await client.send_message(dest_entity, final_text, link_preview=True)
            elif final_text:
                await client.send_message(dest_entity, final_text, link_preview=True)
            else:
                return False
            return True
        except Exception as retry_exc:
            RUNTIME_STATS["lastError"] = f"Retry failed -> {dest_label}: {retry_exc}"
            record_event(f"Retry failed -> {dest_label}: {retry_exc}")
            return False
    except Exception as exc:
        RUNTIME_STATS["lastError"] = f"Send -> {dest_label}: {exc}"
        record_event(f"Failed routing -> {dest_label}: {exc}")
        return False


async def hold_health_server_on_error(message: str) -> None:
    RUNTIME_STATS["status"] = "error"
    RUNTIME_STATS["lastError"] = message
    record_event(f"FATAL: {message}")
    logger.error("Keeping health server online to report error: %s", message)
    await asyncio.Event().wait()


async def main():
    Thread(target=start_health_server, daemon=True).start()

    try:
        if not RAW_API_ID or not RAW_API_ID.isdigit():
            raise RuntimeError("API_ID env var is missing or not a valid number.")
        api_id = int(RAW_API_ID)
        if not API_HASH:
            raise RuntimeError("API_HASH env var is missing.")
        if not SESSION_STRING:
            raise RuntimeError("SESSION_STRING env var is missing. Generate it in TeleFlow Cloud.")
        if not any(peer is not None for _k, _raw, peer in SOURCE_SPECS):
            raise RuntimeError("No valid SOURCE_CHANNEL env var configured.")

        client = TelegramClient(StringSession(SESSION_STRING), api_id, API_HASH)
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError(
                "SESSION_STRING is invalid or expired. Regenerate it in TeleFlow Cloud."
            )

        me = await client.get_me()
    except Exception as exc:
        await hold_health_server_on_error(str(exc))
        return

    RUNTIME_STATS["connectedAs"] = f"{me.first_name or ''} (id={me.id})".strip()
    record_event(f"Connected as {RUNTIME_STATS['connectedAs']}")

    # Warm entity cache so StringSession can resolve numeric -100... channel IDs
    try:
        dialogs = await client.get_dialogs(limit=250)
        record_event(f"Loaded {len(dialogs)} dialogs into entity cache.")
    except Exception as exc:
        logger.warning("get_dialogs warning (continuing): %s", exc)

    # Build source channel registry (supports up to 10 sources + per-source custom routes)
    sources: list[dict] = []
    seen_source_peers: set[int | str] = set()
    for skey, sraw, speer in SOURCE_SPECS:
        if speer is None or speer in seen_source_peers:
            continue
        seen_source_peers.add(speer)
        sources.append(
            {
                "key": skey,
                "raw": sraw,
                "peer": speer,
                "entity": None,
                "resolvedId": None,
                "title": None,
                "matchIds": peer_match_candidates(speer),
                "lastSeenMsgId": 0,
            }
        )

    resolved_targets: list[dict] = []

    def get_routed_targets_for_source(source_key: str) -> list[dict]:
        if source_key not in SOURCE_ROUTES:
            return list(resolved_targets)
        allowed_ids = SOURCE_ROUTES[source_key]
        if not allowed_ids:
            return []
        matched: list[dict] = []
        for t in resolved_targets:
            t_match = t.get("matchIds") or peer_match_candidates(t["peer"])
            if t_match & allowed_ids:
                matched.append(t)
        return matched

    def refresh_source_stats() -> None:
        RUNTIME_STATS["sources"] = [
            {
                "key": s["key"],
                "input": s["raw"],
                "resolvedId": s["resolvedId"],
                "title": s["title"],
                "lastSeenMsgId": s["lastSeenMsgId"],
                "routeMode": "custom" if s["key"] in SOURCE_ROUTES else "all",
                "routedTargets": len(get_routed_targets_for_source(s["key"])),
            }
            for s in sources
        ]
        if sources:
            first = sources[0]
            RUNTIME_STATS["sourceResolvedId"] = first["resolvedId"]
            RUNTIME_STATS["sourceTitle"] = first["title"]

    for s in sources:
        entity = await resolve_peer_safe(client, s["peer"], "SOURCE_CHANNEL")
        if entity is not None:
            resolved_id = get_peer_id(entity)
            s["entity"] = entity
            s["resolvedId"] = resolved_id
            s["title"] = getattr(entity, "title", None) or getattr(
                entity, "username", str(resolved_id)
            )
            s["matchIds"] |= peer_match_candidates(resolved_id)
            record_event(
                f"Watching {s['key']}: {s['title']} ({resolved_id})"
            )
        else:
            record_event(
                f"WARNING: Could not resolve {s['key']} ({s['raw']}). "
                "Make sure this Telegram account has joined the source channel."
            )
    refresh_source_stats()

    # Resolve DiskWala + optional TeraBox->DiskWala converter bots
    bot_entities: dict[str, object | None] = {"diskwala": None, "terabox": None}
    bot_usernames: dict[str, str] = {
        "diskwala": CONVERTER_BOT,
        "terabox": TERABOX_CONVERTER_BOT,
    }

    async def ensure_bot_resolved(bot_key: str):
        if bot_entities[bot_key] is not None:
            return bot_entities[bot_key]
        uname = bot_usernames[bot_key]
        if not uname:
            return None
        resolved = await resolve_peer_safe(client, uname, "CONVERTER_BOT")
        if resolved is not None:
            bot_entities[bot_key] = resolved
            bot_peer_id = get_peer_id(resolved)
            tracked_bot_ids[bot_key].add(bot_peer_id)
            tracked_bot_ids[bot_key].add(getattr(resolved, "id", bot_peer_id))
            if bot_key == "diskwala":
                RUNTIME_STATS["converterBotId"] = bot_peer_id
                RUNTIME_STATS["converterResolved"] = True
            else:
                RUNTIME_STATS["teraboxConverterBotId"] = bot_peer_id
                RUNTIME_STATS["teraboxConverterResolved"] = True
            record_event(f"Converter bot ({bot_key}) ready: @{uname} (id={bot_peer_id})")
        return resolved

    for bkey in ("diskwala", "terabox"):
        uname = bot_usernames[bkey]
        if not uname:
            continue
        resolved = await ensure_bot_resolved(bkey)
        if resolved is None:
            record_event(
                f"WARNING: Could not resolve converter bot @{uname}. "
                "Open Telegram and press /start on the bot once."
            )

    @client.on(events.NewMessage(incoming=True))
    async def on_converter_new_message(event):
        for bkey in ("diskwala", "terabox"):
            ids = tracked_bot_ids[bkey]
            if ids and (event.chat_id in ids or event.sender_id in ids):
                await converter_reply_queues[bkey].put(("new", event.message))

    @client.on(events.MessageEdited(incoming=True))
    async def on_converter_edited_message(event):
        for bkey in ("diskwala", "terabox"):
            ids = tracked_bot_ids[bkey]
            if ids and (event.chat_id in ids or event.sender_id in ids):
                await converter_reply_queues[bkey].put(("edit", event.message))

    # Resolve active target channels
    target_match_ids: set[int | str] = set()
    for t in ACTIVE_TARGETS:
        entity = await resolve_peer_safe(client, t["peer"], f"target:{t['name']}")
        resolved_targets.append({**t, "entity": entity})
        if entity is not None:
            target_match_ids |= peer_match_candidates(get_peer_id(entity))
        RUNTIME_STATS["resolvedTargets"].append(
            {
                "name": t["name"],
                "channelId": t["rawId"],
                "resolved": entity is not None,
            }
        )
        if entity is None:
            record_event(
                f"WARNING: Could not resolve target '{t['name']}' ({t['rawId']}). "
                "Ensure this account is an Admin/Member with post permission."
            )

    if not resolved_targets:
        record_event("WARNING: No active target channels in TARGET_CHANNELS_JSON.")

    # Update target matchIds with resolved peer IDs & refresh per-source routed counts
    for t in resolved_targets:
        if t["entity"] is not None:
            t["matchIds"] = (t.get("matchIds") or set()) | peer_match_candidates(
                get_peer_id(t["entity"])
            )
    refresh_source_stats()

    processed_keys: set[tuple[str, int]] = set()
    processed_order: deque[tuple[str, int]] = deque(maxlen=10000)

    def mark_processed(source_key: str, msg_id: int) -> bool:
        key = (source_key, msg_id)
        if key in processed_keys:
            return False
        if len(processed_order) >= 10000:
            evicted = processed_order.popleft()
            processed_keys.discard(evicted)
        processed_order.append(key)
        processed_keys.add(key)
        return True

    # Lightweight strict-FIFO ID queue: holds up to 5,000 pending posts using only
    # tiny (src, msg_id, chat_id, via) tuples (~<100 KB per 1,000 posts) instead of
    # full Telethon Message objects/media, keeping Render Free Tier (512 MB RAM) flat.
    MAX_QUEUE_SIZE = 5000
    post_queue: asyncio.Queue = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)
    clear_orphan_temp_files()
    RUNTIME_STATS["queueSize"] = 0

    def enqueue_source_message(
        src: dict, msg, chat_id: int | str | None, via: str = "push"
    ) -> bool:
        msg_id = getattr(msg, "id", 0)
        if not msg_id:
            return True
        if (src["key"], msg_id) in processed_keys:
            return True
        if post_queue.full():
            record_event(
                f"WARNING: Queue full ({MAX_QUEUE_SIZE}) — pausing enqueue at {src['key']} msg_id={msg_id}; will retry on next poll."
            )
            return False
        mark_processed(src["key"], msg_id)
        if msg_id > src["lastSeenMsgId"]:
            src["lastSeenMsgId"] = msg_id
            if src["key"] == "source1":
                RUNTIME_STATS["sourceLatestMsgId"] = msg_id
            refresh_source_stats()
        try:
            post_queue.put_nowait((src, msg_id, chat_id, via))
            qsize = post_queue.qsize()
            RUNTIME_STATS["queueSize"] = qsize
            if qsize == 2 or qsize % 25 == 0:
                record_event(
                    f"Burst queue active: {qsize} post(s) waiting in line (strict 1-by-1 FIFO)."
                )
            return True
        except asyncio.QueueFull:
            processed_keys.discard((src["key"], msg_id))
            record_event(
                f"WARNING: Queue full ({MAX_QUEUE_SIZE}) — deferred {src['key']} msg_id={msg_id}."
            )
            return False

    async def process_source_message(
        src: dict, msg, chat_id: int | str | None, via: str = "push"
    ) -> None:
        msg_id = getattr(msg, "id", 0)
        if not msg_id:
            return

        RUNTIME_STATS["postsSeen"] += 1
        RUNTIME_STATS["lastPostAt"] = utc_now_iso()

        if SUBSCRIPTION_STATE["expired"]:
            record_event(
                f"Subscription expired — skipped {src['key']} msg_id={msg_id}."
            )
            return

        routed_targets = get_routed_targets_for_source(src["key"])
        if not routed_targets:
            record_event(
                f"Skipped {src['key']} msg_id={msg_id} (no active target channels routed to this source)."
            )
            return

        original_text, urls = extract_text_and_urls(msg)
        eligible_urls = filter_convertible_urls(
            urls, has_terabox_bot=bool(bot_usernames["terabox"])
        )
        if not eligible_urls:
            RUNTIME_STATS["postsSkippedNoLink"] += 1
            record_event(
                f"Skipped {src['key']} msg_id={msg_id} (no DiskWala link — photo/text/username-only post ignored)."
            )
            return

        # Strip all source Telegram channel links & @usernames before conversion/forwarding
        original_text = strip_telegram_links_and_mentions(original_text)

        record_event(
            f"{src['key']} msg_id={msg_id} via={via} (chat={chat_id}, urls={len(eligible_urls)}/{len(urls)}, media={is_sendable_media(msg)}, targets={len(routed_targets)})"
        )

        # Lazily resolve configured converter bots if startup resolution missed them
        diskwala_entity = await ensure_bot_resolved("diskwala")
        terabox_entity = await ensure_bot_resolved("terabox")

        diskwala_urls, terabox_urls = split_urls_by_bot(
            eligible_urls,
            has_diskwala_bot=bool(bot_usernames["diskwala"]),
            has_terabox_bot=bool(bot_usernames["terabox"]),
        )
        mixed_bots = bool(diskwala_urls and terabox_urls)
        converted_text = original_text
        was_converted = False

        if terabox_urls and terabox_entity is not None:
            converted_text, ok_tb = await convert_via_bot(
                client,
                terabox_entity,
                converted_text,
                terabox_urls,
                bot_key="terabox",
                bot_username=bot_usernames["terabox"],
                allow_full_text_fallback=not mixed_bots,
            )
            if ok_tb:
                was_converted = True
                record_event(
                    f"Converted {len(terabox_urls)} TeraBox link(s) via @{bot_usernames['terabox']}"
                )

        if diskwala_urls and diskwala_entity is not None:
            converted_text, ok_dw = await convert_via_bot(
                client,
                diskwala_entity,
                converted_text,
                diskwala_urls,
                bot_key="diskwala",
                bot_username=bot_usernames["diskwala"],
                allow_full_text_fallback=not mixed_bots,
            )
            if ok_dw:
                was_converted = True
                record_event(
                    f"Converted {len(diskwala_urls)} DiskWala/other link(s) via @{bot_usernames['diskwala']}"
                )

        if was_converted:
            RUNTIME_STATS["postsConverted"] += 1

        # Guarantee zero Telegram links or @usernames leak from either source or converter bot,
        # then always append Backup Channel 1 & Backup Channel 2 links.
        converted_text = strip_telegram_links_and_mentions(converted_text)
        converted_text = append_backup_channels(converted_text)

        downloaded_path: str | None = None
        sent_any = False
        try:
            if is_sendable_media(msg):
                try:
                    downloaded_path = await client.download_media(msg, file=MEDIA_TEMP_DIR)
                    if downloaded_path:
                        record_event(
                            f"Downloaded media for {src['key']} msg_id={msg_id}: {os.path.basename(downloaded_path)}"
                        )
                    else:
                        record_event(
                            f"WARNING: Media download returned empty for {src['key']} msg_id={msg_id}; sending text only if present."
                        )
                except Exception as dl_exc:
                    RUNTIME_STATS["lastError"] = f"Media download failed: {dl_exc}"
                    record_event(
                        f"WARNING: Could not download media for {src['key']} msg_id={msg_id}: {dl_exc}"
                    )

            send_index = 0
            for target in routed_targets:
                dest_entity = target["entity"]
                if dest_entity is None:
                    dest_entity = await resolve_peer_safe(
                        client, target["peer"], f"target:{target['name']}"
                    )
                    target["entity"] = dest_entity
                    if dest_entity is not None:
                        target_match_ids |= peer_match_candidates(get_peer_id(dest_entity))
                dest_label = f"{target['name']} ({target['rawId']})"
                if dest_entity is None:
                    record_event(f"Skipping unresolved target {dest_label}")
                    continue

                if send_index > 0:
                    await asyncio.sleep(2)
                send_index += 1

                ok = await send_to_target(
                    client, dest_entity, dest_label, downloaded_path, converted_text
                )
                if ok:
                    sent_any = True
                    RUNTIME_STATS["postsForwarded"] += 1
                    record_event(f"Sent {src['key']} msg_id={msg_id} -> {dest_label}")
        finally:
            if downloaded_path and os.path.exists(downloaded_path):
                try:
                    os.remove(downloaded_path)
                    record_event(
                        f"Cleaned up temp file: {os.path.basename(downloaded_path)}"
                    )
                except OSError as rm_exc:
                    logger.warning(
                        "Failed deleting temp file %s: %s", downloaded_path, rm_exc
                    )
            clear_orphan_temp_files()
            gc.collect()

        if sent_any:
            RUNTIME_STATS["lastForwardedAt"] = utc_now_iso()

    async def run_post_queue() -> None:
        while True:
            src, msg_id, chat_id, via = await post_queue.get()
            RUNTIME_STATS["queueSize"] = post_queue.qsize()
            msg = None
            try:
                if src["entity"] is None:
                    ent = await resolve_peer_safe(client, src["peer"], "SOURCE_CHANNEL")
                    if ent is not None:
                        resolved_id = get_peer_id(ent)
                        src["entity"] = ent
                        src["resolvedId"] = resolved_id
                        src["title"] = getattr(ent, "title", None) or str(resolved_id)
                        src["matchIds"] |= peer_match_candidates(resolved_id)
                        refresh_source_stats()
                if src["entity"] is None:
                    record_event(
                        f"WARNING: Could not resolve {src['key']} to fetch msg_id={msg_id}; skipping."
                    )
                    continue

                # Fetch strictly ONE message fresh right before processing (keeps RAM flat)
                try:
                    msg = await client.get_messages(src["entity"], ids=msg_id)
                except FloodWaitError as fw_exc:
                    wait_s = min(int(getattr(fw_exc, "seconds", 10)) + 2, 120)
                    record_event(
                        f"Telegram FloodWait fetching {src['key']} msg_id={msg_id}; waiting {wait_s}s."
                    )
                    await asyncio.sleep(wait_s)
                    msg = await client.get_messages(src["entity"], ids=msg_id)

                if msg is None:
                    record_event(
                        f"Skipped {src['key']} msg_id={msg_id} (deleted before processing)."
                    )
                    continue

                await process_source_message(src, msg, chat_id, via=via)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                RUNTIME_STATS["lastError"] = f"Post processing error: {exc}"
                record_event(
                    f"WARNING: Error handling {src['key']} msg_id={msg_id}: {exc}"
                )
            finally:
                msg = None
                clear_orphan_temp_files()
                gc.collect()
                post_queue.task_done()
                RUNTIME_STATS["queueSize"] = post_queue.qsize()
            # Breather after file cleanup & GC keeps RAM flat and avoids Telegram FloodWait
            await asyncio.sleep(1.5)

    @client.on(events.NewMessage())
    async def on_source_post(event):
        chat_id = event.chat_id
        # Never loop on our own bot messages
        if chat_id in all_tracked_converter_ids():
            return
        matched_src = None
        for src in sources:
            if chat_id in src["matchIds"]:
                matched_src = src
                break
        if matched_src is None:
            for src in sources:
                if isinstance(src["peer"], str):
                    chat = await event.get_chat()
                    uname = (getattr(chat, "username", "") or "").lower()
                    if uname == src["peer"].lower():
                        matched_src = src
                        break
        if matched_src is None:
            return
        # Guard against accidentally setting source == target
        if chat_id in target_match_ids and event.out:
            return
        enqueue_source_message(matched_src, event.message, chat_id, via="push")

    async def poll_source_channels() -> None:
        # Initialize cursors at the latest existing post so we don't replay history
        for src in sources:
            if src["entity"] is not None:
                try:
                    latest = await client.get_messages(src["entity"], limit=1)
                    if latest:
                        src["lastSeenMsgId"] = latest[0].id
                        if src["key"] == "source1":
                            RUNTIME_STATS["sourceLatestMsgId"] = latest[0].id
                        record_event(
                            f"Polling cursor for {src['key']} set at msg_id={src['lastSeenMsgId']}."
                        )
                except Exception as exc:
                    logger.warning("Initial poll failed for %s: %s", src["key"], exc)
        refresh_source_stats()

        while True:
            await asyncio.sleep(10)
            RUNTIME_STATS["lastPollAt"] = utc_now_iso()
            for src in sources:
                if src["entity"] is None:
                    ent = await resolve_peer_safe(client, src["peer"], "SOURCE_CHANNEL")
                    if ent is None:
                        continue
                    resolved_id = get_peer_id(ent)
                    src["entity"] = ent
                    src["resolvedId"] = resolved_id
                    src["title"] = getattr(ent, "title", None) or str(resolved_id)
                    src["matchIds"] |= peer_match_candidates(resolved_id)
                    refresh_source_stats()
                try:
                    if src["lastSeenMsgId"] == 0:
                        latest = await client.get_messages(src["entity"], limit=1)
                        if latest:
                            src["lastSeenMsgId"] = latest[0].id
                            if src["key"] == "source1":
                                RUNTIME_STATS["sourceLatestMsgId"] = latest[0].id
                            refresh_source_stats()
                        continue
                    for _ in range(50):
                        if post_queue.full():
                            break
                        new_msgs = await client.get_messages(
                            src["entity"],
                            min_id=src["lastSeenMsgId"],
                            limit=100,
                            reverse=True,
                        )
                        if not new_msgs:
                            break
                        batch_count = len(new_msgs)
                        queue_blocked = False
                        advanced = False
                        for msg in new_msgs:
                            m_id = getattr(msg, "id", 0)
                            if m_id > src["lastSeenMsgId"]:
                                if not enqueue_source_message(
                                    src,
                                    msg,
                                    src["resolvedId"] or src["peer"],
                                    via="poll",
                                ):
                                    queue_blocked = True
                                    break
                                advanced = True
                        del new_msgs
                        gc.collect()
                        if queue_blocked or not advanced or batch_count < 100:
                            break
                        await asyncio.sleep(0.2)
                except Exception as exc:
                    logger.warning("Source polling error (%s): %s", src["key"], exc)

    async def refresh_subscription_status(initial: bool = False) -> None:
        if not SUBSCRIPTION_STATE["enabled"]:
            if initial:
                record_event(
                    "Subscription check disabled (USER_UID / FIREBASE_PROJECT_ID / FIRESTORE_DATABASE_ID not set)."
                )
            return

        outcome, data, err = await asyncio.to_thread(fetch_subscription_status_sync)
        RUNTIME_STATS["subscriptionCheckedAt"] = utc_now_iso()

        if outcome == "ok" and data is not None:
            was_expired = SUBSCRIPTION_STATE["expired"]
            is_expired = bool(data["expired"])
            SUBSCRIPTION_STATE["expired"] = is_expired
            SUBSCRIPTION_STATE["planStatus"] = data["planStatus"]
            RUNTIME_STATS["subscriptionStatus"] = data["planStatus"]
            RUNTIME_STATS["subscriptionExpired"] = is_expired
            expiry_ms = data["expiryTimestamp"]
            RUNTIME_STATS["subscriptionExpiresAt"] = (
                datetime.fromtimestamp(expiry_ms / 1000, tz=timezone.utc).isoformat()
                if expiry_ms is not None
                else None
            )
            if is_expired:
                RUNTIME_STATS["status"] = "expired"
                if initial or not was_expired:
                    record_event(
                        f"Subscription expired (planStatus={data['planStatus']}). Forwarding paused until renewed."
                    )
            else:
                if not initial and was_expired:
                    RUNTIME_STATS["status"] = "running"
                    record_event(
                        f"Subscription active again (planStatus={data['planStatus']}). Resuming forwarding."
                    )
                elif initial:
                    record_event(
                        f"Subscription verified (planStatus={data['planStatus']})."
                    )
        elif outcome == "missing":
            RUNTIME_STATS["subscriptionStatus"] = "missing"
            if initial:
                record_event(f"WARNING: {err}")
        elif outcome == "error":
            if initial:
                record_event(f"WARNING: Subscription check error: {err}")
            else:
                logger.warning("Subscription check failed (keeping previous state): %s", err)

    async def monitor_subscription_status() -> None:
        while True:
            await asyncio.sleep(SUBSCRIPTION_CHECK_INTERVAL_SECONDS)
            await refresh_subscription_status(initial=False)

    configured_backups = sum(1 for url in (BACKUP_CHANNEL_1, BACKUP_CHANNEL_2) if url)
    record_event(
        f"Optional backup channel links configured: {configured_backups}/2"
    )
    await refresh_subscription_status(initial=True)
    if not SUBSCRIPTION_STATE["expired"]:
        RUNTIME_STATS["status"] = "running"
    record_event(
        f"Listening on {len(sources)} source channel(s) (push + 10s poll fallback)..."
    )
    queue_task = asyncio.create_task(run_post_queue())
    poll_task = asyncio.create_task(poll_source_channels())
    sub_task = asyncio.create_task(monitor_subscription_status())
    try:
        await client.run_until_disconnected()
    finally:
        queue_task.cancel()
        poll_task.cancel()
        sub_task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
