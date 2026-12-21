import asyncio
import json
import logging
import os
import re
import sys
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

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
RAW_CONVERTER_BOT = os.environ.get("CONVERTER_BOT", "").strip()
RAW_TARGETS = os.environ.get("TARGET_CHANNELS_JSON", "[]").strip()
PORT = int(os.environ.get("PORT", "10000") or "10000")

# Matches full http(s) URLs, t.me links, and bare domain/path links
# (e.g. diskwala.com/app/abc, teraboxapp.com/s/123, www.example.com/x)
URL_REGEX = re.compile(
    r"(?:https?://\S+|(?:www\.)?(?:t\.me|diskwala\w*\.\w+|terabox\w*\.\w+|1024terabox\.\w+|mdisk\w*\.\w+|pdisk\w*\.\w+|bit\.ly|tinyurl\.com|[a-z0-9-]+\.(?:com|in|net|org|io|co|me|app|link|xyz|site|online|vip|live|pro|click|top))/\S+)",
    re.IGNORECASE,
)

TRANSIENT_BOT_RE = re.compile(
    r"(processing|converting|please wait|generating|fetching|loading|shortening|working on it|wait a (?:sec|second|moment)|⏳|🔄)",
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
        num = int(value)
        if num > 0 and len(value) >= 9:
            return int(f"-100{value}")
        return num
    return value


def peer_match_candidates(peer: int | str) -> set[int | str]:
    candidates: set[int | str] = {peer}
    if isinstance(peer, int):
        s = str(peer)
        if s.startswith("-100"):
            base = s[4:]
            if base.isdigit():
                candidates.add(int(base))
                candidates.add(-int(base))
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
                }
            )
        return active
    except Exception as exc:
        logger.error("Failed parsing TARGET_CHANNELS_JSON: %s", exc)
        return []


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

    # Include hidden hyperlink / inline-button URLs in text if not visibly present
    missing_urls = [u for u in unique_urls if u not in text]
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


def apply_converted_reply(
    original_text: str,
    original_urls: list[str],
    bot_reply_text: str,
    bot_reply_urls: list[str],
) -> str:
    """
    If the converter bot returned the same number of links as we sent (e.g. just
    converted URLs), replace each original URL in-place so the caption/title is
    preserved. Otherwise, use the bot's full formatted reply.
    """
    if bot_reply_urls and len(bot_reply_urls) == len(original_urls) and original_text:
        updated = original_text
        for old_url, new_url in zip(original_urls, bot_reply_urls):
            updated = updated.replace(old_url, new_url)
        if updated != original_text:
            return updated
    return bot_reply_text


def record_event(message: str) -> None:
    logger.info(message)
    RUNTIME_STATS["recentEvents"].appendleft({"at": utc_now_iso(), "msg": message})


CONVERTER_BOT = normalize_bot_username(RAW_CONVERTER_BOT)
SOURCE_PEER = normalize_peer_value(RAW_SOURCE_CHANNEL)
ACTIVE_TARGETS = load_active_targets(RAW_TARGETS)

RUNTIME_STATS: dict = {
    "status": "starting",
    "startedAt": utc_now_iso(),
    "connectedAs": None,
    "sourceChannelInput": RAW_SOURCE_CHANNEL,
    "sourceResolvedId": None,
    "sourceTitle": None,
    "sourceLatestMsgId": None,
    "lastPollAt": None,
    "converterBot": f"@{CONVERTER_BOT}" if CONVERTER_BOT else None,
    "converterBotId": None,
    "converterResolved": False,
    "activeTargets": len(ACTIVE_TARGETS),
    "resolvedTargets": [],
    "postsSeen": 0,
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
class HealthHandler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def do_GET(self):
        snapshot = {
            **RUNTIME_STATS,
            "recentEvents": list(RUNTIME_STATS["recentEvents"]),
        }
        payload = json.dumps(snapshot, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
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
# Queue-Based Converter Bridge (Replaces fragile client.conversation)
# ---------------------------------------------------------------------------
converter_lock = asyncio.Lock()
converter_reply_queue: asyncio.Queue = asyncio.Queue()
tracked_converter_ids: set[int] = set()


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
) -> tuple[str, list[str], bool]:
    """Wait on the bot reply queue (with direct get_messages polling fallback)."""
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
                f"Bot @{CONVERTER_BOT} status ({kind}): {(reply_text or '<empty>')[:80]}"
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
                converter_reply_queue.get(), timeout=wait_slice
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
                    logger.debug("Bot poll fallback error: %s", poll_exc)

    return last_text, last_urls, bool(last_text)


async def send_and_wait_bot(
    client: TelegramClient,
    converter_entity,
    payload_text: str,
    timeout_seconds: float = 35.0,
) -> tuple[str, list[str], bool]:
    drain_queue(converter_reply_queue)
    sent_msg = await client.send_message(
        converter_entity,
        payload_text,
        link_preview=False,
    )
    RUNTIME_STATS["postsSentToBot"] += 1
    record_event(f"Sent to @{CONVERTER_BOT} (msg_id={sent_msg.id}): {payload_text[:80]}")
    return await wait_for_converter_reply(
        sent_msg.id,
        timeout_seconds=timeout_seconds,
        client=client,
        converter_entity=converter_entity,
    )


async def convert_via_bot(
    client: TelegramClient,
    converter_entity,
    original_text: str,
    urls: list[str],
) -> tuple[str, bool]:
    if not converter_entity:
        record_event(f"Skipping conversion: CONVERTER_BOT (@{CONVERTER_BOT}) not resolved.")
        return original_text, False
    if not urls:
        return original_text, False

    async with converter_lock:
        try:
            # Pass 1: Send clean normalized URLs directly (works with @DiskWalaBot,
            # TeraBox, MDisk, and link shortener bots that choke on long captions).
            normalized_urls = [ensure_url_scheme(u) for u in urls]
            url_payload = "\n".join(normalized_urls)
            reply_text, reply_urls, ok = await send_and_wait_bot(
                client, converter_entity, url_payload, timeout_seconds=35.0
            )
            if ok and reply_urls:
                final_text = apply_converted_reply(
                    original_text, urls, reply_text, reply_urls
                )
                return final_text, True

            # Pass 2: If Pass 1 produced no URLs, retry by sending the full post text
            # (some converter bots expect full caption formatting).
            if original_text.strip() and original_text.strip() != url_payload.strip():
                record_event(
                    f"No URL from @{CONVERTER_BOT} on Pass 1; retrying with full post text..."
                )
                reply_text2, reply_urls2, ok2 = await send_and_wait_bot(
                    client, converter_entity, original_text, timeout_seconds=30.0
                )
                if ok2 and reply_urls2:
                    final_text2 = apply_converted_reply(
                        original_text, urls, reply_text2, reply_urls2
                    )
                    return final_text2, True
                if ok2 and reply_text2:
                    return reply_text2, True

            if ok and reply_text:
                return reply_text, True

            RUNTIME_STATS["lastError"] = (
                f"Converter @{CONVERTER_BOT} returned no converted URL."
            )
            record_event(
                f"WARNING: @{CONVERTER_BOT} returned no converted URL; forwarding original post."
            )
        except FloodWaitError as exc:
            RUNTIME_STATS["lastError"] = f"FloodWait {exc.seconds}s on @{CONVERTER_BOT}"
            record_event(f"FloodWait ({exc.seconds}s) while messaging @{CONVERTER_BOT}.")
            await asyncio.sleep(min(exc.seconds, 30))
        except Exception as exc:
            RUNTIME_STATS["lastError"] = f"Converter @{CONVERTER_BOT}: {exc}"
            record_event(f"Converter @{CONVERTER_BOT} error: {exc}")

    return original_text, False


async def resolve_peer_safe(client: TelegramClient, peer: int | str, label: str):
    if peer is None:
        return None
    attempts = [peer]
    if isinstance(peer, int):
        s = str(peer)
        if s.startswith("-100") and s[4:].isdigit():
            attempts.append(int(s[4:]))
        elif peer > 0:
            attempts.append(int(f"-100{peer}"))

    last_exc = None
    for candidate in attempts:
        try:
            return await client.get_entity(candidate)
        except Exception as exc:
            last_exc = exc
    logger.warning("Could not resolve %s (%s): %s", label, peer, last_exc)
    RUNTIME_STATS["lastError"] = f"Resolve {label} ({peer}): {last_exc}"
    return None


async def send_to_target(
    client: TelegramClient,
    dest_entity,
    dest_label: str,
    original_msg,
    final_text: str,
) -> bool:
    has_media = is_sendable_media(original_msg)
    try:
        if has_media:
            if len(final_text) <= 1024:
                await client.send_file(
                    dest_entity,
                    file=original_msg.media,
                    caption=final_text,
                    formatting_entities=None,
                )
            else:
                await client.send_file(
                    dest_entity,
                    file=original_msg.media,
                    caption="",
                )
                await client.send_message(dest_entity, final_text, link_preview=True)
        elif final_text:
            await client.send_message(dest_entity, final_text, link_preview=True)
        else:
            await client.forward_messages(dest_entity, original_msg)
        return True
    except MediaCaptionTooLongError:
        await client.send_file(dest_entity, file=original_msg.media, caption="")
        if final_text:
            await client.send_message(dest_entity, final_text, link_preview=True)
        return True
    except FloodWaitError as exc:
        logger.warning("FloodWait %ss sending to %s; waiting...", exc.seconds, dest_label)
        await asyncio.sleep(min(exc.seconds, 30))
        try:
            if has_media:
                await client.send_file(
                    dest_entity,
                    file=original_msg.media,
                    caption=final_text[:1024],
                )
            elif final_text:
                await client.send_message(dest_entity, final_text, link_preview=True)
            else:
                await client.forward_messages(dest_entity, original_msg)
            return True
        except Exception as retry_exc:
            RUNTIME_STATS["lastError"] = f"Retry failed -> {dest_label}: {retry_exc}"
            record_event(f"Retry failed -> {dest_label}: {retry_exc}")
            return False
    except Exception as exc:
        RUNTIME_STATS["lastError"] = f"Forward -> {dest_label}: {exc}"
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
        if SOURCE_PEER is None:
            raise RuntimeError("SOURCE_CHANNEL env var is empty or invalid.")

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

    # Resolve source channel
    source_entity = await resolve_peer_safe(client, SOURCE_PEER, "SOURCE_CHANNEL")
    if source_entity is not None:
        resolved_source_id = get_peer_id(source_entity)
        RUNTIME_STATS["sourceResolvedId"] = resolved_source_id
        RUNTIME_STATS["sourceTitle"] = getattr(source_entity, "title", None) or getattr(
            source_entity, "username", str(resolved_source_id)
        )
        source_match_ids = peer_match_candidates(resolved_source_id) | peer_match_candidates(
            SOURCE_PEER
        )
        record_event(
            f"Watching source channel: {RUNTIME_STATS['sourceTitle']} ({resolved_source_id})"
        )
    else:
        source_match_ids = peer_match_candidates(SOURCE_PEER)
        record_event(
            f"WARNING: Could not resolve SOURCE_CHANNEL={RAW_SOURCE_CHANNEL}. "
            "Make sure this Telegram account has joined the source channel."
        )

    # Resolve converter bot and register dedicated NewMessage + MessageEdited hooks
    converter_entity = None
    if CONVERTER_BOT:
        converter_entity = await resolve_peer_safe(client, CONVERTER_BOT, "CONVERTER_BOT")
        if converter_entity is not None:
            bot_peer_id = get_peer_id(converter_entity)
            tracked_converter_ids.add(bot_peer_id)
            tracked_converter_ids.add(getattr(converter_entity, "id", bot_peer_id))
            RUNTIME_STATS["converterBotId"] = bot_peer_id
            RUNTIME_STATS["converterResolved"] = True
            record_event(f"Converter bot ready: @{CONVERTER_BOT} (id={bot_peer_id})")
        else:
            record_event(
                f"WARNING: Could not resolve converter bot @{CONVERTER_BOT}. "
                "Open Telegram and press /start on the bot once."
            )

    @client.on(events.NewMessage(incoming=True))
    async def on_converter_new_message(event):
        if not tracked_converter_ids:
            return
        if event.chat_id in tracked_converter_ids or event.sender_id in tracked_converter_ids:
            await converter_reply_queue.put(("new", event.message))

    @client.on(events.MessageEdited(incoming=True))
    async def on_converter_edited_message(event):
        if not tracked_converter_ids:
            return
        if event.chat_id in tracked_converter_ids or event.sender_id in tracked_converter_ids:
            await converter_reply_queue.put(("edit", event.message))

    # Resolve active target channels
    resolved_targets: list[dict] = []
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

    processed_msg_ids: set[int] = set()
    processed_order: deque[int] = deque(maxlen=500)
    last_seen_msg_id = 0

    def mark_processed(msg_id: int) -> bool:
        if msg_id in processed_msg_ids:
            return False
        if len(processed_order) >= 500:
            evicted = processed_order.popleft()
            processed_msg_ids.discard(evicted)
        processed_order.append(msg_id)
        processed_msg_ids.add(msg_id)
        return True

    async def process_source_message(msg, chat_id: int | str | None, via: str = "push") -> None:
        nonlocal converter_entity, last_seen_msg_id
        msg_id = getattr(msg, "id", 0)
        if not msg_id or not mark_processed(msg_id):
            return
        if msg_id > last_seen_msg_id:
            last_seen_msg_id = msg_id
            RUNTIME_STATS["sourceLatestMsgId"] = last_seen_msg_id

        RUNTIME_STATS["postsSeen"] += 1
        RUNTIME_STATS["lastPostAt"] = utc_now_iso()

        original_text, urls = extract_text_and_urls(msg)
        record_event(
            f"Source post msg_id={msg_id} via={via} (chat={chat_id}, urls={len(urls)}, media={is_sendable_media(msg)})"
        )

        # Retry resolving converter bot lazily if it failed at startup
        if converter_entity is None and CONVERTER_BOT:
            resolved_bot = await resolve_peer_safe(client, CONVERTER_BOT, "CONVERTER_BOT")
            if resolved_bot is not None:
                converter_entity = resolved_bot
                bot_peer_id = get_peer_id(converter_entity)
                tracked_converter_ids.add(bot_peer_id)
                tracked_converter_ids.add(getattr(converter_entity, "id", bot_peer_id))
                RUNTIME_STATS["converterBotId"] = bot_peer_id
                RUNTIME_STATS["converterResolved"] = True
                record_event(f"Lazily resolved converter bot @{CONVERTER_BOT} (id={bot_peer_id})")

        converted_text, was_converted = await convert_via_bot(
            client, converter_entity, original_text, urls
        )
        if was_converted:
            RUNTIME_STATS["postsConverted"] += 1
            record_event(f"Converted post msg_id={msg_id} via @{CONVERTER_BOT}")

        sent_any = False
        for target in resolved_targets:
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
            ok = await send_to_target(client, dest_entity, dest_label, msg, converted_text)
            if ok:
                sent_any = True
                RUNTIME_STATS["postsForwarded"] += 1
                record_event(f"Forwarded msg_id={msg_id} -> {dest_label}")

        if sent_any:
            RUNTIME_STATS["lastForwardedAt"] = utc_now_iso()

    @client.on(events.NewMessage())
    async def on_source_post(event):
        chat_id = event.chat_id
        # Never loop on our own bot messages or target channels
        if chat_id in tracked_converter_ids:
            return
        if chat_id not in source_match_ids:
            if isinstance(SOURCE_PEER, str):
                chat = await event.get_chat()
                uname = (getattr(chat, "username", "") or "").lower()
                if uname != SOURCE_PEER.lower():
                    return
            else:
                return
        # Guard against accidentally setting source == target
        if chat_id in target_match_ids and event.out:
            return
        await process_source_message(event.message, chat_id, via="push")

    async def poll_source_channel() -> None:
        nonlocal source_entity, last_seen_msg_id
        # Initialize cursor at the latest existing post so we don't replay old history
        if source_entity is not None:
            try:
                latest = await client.get_messages(source_entity, limit=1)
                if latest:
                    last_seen_msg_id = latest[0].id
                    RUNTIME_STATS["sourceLatestMsgId"] = last_seen_msg_id
                    record_event(
                        f"Polling cursor set at msg_id={last_seen_msg_id} (10s fallback active)."
                    )
            except Exception as exc:
                logger.warning("Initial source poll failed: %s", exc)

        while True:
            await asyncio.sleep(10)
            RUNTIME_STATS["lastPollAt"] = utc_now_iso()
            if source_entity is None:
                source_entity = await resolve_peer_safe(client, SOURCE_PEER, "SOURCE_CHANNEL")
                if source_entity is None:
                    continue
                resolved_source_id = get_peer_id(source_entity)
                RUNTIME_STATS["sourceResolvedId"] = resolved_source_id
                RUNTIME_STATS["sourceTitle"] = getattr(source_entity, "title", None) or str(
                    resolved_source_id
                )
                source_match_ids.update(peer_match_candidates(resolved_source_id))
            try:
                if last_seen_msg_id == 0:
                    latest = await client.get_messages(source_entity, limit=1)
                    if latest:
                        last_seen_msg_id = latest[0].id
                        RUNTIME_STATS["sourceLatestMsgId"] = last_seen_msg_id
                    continue
                new_msgs = await client.get_messages(
                    source_entity, min_id=last_seen_msg_id, limit=20
                )
                for msg in sorted(new_msgs, key=lambda m: getattr(m, "id", 0)):
                    if getattr(msg, "id", 0) > last_seen_msg_id:
                        await process_source_message(
                            msg, RUNTIME_STATS.get("sourceResolvedId") or SOURCE_PEER, via="poll"
                        )
            except Exception as exc:
                logger.warning("Source polling error: %s", exc)

    RUNTIME_STATS["status"] = "running"
    record_event("Listening for new channel posts (push + 10s poll fallback)...")
    poll_task = asyncio.create_task(poll_source_channel())
    try:
        await client.run_until_disconnected()
    finally:
        poll_task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
