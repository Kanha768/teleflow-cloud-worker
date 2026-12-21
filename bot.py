import asyncio
import json
import logging
import os
import re
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("teleflow-worker")

# ---------------------------------------------------------------------------
# Environment Variables (automatically injected by TeleFlow Cloud via Render)
# ---------------------------------------------------------------------------
API_ID = int(os.environ["API_ID"].strip())
API_HASH = os.environ["API_HASH"].strip()
SESSION_STRING = os.environ["SESSION_STRING"].strip()
RAW_SOURCE_CHANNEL = os.environ["SOURCE_CHANNEL"].strip()
RAW_CONVERTER_BOT = os.environ.get("CONVERTER_BOT", "").strip()
RAW_TARGETS = os.environ.get("TARGET_CHANNELS_JSON", "[]").strip()
PORT = int(os.environ.get("PORT", "10000"))

URL_REGEX = re.compile(r"https?://\S+", re.IGNORECASE)
TRANSIENT_BOT_RE = re.compile(
    r"(processing|converting|please wait|generating|fetching|loading|shortening|working on it|wait a (?:sec|second|moment)|⏳|🔄)",
    re.IGNORECASE,
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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
    # Numeric channel/group ID (handle with or without -100 prefix)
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


def is_transient_bot_status(text: str) -> bool:
    cleaned = (text or "").strip()
    if not cleaned:
        return True
    # If the message already contains a URL, treat it as a real response.
    if URL_REGEX.search(cleaned):
        return False
    return bool(TRANSIENT_BOT_RE.search(cleaned)) and len(cleaned) <= 180


def extract_text_and_urls(msg) -> tuple[str, list[str]]:
    text = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
    urls: list[str] = []

    if text:
        urls.extend(URL_REGEX.findall(text))

    for entity in getattr(msg, "entities", None) or []:
        if isinstance(entity, MessageEntityTextUrl) and getattr(entity, "url", None):
            urls.append(entity.url)

    markup = getattr(msg, "reply_markup", None)
    for row in getattr(markup, "rows", None) or []:
        for btn in getattr(row, "buttons", None) or []:
            btn_url = getattr(btn, "url", None)
            if btn_url:
                urls.append(btn_url)

    # Deduplicate while preserving order
    seen: set[str] = set()
    unique_urls: list[str] = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            unique_urls.append(u)

    # Append hidden hyperlink / button URLs if they are not already visible in text
    missing_urls = [u for u in unique_urls if u not in text]
    if missing_urls:
        suffix = "\n".join(missing_urls)
        text = f"{text}\n\n{suffix}".strip() if text else suffix

    return text, unique_urls


def record_event(message: str) -> None:
    logger.info(message)
    RUNTIME_STATS["recentEvents"].appendleft({"at": utc_now_iso(), "msg": message})


CONVERTER_BOT = normalize_bot_username(RAW_CONVERTER_BOT)
SOURCE_PEER = normalize_peer_value(RAW_SOURCE_CHANNEL)
ACTIVE_TARGETS = load_active_targets(RAW_TARGETS)

RUNTIME_STATS: dict = {
    "status": "starting",
    "connectedAs": None,
    "sourceChannelInput": RAW_SOURCE_CHANNEL,
    "sourceResolvedId": None,
    "sourceTitle": None,
    "converterBot": f"@{CONVERTER_BOT}" if CONVERTER_BOT else None,
    "converterResolved": False,
    "activeTargets": len(ACTIVE_TARGETS),
    "resolvedTargets": [],
    "postsSeen": 0,
    "postsConverted": 0,
    "postsForwarded": 0,
    "lastPostAt": None,
    "lastForwardedAt": None,
    "lastError": None,
    "recentEvents": deque(maxlen=15),
}


# ---------------------------------------------------------------------------
# Lightweight HTTP Health & Diagnostics Server (Render free Web Service)
# ---------------------------------------------------------------------------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        snapshot = {
            **RUNTIME_STATS,
            "recentEvents": list(RUNTIME_STATS["recentEvents"]),
        }
        payload = json.dumps(snapshot, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args):
        return  # Keep logs clean


def start_health_server():
    server = HTTPServer(("0.0.0.0", PORT), HealthHandler)
    logger.info("Health server listening on port %s", PORT)
    server.serve_forever()


# ---------------------------------------------------------------------------
# Telegram Entity Resolution, Link Conversion & Multi-Channel Router
# ---------------------------------------------------------------------------
converter_lock = asyncio.Lock()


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
            entity = await client.get_entity(candidate)
            return entity
        except Exception as exc:
            last_exc = exc
    logger.warning("Could not resolve %s (%s): %s", label, peer, last_exc)
    RUNTIME_STATS["lastError"] = f"Resolve {label} ({peer}): {last_exc}"
    return None


async def extract_bot_reply_text(reply_msg) -> str:
    text, _ = extract_text_and_urls(reply_msg)
    return text.strip()


async def convert_via_bot(
    client: TelegramClient,
    converter_entity,
    source_text: str,
    urls: list[str],
    fallback_text: str,
) -> tuple[str, bool]:
    if not converter_entity or not urls:
        return fallback_text, False

    payload_text = source_text or "\n".join(urls)

    async with converter_lock:
        try:
            async with client.conversation(converter_entity, timeout=40) as conv:
                await conv.send_message(payload_text, link_preview=False)
                reply = await conv.get_response(timeout=35)
                reply_text = await extract_bot_reply_text(reply)

                # Many converter bots (like @DiskWalaBot) first reply with
                # "Processing..." and then either edit that message OR send a
                # follow-up message containing the real converted link.
                for _ in range(3):
                    if not is_transient_bot_status(reply_text):
                        break
                    logger.info(
                        "Bot @%s sent transient status (%r); waiting for final link...",
                        CONVERTER_BOT,
                        reply_text[:80],
                    )
                    wait_next = asyncio.create_task(conv.get_response(timeout=30))
                    wait_edit = asyncio.create_task(
                        conv.get_edit(message=reply, timeout=30)
                    )
                    done, pending = await asyncio.wait(
                        {wait_next, wait_edit},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    try:
                        updated_msg = next(iter(done)).result()
                    except Exception:
                        break
                    updated_text = await extract_bot_reply_text(updated_msg)
                    if updated_text:
                        reply = updated_msg
                        reply_text = updated_text

                if reply_text and not is_transient_bot_status(reply_text):
                    return reply_text, True

                record_event(
                    f"Converter @{CONVERTER_BOT} returned no final link; using original text."
                )
        except asyncio.TimeoutError:
            RUNTIME_STATS["lastError"] = f"Converter @{CONVERTER_BOT} timed out"
            record_event(f"Converter @{CONVERTER_BOT} timed out; using original text.")
        except FloodWaitError as exc:
            RUNTIME_STATS["lastError"] = f"FloodWait {exc.seconds}s on @{CONVERTER_BOT}"
            record_event(f"FloodWait ({exc.seconds}s) while messaging @{CONVERTER_BOT}.")
            await asyncio.sleep(min(exc.seconds, 30))
        except Exception as exc:
            RUNTIME_STATS["lastError"] = f"Converter @{CONVERTER_BOT}: {exc}"
            record_event(f"Converter @{CONVERTER_BOT} error: {exc}")

    return fallback_text, False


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
                await client.send_file(dest_entity, file=original_msg.media, caption=final_text[:1024])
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


async def main():
    Thread(target=start_health_server, daemon=True).start()

    if SOURCE_PEER is None:
        RUNTIME_STATS["status"] = "error"
        RUNTIME_STATS["lastError"] = "SOURCE_CHANNEL env var is empty or invalid."
        raise RuntimeError("SOURCE_CHANNEL env var is empty or invalid.")

    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
    await client.connect()
    if not await client.is_user_authorized():
        RUNTIME_STATS["status"] = "error"
        RUNTIME_STATS["lastError"] = (
            "SESSION_STRING is invalid or expired. Regenerate it in TeleFlow Cloud."
        )
        raise RuntimeError(RUNTIME_STATS["lastError"])

    me = await client.get_me()
    RUNTIME_STATS["connectedAs"] = f"{me.first_name or ''} (id={me.id})".strip()
    record_event(f"Connected as {RUNTIME_STATS['connectedAs']}")

    # Warm entity cache so StringSession can resolve numeric -100... channel IDs
    try:
        dialogs = await client.get_dialogs(limit=250)
        record_event(f"Loaded {len(dialogs)} dialogs into entity cache.")
    except Exception as exc:
        logger.warning("get_dialogs warning (continuing): %s", exc)

    # Resolve source channel entity
    source_entity = await resolve_peer_safe(client, SOURCE_PEER, "SOURCE_CHANNEL")
    if source_entity is not None:
        from telethon.utils import get_peer_id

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

    # Resolve converter bot entity
    converter_entity = None
    if CONVERTER_BOT:
        converter_entity = await resolve_peer_safe(client, CONVERTER_BOT, "CONVERTER_BOT")
        RUNTIME_STATS["converterResolved"] = converter_entity is not None
        if converter_entity is not None:
            record_event(f"Converter bot ready: @{CONVERTER_BOT}")
        else:
            record_event(
                f"WARNING: Could not resolve converter bot @{CONVERTER_BOT}. "
                "Open Telegram and press /start on the bot once."
            )

    # Resolve active target channels once at boot (and lazily retry on send)
    resolved_targets: list[dict] = []
    for t in ACTIVE_TARGETS:
        entity = await resolve_peer_safe(client, t["peer"], f"target:{t['name']}")
        resolved_targets.append({**t, "entity": entity})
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

    RUNTIME_STATS["status"] = "running"

    @client.on(events.NewMessage())
    async def on_any_new_message(event):
        chat_id = event.chat_id
        # Compare normalized numeric chat_id against all candidate forms
        if chat_id not in source_match_ids:
            # Also match username if SOURCE_CHANNEL was given as @username
            if isinstance(SOURCE_PEER, str):
                chat = await event.get_chat()
                uname = (getattr(chat, "username", "") or "").lower()
                if uname != SOURCE_PEER.lower():
                    return
            else:
                return

        msg = event.message
        RUNTIME_STATS["postsSeen"] += 1
        RUNTIME_STATS["lastPostAt"] = utc_now_iso()

        original_text, urls = extract_text_and_urls(msg)
        record_event(
            f"Received post msg_id={msg.id} (chat={chat_id}, urls={len(urls)}, media={is_sendable_media(msg)})"
        )

        # Retry resolving converter bot lazily if it failed at startup
        active_converter = converter_entity
        if active_converter is None and CONVERTER_BOT:
            active_converter = await resolve_peer_safe(client, CONVERTER_BOT, "CONVERTER_BOT")
            if active_converter is not None:
                RUNTIME_STATS["converterResolved"] = True

        converted_text, was_converted = await convert_via_bot(
            client, active_converter, original_text, urls, original_text
        )
        if was_converted:
            RUNTIME_STATS["postsConverted"] += 1
            record_event(f"Converted links via @{CONVERTER_BOT} for msg_id={msg.id}")

        sent_any = False
        for target in resolved_targets:
            dest_entity = target["entity"]
            if dest_entity is None:
                dest_entity = await resolve_peer_safe(
                    client, target["peer"], f"target:{target['name']}"
                )
                target["entity"] = dest_entity
            dest_label = f"{target['name']} ({target['rawId']})"
            if dest_entity is None:
                record_event(f"Skipping unresolved target {dest_label}")
                continue
            ok = await send_to_target(client, dest_entity, dest_label, msg, converted_text)
            if ok:
                sent_any = True
                RUNTIME_STATS["postsForwarded"] += 1
                record_event(f"Forwarded msg_id={msg.id} -> {dest_label}")

        if sent_any:
            RUNTIME_STATS["lastForwardedAt"] = utc_now_iso()

    record_event("Listening for new channel posts...")
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
