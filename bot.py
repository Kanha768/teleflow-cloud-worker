import asyncio
import json
import logging
import os
import re
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

from telethon import TelegramClient, events
from telethon.sessions import StringSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("teleflow-worker")

# ---------------------------------------------------------------------------
# Environment Variables (automatically injected by TeleFlow Cloud via Render)
# ---------------------------------------------------------------------------
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"].strip()
SESSION_STRING = os.environ["SESSION_STRING"].strip()
SOURCE_CHANNEL = int(os.environ["SOURCE_CHANNEL"].strip())
CONVERTER_BOT = os.environ.get("CONVERTER_BOT", "").strip().lstrip("@")
RAW_TARGETS = os.environ.get("TARGET_CHANNELS_JSON", "[]").strip()
PORT = int(os.environ.get("PORT", "10000"))

URL_REGEX = re.compile(r"https?://\S+", re.IGNORECASE)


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
            ch_id_raw = str(ch.get("channelId", "")).strip()
            if not ch_id_raw:
                continue
            try:
                ch_id = int(ch_id_raw)
            except ValueError:
                logger.warning("Skipping invalid channelId: %s", ch_id_raw)
                continue
            active.append({"name": str(ch.get("name", ch_id)), "channelId": ch_id})
        return active
    except Exception as exc:
        logger.error("Failed parsing TARGET_CHANNELS_JSON: %s", exc)
        return []


ACTIVE_TARGETS = load_active_targets(RAW_TARGETS)


# ---------------------------------------------------------------------------
# Lightweight HTTP Health Server (required for Render free Web Service)
# ---------------------------------------------------------------------------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        payload = json.dumps(
            {
                "status": "running",
                "sourceChannel": SOURCE_CHANNEL,
                "converterBot": f"@{CONVERTER_BOT}" if CONVERTER_BOT else None,
                "activeTargets": len(ACTIVE_TARGETS),
            }
        ).encode("utf-8")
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
# Telegram Link Converter & Multi-Channel Router
# ---------------------------------------------------------------------------
converter_lock = asyncio.Lock()


async def convert_text_via_bot(client: TelegramClient, text: str) -> str:
    if not CONVERTER_BOT or not text or not URL_REGEX.search(text):
        return text

    async with converter_lock:
        try:
            async with client.conversation(CONVERTER_BOT, timeout=25) as conv:
                await conv.send_message(text)
                reply = await conv.get_response()
                if reply and (reply.text or reply.message):
                    return reply.text or reply.message
        except asyncio.TimeoutError:
            logger.warning("Converter bot @%s timed out; using original text.", CONVERTER_BOT)
        except Exception as exc:
            logger.error("Converter bot @%s error: %s", CONVERTER_BOT, exc)
    return text


async def main():
    if not ACTIVE_TARGETS:
        logger.warning("No active target channels found in TARGET_CHANNELS_JSON.")
    else:
        logger.info(
            "Loaded %d active target channel(s): %s",
            len(ACTIVE_TARGETS),
            [f"{t['name']} ({t['channelId']})" for t in ACTIVE_TARGETS],
        )

    Thread(target=start_health_server, daemon=True).start()

    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
    await client.start()
    me = await client.get_me()
    logger.info("Connected to Telegram as %s (id=%s)", me.first_name, me.id)

    @client.on(events.NewMessage(chats=[SOURCE_CHANNEL]))
    async def on_source_post(event):
        msg = event.message
        original_text = msg.text or msg.message or ""
        logger.info("New message %s from source %s", msg.id, SOURCE_CHANNEL)

        converted_text = await convert_text_via_bot(client, original_text)

        for target in ACTIVE_TARGETS:
            dest_id = target["channelId"]
            try:
                if msg.media:
                    await client.send_file(
                        dest_id,
                        file=msg.media,
                        caption=converted_text,
                        formatting_entities=None,
                    )
                elif converted_text:
                    await client.send_message(dest_id, converted_text)
                else:
                    await client.forward_messages(dest_id, msg)
                logger.info("Routed msg %s -> %s (%s)", msg.id, target["name"], dest_id)
            except Exception as exc:
                logger.error(
                    "Failed routing msg %s -> %s (%s): %s",
                    msg.id,
                    target["name"],
                    dest_id,
                    exc,
                )

    logger.info("Listening for new posts in source channel %s...", SOURCE_CHANNEL)
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
