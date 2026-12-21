# TeleFlow Cloud Worker

Upload `bot.py`, `requirements.txt`, and `Dockerfile` to a public GitHub repository named `teleflow-cloud-worker`, then paste that repo URL into `githubWorkerRepo` in `src/config/appConfig.ts`.

## Required Environment Variables (Injected automatically by TeleFlow Cloud)
- `API_ID` — Telegram numeric API ID
- `API_HASH` — Telegram API Hash
- `SESSION_STRING` — StringSession generated inside TeleFlow Cloud (GramJS / Telethon compatible)
- `SOURCE_CHANNEL` — Numeric source channel ID (e.g. `-1001234567890`)
- `CONVERTER_BOT` — Link converter bot username (e.g. `@DiskWalaBot`)
- `TARGET_CHANNELS_JSON` — JSON list of `{ "name": "...", "channelId": "-100...", "active": true }`
- `PORT` — Automatically set by Render (default `10000`)

## Render Commands
- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `python bot.py`
