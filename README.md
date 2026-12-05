# Torrent & Direct-Download Telegram Bot

A Telegram bot that downloads torrents, magnet links and direct HTTP/HTTPS
files, then sends them back to you — splitting or zipping when needed.

## Features

- 🧲 Magnet links, 📎 `.torrent` files, 🔗 direct HTTP/HTTPS links
- 🔍 `/search` — The Pirate Bay search with inline results
- 📊 Live progress (bar, speed, ETA) with a Cancel button
- 📁 Large ZIPs: browse and pick individual files to extract & send
- ✂️ Files over the Telegram upload limit are split into numbered parts
  (with rejoin instructions) instead of failing
- 🔒 Allow-list of Telegram user IDs — **required** (`ALLOWED_USERS`)
- 🖥 Optional local Bot API mode for ~2 GB uploads
  (`USE_LOCAL_API=true`, `LOCAL_API_URL`)

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env
# edit .env: put your BOT_TOKEN and ALLOWED_USERS in it
python bot.py
```

> `libtorrent` is the tricky dependency. On Windows/macOS the pip wheel
> usually works. On Linux, if `pip install libtorrent` fails, install it
> from your distro instead (e.g. `apt install python3-libtorrent`) and
> skip that line in `requirements.txt`.

## Companion script

`magnet_downloader.py` is a small standalone CLI that downloads a magnet
link with `aria2c` (no Telegram involved):

```bash
python magnet_downloader.py "magnet:?xt=urn:btih:..." -d ~/downloads
```

## Configuration

| Variable | Default | Notes |
| --- | --- | --- |
| `BOT_TOKEN` | — | **Required.** Never commit it. |
| `ALLOWED_USERS` | — | **Required.** Comma-separated Telegram user IDs. Empty = bot refuses everyone. |
| `DOWNLOAD_DIR` | `./downloads` | Job folders live here. |
| `USE_LOCAL_API` | `false` | `true` to use a local Bot API server (~2 GB uploads). |
| `LOCAL_API_URL` | `http://localhost:8081/bot` | Local Bot API base URL. |
| `TELEGRAM_PROXY` | — | Proxy for Telegram API calls (also `HTTP_PROXY`/`HTTPS_PROXY`). |
| `GLOBAL_MAX_DOWNLOADS` | `20` | Max concurrent downloads. |
| `MAX_CONCURRENT_PER_USER` | `3` | Max active downloads per user. |
| `MAX_DOWNLOAD_SIZE` | 20 GB | Downloads larger than this are rejected. |
| `MAX_EXTRACT_SIZE` | 10 GB | Max total size of files extracted from a ZIP. |

## Security notes

- `ALLOWED_USERS` is mandatory. The bot downloads arbitrary URLs, so it
  must never be open to everyone.
- Remote filenames (HTTP `Content-Disposition`, torrent names, `.torrent`
  filenames) are sanitized before being written to disk, and ZIP members
  are confined to the extraction directory (Zip-Slip guard).
- Idle ZIP-browse / search sessions expire after 15 minutes so abandoned
  jobs stop counting against the per-user limit.

## License

MIT
