# 📁 Private File Index & Forward Bot

A private Telegram bot for indexing channel files into two MongoDB shards, searching indexed files in private chat, managing admins/channels dynamically, and forwarding files to target channels with optional database deletion.

## ✨ Features

- **Live, top-to-bottom, and range indexing** with URL stripping, name cleaning, word splitting, and file type/size filtering
- **Two-shard file storage** (`FILE_URI_1` and `FILE_URI_2`) with automatic rollover when Shard 1 reaches `DB_SIZE_LIMIT_MB` or hits storage quota
- **Private-chat search** across both file databases with pagination and direct cached media delivery
- **Non-destructive and destructive forwarding** (`/forward` keeps records in DB; `/dforward` deletes successfully forwarded records from DB), skipping broken `file_id`s and saving checkpoints
- **Dynamic admin and channel management** stored in a dedicated metadata database alongside forwarding checkpoints
- **Admin tools**: database shard stats, job status/stop controls, restart, and self-update from Telegram

## 🤖 Commands

| Command | Who | What |
|---|---|---|
| `/start`, `/help` | owner & admins (private) | Bot status and command reference |
| `/search <query>` | owner & admins (private) | Search indexed files across both file databases |
| `/stats` | owner & admins (private) | File counts, disk/index usage, and status of each file database |
| `/index [link or chat_id]` | owner & admins (private) | Top-to-bottom channel indexing down to message `1` |
| `/aindex <chat_id> <skip> <end_id>` | owner & admins (private) | Range indexing skipping the first `skip` eligible files up to `end_id` |
| `/setskip <n>` | owner & admins (private) | Set starting message offset for `/index` |
| `/status`, `/cancel` | owner & admins (private) | Check live indexing status or cancel an active indexing job |
| `/forward [skip] [id1 id2 ...]` | owner & admins (private) | Forward files to channels without deleting them from the database |
| `/dforward [skip] [id1 id2 ...]` | owner & admins (private) | Forward files to channels and delete successfully sent records from the database |
| `/forwardstop` | owner & admins (private) | Stop an active forwarding job cleanly |
| `/forwardstatus` | owner & admins (private) | Check active or saved forwarding job progress |
| `/addadmin <user_id>`, `/rmadmin <user_id>` | owner (private) | Add or remove a bot admin in the metadata database |
| `/listadmins` | owner & admins (private) | List the owner and saved admins |
| `/addchannel <channel_id>`, `/rmchannel <channel_id>` | owner & admins (private) | Add or remove monitored/target channel IDs in the metadata database |
| `/listchannels` | owner & admins (private) | List saved channel IDs |
| `/update` | owner (private) | Run `git pull` and restart the bot |
| `/restart` | owner (private) | Restart the bot process |

## 🚀 Setup

**Requirements:** Python 3.10+ (3.11 recommended) and MongoDB connection URIs.

```bash
git clone <your-repository-url>
cd <your-repository-folder>
pip install -r requirements.txt
cp .env.example .env
python bot.py
```

Configure environment variables on your server before starting:

| Variable | Required | Description |
|---|---|---|
| `API_ID`, `API_HASH` | yes | Telegram API credentials |
| `BOT_TOKEN` | yes | Telegram bot token |
| `OWNER` | yes | Telegram user ID of the sole bot owner |
| `FILE_URI_1` | yes | MongoDB URI for File Database 1 |
| `FILE_URI_2` | no | MongoDB URI for File Database 2 (rollover shard) |
| `FORWARD_URI` | no | MongoDB URI for forwarding checkpoints plus `admins` and `channels` documents |

Never commit `.env` or secret values to version control.

### Docker

```bash
docker build -t file-index-bot .
docker run -d --env-file .env file-index-bot
```

### Process / Hosting Platforms

A `Procfile` is included. Inject your environment variables in your hosting dashboard and start the worker process.

## 🗄 Storage Architecture

- **Two File Databases (`FILE_URI_1` and `FILE_URI_2`):** New files write to File Database 1 first. Once it reaches `DB_SIZE_LIMIT_MB` or reports a quota error, new writes roll over to File Database 2. Search and duplicate checks query both databases.
- **Metadata Database (`FORWARD_URI`):** Uses a single collection (`FORWARD_META_COLLECTION`) holding separate documents for the forwarding job state, admin user IDs, and channel IDs.

## 📤 Forwarding

```text
/forward 0 -1001111111111 -1002222222222
/dforward 100 -1001111111111 -1002222222222
```

- `/forward` sends files to target channels and **keeps** records in the file databases.
- `/dforward` sends files to target channels and **deletes** successfully sent records from the file databases.
- Broken or unsendable `file_id` entries are logged to `logs/broken_files.log`, skipped without stopping the job, and never deleted during `/dforward`.
- Target channels are validated for admin and posting rights; inaccessible channels are dropped automatically so remaining channels continue.
- Checkpoints save periodically to `FORWARD_URI`; run `/forward` or `/dforward` with no arguments to resume a stopped job.
- Optional `BLACKLIST_KEYWORDS` or a `blacklist.txt` file (one keyword per line) skips matching names or captions.

## 🔧 Summary of Current Changes

- **Removed third-party branding, credits, and external URLs:** Stripped external project links, community links, and attribution text from the documentation and command replies.
- **Switched to a 3-database design:** Split storage into two file databases (`FILE_URI_1`, `FILE_URI_2`) with rollover and one metadata database (`FORWARD_URI`) storing forwarding jobs, admins, and channels as separate documents in one collection.
- **Restricted access to private owner/admin chat:** Replaced env-based admin/channel lists with a single `OWNER` variable plus dynamic `/addadmin`, `/rmadmin`, `/addchannel`, and `/rmchannel` commands in private chat.
- **Added range indexing and split forwarding:** Added `/aindex <chat_id> <skip> <end_id>` alongside top-to-bottom `/index`, separated non-destructive `/forward` from destructive `/dforward`, and added broken `file_id` skipping and URL/name cleaning.
- **Paused Cloudflare integration:** Kept Cloudflare webhook setup on hold until all four bots are built.
