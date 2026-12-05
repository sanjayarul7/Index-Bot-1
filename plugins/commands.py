import json
import logging
import os
import subprocess
import sys

from pyrogram import Client, enums, filters
from pyrogram.types import Message

import config
from database.forward_db import forward_db
from database.ia_filterdb import filedb
from Script import script
from utils import RESTART_FILE, get_size, temp

logger = logging.getLogger(__name__)


def _is_private_admin(message: Message) -> bool:
    if not message.from_user or message.chat.type != enums.ChatType.PRIVATE:
        return False
    uid = message.from_user.id
    return uid == temp.OWNER or uid in set(temp.ADMINS)


def _is_owner(message: Message) -> bool:
    return bool(message.from_user and message.from_user.id == temp.OWNER)


def _parse_int_arg(message: Message):
    parts = (message.text or "").strip().split(maxsplit=1)
    if len(parts) < 2:
        return None
    raw = parts[1].strip()
    try:
        return int(raw)
    except ValueError:
        return None


@Client.on_message(filters.command("start") & filters.private)
async def start_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    mention = message.from_user.mention if message.from_user else "Admin"
    await message.reply_text(script.START_TXT.format(user=mention))


@Client.on_message(filters.command("help") & filters.private)
async def help_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    txt = script.HELP_TXT + script.ADMIN_HELP_TXT
    await message.reply_text(txt)


@Client.on_message(filters.command("setskip") & filters.private)
async def setskip_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    val = _parse_int_arg(message)
    if val is None or val < 0:
        await message.reply_text("Usage: `/setskip <number>` (0 or greater)")
        return
    temp.CURRENT = val
    await message.reply_text(f"Skip offset set to `{val}`.")


@Client.on_message(filters.command("addadmin") & filters.private)
async def addadmin_cmd(client: Client, message: Message):
    if not _is_owner(message):
        return
    uid = _parse_int_arg(message)
    if uid is None:
        await message.reply_text("Usage: `/addadmin <user_id>`")
        return
    if not config.FORWARD_URI:
        await message.reply_text("`FORWARD_URI` is not configured.")
        return

    ids = await forward_db.add_admin(uid)
    temp.ADMINS = sorted({temp.OWNER, *ids})
    await message.reply_text(f"Added admin `{uid}`.\nTotal admins: `{len(temp.ADMINS)}`")


@Client.on_message(filters.command("rmadmin") & filters.private)
async def rmadmin_cmd(client: Client, message: Message):
    if not _is_owner(message):
        return
    uid = _parse_int_arg(message)
    if uid is None:
        await message.reply_text("Usage: `/rmadmin <user_id>`")
        return
    if uid == temp.OWNER:
        await message.reply_text("Owner cannot be removed.")
        return
    if not config.FORWARD_URI:
        await message.reply_text("`FORWARD_URI` is not configured.")
        return

    ids = await forward_db.remove_admin(uid)
    temp.ADMINS = sorted({temp.OWNER, *ids})
    await message.reply_text(f"Removed admin `{uid}`.\nTotal admins: `{len(temp.ADMINS)}`")


@Client.on_message(filters.command("listadmins") & filters.private)
async def listadmins_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    db_admins = await forward_db.get_admins() if config.FORWARD_URI else []
    all_admins = sorted({temp.OWNER, *db_admins, *temp.ADMINS})
    lines = [f"Owner: `{temp.OWNER}`"]
    for aid in all_admins:
        if aid != temp.OWNER:
            lines.append(f"• `{aid}`")
    await message.reply_text("\n".join(lines))


@Client.on_message(filters.command("addchannel") & filters.private)
async def addchannel_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    cid = _parse_int_arg(message)
    if cid is None:
        await message.reply_text("Usage: `/addchannel <channel_id>`")
        return
    if not config.FORWARD_URI:
        await message.reply_text("`FORWARD_URI` is not configured.")
        return

    ids = await forward_db.add_channel(cid)
    temp.CHANNELS = sorted(ids)
    await message.reply_text(f"Added channel `{cid}`.\nTotal channels: `{len(temp.CHANNELS)}`")


@Client.on_message(filters.command("rmchannel") & filters.private)
async def rmchannel_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    cid = _parse_int_arg(message)
    if cid is None:
        await message.reply_text("Usage: `/rmchannel <channel_id>`")
        return
    if not config.FORWARD_URI:
        await message.reply_text("`FORWARD_URI` is not configured.")
        return

    ids = await forward_db.remove_channel(cid)
    temp.CHANNELS = sorted(ids)
    await message.reply_text(f"Removed channel `{cid}`.\nTotal channels: `{len(temp.CHANNELS)}`")


@Client.on_message(filters.command("listchannels") & filters.private)
async def listchannels_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    channels = await forward_db.get_channels() if config.FORWARD_URI else list(temp.CHANNELS)
    temp.CHANNELS = sorted(channels)
    if not channels:
        await message.reply_text("No channels saved in database.")
        return
    lines = [f"Saved Channels ({len(channels)}):"]
    for ch in channels:
        lines.append(f"• `{ch}`")
    await message.reply_text("\n".join(lines))


@Client.on_message(filters.command("stats") & filters.private)
async def stats_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    rows = await filedb.get_stats()
    total_files = sum(r["files"] for r in rows)
    total_size = sum(r["size"] for r in rows)

    lines = [
        "**File Database Shards:**",
        f"Total Files: `{total_files}`",
        f"Total Used: `{get_size(total_size)}`",
        "",
    ]
    for r in rows:
        lines.append(
            f"DB {r['number']} [{r['status']}]: `{r['files']}` files — "
            f"`{get_size(r['size'])}` / `{get_size(r['limit'])}` (`{r['percent']:.1f}%`)"
        )
    await message.reply_text("\n".join(lines))


@Client.on_message(filters.command("restart") & filters.private)
async def restart_cmd(client: Client, message: Message):
    if not _is_owner(message):
        return
    sent = await message.reply_text("Restarting...")
    try:
        with open(RESTART_FILE, "w") as f:
            json.dump({"chat_id": sent.chat.id, "message_id": sent.id}, f)
    except Exception as e:
        logger.warning(f"Failed writing restart state: {e}")

    os.execv(sys.executable, [sys.executable, *sys.argv])


@Client.on_message(filters.command("update") & filters.private)
async def update_cmd(client: Client, message: Message):
    if not _is_owner(message):
        return
    msg = await message.reply_text("Pulling latest changes...")
    try:
        proc = subprocess.run(
            ["git", "pull"], capture_output=True, text=True, timeout=60
        )
        out = (proc.stdout or proc.stderr or "No output").strip()[-1000:]
        if proc.returncode != 0:
            await msg.edit_text(f"Update failed:\n`{out}`")
            return
        await msg.edit_text(f"Updated:\n`{out}`\n\nRestarting...")
    except Exception as e:
        await msg.edit_text(f"Update error: `{e}`")
        return

    try:
        with open(RESTART_FILE, "w") as f:
            json.dump({"chat_id": msg.chat.id, "message_id": msg.id}, f)
    except Exception:
        pass

    os.execv(sys.executable, [sys.executable, *sys.argv])
