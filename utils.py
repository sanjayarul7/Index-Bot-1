import logging
import re

from pyrogram import enums
from pyrogram.types import BotCommand

import config

logger = logging.getLogger(__name__)

RESTART_FILE = "restart.json"

LINK_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:c/)?([A-Za-z0-9_]+)/(\d+)/?$"
)

MEDIA_ATTRS = (
    enums.MessageMediaType.VIDEO,
    enums.MessageMediaType.DOCUMENT,
    enums.MessageMediaType.AUDIO,
)


class Temp:
    ME = None
    BOT_NAME = "FileIndexBot"
    BOT_USERNAME = ""
    START_TIME = 0.0
    OWNER = 0
    ADMINS = []
    CHANNELS = []
    CURRENT = 0
    INDEXING = False
    CANCEL = False


temp = Temp()


def get_size(size_bytes: int) -> str:
    size = float(max(0, int(size_bytes or 0)))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(size)} {unit}"
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return "0 B"


def fmt_time(seconds: float) -> str:
    sec = max(0, int(seconds))
    days, rem = divmod(sec, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    parts.append(f"{secs}s")
    return " ".join(parts)


def get_media(message):
    if not message or getattr(message, "empty", False) or not getattr(message, "media", None):
        return None
    if message.media not in MEDIA_ATTRS:
        return None
    media = getattr(message, message.media.value, None)
    if not media:
        return None
    media.file_type = message.media.value
    media.caption = getattr(message, "caption", None)
    return media


def should_index(media) -> bool:
    if not media or not getattr(media, "file_id", None):
        return False

    size_bytes = int(getattr(media, "file_size", 0) or 0)
    min_bytes = max(0, int(config.MIN_FILE_SIZE_MB)) * 1024 * 1024
    if min_bytes and size_bytes < min_bytes:
        return False

    raw_name = str(getattr(media, "file_name", "") or "").strip().lower()
    if raw_name and "." in raw_name:
        ext = raw_name.rsplit(".", 1)[-1]
        if ext in config.BLOCKED_EXTENSIONS:
            return False
        if config.ALLOWED_EXTENSIONS and ext not in config.ALLOWED_EXTENSIONS:
            return False

    return True


async def set_commands(bot):
    commands = [
        BotCommand("start", "Start the bot"),
        BotCommand("help", "Show help and commands"),
        BotCommand("index", "Index channel messages top-to-bottom"),
        BotCommand("aindex", "Index range with skip and end ID"),
        BotCommand("setskip", "Set starting message offset"),
        BotCommand("status", "Check current indexing status"),
        BotCommand("forward", "Forward files to channels (keep in DB)"),
        BotCommand("dforward", "Forward files to channels and delete from DB"),
        BotCommand("forwardstop", "Stop active forwarding job"),
        BotCommand("forwardstatus", "Check forwarding job progress"),
        BotCommand("addadmin", "Add an admin user ID"),
        BotCommand("rmadmin", "Remove an admin user ID"),
        BotCommand("listadmins", "List bot admins"),
        BotCommand("addchannel", "Add a channel ID"),
        BotCommand("rmchannel", "Remove a channel ID"),
        BotCommand("listchannels", "List saved channels"),
        BotCommand("stats", "View DB shard usage and stats"),
        BotCommand("restart", "Restart the bot"),
        BotCommand("update", "Pull updates and restart"),
    ]
    try:
        await bot.set_bot_commands(commands)
    except Exception as e:
        logger.warning(f"Failed to set bot commands: {e}")
