import asyncio
import logging

from pyrogram import Client, filters
from pyrogram.types import Message

from database.ia_filterdb import DUPLICATE, SAVED, filedb
from utils import get_media, should_index, temp

logger = logging.getLogger(__name__)

_live_lock = asyncio.Lock()


def _is_monitored_channel(message: Message) -> bool:
    if not message.chat:
        return False
    return int(message.chat.id) in set(temp.CHANNELS)


@Client.on_message(filters.channel & (filters.video | filters.document | filters.audio))
async def live_channel_index(client: Client, message: Message):
    if not _is_monitored_channel(message):
        return

    media = get_media(message)
    if not should_index(media):
        return

    async with _live_lock:
        try:
            _, status = await filedb.save_file(media)
            if status == SAVED:
                logger.info(
                    f"Live indexed from {message.chat.id} (msg={message.id}): "
                    f"{getattr(media, 'file_name', '') or getattr(media, 'file_id', '')}"
                )
            elif status == DUPLICATE:
                logger.debug(f"Live index duplicate skipped from {message.chat.id} (msg={message.id})")
        except Exception as e:
            logger.error(f"Live index error on chat {message.chat.id} msg {message.id}: {e}")
