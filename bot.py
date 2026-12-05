import asyncio
import json
import logging
import os

from pyrogram import Client, idle
from pyrogram.errors import FloodWait

import config
from database.forward_db import forward_db
from database.ia_filterdb import filedb
from utils import RESTART_FILE, set_commands, temp

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logging.getLogger("pyrogram").setLevel(logging.WARNING)
logging.getLogger("motor").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)


async def _edit_restart_message(bot: Client):
    if not os.path.exists(RESTART_FILE):
        return
    try:
        with open(RESTART_FILE, "r") as f:
            data = json.load(f)
        os.remove(RESTART_FILE)
        chat_id = data.get("chat_id")
        message_id = data.get("message_id")
        if chat_id and message_id:
            await bot.edit_message_text(chat_id, message_id, "✅ Restarted successfully.")
    except Exception as e:
        logger.warning(f"Could not update restart message: {e}")


async def _load_runtime_meta():
    admins = {config.OWNER}
    channels = set()

    if config.FORWARD_URI:
        meta_ok = await forward_db.init()
        if meta_ok:
            db_admins = await forward_db.get_admins()
            db_channels = await forward_db.get_channels()
            admins.update(db_admins)
            channels.update(db_channels)
        else:
            logger.warning("Forward/meta DB unavailable; falling back to OWNER only.")

    temp.OWNER = config.OWNER
    temp.ADMINS = sorted(admins)
    temp.CHANNELS = sorted(channels)
    logger.info(f"Loaded owner {config.OWNER}, {len(temp.ADMINS)} admins, and {len(temp.CHANNELS)} channels.")


async def start_bot():
    os.makedirs("sessions", exist_ok=True)
    os.makedirs("logs", exist_ok=True)

    bot = Client(
        name="FileIndexBot",
        api_id=config.API_ID,
        api_hash=config.API_HASH,
        bot_token=config.BOT_TOKEN,
        workdir="sessions",
        plugins={"root": "plugins"},
    )

    try:
        await bot.start()
    except FloodWait as fw:
        logger.warning(f"FloodWait on startup: sleeping {fw.value + 1}s")
        await asyncio.sleep(fw.value + 1)
        await bot.start()

    me = await bot.get_me()
    temp.ME = me
    temp.BOT_NAME = me.first_name or "FileIndexBot"
    temp.BOT_USERNAME = me.username or ""

    await filedb.init()
    await _load_runtime_meta()
    await set_commands(bot)
    await _edit_restart_message(bot)

    logger.info(f"{temp.BOT_NAME} (@{temp.BOT_USERNAME}) started.")
    await idle()

    logger.info("Shutting down bot and database connections...")
    await filedb.close()
    await forward_db.close()
    await bot.stop()


if __name__ == "__main__":
    asyncio.run(start_bot())
