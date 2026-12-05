import asyncio
import json
import logging
import os

from pyrogram import Client, idle
from pyrogram import utils as pyroutils
from pyrogram.errors import FloodWait

import config
from database.forward_db import forward_db
from database.ia_filterdb import filedb
from utils import RESTART_FILE, set_commands, temp

pyroutils.MIN_CHAT_ID = -999999999999
pyroutils.MIN_CHANNEL_ID = -100999999999999

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logging.getLogger("pyrogram").setLevel(logging.WARNING)
logging.getLogger("motor").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)


async def _handle_health(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        await reader.read(1024)
        body = b"OK"
        response = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 2\r\n"
            b"Connection: close\r\n\r\n"
            + body
        )
        writer.write(response)
        await writer.drain()
    except Exception:
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def _start_health_server():
    port = int(os.getenv("PORT", "8000"))
    server = await asyncio.start_server(_handle_health, "0.0.0.0", port)
    logger.info(f"Health check server listening on 0.0.0.0:{port}")
    return server


async def _notify_restart(bot: Client):
    edited = False
    if os.path.exists(RESTART_FILE):
        try:
            with open(RESTART_FILE, "r") as f:
                data = json.load(f)
            os.remove(RESTART_FILE)
            chat_id = data.get("chat_id")
            message_id = data.get("message_id")
            if chat_id and message_id:
                await bot.edit_message_text(chat_id, message_id, "✅ Bot restarted successfully.")
                edited = True
        except Exception as e:
            logger.warning(f"Could not update restart message: {e}")

    if not edited:
        try:
            await bot.send_message(config.OWNER, "✅ Bot restarted successfully.")
        except Exception as e:
            logger.warning(f"Could not send restart message to owner {config.OWNER}: {e}")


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

    health_server = await _start_health_server()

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
    await _notify_restart(bot)

    logger.info(f"{temp.BOT_NAME} (@{temp.BOT_USERNAME}) started.")
    await idle()

    logger.info("Shutting down bot and database connections...")
    health_server.close()
    await health_server.wait_closed()
    await filedb.close()
    await forward_db.close()
    await bot.stop()


if __name__ == "__main__":
    asyncio.run(start_bot())
