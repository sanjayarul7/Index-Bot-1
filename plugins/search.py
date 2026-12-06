import asyncio
import html
import logging

from pyrogram import Client, enums, filters
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

import config
from database.ia_filterdb import SIZE_IN_NAME, filedb
from utils import get_size, temp

logger = logging.getLogger(__name__)

CALLBACK_MAX_BYTES = 64
_bg_tasks = set()                       # keeps delete timers alive until they finish


async def _delete_later(message, seconds: int):
    await asyncio.sleep(seconds)
    try:
        await message.delete()
    except Exception:
        pass                            # already deleted, or too old


def _is_private_admin_user(user) -> bool:
    if not user:
        return False
    uid = user.id
    return uid == temp.OWNER or uid in set(temp.ADMINS)


def _is_private_admin(message: Message) -> bool:
    if not message.from_user or message.chat.type != enums.ChatType.PRIVATE:
        return False
    return _is_private_admin_user(message.from_user)


def _cb_query(query: str, limit_bytes: int = 45) -> str:
    """Trim by bytes (not characters) so non-ASCII queries still fit Telegram's 64-byte limit."""
    return query.encode("utf-8")[:limit_bytes].decode("utf-8", "ignore")


def _doc_file_id(doc: dict) -> str:
    return str(doc.get("file_id") or doc.get("_id") or "")


def _build_markup(query: str, files: list[dict], total: int, offset: int, limit: int):
    rows = []

    for idx, doc in enumerate(files, start=offset):
        fid = _doc_file_id(doc)
        data = f"getfile:{fid}"
        if not fid or len(data.encode("utf-8")) > CALLBACK_MAX_BYTES:
            continue
        name = str(doc.get("file_name") or "File")
        if SIZE_IN_NAME:
            label = f"{idx + 1}. {name[:52]}"            # the size is already in the name
        else:
            label = f"{idx + 1}. {name[:42]} [{get_size(doc.get('file_size') or 0)}]"
        rows.append([InlineKeyboardButton(label, callback_data=data)])

    nav = []
    q = _cb_query(query)
    if offset > 0:
        prev_offset = max(0, offset - limit)
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"srch:{prev_offset}:{q}"))
    if offset + len(files) < total:
        next_offset = offset + limit
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"srch:{next_offset}:{q}"))
    if nav:
        rows.append(nav)

    return InlineKeyboardMarkup(rows) if rows else None


def _format_results(query: str, files: list[dict], total: int, offset: int) -> str:
    """Header only: the files themselves are the buttons under the message."""
    start_num = offset + 1 if files else 0
    end_num = offset + len(files)
    return (
        f"<b>Search:</b> <code>{html.escape(query)}</code>\n"
        f"<b>Showing:</b> <code>{start_num}-{end_num}</code> of <code>{total}</code>"
    )


@Client.on_message(filters.command("search") & filters.private)
async def search_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return

    parts = (message.text or "").strip().split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.reply_text("Usage: `/search <query>`")
        return

    query = parts[1].strip()
    if len(query) < int(config.MIN_QUERY_LENGTH):
        await message.reply_text(f"Query must be at least `{config.MIN_QUERY_LENGTH}` characters.")
        return

    limit = max(1, int(config.RESULTS_PER_PAGE))
    files, total = await filedb.search_files(query, offset=0, limit=limit)
    if not files:
        await message.reply_text(f"No matching files found for `{query}`.")
        return

    text = _format_results(query, files, total, offset=0)
    markup = _build_markup(query, files, total, offset=0, limit=limit)
    await message.reply_text(
        text,
        parse_mode=enums.ParseMode.HTML,
        reply_markup=markup,
        protect_content=config.PROTECT_CONTENT,
    )


@Client.on_callback_query(filters.regex(r"^srch:"))
async def search_page_cb(client: Client, callback_query: CallbackQuery):
    if not _is_private_admin_user(callback_query.from_user):
        await callback_query.answer("Unauthorized.", show_alert=True)
        return

    parts = (callback_query.data or "").split(":", 2)
    if len(parts) < 3:
        await callback_query.answer()
        return

    try:
        offset = max(0, int(parts[1]))
    except ValueError:
        await callback_query.answer()
        return
    query = parts[2].strip()
    if not query:
        await callback_query.answer()
        return

    limit = max(1, int(config.RESULTS_PER_PAGE))
    files, total = await filedb.search_files(query, offset=offset, limit=limit)
    if not files:
        await callback_query.answer("No more files on this page.")
        return

    await callback_query.answer()                    # a callback can only be answered once
    text = _format_results(query, files, total, offset=offset)
    markup = _build_markup(query, files, total, offset=offset, limit=limit)
    try:
        await callback_query.message.edit_text(
            text,
            parse_mode=enums.ParseMode.HTML,
            reply_markup=markup,
        )
    except Exception as e:
        logger.warning(f"Failed editing search page: {e}")


@Client.on_callback_query(filters.regex(r"^getfile:"))
async def get_file_cb(client: Client, callback_query: CallbackQuery):
    if not _is_private_admin_user(callback_query.from_user):
        await callback_query.answer("Unauthorized.", show_alert=True)
        return

    file_id = (callback_query.data or "").split(":", 1)[1].strip()
    if not file_id:
        await callback_query.answer("Invalid file reference.", show_alert=True)
        return

    doc = await filedb.get_file(file_id)             # exact _id lookup, uses the primary index
    if not doc or not doc.get("file_id"):
        await callback_query.answer("File not found in database.", show_alert=True)
        return

    await callback_query.answer("Sending file...")
    name = str(doc.get("file_name") or "File")[:900]
    caption = f"<blockquote>{html.escape(name)}</blockquote>"      # the file's own caption is not used
    try:
        sent = await client.send_cached_media(
            chat_id=callback_query.message.chat.id,
            file_id=doc["file_id"],
            caption=caption,
            parse_mode=enums.ParseMode.HTML,
            protect_content=config.PROTECT_CONTENT,
        )
    except Exception as e:
        logger.warning(f"Failed sending cached file: {e}")
        await callback_query.message.reply_text(f"Failed to send file: `{e}`")
        return

    delay = int(getattr(config, "AUTO_DELETE_SECONDS", 0) or 0)
    if delay > 0 and sent is not None:
        task = asyncio.create_task(_delete_later(sent, delay))
        _bg_tasks.add(task)
        task.add_done_callback(_bg_tasks.discard)
