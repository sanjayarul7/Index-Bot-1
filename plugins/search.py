import html
import logging

from pyrogram import Client, enums, filters
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

import config
from database.ia_filterdb import filedb
from utils import get_size, temp

logger = logging.getLogger(__name__)


def _is_private_admin_user(user) -> bool:
    if not user:
        return False
    uid = user.id
    return uid == temp.OWNER or uid in set(temp.ADMINS)


def _is_private_admin(message: Message) -> bool:
    if not message.from_user or message.chat.type != enums.ChatType.PRIVATE:
        return False
    return _is_private_admin_user(message.from_user)


def _build_markup(query: str, files: list[dict], total: int, offset: int, limit: int):
    rows = []

    for idx, doc in enumerate(files, start=offset):
        fid = str(doc.get("file_id") or "")
        if not fid:
            continue
        short_id = fid[-48:]
        label = f"{idx + 1}. {str(doc.get('file_name') or 'File')[:42]} [{get_size(doc.get('file_size') or 0)}]"
        rows.append([InlineKeyboardButton(label, callback_data=f"getfile:{short_id}")])

    nav = []
    if offset > 0:
        prev_offset = max(0, offset - limit)
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"srch:{prev_offset}:{query[:45]}"))
    if offset + len(files) < total:
        next_offset = offset + limit
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"srch:{next_offset}:{query[:45]}"))
    if nav:
        rows.append(nav)

    return InlineKeyboardMarkup(rows) if rows else None


def _format_results(query: str, files: list[dict], total: int, offset: int) -> str:
    start_num = offset + 1 if files else 0
    end_num = offset + len(files)
    lines = [
        f"<b>Search:</b> <code>{html.escape(query)}</code>",
        f"<b>Showing:</b> <code>{start_num}-{end_num}</code> of <code>{total}</code>",
        "",
    ]
    for idx, doc in enumerate(files, start=offset + 1):
        name = html.escape(str(doc.get("file_name") or "Untitled"))
        size = get_size(doc.get("file_size") or 0)
        lines.append(f"{idx}. <b>{name}</b> — <code>{size}</code>")
    return "\n".join(lines)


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

    await callback_query.answer()
    parts = (callback_query.data or "").split(":", 2)
    if len(parts) < 3:
        return

    try:
        offset = max(0, int(parts[1]))
    except ValueError:
        return
    query = parts[2].strip()
    if not query:
        return

    limit = max(1, int(config.RESULTS_PER_PAGE))
    files, total = await filedb.search_files(query, offset=offset, limit=limit)
    if not files:
        await callback_query.answer("No more files on this page.", show_alert=False)
        return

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

    suffix = (callback_query.data or "").split(":", 1)[1].strip()
    if not suffix:
        await callback_query.answer("Invalid file reference.", show_alert=True)
        return

    doc = None
    for shard in filedb.shards:
        if not shard.online:
            continue
        try:
            doc = await shard.col.find_one(
                {"file_id": {"$regex": f"{suffix}$"}},
                {"_id": 0},
            )
            if doc:
                break
        except Exception:
            continue

    if not doc or not doc.get("file_id"):
        await callback_query.answer("File not found in database.", show_alert=True)
        return

    await callback_query.answer("Sending file...")
    caption = doc.get("caption") or f"<b>{html.escape(str(doc.get('file_name') or 'File'))}</b>"
    try:
        await client.send_cached_media(
            chat_id=callback_query.message.chat.id,
            file_id=doc["file_id"],
            caption=caption,
            parse_mode=enums.ParseMode.HTML,
            protect_content=config.PROTECT_CONTENT,
        )
    except Exception as e:
        logger.warning(f"Failed sending cached file: {e}")
        await callback_query.message.reply_text(f"Failed to send file: `{e}`")
