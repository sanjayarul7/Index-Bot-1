import asyncio
import logging
import time
from collections import deque

from pyrogram import Client, enums, filters
from pyrogram.errors import FloodWait
from pyrogram.types import Message

import config
from database.forward_db import forward_db
from database.ia_filterdb import build_doc, filedb
from utils import LINK_RE, fmt_time, get_media, should_index, temp

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Tunables
# --------------------------------------------------------------------------- #
CHUNK_SIZE = 200             # Telegram max ids per get_messages call
FETCH_WORKERS = 3            # fetches in flight (results are still consumed in order)
SAVE_BATCH = 500             # docs per Mongo round (1 lookup/shard + 1 insert_many)

START_DELAY = 0.5            # seconds between Telegram call starts (adaptive)
MIN_DELAY = 0.2
MAX_DELAY = 20.0
PENALTY_FACTOR = 1.6         # delay x1.6 on every throttle
RELAX_FACTOR = 0.9           # delay x0.9 after SPEED_UP_AFTER clean calls
SPEED_UP_AFTER = 8
SLOW_CALL = 4.0              # a call this slow = Pyrogram slept through a short FloodWait
FETCH_TIMEOUT = 120
MAX_RETRIES = 5

STATUS_EDIT_INTERVAL = 60    # seconds between status edits
CHECKPOINT_EVERY = CHUNK_SIZE * 5
INDEX_JOB_DOC_ID = "index_job"

# --------------------------------------------------------------------------- #
# State
# --------------------------------------------------------------------------- #
_active_job = None


class IndexJob:
    def __init__(self, chat_id, start_id: int, end_id: int, mode: str, skip_files: int = 0):
        self.chat_id = chat_id
        self.start_id = start_id
        self.end_id = end_id
        self.mode = mode                     # "top_to_bottom" or "range"
        self.skip_files = max(0, int(skip_files))
        self.total = abs(start_id - end_id) + 1
        self.current_id = start_id
        self.checked = 0
        self.saved = 0
        self.duplicates = 0
        self.filtered = 0
        self.no_media = 0
        self.skipped = 0
        self.errors = 0
        self.error_msg = ""
        self.started_at = time.time()
        self.cancel = asyncio.Event()
        self.finished = asyncio.Event()
        self.pace = None


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _is_private_admin(message: Message) -> bool:
    if not message.from_user or message.chat.type != enums.ChatType.PRIVATE:
        return False
    uid = message.from_user.id
    return uid == temp.OWNER or uid in set(temp.ADMINS)


def _forward_info(message):
    """(chat, message_id) of a forwarded message; works with old and new Pyrogram."""
    origin = getattr(message, "forward_origin", None)
    if origin:
        return getattr(origin, "chat", None), getattr(origin, "message_id", None)
    return (
        getattr(message, "forward_from_chat", None),
        getattr(message, "forward_from_message_id", None),
    )


def _parse_link(token: str):
    m = LINK_RE.match(token.strip())
    if not m:
        return None, None
    raw_peer, msg_id = m.group(1), int(m.group(2))
    if "/c/" in token:
        return int(f"-100{raw_peer}"), msg_id
    return raw_peer, msg_id      # public username; Pyrogram resolves it itself


def _parse_target(message: Message, parts: list[str]):
    """(chat_id, top_message_id) from a forwarded reply or a message link."""
    reply = message.reply_to_message
    if reply:
        chat, mid = _forward_info(reply)
        if chat is not None and mid:
            return chat.id, int(mid)
    if len(parts) > 1:
        return _parse_link(parts[1])
    return None, None


def _chunks(start_id: int, end_id: int):
    """Yield lists of <= CHUNK_SIZE ids from start_id towards end_id (either direction)."""
    cur = start_id
    if start_id >= end_id:
        while cur >= end_id:
            low = max(end_id, cur - CHUNK_SIZE + 1)
            yield list(range(cur, low - 1, -1))
            cur = low - 1
    else:
        while cur <= end_id:
            high = min(end_id, cur + CHUNK_SIZE - 1)
            yield list(range(cur, high + 1))
            cur = high + 1


async def _sleep(cancel: asyncio.Event, seconds: float):
    """Sleep that wakes immediately on cancel."""
    try:
        await asyncio.wait_for(cancel.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


async def _save_checkpoint(job: IndexJob, state: str):
    if not config.FORWARD_URI:
        return
    try:
        col = forward_db._collection()
        await col.update_one(
            {"_id": INDEX_JOB_DOC_ID},
            {
                "$set": {
                    "chat_id": str(job.chat_id),
                    "start_id": job.start_id,
                    "end_id": job.end_id,
                    "mode": job.mode,
                    "skip_files": job.skip_files,
                    "skipped": job.skipped,
                    "current_id": job.current_id,
                    "checked": job.checked,
                    "saved": job.saved,
                    "duplicates": job.duplicates,
                    "filtered": job.filtered,
                    "no_media": job.no_media,
                    "errors": job.errors,
                    "status": state,
                }
            },
            upsert=True,
        )
    except Exception as e:
        logger.debug(f"Could not save index checkpoint: {e}")


async def _load_checkpoint(chat_id, mode: str):
    if not config.FORWARD_URI:
        return None
    try:
        col = forward_db._collection()
        doc = await col.find_one({"_id": INDEX_JOB_DOC_ID})
        if not doc or doc.get("status") not in {"running", "cancelled", "failed"}:
            return None
        if str(doc.get("chat_id")) != str(chat_id) or doc.get("mode") != mode:
            return None
        return doc
    except Exception:
        return None


class _Pace:
    """One shared pacer for every Telegram call of a job."""

    def __init__(self, cancel: asyncio.Event):
        self.cancel = cancel
        self.delay = START_DELAY
        self.next_at = 0.0
        self.blocked_until = 0.0
        self.clean = 0
        self.throttles = 0
        self._lock = asyncio.Lock()

    async def gate(self) -> bool:
        """Wait for a call slot. All workers pause together during a FloodWait."""
        while not self.cancel.is_set():
            async with self._lock:
                now = time.monotonic()
                ready = max(self.next_at, self.blocked_until)
                if ready <= now:
                    self.next_at = now + self.delay
                    return True
                wait = ready - now
            await _sleep(self.cancel, min(wait, 1.0))
        return False

    def throttle(self, waited: float = 0.0):
        self.throttles += 1
        self.clean = 0
        self.delay = min(MAX_DELAY, self.delay * PENALTY_FACTOR + waited * 0.05)

    def flood(self, seconds: float):
        self.blocked_until = max(self.blocked_until, time.monotonic() + seconds + 1)
        self.throttle(seconds)

    def ok(self, elapsed: float):
        if elapsed >= SLOW_CALL:
            self.throttle(elapsed)
            return
        self.clean += 1
        if self.clean >= SPEED_UP_AFTER:
            self.clean = 0
            self.delay = max(MIN_DELAY, self.delay * RELAX_FACTOR)


def _format(job: IndexJob, state: str = "Running") -> str:
    elapsed = max(1.0, time.time() - job.started_at)
    rate = job.checked / elapsed
    pct = min(100.0, job.checked / job.total * 100.0) if job.total else 100.0
    lines = [
        f"**Indexing {state} ({job.mode})**",
        f"Chat: `{job.chat_id}`",
        f"Range: `{job.start_id}` -> `{job.end_id}` | Now: `{job.current_id}`",
        f"Progress: `{job.checked}/{job.total}` (`{pct:.1f}%`)",
        f"Saved: `{job.saved}` | Duplicates: `{job.duplicates}`",
        f"Filtered: `{job.filtered}` | Non-media: `{job.no_media}`",
        f"Skipped (offset): `{job.skipped}/{job.skip_files}` | Errors: `{job.errors}`",
        f"Speed: `{rate:.0f} msg/s` | Elapsed: `{fmt_time(elapsed)}`",
    ]
    throttles = job.pace.throttles if job.pace else 0
    if state == "Running":
        eta = (job.total - job.checked) / rate if rate > 0 else 0
        lines.append(f"ETA: `{fmt_time(eta)}` | Throttles: `{throttles}`")
    else:
        lines.append(f"Throttles: `{throttles}`")
    if job.error_msg:
        lines.append(f"Reason: `{job.error_msg}`")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Pipeline: ordered fetch -> filter/build docs -> batched save
# --------------------------------------------------------------------------- #
async def _fetch(client: Client, job: IndexJob, ids: list[int], pace: _Pace):
    errors = 0
    while errors < MAX_RETRIES:
        if not await pace.gate():
            return None
        started = time.monotonic()
        try:
            msgs = await asyncio.wait_for(
                client.get_messages(job.chat_id, ids), timeout=FETCH_TIMEOUT
            )
        except FloodWait as e:
            logger.warning(f"FloodWait {e.value}s (delay now {pace.delay:.2f}s)")
            pace.flood(e.value)          # gate() makes every worker wait
            continue
        except Exception as e:
            errors += 1
            logger.warning(f"get_messages failed ({errors}/{MAX_RETRIES}): {e}")
            await _sleep(job.cancel, 2 * errors)
            continue

        pace.ok(time.monotonic() - started)
        if msgs is None:
            return []
        return msgs if isinstance(msgs, list) else [msgs]
    return None


async def _produce(client: Client, job: IndexJob, pace: _Pace, save_q: asyncio.Queue):
    pending = deque()            # (ids, fetch_task), consumed strictly in order
    buffer: list[dict] = []
    last_ckpt_checked = 0

    async def drain_one():
        nonlocal buffer, last_ckpt_checked
        ids, task = pending.popleft()
        msgs = await task
        job.checked += len(ids)
        job.current_id = ids[-1]

        if job.checked - last_ckpt_checked >= CHECKPOINT_EVERY:
            last_ckpt_checked = job.checked
            await _save_checkpoint(job, "running")

        if msgs is None:
            if not job.cancel.is_set():
                job.errors += len(ids)
            return

        for m in msgs:
            media = get_media(m)
            if media is None:
                job.no_media += 1
                continue
            if not should_index(media):
                job.filtered += 1
                continue
            if job.skipped < job.skip_files:     # ordered, so this is deterministic
                job.skipped += 1
                continue
            doc = build_doc(media)
            if doc is None:
                job.errors += 1
                continue
            buffer.append(doc)

        if len(buffer) >= SAVE_BATCH:
            await save_q.put(buffer)
            buffer = []

    try:
        for ids in _chunks(job.start_id, job.end_id):
            if job.cancel.is_set():
                break
            while len(pending) >= FETCH_WORKERS:
                await drain_one()
            pending.append((ids, asyncio.create_task(_fetch(client, job, ids, pace))))

        while pending and not job.cancel.is_set():
            await drain_one()

        if buffer and not job.cancel.is_set():
            await save_q.put(buffer)
    finally:
        for _, task in pending:
            task.cancel()
        await save_q.put(None)


async def _saver(job: IndexJob, save_q: asyncio.Queue):
    while True:
        docs = await save_q.get()
        if docs is None:
            return
        if job.cancel.is_set():
            continue                            # drain quickly after /cancel
        try:
            saved, dup, err = await filedb.save_many(docs)
        except Exception as e:
            logger.error(f"save_many failed: {e}")
            saved, dup, err = 0, 0, len(docs)
        job.saved += saved
        job.duplicates += dup
        job.errors += err


async def _status_loop(job: IndexJob, status_msg: Message):
    last = ""
    while True:
        try:
            await asyncio.wait_for(job.finished.wait(), timeout=STATUS_EDIT_INTERVAL)
            return
        except asyncio.TimeoutError:
            pass
        text = _format(job)
        if text == last:
            continue
        try:
            await status_msg.edit_text(text)
            last = text
        except Exception:
            pass                                 # FloodWait etc: skip this tick


async def _run_job(client: Client, job: IndexJob, status_msg: Message):
    global _active_job
    _active_job = job
    temp.INDEXING = True
    job.pace = pace = _Pace(job.cancel)

    save_q: asyncio.Queue = asyncio.Queue(maxsize=2)
    saver = asyncio.create_task(_saver(job, save_q))
    status = asyncio.create_task(_status_loop(job, status_msg))

    try:
        await _produce(client, job, pace, save_q)
    except Exception as e:
        job.error_msg = str(e)[:200]
        logger.exception("Index job failed")
    finally:
        await asyncio.gather(saver, return_exceptions=True)
        job.finished.set()
        await asyncio.gather(status, return_exceptions=True)
        temp.INDEXING = False
        _active_job = None

    if job.error_msg:
        state = "Failed"
    elif job.cancel.is_set():
        state = "Cancelled"
    else:
        state = "Completed"

    await _save_checkpoint(job, state.lower())

    try:
        await status_msg.edit_text(_format(job, state))
    except Exception:
        pass


async def _launch(client: Client, message: Message, job: IndexJob, resumed: bool = False):
    if temp.INDEXING:
        await message.reply_text("An indexing job is already running. Use `/status` or `/cancel`.")
        return
    temp.INDEXING = True                         # reserve before any await
    try:
        await client.get_messages(job.chat_id, max(job.start_id, job.end_id))
        prefix = "Resuming" if resumed else "Starting"
        status_msg = await message.reply_text(
            f"{prefix} `{job.mode}` indexing on `{job.chat_id}` "
            f"(`{job.start_id}` -> `{job.end_id}`, `{job.total}` ids)..."
        )
    except Exception as e:
        temp.INDEXING = False
        await message.reply_text(
            f"Cannot read `{job.chat_id}`: `{e}`\nMake sure the bot is an admin of that chat."
        )
        return
    asyncio.create_task(_run_job(client, job, status_msg))


# --------------------------------------------------------------------------- #
# Commands (/setskip lives in commands.py)
# --------------------------------------------------------------------------- #
@Client.on_message(filters.command("index") & filters.private)
async def index_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    parts = (message.text or "").strip().split()
    chat_id, top_id = _parse_target(message, parts)
    if not chat_id or not top_id:
        await message.reply_text(
            "Reply to a forwarded channel message, or pass a message link:\n"
            "`/index https://t.me/c/1234567890/50000`\n"
            "(bots cannot look up the latest message by chat ID alone)"
        )
        return

    ckpt = await _load_checkpoint(chat_id, "top_to_bottom")
    if ckpt and int(ckpt.get("current_id", 1)) > 1:
        start_id = max(1, int(ckpt["current_id"]) - 1)
        await _launch(client, message, IndexJob(chat_id, start_id, 1, "top_to_bottom"), resumed=True)
        return

    start_id = max(1, top_id - int(temp.CURRENT or 0))
    await _launch(client, message, IndexJob(chat_id, start_id, 1, "top_to_bottom"))


@Client.on_message(filters.command("aindex") & filters.private)
async def aindex_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    parts = (message.text or "").strip().split()
    usage = "Usage: `/aindex <chat_id> <skip> <end_id>`"
    if len(parts) != 4:
        await message.reply_text(usage)
        return
    try:
        chat_id, skip, end_id = int(parts[1]), int(parts[2]), int(parts[3])
    except ValueError:
        await message.reply_text(usage)
        return
    if skip < 0 or end_id < 1:
        await message.reply_text(usage)
        return

    ckpt = await _load_checkpoint(chat_id, "range")
    if ckpt and int(ckpt.get("current_id", 0)) < end_id:
        start_id = min(end_id, int(ckpt["current_id"]) + 1)
        rem_skip = max(0, int(ckpt.get("skip_files", 0)) - int(ckpt.get("skipped", 0)))
        await _launch(
            client,
            message,
            IndexJob(chat_id, start_id, end_id, "range", skip_files=rem_skip),
            resumed=True,
        )
        return

    # oldest -> newest from message 1 up to end_id, skipping the first `skip` eligible files
    await _launch(client, message, IndexJob(chat_id, 1, end_id, "range", skip_files=skip))


@Client.on_message(filters.command("status") & filters.private)
async def status_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    if _active_job is not None:
        await message.reply_text(_format(_active_job))
    else:
        await message.reply_text(f"No indexing job running.\nSkip offset for `/index`: `{temp.CURRENT}`")


@Client.on_message(filters.command("cancel") & filters.private)
async def cancel_cmd(client: Client, message: Message):
    if not _is_private_admin(message):
        return
    if _active_job is None:
        await message.reply_text("No indexing job is running.")
        return
    _active_job.cancel.set()
    await message.reply_text("Cancelling indexing...")
