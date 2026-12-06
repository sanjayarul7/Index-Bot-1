import asyncio
import html
import logging
import os
import struct
import time
from dataclasses import dataclass, field

from pyrogram import Client, enums, filters
from pyrogram import errors as pyro_errors
from pyrogram.errors import (
    ChannelPrivate,
    ChatAdminRequired,
    ChatWriteForbidden,
    FloodWait,
    UserBannedInChannel,
)
from pyrogram.types import Message

import config
from database.forward_db import forward_db
from database.ia_filterdb import filedb
from utils import fmt_time, temp

logger = logging.getLogger(__name__)

BATCH_SIZE = 50
CAPTION_LIMIT = 1000
FLOOD_RETRIES = 5
FETCH_RETRIES = 5
RETRY_QUEUE_MAX = 5000
BROKEN_LOG_PATH = os.path.join("logs", "broken_files.log")
FAILED_LOG_PATH = os.path.join("logs", "failed_files.log")


def _error_types(*names: str) -> tuple:
    """Pyrogram exception classes by name; names missing in this version are skipped."""
    found = []
    for name in names:
        cls = getattr(pyro_errors, name, None)
        if isinstance(cls, type):
            found.append(cls)
    return tuple(found)


# the bot cannot post to this channel any more -> drop the channel
CHANNEL_ERRORS = (
    ChatWriteForbidden,
    ChatAdminRequired,
    ChannelPrivate,
    UserBannedInChannel,
)

# the stored file id itself is unusable -> log and skip, never retry
BROKEN_FILE_ERRORS = _error_types(
    "FileIdInvalid",
    "FileReferenceEmpty",
    "FileReferenceExpired",
    "FileReferenceInvalid",
    "MediaEmpty",
    "MediaInvalid",
) + (ValueError, struct.error)           # malformed id rejected while decoding it locally

# Telegram or the network hiccuped -> try this file again later
TRANSIENT_ERRORS = _error_types(
    "InternalServerError",
    "ServiceUnavailable",
    "Timeout",
) + (asyncio.TimeoutError, ConnectionError, OSError)


def _classify_exception(exc: BaseException) -> str:
    """'broken' | 'transient' | 'other', decided by exception type, never by message text."""
    if isinstance(exc, FloodWait):
        return "transient"
    if isinstance(exc, BROKEN_FILE_ERRORS):
        return "broken"
    if isinstance(exc, TRANSIENT_ERRORS):
        return "transient"
    return "other"


async def _refresh_runtime_meta():
    if not config.FORWARD_URI:
        return
    try:
        db_admins = await forward_db.get_admins()
        db_channels = await forward_db.get_channels()
        temp.ADMINS = sorted({temp.OWNER, *temp.ADMINS, *db_admins})
        temp.CHANNELS = sorted(set(db_channels))
    except Exception as e:
        logger.debug(f"Could not sync forward_db runtime meta: {e}")


async def _is_private_admin(message: Message) -> bool:
    if not message.from_user or message.chat.type != enums.ChatType.PRIVATE:
        return False
    await _refresh_runtime_meta()
    uid = message.from_user.id
    return uid == temp.OWNER or uid in set(temp.ADMINS)


def _load_blacklist() -> list[str]:
    words = []
    seen = set()

    for kw in getattr(config, "BLACKLIST_KEYWORDS", []) or []:
        w = str(kw).strip().lower()
        if w and w not in seen:
            seen.add(w)
            words.append(w)

    bl_file = getattr(config, "BLACKLIST_FILE", "")
    if bl_file and os.path.exists(bl_file):
        try:
            with open(bl_file, "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    w = line.strip().lower()
                    if w and not w.startswith("#") and w not in seen:
                        seen.add(w)
                        words.append(w)
        except Exception as e:
            logger.warning(f"Failed reading blacklist file {bl_file}: {e}")

    words.sort(key=len, reverse=True)
    return words


def _is_blacklisted(doc: dict, blacklist: list[str]) -> bool:
    if not blacklist:
        return False
    haystack = f"{doc.get('file_name') or ''} {doc.get('caption') or ''}".lower()
    for word in blacklist:
        if word in haystack:
            return True
    return False


def _append_log(path: str, entry: str):
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(entry)
    except Exception as e:
        logger.warning(f"Could not write {path}: {e}")


def _log_broken_file(shard_num: int, doc: dict, reason: str):
    _append_log(
        BROKEN_LOG_PATH,
        f"shard={shard_num} _id={doc.get('_id')} file_id={doc.get('file_id')} "
        f"name={doc.get('file_name')!r} reason={reason}\n",
    )


def _log_failed_file(shard_num: int, doc: dict, reason: str):
    _append_log(
        FAILED_LOG_PATH,
        f"shard={shard_num} _id={doc.get('_id')} name={doc.get('file_name')!r} reason={reason}\n",
    )


@dataclass
class ForwardJob:
    mode: str  # "forward" (keep in DB) or "dforward" (send + delete from DB)
    delete_after_send: bool
    channels: list[int]
    skip: int = 0
    shard: int = 1
    last_id: object = None
    turn: int = 0
    sent: int = 0
    deleted: int = 0
    skipped: int = 0
    broken: int = 0
    errors: int = 0
    failed: int = 0
    total: int = 0
    processed: int = 0
    status: str = "running"
    dropped: list[int] = field(default_factory=list)
    retry: list = field(default_factory=list)      # [(shard, _id)] files to try once more at the end
    message: Message | None = None
    running: bool = False
    stop: bool = False
    started_at: float = field(default_factory=time.time)
    next_slot: float = field(default_factory=time.monotonic)

    def to_doc(self, state: str | None = None) -> dict:
        return {
            "mode": self.mode,
            "delete_after_send": self.delete_after_send,
            "channels": list(self.channels),
            "skip": self.skip,
            "shard": self.shard,
            "last_id": self.last_id,
            "turn": self.turn,
            "sent": self.sent,
            "deleted": self.deleted,
            "skipped": self.skipped,
            "broken": self.broken,
            "errors": self.errors,
            "failed": self.failed,
            "total": self.total,
            "processed": self.processed,
            "status": state or self.status,
            "dropped": list(self.dropped),
            "retry": [[s, i] for s, i in self.retry],
        }

    @classmethod
    def from_doc(cls, data: dict, mode_override: str | None = None):
        mode = mode_override or data.get("mode", "forward")
        delete_flag = mode == "dforward" or bool(data.get("delete_after_send", False))
        return cls(
            mode=mode,
            delete_after_send=delete_flag,
            channels=[int(c) for c in data.get("channels", [])],
            skip=int(data.get("skip", 0)),
            shard=int(data.get("shard", 1)),
            last_id=data.get("last_id"),
            turn=int(data.get("turn", 0)),
            sent=int(data.get("sent", 0)),
            deleted=int(data.get("deleted", 0)),
            skipped=int(data.get("skipped", 0)),
            broken=int(data.get("broken", 0)),
            errors=int(data.get("errors", 0)),
            failed=int(data.get("failed", 0)),
            total=int(data.get("total", 0)),
            processed=int(data.get("processed", 0)),
            status=data.get("status", "stopped"),
            dropped=[int(c) for c in data.get("dropped", [])],
            retry=[(int(r[0]), r[1]) for r in data.get("retry", [])],
        )


_current_job: ForwardJob | None = None


async def _persist_job(job: ForwardJob, state: str | None = None):
    if not config.FORWARD_URI:
        return
    try:
        await forward_db.save_job(job.to_doc(state))
    except Exception as e:
        logger.warning(f"Failed saving forward job state: {e}")


async def _validate_channels(client: Client, raw_channels: list[int], job: ForwardJob) -> list[int]:
    valid = []
    for ch in raw_channels:
        try:
            member = await client.get_chat_member(ch, "me")
            status = getattr(member, "status", None)
            if status not in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
                job.dropped.append(ch)
                continue
            priv = getattr(member, "privileges", None)
            if priv is not None and getattr(priv, "can_post_messages", True) is False:
                job.dropped.append(ch)
                continue
            valid.append(ch)
        except Exception as e:
            logger.warning(f"Channel validation failed for {ch}: {e}")
            job.dropped.append(ch)
    return valid


async def _fetch_batch(job: ForwardJob) -> list[dict]:
    for attempt in range(FETCH_RETRIES):
        try:
            return await filedb.next_batch(job.shard, job.last_id, BATCH_SIZE)
        except Exception as e:
            if attempt == FETCH_RETRIES - 1:
                raise ConnectionError(f"Failed fetching shard {job.shard}: {e}") from e
            await asyncio.sleep(10)
    return []


async def _try_send_media(
    client: Client, chat_id: int, file_id: str, caption: str | None
) -> tuple[str, str]:
    """Returns (status, detail); status is 'ok', 'broken', 'transient' or 'other'."""
    for attempt in range(FLOOD_RETRIES):
        try:
            await client.send_cached_media(
                chat_id=chat_id,
                file_id=file_id,
                caption=caption or "",
                protect_content=config.PROTECT_CONTENT,
            )
            return "ok", ""
        except FloodWait as fw:
            if attempt == FLOOD_RETRIES - 1:
                return "transient", f"FloodWait({fw.value})"
            await asyncio.sleep(fw.value + 1)
        except CHANNEL_ERRORS:
            raise
        except Exception as e:
            return _classify_exception(e), f"{type(e).__name__}: {e}"
    return "transient", "retries_exhausted"


async def _send_doc(client: Client, job: ForwardJob, doc: dict, shard: int) -> str:
    """Returns 'sent', 'broken', 'transient', 'other' or 'no_channels'."""
    file_id = doc.get("file_id")
    if not file_id or not isinstance(file_id, str):
        job.broken += 1
        _log_broken_file(shard, doc, "missing_or_invalid_file_id")
        return "broken"

    raw_name = str(doc.get("file_name") or "file").strip() or "file"
    fallback_caption = f"<b>{html.escape(raw_name)}</b>"
    primary_caption = doc.get("caption")
    if not primary_caption or len(str(primary_caption)) > CAPTION_LIMIT:
        primary_caption = fallback_caption

    while job.channels:
        job.turn %= len(job.channels)
        channel = job.channels[job.turn]
        now = time.monotonic()
        if job.next_slot > now:
            await asyncio.sleep(job.next_slot - now)
        step = max(0.05, float(config.FORWARD_INTERVAL) / max(len(job.channels), 1))
        job.next_slot = time.monotonic() + step

        try:
            status, detail = await _try_send_media(client, channel, file_id, str(primary_caption))
            if status in ("broken", "other") and primary_caption != fallback_caption:
                status, detail = await _try_send_media(client, channel, file_id, fallback_caption)

            job.turn = (job.turn + 1) % len(job.channels)

            if status == "ok":
                job.sent += 1
                if job.delete_after_send and doc.get("_id") is not None:
                    if await filedb.delete_by_id(shard, doc["_id"]):
                        job.deleted += 1
                return "sent"

            if status == "broken":
                job.broken += 1
                _log_broken_file(shard, doc, detail or "invalid_file_id")
            elif status == "transient":
                job.errors += 1
                logger.warning(f"Transient send failure on {channel} for _id={doc.get('_id')}: {detail}")
            else:
                job.errors += 1
                logger.warning(f"Send failure on {channel} for _id={doc.get('_id')}: {detail}")
            return status

        except CHANNEL_ERRORS as ce:
            logger.warning(f"Dropping channel {channel} due to permission/access error: {ce}")
            idx = job.channels.index(channel)       # drop THIS channel, whatever job.turn says
            job.channels.pop(idx)
            job.dropped.append(channel)
            job.turn = idx % len(job.channels) if job.channels else 0   # next channel takes its place
            continue

    return "no_channels"


def _format_status(job: ForwardJob, final: bool = False) -> str:
    elapsed = max(1.0, time.time() - job.started_at)
    speed = job.sent / elapsed
    pct = min(100.0, (job.processed / job.total * 100.0)) if job.total > 0 else 0.0
    if final:
        if job.status == "done":
            label = "Completed"
        elif job.status == "channels_failed":
            label = "Stopped (All Channels Failed)"
        elif job.status == "interrupted":
            label = "Interrupted (resume with /forward or /dforward)"
        else:
            label = job.status.capitalize()
    else:
        label = f"Running ({job.status})"

    lines = [
        f"**Forward Job — {label}**",
        f"Mode: `/{job.mode}` ({'Send + Delete DB' if job.delete_after_send else 'Send Only'})",
        f"Active Channels: `{len(job.channels)}` | Dropped: `{len(job.dropped)}`",
        f"Shard: `{job.shard}` | Progress: `{job.processed}/{job.total}` (`{pct:.1f}%`)",
        f"Sent: `{job.sent}` | Deleted: `{job.deleted}`",
        f"Skipped: `{job.skipped}` | Broken IDs: `{job.broken}` | Errors: `{job.errors}`",
        f"Retry queue: `{len(job.retry)}` | Failed after retry: `{job.failed}`",
        f"Speed: `{speed:.2f} files/s` | Elapsed: `{fmt_time(elapsed)}`",
    ]
    return "\n".join(lines)


async def _status_loop(job: ForwardJob):
    interval = max(5, int(config.FORWARD_STATUS_INTERVAL))
    while job.running and not job.stop:
        await asyncio.sleep(interval)
        if not job.running or job.stop or not job.message:
            break
        try:
            await job.message.edit_text(_format_status(job, final=False))
        except Exception:
            pass


async def _retry_failed(client: Client, job: ForwardJob):
    """One more attempt for files that failed with a transient error."""
    pending, job.retry = list(job.retry), []
    by_shard: dict[int, list] = {}
    for shard, doc_id in pending:
        by_shard.setdefault(int(shard), []).append(doc_id)

    for shard, ids in by_shard.items():
        docs = await filedb.get_by_ids(shard, ids)      # ids deleted meanwhile simply vanish
        for doc in docs:
            if job.stop or not job.channels:
                job.retry.append((shard, doc["_id"]))   # keep for the next resume
                continue
            outcome = await _send_doc(client, job, doc, shard)
            if outcome == "no_channels":
                job.retry.append((shard, doc["_id"]))
            elif outcome in ("transient", "other"):
                job.failed += 1
                _log_failed_file(shard, doc, outcome)
            await _persist_job(job, "running")


async def _run_forward(client: Client, job: ForwardJob):
    global _current_job
    job.running = True
    job.status = "running"
    job.next_slot = time.monotonic()
    status_task = asyncio.create_task(_status_loop(job))
    blacklist = _load_blacklist()
    save_every = max(1, int(config.FORWARD_SAVE_EVERY))

    try:
        shard_numbers = [s.number for s in filedb.shards]
        while not job.stop and job.channels:
            docs = await _fetch_batch(job)
            if not docs:
                higher = [n for n in shard_numbers if n > job.shard]
                if not higher:
                    job.status = "done"
                    break
                job.shard = min(higher)
                job.last_id = None
                continue

            for doc in docs:
                if job.stop or not job.channels:
                    break

                if _is_blacklisted(doc, blacklist):
                    job.skipped += 1
                    outcome = "skipped"
                else:
                    outcome = await _send_doc(client, job, doc, job.shard)
                    if outcome == "no_channels":
                        break                      # nothing sent: leave this file for the resume
                    if outcome == "transient":
                        if len(job.retry) < RETRY_QUEUE_MAX:
                            job.retry.append((job.shard, doc["_id"]))
                        else:
                            job.failed += 1
                            _log_failed_file(job.shard, doc, "retry_queue_full")

                # the cursor moves only after this file has a final outcome
                job.last_id = doc.get("_id")
                job.processed += 1

                if outcome == "sent" or job.processed % save_every == 0:
                    await _persist_job(job, "running")

            if not job.channels:
                job.status = "channels_failed"
                break

        if job.status == "done" and job.retry and not job.stop and job.channels:
            await _retry_failed(client, job)

        if job.stop:
            job.status = "stopped"
        elif not job.channels and job.status != "done":
            job.status = "channels_failed"
        elif job.retry and job.status == "done":
            job.status = "channels_failed" if not job.channels else "stopped"
        elif job.status != "done":
            job.status = "done"

    except Exception as e:
        job.status = "failed"
        logger.error(f"Forward job failed: {e}")
    finally:
        job.running = False
        status_task.cancel()
        try:
            await status_task
        except asyncio.CancelledError:
            pass

        await _persist_job(job, job.status)

        if job.message:
            try:
                await job.message.edit_text(_format_status(job, final=True))
            except Exception:
                pass
        _current_job = None


async def _start_forward_command(client: Client, message: Message, mode: str):
    global _current_job

    if not await _is_private_admin(message):
        return

    if _current_job and _current_job.running:
        await message.reply_text("A forwarding job is already running. Use `/forwardstatus` or `/forwardstop`.")
        return

    delete_after_send = mode == "dforward"
    parts = (message.text or "").strip().split()[1:]
    is_new_job = bool(parts)

    # Resume saved job when no arguments are passed
    if not is_new_job:
        if not config.FORWARD_URI:
            await message.reply_text("`FORWARD_URI` is not configured; cannot resume saved job.")
            return
        saved = await forward_db.get_job()
        if not saved:
            await message.reply_text(
                f"Usage: `/{mode} [skip] <channel_id_1> [channel_id_2...]`\n"
                f"Or run `/{mode}` with no args after a stopped job to resume."
            )
            return
        if saved.get("status") == "done":
            await message.reply_text("Last saved forward job is already completed. Pass channel IDs to start a new one.")
            return

        saved_mode = saved.get("mode", "forward")
        if saved_mode != mode:
            await message.reply_text(
                f"Saved job uses `/{saved_mode}`, which does not match `/{mode}`. "
                f"Run `/{saved_mode}` to resume it safely, or pass channel IDs to start a new `/{mode}` job."
            )
            return

        job = ForwardJob.from_doc(saved, mode_override=mode)
        if not job.channels:
            job.channels = list(temp.CHANNELS)
        if not job.channels:
            await message.reply_text("No target channels found in saved job or channel list.")
            return

        if job.last_id is None and job.skip > 0:
            job.shard, job.last_id = await filedb.skip_cursor(job.skip)

    else:
        skip = 0
        raw_channels: list[int] = []
        for idx, token in enumerate(parts):
            try:
                val = int(token)
            except ValueError:
                await message.reply_text(f"Invalid argument `{token}`. Expected integers.")
                return
            if idx == 0 and val >= 0:
                skip = val
            elif val not in raw_channels:
                raw_channels.append(val)

        if not raw_channels:
            raw_channels = list(temp.CHANNELS)
        if not raw_channels:
            await message.reply_text(f"Provide at least one target channel ID: `/{mode} [skip] -100xxxxxxxxxx`")
            return

        start_shard, start_id = await filedb.skip_cursor(skip)
        job = ForwardJob(
            mode=mode,
            delete_after_send=delete_after_send,
            channels=raw_channels,
            skip=skip,
            shard=start_shard,
            last_id=start_id,
        )

    valid_channels = await _validate_channels(client, job.channels, job)
    if not valid_channels:
        await message.reply_text("Bot is not an admin with post permission in any of the target channels.")
        return

    job.channels = valid_channels
    job.total = await filedb.count_files()
    if is_new_job:
        job.processed = job.skip
    job.started_at = time.time()

    status_msg = await message.reply_text(
        f"{'Starting' if is_new_job else 'Resuming'} `/{mode}` to `{len(job.channels)}` channel(s) "
        f"({'send & delete from DB' if delete_after_send else 'send & keep in DB'})..."
    )
    job.message = status_msg

    await _persist_job(job, "running")

    _current_job = job
    asyncio.create_task(_run_forward(client, job))


@Client.on_message(filters.command("forward") & filters.private)
async def forward_cmd(client: Client, message: Message):
    await _start_forward_command(client, message, mode="forward")


@Client.on_message(filters.command("dforward") & filters.private)
async def dforward_cmd(client: Client, message: Message):
    await _start_forward_command(client, message, mode="dforward")


@Client.on_message(filters.command("forwardstop") & filters.private)
async def forwardstop_cmd(client: Client, message: Message):
    if not await _is_private_admin(message):
        return
    if not _current_job or not _current_job.running:
        await message.reply_text("No active forwarding job is running.")
        return
    _current_job.stop = True
    await message.reply_text("Stopping active forwarding job after current file...")


@Client.on_message(filters.command("forwardstatus") & filters.private)
async def forwardstatus_cmd(client: Client, message: Message):
    if not await _is_private_admin(message):
        return
    if _current_job and _current_job.running:
        await message.reply_text(_format_status(_current_job, final=False))
        return
    if not config.FORWARD_URI:
        await message.reply_text("No active forwarding job and `FORWARD_URI` is not set.")
        return
    saved = await forward_db.get_job()
    if not saved:
        await message.reply_text("No saved forwarding job found.")
        return
    restored = ForwardJob.from_doc(saved)
    if restored.status == "running":
        # nothing is running in this process, so a saved "running" means the bot stopped mid-job
        restored.status = "interrupted"
    await message.reply_text(_format_status(restored, final=True))
