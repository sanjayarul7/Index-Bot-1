import asyncio
import base64
import hashlib
import logging
import re
import time
from datetime import datetime
from struct import pack

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING, DESCENDING
from pymongo.errors import BulkWriteError, DuplicateKeyError, OperationFailure
from pyrogram.file_id import FileId

import config

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

SAVED = 1
DUPLICATE = 0
ERROR = 2

RECONNECT_DELAY = 30

# --------------------------------------------------------------------------- #
# Stored document shape (v2)
#   _id        packed file id (this IS the unique key, no separate file_id field)
#   short_id   16-char sha1 prefix of _id, used as the callback lookup key
#   file_name  "[📁 3.22 GB] cleaned name"   (size prefix is skipped by search)
#   file_size  bytes
#   caption    html or None
#   created_at datetime
# --------------------------------------------------------------------------- #
SIZE_IN_NAME = True      # put "[📁 size]" in front of file_name
SEARCH_CAPTION = True    # also match search words against the caption

_URL_RE = re.compile(
    r"(?:https?://|t\.me/|telegram\.me/|telegram\.dog/|www\.)\S+",
    re.IGNORECASE,
)
_NAME_CLEAN = re.compile(r"[\[\]\(\)\{\}@_\-\.\+~`!#$%^&*=|\\/;:<>?\"']+")
_WORD_SPLIT = re.compile(r"[\s\[\]\(\)\{\}@_\-\.\+~`!#$%^&*=|\\/;:<>?\"']+")


def format_size(size_bytes) -> str:
    size = float(max(0, int(size_bytes or 0)))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(size)} {unit}"
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return "0 B"


def clean_name(text: str) -> str:
    """Remove URLs and symbols (brackets included), collapse spaces."""
    if not text:
        return ""
    no_urls = _URL_RE.sub(" ", str(text))
    return " ".join(_NAME_CLEAN.sub(" ", no_urls).split()).strip()


def clean_name_and_words(text: str) -> tuple[str, list[str]]:
    """Cleaned text plus lowercase unique words (used for search queries)."""
    if not text:
        return "", []
    no_urls = _URL_RE.sub(" ", str(text))
    cleaned = " ".join(_NAME_CLEAN.sub(" ", no_urls).split()).strip()
    words = []
    seen = set()
    for w in _WORD_SPLIT.split(no_urls.lower()):
        w = w.strip()
        if w and w not in seen:
            seen.add(w)
            words.append(w)
    return cleaned, words


def build_doc(media):
    """Pyrogram media -> plain Mongo document. CPU only, no I/O. None if unusable."""
    raw_id = getattr(media, "file_id", None)
    if not raw_id:
        return None
    try:
        file_id, _ = unpack_new_file_id(raw_id)
    except Exception as e:
        logger.warning(f"Could not decode file_id: {e}")
        return None

    caption = getattr(media, "caption", None)
    caption_text = str(caption) if caption else ""
    caption_html = None
    if caption:
        caption_html = getattr(caption, "html", None) or caption_text

    raw_name = getattr(media, "file_name", None) or ""
    if not raw_name and caption_text:
        raw_name = caption_text.strip().split("\n")[0][:200]

    size = int(getattr(media, "file_size", 0) or 0)
    name = clean_name(raw_name)
    if SIZE_IN_NAME:
        # cleaned first, then prefixed, so the prefix keeps its "[", "]" and "."
        name = f"[📁 {format_size(size)}] {name}".rstrip()

    short_id = hashlib.sha1(file_id.encode("utf-8")).hexdigest()[:16]

    return {
        "_id": file_id,
        "short_id": short_id,
        "file_name": name,
        "file_size": size,
        "caption": caption_html,
        "created_at": datetime.now(),
    }


def _alias(doc):
    """Give new-style docs a `file_id` key so other plugins keep working."""
    if doc is not None and "file_id" not in doc and "_id" in doc:
        doc["file_id"] = doc["_id"]
    return doc


class Shard:
    def __init__(self, number: int, uri: str):
        self.number = number
        self.uri = uri
        self.client = None
        self.col = None
        self.online = False
        self.full = False
        self.size = 0
        self.checked_at = 0.0
        self.retry_at = 0.0


class FileDB:
    def __init__(self):
        self.shards = []
        self.limit = int(config.DB_SIZE_LIMIT_MB * 1024 * 1024)
        self._ready = False
        self._refresh_lock = None
        self._save_sem = None
        self._inflight = set()

    async def init(self) -> bool:
        if self._ready:
            return any(s.online for s in self.shards)

        self._refresh_lock = asyncio.Lock()
        self._save_sem = asyncio.Semaphore(10)

        uris = [u.strip() for u in config.FILE_URIS[:2] if u and u.strip()]
        self.shards = [Shard(i, u) for i, u in enumerate(uris, 1)]
        if not self.shards:
            logger.error("No file MongoDB URI configured in config.FILE_URIS")
            return False

        await asyncio.gather(*(self._connect(s) for s in self.shards))
        await asyncio.gather(*(self._refresh(s) for s in self.shards if s.online))

        self._ready = True
        online = [s.number for s in self.shards if s.online]
        logger.info(f"File DB shards online: {online} / {len(self.shards)}")
        return bool(online)

    async def close(self):
        for s in self.shards:
            if s.client is not None:
                s.client.close()
        self._ready = False

    async def _connect(self, shard: Shard):
        shard.retry_at = time.time() + RECONNECT_DELAY
        try:
            if shard.client is None:
                shard.client = AsyncIOMotorClient(
                    shard.uri, serverSelectionTimeoutMS=8000, maxPoolSize=20
                )
            await shard.client.admin.command("ping")
            shard.col = shard.client[config.FILE_DB_NAME][config.FILE_COLLECTION_NAME]
            shard.online = True
        except Exception as e:
            shard.online = False
            logger.error(f"File DB {shard.number}: connection failed: {e}")
            return

        try:
            # _id (= file_id) is unique by itself; only the search sort needs an index
            await shard.col.create_index([("created_at", DESCENDING)])
            await shard.col.create_index("short_id")
        except Exception as e:
            logger.warning(f"File DB {shard.number}: index creation skipped: {e}")

    async def _refresh(self, shard: Shard, force: bool = False):
        now = time.time()
        if not shard.online:
            if force or now >= shard.retry_at:
                await self._connect(shard)
            if not shard.online:
                return
        try:
            stats = await shard.col.database.command("dbstats")
            shard.size = int(stats.get("dataSize", 0)) + int(stats.get("indexSize", 0))
            shard.full = shard.size >= self.limit
            shard.checked_at = time.time()
        except Exception as e:
            logger.error(f"File DB {shard.number}: dbstats failed: {e}")
            shard.online = False
            shard.retry_at = time.time() + RECONNECT_DELAY

    def _needs_refresh(self, shard: Shard, now: float) -> bool:
        if shard.online:
            return now - shard.checked_at >= config.SIZE_CHECK_INTERVAL
        return now >= shard.retry_at

    async def _usable(self):
        """Online, not-full shards in fill order. Also reconnects offline shards."""
        now = time.time()
        if any(self._needs_refresh(s, now) for s in self.shards):
            async with self._refresh_lock:
                now = time.time()
                stale = [s for s in self.shards if self._needs_refresh(s, now)]
                if stale:
                    await asyncio.gather(*(self._refresh(s) for s in stale))
        return [s for s in self.shards if s.online and not s.full]

    @staticmethod
    def _is_quota_error(e: Exception) -> bool:
        return getattr(e, "code", None) == 8000 or "quota" in str(e).lower()

    # ------------------------------------------------------------------ #
    # Single-file save (used by live indexing)
    # ------------------------------------------------------------------ #
    async def save_file(self, media):
        if not self._ready:
            await self.init()
        async with self._save_sem:
            return await self._save(media)

    async def _save(self, media):
        doc = build_doc(media)
        if doc is None:
            logger.warning("Media without a usable file_id skipped")
            return False, ERROR
        file_id = doc["_id"]

        if file_id in self._inflight:
            return False, DUPLICATE
        self._inflight.add(file_id)
        try:
            usable = await self._usable()
            online = [s for s in self.shards if s.online]
            if not online:
                logger.error("Both file databases are offline, cannot save")
                return False, ERROR

            found = await asyncio.gather(*(self._exists(s, file_id) for s in online))
            if any(found):
                return False, DUPLICATE

            for shard in usable:
                try:
                    await shard.col.insert_one(doc)
                    return True, SAVED
                except DuplicateKeyError:
                    return False, DUPLICATE
                except OperationFailure as e:
                    if self._is_quota_error(e):
                        logger.warning(f"File DB {shard.number} full, rolling over to next shard")
                        shard.full = True
                        shard.checked_at = time.time()
                    else:
                        logger.error(f"File DB {shard.number}: insert failed: {e}")
                except Exception as e:
                    logger.error(f"File DB {shard.number}: insert failed: {e}")

            logger.error("No file database available to store the file (all full/offline)")
            return False, ERROR
        finally:
            self._inflight.discard(file_id)

    # ------------------------------------------------------------------ #
    # Batched save (used by /index and /aindex)
    #   Mongo calls per batch: 1 lookup per online shard + 1 insert_many
    # ------------------------------------------------------------------ #
    async def save_many(self, docs: list[dict]):
        """Save pre-built docs. Returns (saved, duplicates, errors)."""
        if not docs:
            return 0, 0, 0
        if not self._ready:
            await self.init()

        async with self._save_sem:
            usable = await self._usable()
            online = [s for s in self.shards if s.online]
            if not online:
                logger.error("Both file databases are offline, cannot save batch")
                return 0, 0, len(docs)

            unique = {d["_id"]: d for d in docs}
            dup = len(docs) - len(unique)
            ids = list(unique)

            async def known(shard):
                try:
                    cursor = shard.col.find({"_id": {"$in": ids}}, {"_id": 1})
                    return {x["_id"] async for x in cursor}
                except Exception as e:
                    logger.warning(f"File DB {shard.number}: duplicate lookup failed: {e}")
                    return set()

            found = set().union(*await asyncio.gather(*(known(s) for s in online)))
            dup += len(found)
            todo = [d for fid, d in unique.items() if fid not in found]
            saved = 0

            for shard in usable:
                if not todo:
                    break
                try:
                    res = await shard.col.insert_many(todo, ordered=False)
                    saved += len(res.inserted_ids)
                    todo = []
                except BulkWriteError as e:
                    errs = e.details.get("writeErrors", [])
                    saved += int(e.details.get("nInserted", 0))
                    dup += sum(1 for x in errs if x.get("code") == 11000)
                    if any(x.get("code") == 8000 for x in errs):
                        logger.warning(f"File DB {shard.number} full, rolling over to next shard")
                        shard.full = True
                        shard.checked_at = time.time()
                    failed = sorted({x["index"] for x in errs if x.get("code") != 11000})
                    todo = [todo[i] for i in failed]
                except Exception as e:
                    logger.error(f"File DB {shard.number}: insert_many failed: {e}")
                    if self._is_quota_error(e):
                        shard.full = True
                        shard.checked_at = time.time()

            if todo:
                logger.error(f"{len(todo)} files could not be stored (all shards full/offline)")
            return saved, dup, len(todo)

    @staticmethod
    async def _exists(shard: Shard, file_id: str) -> bool:
        try:
            return await shard.col.find_one({"_id": file_id}, {"_id": 1}) is not None
        except Exception:
            return False

    # ------------------------------------------------------------------ #
    # Search
    # ------------------------------------------------------------------ #
    @staticmethod
    def _build_filter(query: str):
        """Every query word must appear in the name (after the "[📁 size]" prefix) or caption."""
        _, words = clean_name_and_words(query)
        if not words:
            return None
        conds = []
        for w in words:
            pat = re.escape(w)
            # names never contain brackets (cleaned), so the single "]" ends the size prefix;
            # requiring the word AFTER it makes "1.4gb", "gb", "3" etc. ignore the prefix
            name_pat = rf"\].*{pat}" if SIZE_IN_NAME else pat
            ors = [{"file_name": {"$regex": name_pat, "$options": "i"}}]
            if SEARCH_CAPTION:
                ors.append({"caption": {"$regex": pat, "$options": "i"}})
            conds.append({"$or": ors} if len(ors) > 1 else ors[0])
        return {"$and": conds}

    async def search_files(self, query: str, offset: int = 0, limit: int = 10):
        if not self._ready:
            await self.init()
        await self._usable()
        flt = self._build_filter(query)
        online = [s for s in self.shards if s.online]
        if flt is None or not online:
            return [], 0

        max_results = config.MAX_RESULTS
        need = min(offset + limit, max_results)

        async def one(shard):
            try:
                cursor = shard.col.find(flt).sort("created_at", -1).limit(need)
                docs = await cursor.to_list(length=need)
                count = await shard.col.count_documents(flt, limit=max_results)
                return docs, count
            except Exception as e:
                logger.error(f"File DB {shard.number}: search failed: {e}")
                return [], 0

        results = await asyncio.gather(*(one(s) for s in online))
        merged = [d for docs, _ in results for d in docs]
        merged.sort(key=lambda d: d.get("created_at") or datetime.min, reverse=True)
        total = min(sum(c for _, c in results), max_results)
        return [_alias(d) for d in merged[offset:offset + limit]], total

    async def get_file(self, short_id: str):
        """Exact, index-backed lookup by short_id."""
        online = [s for s in self.shards if s.online]

        async def one(shard):
            try:
                return await shard.col.find_one({"short_id": short_id})
            except Exception:
                return None

        for doc in await asyncio.gather(*(one(s) for s in online)):
            if doc:
                return _alias(doc)
        return None

    async def get_by_ids(self, shard_number: int, ids: list):
        shard = next((s for s in self.shards if s.number == shard_number), None)
        if not shard or not shard.online or not ids:
            return []
        docs = await shard.col.find({"_id": {"$in": list(ids)}}).to_list(length=len(ids))
        return [_alias(d) for d in docs]

    # ------------------------------------------------------------------ #
    # Forwarding helpers
    # ------------------------------------------------------------------ #
    async def skip_cursor(self, skip: int):
        """Return (shard_number, last_skipped__id). next_batch() then reads _id > last_skipped__id."""
        if not self._ready:
            await self.init()
        left = max(0, int(skip))
        if left == 0:
            first = next((s.number for s in self.shards if s.online), 1)
            return first, None

        for shard in self.shards:
            if not shard.online:
                continue
            try:
                cnt = await shard.col.count_documents({})
            except Exception:
                cnt = 0
            if left <= cnt:
                docs = await (
                    shard.col.find({}, {"_id": 1})
                    .sort("_id", ASCENDING)
                    .skip(left - 1)
                    .limit(1)
                    .to_list(length=1)
                )
                return shard.number, (docs[0]["_id"] if docs else None)
            left -= cnt

        shard = self.shards[-1]
        try:
            docs = await (
                shard.col.find({}, {"_id": 1})
                .sort("_id", DESCENDING)
                .limit(1)
                .to_list(length=1)
            )
        except Exception:
            docs = []
        return shard.number, (docs[0]["_id"] if docs else None)

    async def next_batch(self, shard_number: int, last_id, batch_size: int = 50):
        shard = next((s for s in self.shards if s.number == shard_number), None)
        if not shard or not shard.online:
            return []
        query = {"_id": {"$gt": last_id}} if last_id is not None else {}
        cursor = shard.col.find(query).sort("_id", ASCENDING).limit(batch_size)
        return [_alias(d) for d in await cursor.to_list(length=batch_size)]

    async def delete_by_id(self, shard_number: int, doc_id) -> bool:
        shard = next((s for s in self.shards if s.number == shard_number), None)
        if not shard or not shard.online:
            return False
        res = await shard.col.delete_one({"_id": doc_id})
        return res.deleted_count > 0

    async def count_files(self) -> int:
        if not self._ready:
            await self.init()

        async def count(shard):
            if not shard.online:
                return 0
            try:
                return await shard.col.estimated_document_count()
            except Exception:
                return 0

        return sum(await asyncio.gather(*(count(s) for s in self.shards)))

    async def get_stats(self):
        if not self._ready:
            await self.init()
        await asyncio.gather(*(self._refresh(s, force=True) for s in self.shards))

        active = next((s for s in self.shards if s.online and not s.full), None)

        async def count(shard):
            if not shard.online:
                return 0
            try:
                return await shard.col.estimated_document_count()
            except Exception:
                return 0

        counts = await asyncio.gather(*(count(s) for s in self.shards))

        rows = []
        for shard, files in zip(self.shards, counts):
            if not shard.online:
                status = "offline"
            elif shard.full:
                status = "full"
            elif shard is active:
                status = "active"
            else:
                status = "standby"
            rows.append({
                "number": shard.number,
                "status": status,
                "files": files,
                "size": shard.size,
                "limit": self.limit,
                "percent": (shard.size / self.limit * 100) if self.limit else 0,
            })
        return rows


filedb = FileDB()


async def save_file(media):
    return await filedb.save_file(media)


def encode_file_id(s: bytes) -> str:
    r = b""
    n = 0
    for i in s + bytes([22]) + bytes([4]):
        if i == 0:
            n += 1
        else:
            if n:
                r += b"\x00" + bytes([n])
                n = 0
            r += bytes([i])
    return base64.urlsafe_b64encode(r).decode().rstrip("=")


def encode_file_ref(file_ref: bytes) -> str:
    return base64.urlsafe_b64encode(file_ref).decode().rstrip("=")


def unpack_new_file_id(new_file_id):
    decoded = FileId.decode(new_file_id)
    file_id = encode_file_id(
        pack("<iiqq", int(decoded.file_type), decoded.dc_id, decoded.media_id, decoded.access_hash)
    )
    file_ref = encode_file_ref(decoded.file_reference)
    return file_id, file_ref
