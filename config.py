import os
import re

from dotenv import load_dotenv

load_dotenv()


def _required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _items(name: str, cast=str, required: bool = False) -> list:
    values = [cast(v) for v in re.split(r"[,\s]+", os.getenv(name, "")) if v]
    if required and not values:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return values


def _words(name: str) -> list:
    seen, words = set(), []
    for value in re.split(r"[,\n]", os.getenv(name, "")):
        word = value.strip()
        if word and word.lower() not in seen:
            seen.add(word.lower())
            words.append(word)
    return words


API_ID = int(_required("API_ID"))
API_HASH = _required("API_HASH")
BOT_TOKEN = _required("BOT_TOKEN")

OWNER = int(_required("OWNER"))

# Two MongoDB URIs dedicated to storing indexed files (rolls over from DB 1 to DB 2)
FILE_URI_1 = _required("FILE_URI_1")
FILE_URI_2 = os.getenv("FILE_URI_2", "").strip()
FILE_URIS = [uri for uri in (FILE_URI_1, FILE_URI_2) if uri]

# Separate MongoDB URI for forwarding progress + single meta collection (job, admins, channels)
FORWARD_URI = os.getenv("FORWARD_URI", "").strip()

FILE_DB_NAME = os.getenv("FILE_DB_NAME", "telegram_file_index").strip()
FILE_COLLECTION_NAME = os.getenv("FILE_COLLECTION_NAME", "indexed_files").strip()

FORWARD_DB_NAME = os.getenv("FORWARD_DB_NAME", "telegram_forward_meta").strip()
FORWARD_META_COLLECTION = os.getenv("FORWARD_META_COLLECTION", "forward_meta").strip()

DB_SIZE_LIMIT_MB = int(os.getenv("DB_SIZE_LIMIT_MB", "480"))
SIZE_CHECK_INTERVAL = int(os.getenv("SIZE_CHECK_INTERVAL", "60"))
MIN_FILE_SIZE_MB = int(os.getenv("MIN_FILE_SIZE_MB", "10"))

ALLOWED_EXTENSIONS = {
    "mp4", "mkv", "avi", "mov", "wmv", "flv", "webm", "m4v", "mpg", "mpeg",
    "ts", "m2ts", "3gp", "ogv", "vob", "divx", "rmvb",
}
BLOCKED_EXTENSIONS = {
    "aria2", "qb", "!qb", "html", "htm", "jpg", "jpeg", "png", "js", "txt",
    "srt", "nfo", "webp", "m4a", "exe", "iso", "rar", "zip", "inf", "mp3",
    "pdf", "url", "tiff", "tif", "dat", "bundle", "hash", "json", "xml",
    "bin", "ini", "dll", "config", "extension", "extenstion",
}

RESULTS_PER_PAGE = int(os.getenv("RESULTS_PER_PAGE", "10"))
MAX_RESULTS = int(os.getenv("MAX_RESULTS", "200"))
MIN_QUERY_LENGTH = int(os.getenv("MIN_QUERY_LENGTH", "2"))
PROTECT_CONTENT = os.getenv("PROTECT_CONTENT", "false").strip().lower() in {"1", "true", "yes"}
AUTO_DELETE_SECONDS = int(os.getenv("AUTO_DELETE_SECONDS", "0"))

BLACKLIST_KEYWORDS = _words("BLACKLIST_KEYWORDS")
BLACKLIST_FILE = os.getenv("BLACKLIST_FILE", "blacklist.txt").strip()

FORWARD_INTERVAL = float(os.getenv("FORWARD_INTERVAL", "3.0"))
FORWARD_SAVE_EVERY = int(os.getenv("FORWARD_SAVE_EVERY", "20"))
FORWARD_STATUS_INTERVAL = int(os.getenv("FORWARD_STATUS_INTERVAL", "30"))
