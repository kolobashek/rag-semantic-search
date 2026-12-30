"""Private, opt-in inbox for the owner's MAX and Telegram media and forwarded messages."""

from __future__ import annotations

import json
import re
import sqlite3
import tempfile
import time
from pathlib import Path

from rag_catalog.core.sqlite_runtime import ClosingConnection

_PROJECT = Path(__file__).resolve().parents[3]
_AUDIO = {".ogg", ".oga", ".opus", ".wav", ".m4a", ".mp3", ".aac", ".flac", ".weba", ".webm"}
_IMAGE = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tif", ".tiff"}
_BINDINGS = {"max": "max_user_id", "telegram": "telegram_chat_id"}


def media_kind(kind: str, filename: str) -> str:
    kind = str(kind or "").lower().split(";", 1)[0].strip()
    if kind in {"photo", "image"} or kind.startswith("image/"):
        return "image"
    if kind in {"audio", "voice"} or kind.startswith("audio/"):
        return "audio"
    if kind in {"", "file", "document", "application/octet-stream", "application/ogg"}:
        suffix = Path(filename or "").suffix.lower()
        if suffix in _AUDIO or kind == "application/ogg":
            return "audio"
        if suffix in _IMAGE:
            return "image"
    return ""


def directory(cfg: dict) -> Path:
    root = cfg.get("feedback_state_dir")
    if not root:
        raise ValueError("Приём для Codex не настроен")
    return _PROJECT / root


def settings_for(cfg: dict) -> dict:
    if not cfg.get("feedback_state_dir"):
        return {}
    try:
        data = json.loads((directory(cfg) / "settings.json").read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) and data.get("enabled") is True else {}


def is_owner(cfg: dict, user: dict | None, provider: str, sender_id) -> bool:
    # Never authorize by display name, forwarded author, username alone or role.
    if provider not in _BINDINGS or not user or user.get("status") != "active" or user.get("must_change_password"):
        return False
    settings = settings_for(cfg)
    uid = str(sender_id)
    return bool(settings.get("owner") and settings["owner"] == user.get("username")
                and uid.isascii() and uid.isdecimal() and uid != "0"
                and str(settings.get(provider)) == uid == str(user.get(_BINDINGS[provider])))


def connect(cfg: dict) -> sqlite3.Connection:
    conn = sqlite3.connect(directory(cfg) / "feedback.sqlite3", timeout=10, factory=ClosingConnection)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA secure_delete=ON")
    conn.execute("""CREATE TABLE IF NOT EXISTS feedback(
        id INTEGER PRIMARY KEY, provider TEXT NOT NULL, sender TEXT NOT NULL,
        event TEXT NOT NULL, item INTEGER NOT NULL, received INTEGER NOT NULL,
        sent INTEGER NOT NULL, forwarded INTEGER NOT NULL, author TEXT NOT NULL,
        caption TEXT NOT NULL, kind TEXT NOT NULL, media BLOB,
        recognized TEXT, result TEXT, state TEXT NOT NULL DEFAULT 'queued',
        attempts INTEGER NOT NULL DEFAULT 0, available INTEGER NOT NULL DEFAULT 0,
        error TEXT, finished INTEGER, UNIQUE(provider,sender,event,item)
    )""")
    return conn


def _clean(value: str, limit: int) -> str:
    return str(value or "").replace("\x00", "").strip()[:limit]


def _store(cfg, key, *, timestamp, forwarded, author, caption, kind, media=None, text=None):
    now = int(time.time())
    sent = timestamp if type(timestamp) is int else now
    if sent > 10**12:
        sent //= 1000
    if not 0 < sent <= now + 86400:
        sent = now
    # Forwarded text is ready to read locally. Never queue it for recognition or model processing.
    state, finished = ("done", now) if kind == "text" else ("queued", None)
    with connect(cfg) as db:
        db.execute("""INSERT INTO feedback(provider,sender,event,item,received,sent,forwarded,author,caption,kind,
                                            media,recognized,state,finished)
                      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(provider,sender,event,item) DO NOTHING""",
                   (*key, now, sent, int(forwarded), _clean(author, 200), _clean(caption, 4096), kind,
                    media, text, state, finished))
        return db.execute("SELECT id FROM feedback WHERE provider=? AND sender=? AND event=? AND item=?", key).fetchone()[0]


def save_forwarded_text(cfg: dict, *, user: dict, provider: str, sender_id, event_id: str,
                        author: str, text: str, timestamp, caption: str = "") -> int:
    if not is_owner(cfg, user, provider, sender_id):
        raise PermissionError("Недоступно")
    text = _clean(text, 100_000)
    if not text or not event_id:
        raise ValueError("Нет текста или идентификатора пересылки")
    if re.search(r"[?#&](?:token|start|verifier)=|/start\s+(?:login|link|invite|verify)_|"
                 r"/(?:verify|recover|confirm_login)\s+|tglogin:", caption + "\n" + text, re.IGNORECASE):
        raise ValueError("Отправьте сообщение без личной ссылки или кода входа.")
    return _store(cfg, (provider, str(sender_id), event_id, 0), timestamp=timestamp, forwarded=True,
                  author=author, caption=caption, kind="text", text=text)


def enqueue(cfg: dict, *, user: dict, provider: str, sender_id, event_id: str, item: int, kind: str,
            filename: str, size: int | None, forwarded: bool, author: str, caption: str, timestamp, download) -> int:
    """Commit bytes before acknowledging. Never persist URLs, bot credentials or remote filenames."""
    if not is_owner(cfg, user, provider, sender_id):
        raise PermissionError("Недоступно")
    if kind not in {"audio", "image"} or not event_id or not isinstance(item, int) or item < 0:
        raise ValueError("Нет идентификатора сообщения или неизвестный формат")
    key = (provider, str(sender_id), event_id, item)
    lookup = "SELECT id FROM feedback WHERE provider=? AND sender=? AND event=? AND item=?"
    with connect(cfg) as db:
        previous = db.execute(lookup, key).fetchone()
        if previous:
            return previous[0]
    limit = (50 if kind == "audio" and provider == "max" else 20) * 1024**2
    if size is not None and (type(size) is not int or not 0 <= size <= limit):
        raise ValueError("Вложение превышает допустимый размер")
    with tempfile.TemporaryDirectory(dir=directory(cfg)) as tmp:
        path = Path(tmp) / "media"
        download(path, limit)
        if not path.is_file() or not 0 < path.stat().st_size <= limit:
            raise ValueError("Пустое или слишком большое вложение")
        raw = path.read_bytes()
    if not is_owner(cfg, user, provider, sender_id):
        raise PermissionError("Недоступно")
    name = author if forwarded else user.get("display_name") or user["username"]
    return _store(cfg, key, timestamp=timestamp, forwarded=forwarded, author=name, caption=caption, kind=kind, media=raw)
