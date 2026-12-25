"""Session lifecycle helpers for the NiceGUI UI."""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Dict
from weakref import WeakValueDictionary

from nicegui import app
from nicegui.storage import USER_PREFIX, Storage, request_contextvar

from rag_catalog.core.cloud_drive import CloudDriveService

from .state import PageState, _get_auth_db, _username
from .telegram_login import WAITS as TELEGRAM_LOGIN_WAITS

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


class BrowserSessionStorage(Storage):
    """Publish a session to NiceGUI's request middleware only after loading it."""

    def __init__(self) -> None:
        super().__init__()
        self._load_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    async def _create_user_storage(self, session_id: str) -> None:
        # A page request can race an unload beacon with the same signed cookie.
        async with self._load_locks.setdefault(session_id, asyncio.Lock()):
            if session_id not in self._users:
                data = self._create_persistent_dict(f"{USER_PREFIX}{session_id}")
                await data.initialize()
                self._users[session_id] = data


def ensure_cloud_drive_user_home(state: PageState, user: Dict[str, Any] | None = None) -> None:
    """Best-effort personal Cloud Drive folder check for login/session restore."""
    try:
        cfg = dict(state.cfg or {})
        if not bool(cfg.get("cloud_drive_enabled")) or not str(cfg.get("cloud_drive_db_path") or "").strip():
            return
        current = user or state.current_user or {}
        from rag_catalog.core.roles import can_use_catalog
        if not can_use_catalog(current):
            return
        username = str(current.get("username") or "").strip().lower()
        if not username:
            return
        CloudDriveService.from_config(cfg).ensure_user_home_folder(username=username)
    except Exception:
        pass


def renew_browser_cookie() -> None:
    """Re-sign the same NiceGUI browser ID, never the server-side auth token."""
    # Recent Starlette only sends Set-Cookie on a modified session. Older
    # versions use a plain dict and already refresh it with every response.
    browser = app.storage.browser
    if "id" in browser and hasattr(browser, "mark_modified"):
        browser.mark_modified()


def _log_session_result(result: str) -> None:
    request = request_contextvar.get()
    if request is None:
        return
    agent = request.headers.get("user-agent", "")
    browser = next((name for marker, name in (
        ("YaBrowser/", "yandex"), ("Edg/", "edge"), ("Chrome/", "chrome"),
        ("Firefox/", "firefox"), ("Safari/", "safari"),
    ) if marker in agent), "other")
    if result == "no_login":
        if "session" not in request.cookies:
            result = "no_cookie"
        elif getattr(request.session, "modified", False):
            # NiceGUI had to assign a fresh ID despite receiving a cookie.
            result = "new_binding"
    logger.info("browser_session browser=%s result=%s", browser, result)


def restore_session(state: PageState, *, on_restored: Callable[[PageState], None] | None = None) -> None:
    """Restore the current user from browser session storage if possible."""
    try:
        stored_token = str(app.storage.user.get("auth_token") or "")
        if not stored_token:
            _log_session_result("no_login")
            return
        state.auth_token = stored_token
        state.current_user = _get_auth_db(state).get_user_by_session(stored_token)
        if state.current_user:
            renew_browser_cookie()
            _log_session_result("restored")
            ensure_cloud_drive_user_home(state)
            if on_restored is not None:
                on_restored(state)
            _get_auth_db(state).log_auth_event(username=_username(state), event_type="session_restore", ok=True)
            return
        state.session_expired = True
        state.auth_token = ""
        app.storage.user.pop("auth_token", None)
        _log_session_result("invalid_session")
    except Exception as exc:
        logger.warning("session_restore failed error=%s", type(exc).__name__)


def complete_login_session(state: PageState, user: Dict[str, Any], *, event_type: str) -> None:
    """Set the current user, create a persistent session token, and audit login."""
    token = prepare_login_session(state, user, event_type=event_type)
    apply_login_session(state, user, token)


def prepare_login_session(state: PageState, user: Dict[str, Any], *, event_type: str) -> str:
    """Perform the blocking persistence work required for a login."""
    auth_db = _get_auth_db(state)
    username = str(user.get("username") or "").strip().lower()
    token = auth_db.create_session(username=username)
    ensure_cloud_drive_user_home(state, user)
    auth_db.log_auth_event(username=username, event_type=event_type, ok=True)
    return token


def apply_login_session(state: PageState, user: Dict[str, Any], token: str) -> None:
    """Apply a prepared login to UI-owned state and browser storage."""
    state.current_user = user
    state.auth_token = token
    state.session_expired = False
    try:
        app.storage.user["auth_token"] = state.auth_token
        app.storage.user.pop(TELEGRAM_LOGIN_WAITS, None)
    except Exception as exc:
        logger.warning("session_persist failed error=%s", type(exc).__name__)


def logout_session(state: PageState) -> None:
    """Revoke current session, clear user state, and remove browser token."""
    auth_db = _get_auth_db(state)
    if state.auth_token:
        auth_db.revoke_session(state.auth_token)
    auth_db.log_auth_event(username=_username(state), event_type="logout", ok=True)
    state.current_user = None
    state.auth_token = ""
    try:
        app.storage.user.pop("auth_token", None)
        app.storage.user.pop(TELEGRAM_LOGIN_WAITS, None)
    except Exception:
        pass
