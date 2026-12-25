"""
api.py — FastAPI endpoint registrations for the NiceGUI app.

All routes are registered against NiceGUI's `app` (a Starlette/FastAPI instance)
at import time. This module must be imported before the server starts.

Depends on: .state, .system, .helpers, core modules.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import mimetypes
import re
import secrets
import tempfile
import time
import unicodedata
import uuid
from contextvars import ContextVar
from email.header import decode_header, make_header
from pathlib import Path
from typing import Annotated, Any, Dict, List

from fastapi import File, Header, HTTPException, Request, Response, UploadFile
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse
from itsdangerous import BadData, URLSafeTimedSerializer
from nicegui import app
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

from rag_catalog.core.client_diagnostics import CLOUD_FILES_VERSION as _CLOUD_FILES_VERSION
from rag_catalog.core.client_diagnostics import MAX_LOG_BYTES, ClientDiagnosticsDB
from rag_catalog.core.client_logs import MAX_EVENTS_PER_BATCH, ingest_client_events
from rag_catalog.core.cloud_drive import CloudDriveService
from rag_catalog.core.cloud_drive.operations import cloud_drive_backup_freshness, cloud_drive_operations_health
from rag_catalog.core.cloud_drive.shared_folders import SharedWriteBusy
from rag_catalog.core.rag_core import RAGSearcher, load_config
from rag_catalog.core.sqlite_runtime import cached_database
from rag_catalog.core.telemetry_db import TelemetryDB
from rag_catalog.core.user_auth_db import UserAuthDB
from rag_catalog.integrations.feedback_worker import register_feedback_worker
from rag_catalog.integrations.max_webhook import register_max_webhook

from . import helpers as _helpers
from .account_activation import register_activation_routes
from .auth_session import renew_browser_cookie
from .cloud_download import storage_download_response
from .helpers import (
    _cd_registry_acl_allows,
    _cd_registry_acl_filter,
    _cd_visible_trash,
    _cloud_drive_max_upload_bytes,
    _resolve_catalog_file,
)
from .loop_health import register_loop_watchdog
from .state import _users_db_path
from .system import _read_cloud_bootstrap_status, _recover_cloud_drive_jobs, _safe_int, _telemetry_db_path
from .telegram_login import register_telegram_login_route

_UPLOAD_CHUNK_BYTES = 1024 * 1024
register_loop_watchdog(app)
_RFC2047_FILENAME_PATTERN = re.compile(r"=\?[^?\s]+\?[bBqQ]\?[^?]*\?=")


def _write_bounded_upload(file: UploadFile, target: Any, *, max_bytes: int) -> int:
    def check_size(size: int) -> None:
        if size > max_bytes:
            raise HTTPException(
                status_code=413,
                detail=f"Файл превышает допустимый размер {max_bytes // (1024 * 1024)} МБ.",
            )

    # Starlette normally knows the size of the spooled part. Keep the streamed
    # check as well for unknown or inaccurate sizes.
    check_size(getattr(file, "size", None) or 0)
    written = 0
    while True:
        chunk = file.file.read(_UPLOAD_CHUNK_BYTES)
        if not chunk:
            return written
        written += len(chunk)
        check_size(written)
        target.write(chunk)


def _decode_upload_filename(value: str) -> str:
    filename = str(value or "").strip()
    if not filename or not _RFC2047_FILENAME_PATTERN.search(filename):
        return filename
    try:
        filename = str(make_header(decode_header(filename))).strip()
    except (LookupError, UnicodeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="Имя загружаемого файла имеет неверную кодировку.") from exc
    return unicodedata.normalize("NFC", filename)


AuthHeader = Annotated[str, Header(alias="Authorization")]
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
_CORRELATION_ID: ContextVar[str] = ContextVar("rag_correlation_id", default="")
_CORRELATION_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{8,128}$")
_ACTIVE_PREVIEW_SUFFIXES = {".css", ".htm", ".html", ".js", ".mjs", ".svg", ".xml", ".xhtml"}
_ACTIVE_PREVIEW_MEDIA_TYPES = {
    "application/javascript",
    "application/xhtml+xml",
    "application/xml",
    "image/svg+xml",
    "text/css",
    "text/html",
    "text/javascript",
    "text/xml",
}


def _normalise_correlation_id(value: str) -> str:
    candidate = str(value or "").strip()
    return candidate if _CORRELATION_ID_PATTERN.fullmatch(candidate) else uuid.uuid4().hex


@app.exception_handler(SharedWriteBusy)
async def _shared_write_busy(request: Request, exc: SharedWriteBusy) -> JSONResponse:
    return JSONResponse(status_code=503, headers={"Retry-After": "5"},
                        content={"detail": "Хранилище занято. Повторите запись через несколько секунд."})


@app.middleware("http")
async def _correlation_id_middleware(request: Request, call_next):
    correlation_id = _normalise_correlation_id(request.headers.get("X-Correlation-ID", ""))
    token = _CORRELATION_ID.set(correlation_id)
    request.state.correlation_id = correlation_id
    started = time.perf_counter()
    path = str(request.url.path)
    try:
        response = await call_next(request)
        response.headers["X-Correlation-ID"] = correlation_id
        if path.startswith("/api/"):
            logger.info(
                "api_request correlation_id=%s method=%s path=%s status=%s duration_ms=%.1f",
                correlation_id,
                request.method,
                path,
                response.status_code,
                (time.perf_counter() - started) * 1000.0,
            )
        return response
    except Exception:
        logger.exception(
            "api_request_failed correlation_id=%s method=%s path=%s duration_ms=%.1f",
            correlation_id,
            request.method,
            path,
            (time.perf_counter() - started) * 1000.0,
        )
        raise
    finally:
        _CORRELATION_ID.reset(token)


def _share_token_fingerprint(token: str) -> str:
    clean_token = str(token or "").strip()
    return hashlib.sha256(clean_token.encode("utf-8")).hexdigest()[:12] if clean_token else ""


def _require_public_links_enabled(cfg: Dict[str, Any]) -> None:
    if not bool(cfg.get("cloud_drive_public_links_enabled")):
        raise HTTPException(status_code=403, detail="Публичные ссылки отключены политикой Cloud Drive.")


# ─────────────────────────── auth helpers (API-only) ───────────────────────


def _get_api_auth_db(cfg: Dict[str, Any]) -> UserAuthDB:
    return cached_database(UserAuthDB, str(_users_db_path(cfg)))


register_activation_routes(app, lambda: _get_api_auth_db(load_config()))
register_telegram_login_route(app, lambda: _get_api_auth_db(load_config()))
register_max_webhook(app, load_config, _get_api_auth_db)
register_feedback_worker(app, load_config, _get_api_auth_db)


def _require_cloud_drive_api_user(
    cfg: Dict[str, Any],
    *,
    authorization: str = "",
    write: bool = False,
    admin_only: bool = False,
    ensure_home: bool = True,
) -> Dict[str, Any]:
    header = str(authorization or "").strip()
    token = ""
    if header.lower().startswith("bearer "):
        token = header[7:].strip()
    elif header:
        token = header
    if not token:
        try:
            token = str(app.storage.user.get("auth_token") or "").strip()
        except Exception:
            token = ""
    if not token:
        raise HTTPException(status_code=401, detail="Требуется авторизация.")
    user = _get_api_auth_db(cfg).get_user_by_session(token)
    if not user:
        raise HTTPException(status_code=401, detail="Сессия недействительна или истекла.")
    if str(user.get("status") or "") != "active":
        raise HTTPException(status_code=403, detail="Пользователь не активирован.")
    from rag_catalog.core.roles import can_use_catalog
    if not can_use_catalog(user):
        raise HTTPException(status_code=403, detail="Роль не предоставляет доступ к облаку.")
    if admin_only and str(user.get("role") or "") != "admin":
        raise HTTPException(status_code=403, detail="Недостаточно прав.")
    try:
        if ensure_home and cfg.get("cloud_drive_enabled") and str(cfg.get("cloud_drive_db_path") or "").strip():
            CloudDriveService.from_config(cfg).ensure_user_home_folder(username=str(user.get("username") or ""))
    except Exception:
        pass
    return user


def _audit_cloud_drive_api_event(
    cfg: Dict[str, Any],
    user: Dict[str, Any],
    action: str,
    *,
    ok: bool = True,
    details: Dict[str, Any] | None = None,
) -> None:
    """Best-effort audit log for Cloud Drive API operations."""
    try:
        if not str(cfg.get("telemetry_db_path") or cfg.get("qdrant_db_path") or "").strip():
            return
        event_details = dict(details or {})
        correlation_id = _CORRELATION_ID.get()
        if correlation_id:
            event_details.setdefault("correlation_id", correlation_id)
        telemetry = cached_database(TelemetryDB, str(_telemetry_db_path(cfg)))
        username = str(user.get("username") or "")
        if ok and action in {"changes", "sync_heartbeat"}:
            telemetry.queue_sync_poll(username=username, action=action, details=event_details)
            return
        telemetry.log_app_event(
            username=username,
            screen="api",
            feature="cloud_drive",
            action=action,
            ok=ok,
            details=event_details,
        )
    except Exception:
        pass


def _cloud_drive_path_allowed(
    cfg: Dict[str, Any],
    user: Dict[str, Any],
    path: str,
    *,
    service: CloudDriveService | None = None,
    required_level: str = "viewer",
) -> bool:
    return _cd_registry_acl_allows(cfg, user, path, service=service, required_level=required_level)


def _require_cloud_drive_path_access(
    cfg: Dict[str, Any],
    user: Dict[str, Any],
    path: str,
    *,
    service: CloudDriveService | None = None,
    required_level: str = "viewer",
    audit_action: str = "path_access",
    audit_details: Dict[str, Any] | None = None,
) -> None:
    if not _cloud_drive_path_allowed(cfg, user, path, service=service, required_level=required_level):
        details = {
            "path": str(path or "").strip(),
            "required_level": required_level,
            "error": "acl_denied",
        }
        details.update(audit_details or {})
        _audit_cloud_drive_api_event(cfg, user, audit_action, ok=False, details=details)
        raise HTTPException(status_code=403, detail="Нет доступа к этому пути Cloud Drive.")


def _safe_preview_response_options(path: str | Path, media_type: str) -> tuple[str, Dict[str, str]]:
    """Prevent user-controlled active content from executing on the app origin."""
    clean_media = str(media_type or "application/octet-stream").split(";", 1)[0].strip().lower()
    active = Path(str(path or "")).suffix.lower() in _ACTIVE_PREVIEW_SUFFIXES
    active = active or clean_media in _ACTIVE_PREVIEW_MEDIA_TYPES
    headers = {"X-Content-Type-Options": "nosniff"}
    if active:
        headers["Content-Security-Policy"] = "sandbox; default-src 'none'"
        return "text/plain; charset=utf-8", headers
    return str(media_type or "application/octet-stream"), headers


def _require_catalog_file_access(
    cfg: Dict[str, Any], user: Dict[str, Any], resolved: Path
) -> None:
    """Apply Cloud Drive ACLs to catalog files that are exposed by the viewer route."""
    if str(user.get("role") or "").strip().lower() == "admin":
        return
    if not str(cfg.get("cloud_drive_db_path") or "").strip():
        return
    try:
        service = CloudDriveService.from_config(cfg)
        node = service.registry.get_node_by_source_path(str(resolved))
        if node is None:
            catalog = Path(str(cfg.get("catalog_path") or "")).resolve()
            relative = str(resolved.relative_to(catalog)).replace("\\", "/")
            node = service.registry.get_node_by_path(relative)
    except Exception:
        node = None
        service = None
    if node is None or service is None:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "view_file",
            ok=False,
            details={"path": str(resolved), "error": "registry_node_unresolved"},
        )
        raise HTTPException(status_code=403, detail="Нет доступа к этому файлу каталога.")
    _require_cloud_drive_path_access(
        cfg,
        user,
        str(getattr(node, "path", "") or ""),
        service=service,
        audit_action="view_file",
        audit_details={"source_path": str(resolved)},
    )


def _require_sync_client_access(
    service: CloudDriveService, user: Dict[str, Any], client_id: str, *, admin_ok: bool = True
) -> None:
    clean_client = str(client_id or "").strip()
    if not clean_client:
        raise HTTPException(status_code=400, detail="Не задан client_id.")
    if admin_ok and str(user.get("role") or "") == "admin":
        return
    client = service.registry.get_sync_client(clean_client)
    if client is None:
        raise HTTPException(status_code=404, detail=f"Sync-клиент не найден: {clean_client}")
    if str(client.username or "").lower() != str(user.get("username") or "").lower():
        raise HTTPException(status_code=403, detail="Нет доступа к этому sync-клиенту.")


# ─────────────────────────── job serializer ────────────────────────────────


def _serialize_cloud_drive_job(job: Any) -> Dict[str, Any]:
    return {
        "id": str(job.id),
        "job_type": str(job.job_type),
        "status": str(job.status),
        "file_id": str(job.file_id or ""),
        "version_id": str(job.version_id or ""),
        "payload": dict(getattr(job, "payload", {}) or {}),
        "progress": dict(getattr(job, "progress", {}) or {}),
        "attempts": _safe_int(getattr(job, "attempts", 0), 0),
        "last_error": str(getattr(job, "last_error", "") or ""),
        "created_at": str(getattr(job, "created_at", "") or ""),
        "updated_at": str(getattr(job, "updated_at", "") or ""),
        "started_at": str(getattr(job, "started_at", "") or ""),
        "finished_at": str(getattr(job, "finished_at", "") or ""),
        "lease_owner": str(getattr(job, "lease_owner", "") or ""),
        "lease_until": str(getattr(job, "lease_until", "") or ""),
        "next_run_at": str(getattr(job, "next_run_at", "") or ""),
    }


# ─────────────────────────── Device auth endpoints ───────────────────────────


@app.post("/api/auth/device/code")
def api_device_code(request: Request) -> Dict[str, Any]:
    """Create a device code pair for browser-based auth. No credentials required."""
    from . import device_auth as _da

    base = str(request.base_url).rstrip("/")
    return _da.create_code(base)


@app.post("/api/auth/session/refresh", include_in_schema=False)
async def refresh_browser_session(request: Request) -> Response:
    """A socket event cannot update a browser cookie. Verify the browser over HTTP."""
    headers = {"Cache-Control": "no-store"}
    if (request.headers.get("origin") != f"{request.url.scheme}://{request.headers.get('host')}"
            or request.headers.get("sec-fetch-site", "same-origin") != "same-origin"):
        return Response(status_code=403, headers=headers)
    storage = app.storage.user
    token = storage.get("auth_token")
    if not token:
        return Response(status_code=401, headers=headers)
    user = await run_in_threadpool(lambda: _get_api_auth_db(load_config()).get_user_by_session(token))
    if not user or storage.get("auth_token") != token:
        return Response(status_code=401, headers=headers)
    renew_browser_cookie()
    return Response(status_code=204, headers=headers)


@app.get("/api/ping")
async def api_ping() -> Dict[str, Any]:
    """Health check — no auth required. Used by sync clients to test connectivity."""
    return {"ok": True, "service": "rag-catalog"}


_BROWSER_ACTIONS = frozenset("""
    page_open client_diag_ready browser_online browser_offline visibility_change
    pagehide pageshow beforeunload javascript_error unhandled_rejection_error
    socket_disconnect socket_connect_error socket_reconnect_attempt socket_reconnected
    socket_diagnostics_ready route_change connection_lost_visible connection_lost_hidden
    search_loading_visible search_loading_hidden preparing_error_visible preparing_error_hidden
    search_run_start search_render_final search_run_done search_schedule search_loading_render
""".split())
_BROWSER_ROUTES = frozenset(("/", "/search", "/explorer", "/cloud", "/shifts", "/fleet", "/payroll", "/settings",
                            "/index", "/stats", "/jobs", "/auth/device"))


def _browser_event_fields(payload: dict) -> tuple[str, str, dict]:
    """Accept old and new clients, but never persist arbitrary strings or nested objects."""
    action = payload.get("action")
    if not isinstance(action, str) or action not in _BROWSER_ACTIONS:
        action = "client_event"
    path = payload.get("path")
    path = path.partition("?")[0].partition("#")[0] if isinstance(path, str) else ""
    details = {}
    extra = payload.get("details")
    if not isinstance(extra, dict):
        extra = {}
    for key, source in (("elapsed_ms", payload), ("duration_ms", extra), ("downtime_ms", extra),
                        ("attempt", extra), ("request_id", extra), ("results", extra)):
        value = source.get(key)
        if type(value) is int and 0 <= value <= 2**53 - 1:
            details[key] = value
    for key, source in (("online", payload), ("connected", extra), ("persisted", extra)):
        if type(source.get(key)) is bool:
            details[key] = source[key]
    method = extra.get("method")
    if method in ("pushState", "replaceState", "popstate"):
        details["method"] = method
    return action, path if path in _BROWSER_ROUTES else "browser", details


@app.post("/api/ui-events")
async def api_ui_events(request: Request) -> Dict[str, Any]:
    """Best-effort browser diagnostics for page reloads, JS errors and websocket overlays."""
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    return await run_in_threadpool(_store_ui_event, *_browser_event_fields(payload if isinstance(payload, dict) else {}))


def _store_ui_event(action: str, screen: str, details: dict) -> Dict[str, Any]:
    cfg = load_config()
    username = ""
    try:
        token = str(app.storage.user.get("auth_token") or "").strip()
        if token:
            user = _get_api_auth_db(cfg).get_user_by_session(token)
            username = str((user or {}).get("username") or "")
    except Exception:
        username = ""
    try:
        cached_database(TelemetryDB, str(_telemetry_db_path(cfg))).log_app_event(
            username=username,
            screen=screen,
            feature="browser",
            action=action,
            ok=not action.endswith("_error") and "error" not in action,
            details=details,
        )
    except Exception:
        pass
    try:
        details_json = json.dumps(details, ensure_ascii=False, sort_keys=True, default=str)
        if len(details_json) > 4000:
            details_json = f"{details_json[:4000]}…"
        logger.info("browser_event action=%s username=%s details=%s", action, username, details_json)
    except Exception:
        pass
    return {"ok": True}


@app.post("/api/client-logs")
async def api_client_logs(request: Request, authorization: AuthHeader = "") -> Dict[str, Any]:
    """Журналы установленных клиентов (sync-агент, нативное окно, Cloud Files).

    До этого ошибки клиентов оставались в ``%LOCALAPPDATA%`` на машине
    пользователя, и сервер знал только «online/offline». События кладутся в ту
    же таблицу, что и браузерная диагностика, с ``feature='client'``.

    Имя пользователя берётся из токена, а не из тела запроса: клиент не может
    записать событие от чужого имени.
    """
    cfg = load_config()
    user = await run_in_threadpool(_require_cloud_drive_api_user, cfg, authorization=authorization)
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 1024 * 1024:
            raise HTTPException(status_code=413, detail="Client log body exceeds 1 MiB.")
        body.extend(chunk)
    try:
        payload = json.loads(body)
    except Exception:
        raise HTTPException(status_code=400, detail="Ожидается JSON.") from None
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Ожидается объект JSON.")

    events = payload.get("events")
    if not isinstance(events, list) or not events:
        raise HTTPException(status_code=400, detail="Пустой список events.")
    if len(events) > MAX_EVENTS_PER_BATCH:
        raise HTTPException(
            status_code=413,
            detail=f"Слишком большая пачка: максимум {MAX_EVENTS_PER_BATCH} событий за запрос.",
        )

    def store_events():
        return ingest_client_events(
            cached_database(TelemetryDB, str(_telemetry_db_path(cfg))),
            username=str(user.get("username") or ""),
            client=str(payload.get("client") or ""),
            device_id=str(payload.get("device_id") or ""),
            events=events,
            client_host=request.client.host if request.client else "",
            app_version=str(payload.get("app_version") or ""),
        )

    stored = await run_in_threadpool(store_events)
    return {"ok": True, "stored": stored, "received": len(events)}


def _diagnostics_access(cfg, authorization: str, client_id: str, *, admin: bool):
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=admin, ensure_home=False)
    service = CloudDriveService.from_config(cfg)
    if not client_id or client_id != client_id.strip():
        raise HTTPException(400, 'Invalid client id')
    if not admin:
        _require_sync_client_access(service, user, client_id, admin_ok=False)
    elif service.registry.get_sync_client(client_id) is None:
        raise HTTPException(404, 'Client not found')
    return user


@app.get('/api/cloud-drive/sync/diagnostics/pending')
def api_client_diagnostics_pending(client_id: str, authorization: AuthHeader = ''):
    cfg = load_config()
    _diagnostics_access(cfg, authorization, client_id, admin=False)
    return {'request_id': ClientDiagnosticsDB.from_config(cfg).pending_request_id(client_id)}


@app.post('/api/cloud-drive/sync/diagnostics/heartbeat')
async def api_client_diagnostics_heartbeat(request: Request, client_id: str, authorization: AuthHeader = ''):
    cfg = await run_in_threadpool(load_config)
    await run_in_threadpool(_diagnostics_access, cfg, authorization, client_id, admin=False)
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 8192:
            raise HTTPException(413, 'Heartbeat exceeds 8 KiB')
        body.extend(chunk)
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeError):
        raise HTTPException(400, 'Expected JSON object') from None
    fields = ('app_version', 'phase', 'state', 'last_error')
    if not isinstance(payload, dict) or any(not isinstance(payload.get(k), str) for k in fields):
        raise HTTPException(400, 'Expected heartbeat strings')
    if payload['phase'] not in {'registration', 'authorization', 'namespace', 'running', 'failed', 'stopped'}:
        raise HTTPException(400, 'Unknown startup phase')
    if payload['state'] not in {'Starting', 'Authorizing', 'Syncing', 'UpToDate', 'Offline', 'Error', 'Stopped'}:
        raise HTTPException(400, 'Unknown client state')
    root_key = payload.get('root_key', '')
    if not isinstance(root_key, str) or (root_key and not re.fullmatch(r'[a-f0-9]{32}', root_key)):
        raise HTTPException(400, 'Invalid root key')
    def record_heartbeat():
        store = ClientDiagnosticsDB.from_config(cfg)
        request_id = store.heartbeat(client_id, **{k: payload[k] for k in fields})
        return {'request_id': request_id,
                'recovery_request_id': store.poll_recovery(client_id, root_key)}

    return await run_in_threadpool(record_heartbeat)


@app.post('/api/cloud-drive/sync/recovery/request')
def api_client_recovery_request(client_id: str, authorization: AuthHeader = ''):
    cfg = load_config()
    user = _diagnostics_access(cfg, authorization, client_id, admin=True)
    row = ClientDiagnosticsDB.from_config(cfg).request_recovery(client_id, str(user['username']))
    _audit_cloud_drive_api_event(cfg, user, 'client_recovery_request', details={'client_id': client_id})
    return row


@app.post('/api/cloud-drive/sync/update/request')
def api_client_update_request(client_id: str, authorization: AuthHeader = ''):
    cfg = load_config()
    user = _diagnostics_access(cfg, authorization, client_id, admin=True)
    row = ClientDiagnosticsDB.from_config(cfg).request_update(client_id, str(user['username']), _CLOUD_FILES_VERSION)
    _audit_cloud_drive_api_event(cfg, user, 'client_update_request', details={'client_id': client_id})
    return row


@app.get('/api/cloud-drive/sync/update/pending')
def api_client_update_pending(client_id: str, app_version: str = '', authorization: AuthHeader = '', response: Response = None):
    cfg = load_config()
    _diagnostics_access(cfg, authorization, client_id, admin=False)
    row = ClientDiagnosticsDB.from_config(cfg).poll_update(client_id, app_version)
    if (response is not None and _pilot_is_newer() and row.get('target_version') == _PILOT_VERSION
            and not row.get('completed_at')):
        ticket = _PILOT_TICKETS.dumps([client_id, hashlib.sha256(authorization.encode()).hexdigest()])
        response.set_cookie(_PILOT_COOKIE, ticket, max_age=600, path='/api', secure=True,
                            httponly=True, samesite='strict')
        response.headers['Cache-Control'] = 'private, no-store'
    return {'requested': bool(row and not row['completed_at']), 'target_version': row.get('target_version', '')}


@app.post('/api/cloud-drive/sync/diagnostics/request')
def api_client_diagnostics_request(client_id: str, authorization: AuthHeader = ''):
    cfg = load_config()
    user = _diagnostics_access(cfg, authorization, client_id, admin=True)
    row = ClientDiagnosticsDB.from_config(cfg).request(client_id, str(user['username']))
    _audit_cloud_drive_api_event(cfg, user, 'client_log_request', details={'client_id': client_id})
    return {k: v for k, v in row.items() if k != 'log_text'}


@app.post('/api/cloud-drive/sync/diagnostics')
async def api_client_diagnostics_upload(request: Request, client_id: str, authorization: AuthHeader = ''):
    cfg = await run_in_threadpool(load_config)
    await run_in_threadpool(_diagnostics_access, cfg, authorization, client_id, admin=False)
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 1024 * 1024:
            raise HTTPException(413, 'Diagnostic upload exceeds 1 MiB')
        body.extend(chunk)
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeError):
        raise HTTPException(400, 'Expected JSON object') from None
    if not isinstance(payload, dict) or not isinstance(payload.get('log_text'), str):
        raise HTTPException(400, 'Expected log_text string')
    if len(payload['log_text'].encode('utf-8')) > MAX_LOG_BYTES:
        raise HTTPException(413, 'Log exceeds 256 KiB')
    def store_log():
        ClientDiagnosticsDB.from_config(cfg).submit(
            client_id, payload['log_text'], request_id=str(payload.get('request_id') or '')[:64],
            app_version=str(payload.get('app_version') or '')[:40],
        )

    await run_in_threadpool(store_log)
    return {'ok': True}


@app.get('/api/cloud-drive/sync/diagnostics')
def api_client_diagnostics_status(client_id: str, authorization: AuthHeader = ''):
    cfg = load_config()
    _diagnostics_access(cfg, authorization, client_id, admin=True)
    store = ClientDiagnosticsDB.from_config(cfg)
    row = store.read(client_id)
    return {**{k: v for k, v in row.items() if k != 'log_text'}, 'health': store.read_health(client_id),
            'recovery': store.read_recovery(client_id)}


@app.get('/api/cloud-drive/sync/diagnostics/download')
def api_client_diagnostics_download(client_id: str, authorization: AuthHeader = ''):
    cfg = load_config()
    user = _diagnostics_access(cfg, authorization, client_id, admin=True)
    row = ClientDiagnosticsDB.from_config(cfg).read(client_id)
    if not row['uploaded_at']:
        raise HTTPException(404, 'No client log received yet')
    _audit_cloud_drive_api_event(cfg, user, 'client_log_download', details={'client_id': client_id})
    return PlainTextResponse(row['log_text'], headers={
        'Content-Disposition': 'attachment; filename="RagCloudFiles.log"',
        'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
    })


# Bump this whenever packaging/build.ps1 produces a new exe
_SYNC_CLIENT_VERSION = "1.1.0"
_STABLE_DIRECTORY = Path(__file__).parents[3] / 'packaging' / 'dist' / 'cloud-files' / _CLOUD_FILES_VERSION
_PILOT_VERSION = "0.6.22"
_PILOT_DIRECTORY = Path(__file__).parents[3] / 'runtime' / 'client-pilots' / _PILOT_VERSION
_PILOT_COOKIE = "rag_cloud_files_pilot"
_PILOT_TICKETS = URLSafeTimedSerializer(secrets.token_bytes(32), salt='cloud-files-pilot')


def _pilot_is_newer():
    return tuple(map(int, _PILOT_VERSION.split('.'))) > tuple(map(int, _CLOUD_FILES_VERSION.split('.')))


def _pilot_release(request, authorization):
    if not _pilot_is_newer():
        return None
    if request is None or not authorization or not (ticket := request.cookies.get(_PILOT_COOKIE)):
        return None
    try:
        client_id, binding = _PILOT_TICKETS.loads(ticket, max_age=600)
        if not secrets.compare_digest(binding, hashlib.sha256(authorization.encode()).hexdigest()):
            return None
    except (BadData, TypeError, ValueError):
        return None
    cfg = load_config()
    _diagnostics_access(cfg, authorization, client_id, admin=False)
    row = ClientDiagnosticsDB.from_config(cfg).read_update(client_id)
    if row.get('target_version') != _PILOT_VERSION or row.get('completed_at'):
        return None
    release = _cloud_files_release_metadata(_PILOT_DIRECTORY)
    return (_PILOT_DIRECTORY, release) if release['available'] else None
_CLOUD_FILES_SHELL_VERSION = "0.4.0"


def _cloud_files_release_metadata(packaging: Path) -> Dict[str, Any]:
    executable = packaging / "RagCloudFiles.exe"
    checksum_file = packaging / "RagCloudFiles.exe.sha256"
    checksum = ""
    if executable.is_file() and checksum_file.is_file():
        fields = checksum_file.read_text(encoding="ascii").split(maxsplit=1)
        candidate = fields[0].lower() if fields else ""
        if len(candidate) == 64 and all(character in "0123456789abcdef" for character in candidate):
            checksum = candidate
    return {
        "available": executable.is_file() and bool(checksum),
        "sha256": checksum,
        "size_bytes": executable.stat().st_size if executable.is_file() else 0,
    }


def _cloud_files_shell_release_metadata(packaging: Path) -> Dict[str, Any]:
    package = packaging / f"RagCloudFilesShell-{_CLOUD_FILES_SHELL_VERSION}.msix"
    checksum_file = package.with_suffix(package.suffix + ".sha256")
    checksum = ""
    if package.is_file() and checksum_file.is_file():
        candidate = checksum_file.read_text(encoding="ascii").split(maxsplit=1)[0].strip().lower()
        if len(candidate) == 64 and all(character in "0123456789abcdef" for character in candidate):
            checksum = candidate
    return {
        "available": package.is_file() and bool(checksum),
        "path": package,
        "sha256": checksum,
        "size_bytes": package.stat().st_size if package.is_file() else 0,
    }


@app.get("/api/sync-client/version")
def api_sync_client_version(request: Request = None, response: Response = None, authorization: AuthHeader = "") -> Dict[str, Any]:
    """
    Return the latest sync-client version available on this server.
    No auth required — clients check this before/after authentication.
    """
    root = Path(__file__).parents[3]
    packaging = root / "packaging" / "dist"
    has_exe = (packaging / "rag_sync_client.exe").is_file()
    has_msi = (packaging / "RAGSyncClient.msi").is_file()
    cloud_files_release = _cloud_files_release_metadata(_STABLE_DIRECTORY)
    pilot = _pilot_release(request, authorization)
    if pilot:
        cloud_files_release = pilot[1]
    if response is not None:
        response.headers['Cache-Control'] = 'private, no-store'
        response.headers['Vary'] = 'Cookie, Authorization'
    cloud_files_shell = _cloud_files_shell_release_metadata(packaging)
    return {
        "version": _SYNC_CLIENT_VERSION,
        "has_exe": has_exe,
        "has_msi": has_msi,
        "has_cloud_files_exe": cloud_files_release["available"],
        "cloud_files_version": _PILOT_VERSION if pilot else _CLOUD_FILES_VERSION,
        "cloud_files_sha256": cloud_files_release["sha256"],
        "cloud_files_size_bytes": cloud_files_release["size_bytes"],
        "cloud_files_channel": "pilot" if pilot else "stable",
        "cloud_files_download_url": (
            "/api/cloud-drive/sync/client-download"
            + (f"?format=pilot-exe&v={_PILOT_VERSION}" if pilot else f"?format=cloud-files-exe&v={_CLOUD_FILES_VERSION}")
        ),
        "has_cloud_files_shell_msix": cloud_files_shell["available"],
        "cloud_files_shell_version": _CLOUD_FILES_SHELL_VERSION,
        "cloud_files_shell_sha256": cloud_files_shell["sha256"],
        "cloud_files_shell_size_bytes": cloud_files_shell["size_bytes"],
        "cloud_files_shell_download_url": (
            "/api/cloud-drive/sync/client-download"
            f"?format=cloud-files-shell-msix&v={_CLOUD_FILES_SHELL_VERSION}"
        ),
        "download_url": "/api/cloud-drive/sync/client-download?format=exe",
    }


@app.get("/api/auth/device/token")
def api_device_token(device_code: str = "") -> Dict[str, Any]:
    """Poll for device auth result. Returns 428 while pending, 200 with token when approved."""
    from . import device_auth as _da

    if not str(device_code or "").strip():
        raise HTTPException(status_code=400, detail="Не задан device_code.")
    result = _da.poll_token(device_code)
    status = result["status"]
    if status == "not_found":
        raise HTTPException(status_code=404, detail="device_code не найден или истёк.")
    if status == "pending":
        raise HTTPException(status_code=428, detail="authorization_pending")
    if status in ("expired", "denied"):
        raise HTTPException(status_code=400, detail=status)
    # approved — include canonical server URL so client can save it
    return {
        "token": result["token"],
        "username": result["username"],
        "server": result.get("server"),
    }


# ─────────────────────────── API routes ─────────────────────────────────────


@app.get("/api/view-file")
def api_view_file(path: str, authorization: AuthHeader = "") -> FileResponse:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    resolved = _resolve_catalog_file(cfg, path)
    if resolved is None:
        raise HTTPException(status_code=404, detail="Файл не найден или недоступен")
    _require_catalog_file_access(cfg, user, resolved)
    media_type = mimetypes.guess_type(str(resolved))[0] or "application/octet-stream"
    media_type, headers = _safe_preview_response_options(resolved, media_type)
    return FileResponse(str(resolved), media_type=media_type, filename=resolved.name, headers=headers)


# ─────────────────────────── public search API ─────────────────────────────

_API_SEARCH_MAX_LIMIT = 100
_API_SEARCH_SNIPPET_CHARS = 300


def _get_api_searcher(cfg: Dict[str, Any]) -> RAGSearcher:
    """Return the shared RAGSearcher used by the web UI (same cache as helpers._ensure_searcher)."""
    key = _helpers._searcher_cache_key(cfg)
    searcher = _helpers._SEARCHER_CACHE.get(key)
    if searcher is None or not searcher.connected:
        if not _helpers._qdrant_http_ready(cfg):
            raise HTTPException(status_code=503, detail="Qdrant недоступен. Повторите запрос позже.")
        try:
            searcher = _helpers._get_shared_searcher(cfg)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Поисковик не инициализирован: {exc}") from exc
    if not searcher.connected:
        raise HTTPException(status_code=503, detail="Нет подключения к Qdrant.")
    return searcher


def _api_run_search(
    searcher: RAGSearcher,
    *,
    query: str,
    query_original: str,
    limit: int,
    file_type: str | None,
    content_only: bool,
    title_only: bool,
    username: str,
    result_filter=None,
) -> List[Dict[str, Any]]:
    """Same retrieval path as helpers._run_catalog_search, but with telemetry source='api'."""
    results = _helpers._normalize_search_results(
        searcher.search(
            query,
            limit=limit,
            file_type=file_type,
            content_only=content_only,
            title_only=title_only,
            source="api",
            username=username,
            query_original=query_original,
            result_filter=result_filter,
        )
    )
    if results or content_only or title_only:
        return results
    if _helpers._relevance_gate_enabled(searcher):
        return []
    try:
        fallback = searcher._lexical_catalog_search(  # noqa: SLF001
            query=query,
            limit=max(limit, 10),
            file_type=file_type,
            content_only=False,
            title_only=title_only,
        )
    except Exception:
        return results
    return _helpers._normalize_search_results(fallback)[:limit]


def _api_search_snippet(item: Dict[str, Any]) -> str:
    text = str(item.get("text") or item.get("chunk_text") or "")
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > _API_SEARCH_SNIPPET_CHARS:
        return text[: _API_SEARCH_SNIPPET_CHARS - 1].rstrip() + "…"
    return text


def _serialize_search_result(item: Dict[str, Any]) -> Dict[str, Any]:
    try:
        score = round(float(item.get("score") or 0.0), 4)
    except (TypeError, ValueError):
        score = 0.0
    payload: Dict[str, Any] = {
        "path": str(item.get("full_path") or item.get("path") or ""),
        "filename": str(item.get("filename") or ""),
        "score": score,
        "snippet": _api_search_snippet(item),
        "page": item.get("page"),
        "sheet": str(item.get("sheet") or "") or None,
        "type": str(item.get("type") or ""),
        "extension": str(item.get("extension") or ""),
        "modified": item.get("modified"),
        "retrieval_source": str(item.get("retrieval_source") or ""),
    }
    for key in ("cloud_path", "cloud_file_id"):
        if item.get(key):
            payload[key] = str(item.get(key))
    duplicates = item.get("duplicates")
    if duplicates:
        payload["duplicates"] = [str(value) for value in duplicates]
    return payload


def _api_search_diagnostics(
    raw_results: List[Dict[str, Any]],
    results: List[Dict[str, Any]],
    *,
    parsed_query: Dict[str, Any],
    duration_ms: int,
) -> Dict[str, Any]:
    channels: Dict[str, int] = {}
    for item in results:
        sources = list(item.get("retrieval_sources") or [])
        if not sources and item.get("retrieval_source"):
            sources = [item.get("retrieval_source")]
        for source in sources:
            name = str(source or "").strip()
            if name:
                channels[name] = channels.get(name, 0) + 1
    diagnostics: Dict[str, Any] = {
        "channels": channels,
        "retrieved": len(raw_results),
        "acl_filtered": max(0, len(raw_results) - len(results)),
        "duplicates_collapsed": sum(int(item.get("duplicate_count") or 0) for item in results),
        "duration_ms": duration_ms,
    }
    if parsed_query.get("has_operators"):
        diagnostics["operators"] = {
            key: parsed_query.get(key)
            for key in (
                "semantic_query",
                "must_phrases",
                "excluded_words",
                "prefix_terms",
                "file_type_filter",
                "date_from",
                "date_to",
                "path_filter",
            )
            if parsed_query.get(key)
        }
    return diagnostics


@app.get("/api/search")
def api_search(
    q: str = "",
    limit: int = 10,
    type: str = "",  # noqa: A002 - public query-string name
    content_only: bool = False,
    title_only: bool = False,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    """Public catalog search with the same retrieval and ACL filtering as the web UI."""
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    query = re.sub(r"\s+", " ", str(q or "")).strip()
    if not query:
        raise HTTPException(status_code=400, detail="Не задан параметр q.")
    try:
        clean_limit = int(limit)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="Параметр limit должен быть целым числом.") from exc
    if clean_limit < 1 or clean_limit > _API_SEARCH_MAX_LIMIT:
        raise HTTPException(
            status_code=400, detail=f"Параметр limit должен быть в диапазоне 1..{_API_SEARCH_MAX_LIMIT}."
        )
    if content_only and title_only:
        raise HTTPException(status_code=400, detail="content_only и title_only нельзя задавать одновременно.")
    file_type = str(type or "").strip().lower()
    if file_type and not file_type.startswith("."):
        file_type = "." + file_type

    parsed_query = _helpers._parse_search_query(query)
    semantic_query = str(parsed_query.get("semantic_query") or query)
    effective_file_type = str(parsed_query.get("file_type_filter") or file_type or "") or None
    username = str(user.get("username") or "")

    started = time.perf_counter()
    try:
        metadata = _helpers._search_distributions(
            cfg, user, parsed_query, limit=clean_limit, file_type=effective_file_type,
            content_only=content_only,
        )
        if _helpers._distribution_scope(parsed_query):
            raw_results = results = metadata
        else:
            raw_results = _api_run_search(
                _get_api_searcher(cfg),
                query=semantic_query,
                query_original=query,
                limit=clean_limit,
                file_type=effective_file_type,
                content_only=bool(content_only),
                title_only=bool(title_only),
                username=username,
                result_filter=_helpers._cd_acl_result_filter(cfg, user),
            )
            allowed = _helpers._filter_cloud_drive_search_results(cfg, user, raw_results)
            if metadata:
                raw_results = [*raw_results, *metadata]
                allowed = _helpers._merge_search_results(allowed, metadata, limit=len(raw_results))
            results = _helpers._apply_query_operators(allowed, parsed_query)[:clean_limit]
    except HTTPException:
        raise
    except Exception as exc:
        logging.getLogger(__name__).exception("api_search failed for %r", query)
        _audit_cloud_drive_api_event(cfg, user, "api_search", ok=False, details={"query": query, "error": str(exc)})
        raise HTTPException(status_code=500, detail=f"Ошибка поиска: {exc}") from exc
    duration_ms = int((time.perf_counter() - started) * 1000)
    diagnostics = _api_search_diagnostics(
        raw_results, results, parsed_query=parsed_query, duration_ms=duration_ms
    )
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "api_search",
        details={"query": query, "results": len(results), "retrieved": len(raw_results), "duration_ms": duration_ms},
    )
    return {
        "query": query,
        "total": len(results),
        "results": [_serialize_search_result(item) for item in results],
        "diagnostics": diagnostics,
    }


@app.get("/api/cloud-drive/bootstrap-status")
def api_cloud_drive_bootstrap_status(authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    return _read_cloud_bootstrap_status(cfg)


@app.post("/api/cloud-drive/bootstrap-recover")
def api_cloud_drive_bootstrap_recover(authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    result = _recover_cloud_drive_jobs(cfg)
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "bootstrap_recover",
        ok=bool(result.get("ok")),
        details={
            "recovered_jobs": result.get("recovered_jobs"),
            "legacy_state_recovered": result.get("legacy_state_recovered"),
            "error": result.get("error", ""),
        },
    )
    return result


@app.get("/api/cloud-drive/bootstrap-jobs")
def api_cloud_drive_bootstrap_jobs(limit: int = 20, authorization: AuthHeader = "") -> List[Dict[str, Any]]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    jobs = service.list_bootstrap_jobs(limit=max(1, min(int(limit), 100)))
    return [_serialize_cloud_drive_job(job) for job in jobs]


@app.get("/api/cloud-drive/jobs")
def api_cloud_drive_jobs(job_type: str = "", limit: int = 20, authorization: AuthHeader = "") -> List[Dict[str, Any]]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    jobs = service.list_jobs(job_type=str(job_type or "").strip(), limit=max(1, min(int(limit), 100)))
    return [_serialize_cloud_drive_job(job) for job in jobs]


@app.get("/api/cloud-drive/import-sources")
def api_cloud_drive_import_sources(
    enabled_only: bool = False,
    limit: int = 200,
    authorization: AuthHeader = "",
) -> List[Dict[str, Any]]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    return service.list_import_sources(enabled_only=bool(enabled_only), limit=max(1, min(int(limit or 200), 1000)))


@app.post("/api/cloud-drive/import-sources")
def api_cloud_drive_import_source_upsert(
    name: str = "",
    source_path: str = "",
    target_path: str = "",
    import_files: bool = True,
    enabled: bool = True,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    try:
        source = service.upsert_import_source(
            name=name,
            source_path=source_path,
            target_path=target_path,
            import_files=bool(import_files),
            enabled=bool(enabled),
            created_by=str(user.get("username") or ""),
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "import_source_upsert",
            ok=False,
            details={"source_path": source_path, "target_path": target_path, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "import_source_upsert",
        details={
            "source_id": source.get("id"),
            "source_path": source.get("source_path"),
            "target_path": source.get("target_path"),
        },
    )
    return source


@app.post("/api/cloud-drive/import-sources/enable")
def api_cloud_drive_import_source_enable(
    source_id: str = "",
    enabled: bool = True,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    try:
        source = service.set_import_source_enabled(source_id, bool(enabled))
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "import_source_enable",
            ok=False,
            details={"source_id": source_id, "enabled": enabled, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "import_source_enable", details={"source_id": source.get("id"), "enabled": source.get("enabled")}
    )
    return source


@app.post("/api/cloud-drive/import-sources/run")
def api_cloud_drive_import_source_run(
    source_id: str = "",
    max_files: int = 0,
    run_now: bool = False,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    try:
        job = service.create_import_job(source_id=source_id, max_files=(int(max_files or 0) or None))
        result: Dict[str, Any] = {"job": _serialize_cloud_drive_job(job)}
        if run_now:
            stats = service.run_import_job(job.id)
            latest = service.get_job(job.id)
            result = {
                "job": _serialize_cloud_drive_job(latest or job),
                "stats": stats,
            }
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "import_source_run", ok=False, details={"source_id": source_id, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "import_source_run",
        details={"source_id": source_id, "job_id": result["job"].get("id"), "run_now": run_now},
    )
    return result


@app.get("/api/user-groups")
def api_user_groups(
    include_archived: bool = False,
    authorization: AuthHeader = "",
) -> List[Dict[str, Any]]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    is_admin = str(user.get("role") or "") == "admin"
    groups = _get_api_auth_db(cfg).list_groups(include_archived=bool(include_archived and is_admin))
    if is_admin:
        return groups
    return [
        {"id": group.get("id"), "name": group.get("name"), "description": group.get("description", "")}
        for group in groups
        if str(group.get("status") or "") == "active"
    ]


@app.post("/api/user-groups")
def api_user_group_create(
    name: str = "",
    description: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True, admin_only=True)
    try:
        group = _get_api_auth_db(cfg).create_group(
            name=name,
            description=description,
            created_by=str(user.get("username") or ""),
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "group_create", ok=False, details={"name": name, "error": str(exc)})
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "group_create", details={"group_id": group.get("id"), "name": group.get("name")}
    )
    return group


@app.patch("/api/user-groups")
def api_user_group_update(
    group_id: str = "",
    name: str = "",
    description: str = "",
    status: str = "active",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True, admin_only=True)
    try:
        group = _get_api_auth_db(cfg).update_group(
            group_id=group_id,
            name=name,
            description=description,
            status=status,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "group_update", ok=False, details={"group_id": group_id, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))
    if group is None:
        raise HTTPException(status_code=404, detail="Группа не найдена.")
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "group_update",
        details={"group_id": group.get("id"), "name": group.get("name"), "status": group.get("status")},
    )
    return group


@app.post("/api/user-groups/members")
def api_user_group_member_add(
    group_id: str = "",
    username: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True, admin_only=True)
    try:
        added = _get_api_auth_db(cfg).add_group_member(
            group_id=group_id,
            username=username,
            added_by=str(user.get("username") or ""),
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "group_member_add",
            ok=False,
            details={"group_id": group_id, "username": username, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "group_member_add", ok=added, details={"group_id": group_id, "username": username}
    )
    return {"ok": bool(added), "group_id": str(group_id or "").strip(), "username": str(username or "").strip().lower()}


@app.delete("/api/user-groups/members")
def api_user_group_member_remove(
    group_id: str = "",
    username: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True, admin_only=True)
    removed = _get_api_auth_db(cfg).remove_group_member(group_id=group_id, username=username)
    _audit_cloud_drive_api_event(
        cfg, user, "group_member_remove", ok=removed, details={"group_id": group_id, "username": username}
    )
    return {
        "ok": bool(removed),
        "group_id": str(group_id or "").strip(),
        "username": str(username or "").strip().lower(),
    }


@app.post("/api/cloud-drive/permissions")
def api_cloud_drive_permissions(
    subject_type: str = "",
    subject_id: str = "",
    path: str = "",
    resource_type: str = "",
    resource_id: str = "",
    access_level: str = "viewer",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    clean_subject_type = str(subject_type or "").strip().lower()
    if clean_subject_type == "group":
        group = _get_api_auth_db(cfg).get_group(subject_id)
        if group is None or str(group.get("status") or "") != "active":
            raise HTTPException(status_code=400, detail="Активная группа не найдена.")
        subject_id = str(group.get("id") or "")
    is_admin = str(user.get("role") or "") == "admin"
    if not is_admin:
        if not str(path or "").strip():
            raise HTTPException(status_code=400, detail="Для выдачи доступа пользователем нужен path.")
        if str(resource_type or "").strip() or str(resource_id or "").strip():
            raise HTTPException(status_code=403, detail="Только админ может выдавать доступ по resource_id.")
        if str(access_level or "viewer").strip().lower() not in {"viewer", "read", "editor", "write"}:
            raise HTTPException(status_code=403, detail="Пользователь может выдавать только чтение или редактирование.")
        if clean_subject_type not in {"user", "group", "*"}:
            raise HTTPException(
                status_code=403, detail="Пользователь может открыть доступ всем, пользователю или группе."
            )
        _require_cloud_drive_path_access(
            cfg, user, path, service=service, required_level="editor", audit_action="permissions_grant"
        )
    try:
        if str(path or "").strip() or not str(resource_type or "").strip():
            permission = service.grant_path_permission(
                subject_type=subject_type,
                subject_id=subject_id,
                path=path,
                access_level=access_level,
            )
        else:
            permission = service.grant_permission(
                subject_type=subject_type,
                subject_id=subject_id,
                resource_type=resource_type,
                resource_id=resource_id,
                access_level=access_level,
            )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "permissions_grant",
            ok=False,
            details={"subject_type": subject_type, "subject_id": subject_id, "path": path, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(cfg, user, "permissions_grant", details=permission)
    return permission


@app.get("/api/cloud-drive/permissions")
def api_cloud_drive_permissions_list(
    path: str = "",
    authorization: AuthHeader = "",
) -> List[Dict[str, Any]]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    if str(user.get("role") or "") != "admin":
        if not str(path or "").strip():
            raise HTTPException(status_code=400, detail="Для пользователя нужен path.")
        _require_cloud_drive_path_access(
            cfg, user, path, service=service, required_level="editor", audit_action="permissions_list"
        )
    return service.list_permissions(path=path)


@app.delete("/api/cloud-drive/permissions")
def api_cloud_drive_permission_revoke(
    permission_id: str = "",
    path: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    if str(user.get("role") or "") != "admin":
        if not str(path or "").strip():
            raise HTTPException(status_code=400, detail="Для пользователя нужен path.")
        _require_cloud_drive_path_access(
            cfg, user, path, service=service, required_level="admin", audit_action="permissions_revoke"
        )
        node = service.registry.get_node_by_path(path)
        direct_ids = {str(path).strip().replace("\\", "/").strip("/"), str(getattr(node, "id", "") or "")}
        allowed_ids = {
            str(item.get("id") or "") for item in service.list_permissions(path=path)
            if item.get("resource_type") in {"path", "file", "folder"}
            and str(item.get("resource_id") or "") in direct_ids
        }
        if str(permission_id or "").strip() not in allowed_ids:
            raise HTTPException(status_code=403, detail="Нет прав на отзыв этого доступа.")
    ok = service.revoke_permission(permission_id)
    _audit_cloud_drive_api_event(
        cfg, user, "permissions_revoke", ok=ok, details={"permission_id": permission_id, "path": path}
    )
    return {"ok": bool(ok), "permission_id": str(permission_id or "").strip()}


@app.post("/api/cloud-drive/share-links")
def api_cloud_drive_share_link_create(
    request: Request,
    path: str = "",
    expires_at: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    _require_public_links_enabled(cfg)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(
        cfg, user, path, service=service, required_level="editor", audit_action="share_link_create"
    )
    try:
        link = service.create_share_link(
            path=path,
            created_by=str(user.get("username") or ""),
            expires_at=expires_at,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "share_link_create", ok=False, details={"path": path, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))
    base = _helpers._distribution_public_origin(cfg, path) or str(request.base_url).rstrip("/")
    link["url"] = f"{base}{link.get('url_path')}"
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "share_link_create",
        details={"path": path, "token_fingerprint": _share_token_fingerprint(str(link.get("token") or ""))},
    )
    return link


@app.get("/api/cloud-drive/share-links")
def api_cloud_drive_share_links(
    path: str = "",
    include_inactive: bool = False,
    authorization: AuthHeader = "",
) -> List[Dict[str, Any]]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    clean_path = str(path or "").strip().replace("\\", "/").strip("/")
    if str(user.get("role") or "") != "admin":
        if not clean_path:
            raise HTTPException(status_code=400, detail="Для пользователя нужен path.")
        _require_cloud_drive_path_access(
            cfg, user, clean_path, service=service, required_level="editor", audit_action="share_links_list"
        )
    links = service.list_share_links(path=clean_path, include_inactive=bool(include_inactive))
    _audit_cloud_drive_api_event(cfg, user, "share_links_list", details={"path": clean_path, "count": len(links)})
    return links


@app.delete("/api/cloud-drive/share-links")
def api_cloud_drive_share_link_revoke(
    token: str = "",
    path: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    clean_path = str(path or "").strip().replace("\\", "/").strip("/")
    clean_token = str(token or "").strip()
    if not clean_path:
        raise HTTPException(status_code=400, detail="Для отзыва публичной ссылки нужен path.")
    _require_cloud_drive_path_access(
        cfg, user, clean_path, service=service, required_level="editor", audit_action="share_link_revoke"
    )
    allowed_tokens = {
        str(item.get("token") or "") for item in service.list_share_links(path=clean_path, include_inactive=True)
    }
    if not clean_token or clean_token not in allowed_tokens:
        raise HTTPException(status_code=404, detail="Публичная ссылка не найдена для указанного пути.")
    ok = service.revoke_share_link(clean_token)
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "share_link_revoke",
        ok=ok,
        details={"path": clean_path, "token_fingerprint": _share_token_fingerprint(clean_token)},
    )
    return {"ok": bool(ok), "path": clean_path}


def _require_public_share_access(
    cfg: Dict[str, Any], service: CloudDriveService, token: str, path: str = "", *, audit_action: str
) -> str:
    audit_user: Dict[str, Any] = {"username": "public-share"}
    audit_base = {
        "path": str(path or "").strip(),
        "token_fingerprint": _share_token_fingerprint(token),
    }
    link = service.registry.get_share_link(token)
    if link is None:
        _audit_cloud_drive_api_event(
            cfg, audit_user, audit_action, ok=False, details={**audit_base, "error": "link_missing_or_expired"}
        )
        raise HTTPException(status_code=404, detail="Публичная ссылка не найдена или истекла.")
    effective_path = str(path or link.get("path") or "").strip()
    if not service.registry.share_link_can_access(token=token, path=effective_path, required_level="viewer"):
        _audit_cloud_drive_api_event(
            cfg,
            audit_user,
            audit_action,
            ok=False,
            details={**audit_base, "path": effective_path, "error": "acl_denied"},
        )
        raise HTTPException(status_code=403, detail="Публичная ссылка не даёт доступ к этому пути.")
    return effective_path


@app.get("/api/cloud-drive/public/node")
def api_cloud_drive_public_node(token: str = "", path: str = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_public_links_enabled(cfg)
    service = CloudDriveService.from_config(cfg)
    effective_path = _require_public_share_access(cfg, service, token, path, audit_action="public_view_node")
    try:
        result = service.get_node(effective_path)
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            {"username": "public-share"},
            "public_view_node",
            ok=False,
            details={"path": effective_path, "token_fingerprint": _share_token_fingerprint(token), "error": str(exc)},
        )
        raise HTTPException(status_code=404, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        {"username": "public-share"},
        "public_view_node",
        details={"path": effective_path, "token_fingerprint": _share_token_fingerprint(token)},
    )
    return result


@app.get("/api/cloud-drive/public/list")
def api_cloud_drive_public_list(token: str = "", path: str = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_public_links_enabled(cfg)
    service = CloudDriveService.from_config(cfg)
    effective_path = _require_public_share_access(cfg, service, token, path, audit_action="public_list_directory")
    try:
        result = service.list_directory(effective_path)
    except RuntimeError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    result["folders"] = [
        item
        for item in result.get("folders", [])
        if service.registry.share_link_can_access(
            token=token, path=str(item.get("path") or ""), required_level="viewer"
        )
    ]
    result["files"] = [
        item
        for item in result.get("files", [])
        if service.registry.share_link_can_access(
            token=token, path=str(item.get("path") or ""), required_level="viewer"
        )
    ]
    _audit_cloud_drive_api_event(
        cfg,
        {"username": "public-share"},
        "public_list_directory",
        details={"path": effective_path, "token_fingerprint": _share_token_fingerprint(token)},
    )
    return result


@app.get("/api/cloud-drive/public/download")
def api_cloud_drive_public_download(
    token: str = "", path: str = "", byte_range: Annotated[str, Header(alias="Range")] = ""
):
    cfg = load_config()
    _require_public_links_enabled(cfg)
    service = CloudDriveService.from_config(cfg)
    effective_path = _require_public_share_access(cfg, service, token, path, audit_action="public_download")
    try:
        descriptor = service.get_download_descriptor(effective_path)
    except RuntimeError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    if descriptor.get("mode") == "storage_stream":
        return storage_download_response(service.storage, descriptor, byte_range)
    if descriptor.get("mode") != "local_file":
        if descriptor.get("mode") == "redirect_url" and descriptor.get("url"):
            return RedirectResponse(str(descriptor["url"]))
        raise HTTPException(status_code=501, detail="Этот storage backend пока не поддерживает download.")
    _audit_cloud_drive_api_event(
        cfg,
        {"username": "public-share"},
        "public_download",
        details={"path": effective_path, "token_fingerprint": _share_token_fingerprint(token)},
    )
    return FileResponse(
        path=str(descriptor["file_path"]),
        media_type=str(descriptor["mime_type"]),
        filename=str(descriptor["filename"]),
    )


@app.get("/api/cloud-drive/job")
def api_cloud_drive_job(job_id: str, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    job = service.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job не найден: {job_id}")
    return _serialize_cloud_drive_job(job)


@app.post("/api/cloud-drive/jobs/recover-stale")
def api_cloud_drive_jobs_recover_stale(
    job_types: str = "reindex,cleanup",
    lease_timeout_seconds: int = 3600,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    types = [part.strip() for part in str(job_types or "").split(",") if part.strip()]
    recovered = service.recover_stale_jobs(
        job_types=types or None,
        lease_timeout_seconds=max(1, int(lease_timeout_seconds or 3600)),
        limit=500,
    )
    _audit_cloud_drive_api_event(cfg, user, "jobs_recover_stale", details={"job_types": types, "recovered": recovered})
    return {"ok": True, "recovered": recovered, "job_types": types}


@app.get("/api/cloud-drive/file-statuses")
def api_cloud_drive_file_statuses(
    file_ids: str = "", paths: str = "", authorization: AuthHeader = ""
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    ids = [part.strip() for part in str(file_ids or "").split(",") if part.strip()]
    for path in [part.strip() for part in str(paths or "").split(",") if part.strip()]:
        _require_cloud_drive_path_access(cfg, user, path, service=service, audit_action="file_statuses")
        file_row = service.registry.get_file_by_path(path)
        if file_row is not None:
            ids.append(file_row.id)
    ids = list(dict.fromkeys(ids))
    if str(user.get("role") or "") != "admin":
        allowed_ids: list[str] = []
        for file_id in ids:
            file_row = service.registry.get_file_by_id(file_id)
            if file_row is not None and _cloud_drive_path_allowed(cfg, user, file_row.path, service=service):
                allowed_ids.append(file_id)
        ids = allowed_ids
    jobs = service.registry.list_latest_jobs_for_files(ids)
    return {file_id: _serialize_cloud_drive_job(job) for file_id, job in jobs.items()}


@app.get("/api/cloud-drive/job-latest")
def api_cloud_drive_job_latest(job_type: str, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    clean_type = str(job_type or "").strip()
    if not clean_type:
        raise HTTPException(status_code=400, detail="Не задан job_type.")
    service = CloudDriveService.from_config(cfg)
    job = service.get_latest_job(job_type=clean_type)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Jobs типа не найдены: {clean_type}")
    return _serialize_cloud_drive_job(job)


@app.get("/api/cloud-drive/storage-health")
def api_cloud_drive_storage_health(authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    health = service.get_storage_health()
    backup = cloud_drive_backup_freshness(cfg)
    return {
        "backend": health.backend,
        "ok": health.ok,
        "writable": health.writable,
        "target": health.target,
        "error": health.error,
        "backup": backup,
    }


@app.get("/api/operations/health")
def api_operations_health(authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    result = cloud_drive_operations_health(cfg)
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "operations_health",
        ok=bool(result.get("ok")),
        details={"status": result.get("status"), "pilot_ready": result.get("pilot_ready")},
    )
    return result


@app.get("/api/cloud-drive/index-coverage")
def api_cloud_drive_index_coverage(sample_limit: int = 25, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    index_state_path = Path(str(cfg.get("qdrant_db_path") or "")) / "index_state.db"
    return service.get_index_coverage(
        index_state_db_path=str(index_state_path),
        sample_limit=max(1, min(int(sample_limit or 25), 500)),
    )


@app.post("/api/cloud-drive/index-coverage/repair")
def api_cloud_drive_index_coverage_repair(
    scopes: str = "missing,stale,error",
    limit: int = 100,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    index_state_path = Path(str(cfg.get("qdrant_db_path") or "")) / "index_state.db"
    try:
        result = service.enqueue_index_coverage_repair(
            index_state_db_path=str(index_state_path),
            scopes=scopes,
            limit=limit,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "index_coverage_repair",
            ok=False,
            details={"scopes": scopes, "limit": limit, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "index_coverage_repair",
        details={"scopes": scopes, "limit": limit, "queued": result.get("queued")},
    )
    return result


@app.post("/api/cloud-drive/index-coverage/quarantine-unavailable")
def api_cloud_drive_index_coverage_quarantine_unavailable(
    limit: int = 100,
    dry_run: bool = True,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    index_state_path = Path(str(cfg.get("qdrant_db_path") or "")) / "index_state.db"
    try:
        result = service.quarantine_unavailable_index_coverage(
            index_state_db_path=str(index_state_path),
            limit=limit,
            dry_run=dry_run,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "index_coverage_quarantine_unavailable",
            ok=False,
            details={"limit": limit, "dry_run": dry_run, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "index_coverage_quarantine_unavailable",
        details={
            "limit": limit,
            "dry_run": dry_run,
            "candidates": result.get("candidates"),
            "quarantined": result.get("quarantined"),
        },
    )
    return result


@app.get("/api/cloud-drive/node")
def api_cloud_drive_node(path: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    _require_cloud_drive_path_access(cfg, user, path, audit_action="view_node")
    service = CloudDriveService.from_config(cfg)
    try:
        result = service.get_node(path)
        _audit_cloud_drive_api_event(cfg, user, "view_node", details={"path": path})
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "view_node", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=404, detail=str(exc))


@app.get("/api/cloud-drive/list")
def api_cloud_drive_list(path: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    _require_cloud_drive_path_access(cfg, user, path, audit_action="list_directory")
    service = CloudDriveService.from_config(cfg)
    try:
        result = service.list_directory(path)
        result["folders"] = [
            item
            for item in result.get("folders", [])
            if _cloud_drive_path_allowed(cfg, user, str(item.get("path") or ""), service=service)
        ]
        result["files"] = [
            item
            for item in result.get("files", [])
            if _cloud_drive_path_allowed(cfg, user, str(item.get("path") or ""), service=service)
        ]
        _audit_cloud_drive_api_event(cfg, user, "list_directory", details={"path": path})
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "list_directory", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=404, detail=str(exc))


@app.get("/api/cloud-drive/search")
def api_cloud_drive_search(
    query: str = "",
    path: str = "",
    limit: int = 50,
    offset: int = 0,
    node_type: str = "",
    extension: str = "",
    mime_type: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    _require_cloud_drive_path_access(cfg, user, path, audit_action="search_nodes")
    clean_query = str(query or "").strip()
    if not clean_query:
        raise HTTPException(status_code=400, detail="Не задан query.")
    service = CloudDriveService.from_config(cfg)
    clean_limit = max(1, min(int(limit or 50), 500))
    clean_offset = max(0, int(offset or 0))
    try:
        result = service.search_nodes(
            query=clean_query,
            path=path,
            limit=clean_limit,
            offset=clean_offset,
            node_type=node_type,
            extension=extension,
            mime_type=mime_type,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "search_nodes", ok=False, details={"path": path, "query": clean_query, "error": str(exc)}
        )
        raise HTTPException(status_code=404, detail=str(exc))
    items = [
        item
        for item in result.get("items", [])
        if _cloud_drive_path_allowed(cfg, user, str(item.get("path") or ""), service=service)
    ]
    next_offset = result.get("next_offset")
    while len(items) < clean_limit and next_offset is not None:
        extra_offset = int(next_offset)
        try:
            extra = service.search_nodes(
                query=clean_query,
                path=path,
                limit=clean_limit,
                offset=extra_offset,
                node_type=node_type,
                extension=extension,
                mime_type=mime_type,
            )
        except RuntimeError:
            break
        consumed = 0
        for item in extra.get("items", []):
            consumed += 1
            if _cloud_drive_path_allowed(cfg, user, str(item.get("path") or ""), service=service):
                items.append(item)
                if len(items) >= clean_limit:
                    break
        if len(items) >= clean_limit:
            candidate_offset = extra_offset + consumed
            next_offset = candidate_offset if candidate_offset < int(extra.get("total") or 0) else None
        else:
            next_offset = extra.get("next_offset")
    result["items"] = items[:clean_limit]
    result["count"] = len(result["items"])
    result["next_offset"] = next_offset
    result["filters"] = {
        "node_type": str(node_type or "").strip().lower(),
        "extension": str(extension or "").strip().lower().lstrip("."),
        "mime_type": str(mime_type or "").strip().lower(),
    }
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "search_nodes",
        details={"path": path, "query": clean_query, "count": result["count"], "offset": clean_offset},
    )
    return result


_scan_waiters: dict[str, int] = {}


@app.get("/api/cloud-drive/sync/scan-wakeup")
async def api_scan_wakeup(request: Request, since: int = 0, authorization: AuthHeader = "") -> Dict[str, Any]:
    """An authorized wake-up only; the existing changes feed delivers actual metadata."""
    from rag_catalog.core.cloud_drive.scan_arrivals import arrivals

    def identity():
        cfg = load_config()
        return cfg, _require_cloud_drive_api_user(cfg, authorization=authorization, ensure_home=False)

    def visible(paths):
        cfg, user = identity()  # Recheck revocation at delivery, not just at subscription.
        service = CloudDriveService.from_config(cfg)
        return any(_cloud_drive_path_allowed(cfg, user, p, service=service) for p in paths)

    cfg, user = await run_in_threadpool(identity)
    name = user["username"]
    if not any(x.get("path") == "Сканы" for x in cfg.get("cloud_drive_shared_folders") or []):
        raise HTTPException(404)
    if _scan_waiters.get(name, 0) >= 4 or sum(_scan_waiters.values()) >= 100:
        raise HTTPException(429)
    _scan_waiters[name] = _scan_waiters.get(name, 0) + 1
    try:
        start = time.monotonic_ns()
        cursor = since if start - 90_000_000_000 <= since <= start and since > 0 else start
        while True:
            now, paths = arrivals.read(cursor)
            cursor = now
            if paths and await run_in_threadpool(visible, paths):
                return {"cursor": cursor, "refresh": True}
            if now - start >= 25_000_000_000 or await request.is_disconnected():
                return {"cursor": cursor, "refresh": False}
            await asyncio.sleep(0.5)
    finally:
        _scan_waiters[name] -= 1
        if not _scan_waiters[name]:
            del _scan_waiters[name]


@app.get("/api/cloud-drive/changes")
def api_cloud_drive_changes(since: str = "", limit: int = 500, authorization: AuthHeader = "") -> Dict[str, Any]:
    started = time.perf_counter()
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    authorized = time.perf_counter()
    service = CloudDriveService.from_config(cfg)
    result = service.list_changes(since=since, limit=max(1, min(int(limit or 500), 5000)))
    fetched = time.perf_counter()
    # Returning an empty success here would advance the cursor and make a
    # transient registry failure look like a page of revoked or removed files.
    try:
        changes = _cd_registry_acl_filter(cfg, user, result["changes"], service=service, require_complete=True)
    except Exception as exc:
        _audit_cloud_drive_api_event(cfg, user, "changes", ok=False, details={"reason": "acl_unavailable"})
        raise HTTPException(status_code=503, detail="Проверка доступа временно недоступна.",
                            headers={"Retry-After": "5"}) from exc
    result["changes"] = changes
    result["count"] = len(changes)
    filtered = time.perf_counter()
    result["acl_revision"] = _cloud_drive_acl_revision(cfg, user, service)
    revision = time.perf_counter()
    _audit_cloud_drive_api_event(cfg, user, "changes", details={"since": since, "count": len(changes)})
    finished = time.perf_counter()
    if finished - started >= 1:
        logger.info(
            "slow_changes count=%d auth_ms=%.0f registry_ms=%.0f acl_ms=%.0f revision_ms=%.0f audit_ms=%.0f handler_ms=%.0f",
            len(changes), (authorized - started) * 1000, (fetched - authorized) * 1000,
            (filtered - fetched) * 1000, (revision - filtered) * 1000,
            (finished - revision) * 1000, (finished - started) * 1000,
        )
    return result


def _cloud_drive_acl_revision(
    cfg: Dict[str, Any], user: Dict[str, Any], service: CloudDriveService
) -> str:
    """Fingerprint visibility inputs so clients can promptly reconcile ACL revocations."""
    payload = {
        "config_acl": cfg.get("cloud_drive_acl") or {},
        "username": str(user.get("username") or "").strip().lower(),
        "role": str(user.get("role") or "").strip().lower(),
        "groups": sorted(str(group_id) for group_id in (user.get("group_ids") or [])),
        "permissions": service.list_permissions(),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


@app.get("/api/cloud-drive/sync/clients")
def api_cloud_drive_sync_clients(
    username: str = "", include_offline: bool = True, limit: int = 100, authorization: AuthHeader = ""
) -> List[Dict[str, Any]]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    requested_username = str(username or "").strip().lower()
    if str(user.get("role") or "") != "admin":
        requested_username = str(user.get("username") or "").strip().lower()
    clients = service.list_sync_clients(
        username=requested_username,
        include_offline=bool(include_offline),
        limit=max(1, min(int(limit or 100), 1000)),
    )
    _audit_cloud_drive_api_event(
        cfg, user, "sync_clients", details={"username": requested_username, "count": len(clients)}
    )
    return clients


@app.post("/api/cloud-drive/sync/clients")
def api_cloud_drive_sync_client_register(
    device_id: str = "",
    display_name: str = "",
    platform: str = "",
    status: str = "online",
    metadata_json: str = "{}",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    try:
        metadata = json.loads(str(metadata_json or "{}"))
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="metadata_json должен быть JSON-объектом.")
    if not isinstance(metadata, dict):
        raise HTTPException(status_code=400, detail="metadata_json должен быть JSON-объектом.")
    service = CloudDriveService.from_config(cfg)
    try:
        client = service.register_sync_client(
            username=str(user.get("username") or ""),
            device_id=device_id,
            display_name=display_name,
            platform=platform,
            status=status,
            metadata=metadata,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "sync_client_register", ok=False, details={"device_id": device_id, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "sync_client_register", details={"client_id": client.get("id"), "device_id": device_id}
    )
    return client


@app.get("/api/cloud-drive/sync/pairs")
def api_cloud_drive_sync_pairs(
    client_id: str = "", enabled_only: bool = False, authorization: AuthHeader = ""
) -> List[Dict[str, Any]]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    if client_id:
        _require_sync_client_access(service, user, client_id)
    username = "" if str(user.get("role") or "") == "admin" else str(user.get("username") or "")
    pairs = service.list_sync_pairs(username=username, client_id=client_id, enabled_only=bool(enabled_only))
    _audit_cloud_drive_api_event(cfg, user, "sync_pairs", details={"client_id": client_id, "count": len(pairs)})
    return pairs


@app.get("/api/cloud-drive/sync/client-download")
def api_cloud_drive_sync_client_download(
    format: str = "auto",
    authorization: AuthHeader = "",
    request: Request = None,
):
    cfg = load_config()
    _require_cloud_drive_api_user(cfg, authorization=authorization)
    root = Path(__file__).parents[3]
    packaging = root / "packaging" / "dist"
    fmt = str(format or "auto").strip().lower()
    if fmt == "pilot-exe":
        pilot = _pilot_release(request, authorization)
        if not pilot:
            raise HTTPException(404)
        return FileResponse(pilot[0] / 'RagCloudFiles.exe', media_type='application/octet-stream',
                            filename=f'RagCloudFiles-{_PILOT_VERSION}.exe', headers={'Cache-Control': 'private, no-store'})
    if fmt == "py":
        candidates = [
            (root / "rag_sync_client.py", "text/x-python", "rag_sync_client.py"),
        ]
    elif fmt == "cloud-files-exe":
        release = _cloud_files_release_metadata(_STABLE_DIRECTORY)
        if not release["available"]:
            raise HTTPException(503, detail="Проверенный выпуск диска Windows пока недоступен.")
        candidates = [
            (
                _STABLE_DIRECTORY / "RagCloudFiles.exe",
                "application/octet-stream",
                f"RagCloudFiles-{_CLOUD_FILES_VERSION}.exe",
            ),
        ]
    elif fmt == "cloud-files-shell-msix":
        shell_release = _cloud_files_shell_release_metadata(packaging)
        candidates = (
            [
                (
                    shell_release["path"],
                    "application/msix",
                    f"RagCloudFilesShell-{_CLOUD_FILES_SHELL_VERSION}.msix",
                ),
            ]
            if shell_release["available"]
            else []
        )
    elif fmt == "msi":
        candidates = [
            (packaging / "RAGSyncClient.msi", "application/x-msi", "RAGSyncClient.msi"),
        ]
    elif fmt == "exe":
        candidates = [
            (packaging / "RAGSyncClientSetup.exe", "application/octet-stream", "RAGSyncClientSetup.exe"),
            (packaging / "rag_sync_client.exe", "application/octet-stream", "rag_sync_client.exe"),
        ]
    else:  # auto: msi > exe installer > bare exe > py
        candidates = [
            (packaging / "RAGSyncClient.msi", "application/x-msi", "RAGSyncClient.msi"),
            (packaging / "RAGSyncClientSetup.exe", "application/octet-stream", "RAGSyncClientSetup.exe"),
            (packaging / "rag_sync_client.exe", "application/octet-stream", "rag_sync_client.exe"),
            (root / "rag_sync_client.py", "text/x-python", "rag_sync_client.py"),
        ]
    for path, mime, filename in candidates:
        if path.is_file():
            return FileResponse(
                path=str(path),
                media_type=mime,
                filename=filename,
                headers={
                    "Cache-Control": "no-store, max-age=0",
                    "Pragma": "no-cache",
                    "Content-Disposition": f"attachment; filename={filename}",
                    **(
                        {
                            "X-RAG-Cloud-Files-Version": _CLOUD_FILES_VERSION,
                            "X-RAG-Cloud-Files-SHA256": str(release["sha256"]),
                        }
                        if fmt == "cloud-files-exe"
                        else {}
                    ),
                },
            )
    raise HTTPException(
        status_code=404, detail="Sync-клиент не найден. Соберите установщик командой packaging/build.ps1."
    )


@app.post("/api/cloud-drive/sync/heartbeat")
def api_cloud_drive_sync_heartbeat(
    client_id: str = "",
    status: str = "online",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, ensure_home=False)
    service = CloudDriveService.from_config(cfg)
    _require_sync_client_access(service, user, client_id)
    ok = service.registry.update_sync_client_status(client_id, status)
    if not ok:
        raise HTTPException(status_code=404, detail=f"Sync-клиент не найден: {client_id}")
    _audit_cloud_drive_api_event(cfg, user, "sync_heartbeat", details={"client_id": client_id, "status": status})
    return {"ok": True, "client_id": client_id, "status": status}


@app.post("/api/cloud-drive/sync/pairs")
def api_cloud_drive_sync_pair_upsert(
    client_id: str = "",
    local_path: str = "",
    cloud_path: str = "",
    conflict_policy: str = "ask",
    enabled: bool = True,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_sync_client_access(service, user, client_id)
    _require_cloud_drive_path_access(
        cfg, user, cloud_path, service=service, required_level="editor", audit_action="sync_pair_upsert"
    )
    try:
        pair = service.upsert_sync_pair(
            client_id=client_id,
            local_path=local_path,
            cloud_path=cloud_path,
            conflict_policy=conflict_policy,
            enabled=bool(enabled),
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "sync_pair_upsert",
            ok=False,
            details={"client_id": client_id, "cloud_path": cloud_path, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "sync_pair_upsert",
        details={"client_id": client_id, "pair_id": pair.get("id"), "cloud_path": cloud_path},
    )
    return pair


@app.post("/api/cloud-drive/sync/pairs/delete")
def api_cloud_drive_sync_pair_delete(
    pair_id: str = "", client_id: str = "", authorization: AuthHeader = ""
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_sync_client_access(service, user, client_id)
    result = service.delete_sync_pair(pair_id, client_id=client_id)
    _audit_cloud_drive_api_event(
        cfg, user, "sync_pair_delete", details={"pair_id": pair_id, "client_id": client_id, "ok": result.get("ok")}
    )
    return result


@app.get("/api/cloud-drive/sync/selective")
def api_cloud_drive_sync_selective(client_id: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    if client_id:
        _require_sync_client_access(service, user, client_id)
    username = "" if str(user.get("role") or "") == "admin" else str(user.get("username") or "")
    result = service.list_selective_sync_paths(username=username, client_id=client_id)
    _audit_cloud_drive_api_event(
        cfg, user, "sync_selective", details={"client_id": client_id, "count": result.get("count")}
    )
    return result


@app.post("/api/cloud-drive/sync/selective")
def api_cloud_drive_sync_selective_set(
    client_id: str = "",
    paths: str = "",
    mode: str = "exclude",
    replace: bool = True,
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_sync_client_access(service, user, client_id)
    path_values = [part.strip() for part in str(paths or "").split(",") if part.strip()]
    for path in path_values:
        _require_cloud_drive_path_access(
            cfg, user, path, service=service, required_level="editor", audit_action="sync_selective_set"
        )
    try:
        result = service.set_selective_sync_paths(
            client_id=client_id, paths=path_values, mode=mode, replace=bool(replace)
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "sync_selective_set", ok=False, details={"client_id": client_id, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "sync_selective_set", details={"client_id": client_id, "count": result.get("count")}
    )
    return result


@app.get("/api/cloud-drive/sync/conflicts")
def api_cloud_drive_sync_conflicts(
    status: str = "open", client_id: str = "", limit: int = 100, authorization: AuthHeader = ""
) -> List[Dict[str, Any]]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    if client_id:
        _require_sync_client_access(service, user, client_id)
    username = "" if str(user.get("role") or "") == "admin" else str(user.get("username") or "")
    conflicts = service.list_sync_conflicts(
        username=username,
        client_id=client_id,
        status=status,
        limit=max(1, min(int(limit or 100), 1000)),
    )
    _audit_cloud_drive_api_event(
        cfg, user, "sync_conflicts", details={"status": status, "client_id": client_id, "count": len(conflicts)}
    )
    return conflicts


@app.post("/api/cloud-drive/sync/conflicts")
def api_cloud_drive_sync_conflict_record(
    client_id: str = "",
    path: str = "",
    conflict_type: str = "",
    pair_id: str = "",
    local_path: str = "",
    cloud_path: str = "",
    local_version: str = "",
    cloud_version: str = "",
    details_json: str = "{}",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_sync_client_access(service, user, client_id)
    if cloud_path or path:
        _require_cloud_drive_path_access(
            cfg, user, cloud_path or path, service=service, required_level="editor", audit_action="sync_conflict_record"
        )
    try:
        details = json.loads(str(details_json or "{}"))
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="details_json должен быть JSON-объектом.")
    if not isinstance(details, dict):
        raise HTTPException(status_code=400, detail="details_json должен быть JSON-объектом.")
    try:
        conflict = service.record_sync_conflict(
            client_id=client_id,
            pair_id=pair_id,
            path=path,
            local_path=local_path,
            cloud_path=cloud_path,
            conflict_type=conflict_type,
            local_version=local_version,
            cloud_version=cloud_version,
            details=details,
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "sync_conflict_record",
            ok=False,
            details={"client_id": client_id, "path": path, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg,
        user,
        "sync_conflict_record",
        details={"client_id": client_id, "conflict_id": conflict.get("id"), "path": path},
    )
    return conflict


@app.post("/api/cloud-drive/sync/conflicts/resolve")
def api_cloud_drive_sync_conflict_resolve(
    conflict_id: str = "",
    resolution: str = "",
    authorization: AuthHeader = "",
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    existing = service.registry.list_sync_conflicts(status="all", limit=1000)
    conflict = next((item for item in existing if item.id == str(conflict_id or "").strip()), None)
    if conflict is None:
        raise HTTPException(status_code=404, detail=f"Sync-конфликт не найден: {conflict_id}")
    _require_sync_client_access(service, user, conflict.client_id)
    try:
        result = service.resolve_sync_conflict(
            conflict_id,
            resolution=resolution,
            resolved_by=str(user.get("username") or ""),
        )
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "sync_conflict_resolve", ok=False, details={"conflict_id": conflict_id, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "sync_conflict_resolve", details={"conflict_id": conflict_id, "resolution": resolution}
    )
    return result


@app.post("/api/cloud-drive/folders")
def api_cloud_drive_create_folder(
    parent_path: str = "", name: str = "", authorization: AuthHeader = ""
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    is_root = not str(parent_path or "").strip().replace("\\", "/").strip("/")
    creator = str(user.get("username") or "").strip() if is_root else ""
    if is_root and not creator:
        raise HTTPException(status_code=403, detail="Не определён создатель папки.")
    if not is_root:
        _require_cloud_drive_path_access(
            cfg, user, parent_path, service=service, required_level="editor", audit_action="create_folder"
        )
    try:
        result = service.create_folder(parent_path=parent_path, name=name, created_by=creator)
        _audit_cloud_drive_api_event(
            cfg, user, "create_folder", details={"parent_path": parent_path, "name": name, "path": result.get("path")}
        )
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "create_folder", ok=False, details={"parent_path": parent_path, "name": name, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/cloud-drive/download")
def api_cloud_drive_download(
    path: str, authorization: AuthHeader = "", byte_range: Annotated[str, Header(alias="Range")] = "",
    member: str = "",
):
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    _require_cloud_drive_path_access(cfg, user, path, audit_action="download")
    service = CloudDriveService.from_config(cfg)
    try:
        descriptor = service.get_download_descriptor(path)
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "download", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=404, detail=str(exc))
    if member:
        return _archive_member_response(service, descriptor, member, inline=False)
    if descriptor.get("mode") == "storage_stream":
        response = storage_download_response(service.storage, descriptor, byte_range)
        _audit_cloud_drive_api_event(cfg, user, "download", details={"path": path, "mode": "storage_stream"})
        return response
    if descriptor.get("mode") != "local_file":
        if descriptor.get("mode") == "redirect_url" and descriptor.get("url"):
            _audit_cloud_drive_api_event(
                cfg,
                user,
                "download",
                details={"path": path, "filename": descriptor.get("filename"), "mode": "redirect_url"},
            )
            return RedirectResponse(str(descriptor["url"]))
        _audit_cloud_drive_api_event(
            cfg, user, "download", ok=False, details={"path": path, "mode": descriptor.get("mode")}
        )
        raise HTTPException(status_code=501, detail="Этот storage backend пока не поддерживает download.")
    _audit_cloud_drive_api_event(cfg, user, "download", details={"path": path, "filename": descriptor.get("filename")})
    return FileResponse(
        path=str(descriptor["file_path"]),
        media_type=str(descriptor["mime_type"]),
        filename=str(descriptor["filename"]),
    )


@app.get("/api/cloud-drive/preview")
def api_cloud_drive_preview(
    path: str, authorization: AuthHeader = "", byte_range: Annotated[str, Header(alias="Range")] = "",
    member: str = "",
):
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(cfg, user, path, service=service, audit_action="preview")
    try:
        descriptor = service.get_download_descriptor(path)
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "preview", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=404, detail=str(exc))
    if member:
        return _archive_member_response(service, descriptor, member, inline=True)
    if descriptor.get("mode") == "storage_stream":
        media_type, headers = _safe_preview_response_options(descriptor['filename'], descriptor['mime_type'])
        return storage_download_response(
            service.storage, descriptor, byte_range, inline=True, media_type=media_type, headers=headers,
        )
    if descriptor.get("mode") != "local_file":
        if descriptor.get("mode") == "redirect_url" and descriptor.get("url"):
            _audit_cloud_drive_api_event(
                cfg,
                user,
                "preview",
                details={"path": path, "filename": descriptor.get("filename"), "mode": "redirect_url"},
            )
            return RedirectResponse(str(descriptor["url"]))
        _audit_cloud_drive_api_event(
            cfg, user, "preview", ok=False, details={"path": path, "mode": descriptor.get("mode")}
        )
        raise HTTPException(status_code=501, detail="Этот storage backend пока не поддерживает preview.")
    _audit_cloud_drive_api_event(cfg, user, "preview", details={"path": path, "filename": descriptor.get("filename")})
    media_type, headers = _safe_preview_response_options(
        str(descriptor.get("filename") or path),
        str(descriptor["mime_type"]),
    )
    return FileResponse(
        path=str(descriptor["file_path"]),
        media_type=media_type,
        filename=str(descriptor["filename"]),
        content_disposition_type="inline",
        headers=headers,
    )


def _archive_member_response(service, descriptor: dict, member: str, *, inline: bool):
    from rag_catalog.core.archive_preview import prepare_member

    try:
        temp, target = prepare_member(service.storage, descriptor, member)
    except BlockingIOError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except TimeoutError as exc:
        raise HTTPException(status_code=504, detail=str(exc)) from exc
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    filename = member.replace("\\", "/").rsplit("/", 1)[-1]
    mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
    media_type, headers = _safe_preview_response_options(filename, mime)
    return FileResponse(
        path=target, filename=filename, media_type=media_type,
        content_disposition_type="inline" if inline else "attachment",
        headers={**headers, "Cache-Control": "private, no-store"},
        background=BackgroundTask(temp.cleanup),
    )


@app.post("/api/cloud-drive/upload")
async def api_cloud_drive_upload(
    parent_path: str = "", file: UploadFile = File(...), authorization: AuthHeader = ""
) -> Dict[str, Any]:
    # Keep copying, storage commits and cleanup in one worker, including on cancellation.
    return await run_in_threadpool(_store_cloud_drive_upload, parent_path, file, authorization)


def _store_cloud_drive_upload(parent_path: str, file: UploadFile, authorization: str) -> Dict[str, Any]:
    filename = _decode_upload_filename(str(file.filename or "")) if file is not None else ""
    if not filename:
        raise HTTPException(status_code=400, detail="Не передан файл для загрузки.")
    if filename in {".", ".."} or any(char in filename for char in "/\\:\x00"):
        raise HTTPException(status_code=400, detail="Недопустимое имя файла.")
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    clean_parent = str(parent_path or "").strip().replace("\\", "/").strip("/")
    target_path = f"{clean_parent}/{filename}" if clean_parent else filename

    def require_upload_access() -> None:
        # Updating a shared file does not require permission to create siblings.
        access_path = target_path if service.registry.get_file_by_path(target_path) is not None else clean_parent
        _require_cloud_drive_path_access(
            cfg, user, access_path, service=service, required_level="editor", audit_action="upload"
        )

    require_upload_access()
    suffix = Path(filename).suffix
    max_upload_bytes = _cloud_drive_max_upload_bytes(cfg, clean_parent)
    tmp_path = ""
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            tmp_path = tmp.name
            _write_bounded_upload(file, tmp, max_bytes=max_upload_bytes)
        require_upload_access()
        result = service.upload_file(
            parent_path=parent_path,
            filename=filename,
            source_path=tmp_path,
            mime_type=str(file.content_type or "").strip(),
        )
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "upload",
            details={"parent_path": parent_path, "filename": result.get("name"), "path": result.get("path"),
                     "content_integrity": result.get("content_integrity")},
        )
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "upload",
            ok=False,
            details={"parent_path": parent_path, "filename": filename, "error": str(exc)},
        )
        raise HTTPException(status_code=400, detail=str(exc))
    finally:
        if tmp_path:
            try:
                Path(tmp_path).unlink(missing_ok=True)
            except OSError:
                pass


@app.get("/api/cloud-drive/versions")
def api_cloud_drive_versions(path: str, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    _require_cloud_drive_path_access(cfg, user, path, audit_action="versions")
    service = CloudDriveService.from_config(cfg)
    try:
        result = service.list_versions(path)
        _audit_cloud_drive_api_event(
            cfg, user, "versions", details={"path": path, "count": len(result.get("versions", []))}
        )
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "versions", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=404, detail=str(exc))


@app.post("/api/cloud-drive/move")
def api_cloud_drive_move(
    source_path: str = "", dest_parent_path: str = "", new_name: str = "", authorization: AuthHeader = ""
) -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(
        cfg,
        user,
        source_path,
        service=service,
        required_level="editor",
        audit_action="move",
        audit_details={"path_role": "source"},
    )
    _require_cloud_drive_path_access(
        cfg,
        user,
        dest_parent_path,
        service=service,
        required_level="editor",
        audit_action="move",
        audit_details={"path_role": "destination"},
    )
    try:
        result = service.move_node(source_path=source_path, dest_parent_path=dest_parent_path, new_name=new_name)
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "move",
            details={
                "source_path": source_path,
                "dest_parent_path": dest_parent_path,
                "new_name": new_name,
                "result": result,
            },
        )
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg,
            user,
            "move",
            ok=False,
            details={
                "source_path": source_path,
                "dest_parent_path": dest_parent_path,
                "new_name": new_name,
                "error": str(exc),
            },
        )
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/cloud-drive/rename")
def api_cloud_drive_rename(path: str = "", new_name: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(cfg, user, path, service=service, required_level="editor", audit_action="rename")
    node = service.registry.get_node_by_path(path)
    if node is None:
        _audit_cloud_drive_api_event(
            cfg, user, "rename", ok=False, details={"path": path, "new_name": new_name, "error": "not_found"}
        )
        raise HTTPException(status_code=404, detail=f"Узел не найден: {path}")
    parent_path = node.path.rsplit("/", 1)[0] if "/" in node.path else ""
    try:
        result = service.move_node(source_path=path, dest_parent_path=parent_path, new_name=new_name)
        _audit_cloud_drive_api_event(
            cfg, user, "rename", details={"path": path, "new_name": new_name, "result": result}
        )
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(
            cfg, user, "rename", ok=False, details={"path": path, "new_name": new_name, "error": str(exc)}
        )
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/cloud-drive/delete")
def api_cloud_drive_delete(path: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(cfg, user, path, service=service, required_level="editor", audit_action="delete")
    try:
        result = service.delete_node(path)
        _audit_cloud_drive_api_event(cfg, user, "delete", details={"path": path, "result": result})
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "delete", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/cloud-drive/trash")
def api_cloud_drive_trash(limit: int = 200, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization)
    service = CloudDriveService.from_config(cfg)
    items = _cd_visible_trash(cfg, user, service, limit=limit)
    payload = {"items": items, "count": len(items)}
    _audit_cloud_drive_api_event(cfg, user, "trash", details={"count": len(items)})
    return payload


@app.post("/api/cloud-drive/restore")
def api_cloud_drive_restore(path: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(cfg, user, path, service=service, required_level="editor", audit_action="restore")
    try:
        result = service.restore_node(path)
        _audit_cloud_drive_api_event(cfg, user, "restore", details={"path": path, "result": result})
        return result
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "restore", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/cloud-drive/reindex")
def api_cloud_drive_reindex(path: str = "", authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, write=True)
    service = CloudDriveService.from_config(cfg)
    _require_cloud_drive_path_access(cfg, user, path, service=service, required_level="editor", audit_action="reindex")
    try:
        job = service.enqueue_reindex(path)
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "reindex", ok=False, details={"path": path, "error": str(exc)})
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(cfg, user, "reindex", details={"path": path, "job_id": job.id})
    return _serialize_cloud_drive_job(job)


@app.post("/api/cloud-drive/job-run")
def api_cloud_drive_job_run(job_id: str, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    try:
        job = service.run_reindex_job(job_id, index_config=cfg)
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "job_run", ok=False, details={"job_id": job_id, "error": str(exc)})
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "job_run", details={"job_id": job_id, "status": job.status, "job_type": job.job_type}
    )
    return _serialize_cloud_drive_job(job)


@app.post("/api/cloud-drive/job-retry")
def api_cloud_drive_job_retry(job_id: str, authorization: AuthHeader = "") -> Dict[str, Any]:
    cfg = load_config()
    user = _require_cloud_drive_api_user(cfg, authorization=authorization, admin_only=True)
    service = CloudDriveService.from_config(cfg)
    try:
        job = service.retry_job(job_id)
    except RuntimeError as exc:
        _audit_cloud_drive_api_event(cfg, user, "job_retry", ok=False, details={"job_id": job_id, "error": str(exc)})
        raise HTTPException(status_code=400, detail=str(exc))
    _audit_cloud_drive_api_event(
        cfg, user, "job_retry", details={"job_id": job_id, "new_job_id": job.id, "job_type": job.job_type}
    )
    return _serialize_cloud_drive_job(job)
