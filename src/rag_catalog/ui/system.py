"""Process management, scheduler, and recovery helpers for the NiceGUI app."""
from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import IO, Any, Dict, List, Optional

import psutil

from rag_catalog.core import nightly_index
from rag_catalog.core.cloud_drive import CloudDriveService
from rag_catalog.core.log_history import open_run_log
from rag_catalog.core.process_status import process_is_alive
from rag_catalog.core.sqlite_runtime import cached_database
from rag_catalog.core.telemetry_db import TelemetryDB

PROJECT_ROOT = Path(__file__).resolve().parents[3]

_STAGE_LABELS: Dict[str, str] = {
    nightly_index.STAGE: "Ночной: быстрый проход и дозагрузка",
    "all": "Все этапы",
    "full": "full",
    "metadata": "metadata",
    "small": "быстрый проход",
    "large": "полный проход",
    "ocr": "OCR",
}

# ── Module-level globals ───────────────────────────────────────────────────
_RECOVERY_LOCK = threading.Lock()
_RECOVERY_WATCHDOG_STARTED = False
_RECOVERY_WATCHDOG_INTERVAL_SEC = 45
_FAILED_RUN_RECENCY_SEC = 4 * 3600  # 4 hours: covers server restarts and maintenance windows
_FAILED_RESTART_COOLDOWN_SEC = 90
_FAILED_RESTART_MAX_ATTEMPTS = 3
_FAILED_RESTART_WINDOW_SEC = 15 * 60
_FAILED_RESTART_HISTORY: Dict[str, List[float]] = {"index": [], "ocr": []}
_FAILED_RESTART_RESTARTED_IDS: Dict[str, set[str]] = {"index": set(), "ocr": set()}
_RUNTIME_DIR = PROJECT_ROOT / "runtime"
_GLOBAL_SCHEDULER_STARTED = False
_CLOUD_BOOTSTRAP_LOCK = threading.Lock()
_CLOUD_JOB_WORKER_STARTED = False
_CLOUD_JOB_WORKER_INTERVAL_SEC = 15
_CLOUD_AUTOSYNC_LAST_RUN_TS = 0.0


# ── Primitive helpers (no nicegui/state deps) ──────────────────────────────

def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return int(default)


def _telemetry_db_path(cfg: Dict[str, Any]) -> Path:
    explicit = str(cfg.get("telemetry_db_path") or "").strip()
    if explicit:
        return Path(explicit)
    return Path(str(cfg.get("qdrant_db_path") or "")) / "rag_telemetry.db"


# ── Process utilities ──────────────────────────────────────────────────────

def _open_log(log_path: "Path", label: str) -> "Any":
    """Открыть новый run-сегмент лога и записать заголовок с временем."""
    return open_run_log(log_path, label)


def _windows_detached_creationflags() -> int:
    flags = 0
    for name in (
        "CREATE_NO_WINDOW",
        "DETACHED_PROCESS",
        "CREATE_NEW_PROCESS_GROUP",
        "CREATE_BREAKAWAY_FROM_JOB",
        "BELOW_NORMAL_PRIORITY_CLASS",
    ):
        flags |= int(getattr(subprocess, name, 0) or 0)
    return flags


def _is_process_alive(pid: int) -> bool:
    return process_is_alive(pid)


def _process_matches_module(pid: int, module_name: str) -> bool:
    """Return True only when pid is alive and its command line runs module_name."""
    if int(pid or 0) <= 0:
        return False
    try:
        proc = psutil.Process(int(pid))
        cmdline = proc.cmdline()
    except (psutil.NoSuchProcess, psutil.AccessDenied, OSError):
        return False
    joined = " ".join(str(part) for part in (cmdline or []))
    return bool(module_name and module_name in joined)


def _terminate_process(pid: int, *, timeout_sec: float = 6.0) -> bool:
    if int(pid or 0) <= 0:
        return False
    try:
        proc = psutil.Process(int(pid))
        children = proc.children(recursive=True)
        processes = [proc, *children]
        for child in children:
            try:
                child.terminate()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        try:
            proc.terminate()
        except psutil.NoSuchProcess:
            return True
        gone, alive = psutil.wait_procs(processes, timeout=timeout_sec)
        for item in alive:
            try:
                item.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        if alive:
            _, alive = psutil.wait_procs(alive, timeout=timeout_sec)
        return not alive
    except psutil.NoSuchProcess:
        return True
    except psutil.AccessDenied:
        return False


def _find_module_process_pids(module_name: str) -> List[int]:
    pids: List[int] = []
    for proc in psutil.process_iter(["pid", "cmdline"]):
        try:
            cmdline = proc.info.get("cmdline") or []
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
        joined = " ".join(str(part) for part in cmdline)
        if module_name not in joined:
            continue
        pid = int(proc.info.get("pid") or 0)
        if pid > 0:
            pids.append(pid)
    return pids


def _runtime_marker_module(kind: str) -> str:
    if kind == "index":
        return "rag_catalog.core.index_rag"
    if kind == "ocr":
        return "rag_catalog.core.ocr_pdfs"
    return ""


# ── Runtime markers ────────────────────────────────────────────────────────

def _runtime_marker_path(kind: str) -> Path:
    _RUNTIME_DIR.mkdir(exist_ok=True)
    return _RUNTIME_DIR / f"{kind}_active.json"


def _cloud_bootstrap_state_path() -> Path:
    _RUNTIME_DIR.mkdir(exist_ok=True)
    return _RUNTIME_DIR / "cloud_bootstrap_state.json"


def _read_legacy_cloud_bootstrap_state() -> Optional[Dict[str, Any]]:
    path = _cloud_bootstrap_state_path()
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {
            "status": "unreadable",
            "path": str(path),
            "error": "legacy_state_json_unreadable",
        }
    if not isinstance(data, dict):
        return {
            "status": "unreadable",
            "path": str(path),
            "error": "legacy_state_json_not_object",
        }
    status = str(data.get("status") or "").strip()
    pid = _safe_int(data.get("pid") or data.get("thread_id"), 0)
    alive = _is_process_alive(pid) if pid > 0 else False
    data["path"] = str(path)
    data["pid"] = pid
    data["process_alive"] = alive
    data["stale"] = status in {"pending", "running"} and not alive
    return data


def _mark_legacy_cloud_bootstrap_state_recovered(*, reason: str) -> bool:
    legacy = _read_legacy_cloud_bootstrap_state()
    if not legacy or not bool(legacy.get("stale")):
        return False
    now = datetime.now(timezone.utc).isoformat()
    legacy["status"] = "failed"
    legacy["done"] = True
    legacy["finished_at"] = now
    legacy["error"] = str(reason or "server_restart_recovery")
    legacy["legacy_recovered_at"] = now
    legacy["stale"] = True
    try:
        _cloud_bootstrap_state_path().write_text(
            json.dumps(legacy, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return True
    except OSError:
        return False


def _read_cloud_bootstrap_status(cfg: Dict[str, Any]) -> Dict[str, Any]:
    legacy = _read_legacy_cloud_bootstrap_state()
    try:
        service = CloudDriveService.from_config(cfg)
        job = service.get_latest_bootstrap_job()
        if job is not None:
            progress = dict(job.progress or {})
            progress.setdefault("status", job.status)
            progress["job_id"] = job.id
            progress["job_status"] = job.status
            progress["last_error"] = job.last_error
            progress["created_at"] = job.created_at
            progress["updated_at"] = job.updated_at
            if legacy is not None:
                progress["legacy_state"] = legacy
            return progress
        if legacy is not None:
            data = dict(legacy)
            data.setdefault("job_status", "idle")
            if bool(data.get("stale")):
                data["status"] = "stale"
            return data
        return {"status": "idle", "job_status": "idle"}
    except Exception as exc:
        data = {"status": "unavailable", "job_status": "unavailable", "error": str(exc)}
        if legacy is not None:
            data["legacy_state"] = legacy
        return data


def _recover_cloud_drive_jobs(cfg: Dict[str, Any]) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "ok": True,
        "recovered_jobs": 0,
        "legacy_state_recovered": False,
        "legacy_state": _read_legacy_cloud_bootstrap_state(),
    }
    try:
        service = CloudDriveService.from_config(cfg)
    except Exception as exc:
        result.update({"ok": False, "error": str(exc)})
        return result
    try:
        result["recovered_jobs"] = service.recover_bootstrap_jobs()
    except Exception as exc:
        result["ok"] = False
        result["error"] = str(exc)
        print(f"[nice_app] cloud drive recovery skipped: {exc}", file=sys.stderr)
    recovered_legacy = _mark_legacy_cloud_bootstrap_state_recovered(reason="server_restart_recovery")
    result["legacy_state_recovered"] = recovered_legacy
    result["legacy_state"] = _read_legacy_cloud_bootstrap_state()
    return result


def _start_cloud_drive_job_worker(cfg: Dict[str, Any]) -> None:
    global _CLOUD_JOB_WORKER_STARTED
    if _CLOUD_JOB_WORKER_STARTED:
        return
    if not bool(cfg.get("cloud_drive_enabled")):
        return
    _CLOUD_JOB_WORKER_STARTED = True

    def _shared_loop() -> None:
        from rag_catalog.core.cloud_drive.scan_arrivals import notify_inventory_import
        from rag_catalog.core.rag_core import load_config

        while True:
            try:
                current = load_config()
                if current.get('cloud_drive_enabled') and current.get('cloud_drive_shared_folders'):
                    service = CloudDriveService.from_config(current)
                    service.shared_folders.tick(service, on_file_imported=notify_inventory_import)
            except Exception as exc:
                print(f'[nice_app] shared folder worker: {exc}', file=sys.stderr)
            time.sleep(60)

    threading.Thread(target=_shared_loop, name='cloud-shared-folders', daemon=True).start()
    from rag_catalog.core.cloud_drive.scan_arrivals import watch_scanner
    from rag_catalog.core.rag_core import load_config as load_shared_config
    threading.Thread(target=watch_scanner, args=(load_shared_config, CloudDriveService.from_config),
                     name='cloud-scan-arrivals', daemon=True).start()

    def _loop() -> None:
        global _CLOUD_AUTOSYNC_LAST_RUN_TS
        from rag_catalog.core.rag_core import load_config  # local import avoids a startup cycle

        while True:
            try:
                cfg_now = load_config()
                if (bool(cfg_now.get("cloud_drive_enabled"))
                        and bool(cfg_now.get("cloud_drive_index_worker_enabled", True))):
                    service = CloudDriveService.from_config(cfg_now)
                    service.recover_stale_jobs(job_types=["reindex", "cleanup"], lease_timeout_seconds=1800, limit=50)
                    service.run_pending_reindex_jobs(index_config=cfg_now, limit=3)
                    _cloud_autosync_tick(cfg_now, service)
            except Exception as exc:
                print(f"[nice_app] cloud drive job worker skipped cycle: {exc}", file=sys.stderr)
            time.sleep(_CLOUD_JOB_WORKER_INTERVAL_SEC)

    threading.Thread(target=_loop, name="cloud-drive-job-worker", daemon=True).start()


def _cloud_autosync_tick(cfg: Dict[str, Any], service: "CloudDriveService") -> None:
    """Run bootstrap with import_files=True on the configured schedule (global, not UI-side)."""
    global _CLOUD_AUTOSYNC_LAST_RUN_TS
    autosync_minutes = _safe_int(cfg.get("cloud_drive_autosync_minutes"), 0)
    if autosync_minutes <= 0:
        return
    now_ts = time.time()
    if now_ts - _CLOUD_AUTOSYNC_LAST_RUN_TS < autosync_minutes * 60:
        return
    catalog = str(cfg.get("catalog_path") or "").strip()
    if not catalog or not Path(catalog).exists():
        return
    # skip if any bootstrap job is already pending or running
    active = service.registry.list_jobs(job_type="bootstrap", limit=5)
    if any(j.status in ("pending", "running") for j in active):
        return
    try:
        job = service.create_bootstrap_job(catalog_root=catalog, import_files=True)
    except Exception as exc:
        print(f"[nice_app] cloud autosync: could not queue job: {exc}", file=sys.stderr)
        return
    _CLOUD_AUTOSYNC_LAST_RUN_TS = now_ts

    def _run(cfg_snapshot: Dict[str, Any], job_id: str) -> None:
        try:
            CloudDriveService.from_config(cfg_snapshot).run_bootstrap_job(job_id)
        except Exception as exc:
            print(f"[nice_app] cloud autosync bootstrap failed: {exc}", file=sys.stderr)

    threading.Thread(
        target=_run,
        kwargs={"cfg_snapshot": cfg, "job_id": job.id},
        name="cloud-autosync-bootstrap",
        daemon=True,
    ).start()
    print(f"[nice_app] cloud autosync: queued bootstrap job {job.id} (every {autosync_minutes}m)", file=sys.stderr)


def _read_runtime_marker(kind: str) -> Optional[Dict[str, Any]]:
    path = _runtime_marker_path(kind)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    pid = _safe_int(data.get("pid"), 0)
    module_name = _runtime_marker_module(kind)
    if not _is_process_alive(pid) or (module_name and not _process_matches_module(pid, module_name)):
        try:
            path.unlink()
        except OSError:
            pass
        return None
    data["pid"] = pid
    return data


def _write_runtime_marker(kind: str, *, pid: int, stage: str = "", source: str = "nice_app") -> None:
    path = _runtime_marker_path(kind)
    payload = {
        "pid": int(pid),
        "stage": str(stage or ""),
        "source": source,
        "ts_started": datetime.now(timezone.utc).isoformat(),
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _clear_runtime_marker(kind: str, *, pid: int = 0) -> None:
    path = _runtime_marker_path(kind)
    if not path.exists():
        return
    if pid > 0:
        marker = _read_runtime_marker(kind)
        if marker and _safe_int(marker.get("pid"), 0) != int(pid):
            return
    try:
        path.unlink()
    except OSError:
        pass


def stop_active_indexer(cfg: Dict[str, Any], *, reason: str = "stopped_by_user") -> bool:
    telemetry = TelemetryDB(str(_telemetry_db_path(cfg)))
    active = _find_live_running_index_run(telemetry)
    if not active:
        return False
    pid = _safe_int(active.get("worker_pid"), 0)
    stopped = _terminate_process(pid)
    if stopped:
        _clear_runtime_marker("index", pid=pid)
        telemetry.finalize_running_index_runs(status="cancelled", note=reason, skip_alive_pids=False)
    return stopped


def stop_active_ocr(cfg: Dict[str, Any], *, reason: str = "stopped_by_user") -> bool:
    telemetry = TelemetryDB(str(_telemetry_db_path(cfg)))
    active = _find_live_running_ocr_run(telemetry)
    if not active:
        return False
    pid = _safe_int(active.get("worker_pid"), 0)
    stopped = _terminate_process(pid)
    if stopped:
        _clear_runtime_marker("ocr", pid=pid)
        telemetry.finalize_running_ocr_runs(status="cancelled", note=reason, skip_alive_pids=False)
    return stopped


def _find_live_running_index_run(telemetry: TelemetryDB) -> Optional[Dict[str, Any]]:
    marker = _read_runtime_marker("index")
    if marker:
        return {
            "run_id": "",
            "status": "running",
            "worker_pid": _safe_int(marker.get("pid"), 0),
            "note": f"stage={marker.get('stage') or 'all'} | runtime_marker",
            "_runtime_marker_only": True,
        }
    rows = telemetry.fetch_dicts(
        "SELECT * FROM index_runs WHERE status='running' ORDER BY ts_started DESC LIMIT 20"
    )
    for row in rows:
        pid = _safe_int(row.get("worker_pid"), 0)
        if _process_matches_module(pid, "rag_catalog.core.index_rag"):
            return row
    process_pids = _find_module_process_pids("rag_catalog.core.index_rag")
    if process_pids:
        return {
            "run_id": "",
            "status": "running",
            "worker_pid": process_pids[0],
            "note": "process_scan",
            "_process_scan_only": True,
        }
    return None


def _find_live_running_ocr_run(telemetry: TelemetryDB) -> Optional[Dict[str, Any]]:
    marker = _read_runtime_marker("ocr")
    if marker:
        return {
            "ocr_run_id": "",
            "status": "running",
            "worker_pid": _safe_int(marker.get("pid"), 0),
            "note": "runtime_marker",
            "_runtime_marker_only": True,
            "_progress_unknown": True,
        }
    rows = telemetry.fetch_dicts(
        "SELECT * FROM ocr_runs WHERE status='running' ORDER BY ts_started DESC LIMIT 20"
    )
    for row in rows:
        pid = _safe_int(row.get("worker_pid"), 0)
        if _process_matches_module(pid, "rag_catalog.core.ocr_pdfs"):
            return row
    process_pids = _find_module_process_pids("rag_catalog.core.ocr_pdfs")
    if process_pids:
        return {
            "ocr_run_id": "",
            "status": "running",
            "worker_pid": process_pids[0],
            "note": "process_scan",
            "_process_scan_only": True,
            "_progress_unknown": True,
        }
    return None


# ── Indexer/OCR launchers ──────────────────────────────────────────────────

def _effective_workers(configured: Any, *, stage: str = "all", mode: str = "index") -> int:
    """Рассчитать workers: фиксированное (>0) или auto (0/None)."""
    requested = _safe_int(configured, 0)
    if requested > 0:
        return max(1, min(32, requested))
    cpu = max(1, int(os.cpu_count() or 1))
    stage_key = str(stage or "all").strip().lower()
    if mode == "ocr":
        return max(1, min(4, max(1, cpu // 2)))
    if stage_key == "metadata":
        return max(2, min(16, cpu))
    if stage_key == "small":
        return max(2, min(8, cpu))
    if stage_key in {"large", "full"}:
        return max(1, min(6, max(2, cpu // 2)))
    return max(2, min(8, cpu))


_RECREATE_STAGES = frozenset({"all", "full"})


def _recreate_applies(stage: str, recreate: Any) -> bool:
    """Настройка «Пересоздавать коллекцию» действует только на полный прогон (all/full).

    Для metadata/small/large пересоздание уничтожило бы результаты других стадий.
    """
    return bool(recreate) and str(stage or "all").strip().lower() in _RECREATE_STAGES


def _spawn_index_worker(args: List[str], env: Dict[str, str], log_fh: IO[str]) -> subprocess.Popen:
    """Keep the worker in the scheduler's job if Windows forbids breaking away."""
    flags = _windows_detached_creationflags()
    breakaway = int(getattr(subprocess, "CREATE_BREAKAWAY_FROM_JOB", 0))
    while True:
        try:
            return subprocess.Popen(
                args,
                cwd=str(PROJECT_ROOT),
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=log_fh,
                creationflags=flags,
            )
        except OSError as exc:
            winerror = getattr(exc, "winerror", None)
            if winerror == 5 and flags & breakaway:
                flags &= ~breakaway
                log_fh.write("WinError 5 with CREATE_BREAKAWAY_FROM_JOB. Retrying inside the Windows job.\n")
                log_fh.flush()
                continue
            # Command, environment and exception text may contain private paths or URLs.
            code = f"WinError {winerror}" if winerror is not None else f"errno {exc.errno}"
            log_fh.write(f"Worker launch failed ({code}).\n")
            log_fh.flush()
            raise


def _launch_indexer(
    cfg: Dict[str, Any],
    *,
    stage: str = "all",
    recreate: bool = False,
    workers: Optional[int] = None,
    max_chunks: Optional[int] = None,
    skip_inline_ocr: bool = False,
    force_ocr: bool = False,
    ocr_engine: str = "tesseract",
) -> int:
    """Запустить index_rag как фоновый процесс. Возвращает PID.

    force_ocr=True → ``--force-ocr`` (OCR внутри индексации включён независимо от
    config.index_skip_ocr и стадии); иначе для стадий all/full/small/large
    передаётся ``--no-ocr`` (OCR отдельным проходом).
    """
    telemetry = TelemetryDB(str(_telemetry_db_path(cfg)))
    active_run = _find_live_running_index_run(telemetry)
    if active_run:
        active_pid = _safe_int(active_run.get("worker_pid"), 0)
        raise RuntimeError(
            f"Индексация уже запущена (PID {active_pid}). Дождитесь завершения текущего процесса."
        )
    active_ocr = _find_live_running_ocr_run(telemetry)
    if active_ocr:
        active_pid = _safe_int(active_ocr.get("worker_pid"), 0)
        raise RuntimeError(
            f"OCR уже запущен (PID {active_pid}). Сначала дождитесь завершения OCR или остановите его."
        )
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    env["PYTHONIOENCODING"] = "utf-8"
    env["RAG_LOG_HISTORY_NAME"] = "indexer.log"
    env["RAG_LOG_LABEL"] = f"INDEXER stage={stage}"
    max_chunks_value = cfg.get("index_max_chunks", 5) if max_chunks is None else max_chunks
    args = [
        sys.executable, "-m", "rag_catalog.core.index_rag",
        "--catalog", str(cfg.get("catalog_path") or ""),
        "--collection", str(cfg.get("collection_name") or ""),
        "--stage", stage,
        "--workers",
        str(
            _effective_workers(
                workers if workers is not None else cfg.get("index_read_workers"),
                stage=stage,
                mode="index",
            )
        ),
        "--max-chunks",
        str(0 if str(stage or "").strip().lower() == "large" else int(max_chunks_value if max_chunks_value is not None else 5)),
    ]
    qdrant_url = str(cfg.get("qdrant_url") or "")
    if qdrant_url:
        args += ["--url", qdrant_url]
    else:
        args += ["--db", str(cfg.get("qdrant_db_path") or "")]
    if recreate:
        args.append("--recreate")
    if force_ocr:
        args.append("--force-ocr")
    elif skip_inline_ocr or str(stage or "").strip().lower() in {"all", "full", "small", "large"}:
        args.append("--no-ocr")
    _ocr_eng = str(ocr_engine or "tesseract").strip().lower()
    if _ocr_eng in ("rapidocr",):
        args += ["--ocr-engine", _ocr_eng]
    log_fh = _open_log(PROJECT_ROOT / "logs" / "indexer.log", f"INDEXER  stage={stage}")
    try:
        proc = _spawn_index_worker(args, env, log_fh)
        _write_runtime_marker("index", pid=proc.pid, stage=stage)
    finally:
        log_fh.close()
    return proc.pid


def _launch_ocr(cfg: Dict[str, Any], *, min_text_len: int = 50, workers: Optional[int] = None, ocr_engine: str = "tesseract") -> int:
    """Запустить ocr_pdfs как фоновый процесс. Возвращает PID."""
    telemetry = TelemetryDB(str(_telemetry_db_path(cfg)))
    live_index = _find_live_running_index_run(telemetry)
    if live_index:
        active_pid = _safe_int(live_index.get("worker_pid"), 0)
        raise RuntimeError(
            f"Индексация уже запущена (PID {active_pid}). "
            "Сначала дождитесь завершения текущей индексации."
        )
    active_run = _find_live_running_ocr_run(telemetry)
    if active_run:
        active_pid = _safe_int(active_run.get("worker_pid"), 0)
        raise RuntimeError(
            f"OCR уже запущен (PID {active_pid}). Дождитесь завершения текущего процесса."
        )
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    env["PYTHONIOENCODING"] = "utf-8"
    env["RAG_LOG_HISTORY_NAME"] = "ocr.log"
    env["RAG_LOG_LABEL"] = "OCR"
    args = [
        sys.executable,
        "-m",
        "rag_catalog.core.ocr_pdfs",
        "--min-text-len",
        str(int(min_text_len)),
        "--workers",
        str(_effective_workers(workers if workers is not None else cfg.get("index_read_workers"), mode="ocr")),
    ]
    if str(ocr_engine or "tesseract").strip().lower() == "rapidocr":
        args += ["--ocr-engine", "rapidocr"]
    log_fh = _open_log(PROJECT_ROOT / "logs" / "ocr.log", "OCR")
    try:
        proc = _spawn_index_worker(args, env, log_fh)
        _write_runtime_marker("ocr", pid=proc.pid)
    finally:
        log_fh.close()
    return proc.pid


# ── Scheduler ─────────────────────────────────────────────────────────────

def _schedules_due(schedules: List[Dict[str, Any]], *, now: datetime | None = None) -> List[Dict[str, Any]]:
    """Return schedules due by local server time, including missed same-day windows."""
    current = (now or datetime.now().astimezone()).astimezone()
    due = []
    for sched in schedules:
        if not int(sched.get("enabled") or 0):
            continue
        cadence = str(sched.get("cadence") or "daily").lower()
        sched_time = str(sched.get("time") or "03:00")
        try:
            hh, mm = int(sched_time[:2]), int(sched_time[3:5])
        except (ValueError, IndexError):
            hh, mm = 3, 0

        # days_json column stores a JSON array string, e.g. '["Mon","Wed"]'
        raw_days = sched.get("days_json") or sched.get("days") or "[]"
        try:
            days: List[str] = json.loads(raw_days) if isinstance(raw_days, str) else list(raw_days or [])
        except (ValueError, TypeError):
            days = []

        day_name = current.strftime("%a")
        if cadence == "weekly" and day_name not in days:
            continue
        if cadence == "daily" and days and day_name not in days:
            continue

        if cadence == "hourly":
            scheduled_at = current.replace(minute=0, second=0, microsecond=0)
        else:
            scheduled_at = current.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if current < scheduled_at:
                continue

        if sched.get("stage") == nightly_index.STAGE and (
            cadence == "hourly" or (current - scheduled_at).total_seconds() >= nightly_index.start_window_seconds(hh, mm)
        ):
            continue  # Never catch up an unattended overnight job during the day.

        last_run = str(sched.get("last_run_at") or "")
        if last_run:
            try:
                lr = datetime.fromisoformat(last_run.replace("Z", "+00:00")).astimezone(current.tzinfo)
                if lr >= scheduled_at:
                    continue
            except ValueError:
                pass
        due.append(sched)
    return due


def _schedule_stage_priority(stage: str) -> int:
    """Lower priority value means this stage should claim a shared schedule slot first."""
    order = {
        nightly_index.STAGE: 15,
        "all": 0,
        "full": 0,
        "large": 10,
        "small": 20,
        "content": 30,
        "metadata": 40,
        "ocr": 50,
    }
    return order.get(str(stage or "all").lower(), 90)


def _schedule_stage_covers(launched_stage: str, candidate_stage: str) -> bool:
    launched = str(launched_stage or "").lower()
    candidate = str(candidate_stage or "").lower()
    if not launched or not candidate:
        return False
    if launched == candidate:
        return True
    if launched in {"all", "full"} and candidate != "ocr":
        return True
    if launched == nightly_index.STAGE:
        return candidate in nightly_index.PHASES
    return launched == "large" and candidate == "small"


def _log_scheduler_event(
    telemetry: TelemetryDB,
    action: str,
    *,
    ok: bool = True,
    details: Dict[str, Any] | None = None,
) -> None:
    try:
        telemetry.log_app_event(
            username="system",
            screen="index",
            feature="scheduler",
            action=action,
            ok=ok,
            details=details or {},
        )
    except Exception:
        pass


def _record_nightly_deferral(path: Path, now: datetime) -> None:
    """Keep evidence of a due tick without writing to a busy telemetry database."""
    logger = logging.getLogger(__name__)
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=0.1)) as db:
            db.row_factory = sqlite3.Row
            slots = [dict(row) for row in db.execute(
                "SELECT id,enabled,stage,time,cadence,days_json,last_run_at FROM index_schedules "
                "WHERE enabled=1 AND stage=?", (nightly_index.STAGE,))]
        due = _schedules_due(slots, now=now)
        if not due:
            return
        stamp = now.astimezone(timezone.utc).isoformat()
        marker = Path(str(path) + '.scheduler-wait.json')
        temp = marker.with_suffix(f'.{os.getpid()}.tmp')
        temp.write_text(json.dumps({'ts': stamp, 'ids': [slot['id'] for slot in due]}), encoding='utf-8')
        temp.replace(marker)
        logger.info("nightly_quick deferred: scheduler lock busy, due=%d", len(due))
    except (OSError, sqlite3.Error, TypeError, ValueError):
        logger.warning("Scheduler lock busy; could not verify the due night slot")


class _IndexWindowBusy(RuntimeError):
    pass


@contextmanager
def _index_launch_window(cfg: Dict[str, Any]):
    """Serialize launch decisions with external queues and database snapshots."""
    from filelock import FileLock, Timeout

    telemetry = _telemetry_db_path(cfg)
    base = Path(cfg.get("qdrant_db_path") or telemetry.parent)
    scheduler = FileLock(str(telemetry) + ".scheduler.lock", timeout=0)
    try:
        try:
            scheduler.acquire()
            # A nightly child takes its own lock. Probe it here, but do not
            # hold it through spawn or the new child could skip its own run.
            with FileLock(str(base / ".nightly-worker.lock"), timeout=0):
                pass
        except Timeout as exc:
            raise _IndexWindowBusy("Планировщик или ночной индексатор занят. Повторите позже.") from exc
        except OSError as exc:
            raise RuntimeError("Не удалось проверить доступ к блокировкам индексации.") from exc
        yield
    finally:
        if scheduler.is_locked:
            scheduler.release()


def _run_scheduler_tick(cfg: Dict[str, Any], *, interactive_fallback: bool = False) -> None:
    # Reload config each tick so catalog_path and other settings are always current
    from rag_catalog.core.rag_core import load_config as _load_cfg
    try:
        live_cfg = _load_cfg()
    except Exception:
        live_cfg = cfg

    try:
        with _index_launch_window(live_cfg):
            _dispatch_schedules(live_cfg, interactive_fallback)
    except _IndexWindowBusy:
        if not interactive_fallback:
            _record_nightly_deferral(_telemetry_db_path(live_cfg), datetime.now().astimezone())


def _session_owns_slot(catalog: str, due: list[dict], now: datetime) -> bool:
    # O: is an interactive Disk-O mount, invisible to the service account.
    # Only the exact night slot can start without a prior source failure.
    return bool(due and now.hour < 6 and str(catalog).replace("/", "\\").lower().startswith("o:\\")
                and all(s.get("stage") == nightly_index.STAGE and s.get("time") == now.strftime("%H:%M")
                        for s in due))


def _dispatch_schedules(live_cfg: Dict[str, Any], interactive_fallback: bool) -> None:
    # Read fresh schedules, but do not migrate the entire database on each tick.
    tdb = cached_database(TelemetryDB, str(_telemetry_db_path(live_cfg)))
    if not hasattr(tdb, "list_index_schedules"):
        return
    schedules = tdb.list_index_schedules()
    due = _schedules_due(schedules)
    session_slot = interactive_fallback and _session_owns_slot(
        live_cfg.get("catalog_path", ""), due, datetime.now().astimezone())
    if interactive_fallback and due and not session_slot:
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        recent = tdb.fetch_dicts(
            "SELECT details_json FROM app_events WHERE ts>=? AND feature='scheduler' "
            "AND action='launch_blocked' ORDER BY id DESC LIMIT 16", [cutoff])
        blocked = set()
        for event in recent:
            data = json.loads(event["details_json"])
            if data.get("stage") == nightly_index.STAGE and data.get("error") == nightly_index.SOURCE_UNAVAILABLE:
                blocked.add(data.get("id"))
        due = [s for s in due if s.get("stage") == nightly_index.STAGE and s["id"] in blocked]
    if not due:
        return
    _log_scheduler_event(
        tdb,
        "session_due" if session_slot else "session_fallback_due" if interactive_fallback else "due",
        details={
            "schedule_ids": [str(item.get("id") or "") for item in due],
            "stages": [str(item.get("stage") or "all") for item in due],
        },
    )
    due = sorted(
        due,
        key=lambda sched: (
            _schedule_stage_priority(str(sched.get("stage") or "all")),
            str(sched.get("created_at") or ""),
            str(sched.get("id") or ""),
        ),
    )
    cfg_settings = tdb.get_index_settings() if hasattr(tdb, "get_index_settings") else {}
    workers_value = cfg_settings.get("workers") if cfg_settings.get("workers") is not None else live_cfg.get("index_read_workers")
    workers = _safe_int(workers_value, 0)
    launched_index_stage = ""
    for sched in due:
        stage = str(sched.get("stage") or "all")
        sched_id = str(sched["id"])
        if stage != "ocr" and launched_index_stage:
            if _schedule_stage_covers(launched_index_stage, stage):
                tdb.touch_index_schedule(id=sched_id)
                _log_scheduler_event(
                    tdb,
                    "skipped_covered",
                    details={"id": sched_id, "stage": stage, "covered_by": launched_index_stage},
                )
            continue
        try:
            if stage == nightly_index.STAGE:
                available = nightly_index.check_resources(live_cfg.get("catalog_path") or "")
                readers = nightly_index.read_workers(_safe_int(live_cfg.get("index_read_workers"), 0), available)
                pid = _launch_indexer(
                    live_cfg, stage=stage, workers=readers, max_chunks=nightly_index.MAX_CHUNKS,
                    recreate=False, skip_inline_ocr=True, force_ocr=False,
                )
            elif stage == "ocr":
                if launched_index_stage:
                    _log_scheduler_event(
                        tdb,
                        "skipped_busy",
                        details={"id": sched_id, "stage": stage, "active_stage": launched_index_stage},
                    )
                    continue
                pid = _launch_ocr(
                    live_cfg,
                    min_text_len=_safe_int(cfg_settings.get("ocr_min_text_len"), 50) or 50,
                    workers=workers,
                    ocr_engine=str(cfg_settings.get("ocr_engine") or "tesseract"),
                )
            else:
                pid = _launch_indexer(
                    live_cfg,
                    stage=stage,
                    recreate=_recreate_applies(stage, cfg_settings.get("recreate")),
                    workers=workers,
                    max_chunks=int(cfg_settings.get("max_chunks") if cfg_settings.get("max_chunks") is not None else live_cfg.get("index_max_chunks", 5)),
                    skip_inline_ocr=bool(cfg_settings.get("skip_inline_ocr")),
                    force_ocr=bool(cfg_settings.get("ocr_enabled")),
                    ocr_engine=str(cfg_settings.get("ocr_engine") or "tesseract"),
                )
        except (RuntimeError, OSError) as exc:
            message = str(exc)
            if isinstance(exc, OSError):
                code = getattr(exc, 'winerror', None)
                message = f"WinError {code}" if code else f"OS error {exc.errno}"
            _log_scheduler_event(
                tdb,
                "session_fallback_blocked" if interactive_fallback else "launch_blocked",
                ok=False,
                details={"id": sched_id, "stage": stage, "error": message},
            )
            continue
        tdb.touch_index_schedule(id=sched_id)
        _log_scheduler_event(
            tdb,
            "launched",
            details={"id": sched_id, "stage": stage, "pid": int(pid or 0),
                     "session_fallback": interactive_fallback and not session_slot, "session_slot": session_slot},
        )
        if stage != "ocr":
            launched_index_stage = stage


def _start_global_scheduler(cfg: Dict[str, Any]) -> None:
    global _GLOBAL_SCHEDULER_STARTED
    if _GLOBAL_SCHEDULER_STARTED:
        return
    _GLOBAL_SCHEDULER_STARTED = True

    def _loop() -> None:
        while True:
            try:
                _run_scheduler_tick(cfg)
            except Exception as exc:
                print(f"[nice_app] scheduler loop skipped: {exc}", file=sys.stderr)
            time.sleep(60.0)

    thread = threading.Thread(target=_loop, name="rag-scheduler", daemon=True)
    thread.start()


# ── Timer and worker helpers ───────────────────────────────────────────────

def _stop_managed_timer(timer_obj: Any) -> None:
    if timer_obj is None:
        return
    try:
        timer_obj.active = False
    except Exception:
        pass
    try:
        timer_obj.delete()
    except Exception:
        pass


# ── Recovery ──────────────────────────────────────────────────────────────

def _resolve_index_recovery_stage(telemetry: TelemetryDB, active_run: Dict[str, Any]) -> str:
    note = str(active_run.get("note") or "")
    note_match = re.search(r"stage=(all|full|metadata|small|large)", note.lower())
    # If the original run was full/all, preserve that intent — don't downgrade to a sub-stage.
    if note_match and note_match.group(1) in {"all", "full"}:
        return note_match.group(1)

    run_id = str(active_run.get("run_id") or "")
    if run_id:
        stage_rows = telemetry.fetch_dicts(
            """
            SELECT stage
            FROM index_stage_progress
            WHERE run_id=? AND status='running'
            ORDER BY ts_updated DESC, ts_started DESC
            LIMIT 1
            """,
            [run_id],
        )
        if stage_rows:
            candidate = str(stage_rows[0].get("stage") or "").strip().lower()
            if candidate in _STAGE_LABELS:
                return candidate
    if note_match:
        return note_match.group(1)
    return "all"


def _parse_utc_iso(value: Any) -> Optional[datetime]:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None


def _is_recent_failure(run: Dict[str, Any], *, now: datetime) -> bool:
    finished = _parse_utc_iso(run.get("ts_finished"))
    started = _parse_utc_iso(run.get("ts_started"))
    ts = finished or started
    if ts is None:
        return False
    return (now - ts).total_seconds() <= _FAILED_RUN_RECENCY_SEC


def _trim_failed_restart_history(task_name: str, now_ts: float) -> List[float]:
    history = list(_FAILED_RESTART_HISTORY.get(task_name, []))
    history = [item for item in history if now_ts - item <= _FAILED_RESTART_WINDOW_SEC]
    _FAILED_RESTART_HISTORY[task_name] = history
    return history


def _can_attempt_failed_restart(task_name: str, run_id: str, now_ts: float) -> bool:
    if not run_id:
        return False
    if run_id in _FAILED_RESTART_RESTARTED_IDS.get(task_name, set()):
        return False
    history = _trim_failed_restart_history(task_name, now_ts)
    if history and now_ts - history[-1] < _FAILED_RESTART_COOLDOWN_SEC:
        return False
    if len(history) >= _FAILED_RESTART_MAX_ATTEMPTS:
        return False
    return True


def _register_failed_restart(task_name: str, run_id: str, now_ts: float) -> None:
    history = _trim_failed_restart_history(task_name, now_ts)
    history.append(now_ts)
    _FAILED_RESTART_HISTORY[task_name] = history
    _FAILED_RESTART_RESTARTED_IDS.setdefault(task_name, set()).add(run_id)


def _recover_background_tasks(
    cfg: Dict[str, Any],
    *,
    recovery_note: str = "server_restart_recovery",
    allow_failed_restart: bool = False,
) -> None:
    now = datetime.now(timezone.utc)
    now_ts = time.time()
    telemetry = TelemetryDB(str(_telemetry_db_path(cfg)))
    settings = telemetry.get_index_settings() if hasattr(telemetry, "get_index_settings") else {}
    workers_value = settings.get("workers") if settings.get("workers") is not None else cfg.get("index_read_workers")
    workers = _safe_int(workers_value, 0)
    max_chunks_value = settings.get("max_chunks") if settings.get("max_chunks") is not None else cfg.get("index_max_chunks")
    max_chunks = _safe_int(max_chunks_value, 5)
    skip_inline_ocr = bool(settings.get("skip_inline_ocr"))
    ocr_min_text_len = _safe_int(settings.get("ocr_min_text_len") or 50, 50)
    ocr_engine_setting = str(settings.get("ocr_engine") or "tesseract")

    recovered_index_now = False
    live_ocr = _find_live_running_ocr_run(telemetry)
    live_index = _find_live_running_index_run(telemetry)
    active_index = telemetry.get_active_index_run() if hasattr(telemetry, "get_active_index_run") else None
    active_index_pid = _safe_int((active_index or {}).get("worker_pid"), 0)
    active_index_pid_dead = bool(active_index and active_index_pid > 0 and not _is_process_alive(active_index_pid))
    if active_index and live_ocr and not live_index:
        telemetry.finalize_running_index_runs(status="cancelled", note=f"{recovery_note}: active_ocr_running")
    elif active_index and (not live_index or (active_index_pid_dead and live_index.get("_process_scan_only"))):
        recovery_stage = _resolve_index_recovery_stage(telemetry, active_index)
        telemetry.finalize_running_index_runs(status="cancelled", note=recovery_note)
        if not nightly_index.is_nightly_run(active_index):
            _launch_indexer(cfg, stage=recovery_stage, workers=workers, max_chunks=max_chunks, skip_inline_ocr=skip_inline_ocr, ocr_engine=ocr_engine_setting)
            recovered_index_now = True
    elif allow_failed_restart and not live_index:
        failed_rows = telemetry.fetch_dicts(
            """SELECT * FROM index_runs
               WHERE status='failed'
                  OR (status='cancelled' AND note LIKE '%recovery%')
               ORDER BY COALESCE(ts_finished, ts_started) DESC LIMIT 1"""
        )
        if failed_rows:
            failed_run = failed_rows[0]
            failed_run_id = str(failed_run.get("run_id") or "")
            if not nightly_index.is_nightly_run(failed_run) and _is_recent_failure(failed_run, now=now) and _can_attempt_failed_restart("index", failed_run_id, now_ts):
                recovery_stage = _resolve_index_recovery_stage(telemetry, failed_run)
                _launch_indexer(cfg, stage=recovery_stage, workers=workers, max_chunks=max_chunks, skip_inline_ocr=skip_inline_ocr, ocr_engine=ocr_engine_setting)
                _register_failed_restart("index", failed_run_id, now_ts)
                recovered_index_now = True

    live_ocr = live_ocr or _find_live_running_ocr_run(telemetry)
    active_ocr = telemetry.get_active_ocr_run() if hasattr(telemetry, "get_active_ocr_run") else None
    active_ocr_pid = _safe_int((active_ocr or {}).get("worker_pid"), 0)
    active_ocr_pid_dead = bool(active_ocr and active_ocr_pid > 0 and not _is_process_alive(active_ocr_pid))
    if recovered_index_now:
        if active_ocr and hasattr(telemetry, "finalize_running_ocr_runs"):
            telemetry.finalize_running_ocr_runs(status="cancelled", note=recovery_note)
        return
    if active_ocr and (not live_ocr or (active_ocr_pid_dead and live_ocr.get("_process_scan_only"))):
        if hasattr(telemetry, "finalize_running_ocr_runs"):
            telemetry.finalize_running_ocr_runs(status="cancelled", note=recovery_note)
        _launch_ocr(cfg, min_text_len=ocr_min_text_len, workers=workers, ocr_engine=ocr_engine_setting)
        return
    if allow_failed_restart and not live_ocr and not _find_live_running_index_run(telemetry):
        failed_ocr_rows = telemetry.fetch_dicts(
            "SELECT * FROM ocr_runs WHERE status='failed' ORDER BY COALESCE(ts_finished, ts_updated, ts_started) DESC LIMIT 1"
        )
        if not failed_ocr_rows:
            return
        failed_ocr = failed_ocr_rows[0]
        failed_ocr_id = str(failed_ocr.get("ocr_run_id") or "")
        if _is_recent_failure(failed_ocr, now=now) and _can_attempt_failed_restart("ocr", failed_ocr_id, now_ts):
            _launch_ocr(cfg, min_text_len=ocr_min_text_len, workers=workers, ocr_engine=ocr_engine_setting)
            _register_failed_restart("ocr", failed_ocr_id, now_ts)


def _run_recovery_cycle(
    cfg: Dict[str, Any],
    *,
    recovery_note: str,
    allow_failed_restart: bool,
) -> None:
    try:
        with _RECOVERY_LOCK, _index_launch_window(cfg):
            _recover_background_tasks(cfg, recovery_note=recovery_note, allow_failed_restart=allow_failed_restart)
    except _IndexWindowBusy:
        # A separate worker can have its own telemetry. Leave recovery state
        # intact until the next watchdog tick, including between its batches.
        return


def _start_recovery_watchdog(cfg: Dict[str, Any]) -> None:
    global _RECOVERY_WATCHDOG_STARTED
    if _RECOVERY_WATCHDOG_STARTED:
        return
    _RECOVERY_WATCHDOG_STARTED = True

    def _loop() -> None:
        while True:
            try:
                _run_recovery_cycle(cfg, recovery_note="watchdog_recovery", allow_failed_restart=True)
            except Exception as exc:
                print(f"[nice_app] recovery watchdog skipped: {exc}", file=sys.stderr)
            time.sleep(_RECOVERY_WATCHDOG_INTERVAL_SEC)

    thread = threading.Thread(target=_loop, name="rag-recovery-watchdog", daemon=True)
    thread.start()
