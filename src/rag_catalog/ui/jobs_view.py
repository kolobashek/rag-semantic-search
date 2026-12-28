"""
jobs_view.py — Global process queue screen.

Shows all background tasks (indexing, OCR, cloud bootstrap/reindex) in one place
with live auto-refresh every 5 seconds.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from nicegui import run, ui

from .helpers import (
    _db_query_dicts,
    _format_duration_seconds,
    _format_relative_time,
)
from .list_table import ListTable
from .state import PageState, _log_app_event
from .system import _STAGE_LABELS, _safe_int, _stop_managed_timer, _telemetry_db_path

_INDEX_LIMIT = 30
_OCR_LIMIT = 15
_CLOUD_LIMIT = 30
_REFRESH_SECONDS = 5

_STATUS_LABEL: Dict[str, str] = {
    "running": "выполняется",
    "pending": "ожидает",
    "done": "завершено",
    "completed": "завершено",
    "failed": "ошибка",
    "cancelled": "отменено",
    "idle": "ожидание",
}

_STATUS_COLOR: Dict[str, str] = {
    "running": "text-blue-500",
    "pending": "text-amber-500",
    "done": "text-positive",
    "completed": "text-positive",
    "failed": "text-negative",
    "cancelled": "text-slate-400",
    "idle": "text-slate-400",
}

_STATUS_ICON: Dict[str, str] = {
    "running": "sync",
    "pending": "schedule",
    "done": "check_circle",
    "completed": "check_circle",
    "failed": "error",
    "cancelled": "cancel",
    "idle": "radio_button_unchecked",
}

_TYPE_ICON: Dict[str, str] = {
    "index": "analytics",
    "ocr": "document_scanner",
    "bootstrap": "cloud_upload",
    "reindex": "cloud_sync",
}

_TYPE_COLOR: Dict[str, str] = {
    "index": "text-primary",
    "ocr": "text-teal-500",
    "bootstrap": "text-sky-500",
    "reindex": "text-primary",
}


def _fetch_all_jobs(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Aggregate jobs from all sources into a unified list."""
    jobs: List[Dict[str, Any]] = []

    db_path = _telemetry_db_path(cfg)

    # ── Indexing runs ───────────────────────────────────────────────────────
    index_runs = _db_query_dicts(
        db_path,
        """
        SELECT run_id, status, note, worker_pid, ts_started, ts_finished,
               CAST((julianday(COALESCE(ts_finished, CURRENT_TIMESTAMP)) - julianday(ts_started)) * 86400 AS INTEGER) AS duration_sec
        FROM index_runs
        ORDER BY ts_started DESC
        LIMIT ?
        """,
        (_INDEX_LIMIT,),
    )
    for ir in index_runs:
        run_id = str(ir.get("run_id") or "")
        note = str(ir.get("note") or "")
        stage_match = re.search(r"stage=(all|full|metadata|small|large)", note.lower())
        stage_key = stage_match.group(1) if stage_match else "all"
        run_status = str(ir.get("status") or "")

        # get current stage progress for running runs
        pct: Optional[int] = None
        detail = ""
        if run_status == "running" and run_id:
            stages = _db_query_dicts(
                db_path,
                "SELECT stage, status, total_files, processed_files FROM index_stage_progress WHERE run_id=? ORDER BY ts_started",
                (run_id,),
            )
            active_stage = next((s for s in stages if s.get("status") == "running"), None)
            if active_stage:
                total = _safe_int(active_stage.get("total_files"), 0)
                processed = _safe_int(active_stage.get("processed_files"), 0)
                pct = min(100, round(processed * 100 / total)) if total > 0 else None
                stage_name = _STAGE_LABELS.get(str(active_stage.get("stage") or ""), str(active_stage.get("stage") or ""))
                detail = f"{stage_name} · {processed:,} / {total:,}".replace(",", " ")
            elif stages:
                done_stages = [s for s in stages if s.get("status") == "done"]
                if done_stages:
                    last = done_stages[-1]
                    stage_name = _STAGE_LABELS.get(str(last.get("stage") or ""), str(last.get("stage") or ""))
                    detail = f"последний: {stage_name}"

        jobs.append({
            "id": run_id or f"ir-{ir.get('ts_started')}",
            "type": "index",
            "label": f"Индексация · {_STAGE_LABELS.get(stage_key, stage_key)}",
            "status": run_status,
            "pct": pct,
            "started": str(ir.get("ts_started") or ""),
            "finished": str(ir.get("ts_finished") or ""),
            "duration_sec": _safe_int(ir.get("duration_sec"), 0),
            "detail": detail,
        })

    # ── OCR runs ────────────────────────────────────────────────────────────
    ocr_runs = _db_query_dicts(
        db_path,
        """
        SELECT *,
               CAST((julianday(COALESCE(ts_finished, CURRENT_TIMESTAMP)) - julianday(ts_started)) * 86400 AS INTEGER) AS duration_sec
        FROM ocr_runs
        ORDER BY ts_started DESC
        LIMIT ?
        """,
        (_OCR_LIMIT,),
    )
    for ocr in ocr_runs:
        ocr_status = str(ocr.get("status") or "")
        total = _safe_int(ocr.get("found_scanned"), 0)
        processed = _safe_int(ocr.get("processed_pdfs"), 0)
        pct = None
        detail = f"{processed:,} / {total:,} PDF".replace(",", " ") if total > 0 else ""
        if ocr_status == "running" and total > 0:
            pct = min(100, round(processed * 100 / total))
        jobs.append({
            "id": str(ocr.get("ocr_run_id") or ocr.get("ts_started")),
            "type": "ocr",
            "label": "OCR",
            "status": ocr_status,
            "pct": pct,
            "started": str(ocr.get("ts_started") or ""),
            "finished": str(ocr.get("ts_finished") or ""),
            "duration_sec": _safe_int(ocr.get("duration_sec"), 0),
            "detail": detail,
        })

    # ── Cloud Drive jobs ─────────────────────────────────────────────────────
    if bool(cfg.get("cloud_drive_enabled")):
        try:
            from rag_catalog.core.cloud_drive import CloudDriveService
            service = CloudDriveService.from_config(cfg)
            cloud_jobs = service.registry.list_jobs(limit=_CLOUD_LIMIT)
            for cj in cloud_jobs:
                progress = dict(cj.progress or {})
                total = _safe_int(progress.get("total_files"), 0)
                imported = _safe_int(progress.get("imported_files"), 0)
                pct = None
                if total > 0:
                    pct = min(100, round(imported * 100 / total))
                import_flag = bool(progress.get("import_files", False))
                if cj.job_type == "reindex":
                    label = "Cloud · реиндексация"
                elif import_flag:
                    label = "Cloud · импорт файлов"
                else:
                    label = "Cloud · сканирование"
                cj_status = str(cj.status or "")
                finished_ts = ""
                if cj_status not in ("running", "pending"):
                    finished_ts = str(cj.updated_at or "")
                detail = f"{imported:,} / {total:,} файлов".replace(",", " ") if total > 0 else ""
                if cj.last_error:
                    detail = (detail + " · " if detail else "") + str(cj.last_error)[:60]
                jobs.append({
                    "id": str(cj.id),
                    "type": "reindex" if cj.job_type == "reindex" else "bootstrap",
                    "label": label,
                    "status": cj_status,
                    "pct": pct,
                    "started": str(cj.created_at or ""),
                    "finished": finished_ts,
                    "duration_sec": 0,
                    "detail": detail,
                })
        except Exception:
            pass

    # Two-pass stable sort: newest-first within each status group
    jobs.sort(key=lambda j: str(j.get("started") or ""), reverse=True)
    jobs.sort(key=lambda j: 0 if j.get("status") == "running" else (1 if j.get("status") == "pending" else 2))
    return jobs


def _job_row(job: Dict[str, Any]) -> Dict[str, Any]:
    status = job["status"]
    kind = job["type"]
    active = status in ("running", "pending")
    stamp = job["started"] if active else job["finished"] or job["started"]
    try:
        instant = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if instant.tzinfo:
            instant = instant.astimezone(timezone.utc)
        timestamp = instant.strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        timestamp = stamp or "—"
    duration = job["duration_sec"]
    return dict(
        id=f"{kind}:{job['id']}", label=job["label"], detail=job["detail"],
        icon=_TYPE_ICON.get(kind, "task"), icon_class=_TYPE_COLOR.get(kind, "text-primary"),
        status=_STATUS_LABEL.get(status, status), status_icon=_STATUS_ICON.get(status, "help"),
        status_class=_STATUS_COLOR.get(status, ""), running=status == "running", active=active,
        progress=job["pct"], time=timestamp, relative=_format_relative_time(stamp),
        duration=_format_duration_seconds(duration) if duration > 0 else "",
    )


def _jobs_table() -> ListTable:
    columns = [dict(name=key, field=key, label=label, align="left") for key, label in (
        ("label", "Вид задачи"), ("progress", "Прогресс, %"), ("status", "Статус"), ("time", "Время, UTC"),
    )]
    table = ListTable(columns=columns, rows=[], row_key="id", pagination=25).classes("rag-job-table").props(
        'flat wrap-cells no-data-label="Задач нет"')
    table.add_slot("body-cell-label", """
        <q-td :props="props">
          <div class="row no-wrap items-center gap-2">
            <q-icon :name="props.row.icon" :class="props.row.icon_class" size="20px" />
            <div>
              <div class="font-medium">{{ props.value }}</div>
              <div v-if="props.row.detail" class="rag-meta text-xs">{{ props.row.detail }}</div>
            </div>
          </div>
        </q-td>
    """)
    table.add_slot("body-cell-progress", """
        <q-td :props="props">
          <div class="w-24">
            <q-linear-progress v-if="props.row.active" rounded size="8px" color="primary"
                :value="props.row.progress / 100" :indeterminate="props.row.progress == null" />
            <div v-if="props.row.progress != null" class="text-center">{{ props.row.progress }}%</div>
            <span v-else-if="!props.row.active">—</span>
          </div>
        </q-td>
    """)
    table.add_slot("body-cell-status", """
        <q-td :props="props">
          <q-icon :name="props.row.status_icon" :class="[props.row.status_class, {'animate-spin':props.row.running}]"
                  size="18px" />
          {{ props.value }}
        </q-td>
    """)
    table.add_slot("body-cell-time", """
        <q-td :props="props">
          <div class="whitespace-nowrap">{{ props.value }}<span class="rag-job-zone"> UTC</span></div>
          <div class="rag-meta text-xs">{{ props.row.relative }}
            <span v-if="props.row.duration"> · {{ props.row.duration }}</span>
          </div>
        </q-td>
    """)
    return table


def render_jobs_screen(
    state: PageState,
    *,
    render_fn: Callable[..., None],
    access_denied: Callable[..., None],
) -> None:
    if str((state.current_user or {}).get("role") or "") != "admin":
        access_denied(hint="История индексации, OCR и Cloud Drive доступна только администраторам.")
        return

    _log_app_event(state, "navigation", "open_screen", details={"screen": "jobs"})

    def summarize():
        active = sum(row["active"] for row in table.filtered_rows)
        active_badge.set_text(f"Активных: {active}")

    async def refresh():
        if table.is_deleted or not reload_button.enabled:
            return
        reload_button.disable()
        try:
            jobs = await run.io_bound(_fetch_all_jobs, state.cfg)
            if table.is_deleted:
                return
            table.update_rows([_job_row(job) for job in jobs], keep_page=True)
            summarize()
            error.set_visibility(False)
        except Exception:
            if not table.is_deleted:
                error.set_visibility(True)
        finally:
            if not table.is_deleted:
                reload_button.enable()

    with ui.row().classes("rag-page-heading"):
        ui.label("Очередь задач").classes("rag-page-title")
        with ui.row().classes("rag-page-actions"):
            active_badge = ui.label().classes("rag-chip").props("role=status")
            reload_button = ui.button("Обновить", icon="refresh", on_click=refresh).props("flat no-caps")
    limits = f"Последние запуски · до {_INDEX_LIMIT} индексаций, до {_OCR_LIMIT} задач OCR"
    if state.cfg.get("cloud_drive_enabled"):
        limits += f", до {_CLOUD_LIMIT} задач Cloud Drive"
    ui.label(f"{limits}. Автообновление каждые {_REFRESH_SECONDS} с.").classes("rag-meta")
    error = ui.label("Не удалось обновить очередь задач. Повторите попытку.").classes("text-negative")
    error.set_visibility(False)
    table = _jobs_table()
    table.on_filter_change(summarize)
    _stop_managed_timer(getattr(state, "jobs_refresh_timer", None))
    state.jobs_refresh_timer = ui.timer(_REFRESH_SECONDS, refresh, immediate=True)  # type: ignore[attr-defined]
