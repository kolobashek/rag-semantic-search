"""
index_view.py — Index / scheduler screen renderer.

Depends on: .state, .helpers, .system, nicegui, rag_catalog.core.
Imported by: nice_app.py.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from time import monotonic
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

_log = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[3]

from nicegui import run, ui

from rag_catalog.core.extractors.ocr_rapid import gpu_ocr_available as _gpu_ocr_available
from rag_catalog.core.index_handoff import external_index_status

from .helpers import (
    _CADENCE_LABELS,
    _DAY_LABELS,
    _DAY_RU,
    _format_bytes,
    _format_duration_seconds,
    _format_log_entries_html,
    _format_log_entries_text,
    _format_relative_time,
    _is_admin,
    _read_coverage_summary,
    _read_heartbeat_status,
    _read_index_stats,
    _read_index_telemetry,
    _read_ocr_inventory,
    _read_log_entries,
    _schedule_display_label,
)
from .state import (
    PageState,
    _get_telemetry,
    _log_app_event,
)
from .system import (
    _STAGE_LABELS,
    _index_launch_window,
    _launch_indexer,
    _launch_ocr,
    _recreate_applies,
    _safe_int,
    _stop_managed_timer,
    stop_active_indexer,
    stop_active_ocr,
)


def _nightly_summary(db, schedules: list[dict]) -> str:
    slots = [s for s in schedules if s.get("enabled") and s.get("stage") == "nightly_quick"]
    if not slots:
        return ""
    ids = {s["id"] for s in slots}
    times = ", ".join(sorted({str(s.get("time") or "") for s in slots}))

    def parsed(value: str) -> datetime:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone()

    def local(value):
        return parsed(value).strftime("%d.%m %H:%M")

    # Each query uses (feature, action, ts); never scan the full application event log.
    events = []
    for action in ("launched", "launch_blocked", "session_fallback_blocked"):
        for row in db.fetch_dicts(
            "SELECT ts,details_json FROM app_events WHERE feature='scheduler' AND action=? "
            "ORDER BY ts DESC LIMIT 8", [action],
        ):
            try:
                details = json.loads(row["details_json"])
            except (TypeError, ValueError):
                continue
            if isinstance(details, dict) and details.get("id") in ids and details.get("stage") == "nightly_quick":
                events.append((row["ts"], action, details))
                break
    # Older workers replaced the stage with "ok". Match those by launch time and
    # PID together, never by the time of day or an unrelated small manual pass.
    nightly_runs = """
        FROM index_runs r WHERE (r.note LIKE 'stage=nightly_quick%' OR
            (r.note='ok' AND EXISTS (
              SELECT 1 FROM app_events e WHERE e.feature='scheduler' AND e.action='launched'
              AND e.ts BETWEEN strftime('%Y-%m-%dT%H:%M:%S', r.ts_started, '-5 minutes') AND r.ts_started
              AND json_valid(e.details_json) AND json_extract(e.details_json,'$.stage')='nightly_quick'
              AND json_extract(e.details_json,'$.pid')=r.worker_pid
            )))
    """
    latest = db.fetch_dicts("SELECT ts_started,ts_finished,status,note " + nightly_runs +
                           " ORDER BY ts_started DESC LIMIT 1")
    finished = db.fetch_dicts("SELECT r.* " + nightly_runs +
                             " AND status='completed' AND ts_finished<>'' ORDER BY ts_finished DESC LIMIT 1")
    parts = [f"Ночной проход: {times}"]
    # A busy planner cannot safely write app_events while a backup owns the lock.
    # Never label a past retry as a missed night, or hide a later real launch.
    deferred = None
    if getattr(db, 'db_path', None):
        try:
            marker = Path(str(db.db_path) + '.scheduler-wait.json')
            info = json.loads(marker.read_text(encoding='utf-8'))
            if (isinstance(info, dict) and isinstance(info.get('ts'), str)
                    and isinstance(info.get('ids'), list) and ids.intersection(info['ids'])):
                deferred = parsed(info['ts'])
        except (OSError, ValueError, TypeError, KeyError):
            pass
    last_event = max(events, key=lambda event: parsed(event[0]), default=None)
    observations = (
        last_event[0] if last_event else None,
        latest[0].get('ts_started') if latest else None,
        finished[0].get('ts_finished') if finished else None,
    )
    if deferred and not any(value and parsed(value) >= deferred for value in observations):
        parts.append(f"попытка {deferred:%d.%m %H:%M} отложена: планировщик занят")
    elif last_event:
        ts, action, details = last_event
        if action == "launched":
            parts.append(f"запуск планировщиком {local(ts)}")
        else:
            error = str(details.get("error") or "")
            reason = "причина в журнале"
            if error == "Исходный каталог недоступен":
                reason = "источник недоступен"
            elif error.startswith("Недостаточно RAM"):
                reason = "не хватает памяти"
            elif error.startswith("WinError ") and error[9:].isdigit():
                reason = error
            prefix = "резервный запуск" if action == "session_fallback_blocked" else "запуск"
            parts.append(f"{prefix} {local(ts)} заблокирован: {reason}")
    else:
        parts.append("нет подтверждения запуска по расписанию")
    if latest and latest[0]["status"] != "completed":
        run = latest[0]
        status = "ошибка" if run["status"] == "failed" else "завершение не подтверждено"
        if "database is locked" in str(run.get("note") or "").lower():
            status = "база занята"
        parts.append(f"проход {local(run['ts_started'])}: {status}")
    if finished and int(finished[0].get("error_files") or 0):
        parts.append(f"завершён {local(finished[0]['ts_finished'])}, ошибок: {finished[0]['error_files']}")
    else:
        parts.append(f"последний успех {local(finished[0]['ts_finished'])}" if finished else "успешных проходов нет")
    if finished:
        tail = str(finished[0].get("note") or "").partition(" | Дозагрузка: ")[2]
        if tail:
            parts.append(f"Дозагрузка: {tail}")
    return " · ".join(parts)


def _coverage_display(stats: dict) -> tuple[str, float, str]:
    stages = stats.get("covered_by_stage", stats.get("by_stage")) or {}
    total = int(stats.get("total") or 0)
    full = int(stages.get("content") or 0)
    partial = int(stages.get("partial") or 0)
    covered = full + partial
    ratio = covered / total if total else 0.0
    detail = (
        f"Полностью: {full:,} · частично: {partial:,} · без покрытия: {total - covered:,}"
    )
    zero = int(stats.get("unreadable_zero_bytes") or 0)
    if zero:
        detail += f" (с пометкой «0 байт»: {zero:,})"
    return f"{covered:,} / {total:,}".replace(",", " "), ratio, detail.replace(",", " ")


def _ocr_local_time(value: Any) -> str:
    if not value:
        return ""
    try:
        timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp.astimezone().strftime("%d.%m.%Y %H:%M:%S")
    except ValueError:
        return ""


def _ocr_inventory_summary(inventory: dict) -> tuple[str, float, str]:
    """Only matching file results, including inline OCR, describe archive coverage."""
    if inventory.get("state_error") or inventory.get("telemetry_error") or not inventory.get("found"):
        return "Не удалось получить статистику OCR по файлам.", 0.0, ""
    total = int(inventory.get("eligible_total") or 0)
    if not total:
        return "В индексе нет подходящих файлов для OCR.", 0.0, ""
    done = int(inventory.get("recognized_files") or 0)
    ratio = done / total
    title = f"Распознано {done:,} из {total:,} подходящих файлов".replace(",", " ")
    title += f" ({ratio:.1%})".replace(".", ",")
    parts = [
        f"без текста {int(inventory.get('empty_files') or 0):,}",
        f"с ошибкой {int(inventory.get('error_files') or 0):,}",
        f"без результата {int(inventory.get('pending_candidates') or 0):,}",
        f"из распознанных частично проиндексировано {int(inventory.get('partial_files') or 0):,}",
        f"страниц {int(inventory.get('recognized_pages') or 0):,}",
        f"строк {int(inventory.get('recognized_lines') or 0):,}",
    ]
    speed = float(inventory.get("pages_per_minute") or 0.0)
    if speed > 0:
        parts.append(f"{speed:.1f} стр/мин")
    parts.extend(f"{engine} {int(count):,}" for engine, count in sorted((inventory.get("engine_counts") or {}).items()))
    if inventory.get("fallback_files"):
        parts.append(f"резервный движок {int(inventory['fallback_files']):,}")
    return title, ratio, " · ".join(parts).replace(",", " ")


def _dashboard_progress(cfg: dict) -> dict:
    progress = dict(_read_index_telemetry(cfg, include_inventory=False))
    progress["external"] = external_index_status(cfg, PROJECT_ROOT / "runtime" / "index-handoff.json")
    return progress


def _load_dashboard(state: PageState) -> Dict[str, Any]:
    db = _get_telemetry(state)
    schedules = db.list_index_schedules()
    try:
        nightly = _nightly_summary(db, schedules)
    except Exception:
        _log.warning("Nightly schedule summary unavailable", exc_info=True)
        nightly = "Состояние ночного прохода недоступно."
    return {
        "stats": _read_index_stats(state.cfg),
        "telemetry": _dashboard_progress(state.cfg),
        "settings": db.get_index_settings(),
        "schedules": schedules,
        "nightly": nightly,
        "daily": db.get_daily_index_stats(days=90),
        "gpu": _gpu_ocr_available(),
        "db": db,
    }


def render_index_screen(
    state: PageState,
    *,
    render_fn: Callable,
    access_denied: Callable,
    settings_fn: Optional[Callable[[], None]] = None,
) -> None:  # noqa: C901
    if not _is_admin(state):
        access_denied(hint="Управление индексом и расписание индексации доступны только администраторам.")
        return
    started_at = monotonic()
    panel = ui.column().classes("w-full gap-3")

    def current() -> bool:
        return not panel.is_deleted and state.screen == "index" and _is_admin(state)

    async def load() -> None:
        if not current():
            return
        try:
            snapshot = await run.io_bound(_load_dashboard, state)
            if snapshot is None or not current():
                return
            panel.clear()
            with panel:
                _render_dashboard(state, snapshot, render_fn, current)
            _log.info("index_dashboard_ready duration_ms=%d", (monotonic() - started_at) * 1000)
        except Exception:
            _log.exception("Failed to load index dashboard")
            if current():
                panel.clear()
                with panel:
                    ui.label("Не удалось загрузить статистику индекса.")
                    ui.button("Повторить", icon="refresh", on_click=render_fn)
        finally:
            if current():
                panel.props('aria-busy=false')

    with panel:
        panel.props('aria-busy=true')
        ui.label("Индексация").classes("text-2xl font-semibold")
        ui.label("Загружаю статистику индекса…").props('role=status').classes("rag-meta")
        for _ in range(3):
            ui.skeleton(type="rect").classes("w-full h-12")
    ui.timer(0.05, load, once=True)


def _render_dashboard(state: PageState, snapshot: Dict[str, Any], render_fn: Callable, current: Callable[[], bool]) -> None:
    stats = snapshot["stats"]
    telemetry = snapshot["telemetry"]
    settings_db = snapshot["db"]
    settings = snapshot["settings"]

    with ui.row().classes("w-full items-center gap-2"):
        ui.label("Индексация").classes("text-2xl font-semibold")
        active_stage_names = [
            _STAGE_LABELS.get(str(row.get("stage") or ""), str(row.get("stage") or ""))
            for row in (telemetry.get("active_stages") or [])
        ]
        if telemetry.get("active_ocr"):
            active_stage_names.append("OCR")
        external_chip, external_summary = telemetry.get("external", ("", ""))
        active_label = "Запущено: " + ", ".join(active_stage_names) if active_stage_names else external_chip or "Нет активных задач"
        header_active_chip = ui.label(active_label).classes("rag-chip")
        schedule_chip = ui.label().classes("rag-chip")
        ui.space()
    if snapshot.get("nightly"):
        ui.label(snapshot["nightly"]).props("role=status").classes("text-sm")
    external_note = ui.label(external_summary).props("role=status").classes("text-sm")
    external_note.set_visibility(bool(external_summary))

    # ── Метрики ──────────────────────────────────────────────────────
    format_tooltip = "\n".join(
        f"{ext}: {count:,} · {_format_bytes((stats.get('by_ext_size') or {}).get(ext, 0))}".replace(",", " ")
        for ext, count in list((stats.get("by_ext") or {}).items())[:30]
    )

    def render_metric(label: str, value: str, icon: str = "analytics", tooltip_text: str = "") -> None:
        card = ui.column().classes("rag-card p-4 gap-1 min-w-52 flex-1")
        if tooltip_text:
            card.tooltip(tooltip_text)
        with card:
            with ui.row().classes("items-center gap-2"):
                ui.icon(icon).classes("text-xl")
                ui.label(label).classes("rag-meta")
            ui.label(value).classes("text-xl font-semibold")

    with ui.row().classes("w-full gap-3"):
        render_metric("Записей в индексе", f"{stats['total']:,}".replace(",", " "), "description", format_tooltip)
        render_metric("Размер файлов", _format_bytes(stats.get("total_size_bytes")), "storage")
        render_metric("База изменена", str(stats.get("last_modified") or "нет данных"), "schedule")
        overall = telemetry.get("overall") or {}
        render_metric("Средняя длительность", _format_duration_seconds(overall.get("avg_duration_sec")), "timer")

    # ── Pipeline: запуск, прогресс и OCR ─────────────────────────────
    def _set_phase_running(key: str, running: bool) -> None:
        refs = _phase_refs.get(key)
        if refs is None:
            return
        refs["play_e"].set_visibility(not running)
        refs["stop_e"].set_visibility(running)
        if running:
            refs["chip_e"].set_text("Запущено")
            refs["icon_e"]._props["name"] = "sync"
            refs["icon_e"].update()

    def make_run_handler(stage_key: str) -> Any:
        async def handler() -> None:
            s = current_index_settings()
            try:
                with _index_launch_window(state.cfg):
                    pid = _launch_indexer(
                        state.cfg,
                        stage=stage_key,
                        recreate=_recreate_applies(stage_key, s["recreate"]),
                        workers=s["workers"],
                        max_chunks=s["max_chunks"],
                        skip_inline_ocr=s["skip_inline_ocr"],
                        force_ocr=s["ocr_enabled"],
                        ocr_engine=s["ocr_engine"],
                    )
            except RuntimeError as exc:
                ui.notify(str(exc), type="warning")
                return
            _set_phase_running(stage_key, True)
            _log_app_event(
                state,
                "index",
                "run_now",
                details={
                    "stage": stage_key,
                    "pid": pid,
                    "recreate": _recreate_applies(stage_key, s["recreate"]),
                    "force_ocr": bool(s["ocr_enabled"]),
                },
            )
            ui.notify(f"Индексация «{_STAGE_LABELS.get(stage_key, stage_key)}» запущена (PID {pid}).", type="positive")
            await _refresh_progress()
            ui.timer(1.0, _refresh_progress, once=True)

        return handler

    async def run_ocr_now() -> None:
        s = current_index_settings()
        try:
            with _index_launch_window(state.cfg):
                pid = _launch_ocr(
                    state.cfg,
                    min_text_len=s["ocr_min_text_len"],
                    workers=s["workers"],
                    ocr_engine=s["ocr_engine"],
                )
        except RuntimeError as exc:
            ui.notify(str(exc), type="warning")
            return
        _set_phase_running("ocr", True)
        _log_app_event(state, "index", "run_ocr_now", details={"pid": pid})
        ui.notify(f"OCR-проход запущен (PID {pid}).", type="positive")
        await _refresh_progress()
        ui.timer(1.0, _refresh_progress, once=True)

    stage_status_ctx: Dict[str, Any] = {
        "row": {},
        "log_path": PROJECT_ROOT / "logs" / "indexer.log",
    }
    _phase_refs: Dict[str, Any] = {}
    _progress_rendered = [False]
    _current_log_entries: List[Dict[str, Any]] = []

    with ui.dialog() as stage_status_dialog, ui.card().classes("w-[min(1200px,96vw)] max-h-[90vh] flex flex-col p-0 gap-0"):
        # ── Header ──────────────────────────────────────────────────────────
        with ui.row().classes("w-full items-start justify-between gap-2 p-4 pb-2"):
            with ui.column().classes("gap-0 min-w-0"):
                stage_status_title = ui.label("Статус этапа").classes("text-lg font-semibold")
                stage_status_run = ui.label("Run ID: -").classes("rag-meta text-xs")
                stage_status_note_title = ui.label("Сообщение рана").classes("font-semibold text-sm")
                stage_status_note_value = ui.label("").classes("rag-meta text-xs")
            ui.button(icon="close", on_click=stage_status_dialog.close).props("flat dense round").classes("shrink-0 self-start")
        # ── Filters ─────────────────────────────────────────────────────────
        with ui.row().classes("w-full items-end gap-2 flex-wrap px-4 pb-2"):
            stage_status_lines = ui.number("Записей", value=200, min=20, max=5000, step=20).props("dense outlined").classes("w-28")
            stage_status_level = ui.select(
                options={"all": "Все уровни", "INFO": "INFO", "WARNING": "WARNING", "ERROR": "ERROR", "DEBUG": "DEBUG", "CRITICAL": "CRITICAL"},
                value="all",
                label="Уровень",
            ).props("dense outlined").classes("w-40")
            stage_status_query = ui.input("Поиск по истории").props("dense outlined clearable").classes("w-56")
            stage_status_date_from = ui.input("Дата с").props("dense outlined clearable mask='####-##-##' placeholder='ГГГГ-ММ-ДД'").classes("w-36")
            stage_status_date_to = ui.input("Дата по").props("dense outlined clearable mask='####-##-##' placeholder='ГГГГ-ММ-ДД'").classes("w-36")
            stage_status_autorefresh = ui.checkbox("Автообновление", value=True)
        stage_status_log_path = ui.label("").classes("rag-meta text-xs px-4 pb-1")
        # ── Log content ─────────────────────────────────────────────────────
        with ui.element("div").style(
            "flex:1;min-height:300px;max-height:55vh;overflow-y:auto;overflow-x:hidden;"
            "border-top:1px solid #e5e7eb;border-bottom:1px solid #e5e7eb;padding:6px 12px;"
            "font-family:var(--rag-font-mono,monospace);font-size:12px;background:#fff;"
            "word-break:break-word;"
        ):
            stage_status_log_html = ui.html("")
        # ── Footer actions ───────────────────────────────────────────────────
        with ui.row().classes("w-full justify-end gap-2 p-3"):
            ui.button("Обновить", icon="refresh", on_click=lambda: _refresh_stage_status_log(force=True)).props("outline dense")
            ui.button("Копировать", icon="content_copy", on_click=lambda: _copy_stage_status_log()).props("outline dense")
            ui.button("Скачать", icon="download", on_click=lambda: _download_stage_status_log()).props("outline dense")
            ui.button("Закрыть", on_click=stage_status_dialog.close).props("unelevated dense")

    def _refresh_stage_status_log(*, force: bool = False) -> None:
        is_open = bool(getattr(stage_status_dialog, "value", False))
        if not is_open:
            return
        if not force and not bool(stage_status_autorefresh.value):
            return
        log_path = Path(stage_status_ctx.get("log_path") or PROJECT_ROOT / "logs" / "indexer.log")
        entry_count = max(20, _safe_int(stage_status_lines.value, 200))
        level = str(stage_status_level.value or "all")
        query = str(stage_status_query.value or "").strip()
        date_from = str(stage_status_date_from.value or "").strip()
        date_to = str(stage_status_date_to.value or "").strip()
        entries = _read_log_entries(
            log_path,
            max_entries=entry_count,
            level=level,
            query=query,
            date_from=date_from,
            date_to=date_to,
        )
        _current_log_entries.clear()
        _current_log_entries.extend(entries)
        stage_status_log_html.set_content(_format_log_entries_html(entries))
        stage_status_log_path.set_text(f"Лог: {log_path}  |  показано {len(entries)} записей")

    def _copy_stage_status_log() -> None:
        if not _current_log_entries:
            ui.notify("Нечего копировать.", type="warning")
            return
        text = _format_log_entries_text(_current_log_entries)
        ui.run_javascript(f"navigator.clipboard && navigator.clipboard.writeText({json.dumps(text)})")
        ui.notify("Лог скопирован в буфер.", type="positive")

    def _download_stage_status_log() -> None:
        if not _current_log_entries:
            ui.notify("Нечего скачивать.", type="warning")
            return
        text = _format_log_entries_text(_current_log_entries)
        export_dir = PROJECT_ROOT / "logs" / "exports"
        export_dir.mkdir(parents=True, exist_ok=True)
        run_id = str((stage_status_ctx.get("row") or {}).get("run_id") or "unknown")
        stage_name = str((stage_status_ctx.get("row") or {}).get("stage") or "stage")
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        file_path = export_dir / f"indexer_{stage_name}_{run_id}_{stamp}.log"
        file_path.write_text(text, encoding="utf-8")
        ui.download(file_path, filename=file_path.name)

    _stop_managed_timer(state.stage_status_timer)
    state.stage_status_timer = ui.timer(1.5, lambda: _refresh_stage_status_log())
    stage_status_level.on_value_change(lambda _: _refresh_stage_status_log(force=True))
    stage_status_query.on_value_change(lambda _: _refresh_stage_status_log(force=True))
    stage_status_lines.on_value_change(lambda _: _refresh_stage_status_log(force=True))
    stage_status_date_from.on_value_change(lambda _: _refresh_stage_status_log(force=True))
    stage_status_date_to.on_value_change(lambda _: _refresh_stage_status_log(force=True))

    def show_stage_status_details(row: Dict[str, Any]) -> None:
        try:
            stage = str(row.get("stage") or "-")
            status = str(row.get("status") or "-")
            run_id = str(row.get("run_id") or row.get("ocr_run_id") or "-")
            run_note = str(row.get("run_note") or "").strip()
            stage_status_ctx["row"] = dict(row)
            stage_status_ctx["log_path"] = row.get("_log_path") or PROJECT_ROOT / "logs" / "indexer.log"
            stage_status_title.set_text(f"Статус этапа: {stage} / {status}")
            stage_status_run.set_text(f"Run ID: {run_id}")
            if run_note:
                stage_status_note_title.set_visibility(True)
                stage_status_note_value.set_visibility(True)
                stage_status_note_value.set_text(run_note)
            else:
                stage_status_note_title.set_visibility(False)
                stage_status_note_value.set_visibility(False)
                stage_status_note_value.set_text("")
            stage_status_dialog.open()
            _refresh_stage_status_log(force=True)
        except Exception as exc:
            ui.notify(f"Ошибка открытия лога этапа: {exc}", type="negative")

    with ui.column().classes("rag-card w-full p-4 gap-3"):
        with ui.row().classes("w-full items-center gap-2"):
            ui.icon("account_tree").classes("text-2xl text-indigo-500")
            ui.label("Pipeline индексации").classes("text-xl font-semibold")
            active_chip = ui.label(active_label).classes("rag-chip")
            ui.space()
            ui.button(icon="refresh", on_click=lambda: _refresh_progress()).props("flat dense round").tooltip("Обновить")
        ui.label(
            "Запускаемые фазы: metadata, быстрый проход, полный проход и OCR. "
            "Быстрый проход берёт все файлы с лимитом чанков, полный проход догружает оставшиеся чанки. "
            "Покрытие содержимым показано отдельно, это агрегат state DB, а не отдельная команда запуска."
        ).classes("rag-meta")

        _coverage_refs: Dict[str, Any] = {}
        with ui.element("div").classes("rag-content-coverage w-full"):
            with ui.row().classes("w-full items-center gap-2"):
                ui.icon("article").classes("text-indigo-500")
                ui.label("Покрытие содержимым").classes("font-semibold")
                _coverage_refs["count"] = ui.label("").classes("rag-meta")
                ui.space()
                _coverage_refs["pct"] = ui.label("").classes("rag-meta")
                ui.button("Full", icon="play_arrow", on_click=make_run_handler("full")).props("outline dense").tooltip(
                    "Запустить полный пайплайн: metadata → быстрый проход → полный проход. OCR запускается отдельным этапом."
                )
            _coverage_refs["bar"] = ui.linear_progress(value=0, show_value=False).props("color=indigo-5").classes("w-full mt-1")
            _coverage_refs["detail"] = ui.label("").classes("rag-meta")

        progress_area = ui.column().classes("w-full gap-2")
        with progress_area:
            with ui.element("div").classes("rag-pipeline-row rag-pipeline-head"):
                ui.label("Этап").classes("rag-meta font-semibold")
                ui.label("Прогресс").classes("rag-meta font-semibold")
                ui.label("Статистика").classes("rag-meta font-semibold")
                ui.label("Действия").classes("rag-meta font-semibold text-right")

        async def stop_phase(label: str, *, is_ocr: bool = False) -> None:
            ok = await run.io_bound(stop_active_ocr if is_ocr else stop_active_indexer, state.cfg)
            if ok:
                ui.notify(f"«{label}» остановлен. Следующий запуск продолжит по state DB.", type="positive")
            else:
                ui.notify(f"Активный процесс для «{label}» не найден или не удалось остановить.", type="warning")
            await _refresh_progress()
            ui.timer(1.0, _refresh_progress, once=True)

        def _freshness_state(last_ts: Any, *, is_running: bool, status: str) -> Dict[str, Any]:
            if is_running:
                return {"kind": "running", "age_label": "идёт"}
            if not last_ts:
                return {"kind": "empty", "age_label": "никогда"}
            if isinstance(last_ts, str):
                try:
                    last_ts = datetime.fromisoformat(last_ts.replace("Z", "+00:00"))
                except Exception:
                    return {"kind": "empty", "age_label": "—"}
            now = datetime.now(timezone.utc)
            if last_ts.tzinfo is None:
                last_ts = last_ts.replace(tzinfo=timezone.utc)
            age_sec = (now - last_ts).total_seconds()
            if age_sec < 60:
                age_h = "только что"
            elif age_sec < 3600:
                age_h = f"{int(age_sec // 60)} мин назад"
            elif age_sec < 86400:
                age_h = f"{int(age_sec // 3600)} ч назад"
            else:
                days = int(age_sec // 86400)
                age_h = f"{days} {'день' if days == 1 else 'дня' if days < 5 else 'дней'} назад"
            is_stale = age_sec > 7 * 86400 or (status in {"failed", "cancelled"} and age_sec > 4 * 3600)
            return {"kind": "stale" if is_stale else "fresh", "age_label": age_h}

        def _phase_row_data(row: Dict[str, Any], *, label: str, is_ocr: bool) -> Dict[str, Any]:
            status_str = str(row.get("status") or "idle")
            is_running = status_str == "running"
            processed = int(row.get("processed_pdfs" if is_ocr else "processed_files") or 0)
            total_f = int(row.get("found_scanned" if is_ocr else "total_files") or 0)
            note_text = str(row.get("note") or row.get("run_note") or "").strip()
            progress_unknown = bool(is_running and total_f <= 0 and (
                row.get("_progress_unknown")
                or note_text.startswith("searching_scanned_pdfs")
                or note_text in {"process_scan", "runtime_marker"}
            ))
            pct = min(1.0, processed / total_f) if total_f > 0 else (1.0 if status_str not in {"running", "idle"} else 0.0)
            duration_value = row.get("duration_sec", row.get("last_duration_sec"))
            last_ts = row.get("ts_finished") or row.get("ts_updated") or row.get("ts_started")
            time_label = _format_relative_time(last_ts)
            status_cls = "running" if is_running else status_str
            if is_ocr:
                time_label = _ocr_local_time(row.get("ts_started") or last_ts)
                pct_label = f"{pct:.0%} запуска" if is_running and total_f else ""
                if status_str == "idle":
                    count_label = ""
                    stats_text = "Нет данных об отдельных запусках OCR."
                elif progress_unknown:
                    count_label = "Поиск файлов"
                    stats_text = "Текущий отдельный запуск OCR"
                else:
                    count_label = f"Обработано {processed:,} из {total_f:,} файлов".replace(",", " ")
                    stats_text = "Текущий отдельный запуск OCR" if is_running else "Последний отдельный запуск OCR"
            elif progress_unknown:
                count_label = "подготовка"
                pct_label = "—"
                stats_text = "идёт подготовка списка файлов"
            else:
                count_label = f"{processed:,} / {total_f:,}".replace(",", " ")
                pct_label = f"{pct * 100:.0f}%"
                stats_text = (
                    f"добавлено {int(row.get('added_files') or 0):,} · обновлено {int(row.get('updated_files') or 0):,} · "
                    f"пропущено {int(row.get('skipped_files') or 0):,} · ошибок {int(row.get('error_files') or 0):,} · "
                    f"точек {int(row.get('points_added') or 0):,}"
                )
            stats_text = stats_text.replace(",", " ")
            status_icon_name = (
                "sync" if is_running else
                "check_circle" if status_str == "completed" else
                "error" if status_str == "failed" else
                "cancel" if status_str == "cancelled" else
                "radio_button_unchecked"
            )
            status_title = {
                "running": "Запущено",
                "completed": "Завершено",
                "failed": "Ошибка",
                "cancelled": "Отменено",
                "idle": "Не запускалось",
            }.get(status_str, status_str)
            if not is_ocr and status_str == "completed" and int(row.get("error_files") or 0):
                status_cls = "warning"
                status_icon_name = "warning"
                status_title = "Завершено с ошибками"
            issue_text = ""
            if status_str in {"failed", "cancelled"}:
                issue_text = str(row.get("run_note") or "").strip()
                if issue_text in {"ok", "stage=metadata", "stage=small", "stage=large", "stage=all"}:
                    issue_text = ""
            shared_row = dict(row)
            shared_row["stage"] = label
            if is_ocr:
                shared_row["_log_path"] = PROJECT_ROOT / "logs" / "ocr.log"
            return {
                "status_str": status_str,
                "is_running": is_running,
                "processed": processed,
                "total_f": total_f,
                "pct": pct,
                "count_label": count_label,
                "pct_label": pct_label,
                "duration_value": duration_value,
                "time_label": time_label,
                "show_progress": not is_ocr or (is_running and total_f > 0),
                "last_ts": last_ts,
                "status_cls": status_cls,
                "stats_text": stats_text,
                "status_icon_name": status_icon_name,
                "status_title": status_title,
                "issue_text": issue_text,
                "shared_row": shared_row,
            }

        def render_phase_row(
            *,
            key: str,
            label: str,
            row: Dict[str, Any],
            is_ocr: bool = False,
        ) -> None:
            d = _phase_row_data(row, label=label, is_ocr=is_ocr)
            shared_row = d["shared_row"]
            with ui.element("div").classes(f"rag-pipeline-row rag-pipeline-row-card {d['status_cls']}"):
                with ui.row().classes("items-center gap-2 min-w-0"):
                    icon_e = ui.icon(d["status_icon_name"]).classes(f"rag-phase-status {d['status_cls']}")
                    with ui.column().classes("gap-0 min-w-0"):
                        ui.label(label).classes("font-semibold truncate")
                        time_e = ui.label(d["time_label"]).classes("rag-meta")
                with ui.column().classes("rag-progress-stack min-w-0"):
                    with ui.row().classes("rag-progress-topline w-full items-center gap-2"):
                        chip_e = ui.button(
                            d["status_title"],
                            on_click=lambda r=shared_row: show_stage_status_details(r),
                            color=None,
                        ).props("flat dense no-caps").classes(f"rag-chip rag-status-chip {d['status_cls']}")
                        count_e = ui.label(d["count_label"]).classes("rag-meta")
                        ui.space()
                        pct_e = ui.label(d["pct_label"]).classes("rag-meta")
                        dur_e = ui.label(_format_duration_seconds(d["duration_value"])).classes("rag-meta")
                    prog_e = ui.linear_progress(value=d["pct"], show_value=False).props("color=indigo-5" if d["is_running"] else "").classes("w-full rag-progressbar")
                    prog_e.set_visibility(d["show_progress"])
                    freshness = _freshness_state(d["last_ts"], is_running=d["is_running"], status=d["status_str"])
                    with ui.element("div").classes("rag-freshness") as age:
                        age.set_visibility(not is_ocr)
                        fresh_bar = ui.element("div").classes(f"rag-freshness-bar {freshness['kind']}")
                        with ui.element("div").classes("rag-freshness-label"):
                            ui.label("свежесть:").style("opacity:.7")
                            fresh_label = ui.label(freshness["age_label"]).classes(f"age {freshness['kind']}")
                with ui.column().classes("gap-1 min-w-0"):
                    stats_e = ui.label(d["stats_text"]).classes("rag-meta")
                    issue_e = ui.label(d["issue_text"]).classes("rag-meta rag-stage-issue").props("title='Причина последнего сбоя'")
                    issue_e.set_visibility(bool(d["issue_text"]))
                with ui.row().classes("rag-pipeline-actions"):
                    play_icon = "replay" if d["status_str"] in {"failed", "cancelled"} else "play_arrow"
                    play_tip = "Повторить этап. Индексатор пройдёт только то, что не закрыто state DB." if d["status_str"] in {"failed", "cancelled"} else "Запустить"
                    if is_ocr:
                        play_e = ui.button(icon=play_icon, on_click=run_ocr_now).props("flat dense round").tooltip(play_tip)
                    else:
                        play_e = ui.button(icon=play_icon, on_click=make_run_handler(key)).props("flat dense round").tooltip(play_tip)
                    stop_e = ui.button(icon="stop", on_click=lambda l=label, o=is_ocr: stop_phase(l, is_ocr=o)).props("flat dense round color=negative").tooltip("Остановить")
                    play_e.set_visibility(not d["is_running"])
                    stop_e.set_visibility(d["is_running"])
            _phase_refs[key] = {
                "shared_row": shared_row,
                "icon_e": icon_e,
                "time_e": time_e,
                "chip_e": chip_e,
                "count_e": count_e,
                "pct_e": pct_e,
                "dur_e": dur_e,
                "prog_e": prog_e,
                "fresh_bar": fresh_bar,
                "fresh_label": fresh_label,
                "stats_e": stats_e,
                "issue_e": issue_e,
                "play_e": play_e,
                "stop_e": stop_e,
            }

        def update_phase_row(*, key: str, label: str, row: Dict[str, Any], is_ocr: bool = False) -> None:
            if key not in _phase_refs:
                return
            refs = _phase_refs[key]
            d = _phase_row_data(row, label=label, is_ocr=is_ocr)
            refs["shared_row"].clear()
            refs["shared_row"].update(d["shared_row"])
            refs["icon_e"]._props["name"] = d["status_icon_name"]
            for element in (refs["icon_e"], refs["chip_e"]):
                element.classes(remove="idle running completed cancelled failed warning", add=d["status_cls"])
            refs["icon_e"].update()
            refs["time_e"].set_text(d["time_label"])
            refs["chip_e"].set_text(d["status_title"])
            refs["count_e"].set_text(d["count_label"])
            refs["pct_e"].set_text(d["pct_label"])
            refs["dur_e"].set_text(_format_duration_seconds(d["duration_value"]))
            refs["prog_e"].set_value(d["pct"])
            refs["prog_e"].set_visibility(d["show_progress"])
            refs["stats_e"].set_text(d["stats_text"])
            refs["issue_e"].set_text(d["issue_text"])
            refs["issue_e"].set_visibility(bool(d["issue_text"]))
            refs["play_e"]._props["icon"] = "replay" if d["status_str"] in {"failed", "cancelled"} else "play_arrow"
            refs["play_e"].update()
            refs["play_e"].set_visibility(not d["is_running"])
            refs["stop_e"].set_visibility(d["is_running"])
            new_fresh = _freshness_state(d["last_ts"], is_running=d["is_running"], status=d["status_str"])
            refs["fresh_bar"].classes(remove="fresh running stale empty")
            refs["fresh_bar"].classes(add=new_fresh["kind"])
            refs["fresh_label"].set_text(new_fresh["age_label"])
            refs["fresh_label"].classes(remove="fresh running stale empty")
            refs["fresh_label"].classes(add=new_fresh["kind"])

        def _get_stage_rows(fresh: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
            active_by_stage = {str(r.get("stage") or ""): r for r in (fresh.get("active_stages") or [])}
            latest_by_stage = {str(r.get("stage") or ""): r for r in (fresh.get("latest_stages") or [])}
            summary_by_stage = {str(r.get("stage") or ""): r for r in (fresh.get("stage_summary") or [])}
            result: Dict[str, Dict[str, Any]] = {}
            for stage_key in ["metadata", "small", "large"]:
                row = dict(summary_by_stage.get(stage_key) or {})
                row.update(latest_by_stage.get(stage_key) or {})
                row.update(active_by_stage.get(stage_key) or {})
                if not row and stage_key == "metadata" and fresh.get("active_runs"):
                    row = {"stage": stage_key, "status": "running", "_progress_unknown": True}
                result[stage_key] = row
            # The large index stage can belong to another job. Never borrow its counters
            # or carry the previous run's completion date into a new OCR run.
            result["ocr"] = dict(fresh.get("active_ocr") or fresh.get("last_ocr") or {})
            return result

        def apply_progress(fresh, stats) -> bool:
            active_names = [
                _STAGE_LABELS.get(str(row.get("stage") or ""), str(row.get("stage") or ""))
                for row in (fresh.get("active_stages") or [])
            ]
            if not active_names:
                # Fallback: check latest_stages for any stage still marked running
                # (happens when index_runs row lags behind index_stage_progress)
                active_names = [
                    _STAGE_LABELS.get(str(row.get("stage") or ""), str(row.get("stage") or ""))
                    for row in (fresh.get("latest_stages") or [])
                    if str(row.get("status") or "") == "running"
                ]
            if fresh.get("active_ocr"):
                active_names.append("OCR")
            # Keep external workers out of local Stop controls and fast polling.
            chip, note = fresh.get("external", ("", ""))
            external_note.set_text(note)
            external_note.set_visibility(bool(note))
            chip_text = "Запущено: " + ", ".join(active_names) if active_names else chip or "Нет активных задач"
            active_chip.set_text(chip_text)
            header_active_chip.set_text(chip_text)
            count, coverage_pct, detail = _coverage_display(stats)
            _coverage_refs["count"].set_text(count)
            _coverage_refs["detail"].set_text(detail)
            _coverage_refs["pct"].set_text(f"{coverage_pct * 100:.2f}%".replace(".", ","))
            _coverage_refs["bar"].set_value(coverage_pct)
            stage_rows = _get_stage_rows(fresh)
            if not _progress_rendered[0]:
                try:
                    progress_area.clear()
                    with progress_area:
                        with ui.element("div").classes("rag-pipeline-row rag-pipeline-row-card rag-pipeline-head"):
                            ui.label("Этап").classes("rag-meta font-semibold")
                            ui.label("Прогресс").classes("rag-meta font-semibold")
                            ui.label("Статистика").classes("rag-meta font-semibold")
                            ui.label("Действия").classes("rag-meta font-semibold text-right")
                        for stage_key in ["metadata", "small", "large"]:
                            render_phase_row(key=stage_key, label=_STAGE_LABELS.get(stage_key, stage_key), row=stage_rows[stage_key])
                        render_phase_row(key="ocr", label="OCR", row=stage_rows["ocr"], is_ocr=True)
                    _progress_rendered[0] = True
                except Exception as exc:
                    _log.exception("_refresh_progress: render failed")
                    ui.notify(f"Ошибка отрисовки pipeline: {exc}", type="negative")
            else:
                for stage_key in ["metadata", "small", "large"]:
                    update_phase_row(key=stage_key, label=_STAGE_LABELS.get(stage_key, stage_key), row=stage_rows[stage_key])
                update_phase_row(key="ocr", label="OCR", row=stage_rows["ocr"], is_ocr=True)
            return bool(active_names or fresh.get("active_runs"))

        active = apply_progress(telemetry, stats)
        last_poll = last_stats = monotonic()
        refreshing = False

        async def _refresh_progress(*, automatic=False) -> None:
            nonlocal active, last_poll, last_stats, refreshing, stats
            if refreshing or not current() or (automatic and not active and monotonic() - last_poll < 60):
                return
            refreshing = True
            try:
                fresh = await run.io_bound(_dashboard_progress, state.cfg)
                if not current():
                    return
                just_finished = active and not (fresh.get("active_runs") or fresh.get("active_stages") or fresh.get("active_ocr"))
                if not automatic or just_finished or ((active or fresh.get("active_runs")) and monotonic() - last_stats >= 60):
                    stats = await run.io_bound(_read_index_stats, state.cfg)
                    last_stats = monotonic()
                if current():
                    active = apply_progress(fresh, stats)
            except Exception:
                _log.exception("Index progress refresh failed")
                if current():
                    ui.notify("Не удалось обновить статистику индекса.", type="negative")
            finally:
                last_poll = monotonic()
                refreshing = False

        async def poll_progress() -> None:
            await _refresh_progress(automatic=True)

        # Inventory is an on-demand snapshot. Live run polling never resets or refreshes it.
        async def load_ocr_details():
            previous_note = inventory_note.text
            ocr_button.disable()
            inventory_note.set_text("Сопоставляю файлы индекса и результаты OCR…")
            try:
                inventory = await run.io_bound(_read_ocr_inventory, state.cfg)
                if not current():
                    return
                title, ratio, details = _ocr_inventory_summary(inventory)
                latest = _ocr_local_time(inventory.get("latest_recognized_at"))
                inventory_area.clear()
                with inventory_area:
                    ui.label(title).classes("font-semibold")
                    if details:
                        ui.linear_progress(value=ratio, show_value=False).props("color=indigo-5").classes("w-full")
                        if latest:
                            ui.label(f"Последний результат OCR с текстом — {latest}").classes("text-sm")
                        ui.label(details).classes("rag-meta")
                loaded = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
                cache = " (из кэша)" if inventory.get("cached") else ""
                inventory_note.set_text(f"Статистика по файлам загружена {loaded}{cache}" if details else "")
            except Exception:
                _log.exception("OCR inventory loading failed")
                if current():
                    inventory_area.clear()
                    inventory_note.set_text("Не удалось загрузить статистику OCR по файлам. Повторите запрос.")
            finally:
                if not ocr_button.is_deleted:
                    if not current():
                        inventory_note.set_text(previous_note)
                    ocr_button.enable()

        with ui.row().classes("w-full items-center gap-2"):
            ocr_button = ui.button("Подробная статистика OCR", icon="analytics", on_click=load_ocr_details).props("flat dense")
            inventory_note = ui.label(
                "Нажмите, чтобы проверить покрытие OCR по файлам архива, включая OCR при индексации."
            ).props("role=status").classes("rag-meta")
        inventory_area = ui.column().classes("w-full gap-1")
        _stop_managed_timer(state.index_progress_timer)
        state.index_progress_timer = ui.timer(5.0, poll_progress, immediate=False)

    # ── Слепые зоны + heartbeat ──────────────────────────────────────
    blind_area = ui.column().classes("w-full")

    async def load_blind_spots() -> None:
        blind_button.disable()
        try:
            coverage = await run.io_bound(_read_coverage_summary, state.cfg, top_folders=5)
            heartbeat = await run.io_bound(_read_heartbeat_status, state.cfg)
            if current():
                blind_area.clear()
                with blind_area:
                    render_blind_spots_card(coverage, heartbeat)
        except Exception:
            _log.exception("Cannot load coverage details")
            if current() and not blind_button.is_deleted:
                blind_button.enable()
                ui.notify("Не удалось получить статистику покрытия.", type="negative")

    with blind_area:
        blind_button = ui.button("Показать слепые зоны", icon="visibility_off", on_click=load_blind_spots).props("flat")

    # ── Расписание и параметры ───────────────────────────────────────
    with ui.column().classes("rag-card w-full p-4 gap-3"):
        with ui.row().classes("w-full items-center gap-2"):
            ui.icon("settings_suggest").classes("text-2xl text-indigo-500")
            ui.label("Расписание и параметры").classes("text-xl font-semibold")
        ui.label(
            "Здесь задаются автоматические запуски и рабочие параметры pipeline. "
            "Ручной запуск и прогресс вынесены выше, чтобы не дублировать действия."
        ).classes("rag-meta")

        with ui.element("div").classes("rag-index-config-layout w-full"):
            with ui.column().classes("gap-3 min-w-0"):
                with ui.row().classes("w-full items-center gap-2"):
                    ui.icon("event_repeat").classes("text-xl text-indigo-500")
                    ui.label("Расписание").classes("font-semibold")
                ui.label(
                    "Планировщик проверяет расписание каждую минуту. Несколько записей можно использовать для разных этапов."
                ).classes("rag-meta")

                sched_area = ui.column().classes("w-full gap-2")

                def render_schedules(rows=None) -> None:
                    sched_area.clear()
                    current = settings_db.list_index_schedules() if rows is None else rows
                    enabled_count = sum(bool(int(row.get("enabled") or 0)) for row in current)
                    schedule_chip.set_text(f"Активных расписаний: {enabled_count}" if enabled_count else "Автозапуск по расписанию выключен")
                    with sched_area:
                        if not current:
                            ui.label("Расписаний пока нет. Нажмите «Добавить расписание» чтобы создать.").classes("rag-meta")
                        for sched in current:
                            cadence_key = str(sched.get("cadence") or "daily")
                            days_str = " ".join(_DAY_RU.get(d, d) for d in (sched.get("days") or []))
                            cadence_str = _CADENCE_LABELS.get(cadence_key, "")
                            stage_str = _STAGE_LABELS.get(str(sched.get("stage") or "all"), str(sched.get("stage") or ""))
                            last_run = str(sched.get("last_run_at") or "—")
                            enabled_val = bool(int(sched.get("enabled") or 0))
                            color_cls = "" if enabled_val else "opacity-50"
                            schedule_label = _schedule_display_label(sched)
                            cadence_display = cadence_str if cadence_key == "hourly" else f"{cadence_str} в {sched.get('time') or '?'}"
                            with ui.row().classes(f"w-full items-center gap-2 p-2 border border-gray-200 rounded {color_cls}"):
                                ui.icon("check_circle" if enabled_val else "radio_button_unchecked").classes(
                                    "text-xl " + ("text-green-500" if enabled_val else "text-gray-400")
                                )
                                ui.label(schedule_label).classes("font-semibold min-w-32")
                                ui.label(stage_str).classes("rag-chip")
                                ui.label(cadence_display).classes("rag-meta")
                                if days_str and cadence_key != "hourly":
                                    ui.label(days_str).classes("rag-meta min-w-20")
                                ui.space()
                                ui.label(f"Последний: {last_run[:16] if last_run != '—' else '—'}").classes("rag-meta text-xs")
                                ui.button(icon="edit", on_click=lambda s=sched: open_sched_dialog(s), color=None).props("flat dense round")
                                ui.button(icon="delete", on_click=lambda s=sched: delete_sched(str(s.get("id") or "")), color=None).props("flat dense round color=red-5")

                def delete_sched(sched_id: str) -> None:
                    settings_db.delete_index_schedule(id=sched_id)
                    render_schedules()
                    ui.notify("Расписание удалено.", type="warning")

                def open_sched_dialog(existing: Optional[Dict[str, Any]] = None) -> None:
                    with ui.dialog() as dlg, ui.card().classes("w-full max-w-lg p-4 gap-3"):
                        ui.label("Изменить расписание" if existing else "Новое расписание").classes("text-lg font-semibold")
                        dlg_label = ui.input("Название", value=str((existing or {}).get("label") or "")).props("dense outlined").classes("w-full")
                        with ui.row().classes("w-full gap-3"):
                            dlg_enabled = ui.checkbox("Включено", value=bool(int((existing or {}).get("enabled", 1))))
                            dlg_stage = ui.select(
                                _STAGE_LABELS, value=str((existing or {}).get("stage") or "all"), label="Этап"
                            ).props("dense outlined").classes("flex-1")
                        with ui.row().classes("w-full gap-3"):
                            dlg_cadence = ui.select(
                                _CADENCE_LABELS, value=str((existing or {}).get("cadence") or "daily"), label="Период"
                            ).props("dense outlined").classes("flex-1")
                            dlg_time = ui.input(
                                "Время (ЧЧ:ММ)", value=str((existing or {}).get("time") or "03:00")
                            ).props("dense outlined mask='##:##'").classes("w-32")
                        def refresh_schedule_form() -> None:
                            is_hourly = str(dlg_cadence.value or "daily") == "hourly"
                            dlg_time.set_visibility(not is_hourly)
                            if is_hourly:
                                dlg_time.set_value("")
                        refresh_schedule_form()
                        dlg_cadence.on_value_change(lambda _: refresh_schedule_form())
                        ui.label("Дни недели (для ежедневного/еженедельного):").classes("rag-meta")
                        existing_days = (existing or {}).get("days") or _DAY_LABELS[:5]
                        day_checks = {d: ui.checkbox(_DAY_RU.get(d, d), value=(d in existing_days)) for d in _DAY_LABELS}
                        with ui.row().classes("w-full gap-2 justify-end"):
                            ui.button("Отмена", on_click=dlg.close).props("flat")

                            def save_sched() -> None:
                                days_sel = [d for d, cb in day_checks.items() if cb.value]
                                settings_db.save_index_schedule(
                                    id=(existing or {}).get("id"),
                                    label=str(dlg_label.value or ""),
                                    enabled=bool(dlg_enabled.value),
                                    cadence=str(dlg_cadence.value or "daily"),
                                    time=str(dlg_time.value or "03:00"),
                                    days=days_sel,
                                    stage=str(dlg_stage.value or "all"),
                                )
                                dlg.close()
                                render_schedules()
                                ui.notify("Расписание сохранено.", type="positive")

                            ui.button("Сохранить", icon="save", on_click=save_sched).props("unelevated")
                    dlg.open()

                render_schedules(snapshot["schedules"])
                ui.button("Добавить расписание", icon="add", on_click=lambda: open_sched_dialog()).props("outline")

            with ui.column().classes("gap-3 min-w-0"):
                initial_index_settings = {
                    "workers": int(settings.get("workers") if settings.get("workers") is not None else state.cfg.get("index_read_workers", 0)),
                    "max_chunks": int(settings.get("max_chunks") if settings.get("max_chunks") is not None else state.cfg.get("index_max_chunks", 5)),
                    "recreate": bool(settings.get("recreate")),
                    "skip_inline_ocr": bool(settings.get("skip_inline_ocr")),
                    "ocr_enabled": bool(settings.get("ocr_enabled")),
                    "ocr_min_text_len": int(settings.get("ocr_min_text_len") or 50),
                    "ocr_engine": str(settings.get("ocr_engine") or state.cfg.get("ocr_engine") or "tesseract"),
                }
                with ui.row().classes("w-full items-center gap-2"):
                    ui.icon("tune").classes("text-xl text-indigo-500")
                    ui.label("Параметры").classes("font-semibold")
                with ui.row().classes("w-full gap-3 flex-wrap"):
                    workers_input = ui.number("Потоки чтения (0 = авто)", value=initial_index_settings["workers"], min=0, max=32, step=1).props("dense outlined").classes("w-40")
                    max_chunks_input = ui.number("Макс. чанков на файл", value=initial_index_settings["max_chunks"], min=0, max=100000, step=1).props("dense outlined").classes("w-52")
                    recreate_input = ui.checkbox("Пересоздавать коллекцию", value=initial_index_settings["recreate"])
                    recreate_input.tooltip(
                        "Передаёт --recreate индексатору при полном прогоне (all/full) — и ручном, и по расписанию. "
                        "Для отдельных стадий metadata/small/large не применяется."
                    )
                    skip_inline_ocr_input = ui.checkbox("Пропускать OCR внутри индекса", value=initial_index_settings["skip_inline_ocr"])

                ui.separator()
                with ui.row().classes("w-full items-center gap-2"):
                    ui.icon("document_scanner").classes("text-xl text-orange-500")
                    ui.label("OCR настройки").classes("font-semibold")
                _has_gpu_ocr = snapshot["gpu"]

                with ui.row().classes("w-full gap-3 items-end flex-wrap"):
                    ocr_enabled_input = ui.checkbox("OCR внутри индексации (--force-ocr)", value=initial_index_settings["ocr_enabled"])
                    ocr_enabled_input.tooltip(
                        "Индексатор распознаёт сканы прямо в прогоне (--force-ocr) — ручной запуск и расписание. "
                        "Выключено: сканы получают status=deferred_ocr и ждут отдельного OCR-прохода."
                    )
                    with ui.column().classes("gap-0"):
                        ocr_min_text_input = ui.number(
                            "Порог текста для скана (символов)",
                            value=initial_index_settings["ocr_min_text_len"],
                            min=1, max=100000, step=10,
                        ).props("dense outlined").classes("w-64")
                        ui.label("Если в PDF меньше указанного числа символов — файл считается сканом.").classes("rag-meta text-xs")
                    if _has_gpu_ocr:
                        with ui.column().classes("gap-0"):
                            ocr_engine_input = ui.select(
                                {"tesseract": "Tesseract (CPU)", "rapidocr": "RapidOCR + GPU (DirectML)"},
                                label="Движок OCR",
                                value=initial_index_settings["ocr_engine"],
                            ).props("dense outlined").classes("w-56")
                            ui.label("RapidOCR работает на AMD/Intel/NVIDIA без CUDA (DirectML).").classes("rag-meta text-xs")
                    else:
                        ocr_engine_input = None

                action_row = ui.row().classes("rag-dirty-actions")
                action_row.set_visibility(False)
                dirty_ready = [False]

                def current_index_settings() -> Dict[str, Any]:
                    return {
                        "workers": int(workers_input.value if workers_input.value is not None else 4),
                        "max_chunks": int(max_chunks_input.value or 0),
                        "recreate": bool(recreate_input.value),
                        "skip_inline_ocr": bool(skip_inline_ocr_input.value),
                        "ocr_enabled": bool(ocr_enabled_input.value),
                        "ocr_min_text_len": int(ocr_min_text_input.value or 50),
                        "ocr_engine": str(ocr_engine_input.value if ocr_engine_input is not None else "tesseract"),
                    }

                def refresh_index_dirty() -> None:
                    if not dirty_ready[0]:
                        return
                    action_row.set_visibility(current_index_settings() != initial_index_settings)

                def reset_index_settings() -> None:
                    workers_input.set_value(initial_index_settings["workers"])
                    max_chunks_input.set_value(initial_index_settings["max_chunks"])
                    recreate_input.set_value(initial_index_settings["recreate"])
                    skip_inline_ocr_input.set_value(initial_index_settings["skip_inline_ocr"])
                    ocr_enabled_input.set_value(initial_index_settings["ocr_enabled"])
                    ocr_min_text_input.set_value(initial_index_settings["ocr_min_text_len"])
                    if ocr_engine_input is not None:
                        ocr_engine_input.set_value(initial_index_settings["ocr_engine"])
                    action_row.set_visibility(False)

                def save_index_settings() -> None:
                    values = current_index_settings()
                    saved = settings_db.save_index_settings(values)
                    initial_index_settings.update(values)
                    action_row.set_visibility(False)
                    _log_app_event(state, "index", "save_settings", details=saved)
                    ui.notify("Настройки индексирования сохранены.", type="positive")
                    render_fn()

                workers_input.on_value_change(lambda _: refresh_index_dirty())
                max_chunks_input.on_value_change(lambda _: refresh_index_dirty())
                recreate_input.on_value_change(lambda _: refresh_index_dirty())
                skip_inline_ocr_input.on_value_change(lambda _: refresh_index_dirty())
                ocr_enabled_input.on_value_change(lambda _: refresh_index_dirty())
                ocr_min_text_input.on_value_change(lambda _: refresh_index_dirty())
                if ocr_engine_input is not None:
                    ocr_engine_input.on_value_change(lambda _: refresh_index_dirty())
                dirty_ready[0] = True

                with action_row:
                    with ui.row().classes("rag-dirty-actions-inner"):
                        ui.button("Отменить", icon="close", on_click=reset_index_settings).props("flat dense")
                        ui.button("Сохранить настройки", icon="save", on_click=save_index_settings).props("unelevated dense")

    # ── Статистика по этапам + график ────────────────────────────────
    with ui.column().classes("rag-card w-full p-4 gap-3"):
        with ui.row().classes("w-full items-center gap-2"):
            ui.label("Статистика по этапам").classes("text-xl font-semibold")
        rows = telemetry.get("stage_summary") or []
        if rows:
            table_rows = [
                {**dict(row), "stage_label": _STAGE_LABELS.get(str(row.get("stage") or ""), str(row.get("stage") or ""))}
                for row in rows
            ]
            ui.table(
                rows=table_rows,
                columns=[
                    {"name": "stage_label", "label": "Этап", "field": "stage_label"},
                    {"name": "status", "label": "Статус", "field": "status"},
                    {"name": "processed_files", "label": "Файлов", "field": "processed_files"},
                    {"name": "added_files", "label": "Добавлено", "field": "added_files"},
                    {"name": "updated_files", "label": "Обновлено", "field": "updated_files"},
                    {"name": "error_files", "label": "Ошибок", "field": "error_files"},
                    {"name": "points_added", "label": "Точек", "field": "points_added"},
                    {"name": "last_duration_sec", "label": "Последний, сек", "field": "last_duration_sec"},
                    {"name": "avg_duration_sec", "label": "Среднее, сек", "field": "avg_duration_sec"},
                ],
                pagination=10,
            ).classes("w-full")
        else:
            ui.label("История этапов пока пустая.").classes("rag-meta")

        # ── График по дням ──────────────────────────────────────────
        ui.separator()
        ui.label("График индексации по дням").classes("font-semibold")
        with ui.row().classes("w-full gap-3 items-center"):
            chart_metric = ui.select(
                {"files": "Файлов обработано", "added": "Файлов добавлено", "points": "Точек (чанков)"},
                value="files", label="Метрика"
            ).props("dense outlined").classes("w-56")
            chart_period = ui.select(
                {"7": "7 дней", "30": "30 дней", "90": "90 дней"},
                value="30", label="Период"
            ).props("dense outlined").classes("w-36")
            chart_area = ui.column().classes("w-full")

        def rebuild_chart() -> None:
            chart_area.clear()
            period_days = int(chart_period.value or 30)
            metric_key = str(chart_metric.value or "files")
            cutoff = (datetime.now(timezone.utc).date() - timedelta(days=period_days)).isoformat()
            daily = [r for r in snapshot["daily"] if str(r.get("day") or "") >= cutoff]
            if not daily:
                with chart_area:
                    ui.label("Нет данных за выбранный период.").classes("rag-meta")
                return
            # Группируем по дням, суммируем метрику по всем этапам
            from collections import defaultdict
            by_day: Dict[str, int] = defaultdict(int)
            for d in daily:
                by_day[str(d.get("day") or "")] += int(d.get(metric_key) or 0)
            days_sorted = sorted(by_day.keys())
            values = [by_day[d] for d in days_sorted]
            metric_label = {"files": "Файлов", "added": "Добавлено", "points": "Точек"}[metric_key]
            chart_option = {
                "tooltip": {"trigger": "axis"},
                "xAxis": {"type": "category", "data": days_sorted, "axisLabel": {"rotate": 30}},
                "yAxis": {"type": "value", "name": metric_label},
                "series": [{"name": metric_label, "type": "bar", "data": values,
                            "itemStyle": {"color": "#6366f1"}}],
                "grid": {"left": "60px", "right": "20px", "bottom": "60px"},
            }
            with chart_area:
                ui.echart(chart_option).classes("w-full h-64")

        chart_metric.on_value_change(lambda _: rebuild_chart())
        chart_period.on_value_change(lambda _: rebuild_chart())
        rebuild_chart()


_BLIND_SPOT_REASON_LABELS: Dict[str, str] = {
    "deferred_ocr": "ждут OCR",
    "empty": "пустой текст",
    "unreadable": "нечитаемые",
    "error": "ошибка индексации",
    "reindexing": "переиндексация",
    "ok": "только метаданные",
}

_HEARTBEAT_KIND_STYLE: Dict[str, tuple[str, str]] = {
    "running": ("sync", "text-indigo-500"),
    "finished": ("check_circle", "text-green-600"),
    "failed": ("error", "text-red-600"),
    "dead": ("heart_broken", "text-red-600"),
    "missing": ("radio_button_unchecked", "text-gray-400"),
}


def render_blind_spots_card(coverage: Dict[str, Any], heartbeat: Dict[str, Any]) -> None:
    """Карточка «Слепые зоны» (coverage-report) + статус heartbeat индексатора."""
    with ui.column().classes("rag-card w-full p-4 gap-3"):
        with ui.row().classes("w-full items-center gap-2"):
            ui.icon("visibility_off").classes("text-2xl text-orange-500")
            ui.label("Слепые зоны").classes("text-xl font-semibold")
            ui.space()
            icon_name, icon_cls = _HEARTBEAT_KIND_STYLE.get(str(heartbeat.get("kind") or "missing"), ("help", ""))
            hb_chip = ui.row().classes("items-center gap-1 rag-chip")
            with hb_chip:
                ui.icon(icon_name, size="16px").classes(icon_cls)
                ui.label(str(heartbeat.get("label") or "")).classes("text-xs")
                if heartbeat.get("detail"):
                    ui.label(f"· {heartbeat.get('detail')}").classes("rag-meta text-xs")
            if heartbeat.get("description"):
                hb_chip.tooltip(str(heartbeat.get("description")))
        if not coverage.get("found"):
            ui.label(
                f"index_state.db не найден или не читается: {coverage.get('error') or coverage.get('state_file')}"
            ).classes("rag-meta")
            return
        total = int(coverage.get("total") or 0)
        uncovered = int(coverage.get("uncovered") or 0)
        with ui.row().classes("w-full gap-3 flex-wrap"):
            pct = f"{uncovered / total if total else 0:.2%}".replace(".", ",")
            ui.label(f"Без покрытия: {uncovered:,} из {total:,}".replace(",", " ") + f" ({pct})").classes("font-semibold")
        by_status = dict(coverage.get("uncovered_by_status") or {})
        if by_status:
            with ui.row().classes("w-full gap-2 flex-wrap"):
                for reason, count in by_status.items():
                    label = _BLIND_SPOT_REASON_LABELS.get(str(reason), str(reason))
                    ui.label(f"{label}: {int(count):,}".replace(",", " ")).classes("rag-chip text-xs").tooltip(f"status={reason}")
        by_ext = dict(coverage.get("uncovered_by_extension") or {})
        if by_ext:
            ui.label(
                "По расширениям: " + ", ".join(f"{ext} {int(cnt):,}".replace(",", " ") for ext, cnt in list(by_ext.items())[:8])
            ).classes("rag-meta text-xs")
        folders = list(coverage.get("uncovered_top_folders") or [])
        if folders:
            ui.label("Папки с наибольшим числом непокрытых файлов:").classes("rag-meta text-xs")
            for row in folders:
                ui.label(f"{int(row.get('files') or 0):,}  {row.get('folder')}".replace(",", " ")).classes("rag-path text-xs")
