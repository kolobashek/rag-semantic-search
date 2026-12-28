"""
index_view.py — Index / scheduler screen renderer.

Depends on: .state, .helpers, .system, nicegui, rag_catalog.core.
Imported by: nice_app.py.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic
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
    _read_log_entries,
    _read_ocr_inventory,
    _schedule_display_label,
)
from .list_table import ListTable, display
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


_PHASES = {**_STAGE_LABELS, "metadata": "Метаданные", "small": "Быстрый проход", "large": "Полный проход",
           "all": "Все этапы индексации", "full": "Все этапы индексации", "content": "Содержимое"}
_METRICS = {"changes": "Добавления и обновления", "files": "Проверки файлов", "added": "Добавления",
            "updated": "Обновления", "skipped": "Пропуски", "errors": "Ошибки", "points": "Фрагменты текста"}


def _number(value):
    return f"{int(value or 0):,}".replace(",", " ")


def _phase_name(key, row):
    if key == "large" and "stage=nightly_quick" in str(row.get("run_note") or ""):
        return "Ночная дозагрузка"
    return _PHASES.get(key, key)


def _uncovered_ocr_summary(inventory, stats):
    if "uncovered_pending" not in inventory:
        return ""
    remaining = sum((stats.get("uncovered_by_status") or {}).values())
    if not remaining:
        return ""
    buckets = [
        ("без результата OCR", inventory["uncovered_pending"]),
        ("пустой результат", inventory["uncovered_empty"]),
        ("ошибка", inventory["uncovered_error"]),
        ("текст распознан, но отсутствует в индексе", inventory["uncovered_recognized"]),
    ]
    other = remaining - sum(value for _, value in buckets)
    if other < 0:
        return "Данные индекса изменились. Обновите сводку."
    buckets.append(("вне выборки OCR", other))
    return f"Из {_number(remaining)} без покрытия — " + " · ".join(
        f"{label} {_number(value)}" for label, value in buckets if value)


def _calendar(rows, period, metric, *, today=None, stage=""):
    """One local calendar day per tick. Missing history differs from a recorded zero."""
    last = today or datetime.now().date()
    days = {(last - timedelta(days=i)).isoformat(): None for i in reversed(range(period))}
    for row in rows:
        day = row.get("day")
        if day not in days or (stage and row.get("stage") != stage):
            continue
        value = (int(row.get("added") or 0) + int(row.get("updated") or 0)
                 if metric == "changes" else int(row.get(metric) or 0))
        days[day] = (days[day] or 0) + value
    return days


def _render_history(snapshot):
    with ui.column().classes("rag-card w-full p-4 gap-3"):
        ui.label("Результаты последних запусков").classes("text-xl font-semibold")
        ui.label("Для каждого этапа показан последний законченный запуск. Неизменившиеся файлы обычно "
                 "пропускаются. Один файл может попасть в несколько этапов.").classes("rag-meta")
        stages = ListTable(rows=[], columns=[dict(name=key, field=key, label=label,
                           align="left" if key in ("stage", "date", "status") else "right") for key, label in (
            ("stage", "Этап"), ("date", "Начало"), ("status", "Результат"), ("processed_files", "Проверено"),
            ("skipped_files", "Пропущено"), ("added_files", "Добавлено"), ("updated_files", "Обновлено"),
            ("error_files", "Ошибок"), ("points_added", "Фрагментов"), ("last_duration_sec", "Секунд"))],
            pagination=10).props('wrap-cells no-data-label="История этапов пока пустая"')
        ui.separator()
        ui.label("Индексация по дням").classes("text-lg font-semibold")
        with ui.row().classes("w-full gap-3 items-center"):
            metric = ui.select(_METRICS, value="changes", label="Показатель").props("dense outlined").classes("w-64 max-w-full")
            period = ui.select({"7": "7 дней", "30": "30 дней", "90": "90 дней"},
                               value="30", label="Период").props("dense outlined").classes("w-36")
            phase = ui.select({"": "Все этапы", "metadata": "Метаданные", "small": "Быстрый проход", "large": "Полный проход и дозагрузка"},
                              value="", label="Этап").props("dense outlined").classes("w-52")
        chart_area = ui.column().classes("w-full gap-1 rag-index-chart")

        def rebuild_chart():
            chart_area.clear()
            days = _calendar(snapshot["daily"], int(period.value), metric.value, stage=phase.value)
            dates = [display(d) for d in days]
            recorded = [v for v in days.values() if v is not None]
            label = _METRICS[metric.value]
            with chart_area:
                ui.label(f"{dates[0]} — {dates[-1]}  ·  Дней с записями: {len(recorded)} из {len(dates)}"
                         f"  ·  {label}: {_number(sum(recorded))}").classes("font-medium").props("role=status")
                ui.label("По дате начала этапа, время сервера. Пробел означает отсутствие записей о закончившихся "
                         "этапах. Повторные обработки считаются отдельно.").classes("rag-meta")
                if not recorded:
                    ui.label("Нет записей за выбранный период.").classes("rag-meta")
                    return
                ui.echart({
                    "tooltip": {"trigger": "axis", "renderMode": "richText"},
                    "xAxis": {"type": "category", "data": dates,
                              "axisLabel": {"interval": max(0, len(dates) // 9 - 1), "rotate": 25,
                                            "showMinLabel": True, "showMaxLabel": True, "hideOverlap": True}},
                    "yAxis": {"type": "value", "minInterval": 1},
                    "series": [{"name": label, "type": "bar", "data": list(days.values()),
                                "itemStyle": {"color": "#368ccc"}, "barMaxWidth": 48}],
                    "grid": {"left": 42, "top": 18, "right": 28, "bottom": 12, "containLabel": True},
                }).classes("w-full h-64")

        for control in (metric, period, phase):
            control.on_value_change(rebuild_chart)

        def refresh(telemetry, daily):
            snapshot["daily"] = daily
            rows = []
            for item in telemetry.get("stage_summary") or []:
                key = item.get("stage", "")
                status = item.get("status", "")
                result = {"completed": "Завершён", "cancelled": "Остановлен", "failed": "Сбой"}.get(status, status)
                if status == "completed" and item.get("error_files"):
                    result = "Есть ошибки"
                rows.append(dict(item, stage=_phase_name(key, item), status=result, date=_ocr_local_time(item.get("ts_started"))))
            stages.update_rows(rows, keep_page=True)
            rebuild_chart()

        refresh(snapshot["telemetry"], snapshot["daily"])
        return refresh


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
        ui.label("Индексация").classes("rag-page-title")
        ui.label("Загружаю статистику индекса…").props('role=status').classes("rag-meta")
        for _ in range(3):
            ui.skeleton(type="rect").classes("w-full h-12")
    ui.timer(0.05, load, once=True)


def _render_schedules(snapshot, chip, update_note):
    db = snapshot["db"]
    with ui.row().classes("w-full items-center gap-2"):
        ui.label("Автоматические запуски").classes("text-xl font-semibold mr-auto")
        ui.button("Добавить расписание", icon="add", on_click=lambda: editor()).props("unelevated no-caps")
    ui.label("Время сервера. Планировщик проверяет включённые расписания каждую минуту. "
             "Ночной проход использует собственные ограничения и пропускает OCR.").classes("rag-meta")
    table = ListTable(rows=[], row_key="id", selection="single", columns=[
        dict(name=key, field=key, label=label, align="left") for key, label in (
            ("mode", "Состояние"), ("name", "Название"), ("task", "Что запустить"),
            ("when", "Когда"), ("last", "Последняя отметка"))]).props(
                'wrap-cells no-data-label="Расписаний нет. Добавьте первое расписание или измените фильтры."')
    records = {}

    def redraw(rows, *, initial=False):
        if not initial:
            update_note(rows)
        records.clear()
        records.update({r["id"]: r for r in rows})
        count = sum(bool(int(row.get("enabled") or 0)) for row in rows)
        chip.set_text(f"Активных расписаний: {count}" if count else "Автозапуск по расписанию выключен")
        data = []
        for r in rows:
            cadence = r.get("cadence", "daily")
            days = " ".join(_DAY_RU.get(d, d) for d in (r.get("days") or []))
            when = "Каждый час"
            if cadence != "hourly":
                week = days or ("Ежедневно" if cadence == "daily" else "Дни не выбраны")
                when = f"{week} в {r.get('time') or '03:00'}"
            data.append(dict(id=r["id"], name=_schedule_display_label(r),
                             task=_PHASES.get(r.get("stage"), r.get("stage")),
                             mode="Включено" if int(r.get("enabled") or 0) else "Выключено",
                             when=when, last=_ocr_local_time(r.get("last_run_at")) or "Нет запусков"))
        table.update_rows(data, keep_page=True)

    def remove():
        if not table.selected:
            return
        selected = table.selected[0]
        with ui.dialog() as confirm, ui.card().classes("p-4 gap-3"):
            ui.label(f"Удалить расписание «{selected['name']}»?").classes("text-lg font-semibold")
            ui.label("Уже запущенные задачи продолжат работу.").classes("rag-meta")

            def delete():
                db.delete_index_schedule(id=selected["id"])
                confirm.close()
                redraw(db.list_index_schedules())
                ui.notify("Расписание удалено.")

            with ui.row().classes("w-full justify-end"):
                ui.button("Отмена", on_click=confirm.close).props("flat no-caps")
                ui.button("Удалить", on_click=delete, color="negative").props("no-caps")
        confirm.on("hide", confirm.delete)
        confirm.open()

    def editor(existing=None):
        data = existing or {}
        with ui.dialog() as dlg, ui.card().classes("w-full max-w-lg p-4 gap-3"):
            ui.label("Изменить расписание" if existing else "Новое расписание").classes("text-lg font-semibold")
            name = ui.input("Название", value=data.get("label") or "").props("dense outlined").classes("w-full")
            stages = {k: v for k, v in _PHASES.items() if k != "full" and (k != "content" or data.get("stage") == k)}
            stage = ui.select(stages, value=data.get("stage") or "all", label="Что запустить").props(
                "dense outlined").classes("w-full")
            note = ui.label().classes("rag-meta")
            with ui.row().classes("w-full gap-3"):
                cadence = ui.select(_CADENCE_LABELS, value=data.get("cadence") or "daily",
                                    label="Как часто").props("dense outlined").classes("flex-1")
                time = ui.input("Время сервера", value=data.get("time") or "03:00").props(
                    "dense outlined type=time").classes("w-36")
            with ui.column().classes("w-full gap-1") as week:
                ui.label("Дни недели").classes("font-medium")
                days = data.get("days") or ([] if data.get("cadence") == "weekly" else _DAY_LABELS)
                with ui.row().classes("gap-1 w-full"):
                    checks = {d: ui.checkbox(_DAY_RU[d], value=d in days).props("dense") for d in _DAY_LABELS}
            enabled = ui.checkbox("Включить автоматический запуск", value=bool(int(data.get("enabled", 1))))

            def explain():
                hourly = cadence.value == "hourly"
                time.set_visibility(not hourly)
                week.set_visibility(not hourly)
                note.set_text({
                    "nightly_quick": "Быстрый проход и дозагрузка без OCR. Выберите время ночного запуска.",
                    "ocr": "Отдельное распознавание сканов с порогом текста из параметров.",
                    "metadata": "Проверка состава и свойств файлов без извлечения текста.",
                    "small": "Начальные фрагменты файлов с учётом лимита из параметров.",
                    "large": "Дозагрузка фрагментов без ограничения их количества.",
                }.get(stage.value, "Метаданные, быстрый и полный проходы. Для отдельного OCR создайте второе расписание."))

            def save():
                selected = [d for d, check in checks.items() if check.value]
                if cadence.value == "hourly" and stage.value == "nightly_quick":
                    ui.notify("Для ночного прохода выберите день и время.", type="warning")
                    return
                if cadence.value != "hourly":
                    if not selected:
                        ui.notify("Выберите хотя бы один день недели.", type="warning")
                        return
                    try:
                        datetime.strptime(time.value or "", "%H:%M")
                    except ValueError:
                        ui.notify("Укажите время запуска в формате ЧЧ:ММ.", type="warning")
                        return
                db.save_index_schedule(id=data.get("id"), label=name.value or "", enabled=enabled.value,
                                       cadence=cadence.value, time=time.value,
                                       days=[] if cadence.value == "hourly" else selected, stage=stage.value)
                dlg.close()
                redraw(db.list_index_schedules())
                ui.notify("Расписание сохранено.", type="positive")

            cadence.on_value_change(explain)
            stage.on_value_change(explain)
            explain()
            with ui.row().classes("w-full gap-2 justify-end"):
                ui.button("Отмена", on_click=dlg.close).props("flat no-caps")
                ui.button("Сохранить", icon="save", on_click=save).props("unelevated no-caps")
        dlg.on("hide", dlg.delete)
        dlg.open()

    def edit():
        if table.selected:
            editor(records[table.selected[0]["id"]])

    table.on_edit(edit)
    with table.selection_bar():
        ui.button("Изменить расписание", icon="edit", on_click=edit).props("no-caps")
        ui.button("Удалить", icon="delete", on_click=remove, color="negative").props("outline no-caps")
    redraw(snapshot["schedules"], initial=True)
    return redraw


def _render_parameters(state, snapshot):
    settings_db, settings = snapshot["db"], snapshot["settings"]
    initial = {
        "workers": int(settings.get("workers", state.cfg.get("index_read_workers", 0)) or 0),
        "max_chunks": int(settings.get("max_chunks", state.cfg.get("index_max_chunks", 5)) or 0),
        "recreate": bool(settings.get("recreate")),
        "skip_inline_ocr": bool(settings.get("skip_inline_ocr")),
        "ocr_enabled": bool(settings.get("ocr_enabled")),
        "ocr_min_text_len": int(settings.get("ocr_min_text_len") or 50),
        "ocr_engine": str(settings.get("ocr_engine") or state.cfg.get("ocr_engine") or "tesseract"),
    }
    ui.label("Параметры запуска").classes("text-xl font-semibold")
    ui.label("Сохранённые значения применяются к следующим запускам вручную и по расписанию. "
             "Ночной проход сам подбирает нагрузку и работает без OCR.").classes("rag-meta")
    with ui.element("div").classes("rag-index-coverage w-full"):
        with ui.column().classes("gap-3 min-w-0"):
            ui.label("Чтение файлов").classes("font-semibold")
            workers = ui.number("Потоки чтения", value=initial["workers"], min=0, max=32, step=1).props(
                "dense outlined").classes("w-full")
            ui.label("От 1 до 32. При нуле количество выбирается автоматически.").classes("rag-meta")
            chunks = ui.number("Фрагментов на файл при быстром проходе", value=initial["max_chunks"],
                               min=0, max=100000, step=1).props("dense outlined").classes("w-full")
            ui.label("Ноль снимает ограничение. Полный проход догружает оставшийся текст.").classes("rag-meta")
        with ui.column().classes("gap-3 min-w-0"):
            ui.label("Распознавание сканов").classes("font-semibold")
            mode = ui.select({False: "Отдельным запуском OCR", True: "Во время индексации"},
                             value=initial["ocr_enabled"], label="Когда распознавать").props(
                                 "dense outlined").classes("w-full")
            ui.label("Для отдельного запуска используйте «Запустить OCR» или задайте расписание.").classes("rag-meta")
            threshold = ui.number("Порог текста в PDF для отдельного OCR", value=initial["ocr_min_text_len"],
                                  min=1, max=100000, step=1).props("dense outlined").classes("w-full")
            ui.label("Если символов меньше этого значения, PDF считается сканом.").classes("rag-meta")
            engine = None
            if snapshot["gpu"]:
                engine = ui.select({"tesseract": "Tesseract (CPU)", "rapidocr": "RapidOCR (DirectML)"},
                                   label="Движок OCR", value=initial["ocr_engine"]).props("dense outlined").classes("w-full")
            else:
                ui.label("Движок OCR · " + initial["ocr_engine"]).classes("rag-meta")
    with ui.expansion("Пересоздание коллекции", icon="warning_amber", value=initial["recreate"]).classes("w-full"):
        recreate = ui.checkbox("Пересоздавать коллекцию при каждом запуске всех этапов", value=initial["recreate"])
        ui.label("Существующая коллекция будет заменена. Это касается и ручных запусков, и расписаний всех этапов. "
                 "Для обычного обновления оставьте выключенным.").classes("text-negative")
    fields = {"workers": workers, "max_chunks": chunks, "ocr_enabled": mode,
              "ocr_min_text_len": threshold, "recreate": recreate}
    if engine is not None:
        fields["ocr_engine"] = engine

    def change():
        dirty = any(control.value != initial[k] for k, control in fields.items())
        actions.set_visibility(dirty)

    def reset():
        for key, control in fields.items():
            control.set_value(initial[key])
        change()

    def save():
        values = {k: c.value for k, c in fields.items()}
        for key, low, high in (("workers", 0, 32), ("max_chunks", 0, 100000), ("ocr_min_text_len", 1, 100000)):
            value = values[key]
            if value is None or not low <= value <= high or int(value) != value:
                ui.notify(f"{fields[key].label} · укажите целое число от {low} до {high}.", type="warning")
                return
            values[key] = int(value)
        if values["ocr_enabled"] != initial["ocr_enabled"]:
            values["skip_inline_ocr"] = not values["ocr_enabled"]
        saved = settings_db.save_index_settings({**initial, **values})
        initial.update(values)
        change()
        _log_app_event(state, "index", "save_settings", details=saved)
        ui.notify("Параметры сохранены.", type="positive")

    with ui.row().classes("rag-page-tools justify-end") as actions:
        ui.label("Есть несохранённые изменения").classes("mr-auto")
        ui.button("Отменить", icon="close", on_click=reset).props("flat no-caps")
        ui.button("Сохранить параметры", icon="save", on_click=save).props("unelevated no-caps")
    actions.set_visibility(False)
    for control in fields.values():
        control.on_value_change(change)
    return initial


def _render_dashboard(state: PageState, snapshot: Dict[str, Any], render_fn: Callable, current: Callable[[], bool]) -> None:
    stats = snapshot["stats"]
    telemetry = snapshot["telemetry"]
    settings_db = snapshot["db"]

    with ui.row().classes("rag-page-heading"):
        ui.label("Индексация").classes("rag-page-title")
        active_stage_names = [
            _PHASES.get(str(row.get("stage") or ""), str(row.get("stage") or ""))
            for row in (telemetry.get("active_stages") or [])
        ]
        if telemetry.get("active_ocr"):
            active_stage_names.append("OCR")
        external_chip, external_summary = telemetry.get("external", ("", ""))
        active_label = "Запущено: " + ", ".join(active_stage_names) if active_stage_names else external_chip or "Нет активных задач"
        header_active_chip = ui.label(active_label).classes("rag-chip")
        schedule_chip = ui.label().classes("rag-chip")
        with ui.row().classes("rag-page-actions"):
            ui.button("Обновить", icon="refresh", on_click=lambda: _refresh_progress()).props("flat no-caps")
    with ui.tabs(value="Состояние").classes("w-full rag-index-tabs").props("align=left dense no-caps inline-label") as tabs:
        overview = ui.tab("Состояние", icon="analytics")
        schedule = ui.tab("Расписание", icon="event_repeat")
        parameters = ui.tab("Параметры", icon="tune")
        history = ui.tab("История и график", icon="bar_chart")

    def only(tab):
        return lambda active: active == tab.props["name"]

    night_note = ui.label(snapshot.get("nightly") or "").props("role=status").classes("text-sm")

    def show_note():
        night_note.set_visibility(bool(night_note.text) and tabs.value in (overview.props["name"], schedule.props["name"]))

    tabs.on_value_change(show_note)
    show_note()
    revision = 0

    def update_note(rows):
        nonlocal revision
        revision += 1
        request = revision

        async def refresh_note():
            try:
                note = await run.io_bound(_nightly_summary, settings_db, rows)
            except Exception:
                _log.warning("Nightly schedule summary unavailable", exc_info=True)
                note = "Состояние ночного прохода недоступно."
            if request == revision and current():
                night_note.set_text(note)
                show_note()

        ui.timer(0, refresh_note, once=True)

    external_note = ui.label(external_summary).props("role=status").classes("text-sm")
    external_note.set_visibility(bool(external_summary))

    # ── Метрики ──────────────────────────────────────────────────────
    format_tooltip = "\n".join(
        f"{ext}: {count:,} · {_format_bytes((stats.get('by_ext_size') or {}).get(ext, 0))}".replace(",", " ")
        for ext, count in list((stats.get("by_ext") or {}).items())[:30]
    )

    def render_metric(label: str, value: str, icon: str = "analytics", tooltip_text: str = ""):
        card = ui.column().classes("rag-card p-4 gap-1 min-w-52 flex-1")
        if tooltip_text:
            card.tooltip(tooltip_text)
        with card:
            with ui.row().classes("items-center gap-2"):
                ui.icon(icon).classes("text-xl")
                ui.label(label).classes("rag-meta")
            return ui.label(value).classes("text-xl font-semibold")

    with ui.row().classes("w-full gap-3").bind_visibility_from(tabs, "value", backward=only(overview)):
        total_value = render_metric("Записей в индексе", f"{stats['total']:,}".replace(",", " "), "description", format_tooltip)
        size_value = render_metric("Размер файлов", _format_bytes(stats.get("total_size_bytes")), "storage")
        modified_value = render_metric("База изменена", str(stats.get("last_modified") or "нет данных"), "schedule")
        overall = telemetry.get("overall") or {}
        average_value = render_metric("Средняя длительность", _format_duration_seconds(overall.get("avg_duration_sec")), "timer")

    # ── Pipeline: запуск, прогресс и OCR ─────────────────────────────
    def _set_phase_running(key: str, running: bool) -> None:
        refs = _phase_refs.get(key)
        if refs is None:
            return
        if key == "ocr":
            refs["element"].set_visibility(running)
            start_ocr.set_visibility(not running)
        refs["play_e"].set_visibility(not running)
        refs["stop_e"].set_visibility(running)
        if running:
            refs["chip_e"].set_text("Запущено")
            refs["icon_e"]._props["name"] = "sync"
            refs["icon_e"].update()

    def make_run_handler(stage_key: str) -> Any:
        async def handler() -> None:
            s = saved_parameters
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
            ui.notify(f"Индексация «{_PHASES.get(stage_key, stage_key)}» запущена (PID {pid}).", type="positive")
            await _refresh_progress()
            ui.timer(1.0, _refresh_progress, once=True)

        return handler

    async def run_ocr_now() -> None:
        s = saved_parameters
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

    with ui.column().classes("rag-card rag-index-overview w-full p-4 gap-3").bind_visibility_from(
            tabs, "value", backward=only(overview)):
        with ui.row().classes("w-full items-center gap-2"):
            ui.label("Покрытие содержимым").classes("text-xl font-semibold")
            ui.space()
            blind_button = ui.button("Папки и типы файлов", icon="folder_open",
                                     on_click=lambda: load_blind_spots()).props("flat dense no-caps")
        with ui.element("div").classes("rag-index-coverage w-full"):
            with ui.column().classes("gap-2 min-w-0"):
                with ui.row().classes("w-full items-center gap-2"):
                    ui.label("Текст в индексе").classes("font-semibold")
                    archive_count = ui.label().classes("rag-meta")
                    archive_pct = ui.label().classes("font-semibold ml-auto")
                archive_progress = ui.linear_progress(value=0, show_value=False).props("color=primary rounded").classes("w-full")
                archive_detail = ui.label().classes("text-sm")
                missing_label = ui.label().classes("font-semibold")
                missing_reasons = ui.label().classes("text-sm")
            with ui.column().classes("gap-2 min-w-0").props("role=status"):
                with ui.row().classes("w-full items-center gap-2"):
                    ui.label("Распознавание текста · OCR").classes("font-semibold")
                    ocr_count = ui.label("Сопоставляю результаты с файлами…").classes("rag-meta")
                ocr_progress = ui.linear_progress(value=0, show_value=False).props("color=primary rounded").classes("w-full")
                ocr_progress.set_visibility(False)
                inventory_balance = ui.label().classes("text-sm")
                intersection = ui.label().classes("text-sm")
                inventory_note = ui.label().classes("rag-meta")
        with ui.expansion("Подробная статистика OCR", icon="analytics").classes("w-full rag-ocr-details"):
            inventory_area = ui.column().classes("w-full gap-1")
            last_run_label = ui.label().classes("rag-meta")
            ui.label("OCR учитывает текущие версии файлов, включая распознавание при индексации. Одна и та же запись может входить в оба показателя.").classes("rag-meta")
        blind_area = ui.column().classes("w-full")
        blind_area.set_visibility(False)
        ui.separator()
        with ui.row().classes("w-full items-center gap-2"):
            ui.label("Запуски по этапам").classes("text-xl font-semibold mr-auto")
            ui.button("Запустить все этапы", icon="play_arrow", on_click=make_run_handler("full")).props(
                "outline no-caps").tooltip("Метаданные, быстрый и полный проходы. Отдельный запуск OCR сюда не входит.")
            start_ocr = ui.button("Запустить OCR", icon="document_scanner", on_click=run_ocr_now).props("outline no-caps")
        ui.label("100% относится к списку конкретного задания, включая пропущенные файлы. "
                 "Для просмотра журнала нажмите на статус.").classes("rag-meta")
        progress_area = ui.column().classes("w-full gap-2")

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
                count_label = f"{processed:,} / {total_f:,}".replace(",", " ") if total_f else ""
                pct_label = f"{pct:.0%} задания" if total_f else ""
                stats_text = (
                    f"добавлено {int(row.get('added_files') or 0):,} · обновлено {int(row.get('updated_files') or 0):,} · "
                    f"пропущено {int(row.get('skipped_files') or 0):,} · ошибок {int(row.get('error_files') or 0):,} · "
                    f"точек {int(row.get('points_added') or 0):,}"
                )
                if _phase_name("large", row) == "Ночная дозагрузка" and row.get("stage") == "large":
                    stats_text = "Только ночная порция · " + stats_text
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
            shared_row["stage"] = _phase_name(row.get("stage") or label, row)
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
                "show_progress": total_f > 0 and (not is_ocr or is_running),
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
            with ui.element("div").classes(f"rag-pipeline-row rag-pipeline-row-card {d['status_cls']}") as phase_row:
                with ui.row().classes("items-center gap-2 min-w-0"):
                    icon_e = ui.icon(d["status_icon_name"]).classes(f"rag-phase-status {d['status_cls']}")
                    with ui.column().classes("gap-0 min-w-0"):
                        phase_name = ui.label(_phase_name(key, row)).classes("font-semibold")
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
                    prog_e = ui.linear_progress(value=d["pct"], show_value=False).props("color=primary" if d["is_running"] else "").classes("w-full rag-progressbar")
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
                    if key == "large":
                        play_tip = "Запустить полный проход. Лимит ночной дозагрузки здесь не применяется."
                    if is_ocr:
                        play_e = ui.button(icon=play_icon, on_click=run_ocr_now).props("flat dense round").tooltip(play_tip)
                    else:
                        play_e = ui.button(icon=play_icon, on_click=make_run_handler(key)).props("flat dense round").tooltip(play_tip)
                    stop_e = ui.button(icon="stop", on_click=lambda l=label, o=is_ocr: stop_phase(l, is_ocr=o)).props("flat dense round color=negative").tooltip("Остановить")
                    play_e.props["aria-label"] = f"Запустить этап «{label}»"
                    stop_e.props["aria-label"] = f"Остановить этап «{label}»"
                    play_e.set_visibility(not d["is_running"])
                    stop_e.set_visibility(d["is_running"])
            _phase_refs[key] = {
                "element": phase_row,
                "title": phase_name,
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
            refs["title"].set_text(_phase_name(key, row))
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
            result["ocr"] = dict(fresh.get("active_ocr") or {})
            return result

        def apply_progress(fresh, stats) -> bool:
            active_names = [
                _PHASES.get(str(row.get("stage") or ""), str(row.get("stage") or ""))
                for row in (fresh.get("active_stages") or [])
            ]
            if not active_names:
                # Fallback: check latest_stages for any stage still marked running
                # (happens when index_runs row lags behind index_stage_progress)
                active_names = [
                    _PHASES.get(str(row.get("stage") or ""), str(row.get("stage") or ""))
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
            header_active_chip.set_text(chip_text)
            count, coverage_pct, detail = _coverage_display(stats)
            total_value.set_text(_number(stats.get("total")))
            size_value.set_text(_format_bytes(stats.get("total_size_bytes")))
            modified_value.set_text(str(stats.get("last_modified") or "нет данных"))
            average_value.set_text(_format_duration_seconds((fresh.get("overall") or {}).get("avg_duration_sec")))
            archive_count.set_text(count if stats.get("total") else "Нет записей")
            archive_detail.set_text(detail.split(" · без покрытия")[0] if stats.get("total") else "")
            archive_pct.set_text(f"{coverage_pct:.2%}".replace(".", ",") if stats.get("total") else "—")
            archive_progress.set_value(coverage_pct)
            pending = stats.get("uncovered_by_status") or {}
            missing = sum(pending.values())
            missing_label.set_text(f"Без текста в индексе · {_number(missing)}" if missing else "")
            zero = sum((stats.get("zero_bytes_by_status") or {}).values())
            missing_reasons.set_text(" · ".join(
                f"{_BLIND_SPOT_REASON_LABELS.get(k, k)} {_number(v)}"
                for k, v in sorted(pending.items(), key=lambda p: -p[1])) +
                (f". Из них {_number(zero)} размером 0 байт." if zero else ""))
            if stats.get("error"):
                archive_count.set_text("Не удалось прочитать состояние индекса")
            elif stats.get("found") is False:
                archive_count.set_text("База индекса пока недоступна")
            recent = fresh.get("last_ocr") or {}
            last_run_label.set_text(
                f"Последний отдельный запуск OCR · {_ocr_local_time(recent.get('ts_started'))} · "
                f"обработано {_number(recent.get('processed_pdfs'))} из {_number(recent.get('found_scanned'))} файлов"
                if recent else "Отдельных запусков OCR пока нет.")
            stage_rows = _get_stage_rows(fresh)
            if not _progress_rendered[0]:
                try:
                    progress_area.clear()
                    with progress_area:
                        with ui.element("div").classes("rag-pipeline-row rag-pipeline-row-card rag-pipeline-head"):
                            ui.label("Этап").classes("rag-meta font-semibold")
                            ui.label("Прогресс задания").classes("rag-meta font-semibold")
                            ui.label("Результат запуска").classes("rag-meta font-semibold")
                            ui.label("Действия").classes("rag-meta font-semibold text-right")
                        for stage_key in ["metadata", "small", "large"]:
                            render_phase_row(key=stage_key, label=_PHASES.get(stage_key, stage_key), row=stage_rows[stage_key])
                        render_phase_row(key="ocr", label="OCR", row=stage_rows["ocr"], is_ocr=True)
                    _progress_rendered[0] = True
                except Exception as exc:
                    _log.exception("_refresh_progress: render failed")
                    ui.notify(f"Ошибка отрисовки pipeline: {exc}", type="negative")
            else:
                for stage_key in ["metadata", "small", "large"]:
                    update_phase_row(key=stage_key, label=_PHASES.get(stage_key, stage_key), row=stage_rows[stage_key])
                update_phase_row(key="ocr", label="OCR", row=stage_rows["ocr"], is_ocr=True)
            if "ocr" in _phase_refs:
                running_ocr = bool(fresh.get("active_ocr"))
                _phase_refs["ocr"]["element"].set_visibility(running_ocr)
                start_ocr.set_visibility(not running_ocr)
            return bool(active_names or fresh.get("active_runs"))

        active = apply_progress(telemetry, stats)
        last_poll = last_stats = last_inventory = monotonic()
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
                    if not automatic or just_finished:
                        if settings_db is not None:
                            daily = await run.io_bound(settings_db.get_daily_index_stats, days=90)
                            schedules = await run.io_bound(settings_db.list_index_schedules)
                            if current():
                                refresh_history(fresh, daily)
                                if automatic:
                                    update_note(schedules)
                                else:
                                    refresh_schedules(schedules)
                        if current():
                            ui.timer(0.05, lambda: load_ocr_details(force=True), once=True)
                    elif active and monotonic() - last_inventory >= 60:
                        ui.timer(0.05, load_ocr_details, once=True)
            except Exception:
                _log.exception("Index progress refresh failed")
                if current():
                    ui.notify("Не удалось обновить статистику индекса.", type="negative")
            finally:
                last_poll = monotonic()
                refreshing = False

        async def poll_progress() -> None:
            await _refresh_progress(automatic=True)

        inventory_busy = False
        inventory_pending = False

        async def load_ocr_details(*, force=False):
            nonlocal inventory_busy, inventory_pending, last_inventory
            if not current():
                return
            if inventory_busy:
                inventory_pending |= force
                return
            inventory_busy = True
            last_inventory = monotonic()
            try:
                inventory_note.set_text("Сопоставляю результаты с файлами…")
                inventory = await run.io_bound(_read_ocr_inventory, state.cfg, force=force)
                if not current():
                    return
                title, ratio, details = _ocr_inventory_summary(inventory)
                ocr_count.set_text(title)
                ocr_progress.set_visibility(bool(details))
                ocr_progress.set_value(ratio)
                inventory_area.clear()
                inventory_balance.set_text("")
                intersection.set_text("")
                inventory_note.set_text("")
                if not details:
                    return
                pending = _number(inventory.get("pending_candidates"))
                empty = _number(inventory.get("empty_files"))
                errors = _number(inventory.get("error_files"))
                inventory_balance.set_text(f"Без результата {pending} · без текста {empty} · с ошибкой {errors}")
                intersection.set_text(_uncovered_ocr_summary(inventory, stats))
                latest = _ocr_local_time(inventory.get("latest_recognized_at"))
                with inventory_area:
                    if latest:
                        ui.label(f"Последний результат OCR с текстом — {latest}").classes("text-sm")
                    ui.label(details).classes("rag-meta")
                stamp = _ocr_local_time(inventory.get("snapshot_at"))
                inventory_note.set_text(f"Снимок на {stamp}" if stamp else "")
            except Exception:
                _log.exception("OCR inventory loading failed")
                if current():
                    if not ocr_progress.visible:
                        ocr_count.set_text("Нет данных")
                    inventory_note.set_text("Не удалось обновить статистику OCR. Нажмите «Обновить».")
            finally:
                inventory_busy = False
                if inventory_pending and current():
                    inventory_pending = False
                    ui.timer(0.1, lambda: load_ocr_details(force=True), once=True)

        ui.timer(0.15, load_ocr_details, once=True)
        _stop_managed_timer(state.index_progress_timer)
        state.index_progress_timer = ui.timer(5.0, poll_progress, immediate=False)

    # ── Слепые зоны + heartbeat ──────────────────────────────────────
    async def load_blind_spots() -> None:
        if blind_area.visible:
            blind_area.set_visibility(False)
            return
        blind_button.disable()
        try:
            coverage = await run.io_bound(_read_coverage_summary, state.cfg, top_folders=5)
            heartbeat = await run.io_bound(_read_heartbeat_status, state.cfg)
            if current():
                blind_area.clear()
                blind_area.set_visibility(True)
                with blind_area:
                    render_blind_spots_card(coverage, heartbeat)
        except Exception:
            _log.exception("Cannot load coverage details")
            if current() and not blind_button.is_deleted:
                ui.notify("Не удалось получить статистику покрытия.", type="negative")

        finally:
            if current() and not blind_button.is_deleted:
                blind_button.enable()

    with ui.column().classes("rag-card w-full p-4 gap-3").bind_visibility_from(tabs, "value", backward=only(schedule)):
        refresh_schedules = _render_schedules(snapshot, schedule_chip, update_note)
    with ui.column().classes("rag-card w-full p-4 gap-3").bind_visibility_from(tabs, "value", backward=only(parameters)):
        saved_parameters = _render_parameters(state, snapshot)
    with ui.column().classes("w-full min-w-0").bind_visibility_from(tabs, "value", backward=only(history)):
        refresh_history = _render_history(snapshot)


_BLIND_SPOT_REASON_LABELS: Dict[str, str] = {
    "deferred_ocr": "ждут OCR",
    "empty": "текст не извлечён",
    "unreadable": "нечитаемые",
    "error": "ошибка индексации",
    "reindexing": "переиндексация",
    "ok": "только метаданные",
}

_HEARTBEAT_KIND_STYLE: Dict[str, tuple[str, str]] = {
    "running": ("sync", "text-primary"),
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
