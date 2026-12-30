"""Authenticated work shift journal using the existing application shell."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from datetime import date, timedelta
from pathlib import Path

from nicegui import run, ui

from rag_catalog.core.driver_groups import NO_GROUP
from rag_catalog.core.roles import can_manage_shifts, can_use_payroll
from rag_catalog.core.shift_attachments import MAX_FILE_BYTES, ShiftAttachments, safe_filename
from rag_catalog.core.shift_operations import CATEGORIES, CROSS_ROLE_NOTICE, empty_note, printable_shift
from rag_catalog.core.shift_trash import RETENTION_DAYS
from rag_catalog.core.shift_workplaces import label as workplace_label
from rag_catalog.core.work_shifts import MAX_SHIFT_BATCH, STATUS_LABELS, _minutes, copy_number_issue

from .list_table import ListTable
from .shift_batch_dialog import show_batch_edit
from .shift_column_filters import (
    active_filters,
    clear_column,
    column_menu,
    journal_choices,
    journal_filter_dialog,
    restored_filters,
)
from .shift_comments import comment_button, show_comments
from .shift_crew_view import show_crew_rental, show_rental_mismatch
from .shift_filter_counts import FilterCounts
from .shift_grid_view import GRID_CSS, grid_recovery, show_shift_grid
from .shift_mobile import install_mobile_journal
from .shift_payroll_view import open_payroll
from .shift_trash_view import show_shift_trash
from .state import PageState, _get_auth_db, _log_app_event, _username
from .work_shifts_admin import (
    directory_card,
    edit_employment,
    event_signature,
    load_shift_journal,
    open_directory_editor,
    shift_signatures,
    show_assignment_review,
    show_month_sheet,
    show_shift_administration,
    show_shift_history,
)
from .work_shifts_documents import show_shift_waybill, show_waybill_library, show_waybill_registers
from .work_shifts_pay import shift_work_editor

logger = logging.getLogger(__name__)

_EXPORT_FORMATS = {
    "xlsx": ("XLSX", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    "xls": ("XLS", "application/vnd.ms-excel"),
    "csv": ("CSV", "text/csv"),
    "docx": ("Word (DOCX)", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    "txt": ("Текст (TXT)", "text/plain"),
    "pdf": ("PDF", "application/pdf"),
}

_PAGE_SIZES = (10, 25, 50, 100, MAX_SHIFT_BATCH)

_JOURNAL_PERIODS = (
    ("day", "Сегодня", "Вчера"),
    ("week", "Эта неделя", "Прошлая неделя"),
    ("month", "Этот месяц", "Прошлый месяц"),
    ("quarter", "Этот квартал", "Прошлый квартал"),
    ("year", "Этот год", "Прошлый год"),
)


def _journal_period(today: date, unit: str, *, previous: bool = False) -> tuple[date, date]:
    """Inclusive calendar dates for the journal, with Monday as the start of the week."""
    if unit == "day":
        day = today - timedelta(days=int(previous))
        return day, day
    if unit == "week":
        start = today - timedelta(days=today.weekday(), weeks=int(previous))
        return start, start + timedelta(days=6)
    span = {"month": 1, "quarter": 3, "year": 12}[unit]
    month = today.year * 12 + (today.month - 1) // span * span
    if previous:
        month -= span
    start = date(month // 12, month % 12 + 1, 1)
    following = date((month + span) // 12, (month + span) % 12 + 1, 1)
    return start, following - timedelta(days=1)


def _saved_dates(saved, today):
    period = saved.get("period")
    if period in [key for key, *_ in _JOURNAL_PERIODS]:
        previous = saved.get("previous") is True
        first, last = _journal_period(today, period, previous=previous)
        return period, previous, first.isoformat(), last.isoformat()
    if period == "manual":
        try:
            first = date.fromisoformat(saved["date_from"])
            last = date.fromisoformat(saved["date_to"])
            if first <= last:
                return "manual", False, first.isoformat(), last.isoformat()
        except (KeyError, TypeError, ValueError):
            pass
    return "month_to_date", False, today.replace(day=1).isoformat(), today.isoformat()


def _cargo_editor(notes, trips):
    fields = []
    with ui.expansion("Транспортные накладные", icon="local_shipping", value=bool(notes)).classes(
            "col-span-full w-full") as panel:
        container = ui.column().classes("w-full gap-2")

        manual = trips.value if not notes else None

        def read():
            rows = (dict(number=num.value, kg=kg.value, unloaded_kg=unloaded.value)
                    for num, kg, unloaded in fields)
            return [row for row in rows if not empty_note(row)]

        def sync_count():
            nonlocal manual
            count = len(read())
            if trips.enabled:
                manual = trips.value
            trips.set_enabled(not count)
            trips.value = count or manual

        def add(note=None):
            note = note or {}
            with container, ui.row().classes("w-full items-center gap-2") as line:
                num = ui.input("№ ТН", value=note.get("number", "")).props("maxlength=60").classes("w-28")
                kg = ui.number("Груз, кг", value=note.get("kg"), min=1, step=1).classes("w-28")
                unloaded = ui.number("Выгрузка, кг", value=note.get("unloaded_kg"), min=1, step=1).classes("w-32")
                entry = (num, kg, unloaded)
                fields.append(entry)
                for field in entry:
                    field.on_value_change(sync_count)

                def remove():
                    fields.remove(entry)
                    line.delete()
                    sync_count()

                ui.button(icon="close", on_click=remove).props('flat round aria-label="Убрать ТН"').tooltip("Убрать ТН")
            sync_count()

        for item in notes:
            add(item)
        ui.button("Добавить ТН", icon="add", on_click=lambda: add()).props("flat no-caps")

    return panel, read


def _site_editor(row, org, references, primary, clock):
    """Keep the original site as the remainder; only enter time spent elsewhere."""
    saved = json.loads(row.get("workplace_parts", "[]"))
    fields = []

    def available():
        return sorted({r["name"] for r in references
                       if r["organization_id"] == org.value and r["kind"] == "workplace"})

    def minutes(h, m):
        value = m.value or 0
        if not 0 <= value <= 59 or int(value) != value:
            raise ValueError("Минуты по объекту: целое число от 0 до 59")
        return _minutes(h.value or 0) + int(value)

    def read():
        if not fields:
            return []
        extra = []
        for site, h, m in fields:
            if not site.value:
                raise ValueError("Выберите дополнительный объект")
            value = minutes(h, m)
            if not value:
                raise ValueError("Укажите время на дополнительном объекте")
            extra.append(dict(workplace=site.value, minutes=value))
        rest = minutes(*clock) - sum(p["minutes"] for p in extra)
        if rest <= 0:
            raise ValueError("На основном объекте должна остаться хотя бы одна минута работы")
        return [dict(workplace=primary.value, minutes=rest), *extra]

    def update():
        balance.set_visibility(bool(fields))
        try:
            parts = read()
            if parts:
                value = parts[0]["minutes"]
                balance.set_text(f'{primary.value or "Основной объект"}: {value // 60} ч {value % 60:02} мин')
        except ValueError as exc:
            balance.set_text(str(exc))

    def add(part=None):
        def remove():
            fields.remove((site, h, m))
            line.delete()
            update()

        name = part["workplace"] if part else None
        value = part["minutes"] if part else 0
        choices = available()
        if name and name not in choices:
            choices.append(name)
        with lines, ui.element("div").classes("grid w-full grid-cols-[1fr_1fr_auto] sm:grid-cols-[minmax(0,1fr)_5rem_5rem_auto] gap-2 items-center") as line:
            site = ui.select(choices, label="Дополнительный объект", value=name, with_input=True).classes(
                "col-span-full sm:col-span-1 w-full min-w-0")
            h = ui.number("Часы", value=value // 60, min=0, max=24, step=.25).classes("w-full min-w-0")
            m = ui.number("Мин", value=value % 60, min=0, max=59, step=1).classes("w-full min-w-0")
            ui.button(icon="close", on_click=remove).props("flat dense round").tooltip("Убрать объект")
            fields.append((site, h, m))
            for field in (site, h, m):
                field.on_value_change(update)
        update()

    def refresh():
        for site, _, _ in fields:
            choices = available()
            if site.value and site.value not in choices:
                choices.append(site.value)
            site.set_options(choices, value=site.value)
        update()

    with ui.column().classes("col-span-full w-full gap-1") as panel:
        balance = ui.label().classes("font-medium text-sm break-words")
        lines = ui.column().classes("w-full gap-1")
        ui.button("Распределить по объектам", icon="add_location_alt", on_click=lambda: add()).props("flat dense no-caps")
        for part in saved[1:]:
            add(part)
        for field in (primary, *clock):
            field.on_value_change(update)
        update()
    return panel, read, refresh


def _journal_actions(state, screen):
    async def call(method, *args, **kwargs):
        started = time.perf_counter()
        ok = False
        try:
            result = await run.io_bound(method, state.auth_token, *args, **kwargs)
            ok = True
            return result
        finally:
            _log_app_event(state, screen, method.__name__, ok=ok,
                           details={"duration_ms": round((time.perf_counter() - started) * 1000)})

    def error(exc):
        if isinstance(exc, (ValueError, PermissionError)):
            message = str(exc)
        else:
            logger.exception("Work shift operation failed")
            message = "Не удалось выполнить операцию. Повторите позже."
        ui.notify(message, type="negative", timeout=10000 if len(message)>100 else 5000, close_button=True)

    return call, error


def render_payroll(state: PageState) -> None:
    if not can_use_payroll(state.current_user):
        return
    call, error = _journal_actions(state, "payroll")
    with ui.column().classes("w-full min-w-0 gap-2") as host:
        loading = ui.spinner()

        async def load():
            try:
                journal = await load_shift_journal(state)
                if host.is_deleted:
                    return
                with host:
                    await open_payroll(journal, call, error)
            except Exception as exc:
                if not host.is_deleted:
                    error(exc)
            finally:
                if not loading.is_deleted:
                    loading.delete()

        ui.timer(0, load, once=True)


def _summary_table(labels):
    columns = [dict(name=k, field=k, label=label, align="left") for k, label in labels]
    columns.extend(dict(name=k, field=k, label=label, align="right") for k, label in (
        ("count", "Смен"), ("hours", "Работа, ч"), ("repair", "Ремонт, ч"), ("breaks", "Перерывы, ч")))
    return ListTable(columns=columns, rows=[], row_key="key", pagination=10).props(
        'flat dense wrap-cells rows-per-page-label="Строк на странице" no-data-label="Нет смен"').classes("w-full")


def _summary_rows(totals, driver_groups=None):
    rows = []
    for i, total in enumerate(totals):
        row = dict(total, hours=round(total["work_minutes"] / 60, 2),
                   repair=round(total["repair_minutes"] / 60, 2), breaks=round(total["break_minutes"] / 60, 2))
        if driver_groups is None:
            row.update(key=i, workplace=total["workplace"] or "Без объекта")
        else:
            key = total["driver_group"] or NO_GROUP
            row.update(key=key, driver_group_name=driver_groups.get(key, total["driver_group_name"]))
        rows.append(row)
    return rows


def render_work_shifts(state: PageState) -> None:
    ui.add_css(GRID_CSS)
    ui.add_css("""
        .rag-shift-journal .q-table tbody tr:has(.rag-driver-head) td,
        .rag-shift-journal .rag-shift-card:has(.rag-driver-head) {
            border-top: 2px solid var(--rag-border-strong);
        }
        .rag-shift-journal .rag-driver-head { color: var(--rag-action); font-weight: 600; }
    """)
    journal = None
    users = {}
    username = _username(state)
    saved = state.shift_filters
    period, previous_period, date_from, date_to = _saved_dates(saved, date.today())
    page_size = saved.get("page_size", 50)
    if type(page_size) is not int or page_size not in _PAGE_SIZES:
        page_size = 50
    offset = saved.get("offset", 0)
    if type(offset) is not int or not 0 <= offset < 2**63 or offset % page_size:
        offset = 0
    total = 0
    busy = exporting = False
    displayed = None
    preserve_selection = True
    action_buttons = {}
    admin = can_manage_shifts(state.current_user)
    managed_orgs = {}
    sort_by = []
    initializing = True
    column_values = restored_filters({}, {}, False)
    choices = {}

    def selection():
        ids = {row["id"] for row in table.selected}
        return [row for row in table.rows if row["id"] in ids]

    def update_actions():
        rows = selection()
        row = rows[0] if len(rows) == 1 else {}
        status = row.get("status")
        manager = row.get("organization_id") in managed_orgs
        states = {r["status"] for r in rows}
        can_change = bool(rows) and all(r["organization_id"] in managed_orgs for r in rows)
        same_scope = len({r["organization_id"] for r in rows}) == 1
        multiple = len(rows) > 1
        allowed = {
            "open": status is not None, "edit": status is not None, "copy": manager and status is not None,
            "batch": multiple and can_change and same_scope,
            "grid": can_change and same_scope and states == {"draft"}
                    and all(r.get("entry_type") == "vehicle" for r in rows),
            "submitted": can_change and states == {"draft"}, "delete": can_change and same_scope,
            "approved": can_change and states <= {"draft", "submitted"}, "history": status is not None,
            "attachments": status is not None, "comments": manager and status is not None,
            "waybill": status is not None and row.get("entry_type", "vehicle") == "vehicle",
            "print": status is not None,
            "draft": can_change and states <= {"submitted", "approved"},
        }
        allowed["rental"] = allowed["grid"]
        too_many = len(rows) > MAX_SHIFT_BATCH
        more_actions.set_enabled(not busy and not too_many)
        more_actions.set_visibility(admin or not multiple)
        for key, button in action_buttons.items():
            if key == "batch":
                button.set_visibility(multiple)
            elif key in ("grid", "rental"):
                button.set_visibility(allowed[key])
            elif key in ("open", "edit", "copy", "history", "attachments", "comments", "waybill", "print"):
                button.set_visibility(not multiple)
            button.set_enabled(not busy and not too_many and allowed[key])
        if admin:
            action_buttons["delete"].set_text("Удалить выбранные" if multiple else "Удалить смену")
        scope_hint.set_text(f"Для группового действия выберите до {MAX_SHIFT_BATCH} смен." if too_many else
                            "Для правки и удаления выберите смены одной организации.")
        scope_hint.set_visibility(too_many or (multiple and can_change and not same_scope))
        selection_bar.set_visibility(bool(rows))
        selected_total.set_text(f"Выбрано: {len(rows)} · Работа: {sum(r['work_minutes'] for r in rows) / 60:g} ч · "
                                f"Ремонт: {sum(r['repair_minutes'] for r in rows) / 60:g} ч")

    call, error = _journal_actions(state, "shifts")

    def filters():
        # A partially typed date must never reach sorting, paging, registers or export.
        return dict(date_from=date_from, date_to=date_to, sort_by=tuple(sort_by), **column_values)

    def pending_dates():
        return (start.value, end.value) != (date_from, date_to)

    def date_state():
        changed = pending_dates()
        try:
            valid = date.fromisoformat(start.value) <= date.fromisoformat(end.value)
        except (ValueError, TypeError):
            valid = False
        if changed:
            notice = "Даты изменены. Нажмите «Показать смены»." if valid else (
                "Дата начала позже окончания." if start.value and end.value else "Укажите обе даты.")
            shown = " — ".join(date.fromisoformat(d).strftime("%d.%m.%Y") for d in (date_from, date_to))
            date_notice.set_text(f"{notice} В журнале пока {shown}. Выгрузка приостановлена.")
        pending_bar.set_visibility(changed)
        apply_button.set_enabled(valid and not initializing and not busy)
        export_button.set_enabled(not (initializing or busy or changed or exporting) and displayed is not None)
        return valid

    def restore_dates():
        start.set_value(date_from)
        end.set_value(date_to)
        date_state()

    async def apply_dates():
        if date_state():
            if pending_dates():
                await change_filter({"dates": (start.value, end.value)})
            else:
                await refresh(True)

    async def change_filter(patch):
        nonlocal period, previous_period, date_from, date_to
        if "dates" in patch:
            if patch["dates"]:
                period, previous_period = "manual", False
                date_from, date_to = patch["dates"]
            else:
                period, previous_period, date_from, date_to = _saved_dates({}, date.today())
            restore_dates()
        else:
            column_values.update(patch)
        await refresh(True)

    async def load_counts(requested):
        # Automatic reads are not user actions and must not write usage events for each edit.
        return await run.io_bound(journal.filter_counts, state.auth_token, **requested)

    async def after_paint():
        # The table update goes out first. Let the browser paint the rows before starting the read.
        await table.client.run_javascript("""
            new Promise(resolve => {
                requestAnimationFrame(() => requestAnimationFrame(() => resolve(true)));
                setTimeout(() => resolve(false), 1000);
            })
        """, timeout=5)

    counts = FilterCounts(load_counts, lambda: not table.is_deleted and username == _username(state))

    def open_filter(key, target=None):
        if initializing or key not in column_labels or (key == "employee_name" and not admin):
            return
        column_menu(key, column_labels[key], column_values, choices, (date_from, date_to),
                    change_filter, admin=admin, target=target, counts=counts)

    async def choose_period(unit, previous):
        nonlocal period, previous_period, date_from, date_to
        first, last = _journal_period(date.today(), unit, previous=previous)
        period, previous_period = unit, previous
        date_from, date_to = first.isoformat(), last.isoformat()
        restore_dates()
        await refresh(True)

    async def reset_filters():
        await change_filter(restored_filters({}, {}, False))

    def show_active(active):
        conditions.clear()
        conditions.set_visibility(bool(active))
        with conditions:
            for key, value in active.items():
                label = column_labels[key]
                text = f"{label} · {value}" if key in ("workplace", "employee_name", "driver_group", "equipment",
                                                       "organization", "partner") else value
                with ui.row().classes("rag-condition gap-0 items-center"):
                    ui.button(text, on_click=lambda k=key: open_filter(k, f"#shift-active-{k}")).props(
                        f"flat dense no-caps id=shift-active-{key}").tooltip(text)
                    ui.button(icon="close", on_click=lambda k=key: change_filter(clear_column(k, column_values))).props(
                        f'flat dense aria-label="Снять фильтр: {label}"')
            ui.button(icon="filter_alt_off", on_click=reset_filters).props(
                'flat dense aria-label="Сбросить фильтры"').tooltip("Снять все фильтры, сохранив период и сортировку")

    async def remember(requested):
        prefs = dict(requested, period=period, previous=previous_period, offset=offset, page_size=page_size,
                     sort_by=list(requested["sort_by"]))
        if period != "manual":
            del prefs["date_from"], prefs["date_to"]
        if prefs == state.shift_filters or username != _username(state) or table.is_deleted:
            return
        if (not state.shift_filters and period == "month_to_date" and not sort_by and not offset and page_size == 50
                and column_values == restored_filters({}, {}, False)):
            return
        try:
            await run.io_bound(_get_auth_db(state).save_settings_section, username=username,
                               section="shifts", settings=prefs)
            if username == _username(state):
                state.shift_filters = prefs
        except Exception:
            logger.exception("Could not save shift filters")
            ui.notify("Фильтры применены, но не сохранены. Повторите обновление.", type="warning")

    def grouped():
        return admin and bool(sort_by) and sort_by[0].removeprefix("-") == "driver_group"

    async def group_journal(event):
        if grouped() == event.value:
            return
        # A leading group order works across pages and survives a reload with the other sort levels.
        field = "-driver_group" if "-driver_group" in sort_by else "driver_group"
        if field in sort_by:
            sort_by.remove(field)
        if event.value:
            sort_by.insert(0, field)
        sort_controls.refresh()
        await refresh(True, keep_selected=True)

    async def sort_column(key, *, remove=False):
        if key is None:
            sort_by.clear()
        elif key in column_labels:
            current = "-" + key if "-" + key in sort_by else key
            if remove:
                if current in sort_by:
                    sort_by.remove(current)
            elif current in sort_by:
                sort_by[sort_by.index(current)] = key if current.startswith("-") else "-" + key
            else:
                sort_by.append(key)
        sort_controls.refresh()
        await refresh(True, keep_selected=True)

    async def move_sort(event, *, keyboard=False):
        pair = event.args
        if not isinstance(pair, list) or len(pair) != 2 or pair[0] == pair[1]:
            return
        keys = [field.removeprefix("-") for field in sort_by]
        if any(key not in keys for key in pair):
            return
        a, b = map(keys.index, pair)
        sort_by.insert(b, sort_by.pop(a))
        sort_controls.refresh()
        await refresh(True, keep_selected=True)
        if keyboard:
            ui.run_javascript(f"""document.querySelector('[data-sort-field="{keys[a]}"] button')?.focus()""")

    @ui.refreshable
    def sort_controls():
        if admin:
            group_switch.set_value(grouped())
        sort_toggle.set_text(f"Сортировка · {len(sort_by)}" if sort_by else "Сортировка")
        add_sort.set_text("" if sort_by else "Сортировка")
        if not sort_by:
            return
        movable = len(sort_by) > 1
        with ui.row().classes("rag-sort-levels items-center gap-1").props("data-rag-local") as bar:
            if movable:
                bar.on("pointerdown", move_sort, js_handler="e => window.ragShiftSortDrag(e, emit)")
                bar.on("keydown", lambda event: move_sort(event, keyboard=True), js_handler="""e => {
                    if (!e.altKey || !['ArrowLeft', 'ArrowRight'].includes(e.key)) return;
                    const chip = e.target.closest('[data-sort-field]');
                    if (!chip) return;
                    e.preventDefault();
                    const other = e.key === 'ArrowLeft' ? chip.previousElementSibling : chip.nextElementSibling;
                    if (other?.dataset.sortField) emit([chip.dataset.sortField, other.dataset.sortField]);
                }""")
            ui.label("Сортировка").classes("text-sm")
            for index, field in enumerate(sort_by, 1):
                key = field.removeprefix("-")
                title = column_labels[key]
                with ui.row().classes("rag-sort-chip items-center gap-0") as chip:
                    if movable:
                        chip.props(f'data-sort-field="{key}"')
                        ui.icon("drag_indicator", size="15px").tooltip("Изменить приоритет сортировки")
                    ui.button(f"{index}. {title}", icon="arrow_downward" if field.startswith("-") else "arrow_upward",
                              on_click=lambda k=key: sort_column(k)).props("flat dense no-caps").tooltip("Изменить направление")
                    ui.button(icon="close", on_click=lambda k=key: sort_column(k, remove=True)).classes("rag-sort-remove").props(
                        f'flat dense round size=sm aria-label="Убрать сортировку: {title}"').tooltip("Убрать из сортировки")
            ui.button(icon="restart_alt", on_click=lambda: sort_column(None)).classes("rag-sort-reset").props(
                'flat dense round aria-label="Сбросить сортировку"').tooltip("Сбросить сортировку")

    async def refresh(reset=False, *, keep_selected=False):
        nonlocal offset, total, busy, choices, displayed, preserve_selection
        preserve_selection &= keep_selected
        if journal is None or busy or initializing:
            return
        busy = True
        counts.invalidate()
        size_select.disable()
        quick.disable()
        report_button.disable()
        date_state()
        update_actions()
        progress.set_visibility(True)
        if reset:
            offset = 0
        try:
            while True:
                requested = filters()
                result = await call(journal.list, **requested, offset=offset, limit=page_size, breakdown=True)
                if requested != filters():
                    offset = 0
                    continue
                total = result["count"]
                if not offset or offset < total:
                    await remember(requested)
                    if table.is_deleted or username != _username(state):
                        return
                    if requested != filters():
                        offset = 0
                        continue
                    break
                offset = max(0, ((total - 1) // page_size) * page_size)
            choices = journal_choices(result, requested, users, admin)
            active = active_filters(requested, choices, column_labels)
            show_active(active)
            reset_period.set_visibility(period != "month_to_date")
            if not total:
                table.props["no-data-label"] = ("Нет смен с такими условиями. Снимите фильтры или измените период."
                                                if active else "За этот период смен нет. Выберите другой период.")
            if period != "month_to_date":
                active["work_date"] = f'{requested["date_from"]} — {requested["date_to"]}'
            displayed = requested
            groups.update_rows(_summary_rows(result["groups"]))
            if admin:
                driver_totals.update_rows(_summary_rows(result["driver_group_totals"], choices["driver_group"]))
            levels = {spec.removeprefix("-"): (i, spec.startswith("-")) for i, spec in enumerate(sort_by, 1)}
            for column in table.columns:
                column["level"], column["reverse"] = levels.get(column["name"], (0, False))
                column["can_filter"] = admin or column["name"] != "employee_name"
                column["filter_label"] = active.get(column["name"], "")
            checked = {r["id"]: r["revision"] for r in table.selected} if preserve_selection else {}
            rows = [dict(row, hours=round(row["work_minutes"] / 60, 2),
                         repair=round(row["repair_minutes"] / 60, 2) or "",
                         extra_time="Без учёта часов" if row.get("exit_only") else row["extra_time"],
                         breaks=round(row["break_minutes"] / 60, 2),
                         status_label=STATUS_LABELS[row["status"]]) for row in result["rows"]]
            if grouped():
                totals = {r["driver_group"]: r["count"] for r in result["driver_group_totals"]}
                for i, row in enumerate(rows):
                    if not i or rows[i - 1]["driver_group"] != row["driver_group"]:
                        row["driver_group_count"] = totals[row["driver_group"]]
            table.rows = rows
            table.selected = [r for r in table.rows if checked.get(r["id"]) == r["revision"]]
            if len(checked) > len(table.selected):
                ui.notify(f"Снято отметок: {len(checked) - len(table.selected)}. "
                          "Эти смены изменились или перешли на другую страницу. Выбраны только видимые смены.",
                          type="warning")
            table.update()
            summary.set_text(f"Смен: {total} · Работа: {result['work_minutes'] / 60:g} ч · "
                             f"Ремонт: {result['repair_minutes'] / 60:g} ч · "
                             f"Перерывы: {result['break_minutes'] / 60:g} ч")
            page_label.set_text(f"{offset + 1 if total else 0}–{min(offset + page_size, total)} из {total}")
            previous.set_enabled(offset > 0)
            following.set_enabled(offset + page_size < total)
        except Exception as exc:
            displayed = None
            table.props["no-data-label"] = "Не удалось загрузить смены. Обновите журнал."
            groups.update_rows([])
            if admin:
                driver_totals.update_rows([])
            table.rows = []
            table.selected = []
            table.update()
            summary.set_text("Журнал недоступен")
            error(exc)
        finally:
            busy = False
            preserve_selection = True
            size_select.enable()
            quick.set_enabled(displayed is not None)
            report_button.set_enabled(displayed is not None)
            date_state()
            progress.set_visibility(False)
            update_actions()
        if displayed is not None:
            counts.request(displayed, after_paint=after_paint)

    def selected():
        rows = selection()
        if len(rows) != 1:
            ui.notify("Выберите одну смену", type="warning")
            return None
        return dict(rows[0])

    async def edit(new=False, *, shift_id=None, expected_revision=None, copying=False):
        if journal is None:
            return
        row = {}
        try:
            if not new or copying:
                if shift_id is None:
                    selection = selected()
                    if selection is None:
                        return
                    shift_id = selection["id"]
                row = await call(journal.get, shift_id)
                if copying and row["organization_id"] not in managed_orgs:
                    raise PermissionError("Копирование доступно диспетчеру журнала")
                if not copying and row.get("register_locked"):
                    raise ValueError(row["register_locked"])
                if not copying:
                    events = await call(journal.history, shift_id)
                if expected_revision is not None and row["revision"] != expected_revision:
                    raise ValueError("Смена уже изменилась. Откройте путевой лист заново.")
            organizations = await call(journal.organizations)
            initial_org = row.get("organization_id") or (next(iter(organizations)) if len(organizations) == 1 else None)
            references = await call(journal.references)
        except Exception as exc:
            error(exc)
            return
        with ui.dialog() as dialog, ui.card().classes("w-full max-w-2xl").style("background: var(--rag-surface-strong)") as editor_card:
            with ui.row().classes("w-full items-center justify-between"):
                title = "Новая смена" if new else f"Смена №{row['id']}"
                ui.label(f"Черновик · копия смены №{row['id']}" if copying else title).classes("text-lg font-semibold")
                if not new and row["organization_id"] in managed_orgs:
                    comment_button(journal, call, error, row["organization_id"], "shift", row["id"],
                                   f"Смена №{row['id']} · {row['work_date']} · {row['employee_name']}")
            if not new:
                ui.label(shift_signatures(events)).classes("text-sm whitespace-pre-line break-words")
            with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 gap-3 w-full").style("max-height: 45vh; overflow-y: auto"):
                inputs = {}
                inputs["entry_type"] = ui.select({"vehicle": "Смена с техникой", "attendance": "Явка без техники"},
                    label="Вид записи", value=row.get("entry_type","vehicle")).classes("w-full")
                if expected_revision is not None:
                    inputs["entry_type"].disable()
                org = ui.select(organizations, label="Организация журнала", value=initial_org).classes("w-full")
                org.set_enabled(new and not copying and len(organizations) > 1)
                org.set_visibility(len(organizations) > 1)
                picker_actions = {}
                people_options, roster, permits, rental_drivers = {}, {}, {}, {}
                review_buttons, searches = [], {}
                retained = {}
                pairing = False

                def employer_id():
                    return next((r["id"] for r in references if r["kind"] == "organization"
                                 and r["organization_id"] == org.value and r["name"] == inputs["organization"].value), None)

                async def employment():
                    scope = org.value
                    if scope not in managed_orgs or not employer_id():
                        return
                    with editor_card:
                        saved = await edit_employment(journal, call, scope, error, employer_id=employer_id())
                    if scope == org.value:
                        await refresh_people(select=saved)

                async def check_person(key="employee"):
                    scope, company, day = roster_context()
                    if scope not in managed_orgs:
                        return
                    if not company or not day:
                        error(ValueError("Выберите организацию и дату смены"))
                        return
                    who = inputs[key]
                    query = searches.get(key) or people_options.get(who.value) or row.get(key + "_name", "")
                    who.run_method("hidePopup")
                    machine = "assigned_equipment" if key == "assigned_employee" and inputs["assigned_equipment"].value else "equipment"

                    async def updated(kind, value):
                        nonlocal pairing
                        refs = await call(journal.references)
                        if dialog.is_deleted or (scope, company, day) != roster_context():
                            return
                        references[:] = refs
                        if kind == "equipment":
                            pairing = True
                            try:
                                if machine == "equipment":
                                    set_reference(machine, value)
                                else:
                                    set_reference("equipment", inputs["equipment"].value)
                                    inputs[machine].set_value(value)
                            finally:
                                pairing = False
                        await refresh_people()

                    with editor_card:
                        await show_assignment_review(journal, call, scope, organizations[scope], error, updated,
                            company=company, day=day, equipment=inputs[machine].value or "",
                            category=(category.value or "") if key == "assigned_employee" else "",
                            query=query.removesuffix(" (без входа)"))

                def review_action(key):
                    field = inputs[key]
                    with field.add_slot("no-option"):
                        review_buttons.append(ui.button("Проверить допуск", icon="person_search",
                            on_click=lambda: check_person(key)).props("flat no-caps").classes("w-full"))

                def picker(key, label, action):
                    kind = key.removeprefix("assigned_")
                    field = ui.select({}, label=label, with_input=True).classes("w-full min-w-0")
                    inputs[key] = field

                    def current():
                        return field.value or (retained.get(key) if retained and same_assignment() else None)

                    async def edit_card():
                        scope = org.value
                        if scope not in managed_orgs:
                            return
                        selected = current()
                        field.run_method("hidePopup")

                        async def saved(saved_org, value):
                            if org.value != saved_org:
                                return
                            if kind == "employee":
                                people = await call(journal.users, organization_id=saved_org)
                                if org.value == saved_org:
                                    users.update(people)
                                    if not selected:
                                        category.value = None
                                    await refresh_people(select=value if key == "employee" else None)
                                    if key == "assigned_employee" and value in field.options:
                                        field.set_value(value)
                            else:
                                refs = await call(journal.references)
                                if org.value == saved_org:
                                    references[:] = refs
                                    if key == "assigned_equipment":
                                        set_reference("equipment", inputs["equipment"].value)
                                        field.set_value(value if value in field.options else None)
                                    else:
                                        set_reference(key, value if any(r["name"] == value and r["kind"] == kind
                                                      and r["organization_id"] == saved_org for r in refs) else None)
                                    pair()

                        try:
                            refs = await call(journal.references) if selected else references
                            record = await directory_card(journal, call, scope, kind, selected, refs) if selected else None
                            if org.value != scope or selected != current() or dialog.is_deleted:
                                return
                            with editor_card:
                                await open_directory_editor(journal, call, {scope: organizations[scope]}, kind, saved, error,
                                                      references=refs, row=record, employer_id=employer_id())
                        except Exception as exc:
                            error(exc)

                    def clear():
                        retained.pop(key, None)
                        searches.pop(key, None)
                        field.set_value(None)
                        field.props["placeholder"] = ""
                        update_actions()
                        field.run_method("focus")

                    def icon(symbol, title, handler):
                        return ui.button(icon=symbol, on_click=handler).props(
                            f'flat dense round aria-label="{title}"').on("click.stop", js_handler="() => {}").tooltip(title)

                    if kind == "employee":
                        review_action(key)
                    with field.add_slot("append"):
                        add = icon("add", action, edit_card)
                        reset = icon("close", f"Очистить: {label}", clear)
                        show = icon("open_in_new", f"Открыть карточку: {label}", edit_card)

                    def update_actions():
                        chosen = bool(current())
                        manage = org.value in managed_orgs
                        available = kind == "employee" or any(
                            r["organization_id"] == org.value and r["kind"] == kind and r["name"] == current()
                            for r in references)
                        if chosen:
                            field.props("readonly hide-dropdown-icon")
                        else:
                            field.props(remove="readonly hide-dropdown-icon")
                        add.set_visibility(manage and not chosen and not searches.get(key)
                                           and (kind != "organization" or org.value == "default"))
                        reset.set_visibility(chosen and field.enabled)
                        show.set_visibility(chosen and manage and available)

                    def typed(event):
                        if not current():
                            searches[key] = event.args or ""
                            update_actions()

                    def changed():
                        searches.pop(key, None)
                        update_actions()

                    field.on("input-value", typed)
                    field.on_value_change(changed)
                    picker_actions[key] = update_actions
                    return field

                initial_day = date_from if date_from == date_to else date.today().isoformat()
                inputs["work_date"] = ui.input("Дата", value=row.get("work_date", initial_day)).props("type=date")
                picker("organization", "Организация в путевом листе", "Добавить организацию")
                with ui.column().classes("w-full min-w-0 gap-1"):
                    picker("employee", "Фактически отработал", "Добавить сотрудника").props("stack-label")
                    other_person = ui.checkbox("Для заказчика другой водитель", value=bool(row.get("assigned_employee"))).props("dense")
                    category = ui.select(CATEGORIES, label="Категория для заказчика", clearable=True).classes("w-full")
                    picker("assigned_employee", "Отражён для заказчика", "Добавить сотрудника для заказчика").props("stack-label")
                    rental_note = ui.label().classes("text-sm break-words")
                    rental_note.set_visibility(False)
                with ui.column().classes("w-full min-w-0 gap-1") as vehicle_fields:
                    picker("equipment", "Фактическая техника / госномер", "Добавить технику").props("stack-label")
                    other_machine = ui.checkbox("Для заказчика другая техника", value=bool(row.get("assigned_equipment"))).props("dense")
                    picker("assigned_equipment", "Техника для заказчика", "Добавить технику для заказчика").props("stack-label")
                inputs["shift_number"] = ui.select({1: "1", 2: "2", 3: "3"}, label="Номер смены", value=row.get("shift_number", 1))
                with ui.column().classes("col-span-full w-full gap-1") as exit_panel:
                    exit_only = ui.checkbox("Выход без учёта часов", value=bool(row.get("exit_only"))).props("dense")
                    ui.label("Для оплаты за смену по личной ставке, должности или тарифу. "
                             "Укажите дату и номер смены.").classes("rag-meta")
                with ui.row().classes("w-full gap-1 items-center"):
                    periods_button = ui.button("Периоды работы", icon="date_range", on_click=employment).props("flat dense no-caps")
                    review_buttons.append(ui.button("Проверить допуск", icon="person_search",
                                                   on_click=check_person).props("flat dense no-caps"))
                for key, label, action in (("workplace", "Объект", "Добавить объект"), ("partner", "Контрагент", "Добавить контрагента")):
                    picker(key, label, action)
                inputs["waybill_number"] = ui.input("Номер путевого листа", value=row.get("waybill_number", "")).props("maxlength=200")
                clock = {}
                rules = {}
                original = {item["code"]: item for item in json.loads(row.get("time_lines", "[]"))}

                def duration(code, title, minutes):
                    with ui.row().classes("w-full items-start gap-2 flex-nowrap") as container:
                        h = ui.number(title + ", ч", value=minutes // 60, min=0, max=24, step=0.25).classes("grow min-w-0")
                        m = ui.number("Мин", value=minutes % 60, min=0, max=59, step=1).classes("w-20 shrink-0")
                        m.tooltip(title + ", минуты")
                        h.on_value_change(split_hours)
                        m.on_value_change(split_hours)
                    clock[code] = (h, m)
                    return container

                def read_time():
                    result = {}
                    for code, (h, m) in clock.items():
                        minute = m.value or 0
                        if not 0 <= minute <= 59 or int(minute) != minute:
                            raise ValueError("Укажите минуты целым числом от 0 до 59")
                        result[code] = _minutes(h.value or 0) + int(minute)
                    return result

                def split_hours():
                    try:
                        times = read_time()
                    except ValueError as exc:
                        split.set_text(str(exc))
                        return
                    parts = []
                    for code, minutes in times.items():
                        if not minutes or code not in rules:
                            continue
                        rule = rules[code]
                        uses = [label for key, label in (("sheet", "табель"), ("pay", "зарплата"), ("bill", "заказчик"))
                                if rule[key] and (key != "bill" or inputs["entry_type"].value == "vehicle")]
                        parts.append(f"{rule['label']}: {minutes // 60}:{minutes % 60:02} · {', '.join(uses)}")
                    split.set_text("\n".join(parts))

                duration("work", "Работа без ремонта и дежурства", row.get("work_minutes", 0))
                inputs["breaks"] = ui.number("Перерывы, ч", value=row.get("break_minutes", 0) / 60,
                                             min=0, max=24, step=0.25)
                duration("repair", "Ремонт", row.get("repair_minutes", 0))
                inputs["trip_count"] = ui.number("Рейсы", value=row.get("trip_count") or None,
                                                 min=0, max=9999999, step=1)
                site_panel, read_sites, refresh_sites = _site_editor(row, org, references, inputs["workplace"], clock["work"])
                cargo = json.loads(row.get("cargo_lines", "[]"))
                cargo_panel, read_cargo = _cargo_editor(cargo, inputs["trip_count"])
                extra_fields = ui.element("div").classes("col-span-full grid grid-cols-1 sm:grid-cols-2 w-full gap-3")
                split = ui.label().classes("col-span-full text-sm whitespace-pre-line")
                for k,label in (("time_from","Начало смены"),("time_to","Окончание смены")):
                    inputs[k] = ui.input(label, value=row.get(k,"")).props("type=time")
            with ui.column().classes("w-full gap-0") as work_panel:
                refresh_rates, work_lines = shift_work_editor(journal, call, org, inputs, row, error, copying=copying)

            def update_exit():
                fields = [field for pair in clock.values() for field in pair]
                fields.extend(inputs[key] for key in ("breaks", "time_from", "time_to"))
                if exit_only.value and (any(field.value for field in fields) or work_lines()):
                    exit_only.set_value(False)
                    ui.notify("Сначала уберите введённое время и строки работ. Данные сохранены в форме.", type="warning")
                    return
                for field in fields:
                    field.set_enabled(not exit_only.value)
                work_panel.set_visibility(not exit_only.value)

            exit_only.on_value_change(update_exit)
            copy_warning = ui.label().classes("text-warning text-sm break-words").props("role=status") if copying else None
            roster_ready = saving = False
            outside_period = ui.label("Дата смены вне периода журнала. После сохранения смена не будет видна.").classes(
                "text-warning text-sm").props("role=status")
            outside_period.set_visibility(False)

            def update_save():
                issue = ""
                if copying:
                    if inputs["entry_type"].value == "vehicle":
                        issue = copy_number_issue(row, inputs["work_date"].value, inputs["waybill_number"].value)
                    copy_warning.set_text(issue)
                    copy_warning.set_visibility(bool(issue))
                day = inputs["work_date"].value
                outside_period.set_visibility(bool(day and not date_from <= day <= date_to))
                save_button.set_enabled(roster_ready and not saving and not issue)

            warning = ui.label().classes("text-negative font-medium").props("role=status")
            warning.set_visibility(False)
            no_match = ui.label().classes("text-warning text-sm").props("role=status")
            no_match.set_visibility(False)
            checks = 0

            async def check_overlap():
                nonlocal checks
                checks += 1
                version = checks
                warning.set_visibility(False)
                await asyncio.sleep(.2)
                if version != checks or not dialog.value or org.value not in managed_orgs:
                    return
                keys = ("employee","assigned_employee","equipment","assigned_equipment","work_date","shift_number","time_from","time_to")
                values = {key:inputs[key].value for key in keys}
                if not values["work_date"] or bool(values["time_from"]) != bool(values["time_to"]):
                    return
                try:
                    clashes = await call(journal.conflict_preview, organization_id=org.value,
                                         shift_id=None if new else row["id"], **values)
                    if version == checks and dialog.value:
                        advisory = clashes == CROSS_ROLE_NOTICE
                        warning.classes(remove="text-negative text-warning",
                                        add="text-warning" if advisory else "text-negative")
                        warning.set_text(clashes + ". Можно сохранить." if advisory else "Пересечение смен: " + clashes)
                        warning.set_visibility(bool(clashes))
                except ValueError:
                    pass  # The save action validates incomplete dates and times.

            for key in ("employee","assigned_employee","equipment","assigned_equipment","work_date","shift_number","time_from","time_to"):
                inputs[key].on_value_change(check_overlap)
            inputs["comment"] = ui.textarea("Комментарий для печати и выгрузки", value=row.get("comment", "")).classes("w-full").props("maxlength=2000 rows=2")

            def same_assignment():
                return not new and all((inputs[key].value or "") == row[key] for key in
                                   ("organization", "work_date", "entry_type", "equipment", "assigned_equipment"))

            def can_wait_for_driver():
                return (org.value in managed_orgs and inputs["entry_type"].value == "vehicle"
                        and (new or (row["status"] == "draft" and row["employee"].startswith("unresolved:"))))

            async def save():
                nonlocal saving
                if saving:
                    return
                saving = True
                update_save()
                try:
                    if not org.value or not inputs["organization"].value:
                        raise ValueError("Выберите организацию")
                    values = {key: field.value for key, field in inputs.items()}
                    if same_assignment():
                        for key, previous in retained.items():
                            if not values[key]:
                                values[key] = previous
                    if not values["employee"] or values["employee"].startswith("unresolved:"):
                        if not can_wait_for_driver():
                            raise ValueError("Выберите фактического исполнителя")
                        values["pending_driver"] = True
                    if other_person.value and not values["assigned_employee"]:
                        raise ValueError("Выберите второго сотрудника или снимите флажок замены")
                    if other_machine.value and not values["assigned_equipment"]:
                        raise ValueError("Выберите технику для заказчика или снимите флажок замены")
                    if org.value in managed_orgs:
                        values["cargo"] = read_cargo()
                        if values["cargo"] and values["entry_type"] != "vehicle":
                            raise ValueError("Введены ТН. Вернитесь в смену с техникой и проверьте накладные.")
                        if values["cargo"]:
                            values["trip_count"] = len(values["cargo"])
                        values["workplace_parts"] = read_sites() if values["entry_type"] == "vehicle" else []
                    times = read_time()
                    values.update(exit_only=bool(exit_only.value and values["entry_type"] == "attendance"
                                                 and org.value in managed_orgs),
                                  hours=times.pop("work") / 60, repair_hours=times.pop("repair") / 60,
                                  extra_minutes={k: v for k, v in times.items() if v})
                    saved = await call(journal.save, dict(values, organization_id=org.value, work_lines=work_lines()),
                                       shift_id=None if new else row["id"], revision=None if new else row["revision"],
                                       copy_from=(row["id"], row["revision"]) if copying else None,
                                       require_equipment_category=True)
                    dialog.submit(saved)
                    await refresh()
                    ui.notify(f'Создан черновик смены №{saved["id"]}' if copying else
                              "Черновик сохранён без начисления" if values.get("pending_driver") else "Смена сохранена", type="positive")
                except Exception as exc:
                    error(exc)
                finally:
                    saving = False
                    update_save()

            with ui.row().classes("w-full justify-end"):
                ui.button("Отмена", on_click=dialog.close).props("flat")
                save_button = ui.button("Сохранить" if admin else "Сохранить и отправить", icon="save", on_click=save)
            if copying:
                inputs["waybill_number"].on_value_change(update_save)
                inputs["entry_type"].on_value_change(update_save)
                dialog.on("show", check_overlap)

            def equipment_choices(names):
                labels = {r["name"]: r["working_name"] for r in references
                          if r["organization_id"] == org.value and r["kind"] == "equipment" and r.get("working_name")}
                return {name: f"{labels[name]} · {name}" if name in labels else name for name in sorted(names)}

            def set_reference(key, value):
                field = inputs[key]
                options = {r["name"] for r in references if r["organization_id"] == org.value and r["kind"] == key}
                if key == "organization" and org.value:
                    if not options:
                        options.add(organizations[org.value])
                    if not value and len(options) == 1:
                        value = next(iter(options))
                if copying and value not in options:
                    value = None
                if value:
                    options.add(value)
                field.set_options(equipment_choices(options) if key == "equipment" else sorted(options), value=value)
                field.set_enabled(bool(org.value) and (key != "organization" or org.value == "default"
                                                       or len(options)>1 or employer_id() is not None))
                if key == "equipment":
                    assigned = inputs["assigned_equipment"]
                    current = (assigned.value or row.get("assigned_equipment") or None) if other_machine.value else None
                    assigned.set_options(equipment_choices(options | ({current} if current else set())), value=current)

            def show_replacements():
                category.set_visibility(org.value in managed_orgs and other_person.value)
                if not other_person.value:
                    category.value = None
                for toggle, key in ((other_person, "assigned_employee"), (other_machine, "assigned_equipment")):
                    inputs[key].set_visibility(toggle.value)
                    if not toggle.value:
                        retained.pop(key, None)
                        inputs[key].set_value(None)

            def set_entry_type():
                vehicle = inputs["entry_type"].value == "vehicle"
                manager = org.value in managed_orgs
                exit_panel.set_visibility(manager and not vehicle)
                if vehicle or not manager:
                    exit_only.set_value(False)
                update_exit()
                other_person.set_text("Для заказчика другой водитель" if vehicle else "Назначен другой сотрудник")
                other_person.set_visibility(manager)
                other_machine.set_visibility(manager)
                vehicle_fields.set_visibility(vehicle)
                category.set_label("Категория для заказчика" if vehicle else "Категория назначенного сотрудника")
                inputs["assigned_employee"].set_label("Отражён для заказчика" if vehicle else "Назначенный сотрудник")
                inputs["trip_count"].set_visibility(vehicle)
                cargo_panel.set_visibility(vehicle and org.value in managed_orgs)
                site_panel.set_visibility(vehicle and manager)
                refresh_sites()
                if not vehicle:
                    other_machine.set_value(False)
                    inputs["trip_count"].value = None
                split_hours()
                for key in ("equipment","waybill_number"):
                    inputs[key].set_visibility(vehicle)
                    if not vehicle:
                        inputs[key].set_value("" if key=="waybill_number" else None)
                show_replacements()

            def driver_labels():
                if pairing:
                    return
                actual, customer = inputs["employee"], inputs["assigned_employee"]
                previous = retained if same_assignment() else {}
                stored = row["employee_name"] if "employee" in previous else ""
                actual.props["placeholder"] = stored
                customer.props["placeholder"] = row["assigned_employee_name"] if "assigned_employee" in previous else ""
                for update in picker_actions.values():
                    update()

            match_button = ui.button("Выбрать сотрудника", on_click=lambda: inputs["employee"].set_value(
                match_button.candidate)).props("outline no-caps")
            match_button.set_visibility(False)

            def pair():
                nonlocal pairing
                if pairing:
                    return
                pairing = True
                try:
                    driver, machine = inputs["employee"],inputs["equipment"]
                    who,which = driver.value,machine.value
                    manager = org.value in managed_orgs
                    vehicle = inputs["entry_type"].value=="vehicle"
                    eqs = {r["name"]:r for r in references if r["kind"]=="equipment" and r["organization_id"]==org.value
                           and r["equipment_category"] and r["licence_kind"] and r["licence_mark"]}
                    historic = not new and inputs["work_date"].value == row["work_date"] and inputs["organization"].value == row["organization"]
                    if historic and row["equipment"] and which == row["equipment"]:
                        eqs.setdefault(row["equipment"], next((r for r in eqs.values()
                                       if row["equipment"] in r.get("former_names", ())), {}))
                    def allowed(person,name):
                        r = eqs.get(name)
                        rights = permits.get(person,())
                        return bool(r and r["equipment_category"] in rights and r["licence_kind"]+":"+r["licence_mark"] in rights)
                    who = who if who in people_options else None
                    which = which if vehicle and which in eqs else None
                    if not manager and who and which and not allowed(who, which):
                        which = None
                    possible_eqs = equipment_choices(k for k in eqs if manager or not who or allowed(who,k))
                    assigned = inputs["assigned_employee"]
                    assigned_machine = (inputs["assigned_equipment"].value or which) if vehicle else None
                    crew = {person for person in rental_drivers.get((assigned_machine or "").casefold(), {})
                            if manager and assigned_machine == which and person in people_options and person not in roster}
                    options = dict(roster)
                    for person in sorted(crew, key=people_options.get):
                        options[person] = people_options[person].removesuffix(" (без входа)") + " · аренда с экипажем"
                    opts = {k:v for k,v in options.items() if not category.value or category.value in permits.get(k,())}
                    machines = (assigned_machine,) if assigned_machine else eqs
                    candidates = {k: v for k, v in opts.items()
                                  if not vehicle or any(allowed(k, name) for name in machines)}
                    if assigned.options != candidates or (assigned.value and assigned.value not in candidates):
                        assigned.set_options(candidates, value=assigned.value if assigned.value in candidates else None)
                    if machine.options!=possible_eqs or machine.value!=which:
                        machine.set_options(possible_eqs,value=which)
                    leased = (assigned.value if other_person.value else who) in crew
                    rental_note.set_visibility(leased)
                    if leased:
                        rental_note.set_text("Исполнитель по аренде для реестра. У фактического машиниста "
                                             "не подтверждён допуск на дату смены."
                                             if who and not allowed(who, which) else "Исполнитель по аренде для реестра.")
                    msg = ""
                    if all(roster_context()) and (vehicle or other_person.value or not manager):
                        if not options:
                            msg = "На дату смены в организации нет доступных сотрудников для назначения."
                        elif other_person.value and not candidates:
                            msg = "Нет подходящих сотрудников для назначения. Проверьте категорию и допуски."
                        elif vehicle and who and not other_person.value and who not in candidates:
                            msg = ("Для заказчика: нет периода работы в этой организации на дату смены."
                                   if who not in options else "Для заказчика: проверьте допуск к технике на дату смены.")
                        elif vehicle and who and not possible_eqs:
                            msg = "Нет подходящей техники. Проверьте допуски и требования в карточке техники."
                    if same_assignment() and not who and "employee" in retained:
                        if retained["employee"].startswith("unresolved:"):
                            msg = f"{row['employee_name']}. Проверьте комментарий и выберите фактического исполнителя."
                        else:
                            msg = f"Фактически отработал: {row['employee_name']} (из смены). Проверьте карточку сотрудника."
                    if same_assignment() and not assigned.value and "assigned_employee" in retained:
                        msg += f" {assigned.label}: {row['assigned_employee_name']}. Проверьте допуск."
                    pending = not who and can_wait_for_driver()
                    save_button.set_text("Сохранить черновик" if pending else
                                         "Сохранить" if manager else "Сохранить и отправить")
                    match_button.set_visibility(False)
                    if pending:
                        if not inputs["work_date"].value:
                            msg = "Укажите дату, чтобы сохранить черновик."
                        elif not inputs["organization"].value or not org.value:
                            msg = "Выберите организацию, чтобы сохранить черновик."
                        else:
                            msg = "Можно сохранить черновик. Для начисления выберите фактического исполнителя."
                        if not new:
                            raw = row["employee_name"].split("(")[0].strip()
                            msg = f"Из импорта: {raw}. " + msg
                            matches = [(key, name) for key, name in people_options.items()
                                       if raw.casefold() == name.removesuffix(" (без входа)").strip().casefold()]
                            if len(matches) == 1:
                                match_button.candidate, label = matches[0]
                                match_button.set_text(f"Выбрать: {label}")
                                match_button.set_visibility(True)
                    no_match.set_text(msg)
                    no_match.set_visibility(bool(msg))
                finally:
                    pairing = False
                driver_labels()

            roster_version = 0

            def roster_context():
                return org.value, inputs["organization"].value, inputs["work_date"].value

            async def refresh_people(*, select=None, initial=False):
                nonlocal pairing, roster_version, people_options, roster, roster_ready
                roster_version += 1
                version = roster_version
                scope, company, day = context = roster_context()
                manager = scope in managed_orgs
                ready = bool(scope and company and day)
                roster_ready = False
                update_save()
                driver, substitute = inputs["employee"], inputs["assigned_employee"]
                driver.disable()
                substitute.disable()
                periods_button.set_visibility(manager and employer_id() is not None)
                for button in review_buttons:
                    button.set_visibility(manager)
                try:
                    people, eligible, rentals = await call(journal.shift_people, organization_id=scope,
                                                         organization=company, work_date=day, include_crew=True)
                    marks = await call(journal.qualifications, scope, work_date=day) if ready else {}
                except Exception as exc:
                    if version == roster_version:
                        error(exc)
                    return
                if version != roster_version or context != roster_context():
                    return
                if select and ready and select not in people:
                    ui.notify("Сотрудник недоступен в этом журнале.", type="warning")
                current = row.get("employee") if initial else (select or driver.value)
                if not manager:
                    current = (state.current_user or {}).get("username")
                assigned = row.get("assigned_employee") if initial else substitute.value
                people_options, roster = people, eligible
                rental_drivers.clear()
                rental_drivers.update(rentals)
                permits.clear()
                permits.update(marks)
                pairing = True
                try:
                    driver.set_options(people, value=current if current in people else None)
                    # The machine-specific roster, including rental contracts, is applied by pair() below.
                    substitute.set_options({}, value=None)
                    driver.set_enabled(manager)
                    substitute.set_enabled(manager and ready)
                finally:
                    pairing = False
                pair()
                if assigned in substitute.options:
                    substitute.set_value(assigned)
                if initial and not new:
                    # Preserve existing records for unrelated edits, never as selectable options.
                    for key in ("employee", "assigned_employee"):
                        if row[key] and row[key] not in inputs[key].options:
                            retained[key] = row[key]
                    if retained:
                        pair()
                roster_ready = ready
                update_save()

            for key in ("employee", "assigned_employee"):
                inputs[key].on_value_change(lambda k=key: None if pairing else retained.pop(k, None))
            inputs["assigned_employee"].on_value_change(pair)
            def change_driver_role():
                show_replacements()
                pair()
            other_person.on_value_change(change_driver_role)
            other_machine.on_value_change(show_replacements)
            category.on_value_change(lambda:pair())
            inputs["employee"].on_value_change(pair)
            inputs["equipment"].on_value_change(pair)
            inputs["assigned_equipment"].on_value_change(pair)
            inputs["work_date"].on_value_change(refresh_people)
            def entry_changed():
                set_entry_type()
                pair()
            inputs["entry_type"].on_value_change(entry_changed)

            async def choose_organization():
                nonlocal pairing
                selected_org = org.value
                manager = selected_org in managed_orgs
                save_button.disable()
                try:
                    options = await call(journal.time_types, selected_org) if selected_org else {}
                except Exception as exc:
                    error(exc)
                    return
                if org.value != selected_org:
                    return
                rules.clear()
                rules.update(options)
                for code, line in original.items():
                    rules[code] = dict(line, **options.get(code, {})) if copying else line
                extra_fields.clear()
                for code in list(clock):
                    if code not in ("work", "repair"):
                        del clock[code]
                with extra_fields:
                    for code, kind in rules.items():
                        if code not in ("work", "repair"):
                            duration(code, kind["label"], kind.get("minutes", 0))
                pairing=True
                category.value = None
                inputs["assigned_equipment"].value = None
                inputs["assigned_equipment"].set_enabled(manager)
                for key in ("organization", "equipment", "workplace", "partner"):
                    set_reference(key, row.get(key) or None)
                set_entry_type()
                pairing=False
                await refresh_people(initial=True)
                await refresh_rates()

            org.on_value_change(choose_organization)
            await choose_organization()
            inputs["organization"].on_value_change(lambda: None if pairing else refresh_people())
        return await dialog

    def check_rental(shift_id):
        row = next((r for r in table.rows if r["id"] == shift_id), None)
        if not busy and row and row.get("rental_mismatch") and row["organization_id"] in managed_orgs:
            show_rental_mismatch(row, on_draft=lambda: change("draft", record=row),
                on_bind=lambda: show_crew_rental(journal, call, [row], refresh, error))

    async def change(action, *, record=None):
        rows = [record] if record else selection()
        if not rows or journal is None or busy:
            return
        versions = [(r["id"], r["revision"]) for r in rows]
        with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg").style("background: var(--rag-surface-strong)"):
            title = {"delete": "Переместить смену в корзину?", "draft": "Вернуть в черновик?",
                     "submitted": "Отправить на проверку?", "approved": "Подтвердить смену?"}[action]
            if len(rows) > 1:
                title = {"delete": "Переместить выбранные смены в корзину?",
                         "draft": "Вернуть выбранные смены в черновики?", "submitted": "Отправить смены на проверку?",
                         "approved": "Подтвердить выбранные смены?"}[action]
                title += f" ({len(rows)})"
            ui.label(title).classes("text-lg font-semibold")
            if action == "delete":
                ui.label(f"Смены вместе с путевыми листами можно восстановить в течение {RETENTION_DAYS} дней.")
            with ui.column().classes("w-full gap-2 overflow-y-auto").style("max-height: 40vh"):
                for row in rows:
                    worked = "Выход без учёта часов" if row.get("exit_only") else f"{row['hours']} ч"
                    ui.label(f"№{row['id']} · {row['work_date']} · {row['employee_name']} · {row['equipment']} · "
                             f"путевой лист {row['waybill_number'] or '—'} · "
                             f"{row['workplace']} · {worked}").classes("break-words")
                    if "full_work_minutes" in row and row["full_work_minutes"] != row["work_minutes"]:
                        ui.label(f'Вся смена: {row["full_work_minutes"] / 60:g} ч по всем объектам').classes("font-medium")
                    if row.get("assigned_employee_name") and row["entry_type"] == "vehicle":
                        ui.label(f"Фактически отработал: {row['employee_name']} · "
                                 f"Отражён для заказчика: {row['assigned_employee_name']}").classes("text-sm break-words")
                    if row.get("conflict"):
                        ui.label(f"Пересечения: {row['conflict']}").classes("text-negative")
                    if row.get("crew_rental_id"):
                        ui.label("Аренда с экипажем").classes("text-primary text-sm")
                    if row.get("review_required"):
                        ui.label("Проверить: есть замечания к импорту в комментариях смены").classes("text-warning")
                    elif row.get("hr_review"):
                        ui.label("Кадры: нет периода работы у указанного работодателя").classes("text-sm")
            reason = ui.textarea("Причина исправления").classes("w-full").props("maxlength=2000")
            reason.set_visibility(action != "delete" and any(r["status"] == "approved" for r in rows))

            async def execute():
                confirm.disable()
                try:
                    if action == "delete":
                        await call(journal.batch_delete, versions)
                        ui.notify(f"В корзину перемещено смен: {len(versions)}", type="positive")
                    else:
                        await call(journal.transition_many, versions, action, reason.value or "")
                    dialog.close()
                    await refresh()
                except Exception as exc:
                    error(exc)
                finally:
                    confirm.enable()

            with ui.row():
                ui.button("Отмена", on_click=dialog.close).props("flat")
                confirm = ui.button("В корзину" if action == "delete" else "Подтвердить", on_click=execute)
        dialog.open()

    async def comments():
        row = selected()
        if row:
            await show_comments(journal, call, error, row["organization_id"], "shift", row["id"],
                                f"Смена №{row['id']} · {row['work_date']} · {row['employee_name']}")

    async def history(*, record=None):
        row = record or selected()
        if row is None or journal is None:
            return
        try:
            events = await call(journal.history, row["id"])
            with ui.dialog() as dialog, ui.card().classes("w-full max-w-2xl").style("background: var(--rag-surface-strong)"):
                ui.label(f"История смены №{row['id']}").classes("text-lg font-semibold")
                labels = dict(STATUS_LABELS, create="Создана", edit="Изменена", delete="Удалена", restore="Восстановлена")
                with ui.column().classes("w-full max-h-96 overflow-auto"):
                    for event in reversed(events):
                        action = event["reason"] if event["waybill_template"] else labels[event["action"]]
                        with ui.expansion(f"{action} · {event_signature(event)}").classes("w-full"):
                            ui.label(event["reason"] or "Без комментария")
                            show_shift_history(event)
                ui.button("Закрыть", on_click=dialog.close).props("flat")
            dialog.open()
        except Exception as exc:
            error(exc)

    async def attachments(*, record=None):
        row = record or selected()
        if row is None or journal is None:
            return
        try:
            store = await run.io_bound(ShiftAttachments, journal)
            items = await call(store.list, row["id"])
            with ui.dialog() as dialog, ui.card().classes("w-full max-w-xl"):
                ui.label(f"Вложения · смена №{row['id']}").classes("text-lg font-semibold")
                empty = ui.label("Вложений пока нет")
                empty.set_visibility(not items)
                files = ui.column().classes("w-full gap-1")

                def download_action(item):
                    async def download():
                        try:
                            file = await call(store.read, row["id"], item["id"])
                            ui.download(file["content"], file["filename"], media_type="application/octet-stream")
                        except Exception as exc:
                            error(exc)
                    return download

                def render_files():
                    files.clear()
                    empty.set_visibility(not items)
                    with files:
                        for item in items:
                            ui.button(item["filename"], icon="download", on_click=download_action(item)).props("flat no-caps")

                async def upload(event):
                    try:
                        file = event.file
                        name = safe_filename(file.name)
                        signatures = {".pdf": b"%PDF-", ".png": b"\x89PNG\r\n\x1a\n",
                                      ".jpg": b"\xff\xd8\xff", ".jpeg": b"\xff\xd8\xff"}
                        signature = signatures.get(Path(name).suffix.lower())
                        if signature is None or not 0 < file.size() <= MAX_FILE_BYTES:
                            raise ValueError("Выберите непустой PDF, JPEG или PNG до 16 МиБ.")
                        data = await file.read()
                        if not data.startswith(signature):
                            raise ValueError("Содержимое файла не соответствует формату.")
                        digest = hashlib.sha256(data).hexdigest()
                        event_id = f"web:{row['id']}:{digest}"
                        await call(store.add, row["id"], event_id, name, data)
                        items[:] = await call(store.list, row["id"])
                        if not files.is_deleted:
                            render_files()
                            ui.notify("Файл прикреплён к смене", type="positive")
                    except Exception as exc:
                        error(exc)

                render_files()
                ui.upload(label="Приложить скан или фото", on_upload=upload, auto_upload=True,
                          max_file_size=MAX_FILE_BYTES,
                          on_rejected=lambda: ui.notify("Выберите PDF, JPEG или PNG до 16 МиБ.", type="warning")
                          ).props('accept=".jpg,.jpeg,.png,.pdf" flat bordered').classes("w-full")
                ui.button("Закрыть", on_click=dialog.close).props("flat")
            dialog.open()
        except Exception as exc:
            error(exc)

    async def print_card():
        row = selected()
        if not row:
            return
        try:
            item = await call(journal.get, row["id"])
            item["workplace"] = workplace_label(item)
            ui.download(printable_shift(item,STATUS_LABELS[item["status"]]), f'shift-{item["id"]}.html', media_type="text/html")
        except Exception as exc:
            error(exc)

    async def issue_waybill(*, record=None):
        row = record or selected()
        if row and journal:
            if record is None:
                clear_selection()
            await show_shift_waybill(journal, call, row, edit, row["organization_id"] in managed_orgs, refresh, error)

    async def open_selected():
        row = selected()
        if row:
            await open_record(row["id"])

    def clear_selection():
        table.selected = []
        table.update()
        update_actions()

    async def open_record(shift_id, *, waybill=False):
        if busy or journal is None:
            return
        try:
            row = await call(journal.get, shift_id)
            if waybill and row["entry_type"] == "vehicle":
                await issue_waybill(record=row)
                return
            events = await call(journal.history, shift_id)
        except Exception as exc:
            error(exc)
            return
        with ui.dialog() as dialog, ui.card().classes("w-full max-w-3xl").style("background:var(--rag-surface-strong)"):
            with ui.row().classes("w-full items-center gap-2"):
                ui.label(f"Смена №{shift_id} · {row['work_date']}").classes("text-lg font-semibold mr-auto")
                ui.badge(STATUS_LABELS[row["status"]])
                ui.button(icon="close", on_click=dialog.close).props('flat round dense aria-label="Закрыть карточку"')
            ui.label(shift_signatures(events)).classes("text-sm whitespace-pre-line break-words")
            with ui.column().classes("w-full gap-2 overflow-auto").style("max-height:50vh"):
                with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 w-full gap-3"):
                    second = "Отражён для заказчика" if row["entry_type"] == "vehicle" else "Назначенный сотрудник"
                    for label, key in (("Фактически отработал", "employee_name"), (second, "assigned_employee_name"),
                                       ("Фактическая техника", "equipment"), ("Техника для заказчика", "assigned_equipment"),
                                       ("Номер смены", "shift_number"), ("Госномер", "registration_number"),
                                       ("Организация", "organization"), ("Контрагент", "partner"),
                                       ("Объект", "workplace"), ("Путевой лист", "waybill_number"),
                                       ("Начало", "time_from"),
                                       ("Окончание", "time_to"), ("Рейсы", "trips"), ("Другие виды", "extra_time")):
                        if row.get(key):
                            with ui.column().classes("min-w-0 gap-0"):
                                ui.label(label).classes("rag-meta")
                                ui.label(workplace_label(row) if key == "workplace" else str(row[key])).classes("break-words w-full")
                ui.separator()
                if row.get("exit_only"):
                    ui.label("Выход без учёта часов").classes("font-medium")
                else:
                    ui.label(" · ".join(f"{label} {row[key] // 60}:{row[key] % 60:02}" for label, key in
                                        (("Работа", "work_minutes"), ("Ремонт", "repair_minutes"), ("Перерывы", "break_minutes"))))
                for line in json.loads(row["work_lines"]):
                    ui.label(f"{line['work']} · {line['quantity']} {line['unit']}")
                for line in json.loads(row["cargo_lines"]):
                    ui.label(f"ТН {line['number']} · {line['kg']} кг")
                if row["comment"]:
                    ui.label(row["comment"]).classes("whitespace-pre-wrap break-words w-full")
            with ui.row().classes("w-full items-center gap-1"):
                if row["organization_id"] in managed_orgs:
                    comment_button(journal, call, error, row["organization_id"], "shift", shift_id,
                                   f"Смена №{shift_id} · {row['work_date']} · {row['employee_name']}")
                ui.button("История", icon="history", on_click=lambda: history(record=row)).props("flat no-caps")
                ui.button("Фото и сканы", icon="attach_file", on_click=lambda: attachments(record=row)).props("flat no-caps")
                if row["entry_type"] == "vehicle":
                    ui.button("Путевой лист", icon="description", on_click=lambda: dialog.submit("waybill")).props("outline no-caps")
                ui.button("Изменить", icon="edit", on_click=lambda: dialog.submit("edit")).props("no-caps")
        choice = await dialog
        if choice == "edit":
            await edit(shift_id=shift_id)
        elif choice == "waybill":
            await issue_waybill(record=row)

    async def export(file_format):
        nonlocal exporting
        if journal is None or not export_button.enabled or busy or exporting or pending_dates() or displayed != filters():
            return
        documents.close()
        title, media_type = _EXPORT_FORMATS[file_format]
        exporting = True
        date_state()
        preparing = ui.notification(f"Готовим {title}…", spinner=True, timeout=None, position="top")
        try:
            requested = displayed
            content = await call(journal.export_journal, file_format, **requested)
            if not export_button.is_deleted and username == _username(state):
                name = f"shifts-{requested['date_from']}-{requested['date_to']}.{file_format}"
                ui.download(content, name, media_type=media_type)
        except Exception as exc:
            error(exc)
        finally:
            preparing.dismiss()
            exporting = False
            if not export_button.is_deleted:
                date_state()

    async def resize_page(event):
        nonlocal page_size, offset
        if busy or event.value not in _PAGE_SIZES:
            size_select.set_value(page_size)
            return
        page_size = event.value
        offset = offset // page_size * page_size
        await refresh()

    async def paginate(delta):
        nonlocal offset
        if busy:
            return
        offset = max(0, offset + delta * page_size)
        await refresh()

    def toggle_order():
        visible = "show-order" not in controls.classes
        controls.classes(toggle="show-order")
        sort_toggle.props["aria-expanded"] = "true" if visible else "false"

    def quick_filters():
        if not initializing and not busy and choices:
            journal_filter_dialog(displayed, choices, column_labels, change_filter, reset_filters, admin=admin,
                                  counts=counts)

    async def open_administration():
        async def reload_directory():
            nonlocal users
            if not table.is_deleted and username == _username(state):
                try:
                    users = await call(journal.users)
                    await refresh(keep_selected=True)
                except Exception as exc:
                    error(exc)

        dialog = await show_shift_administration(state, journal)
        if dialog:
            dialog.on("hide", reload_directory)

    with ui.column().classes("rag-shift-view w-full min-w-0 gap-3") as shift_view:
        with ui.row().classes("rag-shift-title rag-page-heading"):
            ui.label("Смены и путевые листы").classes("rag-page-title mr-auto")
            with ui.row().classes("rag-journal-commands rag-page-actions"):
                with ui.button("Документы", icon="description").props("flat no-caps icon-right=expand_more data-rag-local"):
                    with ui.menu().classes("rag-journal-menu") as documents:
                        library_button = ui.button("Бланки путевых листов", icon="library_books",
                            on_click=lambda: show_waybill_library(journal, call, managed_orgs, error)).on(
                                "click", documents.close).props("flat no-caps")
                        library_button.disable()
                        if admin:
                            registers_button = ui.button("Реестры путевых листов", icon="summarize",
                                on_click=lambda: show_waybill_registers(
                                    journal, call, managed_orgs, error, edit, refresh, date_from[:7])).on(
                                        "click", documents.close).props("flat no-caps")
                            registers_button.disable()
                            sheet_button = ui.button("Табель", icon="calendar_month",
                                on_click=lambda: show_month_sheet(journal, call, error,
                                    refresh_payroll_journal=refresh if can_use_payroll(state.current_user) else None)).on(
                                    "click", documents.close).props("flat no-caps")
                            sheet_button.disable()
                        ui.separator()
                        with ui.button("Выгрузить", icon="download").props(
                                "flat no-caps icon-right=chevron_right data-rag-local") as export_button:
                            with ui.menu().props('auto-close anchor="top right" self="top left"'):
                                for ext, (label, _) in _EXPORT_FORMATS.items():
                                    ui.menu_item(label, on_click=lambda fmt=ext: export(fmt))
                        export_button.disable()
                with ui.button("Ещё", icon="more_horiz").props("flat no-caps data-rag-local"):
                    with ui.menu().props("auto-close").classes("rag-journal-menu"):
                        ui.button("Обновить журнал", icon="refresh", on_click=lambda: refresh()).props("flat no-caps")
                        if admin:
                            manage_button = ui.button("Справочники", icon="menu_book",
                                on_click=open_administration).props("flat no-caps")
                            manage_button.disable()
                            trash_button = ui.button("Корзина", icon="delete_outline",
                                on_click=lambda: show_shift_trash(journal, call, managed_orgs, refresh, error)).props("flat no-caps")
                            trash_button.disable()
                if admin:
                    grid_button = ui.button("Табличный ввод", icon="table_chart",
                        on_click=lambda: show_shift_grid(journal, call, managed_orgs, refresh, error, username)).props(
                            'flat no-caps aria-label="Табличный ввод"').classes("rag-journal-grid")
                    grid_button.props[":label"] = "Quasar.Screen.width <= 760 ? '' : 'Табличный ввод'"
                    grid_button.disable()
                new_button = ui.button("Новая смена", icon="add", on_click=lambda: edit(new=True)).props(
                    "no-caps data-rag-usage=shifts.create")
                new_button.disable()
        if admin:
            async def resume_grid(event):
                await show_shift_grid(journal, call, managed_orgs, refresh, error, username, recovery=event.args)

            recovery = grid_recovery(username, resume_grid)
        with ui.dialog() as report, ui.card().classes("rag-journal-panel w-full max-w-4xl"):
            with ui.row().classes("items-center w-full"):
                ui.label("Сводка часов по фильтрам журнала" if admin else "Часы по объектам и сотрудникам").classes(
                    "text-lg font-semibold mr-auto")
                ui.button(icon="close", on_click=report.close).props('flat round dense aria-label="Закрыть сводку"')
            if admin:
                report_mode = ui.toggle({"sites": "Объекты и сотрудники", "drivers": "Должности"},
                                        value="sites").props("no-caps dense")
            groups = _summary_table([("workplace", "Объект"), ("employee_name", "Сотрудник")])
            if admin:
                groups.bind_visibility_from(report_mode, "value", value="sites")
                driver_totals = _summary_table([("driver_group_name", "Должность")])
                driver_totals.bind_visibility_from(report_mode, "value", value="drivers")

                async def show_group(event):
                    if event.args in choices["driver_group"]:
                        report.close()
                        await change_filter({"driver_group": event.args})

                driver_totals.add_slot("body-cell-driver_group_name", """
                    <q-td :props="props">
                      <q-btn flat dense no-caps color="primary" data-rag-local :label="props.value"
                             :aria-label="'Показать смены по должности ' + props.value"
                             @click.stop="$parent.$emit('showgroup', props.row.key)">
                        <q-tooltip>Показать смены по этой должности</q-tooltip>
                      </q-btn>
                    </q-td>""")
                driver_totals.on("showgroup", show_group)
        with ui.column().classes("rag-journal-toolbar w-full gap-0").props("data-rag-local") as controls:
            with ui.row().classes("rag-period-row items-center w-full gap-2"):
                with ui.button("Период", icon="date_range").props("flat no-caps icon-right=expand_more data-rag-local"):
                    with ui.menu().props("auto-close").classes("rag-journal-panel"):
                        with ui.grid(columns=2).classes("gap-1 p-2").style("width:min(360px, 96vw)"):
                            for unit, current, previous in _JOURNAL_PERIODS:
                                for prev, label in ((False, current), (True, previous)):
                                    ui.button(label, on_click=lambda u=unit, p=prev: choose_period(u, p)).props("flat dense no-caps")
                            reset_period = ui.button("С начала месяца по сегодня", icon="restart_alt",
                                on_click=lambda: change_filter({"dates": None})).props("flat dense no-caps").classes("col-span-full")
                with ui.row().classes("rag-journal-dates items-center gap-0 flex-nowrap"):
                    start = ui.input("С", value=date_from).props("type=date dense outlined stack-label")
                    end = ui.input("По", value=date_to).props("type=date dense outlined stack-label")
                    for field in (start, end):
                        field.on_value_change(date_state).on("keydown.enter", apply_dates)
                apply_button = ui.button("Показать смены", icon="filter_alt", on_click=apply_dates).props("no-caps")
                apply_button.disable()
                with ui.row().classes("rag-journal-metrics items-center ml-auto gap-2"):
                    summary = ui.label("Загрузка журнала...").classes("text-sm").props('role=status')
                    report_button = ui.button("Сводка", icon="bar_chart", on_click=report.open).props("flat no-caps")
                    report_button.tooltip("Часы по объектам, сотрудникам и должностям" if admin
                                          else "Часы по объектам и сотрудникам").disable()
            with ui.row().classes("rag-journal-notice w-full gap-2 items-center") as pending_bar:
                date_notice = ui.label().props("role=status")
                ui.button("Вернуть даты", on_click=restore_dates).props("flat no-caps dense")
            pending_bar.set_visibility(False)
            with ui.row().classes("rag-journal-tools w-full items-center gap-2") as tools:
                quick = ui.button("Фильтры", icon="tune", on_click=quick_filters).props("flat no-caps")
                quick.disable()
                if admin:
                    group_switch = ui.switch("По должностям", on_change=group_journal).props(
                        "dense size=sm").classes("text-sm").tooltip("Группировать по должности на дату смены")
                conditions = ui.row().classes("rag-conditions items-center gap-1")
                sort_toggle = ui.button("Сортировка", icon="sort", on_click=toggle_order).props(
                    'flat no-caps aria-expanded="false"').classes("rag-mobile-order")
                sort_slot = ui.row().classes("rag-sort-slot items-center gap-1")
        progress = ui.linear_progress().props("indeterminate").classes("w-full")
        columns = [dict(name=key, field=key, label=label, align="left", width=width) for key, label, width in (
            ("work_date", "Дата", 104), ("status_label", "Статус", 116), ("employee_name", "Сотрудник", 156),
            ("equipment", "Техника", 146), ("workplace", "Объект", 125), ("waybill_number", "Путевой лист", 124),
            ("hours", "Работа, ч", 119), ("repair", "Ремонт, ч", 119), ("shift_number", "Смена", 102),
            ("organization", "Организация", 145), ("partner", "Контрагент", 139),
            ("extra_time", "Другие виды, ч:мин", 150), ("trips", "Рейсы", 99), ("tonnes", "Груз, т", 102),
            ("unloaded_tonnes", "Выгрузка, т", 130), ("breaks", "Перерывы", 128), ("conflict", "Пересечения", 143))]
        if admin:
            columns.insert(3, dict(name="driver_group", field="driver_group_name", label="Должность",
                                   align="left", width=158))
        column_labels = {c["name"]: c["label"] for c in columns}
        if isinstance(saved.get("sort_by"), list):
            for spec in saved["sort_by"]:
                key = spec.removeprefix("-") if isinstance(spec, str) else None
                if key in column_labels and key not in sort_by and "-" + key not in sort_by:
                    sort_by.append(spec)
        with sort_slot:
            add_sort = ui.button(icon="sort").props(
                'flat no-caps dense aria-label="Добавить сортировку" data-rag-local').classes(
                "rag-add-sort").tooltip("Выберите столбец для сортировки")
            sort_controls()
            with add_sort:
                with ui.menu().props("auto-close").classes("rag-journal-panel"):
                    for key, label in column_labels.items():
                        ui.menu_item(label, on_click=lambda k=key: sort_column(k))
        table = ui.table(columns=columns, rows=[], row_key="id", selection="multiple",
                         on_select=update_actions).classes("rag-shift-journal w-full max-w-full").props(
                             'flat bordered wrap-cells hide-selected-banner no-data-label="Нет смен за выбранный период"')
        table.style(f"--journal-width: {48 + sum(c['width'] for c in columns)}px")
        table.add_slot("header-cell", """
            <q-th :props="props" class="text-left" :style="{width: props.col.width + 'px'}">
              <div class="rag-shift-heading">
                <button type="button" class="rag-shift-filter" :class="{filtered: !!props.col.filter_label}"
                  :id="'shift-filter-' + props.col.name" :disabled="!props.col.can_filter" data-rag-local
                  :aria-label="'Фильтр: ' + props.col.label" aria-haspopup="menu"
                  :aria-pressed="props.col.filter_label ? 'true' : 'false'"
                  @click.stop="$parent.$emit('filtercolumn', props.col.name)">
                  <span>{{ props.col.label }}</span>
                  <q-icon v-if="props.col.can_filter" size="13px" :name="props.col.filter_label ? 'filter_alt' : 'filter_list'" />
                  <q-tooltip anchor="top middle" self="bottom middle" :delay="500">
                    {{ props.col.filter_label || 'Фильтр по колонке' }}
                  </q-tooltip>
                </button>
                <button type="button" class="rag-shift-sort" :class="{ordered: props.col.level}" data-rag-local
                  :aria-label="'Сортировать: ' + props.col.label"
                  @click.stop="$parent.$emit('ordercolumn', props.col.name)">
                  <q-icon size="16px" :name="props.col.level ? (props.col.reverse ? 'arrow_downward' : 'arrow_upward') : 'unfold_more'" />
                  <strong v-if="props.col.level">{{ props.col.level }}</strong>
                  <q-tooltip>{{ props.col.level ? 'Изменить направление' : 'Добавить в сортировку' }}</q-tooltip>
                </button>
              </div>
            </q-th>""")
        table.on("filtercolumn", lambda event: open_filter(event.args))
        table.on("ordercolumn", lambda event: sort_column(event.args))
        if admin:
            table.add_slot("body-cell-driver_group", """
                <q-td :props="props">
                  <span v-if="props.row.driver_group_count" class="rag-driver-head">
                    {{ props.value || 'Без должности' }} · {{ props.row.driver_group_count }}
                  </span>
                  <span v-else :class="{'rag-meta': !props.value}">{{ props.value || 'Без должности' }}</span>
                </q-td>
            """)
        table.add_slot("body-cell-work_date", """
            <q-td :props="props">
              <button type="button" class="rag-shift-link" data-rag-local
                      :aria-label="'Открыть смену №' + props.row.id"
                      @click.stop="$parent.$emit('openshift', props.row.id)">{{ props.value.split('-').reverse().join('.') }}
                <q-tooltip>Открыть карточку смены</q-tooltip>
              </button>
            </q-td>""")
        table.add_slot("body-cell-hours", """
            <q-td :props="props">
              <span v-if="props.row.exit_only" class="font-medium">Выход</span>
              <template v-else>{{ props.value }}</template>
            </q-td>""")
        table.add_slot("body-cell-waybill_number", """
            <q-td :props="props">
              <button v-if="props.row.entry_type === 'vehicle'" type="button" data-rag-local
                      class="rag-shift-link"
                      :aria-label="'Открыть путевой лист ' + (props.value || ('смены №' + props.row.id))"
                      @click.stop="$parent.$emit('openwaybill', props.row.id)">{{ props.value || 'Оформить' }}</button>
            </q-td>""")
        table.on("checkrental", lambda event: check_rental(event.args))
        table.on("openshift", lambda event: open_record(event.args))
        table.on("openwaybill", lambda event: open_record(event.args, waybill=True))
        table.on("rowDblclick", lambda event: open_record(event.args),
                 js_handler="(event, row) => {if (!event.target.closest('button,.q-checkbox')) emit(row.id)}")
        table.add_slot('body-cell-status_label', '''
            <q-td :props="props" class="rag-shift-status">
            <q-badge :class="'rag-shift-' + props.row.status" :label="props.row.status_label" />
            <q-badge v-if="props.row.review_required" color="amber" text-color="black" label="Проверить">
              <q-tooltip>Замечания в комментариях смены</q-tooltip>
            </q-badge>
            <q-badge v-else-if="props.row.hr_review" class="rag-shift-submitted" label="Кадры">
              <q-tooltip>Нет периода работы у указанного работодателя</q-tooltip>
            </q-badge>
            <q-badge v-if="props.row.conflict" color="negative" label="Пересечение">
              <q-tooltip>{{ props.row.conflict }}</q-tooltip>
            </q-badge>
            <button type="button" class="rag-check-rental" v-if="props.row.rental_mismatch" data-rag-local
                    @click.stop="$parent.$emit('checkrental', props.row.id)">Проверить аренду</button>
            <q-badge v-else-if="props.row.crew_rental_id" class="rag-shift-rental" label="Аренда">
              <q-tooltip>Аренда с экипажем</q-tooltip>
            </q-badge></q-td>''')
        with tools:
            install_mobile_journal(table)
        table.add_slot("body-cell-conflict", """<q-td :props="props"><q-badge v-if="props.row.conflict"
            color="negative" :label="props.row.conflict" /></q-td>""")
        with ui.row().classes("rag-shift-selection flex-wrap items-center gap-1").props(
                'role=region aria-label="Действия с выбранными сменами"') as selection_bar:
            # Keep the last row and paginator reachable even when actions wrap onto more lines.
            ui.element("q-resize-observer").props(":debounce=0").on("resize", js_handler=f"""
                ({{height}}) => document.getElementById('c{shift_view.id}')?.style
                    .setProperty('--shift-selection-height', height + 'px')
            """)
            selected_total = ui.label().classes("text-sm font-semibold mr-auto").props("role=status")
            scope_hint = ui.label().classes("text-sm")
            action_buttons["edit"] = ui.button("Изменить смену", icon="edit", on_click=lambda: edit()).props("no-caps")
            if admin:
                action_buttons["batch"] = ui.button("Изменить выбранные", icon="edit",
                    on_click=lambda: show_batch_edit(journal, call, selection(), refresh, error)).props("no-caps")
                action_buttons["rental"] = ui.button("Привязать аренду", icon="handshake", on_click=lambda:
                    show_crew_rental(journal, call, selection(), refresh, error)).props("flat no-caps")
                action_buttons["approved"] = ui.button("Подтвердить", icon="check",
                    on_click=lambda: change("approved")).props("flat no-caps")
            action_buttons["waybill"] = ui.button("Оформить путевой лист", icon="description",
                on_click=issue_waybill).props("flat no-caps")
            with ui.button("Ещё", icon="expand_more").props(
                    'flat no-caps data-rag-local aria-label="Другие действия с выбранными сменами"') as more_actions:
                with ui.menu().props("auto-close").classes("rag-journal-menu"):
                    action_buttons["open"] = ui.button("Открыть смену", icon="open_in_new",
                        on_click=open_selected).props("flat no-caps")
                    if admin:
                        action_buttons["copy"] = ui.button("Копировать смену", icon="content_copy",
                            on_click=lambda: edit(new=True, copying=True)).props("flat no-caps")
                        action_buttons["grid"] = ui.button("Изменить таблицей", icon="table_chart", on_click=lambda:
                            show_shift_grid(journal, call, managed_orgs, refresh, error, username, selection())).props("flat no-caps")
                        action_buttons["comments"] = ui.button("Комментарии", icon="forum", on_click=comments).props(
                            'flat no-caps aria-label="Комментарии к смене"')
                        action_buttons["submitted"] = ui.button("На проверку", icon="send",
                            on_click=lambda: change("submitted")).props("flat no-caps")
                        action_buttons["draft"] = ui.button("В черновик", icon="undo",
                            on_click=lambda: change("draft")).props("flat no-caps")
                    action_buttons["history"] = ui.button("История изменений", icon="history",
                        on_click=history).props("flat no-caps")
                    action_buttons["attachments"] = ui.button("Фото и сканы", icon="attach_file",
                        on_click=attachments).props("flat no-caps")
                    action_buttons["print"] = ui.button("Версия для печати", icon="print",
                        on_click=print_card).props("flat no-caps")
                    if admin:
                        ui.separator()
                        action_buttons["delete"] = ui.button("Удалить смену", icon="delete_outline", color="negative",
                            on_click=lambda: change("delete")).props("flat no-caps")
            ui.button(icon="close", on_click=clear_selection).classes("rag-shift-clear").props(
                'flat dense no-caps data-rag-local aria-label="Снять выделение"').tooltip("Снять выделение")
            update_actions()
        with ui.row().classes("rag-journal-pages w-full items-center justify-end gap-2").props("data-rag-local"):
            size_select = ui.select(list(_PAGE_SIZES), value=page_size, label="Строк на странице",
                                    on_change=resize_page).props("outlined dense").classes("w-40")
            size_select.disable()
            ui.label(f"Максимум {_PAGE_SIZES[-1]}").classes("rag-meta mr-auto")
            previous = ui.button(icon="chevron_left", on_click=lambda: paginate(-1)).props(
                'flat aria-label="Предыдущая страница"')
            previous.tooltip("Предыдущая страница").disable()
            page_label = ui.label("0 из 0")
            following = ui.button(icon="chevron_right", on_click=lambda: paginate(1)).props(
                'flat aria-label="Следующая страница"')
            following.tooltip("Следующая страница").disable()

    async def initialize():
        nonlocal journal, users, managed_orgs, initializing
        try:
            journal = await load_shift_journal(state)
            users = await call(journal.users)
            managed_orgs = await call(journal.organizations, manage=True)
            library_button.enable()
            if admin:
                registers_button.set_enabled(bool(managed_orgs))
                grid_button.set_enabled(bool(managed_orgs))
                recovery.props.update(organizations=managed_orgs)
                recovery.update()
                trash_button.set_enabled(bool(managed_orgs))
                manage_button.set_enabled(bool(managed_orgs))
                sheet_button.set_enabled(bool(managed_orgs))
            column_values.update(restored_filters(saved, users, admin))
            initializing = False
            new_button.enable()
            await refresh()
        except Exception as exc:
            progress.set_visibility(False)
            summary.set_text("Журнал недоступен")
            error(exc)

    ui.timer(0, initialize, once=True)
