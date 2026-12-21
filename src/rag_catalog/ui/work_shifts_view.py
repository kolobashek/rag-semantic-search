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

from rag_catalog.core.roles import can_manage_shifts, can_use_payroll, can_use_shifts
from rag_catalog.core.shift_attachments import MAX_FILE_BYTES, ShiftAttachments, safe_filename
from rag_catalog.core.shift_operations import CATEGORIES, printable_shift
from rag_catalog.core.shift_trash import RETENTION_DAYS
from rag_catalog.core.work_shifts import STATUS_LABELS, _minutes

from .shift_batch_dialog import show_batch_edit
from .shift_comments import comment_button, show_comments
from .shift_trash_view import show_shift_trash
from .shift_payroll_view import open_payroll
from .state import PageState, _get_auth_db, _log_app_event, _username
from .work_shifts_admin import (edit_employment, event_signature, shift_signatures, load_shift_journal, open_directory_editor,
                                show_month_sheet, show_shift_administration, show_shift_history)
from .work_shifts_documents import show_shift_waybill, show_waybill_library, show_waybill_registers
from .work_shifts_pay import shift_work_editor

logger = logging.getLogger(__name__)

_JOURNAL_SELECTORS = {
    "organization": ("Организация", "Все организации", "Без организации"),
    "equipment": ("Техника", "Вся техника", "Без техники"),
    "partner": ("Контрагент", "Все контрагенты", "Без контрагента"),
    "workplace": ("Фильтр по объекту", "Все объекты", "Без объекта"),
}
_WORK_HOURS = {"": "Все смены", "full": "Полные", "partial": "Неполные",
               "exact": "Ровно по норме", "over": "Сверх нормы"}
_DEFAULT_NORM = 660
_EXPORT_FORMATS = {
    "xlsx": ("XLSX", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    "xls": ("XLS", "application/vnd.ms-excel"),
    "csv": ("CSV", "text/csv"),
    "docx": ("Word (DOCX)", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    "txt": ("Текст (TXT)", "text/plain"),
    "pdf": ("PDF", "application/pdf"),
}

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

        def sync_count():
            trips.set_enabled(not fields)
            trips.value = len(fields) or None

        def add(note=None):
            note = note or {}
            with container, ui.row().classes("w-full items-center gap-2") as line:
                num = ui.input("№ ТН", value=note.get("number", "")).props("maxlength=60").classes("w-28")
                kg = ui.number("Груз, кг", value=note.get("kg"), min=1, step=1).classes("w-28")
                unloaded = ui.number("Выгрузка, кг", value=note.get("unloaded_kg"), min=1, step=1).classes("w-32")
                entry = (num, kg, unloaded)
                fields.append(entry)

                def remove():
                    fields.remove(entry)
                    line.delete()
                    sync_count()

                ui.button(icon="close", on_click=remove).props('flat round aria-label="Убрать ТН"').tooltip("Убрать ТН")
            sync_count()

        for item in notes:
            add(item)
        ui.button("Добавить ТН", icon="add", on_click=lambda: add()).props("flat no-caps")

    def read():
        return [dict(number=num.value, kg=kg.value, unloaded_kg=unloaded.value) for num, kg, unloaded in fields]
    return panel, read


def render_work_shifts(state: PageState) -> None:
    journal = None
    users = {}
    username = _username(state)
    saved = state.shift_filters
    period, previous_period, date_from, date_to = _saved_dates(saved, date.today())
    offset = saved.get("offset", 0)
    if type(offset) is not int or not 0 <= offset < 2**63 or offset % 50:
        offset = 0
    total = 0
    busy = False
    action_buttons = {}
    admin = can_manage_shifts(state.current_user)
    managed_orgs = {}
    sort_by = []
    initializing = True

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
            "open": status is not None, "edit": status is not None,
            "batch": multiple and can_change and same_scope,
            "submitted": can_change and states == {"draft"}, "delete": can_change and same_scope,
            "approved": can_change and states <= {"draft", "submitted"}, "history": status is not None,
            "attachments": status is not None, "comments": manager and status is not None,
            "waybill": status is not None and row.get("entry_type", "vehicle") == "vehicle",
            "print": status is not None,
            "draft": can_change and states <= {"submitted", "approved"},
        }
        for key, button in action_buttons.items():
            if key == "batch":
                button.set_visibility(multiple)
            elif key in ("open", "edit", "history", "attachments", "comments", "waybill", "print"):
                button.set_visibility(not multiple)
            button.set_enabled(not busy and allowed[key])
        if admin:
            action_buttons["delete"].set_text("Удалить выбранные" if multiple else "Удалить смену")
        scope_hint.set_visibility(multiple and can_change and not same_scope)
        selection_bar.set_visibility(bool(rows))
        selected_total.set_text(f"Выбрано: {len(rows)} · Работа: {sum(r['work_minutes'] for r in rows) / 60:g} ч · "
                                f"Ремонт: {sum(r['repair_minutes'] for r in rows) / 60:g} ч")

    async def call(method, *args, **kwargs):
        started = time.perf_counter()
        ok = False
        try:
            result = await run.io_bound(method, state.auth_token, *args, **kwargs)
            ok = True
            return result
        finally:
            _log_app_event(state, "shifts", method.__name__, ok=ok,
                           details={"duration_ms": round((time.perf_counter() - started) * 1000)})

    def error(exc):
        if isinstance(exc, (ValueError, PermissionError)):
            message = str(exc)
        else:
            logger.exception("Work shift operation failed")
            message = "Не удалось выполнить операцию. Повторите позже."
        ui.notify(message, type="negative")

    def filters():
        try:
            minutes = _minutes(norm.value)
            if not minutes:
                raise ValueError
        except ValueError:
            raise ValueError("Укажите норму от 1 минуты до 24 часов, например 11 или 11,5.") from None
        return dict(date_from=start.value or "", date_to=end.value or "",
                    sort_by=tuple(sort_by), employee=employee_filter.value or "", status=status_filter.value or "",
                    work_hours=work_hours.value or "", norm_minutes=minutes,
                    waybill_query=(waybill_filter.value or "").strip(),
                    **{key: control.value for key, control in selectors.items()})

    async def choose_period(unit, previous):
        nonlocal period, previous_period, date_from, date_to
        first, last = _journal_period(date.today(), unit, previous=previous)
        period, previous_period = unit, previous
        date_from, date_to = first.isoformat(), last.isoformat()
        start.set_value(date_from)
        end.set_value(date_to)
        await refresh(True)

    async def reset_filters():
        nonlocal period, previous_period, date_from, date_to, initializing
        initializing = True
        try:
            period, previous_period, date_from, date_to = _saved_dates({}, date.today())
            start.set_value(date_from)
            end.set_value(date_to)
            employee_filter.set_value("")
            for control in selectors.values():
                control.set_value(None)
            waybill_filter.set_value("")
            work_hours.set_value("")
            norm.set_value(_DEFAULT_NORM / 60)
            status_filter.set_value("")
            sort_by.clear()
            sort_controls.refresh()
        finally:
            initializing = False
        await refresh(True)

    async def remember(requested):
        nonlocal period, previous_period
        if (requested["date_from"], requested["date_to"]) != (date_from, date_to):
            period, previous_period = "manual", False
        prefs = dict(requested, period=period, previous=previous_period, offset=offset,
                     sort_by=list(requested["sort_by"]))
        if period != "manual":
            del prefs["date_from"], prefs["date_to"]
        if prefs == state.shift_filters or username != _username(state) or table.is_deleted:
            return
        if not state.shift_filters and period == "month_to_date" and not (
            prefs["employee"] or any(prefs[key] is not None for key in selectors) or prefs["status"]
            or prefs["waybill_query"] or prefs["work_hours"] or prefs["norm_minutes"] != _DEFAULT_NORM
            or sort_by or offset
        ):
            return
        try:
            await run.io_bound(_get_auth_db(state).save_settings_section, username=username,
                               section="shifts", settings=prefs)
            if username == _username(state):
                state.shift_filters = prefs
        except Exception:
            logger.exception("Could not save shift filters")
            ui.notify("Фильтры применены, но не сохранены. Повторите обновление.", type="warning")

    def show_active_filters(requested):
        labels = []
        if requested["employee"]:
            labels.append(users.get(requested["employee"], requested["employee"]))
        for key, control in selectors.items():
            if requested[key] is not None:
                labels.append(control.options[requested[key]])
        if requested["status"]:
            labels.append(STATUS_LABELS[requested["status"]])
        if requested["waybill_query"]:
            labels.append("Путевой лист № " + requested["waybill_query"])
        if requested["work_hours"]:
            comparison = {"full": "≥", "partial": "<", "exact": "=", "over": ">"}[requested["work_hours"]]
            hours, minutes = divmod(requested["norm_minutes"], 60)
            threshold = f"{hours} ч" + (f" {minutes} мин" if minutes else "")
            labels.append(f'{_WORK_HOURS[requested["work_hours"]]} (работа {comparison} {threshold})')
        tools.props["caption"] = " · ".join(labels)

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
        await refresh(True)

    @ui.refreshable
    def sort_controls():
        if not sort_by:
            return
        with ui.row().classes("w-full items-center gap-1"):
            ui.label("Сортировка").classes("text-sm")
            for index, field in enumerate(sort_by, 1):
                key = field.removeprefix("-")
                title = column_labels[key]
                with ui.row().classes("items-center gap-0 border rounded"):
                    ui.button(f"{index}. {title}", icon="arrow_downward" if field.startswith("-") else "arrow_upward",
                              on_click=lambda k=key: sort_column(k)).props("flat dense no-caps").tooltip("Изменить направление")
                    ui.button(icon="close", on_click=lambda k=key: sort_column(k, remove=True)).props(
                        f'flat dense round size=sm aria-label="Убрать сортировку: {title}"').tooltip("Убрать из сортировки")
            ui.button(icon="restart_alt", on_click=lambda: sort_column(None)).props(
                'flat dense round aria-label="Сбросить сортировку"').tooltip("Сбросить сортировку")

    def update_employee_options():
        ordered = sorted(users.items(), key=lambda item: item[1].casefold().replace("ё", "е"))
        employee_filter.set_options({"": "Все сотрудники", **dict(ordered)})

    async def refresh(reset=False):
        nonlocal offset, total, busy
        if journal is None or busy or initializing:
            return
        busy = True
        update_actions()
        progress.set_visibility(True)
        if reset:
            offset = 0
        try:
            while True:
                requested = filters()
                result = await call(journal.list, **requested, offset=offset, breakdown=True)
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
                offset = max(0, ((total - 1) // 50) * 50)
            for key, control in selectors.items():
                choices = (dict(result["equipment_options"]) if key == "equipment"
                           else {v: v for v in result[key + "s"]})
                current = requested[key]
                if current is not None:
                    choices.setdefault(current, control.options.get(current, current))
                if "" in choices:
                    choices[""] = _JOURNAL_SELECTORS[key][2]
                control.set_options(choices, value=current)
            groups.rows = [dict(r, key=i, workplace=r["workplace"] or "Без объекта",
                                hours=round(r["work_minutes"] / 60, 2), repair=round(r["repair_minutes"] / 60, 2),
                                breaks=round(r["break_minutes"] / 60, 2)) for i, r in enumerate(result["groups"])]
            groups.pagination = {**groups.pagination, "page": 1}
            groups.update()
            levels = {spec.removeprefix("-"): (i, spec.startswith("-")) for i, spec in enumerate(sort_by, 1)}
            for column in table.columns:
                column["level"], column["reverse"] = levels.get(column["name"], (0, False))
            table.rows = [dict(row, hours=round(row["work_minutes"] / 60, 2),
                               repair=round(row["repair_minutes"] / 60, 2) or "",
                               breaks=round(row["break_minutes"] / 60, 2),
                               status_label=STATUS_LABELS[row["status"]]) for row in result["rows"]]
            table.selected = []
            table.update()
            show_active_filters(requested)
            summary.set_text(f"Смен: {total} · Работа: {result['work_minutes'] / 60:g} ч · "
                             f"Ремонт: {result['repair_minutes'] / 60:g} ч · "
                             f"Перерывы: {result['break_minutes'] / 60:g} ч")
            page_label.set_text(f"{offset + 1 if total else 0}–{min(offset + 50, total)} из {total}")
            previous.set_enabled(offset > 0)
            following.set_enabled(offset + 50 < total)
        except Exception as exc:
            groups.update_rows([])
            table.rows = []
            table.selected = []
            table.update()
            summary.set_text("Журнал недоступен")
            error(exc)
        finally:
            busy = False
            progress.set_visibility(False)
            update_actions()

    def selected():
        rows = selection()
        if len(rows) != 1:
            ui.notify("Выберите одну смену", type="warning")
            return None
        return dict(rows[0])

    async def edit(new=False, *, shift_id=None, expected_revision=None):
        if journal is None:
            return
        row = {}
        try:
            if not new:
                if shift_id is None:
                    selection = selected()
                    if selection is None:
                        return
                    shift_id = selection["id"]
                row = await call(journal.get, shift_id)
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
                ui.label("Новая смена" if new else f"Смена №{row['id']}").classes("text-lg font-semibold")
                if row and row["organization_id"] in managed_orgs:
                    comment_button(journal, call, error, row["organization_id"], "shift", row["id"],
                                   f"Смена №{row['id']} · {row['work_date']} · {row['employee_name']}")
            if row:
                ui.label(shift_signatures(events)).classes("text-sm whitespace-pre-line break-words")
            with ui.element("div").classes("grid grid-cols-1 sm:grid-cols-2 gap-3 w-full").style("max-height: 45vh; overflow-y: auto"):
                inputs = {}
                inputs["entry_type"] = ui.select({"vehicle": "Смена с техникой", "attendance": "Явка без техники"},
                    label="Вид записи", value=row.get("entry_type","vehicle")).classes("w-full")
                if expected_revision is not None:
                    inputs["entry_type"].disable()
                org = ui.select(organizations, label="Организация журнала", value=initial_org).classes("w-full")
                org.set_enabled(new and len(organizations) > 1)
                org.set_visibility(len(organizations) > 1)
                add_actions = {}
                people_options, permits = {}, {}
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

                def picker(key, label, action):
                    field = ui.select({}, label=label, with_input=True,clearable=True).classes("w-full min-w-0")
                    inputs[key] = field

                    def create():
                        scope = org.value
                        if scope not in managed_orgs:
                            return
                        field.run_method("hidePopup")

                        async def added(saved_org, value):
                            if org.value != saved_org:
                                return
                            if key == "employee":
                                people = await call(journal.users, organization_id=saved_org)
                                if org.value == saved_org:
                                    category.value = None
                                    users.update(people)
                                    update_employee_options()
                                    await refresh_people(select=value)
                            else:
                                refs = await call(journal.references)
                                if org.value == saved_org:
                                    references[:] = refs
                                    set_reference(key, value)
                                    pair(key)

                        with editor_card:
                            open_directory_editor(journal, call, {scope: organizations[scope]}, key, added, error,
                                                  references=references, employer_id=employer_id())

                    buttons = []
                    with field.add_slot("append"):
                        buttons.append(ui.button(icon="add", on_click=create).props(
                            f'flat dense round aria-label="{action}"').on("click.stop", js_handler="() => {}").tooltip(action))
                    for slot in ("after-options", "no-option"):
                        with field.add_slot(slot):
                            buttons.append(ui.button(action, icon="add", on_click=create).props("flat no-caps").classes("w-full"))
                    add_actions[key] = buttons
                    return field

                inputs["work_date"] = ui.input("Дата", value=row.get("work_date", date.today().isoformat())).props("type=date")
                picker("organization", "Организация в путевом листе", "Добавить организацию")
                category = ui.select(CATEGORIES, label="Категория сотрудника", clearable=True).classes("w-full")
                picker("employee", "Сотрудник", "Добавить сотрудника")
                inputs["shift_number"] = ui.select({1: "1", 2: "2", 3: "3"}, label="Номер смены", value=row.get("shift_number", 1))
                periods_button = ui.button("Периоды работы", icon="date_range", on_click=employment).props("flat no-caps")
                for key, label, action in (("equipment", "Техника / госномер", "Добавить технику"),
                                           ("workplace", "Объект", "Добавить объект"), ("partner", "Контрагент", "Добавить контрагента")):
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
                repair_row = duration("repair", "Ремонт", row.get("repair_minutes", 0))
                inputs["trip_count"] = ui.number("Рейсы", value=row.get("trip_count") or None,
                                                 min=0, max=9999999, step=1)
                cargo = json.loads(row.get("cargo_lines", "[]"))
                cargo_panel, read_cargo = _cargo_editor(cargo, inputs["trip_count"])
                extra_fields = ui.element("div").classes("col-span-full grid grid-cols-1 sm:grid-cols-2 w-full gap-3")
                split = ui.label().classes("col-span-full text-sm whitespace-pre-line")
                for k,label in (("time_from","Начало смены"),("time_to","Окончание смены")):
                    inputs[k] = ui.input(label, value=row.get(k,"")).props("type=time")
            with ui.expansion("Замена по назначению", icon="swap_horiz",
                              value=bool(row.get("assigned_equipment") or row.get("assigned_employee"))).classes("w-full") as substitution:
                inputs["assigned_employee"] = ui.select({}, label="Первоначально назначен",with_input=True,clearable=True).classes("w-full")
                inputs["assigned_equipment"] = ui.select([], label="Первоначально назначенная техника",with_input=True,clearable=True).classes("w-full")
            refresh_rates, work_lines = shift_work_editor(journal, call, org, inputs, row, error)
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
                    clashes = await call(journal.conflict_preview,organization_id=org.value,shift_id=row.get("id"),**values)
                    if version == checks and dialog.value:
                        warning.set_text("Пересечение смен: " + clashes)
                        warning.set_visibility(bool(clashes))
                except ValueError:
                    pass  # The save action validates incomplete dates and times.

            for key in ("employee","assigned_employee","equipment","assigned_equipment","work_date","shift_number","time_from","time_to"):
                inputs[key].on_value_change(check_overlap)
            inputs["comment"] = ui.textarea("Комментарий для печати и выгрузки", value=row.get("comment", "")).classes("w-full").props("maxlength=2000 rows=2")

            async def save():
                save_button.disable()
                try:
                    if not org.value or not inputs["organization"].value:
                        raise ValueError("Выберите организацию")
                    if not inputs["employee"].value:
                        raise ValueError("Выберите фактического исполнителя")
                    values = {key: field.value for key, field in inputs.items()}
                    if org.value in managed_orgs:
                        values["cargo"] = read_cargo()
                    times = read_time()
                    values.update(hours=times.pop("work") / 60, repair_hours=times.pop("repair") / 60,
                                  extra_minutes={k: v for k, v in times.items() if v})
                    saved = await call(journal.save, dict(values, organization_id=org.value, work_lines=work_lines()),
                                       shift_id=row.get("id"), revision=row.get("revision"), require_equipment_category=True)
                    dialog.submit(saved)
                    await refresh()
                    ui.notify("Смена сохранена", type="positive")
                except Exception as exc:
                    error(exc)
                finally:
                    save_button.enable()

            with ui.row().classes("w-full justify-end"):
                ui.button("Отмена", on_click=dialog.close).props("flat")
                save_button = ui.button("Сохранить" if admin else "Сохранить и отправить", icon="save", on_click=save)
            def set_reference(key, value):
                field = inputs[key]
                options = {r["name"] for r in references if r["organization_id"] == org.value and r["kind"] == key}
                if key == "organization" and org.value:
                    if not options:
                        options.add(organizations[org.value])
                    if not value and len(options) == 1:
                        value = next(iter(options))
                if value:
                    options.add(value)
                field.set_options(sorted(options), value=value)
                field.set_enabled(bool(org.value) and (key != "organization" or org.value == "default" or len(options)>1))
                if key == "equipment":
                    assigned = inputs["assigned_equipment"]
                    current = assigned.value or row.get("assigned_equipment") or None
                    assigned.set_options(sorted(options | ({current} if current else set())), value=current)

            def set_entry_type():
                vehicle = inputs["entry_type"].value == "vehicle"
                repair_row.set_visibility(vehicle)
                inputs["trip_count"].set_visibility(vehicle)
                cargo_panel.set_visibility(vehicle and org.value in managed_orgs)
                if not vehicle:
                    for field in clock["repair"]:
                        field.value = 0
                    inputs["trip_count"].value = None
                split_hours()
                for key in ("equipment","assigned_equipment","waybill_number"):
                    inputs[key].set_visibility(vehicle)
                    if not vehicle:
                        inputs[key].set_value("" if key=="waybill_number" else None)

            def pair(prefer="employee"):
                nonlocal pairing
                if pairing:
                    return
                pairing = True
                try:
                    driver, machine = inputs["employee"],inputs["equipment"]
                    who,which = driver.value,machine.value
                    opts = {k:v for k,v in people_options.items() if not category.value or category.value in permits.get(k,())}
                    vehicle = inputs["entry_type"].value=="vehicle"
                    eqs = {r["name"]:r for r in references if r["kind"]=="equipment" and r["organization_id"]==org.value
                           and r["equipment_category"] and r["licence_kind"] and r["licence_mark"]}
                    historic = not new and inputs["work_date"].value == row["work_date"] and inputs["organization"].value == row["organization"]
                    if historic and row["equipment"]:
                        eqs.setdefault(row["equipment"],{})
                    def allowed(person,name):
                        if historic and (person,name)==(row["employee"],row["equipment"]):
                            return True
                        r = eqs.get(name)
                        rights = permits.get(person,())
                        return bool(r and r["equipment_category"] in rights and r["licence_kind"]+":"+r["licence_mark"] in rights)
                    who = who if who in opts else None
                    which = which if vehicle and which in eqs else None
                    if who and which and not allowed(who,which):
                        if prefer=="equipment" and org.value in managed_orgs:
                            who=None
                        else:
                            which=None
                    possible_people = {k:v for k,v in opts.items() if not which or allowed(k,which)}
                    possible_eqs = sorted(k for k in eqs if not who or allowed(who,k))
                    if driver.options!=possible_people or driver.value!=who:
                        driver.set_options(possible_people,value=who)
                    if machine.options!=possible_eqs or machine.value!=which:
                        machine.set_options(possible_eqs,value=which)
                    empty_roster = org.value and inputs["organization"].value and inputs["work_date"].value and not people_options
                    msg = ("На дату смены в организации нет доступных сотрудников." if empty_roster else
                           "Нет сотрудников с подходящими допусками на дату смены." if which and not possible_people else
                           "Нет подходящей техники. Проверьте допуски сотрудника и требования в карточке техники." if who and not possible_eqs else "")
                    no_match.set_text(msg)
                    no_match.set_visibility(bool(empty_roster or (vehicle and msg)))
                finally:
                    pairing = False

            roster_version = 0

            def roster_context():
                return org.value, inputs["organization"].value, inputs["work_date"].value

            async def refresh_people(*, select=None, initial=False):
                nonlocal pairing, roster_version
                roster_version += 1
                version = roster_version
                scope, company, day = context = roster_context()
                manager = scope in managed_orgs
                ready = bool(scope and company and day)
                save_button.disable()
                driver, substitute = inputs["employee"], inputs["assigned_employee"]
                driver.disable()
                substitute.disable()
                periods_button.set_visibility(manager and employer_id() is not None)
                try:
                    people = await call(journal.users, organization_id=scope, organization=company, work_date=day) if ready else {}
                    marks = await call(journal.qualifications, scope, work_date=day) if ready else {}
                except Exception as exc:
                    if version == roster_version:
                        error(exc)
                    return
                if version != roster_version or context != roster_context():
                    return
                if select and ready and select not in people:
                    ui.notify("Сотрудник недоступен на дату смены в выбранной организации.", type="warning")
                current = row.get("employee") if initial else (select or driver.value)
                if not manager:
                    current = (state.current_user or {}).get("username")
                assigned = row.get("assigned_employee") if initial else substitute.value
                assigned_people = dict(people)
                if row and (scope, company, day) == (row["organization_id"], row["organization"], row["work_date"]):
                    people.setdefault(row["employee"], row["employee_name"] + " (архив)")
                    if row["assigned_employee"]:
                        assigned_people.setdefault(row["assigned_employee"], row["assigned_employee_name"] + " (архив)")
                people_options.clear()
                people_options.update(people)
                permits.clear()
                permits.update(marks)
                pairing = True
                try:
                    driver.set_options(people, value=current if current in people else None)
                    substitute.set_options(assigned_people, value=assigned if assigned in assigned_people else None)
                    driver.set_enabled(manager and ready)
                    substitute.set_enabled(manager and ready)
                finally:
                    pairing = False
                pair()
                save_button.set_text("Сохранить" if manager else "Сохранить и отправить")
                save_button.set_enabled(ready)

            category.on_value_change(lambda:pair())
            inputs["employee"].on_value_change(lambda:pair("employee"))
            inputs["equipment"].on_value_change(lambda:pair("equipment"))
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
                rules.update(original)
                extra_fields.clear()
                for code in list(clock):
                    if code not in ("work", "repair"):
                        del clock[code]
                with extra_fields:
                    for code, kind in rules.items():
                        if code not in ("work", "repair"):
                            duration(code, kind["label"], kind.get("minutes", 0))
                for kind, buttons in add_actions.items():
                    for button in buttons:
                        button.set_visibility(manager and (kind != "organization" or selected_org == "default"))
                pairing=True
                category.set_visibility(manager)
                category.value = None
                substitution.set_visibility(manager or bool(row.get("assigned_employee") or row.get("assigned_equipment")))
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

    async def change(action):
        rows = selection()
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
                    ui.label(f"№{row['id']} · {row['work_date']} · {row['employee_name']} · {row['equipment']} · "
                             f"путевой лист {row['waybill_number'] or '—'} · "
                             f"{row['workplace']} · {row['hours']} ч").classes("break-words")
                    if row.get("conflict"):
                        ui.label(f"Пересечения: {row['conflict']}").classes("text-negative")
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
                    for label, key in (("Сотрудник", "employee_name"), ("Номер смены", "shift_number"),
                                       ("Техника", "equipment"), ("Госномер", "registration_number"),
                                       ("Организация", "organization"), ("Контрагент", "partner"),
                                       ("Объект", "workplace"), ("Путевой лист", "waybill_number"),
                                       ("Назначенный сотрудник", "assigned_employee_name"),
                                       ("Назначенная техника", "assigned_equipment"), ("Начало", "time_from"),
                                       ("Окончание", "time_to"), ("Рейсы", "trips"), ("Другие виды", "extra_time")):
                        if row.get(key):
                            with ui.column().classes("min-w-0 gap-0"):
                                ui.label(label).classes("rag-meta")
                                ui.label(str(row[key])).classes("break-words w-full")
                ui.separator()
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
        if journal is None or not export_button.enabled:
            return
        title, media_type = _EXPORT_FORMATS[file_format]
        export_button.disable()
        preparing = ui.notification(f"Готовим {title}…", spinner=True, timeout=None, position="top")
        try:
            requested = filters()
            content = await call(journal.export_journal, file_format, **requested)
            if not export_button.is_deleted and username == _username(state):
                name = f"shifts-{requested['date_from']}-{requested['date_to']}.{file_format}"
                ui.download(content, name, media_type=media_type)
        except Exception as exc:
            error(exc)
        finally:
            preparing.dismiss()
            if not export_button.is_deleted:
                export_button.enable()

    async def paginate(delta):
        nonlocal offset
        if busy:
            return
        offset = max(0, offset + delta * 50)
        await refresh()

    financial = can_use_payroll(state.current_user)
    if not can_use_shifts(state.current_user):
        if financial:
            async def payroll_only():
                nonlocal journal
                try:
                    if journal is None:
                        journal = await load_shift_journal(state)
                    await open_payroll(journal, call, error)
                except Exception as exc:
                    error(exc)

            ui.label("Зарплата").classes("text-xl font-semibold")
            ui.button("Расчёт за месяц", icon="payments", on_click=payroll_only)
        return

    with ui.column().classes("rag-shift-view w-full min-w-0 gap-2") as shift_view:
        with ui.row().classes("w-full items-center gap-2"):
            ui.label("Смены и путевые листы").classes("text-xl font-semibold mr-auto")
            with ui.row().classes("items-center gap-2"):
                start = ui.input("С", value=date_from).props("type=date dense outlined stack-label")
                end = ui.input("По", value=date_to).props("type=date dense outlined stack-label")
                for field in (start, end):
                    field.classes("w-36").on("keydown.enter", lambda: refresh(True))
            with ui.row().classes("items-center gap-1"):
                with ui.button("Период", icon="date_range").props("outline no-caps data-rag-local"):
                    with ui.menu().props("auto-close"):
                        with ui.grid(columns=2).classes("gap-1 p-2").style("width:min(360px, 96vw)"):
                            for unit, current, previous in _JOURNAL_PERIODS:
                                for prev, label in ((False, current), (True, previous)):
                                    ui.button(label, on_click=lambda u=unit, p=prev: choose_period(u, p)).props("flat dense no-caps")
                ui.button(icon="refresh", on_click=lambda: refresh(True)).props(
                    'flat round aria-label="Применить фильтры"').tooltip("Применить фильтры")
            if admin:
                trash_button = ui.button("Корзина", icon="delete_outline",
                    on_click=lambda: show_shift_trash(journal, call, managed_orgs, refresh, error)).props("flat no-caps")
                trash_button.disable()
            new_button = ui.button("Новая смена", icon="add", on_click=lambda: edit(new=True)).props(
                "no-caps data-rag-usage=shifts.create")
            new_button.disable()
        with ui.expansion("Фильтры и действия", icon="tune").props("dense").classes("w-full") as tools:
            with ui.element("div").classes("grid w-full gap-2").style(
                    "grid-template-columns: repeat(auto-fit,minmax(min(100%, 290px),1fr))"):
                employee_filter = ui.select(
                    {}, label="Сотрудник", with_input=True, clearable=True, on_change=lambda: refresh(True),
                ).props('dense outlined stack-label placeholder="Все сотрудники" behavior=menu').classes("min-w-0")
                with employee_filter.add_slot("prepend"):
                    ui.icon("search").tooltip("Поиск по фамилии, имени или отчеству")
                with employee_filter.add_slot("no-option"):
                    ui.label("Сотрудник не найден").classes("px-4 py-2 text-sm")
                employee_filter.set_visibility(admin)
                selectors = {}
                for key, (title, placeholder, _) in _JOURNAL_SELECTORS.items():
                    selectors[key] = ui.select({}, label=title, with_input=True, clearable=True,
                                               on_change=lambda: refresh(True)).props(
                        f'dense outlined stack-label placeholder="{placeholder}" behavior=menu').classes("min-w-0")
                status_filter = ui.select({"": "Все статусы", **STATUS_LABELS}, value="", label="Статус",
                                          on_change=lambda: refresh(True)).props("dense outlined").classes("min-w-0")
                waybill_filter = ui.input("№ путевого листа", placeholder="Номер или его часть").props(
                    "dense outlined stack-label clearable maxlength=200").classes("min-w-0")
                with ui.row().classes("items-center gap-2 flex-nowrap min-w-0"):
                    work_hours = ui.select(_WORK_HOURS, value="", label="Рабочее время",
                                           on_change=lambda: refresh(True)).props("dense outlined").classes("grow min-w-0")
                    norm = ui.number("Норма, ч", value=_DEFAULT_NORM / 60, min=1 / 60, max=24, step=0.5).props(
                        "dense outlined").classes("w-24 shrink-0")
                    norm.tooltip("Полная смена — от указанного числа часов работы. Ремонт и перерывы не учитываются.")
                for field in (waybill_filter, norm):
                    field.on("keydown.enter", lambda: refresh(True))
                    field.on("change", lambda: refresh(True))
                waybill_filter.on("clear", lambda: refresh(True))
            with ui.row().classes("w-full items-center gap-1"):
                ui.button("Применить", icon="filter_alt", on_click=lambda: refresh(True)).props("outline no-caps")
                ui.button("Сбросить фильтры", icon="filter_alt_off", on_click=reset_filters).props("flat no-caps")
            with ui.row().classes("w-full items-center gap-1"):
                library_button = ui.button("Бланки путевых листов", icon="library_books",
                                           on_click=lambda: show_waybill_library(journal, call, managed_orgs, error)).props("flat no-caps")
                library_button.disable()
                if admin:
                    registers_button = ui.button("Реестры путевых листов", icon="summarize",
                                                 on_click=lambda: show_waybill_registers(
                                                     journal, call, managed_orgs, error, edit, refresh, (start.value or "")[:7])).props("flat no-caps")
                    registers_button.disable()
                    manage_button = ui.button("Управление", icon="manage_accounts",
                                              on_click=lambda: show_shift_administration(state, journal)).props("flat no-caps")
                    sheet_button = ui.button("Табель", icon="calendar_month",
                                             on_click=lambda: show_month_sheet(journal, call, error)).props("flat no-caps")
                    manage_button.disable()
                    sheet_button.disable()
                if financial:
                    payroll_button = ui.button("Расчёт за месяц", icon="payments",
                                               on_click=lambda: open_payroll(journal, call, error)).props("flat no-caps")
                    payroll_button.disable()
                with ui.button("Выгрузить", icon="download").props(
                        "flat no-caps icon-right=arrow_drop_down data-rag-local") as export_button:
                    with ui.menu().props("auto-close"):
                        for ext, (label, _) in _EXPORT_FORMATS.items():
                            ui.menu_item(label, on_click=lambda fmt=ext: export(fmt))
                export_button.disable()
        summary = ui.label("Загрузка журнала...").classes("text-sm")
        progress = ui.linear_progress().props("indeterminate").classes("w-full")
        with ui.expansion("Часы по объектам и сотрудникам", icon="table_chart").props("dense").classes("w-full"):
            groups = ui.table(columns=[dict(name=k, field=k, label=label, align=align) for k, label, align in (
                ("workplace", "Объект", "left"), ("employee_name", "Сотрудник", "left"),
                ("count", "Смен", "right"), ("hours", "Работа, ч", "right"),
                ("repair", "Ремонт, ч", "right"), ("breaks", "Перерывы, ч", "right"))],
                rows=[], row_key="key", pagination=10).props("flat dense wrap-cells").classes("w-full")
        columns = [dict(name=key, field=key, label=label, align="left", width=width) for key, label, width in (
            ("work_date", "Дата", 90), ("status_label", "Статус", 108), ("shift_number", "Смена", 74),
            ("employee_name", "Сотрудник", 128), ("organization", "Организация", 112),
            ("equipment", "Техника", 106), ("workplace", "Объект", 108), ("partner", "Контрагент", 134),
            ("waybill_number", "Путевой лист", 115), ("hours", "Работа, ч", 90), ("repair", "Ремонт, ч", 91),
            ("extra_time", "Другие виды, ч:мин", 144), ("trips", "Рейсы", 74), ("tonnes", "Груз, т", 75),
            ("unloaded_tonnes", "Выгрузка, т", 112), ("breaks", "Перерывы", 110), ("conflict", "Пересечения", 135))]
        column_labels = {c["name"]: c["label"] for c in columns}
        if isinstance(saved.get("sort_by"), list):
            for spec in saved["sort_by"]:
                key = spec.removeprefix("-") if isinstance(spec, str) else None
                if key in column_labels and key not in sort_by and "-" + key not in sort_by:
                    sort_by.append(spec)
        sort_controls()
        table = ui.table(columns=columns, rows=[], row_key="id", selection="multiple",
                         on_select=update_actions).classes("rag-shift-journal w-full max-w-full").props(
                             'flat bordered wrap-cells hide-selected-banner no-data-label="Нет смен за выбранный период"')
        table.style(f"--journal-width: {48 + sum(c['width'] for c in columns)}px")
        table.add_slot("header-cell", """
            <q-th :props="props" class="text-left" :style="{width: props.col.width + 'px'}">
              <q-btn dense flat no-caps no-wrap class="rag-shift-sort" :class="{ordered: props.col.level}"
                :aria-label="'Сортировать: ' + props.col.label"
                @click.stop="$parent.$emit('ordercolumn', props.col.name)">
                <span>{{ props.col.label }}</span>
                <span class="rag-shift-order" aria-hidden="true">
                  <q-icon size="15px" :name="props.col.level ? (props.col.reverse ? 'arrow_downward' : 'arrow_upward') : 'unfold_more'" />
                  <strong v-if="props.col.level">{{ props.col.level }}</strong>
                </span>
                <q-tooltip>{{ props.col.level ? 'Изменить направление' : 'Добавить в сортировку' }}</q-tooltip>
              </q-btn>
            </q-th>""")
        table.on("ordercolumn", lambda event: sort_column(event.args))
        table.add_slot("body-cell-work_date", """
            <q-td :props="props">
              <button type="button" class="text-primary cursor-pointer hover:underline" data-rag-local
                      :aria-label="'Открыть смену №' + props.row.id"
                      @click.stop="$parent.$emit('openshift', props.row.id)">{{ props.value }}
                <q-tooltip>Открыть карточку смены</q-tooltip>
              </button>
            </q-td>""")
        table.add_slot("body-cell-waybill_number", """
            <q-td :props="props">
              <button v-if="props.row.entry_type === 'vehicle'" type="button" data-rag-local
                      class="text-primary cursor-pointer hover:underline"
                      :aria-label="'Открыть путевой лист ' + (props.value || ('смены №' + props.row.id))"
                      @click.stop="$parent.$emit('openwaybill', props.row.id)">{{ props.value || 'Оформить' }}</button>
            </q-td>""")
        table.on("openshift", lambda event: open_record(event.args))
        table.on("openwaybill", lambda event: open_record(event.args, waybill=True))
        table.on("rowDblclick", lambda event: open_record(event.args),
                 js_handler="(event, row) => {if (!event.target.closest('button,.q-checkbox')) emit(row.id)}")
        table.add_slot('body-cell-status_label', '''
            <q-td :props="props"><q-badge :color="props.row.status === 'approved' ? 'positive' : 'negative'"
            :label="props.row.status_label" />
            <q-badge v-if="props.row.review_required" color="amber" text-color="black" label="Проверить">
              <q-tooltip>Замечания в комментариях смены</q-tooltip>
            </q-badge>
            <q-badge v-else-if="props.row.hr_review" outline color="grey" label="Кадры">
              <q-tooltip>Нет периода работы у указанного работодателя</q-tooltip>
            </q-badge></q-td>''')
        table.add_slot("body-cell-conflict", """<q-td :props="props"><q-badge v-if="props.row.conflict"
            color="negative" :label="props.row.conflict" /></q-td>""")
        with ui.row().classes("rag-shift-selection flex-wrap items-center gap-1").props(
                'role=region aria-label="Действия с выбранными сменами"') as selection_bar:
            # Keep the last row and paginator reachable even when actions wrap onto more lines.
            ui.element("q-resize-observer").props(":debounce=0").on("resize", js_handler=f"""
                ({{height}}) => document.getElementById('c{shift_view.id}')?.style
                    .setProperty('--shift-selection-height', height + 'px')
            """)
            with ui.row().classes("w-full items-center gap-2"):
                selected_total = ui.label().classes("text-sm font-semibold mr-auto")
                scope_hint = ui.label("Для правки и удаления выберите смены одной организации.").classes("text-sm")
                ui.button("Снять выделение", icon="close", on_click=clear_selection).classes("rag-shift-clear").props(
                    'flat dense no-caps data-rag-local aria-label="Снять выделение"')
            action_buttons["open"] = ui.button("Открыть смену", icon="open_in_new", on_click=open_selected).props("outline no-caps")
            action_buttons["edit"] = ui.button("Изменить смену", icon="edit", on_click=lambda: edit()).props("no-caps")
            if admin:
                action_buttons["batch"] = ui.button("Изменить выбранные", icon="edit",
                    on_click=lambda: show_batch_edit(journal, call, selection(), refresh, error)).props("no-caps")
                action_buttons["delete"] = ui.button("Удалить смену", icon="delete_outline", color="negative",
                    on_click=lambda: change("delete")).props("outline no-caps")
                action_buttons["comments"] = ui.button("Комментарии", icon="forum", on_click=comments).props(
                    'flat no-caps aria-label="Комментарии к смене"')
                action_buttons["submitted"] = ui.button("На проверку", icon="send", on_click=lambda: change("submitted")).props("flat")
                action_buttons["approved"] = ui.button("Подтвердить", icon="check", on_click=lambda: change("approved")).props("flat")
                action_buttons["draft"] = ui.button("В черновик", icon="undo", on_click=lambda: change("draft")).props("flat")
            action_buttons["history"] = ui.button(icon="history", on_click=history).props('flat aria-label="История изменений"').tooltip("История изменений")
            action_buttons["attachments"] = ui.button("Фото и сканы", icon="attach_file", on_click=attachments).props("flat")
            action_buttons["waybill"] = ui.button("Оформить путевой лист", icon="description", on_click=issue_waybill).props("flat")
            action_buttons["print"] = ui.button(icon="print",on_click=print_card).props('flat aria-label="Версия для печати"').tooltip("Скачать карточку для печати")
            update_actions()
        with ui.row().classes("w-full items-center justify-end"):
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
            if financial:
                payroll_button.enable()
            users = await call(journal.users)
            managed_orgs = await call(journal.organizations, manage=True)
            library_button.enable()
            export_button.enable()
            if admin:
                registers_button.set_enabled(bool(managed_orgs))
                trash_button.set_enabled(bool(managed_orgs))
                manage_button.set_enabled(bool(managed_orgs))
                sheet_button.set_enabled(bool(managed_orgs))
            update_employee_options()
            employee = saved.get("employee")
            if admin and isinstance(employee, str) and employee in users:
                employee_filter.set_value(employee)
            for key, control in selectors.items():
                choice = saved.get(key)
                if isinstance(choice, str) and len(choice) <= 200:
                    control.set_options({choice: choice or _JOURNAL_SELECTORS[key][2]}, value=choice)
            if isinstance(saved.get("waybill_query"), str):
                waybill_filter.set_value(saved["waybill_query"][:200])
            if isinstance(saved.get("work_hours"), str) and saved["work_hours"] in _WORK_HOURS:
                work_hours.set_value(saved["work_hours"])
            minutes = saved.get("norm_minutes")
            if type(minutes) is int and 1 <= minutes <= 1440:
                norm.set_value(minutes / 60)
            status = saved.get("status")
            if isinstance(status, str) and status in STATUS_LABELS:
                status_filter.set_value(status)
            initializing = False
            new_button.enable()
            await refresh()
        except Exception as exc:
            progress.set_visibility(False)
            summary.set_text("Журнал недоступен")
            error(exc)

    ui.timer(0, initialize, once=True)
