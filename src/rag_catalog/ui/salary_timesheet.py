"""Weekly and monthly journal of actual work for salaried employees."""

import calendar
from datetime import date, timedelta
from pathlib import Path

from nicegui import ui
from nicegui.element import Element

from rag_catalog.core.salary_timesheet import SalaryTimesheet
from rag_catalog.core.shift_payroll import period

from .salary_employment import add_salary_employer, edit_salary_employment
from .shift_pay_reports import short_date


class SalaryGrid(Element, component="static/salary_timesheet.js"):
    """Keep edits, keyboard navigation and totals local until explicit submission."""


async def _discard_changes(message="Введённые часы будут потеряны. Продолжить?"):
    with ui.dialog() as prompt, ui.card():
        ui.label("Несохранённые изменения").classes("text-lg")
        ui.label(message)
        with ui.row().classes("w-full justify-end"):
            ui.button("Вернуться к табелю", on_click=lambda: prompt.submit(False)).props("flat no-caps")
            ui.button("Отменить изменения", on_click=lambda: prompt.submit(True)).props("no-caps color=negative")
    result = await prompt
    prompt.delete()
    return result


async def show_salary_timesheet(journal, call, report, scope, when):
    service = SalaryTimesheet(journal)
    anchor = date.today() if str(date.today())[:7] == when else period(when)
    mode, selected = "month", None
    dirty, busy, version = False, False, 0
    sheet = await call(service.read, scope, str(anchor), mode)
    ui.add_css((Path(__file__).parent / "static/salary_timesheet.css").read_text(encoding="utf-8"))

    def controls():
        toggle.set_value(mode)
        month.set_value(str(anchor)[:7])
        month.set_visibility(mode == "month")
        day.set_value(str(anchor))
        day.set_visibility(mode == "week")
        span.set_visibility(mode == "week")
        span.set_text(f'{short_date(sheet["days"][0])} – {short_date(sheet["days"][-1])}')
        employer.set_options(sheet["employers"], value=selected)
        employer.set_visibility(bool(sheet["employers"] and sheet["needs_choice"]))
        add_employer.set_visibility(sheet["needs_choice"])

    def display():
        nonlocal version, dirty
        dirty = False
        version += 1
        grid._props["sheet"] = dict(token=version, days=sheet["days"], rows=sheet["rows"], employers=sheet["employers"],
                                    can_edit_employment=sheet["can_edit_employment"])
        grid.update()

    def loading(value):
        nonlocal busy
        busy = value
        for control in (toggle, month, day, prev, following, employer, add_employer, reload_sheet, close):
            control.set_enabled(not value)
        grid._props["loading"] = value
        grid.update()

    async def navigate(*, new_day=None, new_mode=None, choice=..., employee=None, leave=False, create=False):
        nonlocal anchor, mode, selected, sheet
        if busy:
            return
        loading(True)
        try:
            if dirty and not await _discard_changes():
                return
            if leave:
                dialog.submit(True)
                return
            if employee:
                if not await edit_salary_employment(journal, call, report, scope, employee, str(anchor)[:7]):
                    return
            if create:
                new = await add_salary_employer(service.payroll, call, report, scope)
                if not new:
                    return
                choice = new["id"]
            target = new_day or anchor
            view = new_mode or mode
            fallback = selected if choice is ... else choice
            sheet = await call(service.read, scope, str(target), view, employer_id=fallback)
            anchor, mode, selected = target, view, fallback
            display()
        except Exception as exc:
            report(exc)
        finally:
            controls()
            loading(False)

    async def change():
        if busy:
            return
        try:
            if toggle.value != mode:
                await navigate(new_mode=toggle.value)
            elif employer.value != selected:
                await navigate(choice=employer.value)
            elif mode == "month" and month.value != str(anchor)[:7]:
                await navigate(new_day=period(month.value))
            elif mode == "week" and day.value != str(anchor):
                await navigate(new_day=date.fromisoformat(day.value))
        except (ValueError, TypeError):
            controls()
            ui.notify("Проверьте выбранную дату", type="warning")

    async def step(direction):
        try:
            if mode == "week":
                target = anchor + timedelta(days=direction * 7)
            else:
                first = anchor.replace(day=1)
                offset = -1 if direction < 0 else calendar.monthrange(first.year, first.month)[1]
                target = (first + timedelta(days=offset)).replace(day=1)
            await navigate(new_day=target)
        except OverflowError:
            ui.notify("Выберите другой период", type="warning")

    async def save(event):
        nonlocal sheet, dirty
        payload = event.args
        if busy or not isinstance(payload, dict) or payload.get("token") != version:
            grid.run_method("fail", "Табель изменился. Проверьте период")
            return
        loading(True)
        try:
            count = await call(service.save, scope, str(anchor), mode, payload.get("changes"),
                               approve=payload.get("approve"), employer_id=selected)
            dirty = False
            ui.notify(f"Сохранено записей — {count}", type="positive")
            sheet = await call(service.read, scope, str(anchor), mode, employer_id=selected)
            controls()
            display()
        except Exception as exc:
            report(exc)
            grid.run_method("fail", str(exc) if isinstance(exc, (ValueError, PermissionError)) else
                            "Не удалось обновить табель. Проверьте сохранённые часы.")
        finally:
            loading(False)

    def edited(event):
        nonlocal dirty
        dirty = bool(event.args.get("count"))

    with ui.dialog().props("persistent maximized") as dialog, ui.card().classes(
            "w-full h-full flex flex-col flex-nowrap gap-2 p-3 overflow-auto"):
        with ui.row().classes("w-full items-center gap-2 shrink-0"):
            ui.label("Табель окладников").classes("rag-page-title grow")
            close = ui.button("Закрыть", icon="close", on_click=lambda: navigate(leave=True)).props("flat no-caps")
        ui.label("Здесь только сотрудники на окладе. Все способы оплаты видны в «Предварительном расчёте». "
                 "Для оплаты за смену нажмите «Отметить выходы» рядом с кнопкой «Табель».").classes("rag-meta shrink-0")
        with ui.row().classes("w-full items-center gap-2 shrink-0"):
            toggle = ui.toggle({"month": "Месяц", "week": "Неделя"}, value=mode).props("dense no-caps")
            with ui.row().classes("items-center flex-nowrap gap-1"):
                prev = ui.button(icon="chevron_left", on_click=lambda: step(-1)).props("dense flat round").tooltip(
                    "Предыдущий период")
                month = ui.input("Расчётный месяц").props("type=month stack-label dense").classes("w-44")
                day = ui.input("День недели").props("type=date stack-label dense").classes("w-40")
                following = ui.button(icon="chevron_right", on_click=lambda: step(1)).props("dense flat round").tooltip(
                    "Следующий период")
            span = ui.label().classes("rag-meta")
            employer = ui.select({}, label="Организация явки").props("dense clearable").classes("w-52")
            employer.tooltip("Для сотрудников без оформления или с несколькими работодателями. Трудоустройство не меняется.")
            add_employer = ui.button(icon="add_business", on_click=lambda: navigate(create=True)).props(
                'flat dense aria-label="Добавить организацию"').tooltip("Добавить организацию")
            reload_sheet = ui.button(icon="refresh", on_click=lambda: navigate()).props("flat dense round").tooltip(
                "Обновить табель")
        grid = SalaryGrid()
        grid.on("save", save)
        grid.on("dirty", edited)
        grid.on("employment", lambda e: navigate(employee=e.args["employee"]))
        controls()
        display()
        for control in (toggle, month, day, employer):
            control.on_value_change(change)
    await dialog
    dialog.delete()
