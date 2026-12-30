"""Monthly entry of attendance paid per shift, sharing the dispatch journal."""

from pathlib import Path

from nicegui import ui
from nicegui.element import Element

from rag_catalog.core.exit_timesheet import ExitTimesheet

from .salary_employment import add_salary_employer
from .salary_timesheet import _discard_changes
from .shift_pay_reports import short_month


class ExitGrid(Element, component="static/exit_timesheet.js"):
    """Local attendance toggles, filtered totals and explicit batch approval."""


async def show_exit_timesheet(journal, call, report, scope, when):
    service = ExitTimesheet(journal)
    number, selected = 1, None
    dirty, busy, version = False, False, 0
    sheet = await call(service.read, scope, when, number)
    static = Path(__file__).parent / "static"
    for css in ("salary_timesheet.css", "exit_timesheet.css"):
        ui.add_css((static / css).read_text(encoding="utf-8"))

    def controls():
        shifts.set_value(number)
        employer.set_options(sheet["employers"], value=selected)
        choice = sheet["needs_choice"] or selected is not None
        employer.set_visibility(bool(sheet["employers"] and choice))
        add_employer.set_visibility(choice)

    def display():
        nonlocal version, dirty
        dirty = False
        version += 1
        grid._props["sheet"] = dict(token=version, shift=number, days=sheet["days"],
                                    rows=sheet["rows"], employers=sheet["employers"])
        grid.update()

    def loading(value):
        nonlocal busy
        busy = value
        for control in (shifts, employer, add_employer, reload_sheet, close):
            control.set_enabled(not value)
        grid._props["loading"] = value
        grid.update()

    async def navigate(*, leave=False, create=False):
        nonlocal number, selected, sheet
        if busy:
            return
        target, choice = shifts.value, employer.value
        loading(True)
        try:
            if dirty and not await _discard_changes("Несохранённые отметки выходов будут потеряны. Продолжить?"):
                return
            if leave:
                dialog.submit(True)
                return
            if create:
                new = await add_salary_employer(service.payroll, call, report, scope)
                if not new:
                    return
                choice = new["id"]
            sheet = await call(service.read, scope, when, target, employer_id=choice)
            number, selected = target, choice
            display()
        except Exception as exc:
            report(exc)
        finally:
            controls()
            loading(False)

    async def change():
        if (shifts.value, employer.value) != (number, selected):
            await navigate()

    async def save(event):
        nonlocal sheet, dirty
        payload = event.args
        if busy or not isinstance(payload, dict) or payload.get("token") != version:
            grid.run_method("fail", "Табель изменился. Проверьте номер смены и организацию.")
            return
        loading(True)
        saved = False
        try:
            count = await call(service.save, scope, when, number, payload.get("changes"),
                               approve=payload.get("approve"), employer_id=selected)
            saved, dirty = True, False
            ui.notify(f"Сохранено записей — {count}", type="positive")
            sheet = await call(service.read, scope, when, number, employer_id=selected)
            controls()
            display()
        except Exception as exc:
            report(exc)
            if saved:
                grid.run_method("fail", "Выходы сохранены. Обновите табель, чтобы увидеть изменения.", True)
            else:
                grid.run_method("fail", str(exc) if isinstance(exc, (ValueError, PermissionError)) else
                                "Не удалось сохранить выходы. Проверьте таблицу.")
        finally:
            loading(False)

    def edited(event):
        nonlocal dirty
        dirty = bool(event.args.get("count"))

    with ui.dialog().props("persistent maximized") as dialog, ui.card().classes(
            "w-full h-full flex flex-col flex-nowrap gap-2 p-3 overflow-auto"):
        with ui.row().classes("w-full items-center gap-2 shrink-0"):
            ui.label(f"Выходы за месяц · {short_month(when)}").classes("rag-page-title grow")
            close = ui.button("Закрыть", icon="close", on_click=lambda: navigate(leave=True)).props("flat dense no-caps")
        with ui.row().classes("w-full items-center gap-2 shrink-0"):
            shifts = ui.toggle({n: f"Смена {n}" for n in (1, 2, 3)}, value=number).props(
                "dense no-caps").classes("rag-exit-shifts")
            employer = ui.select({}, label="Организация явки").props("dense clearable").classes("w-56")
            employer.tooltip("Для сотрудников без оформления или с несколькими работодателями. Трудоустройство не меняется.")
            add_employer = ui.button(icon="add_business", on_click=lambda: navigate(create=True)).props(
                'flat dense aria-label="Добавить организацию"').tooltip("Добавить организацию")
            reload_sheet = ui.button(icon="refresh", on_click=navigate).props(
                'flat dense round aria-label="Обновить табель"').tooltip("Обновить табель")
        grid = ExitGrid()
        grid.on("save", save)
        grid.on("dirty", edited)
        controls()
        display()
        shifts.on_value_change(change)
        employer.on_value_change(change)
    await dialog
    dialog.delete()
