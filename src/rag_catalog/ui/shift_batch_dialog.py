"""Review a scoped set of shift changes before committing it as one operation."""

from collections import Counter
from datetime import date

from nicegui import ui

from rag_catalog.core.work_shifts import MAX_SHIFT_BATCH

_FIELDS = {
    "partner": ("Контрагент", "Новый контрагент"),
    "workplace": ("Объект", "Новый объект"),
    "equipment": ("Техника / госномер", "Новая техника"),
    "employee": ("Сотрудник", "Новый сотрудник"),
}


def _options(scope, references, people):
    names = Counter(people.values())
    options = {key: {} for key in _FIELDS}
    options["employee"] = {key: name if names[name] == 1 else f"{name} ({key})"
                           for key, name in people.items()}
    for item in references:
        key = item["kind"]
        if item["organization_id"] != scope or item.get("archived") or key not in ("partner", "workplace", "equipment"):
            continue
        if key == "equipment" and not all(item.get(k) for k in ("equipment_category", "licence_kind", "licence_mark")):
            continue
        alias = item.get("working_name") if key == "equipment" else None
        options[key][item["name"]] = f'{alias} · {item["name"]}' if alias else item["name"]
    return {key: dict(sorted(values.items(), key=lambda pair: pair[1].casefold())) for key, values in options.items()}


def _current(row, key):
    return (row.get("employee_name") if key == "employee" else row.get(key)) or "Не указано"


def _affected(rows, changes):
    return [row for row in rows if any(row.get(key) != value for key, value in changes.items())]


async def show_batch_edit(journal, call, rows, refresh, report):
    rows = [dict(row) for row in rows]
    if not 1 <= len(rows) <= MAX_SHIFT_BATCH or len({r["id"] for r in rows}) != len(rows):
        report(ValueError(f"Выберите от 1 до {MAX_SHIFT_BATCH} разных смен."))
        return
    scope = rows[0]["organization_id"]
    if any(row["organization_id"] != scope for row in rows):
        report(ValueError("Выберите смены одной организации журнала."))
        return
    selections = [(row["id"], row["revision"]) for row in rows]
    try:
        managed = await call(journal.organizations, manage=True)
        if scope not in managed:
            raise PermissionError("Изменять выбранные смены может диспетчер организации.")
        references = await call(journal.references)
        people = await call(journal.users, organization_id=scope)
        options = _options(scope, references, people)
    except Exception as exc:
        report(exc)
        return

    has_attendance = any(row.get("entry_type") == "attendance" for row in rows)
    checks, fields = {}, {}
    reviewed = {}
    saving = False

    def proposed():
        return {key: fields[key].value for key in _FIELDS if checks[key].enabled and checks[key].value}

    def valid(changes):
        return all(value in options[key] and value.strip() for key, value in changes.items())

    def update():
        changes = proposed()
        for key, field in fields.items():
            field.set_visibility(key in changes)
        complete = valid(changes)
        count = len(_affected(rows, changes)) if complete else 0
        if not changes:
            text = "Отметьте только те поля, которые нужно заменить."
        elif not complete:
            text = "Выберите новое значение для каждого отмеченного поля."
        else:
            text = f"Смен с отличиями: {count} из {len(rows)}" if count else "Значения уже совпадают во всех сменах."
        hint.set_text(text)
        check_button.set_enabled(bool(count))
        permits.set_visibility(bool({"equipment", "employee"}.intersection(changes)))

    def back():
        if saving:
            return
        reviewed.clear()
        preview.set_visibility(False)
        editor.set_visibility(True)
        update()

    def review():
        changes = proposed()
        if saving or reviewed or not changes or not valid(changes):
            return
        affected = _affected(rows, changes)
        if not affected:
            return
        reviewed.update(changes)
        editor.set_visibility(False)
        preview.set_visibility(True)
        details.clear()
        with details:
            ui.label(f"Изменится смен: {len(affected)} из {len(rows)}").classes("font-semibold")
            approved = sum(row["status"] == "approved" for row in affected)
            if approved:
                ui.label(f"Подтверждённых смен вернётся на проверку: {approved}").classes("text-warning")
            ui.label("В истории каждой правки сохранятся ваше имя и время изменения.").classes("text-sm")
            with ui.column().classes("w-full gap-2 overflow-auto").style("max-height: 42vh"):
                for row in affected:
                    with ui.column().classes("w-full gap-1 border-t pt-2 break-words"):
                        day = date.fromisoformat(row["work_date"]).strftime("%d.%m.%Y")
                        ui.label(f"№{row['id']} · {day} · {row['employee_name']}").classes("font-medium")
                        for key, value in changes.items():
                            if row.get(key) != value:
                                ui.label(f"{_FIELDS[key][0]}: {_current(row, key)} → {options[key][value]}").classes("text-sm")

    async def save():
        nonlocal saving
        if saving or not reviewed:
            return
        saving = True
        confirm.disable()
        modify.disable()
        dialog.props("persistent")
        try:
            changed = await call(journal.batch_edit, selections, dict(reviewed))
        except Exception as exc:
            saving = False
            dialog.props(remove="persistent")
            confirm.enable()
            modify.enable()
            back()
            report(exc)
            return
        dialog.close()
        ui.notify(f"Изменено смен: {len(changed)}", type="positive")
        await refresh()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-xl gap-3").style("background: var(--rag-surface-strong)"):
        ui.label("Изменить выбранные смены").classes("text-lg font-semibold")
        ui.label(f"{managed[scope]} · Выбрано смен: {len(rows)}").classes("text-sm")
        with ui.column().classes("w-full gap-3") as editor:
            hint = ui.label().classes("text-sm")
            for key, (title, label) in _FIELDS.items():
                values = {row.get(key) for row in rows}
                current = _current(rows[0], key) if len(values) == 1 else f"Разные значения ({len(values)})"
                with ui.row().classes("w-full items-center gap-2"):
                    checks[key] = ui.checkbox(title, on_change=update).props("dense")
                    ui.label(current).classes("text-sm text-grey-7 break-words")
                if key == "equipment" and has_attendance:
                    checks[key].disable()
                    ui.label("В выборке есть явки без техники. Для замены техники исключите их.").classes("text-sm")
                elif not options[key]:
                    checks[key].disable()
                    ui.label("В справочнике нет доступных вариантов.").classes("text-sm")
                fields[key] = ui.select(options[key], label=label, with_input=True, clearable=True,
                                        on_change=update).props("dense outlined behavior=menu").classes("w-full")
                with fields[key].add_slot("no-option"):
                    ui.label("Нет совпадений").classes("px-3 py-2 text-sm")
            permits = ui.label("При сохранении проверим периоды работы и допуски на даты смен. "
                               "Если есть ошибка, не изменится ни одна смена.").classes("text-sm")
            with ui.row().classes("w-full justify-end gap-2"):
                ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
                check_button = ui.button("Проверить изменения", on_click=review).props("no-caps")
        with ui.column().classes("w-full gap-3") as preview:
            details = ui.column().classes("w-full gap-2")
            with ui.row().classes("w-full justify-end gap-2"):
                modify = ui.button("Назад", on_click=back).props("flat no-caps")
                confirm = ui.button("Подтвердить изменения", on_click=save).props("no-caps")
        back()
    dialog.open()
