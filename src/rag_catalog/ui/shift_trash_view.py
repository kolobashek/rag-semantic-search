"""Manager review of deleted shifts and explicit replacement of exact duplicates."""

import json
from datetime import datetime

from nicegui import ui

from rag_catalog.core.shift_trash import RETENTION_DAYS, ShiftTrash
from rag_catalog.core.work_shifts import STATUS_LABELS

from .list_table import ListTable


def _when(value):
    return datetime.fromisoformat(value).astimezone().strftime("%Y-%m-%d %H:%M")


def _describe(row):
    return (f"№{row['id']} · {row['work_date']} · смена {row['shift_number']} · "
            f"{row['employee_name']} · {row['equipment'] or 'Без техники'}")


def _comparison_values(row):
    def duration(minutes):
        return f"{minutes // 60}:{minutes % 60:02}"

    result = {
        "Дата": row["work_date"],
        "Смена": row["shift_number"],
        "Сотрудник": row["employee_name"],
        "Техника": row["equipment"],
        "Путевой лист": row["waybill_number"],
        "Статус": STATUS_LABELS[row["status"]],
        "Организация": row["organization"],
        "Контрагент": row["partner"],
        "Объект": row["workplace"],
        "Госномер": row["registration_number"],
        "Сотрудник по назначению": row["assigned_employee_name"],
        "Техника по назначению": row["assigned_equipment"],
        "Назначенный госномер": row["assigned_registration_number"],
        "Начало": row["time_from"],
        "Окончание": row["time_to"],
        "Работа": duration(row["work_minutes"]),
        "Ремонт": duration(row["repair_minutes"]),
        "Перерывы": duration(row["break_minutes"]),
        "Другие виды": row["extra_time"],
        "Рейсы": row["trips"],
        "Работы": "\n".join(f"{line['work']} · {line['quantity']} {line['unit']}"
                            for line in json.loads(row["work_lines"])),
        "Груз": "\n".join(f"ТН {line['number']} · {line['kg']} кг · выгрузка {line.get('unloaded_kg') or '—'}"
                          for line in json.loads(row["cargo_lines"])),
        "Комментарий": row["comment"],
    }
    return {key: str(value) if value not in (None, "") else "—" for key, value in result.items()}


def _show_comparison(pair):
    old, active = pair["removed"], pair["active"]
    ui.label(_describe(old)).classes("font-semibold break-words")
    left, right = _comparison_values(active), _comparison_values(old)
    with ui.element("div").classes("w-full text-sm"):
        def line(label, first, second, *, different=False):
            classes = "grid w-full gap-2 p-2 border-b items-start"
            with ui.element("div").classes(classes).style(
                "grid-template-columns: 1fr 1.25fr 1.25fr; overflow-wrap:anywhere; border-color:var(--rag-border);"
                + ("background:color-mix(in srgb,var(--rag-accent) 12%,transparent)" if different else "")
            ):
                ui.label(label).classes("font-semibold" if different else "rag-meta")
                for value in (first, second):
                    ui.label(value).classes("whitespace-pre-line" + (" font-semibold" if different else ""))

        line("Поле", f"Действующая №{active['id']}", f"Из корзины №{old['id']}")
        changed = [key for key in left if left[key] != right[key]]
        if not changed:
            ui.label("Поля смен совпадают. У записей разные номера и своя история.").classes("p-2")
        for key in changed:
            line(key, left[key], right[key], different=True)
        with ui.expansion("Совпадающие поля").props("dense").classes("w-full"):
            for key in left:
                if key not in changed:
                    line(key, left[key], right[key])


async def _confirm_restore(rows, conflicts):
    duplicates = [p for p in conflicts if not p.get("overlap")]
    choices = {}

    def update():
        count = len(duplicates) + sum(bool(toggle.value) for _, toggle in choices.values())
        confirm.set_text("Заменить и восстановить" if count else "Восстановить")
        notice.set_text(f"В журнал вернётся смен: {len(rows)}. " + (
            f"В корзину на {RETENTION_DAYS} дней перейдёт действующих смен: {count}."
            if count else "Все действующие смены останутся в журнале."))

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-3xl").style("background:var(--rag-surface-strong)"):
        ui.label("Сравнение смен" if conflicts else "Восстановление смен").classes("text-lg font-semibold")
        if duplicates:
            ui.label(f"Полных дублей: {len(duplicates)}. Совпадают сотрудник, дата, номер смены и техника. "
                     "Чтобы вернуть удалённую смену, нужно заменить действующую.")
        with ui.column().classes("w-full gap-3 overflow-y-auto").style("max-height:50vh"):
            for pair in conflicts:
                active = pair["active"]
                if pair.get("overlap"):
                    ui.label(f"Пересечение по времени ({pair['overlap']}). Можно оставить обе смены.").classes("font-semibold")
                _show_comparison(pair)
                if pair.get("overlap") and active["id"] not in choices:
                    toggle = ui.checkbox(f"Переместить действующую смену №{active['id']} в корзину", on_change=update)
                    choices[active["id"]] = (active["revision"], toggle)
            others = [r for r in rows if not any(r['id'] == p['removed']['id'] for p in conflicts)]
            if others and conflicts:
                ui.label("Без конфликтов").classes("font-semibold")
            for row in others:
                ui.label(_describe(row)).classes("break-words")
        notice = ui.label()
        with ui.row().classes("w-full justify-end gap-2"):
            ui.button("Оставить как есть" if conflicts else "Отмена", on_click=dialog.close).props("flat no-caps")
            confirm = ui.button("Восстановить", on_click=lambda: dialog.submit(True)).props("no-caps")
        update()
    if not await dialog:
        return None
    return [(key, revision, bool(toggle.value)) for key, (revision, toggle) in choices.items()]


async def show_shift_trash(journal, call, managed_orgs, refresh, report):
    trash = ShiftTrash(journal)
    busy = False

    def selected():
        ids = {row["id"] for row in table.selected}
        return [row for row in table.rows if row["id"] in ids]

    def actions():
        restore.set_enabled(not busy and bool(selected()))

    async def load():
        nonlocal busy
        if busy:
            return
        busy = True
        actions()
        for control in (organization, search, find):
            control.disable()
        try:
            rows = await call(trash.summary, organization_id=organization.value, query=search.value or "")
            table.update_rows([dict(row, by=row["deleted_by_name"] or row["deleted_by"] or "—",
                                    removed=_when(row["deleted_at"]), until=_when(row["expires_at"]))
                               for row in rows])
        except Exception as exc:
            table.update_rows([])
            report(exc)
        finally:
            busy = False
            for control in (organization, search, find):
                control.enable()
            actions()

    async def recover():
        nonlocal busy
        rows = selected()
        if busy or not rows:
            return
        busy = True
        actions()
        versions = [(r["id"], r["revision"]) for r in rows]
        try:
            collisions = await call(trash.compare, versions, include_overlaps=True)
            choices = await _confirm_restore(rows, collisions)
            if choices is None:
                return
            replace = [(p["active"]["id"], p["active"]["revision"]) for p in collisions if not p.get("overlap")]
            restored = await call(trash.restore, versions, replace=replace, overlap_choices=choices)
            ui.notify(f"Восстановлено смен: {len(restored)}. Проверьте период в журнале.", type="positive")
        except Exception as exc:
            report(exc)
        finally:
            busy = False
            actions()
        await load()
        await refresh()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-6xl").style("background:var(--rag-surface-strong)"):
        with ui.row().classes("rag-page-heading"):
            ui.label("Корзина смен и путевых листов").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
        ui.label(f"Восстановление доступно {RETENTION_DAYS} дней с момента удаления. Показаны все периоды.")
        with ui.row().classes("rag-page-tools"):
            organization = ui.select(managed_orgs, label="Организация журнала", value=next(iter(managed_orgs)),
                                     on_change=lambda: load()).props("outlined dense")
            organization.set_visibility(len(managed_orgs) > 1)
            search = ui.input("Сотрудник, техника, объект или номер путевого листа").props("outlined dense clearable").classes("grow")
            search.on("keydown.enter", lambda: load())
            find = ui.button("Найти", icon="search", on_click=lambda: load()).props("flat no-caps")
        columns = [dict(name=k, field=k, label=label, align="left") for k, label in (
            ("work_date", "Дата"), ("waybill_number", "Путевой лист"), ("employee_name", "Сотрудник"),
            ("equipment", "Техника"), ("workplace", "Объект"), ("by", "Кто удалил"),
            ("removed", "Удалено"), ("until", "Восстановить до"))]
        table = ListTable(columns=columns, rows=[], pagination=50, row_key="id", selection="multiple", on_select=actions).props(
            'dense flat bordered wrap-cells hide-selected-banner no-data-label="Нет записей"').classes("w-full max-w-full").style("max-height:50vh")
        with table.selection_bar():
            restore = ui.button("Восстановить выбранные", icon="restore", on_click=recover).props("no-caps")
            restore.disable()
        table.on_edit(recover)
    dialog.open()
    await load()
