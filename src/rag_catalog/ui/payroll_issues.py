"""Explain missing amounts from the same authorized rows used to calculate pay."""

from nicegui import ui

from .shift_pay_reports import rub, short_date

ESTIMATE_CELL = """
<button v-if="props.row.issue" type="button" data-rag-local class="text-right"
        style="color:var(--rag-action); cursor:pointer; padding:4px 0; line-height:1.35"
        @click.stop="$parent.$emit('payissue', [props.row.employee, props.row.issue.version])">
  <span class="font-semibold underline underline-offset-2">{{ props.row.estimate }}</span>
  <q-icon name="chevron_right" size="16px" />
  <span v-if="props.row.issue.detail" class="block text-xs" style="color:var(--rag-text)">
    {{ props.row.issue.detail }}
  </span>
  <q-tooltip>Почему не рассчитано</q-tooltip>
</button>
<span v-else>{{ props.row.estimate }}</span>
"""


def duration(minutes):
    hours, remainder = divmod(minutes, 60)
    return " ".join(filter(None, (f"{hours} ч" if hours else "", f"{remainder} мин" if remainder else "")))


def payroll_issues(sheet):
    """Keep row identities on the server. Two employees can have the same display name."""
    result = {}

    def add(employee, kind, title, row=None, quantity=""):
        when, documents = "", []
        if row:
            when = f'{short_date(row["day"])} · смена {row["shift_number"]}'
            documents = row.get("documents") or [
                {key: row.get(key, "") for key in ("shift_id", "bill", "equipment", "workplace")}
            ]
        result.setdefault(employee, []).append(dict(
            kind=kind, title=title, when=when, quantity=quantity, documents=documents, row=row))

    for source in ("hourly", "by_trip", "exits"):
        for row in sheet[source]:
            if row["status"] != "approved" or row["amount"] is not None:
                continue
            employee = row["employee"]
            if source == "hourly":
                add(employee, "hour", "Нет тарифа · " + row["label"], row, duration(row["minutes"]))
            elif source == "by_trip":
                if row["trips"] and not row["price"]:
                    add(employee, "trip_rate", "Нет тарифа за рейс", row, f'Рейсов — {row["trips"]}')
                else:
                    add(employee, "trip_count", "Не указаны рейсы", row)
            elif row.get("conflict"):
                add(employee, "conflict", "Разные ставки за смену", row)
            else:
                add(employee, "exit", "Нет ставки за выход", row, "1 выход")
    for reasons in result.values():
        reasons.sort(key=lambda issue: (issue["row"]["day"], issue["row"]["shift_number"],
                                        issue["row"]["shift_id"], issue["title"]))
    if not sheet["norm_id"]:
        for employee, person in sheet["people"].items():
            if person["salary"] and person["due"] is None:
                add(employee, "norm", "Не подтверждена норма месяца")
    return result


def estimate_cell(person, issues, version):
    if not issues:
        return dict(estimate=rub(person["due"]))
    first = issues[0]
    detail = first["when"]
    if len(first["documents"]) == 1:
        detail += f' · №{first["documents"][0]["shift_id"]}'
    if len(issues) > 1:
        detail += f" · ещё {len(issues) - 1}"
    return dict(estimate=first["title"], issue=dict(detail=detail, version=version))


def document_label(doc):
    parts = [f'Запись №{doc["shift_id"]}']
    if doc["bill"]:
        parts.append(f'Путевой №{doc["bill"]}')
    return " · ".join(filter(None, (*parts, doc["equipment"], doc["workplace"])))


async def explain(sheet, employee, issues):
    """Return a choice only. Editing uses the same server-side records as the payroll tabs."""
    paid = {}
    for row in sheet["hourly"]:
        if row["employee"] == employee and row["status"] == "approved" and row["amount"] is not None:
            rate = f'{rub(row["price"] // 60)} ₽/мин' if row["per_minute"] else f'{rub(row["price"])} ₽/ч'
            paid.setdefault(row["shift_id"], []).append(
                f'{row["label"]} · {duration(row["minutes"])} × {rate} = {rub(row["amount"])} ₽')

    with ui.dialog() as dialog, ui.card().classes("w-full gap-3").style("max-width:min(620px,96vw)"):
        with ui.row().classes("w-full items-center gap-2"):
            ui.label("Почему не рассчитано").classes("text-lg font-semibold grow")
            ui.button(icon="close", on_click=dialog.close).props('flat round dense aria-label="Закрыть"')
        ui.label(sheet["people"][employee]["name"]).classes("font-medium")
        if len(issues) > 1:
            ui.label(f"Причин для проверки — {len(issues)}").classes("rag-meta")
        with ui.column().classes("w-full gap-3 overflow-auto flex-nowrap").style("max-height:62dvh"):
            for index, issue in enumerate(issues):
                row, kind = issue["row"], issue["kind"]

                def action(label, code, *, primary=False, i=index):
                    ui.button(label, on_click=lambda: dialog.submit((code, i))).props(
                        "no-caps unelevated" if primary else "no-caps outline")

                ui.separator()
                with ui.column().classes("w-full gap-1 shrink-0").style("overflow-wrap:anywhere"):
                    ui.label(issue["title"]).classes("font-semibold").style("color:var(--rag-danger)")
                    if row:
                        ui.label(" · ".join(filter(None, (issue["when"], issue["quantity"])))).classes("font-medium")
                    for doc in issue["documents"]:
                        ui.label(document_label(doc)).classes("text-sm")
                    if kind == "hour":
                        for item in paid.get(row["shift_id"], []):
                            ui.label("Уже учтено · " + item).classes("rag-meta")
                        time_type = sheet["time_types"].get(row["component"], {})
                        can_create = time_type.get("pay") and not time_type.get("archived")
                        ui.label("Ручная ставка действует только для этой строки." + (
                            " Новый тариф применяется ко всем сменам по его условиям." if can_create else ""
                        )).classes("text-sm")
                        with ui.row().classes("gap-2 mt-1"):
                            action("Указать ставку", "price", primary=True)
                            if can_create:
                                action("Создать тариф", "rate")
                    elif kind == "trip_rate":
                        ui.label("Для этих рейсов нет подходящего тарифа на дату смены.").classes("text-sm")
                        action("Создать тариф за рейс", "rate")
                    elif kind == "trip_count":
                        ui.label("В диспетчерской откройте указанную смену и заполните «Рейсы».").classes("text-sm")
                    elif kind == "exit":
                        ui.label("Проверьте ставку за выход на дату смены. Должность — "
                                 + (row["driver_group_name"] or "не указана")).classes("text-sm")
                        action("Должности", "positions")
                    elif kind == "conflict":
                        ui.label("Проверьте тарифы по технике и объектам. За смену применяется одна ставка.").classes("text-sm")
                        action("Открыть тарифы", "rates")
                    elif kind == "norm":
                        ui.label("Для расчёта оклада подтвердите плановые часы за месяц.").classes("text-sm")
                        action("Норма месяца", "norm")
    choice = await dialog
    dialog.delete()
    return choice
