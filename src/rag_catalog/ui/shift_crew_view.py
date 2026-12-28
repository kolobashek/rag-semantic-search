"""Confirm crew rental for selected draft waybills without changing who worked."""

from collections import defaultdict
from datetime import date

from nicegui import ui


def show_rental_mismatch(row, *, on_draft=None, on_bind=None):
    """Offer the existing single-shift confirmation or preview, never a direct write."""
    notice = row["rental_mismatch"]
    kind = notice["kind"]
    submitted = row["status"] == "submitted"
    next_step = on_draft if submitted else on_bind

    async def proceed():
        dialog.close()
        await next_step()

    messages = {
        "missing": "В смене нет привязки к действующей аренде с экипажем.",
        "changed": "Для этой машины и водителя действует другая аренда.",
        "inactive": "Сохранённая аренда не подходит для этой смены.",
    }
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg gap-3").style("background:var(--rag-surface-strong)"):
        ui.label("Проверить аренду").classes("text-lg font-semibold")
        ui.label(f'Смена №{row["id"]} · {date.fromisoformat(row["work_date"]):%d.%m.%Y}').classes("text-sm")
        with ui.column().classes("w-full gap-2"):
            for label, value in (
                ("Водитель в путевом листе", row["assigned_employee_name"] or row["employee_name"]),
                ("Техника", row["equipment"]),
                ("Организация в путевом листе", row["organization"]),
                ("Арендодатель", notice["provider"]),
            ):
                if value:
                    with ui.column().classes("w-full gap-0"):
                        ui.label(label).classes("text-xs").style("color:var(--rag-muted)")
                        ui.label(value).classes("font-medium break-words max-w-full")
        ui.label(messages[kind] + " Подтверждение заблокировано.").classes("font-medium")
        if kind == "inactive" or not notice["provider"]:
            ui.label("В «Справочниках» откройте «Техника» → «Аренда с экипажем». "
                     "Сверьте назначение и периоды работы водителя на дату смены. "
                     "Затем проверьте данные в карточке смены и сохраните её.")
        elif submitted:
            ui.label("Если данные верны, верните смену в черновик. Затем выберите «Привязать аренду», "
                     "проверьте арендодателя и подтвердите смену.")
        else:
            ui.label("Если данные верны, привяжите аренду к черновику, затем подтвердите смену.")
        with ui.row().classes("w-full justify-end gap-2"):
            ui.button("Закрыть", on_click=dialog.close).props("flat no-caps")
            if next_step and kind != "inactive" and notice["provider"]:
                ui.button("В черновик" if submitted else "Привязать аренду", on_click=proceed).props("no-caps")
    dialog.open()


async def show_crew_rental(journal, call, rows, refresh, error):
    versions = [(r["id"], r["revision"]) for r in rows]
    try:
        entries = await call(journal.rental_preview, versions)
    except Exception as exc:
        error(exc)
        return
    providers = {k: v for k, v in entries[0]["providers"].items()
                 if all(k in item["providers"] for item in entries)}
    if not providers:
        ui.notify("У водителей разные работодатели. Выберите смены одного арендодателя.", type="warning")
        return
    groups, warnings = defaultdict(list), defaultdict(list)
    for item in entries:
        groups[item["organization"], item["equipment"], item["driver"]].append(str(item["id"]))
        for reason in item["issues"]:
            warnings[reason].append(str(item["id"]))

    async def apply():
        confirm.disable()
        try:
            result = await call(journal.bind_rental, versions, provider.value)
        except Exception as exc:
            error(exc)
            confirm.enable()
            return
        dialog.close()
        ui.notify(f'Обновлено черновиков: {len(result["changed"])}. Осталось проверить: {result["review"]}.',
                  type="warning" if result["review"] else "positive")
        await refresh()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-2xl").style("background:var(--rag-surface-strong)"):
        ui.label(f"Аренда с экипажем · смен: {len(entries)}").classes("text-lg font-semibold")
        provider = ui.select(providers, label="Арендодатель", value=next(iter(providers)) if len(providers) == 1
                             else None).classes("w-full")
        with ui.column().classes("w-full gap-2 overflow-auto").style("max-height:46vh"):
            for (issuer, machine, driver), ids in groups.items():
                with ui.column().classes("w-full gap-1 border-b pb-2"):
                    ui.label(f"{issuer} · {machine}").classes("font-semibold break-words")
                    ui.label(f"{driver} · смены № {', '.join(ids)}").classes("break-words")
            for warning, ids in warnings.items():
                ui.label(f"До подтверждения: {warning}. Смены № {', '.join(ids)}").classes("text-warning break-words")
        ui.label("Привязка действует и для следующих смен этой машины, организации и водителя "
                 "в период работы у арендодателя. Часы, фактический исполнитель и статус не изменятся.").classes("text-sm")
        with ui.row().classes("w-full justify-end"):
            ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
            confirm = ui.button("Привязать", icon="handshake", on_click=apply).props("no-caps")
            confirm.set_enabled(bool(provider.value))
            provider.on_value_change(lambda e: confirm.set_enabled(bool(e.value)))
    dialog.open()
