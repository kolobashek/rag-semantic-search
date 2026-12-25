"""Confirm crew rental for selected draft waybills without changing who worked."""

from collections import defaultdict

from nicegui import ui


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
