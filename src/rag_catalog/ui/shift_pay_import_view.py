"""Private preview before recording previously transferred amounts from 1C."""

from nicegui import ui

from rag_catalog.core.shift_payroll import DEFAULT_TYPES

from .shift_pay_reports import rub


def payment_import(service, call, report, scope, month, refresh):
    content = b""
    preview = None
    revision = 0

    def totals():
        count = len(ready.selected)
        amount = sum(r["cents"] for r in ready.selected)
        summary.set_text(f"Выбрано: {count} · вычесть {rub(amount)} ₽")
        apply.set_enabled(bool(count and preview))

    async def check():
        nonlocal preview, revision
        revision += 1
        request = revision
        preview = None
        ready.selected = []
        ready.rows = []
        skipped.rows = []
        ready.update()
        skipped.update()
        skipped_group.set_visibility(False)
        totals()
        info.set_text("")
        warnings.set_text("")
        if not content:
            return
        try:
            result = await call(service.import_payments, scope, month, content, include_writs=writs.value)
            if request != revision or modal.is_deleted:
                return
            preview = result
            accepted, excluded = [], []
            for r in result["rows"]:
                kind = r["kind"]
                label = "Межрасчётная выплата" if kind == "other" else DEFAULT_TYPES[kind][0]
                target = excluded if r["reason"] else accepted
                target.append(dict(id=f'{r["row"]}:{kind}', row=r["row"], name=r["name"], label=label,
                                   kind=kind, amount=rub(r["cents"]), cents=r["cents"], reason=r["reason"]))
            info.set_text(f'{result["employer"]} · {month} · к зачёту: {len(accepted)} · пропущено: {len(excluded)}')
            warnings.set_text(" · ".join(result["warnings"]))
            ready.rows = accepted
            ready.selected = accepted.copy()
            ready.update()
            skipped.rows = excluded
            skipped.update()
            skipped_group.set_visibility(bool(excluded))
            totals()
        except Exception as exc:
            if request == revision:
                report(exc)

    async def uploaded(event):
        nonlocal content
        content = await event.file.read()
        await check()

    async def reset():
        nonlocal content
        content = b""
        await check()

    async def rejected():
        await reset()
        ui.notify("Нужен файл XLSX до 4 МБ", type="warning")

    async def save():
        if not preview or not ready.selected:
            return
        apply.disable()
        writs.disable()
        upload.disable()
        try:
            selected = [(r["row"], r["kind"]) for r in ready.selected]
            count = await call(service.import_payments, scope, month, content, include_writs=writs.value,
                               expected=preview, selected=selected)
            modal.close()
            ui.notify(f"Учтено операций из 1С: {count}", type="positive")
            await refresh()
        except Exception as exc:
            report(exc)
            if not modal.is_deleted:
                writs.enable()
                upload.enable()
                await check()

    with ui.dialog() as modal, ui.card().classes("w-full max-w-5xl"):
        ui.label(f"Выплаты из 1С · {month}").classes("text-lg")
        with ui.row().classes("w-full items-center"):
            upload = ui.upload(label="Анализ зарплаты по сотрудникам · XLSX", auto_upload=True,
                               max_file_size=4 * 1024 * 1024, on_upload=uploaded,
                               on_rejected=rejected, max_files=1
                               ).props('accept=".xlsx"').classes("max-w-full")
            upload.on("removed", reset, js_handler="() => emit()")
            writs = ui.checkbox("Включить исполнительные листы", on_change=check)
        info = ui.label().classes("font-medium")
        warnings = ui.label().classes("text-warning")
        cols = [dict(name=k, field=k, label=v, align="left") for k, v in (
            ("row", "Строка 1С"), ("name", "Сотрудник"), ("label", "Выплата"), ("amount", "Сумма, ₽"))]
        with ui.expansion("Не будут вычтены", icon="info").classes("w-full") as skipped_group:
            skipped = ui.table(columns=cols + [dict(name="reason", field="reason", label="Причина", align="left")],
                               rows=[], row_key="id", pagination=8).props("flat wrap-cells").classes("w-full")
        skipped_group.set_visibility(False)
        ready = ui.table(columns=cols, rows=[], row_key="id", pagination=10, selection="multiple",
                         on_select=totals).props("flat wrap-cells").classes("w-full")
        with ui.row().classes("items-center w-full"):
            summary = ui.label().classes("mr-auto")
            ui.button("Отмена", on_click=modal.close).props("flat")
            apply = ui.button("Учесть в расчёте", icon="check", on_click=save)
            apply.disable()
    modal.on("hide", modal.delete)
    modal.open()
