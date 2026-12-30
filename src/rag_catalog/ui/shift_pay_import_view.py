"""Private preview before recording previously transferred amounts from 1C."""

from nicegui import ui

from rag_catalog.core.shift_payroll import DEFAULT_TYPES

from .list_table import ListTable
from .shift_pay_reports import rub, short_month


class _PaymentTable(ListTable):
    """Keep checked keys on the server. Quasar only receives the current page."""

    def __init__(self, **kwargs):
        self.marked = set()
        super().__init__(**kwargs)

    def chosen(self):
        return [r for r in self.filtered_rows if r["id"] in self.marked]

    def mark(self, keys):
        self.marked = set(keys)
        self._sync_page()

    def _sync_page(self):
        # A filter may narrow the selection. Clearing it must never add hidden payments.
        self.marked.intersection_update(r["id"] for r in self.filtered_rows)
        self.selected = [r for r in self.props["rows"] if r["id"] in self.marked]
        self.update()

    def _show_page(self, *, keep=False):
        self.selected = []
        super()._show_page(keep=keep)
        self._sync_page()

    def _selection_changed(self):
        super()._selection_changed()
        self.marked.difference_update(r["id"] for r in self.props["rows"])
        self.marked.update(r["id"] for r in self.selected)


async def _confirm_partial(rows, chosen):
    amount = sum(r["cents"] for r in chosen)
    remaining = sum(r["cents"] for r in rows) - amount
    with ui.dialog() as prompt, ui.card().classes("w-full max-w-md"):
        ui.label("Учесть часть выплат?").classes("text-lg font-semibold")
        ui.label(f"Выбрано {len(chosen)} из {len(rows)} на сумму {rub(amount)} ₽.")
        ui.label(f"Останется без зачёта {len(rows) - len(chosen)} на сумму {rub(remaining)} ₽.").classes("text-warning")
        with ui.row().classes("w-full justify-end"):
            ui.button("Вернуться к выбору", on_click=lambda: prompt.submit(False)).props("flat no-caps")
            ui.button("Учесть выбранные", on_click=lambda: prompt.submit(True)).props("no-caps")
    confirmed = await prompt
    prompt.delete()
    return confirmed


def payment_import(service, call, report, scope, month, refresh):
    content = b""
    preview = None
    revision = 0
    saving = False

    def totals():
        chosen = ready.chosen()
        count = len(chosen)
        amount = sum(r["cents"] for r in chosen)
        total = len(ready.rows)
        available = len(ready.filtered_rows)
        choose_all.set_text(f"Выбрать все {available}" + (" по фильтру" if available < total else ""))
        choose_all.set_enabled(not saving and count < available)
        clear.set_enabled(not saving and bool(count))
        summary.set_text(f"Выбрано {count} из {total} · вычесть {rub(amount)} ₽")
        note = f"Останется без зачёта {total - count}"
        if available < total:
            note += f" · фильтром скрыто {total - available}"
        partial.set_text(note)
        partial.set_visibility(count < total)
        apply.set_enabled(bool(count and preview and upload.enabled and not saving))

    def mark_all(checked):
        ready.mark((r["id"] for r in ready.filtered_rows) if checked else ())
        totals()

    async def check(*, preserve=False):
        nonlocal preview, revision
        previous = ready.marked.copy() if preserve and preview is not None else None
        select_new = previous is None or len(previous) == len(ready.filtered_rows)
        revision += 1
        request = revision
        preview = None
        ready.selected = []
        ready.rows = []
        skipped.rows = []
        if not preserve:
            ready.reset_filters()
        skipped.reset_filters()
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
            info.set_text(f'{result["employer"]} · {short_month(month)} · к зачёту: {len(accepted)} · пропущено: {len(excluded)}')
            warnings.set_text(" · ".join(result["warnings"]))
            ready.rows = accepted
            ready.mark((r["id"] for r in ready.filtered_rows) if select_new else previous)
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
        nonlocal saving
        chosen = ready.chosen()
        if saving or not preview or not chosen:
            return
        saving = True
        request = revision
        totals()
        try:
            if len(chosen) < len(ready.rows) and not await _confirm_partial(ready.rows, chosen):
                return
            if modal.is_deleted or revision != request or chosen != ready.chosen():
                return
            writs.disable()
            upload.disable()
            selected = [(r["row"], r["kind"]) for r in chosen]
            count = await call(service.import_payments, scope, month, content, include_writs=writs.value,
                               expected=preview, selected=selected)
            modal.close()
            ui.notify(f"Учтено операций из 1С: {count}", type="positive")
            await refresh()
        except Exception as exc:
            report(exc)
            if not modal.is_deleted:
                await check(preserve=True)
        finally:
            saving = False
            if not modal.is_deleted:
                writs.enable()
                upload.enable()
                totals()

    with ui.dialog() as modal, ui.card().classes("w-full max-w-5xl"):
        with ui.row().classes("rag-page-heading"):
            ui.label(f"Выплаты из 1С · {short_month(month)}").classes("rag-page-title")
            with ui.row().classes("rag-page-actions"):
                ui.button("Отмена", on_click=modal.close).props("flat no-caps")
        with ui.row().classes("rag-page-tools"):
            upload = ui.upload(label="Анализ зарплаты по сотрудникам · XLSX", auto_upload=True,
                               max_file_size=4 * 1024 * 1024, on_upload=uploaded,
                               on_rejected=rejected, max_files=1
                               ).props('accept=".xlsx"').classes("max-w-full")
            upload.on("removed", reset, js_handler="() => emit()")
            writs = ui.checkbox("Включить исполнительные листы", on_change=lambda: check(preserve=True))
        info = ui.label().classes("font-medium")
        warnings = ui.label().classes("text-warning")
        cols = [dict(name=k, field=k, label=v, align="right" if k == "amount" else "left") for k, v in (
            ("row", "Строка 1С"), ("name", "Сотрудник"), ("label", "Выплата"), ("amount", "Сумма, ₽"))]
        with ui.expansion("Не будут вычтены", icon="info").classes("w-full") as skipped_group:
            skipped = ListTable(columns=cols + [dict(name="reason", field="reason", label="Причина", align="left")],
                                rows=[], row_key="id", pagination=10).props("flat wrap-cells").classes("w-full")
        skipped_group.set_visibility(False)
        ready = _PaymentTable(columns=cols, rows=[], row_key="id", pagination=10, selection="multiple",
                              on_select=totals).props("flat wrap-cells").classes("w-full")
        ready.on_filter_change(totals)
        with ui.row().classes("rag-page-tools sticky bottom-0 z-10"):
            with ui.column().classes("mr-auto gap-0").props("role=status"):
                summary = ui.label().classes("font-medium")
                partial = ui.label().classes("text-warning text-sm")
            choose_all = ui.button("Выбрать все", icon="select_all", on_click=lambda: mark_all(True)).props("outline no-caps")
            choose_all.tooltip("Отметить все строки по текущим фильтрам на всех страницах")
            clear = ui.button("Снять выбор", icon="deselect", on_click=lambda: mark_all(False)).props("flat no-caps")
            apply = ui.button("Учесть в расчёте", icon="check", on_click=save).props("no-caps")
            totals()
    modal.on("hide", modal.delete)
    modal.open()
