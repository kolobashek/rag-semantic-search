"""An employee's calculation through a chosen date, separate from recording money already paid."""

import calendar
from datetime import date
from uuid import uuid4

from nicegui import ui

from .shift_pay_reports import method_label, render, rub, short_date, short_month

CHANNELS = {"cash": "Наличными", "card": "На карту"}


def _dates(person, month, today):
    first = date.fromisoformat(month + "-01")
    last = first.replace(day=calendar.monthrange(first.year, first.month)[1])
    recorded = [r["dismissed_on"] for r in person["employment_periods"]
                if (r["dismissed_on"] or "")[:7] == month]
    return str(first), str(last), max(recorded, default=str(max(first, min(today, last))))


def _summary(sheet, key):
    p = sheet["people"][key]
    work = [method_label(p), f'Подтверждено записей {sheet["approved_count"]}']
    if p["minutes"]:
        work.append(f'{p["minutes"]/60:g} ч')
    work.extend(f'{item["label"]} {item["minutes"]/60:g} ч' for item in p["other_time"].values() if item["minutes"])
    if p["exits"]:
        work.append(f'Выходов {p["exits"]}')
    if p["trips"]:
        work.append(f'Рейсов {p["trips"]}')
    ui.label(" · ".join(work)).classes("text-sm")
    excluded = []
    if sheet["pending_count"]:
        excluded.append(f'без подтверждения ({sheet["pending_count"]})')
    if sheet["later_count"]:
        excluded.append(f'после выбранной даты ({sheet["later_count"]})')
    if excluded:
        ui.label("В расчёт не вошли записи " + " и ".join(excluded) + ".").classes("text-warning text-sm")
    with ui.column().classes("w-full gap-1"):
        for label, amount in (("Начислено", p["gross"]),
                              ("Удержания и взносы", p["other_debit"] + p["alimony"] + p["voluntary"]),
                              ("Авансы", p["advance"] + p["card_advance"]),
                              ("Зарплата на карту", p["card_salary"]),
                              ("Выдано наличными", p["paid"]), ("Возвращено", p["returned"])):
            if amount or label == "Начислено":
                with ui.row().classes("w-full gap-1 justify-between"):
                    ui.label(label)
                    ui.label(f"{rub(amount)} ₽" if amount is not None else "—").classes("tabular-nums")
        ui.separator()
        if p["balance"] is None:
            ui.label("Расчёт неполный. Проверьте норму месяца, тарифы и рейсы.").classes("text-warning")
        else:
            with ui.row().classes("w-full justify-between font-semibold text-lg"):
                ui.label("Долг сотрудника" if p["debt"] else "Осталось выдать")
                ui.label(f'{rub(abs(p["balance"]))} ₽').classes("tabular-nums")
    if sheet["later_paid"]:
        ui.label(f'После выбранной даты уже выплачено {rub(sheet["later_paid"])} ₽. '
                 "Эта сумма учтена в остатке.").classes("text-warning text-sm")
    ui.label("Включены все операции за месяц, в том числе без даты. Уже выданные суммы вычтены.").classes(
        "rag-meta text-sm")


async def open_settlement(service, call, report, scope, month, key, person, organization, refresh):
    first, last, initial = _dates(person, month, date.today())
    version = 0

    async def slip(sheet, receipt=None):
        async def current():
            if receipt is not None:
                return await call(service.saved_settlement, scope, month, receipt)
            snapshot = await call(service.settlement_preview, scope, month, key, sheet["cutoff"])
            if snapshot["expected"] != sheet["expected"]:
                raise ValueError("Расчёт изменился. Обновите суммы перед печатью.")
            return snapshot

        async def deliver(download=False):
            try:
                latest = await current()
                if latest.get("payment") != saved.get("payment"):
                    raise ValueError("Статус выплаты изменился. Откройте расчёт заново.")
                if download:
                    html = render(latest, organization, month, employee=key)
                    ui.download.content(html.encode("utf-8"), filename=title + ".html", media_type="text/html")
                else:
                    ui.run_javascript(f"document.getElementById('c{frame.id}')?.contentWindow?.print()")
            except Exception as exc:
                preview.close()
                report(exc)

        try:
            saved = await current()
            if modal.is_deleted:
                return
            title = "Расчёт на " + short_date(saved["cutoff"]) + (f" · выплата №{receipt}" if receipt else "")
            html = render(saved, organization, month, employee=key, preview=True)
            with ui.dialog() as preview, ui.card().classes("w-full max-w-5xl"):
                with ui.row().classes("w-full items-center gap-2"):
                    ui.label(title).classes("text-lg mr-auto")
                    ui.button("Печать", icon="print", on_click=lambda: deliver()).props("no-caps")
                    ui.button("Скачать", icon="download", on_click=lambda: deliver(True)).props("flat no-caps")
                    ui.button("Закрыть", on_click=preview.close).props("flat no-caps")
                frame = ui.element("iframe").classes("w-full bg-white").style("height: 68vh")
                frame.props.update({"title": title, "sandbox": "allow-same-origin allow-modals", "srcdoc": html})
            preview.on("hide", preview.delete)
            preview.open()
        except Exception as exc:
            report(exc)

    def payment(sheet):
        receipt_key = uuid4().hex
        due = sheet["people"][key]["due"]
        saving = False

        async def save():
            nonlocal saving
            if saving or not confirmed.value or not channel.value:
                return
            saving = True
            submit.disable()
            try:
                await call(service.record_settlement, scope, month, key, sheet["cutoff"], paid.value, amount.value,
                           channel=channel.value, expected=sheet["expected"], receipt_key=receipt_key, basis=basis.value)
            except Exception as exc:
                saving = False
                confirmed.set_value(False)
                report(exc)
                return
            editor.close()
            modal.close()
            ui.notify("Выплата учтена в расчёте за " + short_month(month), type="positive")
            await refresh()

        with ui.dialog() as editor, ui.card().classes("w-full max-w-md gap-3"):
            ui.label("Досрочная выплата").classes("text-lg font-semibold")
            ui.label(person["name"]).classes("font-medium")
            ui.label(f'К выдаче на {short_date(sheet["cutoff"])} — {rub(due)} ₽')
            paid = ui.input("Дата выплаты", value=sheet["cutoff"]).props(
                f'type=date min={sheet["cutoff"]} max={date.today()} stack-label').classes("w-full")
            channel = ui.radio(CHANNELS).props("inline")
            amount = ui.input("Фактическая сумма, ₽", value=rub(due)).props("inputmode=decimal").classes("w-full")
            basis = ui.input("Документ / примечание").props(
                'maxlength=300 hint="Будет видно в архивном квитке сотрудника"').classes("w-full")
            ui.label("Запись уменьшит остаток за месяц. Программа не переводит деньги.").classes("rag-meta text-sm")
            confirmed = ui.checkbox("Подтверждаю, что деньги уже выплачены")
            confirmed.bind_enabled_from(channel, "value", backward=bool)
            for field in (paid, channel, amount, basis):
                field.on_value_change(lambda: confirmed.set_value(False))
            with ui.row().classes("w-full justify-end"):
                ui.button("Отмена", on_click=editor.close).props("flat no-caps")
                submit = ui.button("Подтвердить выплату", icon="payments", on_click=save).props("no-caps")
                submit.disable()
                confirmed.on_value_change(lambda: submit.set_enabled(not saving and confirmed.value))
        editor.on("hide", editor.delete)
        editor.open()

    async def load():
        nonlocal version
        version += 1
        request, cutoff = version, day.value
        panel.clear()
        if not cutoff or not first <= cutoff <= last:
            with panel:
                ui.label("Выберите дату в расчётном месяце.").classes("text-warning")
            return
        try:
            sheet = await call(service.settlement_preview, scope, month, key, cutoff)
        except Exception as exc:
            if request == version and not modal.is_deleted:
                report(exc)
            return
        if request != version or modal.is_deleted or cutoff != day.value:
            return
        with panel:
            _summary(sheet, key)
            if sheet["settlements"]:
                ui.label("Записанные выплаты").classes("font-medium")
                for entry in sheet["settlements"]:
                    with ui.row().classes("w-full gap-2 items-center"):
                        state = "Отменено · " if entry["voided"] else ""
                        ui.label(f'{state}{short_date(entry["paid_on"])} · {CHANNELS[entry["channel"]]} · '
                                 f'{rub(entry["cents"])} ₽').classes("mr-auto")
                        ui.button("Квиток №" + str(entry["id"]), icon="receipt_long",
                                  on_click=lambda row=entry: slip(sheet, row["id"])).props("flat dense no-caps")
                ui.label("Для отмены наличной выплаты откройте «Выдачи и возвраты», "
                         "для карты — «Начисления и удержания».").classes("rag-meta text-sm")
            if cutoff > date.today().isoformat():
                ui.label("Будущую выплату записать нельзя.").classes("text-warning text-sm")
            with ui.row().classes("w-full justify-end gap-2"):
                ui.button("Квиток на дату", icon="print", on_click=lambda: slip(sheet)).props("outline no-caps")
                record = ui.button("Записать выплату", icon="payments", on_click=lambda: payment(sheet)).props("no-caps")
                record.set_enabled(bool(sheet["people"][key]["due"]) and cutoff <= date.today().isoformat())

    with ui.dialog() as modal, ui.card().classes("w-full max-w-xl gap-3"):
        with ui.row().classes("w-full items-center"):
            ui.label("Расчёт при увольнении").classes("text-lg font-semibold mr-auto")
            ui.button("Закрыть", on_click=modal.close).props("flat no-caps")
        ui.label(person["name"]).classes("font-medium")
        with ui.row().classes("w-full items-center gap-2"):
            day = ui.input("Дата увольнения", value=initial).props(
                f"type=date min={first} max={last} stack-label").classes("grow")
            day.on_value_change(load)
            ui.button("Обновить", icon="refresh", on_click=load).props("flat no-caps")
        ui.label("Смены с начала месяца по выбранную дату включительно. Кадровые данные не меняются.").classes(
            "rag-meta text-sm")
        panel = ui.column().classes("w-full gap-2")
    modal.on("hide", modal.delete)
    modal.open()
    await load()
