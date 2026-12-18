"""Monthly estimate and its explicit management operations."""

from datetime import date
from decimal import Decimal, InvalidOperation

from nicegui import ui

from rag_catalog.core.shift_payroll import GROUPS, PAY_METHODS, MonthlyPayroll
from rag_catalog.core.shift_operations import TRIP_WORK, UNITS
from rag_catalog.core import shift_time
from rag_catalog.core.work_shifts import STATUS_LABELS


def rub(cents):
    return "—" if cents is None else f"{Decimal(cents) / 100:.2f}"


def columns(labels):
    return [dict(name=key, field=key, label=label, align="left") for key, label in labels]


async def open_payroll(journal, call, report):
    if journal is None:
        return
    service = MonthlyPayroll(journal)
    organizations = await call(service.organizations)
    data = {}
    version = 0

    async def refresh():
        nonlocal data, version
        version += 1
        request = version
        data = {}
        totals.rows = []
        ledger.rows = []
        hourly.rows = []
        hourly.selected = []
        hourly.update()
        edit_price.disable()
        missing.set_text("")
        tariffs.rows = []
        tariffs.selected = []
        update_rate.disable()
        tariffs.update()
        ledger.selected = []
        totals.update()
        ledger.update()
        remove.disable()
        for b in actions:
            b.disable()
        norm_text.set_text("")
        if not org.value or not month.value:
            return
        try:
            result = await call(service.sheet, org.value, month.value)
            if request != version:
                return
            data = result
            tariffs.rows = [dict(id=-i-1, work=r["work"], target="Сотрудник", unit=UNITS[r["unit"]], price=rub(r["kopecks"]),
                                 since=r["since"], equipment=r["equipment"], workplace=r["workplace"])
                            for i, r in enumerate(data["rates"])]
            tariffs.rows += [
                dict(id=r["id"], work=data["time_types"][r["code"]]["label"],
                     target="Сотрудник" if r["target"] == "pay" else "Заказчик с НДС",
                     unit=shift_time.UNITS[r["unit"]], price=rub(r["kopecks"]), since=r["since"],
                     equipment=r["equipment"], workplace=r["workplace"])
                for r in data["time_rates"]]
            tariffs.update()
            details = [
                dict(id=f"{r['shift_id']}:{r['component']}", day=r["day"], bill=r["bill"],
                     name=r["name"], equipment=r["equipment"], workplace=r["workplace"],
                     kind=r["label"], quantity=f"{r['minutes']} мин" if r["per_minute"] else f"{r['minutes'] / 60:g} ч",
                     status=STATUS_LABELS[r["status"]],
                     price=rub(r["price"] // 60 if r["per_minute"] else r["price"]), amount=rub(r["amount"]),
                     source="Вручную" if r["manual"] else "Личная с " + r["since"] if r["personal"]
                     else "С " + r["since"] if r["since"] else "Нет тарифа")
                for r in data["hourly"]
            ]
            for r in data["by_trip"]:
                details.append(dict(id=f"{r['shift_id']}:trip", day=r["day"], bill=r["bill"],
                                    name=r["name"], equipment=r["equipment"], workplace=r["workplace"],
                                    kind="Рейсы", quantity=str(r["trips"]) if r["trips"] else "Не указаны",
                                    status=STATUS_LABELS[r["status"]], price=rub(r["price"]), amount=rub(r["amount"]),
                                    source=(("Личная с " if r["personal"] else "С ") + r["since"])
                                    if r["price"] else "Нет тарифа за рейс"))
            hourly.rows = sorted(details, key=lambda row: (row["day"], row["name"], row["bill"]))
            hourly.update()
            unpaid = {}
            for r in data["hourly"]:
                if r["price"] is None:
                    unpaid[r["label"]] = unpaid.get(r["label"], 0) + r["minutes"]
            incomplete = sum(not r["trips"] for r in data["by_trip"])
            warnings = []
            if unpaid:
                warnings.append("Без тарифа: " + ", ".join(f"{k} {v / 60:g} ч" for k,v in unpaid.items()))
            if incomplete:
                warnings.append(f"Смен без числа рейсов: {incomplete}")
            missing_rate = sum(r["trips"] for r in data["by_trip"] if not r["price"])
            if missing_rate:
                warnings.append(f"Рейсов без тарифа: {missing_rate}")
            missing.set_text(" · ".join(warnings + ["включая черновики"]) if warnings else "")
            n = sum(data["days"])
            norm_text.set_text(
                f"Норма: {sum(bool(v) for v in data['days'])} раб. дн. · {n / 60:g} ч"
                if data["norm_id"]
                else "Норма месяца не подтверждена. Она нужна только для оклада."
            )
            totals.rows = [
                dict(
                    employee=k,
                    name=p["name"],
                    approved=f"{p['minutes'] / 60:g}",
                    pending=f"{p['pending'] / 60:g}",
                    repairs=f"{(p['repair_minutes'] + p['pending_repair']) / 60:g}",
                    other_time="; ".join(f"{v['label']}: {(v['minutes'] + v['pending'])/60:g} ч"
                                         for k, v in p["other_time"].items() if k != "repair"),
                    method=PAY_METHODS[p["method"]],
                    rate=rub(p["rate"]),
                    trips=p["trips"],
                    pending_trips=p["pending_trips"],
                    base=rub(p["base"]),
                    credit=rub(p["credit"]),
                    debit=rub(p["debit"]),
                    voluntary=rub(p["voluntary"]),
                    estimate="Не указаны рейсы" if p["missing_trips"] else "Нет тарифа за рейс" if p["unpriced_trips"]
                    else "Нет тарифа" if p["unpriced"] else rub(p["estimate"]),
                    delta=f"{(p['minutes'] - n) / 60:+g}" if data["norm_id"] and p["salary"] else "—",
                    extra=rub(p["extra_cents"]),
                )
                for k, p in sorted(data["people"].items(), key=lambda item: item[1]["name"].casefold())
            ]
            ledger.rows = [
                dict(
                    id=r["id"],
                    name=r["name"],
                    label=r["label"],
                    kind=GROUPS[r["kind"]],
                    amount=rub(r["calculated"]),
                    rate=f"{r['basis_points'] / 100:g}%" if r["basis_points"] else "—",
                    earnings=rub(r["earnings"]),
                    period=r["since"]
                    if r["until_month"] == r["since"]
                    else f"{r['since']} → {r['until_month'] or 'далее'}",
                    basis=r["basis"],
                    actor=r["actor"],
                    state="Отменена" if r["stopped"] else "Действует",
                    stopped=r["stopped"],
                )
                for r in data["items"]
            ]
            totals.update()
            ledger.update()
            for b in actions:
                b.enable()
        except Exception as exc:
            report(exc)

    def save_buttons(modal, action, label="Сохранить"):
        async def submit():
            save.disable()
            try:
                await action()
                modal.close()
                await refresh()
            except Exception as exc:
                report(exc)
            finally:
                save.enable()

        with ui.row():
            ui.button("Отмена", on_click=modal.close).props("flat")
            save = ui.button(label, icon="save", on_click=submit)
        modal.on("hide", modal.delete)

    def calendar_editor():
        scope, when, revision = org.value, month.value, data["norm_id"]
        with ui.dialog() as modal, ui.card().classes("w-full max-w-lg"):
            ui.label(f"Норма рабочего времени · {when}").classes("text-lg")
            ui.label("Плановые часы по дням. Выходные и праздники: 0.").classes("text-sm")
            with ui.element("div").classes("grid grid-cols-4 sm:grid-cols-7 gap-2 w-full"):
                fields = [
                    ui.number(str(i), value=m / 60, min=0, max=24, step=0.25).classes("w-full")
                    for i, m in enumerate(data["days"], 1)
                ]

            async def apply():
                try:
                    minutes = [Decimal(str(f.value)) * 60 for f in fields]
                    if any(not x.is_finite() or x != x.to_integral_value() for x in minutes):
                        raise ValueError
                except (InvalidOperation, ValueError):
                    raise ValueError("Укажите часы по каждому дню с точностью до минуты") from None
                await call(service.set_norm, scope, when, [int(m) for m in minutes], revision=revision)

            save_buttons(modal, apply, "Подтвердить норму")
        modal.open()

    def type_editor():
        scope = org.value
        with ui.dialog() as modal, ui.card().classes("w-full max-w-sm"):
            ui.label("Новый вид операции").classes("text-lg")
            title = ui.input("Название вида").props("maxlength=100").classes("w-full")
            group = ui.select(GROUPS, label="Группа", value="credit").classes("w-full")
            save_buttons(modal, lambda: call(service.add_type, scope, title.value, group.value))
        modal.open()

    def can_edit_price():
        return bool(hourly.selected and not hourly.selected[0]["id"].endswith(":trip"))

    def price_editor():
        if not can_edit_price():
            return
        key = hourly.selected[0]["id"]
        row = next(r for r in data["hourly"] if f"{r['shift_id']}:{r['component']}" == key)
        scope = org.value
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label(f"{row['label']} · {row['day']} · смена {row['shift_number']}").classes("text-lg")
            ui.label(f"{row['name']} · {row['minutes']/60:g} ч")
            ui.label(row["equipment"])
            mode = ui.toggle({"manual": "Вручную", "auto": "По тарифу"}, value="manual")
            value = ui.number("Ставка за час, ₽", value=row["price"]/100 if row["price"] else None,
                              min=0.01, step=0.01)
            value.bind_visibility_from(mode, "value", value="manual")

            async def submit():
                if mode.value == "manual" and not value.value:
                    raise ValueError("Укажите ставку за час")
                await call(service.set_hourly_price, scope, row["shift_id"], row["component"],
                           value.value if mode.value == "manual" else None,
                           revision=row["revision"], override_id=row["override_id"])

            save_buttons(modal, submit)
        modal.open()

    def time_type_editor():
        scope, options = org.value, data["time_types"]
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label("Виды времени").classes("text-lg font-semibold")
            selector = ui.select({"": "Новый вид времени", **{
                k: v["label"] + (" (архив)" if v["archived"] else "") for k, v in options.items()
            }}, label="Вид времени", value="").classes("w-full")
            title = ui.input("Название").props("maxlength=60").classes("w-full")
            sheet = ui.checkbox("В табель")
            pay = ui.checkbox("В зарплату сотрудника")
            bill = ui.checkbox("В реестр заказчика")
            archived = ui.checkbox("В архиве")
            ui.label("В уже записанных строках смен сохраняется прежний порядок учёта.").classes("text-sm")

            def choose():
                item = options.get(selector.value, {})
                title.value = item.get("label", "")
                title.set_enabled(selector.value not in shift_time.DEFAULTS)
                sheet.value, pay.value = item.get("sheet", True), item.get("pay", True)
                bill.value, archived.value = item.get("bill", False), item.get("archived", False)
                bill.set_enabled(selector.value != "repair")
                archived.set_visibility(bool(item) and selector.value not in shift_time.DEFAULTS)

            selector.on_value_change(choose)
            choose()
            save_buttons(modal, lambda: call(
                service.save_time_type, scope, code=selector.value or None, label=title.value,
                revision=options.get(selector.value, {}).get("revision"),
                sheet=sheet.value, pay=pay.value, bill=bill.value, archived=archived.value))
        modal.open()

    async def rate_editor(previous=None):
        scope, when = org.value, month.value
        initial = previous or {}
        kinds = {k: v for k, v in data["time_types"].items() if not v["archived"] and (v["pay"] or v["bill"])}
        if previous and (previous["code"] not in kinds or not kinds[previous["code"]][previous["target"]]):
            ui.notify("Сначала включите назначение в видах времени", type="warning")
            return
        refs = await call(service.rate_options, scope)
        if (scope, when) != (org.value, month.value):
            return
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label("Изменить тариф" if previous else "Новый тариф").classes("text-lg")
            mode = ui.toggle({"time": "Время", "trip": TRIP_WORK, "other": "Другой вид"},
                             value="time" if kinds else "trip").props("no-caps").classes("w-full")
            with ui.column().classes("w-full gap-2") as time_options:
                options = {k: v["label"] for k, v in kinds.items()}
                kind = ui.select(options, label="Вид времени", value=initial.get("code", next(iter(options), None))).classes("w-full")
                if not previous:
                    with ui.row().classes("gap-1 w-full"):
                        for code in shift_time.DEFAULTS:
                            if code in options:
                                ui.button(options[code], on_click=lambda key=code: kind.set_value(key)).props("flat dense no-caps")
                target = ui.select({}, label="Для кого").classes("w-full")
                basis = ui.toggle({"hour": "За час", "minute": "За минуту"},
                                  value=initial.get("unit", "hour")).props("no-caps")

                def targets():
                    item = kinds.get(kind.value, {})
                    choices = {k: v for k, v in (("pay", "Сотрудник"), ("bill", "Заказчик, с НДС")) if item.get(k)}
                    selected = target.value or initial.get("target")
                    target.set_options(choices, value=selected if selected in choices else next(iter(choices), None))

                kind.on_value_change(targets)
                targets()
            time_options.bind_visibility_from(mode, "value", value="time")
            work = ui.input("Вид работы").props("maxlength=200")
            unit = ui.select(UNITS, value="hour", label="Единица расчёта")
            for field in (work, unit):
                field.bind_visibility_from(mode, "value", value="other")
            price = ui.number("Ставка, ₽ за единицу", min=0, step=0.01, value=initial.get("kopecks", 0)/100 or None)
            since = ui.input("Действует с", value=initial.get("since", when + "-01")).props("type=date stack-label")

            def picker(key, label):
                current = initial.get(key) or None
                names = [r["name"] for r in refs if r["kind"] == key]
                if current and current not in names:
                    names.append(current)
                return ui.select(names, label=label, with_input=True, value=current).props("clearable").classes("w-full")

            eq = picker("equipment", "Только для техники")
            wp = picker("workplace", "Только для объекта")
            if previous:
                for field in (mode, kind, target, eq, wp):
                    field.disable()
                ui.label("Та же дата исправит ставку. Новая дата начнёт следующий период.").classes("text-sm")

            async def submit():
                fields = dict(price=price.value, since=since.value, equipment=eq.value or "", workplace=wp.value or "")
                if mode.value == "time":
                    await call(service.save_time_rate, scope, code=kind.value, target=target.value, unit=basis.value,
                               previous=initial.get("id") if since.value == initial.get("since") else None, **fields)
                else:
                    trip = mode.value == "trip"
                    await call(journal.add_rate, organization_id=scope, work=TRIP_WORK if trip else work.value,
                               unit="trip" if trip else unit.value, **fields)
            save_buttons(modal, submit, "Сохранить тариф")
        modal.open()

    async def edit_selected_rate():
        if tariffs.selected:
            rate = next((r for r in data["time_rates"] if r["id"] == tariffs.selected[0]["id"]), None)
            if rate:
                await rate_editor(rate)

    async def entry_editor(payment=False):
        scope, when = org.value, month.value
        people = await call(service.employees, scope)
        if (org.value, month.value) != (scope, when) or not data:
            return
        people.update({k: p["name"] for k, p in data["people"].items() if k not in people})
        types = data["types"]
        settings = data["people"]
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label(f"{'Оплата с месяца' if payment else 'Операция за месяц'} · {when}").classes("text-lg")
            employee = ui.select(people, label="Сотрудник", with_input=True).classes("w-full")
            if payment:
                method = ui.radio(PAY_METHODS, value="tariff").props("inline").classes("w-full")
                amount = ui.input().props("inputmode=decimal").classes("w-full")
                labels = {"salary": "Оклад, ₽", "hour": "Ставка за час, ₽", "trip": "Ставка за рейс, ₽"}
                note = ui.label().classes("text-sm")

                def show_rate():
                    setting = settings.get(employee.value, {})
                    current = setting.get("method") == method.value and setting.get("rate")
                    amount.set_label(labels.get(method.value, "Ставка, ₽"))
                    amount.set_value(rub(current) if current else "")
                    amount.set_visibility(method.value in labels)
                    note.set_text({
                        "tariff": "Действуют тарифы работ по дате, технике и объекту.",
                        "salary": "Расчёт по утверждённой норме месяца.",
                        "hour": "Личная ставка за работу. Дополнительное время оплачивается отдельно.",
                        "trip": "Вместо оплаты часов работы. Дополнительное время оплачивается отдельно.",
                    }[method.value])

                def show_method():
                    method.set_value(settings.get(employee.value, {}).get("method", "tariff"))
                    show_rate()

                employee.on_value_change(show_method)
                method.on_value_change(show_rate)
                show_method()
            else:
                kind = ui.select(
                    {k: f"{label} · {GROUPS[g]}" for k, (label, g) in types.items()},
                    label="Вид операции",
                    with_input=True,
                ).classes("w-full")
                amount = ui.input("Сумма, ₽").props("inputmode=decimal").classes("w-full")
                basis = ui.input("Основание / документ").props("maxlength=300").classes("w-full")
                monthly = ui.checkbox("Повторять ежемесячно")
                end = (
                    ui.input("Последний месяц (необязательно)")
                    .props("type=month")
                    .bind_visibility_from(monthly, "value")
                )
                consent = ui.checkbox("Есть заявление сотрудника на взнос").bind_visibility_from(
                    kind, "value", backward=lambda k: k in types and types[k][1] == "voluntary"
                )
                as_percent = ui.checkbox("Процент от начислений до удержаний").bind_visibility_from(
                    kind, "value", backward=lambda k: k in types and types[k][1] in ("debit", "voluntary")
                )
                percent = (
                    ui.input("Ставка, %", value="1")
                    .props("inputmode=decimal")
                    .bind_visibility_from(as_percent, "value")
                )
                amount.bind_visibility_from(as_percent, "value", backward=lambda v: not v)

                def type_changed():
                    as_percent.value = kind.value == "union"
                    consent.value = False
                    if kind.value == "union":
                        monthly.value = True

                kind.on_value_change(type_changed)

            async def apply():
                if not employee.value:
                    raise ValueError("Выберите сотрудника")
                if payment:
                    await call(service.set_pay_method, scope, when, employee.value, method.value, amount.value,
                               revision=settings.get(employee.value, {}).get("pay_revision"))
                else:
                    await call(
                        service.add_item,
                        scope,
                        when,
                        employee.value,
                        kind.value,
                        amount.value,
                        basis.value,
                        monthly=monthly.value,
                        until=end.value or "",
                        consent=consent.value,
                        percent=percent.value if as_percent.value else None,
                    )

            save_buttons(modal, apply)
        modal.open()

    def stop():
        if not ledger.selected:
            return
        selected = ledger.selected[0]
        scope, when = org.value, month.value
        with ui.dialog() as modal, ui.card().classes("w-full max-w-sm"):
            ui.label(f"Отменить «{selected['label']}» для {selected['name']} с {when}?")
            save_buttons(
                modal, lambda: call(service.stop_item, scope, when, selected["id"]), "Отменить с месяца"
            )
        modal.open()

    with ui.dialog() as dialog, ui.card().classes("w-full max-w-6xl"):
        ui.label("Расчёт за месяц").classes("text-lg")
        with ui.row().classes("items-center"):
            org = ui.select(
                organizations,
                label="Организация журнала",
                value=next(iter(organizations)) if len(organizations) == 1 else None,
            )
            org.set_visibility(len(organizations) > 1)
            month = ui.input("Расчётный месяц", value=date.today().strftime("%Y-%m")).props("type=month")
            norm_text = ui.label().classes("text-sm")
        with ui.row():
            actions = [
                ui.button(label, icon=icon, on_click=action).props("flat dense")
                for label, icon, action in (
                    ("Норма месяца", "calendar_month", calendar_editor),
                    ("Оклад и тарифы", "payments", lambda: entry_editor(True)),
                    ("Добавить операцию", "add", lambda: entry_editor(False)),
                    ("Новый вид", "playlist_add", type_editor),
                    ("Виды времени", "schedule", time_type_editor),
                    ("Новый тариф", "add_card", lambda: rate_editor()),
                )
            ]
        with ui.tabs() as tabs:
            result_tab = ui.tab("Предварительный расчёт")
            items_tab = ui.tab("Начисления и удержания")
            rates_tab = ui.tab("Тарифы")
            hours_tab = ui.tab("Часы и рейсы")
        with ui.tab_panels(tabs, value=result_tab).classes("w-full"):
            with ui.tab_panel(hours_tab):
                with ui.row().classes("items-center"):
                    edit_price = ui.button("Ставка смены", icon="edit", on_click=price_editor)
                    missing = ui.label().classes("text-warning")
                hourly = ui.table(columns=columns((("day","Дата"),("bill","Путевой лист"),("name","Сотрудник"),
                    ("kind","Работа"),("quantity","Объём"),("price","Ставка, ₽"),("amount","Сумма, ₽"),("source","Источник"),
                    ("status","Статус"),("equipment","Техника"),("workplace","Объект"))), rows=[], row_key="id",
                    selection="single", pagination=15, on_select=lambda: edit_price.set_enabled(can_edit_price())
                ).props("flat wrap-cells").classes("w-full")
            with ui.tab_panel(rates_tab):
                update_rate = ui.button("Изменить тариф", icon="edit", on_click=edit_selected_rate)
                update_rate.disable()
                tariffs = ui.table(columns=columns((("work","Вид работы"),("target","Для кого"),("unit","Единица"),("price","Ставка, ₽"),
                    ("equipment","Техника"),("workplace","Объект"),("since","Действует с"))),rows=[],row_key="id",
                    selection="single", on_select=lambda: update_rate.set_enabled(
                        bool(tariffs.selected and tariffs.selected[0]["id"] > 0)),
                    pagination=15).props("flat wrap-cells").classes("w-full")
            with ui.tab_panel(result_tab):
                totals = (
                    ui.table(
                        columns=columns(
                            (
                                ("name", "Сотрудник"),
                                ("method", "Оплата"),
                                ("rate", "Ставка, ₽"),
                                ("estimate", "Итого, ₽"),
                                ("approved", "Работа утверждена, ч"),
                                ("trips", "Рейсы"),
                                ("pending", "Работа без подтверждения, ч"),
                                ("pending_trips", "Рейсы без подтверждения"),
                                ("repairs", "Ремонт всего, ч"),
                                ("other_time", "Другие виды времени"),
                                ("delta", "К норме, ч"),
                                ("base", "Основная оплата, ₽"),
                                ("extra", "В т.ч. сверх нормы, ₽"),
                                ("credit", "Начисления, ₽"),
                                ("debit", "Удержания, ₽"),
                                ("voluntary", "Взносы, ₽"),
                            )
                        ),
                        rows=[],
                        row_key="employee",
                        pagination=15,
                    )
                    .props("flat")
                    .classes("w-full")
                )
            with ui.tab_panel(items_tab):
                ledger = (
                    ui.table(
                        columns=columns(
                            (
                                ("name", "Сотрудник"),
                                ("label", "Вид"),
                                ("kind", "Группа"),
                                ("amount", "Сумма, ₽"),
                                ("rate", "Ставка"),
                                ("earnings", "База, ₽"),
                                ("period", "Период"),
                                ("basis", "Основание"),
                                ("actor", "Внёс"),
                                ("state", "Статус"),
                            )
                        ),
                        rows=[],
                        row_key="id",
                        selection="single",
                        pagination=15,
                        on_select=lambda: remove.set_enabled(
                            bool(ledger.selected and not ledger.selected[0]["stopped"])
                        ),
                    )
                    .props("flat wrap-cells")
                    .classes("w-full")
                )
                remove = ui.button("Отменить с месяца", icon="event_busy", on_click=stop).props("flat")
        org.on_value_change(refresh)
        month.on_value_change(refresh)
        ui.button("Закрыть", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()
    await refresh()
