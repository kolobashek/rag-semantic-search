"""Monthly estimate and its explicit management operations."""

from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from uuid import uuid4

from nicegui import ui

from rag_catalog.core import shift_time
from rag_catalog.core.shift_operations import HOURLY, TRIP_WORK, UNITS
from rag_catalog.core.shift_payroll import (
    ADVANCE_TYPES,
    CASH_KINDS,
    GROUPS,
    PAY_DAYS,
    PAY_METHODS,
    DuplicateAdvance,
    DuplicateCash,
    MonthlyPayroll,
    advance_period,
    payday,
    print_group,
    statement_changes,
)
from rag_catalog.core.work_shifts import STATUS_LABELS

from .advance_editor import edit_issued_advance, show_advance_history
from .list_table import ListTable
from .payroll_issues import ESTIMATE_CELL, document_label, duration, estimate_cell, explain, payroll_issues
from .salary_employment import SalaryEmploymentFields, edit_salary_employment
from .shift_pay_import_view import payment_import
from .shift_pay_reports import (
    PRINT_ORDERS,
    exit_counts,
    exit_source,
    find_payslips,
    has_pending,
    method_label,
    print_keys,
    render,
    rub,
    settlement_status,
    short_date,
    short_month,
    trip_label,
)
from .shift_settlement import open_settlement

DRIVER_GROUP = ("driver_group_name", "Должность")
ALL_GROUPS = "Все должности"
SHIFT_HINT = ("Одна смена оплачивается один раз независимо от часов и числа путевых листов. "
              "Сначала применяется личная ставка, затем ставка по должности, затем общий тариф.")


def columns(labels):
    return [dict(name=key, field=key, label=label, align="right" if label.endswith("₽") else "left")
            for key, label in labels]


def driver_group_label(row):
    return row["driver_group_name"] or "Без должности"


def employment_columns(person):
    rows = person["employment_periods"]
    if not rows:
        return dict(employer="Не указан" if person["salary"] else "—", hired_on="—", dismissed_on="—")
    employers = [r["employer"] for r in rows]
    return dict(employer=employers[0] if len(set(employers)) == 1 else " · ".join(employers),
                hired_on=" · ".join(short_date(r["hired_on"]) for r in rows),
                dismissed_on=" · ".join(short_date(r["dismissed_on"]) if r["dismissed_on"] else "—" for r in rows))


def tariff_group_label(row):
    if "code" in row:
        return (row["driver_group_name"] or ALL_GROUPS) if row["code"] == "repair" else "—"
    if row["unit"] == "hour" and row["work"].strip().casefold() == HOURLY["repair"].casefold():
        return ALL_GROUPS
    return "—"


def rate_source(row):
    if row.get("manual"):
        return "Вручную"
    if not row["since"]:
        return "Нет тарифа"
    if row["personal"]:
        return "Личная с " + short_month(row["since"])
    if row.get("component") == "repair":
        scope = row.get("rate_driver_group_name") or ALL_GROUPS
        return f"{scope} · с {short_date(row['since'])}"
    return "С " + short_date(row["since"])


def exit_detail(row):
    conflict = row.get("conflict", False) or row.get("source") == "conflict"
    by_job = row.get("source", "group") == "group"
    return dict(id=f'{row["shift_id"]}:exit', day=row["day"], bill="", name=row["name"],
                driver_group_name=driver_group_label(row), equipment="", workplace="",
                kind=("Выход · " if by_job else "") + f'{row["shift_number"]}-я смена',
                quantity="1 выход" if by_job else "1 смена",
                price=rub(row["price"]), amount=rub(row["amount"]), status=STATUS_LABELS[row["status"]],
                source=exit_source(row), shift_rate_conflict=conflict,
                unpaid_exit=row["price"] is None and not conflict)


def rate_label(person, rates):
    if person.get("shift_rate_conflict"):
        return "Разные ставки"
    if not rates:
        return rub(person["rate"])
    if len(rates) > 1:
        return "Разные ставки"
    price = next(iter(rates))
    return rub(price) if price is not None else "Не задана"


async def open_payroll(journal, call, report):
    if journal is None:
        return
    service = MonthlyPayroll(journal)
    organizations = await call(service.organizations)
    data = {}
    version = 0
    all_rows = []
    issues = {}

    def select_person():
        key = totals.selected[0]["employee"] if totals.selected else None
        person = data.get("people", {}).get(key)
        reason_button.set_visibility(key in issues)
        slip.set_enabled(bool(person))
        early.set_enabled(bool(person))
        hiring.set_visibility(bool(person and person["salary"]))
        record.set_enabled(bool(person and person["balance"]))
        record.set_text("Записать возврат" if person and person["debt"] else
                        "Записать доплату" if person and (person["paid"] or person["early_paid"]) and person["due"]
                        else "Записать выдачу")

    def summarize_cash():
        paid = returned = 0
        for row in payments.filtered_rows:
            if row["voided"]:
                continue
            if row["refund"]:
                returned += row["cents"]
            else:
                paid += row["cents"]
        cash_summary.set_text(f"За {short_month(month.value)} · выдано наличными: {rub(paid)} ₽ · возвращено: {rub(returned)} ₽")

    def summarize_advances():
        amount = sum(row["cents"] for row in issued.filtered_rows if not row["stopped"])
        issued_summary.set_text(f"Выдано за {short_month(month.value)}: {rub(amount)} ₽")

    def select_advance():
        active = bool(issued.selected and not issued.selected[0]["stopped"])
        change_advance.set_enabled(active)
        cancel_advance.set_enabled(active)

    async def advance_history():
        if not issued.selected:
            return
        item, request = issued.selected[0]["id"], version
        try:
            versions = await call(service.advance_history, org.value, item)
            if request == version and not desk.is_deleted and issued.selected and issued.selected[0]["id"] == item:
                show_advance_history(versions)
        except Exception as exc:
            report(exc)

    async def edit_advance():
        if not issued.selected or not data:
            return
        scope, item = org.value, issued.selected[0]["id"]
        row = next(r for r in data["advances"] if r["id"] == item)
        if row["stopped"]:
            await advance_history()
            return

        async def save(**fields):
            await call(service.edit_advance, scope, item, **fields)
            ui.notify(f"Аванс исправлен · зарплата за {short_month(fields['month'])}", type="positive")
            month.set_value(fields["issued_on"][:7])
            tabs.set_value(advances_tab)

        edit_issued_advance(row, save, save_buttons)

    def summarize_people():
        if not data:
            balance_summary.set_text("")
            return
        group = [data["people"][r["employee"]] for r in totals.filtered_rows]
        for button in print_buttons:
            button.set_enabled(bool(group))
        print_scope.set_visibility(not group or len(group) != len(totals.rows))
        print_scope.set_text(f"В печать войдут сотрудники со всех страниц по фильтрам · {len(group)} из {len(totals.rows)}"
                             if group else "Нет сотрудников для печати. Проверьте день выплаты и фильтры.")
        due = sum(p["due"] or 0 for p in group)
        early_total = sum(p["early_paid"] for p in group)
        debt = sum(p["debt"] or 0 for p in group)
        count = sum(p["due"] is None for p in group)
        exits = exit_counts(group)
        balance_summary.set_text(f"Осталось выдать: {rub(due)} ₽ · Долг сотрудников: {rub(debt)} ₽"
                                 + (f" · Уже учтено досрочно {rub(early_total)} ₽" if early_total else "")
                                 + (f" · Не рассчитано: {count}" if count else "")
                                 + (f" · {exits}" if exits else ""))

    def filter_day():
        totals.selected = []
        select_person()
        totals.rows = [row for row in all_rows if report_day.value == -1 or row["day"] == report_day.value]
        totals.update()
        summarize_people()
        changed.clear()
        if not data:
            return
        unresolved = sum(not r["day"] for r in all_rows)
        if unresolved and report_day.value in PAY_DAYS:
            with changed:
                ui.label(f"Не вошли в группу без даты выплаты: {unresolved}").classes("text-warning")
        previous = data["prints"].get(report_day.value)
        if previous:
            differences = statement_changes(data, report_day.value)
            with changed:
                text = f"Ведомость №{previous['id']}"
                if differences:
                    with ui.expansion(f"{text} · изменилось строк: {len(differences)}", icon="warning").classes("w-full"):
                        for name, state in differences:
                            ui.label(f"{name} · {state}")
                else:
                    ui.label(text + " · без изменений").classes("text-sm")

    async def document(employee=None, mode="statement"):
        if not data:
            return
        scope, when, day, request = org.value, month.value, report_day.value, version
        order = sort_order.value
        visible = {r["employee"] for r in totals.filtered_rows}
        if not visible or employee is not None and employee not in visible:
            ui.notify("Нет сотрудников для печати", type="warning")
            return
        expected = print_group(data, day, employee)
        subset = visible if employee is None and visible != expected.keys() else None
        try:
            # Only a complete pay-day statement can become the comparison baseline.
            if employee is not None or mode == "slips" or subset is not None:
                snapshot = await call(service.sheet, scope, when)
            else:
                snapshot = await call(service.prepare_statement, scope, when, day,
                                      expected=expected, previous=data["prints"].get(day, {}).get("id"))
            if request != version or desk.is_deleted:
                return
            if print_group(snapshot, day, employee) != expected:
                await refresh()
                raise ValueError("Расчёт изменился. Проверьте суммы и откройте печать заново.")
            if day != report_day.value or visible != {r["employee"] for r in totals.filtered_rows}:
                raise ValueError("Отбор изменился. Откройте печать заново.")
            options = dict(employee=employee, day=day, mode=mode, order=order, employees=subset)
            content = render(snapshot, organizations[scope], when, preview=True, **options)
            if "print_id" in snapshot:
                data["prints"][day] = dict(id=snapshot["print_id"], snapshot=print_group(snapshot, day))
                filter_day()
            elif snapshot["snapshot"] != data["snapshot"]:
                await refresh()
            title = "Квиток" if employee is not None else {
                "statement": "Ведомость", "slips": "Все квитки", "bundle": "Комплект на утверждение",
            }[mode]
            name = f"{title} · {short_month(when)}"
            if subset is not None:
                name += f" · По фильтрам ({len(subset)})"
            searchable = employee is None and mode in ("slips", "bundle")
            keys = print_keys(snapshot, day, order, subset) if searchable else []
            matches = None

            def show_pages(*, printing=False):
                # The sandboxed preview has no scripts. Send only page positions, never user text.
                ui.run_javascript(f"""(() => {{
                    const win = document.getElementById('c{frame.id}')?.contentWindow;
                    if (!win) return;
                    const hits = {'null' if matches is None else f'new Set({matches})'};
                    win.document.querySelectorAll('section.summary').forEach(el => el.hidden = !!hits);
                    win.document.querySelectorAll('section.slip').forEach((el, i) => el.hidden = !!hits && !hits.has(i));
                    {'win.print()' if printing else 'win.scrollTo(0, 0)'};
                }})()""")

            def search():
                nonlocal matches
                query = (field.value or "").strip()
                matches = find_payslips(snapshot, keys, query) if query else None
                found = len(keys) if matches is None else len(matches)
                count.set_text(f"Квитков {found} из {len(keys)}")
                reset.set_enabled(bool(query))
                notice.set_visibility(bool(query))
                notice.set_text("Печать и скачивание только найденных квитков" if found else "Никого не найдено")
                print_button.set_enabled(bool(found))
                download_button.set_enabled(bool(found))
                show_pages()

            async def deliver(download=False):
                selected = matches
                if selected == []:
                    return
                try:
                    current = await call(service.sheet, scope, when)
                    if preview.is_deleted or selected != matches:
                        return
                    if print_group(current, day, employee) != print_group(snapshot, day, employee):
                        preview.close()
                        await refresh()
                        raise ValueError("Расчёт изменился. Проверьте суммы и откройте печать заново.")
                    if download:
                        output = options
                        filename = name
                        if selected is not None:
                            output = dict(options, mode="slips", employees={keys[i] for i in selected})
                            filename = f"Квитки · {short_month(when)} · {len(selected)}"
                        html = render(snapshot, organizations[scope], when, **output)
                        ui.download.content(html.encode("utf-8"), filename=filename + ".html", media_type="text/html")
                    else:
                        show_pages(printing=True)
                except Exception as exc:
                    report(exc)

            with ui.dialog() as preview, ui.card().classes("w-full max-w-6xl"):
                with ui.row().classes("w-full items-center gap-2"):
                    ui.label(name).classes("text-lg mr-auto")
                    print_button = ui.button("Печать", icon="print", on_click=lambda: deliver())
                    download_button = ui.button("Скачать", icon="download", on_click=lambda: deliver(True)).props("flat")
                    ui.button("Закрыть", on_click=preview.close).props("flat")
                if searchable:
                    with ui.row().classes("w-full items-center gap-2"):
                        field = ui.input("Поиск по ФИО").props("outlined dense").classes("grow min-w-48")
                        reset = ui.button("Сбросить", icon="clear", on_click=lambda: field.set_value("")).props(
                            "flat dense no-caps")
                        reset.disable()
                        count = ui.label(f"Квитков {len(keys)} из {len(keys)}").props("role=status")
                        notice = ui.label().classes("rag-meta")
                        notice.set_visibility(False)
                        field.on_value_change(search)
                frame = ui.element("iframe").classes("w-full bg-white").style("height: 68vh")
                frame.props.update({"title": name, "sandbox": "allow-same-origin allow-modals", "srcdoc": content})
                if searchable:
                    frame.on("load", show_pages)
            preview.on("hide", preview.delete)
            preview.open()
        except Exception as exc:
            report(exc)

    def summarize_hours():
        unpaid = {}
        incomplete = missing_rate = missing_exits = conflicts = 0
        for row in hourly.filtered_rows:
            if row.get("unpaid_minutes"):
                unpaid[row["kind"]] = unpaid.get(row["kind"], 0) + row["unpaid_minutes"]
            incomplete += row.get("incomplete", 0)
            missing_rate += row.get("unpaid_trips") or 0
            missing_exits += row.get("unpaid_exit", 0)
            conflicts += row.get("shift_rate_conflict", 0)
        warnings = []
        if unpaid:
            warnings.append("Без тарифа: " + ", ".join(f"{k} {v / 60:g} ч" for k, v in unpaid.items()))
        if incomplete:
            warnings.append(f"Смен без числа рейсов: {incomplete}")
        if missing_rate:
            warnings.append(f"Рейсов без тарифа: {missing_rate}")
        if missing_exits:
            warnings.append(f"Выходов без ставки — {missing_exits}. Укажите ставку в разделе «Должности» "
                            "или назначьте сотруднику личную ставку за смену")
        if conflicts:
            warnings.append(f"Смен с разными ставками — {conflicts}. Проверьте тарифы по технике и объектам")
        missing.set_text(" · ".join(warnings + ["включая черновики"]) if warnings else "")
        missing.set_visibility(bool(warnings))

    async def refresh():
        nonlocal data, version, all_rows, issues
        version += 1
        request = version
        data = {}
        all_rows = []
        issues = {}
        changed.clear()
        totals.rows = []
        totals.selected = []
        select_person()
        balance_summary.set_text("")
        payments.rows = []
        payments.selected = []
        payments.update()
        undo_cash.disable()
        cash_summary.set_text("")
        issued.rows = []
        issued.selected = []
        issued.update()
        select_advance()
        issued_summary.set_text("")
        ledger.rows = []
        hourly.rows = []
        hourly.selected = []
        hourly.update()
        edit_price.disable()
        missing.set_text("")
        print_scope.set_visibility(False)
        group_dates.set_visibility(False)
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
            issues = payroll_issues(data)
            names_button.set_visibility(data["can_name"])
            group_dates.set_visibility(any(
                row["driver_group"] != data["people"][row["employee"]]["driver_group"]
                for rows in (data["hourly"], data["by_trip"], data["exits"]) for row in rows
            ))
            payments.rows = [
                dict(id=r["id"], name=r["name"], day=r["paid_on"], kind=CASH_KINDS[r["kind"]],
                     driver_group_name=driver_group_label(r),
                     amount=rub(r["cents"]), cents=r["cents"], refund=r["kind"] == "refund",
                     actor=r["actor"], basis=r["basis"],
                     before=rub(r["before_cents"]), voided=bool(r["void_stamp"]),
                     status="Отменено" if r["void_stamp"] else "Учтено", reason=r["void_reason"] or "",
                     void_actor=r["void_actor"] or "", void_stamp=r["void_stamp"] or "", stamp=r["stamp"])
                for r in data["cash"]
            ]
            payments.update()
            summarize_cash()
            issued.rows = [
                dict(id=r["id"], name=r["name"], label=r["label"], issued=r["issued_on"],
                     driver_group_name=driver_group_label(r),
                     amount=rub(r["cents"]), cents=r["cents"], since=r["since"],
                     salary_month=short_month(r["since"]), payday=r["pay_date"],
                     basis=r["basis"], actor=r["actor"],
                     state="Отменён" if r["stopped"] else "Исправлен" if r["previous_id"] else "Записан",
                     stopped=r["stopped"]) for r in data["advances"]
            ]
            issued.update()
            summarize_advances()
            rate_rows = [
                dict(id=-r["id"], work=r["work"], target="Сотрудник",
                     driver_group_name=tariff_group_label(r),
                     unit=trip_label(r) if r["formula"] != "trip" else UNITS[r["unit"]], price=rub(r["kopecks"]),
                     since=r["since"], equipment=r["equipment"], workplace=r["workplace"])
                for r in data["rates"]
            ]
            rate_rows.extend([
                dict(id=r["id"], work=data["time_types"][r["code"]]["label"],
                     driver_group_name=tariff_group_label(r),
                     target="Сотрудник" if r["target"] == "pay" else "Заказчик с НДС",
                     unit="За смену" if r["unit"] == "shift" else shift_time.UNITS[r["unit"]],
                     price=rub(r["kopecks"]), since=r["since"],
                     equipment=r["equipment"], workplace=r["workplace"])
                for r in data["time_rates"]])
            for rate in rate_rows:
                rate["equipment"] = rate["equipment"] or "Вся техника"
                rate["workplace"] = rate["workplace"] or "Все объекты"
            rate_rows.sort(key=lambda r: r["since"], reverse=True)
            tariffs.rows = rate_rows
            tariffs.update()
            details = [
                dict(id=f"{r['shift_id']}:{r['component']}", day=r["day"], bill=r["bill"],
                     driver_group_name=driver_group_label(r),
                     name=r["name"], equipment=r["equipment"], workplace=r["workplace"],
                     kind=r["label"], quantity=f"{r['minutes']} мин" if r["per_minute"] else f"{r['minutes'] / 60:g} ч",
                     status=STATUS_LABELS[r["status"]],
                     price=rub(r["price"] // 60 if r["per_minute"] else r["price"]), amount=rub(r["amount"]),
                     source=rate_source(r), unpaid_minutes=r["minutes"] if r["price"] is None else 0)
                for r in data["hourly"]
            ]
            for r in data["by_trip"]:
                details.append(dict(id=f"{r['shift_id']}:trip", day=r["day"], bill=r["bill"],
                                    driver_group_name=driver_group_label(r),
                                    name=r["name"], equipment=r["equipment"], workplace=r["workplace"],
                                    kind=trip_label(r), quantity="1 смена" if r.get("formula") == "shift" else
                                    str(r["trips"]) if r["trips"] else "Не указаны",
                                    status=STATUS_LABELS[r["status"]], price=rub(r["price"]), amount=rub(r["amount"]),
                                    source=rate_source(r) if r["price"] else "Нет тарифа за рейс",
                                    incomplete=not r["trips"] and r.get("formula") != "shift",
                                    unpaid_trips=r["trips"] if not r["price"] else 0))
            exit_rates = {}
            for r in data["exits"]:
                details.append(exit_detail(r))
                if r["status"] == "approved":
                    exit_rates.setdefault(r["employee"], set()).add(r["price"])
            hourly.rows = sorted(details, key=lambda row: (row["day"], row["name"], row["bill"]))
            hourly.update()
            summarize_hours()
            n = sum(data["days"])
            norm_text.set_text(
                f"Норма: {sum(bool(v) for v in data['days'])} раб. дн. · {n / 60:g} ч"
                if data["norm_id"]
                else "Норма месяца не подтверждена. Она нужна только для оклада."
            )
            all_rows = [
                dict(
                    employee=k,
                    day=p["pay_day"] or 0,
                    name=p["name"],
                    driver_group_name=driver_group_label(p),
                    payday="Выплачено" if p["early_paid"] and p["balance"] == 0 else
                    p["pay_date"] if p["pay_date"] else "Проверить даты" if p["day_conflict"] else "Уточнить",
                    approved=f"{p['minutes'] / 60:g}",
                    pending=f"{p['pending'] / 60:g}",
                    repairs=f"{(p['repair_minutes'] + p['pending_repair']) / 60:g}",
                    other_time="; ".join(f"{v['label']}: {(v['minutes'] + v['pending'])/60:g} ч"
                                         for k, v in p["other_time"].items() if k != "repair"),
                    method=method_label(p),
                    rate=rate_label(p, exit_rates.get(k)),
                    exits=p["exits"] if p["per_shift"] else "—",
                    pending_exits=p["pending_exits"] if p["per_shift"] else "—",
                    **employment_columns(p),
                    trips=p["trips"],
                    pending_trips=p["pending_trips"],
                    base=rub(p["base"]),
                    credit=rub(p["credit"]),
                    debit=rub(p["debit"]),
                    voluntary=rub(p["voluntary"]),
                    **estimate_cell(p, issues.get(k), version),
                    debt=rub(p["debt"]) if p["debt"] else "—",
                    early_paid=rub(p["early_paid"]) if p["early_paid"] else "—",
                    paid=rub(p["paid"]) if p["paid"] else "—",
                    returned=rub(p["returned"]) if p["returned"] else "—",
                    settlement=settlement_status(p),
                    delta=f"{(p['minutes'] - n) / 60:+g}" if data["norm_id"] and p["salary"] else "—",
                    extra=rub(p["extra_cents"]),
                )
                for k, p in sorted(data["people"].items(), key=lambda item: item[1]["name"].casefold())
            ]
            ledger.rows = [
                dict(
                    id=r["id"],
                    name=r["name"],
                    driver_group_name=driver_group_label(r),
                    label=r["label"],
                    kind=GROUPS[r["kind"]],
                    amount=rub(r["calculated"]),
                    rate=f"{r['basis_points'] / 100:g}%" if r["basis_points"] else "—",
                    earnings=rub(r["earnings"]),
                    issued=r["issued_on"] or "",
                    period=short_month(r["since"])
                    if r["until_month"] == r["since"]
                    else f"{short_month(r['since'])} → {short_month(r['until_month']) or 'далее'}",
                    basis=f'{r["basis"]} · строка {r["import_row"]}' if r["import_row"] else r["basis"],
                    actor=r["actor"],
                    state="Отменена" if r["stopped"] else "Действует",
                    stopped=r["stopped"],
                )
                for r in data["items"]
            ]
            ledger.update()
            for b in actions:
                b.enable()
            filter_day()
        except Exception as exc:
            report(exc)

    def save_buttons(modal, action, label="Сохранить"):
        async def submit():
            save.disable()
            period = month.value
            try:
                await action()
                modal.close()
                # Moving to the issue month already triggers the month change handler.
                if month.value == period:
                    await refresh()
            except Exception as exc:
                report(exc)
            finally:
                save.enable()

        with ui.row():
            ui.button("Отмена", on_click=modal.close).props("flat")
            save = ui.button(label, icon="save", on_click=submit)
        modal.on("hide", modal.delete)

    async def early_editor():
        if totals.selected and data:
            key = totals.selected[0]["employee"]
            await open_settlement(service, call, report, org.value, month.value, key, data["people"][key],
                                  organizations[org.value], refresh)

    def cash_editor():
        if not totals.selected or not data:
            return
        key = totals.selected[0]["employee"]
        person = data["people"].get(key)
        if not person or not person["balance"]:
            return
        scope, when, expected = org.value, month.value, data["snapshot"][key]
        refund = bool(person["debt"])
        receipt_key = uuid4().hex
        limit = abs(person["balance"])
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label(f"{'Возврат от сотрудника' if refund else 'Выдача наличными'} · за {short_month(when)}").classes("text-lg")
            ui.label(person["name"]).classes("font-medium")
            ui.label(f"Выдано: {rub(person['paid'])} ₽ · Возвращено: {rub(person['returned'])} ₽")
            ui.label(f"{settlement_status(person)}: {rub(limit)} ₽").classes("font-medium")
            if has_pending(person):
                ui.label("Неподтверждённые смены не вошли в расчёт").classes("text-warning")
            today = date.today().isoformat()
            issued_on = ui.input("Дата возврата" if refund else "Дата выдачи", value=today).props(
                f"type=date min={when}-01 max={today} stack-label").classes("w-full")
            amount = ui.input("Фактическая сумма, ₽", value=rub(limit)).props("inputmode=decimal").classes("w-full")
            basis = ui.input("Документ / примечание").props("maxlength=300").classes("w-full")
            repeat = ui.checkbox("Это отдельная операция на ту же сумму")
            repeat.set_visibility(False)

            def reset_duplicate():
                repeat.set_value(False)
                repeat.set_visibility(False)

            for field in (issued_on, amount, basis):
                field.on_value_change(reset_duplicate)

            async def submit():
                try:
                    await call(service.record_cash, scope, when, key, issued_on.value, amount.value,
                               refund=refund, basis=basis.value, expected=expected, receipt_key=receipt_key,
                               allow_duplicate=repeat.value)
                except DuplicateCash:
                    repeat.set_visibility(True)
                    raise
                ui.notify("Возврат записан" if refund else "Выдача записана", type="positive")

            save_buttons(modal, submit, "Подтвердить возврат" if refund else "Подтвердить выдачу")
        modal.open()

    def cancel_cash():
        if not payments.selected:
            return
        row = payments.selected[0]
        scope, when = org.value, month.value
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label(f"Отменить запись №{row['id']} за {short_month(when)}?").classes("text-lg")
            ui.label(f"{row['name']} · {row['kind']} · {short_date(row['day'])} · {row['amount']} ₽")
            reason = ui.input("Причина отмены").props("maxlength=300").classes("w-full")
            save_buttons(modal, lambda: call(service.void_cash, scope, when, row["id"], reason.value),
                         "Подтвердить отмену")
        modal.open()

    async def advance_editor():
        scope, request = org.value, version
        try:
            options = await call(service.advance_options, scope)
        except Exception as exc:
            report(exc)
            return
        if request != version or desk.is_deleted:
            return
        receipt_key = uuid4().hex
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label("Записать выданный аванс").classes("text-lg")
            employee = ui.select({k: v[0] for k, v in options.items()}, label="Сотрудник",
                                 with_input=True, clearable=True).classes("w-full")
            with ui.row().classes("w-full gap-3"):
                today = date.today().isoformat()
                issued_on = ui.input("Дата выдачи", value=today).props(
                    f"type=date max={today} stack-label").classes("flex-1 min-w-36")
                amount = ui.input("Сумма, ₽").props("inputmode=decimal").classes("flex-1 min-w-32")
            channel = ui.toggle(ADVANCE_TYPES, value="advance").props("no-caps")
            day = ui.select(PAY_DAYS, label="День выплаты зарплаты").classes("w-full")
            preview = ui.label().classes("font-medium")
            basis = ui.input("Основание / документ (необязательно)").props("maxlength=300").classes("w-full")
            repeat = ui.checkbox("Это отдельная повторная выдача")
            loaded_date = today

            def preview_month():
                repeat.set_value(False)
                repeat.set_visibility(False)
                if loaded_date != issued_on.value:
                    preview.set_text("Уточняем день выплаты…" if issued_on.value else "Укажите дату выдачи")
                    return
                try:
                    target = advance_period(issued_on.value, day.value)
                    preview.set_text(f"Вычесть из зарплаты за {short_month(target)} · выплата {short_date(payday(target, day.value))}")
                except ValueError as exc:
                    preview.set_text(str(exc) if employee.value else "")

            def choose_person():
                value = options.get(employee.value, (None, None))[1]
                ready = loaded_date == issued_on.value
                day.set_value(value if ready else None)
                day.set_enabled(bool(ready and employee.value and not value))
                preview_month()

            async def update_schedule():
                nonlocal options, loaded_date
                target = issued_on.value
                loaded_date = ""
                choose_person()
                if not target:
                    return
                try:
                    refreshed = await call(service.advance_options, scope, issued_on=target)
                except Exception as exc:
                    if not modal.is_deleted and issued_on.value == target:
                        preview.set_text("Не удалось уточнить день выплаты. Проверьте дату.")
                        report(exc)
                    return
                if not modal.is_deleted and issued_on.value == target:
                    options, loaded_date = refreshed, target
                    choose_person()

            employee.on_value_change(choose_person)
            issued_on.on_value_change(update_schedule)
            for field in (amount, channel, day, basis):
                field.on_value_change(preview_month)
            choose_person()

            async def apply():
                if not employee.value:
                    raise ValueError("Выберите сотрудника")
                if not loaded_date or loaded_date != issued_on.value:
                    raise ValueError("Проверьте дату выдачи и день выплаты")
                try:
                    target = await call(service.record_advance, scope, employee.value, issued_on.value, amount.value,
                                        day=day.value, channel=channel.value, receipt_key=receipt_key, basis=basis.value,
                                        allow_duplicate=repeat.value)
                except DuplicateAdvance:
                    repeat.set_visibility(True)
                    raise
                ui.notify(f"Аванс записан · зарплата за {short_month(target)}", type="positive")
                month.set_value(issued_on.value[:7])
                tabs.set_value(advances_tab)

            save_buttons(modal, apply, "Записать аванс")
        modal.open()

    def calendar_editor():
        scope, when, revision = org.value, month.value, data["norm_id"]
        with ui.dialog() as modal, ui.card().classes("w-full max-w-lg"):
            ui.label(f"Норма рабочего времени · {short_month(when)}").classes("text-lg")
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
        return bool(data and hourly.selected and not hourly.selected[0]["id"].endswith((":trip", ":exit")))

    def price_editor():
        if not can_edit_price():
            return
        key = hourly.selected[0]["id"]
        row = next(r for r in data["hourly"] if f"{r['shift_id']}:{r['component']}" == key)
        edit_hourly_row(row)

    def edit_hourly_row(row):
        scope = org.value
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label(f"{row['label']} · {short_date(row['day'])} · смена {row['shift_number']}").classes("text-lg")
            ui.label(f"{row['name']} · {duration(row['minutes'])}")
            if row["component"] == "repair":
                ui.label(f"Должность на дату смены · {driver_group_label(row)}")
                ui.label(f"Источник ставки · {rate_source(row)}").classes("rag-meta")
            ui.label(document_label(row)).classes("text-sm")
            ui.label("Ручная ставка действует только для этой строки смены.").classes("rag-meta")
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

    other_rate_hint = ("Тариф «Другой вид» нельзя редактировать. "
                       "Для изменения ставки добавьте новый тариф с другой датой начала.")

    async def driver_groups():
        from .driver_groups import manage_driver_groups

        scope = org.value
        try:
            await manage_driver_groups(journal, call, scope)
            if scope == org.value and not desk.is_deleted:
                await refresh()
        except Exception as exc:
            report(exc)

    async def show_issues(key, request):
        if not isinstance(key, str) or request != version or key not in issues:
            return
        if not any(r["employee"] == key for r in totals.props["rows"]):
            return
        reasons = issues[key]
        scope, when = org.value, month.value
        choice = await explain(data, key, reasons)
        if not choice or desk.is_deleted:
            return
        if request != version or (scope, when) != (org.value, month.value):
            ui.notify("Расчёт обновился. Откройте причины ещё раз.", type="warning")
            return
        code, index = choice
        row = reasons[index]["row"]
        if code == "price":
            edit_hourly_row(row)
        elif code == "rate":
            preset = dict(since=row["day"], equipment=row["equipment"], workplace=row["workplace"])
            if "component" in row:
                preset.update(code=row["component"], target="pay")
                if row["component"] == "repair":
                    preset["driver_group"] = row["driver_group"]
                    preset["driver_group_name"] = row["driver_group_name"]
            else:
                preset["formula"] = "trip"
            await rate_editor(preset=preset)
        elif code == "positions":
            await driver_groups()
        elif code == "rates":
            tabs.set_value(rates_tab)
        elif code == "norm":
            calendar_editor()

    async def selected_issues():
        if totals.selected:
            await show_issues(totals.selected[0]["employee"], version)

    async def rate_editor(previous=None, *, preset=None):
        scope, when = org.value, month.value
        initial = previous or preset or {}
        kinds = {k: v for k, v in data["time_types"].items() if not v["archived"] and (v["pay"] or v["bill"])}
        editing_trip = "formula" in initial
        if initial and not editing_trip and (initial["code"] not in kinds or not kinds[initial["code"]][initial["target"]]):
            ui.notify("Сначала включите назначение в видах времени", type="warning")
            return
        try:
            refs = await call(service.rate_options, scope)
            groups = await call(journal.driver_groups, scope) if not previous or initial.get("code") == "repair" else []
        except Exception as exc:
            report(exc)
            return
        if desk.is_deleted or (scope, when) != (org.value, month.value):
            return
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label("Изменить тариф" if previous else "Новый тариф").classes("text-lg")
            if preset:
                ui.label("Тариф действует с выбранной даты для всех подходящих смен. Проверьте условия перед сохранением.").classes("rag-meta")
            mode = ui.toggle({"time": "Время", "trip": TRIP_WORK, "other": "Другой вид"},
                             value="time" if kinds and not editing_trip else "trip").props("no-caps").classes("w-full")
            with ui.column().classes("w-full gap-2") as time_options:
                options = {k: v["label"] for k, v in kinds.items()}
                kind = ui.select(options, label="Вид времени", value=initial.get("code", next(iter(options), None))).classes("w-full")
                if not previous:
                    with ui.row().classes("gap-1 w-full"):
                        for code in shift_time.DEFAULTS:
                            if code in options:
                                ui.button(options[code], on_click=lambda key=code: kind.set_value(key)).props("flat dense no-caps")
                target = ui.select({}, label="Для кого").classes("w-full")
                current_group = initial.get("driver_group", "")
                group_options = {g["id"]: g["name"] + (" (архив)" if g["archived"] else "")
                                 for g in groups if not g["archived"] or g["id"] == current_group}
                if current_group and current_group not in group_options:
                    group_options[current_group] = initial["driver_group_name"]
                with ui.column().classes("w-full gap-1") as repair_options:
                    driver_group = ui.select({"": ALL_GROUPS, **group_options}, label="Должность",
                                             value=current_group, with_input=True).classes("w-full")
                    ui.label("Для другой должности добавьте новый тариф." if previous else
                             "Ремонт оплачивается по должности на дату смены. Если для неё нет тарифа, "
                             "применяется ставка для всех должностей.").classes("rag-meta")
                repair_options.bind_visibility_from(kind, "value", value="repair")
                hourly_units = {"hour": "За час", "minute": "За минуту"}
                work_units = dict(hourly_units, shift="За смену")
                basis = ui.toggle(work_units,
                                  value="hour" if editing_trip else initial.get("unit", "hour")).props("no-caps")
                ui.label(SHIFT_HINT).classes("rag-meta text-sm").bind_visibility_from(basis, "value", value="shift")

                def set_units():
                    units = work_units if kind.value == "work" and target.value == "pay" else hourly_units
                    if units != basis.options:
                        basis.set_options(units, value=basis.value if basis.value in units else "hour")

                def targets():
                    item = kinds.get(kind.value, {})
                    choices = {k: v for k, v in (("pay", "Сотрудник"), ("bill", "Заказчик, с НДС")) if item.get(k)}
                    selected = target.value or initial.get("target")
                    target.set_options(choices, value=selected if selected in choices else next(iter(choices), None))
                    set_units()

                target.on_value_change(set_units)
                kind.on_value_change(targets)
                targets()
            time_options.bind_visibility_from(mode, "value", value="time")
            work = ui.input("Вид работы").props("maxlength=200")
            unit = ui.select(UNITS, value="hour", label="Единица расчёта")
            explanation = ui.label(other_rate_hint).classes("text-sm")
            for field in (work, unit, explanation):
                field.bind_visibility_from(mode, "value", value="other")
            price = ui.number("Ставка, ₽ за единицу", min=0, step=0.01, value=initial.get("kopecks", 0)/100 or None)
            with ui.column().classes("w-full gap-1") as conditions:
                formula = ui.select({"trip": "За каждый рейс (ходку)", "shift": "Фиксировано за смену",
                                     "quota": "До нормы пропорционально, далее доплата",
                                     "minimum": "До нормы фиксировано, далее доплата"},
                                    value=initial.get("formula", "trip"), label="Расчёт за смену").classes("w-full")
                quota = ui.number("Норма рейсов за смену", min=1, step=1, value=initial.get("quota") or None)
                bonus = ui.number("За каждый рейс сверх нормы, ₽", min=0.01, step=0.01,
                                  value=initial.get("bonus", 0)/100 or None)
                ui.label("Количество рейсов берётся из путевого. Перегон оплачивается отдельно.").classes("text-xs")
            conditions.bind_visibility_from(mode, "value", value="trip")

            def describe_formula():
                choice = formula.value if mode.value == "trip" else "trip"
                for field in (quota, bonus):
                    field.set_visibility(choice in ("quota", "minimum"))
                if mode.value == "time" and basis.value == "shift":
                    price.set_label("Ставка за смену, ₽")
                else:
                    price.set_label({"shift": "За смену, ₽", "trip": "Ставка, ₽ за единицу"}.get(choice, "За полную норму, ₽"))

            basis.on_value_change(describe_formula)
            formula.on_value_change(describe_formula)
            mode.on_value_change(describe_formula)
            describe_formula()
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
                for field in (mode, kind, target, driver_group, eq, wp):
                    field.disable()
                ui.label("Та же дата исправит ставку. Новая дата начнёт следующий период.").classes("text-sm")

            async def submit():
                fields = dict(price=price.value, since=since.value, equipment=eq.value or "", workplace=wp.value or "")
                if mode.value == "time":
                    if kind.value == "repair" and target.value == "pay":
                        fields["driver_group"] = driver_group.value or ""
                    await call(service.save_time_rate, scope, code=kind.value, target=target.value, unit=basis.value,
                               previous=initial.get("id") if since.value == initial.get("since") else None, **fields)
                else:
                    trip = mode.value == "trip"
                    if trip:
                        fields.update(formula=formula.value, quota=quota.value, bonus=bonus.value)
                        if previous and editing_trip and since.value == initial["since"]:
                            fields.update(previous=initial["id"], revision=initial["revision"])
                    await call(journal.add_rate, organization_id=scope, work=TRIP_WORK if trip else work.value,
                               unit="trip" if trip else unit.value, **fields)
            save_buttons(modal, submit, "Сохранить тариф")
        modal.open()

    def selected_rate():
        if not data or not tariffs.selected:
            return None
        key = tariffs.selected[0]["id"]
        if key < 0:
            return next((r for r in data["rates"] if -r["id"] == key
                         and r["unit"] == "trip" and r["work"] == TRIP_WORK), None)
        return next((r for r in data["time_rates"] if r["id"] == key), None)

    def select_rate():
        editable = selected_rate() is not None
        update_rate.set_enabled(editable)
        rate_note.set_visibility(bool(tariffs.selected) and not editable)

    async def edit_selected_rate():
        if rate := selected_rate():
            await rate_editor(rate)

    async def name_editor():
        scope = org.value
        options = await call(service.name_options, scope)
        if org.value != scope:
            return
        selected = totals.selected[0]["employee"] if totals.selected else None
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label("ФИО для квитков").classes("text-lg")
            labels = {}
            for key, item in options.items():
                suffix = key if not key.startswith("staff:") else "без входа"
                labels[key] = f'{item["original"]} · {suffix}'
                if item["name"]:
                    labels[key] += " · " + item["name"]
            employee = ui.select(labels, label="Сотрудник или логин", with_input=True,
                                 value=selected if selected in options else None).classes("w-full")
            full = ui.input("Фамилия Имя Отчество").props("maxlength=200 clearable").classes("w-full")
            ui.label("Для расчёта, печати и сверки с 1С во всех месяцах этой организации. "
                     "Логин не изменится. Очистите поле, чтобы вернуть исходное имя.").classes("text-sm")

            def show_name():
                full.set_value(options.get(employee.value, {}).get("name", ""))

            employee.on_value_change(show_name)
            show_name()

            async def submit():
                if employee.value not in options:
                    raise ValueError("Выберите сотрудника")
                await call(service.save_name, scope, employee.value, full.value,
                           revision=options[employee.value]["revision"])

            save_buttons(modal, submit, "Сохранить ФИО")
        modal.open()

    async def timesheet(*, exits=False):
        from .exit_timesheet import show_exit_timesheet
        from .salary_timesheet import show_salary_timesheet

        scope, when = org.value, month.value
        try:
            show = show_exit_timesheet if exits else show_salary_timesheet
            await show(journal, call, report, scope, when)
            if not desk.is_deleted and (org.value, month.value) == (scope, when):
                await refresh()
        except Exception as exc:
            report(exc)

    async def edit_employment():
        if not totals.selected:
            return
        scope, when = org.value, month.value
        employee = totals.selected[0]["employee"]
        try:
            saved = await edit_salary_employment(journal, call, report, scope, employee, when)
            if saved and not desk.is_deleted and (org.value, month.value) == (scope, when):
                await refresh()
        except Exception as exc:
            report(exc)

    async def entry_editor(payment=False):
        scope, when = org.value, month.value
        if payment:
            options = await call(service.employment_options, scope)
            people = options["people"]
        else:
            people = await call(service.employees, scope)
        if (org.value, month.value) != (scope, when) or not data:
            return
        people.update({k: p["name"] for k, p in data["people"].items() if k not in people})
        types = data["types"]
        settings = data["people"]
        with ui.dialog() as modal, ui.card().classes("w-full max-w-md"):
            ui.label(f"{'Оплата с месяца' if payment else 'Операция за месяц'} · {short_month(when)}").classes("text-lg")
            selected = totals.selected[0]["employee"] if payment and totals.selected else None
            employee = ui.select(people, label="Сотрудник", with_input=True, value=selected).classes("w-full")
            if payment:
                method = ui.radio(PAY_METHODS, value="tariff").props("inline").classes("w-full")
                amount = ui.input().props("inputmode=decimal").classes("w-full")
                labels = {"salary": "Оклад, ₽", "hour": "Ставка за час, ₽", "trip": "Ставка за рейс, ₽",
                          "shift": "Ставка за смену, ₽"}
                note = ui.label().classes("text-sm")
                with ui.column().classes("w-full gap-1") as employment:
                    ui.label("Трудоустройство").classes("font-medium")
                    ui.label("Если данных пока нет, оставьте поля пустыми.").classes("rag-meta")
                    fields = SalaryEmploymentFields(options, when, service, call, report, scope)

                def show_rate():
                    setting = settings.get(employee.value, {})
                    current = setting.get("method") == method.value and setting.get("rate")
                    amount.set_label(labels.get(method.value, "Ставка, ₽"))
                    amount.set_value(rub(current) if current else "")
                    amount.set_visibility(method.value in labels)
                    employment.set_visibility(method.value == "salary" and bool(employee.value))
                    note.set_text({
                        "tariff": "Для оплаты за смену по технике или объекту откройте «Тарифы → Новый тариф → Работа». "
                                  "Для оплаты за выход укажите ставку в разделе «Должности».",
                        "salary": "Расчёт по утверждённой норме месяца.",
                        "hour": "Личная ставка за работу. Дополнительное время оплачивается отдельно.",
                        "trip": "Вместо оплаты часов работы. Дополнительное время оплачивается отдельно.",
                        "shift": SHIFT_HINT,
                    }[method.value])

                def show_method():
                    fields.select_employee(employee.value)
                    method.set_value(settings.get(employee.value, {}).get("method", "tariff"))
                    show_rate()

                employee.on_value_change(show_method)
                method.on_value_change(show_rate)
                show_method()
            else:
                kind = ui.select(
                    {k: f"{label} · {GROUPS[g]}" for k, (label, g) in types.items() if k not in ADVANCE_TYPES},
                    label="Вид операции",
                    with_input=True,
                ).classes("w-full")
                ui.label("Эта операция увеличит начисления. Для записи уже выплаченной суммы выберите сотрудника "
                         "в «Предварительном расчёте» и нажмите «Рассчитать на дату».").classes(
                    "text-warning text-sm").bind_visibility_from(kind, "value", backward=lambda k: k == "termination")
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
                    and k not in ("card_salary", "alimony")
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
                    monthly.value = kind.value == "union"
                    monthly.set_visibility(kind.value not in ("card_salary", "alimony"))

                kind.on_value_change(type_changed)

            async def apply():
                if not employee.value:
                    raise ValueError("Выберите сотрудника")
                if payment:
                    await call(service.set_pay_method, scope, when, employee.value, method.value, amount.value,
                               revision=settings.get(employee.value, {}).get("pay_revision"),
                               employment=fields.changes() if method.value == "salary" else None)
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

    def stop(table=None):
        source = issued if table is issued else ledger
        if not source.selected:
            return
        selected = source.selected[0]
        scope, when = org.value, selected.get("since", month.value)
        with ui.dialog() as modal, ui.card().classes("w-full max-w-sm"):
            ui.label(f"Отменить «{selected['label']}» для {selected['name']} за {short_month(when)}?")
            if selected["issued"]:
                ui.label(f"{short_date(selected['issued'])} · {selected['amount']} ₽")
            save_buttons(
                modal, lambda: call(service.stop_item, scope, when, selected["id"]),
                "Отменить запись" if selected["issued"] else "Отменить с месяца"
            )
        modal.open()

    def show_payday(day):
        today = date.today()
        month.set_value((today.replace(day=1) - timedelta(days=1)).isoformat()[:7])
        report_day.set_value(day)
        tabs.set_value(result_tab)

    actions = []

    def action(label, icon, callback, *, primary=False):
        button = ui.button(label, icon=icon, on_click=callback).props("no-caps" if primary else "flat no-caps")
        actions.append(button)
        return button

    with ui.column().classes("rag-payroll-view w-full min-w-0 gap-3") as desk:
        with ui.row().classes("rag-page-heading"):
            ui.label("Зарплата · расчёт за месяц").classes("rag-page-title")
            with ui.row().classes("rag-page-actions items-center gap-2"):
                settings = ui.button("Настройки зарплаты", icon="settings").props("flat no-caps icon-right=expand_more")
                actions.append(settings)
                with settings, ui.menu().props("auto-close").classes("rag-journal-menu"):
                    action("Оклад и тарифы", "payments", lambda: entry_editor(True))
                    action("Должности", "work_outline", driver_groups)
                    names_button = action("ФИО для квитков", "badge", name_editor)
                    names_button.set_visibility(False)
        with ui.row().classes("rag-page-tools w-full items-center gap-2"):
            org = ui.select(
                organizations,
                label="Организация журнала",
                value=next(iter(organizations)) if len(organizations) == 1 else None,
            ).props("outlined dense").classes("min-w-48 max-w-full")
            org.set_visibility(len(organizations) > 1)
            month = ui.input("Расчётный месяц", value=date.today().strftime("%Y-%m")).props(
                "type=month outlined dense stack-label").classes("max-w-full")
            ui.button("Обновить", icon="refresh", on_click=refresh).props("outline no-caps").tooltip("Обновить расчёт")
            action("Норма месяца", "calendar_month", calendar_editor)
            for payday_number in PAY_DAYS:
                if date.today().day in (payday_number - 1, payday_number):
                    due = date.today().replace(day=payday_number)
                    ui.button(f"К выплате {due:%d.%m}", icon="event",
                              on_click=lambda d=payday_number: show_payday(d)).props("outline no-caps")
            norm_text = ui.label().classes("text-sm")
        with ui.tabs().props("align=left no-caps mobile-arrows outside-arrows").classes("w-full min-w-0") as tabs:
            result_tab = ui.tab("Предварительный расчёт")
            cash_tab = ui.tab("Выдачи и возвраты")
            advances_tab = ui.tab("Авансы")
            items_tab = ui.tab("Начисления и удержания")
            rates_tab = ui.tab("Тарифы")
            hours_tab = ui.tab("Часы и рейсы")
        with ui.tab_panels(tabs, value=result_tab).classes("w-full min-w-0"):
            with ui.tab_panel(cash_tab):
                cash_summary = ui.label().classes("font-medium")
                payments = ListTable(columns=columns((
                    ("id", "№"), ("day", "Дата"), ("name", "Сотрудник"), DRIVER_GROUP, ("kind", "Операция"),
                    ("amount", "Сумма, ₽"), ("status", "Состояние"), ("before", "Остаток до, ₽"),
                    ("basis", "Документ"), ("actor", "Внёс"), ("stamp", "Внесено, UTC"),
                    ("reason", "Причина отмены"), ("void_actor", "Отменил"), ("void_stamp", "Отменено, UTC"))),
                    rows=[], row_key="id", selection="single", pagination=25, group_by=DRIVER_GROUP[0],
                    on_select=lambda: undo_cash.set_enabled(bool(payments.selected and not payments.selected[0]["voided"]))
                ).props("flat wrap-cells").classes("w-full")
                payments.on_filter_change(summarize_cash)
                with payments.selection_bar():
                    undo_cash = ui.button("Отменить запись", icon="undo", on_click=cancel_cash).props("no-caps")
            with ui.tab_panel(advances_tab):
                with ui.row().classes("rag-page-tools"):
                    action("Добавить аванс", "account_balance_wallet", advance_editor, primary=True)
                    issued_summary = ui.label().classes("font-medium")
                issued = ListTable(columns=columns((
                    ("issued", "Дата выдачи"), ("name", "Сотрудник"), DRIVER_GROUP, ("amount", "Сумма, ₽"),
                    ("label", "Способ"), ("salary_month", "Зарплата за"), ("payday", "Дата выплаты"),
                    ("state", "Статус"), ("basis", "Основание"), ("actor", "Внёс"))),
                    rows=[], row_key="id", selection="single", pagination=25, group_by=DRIVER_GROUP[0],
                    on_select=select_advance
                ).props("flat wrap-cells").classes("w-full")
                issued.on_filter_change(summarize_advances)
                issued.on_edit(edit_advance)
                with issued.selection_bar():
                    change_advance = ui.button("Изменить аванс", icon="edit", on_click=edit_advance).props("no-caps")
                    ui.button("История", icon="history", on_click=advance_history).props("outline no-caps")
                    cancel_advance = ui.button("Отменить аванс", icon="event_busy",
                                               on_click=lambda: stop(issued)).props("outline no-caps")
            with ui.tab_panel(hours_tab):
                missing = ui.label().classes("text-warning")
                hourly = ListTable(columns=columns((("day","Дата"),("bill","Путевой лист"),("name","Сотрудник"), DRIVER_GROUP,
                    ("kind","Работа"),("quantity","Объём"),("price","Ставка, ₽"),("amount","Сумма, ₽"),("source","Источник"),
                    ("status","Статус"),("equipment","Техника"),("workplace","Объект"))), rows=[], row_key="id",
                    selection="single", pagination=25, group_by=DRIVER_GROUP[0],
                    on_select=lambda: edit_price.set_enabled(can_edit_price())
                ).props("flat wrap-cells").classes("w-full")
                hourly.on_filter_change(summarize_hours)
                hourly.on_edit(price_editor)
                with hourly.selection_bar():
                    edit_price = ui.button("Ставка смены", icon="edit", on_click=price_editor).props("no-caps")
            with ui.tab_panel(rates_tab):
                with ui.row().classes("rag-page-tools"):
                    action("Новый тариф", "add_card", lambda: rate_editor(), primary=True)
                    action("Должности", "work_outline", driver_groups)
                    action("Виды времени", "schedule", time_type_editor)
                rate_columns = columns((("equipment", "Техника"), ("workplace", "Объект"), ("work", "Вид работы"),
                                        DRIVER_GROUP, ("price", "Ставка, ₽"), ("unit", "Расчёт"), ("target", "Для кого"),
                                        ("since", "Действует с")))
                tariffs = ListTable(
                    columns=rate_columns, rows=[], row_key="id", selection="single",
                    on_select=select_rate, group_by=DRIVER_GROUP[0],
                    pagination={"rowsPerPage": 25, "sortBy": "equipment", "descending": False},
                ).props("flat wrap-cells").classes("w-full")
                tariffs.on_edit(edit_selected_rate)
                with tariffs.selection_bar():
                    rate_note = ui.label(other_rate_hint).classes("text-sm max-w-sm")
                    rate_note.set_visibility(False)
                    update_rate = ui.button("Изменить тариф", icon="edit", on_click=edit_selected_rate).props("no-caps")
            with ui.tab_panel(result_tab):
                with ui.row().classes("rag-page-tools"):
                    report_day = ui.select({-1: "Все", **PAY_DAYS, 0: "Уточнить"}, label="День выплаты",
                                           value=-1, on_change=filter_day).props("outlined dense").classes("min-w-36")
                    sort_order = ui.select(PRINT_ORDERS, label="Порядок печати", value="name").props(
                        "outlined dense").classes("w-64 max-w-full")
                    action("Табель", "calendar_month", timesheet)
                    action("Отметить выходы", "event_available", lambda: timesheet(exits=True))
                    print_buttons = (
                        action("Комплект на утверждение", "print", lambda: document(mode="bundle"), primary=True),
                        action("Ведомость", "table_view", lambda: document()),
                        action("Все квитки", "receipt", lambda: document(mode="slips")),
                    )
                print_scope = ui.label().classes("text-sm")
                group_dates = ui.label("В списке указана должность на конец месяца. Ставки ремонта и выходов зависят от должности "
                                       "на дату смены. Смотрите «Часы и рейсы».").classes("rag-meta")
                changed = ui.column().classes("w-full gap-1")
                balance_summary = ui.label().classes("font-medium")
                totals = (
                    ListTable(
                        columns=columns(
                            (
                                ("name", "Сотрудник"),
                                DRIVER_GROUP,
                                ("settlement", "Состояние"),
                                ("estimate", "К выдаче, ₽"),
                                ("early_paid", "Досрочно всего, ₽"),
                                ("paid", "Выдано наличными, ₽"),
                                ("debt", "Долг, ₽"),
                                ("returned", "Возвращено, ₽"),
                                ("payday", "Дата выплаты"),
                                ("method", "Оплата"),
                                ("rate", "Ставка, ₽"),
                                ("exits", "Выходы подтверждены"),
                                ("pending_exits", "Выходы без подтверждения"),
                                ("employer", "Работодатель"),
                                ("hired_on", "Дата приёма"),
                                ("dismissed_on", "Дата увольнения"),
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
                        cell_templates={"estimate": ESTIMATE_CELL},
                        group_by=DRIVER_GROUP[0],
                        selection="single",
                        on_select=select_person,
                        pagination=25,
                    )
                    .props("flat")
                    .classes("w-full")
                )
                totals.on_filter_change(summarize_people)
                totals.on("payissue", lambda e: show_issues(*e.args)
                          if isinstance(e.args, list) and len(e.args) == 2 else None)
                totals.on_edit(selected_issues)
                with totals.selection_bar():
                    reason_button = ui.button("Почему не рассчитано", icon="info_outline",
                                              on_click=selected_issues).props("no-caps outline")
                    record = ui.button("Записать выдачу", icon="payments", on_click=cash_editor).props("no-caps")
                    early = ui.button("Рассчитать на дату", icon="event_available", on_click=early_editor).props(
                        "outline no-caps").tooltip("Расчёт при увольнении и досрочные выплаты")
                    hiring = ui.button("Трудоустройство", icon="work", on_click=edit_employment).props("flat no-caps")
                    slip = ui.button("Квиток", icon="receipt_long",
                                     on_click=lambda: document(totals.selected[0]["employee"]) if totals.selected else None
                                     ).props("flat no-caps")
            with ui.tab_panel(items_tab):
                with ui.row().classes("rag-page-tools"):
                    action("Добавить операцию", "add", lambda: entry_editor(False), primary=True)
                    action("Выплаты из 1С", "upload_file",
                           lambda: payment_import(service, call, report, org.value, month.value, refresh))
                    action("Новый вид", "playlist_add", type_editor)
                ledger = (
                    ListTable(
                        columns=columns(
                            (
                                ("name", "Сотрудник"),
                                DRIVER_GROUP,
                                ("label", "Вид"),
                                ("kind", "Группа"),
                                ("amount", "Сумма, ₽"),
                                ("rate", "Ставка"),
                                ("earnings", "База, ₽"),
                                ("period", "Период"),
                                ("issued", "Выдано"),
                                ("basis", "Основание"),
                                ("actor", "Внёс"),
                                ("state", "Статус"),
                            )
                        ),
                        rows=[],
                        row_key="id",
                        group_by=DRIVER_GROUP[0],
                        selection="single",
                        pagination=25,
                        on_select=lambda: remove.set_enabled(
                            bool(ledger.selected and not ledger.selected[0]["stopped"])
                        ),
                    )
                    .props("flat wrap-cells")
                    .classes("w-full")
                )
                with ledger.selection_bar():
                    remove = ui.button("Отменить с месяца", icon="event_busy", on_click=stop).props("no-caps")
        async def change_organization():
            for table in (totals, payments, issued, ledger, tariffs, hourly):
                table.reset_filters()
            await refresh()

        org.on_value_change(change_organization)
        month.on_value_change(refresh)
    await refresh()
