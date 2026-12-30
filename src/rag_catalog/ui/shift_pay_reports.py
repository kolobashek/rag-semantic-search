"""Printable payroll views. Values come from one authorized monthly snapshot, in kopecks."""

from datetime import date
from decimal import Decimal
from html import escape

from rag_catalog.core.shift_operations import UNITS
from rag_catalog.core.shift_payroll import CASH_KINDS, GROUPS, PAY_METHODS

PRINT_ORDERS = {"name": "По алфавиту", "day": "По дню выплаты, затем ФИО", "method": "По способу оплаты, затем ФИО",
                "driver_group": "По должности, затем ФИО"}
PAYMENT_CHANNELS = {"cash": "наличными", "card": "на карту"}


def trip_label(row):
    mode = row.get("formula", "trip")
    if mode == "shift":
        return "За смену"
    if mode == "trip":
        return "Рейсы"
    n = row["quota"]
    base = f"За {n} рейс. пропорционально" if mode == "quota" else f"До {n} рейс. фиксировано"
    extra = max(0, row["trips"] - n) if "trips" in row else None
    return base + (f", сверх: {extra} × " if extra is not None else ", сверх: ") + rub(row["bonus"]) + " ₽/рейс"


def rub(cents):
    return "—" if cents is None else f"{Decimal(cents) / 100:.2f}"


def short_month(iso):
    return date.fromisoformat(iso + "-01").strftime("%m.%Y") if iso else ""


def short_date(iso):
    return date.fromisoformat(iso).strftime("%d.%m.%Y")


def _table(headers, rows):
    def row(values, tag="td"):
        return "<tr>" + "".join(f"<{tag}>{escape(str(v))}</{tag}>" for v in values) + "</tr>"

    return (f'<table><thead>{row(headers, "th")}</thead><tbody>'
            + "".join(row(line) for line in rows) + "</tbody></table>")


def _settled_early(p):
    return bool(p.get("early_paid") and p["due"] == 0 and not p["debt"])


def _paydate(p):
    if _settled_early(p):
        return "Выплачено"
    if p["pay_date"]:
        return short_date(p["pay_date"])
    return "Проверить даты" if p["day_conflict"] else "Уточнить"


def settlement_status(p):
    if p["due"] is None:
        return "Не рассчитано"
    if p["debt"]:
        return "Долг сотрудника"
    if p["due"]:
        return "К доплате" if p["paid"] or p.get("early_paid") else "К выдаче"
    if p.get("early_paid"):
        return "Рассчитан досрочно"
    return "Рассчитан" if p["paid"] or p["returned"] else "Нет остатка"


def method_label(person):
    if person.get("flat_shift_rate"):
        return "За смену"
    if person["method"] == "tariff" and person["per_shift"]:
        return "За выход"
    return PAY_METHODS[person["method"]]


def exit_source(row):
    source = row.get("source", "group")
    if row.get("conflict") or source == "conflict":
        return "Разные ставки за одну смену"
    if row["price"] is None:
        return "Нет ставки за выход"
    label = {"personal": "Личная ставка", "rate": "Тариф", "group": "По должности"}[source]
    since = row["since"]
    if not since:
        return label
    return f"{label} с {short_month(since) if len(since) == 7 else short_date(since)}"


def has_pending(person):
    return bool(person["pending"] or person["pending_trips"] or person["pending_exits"]
                or any(t["pending"] for t in person["other_time"].values()))


def exit_counts(group):
    approved = sum(p["exits"] for p in group)
    pending = sum(p["pending_exits"] for p in group)
    unpriced = sum(p["unpriced_exits"] for p in group)
    counts = [f"Выходов подтверждено {approved}"] if approved or pending else []
    if pending:
        counts.append(f"Без подтверждения {pending}")
    if unpriced:
        if any(p.get("shift_rate_conflict") for p in group):
            counts.append(f"Выходов без расчёта {unpriced} · Есть разные ставки за одну смену")
        else:
            counts.append(f"Без ставки за выход {unpriced}")
    return " · ".join(counts)


def _early_notes(sheet):
    """Payments are already included in the cash or card columns."""
    notes = {}
    for r in sheet.get("settlements", ()):
        if r["voided"]:
            continue
        line = f'{short_date(r["paid_on"])} — {rub(r["cents"])} ₽ {PAYMENT_CHANNELS[r["channel"]]}'
        notes.setdefault(r["employee"], []).append(line)
    return {key: "Досрочно выплачено " + ", ".join(lines) for key, lines in notes.items()}


def _statement(sheet, keys, notes):
    group = [sheet["people"][key] for key in keys]
    fields = {
        "gross": "Начислено", "advance": "Аванс наличными¹", "card_advance": "Аванс на карту",
        "card_salary": "Зарплата на карту", "alimony": "Алименты", "other_debit": "Прочие удержания",
        "voluntary": "Взносы",
    }
    if any(p["paid"] for p in group):
        fields["paid"] = "Выдано"
    if any(p["returned"] for p in group):
        fields["returned"] = "Возврат"
    fields.update(due="К выдаче", debt="Долг")
    rows = [[" · ".join(filter(None, (p["name"], p.get("driver_title"), exit_counts([p]), notes.get(key)))), _paydate(p),
             *(rub(p[field]) for field in fields), ""] for key, p in zip(keys, group)]
    ready = [p for p in group if p["due"] is not None]
    rows.append(["Итого по рассчитанным", len(ready), *(rub(sum(p[k] for p in ready)) for k in fields), ""])
    result = _table(["Сотрудник", "Выплата", *fields.values(), "Подпись"], rows)
    if counts := exit_counts(group):
        result += f"<p>{escape(counts)}</p>"
    if len(ready) != len(group):
        result += f"<p>Не вошли в итог: {len(group)-len(ready)}. Проверьте норму, тарифы и рейсы.</p>"
    if any(p["day_conflict"] for p in group):
        result += "<p>Дни выплаты в записях и карточке расходятся. Требуется сверка.</p>"
    pending = sum(map(has_pending, group))
    if pending:
        result += f"<p>Сотрудников с неподтверждёнными сменами — {pending}. Эти смены не включены в начисления.</p>"
    if "paid" in fields:
        result += "<p>Выдано наличными без авансов. К выдаче указан оставшийся расчёт, включая доплаты.</p>"
    return (result + "<p>¹ Включая ранее записанные авансы без способа выдачи.</p>"
            "<p class='sign'>Составил _____________________ &nbsp; Утверждаю _____________________ &nbsp; Дата ____________</p>")


def _settlement_scope(sheet):
    lines = ["Учтены все внесённые за месяц начисления, удержания и выплаты."]
    if sheet.get("pending_count"):
        lines.append(f'Неподтверждённые смены за период исключены ({sheet["pending_count"]}).')
    if sheet.get("later_count"):
        lines.append(f'Смены после даты увольнения исключены ({sheet["later_count"]}).')
    if sheet.get("later_paid"):
        lines.append(f'В том числе уже учтено {rub(sheet["later_paid"])} ₽ выплат после даты увольнения.')
    return "<p>" + escape(" ".join(lines)) + "</p>"


def _archived_payment(payment):
    detail = f'{short_date(payment["paid_on"])} · {PAYMENT_CHANNELS[payment["channel"]]}'
    if payment["basis"]:
        detail += f' · {payment["basis"]}'
    rows = [["Остаток до выплаты", "", rub(payment["before_cents"])]]
    if payment["voided"]:
        rows.append(["Запись выплаты отменена", detail, rub(payment["cents"])])
    else:
        rows.append(["Выплачено при увольнении", detail, rub(payment["cents"])])
        rows.append(["Остаток после выплаты", "", rub(payment["before_cents"] - payment["cents"])])
    return rows


def _slip(sheet, employee, note):
    p = sheet["people"].get(employee)
    if not p:
        raise ValueError("Обновите расчёт и выберите сотрудника")
    payday = ""
    if not sheet.get("cutoff"):
        payday = " · Рассчитан досрочно" if _settled_early(p) else f" · выплата: {_paydate(p)}"
    parts = [f'<h3>{escape(p["name"])}{payday}</h3>']
    if sheet.get("cutoff"):
        parts.append(_settlement_scope(sheet))
    if p.get("driver_title"):
        parts.append(f'<p>Должность: {escape(p["driver_title"])}</p>')
    counts = exit_counts([p])
    time = [counts] if counts else []
    if p["minutes"] or not counts:
        time.append(f'Работа: {p["minutes"]/60:g} ч')
    if p["trips"] or not counts:
        time.append(f'Рейсы: {p["trips"]}')
    time.extend(f'{v["label"]}: {v["minutes"]/60:g} ч' for v in p["other_time"].values() if v["minutes"])
    if p["salary"] and sheet["norm_id"]:
        time.extend([f'Норма: {sum(sheet["days"])/60:g} ч', f'Сверх нормы: {p["extra_minutes"]/60:g} ч'])
    parts.append("<p>" + escape(" · ".join(time)) + "</p>")
    method = method_label(p) + (f' · {rub(p["rate"])} ₽' if p["rate"] else "")
    rows = [["Основная оплата", method, rub(p["base"])]]
    for r in sheet["items"]:
        if r["employee"] != employee or r["stopped"] or r["kind"] == "memo":
            continue
        desc = r["label"]
        if r["issued_on"]:
            desc += " · " + short_date(r["issued_on"])
        if r["basis_points"]:
            desc += f' · {r["basis_points"]/100:g}%'
        rows.append([GROUPS[r["kind"]], desc, rub(r["calculated"])])
    rows += [["Итого начислено", "", rub(p["gross"])],
             ["Всего вычтено", "Включая взносы, авансы и карту", rub(p["debit"] + p["voluntary"]) if p["gross"] is not None else "—"]]
    if p.get("cash_lines"):
        rows.append(["До расчёта наличными", "", rub(p["estimate"])])
        for _, when, kind, amount in p["cash_lines"]:
            rows.append([CASH_KINDS[kind], short_date(when), rub(amount)])
    if payment := sheet.get("payment"):
        if payment["employee"] != employee:
            raise ValueError("Выберите расчёт этого сотрудника")
        rows.extend(_archived_payment(payment))
    else:
        label = "К доплате" if p["due"] and (p["paid"] or p.get("early_paid")) else "К выдаче"
        rows += [[label, "", rub(p["due"])], ["Долг сотрудника", "", rub(p["debt"])]]
    parts.append(_table(["Расчёт", "Вид", "Сумма, ₽"], rows))
    if note:
        parts.append(f"<p>{escape(note)}</p>")
    if p["due"] is None:
        parts.append("<p>Расчёт неполный. Проверьте норму, тарифы и рейсы.</p>")
    if has_pending(p) and not sheet.get("pending_count"):
        parts.append("<p>Есть неподтверждённые смены. Они не вошли в расчёт.</p>")
    exits = [r for r in sheet["exits"] if r["employee"] == employee and r["status"] == "approved"]
    if exits:
        parts.append("<h3>Оплата за смены</h3>" if p["method"] == "shift" or p.get("flat_shift_rate")
                     else "<h3>Оплата за выходы</h3>")
        parts.append(_table(["Дата", "Смена", "Должность", "Источник", "Ставка, ₽", "Сумма, ₽"],
                            [[short_date(r["day"]), r["shift_number"], r["driver_group_name"] or "—",
                              exit_source(r), rub(r["price"]), rub(r["amount"])]
                             for r in sorted(exits, key=lambda x: (x["day"], x["shift_number"]))]))
    detail = []
    for kind in ("hourly", "by_trip", "piecework"):
        for r in sheet[kind]:
            if r["employee"] != employee or r.get("status", "approved") != "approved":
                continue
            if kind == "piecework":
                line = r["line"]
                label, qty = line["work"], f'{line["quantity"]} {UNITS[line["unit"]]}'
                price, amount = line["kopecks"], line["amount"]
            else:
                label = r["label"] if kind == "hourly" else trip_label(r)
                qty = f'{r["minutes"]/60:g} ч' if kind == "hourly" else ("1 смена" if r.get("formula") == "shift" else f'{r["trips"]} рейс.')
                price, amount = r["price"], r["amount"]
            detail.append([r["day"], r["bill"], r["workplace"], label, qty, rub(price), rub(amount)])
    if detail:
        parts.append("<h3>В составе основной оплаты</h3>")
        parts.append(_table(["Дата", "Путевой", "Объект", "Работа", "Объём", "Ставка, ₽", "Сумма, ₽"],
                            sorted(detail, key=lambda row: row[0])))
    return "".join(parts)


def print_keys(sheet, day, order, employees=None):
    def sort_key(key):
        p = sheet["people"][key]
        group = {"day": p["pay_day"] or 99, "method": method_label(p), "name": "",
                 "driver_group": (p.get("driver_group_name") or "Без должности").casefold()}[order]
        return group, p["name"].casefold().replace("ё", "е"), key

    return sorted((k for k, p in sheet["people"].items()
                   if (day == -1 or (p["pay_day"] or 0) == day) and (employees is None or k in employees)),
                  key=sort_key)


def find_payslips(sheet, keys, query):
    words = query.casefold().replace("ё", "е").split()
    return [i for i, key in enumerate(keys)
            if all(word in sheet["people"][key]["name"].casefold().replace("ё", "е") for word in words)]


def render(sheet, org_name, month, *, employee=None, day=-1, mode="statement", order="name", preview=False,
           employees=None):
    keys = [employee] if employee is not None else print_keys(sheet, day, order, employees)
    if not keys:
        raise ValueError("Нет сотрудников для печати")
    title = "Расчётный квиток" if employee is not None else {
        "statement": "Сводная ведомость", "slips": "Расчётные квитки", "bundle": "Комплект на утверждение",
    }[mode]
    version = f' · Ведомость №{sheet["print_id"]}' if sheet.get("print_id") else ""
    caption = f'{escape(org_name)} · {escape(short_month(month))} · Предварительный расчёт · рубли{version}'
    slip_title = "Расчётный квиток"
    if employee is not None and sheet.get("cutoff"):
        slip_title = title = "Расчёт при увольнении"
        status = "Архив расчёта" if sheet.get("payment") else "Предварительный расчёт"
        caption = (f'{escape(org_name)} · С {short_date(month + "-01")} по {short_date(sheet["cutoff"])} '
                   f'включительно · {status} · рубли')
    notes = _early_notes(sheet)
    pages = []
    if employee is None and mode != "slips":
        scope = {-1: "Все сотрудники", 0: "День выплаты не определён"}.get(day, f"Выплата {day}-го")
        if employees is not None:
            scope = (scope + " · " if day != -1 else "") + f"По фильтрам · сотрудников {len(keys)}"
        summary = _statement(sheet, keys, notes)
        pages.append(f'<section class="summary"><h2>Сводная ведомость · {scope}</h2><p>{caption}</p>{summary}</section>')
    if employee is not None or mode in ("slips", "bundle"):
        for key in keys:
            pages.append(f'<section class="slip"><h2>{slip_title}</h2><p>{caption}</p>'
                         f'{_slip(sheet, key, notes.get(key))}</section>')
    body = "".join(pages)
    button = "" if preview else '<button onclick="window.print()">Печать</button>'
    return f"""<!doctype html><html lang="ru"><meta charset="utf-8"><title>{title} · {escape(short_month(month))}</title>
<style>
@page {{size: A4; margin: 10mm}}
@page summary {{size: A4 landscape; margin: 10mm}}
@page slip {{size: A4 portrait; margin: 12mm}}
.summary {{page:summary}} .slip {{page:slip}}
section:not([hidden]) ~ section:not([hidden]) {{break-before:page; border-top:1px solid #bacac4; margin-top:3rem}}
body {{font: 14px/1.45 Arial,sans-serif; color:#152620; padding: 1rem}}
button {{padding:8px 18px;font:inherit;background:#126048;color:white;border:0;cursor:pointer}}
table {{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}}
th,td {{padding:6px;border-bottom:1px solid #bacac4;text-align:right}}
th {{background:#edf5f2}} th:first-child,td:first-child {{text-align:left}}
tr,.sign {{break-inside:avoid}} h3,h2 {{break-after:avoid}}
.summary td:last-child {{min-width:16mm}} .summary tr:last-child {{font-weight:bold}}
@media print {{
    body {{padding:0;font-size:9pt}} td,th {{padding:3px;overflow-wrap:anywhere}}
    .summary table {{font-size:8pt;line-height:1.25}}
    .summary th {{font-size:7.3pt;overflow-wrap:normal}}
    .summary th:first-child {{width:17%}}
    .summary td:not(:first-child) {{white-space:nowrap}}
    section:not([hidden]) ~ section:not([hidden]) {{margin:0;border:0}} button {{display:none}}
}}
</style><body>{button}{body}</body></html>"""
