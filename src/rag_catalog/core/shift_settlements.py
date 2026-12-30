"""Dated employee settlements. The normal cash / bank ledgers own the money."""

import json
from datetime import date
from uuid import uuid4


def migrate(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_pay_settlements (
        id INTEGER PRIMARY KEY, org TEXT NOT NULL, month TEXT NOT NULL, employee TEXT NOT NULL,
        cutoff TEXT NOT NULL, before_cents INTEGER NOT NULL CHECK(before_cents>0),
        cash_id INTEGER UNIQUE REFERENCES shift_pay_cash(id),
        item_id INTEGER UNIQUE REFERENCES shift_pay_items(id),
        basis TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        receipt_key TEXT NOT NULL, snapshot TEXT NOT NULL, UNIQUE(org, receipt_key),
        CHECK((cash_id IS NULL) <> (item_id IS NULL)))""")
    conn.execute("""CREATE INDEX IF NOT EXISTS shift_settlement_period
                    ON shift_pay_settlements(org,month,employee,id)""")


def validate_scope(month, employee, cutoff):
    if not isinstance(employee, str) or not employee or employee.startswith("unresolved:"):
        raise ValueError("Выберите сотрудника")
    try:
        day = date.fromisoformat(cutoff)
        if day.isoformat() != cutoff or cutoff[:7] != month:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError("Дата увольнения должна быть в расчётном месяце") from None


def history(conn, org, month, employee=None):
    # Read the live cancellation flags, never the (immutable) original balance.
    rows = conn.execute("""SELECT s.id,s.employee,s.cutoff,s.before_cents,s.actor,s.stamp,s.basis,s.cash_id,s.item_id,
                CASE WHEN s.cash_id IS NULL THEN 'card' ELSE 'cash' END AS channel,
                COALESCE(c.paid_on,i.issued_on) AS paid_on, COALESCE(c.cents,i.cents) AS cents,
                c.void_stamp IS NOT NULL OR EXISTS(
                    SELECT 1 FROM shift_pay_stops WHERE item=i.id AND since<=s.month) AS voided
            FROM shift_pay_settlements s
            LEFT JOIN shift_pay_cash c ON c.id=s.cash_id
            LEFT JOIN shift_pay_items i ON i.id=s.item_id
            WHERE s.org=? AND s.month=? AND (? IS NULL OR s.employee=?)
            ORDER BY s.cutoff DESC,s.id DESC""", (org, month, employee, employee))
    return [dict(row, voided=bool(row["voided"])) for row in rows]


def saved(conn, org, month, settlement_id):
    row = conn.execute("""SELECT snapshot,employee FROM shift_pay_settlements
                          WHERE org=? AND month=? AND id=?""", (org, month, settlement_id)).fetchone()
    if not row:
        raise ValueError("Досрочный расчёт не найден в выбранном месяце")
    payment = next(r for r in history(conn, org, month, row["employee"]) if r["id"] == settlement_id)
    return dict(json.loads(row["snapshot"]), payment=payment)


def existing(conn, org, month, employee, cutoff, actor, receipt_key, channel, paid_on, cents, basis):
    prev = conn.execute("SELECT id FROM shift_pay_settlements WHERE org=? AND receipt_key=?",
                        (org, receipt_key)).fetchone()
    if prev is None:
        return None
    prior = next((r for r in history(conn, org, month, employee) if r["id"] == prev["id"]), None)
    if (not prior or prior["voided"] or
            (prior["cutoff"], prior["actor"], prior["channel"], prior["paid_on"], prior["cents"], prior["basis"])
            != (cutoff, actor, channel, paid_on, cents, basis)):
        raise ValueError("Эта запись уже обработана. Обновите расчёт")
    return prev["id"]


def book(conn, org, month, employee, sheet, actor, receipt_key, channel, paid_on, cents, basis):
    """Book a single confirmed payment, linked atomically to the pre-payment calculation."""
    p = sheet["people"][employee]
    if p["due"] is None:
        raise ValueError("Расчёт не завершён. Проверьте норму месяца, тарифы и рейсы")
    if cents > p["due"]:
        raise ValueError("Сумма превышает остаток к выдаче на дату расчёта")
    cutoff = sheet["cutoff"]
    label = "Расчёт при увольнении на " + date.fromisoformat(cutoff).strftime("%d.%m.%Y")
    note = label + (" · " + basis if basis else "")
    cash_id = item_id = None
    if channel == "cash":
        if any(not r["void_stamp"] and r["kind"] != "refund" and
               (r["paid_on"], r["cents"]) == (paid_on, cents) for r in sheet["cash"]):
            raise ValueError("Такая выдача уже записана на эту дату. Проверьте «Выдачи и возвраты»")
        kind = "supplement" if p["paid"] or p["early_paid"] else "payment"
        cash_id = conn.execute("""INSERT INTO shift_pay_cash
            (org,month,employee,name,paid_on,pay_day,kind,cents,before_cents,basis,actor,receipt_key)
            VALUES(?,?,?,?,?,NULL,?,?,?,?,?,?)""",
            (org, month, employee, p["name"], paid_on, kind, cents, p["balance"], note, actor, uuid4().hex)
        ).lastrowid
    else:
        for r in sheet["items"]:
            if r["stopped"] or r["type_id"] != "card_salary":
                continue
            if r["import_row"] is not None:
                raise ValueError("Зарплата на карту за месяц уже учтена из 1С. Сверьте её перед записью")
            if r["cents"] == cents and (not r["issued_on"] or r["issued_on"] == paid_on):
                raise ValueError("Такая выплата на карту уже записана. Проверьте «Начисления и удержания»")
        item_id = conn.execute("""INSERT INTO shift_pay_items
            (org,employee,name,type_id,label,kind,cents,since,until_month,basis,consent,actor,issued_on)
            VALUES(?,?,?,'card_salary','Расчёт при увольнении на карту','debit',?,?,?,?,0,?,?)""",
            (org, employee, p["name"], cents, month, month, note, actor, paid_on)).lastrowid
    return conn.execute("""INSERT INTO shift_pay_settlements
        (org,month,employee,cutoff,before_cents,cash_id,item_id,basis,actor,receipt_key,snapshot)
        VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
        (org, month, employee, cutoff, p["balance"], cash_id, item_id, basis, actor, receipt_key,
         json.dumps(sheet, ensure_ascii=False, separators=(",", ":")))).lastrowid
