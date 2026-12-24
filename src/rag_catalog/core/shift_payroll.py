"""Organization-scoped monthly management estimates; no transfers or payroll posting."""

import calendar
import json
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from uuid import uuid4

from .roles import can_use_payroll
from . import shift_time
from .shift_operations import HOURLY, TRIP_WORK, applicable_rates, automatic_hourly, number, trips_in_lines

PAY_METHODS = {"tariff": "По тарифам", "salary": "Оклад", "hour": "За час", "trip": "За рейс"}

GROUPS = {"credit": "Начисление", "debit": "Удержание", "voluntary": "Добровольный взнос", "memo": "Справочно"}
DEFAULT_TYPES = {
    "bonus": ("Премия", "credit"),
    "extra": ("Доплата", "credit"),
    "advance": ("Ранее выплаченный аванс", "debit"),
    "deduction": ("Удержание по документу", "debit"),
    "contribution": ("Взнос по заявлению", "voluntary"),
    "union": ("Профсоюзный взнос", "voluntary"),
    "note": ("Замечание без удержания", "memo"),
}


def migrate(conn):
    # No executescript: the caller owns the migration transaction.
    previous = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='shift_hour_prices'").fetchone()
    limited = previous and "component IN" in previous[0]
    if limited:
        conn.execute("ALTER TABLE shift_hour_prices RENAME TO shift_hour_prices_limited")
    for ddl in (
        """CREATE TABLE IF NOT EXISTS shift_pay_norms (id INTEGER PRIMARY KEY, org TEXT NOT NULL,
           month TEXT NOT NULL, days TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""",
        """CREATE INDEX IF NOT EXISTS shift_norm_period ON shift_pay_norms(org,month,id)""",
        """CREATE TABLE IF NOT EXISTS shift_salaries (id INTEGER PRIMARY KEY, org TEXT NOT NULL,
           employee TEXT NOT NULL, name TEXT NOT NULL, since TEXT NOT NULL, cents INTEGER NOT NULL,
           actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""",
        """CREATE INDEX IF NOT EXISTS shift_salary_period ON shift_salaries(org,employee,since,id)""",
        """CREATE TABLE IF NOT EXISTS shift_pay_types (id TEXT PRIMARY KEY, org TEXT NOT NULL,
           label TEXT NOT NULL, label_key TEXT NOT NULL, kind TEXT NOT NULL, actor TEXT NOT NULL, UNIQUE(org,label_key))""",
        """CREATE TABLE IF NOT EXISTS shift_pay_items (id INTEGER PRIMARY KEY, org TEXT NOT NULL, employee TEXT NOT NULL,
           name TEXT NOT NULL, type_id TEXT NOT NULL, label TEXT NOT NULL, kind TEXT NOT NULL, cents INTEGER NOT NULL,
           since TEXT NOT NULL, until_month TEXT NOT NULL, basis TEXT NOT NULL, consent INTEGER NOT NULL,
           actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""",
        """CREATE INDEX IF NOT EXISTS shift_pay_period ON shift_pay_items(org,since)""",
        """CREATE TABLE IF NOT EXISTS shift_pay_stops (item INTEGER NOT NULL REFERENCES shift_pay_items(id),
           since TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(item,since))""",
        """CREATE TABLE IF NOT EXISTS shift_hour_prices (
           id INTEGER PRIMARY KEY, shift_id INTEGER NOT NULL REFERENCES shifts(id),
           component TEXT NOT NULL, kopecks INTEGER CHECK(kopecks>0),
           actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""",
    ):
        conn.execute(ddl)
    if limited:
        conn.execute("INSERT INTO shift_hour_prices SELECT * FROM shift_hour_prices_limited")
        conn.execute("DROP TABLE shift_hour_prices_limited")
    conn.execute("CREATE INDEX IF NOT EXISTS shift_hour_latest ON shift_hour_prices(shift_id,component,id)")
    if "basis_points" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_pay_items)")}:
        conn.execute("ALTER TABLE shift_pay_items ADD COLUMN basis_points INTEGER NOT NULL DEFAULT 0")
    if "method" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_salaries)")}:
        conn.execute("""ALTER TABLE shift_salaries ADD COLUMN method TEXT NOT NULL DEFAULT 'salary'
                        CHECK(method IN ('salary','hour','trip','tariff'))""")


def period(value):
    try:
        first = date.fromisoformat(f"{value}-01")
        if first.isoformat()[:7] != value:
            raise ValueError
        return first
    except (TypeError, ValueError):
        raise ValueError("Выберите месяц") from None


def _cents(value):
    return int(100 * number(value, 2, 999999999, "Укажите положительную сумму в рублях с точностью до копейки"))


def _method(setting):
    # Older records used a zero salary to return to the general tariffs.
    return setting["method"] if setting and setting["cents"] else "tariff"


def _setting(conn, org, employee, month):
    return conn.execute("""SELECT id,method,cents FROM shift_salaries WHERE org=? AND employee=? AND since<=?
                           ORDER BY since DESC,id DESC LIMIT 1""", (org, employee, month)).fetchone()


def _hour_parts(row, method):
    for line in shift_time.lines(row):
        if not line["pay"]:
            continue
        if line["code"] == "work" and not (method == "hour" or (
            method == "tariff" and row["entry_type"] == "vehicle" and not json.loads(row["work_lines"])
        )):
            continue
        yield line["code"], line["minutes"]


def _override(conn, shift_id, component):
    return conn.execute("""SELECT id,kopecks FROM shift_hour_prices WHERE shift_id=? AND component=?
                           ORDER BY id DESC LIMIT 1""", (shift_id, component)).fetchone()


def reset_changed_prices(conn, old, updated, actor):
    changed = any(old[k] != updated[k] for k in ("employee", "work_date", "equipment", "workplace", "organization"))
    remaining = dict(_hour_parts(updated, "hour"))
    for component, _ in _hour_parts(old, "hour"):
        if changed or component not in remaining or (component == "work" and old["work_lines"] != updated["work_lines"]):
            last = _override(conn, old["id"], component)
            if last and last["kopecks"] is not None:
                conn.execute("INSERT INTO shift_hour_prices(shift_id,component,actor) VALUES(?,?,?)",
                             (old["id"], component, actor))


class MonthlyPayroll:
    def __init__(self, journal):
        self.journal = journal

    def _payroll_user(self, token):
        user = self.journal.auth.get_user_by_session(token)
        if not can_use_payroll(user):
            raise PermissionError("Нет доступа к расчёту зарплаты")
        return user

    def _organizations(self, user):
        return {r["id"]: r["name"] for r in self.journal._directory(user) if can_use_payroll(user, r["id"])}

    def organizations(self, token):
        return self._organizations(self._payroll_user(token))

    def _manager(self, token, org):
        user = self._payroll_user(token)
        if org not in self._organizations(user):
            raise PermissionError("Организация недоступна")
        return user

    def employees(self, token, org):
        self._manager(token, org)
        people = {u["username"]: u.get("display_name") or u["username"] for u in self.journal.auth.list_users()
                  if org in u["organization_roles"] and u["status"] == "active"}
        with self.journal._connection() as conn:
            people.update(conn.execute("SELECT id,name FROM shift_staff WHERE organization_id=? AND archived=0", (org,)))
        return people

    def save_time_type(self, token, org, **fields):
        actor = self._manager(token, org)["username"]
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return shift_time.save_kind(conn, org, actor, **fields)

    def save_time_rate(self, token, org, *, since, **fields):
        actor = self._manager(token, org)["username"]
        try:
            if date.fromisoformat(since).isoformat() != since:
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("Укажите дату начала действия тарифа") from None
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return shift_time.save_rate(conn, org, actor, since=since, **fields)

    def rate_options(self, token, org):
        self._manager(token, org)
        with self.journal._connection() as conn:
            return [dict(r) for r in conn.execute("""SELECT kind,name FROM shift_references WHERE organization_id=?
                AND archived=0 AND kind IN ('equipment','workplace') ORDER BY name""", (org,))]

    def _name(self, conn, org, employee, *, past=False):
        if employee.startswith("staff:"):
            row = conn.execute("SELECT name FROM shift_staff WHERE id=? AND organization_id=? AND (? OR archived=0)",
                               (employee, org, past)).fetchone()
            if row:
                return row[0]
        else:
            user = self.journal.auth.get_user(username=employee)
            if user and org in user["organization_roles"] and (past or user["status"] == "active"):
                return user.get("display_name") or employee
        raise ValueError("Сотрудник недоступен в организации")

    def set_norm(self, token, org, month, day_minutes, *, revision):
        actor = self._manager(token, org)["username"]
        first = period(month)
        if (
            not isinstance(day_minutes, list)
            or len(day_minutes) != calendar.monthrange(first.year, first.month)[1]
            or any(type(v) is not int or not 0 <= v <= 1440 for v in day_minutes)
            or not sum(day_minutes)
        ):
            raise ValueError("Задайте положительную месячную норму, до 24 часов на день")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            current = conn.execute(
                "SELECT max(id) FROM shift_pay_norms WHERE org=? AND month=?", (org, month)
            ).fetchone()[0]
            if current != revision:
                raise ValueError("Норма уже изменена. Откройте календарь заново")
            conn.execute(
                "INSERT INTO shift_pay_norms(org,month,days,actor) VALUES(?,?,?,?)",
                (org, month, json.dumps(day_minutes), actor),
            )

    def set_salary(self, token, org, month, employee, amount):
        method = "tariff" if str(amount) in ("0", "0.0", "0.00") else "salary"
        self.set_pay_method(token, org, month, employee, method, amount)

    def set_pay_method(self, token, org, month, employee, method, amount=None, *, revision=...):
        user = self._manager(token, org)
        period(month)
        if not isinstance(employee, str) or not employee:
            raise ValueError("Выберите сотрудника")
        if not isinstance(method, str) or method not in PAY_METHODS:
            raise ValueError("Выберите способ оплаты")
        cents = 0 if method == "tariff" else _cents(amount)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            name = self._name(conn, org, employee)
            current = _setting(conn, org, employee, month)
            if revision is not ... and revision != (current["id"] if current else None):
                raise ValueError("Способ оплаты уже изменён. Обновите расчёт.")
            conn.execute(
                "INSERT INTO shift_salaries(org,employee,name,since,cents,actor,method) VALUES(?,?,?,?,?,?,?)",
                (org, employee, name, month, cents, user["username"], method),
            )

    def types(self, conn, org):
        result = DEFAULT_TYPES.copy()
        result.update(
            {
                r["id"]: (r["label"], r["kind"])
                for r in conn.execute(
                    "SELECT id,label,kind FROM shift_pay_types WHERE org=? ORDER BY label", (org,)
                )
            }
        )
        return result

    def add_type(self, token, org, label, kind):
        actor = self._manager(token, org)["username"]
        label = str(label or "").strip()
        if not label or len(label) > 100 or kind not in GROUPS:
            raise ValueError("Укажите название и вид операции")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if any(label.casefold() == existing.casefold() for existing, _ in self.types(conn, org).values()):
                raise ValueError("Такой вид уже существует")
            key = uuid4().hex
            conn.execute(
                "INSERT INTO shift_pay_types VALUES(?,?,?,?,?,?)",
                (key, org, label, label.casefold(), kind, actor),
            )
            return key

    def add_item(
        self,
        token,
        org,
        month,
        employee,
        type_id,
        amount,
        basis,
        *,
        monthly=False,
        until="",
        consent=False,
        percent=None,
    ):
        user = self._manager(token, org)
        period(month)
        end = until if monthly else month
        if end and period(end) < period(month):
            raise ValueError("Конец периода раньше начала")
        bps = 0 if percent is None else int(100 * number(percent, 2, 100, "Укажите процент от 0,01 до 100"))
        cents = 0 if bps else _cents(amount)
        basis = str(basis or "").strip()
        if not basis or len(basis) > 300:
            raise ValueError("Укажите основание операции (до 300 символов)")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            name = self._name(conn, org, employee, past=True)
            options = self.types(conn, org)
            if type_id not in options:
                raise ValueError("Вид операции не найден")
            label, kind = options[type_id]
            if bps and kind not in ("debit", "voluntary"):
                raise ValueError("Процент от начисленного заработка применяется только к удержанию или взносу")
            if kind == "voluntary" and consent is not True:
                raise ValueError("Для добровольного взноса требуется заявление сотрудника")
            if (
                type_id == "union"
                and conn.execute(
                    """SELECT 1 FROM shift_pay_items i WHERE org=? AND employee=?
                AND type_id='union' AND since<=? AND (until_month='' OR until_month>=?)
                AND NOT EXISTS(SELECT 1 FROM shift_pay_stops s WHERE s.item=i.id AND s.since<=max(i.since,?))""",
                    (org, employee, end or "9999-12", month, month),
                ).fetchone()
            ):
                raise ValueError("У сотрудника уже есть профсоюзный взнос на этот период")
            return conn.execute(
                """INSERT INTO shift_pay_items(org,employee,name,type_id,label,kind,cents,since,
                until_month,basis,consent,actor,basis_points) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    org,
                    employee,
                    name,
                    type_id,
                    label,
                    kind,
                    cents,
                    month,
                    end,
                    basis,
                    int(kind == "voluntary" and consent),
                    user["username"],
                    bps,
                ),
            ).lastrowid

    def stop_item(self, token, org, month, item):
        actor = self._manager(token, org)["username"]
        period(month)
        with self.journal._connection() as conn:
            if not conn.execute(
                """SELECT 1 FROM shift_pay_items WHERE id=? AND org=? AND since<=?
                AND (until_month='' OR until_month>=?)""",
                (item, org, month, month),
            ).fetchone():
                raise ValueError("Операция не действует в выбранном месяце")
            conn.execute(
                "INSERT OR IGNORE INTO shift_pay_stops(item,since,actor) VALUES(?,?,?)", (item, month, actor)
            )

    def set_hourly_price(self, token, org, shift_id, component, price, *, revision, override_id):
        actor = self._manager(token, org)["username"]
        cents = None if price is None else _cents(price)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM shifts WHERE id=? AND organization_id=? AND deleted=0",
                               (shift_id, org)).fetchone()
            if not row or row["revision"] != revision:
                raise ValueError("Строка смены изменилась или недоступна. Обновите расчёт.")
            method = _method(_setting(conn, org, row["employee"], row["work_date"][:7]))
            if method == "salary" and component == "work":
                raise ValueError("Сотруднику установлен оклад на этот месяц")
            if component not in dict(_hour_parts(row, method)):
                raise ValueError("Для этой строки почасовая ставка недоступна. Обновите расчёт.")
            last = _override(conn, shift_id, component)
            if override_id != (last["id"] if last else None):
                raise ValueError("Ставка уже изменена. Обновите расчёт.")
            # NULL returns to dated rates without erasing the override history.
            conn.execute("INSERT INTO shift_hour_prices(shift_id,component,kopecks,actor) VALUES(?,?,?,?)",
                         (shift_id, component, cents, actor))

    def sheet(self, token, org, month):
        self._manager(token, org)
        first = period(month)
        days_count = calendar.monthrange(first.year, first.month)[1]
        people = {}
        hourly = []
        by_trip = []
        rate_cache = {}

        def person(key, name):
            return people.setdefault(
                key,
                dict(
                    name=name, minutes=0, pending=0, piece=0, salary=0, credit=0, debit=0, voluntary=0, memo=0,
                    repair_minutes=0, pending_repair=0, unpriced=0, other_time={},
                    method="tariff", rate=None, since="", pay_revision=None,
                    trips=0, pending_trips=0, missing_trips=0, unpriced_trips=0,
                ),
            )

        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            norm = conn.execute(
                "SELECT id,days FROM shift_pay_norms WHERE org=? AND month=? ORDER BY id DESC LIMIT 1",
                (org, month),
            ).fetchone()
            days = (
                json.loads(norm["days"])
                if norm
                else [480 if first.replace(day=d).weekday() < 5 else 0 for d in range(1, days_count + 1)]
            )
            for r in conn.execute(
                """SELECT * FROM shift_salaries WHERE org=? AND since<=? ORDER BY since,id""", (org, month)
            ):
                method = _method(r)
                person(r["employee"], r["name"]).update(
                    method=method, rate=r["cents"] or None, since=r["since"], pay_revision=r["id"],
                    salary=r["cents"] if method == "salary" else 0)
            for r in conn.execute(
                """SELECT id,revision,employee,employee_name,status,work_date,shift_number,waybill_number,
                          entry_type,equipment,workplace,work_minutes,repair_minutes,work_lines,trip_count,time_lines,cargo_lines FROM shifts
                WHERE deleted=0 AND organization_id=? AND work_date BETWEEN ? AND ? AND employee NOT LIKE 'unresolved:%'
                ORDER BY work_date,shift_number,id""",
                (org, str(first), str(first.replace(day=days_count))),
            ):
                p = person(r["employee"], r["employee_name"])
                approved = r["status"] == "approved"
                payable = {v["code"]: v for v in shift_time.lines(r) if v["pay"]}
                for code, line in payable.items():
                    target = p if code == "work" else p["other_time"].setdefault(
                        code, dict(label=line["label"], minutes=0, pending=0))
                    target["minutes" if approved else "pending"] += line["minutes"]
                if "repair" in payable:
                    p["repair_minutes" if approved else "pending_repair"] += r["repair_minutes"]
                lines = json.loads(r["work_lines"])
                trips = r["trip_count"] or trips_in_lines(lines)
                p["trips" if approved else "pending_trips"] += trips
                # The personal method replaces ordinary work, not additional time types.
                if p["method"] == "tariff" and approved:
                    p["piece"] += sum(line["amount"] for line in lines)
                key = (r["work_date"], r["equipment"], r["workplace"])
                if key not in rate_cache:
                    legacy = {(v["work_key"], v["unit"]): v for v in applicable_rates(conn, org, *key)
                              if automatic_hourly(v) or v["unit"] == "trip"}
                    timed = shift_time.rates(conn, org, "pay", *key)
                    for code, label in HOURLY.items():
                        old = legacy.get((label.casefold(), "hour"))
                        if old and (code not in timed or shift_time.priority(old) > shift_time.priority(timed[code])):
                            timed[code] = old
                    rate_cache[key] = legacy.get((TRIP_WORK.casefold(), "trip")), timed
                trip_rate, timed = rate_cache[key]
                parts = dict(_hour_parts(r, p["method"]))
                overrides = {part: _override(conn, r["id"], part) for part in parts}
                trip_price = None
                cargo_by_trip = bool(json.loads(r["cargo_lines"])) and p["method"] == "tariff"
                if p["method"] == "trip":
                    trip_price, since = p["rate"], p["since"]
                elif cargo_by_trip:
                    parts.pop("work", None)
                    trip_price = trip_rate["kopecks"] if trip_rate else None
                    since = trip_rate["since"] if trip_rate else ""
                elif p["method"] == "tariff" and r["trip_count"] and not lines:
                    # Preserve a manual work price even if a dated trip tariff is added later.
                    rate = trip_rate
                    override = overrides.get("work")
                    if rate and not (override and override["kopecks"]):
                        trip_price, since = rate["kopecks"], rate["since"]
                        parts.pop("work", None)
                if (trip_price or cargo_by_trip) and ("work" in payable or trips):
                    amount = trips * trip_price if trips and trip_price else None
                    if approved:
                        if trips and not trip_price:
                            p["unpriced_trips"] += trips
                        elif amount is None:
                            p["missing_trips"] += 1
                        else:
                            p["piece"] += amount
                    by_trip.append(dict(shift_id=r["id"], name=p["name"], day=r["work_date"],
                                        bill=r["waybill_number"], equipment=r["equipment"], workplace=r["workplace"],
                                        trips=trips, status=r["status"], price=trip_price, amount=amount,
                                        since=since, personal=p["method"] == "trip"))
                for component, minutes in parts.items():
                    rate = timed.get(component)
                    last = overrides[component]
                    manual = last is not None and last["kopecks"] is not None
                    personal = component == "work" and p["method"] == "hour"
                    price = p["rate"] if personal else shift_time.hour_price(rate) if rate else None
                    if manual:
                        price = last["kopecks"]
                    amount = (price * minutes + 30) // 60 if price is not None else None
                    if approved:
                        if amount is None:
                            p["unpriced"] += minutes
                        else:
                            p["piece"] += amount
                    hourly.append(dict(shift_id=r["id"], revision=r["revision"], component=component,
                                       label=payable[component]["label"],
                                       per_minute=bool(rate and rate["unit"] == "minute" and not manual and not personal),
                                       name=p["name"], day=r["work_date"], shift_number=r["shift_number"],
                                       bill=r["waybill_number"], equipment=r["equipment"], workplace=r["workplace"],
                                       minutes=minutes, status=r["status"], price=price, amount=amount,
                                       manual=manual, override_id=last["id"] if last else None,
                                       personal=personal, since=p["since"] if personal else rate["since"] if rate else ""))
            items = [
                dict(r)
                for r in conn.execute(
                    """SELECT i.*,EXISTS(SELECT 1 FROM shift_pay_stops s
                WHERE s.item=i.id AND s.since<=?) AS stopped FROM shift_pay_items i
                WHERE org=? AND since<=? AND (until_month='' OR until_month>=?) ORDER BY id""",
                    (month, org, month, month),
                )
            ]
            for r in items:
                if not r["stopped"]:
                    person(r["employee"], r["name"])[r["kind"]] += r["cents"]
            types = self.types(conn, org)
            time_types = shift_time.kinds(conn, org)
            time_rates = [dict(r) for r in conn.execute("""SELECT * FROM shift_time_rates WHERE id IN (
                SELECT max(id) FROM shift_time_rates WHERE org=? AND since<=?
                GROUP BY code,target,equipment,workplace,since) ORDER BY since DESC,id DESC""",
                (org, str(first.replace(day=days_count))))]
            rates = [dict(r) for r in conn.execute("""SELECT work,unit,equipment,workplace,since,kopecks FROM shift_rates
                WHERE organization_id=? AND since<=? ORDER BY work,since DESC,id DESC""",
                (org, str(first.replace(day=days_count))))]
        for p in people.values():
            p["base"] = None if p["unpriced"] or p["missing_trips"] or p["unpriced_trips"] else p["piece"]
            p["extra_minutes"] = 0
            p["extra_cents"] = 0
            if p["salary"]:
                p["base"] = None
                if norm and not p["unpriced"]:
                    n = sum(days)
                    # Round the total once so a full norm pays exactly the monthly salary.
                    p["base"] = int(
                        (Decimal(p["salary"]) * p["minutes"] / n).quantize(Decimal(1), rounding=ROUND_HALF_UP)
                    )
                    p["extra_minutes"] = max(0, p["minutes"] - n)
                    p["extra_cents"] = max(0, p["base"] - p["salary"])
                    p["base"] += p["piece"]
        for r in items:
            r["calculated"] = r["cents"]
            r["earnings"] = None
            if r["basis_points"]:
                p = people.get(r["employee"])
                r["calculated"] = 0 if r["stopped"] else None
                if not r["stopped"] and p["base"] is not None:
                    r["earnings"] = p["base"] + p["credit"]
                    r["calculated"] = (r["earnings"] * r["basis_points"] + 5000) // 10000
                    p[r["kind"]] += r["calculated"]
        for p in people.values():
            p["estimate"] = None if p["base"] is None else p["base"] + p["credit"] - p["debit"] - p["voluntary"]
        return dict(people=people, items=items, days=days, norm_id=norm["id"] if norm else None,
                    types=types, rates=rates, hourly=hourly, by_trip=by_trip,
                    time_types=time_types, time_rates=time_rates)
