"""Organization-scoped monthly management estimates; no transfers or payroll posting."""

import calendar
import hashlib
import json
from contextlib import nullcontext
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from uuid import uuid4

from . import driver_groups, shift_pay_import, shift_settlements, shift_time
from .roles import can_use_payroll
from .shift_operations import (
    HOURLY,
    TRIP_WORK,
    VEHICLE_CATEGORIES,
    applicable_rates,
    automatic_hourly,
    number,
    trip_payment,
    trips_in_lines,
)

PAY_METHODS = {"tariff": "По тарифам", "salary": "Оклад", "hour": "За час", "trip": "За рейс", "shift": "За смену"}
PAY_DAYS = {15: "15-го", 25: "25-го"}
ADVANCE_TYPES = {"advance": "Наличными", "card_advance": "На карту"}
CASH_KINDS = {"payment": "Выдача", "supplement": "Доплата", "refund": "Возврат от сотрудника"}

GROUPS = {"credit": "Начисление", "debit": "Удержание", "voluntary": "Добровольный взнос", "memo": "Справочно"}
DEFAULT_TYPES = {
    "bonus": ("Премия", "credit"),
    "extra": ("Доплата", "credit"),
    "advance": ("Ранее выплаченный аванс", "debit"),
    "card_advance": ("Аванс на карту", "debit"),
    "card_salary": ("Зарплата на карту", "debit"),
    "alimony": ("Алименты / исполнительный лист", "debit"),
    "sick_pay": ("Больничный", "credit"),
    "vacation_pay": ("Отпускные", "credit"),
    "holiday_pay": ("Доплата за праздничный день", "credit"),
    "compensation": ("Компенсация расходов", "credit"),
    "termination": ("Расчёт при увольнении", "credit"),
    "prior_credit": ("Долг организации за прошлый месяц", "credit"),
    "prior_debt": ("Долг сотрудника за прошлый месяц", "debit"),
    "loan": ("Погашение займа", "debit"),
    "paid_other": ("Межрасчётная выплата", "debit"),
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
        """CREATE TABLE IF NOT EXISTS shift_pay_names (id INTEGER PRIMARY KEY, org TEXT NOT NULL,
           employee TEXT NOT NULL, name TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""",
        """CREATE INDEX IF NOT EXISTS shift_pay_name_history ON shift_pay_names(org,employee,id)""",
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
        """CREATE TABLE IF NOT EXISTS shift_pay_days (
           org TEXT NOT NULL, employee TEXT NOT NULL, day INTEGER NOT NULL CHECK(day IN (15,25)),
           actor TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(org,employee))""",
        """CREATE TABLE IF NOT EXISTS shift_pay_prints (
           id INTEGER PRIMARY KEY, org TEXT NOT NULL, month TEXT NOT NULL, pay_day INTEGER NOT NULL,
           snapshot TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)""",
        """CREATE INDEX IF NOT EXISTS shift_pay_print_period ON shift_pay_prints(org,month,pay_day,id)""",
        """CREATE TABLE IF NOT EXISTS shift_pay_cash (
           id INTEGER PRIMARY KEY, org TEXT NOT NULL, month TEXT NOT NULL, employee TEXT NOT NULL,
           name TEXT NOT NULL, paid_on TEXT NOT NULL, pay_day INTEGER,
           kind TEXT NOT NULL CHECK(kind IN ('payment','supplement','refund')),
           cents INTEGER NOT NULL CHECK(cents>0), before_cents INTEGER NOT NULL,
           basis TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
           receipt_key TEXT NOT NULL, void_reason TEXT, void_actor TEXT, void_stamp TEXT,
           UNIQUE(org,receipt_key))""",
        """CREATE INDEX IF NOT EXISTS shift_cash_period ON shift_pay_cash(org,month,employee,id)""",
        """CREATE TABLE IF NOT EXISTS shift_pay_stops (item INTEGER NOT NULL REFERENCES shift_pay_items(id),
           since TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(item,since))""",
        """CREATE TABLE IF NOT EXISTS shift_advance_edits (
           item INTEGER PRIMARY KEY REFERENCES shift_pay_items(id),
           previous_id INTEGER NOT NULL UNIQUE REFERENCES shift_pay_items(id),
           pay_date TEXT NOT NULL, reason TEXT NOT NULL, CHECK(previous_id < item))""",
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
    fields = {r["name"] for r in conn.execute("PRAGMA table_info(shift_pay_items)")}
    for column, definition in (("basis_points", "INTEGER NOT NULL DEFAULT 0"), ("issued_on", "TEXT"),
                               ("pay_day", "INTEGER"), ("receipt_key", "TEXT"), ("import_row", "INTEGER")):
        if column not in fields:
            conn.execute(f"ALTER TABLE shift_pay_items ADD COLUMN {column} {definition}")
    conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS shift_receipt_key ON shift_pay_items(org,receipt_key)")
    conn.execute("CREATE INDEX IF NOT EXISTS shift_advance_date ON shift_pay_items(org,issued_on)")
    shift_settlements.migrate(conn)
    if "method" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_salaries)")}:
        conn.execute("""ALTER TABLE shift_salaries ADD COLUMN method TEXT NOT NULL DEFAULT 'salary'
                        CHECK(method IN ('salary','hour','trip','tariff'))""")
    # Keep the original CHECK and the entire history. A fixed personal shift price
    # is a tariff with a dedicated unit, distinct from "use the general tariffs".
    if "per_shift" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_salaries)")}:
        conn.execute("""ALTER TABLE shift_salaries ADD COLUMN per_shift INTEGER NOT NULL DEFAULT 0
                        CHECK(per_shift=0 OR (per_shift=1 AND method='tariff' AND cents>0))""")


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


def suggested_day(categories):
    driving = bool(VEHICLE_CATEGORIES.keys() & set(categories))
    office = bool({"office", "engineer", "builder", "mechanic", "cleaner", "manager"} & set(categories))
    return None if driving == office else 25 if driving else 15


def _advance_date(value, message):
    try:
        parsed = date.fromisoformat(value)
        if parsed.isoformat() != value or not 1 < parsed.year < 9999:
            raise ValueError
        return parsed
    except (ValueError, TypeError):
        raise ValueError(message) from None


def advance_period(issued_on, day):
    """The first payday strictly after issue pays the preceding calendar month."""
    if type(day) is not int or day not in PAY_DAYS:
        raise ValueError("Укажите день зарплаты: 15-е или 25-е")
    issued = _advance_date(issued_on, "Укажите дату выдачи аванса")
    earned = issued if issued.day >= day else issued.replace(day=1) - timedelta(days=1)
    return earned.isoformat()[:7]


def payday(month, day):
    first = period(month)
    return (first.replace(day=28) + timedelta(days=4)).replace(day=day).isoformat()


def payment_days(conn, org, *, on=None, roster=None):
    on = on or date.today().isoformat()
    roster = roster or driver_groups.Roster(conn, [org], on)
    categories = {}
    for key, category in conn.execute("SELECT employee,category FROM shift_staff_categories WHERE organization_id=?", (org,)):
        categories.setdefault(key, set()).add(category)
    days = {key: suggested_day(cats) for key, cats in categories.items()}
    for scope, employee in roster.history:
        if scope == org:
            group, _ = roster.at(org, employee, on)
            if day := roster.terms(group, on)["pay_day"]:
                days[employee] = day
    days.update(conn.execute("SELECT employee,day FROM shift_pay_days WHERE org=?", (org,)))
    return days


def save_day(conn, user, org, employee, day, previous):
    if not can_use_payroll(user, org):
        raise PermissionError("Изменить день выплаты можно только с доступом к зарплате")
    if type(day) is not int or day not in (0, *PAY_DAYS):
        raise ValueError("Выберите день выплаты")
    row = conn.execute("SELECT day FROM shift_pay_days WHERE org=? AND employee=?", (org, employee)).fetchone()
    if (row[0] if row else 0) != previous:
        raise ValueError("День выплаты уже изменён. Откройте карточку заново.")
    if day:
        conn.execute("""INSERT INTO shift_pay_days(org,employee,day,actor) VALUES (?,?,?,?)
            ON CONFLICT(org,employee) DO UPDATE SET day=excluded.day,actor=excluded.actor,stamp=CURRENT_TIMESTAMP""",
            (org, employee, day, user["username"]))
    else:
        conn.execute("DELETE FROM shift_pay_days WHERE org=? AND employee=?", (org, employee))


def _method(setting):
    if setting and setting["per_shift"]:
        return "shift"
    # Older records used a zero salary to return to the general tariffs.
    return setting["method"] if setting and setting["cents"] else "tariff"


def _setting(conn, org, employee, month):
    return conn.execute("""SELECT id,method,cents,per_shift FROM shift_salaries WHERE org=? AND employee=? AND since<=?
                           ORDER BY since DESC,id DESC LIMIT 1""", (org, employee, month)).fetchone()


def _rates_for_work(conn, org, day, equipment, workplace, group):
    legacy = {(v["work_key"], v["unit"]): v for v in applicable_rates(conn, org, day, equipment, workplace)
              if automatic_hourly(v) or v["unit"] == "trip"}
    timed = shift_time.rates(conn, org, "pay", day, equipment, workplace, group)
    for code, label in HOURLY.items():
        old = legacy.get((label.casefold(), "hour"))
        if old and (code not in timed or (not timed[code]["driver_group"] and
                                         shift_time.priority(old) > shift_time.priority(timed[code]))):
            timed[code] = old
    return legacy.get((TRIP_WORK.casefold(), "trip")), timed


def pays_per_shift(conn, org, employee, day, equipment="", workplace=""):
    method = _method(_setting(conn, org, employee, day[:7]))
    if method != "tariff":
        return method == "shift"
    roster = driver_groups.Roster(conn, [org], day)
    group, _ = roster.at(org, employee, day)
    if roster.terms(group, day)["per_shift"]:
        return True
    _, rates = _rates_for_work(conn, org, day, equipment, workplace, group)
    return rates.get("work", {}).get("unit") == "shift"


def _shift_price(person, terms, work):
    if person["method"] == "shift":
        return "personal", person["rate"], person["since"]
    if person["method"] == "tariff":
        if terms["per_shift"]:
            return "group", terms["shift_cents"], terms["since"]
        if work and work["unit"] == "shift":
            return "rate", work["kopecks"], work["since"]
    return None


def _collect_exit(exits, ordinary, row, person, price):
    # Multiple documents are evidence for the same attendance. Only approved
    # documents can supersede an earlier draft or cause a price conflict.
    key = row["employee"], row["work_date"], row["shift_number"]
    previous = exits.get(key)
    approved = row["status"] == "approved"
    if not price and not row["exit_only"]:
        if approved:
            ordinary.add(key)
            if previous and previous["status"] == "approved":
                previous.update(source="conflict", price=None, amount=None, conflict=True)
        return
    source, cents, since = price or ("conflict", None, "")
    if previous and not approved:
        return
    if previous and previous["status"] == "approved":
        if previous["price"] != cents:
            previous.update(source="conflict", price=None, amount=None, conflict=True)
        return
    if approved and key in ordinary:
        source, cents = "conflict", None
    exits[key] = dict(shift_id=row["id"], employee=row["employee"], name=person["name"], day=row["work_date"],
                      shift_number=row["shift_number"], status=row["status"], source=source,
                      price=cents, amount=cents, since=since, conflict=source == "conflict")


def _employment_periods(conn, org, *, first="", last=""):
    periods = {}
    for row in conn.execute("""
        SELECT p.employee,p.id,p.employer_id,p.hired_on,p.dismissed_on,p.revision,r.name AS employer,r.archived
        FROM shift_employment_periods p JOIN shift_references r ON r.id=p.employer_id
        WHERE r.kind='organization' AND r.organization_id=?
            AND (?='' OR p.hired_on<=?) AND (p.dismissed_on='' OR p.dismissed_on>=?)
        ORDER BY p.hired_on DESC,p.id DESC""", (org, last, last, first)):
        periods.setdefault(row["employee"], []).append(dict(row))
    return periods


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


def _print_snapshot(people, items, hourly, trips, piecework):
    """Track changes to each employee's slip even when two corrections cancel out."""
    parts = {k: [] for k in people}
    for row in items:
        if not row["stopped"] and row["kind"] != "memo":
            parts[row["employee"]].append([row["id"], row["calculated"]])
    for row in hourly + trips + piecework:
        if row.get("status", "approved") == "approved":
            parts[row["employee"]].append({k: v for k, v in row.items()
                                           if k not in ("rate_driver_group", "rate_driver_group_name")})
    result = {}
    for key, p in people.items():
        payload = json.dumps([p, parts[key]], sort_keys=True, ensure_ascii=False).encode()
        result[key] = dict(name=p["name"], day=p["pay_day"] or 0, due=p["due"], debt=p["debt"],
                           digest=hashlib.sha256(payload).hexdigest())
    return result


def print_group(sheet, day, employee=None):
    if employee is not None:
        return {employee: sheet["snapshot"].get(employee)}
    return {k: v for k, v in sheet["snapshot"].items() if day == -1 or v["day"] == day}


def statement_changes(sheet, day):
    previous = sheet["prints"].get(day)
    if not previous:
        return []
    old = previous["snapshot"]
    new = print_group(sheet, day)
    changes = []
    for key in old.keys() | new.keys():
        if old.get(key) != new.get(key):
            change = "Добавлен" if key not in old else "Исключён" if key not in new else "Изменён"
            changes.append(((new.get(key) or old[key])["name"], change))
    return sorted(changes)


class DuplicateAdvance(ValueError):
    """A second identical payment requires separate confirmation."""


class DuplicateCash(ValueError):
    """Another cash movement has the same employee, date, direction and amount."""


_ADVANCE_SELECT = """
    SELECT i.id,i.employee,i.name,i.issued_on,i.pay_day,i.cents,i.type_id,i.label,i.since,i.actor,i.stamp,i.basis,
           e.previous_id,e.pay_date,COALESCE(e.reason,'') AS reason,
           s.item IS NOT NULL AS stopped,s.actor AS stopped_by,s.stamp AS stopped_at
    FROM shift_pay_items i
    LEFT JOIN shift_advance_edits e ON e.item=i.id
    LEFT JOIN shift_pay_stops s ON s.item=i.id AND s.since=i.since
    WHERE i.org=? AND i.issued_on IS NOT NULL AND i.type_id IN ('advance','card_advance')
      AND i.import_row IS NULL AND i.until_month=i.since AND i.pay_day IN (15,25)"""


def _advance(row):
    return dict(row, pay_date=row["pay_date"] or payday(row["since"], row["pay_day"]))


def _insert_advance(conn, org, employee, name, actor, *, issued_on, month, day, cents, channel, basis,
                    allow_duplicate, receipt_key=None, replacing=None):
    if issued_on > date.today().isoformat():
        raise ValueError("Дата выдачи аванса ещё не наступила")
    if not isinstance(channel, str) or channel not in ADVANCE_TYPES:
        raise ValueError("Выберите способ выдачи")
    if len(basis) > 300:
        raise ValueError("Укажите основание до 300 символов")
    imported = conn.execute("""
            SELECT cents FROM shift_pay_items i WHERE org=? AND employee=? AND since=? AND type_id='card_advance'
            AND import_row IS NOT NULL AND NOT EXISTS(SELECT 1 FROM shift_pay_stops WHERE item=i.id AND since<=i.since)
            """, (org, employee, month)).fetchone()
    if imported and channel == "card_advance":
        raise ValueError("Аванс на карту уже учтён за месяц из 1С. Сверьте его перед изменением.")
    if imported and imported["cents"] == cents and allow_duplicate is not True:
        raise DuplicateAdvance("В этом месяце из 1С уже учтён аванс на карту на ту же сумму. Проверьте выдачу наличными.")
    if allow_duplicate is not True and conn.execute("""
            SELECT 1 FROM shift_pay_items i WHERE org=? AND employee=? AND issued_on=? AND cents=?
            AND type_id=? AND i.id IS NOT ?
            AND NOT EXISTS(SELECT 1 FROM shift_pay_stops WHERE item=i.id AND since<=i.since)
            """, (org, employee, issued_on, cents, channel, replacing)).fetchone():
        raise DuplicateAdvance("Аванс на ту же дату и сумму уже записан. Проверьте повторную выдачу.")
    return conn.execute("""INSERT INTO shift_pay_items (org,employee,name,type_id,label,kind,cents,since,until_month,
                 basis,consent,actor,issued_on,pay_day,receipt_key) VALUES (?,?,?,?,?,'debit',?,?,?,?,0,?,?,?,?)""",
                 (org, employee, name, channel, "Аванс наличными" if channel == "advance" else "Аванс на карту",
                  cents, month, month, basis, actor, issued_on, day, receipt_key)).lastrowid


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

    @staticmethod
    def _names(conn, org):
        return {r["employee"]: dict(r) for r in conn.execute("""
            SELECT employee,id,name FROM shift_pay_names WHERE id IN
            (SELECT max(id) FROM shift_pay_names WHERE org=? GROUP BY employee)""", (org,))}

    @staticmethod
    def _can_name(user):
        return bool(user.get("is_payroll_owner") or
                    (user.get("is_payroll_admin") and user.get("is_platform_admin")))

    def name_options(self, token, org):
        if not self._can_name(self._manager(token, org)):
            raise PermissionError("ФИО меняет владелец или администратор зарплаты")
        people = self._directory(org)
        with self.journal._connection() as conn:
            names = self._names(conn, org)
        return {key: dict(original=value, name=names.get(key, {}).get("name", ""),
                          revision=names.get(key, {}).get("id")) for key, value in people.items()}

    def save_name(self, token, org, employee, name, *, revision):
        actor = self._manager(token, org)
        if not self._can_name(actor):
            raise PermissionError("ФИО меняет владелец или администратор зарплаты")
        name = " ".join(str(name or "").split())
        if len(name) > 200 or (name and (not name.isprintable() or len(name.split()) < 2)):
            raise ValueError("Укажите фамилию и имя, до 200 символов")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._name(conn, org, employee)
            current = self._names(conn, org).get(employee, {})
            if revision != current.get("id"):
                raise ValueError("ФИО уже изменено. Откройте форму заново")
            if name != current.get("name", ""):
                conn.execute("INSERT INTO shift_pay_names(org,employee,name,actor) VALUES(?,?,?,?)",
                             (org, employee, name, actor["username"]))

    def employees(self, token, org):
        self._manager(token, org)
        people = self._directory(org)
        with self.journal._connection() as conn:
            names = self._names(conn, org)
        return {key: names.get(key, {}).get("name") or value for key, value in people.items()}

    def _directory(self, org, *, hire_dates=None, transaction=None):
        people = {}
        users = (self.journal.auth.list_users(hire_date_orgs=[org]) if hire_dates is not None
                 else self.journal.auth.list_users())
        for user in users:
            if org in user["organization_roles"] and user["status"] == "active":
                key = user["username"]
                people[key] = user.get("display_name") or key
                if hire_dates is not None and (hired := user.get("hire_dates", {}).get(org)):
                    hire_dates[key] = hired
        with (nullcontext(transaction) if transaction is not None else self.journal._connection()) as conn:
            for row in conn.execute("""SELECT id,name,hire_date FROM shift_staff
                                       WHERE organization_id=? AND archived=0""", (org,)):
                people[row["id"]] = row["name"]
                if hire_dates is not None and row["hire_date"]:
                    hire_dates[row["id"]] = row["hire_date"]
        return people

    def employment_options(self, token, org):
        self._manager(token, org)
        hire_dates = {}
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            people = self._directory(org, hire_dates=hire_dates, transaction=conn)
            names = self._names(conn, org)
            employers = dict(conn.execute("""SELECT id,name FROM shift_references
                WHERE organization_id=? AND kind='organization' AND archived=0 ORDER BY name""", (org,)))
            periods = _employment_periods(conn, org)
        return dict(people={key: names.get(key, {}).get("name") or name for key, name in people.items()},
                    employers=employers, periods=periods, hire_dates=hire_dates)

    def create_employer(self, token, org, name):
        """Create only a new employer reference in an authorized payroll journal."""
        actor = self._manager(token, org)
        name = " ".join(name.split()) if isinstance(name, str) else ""
        if not name or not name.isprintable() or len(name) > 200:
            raise ValueError("Укажите название организации до 200 символов")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for existing in conn.execute("""SELECT name,archived FROM shift_references
                    WHERE organization_id=? AND kind='organization'""", (org,)):
                if " ".join(existing["name"].split()).casefold() == name.casefold():
                    if existing["archived"]:
                        raise ValueError("Организация уже есть в архиве. Восстановите её в справочнике диспетчерской.")
                    raise ValueError("Организация уже есть в справочнике. Выберите её из списка.")
            self.journal._write_reference(actor, "organization", name, record_id=None, revision=None,
                organization_id=org, registration_number="", fleet_number="", equipment_category="",
                licence_kind="", licence_mark="", transaction=conn)
            return dict(conn.execute("""SELECT id,name FROM shift_references
                WHERE organization_id=? AND kind='organization' AND name_key=?""", (org, name.casefold())).fetchone())

    def _save_employment(self, conn, actor, org, employee, data):
        if not isinstance(data, dict) or not isinstance(employee, str) or not employee:
            raise ValueError("Укажите сотрудника и период работы")
        return self.journal._write_employment(
            conn, actor, organization_id=org, employee=employee, payroll=True,
            employer_id=data.get("employer_id"), hired_on=data.get("hired_on"),
            dismissed_on=data.get("dismissed_on") or "", period_id=data.get("period_id"),
            revision=data.get("revision"))

    def save_employment(self, token, org, employee, employment):
        actor = self._manager(token, org)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return self._save_employment(conn, actor, org, employee, employment)

    def card_days(self, token, employee):
        user = self.journal.auth.get_user_by_session(token)
        if not can_use_payroll(user):
            return {}
        scopes = dict.fromkeys(self._organizations(user), 0)
        with self.journal._connection() as conn:
            for org, day in conn.execute("SELECT org,day FROM shift_pay_days WHERE employee=?", (employee,)):
                if org in scopes:
                    scopes[org] = day
        return scopes

    def advance_options(self, token, org, *, issued_on=None):
        people = self.employees(token, org)
        if issued_on is not None:
            advance_period(issued_on, 15)  # Validate the calendar date before looking up dated terms.
        with self.journal._connection() as conn:
            days = payment_days(conn, org, on=issued_on)
        return {key: (name, days.get(key)) for key, name in sorted(people.items(), key=lambda p: p[1].casefold())}

    def record_advance(self, token, org, employee, issued_on, amount, *, day, channel, receipt_key,
                       basis="", allow_duplicate=False):
        actor = self._manager(token, org)["username"]
        month = advance_period(issued_on, day)
        if not employee:
            raise ValueError("Выберите сотрудника")
        if not isinstance(receipt_key, str) or not 1 <= len(receipt_key) <= 64:
            raise ValueError("Откройте форму аванса заново")
        cents = _cents(amount)
        basis = str(basis or "").strip()
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            previous = conn.execute("""SELECT employee,issued_on,cents,pay_day,type_id,basis FROM shift_pay_items
                                       WHERE org=? AND receipt_key=?""", (org, receipt_key)).fetchone()
            if previous:
                if tuple(previous) != (employee, issued_on, cents, day, channel, basis):
                    raise ValueError("Выдача уже записана. Обновите журнал.")
                return month
            name = self._name(conn, org, employee)
            expected = payment_days(conn, org, on=issued_on).get(employee)
            if expected and day != expected:
                raise ValueError("День выплаты не совпадает с карточкой. Откройте форму заново.")
            _insert_advance(conn, org, employee, name, actor, issued_on=issued_on, month=month, day=day,
                            cents=cents, channel=channel, basis=basis, allow_duplicate=allow_duplicate,
                            receipt_key=receipt_key)
        return month

    def edit_advance(self, token, org, item_id, *, issued_on, month, pay_date, amount, channel,
                     basis="", reason="", allow_duplicate=False):
        """Replace one dated receipt atomically. Its id also acts as the form's version."""
        actor = self._manager(token, org)["username"]
        if type(item_id) is not int:
            raise ValueError("Выберите аванс")
        if not 1 < period(month).year < 9999:
            raise ValueError("Выберите расчётный месяц")
        issued = _advance_date(issued_on, "Укажите дату выдачи аванса")
        if _advance_date(pay_date, "Укажите дату выплаты зарплаты") < issued:
            raise ValueError("Дата выплаты зарплаты не может быть раньше выдачи аванса")
        cents = _cents(amount)
        basis, reason = str(basis or "").strip(), str(reason or "").strip()
        if len(reason) > 300:
            raise ValueError("Укажите причину исправления до 300 символов")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(_ADVANCE_SELECT + " AND i.id=?", (org, item_id)).fetchone()
            if not row:
                raise ValueError("Выберите аванс, записанный вручную")
            if row["stopped"]:
                raise ValueError("Аванс уже изменён или отменён. Обновите журнал.")
            old = _advance(row)
            if (issued_on, month, pay_date, cents, channel, basis) == (
                    old["issued_on"], old["since"], old["pay_date"], old["cents"], old["type_id"], old["basis"]):
                raise ValueError("В авансе нет изменений")
            new_id = _insert_advance(conn, org, old["employee"], old["name"], actor, issued_on=issued_on,
                                     month=month, day=old["pay_day"], cents=cents, channel=channel, basis=basis,
                                     allow_duplicate=allow_duplicate, replacing=item_id)
            conn.execute("INSERT INTO shift_pay_stops(item,since,actor) VALUES(?,?,?)",
                         (item_id, old["since"], actor))
            conn.execute("INSERT INTO shift_advance_edits(item,previous_id,pay_date,reason) VALUES(?,?,?,?)",
                         (new_id, item_id, pay_date, reason))
            return new_id

    def advance_history(self, token, org, item_id):
        self._manager(token, org)
        if type(item_id) is not int:
            raise ValueError("Выберите аванс")
        # A stale selection still opens the entire chain, including corrections made by another operator.
        with self.journal._connection() as conn:
            history = [_advance(row) for row in conn.execute("""
                WITH RECURSIVE versions(id) AS (
                    SELECT id FROM shift_pay_items WHERE id=? AND org=?
                    UNION SELECT e.previous_id FROM shift_advance_edits e JOIN versions v ON e.item=v.id
                    UNION SELECT e.item FROM shift_advance_edits e JOIN versions v ON e.previous_id=v.id
                )
                """ + _ADVANCE_SELECT + " AND i.id IN (SELECT id FROM versions) ORDER BY i.id", (item_id, org, org))]
        if not history:
            raise ValueError("Выберите аванс, записанный вручную")
        return history

    def import_payments(self, token, org, month, content, *, include_writs=False, expected=None, selected=None):
        user = self._manager(token, org)
        period(month)
        report = shift_pay_import.parse(content)
        if report["month"] != month:
            raise ValueError(f'В файле зарплата за {report["month"]}. Выберите этот расчётный месяц.')
        employees = self.employees(token, org)
        with self.journal._connection() as conn:
            conn.execute("BEGIN" if expected is None else "BEGIN IMMEDIATE")
            result = shift_pay_import.reconcile(conn, org, report, employees, include_writs is True)
            if expected is None:
                return result
            if result != expected:
                raise ValueError("Данные изменились. Проверьте выгрузку повторно.")
            chosen = set(selected or ())
            rows = [r for r in result["rows"] if not r["reason"] and (r["row"], r["kind"]) in chosen]
            if not rows or len(chosen) != len(rows):
                raise ValueError("Выберите проверенные выплаты")
            conn.executemany("""INSERT INTO shift_pay_items
                    (org,employee,name,type_id,label,kind,cents,since,until_month,basis,consent,actor,import_row)
                    VALUES(?,?,?,?,?,'debit',?,?,?,?,0,?,?)""", [
                (org, r["employee"], employees[r["employee"]], r["kind"], DEFAULT_TYPES[r["kind"]][0],
                 r["cents"], month, month, r["basis"], user["username"], r["row"]) for r in rows])
            return len(rows)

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

    def set_pay_method(self, token, org, month, employee, method, amount=None, *, revision=..., employment=None):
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
            if employment is not None:
                if method != "salary":
                    raise ValueError("Укажите оклад для сохранения трудоустройства вместе с оплатой")
                self._save_employment(conn, user, org, employee, employment)
                if _method(current) == method and current["cents"] == cents:
                    return
            conn.execute(
                "INSERT INTO shift_salaries(org,employee,name,since,cents,actor,method,per_shift) VALUES(?,?,?,?,?,?,?,?)",
                (org, employee, name, month, cents, user["username"], "tariff" if method == "shift" else method,
                 int(method == "shift")),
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
        if type_id in (*ADVANCE_TYPES, "card_salary", "alimony") and (monthly or percent is not None):
            raise ValueError("Укажите фактическую сумму за один месяц без повторения")
        if type_id == "card_advance":
            raise ValueError("Запишите аванс по дате выдачи")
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
            if type_id in ("card_salary", "alimony") and conn.execute("""
                    SELECT 1 FROM shift_pay_items i WHERE org=? AND employee=? AND since=? AND type_id=?
                    AND import_row IS NOT NULL AND NOT EXISTS(SELECT 1 FROM shift_pay_stops WHERE item=i.id AND since<=i.since)
                    """, (org, employee, month, type_id)).fetchone():
                raise ValueError("Сумма уже учтена из 1С. Сверьте запись в начислениях и удержаниях.")
            if type_id == "card_salary" and any(
                not r["voided"] and r["channel"] == "card" and r["cents"] == cents
                for r in shift_settlements.history(conn, org, month, employee)
            ):
                raise ValueError("Эта сумма уже учтена на карту при досрочном расчёте")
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
            conn.execute("BEGIN IMMEDIATE")
            if not conn.execute(
                """SELECT 1 FROM shift_pay_items i WHERE id=? AND org=? AND since<=?
                AND (until_month='' OR until_month>=?)
                AND NOT EXISTS(SELECT 1 FROM shift_advance_edits WHERE previous_id=i.id)""",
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
            if component == "work" and pays_per_shift(conn, org, row["employee"], row["work_date"],
                                                      row["equipment"], row["workplace"]):
                raise ValueError("Действует оплата за смену. Проверьте личную ставку, должность или тариф")
            if component not in dict(_hour_parts(row, method)):
                raise ValueError("Для этой строки почасовая ставка недоступна. Обновите расчёт.")
            last = _override(conn, shift_id, component)
            if override_id != (last["id"] if last else None):
                raise ValueError("Ставка уже изменена. Обновите расчёт.")
            # NULL returns to dated rates without erasing the override history.
            conn.execute("INSERT INTO shift_hour_prices(shift_id,component,kopecks,actor) VALUES(?,?,?,?)",
                         (shift_id, component, cents, actor))

    def record_cash(self, token, org, month, employee, paid_on, amount, *, refund=False, basis="",
                    expected, receipt_key, allow_duplicate=False):
        actor = self._manager(token, org)["username"]
        first = period(month)
        try:
            paid = date.fromisoformat(paid_on)
            if paid.isoformat() != paid_on or not first <= paid <= date.today():
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("Укажите фактическую дату: с начала расчётного месяца по сегодня") from None
        if not isinstance(receipt_key, str) or not 1 <= len(receipt_key) <= 64 or type(refund) is not bool:
            raise ValueError("Откройте форму выдачи заново")
        cents = _cents(amount)
        basis = str(basis or "").strip()
        if len(basis) > 300:
            raise ValueError("Укажите основание до 300 символов")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            previous = conn.execute("SELECT * FROM shift_pay_cash WHERE org=? AND receipt_key=?",
                                    (org, receipt_key)).fetchone()
            if previous:
                details = (previous["month"], previous["employee"], previous["paid_on"], previous["cents"],
                           previous["kind"] == "refund", previous["basis"], previous["actor"])
                if previous["void_stamp"] or details != (month, employee, paid_on, cents, refund, basis, actor):
                    raise ValueError("Запись уже обработана. Обновите расчёт.")
                return previous["id"]
            # Compare and book inside the same transaction, including concurrent edits to shifts and tariffs.
            sheet = self._calculate(org, month, transaction=conn)
            if not expected or sheet["snapshot"].get(employee) != expected:
                raise ValueError("Расчёт или выдачи изменились. Обновите расчёт и проверьте остаток.")
            p = sheet["people"][employee]
            if p["balance"] is None:
                raise ValueError("Расчёт не завершён: проверьте норму, тарифы и рейсы")
            if cents > p["debt" if refund else "due"]:
                raise ValueError("Возврат больше долга сотрудника" if refund else "Сумма превышает остаток к выдаче")
            if allow_duplicate is not True and any(
                row["employee"] == employee and not row["void_stamp"] and row["paid_on"] == paid_on
                and row["cents"] == cents and (row["kind"] == "refund") == refund for row in sheet["cash"]
            ):
                raise DuplicateCash("Такая сумма уже записана на эту дату. Проверьте повторную операцию.")
            kind = "refund" if refund else "supplement" if p["paid"] or p["early_paid"] else "payment"
            return conn.execute("""INSERT INTO shift_pay_cash
                    (org,month,employee,name,paid_on,pay_day,kind,cents,before_cents,basis,actor,receipt_key)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (org, month, employee, p["name"], paid_on, p["pay_day"], kind, cents,
                     p["balance"], basis, actor, receipt_key)).lastrowid

    def void_cash(self, token, org, month, receipt, reason):
        actor = self._manager(token, org)["username"]
        period(month)
        reason = str(reason or "").strip()
        if not 1 <= len(reason) <= 300:
            raise ValueError("Укажите причину отмены (до 300 символов)")
        with self.journal._connection() as conn:
            changed = conn.execute("""UPDATE shift_pay_cash
                SET void_reason=?,void_actor=?,void_stamp=CURRENT_TIMESTAMP
                WHERE id=? AND org=? AND month=? AND void_stamp IS NULL""", (reason, actor, receipt, org, month))
            if not changed.rowcount:
                raise ValueError("Запись недоступна или уже отменена. Обновите расчёт.")

    def sheet(self, token, org, month):
        user = self._manager(token, org)
        return dict(self._calculate(org, month), can_name=self._can_name(user))

    def settlement_preview(self, token, org, month, employee, cutoff):
        """Preview earned work through cutoff, crediting all payments already posted to the month."""
        self._manager(token, org)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            return self._settlement(conn, org, month, employee, cutoff)

    def _settlement(self, conn, org, month, employee, cutoff):
        period(month)
        shift_settlements.validate_scope(month, employee, cutoff)
        sheet = self._calculate(org, month, transaction=conn, only_employee=employee, through=cutoff)
        if employee not in sheet["people"]:
            raise ValueError("Сотрудника нет в расчёте за этот месяц")
        # A concurrent shift, correction, deduction or payment must invalidate the preview.
        payload = json.dumps([org, month, employee, sheet], sort_keys=True, ensure_ascii=False)
        sheet["expected"] = hashlib.sha256(payload.encode()).hexdigest()
        return sheet

    def record_settlement(self, token, org, month, employee, cutoff, paid_on, amount, *,
                          channel, expected, receipt_key, basis=""):
        actor = self._manager(token, org)["username"]
        period(month)
        shift_settlements.validate_scope(month, employee, cutoff)
        try:
            paid = date.fromisoformat(paid_on)
            if paid.isoformat() != paid_on or paid_on < cutoff or paid > date.today():
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("Укажите фактическую дату выплаты со дня увольнения по сегодня") from None
        if channel not in ("cash", "card"):
            raise ValueError("Выберите способ выплаты")
        if not isinstance(receipt_key, str) or not receipt_key.strip() or len(receipt_key) > 64:
            raise ValueError("Откройте расчёт на дату заново")
        cents = _cents(amount)
        basis = str(basis or "").strip()
        if len(basis) > 300:
            raise ValueError("Укажите основание до 300 символов")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            previous = shift_settlements.existing(conn, org, month, employee, cutoff, actor, receipt_key,
                                                  channel, paid_on, cents, basis)
            if previous is not None:
                return previous
            sheet = self._settlement(conn, org, month, employee, cutoff)
            if not expected or sheet["expected"] != expected:
                raise ValueError("Расчёт или выплаты изменились. Обновите расчёт на дату и проверьте остаток")
            return shift_settlements.book(conn, org, month, employee, sheet, actor, receipt_key, channel,
                                          paid_on, cents, basis)

    def saved_settlement(self, token, org, month, settlement_id):
        self._manager(token, org)
        period(month)
        if type(settlement_id) is not int:
            raise ValueError("Выберите сохранённый расчёт")
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            return shift_settlements.saved(conn, org, month, settlement_id)

    def _calculate(self, org, month, *, transaction=None, only_employee=None, through=None):
        first = period(month)
        days_count = calendar.monthrange(first.year, first.month)[1]
        month_end = through or str(first.replace(day=days_count))
        people = {}
        hourly = []
        by_trip = []
        exits = {}
        ordinary = set()
        trip_shifts = {}
        shift_documents = {}
        piecework = []
        rate_cache = {}

        def person(key, name):
            return people.setdefault(
                key,
                dict(
                    name=names.get(key, {}).get("name") or name, minutes=0, pending=0, piece=0, salary=0, credit=0, debit=0, voluntary=0, memo=0,
                    repair_minutes=0, pending_repair=0, unpriced=0, other_time={},
                    method="tariff", rate=None, since="", pay_revision=None,
                    trips=0, pending_trips=0, missing_trips=0, unpriced_trips=0,
                    advance=0, card_advance=0, card_salary=0, alimony=0, receipt_days=set(),
                ),
            )

        with (nullcontext(transaction) if transaction is not None else self.journal._connection()) as conn:
            if transaction is None:
                conn.execute("BEGIN")
            names = self._names(conn, org)
            roster = driver_groups.Roster(conn, [org], month_end)
            schedule = payment_days(conn, org, on=month_end, roster=roster)
            settlements = shift_settlements.history(conn, org, month, only_employee)
            cash = [dict(r) for r in conn.execute("""
                SELECT id,employee,name,paid_on,pay_day,kind,cents,before_cents,basis,actor,stamp,
                       void_reason,void_actor,void_stamp FROM shift_pay_cash
                WHERE org=? AND month=? AND (? IS NULL OR employee=?) ORDER BY paid_on DESC,id DESC""",
                (org, month, only_employee, only_employee))]
            prints = {} if only_employee else {r["pay_day"]: dict(id=r["id"], snapshot=json.loads(r["snapshot"]))
                      for r in conn.execute("""SELECT * FROM shift_pay_prints WHERE id IN (
                          SELECT max(id) FROM shift_pay_prints WHERE org=? AND month=? GROUP BY pay_day)""",
                          (org, month))}
            advances = [] if only_employee else [_advance(r) for r in conn.execute(_ADVANCE_SELECT + """
                AND i.issued_on BETWEEN ? AND ?
                AND NOT EXISTS(SELECT 1 FROM shift_advance_edits WHERE previous_id=i.id)
                ORDER BY i.issued_on DESC,i.id DESC
                """, (org, str(first), str(first.replace(day=days_count))))]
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
                """SELECT * FROM shift_salaries WHERE org=? AND since<=? AND (? IS NULL OR employee=?)
                   ORDER BY since,id""", (org, month, only_employee, only_employee)
            ):
                method = _method(r)
                person(r["employee"], r["name"]).update(
                    method=method, rate=r["cents"] or None, since=r["since"], pay_revision=r["id"],
                    salary=r["cents"] if method == "salary" else 0)
            approved_count = pending_count = later_count = 0
            attendance = []
            for r in conn.execute(
                """SELECT id,revision,employee,employee_name,status,work_date,shift_number,waybill_number,exit_only,
                          entry_type,equipment,workplace,work_minutes,repair_minutes,work_lines,trip_count,time_lines,cargo_lines FROM shifts
                WHERE deleted=0 AND organization_id=? AND work_date BETWEEN ? AND ? AND employee NOT LIKE 'unresolved:%'
                AND (? IS NULL OR employee=?) ORDER BY work_date,shift_number,id""",
                (org, str(first), str(first.replace(day=days_count)), only_employee, only_employee),
            ):
                p = person(r["employee"], r["employee_name"])
                approved = r["status"] == "approved"
                if through:
                    if r["work_date"] > through:
                        later_count += 1
                        continue
                    approved_count += int(approved)
                    pending_count += int(not approved)
                    attendance.append(dict(id=r["id"], revision=r["revision"], day=r["work_date"],
                                           shift_number=r["shift_number"], status=r["status"]))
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
                group_id, _ = roster.at(org, r["employee"], r["work_date"])
                terms = roster.terms(group_id, r["work_date"])
                key = (r["work_date"], r["equipment"], r["workplace"], group_id)
                if key not in rate_cache:
                    rate_cache[key] = _rates_for_work(conn, org, *key)
                trip_rate, timed = rate_cache[key]
                per_shift = _shift_price(p, terms, timed.get("work"))
                if r["exit_only"] or "work" in payable or trips or lines:
                    _collect_exit(exits, ordinary, r, p, per_shift)
                    if approved and not through:
                        shift_key = r["employee"], r["work_date"], r["shift_number"]
                        shift_documents.setdefault(shift_key, []).append(dict(
                            shift_id=r["id"], bill=r["waybill_number"], equipment=r["equipment"], workplace=r["workplace"]))
                # The personal method replaces ordinary work, not additional time types.
                if p["method"] == "tariff" and approved and not per_shift:
                    p["piece"] += sum(line["amount"] for line in lines)
                    piecework.extend(dict(employee=r["employee"], day=r["work_date"], bill=r["waybill_number"],
                                          workplace=r["workplace"], line=line) for line in lines)
                parts = dict(_hour_parts(r, "shift" if per_shift else p["method"]))
                overrides = {part: _override(conn, r["id"], part) for part in parts}
                trip_price = None
                cargo_by_trip = not per_shift and bool(json.loads(r["cargo_lines"])) and p["method"] == "tariff"
                if p["method"] == "trip":
                    trip_price, since = p["rate"], p["since"]
                elif cargo_by_trip:
                    parts.pop("work", None)
                    trip_price = trip_rate["kopecks"] if trip_rate else None
                    since = trip_rate["since"] if trip_rate else ""
                elif not per_shift and p["method"] == "tariff" and not lines and (
                        r["trip_count"] or (trip_rate and trip_rate["formula"] != "trip" and "work" in payable)):
                    # Preserve a manual work price even if a dated trip tariff is added later.
                    rate = trip_rate
                    override = overrides.get("work")
                    if rate and not (override and override["kopecks"]):
                        trip_price, since = rate["kopecks"], rate["since"]
                        parts.pop("work", None)
                if (trip_price or cargo_by_trip) and ("work" in payable or trips):
                    rule = trip_rate if p["method"] == "tariff" and trip_price else None
                    fixed = rule and rule["formula"] == "shift"
                    amount = trips * trip_price if trips and trip_price else None
                    detail = {}
                    if rule and rule["formula"] != "trip":
                        amount = trip_payment(rule, trips) if fixed or trips else None
                        detail = {k: rule[k] for k in ("formula", "quota", "bonus")}
                    if approved:
                        if trips and not trip_price:
                            p["unpriced_trips"] += trips
                        elif amount is None:
                            p["missing_trips"] += 1
                        else:
                            p["piece"] += amount
                    trip_shifts[r["id"]] = r["shift_number"]
                    by_trip.append(dict(shift_id=r["id"], employee=r["employee"], name=p["name"], day=r["work_date"],
                                        bill=r["waybill_number"], equipment=r["equipment"], workplace=r["workplace"],
                                        trips=trips, status=r["status"], price=trip_price, amount=amount,
                                        since=since, personal=p["method"] == "trip", **detail))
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
                    applied = rate.get("driver_group", "") if isinstance(rate, dict) and not manual and not personal else ""
                    hourly.append(dict(shift_id=r["id"], employee=r["employee"], revision=r["revision"], component=component,
                                       rate_driver_group=applied, rate_driver_group_name=roster.names.get(applied, ""),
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
                WHERE org=? AND since<=? AND (until_month='' OR until_month>=?)
                    AND NOT EXISTS(SELECT 1 FROM shift_advance_edits WHERE previous_id=i.id)
                    AND (? IS NULL OR employee=?) ORDER BY id""",
                    (month, org, month, month, only_employee, only_employee),
                )
            ]
            for r in items:
                r.pop("receipt_key")
                if not r["stopped"]:
                    p = person(r["employee"], r["name"])
                    p[r["kind"]] += r["cents"]
                    if r["pay_day"]:
                        p["receipt_days"].add(r["pay_day"])
            types = {} if only_employee else self.types(conn, org)
            time_types = {} if only_employee else shift_time.kinds(conn, org)
            employment = _employment_periods(conn, org, first=str(first), last=month_end)
            time_rates = [] if only_employee else [dict(r) for r in conn.execute("""SELECT * FROM shift_time_rates WHERE id IN (
                SELECT max(id) FROM shift_time_rates WHERE org=? AND since<=?
                GROUP BY code,target,equipment,workplace,driver_group,since) ORDER BY since DESC,id DESC""",
                (org, str(first.replace(day=days_count))))]
            for rate in time_rates:
                rate["driver_group_name"] = roster.names.get(rate["driver_group"], "")
            rates = [] if only_employee else [dict(r) for r in conn.execute("""SELECT id,revision,formula,quota,bonus,work,unit,equipment,workplace,since,kopecks FROM shift_rates
                WHERE organization_id=? AND since<=? ORDER BY work,since DESC,id DESC""",
                (org, str(first.replace(day=days_count))))]
        # A paid employee must remain visible even if the last earning was subsequently cancelled.
        for r in reversed(cash):
            if not r["void_stamp"]:
                p = person(r["employee"], r["name"])
                if r["pay_day"]:
                    p["receipt_days"].add(r["pay_day"])
                p.setdefault("cash_lines", []).append((r["id"], r["paid_on"], r["kind"], r["cents"]))
        flat_rates, conflicts = set(), set()
        for entry in exits.values():
            p = people[entry["employee"]]
            if entry["source"] in ("rate", "conflict"):
                flat_rates.add(entry["employee"])
            if entry["conflict"] and entry["status"] == "approved":
                conflicts.add(entry["employee"])
            approved = entry["status"] == "approved"
            field = "exits" if approved else "pending_exits"
            p[field] = p.get(field, 0) + 1
            if approved:
                if entry["amount"] is None:
                    p["unpriced_exits"] = p.get("unpriced_exits", 0) + 1
                else:
                    p["piece"] += entry["amount"]
        for p in people.values():
            p["base"] = None if p["unpriced"] or p["missing_trips"] or p["unpriced_trips"] or p.get("unpriced_exits") else p["piece"]
            p["extra_minutes"] = 0
            p["extra_cents"] = 0
            if p["salary"]:
                p["base"] = None
                if norm and not p["unpriced"] and not p.get("unpriced_exits"):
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
            if not r["stopped"] and r["type_id"] in (*ADVANCE_TYPES, "card_salary", "alimony"):
                people[r["employee"]][r["type_id"]] += r["calculated"] or 0
        for key, p in people.items():
            saved = p.pop("receipt_days")
            day = schedule.get(key)
            p["day_conflict"] = len(saved) > 1 or bool(day and saved and day not in saved)
            p["pay_day"] = None if p["day_conflict"] else day or next(iter(saved), None)
            p["pay_date"] = payday(month, p["pay_day"]) if p["pay_day"] else None
            p["other_debit"] = p["debit"] - sum(p[k] for k in (*ADVANCE_TYPES, "card_salary", "alimony"))
            p["gross"] = None if p["base"] is None else p["base"] + p["credit"]
            net = None if p["gross"] is None else p["gross"] - p["debit"] - p["voluntary"]
            p["estimate"] = net
            cash_total = sum(-amount if kind == "refund" else amount
                             for _, _, kind, amount in p.get("cash_lines", ()))
            balance = None if net is None else net - cash_total
            p["due"] = None if balance is None else max(0, balance)
            p["debt"] = None if balance is None else max(0, -balance)
        # Keep the fingerprint of an existing statement unchanged until the first cash movement.
        exit_rows = list(exits.values())
        snapshot = _print_snapshot(people, items, hourly, by_trip, piecework + exit_rows)
        # Extra context for the monthly UI must not change printed or early settlement snapshots.
        if not through:
            for row in by_trip:
                row["shift_number"] = trip_shifts[row["shift_id"]]
            for row in exit_rows:
                if row["status"] == "approved" and row["amount"] is None:
                    row["documents"] = shift_documents[row["employee"], row["day"], row["shift_number"]]
        # Display labels and group changes with the same pay must not invalidate previously printed slips.
        for employee, person_row in people.items():
            person_row.update(roster.fields(org, employee, month_end))
            for field in ("exits", "pending_exits", "unpriced_exits"):
                person_row.setdefault(field, 0)
            person_row["flat_shift_rate"] = employee in flat_rates
            person_row["shift_rate_conflict"] = employee in conflicts
            person_row["per_shift"] = bool(person_row["method"] == "shift" or person_row["exits"] or person_row["pending_exits"] or
                (person_row["method"] == "tariff" and roster.terms(person_row["driver_group"], month_end)["per_shift"]))
            person_row["driver_title"] = roster.titles.get(person_row["driver_group"], "")
            person_row["employment_periods"] = employment.get(employee, [])
            person_row.update(early_paid=0, early_cutoff="")
        # The amounts are already in cash_lines or card_salary. This is display metadata only.
        for r in settlements:
            if not r["voided"]:
                p = people[r["employee"]]
                p["early_paid"] += r["cents"]
                p["early_cutoff"] = max(p["early_cutoff"], r["cutoff"])
        for row in (*hourly, *by_trip, *exit_rows, *items, *cash, *advances):
            row.update(roster.fields(org, row["employee"], row.get("day", month_end)))
        for p in people.values():
            lines = p.get("cash_lines", ())
            p["paid"] = sum(amount for _, _, kind, amount in lines if kind != "refund")
            p["returned"] = sum(amount for _, _, kind, amount in lines if kind == "refund")
            p["balance"] = None if p["due"] is None else p["due"] - p["debt"]
        sheet = dict(people=people, items=items, advances=advances, cash=cash, piecework=piecework, prints=prints,
                    snapshot=snapshot,
                    days=days, norm_id=norm["id"] if norm else None,
                    types=types, rates=rates, hourly=hourly, by_trip=by_trip, exits=exit_rows,
                    time_types=time_types, time_rates=time_rates, settlements=settlements)
        if through:
            later_paid = sum(r["cents"] for r in cash if r["paid_on"] > through and not r["void_stamp"]
                             and r["kind"] != "refund")
            later_paid += sum(r["cents"] for r in items if not r["stopped"] and (r["issued_on"] or "") > through)
            sheet.update(cutoff=through, attendance=attendance, approved_count=approved_count,
                         pending_count=pending_count, later_count=later_count, later_paid=later_paid)
        return sheet

    def prepare_statement(self, token, org, month, day, *, expected, previous):
        """Record a print revision, not an approval or a payment."""
        actor = self._manager(token, org)["username"]
        if day not in (-1, 0, *PAY_DAYS):
            raise ValueError("Выберите группу выплаты")
        sheet = self.sheet(token, org, month)
        group = print_group(sheet, day)
        if group != expected:
            raise ValueError("Расчёт изменился. Обновите ведомость и проверьте суммы перед печатью.")
        if not group:
            raise ValueError("Нет сотрудников для этой ведомости")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            latest = conn.execute("""SELECT id,snapshot FROM shift_pay_prints
                                     WHERE org=? AND month=? AND pay_day=? ORDER BY id DESC LIMIT 1""",
                                  (org, month, day)).fetchone()
            if latest and json.loads(latest["snapshot"]) == group:
                sheet["print_id"] = latest["id"]
            elif (latest["id"] if latest else None) != previous:
                raise ValueError("Уже сформирована другая версия. Обновите расчёт.")
            else:
                sheet["print_id"] = conn.execute("""INSERT INTO shift_pay_prints(org,month,pay_day,snapshot,actor)
                    VALUES(?,?,?,?,?)""", (org, month, day, json.dumps(group, ensure_ascii=False), actor)).lastrowid
        return sheet
