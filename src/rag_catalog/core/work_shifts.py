"""Work shift journal, isolated from catalog storage and authenticated per operation."""

from __future__ import annotations

import calendar
import json
import re
import sqlite3
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from uuid import uuid4

from . import driver_groups as dg
from . import shift_crew, shift_equipment, shift_grid, shift_meters, shift_payroll, shift_time, shift_workplaces
from . import shift_operations as ops
from .employee_onboarding import normalize_hire_date
from .roles import can_manage_shifts, can_use_payroll, can_use_shifts, user_roles
from .sqlite_runtime import prepare_sqlite_connection

MAX_SHIFT_BATCH = shift_grid.MAX_ROWS
STATUS_LABELS = {"draft": "Черновик", "submitted": "На проверке", "approved": "Подтверждено"}
REVIEW_LABELS = {"with": "С замечаниями", "without": "Без замечаний", "check": "Проверить",
                 "hr": "Кадры", "unresolved": "Не определён исполнитель"}
TEXT_FIELDS = ("organization", "equipment", "workplace", "partner", "waybill_number", "comment")
REFERENCE_LABELS = {"organization": "Организации", "equipment": "Техника", "workplace": "Объекты", "partner": "Контрагенты"}
_WORK_HOURS_SQL = {"full": ">=", "partial": "<", "over": ">", "exact": "="}
_TIME_RANGES = {"hours", "repair", "extra_time", "breaks"}
_RANGE_FIELDS = _TIME_RANGES | {"trips", "tonnes", "unloaded_tonnes"}
AUDIT_FIELDS = ("employee", "employee_name", "work_date", "shift_number", "exit_only", "crew_rental_id", *TEXT_FIELDS,
                "work_minutes", "workplace_parts", "repair_minutes", "time_lines", "trip_count", "break_minutes", "status", "deleted", *ops.NEW_FIELDS)

_SORT_SQL = {
    "driver_group": "journal_driver_label(organization_id, employee, work_date) COLLATE journal_text",
    "work_date": "work_date", "shift_number": "shift_number",
    "status_label": "CASE status WHEN 'submitted' THEN 1 WHEN 'approved' THEN 2 ELSE 3 END",
    **{field: f"{field} COLLATE journal_text" for field in
       ("employee_name", "organization", "equipment", "workplace", "partner", "waybill_number")},
    "hours": "work_minutes", "repair": "repair_minutes", "breaks": "break_minutes",
    "extra_time": """(SELECT coalesce(sum(json_extract(value,'$.minutes')),0) FROM json_each(time_lines)
                      WHERE json_extract(value,'$.code') NOT IN ('work','repair'))""",
    "trips": """coalesce(nullif(trip_count,0), (SELECT sum(CAST(json_extract(value,'$.quantity') AS INTEGER))
                 FROM json_each(work_lines) WHERE json_extract(value,'$.unit')='trip'),0)""",
    "conflict": "journal_conflict(id)",
    "tonnes": "(SELECT sum(json_extract(value,'$.kg')) FROM json_each(cargo_lines))",
    "unloaded_tonnes": "(SELECT sum(json_extract(value,'$.unloaded_kg')) FROM json_each(cargo_lines))",
}


def _journal_ranges(ranges):
    """Bounds use stored minutes, whole trips and kilograms, without rounding."""
    if ranges is None:
        return
    if not isinstance(ranges, dict) or not ranges.keys() <= _RANGE_FIELDS:
        raise ValueError("Некорректные поля диапазона журнала")
    for key, bounds in ranges.items():
        if not isinstance(bounds, (list, tuple)) or len(bounds) != 2:
            raise ValueError("Укажите две границы диапазона")
        low, high = bounds
        maximum = 1440 if key in _TIME_RANGES else 2**63 - 1
        if any(v is not None and (type(v) is not int or not 0 <= v <= maximum) for v in bounds):
            raise ValueError("Некорректная граница диапазона")
        if low is None and high is None:
            raise ValueError("Укажите хотя бы одну границу диапазона")
        if low is not None and high is not None:
            if low > high:
                raise ValueError("Нижняя граница диапазона больше верхней")
            yield f"{_SORT_SQL[key]} BETWEEN ? AND ?", bounds
        elif low is not None:
            yield f"{_SORT_SQL[key]} >= ?", (low,)
        else:
            yield f"{_SORT_SQL[key]} <= ?", (high,)


def _journal_reviews(conn, where, params):
    """One visible marker per shift, even when the import left several notes."""
    rows = conn.execute(f"""
        SELECT s.id, s.employee LIKE 'unresolved:%' AS unresolved,
               max(c.body LIKE 'Проверить:%') AS needs_check
        FROM (SELECT id, organization_id, employee, crew_rental_id FROM shifts
              WHERE status <> 'approved' AND {where}) AS s
        LEFT JOIN shift_comments AS c ON c.organization_id=s.organization_id
            AND c.kind='shift' AND c.target=CAST(s.id AS TEXT) AND c.author LIKE 'import:%'
            AND (c.body LIKE 'Проверить:%' OR (s.crew_rental_id IS NULL AND c.body LIKE 'Кадры:%'))
        WHERE c.id IS NOT NULL OR s.employee LIKE 'unresolved:%'
        GROUP BY s.id""", params)
    return {row["id"]: "unresolved" if row["unresolved"] else "check" if row["needs_check"] else "hr"
            for row in rows}


def _journal_conflicts(conn, where, params, scope, scope_params, source="shifts"):
    # Filters restrict the candidate rows only. Neighbours are limited by access rights.
    matches = [dict(r) for r in conn.execute(
        f"""SELECT id,work_date,shift_number,time_from,time_to,employee,assigned_employee,
        equipment,assigned_equipment,registration_number,assigned_registration_number FROM {source} WHERE {where}""",
        params)]
    ops.conflicts(conn, matches, scope, scope_params)
    warnings = {r["id"]: r["conflict"] for r in matches}
    conn.create_function("journal_conflict", 1, warnings.get, deterministic=True)
    return warnings


def _journal_order(sort_by):
    # Build ORDER BY from fixed expressions only. Apply it before LIMIT, including derived columns.
    seen = set()
    order = []
    for spec in sort_by:
        key = spec.removeprefix("-") if isinstance(spec, str) else None
        if key not in _SORT_SQL or key in seen:
            raise ValueError("Некорректная сортировка журнала")
        seen.add(key)
        order.append(_SORT_SQL[key] + (" DESC" if spec.startswith("-") else " ASC"))
        if key == "driver_group":
            order.append(_journal_column(key))
    return ", ".join([*order, "work_date DESC", "shift_number", "id DESC"]), "conflict" in seen


def _journal_text(left, right):
    def key(value):
        return tuple(int(part) if i % 2 else part for i, part in
                     enumerate(re.split(r"([0-9]+)", value.casefold().replace("ё", "е"))))
    a, b = key(left), key(right)
    return (a > b) - (a < b)


def _journal_column(field):
    if field != "driver_group":
        return field
    # SQLite scalar subqueries return their first row. The history index covers the dated lookup.
    return f"""coalesce(nullif((SELECT a.group_id FROM shift_driver_assignments a
        WHERE a.org=shifts.organization_id AND a.employee=shifts.employee AND a.since<=shifts.work_date
        AND journal_manages_group(shifts.organization_id) ORDER BY a.since DESC,a.id DESC),''),'{dg.NO_GROUP}')"""


def _journal_matching(conditions, params, filters, exclude=None, *, projected=False):
    """Drop only the selector being opened, never the date range or access conditions."""
    active = {k: v for k, v in filters.items() if k != exclude and v is not None}
    where = " AND ".join([*conditions, *(f"{field if projected else _journal_column(field)}=?" for field in active)])
    return where, [*params, *active.values()]


def _journal_counts(conn, conditions, params, filters, source, sites):
    counts = {field: {} for field in filters}
    # Reuse the same restricted rows for all selectors, skipping each condition
    # only in its own GROUP BY. The list of field names is internal.
    fields = list(filters)
    if filters["workplace"] is None:
        # A site option tests that site's hours. Other selectors must count
        # whole shifts, not one row for each of their sites.
        fields.remove("workplace")
        where, values = _journal_matching(conditions, params, filters, "workplace")
        counts["workplace"] = dict(conn.execute(
            f"SELECT workplace, count(*) FROM {sites} WHERE {where} GROUP BY workplace", values))
    queries = []
    bindings = list(params)
    for field in fields:
        where, values = _journal_matching(["1"], [], filters, field, projected=True)
        queries.append(f"SELECT '{field}', {field}, count(*) FROM eligible WHERE {where} GROUP BY {field}")
        bindings.extend(values)
    materialize = "MATERIALIZED" if sqlite3.sqlite_version_info >= (3, 35, 0) else ""
    projection = ", ".join(f"{_journal_column(field)} AS {field}" for field in fields)
    sql = f"WITH eligible AS {materialize} (SELECT {projection} FROM {source} WHERE {' AND '.join(conditions)}) "
    for field, option, n in conn.execute(sql + " UNION ALL ".join(queries), bindings):
        counts[field][option] = n
    counts["employee_name"] = counts.pop("employee", {})
    statuses = counts["status_label"] = counts.pop("status")
    statuses[""] = sum(statuses.values())
    return counts


def _journal_selection(conn, conditions, params, filters, breakdown, source, sites):
    """Each selector offers all matching values before pagination, ignoring only itself."""
    options = {}
    if breakdown:
        for field in ("workplace", "organization", "partner"):
            where, values = _journal_matching(conditions, params, filters, field)
            options[field + "s"] = [row[0] for row in conn.execute(
                f"SELECT DISTINCT {field} FROM {sites if field == 'workplace' else source} WHERE {where} ORDER BY {field} COLLATE journal_text, {field}",
                values)]
        where, values = _journal_matching(conditions, params, filters, "equipment")
        equipment = {}
        for name, plate in conn.execute(f"""
                SELECT DISTINCT equipment, registration_number FROM {source} WHERE {where}
                ORDER BY equipment COLLATE journal_text, equipment, registration_number""", values):
            label = equipment.setdefault(name, name)
            if plate and plate.casefold() not in label.casefold():
                equipment[name] = f"{label} · гос. {plate}"
        options["equipment_options"] = equipment
    where, values = _journal_matching(conditions, params, filters)
    return where, values, options


def _journal_row(row):
    """The operational journal never exports the private pricing snapshot."""
    result = dict(row)
    if "cargo_lines" in result:
        cargo = json.loads(result["cargo_lines"])
        for field, column in (("kg", "tonnes"), ("unloaded_kg", "unloaded_tonnes")):
            weights = [t[field] for t in cargo if t.get(field) is not None]
            result[column] = sum(weights) / 1000 if weights else None
    if "work_minutes" in result:
        result.setdefault("repair_minutes", 0)
        parts = shift_time.lines(result)
        if "full_work_minutes" in result:
            for part in parts:
                if part["code"] == "work":
                    part["minutes"] = result["work_minutes"]
        result["time_lines"] = json.dumps(parts, ensure_ascii=False)
        result["extra_time"] = "; ".join(f"{p['label']}: {p['minutes'] // 60}:{p['minutes'] % 60:02}"
                                          for p in parts if p["code"] not in ops.HOURLY)
    if "work_lines" in result:
        lines = json.loads(result["work_lines"])
        result["trips"] = result.get("trip_count", 0) or ops.trips_in_lines(lines)
        result["work_lines"] = json.dumps(
            [{k: line[k] for k in ("rate_id", "work", "unit", "quantity")} for line in lines],
            ensure_ascii=False,
        )
    return result


def _org_roles(user):
    return user.get("organization_roles", {"default": user_roles(user)})


def _manager(user, organization):
    return bool(user.get("is_platform_admin") or
                {"admin", "dispatcher"}.intersection(_org_roles(user).get(organization, ())))


def _shift_access(user, organization):
    return _manager(user, organization) or "driver" in _org_roles(user).get(organization, ())


def _scope_sql(user, *, management=False):
    if user.get("is_platform_admin"):
        return "1", []
    roles = _org_roles(user)
    managed = [key for key in roles if _manager(user, key)]
    condition = "organization_id IN (SELECT value FROM json_each(?))"
    params = [json.dumps(managed)]
    if not management:
        condition += " OR (employee=? AND organization_id IN (SELECT value FROM json_each(?)))"
        params.extend([user["username"], json.dumps([key for key in roles if _shift_access(user, key)])])
    return "(" + condition + ")", params


def _shift_versions(selections, *, allow_empty=False, limit=MAX_SHIFT_BATCH) -> dict[int, int]:
    """Validate id/revision pairs before any operation on a page of selected shifts."""
    if not isinstance(selections, (list, tuple)) or len(selections) > limit or (not selections and not allow_empty):
        raise ValueError(f"Выберите от 1 до {limit} смен")
    if any(not isinstance(pair, (list, tuple)) or len(pair) != 2 or
           any(type(n) is not int or not 1 <= n < 2**63 for n in pair) for pair in selections):
        raise ValueError("Укажите номер и версию каждой смены")
    versions = dict(selections)
    if len(versions) != len(selections):
        raise ValueError("Выберите разные смены")
    return versions


def _day(value: str) -> str:
    try:
        parsed = date.fromisoformat(value)
        if parsed.isoformat() != value:
            raise ValueError
        return value
    except (ValueError, TypeError):
        raise ValueError("Укажите дату в формате ГГГГ-ММ-ДД") from None


def _shift_link(row):
    number = f', путевой №{row["waybill_number"]}' if row["waybill_number"] else ""
    return f'смена №{row["id"]} от {date.fromisoformat(row["work_date"]):%d.%m.%Y}{number}'


def copy_number_issue(source, work_date, waybill_number):
    original = source["waybill_number"].strip()
    if original and work_date == source["work_date"]:
        number = (waybill_number or "").strip()
        if not number or number.casefold() == original.casefold():
            return f'Путевой №{original} уже указан в смене №{source["id"]} на эту дату. Измените номер или дату.'
    return ""


def _employment_conflict(row):
    return ValueError(f'Нельзя изменить трудоустройство: подтверждена {_shift_link(row)} в «{row["organization"]}». '
                      'Сохраните период, включающий этот день, или сначала исправьте смену.')


def _minutes(value: Any) -> int:
    try:
        hours = Decimal(str(value))
        if not hours.is_finite() or hours < 0 or hours > 24:
            raise ValueError
        # The editor sends stored minutes / 60 as a float, e.g. 610 / 60.
        minutes = hours * 60
        whole = minutes.to_integral_value()
        if abs(minutes - whole) > Decimal("1e-10"):
            raise ValueError
        return int(whole)
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Часы должны быть от 0 до 24 с точностью до минуты") from None


def _payload(data: dict) -> dict:
    result = {key: str(data.get(key) or "").strip() for key in TEXT_FIELDS}
    for key, value in result.items():
        if len(value) > (2000 if key == "comment" else 200):
            raise ValueError("Слишком длинное значение поля")
    result["entry_type"] = data.get("entry_type", "vehicle")
    if result["entry_type"] not in ("vehicle","attendance"):
        raise ValueError("Укажите вид записи")
    if result["entry_type"] == "attendance":
        if not result["organization"]:
            raise ValueError("Заполните организацию")
        if result["equipment"] or result["waybill_number"]:
            raise ValueError("Явку оформляют без техники и путевого листа")
    elif not all(result[key] for key in ("organization", "equipment", "workplace")):
        raise ValueError("Заполните организацию, технику и объект")
    result["work_date"] = _day(data.get("work_date", ""))
    shift = data.get("shift_number")
    if isinstance(shift, bool) or shift not in (1, 2, 3):
        raise ValueError("Номер смены должен быть 1, 2 или 3")
    result["shift_number"] = int(shift)
    result["work_minutes"] = _minutes(data.get("hours", 0))
    result["break_minutes"] = _minutes(data.get("breaks", 0))
    if result["work_minutes"] + result["break_minutes"] > 1440:
        raise ValueError("Работа и перерывы вместе не могут превышать 24 часа")
    result["equipment_key"] = result["equipment"].casefold()
    return result


class WorkShiftJournal:
    def __init__(self, path: str | Path, auth_db: Any):
        from .waybill_documents import migrate as migrate_waybill_documents
        from .waybill_registers import migrate as migrate_waybill_registers

        self.path = Path(path)
        self.auth = auth_db
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as conn:
            seed_references = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='shift_references'").fetchone() is None
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS shifts (
                    id INTEGER PRIMARY KEY,
                    employee TEXT NOT NULL,
                    employee_name TEXT NOT NULL,
                    work_date TEXT NOT NULL,
                    shift_number INTEGER NOT NULL CHECK(shift_number BETWEEN 1 AND 3),
                    organization TEXT NOT NULL,
                    equipment TEXT NOT NULL,
                    equipment_key TEXT NOT NULL,
                    workplace TEXT NOT NULL,
                    partner TEXT NOT NULL,
                    waybill_number TEXT NOT NULL,
                    work_minutes INTEGER NOT NULL CHECK(work_minutes BETWEEN 0 AND 1440),
                    break_minutes INTEGER NOT NULL CHECK(break_minutes BETWEEN 0 AND 1440),
                    comment TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'draft' CHECK(status IN ('draft','submitted','approved')),
                    revision INTEGER NOT NULL DEFAULT 1,
                    deleted INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    CHECK(work_minutes + break_minutes <= 1440)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS shifts_unique_active
                    ON shifts(employee, work_date, shift_number, equipment_key) WHERE deleted=0;
                CREATE INDEX IF NOT EXISTS shifts_date ON shifts(work_date, id);
                CREATE TABLE IF NOT EXISTS shift_events (
                    id INTEGER PRIMARY KEY,
                    shift_id INTEGER NOT NULL REFERENCES shifts(id),
                    actor TEXT NOT NULL,
                    action TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    snapshot TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS shift_events_record ON shift_events(shift_id, id);
                CREATE TABLE IF NOT EXISTS shift_comments (
                    id INTEGER PRIMARY KEY,
                    organization_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    target TEXT NOT NULL,
                    author TEXT NOT NULL,
                    author_name TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    body TEXT NOT NULL CHECK(length(body) BETWEEN 1 AND 4000)
                );
                CREATE INDEX IF NOT EXISTS shift_comments_thread
                    ON shift_comments(organization_id, kind, target, id);
                CREATE TABLE IF NOT EXISTS shift_create_requests (
                    source_event_id TEXT PRIMARY KEY,
                    actor TEXT NOT NULL,
                    shift_id INTEGER NOT NULL REFERENCES shifts(id)
                );
                CREATE TABLE IF NOT EXISTS shift_references (
                    id INTEGER PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL,
                    name_key TEXT NOT NULL, archived INTEGER NOT NULL DEFAULT 0,
                    revision INTEGER NOT NULL DEFAULT 1,
                    UNIQUE(kind, name_key)
                );
            """)
            conn.execute("BEGIN IMMEDIATE")
            event_columns = {r["name"] for r in conn.execute("PRAGMA table_info(shift_events)")}
            for column in ("actor_name", "waybill_template"):
                if column not in event_columns:
                    conn.execute(f"ALTER TABLE shift_events ADD COLUMN {column} TEXT NOT NULL DEFAULT ''")
            if "organization_id" not in {r["name"] for r in conn.execute("PRAGMA table_info(shifts)")}:
                conn.execute("ALTER TABLE shifts ADD COLUMN organization_id TEXT NOT NULL DEFAULT 'default'")
            if "organization_id" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_references)")}:
                conn.execute("ALTER TABLE shift_references RENAME TO legacy_shift_references")
                conn.execute("""CREATE TABLE shift_references (
                    id INTEGER PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL, name_key TEXT NOT NULL,
                    archived INTEGER NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 1,
                    organization_id TEXT NOT NULL DEFAULT 'default', UNIQUE(organization_id, kind, name_key))""")
                conn.execute("""INSERT INTO shift_references(id,kind,name,name_key,archived,revision)
                    SELECT id,kind,name,name_key,archived,revision FROM legacy_shift_references""")
                conn.execute("DROP TABLE legacy_shift_references")
            ref_columns = {r["name"] for r in conn.execute("PRAGMA table_info(shift_references)")}
            for column in ("equipment_name", "registration_number", "fleet_number", "working_name",
                           "equipment_category", "licence_kind", "licence_mark"):
                if column not in ref_columns:
                    conn.execute(f"ALTER TABLE shift_references ADD COLUMN {column} TEXT NOT NULL DEFAULT ''")
            conn.execute("""CREATE TABLE IF NOT EXISTS shift_staff (
                id TEXT PRIMARY KEY, organization_id TEXT NOT NULL, name TEXT NOT NULL,
                archived INTEGER NOT NULL DEFAULT 0, hire_date TEXT NOT NULL DEFAULT '')""")
            if "hire_date" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_staff)")}:
                conn.execute("ALTER TABLE shift_staff ADD COLUMN hire_date TEXT NOT NULL DEFAULT ''")
            conn.execute("""CREATE TABLE IF NOT EXISTS shift_employment_periods (
                id INTEGER PRIMARY KEY,
                employer_id INTEGER NOT NULL REFERENCES shift_references(id),
                employee TEXT NOT NULL,
                hired_on TEXT NOT NULL,
                dismissed_on TEXT NOT NULL DEFAULT '' CHECK(dismissed_on='' OR dismissed_on>=hired_on),
                revision INTEGER NOT NULL DEFAULT 1,
                updated_by TEXT NOT NULL, updated_at TEXT NOT NULL)""")
            conn.execute("""CREATE INDEX IF NOT EXISTS shift_employment_lookup
                ON shift_employment_periods(employer_id,employee,hired_on,dismissed_on)""")
            conn.execute("""CREATE TABLE IF NOT EXISTS shift_crew_rentals (
                id INTEGER PRIMARY KEY,
                equipment_id INTEGER NOT NULL REFERENCES shift_references(id),
                company_id INTEGER NOT NULL REFERENCES shift_references(id),
                employee TEXT NOT NULL, created_by TEXT NOT NULL, created_at TEXT NOT NULL,
                closed_by TEXT NOT NULL DEFAULT '', closed_at TEXT NOT NULL DEFAULT '')""")
            conn.execute("""CREATE UNIQUE INDEX IF NOT EXISTS shift_crew_current
                ON shift_crew_rentals(equipment_id,company_id,employee) WHERE closed_at=''""")
            if "crew_rental_id" not in {r["name"] for r in conn.execute("PRAGMA table_info(shifts)")}:
                conn.execute("ALTER TABLE shifts ADD COLUMN crew_rental_id INTEGER REFERENCES shift_crew_rentals(id)")
            if "exit_only" not in {r["name"] for r in conn.execute("PRAGMA table_info(shifts)")}:
                conn.execute("ALTER TABLE shifts ADD COLUMN exit_only INTEGER NOT NULL DEFAULT 0 CHECK(exit_only IN (0,1))")
            shift_crew.migrate(conn)
            shift_equipment.migrate(conn)
            ops.migrate(conn)
            dg.migrate(conn)
            shift_workplaces.migrate(conn)
            shift_time.migrate(conn)
            shift_payroll.migrate(conn)
            conn.execute("""CREATE TABLE IF NOT EXISTS shift_salary_attendance (
                shift_id INTEGER PRIMARY KEY REFERENCES shifts(id))""")
            migrate_waybill_documents(conn)
            migrate_waybill_registers(conn)
            for kind in (REFERENCE_LABELS if seed_references else ()):
                for org, value in conn.execute(f"SELECT DISTINCT organization_id,{kind} FROM shifts WHERE {kind}<>''"):
                    conn.execute("INSERT OR IGNORE INTO shift_references(organization_id,kind,name,name_key) VALUES(?,?,?,?)",
                                 (org, kind, value, value.casefold()))

    @contextmanager
    def _connection(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            prepare_sqlite_connection(conn)
            conn.execute("PRAGMA foreign_keys=ON")
            with conn:
                yield conn
        except sqlite3.IntegrityError as exc:
            if str(exc) == "shift_register_locked":
                from .waybill_registers import LOCKED
                raise ValueError(LOCKED) from None
            raise
        finally:
            conn.close()

    def _user(self, token: str) -> dict:
        user = self.auth.get_user_by_session(token)
        if not user or user.get("status") != "active" or user.get("must_change_password"):
            raise PermissionError("Сессия истекла или требуется сменить пароль. Войдите заново.")
        if not can_use_shifts(user):
            raise PermissionError("Нужна роль Водитель или Диспетчер")
        return user

    def users(self, token: str, *, organization_id: str = "", category: str = "",
              organization: str | None = None, work_date: str | None = None) -> dict[str, str]:
        user = self._user(token)
        if organization_id and (
            not _shift_access(user, organization_id) or organization_id not in {row["id"] for row in self._directory(user)}
        ):
            raise PermissionError("Организация недоступна")
        eligible = None
        if organization is not None or work_date is not None:
            if not organization_id or not organization or not work_date:
                return {}
            with self._connection() as conn:
                eligible = self._eligible_staff(conn, organization_id, organization, _day(work_date))
            if eligible is not None and not eligible:
                return {}
        users = self.auth.list_users() if can_manage_shifts(user) else [user]
        result = {}
        for employee in users:
            if employee["status"] != "active":
                continue
            memberships = _org_roles(employee)
            if organization_id and organization_id not in memberships and not (
                employee["username"] == user["username"] and user.get("is_platform_admin")
            ):
                continue
            choices = [organization_id] if organization_id else memberships
            if employee["username"] == user["username"] or any(_manager(user, key) for key in choices):
                result[employee["username"]] = employee.get("display_name") or employee["username"]
        if can_manage_shifts(user):
            with self._connection() as conn:
                for person in conn.execute("SELECT * FROM shift_staff WHERE archived=0 AND (?='' OR organization_id=?)",
                                           (organization_id, organization_id)):
                    if _manager(user, person["organization_id"]):
                        result[person["id"]] = person["name"] + " (без входа)"
        if eligible is not None:
            result = {k: v for k, v in result.items() if k in eligible}
        if category:
            with self._connection() as conn:
                members = {r[0] for r in conn.execute("SELECT employee FROM shift_staff_categories WHERE organization_id=? AND category=?",
                                                      (organization_id,category))}
            result = {k:v for k,v in result.items() if k in members}
        return result

    def shift_people(self, token, *, organization_id, organization, work_date, include_crew=False):
        """Return the journal directory and the narrower roster for the waybill."""
        user = self._user(token)
        if not organization_id:
            return ({}, {}, {}) if include_crew else ({}, {})
        people = self.users(token, organization_id=organization_id)
        roster, rentals = {}, {}
        if organization and work_date:
            with self._connection() as conn:
                eligible = self._eligible_staff(conn, organization_id, organization, _day(work_date))
                if include_crew and _manager(user, organization_id):
                    rentals = shift_crew.active(conn, organization_id, organization, work_date)
            roster = people if eligible is None else {k: v for k, v in people.items() if k in eligible}
        result = (people if _manager(user, organization_id) else roster), roster
        return (*result, rentals) if include_crew else result

    @staticmethod
    def _eligible_staff(conn, org, organization, day):
        # A journal is an access boundary. Its waybill employers have separate, dated rosters.
        ref = conn.execute("""SELECT id,archived FROM shift_references
            WHERE organization_id=? AND kind='organization' AND name_key=?""",
            (org, organization.strip().casefold())).fetchone()
        if not ref:
            configured = conn.execute("""SELECT 1 FROM shift_references
                WHERE organization_id=? AND kind='organization' LIMIT 1""", (org,)).fetchone()
            return set() if configured else None
        if ref["archived"]:
            return set()
        return {r[0] for r in conn.execute("""SELECT employee FROM shift_employment_periods
            WHERE employer_id=? AND hired_on<=? AND (dismissed_on='' OR dismissed_on>=?)""",
            (ref["id"], day, day))}

    @staticmethod
    def _crew(conn, org, company, equipment, day):
        return shift_crew.active(conn, org, company, day, equipment).get(equipment.strip().casefold(), {})

    def _rental_entries(self, conn, user, selections):
        rows = self._batch_rows(conn, user, selections)
        entries = []
        for row in rows:
            try:
                item = shift_crew.inspect_row(conn, row, self._check_assignment)
                self._employee_name(conn, user, row["organization_id"], item["employee"])
            except ValueError as exc:
                raise ValueError(f'Смена №{row["id"]}: {exc}') from exc
            entries.append(item)
        return rows[0]["organization_id"], entries

    def rental_preview(self, token, selections):
        with self._connection() as conn:
            conn.execute("BEGIN")
            return self._rental_entries(conn, self._user(token), selections)[1]

    def bind_rental(self, token, selections, provider_id):
        user = self._user(token)
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            org, entries = self._rental_entries(conn, user, selections)
            return shift_crew.bind(conn, org, entries, provider_id, user, self._event)

    def _replace_crew(self, conn, user, org, equipment_id, pairs):
        if not _manager(user, org):
            raise PermissionError("Аренду изменяет диспетчер")
        if not conn.execute("""SELECT 1 FROM shift_references WHERE id=? AND organization_id=?
                            AND kind='equipment' AND archived=0""", (equipment_id, org)).fetchone():
            raise ValueError("Выберите действующую технику")
        wanted = set()
        for pair in pairs:
            if (not isinstance(pair, (list, tuple)) or len(pair) != 2 or type(pair[0]) is not int
                    or not isinstance(pair[1], str) or not pair[1]):
                raise ValueError("Укажите организацию и исполнителя по аренде")
            if tuple(pair) in wanted:
                raise ValueError("Такая привязка аренды уже существует")
            wanted.add(tuple(pair))
        existing = {(r[0], r[1]) for r in conn.execute("""SELECT company_id,employee FROM shift_crew_rentals
                    WHERE equipment_id=? AND closed_at=''""", (equipment_id,))}
        stamp = datetime.now(timezone.utc).isoformat()
        for company, person in wanted - existing:
            if not conn.execute("""SELECT 1 FROM shift_references WHERE id=? AND organization_id=?
                                AND kind='organization' AND archived=0""", (company, org)).fetchone():
                raise ValueError("Организация арендатора недоступна")
            self._employee_name(conn, user, org, person)
            conn.execute("""INSERT INTO shift_crew_rentals(equipment_id, company_id, employee, created_by, created_at)
                            VALUES (?,?,?,?,?)""", (equipment_id, company, person, user["username"], stamp))
        for company, person in existing - wanted:
            conn.execute("""UPDATE shift_crew_rentals SET closed_by=?,closed_at=?
                         WHERE equipment_id=? AND company_id=? AND employee=? AND closed_at=''""",
                         (user["username"], stamp, equipment_id, company, person))

    def employment_periods(self, token, organization_id, employee):
        if organization_id not in self.organizations(token, manage=True):
            raise PermissionError("Периоды работы ведёт диспетчер организации")
        with self._connection() as conn:
            return [dict(r) for r in conn.execute("""SELECT p.id,p.employer_id,p.hired_on,p.dismissed_on,
                p.revision,r.name AS employer,r.archived FROM shift_employment_periods p
                JOIN shift_references r ON r.id=p.employer_id
                WHERE r.kind='organization' AND r.organization_id=? AND p.employee=?
                ORDER BY p.hired_on DESC,p.id DESC""", (organization_id, employee))]

    def save_employment(self, token, *, organization_id, employee, employer_id, hired_on,
                        dismissed_on="", period_id=None, revision=None):
        user = self._user(token)
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return self._write_employment(conn, user, organization_id=organization_id, employee=employee,
                                          employer_id=employer_id, hired_on=hired_on, dismissed_on=dismissed_on,
                                          period_id=period_id, revision=revision)

    def _write_employment(self, conn, user, *, organization_id, employee, employer_id, hired_on,
                          dismissed_on="", period_id=None, revision=None, new_employee=False, payroll=False):
        if payroll:
            if new_employee or not can_use_payroll(user, organization_id):
                raise PermissionError("Нет доступа к трудоустройству в этой организации")
        elif not _manager(user, organization_id):
            raise PermissionError("Периоды работы ведёт диспетчер организации")
        if not hired_on:
            raise ValueError("Укажите дату приёма в организацию")
        start = _day(hired_on)
        end = _day(dismissed_on) if dismissed_on else ""
        if end and end < start:
            raise ValueError("Дата увольнения не может быть раньше даты приёма")
        if payroll:
            shift_payroll.MonthlyPayroll(self)._name(conn, organization_id, employee, past=period_id is not None)
        elif not new_employee:
            self._employee_name(conn, user, organization_id, employee, previous=employee if period_id else "")
        old = None
        if period_id is not None:
            old = conn.execute("""SELECT p.employer_id,p.hired_on,p.dismissed_on,r.name_key FROM shift_employment_periods p
                JOIN shift_references r ON r.id=p.employer_id
                WHERE p.id=? AND p.employee=? AND p.revision=? AND r.organization_id=?""",
                (period_id, employee, revision, organization_id)).fetchone()
            if not old:
                raise ValueError("Период работы изменён или недоступен. Обновите список.")
        if not conn.execute("""SELECT 1 FROM shift_references WHERE id=? AND organization_id=?
                AND kind='organization' AND (archived=0 OR id=?)""",
                (employer_id, organization_id, old[0] if old else None)).fetchone():
            raise ValueError("Выберите организацию из справочника журнала")
        if conn.execute("""SELECT 1 FROM shift_employment_periods
                WHERE employee=? AND employer_id=? AND id<>?
                AND (?='' OR hired_on<=?) AND (dismissed_on='' OR dismissed_on>=?) LIMIT 1""",
                (employee, employer_id, period_id or 0, end, end, start)).fetchone():
            raise ValueError("Периоды работы в одной организации не должны пересекаться")
        values = (employer_id, start, end, user["username"], datetime.now(timezone.utc).isoformat())
        if old:
            # Only guard dates covered by this period. Rehires and concurrent employers are independent.
            affected = conn.execute("""SELECT id,work_date,waybill_number,organization,
                EXISTS(SELECT 1 FROM shift_crew_rentals l WHERE l.id=shifts.crew_rental_id
                       AND l.employee=? AND l.provider_id=?) AS supplied FROM shifts
                WHERE organization_id=? AND deleted=0 AND status='approved' AND (employee=? OR assigned_employee=?)
                AND work_date>=? AND (?='' OR work_date<=?)
                AND (?<>? OR work_date<? OR (?<>'' AND work_date>?)) ORDER BY work_date,id""",
                (employee, old["employer_id"], organization_id, employee, employee, old["hired_on"], old["dismissed_on"], old["dismissed_on"],
                 employer_id, old["employer_id"], start, end, end))
            for shift in affected:
                if shift["supplied"] or shift["organization"].strip().casefold() == old["name_key"]:
                    raise _employment_conflict(shift)
            conn.execute("""UPDATE shift_employment_periods SET employer_id=?,hired_on=?,dismissed_on=?,
                updated_by=?,updated_at=?,revision=revision+1 WHERE id=?""", (*values, period_id))
            return period_id
        return conn.execute("""INSERT INTO shift_employment_periods
            (employer_id,hired_on,dismissed_on,updated_by,updated_at,employee) VALUES(?,?,?,?,?,?)""",
            (*values, employee)).lastrowid

    def _employee_name(self, conn, user, org, employee, *, previous=""):
        manager = _manager(user, org)
        if employee.startswith("unresolved:"):
            raise ValueError("Уточните фактического исполнителя в комментариях и выберите сотрудника")
        if employee.startswith("staff:"):
            person = conn.execute("SELECT name,archived FROM shift_staff WHERE id=? AND organization_id=?",
                                  (employee, org)).fetchone()
            if manager and person and (not person["archived"] or previous == employee):
                return person["name"]
            raise ValueError("Сотрудник недоступен в организации")
        target = self.auth.get_user(username=employee)
        platform_self = employee == user["username"] and user.get("is_platform_admin")
        if not target or (org not in _org_roles(target) and not platform_self):
            raise ValueError("Сотрудник недоступен в организации")
        if target.get("status") != "active" and not (manager and previous == employee):
            raise ValueError("Нельзя назначить смену отключённому сотруднику")
        return target.get("display_name") or employee

    def qualifications(self, token, organization_id, *, work_date=None):
        user = self._user(token)
        if organization_id not in self.organizations(token):
            raise PermissionError("Организация недоступна")
        with self._connection() as conn:
            people = {}
            for row in conn.execute("""SELECT employee,category FROM shift_staff_categories WHERE organization_id=?
                AND (? OR employee=?)""",(organization_id,_manager(user,organization_id),user["username"])):
                people.setdefault(row["employee"],[]).append(row["category"])
            if work_date:
                for row in conn.execute("""SELECT employee,kind,mark FROM shift_staff_licences WHERE org=? AND
                    (? OR employee=?) AND ? BETWEEN since AND until_day""",
                    (organization_id,_manager(user,organization_id),user["username"],_day(work_date))):
                    people.setdefault(row["employee"],[]).append(row["kind"]+":"+row["mark"])
            return people

    def staff_licences(self,token,organization_id,employee):
        if organization_id not in self.organizations(token,manage=True):
            raise PermissionError("Удостоверения ведёт диспетчер организации")
        with self._connection() as conn:
            docs = {}
            for r in conn.execute("""SELECT l.kind,l.mark,l.since,l.until_day,u.series,u.number
                    FROM shift_staff_licences l LEFT JOIN shift_staff_utm u
                    ON l.kind='tractor' AND u.org=l.org AND u.employee=l.employee
                    WHERE l.org=? AND l.employee=? ORDER BY l.kind,l.mark""", (organization_id, employee)):
                doc = docs.setdefault(r["kind"], dict(marks=[], since=r["since"], until=r["until_day"]))
                doc["marks"].append(r["mark"])
                if r["kind"] == "tractor":
                    doc.update(series=r["series"] or "", number=r["number"] or "")
            return docs

    def assignment_review(self, token, *, organization_id, organization, work_date, query,
                          equipment="", category=""):
        """Explain exclusions without adding people to the selectable roster."""
        org = organization_id
        if org not in self.organizations(token, manage=True):
            raise PermissionError("Проверка доступна диспетчеру организации")
        day = _day(work_date)
        if not organization:
            raise ValueError("Выберите организацию путевого листа")
        needle = query.strip().casefold().replace("ё", "е")
        matches = []
        if len(needle) >= 2:
            matches = [p for p in self.employees(token) if org in p["organization_ids"]
                       and needle in p["display_name"].casefold().replace("ё", "е")]
        result = dict(people=[], more=len(matches) > 5, machine_issue="")
        with self._connection() as conn:
            roster = self._eligible_staff(conn, org, organization, day)
            crew = self._crew(conn, org, organization, equipment, day) if equipment else {}
            ref = conn.execute("""SELECT equipment_category,licence_kind,licence_mark FROM shift_references
                WHERE organization_id=? AND kind='equipment' AND name_key=? AND archived=0""",
                (org, shift_equipment.current_key(conn, org, equipment.casefold()))).fetchone() if equipment else None
            if equipment and not ref:
                result["machine_issue"] = "Техники нет в действующем справочнике."
            elif ref and not all(ref):
                missing = [title for value, title in zip(ref, ("категория техники", "вид удостоверения", "категория прав"))
                           if not value]
                result["machine_issue"] = "Не заполнено: " + ", ".join(missing) + "."
            for person in matches[:5]:
                key = person["username"]
                reasons, notes = [], []
                if person["status"] != "active":
                    reasons.append("Сотрудник в архиве или учётная запись неактивна.")
                if key in crew:
                    notes.append(f"Аренда с экипажем для «{organization}» на выбранной технике.")
                elif roster is not None and key not in roster:
                    employers = sorted({p["employer"] for p in person["employment_periods"]
                                        if p["organization_id"] == org and p["hired_on"] <= day
                                        and (not p["dismissed_on"] or day <= p["dismissed_on"])})
                    reasons.append(f"Нет периода работы в «{organization}» на дату смены."
                                   + (" В карточке: " + ", ".join(employers) + "." if employers else ""))
                categories = {r[0] for r in conn.execute("""SELECT category FROM shift_staff_categories
                    WHERE organization_id=? AND employee=?""", (org, key))}
                if category and category not in categories:
                    reasons.append("Не подходит фильтр «Категория сотрудника».")
                if ref and ref[0] and ref[0] not in categories:
                    reasons.append(f"Нет допуска к технике «{ops.CATEGORIES.get(ref[0], ref[0])}».")
                if equipment:
                    docs = list(conn.execute("""SELECT kind,mark,since,until_day FROM shift_staff_licences
                        WHERE org=? AND employee=?""", (org, key)))
                    if ref and ref[1] and ref[2]:
                        doc = next((d for d in docs if d[0] == ref[1] and d[1] == ref[2]), None)
                        if not doc or not doc[2] <= day <= doc[3]:
                            reasons.append(f"На дату смены нет допуска: {ops.LICENCES[ref[1]]}, категория {ref[2]}.")
                    for kind, title in (("tractor", "УТМ"), ("road", "Водительское удостоверение")):
                        until = max((d[3] for d in docs if d[0] == kind), default="")
                        if until and until < day and (not ref or not ref[1] or ref[1] == kind):
                            notes.append(f"{title} в карточке до {date.fromisoformat(until):%d.%m.%Y}.")
                result["people"].append(dict(employee=key, name=person["display_name"], editable=person["editable"],
                                             reasons=reasons, notes=notes))
        return result

    def set_categories(self, token, organization_id, employee, categories, *, licences=None):
        if organization_id not in self.organizations(token,manage=True):
            raise PermissionError("Допуски указывает диспетчер организации")
        user = self._user(token)
        if not isinstance(categories,list) or any(c not in ops.CATEGORIES for c in categories):
            raise ValueError("Неизвестная категория сотрудника")
        records = ops.licence_rows(licences) if licences is not None else None
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._employee_name(conn,user,organization_id,employee)
            conn.execute("DELETE FROM shift_staff_categories WHERE organization_id=? AND employee=?",(organization_id,employee))
            conn.executemany("INSERT INTO shift_staff_categories VALUES(?,?,?)",[(organization_id,employee,c) for c in set(categories)])
            ops.replace_licences(conn,organization_id,employee,records)

    @staticmethod
    def _check_assignment(conn,org,employee,equipment_key,work_date,strict):
        equipment_key = shift_equipment.current_key(conn, org, equipment_key)
        ref = conn.execute("""SELECT equipment_category,licence_kind,licence_mark FROM shift_references
            WHERE organization_id=? AND kind='equipment' AND name_key=? AND archived=0""",(org,equipment_key)).fetchone()
        if strict and (not ref or not all(ref)):
            raise ValueError("Укажите категорию техники и требуемое удостоверение в справочнике")
        if not ref:
            return
        if ref[0] and not conn.execute("""SELECT 1 FROM shift_staff_categories WHERE organization_id=?
            AND employee=? AND category=?""",(org,employee,ref[0])).fetchone():
            raise ValueError("У сотрудника нет допуска к выбранной категории техники")
        if ref[1] and not conn.execute("""SELECT 1 FROM shift_staff_licences WHERE org=? AND employee=?
            AND kind=? AND mark=? AND ? BETWEEN since AND until_day""",(org,employee,ref[1],ref[2],work_date)).fetchone():
            raise ValueError("На дату смены нет действующего удостоверения с требуемой категорией")

    def _directory(self, user):
        if hasattr(self.auth, "list_employee_organizations"):
            return self.auth.list_employee_organizations()
        return user.get("organizations", [{"id": "default", "name": "Основная организация"}])

    def organization_for(self, user, name, org_id="", old=None):
        # Older journals used arbitrary labels. Preserve the stored scope when editing
        # an unchanged label, even after a new organization adopts the same name.
        if old and name == old["organization"]:
            inferred = old["organization_id"]
        else:
            matches = {row["id"] for row in self._directory(user) if row["name"].casefold() == name.casefold()}
            if len(matches) > 1 and org_id not in matches:
                raise ValueError("Укажите организацию из справочника")
            inferred = org_id if org_id in matches else next(iter(matches), "default")
        if org_id and org_id != inferred:
            raise PermissionError("Выберите название организации из списка")
        if old and old["organization_id"] != inferred:
            raise PermissionError("Смена относится к другой организации")
        if not _shift_access(user, inferred):
            raise PermissionError("Организация недоступна")
        return inferred

    def organizations(self, token, *, manage=False):
        user = self._user(token)
        rows = self._directory(user)
        permitted = _manager if manage else _shift_access
        return {row["id"]: row["name"] for row in rows if permitted(user, row["id"])}

    @staticmethod
    def _row(conn, user, shift_id, revision=None) -> dict:
        row = conn.execute("SELECT * FROM shifts WHERE id=? AND deleted=0", (shift_id,)).fetchone()
        if row is None or not _shift_access(user, row["organization_id"]) or (
                not _manager(user, row["organization_id"]) and row["employee"] != user["username"]):
            raise PermissionError("Смена недоступна")
        if revision is not None and revision != row["revision"]:
            raise ValueError("Смена уже изменена. Обновите журнал и откройте её заново.")
        return dict(row)

    def get(self, token: str, shift_id: int) -> dict:
        user = self._user(token)
        with self._connection() as conn:
            row = self._row(conn, user, shift_id)
            message = self.register_lock(conn, row)
            if message:
                row["register_locked"] = message
            return _journal_row(row)

    @staticmethod
    def register_lock(conn, row, *, approving=False):
        locked = conn.execute("SELECT 1 FROM shift_register_locks WHERE shift_id=?", (row["id"],)).fetchone()
        if (not locked and approving and row["entry_type"] == "vehicle"
                and (json.loads(row["cargo_lines"]) or any(map(shift_time.billable, shift_time.lines(row))))):
            locked = conn.execute("""SELECT 1 FROM shift_waybill_registers WHERE organization_id=?
                AND month=? AND partner=? AND organization=? AND delivery='sent'""",
                (row["organization_id"], row["work_date"][:7], row["partner"], row["organization"])).fetchone()
        if locked:
            return (f'Изменение заблокировано: {_shift_link(row)}. Реестр «{row["partner"]}» за '
                    f'{date.fromisoformat(row["work_date"]):%m.%Y} уже сдан. '
                    'Диспетчеру: «Реестры путевых листов» → «Открыть на исправление».')
        return ""

    @staticmethod
    def _event(conn, shift_id, user, action, reason="", *, waybill_template="", created_at=None):
        row = dict(conn.execute("SELECT * FROM shifts WHERE id=?", (shift_id,)).fetchone())
        conn.execute(
            """INSERT INTO shift_events(shift_id,actor,action,reason,snapshot,created_at,actor_name,waybill_template)
               VALUES(?,?,?,?,?,?,?,?)""",
            (shift_id, user["username"], action, reason, json.dumps(row, ensure_ascii=False),
             created_at or row["updated_at"], user.get("display_name") or user["username"], waybill_template),
        )
        return _journal_row(row)

    def _validate_assignment(self, conn, user, values, *, strict, approving=False):
        # Without a separate customer driver the actual worker fills both roles.
        vehicle = values["entry_type"] == "vehicle"
        org, day = values["organization_id"], values["work_date"]
        manager = _manager(user, org)
        if not vehicle and manager and not values["assigned_employee"]:
            return None
        eligible = self._eligible_staff(conn, org, values["organization"], day)
        key = "assigned_employee" if values["assigned_employee"] else "employee"
        checks = [(key, values["assigned_equipment"] or values["equipment"])]
        rental_id = None
        if (vehicle and manager and eligible is not None and values[key] not in eligible
                and checks[0][1] == values["equipment"]):
            rental_id = self._crew(conn, org, values["organization"], checks[0][1], day).get(values[key])
        if approving and values.get("crew_rental_id") != rental_id:
            raise ValueError("Условия аренды с экипажем изменились. Проверьте назначение в карточке техники.")
        if not manager and (values["assigned_employee"] or values["assigned_equipment"]):
            # Self-service cannot use an existing substitution to bypass its own checks.
            checks.append(("employee", values["equipment"]))
        for field, equipment in checks:
            person = values[field]
            if eligible is not None and person not in eligible and not rental_id:
                if approving:
                    raise ValueError(f'{values[field + "_name"]}: нет периода работы в «{values["organization"]}» '
                                     f'на {day}. Откройте «Периоды работы» в карточке сотрудника.')
                role = "Водитель для заказчика" if vehicle and manager else "Сотрудник"
                raise ValueError(f"{role} не оформлен в выбранной организации на дату смены")
            if approving or field == "assigned_employee":
                self._employee_name(conn, user, org, person)
            if vehicle:
                # Legacy journals without employer directories can contain free-text equipment.
                self._check_assignment(conn, org, person, equipment.casefold(), day,
                                       strict or bool(rental_id) or (approving and eligible is not None))
        return rental_id

    def _prepare_assignment(self, conn, user, values, old, *, strict):
        org = values["organization_id"]
        assigned = values["assigned_employee"]
        # A correction to a waybill number is not a new assignment of a legacy driver.
        changed = any(values[k] != old.get(k) for k in (
            "organization", "work_date", "employee", "assigned_employee", "entry_type", "equipment", "assigned_equipment"
        ))
        if values["employee"].startswith("unresolved:") and not assigned:
            values["crew_rental_id"] = None
        elif changed or (old.get("crew_rental_id") and _manager(user, org)):
            values["crew_rental_id"] = self._validate_assignment(conn, user, values, strict=strict)
        if assigned == old.get("assigned_employee"):
            values["assigned_employee_name"] = old["assigned_employee_name"]
        else:
            values["assigned_employee_name"] = self._employee_name(conn, user, org, assigned) if assigned else ""
        if values["entry_type"] == "attendance" and (values["equipment"] or values["assigned_equipment"]):
            raise ValueError("В табеле явки не указывают технику")
        if values["equipment"]:
            values["equipment_key"] = shift_equipment.stable_key(conn, org, values["equipment"].casefold())
        for key, plate in (("equipment", "registration_number"), ("assigned_equipment", "assigned_registration_number")):
            if old and old[key] == values[key]:
                values[plate] = old[plate]
                continue
            caption = values[key].casefold()
            if caption and shift_equipment.current_key(conn, org, caption) != caption:
                raise ValueError("Карточка техники изменилась. Выберите машину из обновлённого справочника.")
            ref = conn.execute("""SELECT registration_number FROM shift_references WHERE kind='equipment'
                AND organization_id=? AND name_key=? AND archived=0""", (org, caption)).fetchone()
            if key == "assigned_equipment" and values[key] and not ref:
                raise ValueError("Назначенная техника отсутствует в справочнике")
            values[plate] = ref[0] if ref else ""

    @staticmethod
    def _save_references(conn, values, old):
        # A free-text legacy shift must not create an employer with an empty roster.
        for kind in ("equipment", "workplace", "partner"):
            if values[kind] and values[kind] != old.get(kind):
                conn.execute("INSERT OR IGNORE INTO shift_references(organization_id,kind,name,name_key) VALUES(?,?,?,?)",
                             (values["organization_id"], kind, values[kind], values[kind].casefold()))

    @staticmethod
    def _check_exit(conn, values):
        if (values["entry_type"] != "attendance" or shift_time.lines(values) or values["break_minutes"]
                or values["time_from"] or values["time_to"] or json.loads(values["work_lines"])
                or values["trip_count"]):
            raise ValueError("Для выхода без часов укажите явку без техники, времени, работ и рейсов")
        if not shift_payroll.pays_per_shift(conn, values["organization_id"], values["employee"], values["work_date"],
                                            values["equipment"], values["workplace"]):
            raise ValueError("На эту дату сотруднику не назначена оплата за выход. Проверьте должность и способ оплаты")

    def _edit(self, conn, user, old, values):
        if values.get("exit_only"):
            self._check_exit(conn, values)
        shift_payroll.reset_changed_prices(conn, old, values, user["username"])
        if old["status"] != "draft":
            values["status"] = "submitted"
        changed = {key: value for key, value in values.items() if key == "updated_at" or old[key] != value}
        setters = ",".join(f"{key}=?" for key in changed)
        conn.execute(f"UPDATE shifts SET {setters}, revision=revision+1 WHERE id=?", (*changed.values(), old["id"]))
        return self._event(conn, old["id"], user, "edit")

    @staticmethod
    def _insert_shift(conn, values):
        values["created_at"] = values["updated_at"]
        fields = ",".join(values)
        placeholders = ",".join("?" for _ in values)
        return conn.execute(
            f"INSERT INTO shifts({fields}) VALUES({placeholders})", tuple(values.values()),
        ).lastrowid

    def save(self, token: str, data: dict, *, shift_id: int | None = None, revision: int | None = None,
             source_event_id: str = "", require_equipment_category=False, copy_from: tuple[int, int] | None = None) -> dict:
        user = self._user(token)
        return self._write_shift(user, data, shift_id=shift_id, revision=revision, source_event_id=source_event_id,
                                 require_equipment_category=require_equipment_category, copy_from=copy_from)

    def _write_shift(self, user, data, *, shift_id, revision, source_event_id="", require_equipment_category=False,
                     copy_from=None, transaction=None):
        if copy_from is not None and (shift_id is not None or revision is not None or source_event_id):
            raise ValueError("Копия создаётся только как новая смена")
        if source_event_id and (shift_id is not None or len(source_event_id) > 256):
            raise ValueError("Некорректный идентификатор запроса создания смены")
        values = _payload(data)
        employee = str(data.get("employee") or user["username"]).strip().lower()
        try:
            with (nullcontext(transaction) if transaction is not None else self._connection()) as conn:
                if transaction is None:
                    conn.execute("BEGIN IMMEDIATE")
                if source_event_id:
                    previous = conn.execute(
                        "SELECT actor, shift_id FROM shift_create_requests WHERE source_event_id=?", (source_event_id,)
                    ).fetchone()
                    if previous:
                        if previous["actor"] != user["username"]:
                            raise PermissionError("Смена недоступна")
                        return _journal_row(self._row(conn, user, previous["shift_id"]))
                old = {}
                if shift_id is not None:
                    if revision is None:
                        raise ValueError("Не указана версия смены")
                    old = self._row(conn, user, shift_id, revision)
                    if message := self.register_lock(conn, old):
                        raise ValueError(message)
                values["repair_minutes"] = (_minutes(data["repair_hours"]) if "repair_hours" in data
                                            else old.get("repair_minutes", 0))
                if values["work_minutes"] + values["repair_minutes"] + values["break_minutes"] > 1440:
                    raise ValueError("Работа, ремонт и перерывы вместе не могут превышать 24 часа")
                scope = data.get("organization_id", "")
                if scope and _shift_access(user, scope) and conn.execute(
                    """SELECT 1 FROM shift_references WHERE organization_id=? AND kind='organization'
                       AND name_key=?""", (scope, values["organization"].casefold())
                ).fetchone():
                    if old and old["organization_id"] != scope:
                        raise PermissionError("Смена относится к другой организации")
                    org = scope
                else:
                    org = self.organization_for(user, values["organization"], scope, old)
                manager = _manager(user, org)
                if copy_from is not None:
                    source_id, source_revision = copy_from
                    source = self._row(conn, user, source_id, source_revision)
                    if not manager or source["organization_id"] != org:
                        raise PermissionError("Копирование доступно диспетчеру в пределах одного журнала")
                    if values["entry_type"] == "vehicle":
                        issue = copy_number_issue(source, values["work_date"], values["waybill_number"])
                        if issue:
                            raise ValueError(issue)
                        if values["waybill_number"]:
                            same_day = conn.execute("""SELECT id, organization, waybill_number FROM shifts
                                WHERE organization_id=? AND deleted=0 AND work_date=? AND waybill_number<>''""",
                                (org, values["work_date"]))
                            for entry in same_day:
                                if (entry["organization"].casefold() == values["organization"].casefold()
                                        and entry["waybill_number"].casefold() == values["waybill_number"].casefold()):
                                    raise ValueError(f'На эту дату путевой с таким номером уже есть в смене №{entry["id"]}. '
                                                     'Измените номер или дату.')
                if not manager and employee != user["username"]:
                    raise PermissionError("Нельзя создавать смены другого сотрудника")
                if data.get("pending_driver") is True:
                    if not manager or values["entry_type"] != "vehicle" or (old and old["status"] != "draft"):
                        raise ValueError("Без исполнителя можно сохранить только черновик путевого")
                    if old and not old["employee"].startswith("unresolved:"):
                        raise ValueError("Выберите фактического исполнителя")
                    employee = old["employee"] if old else "unresolved:" + uuid4().hex
                    name = old["employee_name"] if old else "Уточнить исполнителя"
                else:
                    name = self._employee_name(conn, user, org, employee, previous=old.get("employee"))
                values.update(organization_id=org, employee=employee, employee_name=name,
                              updated_at=datetime.now(timezone.utc).isoformat(), status="draft" if manager else "submitted")
                for key in ("assigned_employee", "assigned_equipment"):
                    value = str(data.get(key, old.get(key)) or "").strip()
                    if not manager and value != old.get(key, ""):
                        raise PermissionError("Назначение изменяет диспетчер")
                    values[key] = value
                self._prepare_assignment(conn, user, values, old, strict=require_equipment_category or copy_from is not None)
                if transaction is not None:
                    values.update({k: data[k] for k in shift_meters.FIELDS})
                elif old and old["equipment"] != values["equipment"] and old["meter_start"]:
                    raise ValueError("У смены есть моточасы. Измените технику и показания в таблице черновиков.")
                values["time_from"], values["time_to"] = ops.shift_times(
                    data.get("time_from",old.get("time_from")), data.get("time_to",old.get("time_to")))
                if copy_from is not None:
                    # Check again under BEGIN IMMEDIATE. The source and concurrent copies count too.
                    probe = dict(values, id=None)
                    matches = {}
                    ops.conflicts(conn, [probe], *_scope_sql(user, management=True), matches=matches)
                    if matches:
                        raise ValueError(f'Копия пересекается со сменой №{min(matches)}: {probe["conflict"]}. '
                                         'Проверьте дату, номер смены и время.')
                values["time_lines"] = shift_time.prepare(conn, values, old, data.get("extra_minutes"))
                exit_only = data.get("exit_only", bool(old.get("exit_only")))
                if type(exit_only) is not bool:
                    raise ValueError("Проверьте признак выхода без часов")
                if not manager and (exit_only or old.get("exit_only")):
                    raise PermissionError("Выходы без учёта часов оформляет диспетчер")
                values["exit_only"] = int(exit_only)
                if values["entry_type"] == "attendance" and not exit_only and not shift_time.lines(values):
                    raise ValueError("Укажите фактически отработанные часы")
                values["work_lines"] = ops.price_lines(conn, values, old, data.get("work_lines", json.loads(old.get("work_lines","[]"))))
                count = data.get("trip_count", old.get("trip_count", 0))
                values["trip_count"] = 0 if count in (None, "", 0, "0") else int(
                    ops.number(count, 0, 9999999, "Укажите целое количество рейсов от 0 до 9 999 999"))
                if values["trip_count"]:
                    if values["entry_type"] != "vehicle":
                        raise ValueError("Рейсы можно указать только в смене с техникой")
                    if ops.trips_in_lines(json.loads(values["work_lines"])):
                        raise ValueError("Рейсы уже указаны в выполненных работах. Оставьте одно количество.")
                old_cargo = json.loads(old.get("cargo_lines", "[]"))
                cargo = ops.cargo_notes(data["cargo"]) if "cargo" in data else old_cargo
                if cargo != old_cargo and not manager:
                    raise PermissionError("Накладные меняет диспетчер")
                if cargo and (values["trip_count"] != len(cargo) or values["entry_type"] != "vehicle"):
                    raise ValueError("Техника и количество рейсов должны соответствовать накладным")
                if cargo and json.loads(values["work_lines"]):
                    raise ValueError("Для перевозки по ТН используется тариф за рейс, без дублирующих работ")
                values["cargo_lines"] = json.dumps(cargo, ensure_ascii=False) if "cargo" in data else old.get("cargo_lines", "[]")
                values["workplace_parts"] = shift_workplaces.prepare(
                    conn, values, old, data.get("workplace_parts", json.loads(old.get("workplace_parts", "[]"))),
                    manager=manager)
                if manager:
                    self._save_references(conn, values, old)
                if shift_id is not None:
                    return self._edit(conn, user, old, values)
                if exit_only:
                    self._check_exit(conn, values)
                shift_id = self._insert_shift(conn, values)
                if source_event_id:
                    conn.execute("INSERT INTO shift_create_requests(source_event_id, actor, shift_id) VALUES(?,?,?)",
                                 (source_event_id, user["username"], shift_id))
                reason = f"Копия смены №{copy_from[0]}" if copy_from is not None else ""
                return self._event(conn, shift_id, user, "create", reason)
        except sqlite3.IntegrityError:
            raise ValueError("Для сотрудника, даты, номера смены и техники уже существует запись") from None

    def grid_drafts(self, token, selections):
        user = self._user(token)
        with self._connection() as conn:
            rows = self._batch_rows(conn, user, selections)
            for row in rows:
                self._grid_editable(row)
                manual = shift_meters.overrides(conn, row["organization_id"], row["id"])
                if manual:
                    row.update(manual, meter_locked=True)
            return [_journal_row(row) for row in rows]

    def grid_previous(self, token, org, queries, exclude):
        if org not in self.organizations(token, manage=True):
            raise PermissionError("Табличный ввод доступен диспетчеру журнала")
        if not isinstance(queries, list) or len(queries) > shift_grid.MAX_ROWS:
            raise ValueError("Слишком много запросов показаний")
        with self._connection() as conn:
            conn.execute("BEGIN")
            return [shift_meters.previous(conn, org, q["equipment"], _day(q["day"]), q["shift"], exclude)
                    for q in queries]

    @staticmethod
    def _grid_editable(row):
        if row["entry_type"] != "vehicle" or row["status"] != "draft":
            raise ValueError(f'Смена №{row["id"]}: выберите только черновики с техникой')

    def save_grid(self, token, organization_id, rows):
        """A grid submission and its audit events either all commit or all roll back."""
        user = self._user(token)
        org = organization_id
        directories = self.organizations(token, manage=True)
        if org not in directories or not _manager(user, org):
            raise PermissionError("Табличный ввод доступен диспетчеру журнала")
        if not isinstance(rows, list) or not 1 <= len(rows) <= shift_grid.MAX_ROWS:
            raise ValueError(f"Заполните от 1 до {shift_grid.MAX_ROWS} строк")
        issues, positions, changed, check_time, check_number = {}, {}, [], [], set()
        seen, carry, prepared = set(), [], []
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            references = {k: set() for k in shift_grid.DIRECTORIES}
            for kind, name in conn.execute("""SELECT kind,name FROM shift_references
                    WHERE organization_id=? AND archived=0""", (org,)):
                references[kind].add(name)
            if not references["organization"]:
                references["organization"].add(directories[org])
            for i, line in enumerate(rows, 1):
                if not isinstance(line, dict):
                    raise ValueError("Некорректная строка таблицы")
                position = line.get("position", i)
                if type(position) is not int or not 1 <= position <= shift_grid.MAX_ROWS or position in seen:
                    raise ValueError("Некорректный номер строки")
                seen.add(position)
                try:
                    key, revision = line.get("id"), line.get("revision")
                    old = {}
                    if key is not None:
                        _shift_versions([(key, revision)])
                        old = self._row(conn, user, key, revision)
                        if old["organization_id"] != org:
                            raise PermissionError("Выберите смены одного журнала")
                        self._grid_editable(old)
                        if message := self.register_lock(conn, old):
                            raise ValueError(message)
                        if key in positions:
                            raise ValueError("Смена уже есть в таблице")
                        positions[key] = position
                    manual = shift_meters.overrides(conn, org, key) if old else {}
                    if manual:
                        if any(line.get(k, manual.get(k, old[k])) != manual.get(k, old[k]) for k in shift_meters.FIELDS):
                            raise ValueError("Показания введены в бланке. Исправьте их в самом путевом листе.")
                        if line.get("equipment") != old["equipment"]:
                            raise ValueError("Сначала проверьте показания в оформленном путевом листе")
                        line = dict(line, **{k: old[k] for k in shift_meters.FIELDS})
                    values = shift_grid.normalize(line, org, old, references)
                    prepared.append((position, old, values, line.get("carry") and not manual))
                except ValueError as exc:
                    issues[position] = str(exc)
            if issues:
                raise shift_grid.GridIssues(issues)

            # SQLite checks the unique time slot immediately, even during a swap.
            # Release only the moving drafts' lookup keys inside this transaction.
            # _edit rewrites them from the actual equipment before recording events.
            if len(prepared) > 1:
                for _, old, values, _ in prepared:
                    if old and any(old[k] != values[k] for k in ("work_date", "shift_number", "employee", "equipment")):
                        conn.execute("UPDATE shifts SET equipment_key=? WHERE id=?", (uuid4().hex, old["id"]))
            for position, old, values, auto_start in prepared:
                try:
                    key, revision = old.get("id"), old.get("revision")
                    result = self._write_shift(user, values, shift_id=key, revision=revision,
                                               require_equipment_category=True, transaction=conn)
                    changed.append(result)
                    if auto_start:
                        carry.append(result)
                    positions[result["id"]] = position
                    if any(old.get(k) != result[k] for k in ("organization", "work_date", "waybill_number")):
                        check_number.add(result["id"])
                    if any(old.get(k) != result[k] for k in ("work_date", "shift_number", "employee", "equipment",
                                                              "time_from", "time_to")):
                        check_time.append(result)
                except ValueError as exc:
                    issues[position] = str(exc)
            # Inspect the final grid, not the intermediate state between edits.
            for row in carry:
                before = shift_meters.previous(conn, org, row["equipment"], row["work_date"], row["shift_number"])
                if not before or before["end"] != row["meter_start"]:
                    issues[positions[row["id"]]] = "Изменились предыдущие показания. Проверьте начало смены."
            if check_number:
                days = list({r["work_date"] for r in changed if r["id"] in check_number})
                by_number = {}
                for r in conn.execute("""SELECT id,work_date,organization,waybill_number FROM shifts
                        WHERE organization_id=? AND deleted=0 AND waybill_number<>''
                        AND work_date IN (SELECT value FROM json_each(?))""", (org, json.dumps(days))):
                    group = (r["work_date"], r["organization"].casefold(), r["waybill_number"].casefold())
                    by_number.setdefault(group, []).append(r["id"])
                for ids in by_number.values():
                    if len(ids) > 1:
                        for key in check_number.intersection(ids):
                            other = next(k for k in ids if k != key)
                            where = f"строке {positions[other]}" if other in positions else f"смене №{other}"
                            issues[positions[key]] = f"Такой путевой на эту дату уже есть в {where}"
            overlaps = {}
            ops.conflicts(conn, check_time, *_scope_sql(user, management=True), matches=overlaps)
            for other, matches in overlaps.items():
                where = f"строкой {positions[other]}" if other in positions else f"сменой №{other}"
                for key, fields in matches.items():
                    issues.setdefault(positions[key], f"Пересечение со {where}: {', '.join(sorted(fields))}")
            if issues:
                raise shift_grid.GridIssues(issues)
        return len(changed)

    def transition(self, token: str, shift_id: int, revision: int, status: str, reason: str = "") -> dict:
        return self.transition_many(token, [(shift_id, revision)], status, reason)[0]

    def transition_many(self, token: str, selections: list[tuple[int, int]], status: str, reason: str = "") -> list[dict]:
        """A page of selected shifts is one decision, including its audit trail."""
        user = self._user(token)
        versions = _shift_versions(selections)
        reason = str(reason).strip()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            results = []
            for shift_id, revision in versions.items():
                try:
                    row = self._row(conn, user, shift_id, revision)
                    if not _manager(user, row["organization_id"]) or status not in STATUS_LABELS or row["status"] == status:
                        raise PermissionError("Этот переход статуса недоступен")
                    if message := self.register_lock(conn, row, approving=status == "approved"):
                        raise ValueError(message)
                    if status != "draft" and row["employee"].startswith("unresolved:"):
                        raise ValueError("Не определён фактический исполнитель. Проверьте комментарий и выберите сотрудника.")
                    if status == "approved":
                        self._validate_assignment(conn, user, row, strict=False, approving=True)
                    has_cargo = row["trip_count"] > 0 and bool(json.loads(row["cargo_lines"]))
                    if status in {"submitted", "approved"} and row["exit_only"]:
                        self._check_exit(conn, row)
                    elif status in {"submitted", "approved"} and not shift_time.lines(row) and not has_cargo:
                        raise ValueError("Перед отправкой на проверку укажите отработанные часы")
                    if len(reason) > 2000 or (row["status"] == "approved" and not reason):
                        raise ValueError("Укажите причину исправления (до 2000 символов)")
                except ValueError as exc:
                    if len(selections) == 1:
                        raise
                    raise ValueError(f"Смена №{shift_id}: {exc}. Статусы не изменены.") from exc
                conn.execute(
                    "UPDATE shifts SET status=?, revision=revision+1, updated_at=? WHERE id=?",
                    (status, datetime.now(timezone.utc).isoformat(), shift_id),
                )
                results.append(self._event(conn, shift_id, user, status, reason))
            return results

    def _batch_rows(self, conn, user, selections):
        rows = []
        for shift_id, revision in _shift_versions(selections).items():
            try:
                row = self._row(conn, user, shift_id, revision)
            except ValueError as exc:
                raise ValueError(f"Смена №{shift_id} уже изменена. Обновите журнал и повторите выбор.") from exc
            if not _manager(user, row["organization_id"]):
                raise PermissionError("Изменение выбранных смен доступно диспетчеру")
            if message := self.register_lock(conn, row):
                raise ValueError(message)
            rows.append(row)
        if len({row["organization_id"] for row in rows}) != 1:
            raise ValueError("Выберите смены одной организации журнала")
        return rows

    def batch_edit(self, token: str, selections: list[tuple[int, int]], changes: dict) -> list[dict]:
        """Apply one patch to the selected shifts, preserving stored work, time and cargo snapshots."""
        user = self._user(token)
        if not isinstance(changes, dict) or not changes or changes.keys() - {"partner", "workplace", "employee", "equipment"}:
            raise ValueError("Выберите поля для изменения: контрагент, объект, сотрудник или техника")
        if any(not isinstance(value, str) or not 1 <= len(value.strip()) <= 200 for value in changes.values()):
            raise ValueError("Укажите новые значения выбранных полей (до 200 символов)")
        patch = {key: value.strip() for key, value in changes.items()}
        if "employee" in patch:
            patch["employee"] = patch["employee"].lower()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            results = []
            for old in self._batch_rows(conn, user, selections):
                if all(old[key] == value for key, value in patch.items()):
                    continue
                values = {**old, **patch, "updated_at": datetime.now(timezone.utc).isoformat()}
                try:
                    if values["workplace"] != old["workplace"] and old["workplace_parts"] != "[]":
                        raise ValueError("Измените распределение часов по объектам в карточке смены")
                    if values["employee"] != old["employee"]:
                        values["employee_name"] = self._employee_name(
                            conn, user, old["organization_id"], values["employee"])
                    if values["equipment"] != old["equipment"]:
                        if old["meter_start"] or shift_meters.overrides(conn, old["organization_id"], old["id"]):
                            raise ValueError("Сначала проверьте моточасы при смене техники в таблице черновиков")
                        values["equipment_key"] = values["equipment"].casefold()
                    self._prepare_assignment(conn, user, values, old, strict=True)
                    if any(values[key] != old[key] for key in ("equipment", "workplace")):
                        # The new context must accept the existing work lines. Never silently reprice them.
                        ops.price_lines(conn, values, old, json.loads(old["work_lines"]))
                    self._save_references(conn, values, old)
                    results.append(self._edit(conn, user, old, values))
                except ValueError as exc:
                    raise ValueError(f"Смена №{old['id']}: {exc}. Изменения не сохранены.") from exc
                except sqlite3.IntegrityError as exc:
                    if str(exc) == "shift_register_locked":
                        raise
                    raise ValueError(f"Смена №{old['id']}: у сотрудника уже есть такая смена на этой технике. "
                                     "Изменения не сохранены.") from None
            return results

    def delete(self, token: str, shift_id: int, revision: int) -> None:
        self.batch_delete(token, [(shift_id, revision)])

    def batch_delete(self, token: str, selections: list[tuple[int, int]]) -> list[dict]:
        user = self._user(token)
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            results = []
            now = datetime.now(timezone.utc).isoformat()
            for row in self._batch_rows(conn, user, selections):
                conn.execute(
                    "UPDATE shifts SET deleted=1, revision=revision+1, updated_at=? WHERE id=?", (now, row["id"]),
                )
                results.append(self._event(conn, row["id"], user, "delete"))
            return results

    def _comment_target(self, conn, user, org, kind, key):
        # Never route a private thread through the public shift snapshot or its history.
        if not _manager(user, org):
            raise PermissionError("Комментарии доступны только диспетчеру и администратору организации")
        allowed = False
        if kind in REFERENCE_LABELS and type(key) is int:
            allowed = conn.execute("SELECT 1 FROM shift_references WHERE organization_id=? AND kind=? AND id=?",
                                   (org, kind, key)).fetchone()
        elif kind == "employee" and isinstance(key, str) and key:
            if key.startswith("staff:"):
                allowed = conn.execute("SELECT 1 FROM shift_staff WHERE organization_id=? AND id=?",
                                       (org, key)).fetchone()
            else:
                person = self.auth.get_user(username=key)
                allowed = person and org in _org_roles(person)
        elif kind == "shift" and type(key) is int:
            allowed = self._row(conn, user, key)["organization_id"] == org
        elif kind == "waybill" and isinstance(key, tuple) and len(key) == 2:
            from .waybill_documents import _template_name
            shift_id, template = key
            if type(shift_id) is int and isinstance(template, str):
                row = self._row(conn, user, shift_id)
                allowed = (row["organization_id"] == org and row["entry_type"] == "vehicle"
                           and _template_name(conn, org, template))
        elif kind == "register" and isinstance(key, tuple) and len(key) == 2:
            from .waybill_registers import WaybillRegisters
            month, partner = key
            if isinstance(month, str) and isinstance(partner, str):
                allowed = partner in WaybillRegisters._partners(conn, org, month, include_pending=True)
        if not allowed:
            raise PermissionError("Карточка недоступна в этой организации")
        return json.dumps(key, ensure_ascii=False, separators=(",", ":"))

    def comments(self, token, org, kind, key, *, before=None):
        user = self._user(token)
        with self._connection() as conn:
            conn.execute("BEGIN")
            target = self._comment_target(conn, user, org, kind, key)
            rows = conn.execute("""SELECT id,author,author_name,created_at,body FROM shift_comments
                WHERE organization_id=? AND kind=? AND target=? AND id<?
                ORDER BY id DESC LIMIT 51""", (org, kind, target, before if before is not None else 2**63-1)).fetchall()
            return {"items": [dict(row) for row in rows[:50]], "more": len(rows) > 50}

    def add_comment(self, token, org, kind, key, body):
        user = self._user(token)
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            target = self._comment_target(conn, user, org, kind, key)
            body = body.strip() if isinstance(body, str) else ""
            if not body or len(body) > 4000 or "\x00" in body:
                raise ValueError("Введите комментарий от 1 до 4000 символов")
            return conn.execute("""INSERT INTO shift_comments
                (organization_id,kind,target,author,author_name,created_at,body) VALUES(?,?,?,?,?,?,?)""",
                (org, kind, target, user["username"], user.get("display_name") or user["username"],
                 datetime.now(timezone.utc).isoformat(), body)).lastrowid

    def _resolve_legacy_authors(self, events):
        names = {}
        for event in events:
            if not event["actor_name"]:
                login = event["actor"]
                if login not in names:
                    profile = self.auth.get_user(username=login) or {}
                    names[login] = profile.get("display_name") or login
                event["actor_name"] = names[login]

    def history(self, token: str, shift_id: int) -> list[dict]:
        user = self._user(token)
        with self._connection() as conn:
            row = conn.execute("SELECT employee, organization_id, deleted FROM shifts WHERE id=?", (shift_id,)).fetchone()
            if not row or not _manager(user, row["organization_id"]):
                self._row(conn, user, shift_id)
            events = [dict(row) for row in conn.execute(
                """SELECT actor,actor_name,waybill_template,action,reason,snapshot,created_at
                   FROM shift_events WHERE shift_id=? ORDER BY id""",
                (shift_id,),
            )]
            previous = {}
            visible = []
            for event in events:
                snapshot = _journal_row(json.loads(event["snapshot"]))
                if not _manager(user, row["organization_id"]) and snapshot.get("employee") != user["username"]:
                    previous = {}
                    continue
                event["snapshot"] = json.dumps(snapshot, ensure_ascii=False)
                event["changes"] = {key: [previous.get(key), snapshot.get(key)] for key in AUDIT_FIELDS
                                    if previous.get(key) != snapshot.get(key)}
                previous = snapshot
                visible.append(event)
            self._resolve_legacy_authors(visible)
            return visible

    def _audit_scope(self, token: str):
        user = self._user(token)
        if not can_manage_shifts(user):
            raise PermissionError("История всех путевых доступна диспетчеру")
        scope, params = _scope_sql(user, management=True)
        return "FROM shift_events e JOIN shifts s ON s.id=e.shift_id WHERE (" + scope + ")", params

    def audit_index(self, token: str) -> list[dict]:
        """Only list fields. The pair of snapshots is read on demand for one event."""
        joined, params = self._audit_scope(token)
        with self._connection() as conn:
            rows = [dict(row) for row in conn.execute(
                "SELECT e.id,e.shift_id,e.action,e.actor,e.actor_name,e.created_at " + joined + " ORDER BY e.id DESC",
                params,
            )]
        self._resolve_legacy_authors(rows)
        return rows

    def audit_event(self, token: str, event_id: int) -> dict:
        if type(event_id) is not int or not 0 < event_id < 2**63:
            raise ValueError("Некорректный номер события")
        page = self.audit(token, limit=1, event_id=event_id)
        if not page["rows"]:
            raise PermissionError("Событие недоступно")
        return page["rows"][0]

    def audit(self, token: str, *, offset: int = 0, limit: int = 50, event_id: int | None = None) -> dict:
        joined, params = self._audit_scope(token)
        if offset < 0 or not 1 <= limit <= 100:
            raise ValueError("Некорректная страница истории")
        if event_id is not None:
            joined += " AND e.id=?"
            params = [*params, event_id]
        with self._connection() as conn:
            conn.execute("BEGIN")
            total = conn.execute("SELECT count(*) " + joined, params).fetchone()[0]
            rows = [dict(row) for row in conn.execute("""
                SELECT e.*, (SELECT p.snapshot FROM shift_events p
                  WHERE p.shift_id=e.shift_id AND p.id<e.id ORDER BY p.id DESC LIMIT 1) AS previous
            """ + joined + " ORDER BY e.id DESC LIMIT ? OFFSET ?", (*params, limit, offset))]
            for row in rows:
                before = _journal_row(json.loads(row.pop("previous") or "{}"))
                after = _journal_row(json.loads(row["snapshot"]))
                row["snapshot"] = json.dumps(after, ensure_ascii=False)
                row["changes"] = {key: [before.get(key), after.get(key)] for key in AUDIT_FIELDS
                                  if before.get(key) != after.get(key)}
            self._resolve_legacy_authors(rows)
            return {"count": total, "rows": rows}

    def references(self, token: str, *, archived: bool = False) -> list[dict]:
        user = self._user(token)
        if archived and not can_manage_shifts(user):
            raise PermissionError("Недостаточно прав")
        with self._connection() as conn:
            permitted = _manager if archived else _shift_access
            keys = [key for key in _org_roles(user) if permitted(user, key)]
            rows = [dict(row) for row in conn.execute("""SELECT * FROM shift_references
                WHERE (archived=0 OR ?) AND (? OR organization_id IN (SELECT value FROM json_each(?)))
                ORDER BY kind,name""", (int(archived), bool(user.get("is_platform_admin")), json.dumps(keys)))]
            equipment = {r["id"]: r for r in rows if r["kind"] == "equipment" and _manager(user, r["organization_id"])}
            if equipment:
                for mid, name in conn.execute("""SELECT equipment_id,name FROM shift_equipment_names
                        WHERE equipment_id IN (SELECT value FROM json_each(?))""", (json.dumps(list(equipment)),)):
                    equipment[mid].setdefault("former_names", []).append(name)
                for item in conn.execute("""SELECT l.equipment_id,l.company_id,l.employee,c.name AS company,c.archived,
                        p.name AS provider
                        FROM shift_crew_rentals l JOIN shift_references c ON c.id=l.company_id
                        LEFT JOIN shift_references p ON p.id=l.provider_id
                        WHERE l.closed_at='' AND l.equipment_id IN (SELECT value FROM json_each(?)) ORDER BY l.id""",
                        (json.dumps(list(equipment)),)):
                    equipment[item["equipment_id"]].setdefault("crew_rentals", []).append(dict(item))
            return rows

    def _driver_group_access(self, token, org):
        user = self.auth.get_user_by_session(token)
        if (not user or user.get("status") != "active" or user.get("must_change_password")
                or not (_manager(user, org) or can_use_payroll(user, org))
                or org not in {r["id"] for r in self._directory(user)}):
            raise PermissionError("Нет доступа к должностям этой организации")
        return user

    def driver_groups(self, token, org, *, terms_on=None):
        user = self._driver_group_access(token, org)
        with self._connection() as conn:
            conn.execute("BEGIN")
            directory = dg.groups(conn, org)
            if terms_on is not None and can_use_payroll(user, org):
                history = dg.terms_history(conn, [org], _day(terms_on))
                for key, row in directory.items():
                    row["terms"] = dg.terms_at(history, key, terms_on)
            return sorted(directory.values(), key=lambda r: (r["archived"], r["name"].casefold()))

    def save_driver_group(self, token, org, name, *, group_id=None, revision=None, archived=False, title=None, terms=None):
        user = self._driver_group_access(token, org)
        if terms is not None and not can_use_payroll(user, org):
            raise PermissionError("Условия оплаты по должности доступны ответственному за зарплату")
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return dg.save_group(conn, org, user["username"], name, group_id=group_id,
                                 revision=revision, archived=archived, title=title, terms=terms)

    def driver_group_roster(self, token, org, since):
        """Suggest from existing qualifications. Only an explicit confirmation changes a job."""
        user = self._driver_group_access(token, org)
        since = _day(since)
        people = {u["username"]: u.get("display_name") or u["username"] for u in self.auth.list_users()
                  if org in _org_roles(u) and u["status"] == "active"}
        with self._connection() as conn:
            conn.execute("BEGIN")
            people.update(conn.execute("SELECT id,name FROM shift_staff WHERE organization_id=? AND archived=0", (org,)))
            if can_use_payroll(user, org):
                for employee, item in shift_payroll.MonthlyPayroll._names(conn, org).items():
                    if employee in people and item["name"]:
                        people[employee] = item["name"]
            cats = {}
            for key, category in conn.execute("""SELECT employee,category FROM shift_staff_categories
                    WHERE organization_id=? ORDER BY category""", (org,)):
                cats.setdefault(key, []).append(category)
            roster = dg.Roster(conn, [org], since)
            directory = dg.groups(conn, org)
            hints = {r["employee"]: r for r in conn.execute(
                "SELECT * FROM shift_driver_suggestions WHERE org=?", (org,))}
            result = []
            for key, name in sorted(people.items(), key=lambda p: p[1].casefold()):
                group_id, start = roster.at(org, key, since)
                categories = cats.get(key, [])
                matches = [f"{org}:{c}" for c in categories if c in dg.DEFAULTS]
                suggestion = matches[0] if not group_id and len(matches) == 1 else ""
                review = len(matches) > 1 or "truck" in categories or bool(matches and hints)
                source = "Категория сотрудника" if suggestion else "Несколько категорий" if matches else ""
                if key in hints:
                    hint = hints[key]
                    suggestion = hint["group_id"]
                    source = hint["source"]
                    review = bool(hint["review"] or (matches and suggestion not in matches))
                origin = "Документы" if key in hints else "Категории" if matches else ""
                if group_id:
                    suggestion, source, review = "", "", False
                if suggestion and (suggestion not in directory or directory[suggestion]["archived"]):
                    suggestion = ""
                    source, review = "Должность в архиве", True
                result.append(dict(employee=key, name=name, since=start, driver_group=group_id,
                                   categories=", ".join(ops.CATEGORIES.get(c, c) for c in categories),
                                   suggestion=suggestion, source=source, review=review, origin=origin if not group_id else ""))
            return result

    def set_driver_group(self, token, org, employee, driver_group, since, *, previous=""):
        return self.set_driver_groups(token, org, since, [(employee, driver_group, previous)])

    def set_driver_groups(self, token, org, since, assignments):
        user = self._driver_group_access(token, org)
        since = _day(since)
        if not isinstance(assignments, (list, tuple)) or not assignments:
            raise ValueError("Отметьте сотрудников")
        seen = set()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for item in assignments:
                if (not isinstance(item, (list, tuple)) or len(item) != 3
                        or not all(isinstance(v, str) for v in item) or item[0] in seen):
                    raise ValueError("Проверьте список сотрудников и должностей")
                employee, group_id, previous = item
                seen.add(employee)
                if _manager(user, org):
                    self._employee_name(conn, user, org, employee)
                else:
                    shift_payroll.MonthlyPayroll(self)._name(conn, org, employee)
                dg.assign(conn, org, user["username"], employee, group_id, since, previous)
        return len(seen)

    def employees(self, token: str) -> list[dict]:
        user = self._user(token)
        if not can_manage_shifts(user):
            raise PermissionError("Сотрудниками управляет диспетчер")
        result = []
        orgs = [o["id"] for o in self._directory(user) if _manager(user, o["id"])]
        for employee in self.auth.list_users(hire_date_orgs=orgs):
            memberships = _org_roles(employee)
            managed = [key for key in memberships if _manager(user, key)]
            if not managed:
                continue
            editable = (employee["status"] != "pending" and user_roles(employee) == {"driver"}
                        and len(managed) == len(memberships)
                        and all(set(roles) == {"driver"} for roles in memberships.values()))
            result.append({"username": employee["username"], "display_name": employee.get("display_name") or employee["username"],
                           "hire_dates": employee.get("hire_dates", {}),
                           "status": employee["status"], "editable": editable, "organization_ids": managed})
        with self._connection() as conn:
            for person in conn.execute("SELECT * FROM shift_staff ORDER BY name"):
                if _manager(user, person["organization_id"]):
                    result.append(dict(username=person["id"], display_name=person["name"], offline=True,
                                       status="blocked" if person["archived"] else "active", editable=True,
                                       hire_dates={person["organization_id"]: person["hire_date"]} if person["hire_date"] else {},
                                       organization_ids=[person["organization_id"]]))
            cats = {}
            for item in conn.execute("SELECT * FROM shift_staff_categories"):
                cats.setdefault((item["organization_id"],item["employee"]), []).append(item["category"])
            periods = {}
            for item in conn.execute("""SELECT p.employee, r.organization_id, r.name AS employer, p.hired_on, p.dismissed_on
                    FROM shift_employment_periods p JOIN shift_references r ON r.id=p.employer_id
                    WHERE r.organization_id IN (SELECT value FROM json_each(?))
                    ORDER BY p.hired_on DESC,p.id DESC""", (json.dumps(orgs),)):
                periods.setdefault((item["organization_id"], item["employee"]), []).append(dict(item))
            today = date.today().isoformat()
            roster = dg.Roster(conn, orgs, today)
            for person in result:
                org = person["organization_ids"][0]
                person["driver_groups"] = {}
                for scope in person["organization_ids"]:
                    group_id, start = roster.at(scope, person["username"], today)
                    if group_id:
                        person["driver_groups"][scope] = dict(id=group_id, name=roster.names[group_id], since=start)
                person["categories"] = cats.get((org, person["username"]), [])
                person["hire_date"] = person["hire_dates"].get(org, "")
                person["employment_periods"] = [p for key in person["organization_ids"]
                                                for p in periods.get((key, person["username"]), ())]
        return result

    def save_employee(self, token: str, *, offline=False, categories=None, licences=None, hire_date=None,
                      employer_id=None, pay_day=None, previous_day=0, driver_group=None,
                      driver_group_since=None, driver_group_previous="", **data) -> str:
        user = self._user(token)
        org = data.get("organization_id", "default")
        if categories is not None and (not isinstance(categories,list) or any(c not in ops.CATEGORIES for c in categories)):
            raise ValueError("Неизвестная категория сотрудника")
        records = ops.licence_rows(licences) if licences is not None else None
        hired = normalize_hire_date(hire_date) if hire_date is not None else None

        def check_hire(conn, key):
            if not hired or data.get("create"):
                return
            if not _manager(user, org):
                raise PermissionError("Сотрудниками управляет диспетчер организации")
            if offline:
                row = conn.execute("SELECT hire_date FROM shift_staff WHERE id=? AND organization_id=?",
                                   (key, org)).fetchone()
                previous = row[0] if row else ""
            else:
                previous = next((p["hire_dates"].get(org, "") for p in self.auth.list_users(hire_date_orgs=[org])
                                 if p["username"] == key), "")
            if previous == hired:
                return
            shift = conn.execute("""SELECT id,work_date,waybill_number,organization FROM shifts
                WHERE organization_id=? AND deleted=0 AND status='approved' AND (employee=? OR assigned_employee=?)
                AND work_date<? ORDER BY work_date,id LIMIT 1""", (org, key, key, hired)).fetchone()
            if shift:
                raise _employment_conflict(shift)

        def save_details(conn, key):
            if driver_group is not None:
                if not _manager(user, org):
                    raise PermissionError("Нет доступа к должностям этой организации")
                dg.assign(conn, org, user["username"], key, driver_group,
                          _day(driver_group_since), driver_group_previous)
            if pay_day is not None:
                shift_payroll.save_day(conn, user, org, key, pay_day, previous_day)
            if employer_id is not None:
                # Check inside the same write transaction as the card, including stale open forms.
                if not data.get("create") and conn.execute("""
                    SELECT 1 FROM shift_employment_periods p JOIN shift_references r ON r.id=p.employer_id
                    WHERE p.employee=? AND r.organization_id=? LIMIT 1""", (key, org)
                ).fetchone():
                    raise ValueError("Для изменения места работы откройте «Периоды работы»")
                self._write_employment(conn, user, organization_id=org, employee=key, employer_id=employer_id,
                                       hired_on=hired, new_employee=bool(data.get("create")))
            ops.replace_licences(conn,org,key,records)
            if categories is not None:
                conn.execute("DELETE FROM shift_staff_categories WHERE organization_id=? AND employee=?", (org,key))
                conn.executemany("INSERT INTO shift_staff_categories VALUES(?,?,?)", [(org,key,c) for c in set(categories)])

        if offline:
            if org not in self.organizations(token, manage=True):
                raise PermissionError("Сотрудниками управляет диспетчер организации")
            name = str(data.get("display_name") or "").strip()
            if not name or len(name) > 200:
                raise ValueError("Укажите ФИО сотрудника (до 200 символов)")
            with self._connection() as conn:
                if data.get("create"):
                    key = "staff:" + uuid4().hex
                    conn.execute("INSERT INTO shift_staff(id,organization_id,name,hire_date) VALUES(?,?,?,?)",
                                 (key, org, name, hired or ""))
                else:
                    key = data.get("username")
                    conn.execute("BEGIN IMMEDIATE")
                    check_hire(conn, key)
                    if not conn.execute("""UPDATE shift_staff SET name=?,archived=?,hire_date=COALESCE(?,hire_date)
                                           WHERE id=? AND organization_id=?""",
                                        (name, int(bool(data.get("archived"))), hired, key, org)).rowcount:
                        raise ValueError("Сотрудник не найден")
                save_details(conn, key)
            return key
        key = data["username"].strip().lower()
        if data.get("create") and key.startswith("staff:"):
            raise ValueError("Префикс staff: зарезервирован для сотрудников без входа")
        with self._connection() as conn:
            # Stage journal changes first: an invalid employer cannot leave a new login behind.
            conn.execute("BEGIN IMMEDIATE")
            check_hire(conn, key)
            save_details(conn, key)
            self.auth.save_driver(token, hire_date=hired, **data)
        return key

    def invite_employee(self, token, *, provider, username, display_name, organization_id, roles,
                        hire_date="", employer_id=None):
        user = self._user(token)
        fields = dict(username=username.strip().lower(), display_name=display_name,
                      organization_id=organization_id, roles=roles, hire_date=normalize_hire_date(hire_date))

        def invite():
            if provider == "web":
                return self.auth.create_account_activation(created_by=user["username"], **fields)
            return self.auth.create_employee_invite(admin_username=user["username"], provider=provider, **fields)

        if employer_id is None:
            return invite()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._write_employment(conn, user, organization_id=organization_id, employee=fields["username"],
                                   employer_id=employer_id, hired_on=fields["hire_date"], new_employee=True)
            result = invite()
            if not result.get("ok"):
                conn.rollback()
            return result

    def time_types(self, token, organization_id):
        if organization_id not in self.organizations(token):
            raise PermissionError("Организация недоступна")
        with self._connection() as conn:
            return {k: v for k, v in shift_time.kinds(conn, organization_id).items() if not v["archived"]}

    def rates(self, token, *, organization_id, work_date, equipment="", workplace=""):
        if organization_id not in self.organizations(token):
            raise PermissionError("Организация недоступна")
        with self._connection() as conn:
            rows = ops.applicable_rates(conn, organization_id, _day(work_date), equipment or "", workplace or "")
            return [{k: r[k] for k in ("id", "work", "unit")} for r in rows if not ops.automatic_hourly(r) and r["formula"] == "trip"]

    def add_rate(self, token, *, organization_id, work, unit, price, since, equipment="", workplace="",
                 formula="trip", quota=0, bonus=0, previous=None, revision=None):
        user = shift_payroll.MonthlyPayroll(self)._manager(token, organization_id)
        work = (work or "").strip()
        if not work or len(work)>200 or unit not in ops.UNITS:
            raise ValueError("Укажите вид работы и единицу расчёта")
        if formula not in ("trip", "shift", "quota", "minimum") or (
                (formula != "trip" or previous is not None) and (unit != "trip" or work != ops.TRIP_WORK)):
            raise ValueError("Выберите способ расчёта рейсов")
        if formula in ("quota", "minimum"):
            quota = int(ops.number(quota, 0, 9999999, "Укажите целую норму рейсов"))
            bonus = int(100 * ops.number(bonus, 2, 9999999, "Укажите доплату за рейс сверх нормы"))
        else:
            quota = bonus = 0
        cents = int(100 * ops.number(price, 2, 9999999, "Укажите положительную ставку с точностью до копейки"))
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if unit == "hour" and any(k not in ops.HOURLY and t["label"].casefold() == work.casefold()
                                      for k, t in shift_time.kinds(conn, organization_id).items()):
                raise ValueError("Задайте тариф в разделе видов времени")
            names = shift_equipment.rate_scope(conn, organization_id, equipment, workplace)
            if previous is not None:
                changed = conn.execute("""UPDATE shift_rates SET kopecks=?, formula=?, quota=?, bonus=?,
                    revision=revision+1, created_by=? WHERE id=? AND organization_id=? AND work_key=? AND unit=?
                    AND equipment IN (SELECT value FROM json_each(?)) AND workplace=? AND since=? AND revision=?""",
                    (cents, formula, quota, bonus, user["username"], previous, organization_id, work.casefold(),
                     unit, names, workplace or "", _day(since), revision))
                if not changed.rowcount:
                    raise ValueError("Тариф уже изменён. Обновите список")
                return previous
            if conn.execute("""SELECT 1 FROM shift_rates WHERE organization_id=? AND work_key=? AND unit=?
                            AND equipment IN (SELECT value FROM json_each(?)) AND workplace=? AND since=?""",
                            (organization_id, work.casefold(), unit, names, workplace or "", _day(since))).fetchone():
                raise ValueError("Такой тариф уже задан на эту дату")
            try:
                return conn.execute("""INSERT INTO shift_rates(organization_id,work,work_key,unit,equipment,workplace,
                    since,kopecks,created_by,formula,quota,bonus) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",(organization_id,work,work.casefold(),unit,
                        equipment or "",workplace or "",_day(since),cents,user["username"],formula,quota,bonus)).lastrowid
            except sqlite3.IntegrityError:
                raise ValueError("Такой тариф уже задан на эту дату") from None

    def batch_equipment(self, token: str, selections: list[tuple[int, int]], changes: dict) -> int:
        """Only change the selected requirements. Never rename machines or rewrite historic shifts."""
        scopes = self.organizations(token, manage=True)
        if not scopes:
            raise PermissionError("Технику изменяет диспетчер организации")
        try:
            versions = _shift_versions(selections, limit=50)
        except ValueError:
            raise ValueError("Выберите от 1 до 50 разных единиц техники с актуальными версиями") from None
        fields = {"equipment_category", "licence_kind", "licence_mark"}
        if (not isinstance(changes, dict) or not changes or changes.keys() - fields
                or not all(isinstance(v, str) and v for v in changes.values())):
            raise ValueError("Выберите и заполните поля требований к технике")
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute("""SELECT * FROM shift_references WHERE kind='equipment' AND archived=0
                AND id IN (SELECT value FROM json_each(?))""", (json.dumps(list(versions)),)).fetchall()
            if len(rows) != len(versions) or any(row["organization_id"] not in scopes for row in rows):
                raise PermissionError("Выберите только доступную действующую технику")
            if len({row["organization_id"] for row in rows}) != 1:
                raise ValueError("Выберите технику одного журнала")
            count = 0
            for row in rows:
                if versions[row["id"]] != row["revision"]:
                    raise ValueError(f'Карточка «{row["name"]}» уже изменена. Обновите список. Ничего не сохранено.')
                updated = {**row, **changes}
                category, kind, mark = (updated[k] for k in ("equipment_category", "licence_kind", "licence_mark"))
                if category not in ops.VEHICLE_CATEGORIES:
                    raise ValueError(f'Укажите категорию техники для «{row["name"]}»')
                if (kind or mark) and mark not in ops.MARKS.get(kind, ()):
                    raise ValueError(f'Проверьте вид удостоверения и категорию прав для «{row["name"]}»')
                if any(row[key] != value for key, value in changes.items()):
                    conn.execute("""UPDATE shift_references SET equipment_category=?,licence_kind=?,licence_mark=?,
                        revision=revision+1 WHERE id=?""", (category, kind, mark, row["id"]))
                    count += 1
            return count

    def save_reference(self, token: str, kind: str, name: str, *, record_id: int | None = None,
                       revision: int | None = None, archived: bool = False, organization_id: str = "default",
                       registration_number: str = "", fleet_number: str = "", equipment_category: str = "",
                       licence_kind: str = "", licence_mark: str = "", crew_rentals=None,
                       working_name: str | None = None) -> str:
        user = self._user(token)
        if not _manager(user, organization_id) or organization_id not in {r["id"] for r in self._directory(user)}:
            raise PermissionError("Справочники изменяет диспетчер")
        return self._write_reference(user, kind, name, record_id=record_id, revision=revision, archived=archived,
                                     organization_id=organization_id, registration_number=registration_number,
                                     fleet_number=fleet_number, equipment_category=equipment_category,
                                     licence_kind=licence_kind, licence_mark=licence_mark, crew_rentals=crew_rentals,
                                     working_name=working_name)

    def _write_reference(self, user, kind, name, *, record_id, revision, organization_id, registration_number,
                         fleet_number, equipment_category, licence_kind, licence_mark, archived=False,
                         crew_rentals=None, fleet_card=False, working_name=None, transaction=None):
        name = str(name).strip()
        if kind not in REFERENCE_LABELS or not name or len(name) > 200:
            raise ValueError("Укажите тип и название (до 200 символов)")
        equipment_name = name if kind == "equipment" else ""
        if working_name is not None:
            working_name = " ".join(working_name.split())
            if working_name and (kind != "equipment" or len(working_name) > 80):
                raise ValueError("Рабочее название техники должно содержать не более 80 символов.")
        if equipment_category and (kind!="equipment" or equipment_category not in ops.VEHICLE_CATEGORIES):
            raise ValueError("Неизвестная категория техники")
        if (licence_kind or licence_mark) and (not equipment_category or licence_mark not in ops.MARKS.get(licence_kind,())):
            raise ValueError("Укажите тип и категорию требуемого удостоверения")
        registration_number, fleet_number = registration_number.strip(), fleet_number.strip()
        if registration_number or fleet_number:
            if kind != "equipment" or max(len(registration_number), len(fleet_number)) > 32:
                raise ValueError("Номера техники должны содержать не более 32 символов")
            # Shifts and waybills keep a readable snapshot, including for identical models.
            name = " · ".join(filter(None, (name, f"гос. {registration_number}" if registration_number else "",
                                            f"борт {fleet_number}" if fleet_number else "")))
            if len(name) > 200:
                raise ValueError("Название техники вместе с номерами должно укладываться в 200 символов")
        try:
            with (nullcontext(transaction) if transaction is not None else self._connection()) as conn:
                if transaction is None:
                    conn.execute("BEGIN IMMEDIATE")
                if kind == "equipment":
                    if fleet_card and record_id is not None:
                        old = conn.execute("""SELECT * FROM shift_references WHERE id=? AND organization_id=?
                            AND kind='equipment' AND revision=?""", (record_id, organization_id, revision)).fetchone()
                        if not old:
                            raise ValueError("Карточка изменилась или недоступна. Откройте её заново.")
                        archived = old["archived"]
                        if old["licence_kind"] and not licence_kind:
                            raise ValueError("Укажите требуемое удостоверение и категорию прав.")
                        if old["equipment_category"] and not equipment_category:
                            raise ValueError("Укажите категорию техники.")
                    shift_equipment.before_save(conn, organization_id, name, record_id, user["username"])
                if record_id is None:
                    inserted = conn.execute("""INSERT INTO shift_references(organization_id,kind,name,name_key,
                        equipment_name,registration_number,fleet_number,equipment_category,licence_kind,licence_mark,working_name)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?)""",(organization_id,kind,name,name.casefold(),equipment_name,
                          registration_number,fleet_number,equipment_category,licence_kind,licence_mark,working_name or ""))
                    record_id = inserted.lastrowid
                else:
                    if kind == "organization":
                        old = conn.execute("""SELECT name_key,archived FROM shift_references
                            WHERE id=? AND organization_id=? AND kind=? AND revision=?""",
                            (record_id, organization_id, kind, revision)).fetchone()
                        if old and (old["name_key"] != name.casefold() or (archived and not old["archived"])):
                            for shift in conn.execute("""SELECT id,work_date,waybill_number,organization FROM shifts
                                    WHERE organization_id=? AND deleted=0 AND status='approved' ORDER BY work_date,id""",
                                    (organization_id,)):
                                if shift["organization"].strip().casefold() == old["name_key"]:
                                    raise ValueError(f'Нельзя переименовать или убрать организацию в архив: '
                                                     f'подтверждена {_shift_link(shift)}. Сохраните прежнюю '
                                                     'организацию для истории и заведите новую отдельной карточкой.')
                    result = conn.execute("""UPDATE shift_references SET name=?,name_key=?,archived=?,revision=revision+1,
                        equipment_name=?,registration_number=?,fleet_number=?,equipment_category=?,licence_kind=?,licence_mark=?,
                        working_name=coalesce(?,working_name)
                        WHERE id=? AND organization_id=? AND kind=? AND revision=?""",
                        (name, name.casefold(), int(archived), equipment_name, registration_number, fleet_number,equipment_category,licence_kind,licence_mark,
                         working_name, record_id, organization_id, kind, revision))
                    if not result.rowcount:
                        raise ValueError("Справочник изменён. Обновите список.")
                if crew_rentals is not None:
                    self._replace_crew(conn, user, organization_id, record_id, crew_rentals)
        except sqlite3.IntegrityError:
            raise ValueError("Такое название уже есть, в том числе в архиве") from None
        return name

    def list(self, token: str, *, date_from: str, date_to: str, sort_by: tuple[str, ...] = (),
             breakdown: bool = False, offset: int = 0, limit: int = 50, **filters) -> dict:
        return self._read_journal(token, date_from=date_from, date_to=date_to, sort_by=sort_by, breakdown=breakdown,
                                  offset=offset, limit=limit, counts_only=False, **filters)

    def filter_counts(self, token: str, *, date_from: str, date_to: str, sort_by: tuple[str, ...] = (), **filters) -> dict:
        """Unpaginated row counts for the seven journal selectors, loaded separately from the page."""
        return self._read_journal(token, date_from=date_from, date_to=date_to, sort_by=sort_by, counts_only=True, **filters)

    def _read_journal(self, token: str, *, date_from: str, date_to: str, sort_by: tuple[str, ...], counts_only: bool,
                      breakdown: bool = False, offset: int = 0, limit: int = 50, employee: str = "", status: str = "",
                      review: str = "", has_waybill: bool | None = None, workplace: str | None = None,
                      organization: str | None = None, equipment: str | None = None, partner: str | None = None,
                      waybill_query: str = "", work_hours: str = "", norm_minutes: int = 660, driver_group: str = "",
                      shift_number: int | None = None, has_conflict: bool | None = None, ranges: dict | None = None) -> dict:
        user = self._user(token)
        _day(date_from)
        _day(date_to)
        if date_from > date_to or offset < 0 or not 1 <= limit <= 10001 or status not in ("", *STATUS_LABELS):
            raise ValueError("Некорректные параметры журнала")
        filters = dict(workplace=workplace, organization=organization, equipment=equipment, partner=partner)
        if can_manage_shifts(user):
            filters["driver_group"] = driver_group or None
        elif driver_group or any(k in ("driver_group", "-driver_group") for k in sort_by):
            raise PermissionError("Должности доступны диспетчеру")
        if not isinstance(waybill_query, str) or any(v is not None and not isinstance(v, str) for v in filters.values()):
            raise ValueError("Некорректные параметры фильтров журнала")
        if review not in ("", *REVIEW_LABELS):
            raise ValueError("Некорректный фильтр замечаний")
        if review and not can_manage_shifts(user):
            raise PermissionError("Замечания доступны диспетчеру")
        if has_waybill is not None and (type(has_waybill) is not bool or (not has_waybill and waybill_query)):
            raise ValueError("Некорректный фильтр номера путевого листа")
        if work_hours not in ("", *_WORK_HOURS_SQL) or type(norm_minutes) is not int or not 1 <= norm_minutes <= 1440:
            raise ValueError("Выберите условие и норму работы от 1 минуты до 24 часов")
        if shift_number is not None and (type(shift_number) is not int or not 1 <= shift_number <= 3):
            raise ValueError("Номер смены должен быть от 1 до 3")
        if has_conflict is not None and type(has_conflict) is not bool:
            raise ValueError("Некорректный фильтр пересечений")
        order, sort_conflicts = _journal_order(sort_by)
        conditions = ["deleted=0", "work_date>=?", "work_date<=?"]
        params = [date_from, date_to]
        scope, scope_params = _scope_sql(user)
        conditions.append(scope)
        params.extend(scope_params)
        if not can_manage_shifts(user):
            conditions.append("employee=?")
            params.append(user["username"])
        elif counts_only:
            filters["employee"] = employee or None
        elif employee:
            conditions.append("employee=?")
            params.append(employee)
        if counts_only:
            filters.update(status=status or None, shift_number=shift_number)
        else:
            if status:
                conditions.append("status=?")
                params.append(status)
            if shift_number is not None:
                conditions.append("shift_number=?")
                params.append(shift_number)
        if has_waybill is not None:
            conditions.append("entry_type='vehicle'")
            conditions.append("waybill_number<>''" if has_waybill else "waybill_number=''")
        bounds = list(_journal_ranges(ranges))
        if work_hours:
            bounds.append((f"work_minutes{_WORK_HOURS_SQL[work_hours]}?", (norm_minutes,)))
        with self._connection() as conn:
            conn.execute("BEGIN")
            conn.create_collation("journal_text", _journal_text)
            if can_manage_shifts(user):
                conn.create_function("journal_manages_group", 1, lambda org: _manager(user, org), deterministic=True)
            if can_manage_shifts(user) and not counts_only:
                orgs = {row["id"]: row["name"] for row in self._directory(user) if _manager(user, row["id"])}
                roster = dg.Roster(conn, orgs, date_to)
                labels = roster.journal_options(orgs)

                def group_at(org, employee, day):
                    return roster.at(org, employee, day)[0] or dg.NO_GROUP

                conn.create_function("journal_driver_label", 3, lambda *args: labels.get(group_at(*args), ""),
                                     deterministic=True)
            if review:
                # Even the negative filter must not reveal notes in a driver's own journal.
                managed, managed_params = _scope_sql(user, management=True)
                conditions.append(managed)
                params.extend(managed_params)
                reviews = _journal_reviews(conn, f"deleted=0 AND work_date BETWEEN ? AND ? AND {managed}",
                                           [date_from, date_to, *managed_params])
                ids = [sid for sid, marker in reviews.items()
                       if review in ("with", "without", marker) or (review == "check" and marker == "unresolved")]
                conditions.append("id NOT IN (SELECT value FROM json_each(?))" if review == "without"
                                  else "id IN (SELECT value FROM json_each(?))")
                params.append(json.dumps(ids))
            if waybill_query:
                conn.create_function("journal_casefold", 1, str.casefold, deterministic=True)
                conditions.append("instr(journal_casefold(waybill_number), ?) > 0")
                params.append(waybill_query.casefold())
            need_sites = breakdown or counts_only or workplace is not None
            sites = shift_workplaces.by_site(conn) if need_sites else "shifts"
            source = sites if workplace is not None else "shifts"
            warnings = None
            if has_conflict is not None:
                # A split part can pass a range that the whole shift fails. Keep
                # those candidates, but still narrow the conflict check for unsplit rows.
                candidates = " AND ".join(conditions)
                if bounds:
                    limits = " AND ".join(condition for condition, _ in bounds)
                    candidates += f" AND (workplace_parts<>'[]' OR ({limits}))" if need_sites else f" AND {limits}"
                values = [*params, *(v for _, pair in bounds for v in pair)]
                warnings = _journal_conflicts(conn, candidates, values, scope, scope_params)
                conditions.append("journal_conflict(id) <> ''" if has_conflict else "journal_conflict(id) = ''")
            for condition, values in bounds:
                conditions.append(condition)
                params.extend(values)
            if counts_only:
                return _journal_counts(conn, conditions, params, filters, source, sites)
            where, params, options = _journal_selection(conn, conditions, params, filters, breakdown, source, sites)
            if sort_conflicts and warnings is None:
                warnings = _journal_conflicts(conn, where, params, scope, scope_params, source)
            summary = dict(conn.execute(
                f"SELECT count(*) AS count, coalesce(sum(work_minutes),0) AS work_minutes, "
                f"coalesce(sum(repair_minutes),0) AS repair_minutes, "
                f"coalesce(sum(break_minutes),0) AS break_minutes FROM {source} WHERE {where}", params,
            ).fetchone())
            if breakdown:
                summary.update(options)
                if can_manage_shifts(user):
                    summary["driver_group_options"] = labels
                    totals = conn.execute(f"""SELECT {_journal_column("driver_group")} AS key, count(*) AS count,
                        sum(work_minutes) AS work_minutes, sum(repair_minutes) AS repair_minutes,
                        sum(break_minutes) AS break_minutes FROM {source} WHERE {where}
                        GROUP BY key ORDER BY journal_driver_label(organization_id, employee, work_date)
                        COLLATE journal_text""", params)
                    summary["driver_group_totals"] = [
                        dict(driver_group=key if key != dg.NO_GROUP else "", driver_group_name=labels.get(key, ""),
                             count=n, work_minutes=work, repair_minutes=repair, break_minutes=breaks)
                        for key, n, work, repair, breaks in totals]
                # Apply whole-shift filters before splitting, unless a specific site is requested.
                group_source = sites if workplace is not None else shift_workplaces.by_site(conn, where)
                group_filter = where if workplace is not None else "1"
                summary["groups"] = [dict(row) for row in conn.execute(
                    f"""SELECT workplace, employee, max(employee_name) AS employee_name, count(*) AS count,
                        sum(work_minutes) AS work_minutes, sum(repair_minutes) AS repair_minutes,
                        sum(break_minutes) AS break_minutes FROM {group_source} WHERE {group_filter}
                        GROUP BY workplace, employee
                        ORDER BY workplace COLLATE journal_text, employee_name COLLATE journal_text, employee""", params)]
            summary["rows"] = [_journal_row(row) for row in conn.execute(
                f"SELECT * FROM {source} WHERE {where} ORDER BY {order} LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )]
            for row in summary["rows"]:
                if can_manage_shifts(user):
                    group_id, _ = roster.at(row["organization_id"], row["employee"], row["work_date"])
                    row.update(driver_group=group_id, driver_group_name=labels.get(group_id, ""))
                if row["workplace_parts"] != "[]" and workplace is None:
                    row["workplace"] = shift_workplaces.label(row)
            if warnings is None:
                ops.conflicts(conn, summary["rows"], scope, scope_params)
            else:
                for row in summary["rows"]:
                    row["conflict"] = warnings[row["id"]]
            pending = [r for r in summary["rows"]
                       if _manager(user, r["organization_id"]) and r["status"] != "approved"]
            shift_crew.mark_mismatches(conn, [r for r in pending if r["entry_type"] == "vehicle"])
            if not review:
                targets = [r["id"] for r in pending]
                reviews = _journal_reviews(conn, "id IN (SELECT value FROM json_each(?))",
                                           (json.dumps(targets),)) if targets else {}
            for row in summary["rows"]:
                if marker := reviews.get(row["id"]):
                    row["hr_review" if marker == "hr" else "review_required"] = True
            return summary

    def month_sheet(self, token, month, *, attendance_only=False):
        user = self._user(token)
        if not can_manage_shifts(user):
            raise PermissionError("Табель доступен диспетчеру")
        first = date.fromisoformat(_day(f"{month}-01"))
        end = first.replace(day=calendar.monthrange(first.year, first.month)[1])
        scope, params = _scope_sql(user, management=True)
        with self._connection() as conn:
            rows = conn.execute(f"""SELECT employee,employee_name,work_date,shift_number,status,work_minutes,repair_minutes,time_lines,exit_only
                FROM shifts WHERE deleted=0 AND work_date BETWEEN ? AND ? AND {scope}
                AND employee NOT LIKE 'unresolved:%'
                AND (NOT ? OR entry_type='attendance') ORDER BY work_date,employee_name,id""",
                (str(first),str(end),*params,int(attendance_only)))
            people = {}
            for r in rows:
                day = int(r["work_date"][-2:])
                lines = [item for item in shift_time.lines(r) if item["sheet"]]
                if not lines and not r["exit_only"]:
                    continue
                person = people.setdefault(r["employee"], dict(name=r["employee_name"], days={}, minutes=0,
                                                               approved=0, other={}, shifts={}))
                shift = person["shifts"].setdefault(r["shift_number"], dict(days={}, minutes=0, approved=0, other={}))
                for section in (person, shift):
                    if r["exit_only"]:
                        section.setdefault("exits", []).append((day, r["shift_number"], r["status"] == "approved"))
                    for item in lines:
                        part = section
                        if item["code"] != "work":
                            part = part["other"].setdefault(item["code"], dict(label=item["label"], days={},
                                                                               minutes=0, approved=0))
                        minutes = item["minutes"]
                        part["days"][day] = part["days"].get(day, 0) + minutes
                        part["minutes"] += minutes
                        if r["status"] == "approved":
                            part["approved"] += minutes
            return people

    def conflict_preview(self, token, *, organization_id, work_date, shift_number, shift_id=None,
                         employee="", equipment="", assigned_employee="", assigned_equipment="", time_from="", time_to=""):
        user = self._user(token)
        if organization_id not in self.organizations(token, manage=True):
            raise PermissionError("Проверка назначений доступна диспетчеру организации")
        start,end = ops.shift_times(time_from,time_to)
        item = dict(id=shift_id, organization_id=organization_id, work_date=_day(work_date), shift_number=shift_number, employee=employee,
                    equipment=equipment, assigned_employee=assigned_employee, assigned_equipment=assigned_equipment,
                    time_from=start,time_to=end)
        with self._connection() as conn:
            for key, plate in (("equipment","registration_number"),("assigned_equipment","assigned_registration_number")):
                ref = conn.execute("""SELECT registration_number FROM shift_references
                    WHERE organization_id=? AND kind='equipment' AND name_key=?""",
                    (organization_id, shift_equipment.current_key(conn, organization_id, (item[key] or "").casefold()))).fetchone()
                item[plate] = ref[0] if ref else ""
            scope,params = _scope_sql(user, management=True)
            ops.conflicts(conn,[item],scope,params)
        return item["conflict"]

    def export_csv(self, token: str, **filters) -> bytes:
        return self.export_journal(token, "csv", **filters)

    def export_journal(self, token: str, file_format: str, **filters) -> bytes:
        from .shift_export import convert_office, render_table

        if file_format not in {"csv", "xlsx", "xls", "docx", "txt", "pdf"}:
            raise ValueError("Выберите формат выгрузки журнала.")
        data = self.list(token, **filters, limit=10001)
        if data["count"] > 10000:
            raise ValueError("В выгрузке больше 10 000 смен. Сократите период.")
        if file_format in {"csv", "xlsx", "xls"}:
            return render_table(file_format, data["rows"])

        from .shift_export_document import render_document

        document = render_document("txt" if file_format == "txt" else "docx", data["rows"],
                                   filters["date_from"], filters["date_to"])
        return convert_office(document, "docx", "pdf") if file_format == "pdf" else document
