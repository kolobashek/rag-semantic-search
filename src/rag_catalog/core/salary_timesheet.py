"""Actual attendance for salaried staff. Hours and approvals live in the shift journal."""

import calendar
import sqlite3
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from . import shift_time
from .shift_payroll import MonthlyPayroll, _employment_periods, _method
from .work_shifts import _day, _payload


def _days(anchor, mode):
    day = date.fromisoformat(_day(anchor))
    if mode == "month":
        first, count = day.replace(day=1), calendar.monthrange(day.year, day.month)[1]
    elif mode == "week":
        first, count = day - timedelta(days=day.weekday()), 7
    else:
        raise ValueError("Выберите неделю или месяц")
    try:
        return [str(first + timedelta(days=n)) for n in range(count)]
    except OverflowError:
        raise ValueError("Выберите другую неделю") from None


def _salaries(conn, org, days):
    # A week may include a change of pay method at the start of the month.
    months = sorted({d[:7] for d in days})
    result = {m: {} for m in months}
    for r in conn.execute("""SELECT employee,name,since,cents,method,per_shift FROM shift_salaries
            WHERE org=? AND since<=? ORDER BY since,id""", (org, months[-1])):
        for month in months:
            if r["since"] <= month:
                if _method(r) == "salary":
                    result[month][r["employee"]] = r["name"]
                else:
                    result[month].pop(r["employee"], None)
    return result


def _simple_draft(row, *, exit_only):
    return (row["from_grid"] and row["entry_type"] == "attendance" and row["status"] == "draft"
            and bool(row["exit_only"]) == exit_only and (not exit_only or row["revision"] == 1)
            and not any(row[k] for k in ("break_minutes", "time_from", "time_to", "assigned_employee",
                                         "workplace", "partner", "comment", "trip_count"))
            and row["work_lines"] == "[]" and row["cargo_lines"] == "[]"
            and all(line["code"] == "work" and line["pay"] for line in shift_time.lines(row)))


def _cell(shifts, periods, hired, employers, selected, day, reason, *, exit_only=False):
    draft = shifts[0] if len(shifts) == 1 and _simple_draft(shifts[0], exit_only=exit_only) else None
    active = {p["employer_id"] for p in periods if p["hired_on"] <= day
              and (not p["dismissed_on"] or day <= p["dismissed_on"])}
    employer = None
    if (periods and not active) or (not periods and hired and day < hired):
        reason = reason or "Вне периода трудоустройства"
    elif len(active) == 1:
        employer = next(iter(active))
    elif draft:
        # A previously chosen factual employer is part of the draft, even before hiring.
        employer = next((k for k, v in employers.items() if v == draft["organization"]), None)
    else:
        employer = selected
    if employer not in employers or (active and employer not in active):
        reason = reason or ("Работодатель в архиве" if len(active) == 1 else
                            "Выберите организацию явки или уточните трудоустройство")
    if draft and employers.get(employer) != draft["organization"]:
        reason = "Организация явки изменилась. Проверьте черновик в диспетчерской"
    if shifts and not draft:
        if len(shifts) > 1:
            reason = f"Смен за день — {len(shifts)}. Изменения в диспетчерской"
        else:
            row = shifts[0]
            source = "Явка" if row["entry_type"] == "attendance" else "Смена с техникой"
            reason = f'{source} №{row["id"]} · {row["organization"]}. Изменения в диспетчерской'
    statuses = {s["status"] for s in shifts}
    status = "mixed" if len(statuses) > 1 else next(iter(statuses), "empty")
    cell = dict(minutes=sum(s["work_minutes"] for s in shifts),
                approved_minutes=sum(s["work_minutes"] for s in shifts if s["status"] == "approved"),
                status=status, locked=bool(reason), reason=reason, employer_id=employer,
                id=draft["id"] if draft else None, revision=draft["revision"] if draft else None)
    return cell, not shifts and (not periods or len(active) > 1)


def _employers(conn, org, selected):
    employers = dict(conn.execute("""SELECT id,name FROM shift_references
        WHERE organization_id=? AND kind='organization' AND archived=0 ORDER BY name""", (org,)))
    if selected is not None and (type(selected) is not int or selected not in employers):
        raise ValueError("Выберите доступную организацию явки")
    return employers


def _changes(sheet, changes):
    rows = {r["employee"]: r["cells"] for r in sheet["rows"]}
    seen = set()
    for item in changes:
        if not isinstance(item, dict):
            raise ValueError("Проверьте данные табеля")
        key, day = item.get("employee"), item.get("day")
        if not isinstance(key, str) or not isinstance(day, str) or day not in rows.get(key, {}):
            raise ValueError("Сотрудник или дата недоступны в табеле")
        if (key, day) in seen:
            raise ValueError("Укажите явку один раз за смену")
        seen.add((key, day))
        cell = rows[key][day]
        if cell["locked"]:
            raise ValueError(cell["reason"])
        if any(item.get(k) != cell[k] or type(item.get(k)) is not type(cell[k])
               for k in ("id", "revision", "employer_id")):
            raise ValueError("Данные явки изменились. Обновите табель")
        yield item, key, day, cell


class AttendanceGrid:
    def __init__(self, journal):
        self.journal = journal
        self.payroll = MonthlyPayroll(journal)

    def _write(self, conn, user, org, employee, name, day, employer, minutes, old, approve, *,
               shift_number=1, exit_only=False, remove=False):
        now = datetime.now(timezone.utc).isoformat()
        source = "Табель выходов" if exit_only else "Табель окладников"
        if old:
            shift_id = old["id"]
            if message := self.journal.register_lock(conn, old, approving=approve):
                raise ValueError(message)
            if remove:
                conn.execute("UPDATE shifts SET deleted=1, revision=revision+1, updated_at=? WHERE id=?", (now, shift_id))
                self.journal._event(conn, shift_id, user, "delete", "Очистка черновика в табеле")
                return
            if minutes != old["work_minutes"]:
                values = dict(old, work_minutes=minutes, updated_at=now)
                values["time_lines"] = shift_time.prepare(conn, values, old, {})
                self.journal._edit(conn, user, old, values)
        else:
            values = _payload(dict(organization=employer, entry_type="attendance", work_date=day,
                                   hours=minutes / 60, shift_number=shift_number))
            values.update(organization_id=org, employee=employee, employee_name=name,
                          repair_minutes=0, updated_at=now, status="draft", exit_only=int(exit_only))
            values["time_lines"] = shift_time.prepare(conn, values, {}, {})
            if not all(line["pay"] and line["sheet"] for line in shift_time.lines(values)):
                raise ValueError("Для вида времени «Работа» включите табель и оплату")
            try:
                shift_id = self.journal._insert_shift(conn, values)
            except sqlite3.IntegrityError as exc:
                if "UNIQUE constraint failed" not in str(exc):
                    raise
                raise ValueError("На эту дату уже есть явка. Проверьте журнал смен") from None
            conn.execute("INSERT INTO shift_salary_attendance(shift_id) VALUES(?)", (shift_id,))
            self.journal._event(conn, shift_id, user, "create", source)
        if approve:
            conn.execute("UPDATE shifts SET status='approved', revision=revision+1, updated_at=? WHERE id=?", (now, shift_id))
            self.journal._event(conn, shift_id, user, "approved", source)


class SalaryTimesheet(AttendanceGrid):
    def _build(self, conn, org, days, selected):
        employers = _employers(conn, org, selected)
        salaries = _salaries(conn, org, days)
        roster = {key: name for month in salaries.values() for key, name in month.items()}
        hired = {}
        people = self.payroll._directory(org, hire_dates=hired, transaction=conn)
        names = self.payroll._names(conn, org)
        periods = _employment_periods(conn, org)
        shifts = defaultdict(list)
        for row in conn.execute("""SELECT s.*,a.shift_id AS from_grid FROM shifts s
                LEFT JOIN shift_salary_attendance a ON a.shift_id=s.id
                WHERE s.organization_id=? AND s.deleted=0 AND s.work_date BETWEEN ? AND ?""",
                                (org, days[0], days[-1])):
            if row["employee"] in salaries[row["work_date"][:7]]:
                shifts[row["employee"], row["work_date"]].append(dict(row))
        rows = []
        needs_choice = False
        for key, last_name in roster.items():
            history = periods.get(key, [])
            current = [p for p in history if p["hired_on"] <= days[-1]
                       and (not p["dismissed_on"] or p["dismissed_on"] >= days[0])]
            employer_names = list(dict.fromkeys(p["employer"] for p in reversed(current)))
            start = current[0]["hired_on"] if len(current) == 1 else ("" if history else hired.get(key, ""))
            note = ""
            if key not in people:
                note = "Сотрудник недоступен"
            elif history and not current:
                note = "Вне периода трудоустройства"
            elif not history:
                note = f"Явка · {employers[selected]}" if selected else "Уточните трудоустройство"
            cells = {}
            for day in days:
                reason = "Сотрудник недоступен" if key not in people else ""
                if key not in salaries[day[:7]]:
                    reason = "На эту дату оклад не назначен"
                cells[day], choice = _cell(shifts.get((key, day), []), history, start, employers, selected, day, reason)
                needs_choice |= choice and not reason
            rows.append(dict(employee=key, name=names.get(key, {}).get("name") or people.get(key) or last_name,
                             employer=" / ".join(employer_names), employer_names=employer_names,
                             hired_on=start, note=note, cells=cells))
        rows.sort(key=lambda r: (r["name"].casefold(), r["employee"]))
        return (dict(days=days, rows=rows, employers=employers, can_edit_employment=True,
                     needs_choice=needs_choice or selected is not None), people, shifts)

    def read(self, token, org, anchor, mode="month", *, employer_id=None):
        self.payroll._manager(token, org)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            return self._build(conn, org, _days(anchor, mode), employer_id)[0]

    def save(self, token, org, anchor, mode, changes, *, approve=False, employer_id=None):
        user = self.payroll._manager(token, org)
        if type(approve) is not bool or not isinstance(changes, list) or not changes:
            raise ValueError("Выберите явки для сохранения")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            sheet, people, shifts = self._build(conn, org, _days(anchor, mode), employer_id)
            for item, key, day, cell in _changes(sheet, changes):
                minutes = item.get("minutes")
                if type(minutes) is not int or not 0 <= minutes <= 1440:
                    raise ValueError("Укажите фактические часы один раз за день, до 24 часов")
                old = shifts[key, day][0] if cell["id"] else None
                if not minutes and not old:
                    raise ValueError("Укажите отработанные часы")
                self._write(conn, user, org, key, people[key], day, sheet["employers"][cell["employer_id"]],
                            minutes, old, approve, remove=not minutes)
            return len(changes)
