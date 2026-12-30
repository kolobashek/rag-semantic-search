"""Monthly shift attendance without hours, backed by the dispatcher journal."""

import json
from collections import defaultdict
from functools import lru_cache

from . import driver_groups, shift_time
from .salary_timesheet import AttendanceGrid, _cell, _changes, _days, _employers
from .shift_payroll import _collect_exit, _employment_periods, _method, _rates_for_work, _shift_price, period


def _shift_days(month, shift_number):
    if type(shift_number) is not int or shift_number not in (1, 2, 3):
        raise ValueError("Номер смены должен быть 1, 2 или 3")
    return _days(str(period(month)), "month")


def _has_work(row):
    return (row["exit_only"] or row["trip_count"] or json.loads(row["work_lines"])
            or any(t["code"] == "work" and t["pay"] for t in shift_time.lines(row)))


class ExitTimesheet(AttendanceGrid):
    def _build(self, conn, org, days, number, selected):
        employers = _employers(conn, org, selected)
        hired = {}
        people = self.payroll._directory(org, hire_dates=hired, transaction=conn)
        names = self.payroll._names(conn, org)
        periods = _employment_periods(conn, org)
        roster = driver_groups.Roster(conn, [org], days[-1])
        settings = {r["employee"]: dict(method=_method(r), rate=r["cents"] or None, since=r["since"])
                    for r in conn.execute("""SELECT employee,method,per_shift,cents,since FROM shift_salaries
                        WHERE org=? AND since<=? ORDER BY since,id""", (org, days[0][:7]))}
        shifts = defaultdict(list)
        other = defaultdict(set)
        for r in conn.execute("""SELECT s.*,a.shift_id AS from_grid FROM shifts s
                LEFT JOIN shift_salary_attendance a ON a.shift_id=s.id
                WHERE s.organization_id=? AND s.deleted=0 AND s.work_date BETWEEN ? AND ? ORDER BY s.work_date,s.id""",
                              (org, days[0], days[-1])):
            index = r["employee"], r["work_date"]
            if r["shift_number"] == number:
                shifts[index].append(dict(r))
            else:
                other[index].add(r["shift_number"])

        # A vehicle- or site-specific rate must never qualify a blank attendance.
        # No queries per employee/day when pricing depends on the position or personal settings.
        has_rates = conn.execute("""SELECT 1 FROM shift_time_rates WHERE org=? AND code='work'
            AND target='pay' AND unit='shift' AND since<=? LIMIT 1""", (org, days[-1])).fetchone()

        @lru_cache(maxsize=None)
        def work_rate(day, equipment, workplace, group):
            return _rates_for_work(conn, org, day, equipment, workplace, group)[1].get("work")

        def price(person, group, day, equipment="", workplace=""):
            terms = roster.terms(group, day)
            rate = None
            if has_rates and person["method"] == "tariff" and not terms["per_shift"]:
                rate = work_rate(day, equipment, workplace, group)
            return _shift_price(person, terms, rate)

        employer_ids = {name: key for key, name in employers.items()}
        rows = []
        needs_choice = False
        for key, name in people.items():
            person = dict(settings.get(key, {"method": "tariff"}), name=names.get(key, {}).get("name") or name)
            if person["method"] not in ("tariff", "shift"):
                continue
            groups = {day: roster.at(org, key, day)[0] for day in days}
            prices = {day: price(person, group, day) for day, group in groups.items()}
            if not any(prices.values()):
                continue
            history = periods.get(key, [])
            active = [p for p in history if p["hired_on"] <= days[-1]
                      and (not p["dismissed_on"] or p["dismissed_on"] >= days[0])]
            labels = list(dict.fromkeys(p["employer"] for p in reversed(active)))
            note = ""
            if not history:
                note = f"Явка · {employers[selected]}" if selected else "Выберите организацию явки"
            elif not active:
                note = "Вне периода трудоустройства"
            cells = {}
            for day, default in prices.items():
                records = shifts.get((key, day), [])
                reason = "" if default else "На эту дату не назначена оплата за выход"
                cell, choice = _cell(records, history, hired.get(key, ""), employers, selected, day, reason,
                                     exit_only=True)
                needs_choice |= choice and bool(default)
                # Occupied cells are locked even for repairs. Use the same approval precedence
                # and conflicting-rate checks as the payroll when several waybills overlap.
                cell.update(marked=False, unpriced=bool(default and not default[1] and not records),
                            other_shifts=sorted(other.get((key, day), ())))
                if records:
                    exits, ordinary = {}, set()
                    cell["employer_id"] = employer_ids.get(records[0]["organization"]) if len(records) == 1 else None
                    for r in records:
                        if _has_work(r):
                            rate = price(person, groups[day], day, r["equipment"], r["workplace"])
                            _collect_exit(exits, ordinary, r, person, rate)
                    if exits:
                        entry = exits[key, day, number]
                        cell.update(marked=True, unpriced=not entry["price"], status=entry["status"])
                        if entry["conflict"]:
                            cell["reason"] += " Проверьте ставки в разделе «Часы и рейсы»."
                cells[day] = cell
            positions = list(dict.fromkeys(roster.names.get(g, "Без должности") for d, g in groups.items() if prices[d]))
            rows.append(dict(employee=key, name=person["name"],
                             position=" / ".join(positions), positions=positions, employer=" / ".join(labels),
                             note=note, cells=cells))
        rows.sort(key=lambda r: (r["name"].casefold(), r["employee"]))
        return (dict(days=days, rows=rows, employers=employers, needs_choice=needs_choice or selected is not None),
                people, shifts)

    def read(self, token, org, month, shift_number=1, *, employer_id=None):
        self.payroll._manager(token, org)
        days = _shift_days(month, shift_number)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            return self._build(conn, org, days, shift_number, employer_id)[0]

    def save(self, token, org, month, shift_number, changes, *, approve=False, employer_id=None):
        user = self.payroll._manager(token, org)
        days = _shift_days(month, shift_number)
        if type(approve) is not bool or not isinstance(changes, list) or not changes:
            raise ValueError("Выберите выходы для сохранения")
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            # Re-evaluate the salary method, employment, rates and occupied cells under the write lock.
            sheet, people, shifts = self._build(conn, org, days, shift_number, employer_id)
            for item, key, day, cell in _changes(sheet, changes):
                marked = item.get("marked")
                old = shifts[key, day][0] if cell["id"] else None
                if type(marked) is not bool or (not marked and not old) or (marked and old and not approve):
                    raise ValueError("Проверьте выбранные выходы")
                self._write(conn, user, org, key, people[key], day, sheet["employers"][cell["employer_id"]],
                            0, old, approve, shift_number=shift_number, exit_only=True, remove=not marked)
            return len(changes)
