"""Dispatcher grid input: precise durations, bounded batches and row-level feedback."""

import re
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP

from . import shift_meters

MAX_ROWS = 100
FIELDS = ("work_date", "shift_number", "waybill_number", "employee", "hours", "repair_hours",
          "equipment", "workplace", "partner", "organization", "breaks", "trip_count", "time_from", "time_to",
          *shift_meters.FIELDS)
DIRECTORIES = {"organization": "Организация", "equipment": "Техника", "workplace": "Объект", "partner": "Контрагент"}


class GridIssues(ValueError):
    def __init__(self, issues):
        self.issues = issues
        first = min(issues)
        super().__init__(f"Строка {first}: {issues[first]}. Изменения не сохранены.")


def duration(value):
    raw = value.strip().replace(",", ".")
    if ":" in raw:
        if not re.fullmatch(r"\d{1,2}:[0-5]\d", raw):
            raise ValueError("Укажите часы числом или в формате Ч:ММ")
        hours, minutes = map(int, raw.split(":"))
        return (hours * 60 + minutes) / 60
    if not raw:
        return 0
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]{0,12})?|\.[0-9]{1,12}", raw):
        raise ValueError("Укажите часы от 0 до 24, например 9,5 или 9:30")
    hours = Decimal(raw)
    if hours > 24:
        raise ValueError("Часы должны быть от 0 до 24")
    # Round once per cell, before checking the shift total. Keep the journal minute-based.
    return int((hours * 60).to_integral_value(rounding=ROUND_HALF_UP)) / 60


def normalize(row, org, old, references):
    if any(not isinstance(row.get(k, ""), str) for k in FIELDS):
        raise ValueError("Неверный формат ячейки")
    values = {k: row.get(k, "").strip() for k in FIELDS}
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%d/%m/%Y"):
        try:
            values["work_date"] = datetime.strptime(values["work_date"], fmt).date().isoformat()
            break
        except ValueError:
            pass
    else:
        raise ValueError("Укажите дату в формате ДД.ММ.ГГГГ")
    if values["shift_number"] not in ("1", "2", "3"):
        raise ValueError("Номер смены должен быть 1, 2 или 3")
    values["shift_number"] = int(values["shift_number"])
    if not values["waybill_number"]:
        raise ValueError("Укажите номер путевого листа")
    if not values["employee"]:
        raise ValueError("Выберите сотрудника")
    for kind, label in DIRECTORIES.items():
        name = values[kind]
        if not name and kind == "partner":
            continue
        if not name or (name != old.get(kind) and name not in references[kind]):
            raise ValueError(f"{label}: выберите значение из справочника")
    for key in ("hours", "repair_hours", "breaks"):
        values[key] = duration(values[key])
    if not any(k in row for k in shift_meters.FIELDS):
        values.update({k: old.get(k, "") for k in shift_meters.FIELDS})
    values.update(shift_meters.validate(values))
    return dict(values, organization_id=org, comment=old.get("comment", ""))
