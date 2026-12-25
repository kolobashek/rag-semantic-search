"""Hour counters on the actual machine, independent of paid hours and odometers."""

import json
import re
from decimal import Decimal

from . import shift_equipment

FIELDS = ("meter_start", "meter_hours", "meter_end")


def _number(value):
    text = str(value).strip().replace(",", ".")
    if not re.fullmatch(r"[0-9]{1,10}(?:\.[0-9]{1,4})?", text):
        raise ValueError("Моточасы: укажите число не ниже нуля, до четырёх знаков после запятой")
    return Decimal(text)


def _text(number):
    return format(number.normalize(), "f")


def validate(line):
    if not any(line.get(k) for k in FIELDS):
        return dict.fromkeys(FIELDS, "")
    if not all(line.get(k) for k in FIELDS):
        raise ValueError("Моточасы: укажите начальное показание, наработку и конец")
    start, hours, end = (_number(line[k]) for k in FIELDS)
    if start + hours != end:
        raise ValueError("Моточасы: конец должен равняться началу плюс наработка")
    if hours > 24:
        raise ValueError("Наработка за смену не может превышать 24 моточаса")
    return dict(zip(FIELDS, map(_text, (start, hours, end)), strict=True))


def overrides(conn, org, shift_id):
    """Only templates with an explicit hour total use the counter as an hour meter."""
    from .waybill_documents import _fields

    found = {k: set() for k in FIELDS}
    for template, fields in conn.execute("""
        SELECT d.template_id,d.fields FROM shift_waybill_documents d
        WHERE d.shift_id=? AND d.revision=(SELECT MAX(revision) FROM shift_waybill_documents
            WHERE shift_id=d.shift_id AND template_id=d.template_id)""", (shift_id,)):
        manual = json.loads(fields)
        if not found.keys() & manual.keys() or "meter_hours" not in _fields(conn, org, template):
            continue
        for key in found.keys() & manual.keys():
            try:
                found[key].add(_text(_number(manual[key])))
            except ValueError:
                found[key].add("")
    return {k: next(iter(v)) if len(v) == 1 else "" for k, v in found.items() if v}


def previous(conn, org, machine, day, shift, skip=()):
    # Don't jump over a missing or ambiguous previous reading to an older one.
    rows = conn.execute("""SELECT id,work_date,shift_number,meter_end FROM shifts
            WHERE organization_id=? AND equipment_key=? AND deleted=0 AND entry_type='vehicle'
              AND (work_date,shift_number)<(?,?) AND id NOT IN (SELECT value FROM json_each(?))
            ORDER BY work_date DESC,shift_number DESC LIMIT 2""",
            (org, shift_equipment.stable_key(conn, org, machine.casefold()), day, shift, json.dumps(skip))).fetchall()
    if not rows:
        return None
    row = rows[0]
    order = row["work_date"] + ":" + str(row["shift_number"])
    if len(rows) == 2 and rows[1]["work_date"] == row["work_date"] and rows[1]["shift_number"] == row["shift_number"]:
        return {"order": order, "end": ""}
    manual = overrides(conn, org, row["id"])
    end = manual.get("meter_end", "" if "meter_start" in manual or "meter_hours" in manual else row["meter_end"])
    return {"order": order, "end": end}
