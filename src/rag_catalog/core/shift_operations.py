"""Shift resource conflicts and versioned piecework rates. Monetary amounts are kopecks."""

import json
from datetime import date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from html import escape

from . import shift_equipment

UNITS = {"hour": "ч", "km": "км", "trip": "рейс", "ton": "т"}
TRIP_WORK = "Рейсы"
HOURLY = {"work": "Работа", "repair": "Ремонт"}
CATEGORIES = {
    "truck": "Грузовики",
    "loader": "Погрузчики",
    "grader": "Грейдеры",
    "dozer": "Бульдозеры",
    "excavator": "Экскаваторы",
    "car": "Легковые",
    "builder": "Строители",
    "engineer": "ИТР",
    "office": "Офис",
    "mechanic": "Слесари",
    "cleaner": "Уборщики",
    "manager": "Менеджеры",
}
VEHICLE_CATEGORIES = {k: CATEGORIES[k] for k in ("truck", "loader", "grader", "dozer", "excavator", "car")}
LICENCES = {"road": "Водительское удостоверение", "tractor": "Удостоверение тракториста-машиниста"}
MARKS = {
    "road": "M A A1 B B1 BE C C1 CE C1E D D1 DE D1E Tm Tb".split(),
    "tractor": "AI AII AIII AIV B C D E F".split(),
}
UTM_LIMITS = {"series": 16, "number": 32}


def _utm_identifiers(doc):
    values = {}
    for key, limit in UTM_LIMITS.items():
        value = doc.get(key, "")
        if not isinstance(value, str) or not value.isprintable() or len(value.strip()) > limit:
            raise ValueError("Проверьте серию и номер УТМ")
        if key in doc:
            values[key] = value.strip()
    return values


def licence_rows(licences):
    result = []
    utm = None
    if not isinstance(licences, dict) or set(licences) - LICENCES.keys():
        raise ValueError("Неизвестное удостоверение")
    for kind, doc in licences.items():
        if (
            not isinstance(doc, dict)
            or not isinstance(doc.get("marks"), list)
            or any(m not in MARKS[kind] for m in doc["marks"])
        ):
            raise ValueError("Проверьте открытые категории удостоверения")
        if kind == "tractor":
            identifiers = _utm_identifiers(doc)
            if doc["marks"]:
                utm = identifiers
            elif any(identifiers.values()):
                raise ValueError("Укажите открытые категории УТМ")
        if doc["marks"]:
            try:
                start, end = date.fromisoformat(doc["since"]), date.fromisoformat(doc["until"])
                if start > end:
                    raise ValueError
            except (KeyError, TypeError, ValueError):
                raise ValueError(
                    "Для удостоверения с открытыми категориями укажите даты выдачи и окончания"
                ) from None
            result.extend((kind, m, str(start), str(end)) for m in set(doc["marks"]))
    return result, utm


def replace_licences(conn, org, employee, records):
    if records is None:
        return
    rows, utm = records
    conn.execute("DELETE FROM shift_staff_licences WHERE org=? AND employee=?", (org, employee))
    conn.executemany(
        "INSERT INTO shift_staff_licences VALUES(?,?,?,?,?,?)", [(org, employee, *r) for r in rows]
    )
    # One identifier per document, not per category. Older callers only send dated marks.
    if utm is None or utm == {"series": "", "number": ""}:
        conn.execute("DELETE FROM shift_staff_utm WHERE org=? AND employee=?", (org, employee))
    elif utm:
        conn.execute("""INSERT INTO shift_staff_utm(org,employee,series,number)
            VALUES(:org,:employee,coalesce(:series,''),coalesce(:number,''))
            ON CONFLICT(org,employee) DO UPDATE SET series=coalesce(:series,series),number=coalesce(:number,number)""",
            dict(org=org, employee=employee, series=utm.get("series"), number=utm.get("number")))


NEW_FIELDS = {
    "assigned_employee": "",
    "assigned_employee_name": "",
    "assigned_equipment": "",
    "registration_number": "",
    "assigned_registration_number": "",
    "time_from": "",
    "time_to": "",
    "work_lines": "[]",
    "cargo_lines": "[]",
    "entry_type": "vehicle",
    "meter_start": "",
    "meter_hours": "",
    "meter_end": "",
}


def migrate(conn):
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(shifts)")}
    if "trip_count" not in cols:
        conn.execute("""ALTER TABLE shifts ADD COLUMN trip_count INTEGER NOT NULL DEFAULT 0
                        CHECK(trip_count BETWEEN 0 AND 9999999)""")
    if "repair_minutes" not in cols:
        # work_minutes remains the customer-facing quantity, including for older registers.
        conn.execute("""ALTER TABLE shifts ADD COLUMN repair_minutes INTEGER NOT NULL DEFAULT 0
                        CHECK(repair_minutes BETWEEN 0 AND 1440 AND
                              work_minutes + repair_minutes + break_minutes <= 1440)""")
    for key, default in NEW_FIELDS.items():
        if key not in cols:
            conn.execute(f"ALTER TABLE shifts ADD COLUMN {key} TEXT NOT NULL DEFAULT '{default}'")
    conn.execute("""CREATE INDEX IF NOT EXISTS shifts_previous_machine
                    ON shifts(equipment_key,work_date,shift_number) WHERE deleted=0""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_rates (
        id INTEGER PRIMARY KEY, organization_id TEXT NOT NULL, work TEXT NOT NULL, work_key TEXT NOT NULL,
        unit TEXT NOT NULL, equipment TEXT NOT NULL, workplace TEXT NOT NULL, since TEXT NOT NULL,
        kopecks INTEGER NOT NULL, created_by TEXT NOT NULL,
        UNIQUE(organization_id,work_key,unit,equipment,workplace,since))""")
    fields = {r[1] for r in conn.execute("PRAGMA table_info(shift_rates)")}
    for key, default in (("formula", "'trip'"), ("quota", "0"), ("bonus", "0"), ("revision", "1")):
        if key not in fields:
            kind = "TEXT" if key == "formula" else "INTEGER"
            conn.execute(f"ALTER TABLE shift_rates ADD COLUMN {key} {kind} NOT NULL DEFAULT {default}")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_staff_categories (
        organization_id TEXT NOT NULL, employee TEXT NOT NULL, category TEXT NOT NULL,
        PRIMARY KEY(organization_id,employee,category))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_staff_licences (
        org TEXT NOT NULL,employee TEXT NOT NULL,kind TEXT NOT NULL,mark TEXT NOT NULL,
        since TEXT NOT NULL,until_day TEXT NOT NULL,PRIMARY KEY(org,employee,kind,mark))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_staff_utm (
        org TEXT NOT NULL, employee TEXT NOT NULL, series TEXT NOT NULL, number TEXT NOT NULL,
        PRIMARY KEY(org,employee))""")


def number(value, places, maximum, message):
    try:
        d = Decimal(str(value).replace(",", "."))
        if not d.is_finite() or not 0 < d <= maximum or d != d.quantize(Decimal(1).scaleb(-places)):
            raise ValueError
        return d
    except (InvalidOperation, ValueError):
        raise ValueError(message) from None


def trip_payment(rate, trips):
    base, quota, bonus = rate["kopecks"], rate["quota"], rate["bonus"]
    if rate["formula"] == "shift":
        return base
    if rate["formula"] == "trip":
        return base * trips
    # Round only the total, in kopecks, half up.
    paid = quota if rate["formula"] == "minimum" else min(trips, quota)
    return (base * paid + quota // 2) // quota + max(0, trips - quota) * bonus


def trips_in_lines(lines):
    return sum(int(Decimal(line["quantity"])) for line in lines if line["unit"] == "trip")


def empty_note(note):
    return (isinstance(note, dict) and not str(note.get("number") or "").strip()
            and note.get("kg") in (None, "") and note.get("unloaded_kg") in (None, ""))


def cargo_notes(notes):
    """Keep weights in integer kg and prices outside operational shift data."""
    if not isinstance(notes, list) or len(notes) > 100:
        raise ValueError("Допускается до 100 накладных")
    seen = set()
    result = []
    for note in notes:
        if empty_note(note):
            continue
        if not isinstance(note, dict) or not isinstance(note.get("number"), str):
            raise ValueError("Укажите номер ТН")
        key = note["number"].strip()
        if not key or len(key) > 60 or not key.isprintable() or key.casefold() in seen:
            raise ValueError("Проверьте номера ТН: нужны разные номера до 60 символов")
        seen.add(key.casefold())
        line = {"number": key}
        for field in ("kg", "unloaded_kg"):
            if field == "unloaded_kg" and note.get(field) is None:
                continue
            line[field] = int(number(note.get(field), 0, 9999999, "Укажите вес в целых килограммах"))
        result.append(line)
    if len({"unloaded_kg" in line for line in result}) > 1:
        raise ValueError("Заполните вес выгрузки для всех ТН или оставьте его пустым")
    return result


def shift_times(start, end):
    if not start and not end:
        return "", ""
    try:
        if start == end or any(time.fromisoformat(v).strftime("%H:%M") != v for v in (start, end)):
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError("Укажите начало и окончание смены в формате ЧЧ:ММ") from None
    return start, end


def applicable_rates(conn, org, day, equipment, workplace):
    rows = conn.execute(
        """SELECT * FROM shift_rates WHERE organization_id=? AND since<=?
        AND (equipment='' OR equipment IN (SELECT value FROM json_each(?))) AND (workplace='' OR workplace=?)
        ORDER BY work_key,unit,(equipment<>'')+(workplace<>'') DESC,(equipment<>'') DESC,since DESC,id DESC""",
        (org, day, shift_equipment.names_json(conn, org, equipment), workplace),
    )
    selected = {}
    for row in rows:
        selected.setdefault((row["work_key"], row["unit"]), dict(row))
    return list(selected.values())


def automatic_hourly(rate):
    return rate["unit"] == "hour" and rate["work"].strip().casefold() in {v.casefold() for v in HOURLY.values()}


def price_lines(conn, values, old, items):
    if not isinstance(items, list) or len(items) > 100:
        raise ValueError("Допускается до 100 строк работ")
    rates = {
        r["id"]: r
        for r in applicable_rates(
            conn, values["organization_id"], values["work_date"], values["equipment"], values["workplace"]
        )
        if not automatic_hourly(r) and r["formula"] == "trip"
    }
    if old and all(old[k] == values[k] for k in ("organization_id", "work_date", "equipment", "workplace")):
        for line in json.loads(old["work_lines"]):
            rates[line["rate_id"]] = line
    result = []
    for item in items:
        if not isinstance(item, dict) or type(item.get("rate_id")) is not int or item["rate_id"] not in rates:
            raise ValueError("Выберите действующий тариф для даты, техники и объекта")
        rate = rates[item["rate_id"]]
        if values["repair_minutes"] and rate["unit"] == "hour" and rate["work"].casefold() == HOURLY["repair"].casefold():
            raise ValueError("Ремонт уже учтён в строках работ")
        qty = number(
            item.get("quantity"),
            0 if rate["unit"] == "trip" else 3,
            9999999,
            "Укажите положительный объём: ходки целиком, остальные единицы до трёх знаков",
        )
        result.append(
            dict(
                rate_id=item["rate_id"],
                work=rate["work"],
                unit=rate["unit"],
                quantity=format(qty, "f"),
                kopecks=rate["kopecks"],
                amount=int((qty * rate["kopecks"]).quantize(Decimal(1), rounding=ROUND_HALF_UP)),
            )
        )
    return json.dumps(result, ensure_ascii=False)


CROSS_ROLE_NOTICE = "Сотрудник совпадает только в разных ролях: исполнитель и водитель для заказчика"


def conflicts(conn, rows, scope, params, *, matches=None):
    if not rows:
        return
    days = {date.fromisoformat(r["work_date"]) for r in rows}
    neighbors = {
        str(d + timedelta(days=i))
        for d in days
        for i in (-1, 0, 1)
        if 0 < d.toordinal() + i <= date.max.toordinal()
    }
    others = conn.execute(
        f"""SELECT id,organization_id,work_date,shift_number,time_from,time_to,employee,assigned_employee,
        equipment,assigned_equipment,registration_number,assigned_registration_number FROM shifts
        WHERE deleted=0 AND work_date IN (SELECT value FROM json_each(?)) AND {scope}""",
        (json.dumps(sorted(neighbors)), *params),
    )

    former = {(org, old): new for org, old, new in conn.execute("""
        SELECT h.organization_id,h.name_key,r.name_key FROM shift_equipment_names h
        JOIN shift_references r ON r.id=h.equipment_id""")}

    def resources(r):
        out = set()
        for kind, fields in (
            ("сотрудник", ("employee", "assigned_employee")),
            ("техника", ("equipment", "assigned_equipment")),
            ("госномер", ("registration_number", "assigned_registration_number")),
        ):
            for field in fields:
                if v := r.get(field):
                    value = v.casefold()
                    if kind == "техника":
                        value = former.get((r.get("organization_id"), value), value)
                    out.add((kind, "".join(c for c in value if c.isalnum()) if kind == "госномер" else value))
        return out

    def span(r):
        a = datetime.fromisoformat(r["work_date"] + "T" + r["time_from"])
        b = datetime.fromisoformat(r["work_date"] + "T" + r["time_to"])
        return (a, b if b > a else b + timedelta(days=1))

    by_resource = {}
    for other in map(dict, others):
        for key in resources(other):
            by_resource.setdefault(key, []).append(other)
    for row in rows:
        warnings = set()
        cross_role = False
        for key in resources(row):
            for other in by_resource.get(key, ()):
                if row.get("id") == other["id"]:
                    continue
                if row.get("time_from") and other["time_from"]:
                    a, b = span(row)
                    x, y = span(other)
                    overlap = a < y and x < b
                else:
                    overlap = (
                        row["work_date"] == other["work_date"] and row["shift_number"] == other["shift_number"]
                    )
                if overlap:
                    if key[0] == "сотрудник":
                        # Only an overlap in the same role blocks a copy or grid edit.
                        if not any((row.get(field) or "").casefold() == key[1] == (other[field] or "").casefold()
                                   for field in ("employee", "assigned_employee")):
                            cross_role = True
                            continue
                    warnings.add(key[0])
                    if matches is None:
                        break
                    matches.setdefault(other["id"], {}).setdefault(row["id"], set()).add(key[0])
        row["conflict"] = ", ".join(sorted(warnings))
        if cross_role and not warnings and matches is None:
            row["conflict"] = CROSS_ROLE_NOTICE


def describe_work_lines(lines):
    units = {**UNITS, "trip": "ход."}
    return ", ".join(f'{line["work"]} ({line["quantity"]} {units[line["unit"]]})' for line in lines)


def printable_shift(row, status):
    fields = [
        ("Статус", status),
        ("Дата", row["work_date"]),
        ("Номер смены", row["shift_number"]),
        ("Организация", row["organization"]),
        ("Объект", row["workplace"]),
        ("Контрагент", row["partner"]),
        ("Путевой лист", row["waybill_number"]),
        ("Фактически отработал", row["employee_name"]),
        ("Отражён для заказчика" if row.get("entry_type") == "vehicle" else "Назначенный сотрудник",
         row["assigned_employee_name"]),
        ("Фактическая техника", row["equipment"]),
        ("Госномер фактической техники", row["registration_number"]),
        ("Техника для заказчика", row["assigned_equipment"]),
        ("Госномер для заказчика", row["assigned_registration_number"]),
        ("Начало", row["time_from"]),
        ("Окончание", row["time_to"]),
        ("Работа, ч", f"{row['work_minutes'] / 60:g}"),
        ("Ремонт, ч", f"{row['repair_minutes'] / 60:g}" if row["repair_minutes"] else ""),
        ("Рейсы", str(row["trip_count"]) if row.get("trip_count") else ""),
        ("Другие виды времени, ч:мин", row.get("extra_time", "")),
        ("Комментарий", row["comment"]),
    ]
    pairs = "".join(f"<tr><th>{key}</th><td>{escape(str(value))}</td></tr>" for key, value in fields if value)
    work = "".join(
        f"<li>{escape(item['work'])}: {escape(item['quantity'])} {UNITS[item['unit']]}</li>"
        for item in json.loads(row["work_lines"])
    )
    return (
        f'<!doctype html><html lang="ru"><meta charset="utf-8"><title>Карточка смены №{row["id"]}</title>'
        "<style>body{font:16px system-ui;max-width:48rem;margin:2rem auto}table{width:100%;border-collapse:collapse}"
        "th,td{text-align:left;padding:.4rem;border:1px solid #aaa;overflow-wrap:anywhere}th{width:40%}</style>"
        f"<h1>Карточка смены №{row['id']}</h1><table>{pairs}</table><ul>{work}</ul></html>"
    ).encode("utf-8")
