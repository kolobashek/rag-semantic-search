"""Split regular customer hours, never the shift or its payroll records."""

import json


def migrate(conn):
    if "workplace_parts" not in {r[1] for r in conn.execute("PRAGMA table_info(shifts)")}:
        conn.execute("ALTER TABLE shifts ADD COLUMN workplace_parts TEXT NOT NULL DEFAULT '[]'")


def prepare(conn, values, old, parts, *, manager):
    previous = json.loads(old.get("workplace_parts", "[]"))
    if not manager and parts != previous:
        raise PermissionError("Распределение по объектам меняет диспетчер")
    if parts == []:
        return "[]"
    if not isinstance(parts, list) or not 2 <= len(parts) <= 24:
        raise ValueError("Укажите от 2 до 24 объектов или уберите распределение")
    if values["entry_type"] != "vehicle" or json.loads(values["cargo_lines"]):
        raise ValueError("Часы по объектам доступны только для смены с техникой без расчёта по тоннам")
    seen = set()
    for index, part in enumerate(parts):
        if (not isinstance(part, dict) or set(part) != {"workplace", "minutes"}
                or not isinstance(part["workplace"], str) or type(part["minutes"]) is not int
                or not 1 <= part["minutes"] <= 1440):
            raise ValueError("Для каждого объекта укажите время работы в целых минутах больше нуля")
        name = part["workplace"]
        if not index and name != values["workplace"]:
            raise ValueError("Проверьте основной объект в распределении")
        if not name.strip() or name != name.strip() or name.casefold() in seen:
            raise ValueError("Выберите разные объекты для распределения часов")
        if index and not any(p["workplace"] == name for p in previous) and not conn.execute(
                """SELECT 1 FROM shift_references WHERE organization_id=? AND kind='workplace'
                   AND name=? AND archived=0""", (values["organization_id"], name)).fetchone():
            raise ValueError("Выберите дополнительный объект из справочника этого журнала")
        seen.add(name.casefold())
    if sum(p["minutes"] for p in parts) != values["work_minutes"]:
        raise ValueError("Сумма по объектам должна совпадать с часами работы без ремонта и дежурства")
    return json.dumps([dict(workplace=p["workplace"], minutes=p["minutes"]) for p in parts], ensure_ascii=False)


def label(shift):
    parts = json.loads(shift.get("workplace_parts", "[]"))
    if not parts:
        return shift["workplace"]
    return "; ".join(f'{p["workplace"]}: {p["minutes"] // 60}:{p["minutes"] % 60:02}' for p in parts)


def by_site(conn, where="1"):
    # Only use this projection for a site filter or grouping. Other quantities stay on the primary site.
    fields = [r[1] for r in conn.execute("PRAGMA table_info(shifts)")]
    replaced = {
        "workplace": "json_extract(p.value, '$.workplace')",
        "work_minutes": "json_extract(p.value, '$.minutes')",
        **{k: f"CASE WHEN p.key=0 THEN s.{k} ELSE 0 END" for k in ("break_minutes", "repair_minutes", "trip_count")},
        **{k: f"CASE WHEN p.key=0 THEN s.{k} ELSE '[]' END" for k in ("work_lines", "time_lines")},
    }
    columns = ", ".join(f"{replaced.get(k, 's.' + k)} AS {k}" for k in fields)
    return f"""(WITH selected AS (SELECT * FROM shifts WHERE {where})
                SELECT s.*, s.work_minutes AS full_work_minutes FROM selected s WHERE workplace_parts='[]'
                UNION ALL SELECT {columns}, s.work_minutes FROM selected s, json_each(s.workplace_parts) p
                WHERE s.workplace_parts<>'[]') AS shifts"""
