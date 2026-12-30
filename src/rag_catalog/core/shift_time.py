"""Time categories are scoped to a journal. Only routing (never prices) is stored in shifts."""

import json
from uuid import uuid4

from . import driver_groups, shift_equipment
from .shift_operations import HOURLY, TRIP_WORK, number

DEFAULTS = {
    "work": ("Работа", True, True, True),
    "transfer": ("Перегон", True, True, False),
    "repair": ("Ремонт", True, True, False),
    "duty": ("Техдежурство (ОФР)", True, True, True),
}
UNITS = {"hour": "час", "minute": "мин", "shift": "смена"}


def internal(label):
    return "ремонт" in label.casefold()


def billable(item):
    return item["bill"] and item["code"] != "repair" and not internal(item["label"])


def migrate(conn):
    if "time_lines" not in {r["name"] for r in conn.execute("PRAGMA table_info(shifts)")}:
        conn.execute("ALTER TABLE shifts ADD COLUMN time_lines TEXT NOT NULL DEFAULT '[]'")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_time_types (
        org TEXT NOT NULL, code TEXT NOT NULL, label TEXT NOT NULL, label_key TEXT NOT NULL,
        sheet INTEGER NOT NULL, pay INTEGER NOT NULL, bill INTEGER NOT NULL, archived INTEGER NOT NULL,
        revision INTEGER NOT NULL, actor TEXT NOT NULL, PRIMARY KEY(org,code), UNIQUE(org,label_key))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_time_rates (
        id INTEGER PRIMARY KEY, org TEXT NOT NULL, code TEXT NOT NULL, target TEXT NOT NULL,
        equipment TEXT NOT NULL, workplace TEXT NOT NULL, since TEXT NOT NULL, unit TEXT NOT NULL,
        kopecks INTEGER NOT NULL CHECK(kopecks>0), actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""")
    conn.execute("CREATE INDEX IF NOT EXISTS shift_time_scope ON shift_time_rates(org,target,since)")
    if "driver_group" not in {r["name"] for r in conn.execute("PRAGMA table_info(shift_time_rates)")}:
        conn.execute("ALTER TABLE shift_time_rates ADD COLUMN driver_group TEXT NOT NULL DEFAULT ''")


def kinds(conn, org):
    result = {k: dict(code=k, label=name, sheet=sheet, pay=pay, bill=bill, archived=False, revision=0)
              for k, (name, sheet, pay, bill) in DEFAULTS.items()}
    for r in conn.execute("SELECT * FROM shift_time_types WHERE org=? ORDER BY label_key", (org,)):
        result[r["code"]] = dict(code=r["code"], label=r["label"], revision=r["revision"],
                                 **{key: bool(r[key]) for key in ("sheet", "pay", "bill", "archived")})
    return result


def save_kind(conn, org, actor, *, label, sheet, pay, bill, code=None, revision=None, archived=False):
    flags = (sheet, pay, bill, archived)
    if not all(isinstance(v, bool) for v in flags) or not any(flags[:3]):
        raise ValueError("Отметьте хотя бы одно назначение времени")
    name = " ".join(label.split()) if isinstance(label, str) else ""
    if not name or len(name) > 60:
        raise ValueError("Укажите название до 60 символов")
    if bill and (code == "repair" or internal(name)):
        raise ValueError("Ремонт учитывается только внутри организации")
    options = kinds(conn, org)
    key = name.casefold()
    if any(v["label"].casefold() == key and k != code for k, v in options.items()) or key == TRIP_WORK.casefold():
        raise ValueError("Такой вид уже существует")
    if code in DEFAULTS and (name != DEFAULTS[code][0] or archived):
        raise ValueError("Базовый вид нельзя переименовать или убрать в архив")
    if code is not None and (code not in options or options[code]["revision"] != revision):
        raise ValueError("Вид времени изменён. Обновите справочник")
    if code not in HOURLY and conn.execute(
        "SELECT 1 FROM shift_rates WHERE organization_id=? AND unit='hour' AND work_key=?", (org, key)
    ).fetchone():
        raise ValueError("Уже есть почасовая работа с таким названием")
    code = code or uuid4().hex
    conn.execute("""INSERT INTO shift_time_types(org,code,label,label_key,sheet,pay,bill,archived,revision,actor)
        VALUES(?,?,?,?,?,?,?,?,1,?) ON CONFLICT(org,code) DO UPDATE SET label=excluded.label,
        label_key=excluded.label_key,sheet=excluded.sheet,pay=excluded.pay,bill=excluded.bill,
        archived=excluded.archived,revision=revision+1,actor=excluded.actor""",
        (org, code, name, key, *flags, actor))
    return code


def lines(row):
    # Existing rows (including old audit events) have the original routing.
    raw = json.loads(row["time_lines"]) if "time_lines" in row.keys() else []
    if raw:
        return raw
    result = []
    for code in ("work", "repair"):
        minutes = row[code + "_minutes"] if code + "_minutes" in row.keys() else 0
        if minutes:
            label, sheet, pay, bill = DEFAULTS[code]
            result.append(dict(code=code, label=label, minutes=minutes, sheet=sheet, pay=pay, bill=bill))
    return result


def prepare(conn, values, old, extra):
    prior = {l["code"]: l for l in lines(old)}
    options = kinds(conn, values["organization_id"])
    if extra is None:
        extra = {k: v["minutes"] for k, v in prior.items() if k not in HOURLY}
    if not isinstance(extra, dict) or len(extra) > 100 or any(
        k in HOURLY or type(m) is not int or not 0 <= m <= 1440 for k, m in extra.items()
    ):
        raise ValueError("Укажите длительность каждого вида времени в целых минутах")
    parts = dict(work=values["work_minutes"], repair=values["repair_minutes"], **extra)
    if sum(parts.values()) + values["break_minutes"] > 1440:
        raise ValueError("Время смены с перерывами не может превышать 24 часа")
    result = []
    for code, minutes in parts.items():
        if not minutes:
            continue
        kind = prior.get(code) or options.get(code)
        if not kind or kind.get("archived"):
            raise ValueError("Вид времени недоступен. Обновите смену")
        result.append(dict(minutes=minutes, **{k: kind[k] for k in ("code", "label", "sheet", "pay", "bill")}))
    return json.dumps(result, ensure_ascii=False)


CUSTOMER_MINUTES = """(CASE WHEN time_lines='[]' THEN work_minutes ELSE (
    SELECT coalesce(sum(json_extract(value,'$.minutes')),0) FROM json_each(time_lines)
    WHERE json_extract(value,'$.bill') AND json_extract(value,'$.code')<>'repair'
) END)"""


def save_rate(conn, org, actor, *, code, target, unit, price, since, equipment="", workplace="", previous=None,
              driver_group=""):
    kind = kinds(conn, org).get(code)
    if (not kind or kind["archived"] or target not in ("pay", "bill") or not kind[target]
            or (target == "bill" and not billable(kind))):
        raise ValueError("Назначение тарифа не включено для этого вида времени")
    if unit not in UNITS:
        raise ValueError("Выберите час или минуту")
    if unit == "shift" and (code != "work" or target != "pay"):
        raise ValueError("Оплата за смену доступна для работы сотрудника")
    if driver_group != "":
        if code != "repair" or target != "pay":
            raise ValueError("Тариф по должности доступен только для оплаты ремонта сотруднику")
        driver_groups.check_group(conn, org, driver_group)
    names = shift_equipment.rate_scope(conn, org, equipment, workplace)
    cents = int(100 * number(price, 2, 9999999, "Укажите положительную ставку с точностью до копейки"))
    current = conn.execute("""SELECT id,equipment FROM shift_time_rates WHERE org=? AND code=? AND target=?
                             AND equipment IN (SELECT value FROM json_each(?)) AND workplace=? AND since=?
                             AND driver_group=? ORDER BY id DESC LIMIT 1""",
                           (org, code, target, names, workplace, since, driver_group)).fetchone()
    if (current[0] if current else None) != previous:
        raise ValueError("Тариф на эту дату уже задан или изменён. Откройте его из списка")
    key = (org, code, target, current[1] if current else equipment, workplace, since)
    return conn.execute("""INSERT INTO shift_time_rates(org,code,target,equipment,workplace,since,unit,kopecks,actor,driver_group)
                        VALUES(?,?,?,?,?,?,?,?,?,?)""", (*key, unit, cents, actor, driver_group)).lastrowid


def priority(rate):
    return (int(bool(rate["equipment"])) + int(bool(rate["workplace"])), bool(rate["equipment"]), rate["since"])


def rates(conn, org, target, day, equipment, workplace, driver_group=""):
    rows = conn.execute("""SELECT * FROM shift_time_rates WHERE org=? AND target=? AND since<=?
                        AND (equipment='' OR equipment IN (SELECT value FROM json_each(?))) AND (workplace='' OR workplace=?)
                        AND (driver_group='' OR driver_group=?)
                        ORDER BY (driver_group<>'') DESC,(equipment<>'')+(workplace<>'') DESC,
                        (equipment<>'') DESC,since DESC,id DESC""",
                        (org, target, day, shift_equipment.names_json(conn, org, equipment), workplace, driver_group))
    result = {}
    for r in rows:
        result.setdefault(r["code"], dict(r))
    return result


def hour_price(rate):
    if rate["unit"] == "shift":
        raise ValueError("Ставку за смену нельзя пересчитать в почасовую")
    return rate["kopecks"] * (60 if rate["unit"] == "minute" else 1)
