"""Job titles have dated assignments, independent of vehicle licences and access roles."""

import json
from collections import Counter
from datetime import date
from uuid import uuid4

DEFAULTS = {
    "loader": "Водитель погрузчика",
    "grader": "Водитель автогрейдера",
    "truck": "Водитель самосвала",
    "dozer": "Машинист бульдозера",
    "excavator": "Машинист экскаватора",
    "car": "Водитель легкового автомобиля",
    "driver_mechanic": "Водитель-слесарь",
}
NO_GROUP = "__none__"


def migrate(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_driver_groups (
        org TEXT NOT NULL, id TEXT NOT NULL, name TEXT NOT NULL, archived INTEGER NOT NULL,
        title TEXT NOT NULL DEFAULT '', revision INTEGER NOT NULL, actor TEXT NOT NULL, PRIMARY KEY(org,id))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_driver_terms (
        id INTEGER PRIMARY KEY, org TEXT NOT NULL, group_id TEXT NOT NULL, since TEXT NOT NULL,
        pay_day INTEGER NOT NULL CHECK(pay_day IN (0,15,25)), per_shift INTEGER NOT NULL CHECK(per_shift IN (0,1)),
        shift_cents INTEGER CHECK(shift_cents IS NULL OR (per_shift=1 AND shift_cents>0)),
        actor TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY(org,group_id) REFERENCES shift_driver_groups(org,id))""")
    conn.execute("""CREATE INDEX IF NOT EXISTS shift_driver_terms_history
        ON shift_driver_terms(org,group_id,since DESC,id DESC)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_driver_assignments (
        id INTEGER PRIMARY KEY, org TEXT NOT NULL, employee TEXT NOT NULL, since TEXT NOT NULL,
        group_id TEXT NOT NULL, actor TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)""")
    conn.execute("""CREATE INDEX IF NOT EXISTS shift_driver_history
        ON shift_driver_assignments(org,employee,since DESC,id DESC)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_driver_suggestions (
        org TEXT NOT NULL, employee TEXT NOT NULL, group_id TEXT NOT NULL, source TEXT NOT NULL,
        review INTEGER NOT NULL, PRIMARY KEY(org,employee))""")


def defaults(org):
    # New organizations have the same starting directory, without writes on reads.
    return {f"{org}:{key}": dict(id=f"{org}:{key}", name=name, title=name, archived=False, revision=0)
            for key, name in DEFAULTS.items()}


def groups(conn, org):
    result = defaults(org)
    for r in conn.execute("SELECT id,name,title,archived,revision FROM shift_driver_groups WHERE org=?", (org,)):
        result[r["id"]] = dict(r, archived=bool(r["archived"]))
    return result


def check_group(conn, org, group_id):
    row = groups(conn, org).get(group_id) if isinstance(group_id, str) else None
    if not row or row["archived"]:
        raise ValueError("Выберите действующую должность этой организации")


def terms_history(conn, orgs, through):
    history = {}
    for r in conn.execute("""SELECT group_id,since,pay_day,per_shift,shift_cents FROM shift_driver_terms
            WHERE org IN (SELECT value FROM json_each(?)) AND since<=?
            ORDER BY org,group_id,since DESC,id DESC""", (json.dumps(list(orgs)), through)):
        history.setdefault(r["group_id"], []).append(dict(since=r["since"], pay_day=r["pay_day"],
                                                         per_shift=bool(r["per_shift"]), shift_cents=r["shift_cents"]))
    return history


def terms_at(history, group_id, day):
    for term in history.get(group_id, ()):
        if term["since"] <= day:
            return term.copy()
    per_shift = group_id.endswith((":car", ":driver_mechanic"))
    return dict(since="", pay_day=25 if per_shift else 0, per_shift=per_shift, shift_cents=None)


def _validate_terms(terms):
    if not isinstance(terms, dict) or set(terms) != {"since", "pay_day", "per_shift", "shift_cents"}:
        raise ValueError("Проверьте условия оплаты по должности")
    try:
        if date.fromisoformat(terms["since"]).isoformat() != terms["since"]:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError("Укажите дату начала действия условий") from None
    if type(terms["pay_day"]) is not int or terms["pay_day"] not in (0, 15, 25):
        raise ValueError("Выберите день выплаты по категории, 15-е или 25-е")
    price = terms["shift_cents"]
    if type(terms["per_shift"]) is not bool:
        raise ValueError("Выберите способ оплаты")
    if price is not None and (not terms["per_shift"] or type(price) is not int or not 0 < price <= 999999900):
        raise ValueError("Проверьте ставку за выход")


def save_group(conn, org, actor, name, *, group_id=None, revision=None, archived=False, title=None, terms=None):
    name = " ".join(name.split()) if isinstance(name, str) else ""
    if not name or len(name) > 80 or not name.isprintable() or name.casefold() in {
            "без группы", "все группы", "без должности", "все должности"}:
        raise ValueError("Укажите название должности до 80 символов")
    directory = groups(conn, org)
    if type(archived) is not bool or not isinstance(group_id, (str, type(None))):
        raise ValueError("Некорректная должность")
    old = directory.get(group_id)
    if title is None:
        title = old["title"] if old and old["title"] != old["name"] else name
    if not isinstance(title, str) or len(title) > 100 or (title and not title.isprintable()):
        raise ValueError("Укажите должность до 100 символов")
    title = " ".join(title.split())
    if group_id is not None and (not old or old["revision"] != revision):
        raise ValueError("Должность изменена. Обновите список")
    if any(v["name"].casefold() == name.casefold() and k != group_id for k, v in directory.items()):
        raise ValueError("Должность с таким названием уже есть")
    if terms is not None:
        _validate_terms(terms)
    if archived:
        if not old:
            raise ValueError("Нельзя создать архивную должность")
        # A future assignment must not make an archived group active again.
        if conn.execute("""SELECT 1 FROM shift_driver_assignments a
            WHERE a.org=? AND a.group_id=? AND a.id=(
              SELECT id FROM shift_driver_assignments b WHERE b.org=a.org AND b.employee=a.employee
              AND b.since<=max(a.since,?) ORDER BY b.since DESC,b.id DESC LIMIT 1) LIMIT 1""",
                        (org, group_id, date.today().isoformat())).fetchone():
            raise ValueError("Сначала измените текущие и будущие назначения на эту должность")
    key = group_id or uuid4().hex
    conn.execute("""INSERT INTO shift_driver_groups(org,id,name,title,archived,revision,actor) VALUES(?,?,?,?,?,1,?)
        ON CONFLICT(org,id) DO UPDATE SET name=excluded.name,title=excluded.title,archived=excluded.archived,
        revision=revision+1,actor=excluded.actor""", (org, key, name, title, archived, actor))
    if terms is not None:
        conn.execute("""INSERT INTO shift_driver_terms(org,group_id,since,pay_day,per_shift,shift_cents,actor)
                        VALUES(?,?,?,?,?,?,?)""",
                     (org, key, terms["since"], terms["pay_day"], terms["per_shift"], terms["shift_cents"], actor))
    return key


def assign(conn, org, actor, employee, group_id, since, previous):
    if group_id != "":
        check_group(conn, org, group_id)
    current = conn.execute("""SELECT group_id FROM shift_driver_assignments
        WHERE org=? AND employee=? AND since<=? ORDER BY since DESC,id DESC LIMIT 1""",
                           (org, employee, since)).fetchone()
    existing = current[0] if current else ""
    if existing != previous:
        raise ValueError("На эту дату у сотрудника другая должность. Обновите список и проверьте дату")
    if existing != group_id:
        conn.execute("""INSERT INTO shift_driver_assignments(org,employee,since,group_id,actor)
                        VALUES(?,?,?,?,?)""", (org, employee, since, group_id, actor))


class Roster:
    """One read per request, including changes within the reporting period."""

    def __init__(self, conn, orgs, through):
        self.names = {}
        self.titles = {}
        self.by_org = {}
        self.history = {}
        self._terms = terms_history(conn, orgs, through)
        for org in orgs:
            directory = groups(conn, org)
            self.by_org[org] = list(directory)
            self.names.update({k: v["name"] for k, v in directory.items()})
            self.titles.update({k: v["title"] for k, v in directory.items()})
        for r in conn.execute("""SELECT org,employee,since,group_id FROM shift_driver_assignments
                WHERE org IN (SELECT value FROM json_each(?)) AND since<=?
                ORDER BY org,employee,since DESC,id DESC""", (json.dumps(list(orgs)), through)):
            self.history.setdefault((r["org"], r["employee"]), []).append((r["since"], r["group_id"]))

    def at(self, org, employee, day):
        for since, group_id in self.history.get((org, employee), ()):
            if since <= day:
                return group_id, since
        return "", ""

    def terms(self, group_id, day):
        return terms_at(self._terms, group_id if group_id in self.names else "", day)

    def fields(self, org, employee, day):
        key, _ = self.at(org, employee, day)
        return dict(driver_group=key, driver_group_name=self.names.get(key, ""))

    def journal_options(self, orgs):
        repeats = Counter(v.casefold() for v in self.names.values())
        labels = {}
        for org, org_name in orgs.items():
            for key in self.by_org[org]:
                name = self.names[key]
                labels[key] = f"{name} · {org_name}" if repeats[name.casefold()] > 1 else name
        return dict(sorted(labels.items(), key=lambda pair: pair[1].casefold()))
