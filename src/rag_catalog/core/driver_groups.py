"""Job groups are dated assignments, independent of vehicle licences and access roles."""

import json
from collections import Counter
from datetime import date
from uuid import uuid4

DEFAULTS = {
    "loader": "Машинисты погрузчиков",
    "grader": "Машинисты грейдеров",
    "truck": "Водители самосвалов",
    "dozer": "Бульдозеристы",
    "excavator": "Экскаваторщики",
    "car": "Водители легковых автомобилей",
    "driver_mechanic": "Водители-слесари",
}
TITLES = {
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
    return {f"{org}:{key}": dict(id=f"{org}:{key}", name=name, title=TITLES[key], archived=False, revision=0)
            for key, name in DEFAULTS.items()}


def groups(conn, org):
    result = defaults(org)
    for r in conn.execute("SELECT id,name,title,archived,revision FROM shift_driver_groups WHERE org=?", (org,)):
        result[r["id"]] = dict(r, archived=bool(r["archived"]))
    return result


def check_group(conn, org, group_id):
    row = groups(conn, org).get(group_id) if isinstance(group_id, str) else None
    if not row or row["archived"]:
        raise ValueError("Выберите действующую группу водителей этой организации")


def save_group(conn, org, actor, name, *, group_id=None, revision=None, archived=False, title=None):
    name = " ".join(name.split()) if isinstance(name, str) else ""
    if not name or len(name) > 80 or not name.isprintable() or name.casefold() in {"без группы", "все группы"}:
        raise ValueError("Укажите название группы до 80 символов")
    directory = groups(conn, org)
    if type(archived) is not bool or not isinstance(group_id, (str, type(None))):
        raise ValueError("Некорректная группа")
    old = directory.get(group_id)
    if title is None:
        title = old["title"] if old else ""
    if not isinstance(title, str) or len(title) > 100 or (title and not title.isprintable()):
        raise ValueError("Укажите должность до 100 символов")
    title = " ".join(title.split())
    if group_id is not None and (not old or old["revision"] != revision):
        raise ValueError("Группа изменена. Обновите список")
    if any(v["name"].casefold() == name.casefold() and k != group_id for k, v in directory.items()):
        raise ValueError("Группа с таким названием уже есть")
    if archived:
        if not old:
            raise ValueError("Нельзя создать архивную группу")
        # A future assignment must not make an archived group active again.
        if conn.execute("""SELECT 1 FROM shift_driver_assignments a
            WHERE a.org=? AND a.group_id=? AND a.id=(
              SELECT id FROM shift_driver_assignments b WHERE b.org=a.org AND b.employee=a.employee
              AND b.since<=max(a.since,?) ORDER BY b.since DESC,b.id DESC LIMIT 1) LIMIT 1""",
                        (org, group_id, date.today().isoformat())).fetchone():
            raise ValueError("Сначала переведите сотрудников из этой группы, включая будущие назначения")
    key = group_id or uuid4().hex
    conn.execute("""INSERT INTO shift_driver_groups(org,id,name,title,archived,revision,actor) VALUES(?,?,?,?,?,1,?)
        ON CONFLICT(org,id) DO UPDATE SET name=excluded.name,title=excluded.title,archived=excluded.archived,
        revision=revision+1,actor=excluded.actor""", (org, key, name, title, archived, actor))
    return key


def assign(conn, org, actor, employee, group_id, since, previous):
    if group_id != "":
        check_group(conn, org, group_id)
    current = conn.execute("""SELECT group_id FROM shift_driver_assignments
        WHERE org=? AND employee=? AND since<=? ORDER BY since DESC,id DESC LIMIT 1""",
                           (org, employee, since)).fetchone()
    existing = current[0] if current else ""
    if existing != previous:
        raise ValueError("На эту дату группа сотрудника другая. Обновите список и проверьте дату")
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
