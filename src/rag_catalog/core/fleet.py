"""Dated equipment records. Never expose the private ledger to the shift journal."""

import hashlib
import json
import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import PurePath

from . import fleet_specs
from .shift_attachments import MAX_FILE_BYTES, safe_filename

KINDS = {
    "owner": "Право собственности", "register": "Постановка на учёт",
    "transfer": "Перерегистрация", "remove": "Снятие с учёта",
    "inspection": "Техосмотр", "osago": "ОСАГО", "kasko": "КАСКО",
    "purchase": "Покупка", "sale": "Продажа", "review": "Проверка перед продажей",
    "passport": "ПТС / ПСМ", "document": "Другой документ",
}
REGISTRATION = {"register": "На учёте", "transfer": "На учёте", "remove": "Снята с учёта"}
DEADLINES = ("inspection", "osago", "kasko")
DEALS = ("purchase", "sale")
RISKS = {"pledge": "Залог", "leasing": "Лизинг", "ban": "Запрет регистрационных действий"}
ANSWERS = {"unknown": "Не проверено", "yes": "Есть", "no": "Нет"}
SCAN_TYPES = {".pdf": b"%PDF-", ".png": b"\x89PNG\r\n\x1a\n", ".jpg": b"\xff\xd8\xff",
              ".jpeg": b"\xff\xd8\xff", ".tif": (b"II*\0", b"MM\0*"), ".tiff": (b"II*\0", b"MM\0*")}


def _day(value, label):
    try:
        return date.fromisoformat(str(value))
    except ValueError:
        raise ValueError(f"{label}: укажите дату") from None


def _fields(data, *, previous_day=None):
    kind = data.get("kind")
    if kind not in KINDS:
        raise ValueError("Выберите вид записи")
    # Legacy imports can contain only the expiry date. Never erase a known start.
    missing_start = kind in DEADLINES and previous_day == "" and data.get("day") in (None, "")
    day = None if missing_start else _day(data.get("day"), "Дата записи")
    if day and day > date.today():
        raise ValueError("Событие ещё не произошло. Проверьте дату.")
    values = {"kind": kind, "day": day.isoformat() if day else ""}
    for key in ("party", "buyer", "number", "plate", "note"):
        value = str(data.get(key) or "").strip()
        if len(value) > (2000 if key == "note" else 200):
            raise ValueError("Слишком длинное значение поля")
        values[key] = value
    if kind in ("register", "transfer", "owner") and not values["party"]:
        raise ValueError("Укажите собственника или на кого зарегистрирована техника")
    if kind in DEADLINES:
        due = _day(data.get("due"), "Следующий техосмотр или окончание полиса")
        if day and due < day:
            raise ValueError("Срок не может быть раньше даты записи")
        values["due"] = due.isoformat()
    if kind in DEALS:
        if not values["party"] or not values["buyer"] or values["party"].casefold() == values["buyer"].casefold():
            raise ValueError("Укажите разных продавца и покупателя")
        price = str(data.get("price") or "").replace(" ", "").replace(",", ".")
        if not re.fullmatch(r"[0-9]{1,14}(?:\.[0-9]{1,2})?", price) or Decimal(price) <= 0:
            raise ValueError("Укажите стоимость сделки в рублях, не более двух знаков после запятой")
        values["kopecks"] = int(Decimal(price) * 100)
    if kind == "review":
        for key in RISKS:
            value = data.get(key, "unknown")
            if value not in ANSWERS:
                raise ValueError("Проверьте ограничения")
            values[key] = value
        values["confirmed"] = int(data.get("confirmed") is True)
        if values["confirmed"] and (any(values[k] != "no" for k in RISKS) or not values["note"]):
            raise ValueError("Для подтверждения проверьте все ограничения и укажите основание проверки")
    return values


def _summary(machine, records, private):
    # Event date wins over entry date, e.g. when entering an older contract.
    by_kind = {item["kind"]: item for item in reversed(records)}
    registration = next((r for r in records if r["kind"] in REGISTRATION), {})
    machine.update(registration=REGISTRATION.get(registration.get("kind"), "Нет сведений"),
                   registered_on=registration.get("day", ""))
    today = date.today()
    for kind in DEADLINES:
        item = by_kind.get(kind, {})
        machine[kind] = item.get("due", "")
        machine[kind + "_date"] = item.get("day", "")
    deadlines = [date.fromisoformat(machine[k]) for k in DEADLINES if machine[k]]
    machine["overdue"] = any(day < today for day in deadlines)
    machine["soon"] = any(today <= day <= today + timedelta(days=30) for day in deadlines)
    if not private:
        return machine
    title = next((r for r in records if r["kind"] in (*DEALS, "owner")), {})
    sold = title.get("kind") == "sale"
    owner = title.get("buyer") or title.get("party", "")
    review = by_kind.get("review", {})
    reasons = []
    if not owner:
        reasons.append("Не указан собственник")
    if sold:
        reasons.append("Техника продана")
    if machine["archived"]:
        reasons.append("Карточка в архиве")
    if not review:
        reasons.append("Нет проверки перед продажей")
    else:
        for key, label in RISKS.items():
            if review[key] != "no":
                reasons.append(f"{label}: {ANSWERS[review[key]].lower()}")
        if not review["confirmed"]:
            reasons.append("Нет ручного подтверждения")
        if any(r and (r["day"] > review["day"] or r["id"] > review["id"]) for r in (registration, title)):
            reasons.append("После изменения данных нужна повторная проверка")
    blocked = sold or machine["archived"] or any(review.get(k) == "yes" for k in RISKS)
    status = "Продана" if sold else "Ограничения" if blocked else "Проверить" if reasons else "Проверено"
    machine.update(owner=owner, registered_to=registration.get("party", "") if registration.get("kind") != "remove" else "",
                   sale_status=status, reasons=reasons, checked_on=review.get("day", ""))
    return machine


class FleetRegister:
    def __init__(self, journal):
        self.journal = journal
        with journal._connection() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS fleet_entries (
                    id INTEGER PRIMARY KEY,
                    equipment_id INTEGER NOT NULL REFERENCES shift_references(id),
                    previous INTEGER UNIQUE REFERENCES fleet_entries(id),
                    kind TEXT NOT NULL, day TEXT NOT NULL, due TEXT NOT NULL DEFAULT '',
                    party TEXT NOT NULL DEFAULT '', buyer TEXT NOT NULL DEFAULT '',
                    number TEXT NOT NULL DEFAULT '', plate TEXT NOT NULL DEFAULT '', kopecks INTEGER,
                    pledge TEXT NOT NULL DEFAULT 'unknown', leasing TEXT NOT NULL DEFAULT 'unknown',
                    ban TEXT NOT NULL DEFAULT 'unknown', confirmed INTEGER NOT NULL DEFAULT 0,
                    note TEXT NOT NULL, author TEXT NOT NULL, created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS fleet_chronology ON fleet_entries(equipment_id,day,id);
                CREATE TABLE IF NOT EXISTS fleet_specifications (
                    equipment_id INTEGER NOT NULL REFERENCES shift_references(id),
                    revision INTEGER NOT NULL, payload TEXT NOT NULL, author TEXT NOT NULL, created_at TEXT NOT NULL,
                    PRIMARY KEY(equipment_id,revision)
                );
                CREATE TABLE IF NOT EXISTS fleet_scans (
                    id INTEGER PRIMARY KEY, entry_id INTEGER NOT NULL REFERENCES fleet_entries(id),
                    filename TEXT NOT NULL, content BLOB NOT NULL, digest TEXT NOT NULL,
                    author TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE(entry_id,digest)
                );
            """)

    def _actor(self, token):
        user = self.journal.auth.get_user_by_session(token)
        if not user or user.get("status") != "active" or user.get("must_change_password"):
            raise PermissionError("Требуется действующий вход")
        return user

    @staticmethod
    def _access(user, org, *, write=False):
        roles = set(user.get("organization_roles", {}).get(org, ()))
        if user.get("is_platform_admin") or roles.intersection({"admin", "fleet"}):
            return True
        if not write and "dispatcher" in roles:
            return False
        raise PermissionError("Нет доступа к оформлению техники этой организации")

    @staticmethod
    def _machine(conn, machine_id):
        row = conn.execute("""SELECT id,name,organization_id,archived,registration_number,fleet_number,
                                     equipment_name,equipment_category,licence_kind,licence_mark,revision,working_name
                              FROM shift_references WHERE id=? AND kind='equipment'""", (machine_id,)).fetchone()
        if not row:
            raise PermissionError("Техника недоступна")
        return dict(row)

    def editable_organizations(self, token):
        user = self._actor(token)
        return {org["id"]: org["name"] for org in self.journal._directory(user)
                if user.get("is_platform_admin") or
                {"admin", "fleet"}.intersection(user.get("organization_roles", {}).get(org["id"], ()))}

    def save_machine(self, token, *, organization_id, name, registration_number="", fleet_number="",
                     equipment_category="", licence_kind="", licence_mark="", record_id=None, revision=None,
                     working_name=None, specifications=None):
        user = self._actor(token)
        self._access(user, organization_id, write=True)
        if organization_id not in {row["id"] for row in self.journal._directory(user)}:
            raise PermissionError("Организация недоступна")
        if record_id is not None and revision is None:
            raise ValueError("Откройте карточку заново")
        if not name or not name.strip():
            raise ValueError("Укажите марку и модель техники.")
        specs = fleet_specs.normalize(specifications) if specifications is not None else None
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            caption = self.journal._write_reference(
                user, "equipment", name, organization_id=organization_id, record_id=record_id, revision=revision,
                registration_number=registration_number, fleet_number=fleet_number, equipment_category=equipment_category,
                licence_kind=licence_kind, licence_mark=licence_mark, working_name=working_name, fleet_card=True,
                transaction=conn)
            if specs is not None:
                mid, version = conn.execute("""SELECT id,revision FROM shift_references
                    WHERE organization_id=? AND kind='equipment' AND name_key=?""",
                    (organization_id, caption.casefold())).fetchone()
                if specs != self._specifications(conn, mid)["specifications"]:
                    conn.execute("""INSERT INTO fleet_specifications(equipment_id,revision,payload,author,created_at)
                                    VALUES(?,?,?,?,?)""", (mid, version, json.dumps(specs, ensure_ascii=False),
                                    user["username"], datetime.now(timezone.utc).isoformat()))
            return caption

    @staticmethod
    def _specifications(conn, mid):
        row = conn.execute("""SELECT payload,author,created_at FROM fleet_specifications
                              WHERE equipment_id=? ORDER BY revision DESC LIMIT 1""", (mid,)).fetchone()
        return dict(specifications=json.loads(row["payload"]) if row else {},
                    specifications_stamp=dict(author=row["author"], created_at=row["created_at"]) if row else None)

    def machines(self, token):
        user = self._actor(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            return self._machines_for(conn, user)

    @classmethod
    def _machines_for(cls, conn, user):
        result = []
        equipment = conn.execute("""SELECT id,name,organization_id,archived,registration_number,fleet_number,working_name
                                    FROM shift_references WHERE kind='equipment' ORDER BY name_key""")
        history = defaultdict(list)
        for row in conn.execute("""SELECT e.* FROM fleet_entries e WHERE NOT EXISTS
                    (SELECT 1 FROM fleet_entries n WHERE n.previous=e.id) ORDER BY day DESC,id DESC"""):
            history[row["equipment_id"]].append(dict(row))
        for row in equipment:
            try:
                private = cls._access(user, row["organization_id"])
            except PermissionError:
                continue
            result.append(_summary(dict(row, private=private), history[row["id"]], private))
        return result

    def detail(self, token, machine_id):
        user = self._actor(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            machine = self._machine(conn, machine_id)
            self._access(user, machine["organization_id"], write=True)
            machine.update(self._specifications(conn, machine_id))
            machine["former_names"] = [dict(r) for r in conn.execute("""
                SELECT name,actor,changed_at FROM shift_equipment_names
                WHERE equipment_id=? ORDER BY id DESC""", (machine_id,))]
            entries = [dict(r) for r in conn.execute("""SELECT * FROM fleet_entries
                       WHERE equipment_id=? ORDER BY day DESC,id DESC""", (machine_id,))]
            replaced = {r["previous"] for r in entries}
            current = [r for r in entries if r["id"] not in replaced]
            machine["passport_identifier"] = next((r["party"] for r in current if r["kind"] == "passport"), "")
            scans = [dict(r) for r in conn.execute("""SELECT s.id,entry_id,filename,s.author,s.created_at
                FROM fleet_scans s JOIN fleet_entries e ON e.id=s.entry_id
                WHERE e.equipment_id=? ORDER BY s.id DESC""", (machine_id,))]
            return dict(_summary(machine, current, True), entries=current, scans=scans,
                        corrections=[r for r in entries if r["id"] in replaced])

    def record(self, token, machine_id, data, *, previous=None):
        user = self._actor(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            machine = self._machine(conn, machine_id)
            self._access(user, machine["organization_id"], write=True)
            previous_day = None
            if previous is not None:
                old = conn.execute("""SELECT day FROM fleet_entries e WHERE e.id=?
                        AND equipment_id=? AND kind=? AND NOT EXISTS
                        (SELECT 1 FROM fleet_entries n WHERE n.previous=e.id)""",
                        (previous, machine_id, data.get("kind"))).fetchone()
                if not old:
                    raise ValueError("Запись уже изменена или недоступна. Обновите карточку.")
                previous_day = old["day"]
            fields = _fields(data, previous_day=previous_day)
            if fields.get("confirmed"):
                changes = conn.execute("""SELECT kind,day FROM fleet_entries e WHERE equipment_id=?
                       AND kind IN ('owner','purchase','sale') AND NOT EXISTS
                       (SELECT 1 FROM fleet_entries n WHERE n.previous=e.id)
                       ORDER BY day DESC,id DESC LIMIT 1""", (machine_id,)).fetchone()
                if not changes or changes["kind"] == "sale" or changes["day"] > fields["day"] or machine["archived"]:
                    raise ValueError("Проверьте собственника и дату. Для архива или проданной машины подтверждение недоступно.")
            fields.update(equipment_id=machine_id, previous=previous, author=user["username"],
                          created_at=datetime.now(timezone.utc).isoformat())
            keys = ",".join(fields)
            marks = ",".join("?" for _ in fields)
            return conn.execute(f"INSERT INTO fleet_entries({keys}) VALUES({marks})", tuple(fields.values())).lastrowid

    def attach(self, token, machine_id, entry_id, filename, content):
        user = self._actor(token)
        filename = safe_filename(filename)
        signature = SCAN_TYPES.get(PurePath(filename).suffix.lower())
        if not isinstance(content, bytes) or not 0 < len(content) <= MAX_FILE_BYTES:
            raise ValueError("Нужен непустой скан до 16 МБ")
        if not signature or not content.startswith(signature):
            raise ValueError("Проверьте формат скана: PDF, JPG, PNG или TIFF")
        digest = hashlib.sha256(content).hexdigest()
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._access(user, self._machine(conn, machine_id)["organization_id"], write=True)
            if not conn.execute("""SELECT 1 FROM fleet_entries WHERE id=? AND equipment_id=?
                  AND NOT EXISTS (SELECT 1 FROM fleet_entries WHERE previous=?)""",
                                (entry_id, machine_id, entry_id)).fetchone():
                raise ValueError("Запись изменилась. Выберите документ заново.")
            result = conn.execute("""INSERT INTO fleet_scans(entry_id,filename,content,digest,author,created_at)
                  VALUES(?,?,?,?,?,?) ON CONFLICT(entry_id,digest) DO NOTHING""",
                                  (entry_id, filename, content, digest, user["username"],
                                   datetime.now(timezone.utc).isoformat()))
            return bool(result.rowcount)

    def download(self, token, machine_id, scan_id):
        user = self._actor(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            self._access(user, self._machine(conn, machine_id)["organization_id"], write=True)
            row = conn.execute("""SELECT filename,content,digest FROM fleet_scans s
                JOIN fleet_entries e ON e.id=s.entry_id WHERE s.id=? AND e.equipment_id=?""",
                               (scan_id, machine_id)).fetchone()
            if not row:
                raise PermissionError("Скан недоступен")
            if hashlib.sha256(row["content"]).hexdigest() != row["digest"]:
                raise ValueError("Скан повреждён. Сверьте его с оригиналом.")
            return row["filename"], row["content"]
