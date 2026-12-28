"""Printable monthly statements of vehicle services agreed with a counterparty."""

import calendar
import hashlib
import json
import math
import re
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from io import BytesIO
from itertools import groupby

from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.properties import PageSetupProperties

from . import shift_time
from .shift_operations import describe_work_lines, trips_in_lines
from .shift_payroll import period

DELIVERY_LABELS = {"draft": "Не сдан", "sent": "Сдан", "correction": "Изменён, требуется пересдача"}
LOCKED = "Реестр сдан заказчику. Сначала откройте его на исправление с указанием причины."


def migrate(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_waybill_registers (
        organization_id TEXT NOT NULL, month TEXT NOT NULL, partner TEXT NOT NULL,
        organization TEXT NOT NULL, revision INTEGER NOT NULL, rows_json TEXT NOT NULL,
        PRIMARY KEY (organization_id,month,partner))""")
    if "delivery" not in {r[1] for r in conn.execute("PRAGMA table_info(shift_waybill_registers)")}:
        conn.execute("""ALTER TABLE shift_waybill_registers ADD COLUMN delivery TEXT NOT NULL DEFAULT 'draft'
                        CHECK(delivery IN ('draft','sent','correction'))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_register_events (
        id INTEGER PRIMARY KEY, organization_id TEXT NOT NULL, month TEXT NOT NULL, partner TEXT NOT NULL,
        organization TEXT NOT NULL, revision INTEGER NOT NULL, action TEXT NOT NULL, actor TEXT NOT NULL,
        actor_name TEXT NOT NULL, created_at TEXT NOT NULL, reason TEXT NOT NULL, rows_json TEXT NOT NULL,
        UNIQUE(organization_id,month,partner,revision))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_register_locks (
        shift_id INTEGER PRIMARY KEY REFERENCES shifts(id), event_id INTEGER NOT NULL REFERENCES shift_register_events(id))""")
    # Guard all writers, including restore, bulk operations and already-open forms.
    for table, field, actions in (("shifts", "id", ("UPDATE", "DELETE")),
                                  ("shift_waybill_documents", "shift_id", ("INSERT", "UPDATE", "DELETE"))):
        for action in actions:
            record = "NEW" if action == "INSERT" else "OLD"
            conn.execute(f"""CREATE TRIGGER IF NOT EXISTS guard_sent_{table}_{action} BEFORE {action} ON {table}
                WHEN EXISTS (SELECT 1 FROM shift_register_locks WHERE shift_id={record}.{field})
                BEGIN SELECT RAISE(ABORT, 'shift_register_locked'); END""")
    customer_minutes = shift_time.CUSTOMER_MINUTES.replace("time_lines", "NEW.time_lines").replace(
        "work_minutes", "NEW.work_minutes")
    for action in ("UPDATE", "INSERT"):
        conn.execute(f"""CREATE TRIGGER IF NOT EXISTS guard_add_to_sent_{action} BEFORE {action} ON shifts
            WHEN NEW.status='approved' AND NEW.deleted=0 AND NEW.entry_type='vehicle' AND NEW.partner<>''
            AND EXISTS (SELECT 1 FROM shift_waybill_registers WHERE organization_id=NEW.organization_id
                AND month=substr(NEW.work_date,1,7) AND partner=NEW.partner AND organization=NEW.organization AND delivery='sent')
            AND (NEW.cargo_lines<>'[]' OR {customer_minutes}>0)
            BEGIN SELECT RAISE(ABORT, 'shift_register_locked'); END""")
    # Original register precision is independent of the minute-based timesheet.
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_register_sources (
        shift_id INTEGER PRIMARY KEY REFERENCES shifts(id), source_key TEXT NOT NULL,
        hours_hundredths INTEGER, rate_kopecks INTEGER, source_total TEXT NOT NULL)""")


def register_key(shift):
    key = [shift[k] for k in ("organization", "partner", "work_date", "shift_number",
        "equipment", "workplace", "waybill_number", "work_minutes", "cargo_lines")]
    if "workplace_parts" in shift.keys() and shift["workplace_parts"] != "[]":
        key.append(json.loads(shift["workplace_parts"]))
    return json.dumps(key, ensure_ascii=False)


def _row_id(row):
    return row["shift_id"], row.get("part", 0)


def _site_rows(conn, org, shift, row, original):
    parts = json.loads(shift["workplace_parts"])
    if not parts or not row["hours"]:
        yield row
        return
    for index, part in enumerate(parts, 1):
        item = dict(row, part=index, workplace=part["workplace"], hours=part["minutes"] / 60)
        if index > 1:
            item.pop("other_time", None)
            item.update(duty_hours=None, duty_rate_with_vat=None, trips=None, fuel_used=None, fuel_filled=None, work="")
            if not original or not original["rate_kopecks"]:
                rates = shift_time.rates(conn, org, "bill", shift["work_date"], shift["equipment"], part["workplace"])
                item["rate_with_vat"] = shift_time.hour_price(rates["work"]) / 100 if "work" in rates else None
        yield item


def _dates(month):
    first = period(month)
    return first, first.replace(day=calendar.monthrange(first.year, first.month)[1])


_VEHICLES = """organization_id=? AND work_date BETWEEN ? AND ?
               AND deleted=0 AND entry_type='vehicle' AND (cargo_lines<>'[]' OR """ + shift_time.CUSTOMER_MINUTES + ">0)"
_ELIGIBLE = _VEHICLES + " AND status='approved'"

_TEXT = {"waybill_number": 200, "equipment": 200, "registration_number": 32, "workplace": 200,
         "employee_name": 200, "work": 32767}
_NUMBERS = {"hours": (24, 18), "duty_hours": (24, 18), "trips": (9999999, 0),
            "tonnes": (9999999, 3), "tonne_rate": (999999999, 2),
            "fuel_used": (9999999, 3), "fuel_filled": (9999999, 3),
            "rate_with_vat": (999999999, 2), "duty_rate_with_vat": (999999999, 2)}
_CONFLICT = "Реестр изменился. Откройте его заново перед сохранением или печатью."


def _number(key, value):
    if value in (None, "") and key != "hours":
        return None
    maximum, places = _NUMBERS[key]
    try:
        result = Decimal(str(value).replace(",", "."))
        if not result.is_finite() or not 0 <= result <= maximum or result != round(result, places):
            raise ValueError
        return int(result) if not places else float(result)
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError(f"Проверьте значение в графе «{_LABELS[key]}».") from None


def _clean(row, month):
    try:
        day = date.fromisoformat(str(row["work_date"]))
        shift = Decimal(str(row["shift_number"]))
        if day.isoformat()[:7] != month or shift not in (1, 2, 3):
            raise ValueError
    except (KeyError, TypeError, ValueError, InvalidOperation):
        raise ValueError("Дата должна быть в выбранном месяце, номер смены — от 1 до 3.") from None
    clean = {"shift_id": row["shift_id"], "work_date": day.isoformat(), "shift_number": int(shift)}
    for key, limit in _TEXT.items():
        value = row.get(key) or ""
        if not isinstance(value, str) or len(value) > limit or any(ord(c) < 32 and c not in "\t\n\r" for c in value):
            raise ValueError(f"Проверьте значение в графе «{_LABELS[key]}».")
        clean[key] = value.strip()
    for key in _NUMBERS:
        clean[key] = _number(key, row.get(key))
    return clean


def _source_rows(conn, org, month, *, partner=None, snapshots=()):
    from .waybill_documents import equipment_parts, register_details

    for shift in conn.execute(f"""SELECT id, organization, work_date, waybill_number, equipment, registration_number,
            assigned_equipment, assigned_registration_number, crew_rental_id,
            workplace, COALESCE(NULLIF(assigned_employee_name,''), employee_name) AS employee_name,
            shift_number, work_minutes, workplace_parts, repair_minutes, time_lines, work_lines, trip_count,
            cargo_lines, partner
            FROM shifts WHERE {_ELIGIBLE} AND partner<>'' AND (? IS NULL OR partner=?)
            ORDER BY equipment, registration_number, work_date, shift_number, id""",
            (org, *(day.isoformat() for day in _dates(month)), partner, partner)):
        if (shift["partner"], shift["organization"].casefold()) in snapshots:
            continue
        lines = [v for v in json.loads(shift["work_lines"]) if not shift_time.internal(v["work"])]
        trips = shift["trip_count"] or trips_in_lines(lines)
        worked = describe_work_lines(lines)
        details = register_details(conn, shift["id"])
        # The displayed machine and its plate belong to one snapshot. Do not reprice the shift.
        machine = shift["assigned_equipment"] or shift["equipment"]
        plate = shift["assigned_registration_number"] if shift["assigned_equipment"] else shift["registration_number"]
        model, fleet = equipment_parts(machine, plate)
        row = {key: shift[key] for key in ("work_date", "waybill_number", "workplace", "employee_name", "shift_number")}
        if shift["crew_rental_id"]:
            row["crew_rental"] = True
        row["registration_number"] = plate
        payable = {v["code"]: v for v in shift_time.lines(shift) if shift_time.billable(v)}
        cargo = json.loads(shift["cargo_lines"])
        if not payable and not cargo:
            continue
        original = conn.execute("""SELECT hours_hundredths,rate_kopecks FROM shift_register_sources
                                   WHERE shift_id=? AND source_key=?""", (shift["id"], register_key(shift))).fetchone()
        rates = shift_time.rates(conn, org, "bill", shift["work_date"], shift["equipment"], shift["workplace"])

        def customer_price(code):
            return shift_time.hour_price(rates[code]) / 100 if code in rates and code in payable else None

        row.update(shift_id=shift["id"], equipment=f"{model} · борт {fleet}" if fleet else model,
                   hours=payable["work"]["minutes"] / 60 if "work" in payable else 0,
                   work=worked if shift_time.internal(details.get("work") or "") else details.get("work") or worked,
                   trips=trips or None, duty_hours=None, fuel_used=None,
                   fuel_filled=None, rate_with_vat=customer_price("work"), duty_rate_with_vat=customer_price("duty"))
        if "duty" in payable:
            row["duty_hours"] = payable["duty"]["minutes"] / 60
        extra = [dict(work=v["label"], hours=v["minutes"]/60, rate_with_vat=customer_price(code))
                 for code, v in payable.items() if code not in ("work", "duty")]
        if extra:
            row["other_time"] = extra
        if cargo:
            row.pop("other_time", None)
            row.update(tonnes=sum(line["kg"] for line in cargo) / 1000,
                       tonne_rate=original["rate_kopecks"] / 100 if original and original["rate_kopecks"] else None,
                       work="ТН: " + ", ".join(line["number"] for line in cargo),
                       trips=None, hours=0, rate_with_vat=None, duty_hours=None, duty_rate_with_vat=None)
        elif original and "work" in payable:
            if original["hours_hundredths"] is not None:
                row["hours"] = original["hours_hundredths"] / 100
            if original["rate_kopecks"]:
                row["rate_with_vat"] = original["rate_kopecks"] / 100
        if original:
            row["source_precision"] = True
        for key in ("fuel_used", "fuel_filled", "trips"):
            if cargo and key == "trips":
                continue
            if details.get(key) not in (None, "") and row[key] is None:
                try:
                    row[key] = _number(key, details[key])
                except ValueError:
                    pass  # Free-text fields on a printed form may contain units or explanatory notes.
        for item in _site_rows(conn, org, shift, row, original):
            projection = json.dumps([shift["organization"], item], ensure_ascii=False, sort_keys=True)
            item["origin_revision"] = hashlib.sha256(projection.encode()).hexdigest()
            yield shift["partner"], shift["organization"], item


def _source(conn, org, month, partner):
    rows = []
    issuer = ""
    for _, name, row in _source_rows(conn, org, month, partner=partner):
        if issuer and name.casefold() != issuer.casefold():
            raise ValueError("Смены оформлены от разных исполнителей. Откройте «Книгу реестров за месяц» "
                             "и выберите исполнителя для просмотра и выгрузки.")
        issuer = issuer or name
        rows.append(row)
    return issuer, rows


class WaybillRegisters:
    def __init__(self, journal):
        self.journal = journal

    def _authorize(self, token, org):
        if org not in self.journal.organizations(token, manage=True):
            raise PermissionError("Для реестра нужен доступ диспетчера к организации.")

    def partners(self, token, organization_id, month):
        self._authorize(token, organization_id)
        with self.journal._connection() as conn:
            return self._partners(conn, organization_id, month)

    def overview(self, token, organization_id, month):
        """Include unfinished shifts for review only, never for a customer workbook."""
        self._authorize(token, organization_id)
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            result = {name: dict(ready=True, approved=0, pending=0)
                      for name in self._partners(conn, organization_id, month)}
            for name, delivery in conn.execute("""SELECT partner,delivery FROM shift_waybill_registers
                    WHERE organization_id=? AND month=? AND delivery<>'draft'""", (organization_id, month)):
                result[name]["delivery"] = delivery
            for name, approved, pending in conn.execute(f"""
                    SELECT partner, sum(status='approved'), sum(status<>'approved')
                    FROM shifts WHERE {_VEHICLES} AND partner<>'' GROUP BY partner""",
                    (organization_id, *(day.isoformat() for day in _dates(month)))):
                result.setdefault(name, dict(ready=False)).update(approved=approved, pending=pending)
            return {key: result[key] for key in sorted(result, key=str.casefold)}

    def review(self, token, organization_id, month, partner):
        self._authorize(token, organization_id)
        if not isinstance(partner, str) or not partner.strip():
            raise ValueError("Выберите контрагента.")
        with self.journal._connection() as conn:
            result = []
            for record in conn.execute(f"""
                SELECT id, revision, work_date, shift_number, waybill_number,
                       COALESCE(NULLIF(assigned_equipment,''), equipment) AS equipment,
                       COALESCE(NULLIF(assigned_employee_name,''), employee_name) AS employee_name,
                       work_minutes, time_lines, status, organization, cargo_lines, crew_rental_id
                FROM shifts WHERE {_VEHICLES} AND partner=?
                ORDER BY work_date, shift_number, id""",
                (organization_id, *(day.isoformat() for day in _dates(month)), partner)):
                parts = [v for v in shift_time.lines(record) if shift_time.billable(v)]
                cargo = json.loads(record["cargo_lines"])
                if not parts and not cargo:
                    continue
                row = dict(record)
                if row.pop("crew_rental_id"):
                    row["crew_rental"] = True
                del row["time_lines"]
                del row["cargo_lines"]
                if cargo:
                    parts = []
                    row["tonnes"] = sum(line["kg"] for line in cargo) / 1000
                row["work_minutes"] = next((v["minutes"] for v in parts if v["code"] == "work"), 0)
                row["other_time"] = {v["label"]: v["minutes"] for v in parts if v["code"] != "work"}
                result.append(row)
            return result

    @staticmethod
    def _partners(conn, org, month, *, include_pending=False):
        condition = _VEHICLES if include_pending else _ELIGIBLE
        partners = conn.execute(f"""SELECT partner FROM shifts WHERE {condition} AND partner<>''
            UNION SELECT partner FROM shift_waybill_registers WHERE organization_id=? AND month=?""",
            (org, *(day.isoformat() for day in _dates(month)), org, month))
        return sorted((r[0] for r in partners), key=str.casefold)

    @staticmethod
    def _read(conn, org, month, partner):
        _dates(month)
        if not isinstance(partner, str) or not partner.strip() or len(partner) > 200:
            raise ValueError("Выберите контрагента.")
        saved = conn.execute("""SELECT organization, revision, rows_json, delivery FROM shift_waybill_registers
            WHERE organization_id=? AND month=? AND partner=?""", (org, month, partner)).fetchone()
        if saved:
            issuer, revision, raw, delivery = saved
            rows = json.loads(raw)
        else:
            issuer, rows = _source(conn, org, month, partner)
            revision = 0
            delivery = "draft"
            if not rows:
                raise ValueError("У контрагента за этот месяц нет подтверждённых смен с техникой.")
        return dict(organization_id=org, month=month, organization=issuer, partner=partner,
                    revision=revision, rows=rows, delivery=delivery)

    def open(self, token, organization_id, month, partner):
        self._authorize(token, organization_id)
        with self.journal._connection() as conn:
            return self._read(conn, organization_id, month, partner)

    @staticmethod
    def _write(conn, doc, rows):
        if doc["delivery"] == "sent":
            raise ValueError(LOCKED)
        revision = doc["revision"] + 1
        conn.execute("""INSERT INTO shift_waybill_registers(organization_id,month,partner,organization,revision,rows_json)
            VALUES(?,?,?,?,?,?) ON CONFLICT(organization_id,month,partner) DO UPDATE SET
                revision=excluded.revision, rows_json=excluded.rows_json""",
            (doc["organization_id"], doc["month"], doc["partner"], doc["organization"], revision,
             json.dumps(rows, ensure_ascii=False, allow_nan=False)))
        return dict(doc, revision=revision, rows=rows)

    @staticmethod
    def _checked(conn, org, month, partner, revision):
        doc = WaybillRegisters._read(conn, org, month, partner)
        if type(revision) is not int or revision != doc["revision"]:
            raise ValueError(_CONFLICT)
        return doc

    @staticmethod
    def _reconciled(conn, doc):
        issuer, source = _source(conn, doc["organization_id"], doc["month"], doc["partner"])
        if not source or issuer.casefold() != doc["organization"].casefold():
            raise ValueError("Нет подтверждённых смен этого исполнителя. Проверьте смены реестра.")
        previous = {_row_id(r): r for r in doc["rows"]}
        # Preserve manual edits on rows whose underlying customer data did not change.
        return [previous[_row_id(r)] if previous.get(_row_id(r), {}).get("origin_revision") == r["origin_revision"]
                else r for r in source]

    def reconcile(self, token, org, month, partner, revision):
        self._authorize(token, org)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            doc = self._checked(conn, org, month, partner, revision)
            if doc["delivery"] == "sent":
                raise ValueError(LOCKED)
            return self._write(conn, doc, self._reconciled(conn, doc))

    def change_delivery(self, token, org, month, partner, revision, action, reason=""):
        self._authorize(token, org)
        user = self.journal._user(token)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            doc = self._checked(conn, org, month, partner, revision)
            if not revision:
                raise ValueError("Сохраните реестр перед сдачей.")
            if action == "sent" and doc["delivery"] != "sent":
                pending = conn.execute(f"""SELECT id,work_date,waybill_number FROM shifts
                    WHERE {_VEHICLES} AND partner=? AND organization=? AND status<>'approved'
                    ORDER BY work_date,id LIMIT 1""",
                    (org, *(day.isoformat() for day in _dates(month)), partner, doc["organization"])).fetchone()
                if pending:
                    from .work_shifts import _shift_link
                    raise ValueError(f"Нельзя отметить сдачу: не подтверждена {_shift_link(pending)}. "
                                     "Проверьте смену и сверьте реестр повторно.")
                current = self._reconciled(conn, doc)
                if {_row_id(r): r for r in current} != {_row_id(r): r for r in doc["rows"]}:
                    raise ValueError("Путевые или состав смен изменились. Сверьте реестр со сменами перед сдачей.")
                reason = ""
            elif action == "correction" and doc["delivery"] == "sent":
                if not isinstance(reason, str) or not 10 <= len(reason.strip()) <= 1000:
                    raise ValueError("Укажите причину исправления от 10 до 1000 символов.")
            else:
                raise ValueError("Этот переход статуса реестра недоступен.")
            event = conn.execute("""INSERT INTO shift_register_events(organization_id,month,partner,organization,
                revision,action,actor,actor_name,created_at,reason,rows_json) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                (org, month, partner, doc["organization"], revision + 1, action, user["username"],
                 user.get("display_name") or user["username"], datetime.now(timezone.utc).isoformat(),
                 reason.strip(), json.dumps(doc["rows"], ensure_ascii=False) if action == "sent" else "[]")).lastrowid
            if action == "sent":
                conn.executemany("INSERT INTO shift_register_locks(shift_id,event_id) VALUES(?,?)",
                                 [(sid, event) for sid in sorted({r["shift_id"] for r in doc["rows"]})])
            else:
                conn.execute("""DELETE FROM shift_register_locks WHERE event_id IN
                    (SELECT id FROM shift_register_events WHERE organization_id=? AND month=? AND partner=?)""",
                    (org, month, partner))
            conn.execute("""UPDATE shift_waybill_registers SET delivery=?,revision=revision+1
                WHERE organization_id=? AND month=? AND partner=?""", (action, org, month, partner))
            return dict(doc, revision=revision+1, delivery=action)

    def history(self, token, org, month, partner):
        self._authorize(token, org)
        with self.journal._connection() as conn:
            return [dict(r) for r in conn.execute("""SELECT revision,action,actor_name,created_at,reason
                FROM shift_register_events WHERE organization_id=? AND month=? AND partner=? ORDER BY revision DESC""",
                (org, month, partner))]

    def delivered_xlsx(self, token, org, month, partner, revision):
        self._authorize(token, org)
        with self.journal._connection() as conn:
            event = conn.execute("""SELECT organization,rows_json FROM shift_register_events
                WHERE organization_id=? AND month=? AND partner=? AND revision=? AND action='sent'""",
                (org, month, partner, revision)).fetchone()
        if not event:
            raise ValueError("Сданная версия не найдена.")
        return _workbook([dict(organization=event[0], month=month, partner=partner,
                               rows=json.loads(event[1]))], monthly=False)

    def save(self, token, organization_id, month, partner, revision, rows):
        self._authorize(token, organization_id)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            doc = self._checked(conn, organization_id, month, partner, revision)
            if doc["delivery"] == "sent":
                raise ValueError(LOCKED)
            if not isinstance(rows, list) or any(not isinstance(r, dict) or type(r.get("shift_id")) is not int for r in rows):
                raise ValueError("Некорректные строки реестра.")
            originals = {_row_id(r): r for r in doc["rows"]}
            if (any(type(r.get("part", 0)) is not int for r in rows)
                    or sorted(map(_row_id, rows)) != sorted(originals)):
                raise ValueError("Состав смен изменился. Откройте реестр заново.")
            if not revision and any(row.get("origin_revision") != originals[_row_id(row)].get("origin_revision") for row in rows):
                raise ValueError("Исходные путевые изменились. Откройте реестр заново.")
            cleaned = []
            for row in rows:
                original = originals[_row_id(row)]
                clean = dict(_clean(row, month), origin_revision=original.get("origin_revision"))
                if original.get("part"):
                    clean["part"] = original["part"]
                    if any(clean[k] != original[k] for k in ("hours", "workplace", "work_date", "shift_number", "waybill_number")):
                        raise ValueError("Измените распределение часов и реквизиты путевого в карточке смены")
                if original.get("crew_rental"):
                    if clean["employee_name"] != original["employee_name"]:
                        raise ValueError("Исполнителя по аренде изменяйте в смене, затем сверьте реестр.")
                    clean["crew_rental"] = True
                is_cargo = original.get("tonnes") is not None
                if is_cargo and (not clean["tonnes"] or any(clean[k] is not None for k in
                        ("trips", "duty_hours", "rate_with_vat", "duty_rate_with_vat")) or clean["hours"]):
                    raise ValueError("Для перевозки укажите тонны и тариф за тонну, без часов и рейсов")
                if not is_cargo and (clean["tonnes"] is not None or clean["tonne_rate"] is not None):
                    raise ValueError("Для расчёта по тоннам добавьте накладные в смену")
                if original.get("source_precision"):
                    clean["source_precision"] = True
                extra = original.get("other_time")
                if extra:
                    clean["other_time"] = extra
                cleaned.append(clean)
            return self._write(conn, doc, cleaned)

    def refresh(self, token, organization_id, month, partner, revision):
        self._authorize(token, organization_id)
        with self.journal._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            doc = self._checked(conn, organization_id, month, partner, revision)
            if doc["delivery"] == "sent":
                raise ValueError(LOCKED)
            issuer, source = _source(conn, organization_id, month, partner)
            if source and issuer.casefold() != doc["organization"].casefold():
                raise ValueError("Организация новых смен отличается от исполнителя сохранённого реестра.")
            known = {r["shift_id"] for r in doc["rows"]}
            additional = [r for r in source if r["shift_id"] not in known]
            if revision and not additional:
                return doc
            return self._write(conn, doc, doc["rows"] + additional)

    def xlsx(self, token, organization_id, month, partner, *, revision=None):
        doc = self.open(token, organization_id, month, partner)
        if revision is not None and revision != doc["revision"]:
            raise ValueError(_CONFLICT)
        return _workbook([doc], monthly=False)

    def month_preview(self, token, organization_id, month):
        """One sheet per issuer and partner within a single authorized journal."""
        self._authorize(token, organization_id)
        documents = {}
        with self.journal._connection() as conn:
            conn.execute("BEGIN")
            for partner, issuer, revision, raw, delivery in conn.execute("""
                    SELECT partner, organization, revision, rows_json, delivery FROM shift_waybill_registers
                    WHERE organization_id=? AND month=?""", (organization_id, month)):
                documents[partner, issuer.casefold()] = dict(organization_id=organization_id, month=month,
                    organization=issuer, partner=partner, revision=revision, rows=json.loads(raw), delivery=delivery)
            # A saved statement freezes only its own issuer, even for a shared customer.
            snapshots = set(documents)
            for partner, issuer, row in _source_rows(conn, organization_id, month, snapshots=snapshots):
                key = (partner, issuer.casefold())
                if key not in documents:
                    documents[key] = dict(organization_id=organization_id, month=month, organization=issuer,
                                          partner=partner, revision=0, rows=[], delivery="draft")
                documents[key]["rows"].append(row)
        return sorted(documents.values(), key=lambda d: (d["organization"].casefold(), d["partner"].casefold(),
                                                         d["partner"]))

    def month_book(self, token, organization_id, month, *, issuer=None, expected=None, indices=None):
        def selected(docs):
            if issuer is None:
                return docs
            if not isinstance(issuer, str) or not issuer.strip():
                raise ValueError("Выберите исполнителя.")
            return [doc for doc in docs if doc["organization"].casefold() == issuer.casefold()]

        documents = selected(self.month_preview(token, organization_id, month))
        if expected is not None and documents != selected(expected):
            raise ValueError("Состав или данные книги изменились. Обновите просмотр перед скачиванием.")
        if not documents:
            if issuer is not None:
                raise ValueError("У выбранного исполнителя за этот месяц нет реестров.")
            raise ValueError("За этот месяц нет реестров и подтверждённых смен с контрагентом.")
        # Indices refer to the issuer's verified preview, in the order of the filtered table.
        if indices is not None:
            if (expected is None or not isinstance(indices, list) or not indices
                    or any(type(i) is not int or not 0 <= i < len(documents) for i in indices)
                    or len(indices) != len(set(indices))):
                raise ValueError("Проверьте выбор реестров в книге.")
            documents = [documents[i] for i in indices]
        return _workbook(documents, monthly=True)


_LAYOUT = [
    ("work_date", "Дата п/л", 13), ("waybill_number", "№ п/л", 12), ("shift_number", "Смена", 8),
    ("equipment", "Техника по назначению", 24), ("registration_number", "Госномер", 14),
    ("employee_name", "Водитель по назначению", 27), ("workplace", "Объект", 22), ("work", "Выполненная работа", 30),
    ("hours", "Отработано, ч", 13), ("duty_hours", "Техдежурство, ч", 14),
    ("tonnes", "Груз, т", 13), ("tonne_rate", "Тариф за тонну с НДС, руб.", 16),
    ("trips", "Рейсы", 9), ("fuel_used", "Расход топлива, л", 13), ("fuel_filled", "Заправка, л", 13),
    ("rate_with_vat", "Тариф за час с НДС, руб.", 15), ("work_amount", "Работа с НДС, руб.", 15),
    ("duty_rate_with_vat", "Тариф техдежурства за час с НДС, руб.", 15), ("duty_amount", "Техдежурство с НДС, руб.", 15),
    ("amount", "Стоимость с НДС, руб.", 16),
]
_LABELS = {key: title for key, title, _ in _LAYOUT}
_AMOUNTS = {"amount", "work_amount", "duty_amount"}


def _literal(cell, value):
    cell.value = ILLEGAL_CHARACTERS_RE.sub(" ", value) if isinstance(value, str) else value
    if isinstance(value, str):
        cell.data_type = "s"  # Codes and user-entered labels are always literal Excel text.


def _summary_row(ws, row, title, start, end, layout, letters):
    first_quantity = next(i for i, (key, _, _) in enumerate(layout, 1) if key in {"hours", "tonnes"})
    ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=first_quantity-1)
    _literal(ws.cell(row, 1), title)
    ws.cell(row, 1).alignment = Alignment(wrap_text=True, vertical="center")
    dates = f'{letters["work_date"]}{start}:{letters["work_date"]}{end}'
    for i, (key, _, _) in enumerate(layout, 1):
        cell = ws.cell(row, i)
        if key in {"hours", "tonnes", "duty_hours", "trips", "fuel_used", "fuel_filled"} | _AMOUNTS:
            span = f"{letters[key]}{start}:{letters[key]}{end}"
            # Dates are numeric on detail rows. Subtotal labels are text and cannot be counted twice.
            summed = f'SUMIF({dates},">0",{span})'
            cell.value = f'=IF(COUNTBLANK({span}),"",{summed})' if key in _AMOUNTS else f'=IF(COUNT({span}),{summed},"")'
            cell.number_format = '#,##0.00' if key in _AMOUNTS else "0.###"
        cell.font = Font(name="Arial", size=10, bold=True)
        cell.fill = PatternFill("solid", fgColor="DCE7F0")
    ws.row_dimensions[row].height = 25


def _charge(quantity, rate, *, source_precision=False):
    product = f"{quantity}*{rate}"
    if not source_precision:
        product = f"ROUND({product},2)"
    return f'=IF({quantity}=0,0,IF({rate}="","",{product}))'


def _sheet_title(partner, used):
    base = re.sub(r"[\\/:?*\[\]\x00-\x1f]+", " ", partner).strip(" '") or "Контрагент"
    i = 1
    while True:
        suffix = "" if i == 1 else f" ({i})"
        # Excel limits sheet names to 31 UTF-16 units, including any collision suffix.
        head = base.encode("utf-16-le")[:(31-len(suffix))*2].decode("utf-16-le", errors="ignore").rstrip(" '")
        name = head + suffix
        if name.casefold() not in used:
            used.add(name.casefold())
            return name
        i += 1


def _workbook(documents, *, monthly):
    book = Workbook()
    book.remove(book.active)
    used = {"history"}  # Reserved worksheet name in Excel.
    multiple_issuers = len({doc["organization"].casefold() for doc in documents}) > 1
    for doc in documents:
        name = f'{doc["organization"][:14]} — {doc["partner"]}' if multiple_issuers else doc["partner"]
        title = _sheet_title(name, used) if monthly else "Реестр"
        _write_sheet(book.create_sheet(title), doc)
    out = BytesIO()
    book.save(out)
    return out.getvalue()


def _service_rows(rows):
    """Keep one shift in the editor; print extra billable services without repeating fuel or trips."""
    for row in rows:
        extra = row.get("other_time", [])
        if not extra or row["hours"] or row.get("duty_hours"):
            yield row
            first = False
        else:
            first = True
        for item in extra:
            detail = dict(row, duty_hours=None, duty_rate_with_vat=None, **item)
            if not first:
                detail.update(trips=None, fuel_used=None, fuel_filled=None)
            yield detail
            first = False


def _write_sheet(ws, doc):
    rows = sorted(_service_rows(doc["rows"]), key=lambda r: (r["equipment"].casefold(), r["registration_number"].casefold(),
                                               r["work_date"], r["shift_number"], r["shift_id"]))
    required = {"work_date", "waybill_number", "shift_number", "equipment", "employee_name", "hours"}
    included = {key for key, _, _ in _LAYOUT if key in required or any(r.get(key) not in ("", None) for r in rows)}
    if included & {"rate_with_vat", "duty_rate_with_vat"}:
        included.update({"rate_with_vat", "amount"})
        if included & {"duty_hours", "duty_rate_with_vat"}:
            included.update({"duty_hours", "duty_rate_with_vat", "work_amount", "duty_amount"})
    if "tonnes" in included:
        included.update({"tonne_rate", "amount"})
        if all(r.get("tonnes") for r in rows):
            included.discard("hours")
        else:
            included.add("rate_with_vat")
    layout = [column for column in _LAYOUT if column[0] in included]
    if any(row.get("crew_rental") for row in rows):
        layout = [(key, "Водитель / исполнитель по аренде", 32) if key == "employee_name"
                  else (key, title, size) for key, title, size in layout]
    letters = {key: get_column_letter(i) for i, (key, _, _) in enumerate(layout, 1)}
    width = len(layout)
    first, last = _dates(doc["month"])
    for i, title in enumerate((f"Реестр путевых листов с {first:%d.%m.%Y} по {last:%d.%m.%Y}",
                               f'Исполнитель: {doc["organization"]}', f'Заказчик: {doc["partner"]}'), 1):
        ws.merge_cells(start_row=i, start_column=1, end_row=i, end_column=width)
        _literal(ws.cell(i, 1), title)
        ws.cell(i, 1).font = Font(name="Arial", size=15 if i == 1 else 11, bold=i == 1)
        ws.cell(i, 1).alignment = Alignment(vertical="center", wrap_text=True)
        ws.row_dimensions[i].height = 30
    for col, (key, title, size) in enumerate(layout, 1):
        cell = ws.cell(5, col, title)
        cell.font = Font(name="Arial", size=10, bold=True)
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.fill = PatternFill("solid", fgColor="DCE7F0")
        ws.column_dimensions[letters[key]].width = size
    ws.row_dimensions[5].height = 60 if "duty_rate_with_vat" in included else 45
    rule = Side(style="thin", color="A7B2BC")
    groups = [list(items) for _, items in groupby(rows, lambda r: (r["equipment"].casefold(), r["registration_number"].casefold()))]
    next_row = 6
    positions = []
    for group in groups:
        start = next_row
        positions.extend(enumerate(group, start))
        next_row += len(group)
        if len(groups) > 1:
            machine = " · ".join(filter(None, (group[0]["equipment"], group[0]["registration_number"])))
            _summary_row(ws, next_row, f"Итого по технике: {machine}", start, next_row-1, layout, letters)
            next_row += 1
    for i, row in positions:
        height = 22
        for col, (key, _, size) in enumerate(layout, 1):
            cell = ws.cell(i, col)
            if key == "amount" and row.get("tonnes"):
                cell.value = _charge(letters["tonnes"]+str(i), letters["tonne_rate"]+str(i),
                                     source_precision=row.get("source_precision"))
            elif key == "amount" and "duty_amount" in included:
                paid, duty = letters["work_amount"]+str(i), letters["duty_amount"]+str(i)
                cell.value = f'=IF(COUNT({paid},{duty})=2,{paid}+{duty},"")'
            elif key in {"amount", "work_amount"}:
                cell.value = _charge(letters["hours"]+str(i), letters["rate_with_vat"]+str(i),
                                     source_precision=row.get("source_precision"))
            elif key == "duty_amount":
                cell.value = _charge(letters["duty_hours"]+str(i), letters["duty_rate_with_vat"]+str(i))
            elif key == "work_date":
                cell.value = date.fromisoformat(row[key])
                cell.number_format = "dd.mm.yyyy"
            else:
                value = row.get(key)
                if key == "employee_name" and row.get("crew_rental"):
                    value = f"{value}\n(аренда с экипажем)"
                _literal(cell, value)
                if isinstance(value, str):
                    lines = sum(max(1, math.ceil(len(part) / max(1, size - 2))) for part in value.split("\n"))
                    height = max(height, 15 * lines)
            if key in {"rate_with_vat", "duty_rate_with_vat", "tonne_rate"} | _AMOUNTS:
                cell.number_format = '#,##0.00'
            elif key in _NUMBERS and key != "trips":
                cell.number_format = '0.###'
            cell.border = Border(bottom=rule)
            cell.font = Font(name="Arial", size=10)
            centered = key in {"work_date", "waybill_number", "shift_number", "registration_number"}
            cell.alignment = Alignment(horizontal="center" if centered else None, vertical="center", wrap_text=True)
        ws.row_dimensions[i].height = min(409, height)
    total = next_row
    _summary_row(ws, total, "Всего", 6, total - 1, layout, letters)
    split = width // 2 + 1
    for col, end, role in ((1, split - 1, "Исполнитель"), (split, width, "Заказчик")):
        ws.merge_cells(start_row=total+2, start_column=col, end_row=total+2, end_column=end)
        ws.cell(total+2, col, f"{role}  ____________________ / ____________________").alignment = Alignment(wrap_text=True)
    ws.row_dimensions[total+2].height = 35
    ws.sheet_view.showGridLines = False
    ws.freeze_panes = "A6"
    ws.print_title_rows = "1:5"
    ws.print_area = f"A1:{get_column_letter(width)}{total+2}"
    ws.page_setup.orientation = "landscape"
    ws.page_setup.paperSize = ws.PAPERSIZE_A3 if sum(c[2] for c in layout) > 185 else ws.PAPERSIZE_A4
    ws.sheet_properties.pageSetUpPr = PageSetupProperties(fitToPage=True)
    ws.page_setup.fitToWidth, ws.page_setup.fitToHeight = 1, 0
    ws.page_margins.left = ws.page_margins.right = 0.3
    ws.page_margins.top = ws.page_margins.bottom = 0.45
    ws.page_margins.footer = 0.2
    ws.oddFooter.right.text = "Стр. &P из &N"
