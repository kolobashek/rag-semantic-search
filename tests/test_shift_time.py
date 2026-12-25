import csv
import json
from io import BytesIO

import pytest
from openpyxl import load_workbook
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.core.waybill_registers import WaybillRegisters
from rag_catalog.core.work_shifts import WorkShiftJournal

ORG = "default"
MONTH = "2026-10"


def test_site_split_single_timesheet_register_lock_and_reconciliation(payroll):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    registers = WaybillRegisters(j)
    args = dispatch, ORG, MONTH, "Partner"
    j.save_reference(dispatch, "workplace", "Site B", organization_id=ORG)
    for target, site, price in (("pay", "", 300), ("bill", "", 400), ("bill", "Site B", 500)):
        service.save_time_rate(boss, ORG, code="work", target=target, unit="hour", price=price,
                               workplace=site, since="2026-10-01")
    parts = [dict(workplace="Site", minutes=300), dict(workplace="Site B", minutes=360)]
    payload = dict(data(), employee="driver", partner="Partner", hours=11, workplace_parts=parts,
                   waybill_number="687", trip_count=3, breaks=1)
    row = j.save(dispatch, payload)
    sid = row["id"]
    j.transition(dispatch, sid, 1, "approved")
    assert j.month_sheet(dispatch, MONTH)["driver"]["approved"] == 660
    assert service.sheet(boss, ORG, MONTH)["people"]["driver"]["estimate"] == 660 * 500
    filters = dict(date_from="2026-10-01", date_to="2026-10-31", breakdown=True)
    result = j.list(dispatch, **filters)
    assert result["count"] == 1 and result["work_minutes"] == 660
    full = j.list(dispatch, **filters, work_hours="full")
    assert sum(g["work_minutes"] for g in full["groups"]) == 660
    assert [(g["workplace"], g["work_minutes"], g["break_minutes"]) for g in result["groups"]] == [
        ("Site", 300, 60), ("Site B", 360, 0)]
    site = j.list(dispatch, **filters, workplace="Site B", sort_by=("hours",), has_conflict=False)
    assert site["work_minutes"] == 360 and site["break_minutes"] == 0 and site["rows"][0]["trips"] == 0
    assert j.get(dispatch, sid)["work_minutes"] == 660
    rows = registers.open(*args)["rows"]
    assert [(r["workplace"], r["hours"], r["rate_with_vat"], r["trips"]) for r in rows] == [
        ("Site", 5, 400, 3), ("Site B", 6, 500, None)]
    with pytest.raises(ValueError):
        registers.save(*args, 0, [rows[0], rows[0]])
    with pytest.raises(ValueError):
        registers.save(*args, 0, [dict(rows[0], hours=11), rows[1]])
    rows[1]["rate_with_vat"] = 510
    registers.save(*args, 0, rows)
    assert len(registers.refresh(*args, 1)["rows"]) == 2
    updated = registers.reconcile(*args, 1)
    assert [r["rate_with_vat"] for r in updated["rows"]] == [400, 510]
    registers.change_delivery(*args, 2, "sent")
    with j._connection() as c:
        assert c.execute("SELECT COUNT(*) FROM shift_register_locks WHERE shift_id=?", (sid,)).fetchone()[0] == 1
    with pytest.raises(ValueError, match="сдан"):
        j.transition(dispatch, sid, 2, "draft", "Проверка")
    sheet = load_workbook(BytesIO(registers.xlsx(*args))).active
    assert [c.value for row in sheet for c in row if c.value in ("Site", "Site B")] == ["Site", "Site B"]


def test_site_split_integrity_and_disjoint_time(payroll):
    j, _, tokens = payroll
    dispatch = tokens["dispatch"]
    j.save_reference(dispatch, "workplace", "Site B", organization_id=ORG)
    parts = [dict(workplace="Site", minutes=180), dict(workplace="Site B", minutes=300)]
    payload = dict(data(), employee="driver", partner="Partner", workplace_parts=parts,
                   repair_hours=2, extra_minutes={"duty": 45})
    for change in (dict(minutes=300.5), dict(minutes=0), dict(minutes=299),
                   dict(workplace="Site"), dict(workplace="Missing")):
        with pytest.raises(ValueError):
            j.save(dispatch, dict(payload, workplace_parts=[parts[0], dict(parts[1], **change)]))
    with pytest.raises(PermissionError):
        j.save(tokens["driver"], payload)
    row = j.save(dispatch, payload)
    with pytest.raises(ValueError):
        j.batch_edit(dispatch, [(row["id"], 1)], {"workplace": "Site B"})
    j.transition(dispatch, row["id"], 1, "approved")
    rows = WaybillRegisters(j).open(dispatch, ORG, MONTH, "Partner")["rows"]
    assert [(r["hours"], r["duty_hours"]) for r in rows] == [(3, .75), (5, None)]
    assert "repair" not in str(rows)


def test_unresolved_import_must_be_assigned_before_payroll(payroll):
    j, service, tokens = payroll
    dispatch = tokens["dispatch"]
    row = j.save(dispatch, data(employee="driver"))
    sid = row["id"]
    with j._connection() as c:
        c.execute("UPDATE shifts SET employee='unresolved:1', employee_name='Уточнить' WHERE id=?", (sid,))
    saved = j.save(dispatch, data(pending_driver=True, comment="Проверить"), shift_id=sid, revision=1)
    assert saved["employee"] == "unresolved:1" and saved["employee_name"] == "Уточнить"
    assert saved["status"] == "draft" and saved["comment"] == "Проверить"
    assert not j.month_sheet(dispatch, MONTH)
    assert not service.sheet(tokens["cloud"], ORG, MONTH)["people"]
    for status in ("submitted", "approved"):
        with pytest.raises(ValueError, match="фактический исполнитель"):
            j.transition(dispatch, sid, 2, status)
    j.save(dispatch, data(employee="driver"), shift_id=sid, revision=2)
    j.transition(dispatch, sid, 3, "approved")
    assert j.month_sheet(dispatch, MONTH)["driver"]["approved"] == 480


def test_time_routing_minute_rates_and_customer_book(payroll):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    registers = WaybillRegisters(j)
    review = (dispatch, ORG, MONTH, "Partner")
    bill_only = service.save_time_type(boss, ORG, label="Ожидание", sheet=False, pay=False, bill=True)
    sheet_only = service.save_time_type(boss, ORG, label="Инструктаж", sheet=True, pay=False, bill=False)
    with pytest.raises(PermissionError):
        service.save_time_type(dispatch, ORG, label="Нет", sheet=True, pay=True, bill=True)
    for code, target, unit, price in (("work", "pay", "hour", 300), ("repair", "pay", "hour", 180),
                                      ("duty", "pay", "minute", "2.75"), ("work", "bill", "hour", 900),
                                      ("duty", "bill", "minute", 7), (bill_only, "bill", "hour", 500)):
        service.save_time_rate(boss, ORG, code=code, target=target, unit=unit, price=price, since="2026-10-01")
    payload = dict(data(), employee="driver", hours=3, repair_hours=2, partner="Partner", trip_count=2,
                   extra_minutes={"duty": 45, sheet_only: 20, bill_only: 30})
    row = j.save(dispatch, payload)
    assert row["work_minutes"] == 180 and row["repair_minutes"] == 120
    assert j.list(dispatch, date_from="2026-10-01", date_to="2026-10-31")["work_minutes"] == 180
    assert service.sheet(boss, ORG, MONTH)["people"]["driver"]["pending"] == 180
    assert not registers.partners(*review[:3])
    j.transition(dispatch, row["id"], 1, "approved")
    person = j.month_sheet(dispatch, MONTH)["driver"]
    assert person["approved"] == 180 and person["other"]["repair"]["approved"] == 120
    assert person["other"]["duty"]["approved"] == 45 and person["other"][sheet_only]["approved"] == 20
    assert bill_only not in person["other"]
    result = service.sheet(boss, ORG, MONTH)
    assert result["people"]["driver"]["estimate"] == 90000 + 36000 + 12375
    assert {v["component"] for v in result["hourly"]} == {"work", "repair", "duty"}
    preview, = registers.review(*review)
    assert preview["work_minutes"] == 180
    assert preview["other_time"] == {"Техдежурство (ОФР)": 45, "Ожидание": 30}
    assert "time_lines" not in preview and "repair" not in str(preview)
    doc = registers.open(*review)
    line, = doc["rows"]
    assert line["hours"] == 3 and line["duty_hours"] == .75 and line["duty_rate_with_vat"] == 420
    assert line["other_time"] == [dict(work="Ожидание", hours=.5, rate_with_vat=500)]
    line["other_time"][0]["rate_with_vat"] = 1
    registers.save(*review, 0, doc["rows"])
    sheet = load_workbook(BytesIO(registers.xlsx(*review))).active
    cells = [c.value for line in sheet for c in line]
    assert "Ожидание" in cells and 500 in cells and cells.count(2) == 1
    assert "Инструктаж" not in cells and "Ремонт" not in cells and 180 not in cells and 300 not in cells
    assert "kopecks" not in json.dumps(j.get(tokens["driver"], row["id"]))


def test_rates_revision_and_fixed_routing_of_existing_time(payroll):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    fields = dict(label="Погрузка", sheet=False, pay=True, bill=False)
    code = service.save_time_type(boss, ORG, **fields)
    payload = dict(data(), employee="driver", hours=0, extra_minutes={code: 25})
    row = j.save(dispatch, payload)
    terms = dict(code=code, target="pay", unit="hour", equipment="Truck", workplace="Site")
    original = service.save_time_rate(boss, ORG, **terms, price=600, since="2026-10-01")
    service.save_time_rate(boss, ORG, **terms, price=300, since="2026-10-01", previous=original)
    with pytest.raises(ValueError):
        service.save_time_rate(boss, ORG, **terms, price=1, since="2026-10-01", previous=original)
    service.save_time_rate(boss, ORG, **terms, price=60, since="2026-10-08")
    service.save_time_rate(boss, ORG, code=code, target="pay", unit="hour", price=555, since="2026-10-07")
    service.save_time_type(boss, ORG, code=code, revision=1, **dict(fields, sheet=True))
    with pytest.raises(ValueError):
        service.save_time_type(boss, ORG, code=code, revision=1, **fields)
    first = j.save(dispatch, payload, shift_id=row["id"], revision=1)
    j.transition(dispatch, first["id"], first["revision"], "approved")
    second = j.save(dispatch, dict(payload, work_date="2026-10-08"))
    j.transition(dispatch, second["id"], 1, "approved")
    assert j.month_sheet(dispatch, MONTH)["driver"]["other"][code]["approved"] == 25
    assert service.sheet(boss, ORG, MONTH)["people"]["driver"]["estimate"] == 15000
    service.set_hourly_price(boss, ORG, second["id"], code, 120, revision=2, override_id=None)
    assert service.sheet(boss, ORG, MONTH)["people"]["driver"]["estimate"] == 17500
    assert not j.rates(dispatch, organization_id=ORG, work_date="2026-10-09")


def test_time_validation_and_duty_only_shift(payroll):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    invalid = [dict(duty=-1), dict(duty=0.5), dict(duty=True), dict(unknown=1), dict(repair=1), dict(duty=961)]
    for value in invalid:
        with pytest.raises(ValueError):
            j.save(dispatch, data(employee="driver", extra_minutes=value))
    with pytest.raises(ValueError):
        service.save_time_type(boss, ORG, label="Ремонт", sheet=True, pay=True, bill=True)
    with pytest.raises(ValueError, match="Ремонт"):
        service.save_time_type(boss, ORG, code="repair", revision=0, label="Ремонт", sheet=True, pay=True, bill=True)
    with pytest.raises(ValueError, match="Ремонт"):
        service.save_time_type(boss, ORG, label="Выездной ремонт", sheet=True, pay=True, bill=True)
    with pytest.raises(ValueError):
        service.save_time_rate(boss, ORG, code="repair", target="bill", price=15, since="2026-10-01", unit="hour")
    row = j.save(dispatch, dict(data(), employee="driver", hours=0, partner="Partner", extra_minutes={"duty": 660}))
    j.transition(dispatch, row["id"], 1, "approved")
    person = service.sheet(boss, ORG, MONTH)["people"]["driver"]
    assert person["unpriced"] == 660 and person["estimate"] is None
    line, = WaybillRegisters(j).open(dispatch, ORG, MONTH, "Partner")["rows"]
    assert line["duty_hours"] == 11 and line["hours"] == 0


def test_old_hour_prices_survive_upgrade(payroll):
    j, service, tokens = payroll
    row = j.save(tokens["dispatch"], data(employee="driver"))
    with j._connection() as conn:
        conn.execute("DROP TABLE shift_hour_prices")
        conn.execute("""CREATE TABLE shift_hour_prices (
            id INTEGER PRIMARY KEY, shift_id INTEGER NOT NULL REFERENCES shifts(id),
            component TEXT NOT NULL CHECK(component IN ('work','repair')), kopecks INTEGER CHECK(kopecks>0),
            actor TEXT NOT NULL, stamp TEXT DEFAULT CURRENT_TIMESTAMP)""")
        conn.execute("CREATE INDEX shift_hour_latest ON shift_hour_prices(shift_id,component,id)")
        conn.execute("INSERT INTO shift_hour_prices(shift_id,component,kopecks,actor) VALUES(?,'work',12345,'test')",
                     (row['id'],))
        conn.execute("UPDATE shifts SET time_lines='[]'")
    for _ in range(2):
        WorkShiftJournal(j.path, j.auth)
        line, = service.sheet(tokens["cloud"], ORG, MONTH)["hourly"]
        assert line["price"] == 12345 and line["manual"]


def test_repair_does_not_inflate_salary_norm_or_customer_hours(payroll):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    service.set_norm(boss, ORG, MONTH, [480] + [0] * 30, revision=None)
    service.set_salary(boss, ORG, MONTH, "driver", 8000)
    service.save_time_rate(boss, ORG, code="repair", target="pay", price=100, unit="hour", since="2026-10-01")
    row = j.save(dispatch, dict(data(), employee="driver", hours=3, repair_hours=8, partner="Partner"))
    j.transition(dispatch, row["id"], 1, "approved")
    p = service.sheet(boss, ORG, MONTH)["people"]["driver"]
    assert (p["minutes"], p["repair_minutes"], p["extra_minutes"]) == (180, 480, 0)
    assert p["estimate"] == (3000 + 800) * 100
    doc = WaybillRegisters(j).open(dispatch, ORG, MONTH, "Partner")
    assert doc["rows"][0]["hours"] == 3 and "repair" not in str(doc)
    raw = j.export_csv(dispatch, date_from="2026-10-01", date_to="2026-10-31").decode("utf-8-sig")
    item, = csv.DictReader(raw.splitlines(), delimiter=";")
    assert float(item["Работа, ч"]) == 3 and float(item["Ремонт, ч"]) == 8
