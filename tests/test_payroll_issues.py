"""Explanations for blocked estimates use the same approved rows as payroll."""

from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.ui.payroll_issues import estimate_cell, payroll_issues

MONTH = "2026-10"
START = MONTH + "-01"


def _shift(payroll, employee="driver", *, approved=True, **details):
    journal, _, tokens = payroll
    dispatch = tokens["dispatch"]
    row = journal.save(dispatch, dict(data(employee=employee), **details))
    if approved:
        return journal.transition(dispatch, row["id"], row["revision"], "approved")
    return row


def test_unpriced_components_ignore_paid_hours_and_drafts_and_keep_employee_identity(payroll):
    _, service, tokens = payroll
    args = tokens["cloud"], "default", MONTH
    for key in ("driver", "both"):
        service.save_name(*args[:2], key, "Иванов И. И.", revision=None)
        service.set_pay_method(*args, key, "hour", 640)
    work = _shift(payroll, hours=11, shift_number=2, waybill_number="П-12",
                  repair_hours=2, extra_minutes={"transfer": 90})
    _shift(payroll, approved=False, extra_minutes={"transfer": 20})
    other = _shift(payroll, "both", work_date="2026-10-08", extra_minutes={"transfer": 10})
    sheet = service.sheet(*args)
    issues = payroll_issues(sheet)
    assert len(issues["driver"]) == 2
    cell = estimate_cell(sheet["people"]["driver"], issues["driver"], 3)
    assert cell["issue"] == dict(detail=f'07.10.2026 · смена 2 · №{work["id"]} · ещё 1', version=3)
    assert {problem["row"]["component"] for problem in issues["driver"]} == {"transfer", "repair"}
    transfer = next(p for p in issues["driver"] if p["row"]["component"] == "transfer")
    assert transfer["kind"] == "hour" and transfer["title"] == "Нет тарифа · Перегон"
    assert "07.10.2026" in transfer["when"] and "смена 2" in transfer["when"]
    assert transfer["quantity"] == "1 ч 30 мин"
    doc, = transfer["documents"]
    assert (doc["shift_id"], doc["bill"], doc["equipment"], doc["workplace"]) == (work["id"], "П-12", "Truck", "Site")
    separate, = issues["both"]
    assert separate["row"]["shift_id"] == other["id"]
    row = transfer["row"]
    service.set_hourly_price(*args[:2], row["shift_id"], row["component"], 500,
                             revision=row["revision"], override_id=row["override_id"])
    remaining, = payroll_issues(service.sheet(*args))["driver"]
    assert remaining["row"]["component"] == "repair"


def test_trip_tariff_is_distinct_from_missing_number_of_trips_and_fixed_shift(payroll):
    journal, service, tokens = payroll
    args = tokens["cloud"], "default", MONTH
    _shift(payroll, shift_number=3, hours=0, trip_count=1, cargo=[dict(number="123", kg=35000)])
    service.set_pay_method(*args, "both", "trip", 300)
    _shift(payroll, "both", shift_number=2)
    _shift(payroll, work_date="2026-10-08")
    journal.add_rate(args[0], organization_id="default", work="Рейсы", unit="trip",
                     price=6500, since="2026-10-08", formula="shift")
    sheet = service.sheet(*args)
    issues = payroll_issues(sheet)
    rate, = issues["driver"]
    count, = issues["both"]
    assert rate["kind"] == "trip_rate" and "смена 3" in rate["when"]
    assert count["kind"] == "trip_count" and "смена 2" in count["when"]
    preview = service.settlement_preview(*args, "driver", "2026-10-31")
    assert sheet["snapshot"]["driver"] == preview["snapshot"]["driver"]
    assert all("shift_number" not in row for row in preview["by_trip"])


def test_distinct_exit_causes_show_all_confirmed_contributing_waybills(payroll):
    journal, service, tokens = payroll
    args = tokens["cloud"], "default", MONTH
    journal.set_driver_group(*args[:2], "both", "default:driver_mechanic", START)
    _shift(payroll, "both", entry_type="attendance", equipment="", workplace="", hours=0, exit_only=True)
    journal.save_reference(tokens["dispatch"], "workplace", "Карьер")
    rate = dict(code="work", unit="shift", target="pay", since=START)
    service.save_time_rate(*args[:2], **rate, price=1800)
    service.save_time_rate(*args[:2], **rate, workplace="Карьер", price=3500)
    first = _shift(payroll, equipment="Самосвал А", waybill_number="101")
    second = _shift(payroll, equipment="Самосвал Б", workplace="Карьер", waybill_number="102", approved=False)
    before = payroll_issues(service.sheet(*args))
    assert not before.get("driver")
    missing, = before["both"]
    assert missing["kind"] == "exit"
    journal.transition(tokens["dispatch"], second["id"], second["revision"], "approved")
    _shift(payroll, equipment="Самосвал В", waybill_number="103", approved=False)
    sheet = service.sheet(*args)
    conflict, = payroll_issues(sheet)["driver"]
    assert conflict["kind"] == "conflict"
    assert {(d["shift_id"], d["bill"]) for d in conflict["documents"]} == {(first["id"], "101"), (second["id"], "102")}
    preview = service.settlement_preview(*args, "driver", "2026-10-31")
    assert sheet["snapshot"]["driver"] == preview["snapshot"]["driver"]
    assert "documents" not in preview["exits"][0]


def test_missing_norm_applies_only_to_salary_and_disappears_after_confirmation(payroll):
    _, service, tokens = payroll
    args = tokens["cloud"], "default", MONTH
    service.set_salary(*args, "driver", 50000)
    service.set_pay_method(*args, "both", "hour", 640)
    _shift(payroll, "both")
    issues = payroll_issues(service.sheet(*args))
    norm, = issues["driver"]
    assert norm["kind"] == "norm" and norm["row"] is None
    assert not issues.get("both")
    service.set_norm(*args, [480] * 20 + [0] * 11, revision=None)
    assert not payroll_issues(service.sheet(*args))
