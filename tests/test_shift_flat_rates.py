"""Pay once per actual employee, work date and shift, with separate additional time."""

import pytest
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts
from test_shift_roles import data

ORG = "default"
MONTH = "2026-10"
START = "2026-10-01"
CAR = "default:car"


def _rate(payroll, price, **fields):
    _, service, tokens = payroll
    options = dict(code="work", unit="shift", target="pay", since=START, price=price)
    return service.save_time_rate(tokens["cloud"], ORG, **{**options, **fields})


def _shift(payroll, *, approved=True, **fields):
    journal, _, tokens = payroll
    dispatch = tokens["dispatch"]
    row = journal.save(dispatch, {**data(employee="driver"), **fields})
    return journal.transition(dispatch, row["id"], row["revision"], "approved") if approved else row


def _read(payroll):
    _, service, tokens = payroll
    sheet = service.sheet(tokens["cloud"], ORG, MONTH)
    return sheet["people"]["driver"], sheet


def _exit(payroll, **fields):
    args = dict(entry_type="attendance", equipment="", workplace="", exit_only=True, hours=0)
    return _shift(payroll, **{**args, **fields})


def test_flat_tariff_counts_actual_shifts_not_waybills_hours_or_trips(payroll):
    _rate(payroll, "2400.50")
    _shift(payroll, equipment="А", waybill_number="101", hours=3, trip_count=4)
    _shift(payroll, equipment="Б", waybill_number="102", hours=5, trip_count=7)
    p, sheet = _read(payroll)
    assert (p["minutes"], p["trips"], p["exits"], p["base"]) == (480, 11, 1, 240050)
    assert not sheet["hourly"] and not sheet["by_trip"] and not sheet["piecework"]
    assert p["flat_shift_rate"] and not p["shift_rate_conflict"]
    _shift(payroll, equipment="Б", waybill_number="103", shift_number=2, hours=1)
    _shift(payroll, equipment="В", waybill_number="104", hours=2, employee="both")
    p, sheet = _read(payroll)
    assert (p["exits"], p["estimate"]) == (2, 480100)
    assert (sheet["people"]["both"]["exits"], sheet["people"]["both"]["base"]) == (1, 240050)
    assert {(r["employee"], r["shift_number"], r["source"]) for r in sheet["exits"]} == {
        ("driver", 1, "rate"), ("driver", 2, "rate"), ("both", 1, "rate")}


@pytest.mark.parametrize("special", ["hour", "shift"])
@pytest.mark.parametrize("first_special", [True, False])
def test_conflicting_prices_block_only_after_both_waybills_are_approved(payroll, special, first_special):
    journal, _, tokens = payroll
    journal.save_reference(tokens["dispatch"], "workplace", "Карьер")
    _rate(payroll, 2300)
    _rate(payroll, 2600, workplace="Карьер", unit=special)
    extra = dict(approved=False, workplace="Карьер", equipment="Спец", waybill_number="202", hours=4)
    if first_special:
        second = _shift(payroll, **extra)
    _shift(payroll, equipment="Обычная", waybill_number="201", hours=4)
    if not first_special:
        second = _shift(payroll, **extra)
    p, _ = _read(payroll)
    assert p["base"] == 230000 and not p["shift_rate_conflict"]
    approved = journal.transition(tokens["dispatch"], second["id"], second["revision"], "approved")
    p, sheet = _read(payroll)
    assert p["shift_rate_conflict"] and p["unpriced_exits"] == 1
    assert p["estimate"] is None and p["base"] is None and p["due"] is None
    entry, = sheet["exits"]
    assert entry["source"] == "conflict" and entry["conflict"] and entry["amount"] is None
    journal.transition(tokens["dispatch"], approved["id"], approved["revision"], "draft", "Проверка тарифа")
    assert _read(payroll)[0]["base"] == 230000


def test_personal_shift_overrides_dated_job_and_general_tariff(payroll):
    journal, service, tokens = payroll
    args = tokens["cloud"], ORG
    _rate(payroll, 1000)
    journal.set_driver_group(*args, "driver", CAR, START)
    journal.save_driver_group(*args, "Водители легковых", group_id=CAR, revision=0,
                              terms=dict(since=START, pay_day=25, per_shift=True, shift_cents=175050))
    _exit(payroll)
    _shift(payroll, work_date="2026-10-08", hours=7)
    p, sheet = _read(payroll)
    assert (p["base"], p["pay_day"], p["pay_date"]) == (350100, 25, "2026-11-25")
    assert {r["source"] for r in sheet["exits"]} == {"group"}
    assert service.advance_options(*args, issued_on="2026-10-12")["driver"][1] == 25
    service.set_pay_method(*args, MONTH, "driver", "shift", "2520.25")
    p, sheet = _read(payroll)
    assert (p["method"], p["exits"], p["rate"], p["estimate"]) == ("shift", 2, 252025, 504050)
    assert {r["source"] for r in sheet["exits"]} == {"personal"}
    service.set_pay_method(*args, "2026-11", "driver", "tariff")
    assert _read(payroll)[0]["estimate"] == 504050
    _exit(payroll, work_date="2026-11-04")
    assert service.sheet(*args, "2026-11")["people"]["driver"]["base"] == 175050


def test_exit_without_hours_has_audit_status_and_no_fictitious_hours(payroll):
    journal, service, tokens = payroll
    with pytest.raises(ValueError, match="оплата за выход"):
        _exit(payroll)
    service.set_pay_method(tokens["cloud"], ORG, MONTH, "driver", "shift", 2100)
    with pytest.raises(PermissionError):
        journal.save(tokens["driver"], dict(data(), entry_type="attendance", equipment="", hours=0, exit_only=True))
    for fields in (dict(hours=1), dict(repair_hours=1), dict(breaks=1), dict(extra_minutes={"transfer": 60}),
                   dict(entry_type="vehicle", workplace="База", equipment="Машина"), dict(exit_only=1)):
        with pytest.raises(ValueError):
            _exit(payroll, **fields)
    row = _exit(payroll, approved=False)
    assert row["exit_only"] and not row["waybill_number"] and not row["equipment"]
    dispatch = tokens["dispatch"]
    for status in ("submitted", "approved", "draft", "approved"):
        row = journal.transition(dispatch, row["id"], row["revision"], status, "Сверка явки")
        p, sheet = _read(payroll)
        paid = status == "approved"
        assert (p["exits"], p["pending_exits"], p["estimate"]) == (int(paid), int(not paid), 210000 if paid else 0)
        assert not p["minutes"] and not p["pending"] and not sheet["hourly"]
        report = journal.month_sheet(dispatch, MONTH, attendance_only=True)["driver"]
        assert report["exits"] == [(7, 1, paid)] and not report["minutes"]
    assert [r["action"] for r in journal.history(dispatch, row["id"])] == [
        "create", "submitted", "approved", "draft", "approved"]


def test_missing_job_price_blocks_even_if_general_tariff_exists(payroll):
    journal, _, tokens = payroll
    _rate(payroll, 1500)
    journal.set_driver_group(tokens["cloud"], ORG, "driver", "default:driver_mechanic", START)
    _exit(payroll)
    p, sheet = _read(payroll)
    assert (p["pay_day"], p["exits"], p["unpriced_exits"]) == (25, 1, 1)
    assert p["base"] is None and p["estimate"] is None and p["due"] is None
    assert sheet["exits"][0]["source"] == "group" and sheet["exits"][0]["price"] is None


def test_repair_and_extra_time_are_paid_separately_and_do_not_create_more_exits(payroll):
    _, service, tokens = payroll
    _rate(payroll, 2200)
    _rate(payroll, 310, code="repair", unit="hour")
    _rate(payroll, 3, code="transfer", unit="minute")
    _shift(payroll, hours=4, repair_hours=2, extra_minutes={"transfer": 30})
    _shift(payroll, work_date="2026-10-08", hours=0, repair_hours=3)
    service.add_item(tokens["cloud"], ORG, MONTH, "driver", "extra", 500, "Доплата")
    p, sheet = _read(payroll)
    assert p["exits"] == 1 and p["base"] == (2200 + 5 * 310 + 30 * 3) * 100
    assert p["estimate"] == p["base"] + 50000
    assert sorted(r["component"] for r in sheet["hourly"]) == ["repair", "repair", "transfer"]


def test_shift_tariff_only_for_work_pay_and_check_again_before_approval(payroll):
    journal, service, tokens = payroll
    for options in (dict(target="bill"), dict(code="repair"), dict(code="transfer")):
        with pytest.raises(ValueError):
            _rate(payroll, 1000, **options)
    service.set_pay_method(tokens["cloud"], ORG, MONTH, "driver", "shift", 2700)
    row = _exit(payroll, approved=False)
    service.set_pay_method(tokens["cloud"], ORG, MONTH, "driver", "hour", 400)
    with pytest.raises(ValueError, match="оплата за выход"):
        journal.transition(tokens["dispatch"], row["id"], row["revision"], "approved")
