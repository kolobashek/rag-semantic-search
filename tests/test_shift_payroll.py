import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_shift_roles import accounts as accounts
from test_shift_roles import data

from rag_catalog.core.shift_payroll import (
    DuplicateAdvance,
    DuplicateCash,
    MonthlyPayroll,
    advance_period,
    payday,
    statement_changes,
    suggested_day,
)
from rag_catalog.core.work_shifts import WorkShiftJournal
from rag_catalog.ui.shift_pay_reports import render, settlement_status


def test_personal_union_percent_of_gross_before_deductions(payroll):
    j, p, t = payroll
    a = t["cloud"]
    p.add_item(a, "default", "2026-10", "driver", "bonus", "10000.50", "Приказ")
    p.add_item(a, "default", "2026-10", "both", "bonus", "10000.50", "Приказ")
    p.add_item(a, "default", "2026-10", "driver", "advance", 4000, "Аванс")
    with pytest.raises(ValueError):
        p.add_item(a, "default", "2026-10", "driver", "union", None, "Заявление", percent=1)
    key = p.add_item(
        a, "default", "2026-10", "driver", "union", None, "Заявление", percent=1, consent=True, monthly=True
    )
    with pytest.raises(ValueError):
        p.add_item(a, "default", "2026-11", "driver", "union", None, "Второй взнос", percent=1, consent=True)
    s = p.sheet(a, "default", "2026-10")
    line = next(r for r in s["items"] if r["id"] == key)
    assert (line["earnings"], line["basis_points"], line["calculated"]) == (1000050, 100, 10001)
    assert s["people"]["driver"]["estimate"] == 590049
    assert s["people"]["both"]["voluntary"] == 0
    p.stop_item(a, "default", "2026-11", key)
    assert p.add_item(
        a, "default", "2026-11", "driver", "union", None, "Новое заявление", percent="0,5", consent=True
    )
    assert p.sheet(a, "default", "2026-10")["people"]["driver"]["voluntary"] == 10001


@pytest.fixture
def payroll(accounts, tmp_path):
    auth, tokens = accounts
    auth.set_payroll_owner("cloud")
    journal = WorkShiftJournal(tmp_path / "journal.db", auth)
    return journal, MonthlyPayroll(journal), tokens


def test_payroll_names_are_scoped_versioned_and_do_not_rename_login(payroll):
    j, service, tokens = payroll
    args = tokens["cloud"], "default"
    initial = service.name_options(*args)["driver"]
    service.add_item(*args, "2026-10", "driver", "bonus", 100, "test")
    name = "Петров Пётр Петрович"
    service.save_name(*args, "driver", name, revision=None)
    assert service.employees(*args)["driver"] == name
    sheet = service.sheet(*args, "2026-10")
    assert name in render(sheet, "org", "2026-10", employee="driver")
    assert service.name_options(*args)["driver"]["original"] == initial["original"]
    with pytest.raises(ValueError):
        service.save_name(*args, "driver", "", revision=None)
    j.auth.set_payroll_delegate("dispatch", organization_id="default", enabled=True)
    with pytest.raises(PermissionError):
        service.save_name(tokens["dispatch"], "default", "both", name, revision=None)
    with pytest.raises(ValueError):
        service.save_name(*args, "absent", name, revision=None)
    service.save_name(*args, "driver", "", revision=service.name_options(*args)["driver"]["revision"])
    assert service.employees(*args)["driver"] == initial["original"]


def test_base_repair_with_transfer_without_vehicle_or_freight(payroll):
    j, service, tokens = payroll
    dispatch, boss = tokens["dispatch"], tokens["cloud"]
    payload = dict(data(), entry_type="attendance", equipment="", employee="driver", hours=0,
                   repair_hours=8, extra_minutes={"transfer": 120}, cargo=[dict(number="  ", kg=None)])
    for partial in (dict(kg=500), dict(number="123"), dict(unloaded_kg=1)):
        with pytest.raises(ValueError):
            j.save(dispatch, dict(payload, cargo=[partial]))
    row = j.save(dispatch, payload)
    assert row["trip_count"] == 0 and json.loads(row["cargo_lines"]) == []
    j.transition(dispatch, row["id"], 1, "approved")
    for code, price in (("repair", 250), ("transfer", 640)):
        service.save_time_rate(boss, "default", code=code, target="pay", unit="hour", price=price,
                               since="2026-10-01", workplace="Site")
    sheet = service.sheet(boss, "default", "2026-10")
    assert sheet["people"]["driver"]["estimate"] == (8 * 250 + 2 * 640) * 100
    assert {r["component"]: r["minutes"] for r in sheet["hourly"]} == {"repair": 480, "transfer": 120}


def test_cash_recalculation_with_bank_and_refund(payroll):
    _, service, t = payroll
    period = t["cloud"], "default", "2024-10"
    args = *period, "driver"
    service.add_item(*args, "bonus", "10000.25", "test")
    service.add_item(*args, "card_salary", "2000", "from bank")
    service.add_item(*args, "alimony", 500, "writ")
    service.record_advance(*period[:2], "driver", "2024-10-25", 1000, day=25,
                           channel="advance", receipt_key="a")
    service.record_advance(*period[:2], "driver", "2024-11-02", 500, day=25,
                           channel="card_advance", receipt_key="b")

    def record(amount, key, refund=False):
        state = service.sheet(*period)["snapshot"]["driver"]
        return service.record_cash(*args, "2024-11-25", amount, receipt_key=key,
                                   expected=state, basis="private-note", refund=refund)

    first = service.sheet(*period)
    service.prepare_statement(*period, -1, expected=first["snapshot"], previous=None)
    assert first["people"]["driver"]["due"] == 600025
    record(4000, "paid")
    partial = service.sheet(*period)
    p = partial["people"]["driver"]
    assert (p["paid"], p["debit"], p["estimate"], p["due"], p["debt"]) == (400000, 400000, 600025, 200025, 0)
    assert statement_changes(partial, -1) == [(p["name"], "Изменён")]
    assert settlement_status(p) == "К доплате"
    with pytest.raises(ValueError, match="остаток"):
        record("2000.26", "too-much")
    record("2000,25", "rest")
    assert service.sheet(*period)["people"]["driver"]["balance"] == 0
    correction = service.add_item(*args, "extra", 730, "extra shift")
    record(730, "correction")
    service.stop_item(*period, correction)
    debt = service.sheet(*period)
    p = debt["people"]["driver"]
    assert (p["due"], p["debt"], p["paid"]) == (0, 73000, 673025)
    assert settlement_status(p) == "Долг сотрудника"
    with pytest.raises(ValueError, match="больше долга"):
        record(731, "too-much", True)
    record(200, "returned", True)
    result = service.sheet(*period)
    assert result["people"]["driver"]["debt"] == 53000
    assert not service.sheet(*period[:2], "2024-11")["cash"]
    assert not service.sheet(*period[:2], "2024-11")["people"]
    for employee in (None, "driver"):
        doc = render(result, "test", period[2], employee=employee)
        assert "530.00" in doc and "200.00" in doc and "private-note" not in doc
    assert "25.11.2024" in doc and "Доплата" in doc and "Возврат от сотрудника" in doc


def test_cash_double_click_stale_write_acl_and_audit(payroll):
    _, service, t = payroll
    period = t["cloud"], "default", "2024-10"
    bonus = service.add_item(*period, "driver", "bonus", 100, "test")
    args = *period, "driver", "2024-11-15", 30
    expected = service.sheet(*period)["snapshot"]["driver"]
    for who in ("driver", "dispatch"):
        with pytest.raises(PermissionError):
            service.record_cash(t[who], *args[1:], expected=expected, receipt_key="x")
    with pytest.raises(ValueError, match="дату"):
        service.record_cash(*args[:4], "2024-09-30", 30, expected=expected, receipt_key="date")

    def attempt(key):
        try:
            return service.record_cash(*args, expected=expected, receipt_key=key)
        except ValueError as exc:
            assert "изменились" in str(exc)
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = list(pool.map(attempt, ["one", "two"]))
    assert ids.count(None) == 1
    key = "two" if ids[0] is None else "one"
    paid = attempt(key)
    assert paid in ids and paid is not None
    assert len(service.sheet(*period)["cash"]) == 1
    with pytest.raises(ValueError, match="обработана"):
        service.record_cash(*args[:-1], 29, expected=expected, receipt_key=key)
    current = service.sheet(*period)["snapshot"]["driver"]
    with pytest.raises(DuplicateCash):
        service.record_cash(*args, expected=current, receipt_key="more")
    second = service.record_cash(*args, expected=current, receipt_key="more", allow_duplicate=True)
    with pytest.raises(PermissionError):
        service.void_cash(t["dispatch"], *period[1:], second, "test")
    with pytest.raises(ValueError, match="причину"):
        service.void_cash(*period, second, " ")
    with pytest.raises(ValueError, match="недоступна"):
        service.void_cash(*period[:2], "2024-11", second, "test")
    service.void_cash(*period, second, "ошибочно")
    with pytest.raises(ValueError, match="отменена"):
        service.void_cash(*period, second, "repeat")
    service.stop_item(*period, bonus)
    recalculated = service.sheet(*period)
    assert recalculated["people"]["driver"]["debt"] == 3000
    voided = recalculated["cash"][0]
    assert voided["void_stamp"] and voided["void_actor"] == "cloud" and voided["void_reason"] == "ошибочно"
    assert "receipt_key" not in voided


def test_cash_tracks_repriced_approved_hours_and_incomplete_payroll(payroll):
    journal, service, tokens = payroll
    period = tokens["cloud"], "default", "2024-10"
    args = *period, "driver"
    service.set_salary(*args, 40000)
    person = service.sheet(*period)
    with pytest.raises(ValueError, match="не завершён"):
        service.record_cash(*args, "2024-11-25", 1000, receipt_key="salary", expected=person["snapshot"]["driver"])
    service.set_pay_method(*args, "hour", 200)
    row = journal.save(tokens["dispatch"], dict(data(), employee="driver", work_date="2024-10-12"))
    journal.transition(tokens["dispatch"], row["id"], 1, "approved")
    person = service.sheet(*period)
    service.record_cash(*args, "2024-11-25", 1600, receipt_key="hours", expected=person["snapshot"]["driver"])
    service.set_hourly_price(*period[:2], row["id"], "work", 250, revision=2, override_id=None)
    p = service.sheet(*period)["people"]["driver"]
    assert p["due"] == 40000 and p["paid"] == 160000 and p["debit"] == 0


@pytest.mark.parametrize("when,day,period,payment", [
    ("2025-01-14", 15, "2024-12", "2025-01-15"),
    ("2025-01-15", 15, "2025-01", "2025-02-15"),
    ("2025-01-16", 15, "2025-01", "2025-02-15"),
    ("2024-12-24", 25, "2024-11", "2024-12-25"),
    ("2024-12-25", 25, "2024-12", "2025-01-25"),
    ("2024-02-29", 25, "2024-02", "2024-03-25"),
])
def test_strictly_next_payday(when, day, period, payment):
    assert advance_period(when, day) == period
    assert payday(period, day) == payment


def test_day_choices_authorization_and_stale_card(payroll):
    j, service, tokens = payroll
    org, admin, dispatch = "default", tokens["admin"], tokens["dispatch"]
    j.auth.set_payroll_admin("admin")
    assert suggested_day([]) is None and suggested_day(["truck", "office"]) is None
    for cat in ("engineer", "builder", "office", "mechanic", "cleaner", "manager"):
        assert suggested_day([cat]) == 15
    assert suggested_day(["truck", "grader"]) == 25
    key = j.save_employee(dispatch, offline=True, create=True, display_name="Test", categories=["mechanic"])
    assert service.advance_options(admin, org)[key][1] == 15
    assert service.card_days(dispatch, key) == {}
    card = dict(offline=True, username=key, display_name="Test", pay_day=25)
    with pytest.raises(PermissionError):
        j.save_employee(dispatch, **card)
    j.save_employee(admin, **card)
    assert service.card_days(admin, key)[org] == 25
    with pytest.raises(ValueError, match="уже изменён"):
        j.save_employee(admin, **dict(card, pay_day=15))
    args = (org, key, "2024-10-19", 100)
    with pytest.raises(PermissionError):
        service.record_advance(tokens["driver"], *args, day=25, channel="advance", receipt_key="123")
    with pytest.raises(ValueError, match="не совпадает"):
        service.record_advance(admin, *args, day=15, channel="advance", receipt_key="123")
    service.record_advance(admin, *args, day=25, channel="advance", receipt_key="123")
    j.save_employee(admin, **dict(card, pay_day=0, previous_day=25))
    p = service.sheet(admin, org, "2024-09")["people"][key]
    assert p["day_conflict"] and p["advance"] == 10000 and p["pay_day"] is None
    assert service.sheet(admin, org, "2024-10")["advances"][0]["pay_day"] == 25
    assert service.advance_options(admin, org)[key][1] == 15


def test_dated_receipts_and_statement_use_same_once_only_deductions(payroll):
    j, service, tokens = payroll
    a, org, period = tokens["cloud"], "default", "2024-12"
    key = j.save_employee(tokens["dispatch"], offline=True, create=True, display_name="<Test>")
    args = (a, org, key, "2025-01-13", "200,25")
    kw = dict(channel="advance", receipt_key="rcpt")
    with pytest.raises(ValueError, match="день зарплаты"):
        service.record_advance(*args, day=None, **kw)
    for _ in range(2):
        assert service.record_advance(*args, day=15, **kw) == period
    with pytest.raises(ValueError, match="уже записана"):
        service.record_advance(*args, day=15, **kw, basis="another")
    with pytest.raises(DuplicateAdvance):
        service.record_advance(*args, day=15, channel="advance", receipt_key="second")
    service.record_advance(*args, day=15, channel="advance", receipt_key="second", allow_duplicate=True)
    service.record_advance(*args, day=15, channel="card_advance", receipt_key="third")
    service.record_advance(a, org, "both", "2025-01-13", 99, day=25, channel="advance", receipt_key="fourth")
    for kind, amount in (("bonus", 2000), ("card_salary", 500), ("alimony", 300), ("deduction", 100)):
        service.add_item(a, org, period, key, kind, amount, "internal basis")
    for kind in ("card_salary", "alimony", "advance", "card_advance"):
        with pytest.raises(ValueError):
            service.add_item(a, org, period, key, kind, 100, "test", monthly=True)
    service.add_item(a, org, period, key, "union", None, "test", percent=1, consent=True)
    s = service.sheet(a, org, period)
    p = s["people"][key]
    assert p["advance"] == 40050 and p["card_advance"] == 20025 and p["card_salary"] == 50000
    assert p["alimony"] == 30000 and p["other_debit"] == 10000 and p["voluntary"] == 2000
    assert p["due"] == 47925 and not p["debt"] and not s["advances"]
    assert s["people"]["both"]["due"] == 0 and s["people"]["both"]["debt"] == 9900
    assert "99.00" in render(s, "org", period)
    for doc in (render(s, "org", period, day=15), render(s, "org", period, employee=key)):
        assert "479.25" in doc and "&lt;Test&gt;" in doc and "internal basis" not in doc and "99.00" not in doc
    issued = service.sheet(a, org, "2025-01")
    assert len(issued["advances"]) == 4 and not issued["people"]
    service.stop_item(a, org, period, s["items"][0]["id"])
    assert service.sheet(a, org, period)["people"][key]["due"] == 67950
    assert sum(x["stopped"] for x in service.sheet(a, org, "2025-01")["advances"]) == 1


def test_actual_worker_has_no_permit_or_employer_but_gets_the_hours_and_pay(payroll):
    from rag_catalog.core.waybill_registers import WaybillRegisters

    journal, service, tokens = payroll
    dispatch, boss = tokens["dispatch"], tokens["cloud"]
    journal.save_reference(dispatch, "organization", "Org")
    employer = journal.references(dispatch)[0]["id"]
    journal.save_reference(dispatch, "equipment", "Truck", equipment_category="truck",
                           licence_kind="road", licence_mark="C")
    journal.save_employment(dispatch, organization_id="default", employee="driver",
                            employer_id=employer, hired_on="2026-01-01")
    journal.set_categories(dispatch, "default", "driver", ["truck"], licences={
        "road": dict(marks=["C"], since="2026-01-01", until="2026-10-07")})
    actual = journal.save_employee(dispatch, create=True, offline=True, display_name="Исполнитель")
    service.set_pay_method(boss, "default", "2026-10", actual, "hour", "270")
    row = journal.save(dispatch, data(employee=actual, assigned_employee="driver", partner="Заказчик",
                                     waybill_number="147"), require_equipment_category=True)
    journal.transition(dispatch, row["id"], row["revision"], "approved")
    people = service.sheet(boss, "default", "2026-10")["people"]
    assert people[actual]["estimate"] == 8 * 27000 and "driver" not in people
    assert journal.month_sheet(dispatch, "2026-10")[actual]["approved"] == 480
    line, = WaybillRegisters(journal).open(dispatch, "default", "2026-10", "Заказчик")["rows"]
    assert line["employee_name"] == row["assigned_employee_name"] != row["employee_name"]


def test_crew_rental_is_machine_specific_keeps_customer_label_and_pays_actual_worker(payroll):
    from io import BytesIO

    from openpyxl import load_workbook

    from rag_catalog.core.waybill_registers import WaybillRegisters

    j, service, tokens = payroll
    dispatch, boss = tokens["dispatch"], tokens["cloud"]
    org = "default"
    for name in ("Org", "Other"):
        j.save_reference(dispatch, "organization", name)
    issuer = next(r["id"] for r in j.references(dispatch) if r["name"] == "Org")
    machine = dict(equipment_category="dozer", licence_kind="tractor", licence_mark="E")
    contractor = j.save_employee(dispatch, create=True, offline=True, display_name="Исполнитель аренды",
        categories=["dozer"], licences={"tractor": dict(marks=["E"], since="2025-01-01", until="2026-10-07")})
    actual = j.save_employee(dispatch, create=True, offline=True, display_name="Фактический работник")
    j.save_reference(dispatch, "equipment", "Truck", **machine, crew_rentals=[(issuer, contractor)])
    j.save_reference(dispatch, "equipment", "Other truck", **machine)
    assert not any("crew_rentals" in r for r in j.references(tokens["driver"]))
    scope = dict(organization_id=org, organization="Org", work_date="2026-10-07")
    assert not j.shift_people(dispatch, **scope)[1]
    review = j.assignment_review(dispatch, **scope, query="аренды", equipment="Truck")["people"][0]
    assert not review["reasons"] and "Аренда" in review["notes"][0]
    service.set_pay_method(boss, org, "2026-10", actual, "hour", "270")
    values = dict(data(), employee=actual, assigned_employee=contractor, partner="Заказчик", hours=11)
    for change in (dict(equipment="Other truck"), dict(organization="Other"),
                   dict(equipment="Other truck", assigned_equipment="Truck"),
                   dict(assigned_equipment="Other truck"), dict(assigned_employee="")):
        with pytest.raises(ValueError, match="не оформлен"):
            j.save(dispatch, dict(values, **change, crew_rental_id=1))
    with pytest.raises(ValueError, match="удостоверения"):
        j.save(dispatch, dict(values, work_date="2026-10-08"))
    row = j.save(dispatch, values, require_equipment_category=True)
    assert row["crew_rental_id"] and row["employee"] == actual
    store = WaybillRegisters(j)
    args = dispatch, org, "2026-10", "Заказчик"
    assert store.review(*args)[0]["crew_rental"]
    j.transition(dispatch, row["id"], row["revision"], "approved")
    people = service.sheet(boss, org, "2026-10")["people"]
    assert people[actual]["estimate"] == 11 * 27000 and contractor not in people
    source = store.open(*args)["rows"]
    assert source[0]["employee_name"] == "Исполнитель аренды"
    store.save(*args, 0, source)
    sheet = load_workbook(BytesIO(store.xlsx(*args))).active
    cells = {c.value for r in sheet for c in r}
    assert "Исполнитель аренды\n(аренда с экипажем)" in cells
    assert "Фактический работник" not in cells


def test_employee_pay_modes_by_month_repair_overrides_and_legacy_settings(payroll):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    org, month = "default", "2026-10"
    args = (boss, org, month, "driver")

    def person(period=month):
        return service.sheet(boss, org, period)["people"]["driver"]

    service.set_salary(boss, org, "2026-09", "driver", 50000)
    service.set_salary(boss, org, "2026-11", "driver", 0)
    service.set_pay_method(*args, "hour", "215,25")
    j.add_rate(boss, organization_id=org, work="Работа", unit="hour", price=100, since="2026-01-01")
    j.add_rate(boss, organization_id=org, work="Ремонт", unit="hour", price=200, since="2026-01-01")
    row = j.save(dispatch, dict(data(), employee="driver", hours=3, repair_hours=8, trip_count=4))
    assert person()["pending_trips"] == 4 and person()["estimate"] == 0
    j.transition(dispatch, row["id"], 1, "approved")
    assert person()["estimate"] == 3 * 21525 + 8 * 20000
    assert person()["trips"] == 4 and person()["pending_trips"] == 0
    service.set_hourly_price(boss, org, row["id"], "work", 300, revision=2, override_id=None)
    assert person()["estimate"] == 3 * 30000 + 8 * 20000
    revision = person()["pay_revision"]
    service.set_pay_method(*args, "trip", "1321.09", revision=revision)
    with pytest.raises(ValueError, match="уже изменён"):
        service.set_pay_method(*args, "hour", 99, revision=revision)
    with pytest.raises(ValueError, match="недоступна"):
        service.set_hourly_price(boss, org, row["id"], "work", 500, revision=2, override_id=None)
    assert person()["estimate"] == 4 * 132109 + 8 * 20000
    assert person("2026-09")["salary"] == 5000000 and person("2026-11")["method"] == "tariff"
    assert "132109" not in str(j.get(tokens["driver"], row["id"]))
    assert "132109" not in str(j.history(dispatch, row["id"]))
    service.set_pay_method(*args, "tariff")
    assert person()["estimate"] == 3 * 30000 + 8 * 20000


def test_freight_pay_is_per_trip_not_per_tonne_or_hour(payroll):
    j, service, t = payroll
    dispatch, boss = t["dispatch"], t["cloud"]
    row = j.save(dispatch, dict(data(), employee="driver", hours=0, trip_count=2, cargo=[
        dict(number="123", kg=35000), dict(number="124", kg=37000)]))
    month = (boss, "default", "2026-10")
    assert service.sheet(*month)["people"]["driver"]["pending_trips"] == 2
    j.transition(dispatch, row["id"], 1, "approved")
    missing = service.sheet(*month)
    assert missing["people"]["driver"]["estimate"] is None
    assert missing["people"]["driver"]["unpriced_trips"] == 2
    assert missing["by_trip"][0]["price"] is None
    for machine, site, day, price in (("", "", "01", 100), ("Truck", "", "01", 150),
                                       ("Truck", "Site", "06", 250), ("Truck", "Site", "08", 500)):
        j.add_rate(boss, organization_id="default", work="Рейсы", unit="trip", price=price,
                   equipment=machine, workplace=site, since="2026-10-" + day)
    result = service.sheet(*month)
    assert result["people"]["driver"]["estimate"] == 2 * 25000
    assert not result["hourly"]


def test_trip_tariff_by_machine_beats_automatic_hours_but_not_manual_work_price(payroll):
    j, service, t = payroll
    boss, dispatch = t["cloud"], t["dispatch"]
    org = "default"
    eq = j.save_reference(dispatch, "equipment", "Truck")
    row = j.save(dispatch, dict(data(), employee="driver", equipment=eq, hours=3, repair_hours=2, trip_count=4))
    j.transition(dispatch, row["id"], 1, "approved")
    for work, price, since, machine in (("Работа", 200, "2026-01-01", ""), ("Ремонт", 100, "2026-01-01", ""),
                                       ("Рейсы", 400, "2026-01-01", ""), ("Рейсы", 550, "2026-10-07", eq),
                                       ("Рейсы", 600, "2026-10-08", eq)):
        j.add_rate(boss, organization_id=org, work=work, unit="trip" if work == "Рейсы" else "hour",
                   price=price, since=since, equipment=machine)
    sheet = service.sheet(boss, org, "2026-10")
    assert sheet["people"]["driver"]["estimate"] == 4 * 55000 + 2 * 10000
    assert [r["component"] for r in sheet["hourly"]] == ["repair"]
    service.set_hourly_price(boss, org, row["id"], "work", 300, revision=2, override_id=None)
    assert service.sheet(boss, org, "2026-10")["people"]["driver"]["estimate"] == 3 * 30000 + 2 * 10000


def test_trip_tariff_counts_priced_lines_once_and_missing_quantity_blocks_estimate(payroll):
    j, service, t = payroll
    boss, dispatch = t["cloud"], t["dispatch"]
    args = (boss, "default", "2026-10", "driver")
    for mode, value in (("trip", -1), ("hour", "0"), ("hour", "0.001"), ("unknown", 1)):
        with pytest.raises(ValueError):
            service.set_pay_method(*args, mode, value)
    service.set_pay_method(*args, "trip", "400")
    rate = j.add_rate(boss, organization_id="default", work="Перевозка", unit="trip", price=99, since="2026-01-01")
    values = dict(data(), employee="driver", work_lines=[dict(rate_id=rate, quantity=3)])
    for count in (2, 1.5, -1):
        with pytest.raises(ValueError):
            j.save(dispatch, dict(values, trip_count=count))
    row = j.save(dispatch, values)
    assert row["trips"] == 3
    j.transition(dispatch, row["id"], 1, "approved")
    assert service.sheet(*args[:3])["people"]["driver"]["estimate"] == 120000
    row = j.save(dispatch, dict(data(), employee="driver", work_date="2026-10-08"))
    j.transition(dispatch, row["id"], 1, "approved")
    sheet = service.sheet(*args[:3])
    assert sheet["people"]["driver"]["missing_trips"] == 1
    assert sheet["people"]["driver"]["estimate"] is None
    assert sheet["by_trip"][-1]["amount"] is None
    service.set_pay_method(*args, "tariff")
    assert service.sheet(*args[:3])["people"]["driver"]["piece"] == 3 * 9900


def test_repair_hours_dated_rates_manual_override_and_privacy(payroll):
    j, service, tokens = payroll
    boss, t = tokens["cloud"], tokens["dispatch"]
    org = "default"
    eq = j.save_reference(t, "equipment", "T25")
    site = j.save_reference(t, "workplace", "Site")
    values = dict(data(), employee="driver", equipment=eq, hours=3, repair_hours=8, partner="Customer")
    r = j.save(t, values)
    assert (r["work_minutes"], r["repair_minutes"]) == (180, 480)
    assert "total_minutes" not in r
    person = j.month_sheet(t, "2026-10")["driver"]
    assert person["days"][7] == 180
    assert person["other"]["repair"]["days"][7] == 480
    for bad in (dict(repair_hours=-1), dict(repair_hours=21, breaks=1), dict(entry_type="attendance", equipment="", trip_count=1)):
        with pytest.raises(ValueError):
            j.save(t, {**values, **bad}, shift_id=r["id"], revision=1)

    def sheet():
        return service.sheet(boss, org, "2026-10")

    draft = sheet()
    assert draft["people"]["driver"]["pending"] == 180
    assert draft["people"]["driver"]["pending_repair"] == 480
    assert draft["people"]["driver"]["piece"] == 0
    assert [l["component"] for l in draft["hourly"]] == ["work", "repair"]
    assert all(l["price"] is None for l in draft["hourly"])
    j.transition(t, r["id"], 1, "approved")
    assert sheet()["people"]["driver"]["estimate"] is None

    def rate(work, price, machine="", place="", since="2026-10-01"):
        return j.add_rate(boss, organization_id=org, work=work, price=price, unit="hour", since=since,
                          equipment=machine, workplace=place)

    rate("Работа", "100")
    rate("Ремонт", "150")
    rate("Ремонт", "200", eq)
    rate("Ремонт", "250", eq, site)
    rate("Ремонт", "275", eq, site, "2026-10-08")
    assert sheet()["people"]["driver"]["estimate"] == (3*100 + 8*250)*100
    j.save(t, {**values, "work_date":"2026-10-08"})
    assert [l["price"] for l in sheet()["hourly"]] == [10000, 25000, 10000, 27500]
    kw = dict(shift_id=r["id"], component="repair", price="333.33", revision=2, override_id=None)
    for actor in ("dispatch", "driver"):
        with pytest.raises(PermissionError):
            service.set_hourly_price(tokens[actor], org, **kw)
    service.set_hourly_price(boss, org, **kw)
    hourly = sheet()["hourly"]
    assert [l["price"] for l in hourly] == [10000, 33333, 10000, 27500]
    assert sheet()["people"]["driver"]["estimate"] == 30000 + 8*33333
    assert "33333" not in json.dumps([j.get(t, r["id"]), j.audit(t), j.history(t, r["id"])])
    with pytest.raises(ValueError, match="изменена"):
        service.set_hourly_price(boss, org, **kw)
    service.set_hourly_price(boss, org, **dict(kw, price=None, override_id=hourly[1]["override_id"]))
    assert sheet()["hourly"][1]["price"] == 25000
    service.set_hourly_price(boss, org, **dict(kw, override_id=sheet()["hourly"][1]["override_id"]))
    j.save(t, {**values, "workplace":"Other"}, shift_id=r["id"], revision=2)
    assert sheet()["hourly"][1]["price"] == 20000


def test_owner_is_unique_and_checked_again_for_existing_sessions(accounts,tmp_path):
    auth, t = accounts
    j = WorkShiftJournal(tmp_path / "shifts.db", auth)
    p = MonthlyPayroll(j)
    for token in t.values():
        with pytest.raises(PermissionError):
            p.organizations(token)
    auth.set_payroll_owner("cloud")
    auth.set_payroll_owner("cloud")
    assert "default" in p.organizations(t["cloud"])
    with pytest.raises(PermissionError):
        j.organizations(t["cloud"], manage=True)
    with pytest.raises(ValueError):
        auth.set_payroll_owner("both")
    for name in ("admin","dispatch","driver","both"):
        tok=t[name]
        for f,args,kwargs in [
            (p.sheet,("default","2026-10"),{}), (p.employees,("default",),{}), (p.rate_options,("default",),{}),
            (p.set_pay_method,("default","2026-10","driver","trip",500),{}),
            (p.set_salary,("default","2026-10","driver",1),{}), (p.set_norm,("default","2026-10",[]),{"revision":None}),
            (p.add_type,("default","X","credit"),{}), (p.add_item,("default","2026-10","driver","bonus",1,"X"),{}),
            (p.stop_item,("default","2026-10",1),{}), (j.add_rate,(),dict(organization_id="default",work="X",unit="hour",price=1,since="2026-01-01"))
        ]:
            with pytest.raises(PermissionError):
                f(tok,*args,**kwargs)
    auth.set_payroll_owner("both",expected_previous="cloud")
    assert p.organizations(t["both"])
    with pytest.raises(PermissionError):
        p.sheet(t["cloud"],"default","2026-10")


def test_only_named_platform_admin_and_owner_share_payroll(payroll):
    journal, service, tokens = payroll
    auth = journal.auth
    assert auth.admin_create_user(username="second-admin", password="test-admin-password", roles=["admin"],
                                  platform_admin=True, must_change_password=False)
    other = auth.create_session(username="second-admin")
    for name in ("driver", "dispatch", "missing"):
        with pytest.raises(ValueError):
            auth.set_payroll_admin(name)
    auth.set_payroll_admin("admin")
    auth.set_payroll_admin("admin")
    session = auth.get_user_by_session(tokens["admin"])
    assert session["is_payroll_admin"] and not session["is_payroll_owner"]
    assert auth.get_user_by_session(tokens["cloud"])["is_payroll_owner"]
    with pytest.raises(ValueError):
        auth.set_payroll_admin("second-admin")
    service.add_item(tokens["admin"], "default", "2026-10", "driver", "bonus", 100, "Test")
    for token in (tokens["admin"], tokens["cloud"]):
        assert service.sheet(token, "default", "2026-10")["people"]["driver"]["credit"] == 10000
    for token in (other, tokens["driver"], tokens["dispatch"]):
        with pytest.raises(PermissionError):
            service.sheet(token, "default", "2026-10")
    auth.set_payroll_admin("second-admin", expected_previous="admin")
    with pytest.raises(PermissionError):
        service.sheet(tokens["admin"], "default", "2026-10")
    assert service.organizations(other)
    auth.admin_update_user(username="second-admin", display_name="Second", telegram_chat_id="",
                           role="user", roles=["user"], status="active", must_change_password=False)
    with pytest.raises(PermissionError):
        service.organizations(other)
    assert service.organizations(tokens["cloud"])


def test_payroll_delegate_is_named_scoped_and_revocable_for_live_sessions(payroll):
    journal, service, tokens = payroll
    auth = journal.auth
    auth.set_payroll_admin("admin")
    assert auth.create_employee_organization(admin_username="admin", organization_id="west", name="West")["ok"]

    def roles(org, values):
        assert auth.set_employee_org_roles(admin_username="admin", username="both",
                                           organization_id=org, roles=values)["ok"]

    def delegate(enabled):
        auth.set_payroll_delegate("both", organization_id="default", enabled=enabled)

    with pytest.raises(ValueError):
        delegate(True)
    roles("default", ["dispatcher", "user"])
    roles("west", ["dispatcher"])
    token = tokens["both"]
    assert set(journal.organizations(token, manage=True)) == {"default", "west"}
    with pytest.raises(PermissionError):
        service.organizations(token)
    delegate(True)
    delegate(True)
    assert set(service.organizations(token)) == {"default"}
    service.add_item(token, "default", "2026-10", "driver", "bonus", 100, "Test")
    for who in ("admin", "cloud", "both"):
        assert service.sheet(tokens[who], "default", "2026-10")["people"]["driver"]["credit"] == 10000
    with pytest.raises(PermissionError):
        service.sheet(token, "west", "2026-10")
    with pytest.raises(PermissionError):
        service.set_salary(token, "west", "2026-10", "driver", 100)
    with pytest.raises(PermissionError):
        service.organizations(tokens["dispatch"])
    roles("default", ["user"])
    with pytest.raises(PermissionError):
        service.organizations(token)
    delegate(False)
    delegate(False)
    roles("default", ["dispatcher", "user"])
    with pytest.raises(PermissionError):
        service.sheet(token, "default", "2026-10")
    with auth._connect() as conn:
        events = conn.execute("SELECT event_type FROM auth_events WHERE username='both' "
                              "AND event_type LIKE 'local_payroll_delegate_%' ORDER BY rowid").fetchall()
    assert [row[0] for row in events] == ["local_payroll_delegate_granted", "local_payroll_delegate_revoked"]


def test_journal_surfaces_never_return_pay_and_drivers_only_see_their_hours(payroll):
    j,p,t = payroll
    rate = j.add_rate(t["cloud"],organization_id="default",work="Work",unit="hour",price="8765.43",since="2026-01-01")
    filters = dict(date_from="2026-10-01",date_to="2026-10-31")
    payload = {**data(),"employee":"driver","work_lines":[dict(rate_id=rate,quantity=2)]}
    r=j.save(t["driver"],payload,source_event_id="test-request")
    replay=j.save(t["driver"],payload,source_event_id="test-request")
    d=j.save(t["dispatch"],{**data(),"employee":"both"})
    approved=j.transition(t["dispatch"],r["id"],1,"approved")
    for public in (r,replay,approved,j.audit(t["dispatch"]),j.month_sheet(t["dispatch"],"2026-10")):
        assert all(term not in json.dumps(public) for term in ("kopecks","amount","876543","1753086"))
    for name in ("driver","dispatch","admin"):
        token=t[name]
        for public in (j.get(token,r["id"]),j.history(token,r["id"]),j.list(token,**filters),
                       j.rates(token,organization_id="default",work_date="2026-10-07")):
            assert all(term not in json.dumps(public) for term in ("kopecks","amount","876543","1753086"))
        csv=j.export_csv(token,**filters).decode("utf-8-sig")
        assert "руб" not in csv and "17530.86" not in csv
    assert j.list(t["driver"],employee="both",**filters)["work_minutes"]==480
    with pytest.raises(PermissionError):
        j.get(t["driver"],d["id"])
    assert p.sheet(t["cloud"],"default","2026-10")["people"]["driver"]["piece"]==1753086


def test_calendar_salary_and_approved_minutes_only(payroll):
    j, p, t = payroll
    actor = t["cloud"]
    key = j.save_employee(
        t["dispatch"], offline=True, create=True, display_name="Office", categories=["office", "engineer"]
    )
    p.set_salary(actor, "default", "2026-10", key, "50000")
    norm = [480] * 20 + [0] * 11
    assert p.sheet(actor, "default", "2026-10")["people"][key]["estimate"] is None
    p.set_norm(actor, "default", "2026-10", norm, revision=None)
    with pytest.raises(ValueError):
        p.set_norm(actor, "default", "2026-10", norm, revision=None)
    row = j.save(
        t["dispatch"], {**data(), "entry_type": "attendance", "employee": key, "equipment": "", "workplace": ""}
    )
    before = p.sheet(actor, "default", "2026-10")["people"][key]
    assert before["estimate"] == 0 and before["pending"] == 480
    j.transition(t["dispatch"], row["id"], 1, "approved")
    person = p.sheet(actor, "default", "2026-10")["people"][key]
    assert person["estimate"] == 250000 and person["minutes"] == 480 and person["pending"] == 0
    revision = p.sheet(actor, "default", "2026-10")["norm_id"]
    p.set_norm(actor, "default", "2026-10", [360] + [0] * 30, revision=revision)
    person = p.sheet(actor, "default", "2026-10")["people"][key]
    assert person["estimate"] == 6666667 and person["extra_minutes"] == 120 and person["extra_cents"] == 1666667
    p.set_salary(actor, "default", "2026-11", key, "60000")
    assert p.sheet(actor, "default", "2026-10")["people"][key]["salary"] == 5000000


def test_recurring_item_consent_stop_and_no_cross_org_or_driver_access(payroll):
    j, p, t = payroll
    actor = t["cloud"]
    kind = p.add_type(actor, "default", "За сменность", "credit")
    for group in ("credit", "debit"):
        with pytest.raises(ValueError):
            p.add_type(actor, "default", "за сменность", group)
    item = p.add_item(actor, "default", "2026-10", "driver", kind, "1000.01", "Приказ 8", monthly=True)
    p.add_item(actor, "default", "2026-10", "driver", "deduction", 200, "Документ 1")
    p.add_item(actor, "default", "2026-10", "driver", "note", 500, "Справочная отметка")
    with pytest.raises(ValueError):
        p.add_item(actor, "default", "2026-10", "driver", "contribution", 100, "Сбор")
    p.add_item(actor, "default", "2026-10", "driver", "contribution", 100, "Заявление 7", consent=True)
    assert p.sheet(actor, "default", "2026-10")["people"]["driver"]["estimate"] == 70001
    assert p.sheet(actor, "default", "2026-11")["people"]["driver"]["estimate"] == 100001
    p.stop_item(actor, "default", "2026-11", item)
    assert p.sheet(actor, "default", "2026-11")["items"][0]["stopped"] == 1
    assert "driver" not in p.sheet(actor, "default", "2026-12")["people"]
    assert p.sheet(actor, "default", "2026-10")["people"]["driver"]["estimate"] == 70001
    with pytest.raises(PermissionError):
        p.sheet(t["driver"], "default", "2026-10")
    with pytest.raises(PermissionError):
        p.add_item(actor, "other", "2026-10", "driver", "bonus", 100, "Приказ")
    with pytest.raises(ValueError):
        p.add_item(actor, "default", "2026-10", "driver", "bonus", "-100", "Приказ")

@pytest.mark.parametrize("count,expected", [(1, 43333), (10, 433333), (15, 650000), (16, 670000), (20, 750000)])
def test_shift_quota_and_transfer(payroll, count, expected):
    j, service, tokens = payroll
    boss, dispatch = tokens["cloud"], tokens["dispatch"]
    org = "default"
    eq = j.save_reference(dispatch, "equipment", "Truck")
    row = j.save(dispatch, dict(data(), employee="driver", equipment=eq, hours=8,
                                extra_minutes={"transfer": 30}, trip_count=count))
    j.transition(dispatch, row["id"], 1, "approved")
    service.save_time_rate(boss, org, code="transfer", target="pay", unit="hour", price=640,
                           equipment=eq, since="2026-10-01")
    fields = dict(organization_id=org, work="Рейсы", unit="trip", price=6500, since="2026-10-01",
                  equipment=eq, workplace=row["workplace"])
    key = j.add_rate(boss, **fields, formula="quota", quota=15, bonus=200)
    def total():
        return service.sheet(boss, org, "2026-10")["people"]["driver"]["estimate"]
    assert total() == expected + 32000
    j.add_rate(boss, **fields, formula="minimum", quota=15, bonus=200, previous=key, revision=1)
    assert total() == max(expected, 650000) + 32000
    with pytest.raises(ValueError):
        j.add_rate(boss, **fields, formula="shift", previous=key, revision=1)
    j.add_rate(boss, **fields, formula="shift", previous=key, revision=2)
    assert total() == 650000 + 32000
