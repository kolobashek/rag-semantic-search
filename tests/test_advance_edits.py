"""Corrections to dated advances must replace one deduction and preserve the original receipt."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import pytest
from test_shift_pay_import import export
from test_shift_pay_import import team as team
from test_shift_payroll import payroll as payroll
from test_shift_roles import accounts as accounts

from rag_catalog.core.shift_payroll import DuplicateAdvance, statement_changes
from rag_catalog.ui.shift_pay_reports import render

ORIGINAL = dict(issued_on="2024-11-22", month="2024-10", pay_date="2024-11-25",
                amount=5000, channel="advance", basis="Касса")


def _issue(service, args, employee="driver"):
    service.record_advance(*args, employee, "2024-11-22", 5000, day=25,
                           channel="advance", receipt_key="first", basis="Касса")
    row, = service.sheet(*args, "2024-11")["advances"]
    return row["id"]


def test_move_deduction_between_printed_months_and_reject_stale_settlement(payroll):
    _, service, tokens = payroll
    args = tokens["cloud"], "default"
    original = _issue(service, args)
    for month in ("2024-10", "2024-11"):
        service.add_item(*args, month, "driver", "bonus", 10000, "Приказ")
        before = service.sheet(*args, month)
        service.prepare_statement(*args, month, -1, expected=before["snapshot"], previous=None)
    scope = *args, "2024-11", "driver", "2024-11-26"
    preview = service.settlement_preview(*scope)
    assert preview["people"]["driver"]["due"] == 1000000
    updated = service.edit_advance(*args, original, issued_on="2024-11-22", month="2024-11",
                                   pay_date="2024-12-24", amount="3000,25", channel="card_advance",
                                   basis="Банк", reason="Уточнение месяца")
    october = service.sheet(*args, "2024-10")
    november = service.sheet(*args, "2024-11")
    assert original not in {item["id"] for item in october["items"]}
    assert [item["id"] for item in november["items"] if item["type_id"] == "card_advance"] == [updated]
    assert october["people"]["driver"]["due"] == 1000000
    person = november["people"]["driver"]
    assert (person["advance"], person["card_advance"], person["due"]) == (0, 300025, 699975)
    assert (person["pay_day"], person["pay_date"]) == (25, "2024-12-25")
    row, = november["advances"]
    assert (row["id"], row["since"], row["pay_date"]) == (updated, "2024-11", "2024-12-24")
    assert (row["previous_id"], row["type_id"], row["basis"]) == (original, "card_advance", "Банк")
    for sheet in (october, november):
        assert statement_changes(sheet, -1) == [(person["name"], "Изменён")]
    slip = render(november, "org", "2024-11", employee="driver")
    assert "6999.75" in slip and "Уточнение месяца" not in slip
    with pytest.raises(ValueError, match="изменились"):
        service.record_settlement(*scope, "2024-11-26", 100, channel="cash",
                                  expected=preview["expected"], receipt_key="stale")
    assert service.settlement_preview(*scope)["people"]["driver"]["due"] == 699975
    assert _issue(service, args) == updated  # Retry of the original request cannot recreate it.


def test_pay_date_only_then_relocate_issue_and_cancel_with_history(payroll):
    journal, service, tokens = payroll
    args = tokens["cloud"], "default"
    first = _issue(service, args)
    journal.auth.set_payroll_delegate("dispatch", organization_id="default", enabled=True)
    second = service.edit_advance(tokens["dispatch"], "default", first,
                                  **dict(ORIGINAL, pay_date="2024-11-26"), reason="Перенос")
    row, = service.sheet(*args, "2024-11")["advances"]
    assert (row["id"], row["pay_date"], row["since"]) == (second, "2024-11-26", "2024-10")
    with pytest.raises(ValueError):
        service.stop_item(*args, "2024-10", first)
    october = service.sheet(*args, "2024-10")
    assert [item["id"] for item in october["items"]] == [second]
    assert october["people"]["driver"]["debt"] == 500000
    third = service.edit_advance(*args, second, **dict(ORIGINAL, issued_on="2024-10-30", pay_date="2024-11-26"))
    assert not service.sheet(*args, "2024-11")["advances"]
    row, = service.sheet(*args, "2024-10")["advances"]
    assert row["id"] == third and not row["stopped"]
    history = service.advance_history(*args, third)
    assert [(r["id"], r["previous_id"], r["actor"], r["stopped"]) for r in history] == [
        (first, None, "cloud", True), (second, first, "dispatch", True), (third, second, "cloud", False)]
    assert all(r["stamp"] and "receipt_key" not in r for r in history)
    assert history[0]["pay_date"] == "2024-11-25" and history[1]["reason"] == "Перенос"
    assert history[0]["stopped_by"] == "dispatch" and history[0]["stopped_at"]
    assert service.advance_history(*args, first) == history
    service.stop_item(*args, "2024-10", third)
    with pytest.raises(ValueError):
        service.edit_advance(*args, third, **dict(ORIGINAL, amount=777))
    after = service.sheet(*args, "2024-10")
    assert not after["people"] and len(after["advances"]) == 1 and after["advances"][0]["stopped"]
    assert all(r["stopped"] for r in service.advance_history(*args, third))


def test_edit_and_history_require_access_to_the_original_manual_advance(payroll):
    journal, service, tokens = payroll
    args = tokens["cloud"], "default"
    original = _issue(service, args)
    change = dict(ORIGINAL, amount=5001)
    for user in ("driver", "dispatch"):
        with pytest.raises(PermissionError):
            service.edit_advance(tokens[user], "default", original, **change)
        with pytest.raises(PermissionError):
            service.advance_history(tokens[user], "default", original)
    journal.auth.set_payroll_admin("admin")
    assert journal.auth.create_employee_organization(admin_username="admin", organization_id="west", name="West")["ok"]
    legacy = service.add_item(*args, "2024-10", "driver", "advance", 100, "Без даты выдачи")
    for org, item in (("west", original), ("default", legacy)):
        with pytest.raises(ValueError):
            service.edit_advance(tokens["cloud"], org, item, **change)
        with pytest.raises(ValueError):
            service.advance_history(tokens["cloud"], org, item)


def test_bad_values_and_duplicate_confirmation_do_not_void_original(payroll):
    _, service, tokens = payroll
    args = tokens["cloud"], "default"
    original = _issue(service, args)
    tomorrow = (date.today() + timedelta(days=1)).isoformat()
    for bad in ({}, dict(month="2024-13"), dict(issued_on="2024-11-31"), dict(pay_date="2024-11-21"),
                dict(pay_date="2024-11-31"), dict(issued_on=tomorrow, pay_date=tomorrow),
                dict(amount=0), dict(amount="1.001"), dict(channel="bonus"), dict(basis="x" * 301),
                dict(amount=100, reason="x" * 301)):
        with pytest.raises(ValueError):
            service.edit_advance(*args, original, **dict(ORIGINAL, **bad))
    service.record_advance(*args, "driver", "2024-11-22", 200, day=25, channel="advance", receipt_key="second")
    duplicate = dict(ORIGINAL, amount=200)
    with pytest.raises(DuplicateAdvance):
        service.edit_advance(*args, original, **duplicate)
    assert service.sheet(*args, "2024-10")["people"]["driver"]["advance"] == 520000
    service.edit_advance(*args, original, **duplicate, allow_duplicate=True)
    assert service.sheet(*args, "2024-10")["people"]["driver"]["advance"] == 40000


def test_imported_card_advance_cannot_be_edited_or_duplicated_even_with_confirmation(team):
    _, service, tokens, employee = team
    args = tokens["cloud"], "default"
    period = *args, "2024-10"
    report = export()
    preview = service.import_payments(*period, report)
    service.import_payments(*period, report, expected=preview, selected=[(6, "card_advance")])
    imported, = service.sheet(*period)["items"]
    original = _issue(service, args, employee)
    with pytest.raises(ValueError):
        service.edit_advance(*args, imported["id"], **ORIGINAL)
    with pytest.raises(ValueError, match="1С"):
        service.edit_advance(*args, original, **dict(ORIGINAL, channel="card_advance"), allow_duplicate=True)
    with pytest.raises(DuplicateAdvance, match="1С"):
        service.edit_advance(*args, original, **dict(ORIGINAL, amount=100))
    person = service.sheet(*period)["people"][employee]
    assert (person["advance"], person["card_advance"]) == (500000, 10000)
    service.edit_advance(*args, original, **dict(ORIGINAL, amount=100), allow_duplicate=True)
    assert service.sheet(*period)["people"][employee]["debit"] == 20000


def test_concurrent_edits_have_one_winner(payroll):
    _, service, tokens = payroll
    args = tokens["cloud"], "default"
    original = _issue(service, args)

    def attempt(amount):
        try:
            return service.edit_advance(*args, original, **dict(ORIGINAL, amount=amount))
        except ValueError as exc:
            assert "изменён" in str(exc)
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(attempt, (300, 400)))
    assert results.count(None) == 1
    row, = service.sheet(*args, "2024-11")["advances"]
    assert row["id"] in results and len(service.advance_history(*args, row["id"])) == 2
    assert service.sheet(*args, "2024-10")["people"]["driver"]["advance"] == row["cents"]
